//! Orders: what is sent, and what an answer means. The answers follow the
//! documentation of the V3 API.

mod common;

use common::{
    config, d, lbank, mount, ok, order, position, positions, refused, AMEND, CANCEL, CREATE,
    DETAIL, POSITIONS, SPOT, SWAP,
};
use serde_json::{json, Value};
use tradersdk_core::exchange::*;
use tradersdk_core::models::{MarketType as Market, OrderSide as Side, OrderStatus as Status};
use tradersdk_core::traits::ExchangeTrader;
use tradersdk_lbank::LbankTrader;
use tradersdk_testkit::{credentials, Answer, MockHttp};

const LEVERAGE: &str = "/api/v3/position/set-leverage";

fn accepted() -> Answer {
    ok(json!({"orderId": "7310042", "orderLinkId": "mine"}))
}

async fn taking(market: MarketType) -> (MockHttp, LbankTrader) {
    let (server, trader) = lbank(market).await;
    server.on("POST", CREATE, accepted());
    server.on("POST", LEVERAGE, ok(json!({})));
    (server, trader)
}

fn sent(server: &MockHttp, path: &str) -> Vec<Value> {
    server
        .requests_to("POST", path)
        .iter()
        .map(|request| request.json())
        .collect()
}

fn only_order(server: &MockHttp) -> Value {
    let mut orders = sent(server, CREATE);
    assert_eq!(orders.len(), 1, "{orders:?}");
    orders.remove(0)
}

async fn enter(
    trader: &LbankTrader,
    symbol: &str,
    direction: &str,
    leverage: u32,
    take_profit: Option<f64>,
    price: Option<f64>,
) -> anyhow::Result<tradersdk_core::models::OrderResult> {
    trader
        .execute_fast_entry(symbol, direction, 100.0, leverage, take_profit, None, price)
        .await
}

#[tokio::test]
async fn an_entry_on_contracts_is_a_linear_order_of_the_margin_times_the_leverage() {
    let (server, trader) = taking(MarketType::Swap).await;
    let result = enter(&trader, SWAP, "long", 10, None, Some(50_000.0))
        .await
        .unwrap();
    assert!(result.success, "{result:?}");
    assert_eq!(result.order_id.as_deref(), Some("7310042"));

    let leverage = sent(&server, LEVERAGE);
    assert_eq!(leverage[0]["buyLeverage"], "10");
    assert_eq!(leverage[0]["sellLeverage"], "10");
    let order = only_order(&server);
    assert_eq!(order["category"], "linear");
    assert_eq!(order["symbol"], "BTCUSDT");
    assert_eq!(order["side"], "BUY");
    assert_eq!(order["qty"], "0.02");
    assert_eq!(order["positionIdx"], 0);
}

#[tokio::test]
async fn a_size_is_not_multiplied_by_the_leverage() {
    let (server, trader) = taking(MarketType::Swap).await;
    ExchangeTrader::set_leverage(&trader, Some(SWAP), 20)
        .await
        .unwrap();
    trader
        .place_market_order(SWAP, Side::Sell, 0.02)
        .await
        .unwrap();
    let order = only_order(&server);
    assert_eq!(order["qty"], "0.02");
    assert_eq!(order["side"], "SELL");
}

#[tokio::test]
async fn a_direction_is_read_or_refused() {
    for (direction, side) in [("short", "SELL"), ("sell", "SELL"), ("buy", "BUY")] {
        let (server, trader) = taking(MarketType::Swap).await;
        enter(&trader, SWAP, direction, 2, None, Some(50_000.0))
            .await
            .unwrap();
        assert_eq!(only_order(&server)["side"], side, "{direction}");
    }
    let (server, trader) = taking(MarketType::Swap).await;
    let refused = enter(&trader, SWAP, "xyz", 2, None, Some(50_000.0)).await;
    assert!(refused.is_err());
    assert!(server.requests().is_empty(), "{:?}", server.requests());

    // Nothing can be sold short on spot.
    let (server, trader) = taking(MarketType::Spot).await;
    let refused = enter(&trader, SPOT, "short", 1, None, Some(50_000.0)).await;
    assert!(refused.is_err());
    assert!(sent(&server, CREATE).is_empty());
}

#[tokio::test]
async fn a_take_profit_is_sent_or_the_entry_is_refused() {
    let (server, trader) = taking(MarketType::Swap).await;
    enter(&trader, SWAP, "long", 10, Some(2.0), Some(50_000.0))
        .await
        .unwrap();
    let order = only_order(&server);
    assert_eq!(order["takeProfit"], "51000");
    assert_eq!(order["tpTriggerBy"], "LastPrice");

    // Spot takes none with an order and has no orders that wait for a price.
    let (server, trader) = taking(MarketType::Spot).await;
    let refused = enter(&trader, SPOT, "long", 1, Some(2.0), Some(50_000.0)).await;
    assert!(refused.is_err());
    assert!(sent(&server, CREATE).is_empty());
}

#[tokio::test]
async fn a_price_of_zero_never_gives_a_size() {
    // Zero has always meant "not given" for the price of an entry: the price
    // of the ticker, 48333.8, is used.
    let (server, trader) = taking(MarketType::Swap).await;
    enter(&trader, SWAP, "long", 1, None, Some(0.0))
        .await
        .unwrap();
    assert_eq!(only_order(&server)["qty"], "0.002");

    let (server, trader) = taking(MarketType::Swap).await;
    assert!(enter(&trader, SWAP, "long", 1, None, Some(-1.0))
        .await
        .is_err());
    for price in [0.0, -1.0, f64::NAN] {
        let limit = trader
            .place_limit_order(SWAP, Side::Buy, 0.01, price, false)
            .await;
        assert!(limit.is_err(), "{price}");
    }
    assert!(sent(&server, CREATE).is_empty());
}

#[tokio::test]
async fn an_answer_without_an_order_id_leaves_the_outcome_unknown() {
    let (server, trader) = lbank(MarketType::Spot).await;
    server.on("POST", CREATE, ok(json!({})));
    let request = OrderRequest::market(SPOT, OrderSide::Sell, Amount::Base(d("0.001")));
    let error = trader.place_order(&request).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::OutcomeUnknown);
    assert_eq!(sent(&server, CREATE).len(), 1);
}

#[tokio::test]
async fn a_failed_order_says_whether_it_may_be_there() {
    for (answer, kind) in [
        (Answer::Drop, ErrorKind::OutcomeUnknown),
        (Answer::text(429, "slow down"), ErrorKind::RateLimited),
        (refused(2_020_002, "busy"), ErrorKind::OutcomeUnknown),
        (refused(2_021_001, "timeout"), ErrorKind::OutcomeUnknown),
        (refused(1_710_018, "no access"), ErrorKind::PermissionDenied),
        (refused(9_999_999, "something new"), ErrorKind::Exchange),
    ] {
        let (server, trader) = lbank(MarketType::Spot).await;
        server.on("POST", CREATE, answer);
        let request = OrderRequest::market(SPOT, OrderSide::Sell, Amount::Base(d("0.001")));
        let error = trader.place_order(&request).await.unwrap_err();
        assert_eq!(error.kind(), kind, "{error}");
        assert_eq!(sent(&server, CREATE).len(), 1, "sent again after {error}");
    }
}

#[tokio::test]
async fn a_market_buy_on_spot_spends_money_and_a_sell_gives_coins() {
    let (server, trader) = taking(MarketType::Spot).await;
    let buy = OrderRequest::market(SPOT, OrderSide::Buy, Amount::Quote(d("100")));
    trader.place_order(&buy).await.unwrap();
    let sell = OrderRequest::market(SPOT, OrderSide::Sell, Amount::Base(d("0.001")));
    trader.place_order(&sell).await.unwrap();
    // A buy sized in coins is turned into money at the last price, 48362.50.
    trader
        .place_market_order(SPOT, Side::Buy, 0.001)
        .await
        .unwrap();

    let sizes: Vec<_> = sent(&server, CREATE)
        .iter()
        .map(|order| (order["side"].clone(), order["qty"].clone()))
        .collect();
    assert_eq!(
        sizes,
        [
            (json!("BUY"), json!("100")),
            (json!("SELL"), json!("0.001")),
            (json!("BUY"), json!("48.36")),
        ]
    );
}

#[tokio::test]
async fn every_way_to_sell_is_sent_as_a_sell() {
    for (time_in_force, word) in [
        (TimeInForce::GTC, "GTC"),
        (TimeInForce::IOC, "IOC"),
        (TimeInForce::FOK, "FOK"),
        (TimeInForce::PostOnly, "PostOnly"),
    ] {
        let (server, trader) = taking(MarketType::Spot).await;
        let request =
            OrderRequest::limit(SPOT, OrderSide::Sell, Amount::Base(d("0.01")), d("50000"))
                .time_in_force(time_in_force)
                .client_order_id("my-order_1");
        trader.place_order(&request).await.unwrap();
        let order = only_order(&server);
        assert_eq!(order["side"], "SELL");
        assert_eq!(order["orderType"], "Limit");
        assert_eq!(order["timeInForce"], word);
        assert_eq!(order["orderLinkId"], "my-order_1");
        assert!(order.get("positionIdx").is_none());
    }
}

#[tokio::test]
async fn a_stop_waits_for_its_price() {
    let (server, trader) = taking(MarketType::Swap).await;
    let request =
        OrderRequest::stop_market(SWAP, OrderSide::Sell, Amount::Base(d("0.01")), d("45000"))
            .reduce_only(true);
    trader.place_order(&request).await.unwrap();
    let order = only_order(&server);
    assert_eq!(order["orderType"], "Market");
    assert_eq!(order["triggerPrice"], "45000");
    assert_eq!(order["triggerDirection"], 2);
    assert_eq!(order["triggerBy"], "LastPrice");
    assert_eq!(order["reduceOnly"], true);
}

fn with_stop(mode: u8, side: &str) -> Answer {
    let mut row = position(mode, side, "0.05");
    row["stopLoss"] = json!("45000");
    row["slTriggerBy"] = json!("MARK_PRICE");
    positions(json!([row]))
}

async fn take_profit(trader: &LbankTrader, side: OrderSide) -> ExchangeResult<OrderAck> {
    let request = OrderRequest::market(SWAP, side, Amount::Base(d("0.01")))
        .take_profit(ExitTrigger::market(d("51000")));
    trader.place_order(&request).await
}

#[tokio::test]
async fn one_exit_is_sent_with_the_other_one_the_position_has() {
    let (server, trader) = taking(MarketType::Swap).await;
    server.on("GET", POSITIONS, with_stop(0, "LONG"));
    take_profit(&trader, OrderSide::Buy).await.unwrap();
    let order = only_order(&server);
    assert_eq!(order["takeProfit"], "51000");
    assert_eq!(order["stopLoss"], "45000");
    assert_eq!(order["slTriggerBy"], "MarkPrice");

    // The stop of a position of the other side cannot be sent with the order.
    let (server, trader) = taking(MarketType::Swap).await;
    server.on("GET", POSITIONS, with_stop(0, "SHORT"));
    let error = take_profit(&trader, OrderSide::Buy).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidOrder);
    assert!(sent(&server, CREATE).is_empty());

    // With two positions of a symbol it is not touched.
    let (server, trader) = taking(MarketType::Swap).await;
    server.on("GET", POSITIONS, with_stop(3, "SHORT"));
    take_profit(&trader, OrderSide::Buy).await.unwrap();
    assert!(only_order(&server).get("stopLoss").is_none());
}

#[tokio::test]
async fn an_order_is_read_in_every_state() {
    for (word, filled, status) in [
        ("NEW", "0", Status::New),
        ("FILLED", "0.05", Status::Filled),
        ("CANCELED", "0.01", Status::Cancelled),
    ] {
        let (server, trader) = lbank(MarketType::Swap).await;
        let mut row = order("7310042", "BTCUSDT", word);
        row["cumExecQty"] = json!(filled);
        row["avgPrice"] = json!("47000.5");
        server.on("POST", DETAIL, ok(json!({ "item": row })));
        let info = trader.get_order_status(SWAP, "7310042").await.unwrap();
        assert_eq!(info.status, status);
        assert_eq!(info.symbol, SWAP);
        assert_eq!(info.order_id, "7310042");
        assert_eq!(info.client_order_id.as_deref(), Some("mine-7310042"));
        assert_eq!(info.quantity, 0.05);
        assert_eq!(info.filled_quantity, filled.parse::<f64>().unwrap());
        assert_eq!(info.price, 47_000.1);
        assert_eq!(info.timestamp, 1_798_141_001_000);
    }
}

async fn limit(
    trader: &LbankTrader,
    symbol: &str,
    quantity: &str,
    price: &str,
) -> ExchangeResult<OrderAck> {
    let amount = Amount::Base(d(quantity));
    let request = OrderRequest::limit(symbol, OrderSide::Buy, amount, d(price));
    trader.place_order(&request).await
}

#[tokio::test]
async fn sizes_and_prices_keep_the_steps_of_the_pair() {
    let (server, trader) = taking(MarketType::Spot).await;
    limit(&trader, SPOT, "0.000123456", "47000.119")
        .await
        .unwrap();
    // A step of the price of fifteen decimals.
    limit(
        &trader,
        "VIGO1M/USDT",
        "100000000000.0004",
        "0.000000000012345",
    )
    .await
    .unwrap();
    let orders = sent(&server, CREATE);
    assert_eq!(orders[0]["qty"], "0.00012");
    assert_eq!(orders[0]["price"], "47000.11");
    assert_eq!(orders[1]["symbol"], "vigo1m_usdt");
    assert_eq!(orders[1]["qty"], "100000000000");
    assert_eq!(orders[1]["price"], "0.000000000012345");

    // Below the smallest size, then below the smallest worth.
    for (quantity, price) in [("0.000001", "47000"), ("0.00002", "47000")] {
        let error = limit(&trader, SPOT, quantity, price).await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidOrder, "{error}");
    }
    assert_eq!(sent(&server, CREATE).len(), 2);
}

#[tokio::test]
async fn an_order_is_changed_by_either_id() {
    let (server, trader) = lbank(MarketType::Spot).await;
    server.on(
        "POST",
        AMEND,
        ok(json!({"orderId": "7310042", "orderLinkId": "mine"})),
    );
    let id = OrderId::Client("mine".into());
    trader
        .edit_order(SPOT, &id, Some(d("0.000123456")), None)
        .await
        .unwrap();
    let body = sent(&server, AMEND).remove(0);
    assert_eq!(body["orderLinkId"], "mine");
    assert_eq!(body["qty"], "0.00012");
    assert!(body.get("price").is_none() && body.get("orderId").is_none());
}

#[tokio::test]
async fn cancelling_looks_among_the_waiting_orders_too() {
    let gone = || refused(2_020_029, "order does not exist");
    for (market, symbol, filter) in [
        (MarketType::Spot, SPOT, "tpslOrder"),
        (MarketType::Swap, SWAP, "StopOrder"),
    ] {
        let (server, trader) = lbank(market).await;
        server.on("POST", CANCEL, gone());
        // Not open any more.
        let cancelled = ExchangeTrader::cancel_order(&trader, symbol, "7310042")
            .await
            .unwrap();
        assert!(!cancelled);
        let bodies = sent(&server, CANCEL);
        assert!(bodies[0].get("orderFilter").is_none());
        assert_eq!(bodies[1]["orderFilter"], filter);
        assert_eq!(bodies[1]["orderId"], "7310042");
    }
}

#[tokio::test]
async fn cancelling_everything_names_the_market() {
    let path = "/api/v3/order/cancel-all";
    let (server, trader) = lbank(MarketType::Swap).await;
    server.on("POST", path, ok(json!({"success": "1"})));
    Exchange::cancel_all_orders(&trader, None).await.unwrap();
    Exchange::cancel_all_orders(&trader, Some(SWAP))
        .await
        .unwrap();
    let bodies = sent(&server, path);
    assert_eq!(
        bodies[0],
        json!({"category": "linear", "settleCoin": "USDT"})
    );
    assert_eq!(
        bodies[1],
        json!({"category": "linear", "symbol": "BTCUSDT"})
    );

    server.on("POST", path, ok(json!({"success": "0"})));
    let failed = Exchange::cancel_all_orders(&trader, None).await;
    assert!(failed.is_err());
}

#[tokio::test]
async fn a_test_network_is_refused() {
    let config = ExchangeConfig::new(MarketType::Spot)
        .credentials(credentials())
        .testnet(true);
    assert!(LbankTrader::with_config(config).is_err());

    // The old constructor cannot fail, so each call does. No host is set here:
    // nothing is sent anywhere.
    let trader = LbankTrader::new("key", "secret", true, Market::Spot);
    let request = OrderRequest::market(SPOT, OrderSide::Sell, Amount::Base(d("0.001")));
    let error = trader.place_order(&request).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Unsupported, "{error}");
    assert!(trader.balances().await.is_err());
    assert!(trader.ticker(SPOT).await.is_err());
}

#[tokio::test]
async fn what_is_not_offered_is_an_error_and_sends_nothing() {
    let server = MockHttp::start().await;
    mount(&server, MarketType::Spot);
    let trader = LbankTrader::with_config(config(&server, MarketType::Spot)).unwrap();
    let errors = [
        trader.funding_rate(SPOT).await.err(),
        trader.funding_history(SPOT, None, 1).await.err(),
        trader.open_interest(SPOT).await.err(),
        trader.positions(None).await.err(),
        Exchange::set_leverage(&trader, SPOT, 2).await.err(),
        trader.set_margin_mode(SPOT, MarginMode::Cross).await.err(),
        trader.position_mode(SPOT).await.err(),
        trader
            .set_position_mode(SPOT, PositionMode::Hedge)
            .await
            .err(),
        trader.fills(None, None, 10).await.err(),
    ];
    for error in errors {
        assert_eq!(
            error.map(|error| error.kind()),
            Some(ErrorKind::Unsupported)
        );
    }
    assert!(server.requests().is_empty(), "{:?}", server.requests());
}
