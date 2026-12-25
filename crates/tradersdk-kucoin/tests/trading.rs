//! What a trader could lose money on: sizes, leverage, exits, lost answers and
//! the old float interface.

mod common;

use common::{futures_order, ok, order_path, refused, spot_order, stand, SPOT, SWAP};
use serde_json::{json, Value};
use std::time::Duration;
use tradersdk_core::exchange::{
    Amount, EntryRequest, ErrorKind, Exchange, ExchangeConfig, Interval, MarketType, OrderId,
    OrderRequest, OrderSide, OrderStatus, Partner, PositionSide,
};
use tradersdk_core::traits::ExchangeTrader;
use tradersdk_kucoin::KucoinTrader;
use tradersdk_testkit::{Answer, MockHttp, Request};

const RISK_LIMIT: &str = "risk-limit-level/change";

fn dec(text: &str) -> rust_decimal::Decimal {
    text.parse().unwrap()
}

fn orders(server: &MockHttp, market: MarketType) -> Vec<Request> {
    server.requests_to("POST", order_path(market))
}

async fn swap() -> (MockHttp, std::sync::Arc<KucoinTrader>) {
    let (server, trader) = stand(MarketType::Swap).await;
    server.on("POST", "/api/v1/orders", common::created());
    server.on("POST", "/api/v1/st-orders", common::created());
    server.on("POST", "/api/v2/changeCrossUserLeverage", ok(json!(true)));
    (server, trader)
}

async fn spot() -> (MockHttp, std::sync::Arc<KucoinTrader>) {
    let (server, trader) = stand(MarketType::Spot).await;
    server.on("POST", "/api/v1/hf/orders", common::created());
    server.on("POST", "/api/v1/stop-order", common::created());
    (server, trader)
}

async fn buy(trader: &KucoinTrader, symbol: &str, size: &str) -> Result<(), ErrorKind> {
    let order = OrderRequest::market(symbol, OrderSide::Buy, Amount::Base(dec(size)));
    let sent = trader.place_order(&order).await;
    sent.map(drop).map_err(|error| error.kind())
}

#[tokio::test]
async fn futures_sizes_are_sent_in_contracts() {
    for (symbol, coins, contracts, native) in [
        ("DOGE/USDT:USDT", "1000", 10, "DOGEUSDTM"),
        (SWAP, "0.01", 10, "XBTUSDTM"),
        // Down to whole contracts, never up.
        (SWAP, "0.0109", 10, "XBTUSDTM"),
    ] {
        let (server, trader) = swap().await;
        server.on(
            "GET",
            "/api/v2/position/getMarginMode",
            ok(json!({ "marginMode": "CROSS" })),
        );
        let order = OrderRequest::market(symbol, OrderSide::Buy, Amount::Base(dec(coins)));
        let ack = trader.place_order(&order).await.unwrap();
        let sent = orders(&server, MarketType::Swap);
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0].json()["size"], json!(contracts), "{native}");
        assert_eq!(sent[0].json()["symbol"], native);
        let held = match native {
            "DOGEUSDTM" => dec("1000"),
            _ => dec("0.01"),
        };
        assert_eq!(ack.quantity, Some(held), "the size that was sent");
    }
}

#[tokio::test]
async fn less_than_one_contract_is_not_sent() {
    let (server, trader) = swap().await;
    let error = buy(&trader, SWAP, "0.0001").await.unwrap_err();
    assert_eq!(error, ErrorKind::InvalidOrder);
    assert!(orders(&server, MarketType::Swap).is_empty());
}

#[tokio::test]
async fn a_test_environment_is_refused() {
    let config = ExchangeConfig::new(MarketType::Swap).testnet(true);
    let error = KucoinTrader::with_config(config).err().unwrap();
    assert_eq!(error.kind(), ErrorKind::Unsupported);
    // The old constructor cannot fail, so every call does, before it sends.
    for market in [MarketType::Swap, MarketType::Spot] {
        let trader = KucoinTrader::new("key", "secret", Some("pass"), true, market);
        let symbol = match market {
            MarketType::Spot => SPOT,
            MarketType::Swap => SWAP,
        };
        assert_eq!(
            buy(&trader, symbol, "0.01").await,
            Err(ErrorKind::Unsupported)
        );
        let error = trader.balances().await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Unsupported);
    }
}

#[tokio::test]
async fn futures_order_states_are_read() {
    // open, partly filled, filled, cancelled after a part was filled
    let cases = [
        (
            futures_order("open", 10, 0, "0", false),
            OrderStatus::New,
            "0",
            None,
        ),
        (
            futures_order("open", 10, 4, "193.2", false),
            OrderStatus::PartiallyFilled,
            "0.004",
            Some("48300"),
        ),
        (
            futures_order("done", 10, 10, "480", false),
            OrderStatus::Filled,
            "0.01",
            Some("48000"),
        ),
        (
            futures_order("done", 10, 4, "193.2", true),
            OrderStatus::Cancelled,
            "0.004",
            Some("48300"),
        ),
    ];
    for (row, status, filled, price) in cases {
        let (server, trader) = swap().await;
        server.on("GET", "/api/v1/orders/7310042", ok(row));
        let id = OrderId::Exchange("7310042".into());
        let order = trader.order(SWAP, &id).await.unwrap();
        assert_eq!(order.status, status);
        assert_eq!(order.filled, dec(filled));
        assert_eq!(order.quantity, Some(dec("0.01")));
        assert_eq!(order.avg_price, price.map(dec));
    }
    let (server, trader) = swap().await;
    let mut row = futures_order("done", 10, 10, "480", false);
    row.as_object_mut().unwrap().remove("filledSize");
    server.on("GET", "/api/v1/orders/7310042", ok(row));
    let id = OrderId::Exchange("7310042".into());
    let error = trader.order(SWAP, &id).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidResponse, "a missing field");
}

#[tokio::test]
async fn spot_order_states_are_read() {
    let (server, trader) = spot().await;
    let row = spot_order(false, true, "0.004", "193.2");
    server.on("GET", "/api/v1/hf/orders/7310042", ok(row));
    let id = OrderId::Exchange("7310042".into());
    let order = trader.order(SPOT, &id).await.unwrap();
    assert_eq!(order.status, OrderStatus::Cancelled);
    assert_eq!(order.filled, dec("0.004"));
    assert_eq!(order.avg_price, Some(dec("48300")));
}

#[tokio::test]
async fn leverage_never_touches_the_risk_limit() {
    let (server, trader) = swap().await;
    Exchange::set_leverage(&*trader, SWAP, 10).await.unwrap();
    let cross = server.requests_to("POST", "/api/v2/changeCrossUserLeverage");
    assert_eq!(cross.len(), 1);
    assert_eq!(
        cross[0].json(),
        json!({ "symbol": "XBTUSDTM", "leverage": "10" })
    );
    trader.open_position(&entry(10)).await.unwrap();
    assert!(server
        .requests()
        .iter()
        .all(|r| !r.path.contains(RISK_LIMIT)));
}

fn entry(leverage: u32) -> EntryRequest {
    EntryRequest::new(SWAP, PositionSide::Long, dec("500"), leverage)
}

#[tokio::test]
async fn an_entry_sends_its_leverage_once() {
    let (server, trader) = swap().await;
    common::margin_mode(&server, "ISOLATED");
    trader.open_position(&entry(10)).await.unwrap();
    let sent = orders(&server, MarketType::Swap);
    assert_eq!(sent.len(), 1);
    let body = sent[0].json();
    assert_eq!(body["leverage"], json!(10));
    assert_eq!(body["marginMode"], "ISOLATED");
    // The size is what the money buys with the leverage, not leverage twice.
    let contracts = body["size"].as_i64().unwrap();
    let value = dec("48332.5") * dec("0.001") * rust_decimal::Decimal::from(contracts);
    assert!(value > dec("4800") && value <= dec("5000"), "{value}");
    assert!(server
        .requests_to("POST", "/api/v2/changeCrossUserLeverage")
        .is_empty());

    // With cross margin it is set once for the symbol instead.
    let (server, trader) = swap().await;
    trader.open_position(&entry(10)).await.unwrap();
    assert_eq!(
        server
            .requests_to("POST", "/api/v2/changeCrossUserLeverage")
            .len(),
        1
    );
    let sent = orders(&server, MarketType::Swap);
    assert_eq!(sent.len(), 1);
    assert!(sent[0].json().get("leverage").is_none());
}

/// What `set_leverage` keeps is gone after a restart, so an order can bring its
/// own.
#[tokio::test]
async fn an_order_on_isolated_margin_brings_its_own_leverage() {
    let (server, trader) = swap().await;
    common::margin_mode(&server, "ISOLATED");
    let market = |side| OrderRequest::market(SWAP, side, Amount::Base(dec("0.01")));
    let order = market(OrderSide::Buy).leverage(3);
    trader.place_order(&order).await.unwrap();
    Exchange::set_leverage(&*trader, SWAP, 10).await.unwrap();
    trader.place_order(&order).await.unwrap();
    trader.place_order(&market(OrderSide::Buy)).await.unwrap();
    // An order that closes needs none.
    let close = market(OrderSide::Sell).reduce_only(true).leverage(3);
    trader.place_order(&close).await.unwrap();
    let sent = orders(&server, MarketType::Swap);
    let sent: Vec<_> = sent
        .iter()
        .map(|sent| sent.json()["leverage"].clone())
        .collect();
    assert_eq!(sent, [json!(3), json!(3), json!(10), Value::Null]);
}

#[tokio::test]
async fn an_order_on_cross_margin_cannot_name_a_leverage() {
    let (server, trader) = swap().await;
    let order = OrderRequest::market(SWAP, OrderSide::Buy, Amount::Base(dec("0.01")));
    let error = trader.place_order(&order.leverage(3)).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidOrder, "{error}");
    assert!(error.message().contains("set_leverage"), "{error}");
    assert!(orders(&server, MarketType::Swap).is_empty());
}

/// The mode was changed elsewhere: the order is refused, read again and sent
/// with what the other mode takes.
#[tokio::test]
async fn a_leverage_is_not_dropped_when_the_margin_mode_turns_out_to_be_cross() {
    let (server, trader) = swap().await;
    common::margin_mode(&server, "ISOLATED");
    let order = OrderRequest::market(SWAP, OrderSide::Buy, Amount::Base(dec("0.01")));
    let order = order.leverage(3);
    trader.place_order(&order).await.unwrap();
    common::margin_mode(&server, "CROSS");
    server.on(
        "POST",
        "/api/v1/orders",
        refused("330005", "Margin mode mismatch"),
    );
    let error = trader.place_order(&order).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidOrder, "{error}");
    assert!(error.message().contains("set_leverage"), "{error}");
    assert_eq!(orders(&server, MarketType::Swap).len(), 2);
}

#[tokio::test]
async fn orders_are_counted_for_the_partner() {
    let partner = Partner::new("goodbroker", "goodbrokerND", "broker-key-1");
    let server = MockHttp::start().await;
    common::mount(&server, MarketType::Spot);
    server.on("POST", "/api/v1/hf/orders", common::created());
    let config = ExchangeConfig::new(MarketType::Spot)
        .http_host(server.url())
        .credentials(common::credentials());
    let named = config.clone().partner(partner.clone());
    assert!(!format!("{named:?}").contains("broker-key-1"));
    let order = OrderRequest::market(SPOT, OrderSide::Buy, Amount::Base(dec("0.01")));
    let trader = KucoinTrader::with_config(named).unwrap();
    trader.place_order(&order).await.unwrap();
    let request = &orders(&server, MarketType::Spot)[0];
    let header = |name: &str| request.header(name).unwrap_or_default().to_owned();
    let key = common::credentials().api_key.expose().to_owned();
    let signed = format!("{}goodbroker{key}", header("KC-API-TIMESTAMP"));
    let signature = tradersdk_core::utils::hmac_sign_base64("broker-key-1", &signed);
    assert_eq!(header("KC-API-PARTNER"), "goodbroker");
    assert_eq!(header("KC-BROKER-NAME"), "goodbrokerND");
    assert_eq!(header("KC-API-PARTNER-SIGN"), signature);
    assert_eq!(header("KC-API-PARTNER-VERIFY"), "true");

    // Public calls name nobody, and neither does a config without a partner.
    trader.ticker(SPOT).await.unwrap();
    let trader = KucoinTrader::with_config(config).unwrap();
    trader.place_order(&order).await.unwrap();
    let named = server.requests().into_iter();
    let named = named.filter(|request| request.header("KC-API-PARTNER").is_some());
    assert!(named
        .into_iter()
        .all(|request| request.header("KC-API-KEY").is_some()));
    let last = orders(&server, MarketType::Spot).pop().unwrap();
    assert!(last.header("KC-API-PARTNER").is_none());
}

#[tokio::test]
async fn a_leverage_that_cannot_be_applied_stops_the_entry() {
    let (server, trader) = swap().await;
    let error = trader.open_position(&entry(200)).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidOrder, "{error}");
    assert!(orders(&server, MarketType::Swap).is_empty());

    let (server, trader) = swap().await;
    let answer = refused("100001", "Leverage exceeds the limit.");
    server.on("POST", "/api/v2/changeCrossUserLeverage", answer);
    trader.open_position(&entry(10)).await.unwrap_err();
    assert!(orders(&server, MarketType::Swap).is_empty());
}

#[tokio::test]
async fn a_stop_loss_travels_with_the_entry() {
    let (server, trader) = swap().await;
    let mut request = entry(10);
    request.stop_loss_percent = Some(dec("2"));
    trader.open_position(&request).await.unwrap();
    assert!(orders(&server, MarketType::Swap).is_empty());
    let sent = server.requests_to("POST", "/api/v1/st-orders");
    assert_eq!(sent.len(), 1);
    let stop: rust_decimal::Decimal = dec(sent[0].json()["triggerStopDownPrice"].as_str().unwrap());
    assert!(stop > dec("47000") && stop < dec("48332"), "{stop}");
    assert!(sent[0].json().get("triggerStopUpPrice").is_none());

    // A refused protected entry is a refused entry: nothing else is sent.
    let (server, trader) = swap().await;
    server.on(
        "POST",
        "/api/v1/st-orders",
        refused("100001", "Bad stop price."),
    );
    let result = ExchangeTrader::execute_fast_entry(
        &*trader,
        SWAP,
        "long",
        500.0,
        10,
        None,
        Some(2.0),
        None,
    )
    .await;
    result.unwrap_err();
    assert!(orders(&server, MarketType::Swap).is_empty());
}

#[tokio::test]
async fn the_old_interface_reads_the_direction() {
    let (server, trader) = swap().await;
    ExchangeTrader::execute_fast_entry(&*trader, SWAP, "buy", 500.0, 1, None, None, None)
        .await
        .unwrap();
    assert_eq!(orders(&server, MarketType::Swap)[0].json()["side"], "buy");

    let (server, trader) = swap().await;
    ExchangeTrader::execute_fast_entry(&*trader, SWAP, "lnog", 500.0, 1, None, None, None)
        .await
        .unwrap_err();
    assert!(server.requests().is_empty());
}

#[tokio::test]
async fn a_changed_order_has_a_new_id() {
    let path = "/api/v1/hf/orders/alter";
    let (server, trader) = spot().await;
    let size = Some(dec("0.02"));
    let done = json!({ "newOrderId": "7310099", "clientOid": "mine-1" });
    server.on("POST", path, ok(done));
    for (id, field) in [
        (OrderId::Exchange("7310042".into()), "orderId"),
        (OrderId::Client("mine-1".into()), "clientOid"),
    ] {
        let edited = trader.edit_order(SPOT, &id, size, None).await.unwrap();
        assert_eq!(edited.order_id, "7310099");
        assert_eq!(edited.client_order_id.as_deref(), Some("mine-1"));
        let body = server.requests_to("POST", path).pop().unwrap().json();
        assert_eq!(body[field], id.as_str());
        assert_eq!(body["newSize"], "0.02");
        assert_eq!(body.get("newPrice"), None);
    }
    // The order may have another id now, and nobody knows which.
    let id = OrderId::Exchange("7310042".into());
    server.on("POST", path, ok(json!({ "clientOid": "mine-1" })));
    let error = trader.edit_order(SPOT, &id, size, None).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::OutcomeUnknown);
}

#[tokio::test]
async fn a_failed_cancel_is_an_error() {
    for answer in [
        Answer::text(500, "boom"),
        Answer::text(429, "<html>Too many requests</html>"),
        Answer::Drop,
    ] {
        let (server, trader) = swap().await;
        server.on("DELETE", "/api/v1/orders/7310042", answer.clone());
        let cancelled = ExchangeTrader::cancel_order(&*trader, SWAP, "7310042").await;
        assert!(cancelled.is_err(), "{answer:?}: {cancelled:?}");
    }
}

#[tokio::test]
async fn a_lost_answer_names_the_client_order_id() {
    let (server, trader) = swap().await;
    server.on("POST", "/api/v1/orders", Answer::Drop);
    let order = OrderRequest::market(SWAP, OrderSide::Buy, Amount::Base(dec("0.01")));
    let error = trader.place_order(&order).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::OutcomeUnknown);
    let sent = orders(&server, MarketType::Swap);
    assert_eq!(sent.len(), 1, "not repeated");
    let id = sent[0].json()["clientOid"].as_str().unwrap().to_owned();
    assert!(error.to_string().contains(&id), "{error}");
}

#[tokio::test]
async fn sizes_and_prices_keep_the_steps_of_the_market() {
    let (server, trader) = spot().await;
    buy(&trader, "ETH/USDT", "0.123456789").await.unwrap();
    assert_eq!(
        orders(&server, MarketType::Spot)[0].json()["size"],
        "0.1234567"
    );

    let (server, trader) = swap().await;
    let order = OrderRequest::limit(
        "SHIB/USDT:USDT",
        OrderSide::Buy,
        Amount::Base(dec("100000")),
        dec("0.0000123456"),
    );
    trader.place_order(&order).await.unwrap();
    let body = orders(&server, MarketType::Swap)[0].json();
    assert_eq!(body["price"], "0.000012345");
    assert_eq!(body["size"], json!(1));
}

fn position(side: &str, quantity: i32) -> Value {
    json!({ "symbol": "XBTUSDTM", "currentQty": quantity, "positionSide": side,
        "marginMode": "CROSS", "avgEntryPrice": 48000, "markPrice": 48100,
        "leverage": 10, "currentTimestamp": 1798106618957_i64 })
}

#[tokio::test]
async fn both_sides_of_a_hedged_position_are_closed() {
    let (server, trader) = swap().await;
    common::position_mode(&server, 1);
    let rows = json!([position("LONG", 10), position("SHORT", -4)]);
    server.on("GET", "/api/v1/positions", ok(rows));
    let closed = Exchange::close_position(&*trader, SWAP, None)
        .await
        .unwrap();
    assert_eq!(closed.len(), 2);
    let sent: Vec<Value> = orders(&server, MarketType::Swap)
        .iter()
        .map(Request::json)
        .collect();
    let find = |side: &str| {
        let found = sent.iter().find(|body| body["positionSide"] == side);
        found.unwrap_or_else(|| panic!("nothing for {side} in {sent:?}"))
    };
    assert_eq!(find("LONG")["side"], "sell");
    assert_eq!(find("LONG")["size"], json!(10));
    assert_eq!(find("SHORT")["side"], "buy");
    assert_eq!(find("SHORT")["size"], json!(4));
}

#[tokio::test]
async fn symbols_are_read_the_way_the_exchange_names_them() {
    let (_server, swap) = swap().await;
    for (symbol, native) in [
        ("BTC", "XBTUSDTM"),
        ("ATOM", "ATOMUSDTM"),
        (SWAP, "XBTUSDTM"),
        ("BTC/USDC", "XBTUSDCM"),
        ("BTC/USDC:USDC", "XBTUSDCM"),
        ("BTC/USD:BTC", "XBTUSDM"),
        ("XBTUSDTM", "XBTUSDTM"),
    ] {
        let found = swap.instrument(symbol).await;
        assert_eq!(found.unwrap().native, native, "{symbol}");
    }
    let (_server, spot) = spot().await;
    for (symbol, native) in [("BTC/USDC", "BTC-USDC"), ("ATOM", "ATOM-USDT")] {
        assert_eq!(spot.instrument(symbol).await.unwrap().native, native);
    }
}

#[tokio::test]
async fn no_price_is_an_error_and_nothing_is_entered() {
    let (server, trader) = swap().await;
    server.on("GET", "/api/v1/ticker", ok(Value::Null));
    let price = ExchangeTrader::get_current_price(&*trader, SWAP).await;
    assert!(price.is_err(), "{price:?}");
    ExchangeTrader::execute_fast_entry(&*trader, SWAP, "long", 500.0, 1, None, None, None)
        .await
        .unwrap_err();
    assert!(orders(&server, MarketType::Swap).is_empty());

    let (server, trader) = spot().await;
    server.on("GET", "/api/v1/market/orderbook/level1", ok(Value::Null));
    let price = ExchangeTrader::get_current_price(&*trader, SPOT).await;
    assert!(price.is_err(), "{price:?}");
}

#[tokio::test]
async fn the_spot_volume_of_a_day_counts_a_trade_once() {
    let (server, trader) = spot().await;
    let ticker = trader.ticker(SPOT).await.unwrap();
    // The exchange counts the buyer and the seller: 1200.5 and 58000000.
    assert_eq!(ticker.volume_24h, Some(dec("600.25")));
    assert_eq!(ticker.turnover_24h, Some(dec("29000000")));
    assert_eq!(ticker.open_24h, Some(dec("48000")));
    assert!(server.unexpected().is_empty());
}

#[tokio::test]
async fn the_futures_ticker_has_time_and_statistics() {
    let (server, trader) = swap().await;
    let ticker = trader.ticker(SWAP).await.unwrap();
    assert_eq!(ticker.ts_us, Some(1_798_106_618_957_000));
    assert_eq!(ticker.mark, Some(dec("48329.7")));
    // The exchange counts the buyer and the seller: 4708.2.
    assert_eq!(ticker.volume_24h, Some(dec("2354.1")));
    // Contracts of 0.001 coins.
    let interest = trader.open_interest(SWAP).await.unwrap();
    assert_eq!(interest.quantity, dec("14677.824"));
    assert!(server.unexpected().is_empty());
}

fn levels(count: usize) -> Value {
    let side = |sign: i64| -> Vec<Value> {
        (0..count as i64)
            .map(|step| json!([48000 + sign * (step + 1), 1000]))
            .collect()
    };
    json!({ "sequence": 1, "symbol": "XBTUSDTM", "bids": side(-1), "asks": side(1),
        "ts": 1798106618957000000_i64 })
}

#[tokio::test]
async fn futures_books_are_cut_to_the_depth() {
    let (server, trader) = swap().await;
    server.on("GET", "/api/v1/level2/depth20", ok(levels(20)));
    server.on("GET", "/api/v1/level2/depth100", ok(levels(100)));
    for depth in [5, 50] {
        let book = trader.order_book(SWAP, depth).await.unwrap();
        assert_eq!(book.bids.len(), depth as usize);
        assert_eq!(book.asks.len(), depth as usize);
        assert_eq!(book.bids[0].quantity, dec("1"), "in coins");
    }
}

#[tokio::test]
async fn a_silent_server_times_out() {
    // Connections are taken by the system and never answered.
    let silent = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", silent.local_addr().unwrap());
    let config = ExchangeConfig::new(MarketType::Spot).http_host(url);
    let trader = KucoinTrader::with_config(config).unwrap();
    let read = tokio::time::timeout(Duration::from_secs(120), trader.server_time_us()).await;
    let error = read.expect("the call ends by itself").unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Timeout, "{error}");
}

#[tokio::test]
async fn a_rate_limit_page_is_a_rate_limit() {
    let (server, trader) = swap().await;
    let page = Answer::text(429, "<html>Too many requests</html>");
    server.on("GET", "/api/v1/ticker", page);
    let error = trader.ticker(SWAP).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::RateLimited);
}

#[tokio::test]
async fn open_orders_are_read_to_the_last_page() {
    let (server, trader) = swap().await;
    server.on_fn("GET", "/api/v1/orders", |request| {
        let page = request.field("currentPage").unwrap_or_default();
        let mut row = futures_order("open", 10, 0, "0", false);
        row["id"] = json!(format!("page-{page}"));
        ok(json!({ "currentPage": page.parse::<u32>().unwrap(), "totalPage": 3, "items": [row] }))
    });
    server.on(
        "GET",
        "/api/v1/stopOrders",
        ok(json!({ "currentPage": 1, "totalPage": 0, "items": [] })),
    );
    let open = trader.open_orders(Some(SWAP)).await.unwrap();
    let ids: Vec<_> = open.iter().map(|order| order.order_id.as_str()).collect();
    assert_eq!(ids, ["page-1", "page-2", "page-3"]);
}

#[tokio::test]
async fn candles_longer_than_a_page_are_read_whole() {
    const MINUTE: i64 = 60_000;
    let (server, trader) = swap().await;
    let now = tradersdk_core::utils::timestamp_ms();
    let start = (now / MINUTE - 450) * MINUTE;
    server.on_fn("GET", "/api/v1/kline/query", move |request| {
        let from: i64 = request.field("from").unwrap().parse().unwrap();
        // The oldest 200 from there on, the last one as the next page starts.
        let first = (from + MINUTE - 1) / MINUTE * MINUTE;
        let rows: Vec<Value> = (0..200)
            .map(|step| first + step * MINUTE)
            .filter(|open| *open <= now)
            .map(|open| json!([open, 1, 2, 0.5, 1.5, 7, 10]))
            .collect();
        ok(Value::Array(rows))
    });
    let candles = trader
        .candles(SWAP, Interval::M1, Some(start * 1_000), 1_000)
        .await
        .unwrap();
    assert_eq!(candles.len(), 451);
    assert!(candles
        .windows(2)
        .all(|two| two[1].open_us - two[0].open_us == MINUTE * 1_000));
    assert_eq!(server.requests_to("GET", "/api/v1/kline/query").len(), 3);
}

#[tokio::test]
async fn contracts_have_no_candles_of_six_hours() {
    let (server, trader) = swap().await;
    let asked = server.requests_to("GET", "/api/v1/kline/query").len();
    let error = trader.candles(SWAP, Interval::H6, None, 10).await;
    assert_eq!(error.unwrap_err().kind(), ErrorKind::Unsupported);
    assert_eq!(
        server.requests_to("GET", "/api/v1/kline/query").len(),
        asked
    );
}

/// Spot takes a start of 0 for none, and without a start it gives 100 candles.
#[tokio::test]
async fn spot_candles_are_read_page_by_page() {
    const MINUTE: i64 = 60;
    let (server, trader) = spot().await;
    let last = tradersdk_core::utils::timestamp_ms() / 60_000 * MINUTE;
    let first = last - 4_999 * MINUTE;
    server.on_fn("GET", "/api/v1/market/candles", move |request| {
        let number = |name| request.field(name).map(|v| v.parse::<i64>().unwrap());
        let start = number("startAt").filter(|start| *start > 0);
        let most = if start.is_some() { 1_500 } else { 100 };
        let end = number("endAt").map_or(last, |end| end.min(last)) / MINUTE * MINUTE;
        // Newest first.
        let rows: Vec<Value> = (0..most)
            .map(|step| end - step * MINUTE)
            .take_while(|open| *open >= start.unwrap_or(0).max(first))
            .map(|open| json!([open.to_string(), "1", "1.5", "2", "0.5", "7", "10"]))
            .collect();
        ok(Value::Array(rows))
    });
    let read = |since: Option<i64>, limit: u32| {
        let trader = trader.clone();
        async move {
            let candles = trader.candles(SPOT, Interval::M1, since, limit);
            let times = candles.await.unwrap().into_iter().map(|c| c.open_us);
            times.map(|time| time / 1_000_000).collect::<Vec<_>>()
        }
    };
    for limit in [5, 100, 101, 3_200] {
        let expected: Vec<_> = (1 - limit..=0).map(|step| last + step * MINUTE).collect();
        assert_eq!(read(None, limit as u32).await, expected);
    }
    for since in [0, first] {
        let expected: Vec<_> = (0..2_000).map(|step| first + step * MINUTE).collect();
        assert_eq!(read(Some(since * 1_000_000), 2_000).await, expected);
    }
}

#[tokio::test]
async fn a_margin_mode_changed_elsewhere_is_read_again() {
    let (server, trader) = swap().await;
    server.on_each(
        "POST",
        "/api/v1/orders",
        vec![
            refused(
                "330005",
                "The order's margin mode does not match the selected one.",
            ),
            common::created(),
        ],
    );
    server.on_each(
        "GET",
        "/api/v2/position/getMarginMode",
        vec![
            ok(json!({ "marginMode": "CROSS" })),
            ok(json!({ "marginMode": "ISOLATED" })),
        ],
    );
    buy(&trader, SWAP, "0.01").await.unwrap();
    let sent = orders(&server, MarketType::Swap);
    assert_eq!(sent.len(), 2);
    assert_eq!(sent[1].json()["marginMode"], "ISOLATED");
    assert_eq!(sent[0].json()["clientOid"], sent[1].json()["clientOid"]);
}

#[tokio::test]
async fn an_inverse_turnover_is_in_the_quote_currency() {
    let (server, trader) = swap().await;
    server.on(
        "GET",
        "/api/v1/contracts/XBTUSDM",
        ok(
            json!({ "symbol": "XBTUSDM", "markPrice": 48000, "indexPrice": 48000,
            "volumeOf24h": 3817270, "turnoverOf24h": 80.5, "openInterest": "46133194" }),
        ),
    );
    let ticker = trader.ticker("BTC/USD:BTC").await.unwrap();
    assert_eq!(ticker.volume_24h, Some(dec("1908635")));
    assert_eq!(ticker.turnover_24h, Some(dec("1908635")));
}
