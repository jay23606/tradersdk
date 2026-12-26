//! One test for each "Done when" of the issues the adapter closes.

mod common;

use common::*;
use serde_json::{json, Value};
use std::time::{Duration, Instant};
use tradersdk_core::exchange::{
    Amount, EntryRequest, ErrorKind, Exchange, ExchangeConfig, ExitTrigger, MarketType, OrderId,
    OrderRequest, OrderSide, OrderStatus, OrderType, PositionSide, TimeInForce,
};
use tradersdk_core::traits::ExchangeTrader;
use tradersdk_okx::OkxTrader;
use tradersdk_testkit::{credentials, Answer, MockHttp};

/// The body of the only request to a path.
fn sent(server: &MockHttp, path: &str) -> Value {
    let requests = server.requests_to("POST", path);
    assert_eq!(requests.len(), 1, "{path}: {requests:?}");
    requests[0].json()
}

fn no_orders(server: &MockHttp) {
    for path in [ORDER, ALGO_ORDER] {
        let requests = server.requests_to("POST", path);
        assert!(requests.is_empty(), "{requests:?}");
    }
}

async fn accepting(market: MarketType) -> (MockHttp, OkxTrader) {
    let (server, okx) = okx(market).await;
    server.on("POST", ORDER, done("1"));
    server.on("POST", ALGO_ORDER, done("2"));
    (server, okx)
}

fn market_order(symbol: &str, side: OrderSide, size: &str) -> OrderRequest {
    OrderRequest::market(symbol, side, Amount::Base(d(size)))
}

#[tokio::test]
async fn sizes_are_sent_in_contracts() {
    for (symbol, size, contracts) in [
        (SWAP, "0.5", "50"),
        ("DOGE/USDT:USDT", "5000", "5"),
        // Lots of 0.01 contracts: rounded down.
        (SWAP, "0.021379", "2.13"),
    ] {
        let (server, okx) = accepting(MarketType::Swap).await;
        let order = market_order(symbol, OrderSide::Buy, size);
        okx.place_order(&order).await.unwrap();
        assert_eq!(sent(&server, ORDER)["sz"], contracts, "{size} of {symbol}");
    }
}

#[tokio::test]
async fn a_small_price_is_sent_as_it_is() {
    let (server, okx) = accepting(MarketType::Swap).await;
    let order = OrderRequest::limit(
        "PEPE/USDT:USDT",
        OrderSide::Buy,
        Amount::Base(d("21370000")),
        d("0.0000041234"),
    );
    okx.place_order(&order).await.unwrap();
    let body = sent(&server, ORDER);
    assert_eq!(body["px"], "0.0000041234");
    // 2.137 contracts, in lots of 0.1.
    assert_eq!(body["sz"], "2.1");
}

#[tokio::test]
async fn a_spot_market_buy_is_sized_in_the_base_coin() {
    let (server, okx) = accepting(MarketType::Spot).await;
    let order = market_order(SPOT, OrderSide::Buy, "0.01");
    okx.place_order(&order).await.unwrap();
    let body = sent(&server, ORDER);
    assert_eq!(body["tgtCcy"], "base_ccy");
    assert_eq!(body["sz"], "0.01");
}

#[tokio::test]
async fn closing_in_hedge_mode_names_the_position() {
    let (server, okx) = accepting(MarketType::Swap).await;
    let hedged = ok(account_config("long_short_mode"));
    server.on("GET", "/api/v5/account/config", hedged);
    let rows = json!([position("long", "cross", "5")]);
    server.on("GET", "/api/v5/account/positions", ok(rows));
    Exchange::close_position(&okx, SWAP, Some(PositionSide::Long))
        .await
        .unwrap();
    let body = sent(&server, ORDER);
    assert_eq!(body["side"], "sell");
    assert_eq!(body["posSide"], "long");
    assert_eq!(body["sz"], "5");
}

#[tokio::test]
async fn closing_in_net_mode_only_reduces() {
    let (server, okx) = accepting(MarketType::Swap).await;
    let rows = json!([position("net", "isolated", "-5")]);
    server.on("GET", "/api/v5/account/positions", ok(rows));
    Exchange::close_position(&okx, SWAP, None).await.unwrap();
    let body = sent(&server, ORDER);
    assert_eq!(body["side"], "buy");
    assert_eq!(body.get("posSide"), None);
    assert_eq!(body["reduceOnly"], true);
    // Five contracts held, five sent: converted once.
    assert_eq!(body["sz"], "5");
    assert_eq!(body["tdMode"], "isolated");
}

#[tokio::test]
async fn every_position_is_closed_and_errors_are_not_an_empty_account() {
    let (server, okx) = accepting(MarketType::Swap).await;
    let hedged = ok(account_config("long_short_mode"));
    server.on("GET", "/api/v5/account/config", hedged);
    let rows = json!([
        position("short", "cross", "0"),
        position("long", "isolated", "5"),
        position("short", "cross", "3"),
    ]);
    server.on("GET", "/api/v5/account/positions", ok(rows));
    let closed = Exchange::close_position(&okx, SWAP, None).await.unwrap();
    assert_eq!(closed.len(), 2);
    let bodies: Vec<Value> = server
        .requests_to("POST", ORDER)
        .iter()
        .map(|request| request.json())
        .collect();
    assert_eq!(bodies.len(), 2);
    assert_eq!(bodies[0]["tdMode"], "isolated");
    assert_eq!(bodies[0]["posSide"], "long");
    assert_eq!(bodies[1]["tdMode"], "cross");
    assert_eq!(bodies[1]["posSide"], "short");

    let failed = refused("50113", "Invalid Sign");
    server.on("GET", "/api/v5/account/positions", failed);
    let error = Exchange::close_position(&okx, SWAP, None)
        .await
        .unwrap_err();
    assert_eq!(error.code(), Some("50113"));
    assert_eq!(server.requests_to("POST", ORDER).len(), 2);
}

#[tokio::test]
async fn a_lost_answer_is_not_a_refusal() {
    let (server, okx) = okx(MarketType::Swap).await;
    server.on("POST", ORDER, Answer::Drop);
    let order = market_order(SWAP, OrderSide::Buy, "0.05");
    let error = okx.place_order(&order).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::OutcomeUnknown);
    let id = error.client_order_id().unwrap();
    assert_eq!(sent(&server, ORDER)["clOrdId"], id);
}

#[tokio::test]
async fn exits_travel_with_the_entry() {
    for (side, take_profit, stop) in [
        (OrderSide::Buy, "52000", "45000"),
        (OrderSide::Sell, "45000", "52000"),
    ] {
        let (server, okx) = accepting(MarketType::Swap).await;
        let order = market_order(SWAP, side, "0.05")
            .take_profit(ExitTrigger::market(d(take_profit)))
            .stop_loss(ExitTrigger::market(d(stop)));
        okx.place_order(&order).await.unwrap();
        let exits = &sent(&server, ORDER)["attachAlgoOrds"];
        assert_eq!(exits.as_array().unwrap().len(), 1);
        assert_eq!(exits[0]["tpTriggerPx"], take_profit);
        assert_eq!(exits[0]["slTriggerPx"], stop);
        assert_eq!(exits[0]["tpOrdPx"], "-1");
        assert_eq!(exits[0]["slOrdPx"], "-1");
    }
}

#[tokio::test]
async fn exits_that_okx_cannot_take_stop_the_order() {
    let (server, okx) = accepting(MarketType::Spot).await;
    let order =
        market_order(SPOT, OrderSide::Buy, "0.01").stop_loss(ExitTrigger::market(d("45000")));
    let error = okx.place_order(&order).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidOrder);
    no_orders(&server);
}

#[tokio::test]
async fn an_entry_without_its_leverage_is_not_made() {
    let (server, okx) = accepting(MarketType::Swap).await;
    let failed = refused("59000", "Setting failed. Cancel any open orders first.");
    server.on("POST", "/api/v5/account/set-leverage", failed);
    let error = Exchange::set_leverage(&okx, SWAP, 20).await.unwrap_err();
    assert_eq!(error.code(), Some("59000"));
    let entry = EntryRequest::new(SWAP, PositionSide::Long, d("500"), 20);
    let error = Exchange::open_position(&okx, &entry).await.unwrap_err();
    assert_eq!(error.code(), Some("59000"));
    no_orders(&server);
}

#[tokio::test]
async fn a_direction_with_a_typo_opens_nothing() {
    let (server, okx) = accepting(MarketType::Swap).await;
    let answer =
        ExchangeTrader::execute_fast_entry(&okx, SWAP, "lnog", 100.0, 1, None, None, None).await;
    assert!(answer.is_err(), "{answer:?}");
    no_orders(&server);
}

#[tokio::test]
async fn a_symbol_is_never_turned_into_another() {
    for (market, symbol, native) in [
        (MarketType::Spot, "BTC/USDC", "BTC-USDC"),
        (MarketType::Swap, "BTC/USD:BTC", "BTC-USD-SWAP"),
        (MarketType::Spot, "BTCUSDC", "BTC-USDC"),
    ] {
        let (_server, okx) = okx(market).await;
        let found = okx.instrument(symbol).await.unwrap();
        assert_eq!(found.native, native, "{symbol}");
    }
    // OKX lists no USDC swap: the USDT one is not taken instead.
    let (_server, swap) = okx(MarketType::Swap).await;
    let error = swap.instrument("BTC/USDC:USDC").await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::SymbolNotFound);
    let (server, okx) = accepting(MarketType::Spot).await;
    for symbol in [SWAP, "BTC-USDT-SWAP", "BTC/EUR"] {
        let order = market_order(symbol, OrderSide::Buy, "0.01");
        let error = okx.place_order(&order).await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::SymbolNotFound, "{symbol}");
    }
    no_orders(&server);
}

#[tokio::test]
async fn a_missing_order_is_an_error() {
    let (server, okx) = okx(MarketType::Swap).await;
    server.on("GET", ORDER, refused("51603", "Order does not exist"));
    let id = OrderId::Exchange("7".into());
    let error = okx.order(SWAP, &id).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::OrderNotFound);
    server.on("GET", ORDER, ok(json!([])));
    let error = okx.order(SWAP, &id).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::OrderNotFound);
}

#[tokio::test]
async fn the_filled_size_is_the_accumulated_one() {
    let (server, okx) = okx(MarketType::Swap).await;
    let mut row = order("7", "partially_filled");
    row["sz"] = json!("10");
    row["accFillSz"] = json!("7");
    row["fillSz"] = json!("2");
    row["fee"] = json!("-0.07");
    row["fillFee"] = json!("-0.02");
    server.on("GET", ORDER, ok(json!([row])));
    let found = okx.order(SWAP, &OrderId::Exchange("7".into())).await;
    let found = found.unwrap();
    assert_eq!(found.quantity, Some(d("0.1")));
    assert_eq!(found.filled, d("0.07"));
    assert_eq!(found.remaining(), Some(d("0.03")));
    assert_eq!(found.fee.unwrap().amount, d("0.07"));
}

#[tokio::test]
async fn states_types_and_flags_are_read() {
    let (server, okx) = okx(MarketType::Swap).await;
    for (order_type, lives, state, status) in [
        (
            "post_only",
            TimeInForce::PostOnly,
            "mmp_canceled",
            OrderStatus::Cancelled,
        ),
        ("ioc", TimeInForce::IOC, "canceled", OrderStatus::Cancelled),
        ("fok", TimeInForce::FOK, "filled", OrderStatus::Filled),
    ] {
        let mut row = order("7", state);
        row["ordType"] = json!(order_type);
        row["reduceOnly"] = json!("true");
        server.on("GET", ORDER, ok(json!([row])));
        let found = okx.order(SWAP, &OrderId::Exchange("7".into())).await;
        let found = found.unwrap();
        assert_eq!(found.status, status);
        assert_eq!(found.order_type, Some(OrderType::Limit), "{order_type}");
        assert_eq!(found.time_in_force, Some(lives), "{order_type}");
        assert!(found.reduce_only);
    }
}

#[tokio::test]
async fn the_reason_of_a_refusal_is_kept() {
    let (server, okx) = okx(MarketType::Swap).await;
    let reason = "Order failed. Insufficient USDT margin in account.";
    server.on("POST", ORDER, refused_row("51008", reason));
    let order = market_order(SWAP, OrderSide::Buy, "0.05");
    let error = okx.place_order(&order).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InsufficientFunds);
    assert_eq!(error.code(), Some("51008"));
    assert!(error.to_string().contains(reason), "{error}");
}

/// Every read of the adapter, with the path it asks.
async fn read(okx: &OkxTrader, call: usize) -> Result<(), tradersdk_core::ExchangeError> {
    let id = OrderId::Exchange("7".into());
    match call {
        0 => okx.server_time_us().await.map(drop),
        1 => okx.ticker(SWAP).await.map(drop),
        2 => okx.order_book(SWAP, 5).await.map(drop),
        3 => okx
            .candles(SWAP, "1h".parse().unwrap(), None, 5)
            .await
            .map(drop),
        4 => okx.public_trades(SWAP, 5).await.map(drop),
        5 => okx.funding_rate(SWAP).await.map(drop),
        6 => okx.funding_history(SWAP, None, 5).await.map(drop),
        7 => okx.open_interest(SWAP).await.map(drop),
        8 => okx.balances().await.map(drop),
        9 => okx.positions(None).await.map(drop),
        10 => okx.order(SWAP, &id).await.map(drop),
        11 => okx.open_orders(None).await.map(drop),
        12 => okx.order_history(None, None, 5).await.map(drop),
        13 => okx.fills(None, None, 5).await.map(drop),
        14 => Exchange::cancel_order(okx, SWAP, &id).await,
        _ => okx.cancel_all_orders(None).await,
    }
}

#[tokio::test]
async fn every_call_reports_a_refusal() {
    for (answer, kind, code, wait) in [
        (
            refused("50113", "Invalid Sign").with_status(401),
            ErrorKind::Authentication,
            "50113",
            None,
        ),
        (
            // The core answers HTTP 429 itself and keeps the code of OKX.
            refused("50011", "Too Many Requests")
                .with_status(429)
                .with_header("retry-after", "7"),
            ErrorKind::RateLimited,
            "50011",
            Some(Duration::from_secs(7)),
        ),
        (
            refused("50011", "Too Many Requests"),
            ErrorKind::RateLimited,
            "50011",
            None,
        ),
        (
            refused("51001", "Instrument ID does not exist"),
            ErrorKind::SymbolNotFound,
            "51001",
            None,
        ),
    ] {
        for call in 0..16 {
            // A fresh trader: a rate limit would hold back the next call.
            let (server, okx) = okx(MarketType::Swap).await;
            okx.instruments().await.unwrap();
            // The open orders are two requests at once: only one of them fails.
            server.on("GET", "/api/v5/trade/*", ok(json!([])));
            server.fail_next(answer.clone());
            let error = read(&okx, call).await.unwrap_err();
            assert_eq!(error.kind(), kind, "call {call}: {error}");
            assert_eq!(error.code(), Some(code), "call {call}");
            if wait.is_some() {
                assert_eq!(error.retry_after(), wait, "call {call}");
            }
        }
    }
}

#[tokio::test]
async fn sizes_from_contracts_are_in_coins() {
    let (server, okx) = okx(MarketType::Swap).await;
    let ticker = okx.ticker(SWAP).await.unwrap();
    // 12242741.08 contracts of 0.01 BTC.
    assert_eq!(ticker.volume_24h, Some(d("122427.4108")));
    // The mark price and the index come from two more requests.
    assert_eq!(
        (ticker.mark, ticker.index),
        (Some(d("48250.1")), Some(d("48271.6")))
    );
    let asked = |path| server.requests_to("GET", path)[0].clone();
    let mark = asked("/api/v5/public/mark-price");
    assert_eq!(mark.field("instId").as_deref(), Some("BTC-USDT-SWAP"));
    assert_eq!(mark.field("instType").as_deref(), Some("SWAP"));
    let index = asked("/api/v5/market/index-tickers");
    assert_eq!(index.field("instId").as_deref(), Some("BTC-USDT"));
    let book = Answer::json(recorded("books"));
    server.on("GET", "/api/v5/market/books", book);
    let interest = Answer::json(recorded("open_interest"));
    server.on("GET", "/api/v5/public/open-interest", interest);
    let book = okx.order_book(SWAP, 5).await.unwrap();
    let raw = &recorded("books")["data"][0]["bids"][0];
    let contracts = d(raw[1].as_str().unwrap());
    assert_eq!(book.bids[0].quantity, contracts * d("0.01"));
    let interest = okx.open_interest(SWAP).await.unwrap();
    assert_eq!(interest.quantity, d("33038.1405000001789"));
}

#[tokio::test]
async fn the_next_funding_is_the_nearest_one() {
    let (server, okx) = okx(MarketType::Swap).await;
    let funding = Answer::json(recorded("funding"));
    server.on("GET", "/api/v5/public/funding-rate", funding);
    let rate = okx.funding_rate(SWAP).await.unwrap();
    assert_eq!(rate.funding_us, 1_798_128_000_000_000);
    assert_eq!(rate.interval_us, Some(28_800_000_000));
}

#[tokio::test]
async fn balances_have_every_coin_and_what_is_free() {
    let (server, okx) = okx(MarketType::Swap).await;
    let wallet = json!([{"totalEq": "5100", "availEq": "2000", "details": [
        {"ccy": "USDT", "cashBal": "100", "eq": "100", "availBal": "40", "availEq": "40"},
        {"ccy": "BTC", "cashBal": "0.1", "eq": "0.1", "availBal": "0.1", "availEq": ""},
    ]}]);
    server.on("GET", "/api/v5/account/balance", ok(wallet));
    let balances = okx.balances().await.unwrap();
    assert_eq!(balances.assets.len(), 2);
    let usdt = balances.asset("USDT").unwrap();
    assert_eq!((usdt.total, usdt.available), (d("100"), d("40")));
    let btc = balances.asset("BTC").unwrap();
    assert_eq!((btc.total, btc.available), (d("0.1"), d("0.1")));
    assert_eq!(balances.equity, Some(d("5100")));
    assert_eq!(balances.available, Some(d("2000")));
}

#[tokio::test]
async fn open_interest_history_is_real_or_an_error() {
    let (server, okx) = okx(MarketType::Swap).await;
    let history = Answer::json(recorded("open_interest_history"));
    let path = "/api/v5/rubik/stat/contracts/open-interest-history";
    server.on("GET", path, history);
    let interval = "1m".parse().unwrap();
    let error = okx.open_interest_history(SWAP, interval, None, 3).await;
    assert_eq!(error.unwrap_err().kind(), ErrorKind::Unsupported);
    let interval = "1h".parse().unwrap();
    let found = okx.open_interest_history(SWAP, interval, None, 3).await;
    let found = found.unwrap();
    assert_eq!(found.len(), 3);
    let rows = recorded("open_interest_history");
    let newest = &rows["data"][0];
    let coins = d(newest[1].as_str().unwrap()) * d("0.01");
    assert_eq!(found[2].quantity, coins);
    assert!(found[0].ts_us < found[2].ts_us);
}

#[tokio::test]
async fn a_silent_server_does_not_hang_a_call() {
    // The connection is accepted by the system and never answered.
    let silent = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = format!("http://{}", silent.local_addr().unwrap());
    let server = MockHttp::start().await;
    mount(&server, MarketType::Swap);
    let config = ExchangeConfig::new(MarketType::Swap)
        .credentials(credentials())
        .http_host(address);
    let okx = OkxTrader::with_config(config).unwrap();
    let started = Instant::now();
    let id = OrderId::Exchange("7".into());
    let cancel = tokio::time::timeout(
        Duration::from_secs(90),
        Exchange::cancel_order(&okx, SWAP, &id),
    );
    let error = cancel.await.expect("the call ends").unwrap_err();
    assert!(
        matches!(error.kind(), ErrorKind::Timeout | ErrorKind::Network),
        "{error}"
    );
    assert!(started.elapsed() < Duration::from_secs(60));
}
