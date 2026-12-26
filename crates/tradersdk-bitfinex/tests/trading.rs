//! Orders and positions.

mod common;

use common::{
    accepted, bitfinex, config, d, error, mount, note, signed_in, Row, SPOT, SPOT_NATIVE, SWAP,
    SWAP_NATIVE,
};
use serde_json::{json, Value};
use tradersdk_bitfinex::BitfinexTrader;
use tradersdk_core::exchange::*;
use tradersdk_testkit::{credentials, Answer, Logs, MockHttp, MockWs, Request};

const SUBMIT: &str = "/v2/auth/w/order/submit";
const UPDATE: &str = "/v2/auth/w/order/update";

fn buy() -> OrderRequest {
    OrderRequest::limit(SWAP, OrderSide::Buy, Amount::Base(d("0.05")), d("47001"))
}

fn writes(server: &MockHttp) -> Vec<Request> {
    let mut sent = server.requests();
    sent.retain(|request| request.path.starts_with("/v2/auth/w/"));
    sent
}

async fn with_socket(server: &MockHttp, ws: &MockWs) -> BitfinexTrader {
    let config = config(MarketType::Swap, server).ws_host(ws.url());
    let trader = BitfinexTrader::with_config(config).unwrap();
    trader.connect_orders().await.unwrap();
    trader
}

#[tokio::test]
async fn an_accepted_order_is_told_on_a_connection_without_a_filter() {
    let server = MockHttp::start().await;
    mount(&server, MarketType::Swap);
    // Notifications are a category of their own: a filter that does not name
    // them leaves a request without its answer.
    let told = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(true));
    let ws = MockWs::start(move |message| {
        use std::sync::atomic::Ordering::SeqCst;
        if message["event"] == "auth" {
            let filter = message.get("filter").map(Value::to_string);
            told.store(filter.is_none_or(|f| f.contains("notify")), SeqCst);
            return vec![signed_in()];
        }
        if message[1] != "on" {
            return Vec::new();
        }
        let row = Row {
            cid: message[3]["cid"].as_i64().unwrap(),
            ..Row::default()
        }
        .json();
        let mut frames = Vec::new();
        if told.load(SeqCst) {
            frames.push(json!([0, "n", note("on-req", row.clone())]));
        }
        frames.push(json!([0, "on", row]));
        frames
    })
    .await;
    let trader = with_socket(&server, &ws).await;
    let ack = trader.place_order(&buy()).await.unwrap();
    assert_eq!(ack.order_id, "7310042");
    assert!(writes(&server).is_empty(), "the order went over HTTP");
}

#[tokio::test]
async fn a_connection_lost_after_an_order_leaves_its_outcome_unknown() {
    let server = MockHttp::start().await;
    mount(&server, MarketType::Swap);
    let ws = MockWs::start(|message| match message["event"] == "auth" {
        true => vec![signed_in()],
        false => Vec::new(),
    })
    .await;
    let trader = with_socket(&server, &ws).await;
    let order = buy().client_order_id("4242");
    let (result, ()) = tokio::join!(trader.place_order(&order), async {
        ws.until("the order", |ws| ws.frames().iter().any(|f| f[1] == "on"))
            .await;
        ws.disconnect();
    });
    let error = result.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::OutcomeUnknown, "{error}");
    assert_eq!(error.client_order_id(), Some("4242"));
    assert!(
        writes(&server).is_empty(),
        "the order was sent a second time"
    );
}

#[tokio::test]
async fn another_cancel_that_succeeded_does_not_answer_a_refused_one() {
    let server = MockHttp::start().await;
    mount(&server, MarketType::Swap);
    let ws = MockWs::start(|message| {
        if message["event"] == "auth" {
            return vec![signed_in()];
        }
        if message[1] != "oc" {
            return Vec::new();
        }
        let other = Row {
            id: 1,
            cid: 2,
            status: "CANCELED".into(),
            ..Row::default()
        };
        let mut asked = vec![Value::Null; 32];
        asked[0] = message[3]["id"].clone();
        let failure = common::failure("oc-req", json!(asked), 10020, "Order not found.");
        vec![
            json!([0, "n", note("oc-req", other.json())]),
            json!([0, "oc", other.json()]),
            json!([0, "n", failure]),
        ]
    })
    .await;
    let trader = with_socket(&server, &ws).await;
    let id = OrderId::Exchange("7310042".into());
    let error = trader.cancel_order(SWAP, &id).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::OrderNotFound, "{error}");
}

#[tokio::test]
async fn a_contract_order_names_the_perpetual_and_the_leverage() {
    let (server, trader) = bitfinex(MarketType::Swap).await;
    server.on_fn("POST", SUBMIT, accepted);
    trader.set_leverage(SWAP, 5).await.unwrap();
    // The exchange's own name is taken as it is.
    // "BTCUSDT" is read as the perpetual on a contract account.
    for symbol in [SWAP, SWAP_NATIVE, "BTCUSDT"] {
        let order = OrderRequest::market(symbol, OrderSide::Buy, Amount::Base(d("0.05")));
        let ack = trader.place_order(&order).await.unwrap();
        assert_eq!(ack.status, OrderStatus::New);
    }
    for request in writes(&server) {
        let body = request.json();
        assert_eq!(body["symbol"], SWAP_NATIVE);
        assert_eq!(body["type"], "MARKET");
        assert_eq!(body["amount"], "0.05");
        assert_eq!(body["lev"], 5);
        assert!(body.get("price").is_none(), "{body}");
    }
    assert_eq!(writes(&server).len(), 3);
    let order = OrderRequest::market("DOGEBTC9", OrderSide::Buy, Amount::Base(d("0.05")));
    let error = trader.place_order(&order).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::SymbolNotFound, "{error}");
    assert_eq!(writes(&server).len(), 3);
}

/// What `set_leverage` keeps is gone after a restart, so an order can bring its
/// own.
#[tokio::test]
async fn an_order_brings_its_own_leverage() {
    let (server, trader) = bitfinex(MarketType::Swap).await;
    server.on_fn("POST", SUBMIT, accepted);
    let market = || OrderRequest::market(SWAP, OrderSide::Buy, Amount::Base(d("0.05")));
    trader.place_order(&market().leverage(3)).await.unwrap();
    trader.set_leverage(SWAP, 20).await.unwrap();
    trader.place_order(&market().leverage(4)).await.unwrap();
    trader.place_order(&market()).await.unwrap();
    let sent = writes(&server);
    let sent: Vec<Value> = sent.iter().map(|sent| sent.json()["lev"].clone()).collect();
    assert_eq!(sent, [json!(3), json!(4), json!(20)]);

    for leverage in [0, 101] {
        let order = market().leverage(leverage);
        let error = trader.place_order(&order).await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidOrder, "{error}");
    }
    assert_eq!(writes(&server).len(), 3);
}

#[tokio::test]
async fn paper_trading_never_sends_a_live_symbol() {
    let server = MockHttp::start().await;
    mount(&server, MarketType::Swap);
    server.on_fn("POST", SUBMIT, accepted);
    let config = config(MarketType::Swap, &server).testnet(true);
    let trader = BitfinexTrader::with_config(config).unwrap();
    let market = |symbol| OrderRequest::market(symbol, OrderSide::Buy, Amount::Base(d("0.05")));
    let error = trader.place_order(&market(SWAP_NATIVE)).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::SymbolNotFound, "{error}");
    assert!(writes(&server).is_empty());
    // The common name of a pair means its paper twin here.
    trader.place_order(&market(SWAP)).await.unwrap();
    assert_eq!(writes(&server)[0].json()["symbol"], "tTESTBTCF0:TESTUSDTF0");
}

#[tokio::test]
async fn a_reduce_only_order_has_the_flag_and_spot_refuses_it() {
    let (server, trader) = bitfinex(MarketType::Swap).await;
    server.on_fn("POST", SUBMIT, accepted);
    let order = OrderRequest::market(SWAP, OrderSide::Sell, Amount::Base(d("0.05")));
    trader.place_order(&order.reduce_only(true)).await.unwrap();
    let body = writes(&server)[0].json();
    assert_eq!(body["flags"], 1024);
    assert_eq!(body["amount"], "-0.05");

    let (server, trader) = bitfinex(MarketType::Spot).await;
    let order = OrderRequest::market(SPOT, OrderSide::Sell, Amount::Base(d("0.05")));
    let error = trader
        .place_order(&order.reduce_only(true))
        .await
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidOrder, "{error}");
    assert!(writes(&server).is_empty());
}

#[tokio::test]
async fn an_entry_sends_its_stop_or_nothing_at_all() {
    let (server, trader) = bitfinex(MarketType::Swap).await;
    server.on_fn("POST", SUBMIT, accepted);
    let mut entry = EntryRequest::new(SWAP, PositionSide::Long, d("100"), 5);
    entry.reference_price = Some(d("47000"));
    entry.stop_loss_percent = Some(d("1"));
    let ack = trader.open_position(&entry).await.unwrap();
    assert!(matches!(ack.stop_loss, ExitLeg::Placed { .. }), "{ack:?}");
    let sent: Vec<Value> = writes(&server).iter().map(Request::json).collect();
    assert_eq!(sent.len(), 2, "{sent:?}");
    assert_eq!(sent[0]["type"], "MARKET");
    assert_eq!(sent[0]["lev"], 5);
    assert_eq!(sent[1]["type"], "STOP");
    assert_eq!(sent[1]["price"], "46530");
    assert_eq!(sent[1]["flags"], 1024);
    assert!(sent[1]["amount"].as_str().unwrap().starts_with('-'));

    // There is no take-profit order, so the entry must not go without it.
    entry.take_profit_percent = Some(d("1"));
    let error = trader.open_position(&entry).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Unsupported, "{error}");
    assert_eq!(writes(&server).len(), 2);
}

#[tokio::test]
async fn closing_a_position_sends_the_opposite_reduce_only_order() {
    let (server, trader) = bitfinex(MarketType::Swap).await;
    server.on_fn("POST", SUBMIT, accepted);
    let row = json!([
        SWAP_NATIVE,
        "ACTIVE",
        -0.3,
        47000,
        0,
        0,
        -1.5,
        -0.1,
        51000,
        5,
        null,
        12,
        common::NOW_MS,
        common::NOW_MS,
        null,
        1,
        null,
        2820,
        70,
        null
    ]);
    server.on("POST", "/v2/auth/r/positions", Answer::json(json!([row])));
    let closed = trader.close_position(SWAP, None).await.unwrap();
    assert_eq!(closed.len(), 1);
    assert_eq!(closed[0].side, PositionSide::Short);
    assert!(closed[0].result.is_ok(), "{closed:?}");
    let body = writes(&server)[0].json();
    assert_eq!(body["type"], "MARKET");
    assert_eq!(body["amount"], "0.3");
    assert_eq!(body["flags"], 1024);

    let position = &trader.positions(Some(SWAP)).await.unwrap()[0];
    assert_eq!(position.quantity, d("0.3"));
    assert_eq!(position.entry_price, Some(d("47000")));
    assert_eq!(position.liquidation_price, Some(d("51000")));
    assert_eq!(position.leverage, Some(d("5")));
    assert_eq!(position.unrealized_pnl, Some(d("-1.5")));
}

#[tokio::test]
async fn an_order_is_read_from_the_open_list_and_keeps_both_sizes() {
    let (server, trader) = bitfinex(MarketType::Swap).await;
    let row = Row {
        amount: "-0.02",
        original: "-0.05",
        kind: "IOC",
        flags: 1024,
        status: "PARTIALLY FILLED @ 47001.0(-0.03)".into(),
        ..Row::default()
    };
    let path = format!("/v2/auth/r/orders/{SWAP_NATIVE}");
    server.on("POST", &path, Answer::json(json!([row.json()])));
    let id = OrderId::Exchange("7310042".into());
    let order = trader.order(SWAP, &id).await.unwrap();
    assert_eq!(order.status, OrderStatus::PartiallyFilled);
    assert_eq!(order.quantity, Some(d("0.05")));
    assert_eq!(order.filled, d("0.03"));
    assert_eq!(order.side, OrderSide::Sell);
    assert_eq!(order.order_type, Some(OrderType::Limit));
    assert_eq!(order.time_in_force, Some(TimeInForce::IOC));
    assert!(order.reduce_only);
    assert!(server
        .requests_to("POST", &format!("{path}/hist"))
        .is_empty());
}

#[tokio::test]
async fn a_rate_limit_and_a_refusal_keep_their_kind() {
    let (server, trader) = bitfinex(MarketType::Swap).await;
    server.on("POST", SUBMIT, Answer::text(429, "slow down"));
    let error = trader.place_order(&buy()).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::RateLimited, "{error}");
}

#[tokio::test]
async fn a_refusal_is_known_and_a_broken_server_is_not() {
    let (server, trader) = bitfinex(MarketType::Swap).await;
    for (answer, kind) in [
        (
            error(10001, "Invalid order: not enough tradable balance"),
            ErrorKind::InsufficientFunds,
        ),
        (error(10000, "unknown error"), ErrorKind::OutcomeUnknown),
        (Answer::text(500, "<html>"), ErrorKind::OutcomeUnknown),
        (
            Answer::json(json!({})).with_status(500),
            ErrorKind::OutcomeUnknown,
        ),
    ] {
        server.on("POST", SUBMIT, answer);
        let error = trader.place_order(&buy()).await.unwrap_err();
        assert_eq!(error.kind(), kind, "{error}");
    }
    assert_eq!(writes(&server).len(), 4);
}

#[tokio::test]
async fn a_limit_on_reads_does_not_hold_back_an_order() {
    let (server, trader) = bitfinex(MarketType::Swap).await;
    trader.instrument(SWAP).await.unwrap();
    let limit = || error(11010, "ratelimit: error");
    server.on("GET", &format!("/v2/ticker/{SWAP_NATIVE}"), limit());
    server.on("POST", "/v2/auth/r/wallets", limit());
    server.on_fn("POST", SUBMIT, accepted);
    for error in [
        trader.ticker(SWAP).await.unwrap_err(),
        trader.balances().await.unwrap_err(),
    ] {
        assert_eq!(error.kind(), ErrorKind::RateLimited, "{error}");
    }
    trader.place_order(&buy()).await.unwrap();
}

#[tokio::test]
async fn a_new_price_keeps_the_leverage_of_the_order() {
    let (server, trader) = bitfinex(MarketType::Swap).await;
    let mut row = Row::default().json();
    row[31] = json!({"$F33": 3});
    let open = format!("/v2/auth/r/orders/{SWAP_NATIVE}");
    server.on("POST", &open, Answer::json(json!([row])));
    server.on("POST", UPDATE, Answer::json(note("ou-req", row)));
    trader.set_leverage(SWAP, 20).await.unwrap();
    let id = OrderId::Exchange("7310042".into());
    let price = Some(d("46000"));
    trader.edit_order(SWAP, &id, None, price).await.unwrap();
    let sent = writes(&server)[0].json();
    assert_eq!(sent["price"], "46000");
    assert_eq!(sent["lev"], 3);
}

#[tokio::test]
async fn the_logs_of_an_order_hold_no_key_and_no_signature() {
    let logs = Logs::capture();
    let (server, trader) = bitfinex(MarketType::Spot).await;
    server.on("POST", SUBMIT, error(10100, "apikey: invalid"));
    let order = OrderRequest::market(SPOT, OrderSide::Buy, Amount::Base(d("0.05")));
    let failed = trader.place_order(&order).await.unwrap_err();
    let request = &writes(&server)[0];
    assert_eq!(request.json()["symbol"], SPOT_NATIVE);
    assert_eq!(request.json()["type"], "EXCHANGE MARKET");
    let text = format!("{}{failed}{failed:?}", logs.text());
    let keys = credentials();
    for secret in [
        keys.api_key.expose(),
        keys.api_secret.expose(),
        request.header("bfx-signature").unwrap(),
    ] {
        assert!(!text.contains(secret), "{text}");
    }
}
