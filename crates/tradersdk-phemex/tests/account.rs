//! Orders and fills as they happen. The inverse and spot rows are cut from the
//! samples of the documentation, the USDT-M rows follow its list of fields.

mod common;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use common::*;
use serde_json::{json, Value};
use tradersdk_core::exchange::*;
use tradersdk_core::utils::{hmac_sign, timestamp_secs};
use tradersdk_phemex::PhemexTrader;
use tradersdk_testkit::{credentials, MockHttp, MockWs};

struct Server {
    _http: MockHttp,
    socket: MockWs,
    /// Stops the answers to pings.
    silent: Arc<AtomicBool>,
    trader: PhemexTrader,
}

/// The private stream of Phemex. `refused` is the method it says no to.
async fn server(market: MarketType, refused: &'static str) -> Server {
    let silent = Arc::new(AtomicBool::new(false));
    let quiet = silent.clone();
    let socket = MockWs::start(move |frame| {
        let id = frame["id"].clone();
        match frame["method"].as_str() {
            Some("server.ping") if quiet.load(Ordering::SeqCst) => Vec::new(),
            Some("server.ping") => vec![json!({"error": null, "id": id, "result": "pong"})],
            Some(method) if method == refused => {
                // A code that no list names.
                let error = json!({"code": 6999, "message": "refused"});
                vec![json!({"error": error, "id": id, "result": null})]
            }
            _ => vec![json!({"error": null, "id": id, "result": {"status": "success"}})],
        }
    })
    .await;
    let http = MockHttp::start().await;
    mount(&http);
    let config = ExchangeConfig::new(market)
        .credentials(credentials())
        .http_host(http.url())
        .ws_host(socket.url());
    Server {
        _http: http,
        socket,
        silent,
        trader: PhemexTrader::with_config(config).unwrap(),
    }
}

fn methods(socket: &MockWs) -> Vec<String> {
    let frames = socket.frames();
    let methods = frames.iter().filter_map(|frame| frame["method"].as_str());
    methods
        .filter(|method| *method != "server.ping")
        .map(str::to_owned)
        .collect()
}

async fn next(events: &mut AccountStream) -> AccountEvent {
    let event = tokio::time::timeout(Duration::from_secs(5), events.recv()).await;
    event.expect("no event").expect("the stream ended")
}

async fn order(events: &mut AccountStream) -> Order {
    match next(events).await {
        AccountEvent::Order(order) => order,
        other => panic!("not an order: {other:?}"),
    }
}

async fn fill(events: &mut AccountStream) -> Fill {
    match next(events).await {
        AccountEvent::Fill(fill) => fill,
        other => panic!("not a fill: {other:?}"),
    }
}

/// A row of `orders_p`: there is no average price in it.
fn linear_row(status: &str, execution: &str) -> Value {
    json!({
        "symbol": "BTCUSDT", "orderID": "a1", "clOrdID": "mine", "side": "Buy",
        "posSide": "Long", "ordType": "Limit", "ordStatus": status,
        "priceRp": "47000", "orderQty": "0.02", "cumQty": "0.01", "leavesQty": "0.01",
        "cumValueRv": "469", "timeInForce": "GoodTillCancel", "tradeType": "Trade",
        "execStatus": execution, "execID": "e1", "execPriceRp": "46900",
        "execQty": "0.01", "execFeeRv": "0.28", "transactTimeNs": 1_700_000_000_000_000_000_i64,
    })
}

#[tokio::test]
async fn usdt_contracts_report_orders_and_fills() {
    let server = server(MarketType::Swap, "").await;
    let mut events = server.trader.account_events(16).await.unwrap();
    assert_eq!(
        methods(&server.socket),
        ["user.auth", "aop_p.subscribe", "aop.subscribe"]
    );
    let auth = &server.socket.frames()[0]["params"];
    let keys = credentials();
    let expiry = auth[3].as_i64().unwrap();
    assert!(expiry > timestamp_secs() && expiry <= timestamp_secs() + 120);
    let text = format!("{}{expiry}", keys.api_key.expose());
    let signature = hmac_sign(keys.api_secret.expose(), &text);
    assert_eq!(
        *auth,
        json!(["API", keys.api_key.expose(), signature, expiry])
    );

    // What was there before the subscription is not news.
    let old = json!({"type": "snapshot", "orders_p": [linear_row("Filled", "MakerFill")]});
    server.socket.push(old);
    let rows = json!([
        linear_row("New", "New"),
        linear_row("PartiallyFilled", "TakerFill")
    ]);
    server
        .socket
        .push(json!({"type": "incremental", "orders_p": rows}));

    let first = order(&mut events).await;
    assert_eq!(
        (first.symbol.as_str(), first.status),
        (SWAP, OrderStatus::New)
    );
    let second = order(&mut events).await;
    assert_eq!(second.status, OrderStatus::PartiallyFilled);
    assert_eq!(
        (second.quantity, second.filled),
        (Some(d("0.02")), d("0.01"))
    );
    assert_eq!(second.avg_price, Some(d("46900")));
    let trade = fill(&mut events).await;
    assert_eq!((trade.price, trade.quantity), (d("46900"), d("0.01")));
    assert_eq!(trade.is_maker, Some(false));
    assert_eq!(trade.ts_us, 1_700_000_000_000_000);
}

/// Inverse contracts count in whole contracts and scaled prices, and report on
/// a topic of their own.
#[tokio::test]
async fn inverse_contracts_report_orders_and_fills() {
    let server = server(MarketType::Swap, "").await;
    let mut events = server.trader.account_events(16).await.unwrap();
    let row = json!({
        "clOrdID": "uuid-1573717284329", "cumQty": 4, "cumValueEv": 46098,
        "execFeeEv": 35, "execID": "8d1848a2", "execPriceEp": 86_770_000, "execQty": 4,
        "execStatus": "TakerFill", "leavesQty": 0, "ordStatus": "Filled",
        "ordType": "Limit", "orderID": "e329ae87", "orderQty": 4, "priceEp": 86_770_000,
        "side": "Buy", "symbol": "BTCUSD", "tradeType": "Trade",
        "timeInForce": "GoodTillCancel", "transactTimeNs": 1_573_717_286_765_896_560_i64,
    });
    server
        .socket
        .push(json!({"type": "incremental", "orders": [row]}));
    let filled = order(&mut events).await;
    assert_eq!(filled.symbol, INVERSE);
    assert_eq!(filled.status, OrderStatus::Filled);
    assert_eq!(filled.quantity, filled.quantity.filter(|q| *q > d("0")));
    assert_eq!(filled.filled, d("4"));
    assert_eq!(fill(&mut events).await.price, d("8677"));
}

#[tokio::test]
async fn spot_reports_orders_and_fills() {
    let server = server(MarketType::Spot, "").await;
    let mut events = server.trader.account_events(16).await.unwrap();
    assert_eq!(methods(&server.socket), ["user.auth", "wo.subscribe"]);
    let closed = json!({
        "baseQtyEv": 10_000, "clOrdID": "123456", "cumBaseQtyEv": 10_000,
        "cumQuoteQtyEv": 66_900_000, "ordStatus": "Filled", "ordType": "Limit",
        "orderID": "35217ade", "priceEp": 669_000_000_000_i64, "qtyType": "ByBase",
        "side": "Sell", "symbol": "sBTCUSDT", "timeInForce": "GoodTillCancel",
        "transactTimeNs": 1_587_463_924_964_876_798_i64,
    });
    let trade = json!({
        "clOrdID": "123456", "execBaseQtyEv": 10_000, "execFeeEv": 66_900,
        "execID": "8135ebe3", "execPriceEp": 669_000_000_000_i64,
        "feeCurrency": "USDT", "lastLiquidityInd": "RemovedLiquidity",
        "orderID": "35217ade", "side": "Sell", "symbol": "sBTCUSDT",
        "transactTimeNs": 1_587_463_924_964_876_798_i64,
    });
    let orders = json!({"closed": [closed], "fills": [trade], "open": []});
    server
        .socket
        .push(json!({"type": "incremental", "orders": orders, "wallets": []}));

    let filled = order(&mut events).await;
    assert_eq!(
        (filled.symbol.as_str(), filled.status),
        (SPOT, OrderStatus::Filled)
    );
    assert_eq!(
        (filled.quantity, filled.filled),
        (Some(d("0.0001")), d("0.0001"))
    );
    let trade = fill(&mut events).await;
    assert_eq!((trade.price, trade.quantity), (d("6690"), d("0.0001")));
    let fee = trade.fee.unwrap();
    assert_eq!((fee.amount, fee.asset.as_str()), (d("0.000669"), "USDT"));
    assert_eq!(trade.is_maker, Some(false));
}

/// A row in a shape that cannot be read is told, not dropped.
#[tokio::test]
async fn an_unreadable_row_is_reported() {
    let server = server(MarketType::Swap, "").await;
    let mut events = server.trader.account_events(16).await.unwrap();
    server
        .socket
        .push(json!({"orders_p": [{"symbol": "BTCUSDT"}]}));
    assert!(matches!(
        next(&mut events).await,
        AccountEvent::Unreadable(_)
    ));
}

#[tokio::test]
async fn a_refused_sign_in_or_subscription_is_an_error() {
    for (method, kind) in [
        ("user.auth", Some(ErrorKind::Authentication)),
        ("aop_p.subscribe", None),
    ] {
        let server = server(MarketType::Swap, method).await;
        let Err(error) = server.trader.account_events(16).await else {
            panic!("{method} was not refused")
        };
        if let Some(kind) = kind {
            assert_eq!(error.kind(), kind, "{error}");
        }
    }
}

#[tokio::test]
async fn a_lost_connection_comes_back_signed_in() {
    let server = server(MarketType::Spot, "").await;
    let mut events = server.trader.account_events(16).await.unwrap();
    server.socket.disconnect();
    assert!(matches!(next(&mut events).await, AccountEvent::Reconnected));
    assert_eq!(
        methods(&server.socket),
        ["user.auth", "wo.subscribe", "user.auth", "wo.subscribe"]
    );
}

/// A server that stops answering is left, though the connection stays open.
/// Takes as long as the longest silence that is accepted.
#[tokio::test]
async fn a_silent_connection_is_replaced() {
    let server = server(MarketType::Spot, "").await;
    let mut events = server.trader.account_events(16).await.unwrap();
    server.silent.store(true, Ordering::SeqCst);
    let event = tokio::time::timeout(Duration::from_secs(40), events.recv()).await;
    assert!(
        matches!(event, Ok(Some(AccountEvent::Reconnected))),
        "{event:?}"
    );
    assert_eq!(server.socket.connections().len(), 2);
}
