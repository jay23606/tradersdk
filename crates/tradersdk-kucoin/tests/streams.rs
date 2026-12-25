//! The two streams against a local server: states of orders, a book kept from a
//! snapshot and numbered changes, and what happens when the connection is bad.

mod common;

use common::{mount, ok};
use serde_json::{json, Value};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc::Receiver;
use tradersdk_core::exchange::{
    AccountEvent, AccountStream, Exchange, ExchangeConfig, MarketType, OrderStatus,
};
use tradersdk_core::models::{
    BookUpdateKind, MarketDataEvent, MarketDataSubscription, OrderbookLevel,
};
use tradersdk_core::traits::MarketDataStream;
use tradersdk_kucoin::{KucoinTrader, MarketStreamService};
use tradersdk_testkit::{MockHttp, MockWs};

const WAIT: Duration = Duration::from_secs(20);

/// KuCoin greets every connection before anything is asked. `ping_ms` is how
/// often it wants a ping.
async fn servers(
    ping_ms: u64,
    reply: impl Fn(&Value) -> Vec<Value> + Send + Sync + 'static,
) -> (MockHttp, Arc<MockWs>, ExchangeConfig) {
    let socket = Arc::new(MockWs::start(reply).await);
    let greeting = socket.clone();
    tokio::spawn(async move {
        let mut greeted = 0;
        loop {
            for path in greeting.connections().iter().skip(greeted) {
                greeting.push_to(path, json!({ "id": "w", "type": "welcome" }));
                greeted += 1;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    });
    let server = MockHttp::start().await;
    mount(&server, MarketType::Swap);
    let token = ok(json!({ "token": "t-1", "instanceServers": [
        { "endpoint": "wss://ws-api-futures.kucoin.com/", "pingInterval": ping_ms,
          "pingTimeout": ping_ms }] }));
    server.on("POST", "/api/v1/bullet-public", token.clone());
    server.on("POST", "/api/v1/bullet-private", token);
    let config = ExchangeConfig::new(MarketType::Swap)
        .credentials(common::credentials())
        .http_host(server.url())
        .ws_host(socket.url());
    (server, socket, config)
}

fn acknowledged(frame: &Value) -> Vec<Value> {
    match frame["type"].as_str() {
        Some("subscribe") => vec![json!({ "id": frame["id"], "type": "ack" })],
        Some("ping") => vec![json!({ "id": frame["id"], "type": "pong" })],
        _ => Vec::new(),
    }
}

async fn event(events: &mut AccountStream) -> AccountEvent {
    let next = tokio::time::timeout(WAIT, events.recv()).await;
    next.expect("an event in time").expect("the stream goes on")
}

fn order_change(event: &str, status: &str, filled: u32) -> Value {
    json!({ "type": "message", "subject": "symbolOrderChange",
        "topic": "/contractMarket/tradeOrders", "data": {
        "orderId": "7310042", "clientOid": "mine-1", "symbol": "XBTUSDTM", "side": "buy",
        "type": event, "status": status, "orderType": "limit", "price": "48000",
        "size": "10", "filledSize": filled.to_string(), "matchPrice": "48000",
        "matchSize": "4", "tradeId": "t-9", "liquidity": "taker",
        "orderTime": 1798106618957000000_i64, "ts": 1798106618957000000_i64 } })
}

#[tokio::test]
async fn a_cancelled_order_is_not_a_filled_one() {
    let (_server, socket, config) = servers(60_000, acknowledged).await;
    let trader = KucoinTrader::with_config(config).unwrap();
    let mut events = trader.account_events(16).await.unwrap();
    for (kind, status, filled, expected) in [
        ("canceled", "done", 0, OrderStatus::Cancelled),
        ("filled", "done", 10, OrderStatus::Filled),
        ("canceled", "done", 4, OrderStatus::Cancelled),
        ("open", "open", 0, OrderStatus::New),
        ("update", "open", 4, OrderStatus::PartiallyFilled),
        ("teleported", "gone", 0, OrderStatus::Unknown),
    ] {
        socket.push(order_change(kind, status, filled));
        let AccountEvent::Order(order) = event(&mut events).await else {
            panic!("no order for {kind}");
        };
        assert_eq!(order.status, expected, "{kind} {status}");
    }
    socket.push(order_change("match", "match", 4));
    assert!(matches!(event(&mut events).await, AccountEvent::Order(_)));
    let AccountEvent::Fill(fill) = event(&mut events).await else {
        panic!("no fill");
    };
    // 4 contracts of 0.001 coins.
    assert_eq!(fill.quantity.to_string(), "0.004");
}

#[tokio::test]
async fn a_refused_account_stream_is_an_error() {
    let (_server, _socket, config) = servers(60_000, |frame| {
        vec![json!({ "id": frame["id"], "type": "error", "code": 401, "data": "token" })]
    })
    .await;
    let trader = KucoinTrader::with_config(config).unwrap();
    let opened = tokio::time::timeout(WAIT, trader.account_events(16)).await;
    assert!(opened.expect("an answer in time").is_err());
}

#[tokio::test]
async fn an_error_on_the_account_stream_connects_it_again() {
    let (_server, socket, config) = servers(60_000, acknowledged).await;
    let trader = KucoinTrader::with_config(config).unwrap();
    let mut events = trader.account_events(16).await.unwrap();
    socket.push(json!({ "type": "error", "code": 500, "data": "internal" }));
    assert!(matches!(
        event(&mut events).await,
        AccountEvent::Reconnected
    ));
    assert_eq!(socket.connections().len(), 2);
}

#[tokio::test]
async fn a_silent_account_stream_is_opened_again() {
    // Subscriptions are answered, pings are not.
    let (_server, socket, config) = servers(200, |frame| match frame["type"].as_str() {
        Some("subscribe") => vec![json!({ "id": frame["id"], "type": "ack" })],
        _ => Vec::new(),
    })
    .await;
    let trader = KucoinTrader::with_config(config).unwrap();
    let mut events = trader.account_events(16).await.unwrap();
    assert!(matches!(
        event(&mut events).await,
        AccountEvent::Reconnected
    ));
    assert!(socket.connections().len() >= 2);
}

/// The book as REST has it: the first answer is `first`, later ones `later`.
fn books(server: &MockHttp, first: u64, later: u64) {
    let asked = AtomicUsize::new(0);
    server.on_fn("GET", "/api/v1/level2/snapshot", move |_| {
        let sequence = match asked.fetch_add(1, Ordering::SeqCst) {
            0 => first,
            _ => later,
        };
        ok(
            json!({ "symbol": "XBTUSDTM", "sequence": sequence, "bids": [[48000, 1000]],
            "asks": [[48001, 2000]], "ts": 1798106618957000000_i64 }),
        )
    });
}

fn change(sequence: u64, change: &str) -> Value {
    json!({ "type": "message", "subject": "level2", "topic": "/contractMarket/level2:XBTUSDTM",
        "sn": sequence, "data": { "sequence": sequence, "change": change,
        "timestamp": 1798106618957_i64 } })
}

async fn next(events: &mut Receiver<MarketDataEvent>) -> MarketDataEvent {
    let next = tokio::time::timeout(WAIT, events.recv()).await;
    next.expect("an event in time").expect("the stream goes on")
}

async fn book(
    events: &mut Receiver<MarketDataEvent>,
) -> (
    BookUpdateKind,
    Option<u64>,
    Vec<OrderbookLevel>,
    Vec<OrderbookLevel>,
) {
    match next(events).await {
        MarketDataEvent::Book(book) => (book.kind, book.last_seq, book.bids, book.asks),
        other => panic!("not a book: {other:?}"),
    }
}

async fn subscribed(config: ExchangeConfig, socket: &MockWs) -> Receiver<MarketDataEvent> {
    let subscription = MarketDataSubscription::trades_and_book(&["XBTUSDTM"]);
    let stream = MarketStreamService::with_config(config);
    let (events, _task) = stream.subscribe(subscription, 64).await.unwrap();
    socket
        .until("both subscriptions", |socket| socket.frames().len() >= 2)
        .await;
    events
}

#[tokio::test]
async fn a_book_is_a_snapshot_then_changes_and_a_lost_change_is_seen() {
    let (server, socket, config) = servers(60_000, acknowledged).await;
    books(&server, 100, 110);
    let mut events = subscribed(config, &socket).await;

    let (kind, sequence, bids, asks) = book(&mut events).await;
    assert_eq!((kind, sequence), (BookUpdateKind::Snapshot, Some(100)));
    // 1000 and 2000 contracts of 0.001 coins.
    assert_eq!((bids[0].price, bids[0].quantity), (48000.0, 1.0));
    assert_eq!((asks[0].price, asks[0].quantity), (48001.0, 2.0));

    // Older than the snapshot: passed over.
    socket.push(change(100, "47999,buy,5"));
    socket.push(change(101, "48000,buy,0"));
    let (kind, sequence, bids, asks) = book(&mut events).await;
    assert_eq!((kind, sequence), (BookUpdateKind::Delta, Some(101)));
    assert_eq!((bids[0].price, bids[0].quantity), (48000.0, 0.0));
    assert!(asks.is_empty());

    // 102 to 104 never arrive.
    socket.push(change(105, "48002,sell,3000"));
    let MarketDataEvent::Gap { expected, got, .. } = next(&mut events).await else {
        panic!("no gap");
    };
    assert_eq!((expected, got), (Some(102), Some(105)));
    let (kind, sequence, ..) = book(&mut events).await;
    assert_eq!((kind, sequence), (BookUpdateKind::Snapshot, Some(110)));
    socket.push(change(111, "48002,sell,3000"));
    let (kind, sequence, _, asks) = book(&mut events).await;
    assert_eq!((kind, sequence), (BookUpdateKind::Delta, Some(111)));
    assert_eq!(asks[0].quantity, 3.0);
}

// Threads of their own: the slow answer must not hold back the change.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_snapshot_older_than_the_changes_is_asked_again() {
    let (server, socket, config) = servers(60_000, acknowledged).await;
    // The first answer comes late, after change 105, and is older than it.
    let asked = AtomicUsize::new(0);
    let early = socket.clone();
    server.on_fn("GET", "/api/v1/level2/snapshot", move |_| {
        let sequence = match asked.fetch_add(1, Ordering::SeqCst) {
            0 => {
                // From another thread: sent from this one, the change would wait
                // on it until the sleep is over.
                std::thread::scope(|threads| {
                    threads.spawn(|| early.push(change(105, "48002,sell,3000")));
                });
                std::thread::sleep(Duration::from_millis(200));
                90
            }
            _ => 104,
        };
        ok(
            json!({ "symbol": "XBTUSDTM", "sequence": sequence, "bids": [[48000, 1000]],
            "asks": [[48001, 2000]], "ts": 1798106618957000000_i64 }),
        )
    });
    let mut events = subscribed(config, &socket).await;
    let (kind, sequence, ..) = book(&mut events).await;
    assert_eq!((kind, sequence), (BookUpdateKind::Snapshot, Some(104)));
    let (kind, sequence, ..) = book(&mut events).await;
    assert_eq!((kind, sequence), (BookUpdateKind::Delta, Some(105)));
}

#[tokio::test]
async fn a_lost_connection_is_opened_again_with_a_new_book() {
    let (server, socket, config) = servers(60_000, acknowledged).await;
    books(&server, 100, 200);
    let mut events = subscribed(config, &socket).await;
    book(&mut events).await;
    socket.disconnect();
    assert!(matches!(
        next(&mut events).await,
        MarketDataEvent::Reconnected { .. }
    ));
    let (kind, sequence, ..) = book(&mut events).await;
    assert_eq!((kind, sequence), (BookUpdateKind::Snapshot, Some(200)));
    assert_eq!(socket.connections().len(), 2);
}

#[tokio::test]
async fn trades_are_in_coins() {
    let (server, socket, config) = servers(60_000, acknowledged).await;
    books(&server, 100, 100);
    let mut events = subscribed(config, &socket).await;
    book(&mut events).await;
    socket.push(json!({ "type": "message", "subject": "match",
        "topic": "/contractMarket/execution:XBTUSDTM", "data": {
        "symbol": "XBTUSDTM", "tradeId": "t-1", "price": "48000.5", "size": 7,
        "side": "sell", "ts": 1798106618957000000_i64 } }));
    let MarketDataEvent::Trade(trade) = next(&mut events).await else {
        panic!("no trade");
    };
    assert_eq!((trade.price, trade.quantity), (48000.5, 0.007));
    assert_eq!(trade.ts_exchange_ms, 1_798_106_618_957);
    assert!(trade.ts_local_ns > 0);
}

#[tokio::test]
async fn a_stream_and_a_trader_of_one_config_load_the_list_once() {
    let (server, socket, config) = servers(60_000, acknowledged).await;
    let trader = KucoinTrader::with_config(config.clone()).unwrap();
    let stream = MarketStreamService::with_config(config);
    tradersdk_testkit::shares_instruments(&server, &socket, &trader, &stream, "XBTUSDTM").await;
}
