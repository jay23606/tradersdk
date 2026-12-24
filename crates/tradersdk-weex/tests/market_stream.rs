//! The public stream: trades, order books and what happens when they break.

use serde_json::{json, Value};
use tradersdk_core::models::{
    BookUpdate, BookUpdateKind, MarketDataEvent, MarketDataSubscription, MarketType,
    StreamObservation, TakerSide,
};
use tradersdk_core::traits::MarketDataStream;
use tradersdk_testkit::{MockWs, Say};
use tradersdk_weex::MarketStreamService;

/// What is asked of the server with number `id` is answered with a yes.
fn yes(frame: &Value) -> Vec<Value> {
    match frame["method"].as_str() {
        Some("PONG") => Vec::new(),
        _ => vec![json!({"result": true, "id": frame["id"]})],
    }
}

fn service(socket: &MockWs) -> MarketStreamService {
    MarketStreamService::new(false, MarketType::Swap).with_ws_url(socket.url())
}

fn subscription(symbols: &[&str]) -> MarketDataSubscription {
    MarketDataSubscription::trades_and_book(symbols)
}

fn depth(symbol: &str, kind: &str, first: u64, last: u64) -> Value {
    let event = if kind == "SNAPSHOT" {
        "depthSnapshot"
    } else {
        "depth"
    };
    json!({
        "e": event, "E": 1798085000000_i64, "s": symbol, "U": first, "u": last,
        "l": 200, "d": kind, "b": [["47000.1", "0.5"]], "a": [["47000.2", "0"]],
    })
}

fn trades(event: &str, ids: &[(&str, i64, bool)]) -> Value {
    let rows: Vec<Value> = ids
        .iter()
        .map(|(id, time, maker)| {
            json!({"T": time, "t": id, "p": "47000.1", "q": "0.0012", "v": "56.4", "m": maker})
        })
        .collect();
    json!({"e": event, "E": 1798085000000_i64, "s": "BTCUSDT", "d": rows})
}

async fn book(events: &mut tokio::sync::mpsc::Receiver<MarketDataEvent>) -> BookUpdate {
    match events.recv().await {
        Some(MarketDataEvent::Book(book)) => book,
        other => panic!("no order book: {other:?}"),
    }
}

fn subscribed(socket: &MockWs) -> Vec<String> {
    let frames = socket.frames();
    let asked = frames.iter().filter(|f| f["method"] == "SUBSCRIBE");
    asked
        .map(|f| f["params"][0].as_str().unwrap().to_owned())
        .collect()
}

#[tokio::test]
async fn trades_and_books_arrive_and_pings_are_answered() {
    let socket = MockWs::greeting(json!({"cid": "1", "event": "connected"}), yes).await;
    let asked = MarketDataSubscription {
        book_depth: Some(10),
        ..subscription(&["BTC/USDT:USDT"])
    };
    let (mut events, _task) = service(&socket).subscribe(asked, 16).await.unwrap();
    socket
        .until("the subscriptions", |socket| socket.frames().len() == 2)
        .await;
    assert_eq!(subscribed(&socket), ["BTCUSDT@trade", "BTCUSDT@depth15"]);

    socket.push(json!({"event": "ping", "time": "1"}));
    socket.push(json!({"type": "ping", "time": "2"}));
    socket
        .until("two pongs", |socket| {
            let frames = socket.frames();
            frames.iter().filter(|f| f["method"] == "PONG").count() == 2
        })
        .await;

    // What happened before the subscription is not news.
    socket.push(trades("tradeSnapshot", &[("old", 1, false)]));
    socket.push(trades(
        "trade",
        &[("b", 3, true), ("a", 2, false), ("old", 1, false)],
    ));
    let mut seen = Vec::new();
    for _ in 0..2 {
        let Some(MarketDataEvent::Trade(trade)) = events.recv().await else {
            panic!("no trade")
        };
        assert_eq!((trade.price, trade.quantity), (47000.1, 0.0012));
        seen.push((trade.trade_id, trade.ts_exchange_ms, trade.taker_side));
    }
    assert_eq!(
        seen,
        [
            ("a".to_owned(), 2, TakerSide::Buy),
            ("b".to_owned(), 3, TakerSide::Sell)
        ]
    );

    // An update ahead of the snapshot has nothing to change.
    socket.push(depth("BTCUSDT", "CHANGED", 1, 2));
    socket.push(depth("BTCUSDT", "SNAPSHOT", 2, 5));
    socket.push(depth("BTCUSDT", "CHANGED", 5, 9));
    let first = book(&mut events).await;
    assert_eq!(first.kind, BookUpdateKind::Snapshot);
    assert_eq!(first.asks[0].quantity, 0.0);
    let second = book(&mut events).await;
    assert_eq!(second.kind, BookUpdateKind::Delta);
    assert_eq!((second.prev_seq, second.last_seq), (Some(5), Some(9)));
}

#[tokio::test]
async fn a_missing_update_asks_for_a_new_book() {
    let socket = MockWs::start(yes).await;
    let (mut events, _task) = service(&socket)
        .subscribe(subscription(&["BTC/USDT"]), 16)
        .await
        .unwrap();
    socket
        .until("the subscriptions", |socket| socket.frames().len() == 2)
        .await;
    socket.push(depth("BTCUSDT", "SNAPSHOT", 1, 5));
    book(&mut events).await;
    socket.push(depth("BTCUSDT", "CHANGED", 7, 9));
    match events.recv().await {
        Some(MarketDataEvent::Gap {
            symbol,
            expected,
            got,
            ..
        }) => assert_eq!(
            (symbol.as_str(), expected, got),
            ("BTCUSDT", Some(5), Some(7))
        ),
        other => panic!("no gap: {other:?}"),
    }
    socket
        .until("a new subscription", |socket| socket.frames().len() == 4)
        .await;
    let frames = socket.frames();
    assert_eq!(frames[2]["method"], "UNSUBSCRIBE");
    assert_eq!(frames[2]["params"], json!(["BTCUSDT@depth200"]));
    assert_eq!(frames[3]["method"], "SUBSCRIBE");
    assert_eq!(frames[3]["params"], json!(["BTCUSDT@depth200"]));

    // Updates of the book that was left are not passed on.
    socket.push(depth("BTCUSDT", "CHANGED", 9, 11));
    socket.push(depth("BTCUSDT", "SNAPSHOT", 11, 20));
    let again = book(&mut events).await;
    assert_eq!(
        (again.kind, again.last_seq),
        (BookUpdateKind::Snapshot, Some(20))
    );
    assert_eq!(socket.connections().len(), 1);
}

/// A repair that WEEX refuses, one of its two requests at a time.
#[tokio::test]
async fn a_refused_repair_opens_the_connection_again() {
    for refused in [3, 4] {
        let socket = MockWs::start(move |frame| match frame["id"].as_u64() {
            Some(id) if id == refused => {
                vec![json!({"result": false, "id": id, "msg": "too many requests"})]
            }
            _ => yes(frame),
        })
        .await;
        let (mut events, _task) = service(&socket)
            .subscribe(subscription(&["BTC/USDT"]), 16)
            .await
            .unwrap();
        socket
            .until("the subscriptions", |socket| socket.frames().len() == 2)
            .await;
        socket.push(depth("BTCUSDT", "SNAPSHOT", 1, 5));
        book(&mut events).await;
        socket.push(depth("BTCUSDT", "CHANGED", 7, 9));
        assert!(matches!(
            events.recv().await,
            Some(MarketDataEvent::Gap { .. })
        ));
        assert!(matches!(
            events.recv().await,
            Some(MarketDataEvent::Reconnected { .. })
        ));
        assert_eq!(socket.connections().len(), 2, "request {refused}");
    }
}

#[tokio::test]
async fn after_a_lost_connection_every_book_starts_again() {
    let socket = MockWs::start(yes).await;
    let (mut events, _task) = service(&socket)
        .subscribe(subscription(&["BTC/USDT", "ETH/USDT"]), 16)
        .await
        .unwrap();
    socket
        .until("the subscriptions", |socket| socket.frames().len() == 4)
        .await;
    for symbol in ["BTCUSDT", "ETHUSDT"] {
        socket.push(depth(symbol, "SNAPSHOT", 1, 5));
        book(&mut events).await;
    }
    socket.push(trades("trade", &[("a", 2, false)]));
    assert!(matches!(
        events.recv().await,
        Some(MarketDataEvent::Trade(_))
    ));

    socket.disconnect();
    assert!(matches!(
        events.recv().await,
        Some(MarketDataEvent::Reconnected { .. })
    ));
    socket
        .until("subscribed again", |socket| socket.frames().len() == 8)
        .await;
    // An update that would have followed the old book is not passed on, nor a
    // trade that was passed on before.
    socket.push(depth("BTCUSDT", "CHANGED", 5, 6));
    socket.push(trades("trade", &[("a", 2, false)]));
    for symbol in ["ETHUSDT", "BTCUSDT"] {
        socket.push(depth(symbol, "SNAPSHOT", 30, 35));
        let fresh = book(&mut events).await;
        assert_eq!(
            (fresh.symbol.as_str(), fresh.kind),
            (symbol, BookUpdateKind::Snapshot)
        );
    }
}

fn refusing_nope(frame: &Value) -> Vec<Value> {
    match frame["params"][0].as_str() {
        Some(topic) if topic.starts_with("NOPE") => vec![json!({
            "result": false, "id": frame["id"],
            "msg": "INVALID_ARGUMENT: invalid symbol : NOPEUSDT",
        })],
        _ => yes(frame),
    }
}

#[tokio::test]
async fn a_refused_subscription_ends_the_stream() {
    let socket = MockWs::start(refusing_nope).await;
    let (mut events, task) = service(&socket)
        .subscribe(subscription(&["NOPE/USDT"]), 16)
        .await
        .unwrap();
    assert!(events.recv().await.is_none());
    task.await.unwrap();
    assert_eq!(socket.connections().len(), 1);
}

#[tokio::test]
async fn an_observer_is_told_of_a_refusal_and_the_stream_goes_on() {
    let socket = MockWs::start(refusing_nope).await;
    let (mut events, _task) = service(&socket)
        .subscribe_observed(subscription(&["NOPE/USDT", "BTC/USDT"]), 32)
        .await
        .unwrap();
    let mut answers = Vec::new();
    while answers.len() < 4 {
        let event = events.recv().await.expect("the stream goes on");
        if let StreamObservation::SubscriptionResponse {
            topics, success, ..
        } = event.payload
        {
            answers.push((topics[0].clone(), success));
        }
    }
    assert_eq!(
        answers,
        [
            ("NOPEUSDT@trade".to_owned(), false),
            ("NOPEUSDT@depth200".to_owned(), false),
            ("BTCUSDT@trade".to_owned(), true),
            ("BTCUSDT@depth200".to_owned(), true),
        ]
    );
    socket.push(trades("trade", &[("a", 2, false)]));
    let event = events.recv().await.unwrap();
    assert!(matches!(
        event.payload,
        StreamObservation::Data(MarketDataEvent::Trade(_))
    ));
}

/// A server that hangs up once, at the first subscription.
#[tokio::test]
async fn a_connection_lost_before_an_answer_is_opened_again() {
    let hung_up = std::sync::atomic::AtomicBool::new(false);
    let socket = MockWs::saying(None, move |frame| {
        match hung_up.swap(true, std::sync::atomic::Ordering::SeqCst) {
            false => vec![Say::Close],
            true => yes(frame).into_iter().map(Say::Frame).collect(),
        }
    })
    .await;
    let (mut events, _task) = service(&socket)
        .subscribe(subscription(&["BTC/USDT"]), 16)
        .await
        .unwrap();
    assert!(matches!(
        events.recv().await,
        Some(MarketDataEvent::Reconnected { .. })
    ));
    assert_eq!(socket.connections().len(), 2);
}

#[tokio::test]
async fn what_cannot_be_streamed_is_refused_at_once() {
    let testnet = MarketStreamService::new(true, MarketType::Swap);
    let error = testnet.subscribe(subscription(&["BTC/USDT"]), 8).await;
    assert!(error.is_err());

    let symbols: Vec<String> = (0..51).map(|n| format!("C{n}/USDT")).collect();
    let symbols: Vec<&str> = symbols.iter().map(String::as_str).collect();
    let spot = MarketStreamService::new(false, MarketType::Spot);
    assert!(spot.subscribe(subscription(&symbols), 8).await.is_err());
}
