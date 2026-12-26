use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use serde_json::{json, Value};
use tokio::sync::mpsc;
use tradersdk_core::models::{
    LocalBook, MarketDataEvent, MarketDataSubscription, MarketType, StreamObservation,
};
use tradersdk_core::traits::MarketDataStream;
use tradersdk_testkit::MockWs;

use super::{native, MarketStreamService};

const BOOK: &str = "book.BTC_USDT.50";

fn accepted(request: &Value) -> Value {
    let channel = &request["params"]["channels"][0];
    json!({"id": request["id"], "method": "subscribe", "code": 0, "channel": channel})
}

fn data(channel: &str, topic: &str, rows: Value) -> Value {
    json!({"id": -1, "method": "subscribe", "code": 0, "result": {
        "instrument_name": "BTC_USDT", "subscription": topic, "channel": channel, "data": rows,
    }})
}

fn snapshot(sequence: u64, bid: &str) -> Value {
    let rows = json!([{"bids": [[bid, "1", "1"]], "asks": [["101", "1", "1"]],
        "t": 1_798_164_525_260_i64, "u": sequence}]);
    data("book", BOOK, rows)
}

fn delta(previous: u64, sequence: u64, bid: &str) -> Value {
    let rows = json!([{"update": {"bids": [[bid, "2", "1"]], "asks": []},
        "t": 1_798_164_525_360_i64, "u": sequence, "pu": previous}]);
    data("book.update", BOOK, rows)
}

fn trade(id: &str) -> Value {
    json!({"d": id, "t": 1_798_164_527_011_i64, "p": "99.5", "q": "0.1", "s": "BUY",
        "i": "BTC_USDT"})
}

async fn next<T>(events: &mut mpsc::Receiver<T>) -> Option<T> {
    tokio::time::timeout(Duration::from_secs(5), events.recv())
        .await
        .expect("an event in time")
}

fn service(server: &MockWs) -> MarketStreamService {
    MarketStreamService::new(false, MarketType::Spot).with_ws_url(server.url())
}

/// What the events say, in short.
fn told(event: MarketDataEvent, local: &mut LocalBook) -> String {
    match event {
        MarketDataEvent::Trade(trade) => format!("trade {}", trade.trade_id),
        MarketDataEvent::Book(update) => {
            local.apply(&update).expect("updates in order");
            format!("book {}", update.last_seq.unwrap())
        }
        MarketDataEvent::Gap { expected, got, .. } => {
            local.clear();
            format!("gap {} {}", expected.unwrap(), got.unwrap())
        }
        MarketDataEvent::Reconnected { .. } => "reconnected".to_owned(),
    }
}

#[test]
fn symbols_are_given_the_names_of_the_exchange() {
    assert_eq!(native("BTC/USDT"), "BTC_USDT");
    assert_eq!(native("btc/usd:usd"), "BTCUSD-PERP");
    assert_eq!(native("BTCUSD-PERP"), "BTCUSD-PERP");
}

#[tokio::test]
async fn a_book_is_asked_for_again_after_a_gap_and_after_a_lost_connection() {
    let subscriptions = AtomicUsize::new(0);
    let server = MockWs::start(move |request| {
        if request["method"] != "subscribe" {
            return Vec::new();
        }
        let mut answers = vec![accepted(request)];
        answers.extend(match subscriptions.fetch_add(1, Ordering::Relaxed) {
            0 => {
                assert_eq!(request["params"]["channels"], json!([BOOK]));
                assert_eq!(
                    request["params"]["book_subscription_type"],
                    "SNAPSHOT_AND_UPDATE"
                );
                // An update before the snapshot, then one after a hole.
                vec![
                    delta(8, 9, "90"),
                    snapshot(100, "99"),
                    delta(100, 105, "99.1"),
                    delta(107, 110, "99.9"),
                    delta(110, 111, "99.9"),
                ]
            }
            1 => vec![snapshot(200, "99.2"), delta(200, 201, "99.3")],
            _ => vec![snapshot(300, "99.4")],
        });
        answers
    })
    .await;
    let subscription = MarketDataSubscription {
        trades: false,
        ..MarketDataSubscription::trades_and_book(&["BTC/USDT"])
    };
    let (mut events, _task) = service(&server).subscribe(subscription, 32).await.unwrap();

    let mut local = LocalBook::new();
    let mut seen = Vec::new();
    while seen.last().is_none_or(|last| last != "book 300") {
        let event = next(&mut events).await.expect("an open stream");
        seen.push(told(event, &mut local));
        if seen.last().is_some_and(|last| last == "book 201") {
            assert_eq!(local.best_bid(), Some(99.3));
            server.disconnect();
        }
    }
    assert_eq!(
        seen,
        [
            "book 100",
            "book 105",
            "gap 105 107",
            "book 200",
            "book 201",
            "reconnected",
            "book 300",
        ]
    );
    assert_eq!(local.best_bid(), Some(99.4));
    assert!(server
        .frames()
        .iter()
        .any(|frame| frame["method"] == "unsubscribe"));
}

#[tokio::test]
async fn a_refused_new_book_drops_the_connection() {
    let subscriptions = AtomicUsize::new(0);
    let server = MockWs::start(move |request| {
        if request["method"] != "subscribe" {
            return Vec::new();
        }
        match subscriptions.fetch_add(1, Ordering::Relaxed) {
            0 => vec![accepted(request), snapshot(1, "99"), delta(5, 6, "99")],
            1 => vec![
                json!({"id": request["id"], "method": "subscribe", "code": 40003,
                "message": "Unknown symbol", "channel": BOOK}),
            ],
            _ => vec![accepted(request), snapshot(7, "99")],
        }
    })
    .await;
    let subscription = MarketDataSubscription {
        trades: false,
        ..MarketDataSubscription::trades_and_book(&["BTC/USDT"])
    };
    let (mut events, _task) = service(&server).subscribe(subscription, 32).await.unwrap();
    let mut local = LocalBook::new();
    let mut seen = Vec::new();
    for _ in 0..4 {
        let event = next(&mut events).await.expect("an open stream");
        seen.push(told(event, &mut local));
    }
    assert_eq!(seen, ["book 1", "gap 1 5", "reconnected", "book 7"]);
    assert_eq!(server.connections().len(), 2);
}

#[tokio::test]
async fn old_trades_are_not_reported_and_new_ones_come_oldest_first() {
    let server = MockWs::start(|request| {
        if request["method"] != "subscribe" {
            return Vec::new();
        }
        let mut answer = accepted(request);
        answer["result"] = json!({"subscription": "trade.BTC_USDT", "data": [trade("old")]});
        vec![
            answer,
            json!({"id": 77, "method": "public/heartbeat", "code": 0}),
            data("trade", "trade.BTC_USDT", json!([trade("b"), trade("a")])),
        ]
    })
    .await;
    let subscription = MarketDataSubscription {
        book: false,
        ..MarketDataSubscription::trades_and_book(&["BTC/USDT"])
    };
    let (mut events, _task) = service(&server).subscribe(subscription, 8).await.unwrap();
    let mut local = LocalBook::new();
    for expected in ["trade a", "trade b"] {
        let event = next(&mut events).await.expect("an open stream");
        assert_eq!(told(event, &mut local), expected);
    }
    server
        .until("the heartbeat to be answered", |server| {
            server
                .frames()
                .iter()
                .any(|frame| frame["method"] == "public/respond-heartbeat" && frame["id"] == 77)
        })
        .await;
}

fn refusal(request: &Value) -> Vec<Value> {
    vec![
        json!({"id": request["id"], "method": "subscribe", "code": 40003,
        "message": "Unknown symbol", "channel": "book.NOPE_USDT.50"}),
    ]
}

#[tokio::test]
async fn a_refused_subscription_ends_the_stream() {
    let server = MockWs::start(refusal).await;
    let subscription = MarketDataSubscription::trades_and_book(&["NOPE/USDT"]);
    let (mut events, task) = service(&server).subscribe(subscription, 8).await.unwrap();
    assert!(next(&mut events).await.is_none());
    task.await.unwrap();
}

#[tokio::test]
async fn an_observer_is_told_of_a_refusal() {
    let server = MockWs::start(refusal).await;
    let subscription = MarketDataSubscription::trades_and_book(&["NOPE/USDT"]);
    let (mut events, _task) = service(&server)
        .subscribe_observed(subscription, 8)
        .await
        .unwrap();
    loop {
        let event = next(&mut events).await.expect("an open stream");
        if let StreamObservation::SubscriptionResponse { success, .. } = event.payload {
            assert!(!success);
            break;
        }
    }
}

#[tokio::test]
async fn a_silent_server_is_left() {
    let server = MockWs::start(|request| vec![accepted(request)]).await;
    let mut service = service(&server);
    service.silence = Duration::from_millis(100);
    let subscription = MarketDataSubscription::trades_and_book(&["BTC/USDT"]);
    let (mut events, _task) = service.subscribe(subscription, 8).await.unwrap();
    let event = next(&mut events).await;
    assert!(matches!(event, Some(MarketDataEvent::Reconnected { .. })));
    assert!(server.connections().len() >= 2);
}
