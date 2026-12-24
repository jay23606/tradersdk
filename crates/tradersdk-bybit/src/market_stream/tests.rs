use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::net::TcpListener;
use tradersdk_core::models::LocalBook;
use tradersdk_testkit::MockWs;

const TRADES: &str = "publicTrade.BTCUSDT";
const BOOK: &str = "orderbook.50.BTCUSDT";

fn trade(id: &str) -> Value {
    json!({"topic": TRADES, "data": [
        {"T": 1672304486870_i64, "s": "BTCUSDT", "S": "Buy", "v": "0.001", "p": "100.50", "i": id},
    ]})
}

fn book(kind: &str, sequence: u64, bid: &str) -> Value {
    let asks = match kind {
        "snapshot" => json!([["101.00", "2"]]),
        _ => json!([]),
    };
    json!({"topic": BOOK, "type": kind, "ts": 1672304486868_i64, "data": {
        "s": "BTCUSDT", "b": [[bid, "1"]], "a": asks, "u": sequence, "seq": 7,
    }})
}

fn accepted(request: &Value) -> Value {
    json!({"success": true, "ret_msg": "", "conn_id": "c", "op": "subscribe",
        "req_id": request["req_id"]})
}

fn trades_of(symbol: &str) -> MarketDataSubscription {
    MarketDataSubscription {
        symbols: vec![symbol.into()],
        trades: true,
        book: false,
        book_depth: None,
    }
}

async fn next<T>(events: &mut mpsc::Receiver<T>) -> Option<T> {
    tokio::time::timeout(Duration::from_secs(5), events.recv())
        .await
        .expect("an event in time")
}

async fn ends(task: JoinHandle<()>) {
    tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("the task ends in time")
        .expect("the task does not panic");
}

#[test]
fn trades_and_books_are_read() {
    let row = &trade("trade-id")["data"][0];
    let read = parse_trade(TRADES, row, 123).unwrap();
    assert_eq!(read.trade_id, "trade-id");
    assert_eq!(read.taker_side, TakerSide::Buy);
    assert_eq!(read.ts_local_ns, 123);

    let kind = |message: Value| parse_book(BOOK, &message, 1).unwrap().kind;
    assert_eq!(kind(book("snapshot", 100, "1")), BookUpdateKind::Snapshot);
    assert_eq!(kind(book("delta", 101, "1")), BookUpdateKind::Delta);
    // Bybit starts the count again after a restart of its service.
    assert_eq!(kind(book("delta", 1, "1")), BookUpdateKind::Snapshot);
    assert!(!sequence_gap(Some(100), 101));
    assert!(sequence_gap(Some(100), 103));
}

#[test]
fn topics_name_what_bybit_lists() {
    assert_eq!(native(MarketType::Spot, "BTC/USDT"), "BTCUSDT");
    assert_eq!(native(MarketType::Spot, "BTC/USDC"), "BTCUSDC");
    assert_eq!(native(MarketType::Swap, "BTC/USDT:USDT"), "BTCUSDT");
    assert_eq!(native(MarketType::Swap, "BTC/USDC:USDC"), "BTCPERP");
    assert_eq!(native(MarketType::Swap, "btcperp"), "BTCPERP");
    assert_eq!(native(MarketType::Swap, "BTC-25DEC26"), "BTC-25DEC26");

    for (asked, given) in [(1, 1), (20, 1), (123, 50), (500, 200), (5_000, 1_000)] {
        assert_eq!(selected_depth(Some(asked)), given, "{asked}");
    }
    assert_eq!(selected_depth(None), 50);
}

#[tokio::test]
async fn a_book_is_asked_for_again_after_a_gap_and_after_a_lost_connection() {
    let connections = AtomicUsize::new(0);
    let server = MockWs::start(move |request| {
        let mut answers = vec![accepted(request)];
        match request["req_id"].as_str() {
            Some("initial-0") => {
                assert_eq!(request["args"], json!([TRADES, BOOK]));
                answers.extend(match connections.fetch_add(1, Ordering::Relaxed) {
                    0 => vec![
                        book("delta", 99, "99.00"),
                        book("snapshot", 100, "100.00"),
                        book("delta", 101, "100.10"),
                        trade("a"),
                        book("delta", 103, "100.90"),
                        book("delta", 104, "100.90"),
                    ],
                    _ => vec![
                        book("snapshot", 200, "100.50"),
                        book("delta", 201, "100.75"),
                        trade("c"),
                    ],
                });
            }
            Some("again-1") => answers.extend([
                trade("b"),
                book("snapshot", 1, "100.20"),
                book("delta", 2, "100.30"),
            ]),
            _ => return Vec::new(),
        }
        answers
    })
    .await;
    let service = MarketStreamService::new(false, MarketType::Spot).with_ws_url(server.url());
    let subscription = MarketDataSubscription::trades_and_book(&["BTC/USDT"]);
    let (mut events, task) = service.subscribe(subscription, 32).await.unwrap();

    let mut local = LocalBook::new();
    let mut seen = Vec::new();
    while seen.last().is_none_or(|last| last != "trade c") {
        seen.push(match next(&mut events).await.expect("an open stream") {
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
        });
        if seen.last().is_some_and(|last| last == "book 2") {
            assert_eq!(local.best_bid(), Some(100.30));
            server.disconnect();
        }
    }
    assert_eq!(
        seen,
        [
            "book 100",
            "book 101",
            "trade a",
            "gap 102 103",
            "trade b",
            "book 1",
            "book 2",
            "reconnected",
            "book 200",
            "book 201",
            "trade c",
        ]
    );
    assert_eq!(local.best_bid(), Some(100.75));
    assert_eq!(local.best_ask(), Some(101.0));
    drop(events);
    ends(task).await;
}

#[tokio::test]
async fn a_refused_subscription_ends_the_stream() {
    let server = MockWs::start(|request| {
        vec![
            json!({"success": false, "ret_msg": "Invalid symbol", "op": "subscribe",
            "req_id": request["req_id"]}),
        ]
    })
    .await;
    let service = MarketStreamService::new(false, MarketType::Swap).with_ws_url(server.url());
    let (mut events, task) = service.subscribe(trades_of("NOPE"), 4).await.unwrap();
    assert!(next(&mut events).await.is_none());
    ends(task).await;
}

#[tokio::test]
async fn a_silent_server_is_left() {
    let server = MockWs::start(|request| vec![accepted(request)]).await;
    let mut service = MarketStreamService::new(false, MarketType::Swap).with_ws_url(server.url());
    service.silence = Duration::from_millis(100);
    let (mut events, _task) = service.subscribe(trades_of("BTCUSDT"), 4).await.unwrap();
    let event = next(&mut events).await;
    assert!(matches!(event, Some(MarketDataEvent::Reconnected { .. })));
    assert!(server.connections().len() >= 2);
}

#[tokio::test]
async fn an_observed_stream_tells_answers_from_requests_and_counts_each_attempt() {
    let connections = AtomicUsize::new(0);
    let server = MockWs::start(move |request| {
        assert_eq!(request["req_id"], "initial-0");
        let answer =
            |id: &str, success: bool| json!({"op": "subscribe", "req_id": id, "success": success});
        match connections.fetch_add(1, Ordering::Relaxed) {
            0 => {
                let mut mixed = trade("first");
                mixed["data"].as_array_mut().unwrap().insert(0, json!({}));
                vec![
                    answer("unknown", true),
                    answer("initial-0", false),
                    answer("initial-0", true),
                    json!("{"),
                    mixed,
                ]
            }
            _ => vec![answer("initial-0", true), trade("second")],
        }
    })
    .await;
    let service = MarketStreamService::new(false, MarketType::Spot).with_ws_url(server.url());
    let (mut events, task) = service
        .subscribe_observed(trades_of("BTCUSDT"), 1)
        .await
        .unwrap();
    let name = |payload: &StreamObservation| match payload {
        StreamObservation::ConnectAttempt => "attempt".to_owned(),
        StreamObservation::Connected => "connected".to_owned(),
        StreamObservation::SubscriptionSent { request_id, topics } => {
            assert_eq!(topics, &[TRADES]);
            format!("sent {request_id}")
        }
        StreamObservation::SubscriptionResponse {
            request_id,
            topics,
            success,
        } => {
            assert_eq!(topics, &[TRADES]);
            format!("answer {request_id} {success}")
        }
        StreamObservation::UncorrelatedSubscriptionResponse => "uncorrelated".to_owned(),
        StreamObservation::MalformedText => "malformed".to_owned(),
        StreamObservation::TradeParseRejected { topic } => format!("rejected {topic}"),
        StreamObservation::Disconnected { reason } => format!("disconnected {reason}"),
        StreamObservation::Data(MarketDataEvent::Trade(trade)) => trade.trade_id.clone(),
        StreamObservation::Data(MarketDataEvent::Reconnected { .. }) => "reconnected".to_owned(),
        other => panic!("unexpected {other:?}"),
    };
    let mut rows = Vec::new();
    let mut seen = Vec::new();
    while seen.last().is_none_or(|last| last != "second") {
        let row = next(&mut events).await.expect("an open stream");
        seen.push(name(&row.payload));
        if seen.last().is_some_and(|last| last == "first") {
            server.disconnect();
        }
        rows.push(row);
    }
    let first = [
        "attempt",
        "connected",
        "sent initial-0",
        "uncorrelated",
        "answer initial-0 false",
        "uncorrelated",
        "malformed",
        "rejected publicTrade.BTCUSDT",
        "first",
        "disconnected read_or_write_loop_ended",
    ];
    let second = [
        "attempt",
        "connected",
        "sent initial-0",
        "reconnected",
        "answer initial-0 true",
        "second",
    ];
    assert_eq!(seen, [&first[..], &second[..]].concat());
    let (old, new) = rows.split_at(first.len());
    assert_ne!(old[0].attempt_id, new[0].attempt_id);
    for attempt in [old, new] {
        assert!(uuid::Uuid::parse_str(&attempt[0].attempt_id).is_ok());
        for (index, row) in attempt.iter().enumerate() {
            assert_eq!(row.attempt_id, attempt[0].attempt_id);
            assert_eq!(row.sequence, index as u64 + 1);
            assert!(row.observed_ns.parse::<i64>().unwrap() > 0);
        }
    }
    drop(events);
    ends(task).await;
}

#[test]
fn an_observed_trade_has_a_symbol_a_side_numbers_and_a_time() {
    let mut row = trade("first")["data"][0].clone();
    let valid = |row: &Value| valid_observed_trade(TRADES, &parse_trade(TRADES, row, 123).unwrap());
    assert!(valid(&row));
    for (field, value) in [
        ("p", json!("NaN")),
        ("s", json!("ETHUSDT")),
        ("T", json!(0)),
        ("S", json!("?")),
    ] {
        let original = std::mem::replace(&mut row[field], value);
        assert!(!valid(&row), "{field}");
        row[field] = original;
    }
}

#[tokio::test]
async fn a_reader_that_leaves_stops_a_stalled_connection() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let service = MarketStreamService::new(false, MarketType::Spot).with_ws_url(url);
    let (mut events, task) = service
        .subscribe_observed(trades_of("BTCUSDT"), 1)
        .await
        .unwrap();
    let first = next(&mut events).await.unwrap();
    assert!(matches!(first.payload, StreamObservation::ConnectAttempt));
    let _socket = listener.accept().await.unwrap();
    drop(events);
    ends(task).await;
}
