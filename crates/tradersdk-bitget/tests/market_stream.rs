//! Public trades and order books over a local WebSocket.

use std::time::Duration;

use serde_json::{json, Value};
use tradersdk_bitget::MarketStreamService;
use tradersdk_core::models::{
    BookUpdate, BookUpdateKind, MarketDataEvent, MarketDataSubscription, MarketType, TakerSide,
};
use tradersdk_core::traits::MarketDataStream;
use tradersdk_testkit::MockWs;

fn answer(frame: &Value) -> Vec<Value> {
    let event = frame["op"].clone();
    frame["args"]
        .as_array()
        .map(|args| {
            args.iter()
                .map(|arg| json!({"event": event, "arg": arg}))
                .collect()
        })
        .unwrap_or_default()
}

fn book(action: &str, pseq: u64, seq: u64, bid: &str) -> Value {
    json!({
        "action": action,
        "arg": {"instType": "USDT-FUTURES", "channel": "books", "instId": "BTCUSDT"},
        "data": [{
            "asks": [["48001.0", "2"]], "bids": [[bid, "0.5"]],
            "ts": "1798106413428", "seq": seq, "pseq": pseq,
        }],
    })
}

fn subscription(symbol: &str, trades: bool, depth: Option<u32>) -> MarketDataSubscription {
    MarketDataSubscription {
        symbols: vec![symbol.into()],
        trades,
        book: true,
        book_depth: depth,
    }
}

async fn next(events: &mut tokio::sync::mpsc::Receiver<MarketDataEvent>) -> MarketDataEvent {
    tokio::time::timeout(Duration::from_secs(10), events.recv())
        .await
        .expect("an event in time")
        .expect("the stream goes on")
}

async fn next_book(events: &mut tokio::sync::mpsc::Receiver<MarketDataEvent>) -> BookUpdate {
    match next(events).await {
        MarketDataEvent::Book(book) => book,
        other => panic!("not a book: {other:?}"),
    }
}

#[tokio::test]
async fn a_book_is_a_snapshot_and_linked_updates_and_a_gap_asks_again() {
    let socket = MockWs::start(answer).await;
    let service = MarketStreamService::new(false, MarketType::Swap).with_ws_url(socket.url());
    let (mut events, task) = service
        .subscribe(subscription("BTC/USDT:USDT", false, None), 16)
        .await
        .unwrap();
    socket
        .until("a subscription", |seen| !seen.frames().is_empty())
        .await;
    assert_eq!(
        socket.frames()[0],
        json!({"op": "subscribe", "args": [
            {"instType": "USDT-FUTURES", "channel": "books", "instId": "BTCUSDT"},
        ]})
    );

    // An update before the snapshot has nothing to change.
    socket.push(book("update", 8, 9, "47999.0"));
    socket.push(book("snapshot", 0, 10, "48000.0"));
    let first = next_book(&mut events).await;
    assert_eq!(
        (first.kind, first.last_seq, first.prev_seq),
        (BookUpdateKind::Snapshot, Some(10), None)
    );
    assert_eq!(
        (first.bids[0].price, first.bids[0].quantity),
        (48_000.0, 0.5)
    );
    assert_eq!(first.ts_exchange_ms, 1_798_106_413_428);
    assert!(first.ts_local_ns > 0);

    socket.push(book("update", 10, 12, "48000.0"));
    let update = next_book(&mut events).await;
    assert_eq!(
        (update.kind, update.prev_seq, update.last_seq),
        (BookUpdateKind::Delta, Some(10), Some(12))
    );

    socket.push(book("update", 15, 16, "48000.0"));
    let MarketDataEvent::Gap { expected, got, .. } = next(&mut events).await else {
        panic!("no gap")
    };
    assert_eq!((expected, got), (Some(12), Some(15)));
    socket
        .until("a new book is asked for", |seen| seen.frames().len() == 3)
        .await;
    let ops: Vec<Value> = socket.frames()[1..]
        .iter()
        .map(|frame| frame["op"].clone())
        .collect();
    assert_eq!(ops, [json!("unsubscribe"), json!("subscribe")]);

    // An update of the old book does not reach the reader.
    socket.push(book("update", 16, 17, "48000.0"));
    socket.push(book("snapshot", 0, 20, "48000.0"));
    let fresh = next_book(&mut events).await;
    assert_eq!(
        (fresh.kind, fresh.last_seq),
        (BookUpdateKind::Snapshot, Some(20))
    );

    socket.disconnect();
    assert!(matches!(
        next(&mut events).await,
        MarketDataEvent::Reconnected { .. }
    ));
    socket
        .until("subscribed again", |seen| seen.frames().len() == 4)
        .await;
    // The book of the old connection is not continued.
    socket.push(book("update", 20, 21, "48000.0"));
    socket.push(book("snapshot", 0, 30, "48000.0"));
    assert_eq!(next_book(&mut events).await.last_seq, Some(30));
    task.abort();
}

#[tokio::test]
async fn trades_are_new_ones_oldest_first() {
    let socket = MockWs::start(answer).await;
    let service = MarketStreamService::new(false, MarketType::Spot).with_ws_url(socket.url());
    let (mut events, task) = service
        .subscribe(subscription("BTC/USDT", true, Some(5)), 16)
        .await
        .unwrap();
    socket
        .until("a subscription", |seen| !seen.frames().is_empty())
        .await;
    let args = socket.frames()[0]["args"].clone();
    assert_eq!(
        args,
        json!([
            {"instType": "SPOT", "channel": "trade", "instId": "BTCUSDT"},
            {"instType": "SPOT", "channel": "books5", "instId": "BTCUSDT"},
        ])
    );
    let trades = |action: &str, ids: &[&str]| {
        let rows: Vec<Value> = ids
            .iter()
            .map(|id| {
                json!({
                    "tradeId": id, "price": "48000.5", "size": "0.001", "side": "sell",
                    "ts": "1798106413428",
                })
            })
            .collect();
        json!({"action": action, "arg": {"instType": "SPOT", "channel": "trade",
            "instId": "BTCUSDT"}, "data": rows})
    };
    socket.push(trades("snapshot", &["1"]));
    socket.push(trades("update", &["3", "2"]));
    for id in ["2", "3"] {
        let MarketDataEvent::Trade(trade) = next(&mut events).await else {
            panic!("no trade")
        };
        assert_eq!(
            (trade.trade_id.as_str(), trade.quantity, trade.taker_side),
            (id, 0.001, TakerSide::Sell)
        );
    }
    task.abort();
}

#[tokio::test]
async fn a_refused_subscription_ends_the_stream() {
    let socket = MockWs::start(|frame| {
        vec![json!({
            "event": "error", "arg": frame["args"][0], "code": 30001, "msg": "doesn't exist",
        })]
    })
    .await;
    let service = MarketStreamService::new(false, MarketType::Spot).with_ws_url(socket.url());
    let (mut events, task) = service
        .subscribe(subscription("NOPE/USDT", false, None), 16)
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), task)
        .await
        .expect("the task ends")
        .unwrap();
    assert!(events.recv().await.is_none());
}

#[test]
fn demo_trading_has_hosts_of_its_own() {
    let url = |testnet| {
        MarketStreamService::new(testnet, MarketType::Swap)
            .get_ws_url()
            .to_owned()
    };
    assert_eq!(url(false), "wss://ws.bitget.com/v2/ws/public");
    assert_eq!(url(true), "wss://wspap.bitget.com/v2/ws/public");
}
