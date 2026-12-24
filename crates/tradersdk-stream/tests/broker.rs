//! End to end: a fake edge publishes and serves snapshots, the client reads through the
//! TraderSDK trait. Runs against the NATS server at STREAM_TEST_NATS_URL (for example a
//! local `nats-server -p 14222`) when it is set, otherwise against the small one in `fake`.

mod fake;

use futures_util::StreamExt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tradersdk_core::models::{
    BookUpdate, BookUpdateKind, MarketDataEvent, MarketDataSubscription, MarketType,
    OrderbookLevel, PublicTrade, TakerSide,
};
use tradersdk_core::MarketDataStream;
use tradersdk_stream::envelope::{snapshot_subject, subject, Envelope, Kind};
use tradersdk_stream::Stream;

fn book(kind: BookUpdateKind, price: f64) -> MarketDataEvent {
    MarketDataEvent::Book(BookUpdate {
        exchange: "binance".into(),
        symbol: "BTCUSDT".into(),
        kind,
        bids: vec![OrderbookLevel {
            price,
            quantity: 1.0,
        }],
        asks: vec![],
        first_seq: None,
        last_seq: None,
        prev_seq: None,
        ts_exchange_ms: 1_796_157_232_000,
        ts_local_ns: 1,
    })
}

fn trade(id: &str) -> MarketDataEvent {
    MarketDataEvent::Trade(PublicTrade {
        exchange: "binance".into(),
        symbol: "BTCUSDT".into(),
        trade_id: id.into(),
        price: 97000.5,
        quantity: 0.01,
        taker_side: TakerSide::Buy,
        ts_exchange_ms: 1_796_157_232_000,
        ts_local_ns: 1,
    })
}

fn wire(seq: u64, e: &MarketDataEvent) -> bytes::Bytes {
    let env =
        Envelope::from_event("spot", "BTCUSDT", "run-1", seq, 1_796_157_232_000_001, e).unwrap();
    serde_json::to_vec(&env).unwrap().into()
}

async fn next(rx: &mut tokio::sync::mpsc::Receiver<MarketDataEvent>) -> MarketDataEvent {
    tokio::time::timeout(Duration::from_secs(5), rx.recv())
        .await
        .expect("event in time")
        .expect("open")
}

#[tokio::test]
async fn subscribe_resync_and_gap_through_a_broker() {
    let broker = fake::Broker::start().await;
    let url = std::env::var("STREAM_TEST_NATS_URL").unwrap_or_else(|_| broker.url());
    let edge = async_nats::connect(&url).await.unwrap();
    let book_subject = subject("binance", "spot", "BTCUSDT", Kind::Book).unwrap();
    let trade_subject = subject("binance", "spot", "BTCUSDT", Kind::Trade).unwrap();

    // Fake edge: the book is "price = last seq", the snapshot covers the last delta sent.
    let last_book = Arc::new(AtomicU64::new(0));
    let mut snaps = edge
        .subscribe(snapshot_subject("binance", "spot", "BTCUSDT").unwrap())
        .await
        .unwrap();
    let (responder, last) = (edge.clone(), last_book.clone());
    tokio::spawn(async move {
        while let Some(req) = snaps.next().await {
            let n = last.load(Ordering::SeqCst);
            let body = wire(n, &book(BookUpdateKind::Snapshot, n as f64));
            responder.publish(req.reply.unwrap(), body).await.unwrap();
        }
    });
    edge.flush().await.unwrap();
    let publish_book = |n: u64| {
        let (edge, subj, last) = (edge.clone(), book_subject.clone(), last_book.clone());
        async move {
            last.store(n, Ordering::SeqCst);
            edge.publish(subj, wire(n, &book(BookUpdateKind::Delta, n as f64)))
                .await
                .unwrap();
            edge.flush().await.unwrap();
        }
    };

    // Deltas 1..=3 happen before the client exists; the snapshot covers them.
    for n in 1..=3 {
        publish_book(n).await;
    }

    let stream = Stream::connect(&url, "test-token").await.unwrap();
    let market = stream.market("binance", MarketType::Spot);
    assert_eq!(market.exchange_name(), "binance");
    let (mut rx, task) = market
        .subscribe(MarketDataSubscription::trades_and_book(&["BTCUSDT"]), 64)
        .await
        .unwrap();

    match next(&mut rx).await {
        MarketDataEvent::Book(b) => {
            assert_eq!(b.kind, BookUpdateKind::Snapshot);
            assert_eq!(b.bids[0].price, 3.0);
        }
        e => panic!("first event must be the snapshot, got {e:?}"),
    }
    let bill = stream.bill();
    assert_eq!(bill.open.len(), 2, "trade and book channels are metered");
    assert!((bill.usd_per_hour - 0.12 / 730.0).abs() < 1e-12);

    edge.publish(trade_subject.clone(), wire(1, &trade("t1")))
        .await
        .unwrap();
    publish_book(4).await;
    publish_book(5).await;
    // Delta 6 is lost on the way: the edge sends 7.
    last_book.store(6, Ordering::SeqCst);
    publish_book(7).await;
    publish_book(8).await;
    edge.publish(trade_subject.clone(), wire(2, &trade("t2")))
        .await
        .unwrap();
    edge.flush().await.unwrap();

    let mut book_log: Vec<String> = Vec::new();
    let mut trades = Vec::new();
    let mut top = 0.0;
    while trades.len() < 2 || top != 8.0 {
        match next(&mut rx).await {
            MarketDataEvent::Book(b) => {
                top = b.bids[0].price;
                book_log.push(format!(
                    "{} {}",
                    if b.kind == BookUpdateKind::Snapshot {
                        "snapshot"
                    } else {
                        "delta"
                    },
                    top
                ))
            }
            MarketDataEvent::Gap { expected, got, .. } => {
                book_log.push(format!("gap {expected:?} {got:?}"))
            }
            MarketDataEvent::Trade(t) => trades.push(t.trade_id),
            e => panic!("unexpected {e:?}"),
        }
    }
    assert_eq!(trades, ["t1", "t2"]);
    // The resync snapshot covers whatever the edge had sent by then (7 or 8); deltas
    // it already covers are dropped, later ones continue without a hole.
    assert_eq!(book_log[..3], ["delta 4", "delta 5", "gap Some(6) Some(7)"]);
    let ok = book_log[3..] == ["snapshot 7", "delta 8"] || book_log[3..] == ["snapshot 8"];
    assert!(ok, "after the gap: {book_log:?}");

    task.abort();
    let _ = task.await;
    assert!(
        stream.bill().open.is_empty(),
        "channels close when the task ends"
    );
}
