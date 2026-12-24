//! What the reader sees when snapshots come late, a symbol has none, or the broker goes
//! away. Runs against the small NATS server in `fake`.

mod fake;

use futures_util::StreamExt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc::Receiver;
use tradersdk_core::models::{
    BookUpdate, BookUpdateKind, MarketDataEvent, MarketDataSubscription, MarketType,
    OrderbookLevel, PublicTrade, TakerSide,
};
use tradersdk_core::MarketDataStream;
use tradersdk_stream::envelope::{snapshot_subject, subject, Envelope, Kind};
use tradersdk_stream::Stream;

/// An edge whose book is one bid at "price = number of the last message".
struct Edge {
    client: async_nats::Client,
}

impl Edge {
    async fn start(url: &str) -> Self {
        let client = async_nats::connect(url).await.unwrap();
        Self { client }
    }

    /// Answer the snapshot requests of a symbol with the number in the result, less `lag`.
    async fn serve_snapshots(&self, symbol: &'static str, lag: u64) -> Arc<AtomicU64> {
        let last = Arc::new(AtomicU64::new(1));
        let subject = snapshot_subject("binance", "spot", symbol).unwrap();
        let mut requests = self.client.subscribe(subject).await.unwrap();
        let (client, number) = (self.client.clone(), last.clone());
        tokio::spawn(async move {
            while let Some(request) = requests.next().await {
                let n = number.load(Ordering::SeqCst).saturating_sub(lag).max(1);
                let body = wire(symbol, n, &book(symbol, BookUpdateKind::Snapshot, n));
                client.publish(request.reply.unwrap(), body).await.unwrap();
            }
        });
        self.client.flush().await.unwrap();
        last
    }

    async fn delta(&self, symbol: &str, n: u64) {
        let event = book(symbol, BookUpdateKind::Delta, n);
        self.publish(symbol, Kind::Book, n, &event).await;
    }

    async fn publish(&self, symbol: &str, kind: Kind, n: u64, event: &MarketDataEvent) {
        let subject = subject("binance", "spot", symbol, kind).unwrap();
        let body = wire(symbol, n, event);
        self.client.publish(subject, body).await.unwrap();
        self.client.flush().await.unwrap();
    }
}

fn book(symbol: &str, kind: BookUpdateKind, n: u64) -> MarketDataEvent {
    MarketDataEvent::Book(BookUpdate {
        exchange: "binance".into(),
        symbol: symbol.into(),
        kind,
        bids: vec![OrderbookLevel {
            price: n as f64,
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

fn trade(symbol: &str) -> MarketDataEvent {
    MarketDataEvent::Trade(PublicTrade {
        exchange: "binance".into(),
        symbol: symbol.into(),
        trade_id: "t".into(),
        price: 1.0,
        quantity: 1.0,
        taker_side: TakerSide::Buy,
        ts_exchange_ms: 1_796_157_232_000,
        ts_local_ns: 1,
    })
}

fn wire(symbol: &str, n: u64, event: &MarketDataEvent) -> bytes::Bytes {
    let env = Envelope::from_event("spot", symbol, "run-1", n, 1_796_157_232_000_001, event);
    serde_json::to_vec(&env.unwrap()).unwrap().into()
}

/// The next event as text: "BTCUSDT snapshot 3", "BTCUSDT gap Some(4) Some(6)".
async fn next(rx: &mut Receiver<MarketDataEvent>) -> String {
    let event = tokio::time::timeout(Duration::from_secs(10), rx.recv())
        .await
        .expect("event in time")
        .expect("open");
    match event {
        MarketDataEvent::Book(b) => {
            let kind = match b.kind {
                BookUpdateKind::Snapshot => "snapshot",
                BookUpdateKind::Delta => "delta",
            };
            format!("{} {kind} {}", b.symbol, b.bids[0].price)
        }
        MarketDataEvent::Trade(t) => format!("{} trade", t.symbol),
        MarketDataEvent::Gap {
            symbol,
            expected,
            got,
            ..
        } => format!("{symbol} gap {expected:?} {got:?}"),
        MarketDataEvent::Reconnected { exchange, .. } => format!("{exchange} reconnected"),
    }
}

async fn subscribe(url: &str, sub: MarketDataSubscription) -> Receiver<MarketDataEvent> {
    let stream = Stream::connect(url, "test-token").await.unwrap();
    let market = stream.market("binance", MarketType::Spot);
    market.subscribe(sub, 1024).await.unwrap().0
}

#[tokio::test]
async fn a_late_snapshot_service_never_leaves_a_hole_in_the_book() {
    let broker = fake::Broker::start().await;
    let edge = Edge::start(&broker.url()).await;
    let last = edge.serve_snapshots("BTCUSDT", 5).await;
    let sub = MarketDataSubscription {
        trades: false,
        ..MarketDataSubscription::trades_and_book(&["BTCUSDT"])
    };
    let mut rx = subscribe(&broker.url(), sub).await;
    assert_eq!(next(&mut rx).await, "BTCUSDT snapshot 1");

    // The service always lags five messages, and every 40th message is lost on the way.
    let end = 200;
    let publisher = tokio::spawn(async move {
        for n in 2..=end {
            last.store(n, Ordering::SeqCst);
            if n % 40 != 0 {
                edge.delta("BTCUSDT", n).await;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        // Quiet market: the service catches up.
        last.store(end + 5, Ordering::SeqCst);
        edge
    });

    let (mut at, mut valid, mut gaps) = (1, true, 0);
    while at < end - 1 {
        let event = next(&mut rx).await;
        let words: Vec<&str> = event.split(' ').collect();
        match words[1] {
            "gap" => {
                valid = false;
                gaps += 1;
            }
            "snapshot" => {
                at = words[2].parse().unwrap();
                valid = true;
            }
            "delta" => {
                assert!(valid, "{event} after a gap without a snapshot");
                assert_eq!(words[2].parse::<u64>().unwrap(), at + 1, "hole in the book");
                at += 1;
            }
            _ => panic!("{event}"),
        }
    }
    assert!(gaps >= 1, "lost messages are reported");
    publisher.await.unwrap();
}

#[tokio::test]
async fn a_symbol_without_a_snapshot_does_not_hold_up_the_others() {
    let broker = fake::Broker::start().await;
    let edge = Edge::start(&broker.url()).await;
    edge.serve_snapshots("BTCUSDT", 0).await;
    // AAAUSDT comes first in the order of requests and nobody serves it.
    let sub = MarketDataSubscription::trades_and_book(&["AAAUSDT", "BTCUSDT"]);
    let mut rx = subscribe(&broker.url(), sub).await;

    let mut first = vec![next(&mut rx).await, next(&mut rx).await];
    first.sort();
    assert_eq!(first, ["AAAUSDT gap None None", "BTCUSDT snapshot 1"]);

    edge.delta("BTCUSDT", 2).await;
    assert_eq!(next(&mut rx).await, "BTCUSDT delta 2");
    edge.publish("AAAUSDT", Kind::Trade, 1, &trade("AAAUSDT"))
        .await;
    assert_eq!(next(&mut rx).await, "AAAUSDT trade");

    // Its deltas are held until somebody serves the symbol.
    edge.delta("AAAUSDT", 2).await;
    edge.serve_snapshots("AAAUSDT", 0).await;
    assert_eq!(next(&mut rx).await, "AAAUSDT snapshot 1");
    assert_eq!(next(&mut rx).await, "AAAUSDT delta 2");
}

#[tokio::test]
async fn a_lost_broker_is_reported_and_the_books_come_back_without_a_message() {
    let broker = fake::Broker::start().await;
    let edge = Edge::start(&broker.url()).await;
    let last = edge.serve_snapshots("BTCUSDT", 0).await;
    let sub = MarketDataSubscription::trades_and_book(&["BTCUSDT"]);
    let mut rx = subscribe(&broker.url(), sub).await;
    assert_eq!(next(&mut rx).await, "BTCUSDT snapshot 1");
    edge.publish("BTCUSDT", Kind::Trade, 1, &trade("BTCUSDT"))
        .await;
    assert_eq!(next(&mut rx).await, "BTCUSDT trade");

    broker.down();
    assert_eq!(next(&mut rx).await, "BTCUSDT gap None None");
    last.store(9, Ordering::SeqCst);
    broker.up();
    assert_eq!(next(&mut rx).await, "binance reconnected");
    assert_eq!(next(&mut rx).await, "BTCUSDT snapshot 9");

    // Trades 2 to 4 went by during the outage: `reconnected` covered them.
    edge.publish("BTCUSDT", Kind::Trade, 5, &trade("BTCUSDT"))
        .await;
    assert_eq!(next(&mut rx).await, "BTCUSDT trade");
    edge.delta("BTCUSDT", 10).await;
    assert_eq!(next(&mut rx).await, "BTCUSDT delta 10");
}

#[tokio::test]
async fn a_lost_trade_restarts_the_book_and_is_reported_once() {
    let broker = fake::Broker::start().await;
    let edge = Edge::start(&broker.url()).await;
    edge.serve_snapshots("BTCUSDT", 0).await;
    let sub = MarketDataSubscription::trades_and_book(&["BTCUSDT"]);
    let mut rx = subscribe(&broker.url(), sub).await;
    assert_eq!(next(&mut rx).await, "BTCUSDT snapshot 1");
    for n in [1, 3] {
        edge.publish("BTCUSDT", Kind::Trade, n, &trade("BTCUSDT"))
            .await;
    }
    for expected in [
        "BTCUSDT trade",
        "BTCUSDT gap Some(2) Some(3)",
        "BTCUSDT trade",
        "BTCUSDT snapshot 1",
    ] {
        assert_eq!(next(&mut rx).await, expected);
    }
}
