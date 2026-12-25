//! The public stream of trades and order books.

mod common;

use common::{mount, recorded};
use serde_json::{json, Value};
use std::time::Duration;
use tokio::sync::mpsc;
use tradersdk_core::models::*;
use tradersdk_core::traits::MarketDataStream;
use tradersdk_hyperliquid::MarketStreamService;
use tradersdk_testkit::{MockHttp, MockWs};

fn reply(frame: &Value) -> Vec<Value> {
    match frame["method"].as_str() {
        Some("subscribe") => vec![json!({ "channel": "subscriptionResponse", "data": frame })],
        Some("ping") => vec![json!({ "channel": "pong" })],
        _ => Vec::new(),
    }
}

fn trade(tid: u64, time: i64) -> Value {
    json!({ "coin": "BTC", "side": "A", "px": "47000.0", "sz": "0.5", "time": time, "tid": tid })
}

fn trades(rows: Vec<Value>) -> Value {
    json!({ "channel": "trades", "data": rows })
}

async fn stream(socket: &MockWs) -> (MockHttp, MarketStreamService) {
    let server = MockHttp::start().await;
    mount(&server);
    let stream = MarketStreamService::new(false, MarketType::Swap)
        .with_http_url(server.url())
        .with_ws_url(socket.url());
    (server, stream)
}

async fn next<T>(events: &mut mpsc::Receiver<T>) -> T {
    tokio::time::timeout(Duration::from_secs(5), events.recv())
        .await
        .expect("an event in time")
        .expect("the stream goes on")
}

fn id(event: MarketDataEvent) -> String {
    match event {
        MarketDataEvent::Trade(trade) => trade.trade_id,
        other => panic!("{other:?}"),
    }
}

#[tokio::test]
async fn trades_and_books_are_passed_on_and_missed_trades_after_a_reconnect() {
    let socket = MockWs::start(reply).await;
    let (_server, stream) = stream(&socket).await;
    let asked = MarketDataSubscription::trades_and_book(&["BTC/USDC:USDC"]);
    let (mut events, task) = stream.subscribe(asked, 16).await.unwrap();
    socket
        .until("both subscriptions", |ws| ws.frames().len() == 2)
        .await;

    // The first list is of trades made before the stream.
    socket.push(trades(vec![trade(1, 1_000)]));
    socket.push(trades(vec![trade(2, 2_000)]));
    socket.push(json!({ "channel": "l2Book", "data": recorded("l2_book") }));
    assert_eq!(id(next(&mut events).await), "2");
    let MarketDataEvent::Book(book) = next(&mut events).await else {
        panic!("a book was expected");
    };
    assert_eq!(
        (book.symbol.as_str(), book.kind),
        ("BTC", BookUpdateKind::Snapshot)
    );
    assert!(book.bids[0].price < book.asks[0].price);

    socket.disconnect();
    let event = next(&mut events).await;
    assert!(
        matches!(event, MarketDataEvent::Reconnected { .. }),
        "{event:?}"
    );
    socket
        .until("subscribed again", |ws| ws.frames().len() >= 4)
        .await;
    socket.push(trades(vec![trade(2, 2_000), trade(3, 3_000)]));
    assert_eq!(id(next(&mut events).await), "3");
    task.abort();
}

/// What the exchange sends for a subscription it does not take.
fn refuse(frame: &Value) -> Vec<Value> {
    match frame["method"].as_str() {
        Some("subscribe") => {
            let text = format!("Invalid subscription {frame}");
            vec![json!({ "channel": "error", "data": text })]
        }
        _ => Vec::new(),
    }
}

#[tokio::test]
async fn a_refused_subscription_is_reported() {
    let socket = MockWs::start(refuse).await;
    let (_server, stream) = stream(&socket).await;
    let asked = MarketDataSubscription::trades_and_book(&["BTC"]);

    let (mut events, task) = stream.subscribe(asked.clone(), 16).await.unwrap();
    let event = tokio::time::timeout(Duration::from_secs(5), events.recv()).await;
    assert!(matches!(event, Ok(None)), "the stream ends: {event:?}");
    task.await.unwrap();

    let (mut events, task) = stream.subscribe_observed(asked, 16).await.unwrap();
    loop {
        let event = next(&mut events).await;
        if let StreamObservation::SubscriptionResponse { success, .. } = event.payload {
            assert!(!success);
            break;
        }
    }
    task.abort();
}

#[tokio::test]
async fn an_unknown_coin_is_not_subscribed() {
    let socket = MockWs::start(reply).await;
    let (_server, stream) = stream(&socket).await;
    let asked = MarketDataSubscription::trades_and_book(&["NOPE"]);
    assert!(stream.subscribe(asked, 16).await.is_err());
    assert!(socket.connections().is_empty());
}

#[tokio::test]
async fn a_stream_and_a_trader_of_one_config_load_the_list_once() {
    let server = tradersdk_testkit::MockHttp::start().await;
    common::mount(&server);
    let socket = tradersdk_testkit::MockWs::start(|_| Vec::new()).await;
    let config =
        tradersdk_core::exchange::ExchangeConfig::new(tradersdk_core::exchange::MarketType::Swap)
            .http_host(server.url())
            .ws_host(socket.url());
    let trader = tradersdk_hyperliquid::HyperliquidTrader::with_config(config.clone()).unwrap();
    let stream = tradersdk_hyperliquid::MarketStreamService::with_config(config);
    tradersdk_testkit::shares_instruments(&server, &socket, &trader, &stream, common::SWAP).await;
}
