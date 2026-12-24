use super::*;
use tradersdk_testkit::{Answer, MockHttp, MockWs};

const WAIT: Duration = Duration::from_secs(5);

fn recorded(text: &str) -> Value {
    serde_json::from_str(text).expect("recorded data")
}

async fn exchange() -> MockHttp {
    let server = MockHttp::start().await;
    for (path, answer) in [
        (
            "/api/v4/spot/currency_pairs",
            include_str!("../../tests/data/currency_pairs.json"),
        ),
        (
            "/api/v4/futures/usdt/contracts",
            include_str!("../../tests/data/contracts_usdt.json"),
        ),
        (
            "/api/v4/futures/btc/contracts",
            include_str!("../../tests/data/contracts_btc.json"),
        ),
    ] {
        server.on("GET", path, Answer::json(recorded(answer)));
    }
    server.on(
        "GET",
        "/api/v4/futures/usd1/contracts",
        Answer::json(json!([])),
    );
    server
}

fn accepted(request: &Value) -> Vec<Value> {
    vec![json!({"id": request["id"], "channel": request["channel"],
        "event": request["event"], "error": null, "result": {"status": "success"}})]
}

fn refusing(code: i64) -> impl Fn(&Value) -> Vec<Value> {
    move |request| {
        vec![json!({"id": request["id"], "channel": request["channel"],
            "event": "subscribe", "error": {"code": code, "message": "no"}})]
    }
}

async fn start(
    market: MarketType,
    server: &MockWs,
    silence: Duration,
) -> (mpsc::Receiver<MarketDataEvent>, JoinHandle<()>, MockHttp) {
    let http = exchange().await;
    let mut service = MarketStreamService::new(market)
        .with_ws_url(server.url())
        .with_rest_api_url(format!("{}/api/v4", http.url()));
    service.silence = silence;
    let subscription = MarketDataSubscription::trades_and_book(&["BTC_USDT"]);
    let (events, task) = service.subscribe(subscription, 64).await.unwrap();
    (events, task, http)
}

async fn next(events: &mut mpsc::Receiver<MarketDataEvent>) -> Option<MarketDataEvent> {
    tokio::time::timeout(WAIT, events.recv())
        .await
        .expect("an event in time")
}

fn book(channel: &str, full: bool, first: u64, last: u64, bid: &str) -> Value {
    let mut result = json!({"t": 1_798_106_342_000_i64, "s": "ob.BTC_USDT.50",
        "u": last, "b": [["47000.1", bid]], "a": [["47000.2", "200"]]});
    match full {
        true => result["full"] = json!(true),
        false => result["U"] = json!(first),
    }
    json!({"channel": channel, "event": "update", "result": result})
}

fn book_of(event: Option<MarketDataEvent>) -> BookUpdate {
    match event {
        Some(MarketDataEvent::Book(book)) => book,
        other => panic!("not a book: {other:?}"),
    }
}

fn subscriptions(server: &MockWs, event: &str) -> usize {
    let frames = server.frames();
    let books = frames.iter().filter(|f| {
        f["event"] == event && f["channel"].as_str().is_some_and(|c| c.ends_with(".obu"))
    });
    books.count()
}

#[tokio::test]
async fn contract_books_and_trades_are_in_coins() {
    let server = MockWs::start(accepted).await;
    let (mut events, _task, http) = start(MarketType::Swap, &server, SILENCE).await;
    server
        .until("subscriptions", |s| s.frames().len() >= 2)
        .await;
    assert_eq!(server.frames()[1]["payload"], json!(["ob.BTC_USDT.50"]));

    server.push(book("futures.obu", true, 0, 100, "100"));
    let snapshot = book_of(next(&mut events).await);
    assert_eq!(snapshot.kind, BookUpdateKind::Snapshot);
    assert_eq!(snapshot.symbol, "BTC_USDT");
    assert_eq!(snapshot.last_seq, Some(100));
    // A contract is 0.0001 BTC.
    assert_eq!(snapshot.bids[0].quantity, 0.01);
    assert_eq!(snapshot.asks[0].quantity, 0.02);

    server.push(book("futures.obu", false, 101, 105, "0"));
    let delta = book_of(next(&mut events).await);
    assert_eq!(delta.kind, BookUpdateKind::Delta);
    assert_eq!((delta.first_seq, delta.last_seq), (Some(101), Some(105)));
    assert_eq!(delta.bids[0].quantity, 0.0);

    server.push(
        json!({"channel": "futures.trades", "event": "update", "result": [
            {"id": 42, "contract": "BTC_USDT", "size": -300, "price": "47000.5",
             "create_time": 1_798_106_342, "create_time_ms": 1_798_106_342_123_i64}
        ]}),
    );
    let Some(MarketDataEvent::Trade(trade)) = next(&mut events).await else {
        panic!("not a trade");
    };
    assert_eq!(trade.trade_id, "42");
    assert_eq!((trade.price, trade.quantity), (47000.5, 0.03));
    assert_eq!(trade.taker_side, TakerSide::Sell);
    assert_eq!(trade.ts_exchange_ms, 1_798_106_342_123);
    assert!(http
        .requests()
        .iter()
        .all(|r| !r.path.contains("order_book")));
}

#[tokio::test]
async fn spot_trades_are_read() {
    let server = MockWs::start(accepted).await;
    let (mut events, _task, _http) = start(MarketType::Spot, &server, SILENCE).await;
    server
        .until("subscriptions", |s| s.frames().len() >= 2)
        .await;
    server.push(
        json!({"channel": "spot.trades", "event": "update", "result":
            {"id": 7, "currency_pair": "BTC_USDT", "side": "buy", "amount": "0.5",
             "price": "47000.5", "create_time": 1_798_106_342,
             "create_time_ms": "1798106342224.000"}
        }),
    );
    let Some(MarketDataEvent::Trade(trade)) = next(&mut events).await else {
        panic!("not a trade");
    };
    assert_eq!((trade.quantity, trade.taker_side), (0.5, TakerSide::Buy));
    assert_eq!(trade.ts_exchange_ms, 1_798_106_342_224);
}

#[tokio::test]
async fn a_book_with_a_gap_is_asked_for_again() {
    let server = MockWs::start(accepted).await;
    let (mut events, _task, http) = start(MarketType::Spot, &server, SILENCE).await;
    server
        .until("subscriptions", |s| s.frames().len() >= 2)
        .await;
    server.push(book("spot.obu", true, 0, 100, "1"));
    book_of(next(&mut events).await);
    server.push(book("spot.obu", false, 103, 104, "1"));
    let Some(MarketDataEvent::Gap { expected, got, .. }) = next(&mut events).await else {
        panic!("not a gap");
    };
    assert_eq!((expected, got), (Some(101), Some(103)));
    server
        .until("a new subscription", |s| subscriptions(s, "subscribe") == 2)
        .await;
    assert_eq!(subscriptions(&server, "unsubscribe"), 1);
    // Changes are not passed on until a whole book is there again.
    server.push(book("spot.obu", false, 105, 106, "1"));
    server.push(book("spot.obu", true, 0, 110, "1"));
    assert_eq!(book_of(next(&mut events).await).last_seq, Some(110));
    assert!(http
        .requests()
        .iter()
        .all(|r| !r.path.contains("order_book")));
}

#[tokio::test]
async fn a_lost_connection_is_opened_again() {
    let server = MockWs::start(accepted).await;
    let (mut events, _task, _http) = start(MarketType::Spot, &server, SILENCE).await;
    server
        .until("subscriptions", |s| s.frames().len() >= 2)
        .await;
    server.disconnect();
    assert!(matches!(
        next(&mut events).await,
        Some(MarketDataEvent::Reconnected { .. })
    ));
    assert_eq!(server.connections().len(), 2);
}

#[tokio::test]
async fn a_silent_server_is_left() {
    let server = MockWs::start(accepted).await;
    let silence = Duration::from_millis(200);
    let (mut events, _task, _http) = start(MarketType::Spot, &server, silence).await;
    assert!(matches!(
        next(&mut events).await,
        Some(MarketDataEvent::Reconnected { .. })
    ));
}

#[tokio::test]
async fn a_refused_subscription_ends_the_stream() {
    let server = MockWs::start(refusing(2)).await;
    let (mut events, task, _http) = start(MarketType::Spot, &server, SILENCE).await;
    assert!(next(&mut events).await.is_none());
    task.await.unwrap();
    assert_eq!(server.connections().len(), 1);
}

#[tokio::test]
async fn a_failure_of_gate_is_tried_again() {
    let server = MockWs::start(refusing(SERVER_ERROR)).await;
    let (_events, _task, _http) = start(MarketType::Spot, &server, SILENCE).await;
    server
        .until("another try", |s| s.connections().len() >= 2)
        .await;
}

#[tokio::test]
async fn an_unknown_symbol_is_an_error() {
    let http = exchange().await;
    let service = MarketStreamService::new(MarketType::Swap).with_rest_api_url(http.url());
    let subscription = MarketDataSubscription::trades_and_book(&["NOPE_USDT"]);
    assert!(service.subscribe(subscription, 8).await.is_err());
}
