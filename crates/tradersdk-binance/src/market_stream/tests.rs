use super::*;
use tradersdk_core::models::LocalBook;
use tradersdk_testkit::{Answer, MockHttp, MockWs};

const PRICES: &str = "/api/v3/ticker/price";
const DEPTH: &str = "/api/v3/depth";

fn trade(id: u64) -> Value {
    json!({"stream": "btcusdt@trade", "data": {
        "e": "trade", "E": 1798101899915_i64, "s": "BTCUSDT", "t": id, "p": "100.50",
        "q": "0.001", "T": 1798101899914_i64, "m": true, "M": true,
    }})
}

/// A change of the spot book: one bid.
fn change(first: u64, last: u64, bid: &str) -> Value {
    json!({"stream": "btcusdt@depth@100ms", "data": {
        "e": "depthUpdate", "E": 1798101899914_i64, "s": "BTCUSDT",
        "U": first, "u": last, "b": [[bid, "1.00000000"]], "a": [],
    }})
}

/// A change of the book of a contract.
fn contract_change(previous: u64, first: u64, last: u64, bid: &str) -> Value {
    let mut message = change(first, last, bid);
    message["data"]["pu"] = json!(previous);
    message["data"]["T"] = json!(1798101899912_i64);
    message
}

fn book(last: u64, bid: &str) -> Answer {
    Answer::json(json!({
        "lastUpdateId": last, "bids": [[bid, "1.00000000"]], "asks": [["101.00", "2.00000000"]],
    }))
}

fn accepted(request: &Value) -> Value {
    json!({"result": null, "id": request["id"]})
}

fn only(symbol: &str, trades: bool, book: bool) -> MarketDataSubscription {
    MarketDataSubscription {
        symbols: vec![symbol.into()],
        trades,
        book,
        book_depth: None,
    }
}

/// An exchange that has only BTCUSDT.
async fn exchange() -> MockHttp {
    let http = MockHttp::start().await;
    let prices = json!([{"symbol": "BTCUSDT", "price": "100.50"}]);
    http.on("GET", PRICES, Answer::json(prices.clone()));
    http.on("GET", "/fapi/v1/ticker/price", Answer::json(prices));
    http
}

fn stream(http: &MockHttp, ws: &MockWs, market: MarketType) -> MarketStreamService {
    let config = ExchangeConfig::new(market)
        .http_host(http.url())
        .ws_host(ws.url());
    let mut service = MarketStreamService::with_config(config).unwrap();
    service.again = Duration::from_millis(10);
    service
}

async fn next(events: &mut mpsc::Receiver<MarketDataEvent>) -> Option<MarketDataEvent> {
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

/// A reader that keeps an order book and a list of what it has got.
#[derive(Default)]
struct Reader {
    local: LocalBook,
    seen: Vec<String>,
}

impl Reader {
    async fn read_until(&mut self, events: &mut mpsc::Receiver<MarketDataEvent>, last: &str) {
        while self.seen.last().is_none_or(|seen| seen != last) {
            let event = next(events).await.expect("an open stream");
            self.seen.push(match event {
                MarketDataEvent::Trade(trade) => format!("trade {}", trade.trade_id),
                MarketDataEvent::Book(update) => {
                    self.local.apply(&update).expect("updates in order");
                    let kind = match update.kind {
                        BookUpdateKind::Snapshot => "book",
                        BookUpdateKind::Delta => "change",
                    };
                    format!("{kind} {}", update.last_seq.unwrap())
                }
                MarketDataEvent::Gap { expected, got, .. } => {
                    self.local.clear();
                    format!("gap {} {}", expected.unwrap(), got.unwrap())
                }
                MarketDataEvent::Reconnected { .. } => "reconnected".to_owned(),
            });
        }
    }
}

#[test]
fn a_symbol_is_the_name_at_binance() {
    let names = |symbols: &[&str]| {
        let symbols: Vec<String> = symbols.iter().map(ToString::to_string).collect();
        natives(&symbols)
    };
    assert_eq!(names(&["BTC/USDT", "btcusdt", "BTCUSDT"]), ["BTCUSDT"]);
    assert_eq!(
        names(&["BTC/USDT:USDT", "BTC/USDC:USDC", " "]),
        ["BTCUSDT", "BTCUSDC"]
    );
    assert_eq!(names(&["币安人生/USDT:USDT"]), ["币安人生USDT"]);
}

// Messages of the live streams of 2026-12-24.
#[test]
fn trades_and_changes_are_read() {
    let row = json!({"e": "aggTrade", "E": 1798101899898_i64, "a": 3649507329_u64,
        "s": "BTCUSDT", "p": "48020.00", "q": "0.372", "nq": "0.372", "f": 8578042772_u64,
        "l": 8578042778_u64, "T": 1798101899897_i64, "m": true, "st": 1});
    let read = parse_trade(&row, 123).unwrap();
    assert_eq!(read.trade_id, "3649507329");
    assert_eq!(read.symbol, "BTCUSDT");
    assert_eq!((read.price, read.quantity), (48_020.0, 0.372));
    // The buyer waited in the book, so the taker sold.
    assert_eq!(read.taker_side, TakerSide::Sell);
    assert_eq!(read.ts_exchange_ms, 1_798_101_899_897);
    assert_eq!(read.ts_local_ns, 123);

    let spot = json!({"e": "depthUpdate", "E": 1798101899882_i64, "s": "ZILUSDT",
        "U": 3603710075_u64, "u": 3603710077_u64, "b": [],
        "a": [["0.00112100", "740994.00000000"]]});
    let read = parse_change(&spot, 1).unwrap();
    assert_eq!((read.before, read.last), (3_603_710_074, 3_603_710_077));
    assert_eq!(read.update.first_seq, Some(3_603_710_075));
    assert_eq!(read.update.prev_seq, None);
    assert_eq!(read.update.asks[0].price, 0.001121);
    assert_eq!(read.update.ts_exchange_ms, 1_798_101_899_882);

    let contract = json!({"e": "depthUpdate", "E": 1798101899857_i64, "T": 1798101899855_i64,
        "s": "NEARUSDT", "ps": "NEARUSDT", "U": 12534278866000_u64, "u": 12534278872521_u64,
        "pu": 12534278864423_u64, "b": [["2.1590", "44712"]], "a": [], "st": 1});
    let read = parse_change(&contract, 1).unwrap();
    assert_eq!(read.before, 12_534_278_864_423);
    assert_eq!(read.update.prev_seq, Some(12_534_278_864_423));
    assert_eq!(read.update.first_seq, Some(12_534_278_864_424));
    assert_eq!(read.update.ts_exchange_ms, 1_798_101_899_855);
}

#[tokio::test]
async fn a_spot_book_is_built_from_a_request_and_changes_and_built_again() {
    let http = exchange().await;
    http.on_each(
        "GET",
        DEPTH,
        vec![book(102, "99.00"), book(108, "99.10"), book(200, "99.20")],
    );
    let ws = MockWs::start(|request| {
        assert_eq!(request["method"], "SUBSCRIBE");
        assert_eq!(
            request["params"],
            json!(["btcusdt@trade", "btcusdt@depth@100ms"])
        );
        vec![accepted(request)]
    })
    .await;
    let service = stream(&http, &ws, MarketType::Spot);
    let subscription = MarketDataSubscription::trades_and_book(&["BTC/USDT"]);
    let (mut events, task) = service.subscribe(subscription, 32).await.unwrap();
    let mut reader = Reader::default();

    ws.until("the subscription", |ws| ws.frames().len() == 1)
        .await;
    for message in [
        change(101, 101, "99.01"),
        change(102, 104, "99.02"),
        change(105, 105, "99.03"),
    ] {
        ws.push(message);
    }
    // Trades do not wait for the book, so this one comes after it.
    reader.read_until(&mut events, "change 105").await;
    ws.push(trade(1));
    reader.read_until(&mut events, "trade 1").await;
    assert_eq!(reader.local.best_bid(), Some(99.03));
    // The change without its number is in the next book.
    ws.push(change(107, 108, "99.04"));
    reader.read_until(&mut events, "book 108").await;
    assert_eq!(reader.local.best_bid(), Some(99.10));
    ws.push(change(109, 109, "99.11"));
    ws.push(trade(2));
    reader.read_until(&mut events, "trade 2").await;
    assert_eq!(reader.local.best_bid(), Some(99.11));
    ws.disconnect();
    reader.read_until(&mut events, "book 200").await;
    ws.push(change(201, 203, "99.30"));
    reader.read_until(&mut events, "change 203").await;
    assert_eq!(reader.local.best_bid(), Some(99.30));
    assert_eq!(reader.local.best_ask(), Some(101.0));

    assert_eq!(
        reader.seen,
        [
            "book 102",
            "change 104",
            "change 105",
            "trade 1",
            "gap 106 107",
            "book 108",
            "change 109",
            "trade 2",
            "reconnected",
            "book 200",
            "change 203",
        ]
    );
    assert_eq!(ws.connections(), ["/stream", "/stream"]);
    let asked = http.requests_to("GET", DEPTH);
    assert_eq!(asked[0].field("symbol").as_deref(), Some("BTCUSDT"));
    assert_eq!(asked[0].field("limit").as_deref(), Some("1000"));
    assert_eq!(http.requests_to("GET", PRICES).len(), 1);
    drop(events);
    ends(task).await;
}

#[tokio::test]
async fn a_book_older_than_the_changes_at_hand_is_asked_for_again() {
    let http = exchange().await;
    http.on("GET", DEPTH, book(103, "99.00"));
    let (output, mut events) = mpsc::channel(8);
    let mut books = Books {
        api: Api::new(ExchangeConfig::new(MarketType::Spot).http_host(http.url())).unwrap(),
        depth: 1_000,
        again: Duration::from_millis(10),
        output,
        books: HashMap::new(),
        queue: VecDeque::new(),
        asked: JoinSet::new(),
    };
    let changes = [change(101, 102, "99.01"), change(103, 104, "99.02")];
    let changes = changes.map(|message| parse_change(&message["data"], 1).unwrap());
    let symbol = "BTCUSDT".to_owned();
    books
        .books
        .insert(symbol.clone(), Book::Asked(changes.into()));
    let old = serde_json::from_value(json!({"lastUpdateId": 99, "bids": [], "asks": []}));
    let taken = books.arrived(symbol, Ok(old.unwrap()), 1).await;
    assert!(taken.is_ok());
    assert!(events.try_recv().is_err());

    let (symbol, local_ns, answer) = books.asked.join_next().await.unwrap().unwrap();
    let taken = books.arrived(symbol, answer, local_ns).await;
    assert!(taken.is_ok());
    let mut reader = Reader::default();
    reader.read_until(&mut events, "change 104").await;
    assert_eq!(reader.seen, ["book 103", "change 104"]);
}

#[tokio::test]
async fn a_book_of_a_contract_follows_the_number_of_the_previous_change() {
    let http = exchange().await;
    let depth = "/fapi/v1/depth";
    http.on_each(
        "GET",
        depth,
        vec![book(1_000, "99.00"), book(1_100, "99.50")],
    );
    let ws = MockWs::start(|request| vec![accepted(request)]).await;
    let service = stream(&http, &ws, MarketType::Swap);
    let subscription = MarketDataSubscription {
        book_depth: Some(20),
        ..MarketDataSubscription::trades_and_book(&["BTC/USDT:USDT"])
    };
    let (mut events, _task) = service.subscribe(subscription, 32).await.unwrap();
    let mut reader = Reader::default();
    reader.read_until(&mut events, "book 1000").await;
    for message in [
        // In the book already.
        contract_change(980, 985, 990, "98.00"),
        // Between the two numbers are changes of other contracts.
        contract_change(990, 1_010, 1_020, "99.01"),
        contract_change(1_020, 1_030, 1_040, "99.02"),
        contract_change(1_050, 1_060, 1_070, "99.03"),
    ] {
        ws.push_to("/public", message);
    }
    reader.read_until(&mut events, "book 1100").await;
    assert_eq!(
        reader.seen,
        [
            "book 1000",
            "change 1020",
            "change 1040",
            "gap 1041 1051",
            "book 1100"
        ]
    );
    assert_eq!(ws.connections(), ["/market/stream", "/public/stream"]);
    let streams: Vec<Value> = ws.frames().iter().map(|f| f["params"].clone()).collect();
    assert_eq!(
        streams,
        [json!(["btcusdt@aggTrade"]), json!(["btcusdt@depth@100ms"])]
    );
    let asked = http.requests_to("GET", depth);
    assert_eq!(asked[0].field("limit").as_deref(), Some("100"));
}

#[tokio::test]
async fn an_unknown_symbol_ends_the_stream() {
    let http = exchange().await;
    let ws = MockWs::start(|request| vec![accepted(request)]).await;
    let service = stream(&http, &ws, MarketType::Spot);
    let subscription = MarketDataSubscription::trades_and_book(&["BTCUSDT", "NOPE"]);
    let (mut events, task) = service.subscribe(subscription, 4).await.unwrap();
    assert!(next(&mut events).await.is_none());
    ends(task).await;
    assert!(ws.connections().is_empty());

    let nothing = only("BTCUSDT", false, false);
    assert!(service.subscribe(nothing, 4).await.is_err());
}

#[tokio::test]
async fn a_refused_subscription_ends_the_stream() {
    let http = exchange().await;
    for refusal in [
        json!({"error": {"code": 2, "msg": "Invalid request"}, "id": 1}),
        json!({"code": 2, "msg": "Invalid request"}),
    ] {
        let ws = MockWs::start(move |_| vec![refusal.clone()]).await;
        let service = stream(&http, &ws, MarketType::Swap);
        let subscription = only("BTCUSDT", true, false);
        let (mut events, task) = service.subscribe(subscription, 4).await.unwrap();
        assert!(next(&mut events).await.is_none());
        ends(task).await;
        assert_eq!(ws.connections().len(), 1);
    }
}

#[tokio::test]
async fn a_server_that_is_silent_or_shuts_down_is_left() {
    let http = exchange().await;
    let ws = MockWs::start(|request| vec![accepted(request)]).await;
    let mut service = stream(&http, &ws, MarketType::Spot);
    service.silence = Duration::from_millis(100);
    let subscription = only("BTCUSDT", true, false);
    let (mut events, _task) = service.subscribe(subscription, 4).await.unwrap();
    let event = next(&mut events).await;
    assert!(matches!(event, Some(MarketDataEvent::Reconnected { .. })));

    let ws = MockWs::start(|request| {
        let shutdown = json!({"e": "serverShutdown", "E": 1798101899914_i64});
        vec![accepted(request), shutdown]
    })
    .await;
    let service = stream(&http, &ws, MarketType::Spot);
    let subscription = only("BTCUSDT", true, false);
    let (mut events, _task) = service.subscribe(subscription, 4).await.unwrap();
    let event = next(&mut events).await;
    assert!(matches!(event, Some(MarketDataEvent::Reconnected { .. })));
}

/// The best levels of a book, with the number of its last change.
type Top = (u64, Vec<(f64, f64)>);

fn top(last: Option<u64>, bids: &[OrderbookLevel], asks: &[OrderbookLevel]) -> Top {
    let levels = bids.iter().take(20).chain(asks.iter().take(20));
    let levels = levels.map(|level| (level.price, level.quantity));
    (last.unwrap(), levels.collect())
}

/// How long to wait for the last comparison. The answer about a busy contract
/// is at a change of the stream about once a minute.
const PATIENCE: Duration = Duration::from_secs(600);

/// Follow a book and compare it with the answers of REST requests. Every answer
/// that is at a change of the stream has to be equal to the book, and the time
/// ends with such an answer.
///
/// The other answers are between two changes. How many of their levels are in
/// the book before or after is only printed: a level can change twice between.
async fn follow(market: MarketType, symbol: &'static str, time: Duration) {
    let service = MarketStreamService::with_config(ExchangeConfig::new(market)).unwrap();
    let api = service.api.clone();
    let subscription = MarketDataSubscription::trades_and_book(&[symbol]);
    let (mut events, _task) = service.subscribe(subscription, 4_096).await.unwrap();
    let mut local = LocalBook::new();
    let mut last: VecDeque<Top> = VecDeque::new();
    let mut asked: Option<Top> = None;
    let mut requests = JoinSet::new();
    let mut pause = tokio::time::interval(Duration::from_secs(1));
    let end = tokio::time::Instant::now() + time;
    let (mut trades, mut changes, mut gaps, mut equal) = (0, 0, 0, 0);
    let (mut right, mut compared) = (0, 0);
    let mut done = false;
    while !done {
        let now = tokio::time::Instant::now();
        assert!(
            now < end + PATIENCE,
            "{market} {symbol}: nothing to compare"
        );
        tokio::select! {
            _ = pause.tick() => {
                let api = api.clone();
                requests.spawn(async move { api.depth(&natives(&[symbol.into()])[0], 100).await });
            }
            Some(answer) = requests.join_next() => {
                let book = snapshot(symbol.into(), answer.unwrap().unwrap(), 0);
                asked = Some(top(book.last_seq, &book.bids, &book.asks));
            }
            event = events.recv() => match event.expect("an open stream") {
                MarketDataEvent::Trade(_) => trades += 1,
                MarketDataEvent::Book(update) => {
                    changes += 1;
                    local.apply(&update).expect("updates in order");
                    let (bids, asks) = local.top(20);
                    last.push_back(top(update.last_seq, &bids, &asks));
                    if last.len() > 200 {
                        last.pop_front();
                    }
                }
                MarketDataEvent::Gap { .. } => {
                    gaps += 1;
                    local.clear();
                    last.clear();
                }
                MarketDataEvent::Reconnected { .. } => {}
            },
        }
        let Some((id, expected)) = &asked else {
            continue;
        };
        if last.back().is_none_or(|(seq, _)| seq < id) {
            continue;
        }
        let after = last.partition_point(|(seq, _)| seq < id);
        let (last_id, levels) = &last[after];
        if last_id == id {
            assert_eq!(levels, expected, "{market} {symbol} at {id}");
            equal += 1;
            done = now >= end;
        }
        if after > 0 {
            let before = &last[after - 1].1;
            let known = |level: &&(f64, f64)| levels.contains(level) || before.contains(level);
            right += expected.iter().filter(known).count();
            compared += expected.len();
        }
        asked = None;
    }
    println!("{market} {symbol}: {trades} trades, {changes} changes, {gaps} gaps");
    println!("    {equal} equal books, {right} of {compared} levels are right");
}

/// `LIVE_SECONDS=600 cargo test -p tradersdk-binance --lib -- --ignored --nocapture`
#[tokio::test]
#[ignore = "asks the real exchange"]
async fn a_live_book_is_the_book_of_the_exchange() {
    let seconds = std::env::var("LIVE_SECONDS").map_or(60, |text| text.parse().unwrap());
    let time = Duration::from_secs(seconds);
    tokio::join!(
        follow(MarketType::Spot, "BTC/USDT", time),
        follow(MarketType::Spot, "ZIL/USDT", time),
        follow(MarketType::Swap, "BTC/USDT:USDT", time),
        follow(MarketType::Swap, "ZIL/USDT:USDT", time),
    );
}
