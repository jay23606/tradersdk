use super::*;
use serde_json::json;
use std::time::Instant as Clock;
use tradersdk_testkit::{Answer, MockHttp, Request};

fn t(ts: i64, id: &str) -> HistTrade {
    HistTrade {
        ts_us: ts,
        price: 1.0,
        qty: 1.0,
        side: Side::Buy,
        id: id.into(),
    }
}

#[test]
fn venue_ids_round_trip() {
    for v in Venue::ALL {
        assert_eq!(Venue::parse(v.id()), Some(v));
    }
    assert_eq!(Venue::parse("bybit"), None);
}

#[test]
fn clean_base_rejects_odd_tickers() {
    assert_eq!(clean_base(" eth ").as_deref(), Some("ETH"));
    assert_eq!(clean_base("1000PEPE").as_deref(), Some("1000PEPE"));
    assert_eq!(clean_base("币安人生"), None);
    assert_eq!(clean_base("A-B"), None);
    assert_eq!(clean_base(""), None);
}

#[test]
fn normalize_filters_sorts_dedupes() {
    let v = normalize(
        vec![t(30, "c"), t(10, "a"), t(10, "a"), t(5, "x"), t(50, "y")],
        10,
        40,
    );
    assert_eq!(
        v.iter().map(|t| t.id.as_str()).collect::<Vec<_>>(),
        ["a", "c"]
    );
}

#[test]
fn covers_checks_every_moment() {
    let tape = Tape {
        venue: Venue::BinanceSpot,
        symbol: "X".into(),
        trades: vec![t(100, "a"), t(500, "b")],
        truncated: false,
        complete_to_us: 501,
        requests: 1,
    };
    assert!(tape.covers(&[120, 480], 30));
    assert!(!tape.covers(&[120, 300], 30));
    assert!(tape.covers(&[], 0));
}

#[test]
fn final_miss_ignores_errors() {
    let a = |s| Attempt {
        venue: Venue::OkxSpot,
        status: s,
        detail: None,
        count: 0,
        requests: 1,
    };
    assert!(FindResult {
        tape: None,
        attempts: vec![a("no_symbol"), a("empty")]
    }
    .final_miss());
    assert!(!FindResult {
        tape: None,
        attempts: vec![a("no_symbol"), a("error")]
    }
    .final_miss());
}

const SEC: i64 = 1_000_000;
const DAY: i64 = 86_400 * SEC;
const OKX: &str = "/api/v5/market/history-trades";
const BITGET: &str = "/api/v2/spot/market/fills-history";

fn field(r: &Request, name: &str) -> Option<i64> {
    r.field(name).map(|v| v.parse().unwrap())
}

/// The newest rows a venue would send, newest first. A trade is its time in milliseconds,
/// its id is its place in the list.
fn page(trades: &[i64], limit: i64, keep: impl Fn(i64, i64) -> bool) -> Vec<(i64, i64)> {
    trades
        .iter()
        .enumerate()
        .rev()
        .map(|(id, &ms)| (id as i64, ms))
        .filter(|&(id, ms)| keep(id, ms))
        .take(limit as usize)
        .collect()
}

async fn okx_with(trades: Vec<i64>) -> MockHttp {
    let mock = MockHttp::start().await;
    mock.on_fn("GET", OKX, move |r| {
        let after = field(r, "after").unwrap();
        let by_id = field(r, "type") == Some(1);
        let rows = page(&trades, field(r, "limit").unwrap(), |id, ms| {
            (if by_id { id } else { ms }) < after
        });
        let data: Vec<Value> = rows
            .iter()
            .map(|(id, ms)| {
                json!({"instId": "BTC-USDT", "side": "buy", "sz": "1", "px": "2",
                    "tradeId": id.to_string(), "ts": ms.to_string()})
            })
            .collect();
        Answer::json(json!({"code": "0", "msg": "", "data": data}))
    });
    mock
}

async fn bitget_with(trades: Vec<i64>) -> MockHttp {
    let mock = MockHttp::start().await;
    mock.on_fn("GET", BITGET, move |r| {
        let (start, end) = (field(r, "startTime").unwrap(), field(r, "endTime").unwrap());
        if end - start > 7 * DAY / 1000 {
            return Answer::json(json!({"code": "00001", "data": null,
                "msg": "startTime and endTime interval cannot be greater than 7 days"}))
            .with_status(400);
        }
        let before = field(r, "idLessThan").unwrap_or(i64::MAX);
        let rows = page(&trades, field(r, "limit").unwrap(), |id, ms| {
            id < before && (start..=end).contains(&ms)
        });
        let data: Vec<Value> = rows
            .iter()
            .map(|(id, ms)| {
                json!({"symbol": "BTCUSDT", "side": "Sell", "size": "1", "price": "2",
                    "tradeId": id.to_string(), "ts": ms.to_string()})
            })
            .collect();
        Answer::json(json!({"code": "00000", "msg": "success", "data": data}))
    });
    mock
}

const GATE_SPOT: &str = "/api/v4/spot/trades";
const GATE_FUTURES: &str = "/api/v4/futures/usdt/trades";
const GATE_CONTRACT: &str = "/api/v4/futures/usdt/contracts/BTC_USDT";

/// Gate with one trade per time in microseconds: spot by page, futures by offset.
async fn gate_with(trades: Vec<i64>) -> MockHttp {
    let mock = MockHttp::start().await;
    let rows = move |r: &Request, skip: i64| {
        // Whole seconds, the end is not in the range.
        let (from, to) = (field(r, "from").unwrap(), field(r, "to").unwrap());
        let limit = field(r, "limit").unwrap();
        let mut rows = page(&trades, skip + limit, |_, us| {
            (from * SEC..to * SEC).contains(&us)
        });
        rows.drain(..rows.len().min(skip as usize));
        rows
    };
    let spot = rows.clone();
    mock.on_fn("GET", GATE_SPOT, move |r| {
        let skip = (field(r, "page").unwrap() - 1) * field(r, "limit").unwrap();
        let data: Vec<Value> = spot(r, skip)
            .iter()
            .map(|(id, us)| {
                json!({"id": id.to_string(), "side": "buy", "amount": "1", "price": "2",
                    "create_time_ms": format!("{}.{:03}000", us / 1000, us % 1000)})
            })
            .collect();
        Answer::json(json!(data))
    });
    mock.on_fn("GET", GATE_FUTURES, move |r| {
        assert_eq!(r.header("X-Gate-Size-Decimal"), Some("1"));
        let data: Vec<Value> = rows(r, field(r, "offset").unwrap())
            .iter()
            .map(|(id, us)| {
                json!({"id": id, "size": "-2.5", "price": "2",
                    "create_time_ms": *us as f64 / 1e6})
            })
            .collect();
        Answer::json(json!(data))
    });
    let contract = json!({"name": "BTC_USDT", "quanto_multiplier": "0.0001"});
    mock.on("GET", GATE_CONTRACT, Answer::json(contract));
    mock
}

fn history(mock: &MockHttp, max_requests: u32, retries: u32) -> History {
    let mut h = History::new(Options {
        max_requests,
        retries,
        market_lists: false,
        ..Options::default()
    })
    .unwrap();
    h.server = Some(mock.url());
    h
}

/// The start of a window that ended an hour ago, on a whole second.
fn window_start(len_us: i64) -> i64 {
    (now_us() - 3600 * SEC - len_us) / SEC * SEC
}

fn ids(tape: &Tape) -> Vec<i64> {
    let mut ids: Vec<i64> = tape.trades.iter().map(|t| t.id.parse().unwrap()).collect();
    ids.sort();
    ids
}

#[tokio::test]
async fn a_read_cut_by_the_budget_is_not_a_final_miss() {
    let from = window_start(3600 * SEC);
    // Twenty trades a second, and none in seconds 5 to 9.
    let trades = (0..72_000)
        .map(|i| from / 1000 + i * 50)
        .filter(|ms| !(5_000..10_000).contains(&(ms - from / 1000)))
        .collect();
    let mock = okx_with(trades).await;
    let mut h = history(&mock, 12, 0);
    let mut req = FindRequest {
        base: "BTC".into(),
        from_us: from,
        to_us: from + 3600 * SEC,
        venues: vec![Venue::OkxSpot],
        near_us: vec![from + SEC, from + 3000 * SEC],
        near_tol_us: SEC,
    };

    let res = h.find(&req).await;
    assert_eq!(res.attempts[0].status, "truncated");
    assert!(res.attempts[0].count > 0);
    assert!(!res.final_miss());

    // The budget ends inside the first chunk: nothing read, nothing known.
    h.opts.max_requests = 3;
    let res = h.find(&req).await;
    assert_eq!(
        (res.attempts[0].status, res.attempts[0].count),
        ("truncated", 0)
    );
    assert!(!res.final_miss());

    // The read passed the first moment and there is no trade: more requests cannot help.
    h.opts.max_requests = 12;
    req.near_us[0] = from + 7 * SEC;
    let res = h.find(&req).await;
    assert_eq!(res.attempts[0].status, "not_near");
    assert!(res.final_miss());
}

#[tokio::test]
async fn a_bitget_window_may_be_longer_than_seven_days() {
    let from = window_start(10 * DAY);
    let mock = bitget_with((0..=240).map(|i| (from + i * 3600 * SEC) / 1000).collect()).await;
    let tape = history(&mock, 10, 0)
        .trades(Venue::BitgetSpot, "BTC", from, from + 10 * DAY)
        .await
        .unwrap();
    assert_eq!(ids(&tape), (0..=240).collect::<Vec<_>>());
    assert!(!tape.truncated);
    assert_eq!(mock.requests().len(), 2);
}

#[tokio::test]
async fn a_busy_window_comes_back_whole() {
    let from = window_start(600 * SEC);
    let ms = from / 1000;
    // Four trades a second, then 250 in one millisecond, then a quiet end.
    let mut trades: Vec<i64> = (0..1200).map(|i| ms + i * 250).collect();
    trades.extend([ms + 300_000; 250]);
    trades.extend((0..10).map(|i| ms + 310_000 + i * 29_000));
    let count = trades.len() as i64;

    let mock = okx_with(trades.clone()).await;
    let tape = history(&mock, 60, 0)
        .trades(Venue::OkxSpot, "BTC", from, from + 600 * SEC)
        .await
        .unwrap();
    assert_eq!(ids(&tape), (0..count).collect::<Vec<_>>());
    assert!(!tape.truncated);
    assert!(tape.requests <= 25, "{} requests", tape.requests);

    let mock = bitget_with(trades).await;
    let tape = history(&mock, 60, 0)
        .trades(Venue::BitgetSpot, "BTC", from, from + 600 * SEC)
        .await
        .unwrap();
    assert_eq!(ids(&tape), (0..count).collect::<Vec<_>>());
    assert_eq!(tape.requests, 2);
}

#[tokio::test]
async fn a_busy_gate_window_comes_back_whole() {
    // The window starts and ends inside a second.
    let from = window_start(600 * SEC) + 300_000;
    let to = from + 600 * SEC;
    // Forty trades a second, then 2500 in one millisecond, then a quiet end. Two trades
    // are in the first and the last second, but not in the window.
    let mut trades = vec![from - 100_000];
    trades.extend((0..12_000).map(|i| from + i * 25_000));
    trades.extend([from + 300 * SEC; 2500]);
    trades.extend((0..10).map(|i| from + (310 + i * 29) * SEC));
    trades.push(to + 100_000);
    let inside: Vec<i64> = (1..trades.len() as i64 - 1).collect();

    let mock = gate_with(trades).await;
    for venue in [Venue::GateSpot, Venue::GateFutures] {
        let tape = history(&mock, 60, 0)
            .trades(venue, "BTC", from, to)
            .await
            .unwrap();
        assert_eq!(ids(&tape), inside, "{}", venue.id());
        assert_eq!(tape.symbol, "BTC_USDT");
        assert!(!tape.truncated);
        assert!(tape.requests <= 40, "{} requests", tape.requests);
        let trade = &tape.trades[0];
        assert_eq!(trade.ts_us, from);
        let (qty, side) = match venue {
            Venue::GateSpot => (1.0, Side::Buy),
            _ => (0.00025, Side::Sell),
        };
        assert!((trade.qty - qty).abs() < 1e-12, "{}", trade.qty);
        assert_eq!(trade.side, side);
    }
}

#[tokio::test]
async fn an_unknown_gate_market_takes_one_request() {
    let from = window_start(DAY);
    let mock = MockHttp::start().await;
    let error = |label| Answer::json(json!({"label": label, "message": "x"})).with_status(400);
    mock.on("GET", GATE_SPOT, error("INVALID_CURRENCY_PAIR"));
    mock.on("GET", GATE_CONTRACT, error("CONTRACT_NOT_FOUND"));
    let mut h = history(&mock, 10, 0);
    h.opts.market_lists = true;
    for venue in [Venue::GateSpot, Venue::GateFutures] {
        for _ in 0..2 {
            let res = h.trades(venue, "BTC", from, from + DAY).await;
            assert!(matches!(res, Err(HistoryError::NoSymbol)), "{res:?}");
        }
    }
    assert_eq!(mock.requests().len(), 2);
}

#[tokio::test]
async fn an_unreadable_trade_is_an_error() {
    let from = window_start(DAY);
    let mock = MockHttp::start().await;
    let row = json!({"side": "buy", "sz": "1", "px": null, "tradeId": "1",
        "ts": (from / 1000).to_string()});
    let answer = Answer::json(json!({"code": "0", "msg": "", "data": [row]}));
    mock.on("GET", OKX, answer);
    let res = history(&mock, 10, 0)
        .trades(Venue::OkxSpot, "BTC", from, from + DAY)
        .await;
    assert!(matches!(res, Err(HistoryError::Decode(_))), "{res:?}");
}

fn limited(retry_after: &str) -> Answer {
    Answer::text(429, "slow down").with_header("Retry-After", retry_after)
}

#[tokio::test]
async fn a_retry_waits_as_long_as_the_server_asks() {
    let from = window_start(DAY);
    let mock = okx_with(vec![from / 1000]).await;
    let mut h = history(&mock, 10, 1);
    // Longer than the first wait of our own, which is 2 s.
    mock.fail_next(limited("3"));
    let start = Clock::now();
    let tape = h.trades(Venue::OkxSpot, "BTC", from, from + DAY).await;
    assert_eq!(tape.unwrap().trades.len(), 1);
    assert!(start.elapsed() >= Duration::from_secs(3));
    assert_eq!(mock.requests().len(), 2);
}

#[tokio::test]
async fn a_limit_holds_for_later_calls_to_the_same_server() {
    let from = window_start(DAY);
    let mock = okx_with(vec![]).await;
    let mut h = history(&mock, 10, 0);

    mock.fail_next(limited("60"));
    let res = h.trades(Venue::OkxSpot, "BTC", from, from + DAY).await;
    assert!(matches!(res, Err(HistoryError::RateLimited(_))), "{res:?}");
    tokio::time::pause();
    let start = Instant::now();
    h.turn(Venue::BitgetSpot).await.unwrap();
    assert!(start.elapsed() < Duration::from_secs(1));
    h.turn(Venue::OkxSwap).await.unwrap();
    assert!(start.elapsed() > Duration::from_secs(58));
    tokio::time::resume();

    // Too long to wait for: an error at once and no request.
    mock.fail_next(limited("3600"));
    for _ in 0..2 {
        let res = h.trades(Venue::OkxSpot, "BTC", from, from + DAY).await;
        assert!(matches!(res, Err(HistoryError::RateLimited(_))), "{res:?}");
    }
    assert_eq!(mock.requests().len(), 2);
}

#[test]
fn readme_table_lists_every_venue() {
    let readme = include_str!("../README.md");
    for v in Venue::ALL {
        let row = format!("| `{}` |", v.id());
        assert!(
            readme.contains(&row),
            "README table lacks a row for {}",
            v.id()
        );
    }
}
