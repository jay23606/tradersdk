//! Public calls, against answers recorded from BingX.

mod common;

use common::*;
use serde_json::{json, Value};
use tradersdk_core::exchange::*;
use tradersdk_testkit::{Answer, Request};

const HOUR_MS: i64 = 3_600_000;

/// Issue 57: symbols were turned into names BingX does not know.
#[tokio::test]
async fn a_symbol_is_sent_by_its_name_on_bingx() {
    for (market, symbol, path, native) in [
        (
            MarketType::Swap,
            SWAP,
            "/openApi/swap/v2/quote/ticker",
            "BTC-USDT",
        ),
        (
            MarketType::Spot,
            SPOT,
            "/openApi/spot/v1/ticker/24hr",
            "BTC-USDT",
        ),
        (
            MarketType::Swap,
            COIN,
            "/openApi/cswap/v1/market/ticker",
            "BTC-USD",
        ),
    ] {
        let (server, bingx) = bingx(market).await;
        bingx.ticker(symbol).await.unwrap();
        let sent = server.requests_to("GET", path);
        assert_eq!(sent[0].field("symbol").as_deref(), Some(native));
    }
}

#[tokio::test]
async fn an_unlisted_symbol_is_an_error() {
    let (server, bingx) = bingx(MarketType::Swap).await;
    for symbol in ["ABC/USDT:USDT", "nonsense"] {
        let error = bingx.ticker(symbol).await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::SymbolNotFound, "{symbol}");
    }
    assert!(server
        .requests_to("GET", "/openApi/swap/v2/quote/ticker")
        .is_empty());
}

/// Issue 57: spot statistics are numbers, and the change is a percent text.
#[tokio::test]
async fn a_spot_ticker_is_read() {
    let (server, bingx) = bingx(MarketType::Spot).await;
    let mut body = recorded("ticker_spot");
    body["data"][0]["priceChangePercent"] = json!("-1.58%");
    server.on("GET", "/openApi/spot/v1/ticker/24hr", Answer::json(body));
    let ticker = bingx.ticker(SPOT).await.unwrap();
    assert_eq!(ticker.last, Some(d("48509.37")));
    assert_eq!(ticker.high_24h, Some(d("49956.34")));
    assert_eq!(ticker.open_24h, Some(d("46988.28")));
}

/// A coin contract's day value comes in coins, not in the quote currency.
#[tokio::test]
async fn a_coin_ticker_states_its_value_in_dollars() {
    let (server, bingx) = bingx(MarketType::Swap).await;
    let path = "/openApi/cswap/v1/market/ticker";
    server.on("GET", path, Answer::json(recorded("ticker_coin")));
    let ticker = bingx.ticker(COIN).await.unwrap();
    // 174298 contracts of 100 dollars.
    assert_eq!(ticker.volume_24h, Some(d("17429800")));
    assert_eq!(ticker.turnover_24h, ticker.volume_24h);
    assert_eq!(
        (ticker.mark, ticker.index),
        (Some(d("48392.7")), Some(d("48413.9")))
    );
    let ticker = bingx.ticker(SWAP).await.unwrap();
    assert_eq!(
        (ticker.mark, ticker.index),
        (Some(d("48464.4")), Some(d("48488.1")))
    );
}

/// Issue 57: the spot book gives the asks highest first.
#[tokio::test]
async fn a_book_is_sorted_and_cut_to_the_depth() {
    for (market, symbol, path, file, limit) in [
        (
            MarketType::Spot,
            SPOT,
            "/openApi/spot/v1/market/depth",
            "depth_spot",
            "3",
        ),
        (
            MarketType::Swap,
            SWAP,
            "/openApi/swap/v2/quote/depth",
            "depth_swap",
            "5",
        ),
        (
            MarketType::Swap,
            COIN,
            "/openApi/cswap/v1/market/depth",
            "depth_coin",
            "5",
        ),
    ] {
        let (server, bingx) = bingx(market).await;
        server.on("GET", path, Answer::json(recorded(file)));
        let book = bingx.order_book(symbol, 3).await.unwrap();
        assert_eq!((book.bids.len(), book.asks.len()), (3, 3), "{symbol}");
        assert!(book
            .bids
            .windows(2)
            .all(|pair| pair[0].price > pair[1].price));
        assert!(book
            .asks
            .windows(2)
            .all(|pair| pair[0].price < pair[1].price));
        assert!(book.bids[0].price < book.asks[0].price, "{symbol}");
        assert!(book.ts_us.is_some(), "{symbol}");
        let sent = server.requests_to("GET", path);
        assert_eq!(sent[0].field("limit").as_deref(), Some(limit), "{symbol}");
    }
}

/// Issue 57: a refused size answers with no book, and must not parse as one.
#[tokio::test]
async fn a_refusal_is_read_before_the_data() {
    let (server, bingx) = bingx(MarketType::Swap).await;
    let path = "/openApi/swap/v2/quote/depth";
    server.on("GET", path, refused(109400, "invalid limit"));
    let error = bingx.order_book(SWAP, 25).await.unwrap_err();
    assert_eq!(error.code(), Some("109400"));
    let sent = server.requests_to("GET", path);
    assert_eq!(sent[0].field("limit").as_deref(), Some("50"));
}

/// Issue 57: spot trades are a list with numbers.
#[tokio::test]
async fn trades_come_oldest_first() {
    for (market, symbol, path, file) in [
        (
            MarketType::Spot,
            SPOT,
            "/openApi/spot/v1/market/trades",
            "trades_spot",
        ),
        (
            MarketType::Swap,
            SWAP,
            "/openApi/swap/v2/quote/trades",
            "trades_swap",
        ),
    ] {
        let (server, bingx) = bingx(market).await;
        server.on("GET", path, Answer::json(recorded(file)));
        let trades = bingx.public_trades(symbol, 3).await.unwrap();
        assert_eq!(trades.len(), 3, "{symbol}");
        assert!(trades.windows(2).all(|pair| pair[0].ts_us <= pair[1].ts_us));
        assert!(trades.iter().all(|trade| trade.quantity > d("0")));
        assert!(trades[0].ts_us > 1_000_000_000_000_000, "microseconds");
    }
}

#[tokio::test]
async fn candles_come_oldest_first() {
    for (market, symbol, path, file) in [
        (
            MarketType::Spot,
            SPOT,
            "/openApi/spot/v2/market/kline",
            "klines_spot",
        ),
        (
            MarketType::Swap,
            SWAP,
            "/openApi/swap/v3/quote/klines",
            "klines_swap",
        ),
    ] {
        let (server, bingx) = bingx(market).await;
        server.on("GET", path, Answer::json(recorded(file)));
        let candles = bingx.candles(symbol, Interval::H1, None, 3).await.unwrap();
        assert!(!candles.is_empty(), "{symbol}");
        assert!(candles
            .windows(2)
            .all(|pair| pair[0].open_us < pair[1].open_us));
        assert!(candles.iter().all(|candle| candle.low <= candle.high));
    }
}

fn number(request: &Request, name: &str) -> i64 {
    request.field(name).unwrap().parse().unwrap()
}

/// The newest hours of the asked window, newest first, as BingX answers: never
/// more than a thousand, whatever limit is asked for.
fn hours(request: &Request) -> Vec<i64> {
    let (start, end) = match request.field("startTime") {
        Some(_) => (number(request, "startTime"), number(request, "endTime")),
        None => (0, tradersdk_core::utils::timestamp_ms()),
    };
    let limit = number(request, "limit").min(1_000);
    let last = end / HOUR_MS * HOUR_MS;
    let first = (start + HOUR_MS - 1) / HOUR_MS * HOUR_MS;
    (0..limit)
        .map(|back| last - back * HOUR_MS)
        .take_while(|open| *open >= first)
        .collect()
}

fn contracts(opens: Vec<i64>) -> Answer {
    let rows: Vec<Value> = opens
        .into_iter()
        .map(|open| {
            json!({"open": "1", "close": "1", "high": "1", "low": "1",
                   "volume": "1", "time": open})
        })
        .collect();
    ok(json!(rows))
}

fn spot_rows(opens: Vec<i64>) -> Answer {
    let rows: Vec<Value> = opens
        .into_iter()
        .map(|open| json!([open, 1.0, 1.0, 1.0, 1.0, 1.0, open + HOUR_MS - 1, 1.0]))
        .collect();
    ok(json!(rows))
}

/// Every candle once, however many pages it takes.
#[tokio::test]
async fn candles_longer_than_a_page_are_paged() {
    let (server, bingx) = bingx(MarketType::Swap).await;
    let path = "/openApi/swap/v3/quote/klines";
    server.on_fn("GET", path, |request: &Request| contracts(hours(request)));
    let since = bingx.server_time_us().await.unwrap() - 4_000 * HOUR_MS * 1_000;
    let candles = bingx
        .candles(SWAP, Interval::H1, Some(since), 3_000)
        .await
        .unwrap();
    assert!(server.requests_to("GET", path).len() > 1);
    assert_eq!(candles.len(), 3_000);
    assert!(candles[0].open_us >= since);
    assert!(candles[0].open_us < since + HOUR_MS * 1_000);
    for pair in candles.windows(2) {
        assert_eq!(pair[1].open_us - pair[0].open_us, HOUR_MS * 1_000);
    }
}

/// A history that begins years after the moment asked is found, not walked to.
#[tokio::test]
async fn candles_begin_where_the_history_begins() {
    let (server, bingx) = bingx(MarketType::Swap).await;
    let path = "/openApi/swap/v3/quote/klines";
    let listed = bingx.server_time_us().await.unwrap() / 1_000 / HOUR_MS * HOUR_MS - 500 * HOUR_MS;
    server.on_fn("GET", path, move |request: &Request| {
        let mut opens = hours(request);
        opens.retain(|open| *open >= listed);
        contracts(opens)
    });
    let candles = bingx
        .candles(SWAP, Interval::H1, Some(0), 100)
        .await
        .unwrap();
    assert_eq!(candles.len(), 100);
    assert_eq!(candles[0].open_us, listed * 1_000);
    let asked = server.requests_to("GET", path).len();
    assert!(asked < 30, "{asked} requests");

    // Nothing at all is no reason to walk either.
    server.on("GET", path, contracts(Vec::new()));
    let none = bingx.candles(SWAP, Interval::H1, Some(0), 100).await;
    assert_eq!(none.unwrap(), []);
    assert_eq!(server.requests_to("GET", path).len(), asked + 2);
}

/// The spot call leaves out what is older than it keeps and says nothing.
#[tokio::test]
async fn older_spot_candles_come_from_the_archive() {
    let (server, bingx) = bingx(MarketType::Spot).await;
    let (path, archive) = (
        "/openApi/spot/v2/market/kline",
        "/openApi/market/his/v1/kline",
    );
    let now = bingx.server_time_us().await.unwrap() / 1_000 / HOUR_MS * HOUR_MS;
    let (kept, archived) = (now - 1_500 * HOUR_MS, now - 2_500 * HOUR_MS);
    let too_old = || refused(100204, "The query time range exceeds the valid period.");
    server.on_fn("GET", path, move |request: &Request| {
        assert_eq!(request.field("timeZone").as_deref(), Some("0"));
        if request.field("endTime").is_some() && number(request, "endTime") < kept {
            return too_old();
        }
        let mut opens = hours(request);
        opens.retain(|open| *open >= kept);
        spot_rows(opens)
    });
    server.on_fn("GET", archive, move |request: &Request| {
        if number(request, "startTime") < archived {
            return too_old();
        }
        let mut opens = hours(request);
        opens.reverse();
        spot_rows(opens)
    });
    let since = (now - 9_000 * HOUR_MS) * 1_000;
    let candles = bingx
        .candles(SPOT, Interval::H1, Some(since), 2_000)
        .await
        .unwrap();
    assert_eq!(candles.len(), 2_000);
    assert_eq!(candles[0].open_us, archived * 1_000);
    for pair in candles.windows(2) {
        assert_eq!(pair[1].open_us - pair[0].open_us, HOUR_MS * 1_000);
    }
}

/// The archive opens these at other hours, so it would add a second grid.
#[tokio::test]
async fn long_spot_candles_leave_the_archive_alone() {
    let (server, bingx) = bingx(MarketType::Spot).await;
    let path = "/openApi/spot/v2/market/kline";
    let now = bingx.server_time_us().await.unwrap() / 1_000;
    for (interval, hours) in [
        (Interval::H6, 6),
        (Interval::H12, 12),
        (Interval::D1, 24),
        (Interval::W1, 168),
    ] {
        let step = hours * HOUR_MS;
        let last = now / step * step;
        server.on_fn("GET", path, move |request: &Request| {
            assert_eq!(request.field("timeZone").as_deref(), Some("0"));
            let (start, end) = (number(request, "startTime"), number(request, "endTime"));
            let opens = (0..20).map(|n| last - n * step);
            spot_rows(opens.filter(|open| (start..=end).contains(open)).collect())
        });
        let since = (last - 50 * step) * 1_000;
        let candles = bingx.candles(SPOT, interval, Some(since), 100).await;
        let opens: Vec<i64> = candles.unwrap().iter().map(|c| c.open_us).collect();
        let expected: Vec<i64> = (0..20).rev().map(|n| (last - n * step) * 1_000).collect();
        assert_eq!(opens, expected, "{interval:?}");
    }
}

/// BingX refuses some of a few calls made at once, with most of its limit left.
#[tokio::test]
async fn a_refused_burst_of_reads_holds_no_order_back() {
    let (server, bingx) = bingx(MarketType::Swap).await;
    let path = "/openApi/swap/v2/quote/ticker";
    let busy = || refused(100410, "Too many requests, please retry later");
    let asked = std::sync::atomic::AtomicUsize::new(0);
    server.on_fn("GET", path, move |_: &Request| {
        match asked.fetch_add(1, std::sync::atomic::Ordering::SeqCst) {
            0 => busy(),
            _ => Answer::json(recorded("ticker_swap")),
        }
    });
    bingx.ticker(SWAP).await.unwrap();
    assert_eq!(server.requests_to("GET", path).len(), 2);

    server.on("GET", path, busy());
    let error = bingx.ticker(SWAP).await.unwrap_err();
    assert_eq!(error.code(), Some("100410"));
    server.on("POST", SWAP_ORDER, ok(json!({"order": order("7", "NEW")})));
    let request = OrderRequest::market(SWAP, OrderSide::Buy, Amount::Base(d("0.05")));
    assert_eq!(bingx.place_order(&request).await.unwrap().order_id, "7");
}

#[tokio::test]
async fn funding_history_is_paged() {
    let (server, bingx) = bingx(MarketType::Swap).await;
    let path = "/openApi/swap/v2/quote/fundingRate";
    server.on_fn("GET", path, |request: &Request| {
        let rows: Vec<Value> = hours(request)
            .into_iter()
            .map(|time| json!({"symbol": "BTC-USDT", "fundingRate": "0.0001", "fundingTime": time}))
            .collect();
        ok(json!(rows))
    });
    let since = bingx.server_time_us().await.unwrap() - 2_500 * HOUR_MS * 1_000;
    let rates = bingx
        .funding_history(SWAP, Some(since), 2_200)
        .await
        .unwrap();
    assert!(server.requests_to("GET", path).len() > 1);
    assert_eq!(rates.len(), 2_200);
    for pair in rates.windows(2) {
        assert_eq!(pair[1].funding_us - pair[0].funding_us, HOUR_MS * 1_000);
    }
}

#[tokio::test]
async fn funding_now_is_the_premium_index() {
    let (_server, bingx) = bingx(MarketType::Swap).await;
    let funding = bingx.funding_rate(SWAP).await.unwrap();
    assert_eq!(funding.rate, d("0.0001"));
    assert_eq!(funding.funding_us, 1_798_156_800_000_000);
}

/// Issue 57: linear open interest is money, not coins.
#[tokio::test]
async fn open_interest_is_given_in_coins() {
    let (server, bingx) = bingx(MarketType::Swap).await;
    let path = "/openApi/swap/v2/quote/openInterest";
    server.on("GET", path, Answer::json(recorded("open_interest")));
    let interest = bingx.open_interest(SWAP).await.unwrap();
    assert_eq!(interest.value, Some(d("602873678.7")));
    let coins = d("602873678.7") / d("48464.4");
    assert!((interest.quantity - coins).abs() < d("0.001"));

    let path = "/openApi/cswap/v1/market/openInterest";
    server.on("GET", path, Answer::json(recorded("open_interest_coin")));
    let interest = bingx.open_interest(COIN).await.unwrap();
    // A coin margined size is counted in dollars, and BingX gives coins.
    let premium = recorded("premium_coin");
    let data = &premium["data"];
    let row = data.as_array().map_or(data, |rows| &rows[0]);
    let dollars = d("307.6633") * d(row["markPrice"].as_str().unwrap());
    assert!(
        (interest.quantity - dollars).abs() <= d("100"),
        "{}",
        interest.quantity
    );
    assert_eq!(interest.ts_us, None);

    let history = bingx.open_interest_history(SWAP, Interval::H1, None, 10);
    assert_eq!(history.await.unwrap_err().kind(), ErrorKind::Unsupported);
}

/// A contract taken off the list stays readable and says it is not traded.
#[tokio::test]
async fn a_delisted_contract_is_not_active() {
    let (server, bingx) = bingx(MarketType::Swap).await;
    let mut body = recorded("contracts_swap");
    body["data"][0]["status"] = json!(25);
    let symbol = body["data"][0]["symbol"]
        .as_str()
        .unwrap()
        .replace('-', "/")
        + ":USDT";
    server.on(
        "GET",
        "/openApi/swap/v2/quote/contracts",
        Answer::json(body),
    );
    let instrument = bingx.instrument(&symbol).await.unwrap();
    assert!(!instrument.active);
}

#[tokio::test]
async fn the_server_time_is_in_microseconds() {
    let (_server, bingx) = bingx(MarketType::Spot).await;
    assert_eq!(bingx.server_time_us().await.unwrap(), 1_798_139_204_686_000);
}
