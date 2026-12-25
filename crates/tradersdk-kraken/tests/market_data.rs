//! Public data: which symbol names which market, what the answers mean, and
//! reads longer than one answer.

mod common;

use common::{kraken, ok, recorded, refused, PERP};
use rust_decimal::Decimal;
use serde_json::{json, Value};
use tradersdk_core::exchange::*;
use tradersdk_testkit::Answer;

fn d(text: &str) -> Decimal {
    text.parse().unwrap()
}

#[tokio::test]
async fn contract_names_lead_to_the_perpetual() {
    let (_server, kraken) = kraken(MarketType::Swap).await;
    for name in ["BTC/USD", "BTC/USD:USD", "BTCUSD", PERP] {
        let found = kraken.instrument(name).await.map(|i| i.native.clone());
        assert_eq!(found.ok().as_deref(), Some(PERP), "{name}");
    }
}

#[tokio::test]
async fn a_tether_name_is_not_the_dollar_contract() {
    let (_server, kraken) = kraken(MarketType::Swap).await;
    let error = kraken.instrument("BTCUSDT").await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::SymbolNotFound);
}

#[tokio::test]
async fn spot_names_lead_to_the_pair_of_their_quote() {
    let (server, kraken) = kraken(MarketType::Spot).await;
    for (name, symbol) in [
        ("BTC/USD", "BTC/USD"),
        ("BTCUSDC", "BTC/USDC"),
        ("BTC/EUR", "BTC/EUR"),
        ("ETHBTC", "ETH/BTC"),
    ] {
        let found = kraken.instrument(name).await.map(|i| i.symbol.clone());
        assert_eq!(found.ok().as_deref(), Some(symbol), "{name}");
    }
    kraken.order_book("BTC/EUR", 5).await.unwrap();
    let asked = server.requests_to("GET", "/0/public/Depth");
    assert_eq!(asked[0].field("pair").as_deref(), Some("BTC/EUR"));
}

#[tokio::test]
async fn books_have_the_best_price_first() {
    for market in [MarketType::Spot, MarketType::Swap] {
        let (_server, kraken) = kraken(market).await;
        let book = kraken.order_book("BTC/USD", 5).await.unwrap();
        assert!(
            book.bids.windows(2).all(|w| w[0].price > w[1].price),
            "{market:?}"
        );
        assert!(
            book.asks.windows(2).all(|w| w[0].price < w[1].price),
            "{market:?}"
        );
        assert!(book.bids[0].price < book.asks[0].price, "{market:?}");
    }
}

#[tokio::test]
async fn a_book_that_is_refused_is_an_error() {
    let (server, spot) = kraken(MarketType::Spot).await;
    server.on("GET", "/0/public/Depth", refused("EService:Unavailable"));
    assert!(spot.order_book("BTC/USD", 5).await.is_err());

    let (server, swap) = kraken(MarketType::Swap).await;
    let answer = json!({"result": "error", "error": "apiLimitExceeded"});
    server.on("GET", "/derivatives/api/v3/orderbook", Answer::json(answer));
    assert!(swap.order_book("BTC/USD", 5).await.is_err());
}

#[tokio::test]
async fn funding_is_the_relative_rate() {
    let (_server, kraken) = kraken(MarketType::Swap).await;
    let rate = kraken.funding_rate("BTC/USD").await.unwrap();
    // `fundingRate` of the same answer is -0.6 dollars per contract.
    assert_eq!(rate.rate.round_dp(12), d("-0.000012463754"));
    assert_eq!(rate.funding_us % 3_600_000_000, 0);
    let past = kraken.funding_history("BTC/USD", None, 3).await.unwrap();
    assert_eq!(past.len(), 3);
    assert!(past.windows(2).all(|w| w[0].funding_us < w[1].funding_us));
    assert!(past.iter().all(|r| r.rate.abs() < d("0.01")));
}

#[tokio::test]
async fn a_ticker_without_time_or_price_is_not_made_up() {
    let (server, kraken) = kraken(MarketType::Swap).await;
    let path = "/derivatives/api/v3/tickers/PF_XBTUSD";
    let mut answer = recorded("swap_ticker");
    answer.as_object_mut().unwrap().remove("serverTime");
    server.on("GET", path, Answer::json(answer.clone()));
    assert!(kraken.server_time_us().await.is_err());
    assert!(kraken.funding_rate("BTC/USD").await.is_err());

    answer["ticker"].as_object_mut().unwrap().remove("last");
    server.on("GET", path, Answer::json(answer));
    assert_eq!(kraken.ticker("BTC/USD").await.unwrap().last, None);
}

#[tokio::test]
async fn sizes_are_in_the_base_coin() {
    let (_server, spot) = kraken(MarketType::Spot).await;
    let candle = &spot
        .candles("BTC/USD", Interval::H1, None, 10)
        .await
        .unwrap()[0];
    let raw = &recorded("spot_ohlc")["result"]["BTC/USD"];
    let row = raw
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row[0].as_i64() == Some(candle.open_us / 1_000_000));
    assert_eq!(candle.volume, d(row.unwrap()[6].as_str().unwrap()));

    let (_server, swap) = kraken(MarketType::Swap).await;
    let contract = swap.instrument("BTC/USD").await.unwrap();
    assert_eq!(contract.contract_size, Decimal::ONE);
    let trades = swap.public_trades("BTC/USD", 1).await.unwrap();
    assert!(trades[0].quantity > Decimal::ZERO);
    assert!(trades[0].quantity < d("100"));
}

#[tokio::test]
async fn a_contract_that_stops_trading_stays_listed() {
    let (server, kraken) = kraken(MarketType::Swap).await;
    let mut listed = recorded("swap_instruments");
    for row in listed["instruments"].as_array_mut().unwrap() {
        if row["symbol"] == PERP {
            row["tradeable"] = json!(false);
        }
    }
    let path = "/derivatives/api/v3/instruments";
    server.on("GET", path, Answer::json(listed));
    assert!(!kraken.instrument(PERP).await.unwrap().active);
}

fn number(request: &tradersdk_testkit::Request, name: &str) -> i64 {
    request.field(name).unwrap().parse().unwrap()
}

#[tokio::test]
async fn candles_longer_than_one_answer_are_paged() {
    let (server, kraken) = kraken(MarketType::Swap).await;
    let now = tradersdk_core::utils::timestamp_ms() / 1_000;
    let first = (now / 60 - 4_500) * 60;
    let path = "/api/charts/v1/trade/PF_XBTUSD/1m";
    server.on_fn("GET", path, move |request| {
        let (from, to) = (number(request, "from"), number(request, "to"));
        let times: Vec<i64> = (0..4_500)
            .map(|n| first + n * 60)
            .filter(|time| (from..=to).contains(time))
            .collect();
        let more = times.len() > 2_000;
        let candles: Vec<Value> = times
            .iter()
            .take(2_000)
            .map(|time| {
                json!({"time": time * 1_000, "open": "1", "high": "1", "low": "1",
                       "close": "1", "volume": "0.5"})
            })
            .collect();
        Answer::json(json!({"candles": candles, "more_candles": more}))
    });
    let since = Some(first * 1_000_000);
    let found = kraken
        .candles("BTC/USD", Interval::M1, since, 4_500)
        .await
        .unwrap();
    assert_eq!(found.len(), 4_500);
    assert!(found
        .windows(2)
        .all(|w| w[1].open_us - w[0].open_us == 60_000_000));
    assert!(server.requests_to("GET", path).len() >= 3);
}

#[tokio::test]
async fn open_interest_is_paged_and_keeps_its_close() {
    let (server, kraken) = kraken(MarketType::Swap).await;
    let now = tradersdk_core::utils::timestamp_ms() / 1_000;
    let first = (now / 3_600 - 9) * 3_600;
    let path = "/api/charts/v1/analytics/PF_XBTUSD/open-interest";
    server.on_fn("GET", path, move |request| {
        let since = number(request, "since");
        let times: Vec<i64> = (0..9)
            .map(|n| first + n * 3_600)
            .filter(|time| *time >= since)
            .collect();
        let more = times.len() > 4;
        let page: Vec<i64> = times.into_iter().take(4).collect();
        let data: Vec<Value> = page.iter().map(|_| json!(["1", "3", "1", "2.5"])).collect();
        Answer::json(json!({"result": {"timestamp": page, "data": data, "more": more}}))
    });
    let since = Some(first * 1_000_000);
    let found = kraken
        .open_interest_history("BTC/USD", Interval::H1, since, 100)
        .await
        .unwrap();
    assert_eq!(found.len(), 9);
    assert!(found.iter().all(|row| row.quantity == d("2.5")));
    assert_eq!(server.requests_to("GET", path).len(), 3);
}

#[tokio::test]
async fn candles_from_before_the_listing_take_one_request() {
    let (server, kraken) = kraken(MarketType::Swap).await;
    let now = tradersdk_core::utils::timestamp_ms() / 1_000;
    let first = (now / 60 - 100) * 60;
    let path = "/api/charts/v1/trade/PF_XBTUSD/1m";
    server.on_fn("GET", path, move |request| {
        let (from, to) = (number(request, "from"), number(request, "to"));
        let candles: Vec<Value> = (0..100)
            .map(|n| first + n * 60)
            .filter(|time| (from..=to).contains(time))
            .map(|time| {
                json!({"time": time * 1_000, "open": "1", "high": "1", "low": "1",
                       "close": "1", "volume": "0.5"})
            })
            .collect();
        Answer::json(json!({"candles": candles, "more_candles": false}))
    });
    let found = kraken
        .candles("BTC/USD", Interval::M1, Some(0), 10)
        .await
        .unwrap();
    assert_eq!(found.len(), 10);
    assert_eq!(found[0].open_us, first * 1_000_000);
    assert_eq!(server.requests_to("GET", path).len(), 1);
}

/// An answer looks at 2000 periods. Without a value in them it is empty and
/// says that there is more.
#[tokio::test]
async fn open_interest_from_before_its_first_day_is_found() {
    let (server, kraken) = kraken(MarketType::Swap).await;
    let now = tradersdk_core::utils::timestamp_ms() / 1_000;
    let first = (now / 86_400 - 2) * 86_400;
    let path = "/api/charts/v1/analytics/PF_XBTUSD/open-interest";
    server.on_fn("GET", path, move |request| {
        let (since, step) = (number(request, "since"), number(request, "interval"));
        let start = since.div_euclid(step) * step;
        // Days are answered as far back as they go.
        let end = if step == 86_400 {
            now
        } else {
            start + 2_000 * step
        };
        let times: Vec<i64> = (0..)
            .map(|n| first + n * step)
            .take_while(|time| *time <= now && *time < end)
            .filter(|time| *time >= since)
            .collect();
        let data: Vec<Value> = times.iter().map(|_| json!(["1", "1", "1", "1"])).collect();
        let more = end < now;
        Answer::json(json!({"result": {"timestamp": times, "data": data, "more": more}}))
    });
    let found = kraken
        .open_interest_history("BTC/USD", Interval::M5, Some(0), 10)
        .await
        .unwrap();
    assert_eq!(found.len(), 10);
    assert_eq!(found[0].ts_us, Some(first * 1_000_000));
    assert_eq!(server.requests_to("GET", path).len(), 3);
}

#[tokio::test]
async fn candles_of_twelve_hours_are_of_contracts_only() {
    let path = "/api/charts/v1/trade/PF_XBTUSD/12h";
    let (server, contracts) = kraken(MarketType::Swap).await;
    server.on(
        "GET",
        path,
        Answer::json(json!({"candles": [], "more_candles": false})),
    );
    let none = contracts.candles(PERP, Interval::H12, None, 10).await;
    assert_eq!(none.unwrap(), []);
    assert_eq!(server.requests_to("GET", path).len(), 1);

    let (_server, spot) = kraken(MarketType::Spot).await;
    let error = spot.candles("BTC/USD", Interval::H12, None, 10).await;
    assert_eq!(error.unwrap_err().kind(), ErrorKind::Unsupported);
}

#[tokio::test]
async fn spot_has_no_funding() {
    let (server, kraken) = kraken(MarketType::Spot).await;
    server.on("GET", "/0/public/Time", ok(json!({"unixtime": 1})));
    let error = kraken.funding_rate("BTC/USD").await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Unsupported);
    assert!(server.requests().is_empty());
}
