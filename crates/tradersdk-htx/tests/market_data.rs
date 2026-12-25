//! Public data: what is asked for and how the recorded answers are read.

mod common;

use common::*;
use serde_json::{json, Value};
use tradersdk_core::exchange::*;
use tradersdk_testkit::Answer;

fn prices(side: &[BookLevel]) -> Vec<rust_decimal::Decimal> {
    side.iter().map(|level| level.price).collect()
}

/// When the oldest recorded candle opened.
const FIRST_CANDLE_US: i64 = 1_798_126_560_000_000;

#[tokio::test]
async fn tickers_are_read() {
    let (_server, spot) = htx(MarketType::Spot).await;
    let ticker = spot.ticker(SPOT).await.unwrap();
    assert_eq!(ticker.symbol, SPOT);
    assert_eq!(ticker.last, Some(d("49361")));
    assert_eq!(
        (ticker.bid, ticker.ask),
        (Some(d("49357.34")), Some(d("49357.35")))
    );

    let (server, swap) = htx(MarketType::Swap).await;
    let ticker = swap.ticker(SWAP).await.unwrap();
    assert_eq!(ticker.last, Some(d("49357")));
    assert_eq!(
        (ticker.bid, ticker.ask),
        (Some(d("49351.7")), Some(d("49351.8")))
    );
    assert_eq!(
        (ticker.mark, ticker.index),
        (Some(d("49352.6")), Some(d("49380.1")))
    );
    // The exchange counts the buyer and the seller: 7195.816 and 345230291.7724.
    assert_eq!(ticker.volume_24h, Some(d("3597.908")));
    assert_eq!(ticker.turnover_24h, Some(d("172615145.8862")));
    // Its own open, high and low are those of a calendar day. The last 24 hours
    // are read from candles.
    assert_eq!(
        (ticker.open_24h, ticker.high_24h, ticker.low_24h),
        (Some(d("49499.8")), Some(d("49512.9")), Some(d("49334.9")))
    );
    let candles = server.requests_to("GET", "/linear-swap-ex/market/history/kline");
    assert_eq!(candles[0].field("period").as_deref(), Some("5min"));
    assert_eq!(candles[0].field("size").as_deref(), Some("289"));

    let ticker = swap.ticker(INVERSE).await.unwrap();
    assert_eq!(ticker.last, Some(d("49374")));
    assert_eq!(
        (ticker.mark, ticker.index),
        (Some(d("49371.9")), Some(d("49379.4")))
    );
    // Coin margined contracts are counted in dollars: 56102 contracts of 100,
    // those of the buyers and those of the sellers.
    assert_eq!(ticker.volume_24h, Some(d("2805100")));
}

/// HTX counts a contract that changed hands twice, once for each side.
#[tokio::test]
async fn contracts_of_trades_and_candles_are_counted_once() {
    let (server, swap) = htx(MarketType::Swap).await;
    let trade = |id: i64, direction: &str| {
        json!({"id": id, "ts": 1_798_126_678_000_i64 + id, "data": [{
            "id": id, "ts": 1_798_126_678_000_i64 + id, "amount": 132,
            "price": 49359.8, "direction": direction,
        }]})
    };
    // The third one is no trade and has no side.
    let rows = json!([trade(3, "cancel"), trade(2, "sell"), trade(1, "buy")]);
    server.on("GET", "/linear-swap-ex/market/history/trade", ok(rows));
    let trades = swap.public_trades(SWAP, 10).await.unwrap();
    let found: Vec<_> = trades.iter().map(|one| (one.quantity, one.side)).collect();
    let size = d("0.066");
    assert_eq!(found, [(size, OrderSide::Buy), (size, OrderSide::Sell)]);

    // The exchange counted 7.652 and 377691.4578.
    let since = Some(FIRST_CANDLE_US);
    let candles = swap.candles(SWAP, Interval::M1, since, 3).await.unwrap();
    assert_eq!(candles[1].volume, d("3.826"));
    assert_eq!(candles[1].turnover, Some(d("188845.7289")));
}

/// The years before the first candle are not read page by page.
#[tokio::test]
async fn candles_since_long_before_the_listing_take_few_requests() {
    let (server, swap) = htx(MarketType::Swap).await;
    let since = Some(1_700_000_000_123_456);
    let candles = swap.candles(SWAP, Interval::M1, since, 2).await.unwrap();
    assert_eq!(candles.len(), 2);
    assert_eq!(candles[0].open_us, FIRST_CANDLE_US);
    let asked = server.requests_to("GET", "/linear-swap-ex/market/history/kline");
    assert!(asked.len() < 30, "{} requests", asked.len());
    for request in asked {
        let time = |name| Some(request.field(name)?.parse::<i64>().unwrap());
        let Some((from, to)) = time("from").zip(time("to")) else {
            continue;
        };
        // HTX refuses a time that touches more than 2000 candles.
        assert!(to / 60 - from / 60 < 2_000, "{from} to {to}");
    }
}

#[tokio::test]
async fn a_ticker_without_a_price_is_an_error() {
    let (server, spot) = htx(MarketType::Spot).await;
    let mut answer = recorded("ticker_spot");
    answer["tick"].as_object_mut().unwrap().remove("close");
    server.on("GET", "/market/detail/merged", Answer::json(answer));
    let error = spot.ticker(SPOT).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidResponse);
}

#[tokio::test]
async fn the_book_is_asked_whole_and_cut_here() {
    let (server, swap) = htx(MarketType::Swap).await;
    for depth in [5, 50, 150] {
        let book = swap.order_book(SWAP, depth).await.unwrap();
        assert_eq!(book.bids.len(), (depth as usize).min(60));
        assert_eq!(prices(&book.bids)[..2], [d("49344"), d("49340.4")]);
        // 304 contracts of 0.001 BTC.
        assert_eq!(book.bids[0].quantity, d("0.304"));
    }
    for request in server.requests_to("GET", "/linear-swap-ex/market/depth") {
        assert_eq!(request.field("type").as_deref(), Some("step0"));
        assert_eq!(request.field("depth"), None);
    }

    let (server, spot) = htx(MarketType::Spot).await;
    let book = spot.order_book(SPOT, 5).await.unwrap();
    assert_eq!((book.bids.len(), book.asks.len()), (5, 5));
    assert_eq!(book.asks[0].quantity, d("0.005603"));
    spot.order_book(SPOT, 50).await.unwrap();
    let depths: Vec<Option<String>> = server
        .requests_to("GET", "/market/depth")
        .iter()
        .map(|request| request.field("depth"))
        .collect();
    assert_eq!(depths, [Some("5".to_string()), None]);
}

#[tokio::test]
async fn candles_and_trades_are_oldest_first() {
    let (_server, swap) = htx(MarketType::Swap).await;
    let since = Some(FIRST_CANDLE_US);
    let candles = swap.candles(SWAP, Interval::M1, since, 2).await.unwrap();
    assert_eq!(candles.len(), 2);
    assert!(candles
        .windows(2)
        .all(|pair| pair[0].open_us < pair[1].open_us));
    let trades = swap.public_trades(SWAP, 2).await.unwrap();
    assert!(trades.windows(2).all(|pair| pair[0].ts_us <= pair[1].ts_us));
    assert_eq!(trades.len(), 2);

    let (_server, spot) = htx(MarketType::Spot).await;
    let candles = spot.candles(SPOT, Interval::M1, None, 2).await.unwrap();
    let last = candles.last().unwrap();
    assert_eq!(last.open_us, 1_798_126_680_000_000);
    assert_eq!((last.close, last.volume), (d("49361"), d("0")));
}

#[tokio::test]
async fn funding_is_read_with_its_times() {
    let (_server, swap) = htx(MarketType::Swap).await;
    let funding = swap.funding_rate(SWAP).await.unwrap();
    assert_eq!(funding.rate, d("0.000034976771836625"));
    assert_eq!(funding.funding_us, 1_798_128_000_000_000);
    assert_eq!(funding.interval_us, Some(8 * 3_600_000_000));
    let history = swap.funding_history(SWAP, None, 2).await.unwrap();
    let times: Vec<i64> = history.iter().map(|rate| rate.funding_us).collect();
    assert_eq!(times, [1_798_070_400_000_000, 1_798_099_200_000_000]);
    assert_eq!(history[1].rate, d("-0.000029492450970121"));
}

#[tokio::test]
async fn open_interest_is_in_coins() {
    let (server, swap) = htx(MarketType::Swap).await;
    let interest = swap.open_interest(SWAP).await.unwrap();
    assert_eq!(interest.quantity, d("1542.909"));
    assert_eq!(interest.value, Some(d("76153359.513")));

    let history = swap
        .open_interest_history(SWAP, Interval::H1, None, 2)
        .await
        .unwrap();
    let last = history.last().unwrap();
    assert_eq!(last.quantity, d("1556.701"));
    assert_eq!(last.ts_us, Some(1_798_124_400_000_000));
    for (interval, period) in [
        (Interval::H2, "2hour"),
        (Interval::H4, "4hour"),
        (Interval::H12, "12hour"),
        (Interval::D1, "1day"),
    ] {
        swap.open_interest_history(SWAP, interval, None, 2)
            .await
            .unwrap();
        let requests = server.requests_to("GET", "/linear-swap-api/v1/swap_his_open_interest");
        let last = requests.last().unwrap();
        assert_eq!(last.field("period").as_deref(), Some(period));
        assert_eq!(last.field("amount_type").as_deref(), Some("2"));
    }
    let refused = swap.open_interest_history(SWAP, Interval::H6, None, 2);
    assert_eq!(refused.await.unwrap_err().kind(), ErrorKind::Unsupported);
    // Coin-margined contracts have no list of two hours.
    let refused = swap.open_interest_history(INVERSE, Interval::H2, None, 2);
    assert_eq!(refused.await.unwrap_err().kind(), ErrorKind::Unsupported);
}

#[tokio::test]
async fn the_time_of_the_server_is_in_microseconds() {
    let (_server, spot) = htx(MarketType::Spot).await;
    assert_eq!(spot.server_time_us().await.unwrap(), 1_798_126_682_392_000);
}

#[tokio::test]
async fn a_spot_balance_adds_up_the_states_of_a_coin() {
    let (server, spot) = htx(MarketType::Spot).await;
    let path = "/v1/account/accounts/7000002/balance";
    let row = |currency: &str, kind: &str, balance: &str| json!({"currency": currency, "type": kind, "balance": balance});
    server.on(
        "GET",
        path,
        ok(json!({"id": 7_000_002, "list": [
            row("btc", "trade", "0.5"), row("btc", "frozen", "0.2"),
            row("eth", "trade", "0"), row("eth", "frozen", "0"),
            row("usdt", "loan", "-100"), row("usdt", "trade", "30"),
        ]})),
    );
    let balances = spot.balances().await.unwrap();
    let found: Vec<_> = balances
        .assets
        .iter()
        .map(|asset| (asset.asset.as_str(), asset.total, asset.available))
        .collect();
    assert_eq!(
        found,
        [("BTC", d("0.7"), d("0.5")), ("USDT", d("30"), d("30"))]
    );

    server.on(
        "GET",
        path,
        ok(json!({"id": 7_000_002, "list": [row("btc", "trade", "a lot")]})),
    );
    let error = spot.balances().await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidResponse);
}

#[tokio::test]
async fn a_contract_balance_says_what_is_available() {
    let (server, swap) = htx(MarketType::Swap).await;
    server.on(
        "GET",
        "/v5/account/balance",
        v5(
            json!({"equity": "110", "available_margin": "90", "details": [
                {"currency": "USDT", "equity": "100", "available": "80"},
            ]}),
        ),
    );
    server.on(
        "POST",
        "/swap-api/v1/swap_account_info",
        inverse_refused(1010, "account does not exist"),
    );
    let balances = swap.balances().await.unwrap();
    assert_eq!(balances.available, Some(d("90")));
    assert_eq!(balances.assets[0].available, d("80"));
    assert_eq!(balances.assets[0].total, d("100"));

    server.on("GET", "/v5/account/balance", v5(Value::Null));
    let error = swap.balances().await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidResponse);
}
