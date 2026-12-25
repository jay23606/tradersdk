//! What the market shows, in base units.

mod common;

use common::{d, gate, on, path, recorded, refused, trader, INVERSE, SPOT, SWAP};
use serde_json::{json, Value};
use tradersdk_core::exchange::*;
use tradersdk_core::traits::ExchangeTrader as Old;
use tradersdk_core::utils::timestamp_ms;
use tradersdk_testkit::{Answer, MockHttp};

const HOUR: i64 = 3_600;
const HOUR_US: i64 = 3_600_000_000;

fn now() -> i64 {
    timestamp_ms() / 1_000
}

fn serve(server: &MockHttp, rest: &str, fixture: &str) {
    on(server, "GET", rest, Answer::json(recorded(fixture)));
}

fn number(request: &tradersdk_testkit::Request, name: &str) -> i64 {
    request.field(name).unwrap().parse().unwrap()
}

#[tokio::test]
async fn a_bad_ticker_is_an_error_and_opens_nothing() {
    let (server, gate) = gate(MarketType::Swap).await;
    let error = json!({"label": "INVALID_PARAM_VALUE", "message": "no"});
    for answer in [
        Answer::json(error),
        Answer::json(json!([])),
        refused(400, "INVALID_PARAM_VALUE"),
    ] {
        on(&server, "GET", "/futures/usdt/tickers", answer);
        assert!(gate.get_current_price(SWAP).await.is_err());
        let entry = gate
            .execute_fast_entry(SWAP, "long", 100.0, 10, None, None, None)
            .await;
        assert!(entry.is_err());
    }
    assert!(server.requests().iter().all(|r| r.method == "GET"));
}

#[tokio::test]
async fn a_contract_ticker_is_in_coins() {
    let (server, gate) = gate(MarketType::Swap).await;
    serve(&server, "/futures/usdt/tickers", "ticker_usdt");
    let ticker = gate.ticker(SWAP).await.unwrap();
    assert_eq!(
        (ticker.last, ticker.mark, ticker.index),
        (Some(d("48222.5")), Some(d("48223.88")), Some(d("48244.39")))
    );
    assert_eq!(ticker.bid, Some(d("48228.3")));
    assert_eq!(ticker.volume_24h, Some(d("64815")));
    assert_eq!(ticker.turnover_24h, Some(d("3059110447")));
    // The exchange gives the change of the day: 1194.6.
    assert_eq!(ticker.open_24h, Some(d("47027.9")));
    let interest = gate.open_interest(SWAP).await.unwrap();
    // 867400186 contracts of 0.0001 BTC, the longs and the shorts together.
    assert_eq!(interest.quantity, d("43370.0093"));
    let funding = gate.funding_rate(SWAP).await;
    assert!(
        funding.is_err(),
        "the contract has to be asked: {funding:?}"
    );
}

#[tokio::test]
async fn an_inverse_ticker_is_in_dollars_and_counts_a_trade_once() {
    let (server, gate) = gate(MarketType::Swap).await;
    serve(&server, "/futures/btc/tickers", "ticker_btc");
    let ticker = gate.ticker(INVERSE).await.unwrap();
    // The exchange counts the buyer and the seller: 7444082.
    assert_eq!(ticker.volume_24h, Some(d("3722041")));
    assert_eq!(ticker.turnover_24h, None);
}

#[tokio::test]
async fn funding_says_when_it_is_paid() {
    let (server, gate) = gate(MarketType::Swap).await;
    let contract = recorded("contracts_usdt")[0].clone();
    on(
        &server,
        "GET",
        "/futures/usdt/contracts/BTC_USDT",
        Answer::json(contract.clone()),
    );
    let funding = gate.funding_rate(SWAP).await.unwrap();
    assert_eq!(funding.rate, d("0.0001"));
    assert_eq!(
        funding.funding_us,
        contract["funding_next_apply"].as_i64().unwrap() * 1_000_000
    );
    assert_eq!(funding.interval_us, Some(8 * HOUR_US));
}

#[tokio::test]
async fn books_are_in_coins() {
    let (server, swap) = gate(MarketType::Swap).await;
    serve(&server, "/futures/usdt/order_book", "book_usdt");
    let book = swap.order_book(SWAP, 20).await.unwrap();
    assert_eq!(
        (book.bids[0].price, book.bids[0].quantity),
        (d("48220.5"), d("1.8178"))
    );
    assert_eq!(book.asks[0].quantity, d("5.5063"));
    assert_eq!(book.sequence, Some(143_651_438_340));
    assert_eq!(book.ts_us, Some(1_798_106_410_159_000));

    let (server, spot) = gate(MarketType::Spot).await;
    serve(&server, "/spot/order_book", "spot_book");
    let book = spot.order_book(SPOT, 20).await.unwrap();
    assert_eq!(book.bids[0].quantity, d("0.027817"));
    assert_eq!(book.sequence, Some(43_269_296_614));
}

#[tokio::test]
async fn trades_are_read_oldest_first() {
    let (server, swap) = gate(MarketType::Swap).await;
    serve(&server, "/futures/usdt/trades", "trades_usdt");
    let trades = swap.public_trades(SWAP, 3).await.unwrap();
    let last = trades.last().unwrap();
    assert_eq!(last.id.as_deref(), Some("955221850"));
    assert_eq!((last.quantity, last.side), (d("0.0001"), OrderSide::Sell));
    assert_eq!(last.ts_us, 1_798_106_411_520_000);

    let (server, spot) = gate(MarketType::Spot).await;
    serve(&server, "/spot/trades", "spot_trades");
    let trades = spot.public_trades(SPOT, 3).await.unwrap();
    let last = trades.last().unwrap();
    assert_eq!((last.quantity, last.side), (d("0.093255"), OrderSide::Sell));
    assert_eq!(last.ts_us, 1_798_106_384_526_603);
}

/// Candles of every hour that is asked for, at most 1000 at a time. A contract's
/// candle that opens at `to` comes without its trades, as from Gate.
fn serve_candles(server: &MockHttp, rest: &str, spot: bool) {
    server.on_fn("GET", &path(rest), move |request| {
        let (from, to) = (number(request, "from"), number(request, "to"));
        assert!((to - from) / HOUR < 1_000, "too long: {from} to {to}");
        let rows: Vec<Value> = (from..=to)
            .step_by(HOUR as usize)
            .map(|t| match spot {
                true => json!([t.to_string(), "200", "11", "12", "9", "10", "20", "true"]),
                false if t == to => json!({"t": t, "v": 0, "o": "10", "h": "10", "l": "10",
                    "c": "10", "sum": "0"}),
                false => json!({"t": t, "v": 300, "o": "10", "h": "12", "l": "9", "c": "11",
                    "sum": "3.3"}),
            })
            .collect();
        Answer::json(json!(rows))
    });
}

#[tokio::test]
async fn candles_go_past_a_page_and_are_in_coins() {
    for (market, symbol, rest, volume) in [
        (MarketType::Spot, SPOT, "/spot/candlesticks", "20"),
        // 300 contracts of 0.0001 BTC.
        (MarketType::Swap, SWAP, "/futures/usdt/candlesticks", "0.03"),
    ] {
        let (server, gate) = gate(market).await;
        serve_candles(&server, rest, market == MarketType::Spot);
        let since = (now() - 3_000 * HOUR) * 1_000_000;
        let candles = gate
            .candles(symbol, Interval::H1, Some(since), 2_500)
            .await
            .unwrap();
        assert_eq!(candles.len(), 2_500);
        assert!(candles[0].open_us >= since && candles[0].open_us < since + HOUR_US);
        assert!(candles
            .windows(2)
            .all(|two| two[1].open_us - two[0].open_us == HOUR_US));
        assert_eq!((candles[0].open, candles[0].close), (d("10"), d("11")));
        assert!(candles.iter().all(|candle| candle.volume == d(volume)));
        assert_eq!(server.requests_to("GET", &path(rest)).len(), 3);

        let newest = gate.candles(symbol, Interval::H1, None, 10).await.unwrap();
        assert_eq!(newest.len(), 10);
        assert!(newest[9].open_us > (now() - 2 * HOUR) * 1_000_000);
    }
}

#[tokio::test]
async fn open_interest_of_the_past_is_read_forward() {
    let (server, gate) = gate(MarketType::Swap).await;
    let rest = "/futures/usdt/contract_stats";
    server.on_fn("GET", &path(rest), |request| {
        assert_eq!(request.field("interval").unwrap(), "1h");
        let (from, limit) = (number(request, "from"), number(request, "limit"));
        let first = (from + HOUR - 1) / HOUR * HOUR;
        let rows: Vec<Value> = (first..=now())
            .step_by(HOUR as usize)
            .take(limit as usize)
            .map(|t| json!({"time": t, "open_interest": 20_000, "open_interest_usd": 96000.5}))
            .collect();
        Answer::json(json!(rows))
    });
    let newest = gate
        .open_interest_history(SWAP, Interval::H1, None, 10)
        .await
        .unwrap();
    assert_eq!(newest.len(), 10);
    assert!(newest.iter().all(|row| row.ts_us.is_some()));
    assert!(newest[9].ts_us > Some((now() - 2 * HOUR) * 1_000_000));
    // Here too the longs and the shorts are counted together.
    assert_eq!(newest[0].quantity, d("1"));
    assert_eq!(newest[0].value, Some(d("48000.25")));

    let since = (now() - 1_500 * HOUR) * 1_000_000;
    let found = gate
        .open_interest_history(SWAP, Interval::H1, Some(since), 1_200)
        .await
        .unwrap();
    assert_eq!(found.len(), 1_200);
    assert!(found[0].ts_us >= Some(since));
    assert!(found
        .windows(2)
        .all(|two| two[1].ts_us.unwrap() - two[0].ts_us.unwrap() == HOUR_US));

    let error = gate
        .open_interest_history(SWAP, Interval::W1, None, 10)
        .await
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Unsupported);
}

/// A funding rate every eight hours, the newest first.
#[tokio::test]
async fn funding_history_goes_past_a_page() {
    let (server, gate) = gate(MarketType::Swap).await;
    let rest = "/futures/usdt/funding_rate";
    server.on_fn("GET", &path(rest), |request| {
        let step = 60;
        let newest = now() / step * step;
        let optional = |name| request.field(name).map(|v| v.parse::<i64>().unwrap());
        let from = optional("from").unwrap_or(0);
        let to = optional("to").unwrap_or(newest);
        let rows: Vec<Value> = (0..2_500)
            .map(|n| newest - n * step)
            .filter(|t| (from..=to).contains(t))
            .take(number(request, "limit") as usize)
            .map(|t| json!({"t": t, "r": "0.0001"}))
            .collect();
        Answer::json(json!(rows))
    });
    let evenly = |rates: &[FundingRate]| {
        rates
            .windows(2)
            .all(|two| two[1].funding_us - two[0].funding_us == 60_000_000)
    };
    let newest = gate.funding_history(SWAP, None, 1_500).await.unwrap();
    assert_eq!(newest.len(), 1_500);
    assert!(evenly(&newest));

    let since = (now() - 2_400 * 60) * 1_000_000;
    let found = gate
        .funding_history(SWAP, Some(since), 1_800)
        .await
        .unwrap();
    assert_eq!(found.len(), 1_800);
    assert!(evenly(&found));
    assert!(found[0].funding_us >= since && found[0].funding_us < since + 120_000_000);
}

#[tokio::test]
async fn symbols_of_every_quote_are_told_apart() {
    let (_server, spot) = gate(MarketType::Spot).await;
    for (asked, native) in [
        ("BTC/USDT", "BTC_USDT"),
        ("BTC_USDT", "BTC_USDT"),
        ("BTC/USDC", "BTC_USDC"),
        ("ETH/BTC", "ETH_BTC"),
    ] {
        assert_eq!(spot.instrument(asked).await.unwrap().native, native);
    }
    let (_server, swap) = gate(MarketType::Swap).await;
    for (asked, native) in [
        (SWAP, "BTC_USDT"),
        ("BTC_USDT", "BTC_USDT"),
        ("ETH/USDT:USDT", "ETH_USDT"),
        (INVERSE, "BTC_USD"),
    ] {
        assert_eq!(swap.instrument(asked).await.unwrap().native, native);
    }
    for unknown in ["DOGE/USDT:USDT", "BTC/USDC:USDC", "BTCUSDTX"] {
        let error = swap.instrument(unknown).await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::SymbolNotFound, "{unknown}");
    }
}

#[tokio::test]
async fn refusals_are_typed_errors() {
    let (server, gate) = gate(MarketType::Swap).await;
    for (status, label, kind) in [
        (401, "INVALID_KEY", ErrorKind::Authentication),
        (401, "INVALID_SIGNATURE", ErrorKind::Authentication),
        (403, "FORBIDDEN", ErrorKind::PermissionDenied),
        (429, "TOO_MANY_REQUESTS", ErrorKind::RateLimited),
        (400, "INVALID_PARAM_VALUE", ErrorKind::InvalidOrder),
    ] {
        on(
            &server,
            "GET",
            "/futures/usdt/accounts",
            refused(status, label),
        );
        let error = gate.position_mode(SWAP).await.unwrap_err();
        assert_eq!((error.kind(), error.code()), (kind, Some(label)));
    }
}

#[tokio::test]
async fn a_server_that_never_answers_times_out() {
    let server = MockHttp::start().await;
    common::mount(&server, MarketType::Spot);
    let gate = trader(&server, MarketType::Spot);
    gate.instrument(SPOT).await.unwrap();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let silent = format!("http://{}", listener.local_addr().unwrap());
    let config = ExchangeConfig::new(MarketType::Spot).http_host(&silent);
    let mute = tradersdk_gate::GateTrader::with_config(config).unwrap();
    let error = mute.server_time_us().await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Timeout);
}

#[tokio::test]
async fn spot_has_no_calls_of_contracts() {
    let (server, gate) = gate(MarketType::Spot).await;
    let before = server.requests().len();
    let errors = [
        gate.funding_rate(SPOT).await.unwrap_err(),
        gate.open_interest(SPOT).await.unwrap_err(),
        gate.positions(None).await.unwrap_err(),
        Exchange::set_leverage(&gate, SPOT, 2).await.unwrap_err(),
    ];
    for error in errors {
        assert_eq!(error.kind(), ErrorKind::Unsupported);
    }
    assert_eq!(server.requests().len(), before);
}

#[tokio::test]
async fn a_stream_and_a_trader_of_one_config_load_the_list_once() {
    let server = tradersdk_testkit::MockHttp::start().await;
    common::mount(&server, MarketType::Swap);
    let socket = tradersdk_testkit::MockWs::start(|_| Vec::new()).await;
    let config =
        tradersdk_core::exchange::ExchangeConfig::new(tradersdk_core::exchange::MarketType::Swap)
            .http_host(server.url())
            .ws_host(socket.url());
    let trader = tradersdk_gate::GateTrader::with_config(config.clone()).unwrap();
    let stream = tradersdk_gate::MarketStreamService::with_config(config);
    tradersdk_testkit::shares_instruments(&server, &socket, &trader, &stream, SWAP).await;
}
