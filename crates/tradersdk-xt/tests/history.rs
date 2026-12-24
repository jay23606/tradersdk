//! Reads: market values, the account, and lists longer than one page.

mod common;

use std::io::{Read, Write};

use common::*;
use rust_decimal::Decimal;
use serde_json::{json, Value};
use tradersdk_core::exchange::*;
use tradersdk_core::utils::timestamp_ms;
use tradersdk_testkit::Answer;

const HOUR: i64 = 3_600_000;

fn number(field: Option<String>) -> Option<i64> {
    field.and_then(|value| value.parse().ok())
}

#[tokio::test]
async fn market_values_of_a_contract() {
    let (server, xt) = xt(MarketType::Swap).await;
    for (path, name) in [
        ("/future/market/v1/public/q/agg-ticker", "futures_ticker"),
        ("/future/market/v1/public/q/depth", "futures_depth"),
        ("/future/market/v1/public/q/kline", "futures_klines"),
        ("/future/market/v1/public/q/funding-rate", "funding_rate"),
        (
            "/future/market/v1/public/contract/open-interest",
            "open_interest",
        ),
    ] {
        server.on("GET", path, Answer::json(recorded(name)));
    }
    let ticker = xt.ticker(SWAP).await.unwrap();
    assert_eq!(ticker.mark, Some(d("48225.4")));

    // 185865 contracts of 0.0001 BTC.
    let book = xt.order_book(SWAP, 50).await.unwrap();
    assert_eq!(book.bids[0].quantity, d("18.5865"));

    let funding = xt.funding_rate(SWAP).await.unwrap();
    assert_eq!(funding.rate, d("0.0000985"));
    assert_eq!(funding.funding_us, 1_798_156_800_000_000);
    assert_eq!(funding.interval_us, Some(8 * HOUR * 1000));

    let interest = xt.open_interest(SWAP).await.unwrap();
    assert_eq!(interest.quantity, d("3211.0682"));
    assert_eq!(interest.value, Some(d("154909315.42486")));
    assert_eq!(interest.ts_us, Some(1_798_142_524_772_000));

    // The second candle of the recorded answer traded 628338 contracts.
    let candles = xt.candles(SWAP, Interval::M1, None, 2).await.unwrap();
    assert!(
        candles.iter().any(|candle| candle.volume == d("62.8338")),
        "{candles:?}"
    );
}

#[tokio::test]
async fn a_spot_ticker_takes_the_best_prices_from_the_book() {
    let (server, xt) = xt(MarketType::Spot).await;
    server.on(
        "GET",
        "/v4/public/ticker",
        Answer::json(recorded("spot_ticker")),
    );
    server.on(
        "GET",
        "/v4/public/ticker/book",
        Answer::json(recorded("spot_book_ticker")),
    );
    let ticker = xt.ticker(SPOT).await.unwrap();
    assert_eq!(ticker.last, Some(d("48240.04")));
    assert_eq!(ticker.bid, Some(d("48233.89")));
    assert_eq!(ticker.ask, Some(d("48233.90")));
}

#[tokio::test]
async fn a_symbol_is_not_cut_into_two_coins() {
    let (server, xt) = xt(MarketType::Spot).await;
    let error = xt.ticker("WBTC").await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::SymbolNotFound);
    assert!(server.requests().iter().all(|r| !r.query.contains("w_btc")));
}

#[tokio::test]
async fn balances_show_what_is_frozen() {
    let (server, spot) = xt(MarketType::Spot).await;
    server.on(
        "GET",
        "/v4/balances",
        spot_ok(json!({"totalBtcAmount": 0, "assets": [
            {"currency": "usdt", "frozenAmount": "30", "availableAmount": "70", "totalAmount": "100"},
            {"currency": "btc", "frozenAmount": "0", "availableAmount": "0", "totalAmount": "0"},
        ]})),
    );
    let balances = spot.balances().await.unwrap();
    assert_eq!(balances.assets.len(), 1);
    let usdt = balances.asset("usdt").unwrap();
    assert_eq!((usdt.total, usdt.available), (d("100"), d("70")));

    let (server, swap) = xt(MarketType::Swap).await;
    server.on(
        "GET",
        "/future/user/v1/balance/list",
        ok(json!([{"coin": "usdt", "walletBalance": "15234.87654321",
                   "openOrderMarginFrozen": "800", "isolatedMargin": "2150.5",
                   "crossedMargin": "4300", "availableBalance": "8434.37654321"}])),
    );
    let balances = swap.balances().await.unwrap();
    let usdt = balances.asset("usdt").unwrap();
    assert_eq!(usdt.total, d("15234.87654321"));
    assert_eq!(usdt.available, d("8434.37654321"));
    assert_eq!(balances.available, Some(d("8434.37654321")));
}

#[tokio::test]
async fn a_refused_balance_is_an_error() {
    let (server, xt) = xt(MarketType::Swap).await;
    server.on(
        "GET",
        "/future/user/v1/balance/list",
        refused("AUTH_103", "bad signature"),
    );
    let error = xt.balances().await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Authentication);
}

/// A list newest first, given out in pages by id as XT does it.
fn by_id(rows: &[Value], cursor: Option<String>, field: &str, size: usize) -> Value {
    let start = match cursor {
        Some(id) => rows.iter().position(|row| row[field] == id).unwrap() + 1,
        None => 0,
    };
    let end = (start + size).min(rows.len());
    json!({"hasPrev": start > 0, "hasNext": end < rows.len(), "items": rows[start..end]})
}

/// 250 rows an hour apart, the newest first. Row `n` counts from the oldest.
fn rows(row: impl Fn(i64, i64) -> Value) -> Vec<Value> {
    let first = timestamp_ms() - 260 * HOUR;
    (0..250).rev().map(|n| row(n, first + n * HOUR)).collect()
}

#[tokio::test]
async fn funding_history_is_read_over_pages() {
    let (server, xt) = xt(MarketType::Swap).await;
    let list = rows(|n, time| {
        json!({"id": format!("7064298691993{}", 10_000 + n), "symbol": "btc_usdt",
               "fundingRate": "0.0001", "createdTime": time, "collectionInternal": 28_800})
    });
    let served = list.clone();
    server.on_fn(
        "GET",
        "/future/market/v1/public/q/funding-rate-record",
        move |request| {
            let size = number(request.field("limit")).unwrap() as usize;
            ok(by_id(&served, request.field("id"), "id", size))
        },
    );
    let times = |from: usize, count: usize| -> Vec<i64> {
        list.iter()
            .rev()
            .skip(from)
            .take(count)
            .map(|row| row["createdTime"].as_i64().unwrap() * 1000)
            .collect()
    };
    let read = |rates: Vec<FundingRate>| rates.iter().map(|r| r.funding_us).collect::<Vec<_>>();

    let all = xt.funding_history(SWAP, None, 250).await.unwrap();
    assert_eq!(all[0].interval_us, Some(8 * HOUR * 1000));
    assert_eq!(read(all), times(0, 250));
    let newest = xt.funding_history(SWAP, None, 120).await.unwrap();
    assert_eq!(read(newest), times(130, 120));
    let since = times(30, 1)[0];
    let later = xt.funding_history(SWAP, Some(since), 150).await.unwrap();
    assert_eq!(read(later), times(30, 150));
}

#[tokio::test]
async fn order_history_is_read_over_pages() {
    for (market, path, cursor, symbol) in [
        (MarketType::Spot, "/v4/history-order", "fromId", SPOT),
        (
            MarketType::Swap,
            "/future/trade/v1/order/list-history",
            "id",
            SWAP,
        ),
    ] {
        let (server, xt) = xt(market).await;
        let list = rows(|n, time| {
            json!({"symbol": "btc_usdt", "orderId": format!("{}", 9_000_000 + n),
                   "side": "BUY", "orderSide": "BUY", "state": "FILLED",
                   "time": time, "createdTime": time})
        });
        server.on_fn("GET", path, move |request| {
            // Spot puts its rows in the same envelope under other names.
            let size = number(request.field("limit")).unwrap() as usize;
            let page = by_id(&list, request.field(cursor), "orderId", size);
            match market {
                MarketType::Spot => spot_ok(page),
                _ => ok(page),
            }
        });
        let orders = xt.order_history(Some(symbol), None, 250).await.unwrap();
        let ids: Vec<String> = orders.into_iter().map(|order| order.order_id).collect();
        let wanted: Vec<String> = (0..250).map(|n| format!("{}", 9_000_000 + n)).collect();
        assert_eq!(ids, wanted, "{market:?}");
        assert_eq!(server.requests_to("GET", path).len(), 3);
    }
}

#[tokio::test]
async fn contract_fills_are_read_over_pages_and_take_their_side_from_the_order() {
    let (server, xt) = xt(MarketType::Swap).await;
    let list = rows(|n, time| {
        json!({"symbol": "btc_usdt", "orderId": "7310043", "execId": format!("{n}"),
               "price": "47000", "quantity": "10", "fee": "0.01", "feeCoin": "usdt",
               "takerMaker": "TAKER", "timestamp": time})
    });
    server.on_fn("GET", "/future/trade/v1/order/trade-list", move |request| {
        let size = number(request.field("size")).unwrap() as usize;
        let page = number(request.field("page")).unwrap() as usize;
        let items: Vec<&Value> = list.iter().skip((page - 1) * size).take(size).collect();
        ok(json!({"page": page, "ps": size, "total": list.len(), "items": items}))
    });
    server.on(
        "GET",
        "/future/trade/v1/order/detail",
        ok(order("7310043", "FILLED")),
    );
    let fills = xt.fills(Some(SWAP), None, 250).await.unwrap();
    let ids: Vec<String> = fills.iter().map(|fill| fill.fill_id.clone()).collect();
    assert_eq!(ids, (0..250).map(|n| n.to_string()).collect::<Vec<_>>());
    assert_eq!(fills[0].quantity, d("0.001"));
    assert!(!fills[0].client_order_id.as_deref().unwrap().is_empty());
    // One order, read once.
    assert_eq!(
        server
            .requests_to("GET", "/future/trade/v1/order/detail")
            .len(),
        1
    );
}

/// The server answers as XT does: only candles closed by `endTime`, or also the
/// forming one when that lies ahead or is not named, and the last `limit` of
/// them, newest first. It heeds `startTime` for spot alone.
#[tokio::test]
async fn candles_are_read_over_pages() {
    for (market, path, symbol) in [
        (MarketType::Spot, "/v4/public/kline", SPOT),
        (MarketType::Swap, "/future/market/v1/public/q/kline", SWAP),
    ] {
        let (server, xt) = xt(market).await;
        let newest = timestamp_ms() / HOUR * HOUR;
        let first = newest - 2_499 * HOUR;
        server.on_fn("GET", path, move |request| {
            let now = timestamp_ms();
            let end = number(request.field("endTime")).unwrap_or(i64::MAX);
            let start = match market {
                MarketType::Spot => number(request.field("startTime")).unwrap_or(0),
                MarketType::Swap => 0,
            };
            let limit = number(request.field("limit")).unwrap() as usize;
            let rows: Vec<Value> = (0..2_500)
                .rev()
                .map(|n| first + n * HOUR)
                .filter(|time| *time >= start && (*time + HOUR <= end || end > now))
                .take(limit)
                .map(|t| {
                    json!({"t": t, "o": "1", "c": "1", "h": "1", "l": "1",
                           "q": "2", "v": "2", "a": "20000"})
                })
                .collect();
            match market {
                MarketType::Spot => spot_ok(json!(rows)),
                MarketType::Swap => ok(json!(rows)),
            }
        });
        let hours = |candles: Vec<Candle>| -> Vec<i64> {
            candles
                .iter()
                .map(|c| (c.open_us / 1000 - first) / HOUR)
                .collect()
        };
        let all = xt.candles(symbol, Interval::H1, None, 2_500).await.unwrap();
        assert_eq!(all[0].volume, Decimal::TWO, "{market:?}");
        assert_eq!(hours(all), (0..2_500).collect::<Vec<_>>(), "{market:?}");
        for (since, limit, from, to) in [
            (200, 1_500, 200, 1_700),
            (0, 5, 0, 5),
            (2_495, 10, 2_495, 2_500),
            // The window ends with the last closed candle, and the one still
            // forming comes on top.
            (1_500, 999, 1_500, 2_499),
            // Years before the first candle.
            (-50_000, 5, 0, 5),
        ] {
            let since = (first + since * HOUR) * 1000;
            let part = xt
                .candles(symbol, Interval::H1, Some(since), limit)
                .await
                .unwrap();
            assert_eq!(
                hours(part),
                (from..to).collect::<Vec<_>>(),
                "{market:?} {from}"
            );
        }
    }
}

#[tokio::test]
async fn a_page_that_fails_fails_the_list() {
    let (server, xt) = xt(MarketType::Swap).await;
    server.on(
        "GET",
        "/future/market/v1/public/q/funding-rate-record",
        Answer::text(500, "down"),
    );
    assert!(xt.funding_history(SWAP, None, 10).await.is_err());
}

/// The list of contracts is about 3 MB and can take longer than the ten
/// seconds any other request gets.
#[tokio::test]
async fn a_slow_list_of_instruments_is_waited_for() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    std::thread::spawn(move || {
        let (mut socket, _) = listener.accept().unwrap();
        let _ = socket.read(&mut [0; 4096]).unwrap();
        std::thread::sleep(std::time::Duration::from_secs(11));
        let body = recorded("futures_symbols").to_string();
        let head = format!(
            "HTTP/1.1 200 OK\r\nconnection: close\r\ncontent-length: {}\r\n\r\n",
            body.len()
        );
        socket.write_all((head + &body).as_bytes()).unwrap();
    });
    let config = ExchangeConfig::new(MarketType::Swap).http_host(url);
    let trader = tradersdk_xt::XtTrader::with_config(config).unwrap();
    assert_eq!(trader.instrument(SWAP).await.unwrap().native, "btc_usdt");
}
