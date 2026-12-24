//! The account: balances, orders and fills of the past, and events.

mod common;

use common::{
    algo, binance, d, fields, fill, mount, number, order, refused, signature, SPOT, SWAP,
};
use serde_json::{json, Value};
use tradersdk_binance::BinanceTrader;
use tradersdk_core::exchange::*;
use tradersdk_core::utils::{hmac_sign, timestamp_ms};
use tradersdk_testkit::{credentials, Answer, MockHttp, MockWs, Request, Signature};

const HOUR_MS: i64 = 3_600_000;
const WEEK_MS: i64 = 7 * 24 * HOUR_MS;
const LISTEN: &str = "/fapi/v1/listenKey";

/// `coin total available` of the balances.
fn coins(balances: &Balances) -> Vec<String> {
    let text = |coin: &AssetBalance| {
        let (total, available) = (coin.total.normalize(), coin.available.normalize());
        format!("{} {total} {available}", coin.asset)
    };
    balances.assets.iter().map(text).collect()
}

#[tokio::test]
async fn balances_are_read() {
    let (server, spot) = binance(MarketType::Spot).await;
    let wallet = json!({
        "makerCommission": 10, "canTrade": true, "accountType": "SPOT",
        "balances": [
            {"asset": "BTC", "free": "0.40000000", "locked": "0.10000000"},
            {"asset": "USDT", "free": "990.00000000", "locked": "0.00000000"},
        ],
    });
    server.on("GET", "/api/v3/account", Answer::json(wallet));
    let balances = spot.balances().await.unwrap();
    assert_eq!(balances.equity, None, "Binance does not add coins up");
    assert_eq!(coins(&balances), ["BTC 0.5 0.4", "USDT 990 990"]);
    let requests = server.requests_to("GET", "/api/v3/account");
    assert_eq!(signature(&requests[0], &credentials()), Signature::Valid);

    let (server, swap) = common::binance(MarketType::Swap).await;
    let asset = |name: &str, wallet: &str, available: &str| {
        json!({
            "asset": name, "walletBalance": wallet, "unrealizedProfit": "-10.00000000",
            "marginBalance": "990.00000000", "maintMargin": "5.00000000",
            "initialMargin": "150.00000000", "availableBalance": available,
            "maxWithdrawAmount": available, "updateTime": 1_798_100_000_000_i64,
        })
    };
    let account = |total: &str, assets: Value| {
        Answer::json(json!({
            "totalInitialMargin": "150.00000000", "totalWalletBalance": total,
            "totalUnrealizedProfit": "-10.00000000", "totalMarginBalance": "990.00000000",
            "availableBalance": "840.00000000", "assets": assets, "positions": [],
        }))
    };
    let usdt = asset("USDT", "1000.00000000", "840.00000000");
    // In the usual mode the totals are in USDT, with several assets as margin
    // they are in dollars.
    for (total, assets, currency, names) in [
        (
            "1000.00000000",
            json!([usdt]),
            "USDT",
            vec!["USDT 1000 840"],
        ),
        (
            "1500.00000000",
            json!([usdt, asset("USDC", "500.1", "400"), asset("BNB", "0", "0")]),
            "USD",
            vec!["USDT 1000 840", "USDC 500.1 400"],
        ),
    ] {
        server.on("GET", "/fapi/v3/account", account(total, assets));
        let balances = swap.balances().await.unwrap();
        assert_eq!(
            (balances.equity, balances.available),
            (Some(d("990")), Some(d("840")))
        );
        assert_eq!(balances.currency.as_deref(), Some(currency));
        assert_eq!(coins(&balances), names);
    }
}

#[tokio::test]
async fn an_unreadable_balance_is_not_zero() {
    for (market, path, answer) in [
        (
            MarketType::Spot,
            "/api/v3/account",
            json!({"balances": [{"asset": "BTC", "free": "a lot", "locked": "0"}]}),
        ),
        (MarketType::Swap, "/fapi/v3/account", json!({"assets": []})),
    ] {
        let (server, binance) = binance(market).await;
        server.on("GET", path, Answer::json(answer));
        let error = binance.balances().await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidResponse, "{error}");
    }
}

/// Rows with these ids and times, given out as Binance does it for a spot
/// account: the newest, or a page from an id on.
fn by_id(request: &Request, rows: &[(i64, i64)], from: &str) -> Vec<(i64, i64)> {
    for name in ["startTime", "endTime"] {
        assert_eq!(request.field(name), None, "a day at most");
    }
    let limit = number(request, "limit") as usize;
    assert!((1..=1_000).contains(&limit), "a page of {limit}");
    match request.field(from) {
        Some(id) => {
            let id: i64 = id.parse().unwrap();
            let rows = rows.iter().copied().filter(|row| row.0 >= id);
            rows.take(limit).collect()
        }
        None => rows[rows.len().saturating_sub(limit)..].to_vec(),
    }
}

/// The same for contracts: the newest, a page from an id on, or the newest
/// rows of a window of a week at most.
fn by_time(request: &Request, rows: &[(i64, i64)], from: &str) -> Vec<(i64, i64)> {
    let limit = number(request, "limit") as usize;
    assert!((1..=1_000).contains(&limit), "a page of {limit}");
    let Some(start) = request.field("startTime") else {
        return by_id(request, rows, from);
    };
    assert_eq!(request.field(from), None, "refused together with times");
    let (start, end): (i64, i64) = (start.parse().unwrap(), number(request, "endTime"));
    assert!(
        (0..WEEK_MS).contains(&(end - start)),
        "a window of {}",
        end - start
    );
    let window = |row: &(i64, i64)| (start..=end).contains(&row.1);
    let rows: Vec<_> = rows.iter().copied().filter(window).collect();
    rows[rows.len().saturating_sub(limit)..].to_vec()
}

fn fills(market: MarketType, rows: Vec<(i64, i64)>) -> Answer {
    let rows = rows.into_iter().map(|(id, time)| fill(market, id, time));
    Answer::json(rows.collect::<Vec<Value>>().into())
}

fn ids(found: &[Fill]) -> Vec<i64> {
    let id = |fill: &Fill| fill.fill_id.parse().unwrap();
    found.iter().map(id).collect()
}

#[tokio::test]
async fn spot_fills_are_found_by_id() {
    const PATH: &str = "/api/v3/myTrades";
    let (server, binance) = binance(MarketType::Spot).await;
    // One every hour. The ids are of the whole exchange, so they have gaps.
    let now = timestamp_ms();
    let rows: Vec<(i64, i64)> = (0..3_000)
        .map(|n| (5_000_000 + n * 7, now - (3_000 - n) * HOUR_MS))
        .collect();
    let all = rows.clone();
    server.on_fn("GET", PATH, move |request| {
        fills(MarketType::Spot, by_id(request, &all, "fromId"))
    });
    let expected =
        |from: usize, to: usize| -> Vec<i64> { rows[from..to].iter().map(|row| row.0).collect() };
    let read = |since: Option<i64>, limit| {
        let since = since.map(|ms| ms * 1_000);
        let binance = &binance;
        async move { binance.fills(Some(SPOT), since, limit).await.unwrap() }
    };
    let found = read(None, 5).await;
    assert_eq!(ids(&found), expected(2_995, 3_000));
    let first = &found[0];
    assert_eq!((first.symbol.as_str(), first.side), (SPOT, OrderSide::Sell));
    assert_eq!((first.price, first.quantity), (d("48010.5"), d("0.002")));
    let fee = first.fee.as_ref().unwrap();
    assert_eq!((fee.amount, fee.asset.as_str()), (d("0.0384084"), "USDT"));
    assert_eq!(first.is_maker, Some(false));

    // In the newest page.
    assert_eq!(
        ids(&read(Some(rows[2_500].1), 9_999).await),
        expected(2_500, 3_000)
    );
    // Before it, with the moment between two fills.
    let sent = server.requests_to("GET", PATH).len();
    let found = read(Some(rows[99].1 + 1), 1_500).await;
    assert_eq!(ids(&found), expected(100, 1_600));
    let sent = server.requests_to("GET", PATH).len() - sent;
    assert!(sent < 30, "{sent} requests");
    // From the beginning.
    assert_eq!(ids(&read(Some(0), 9_999).await), expected(0, 3_000));
}

#[tokio::test]
async fn fills_of_contracts_are_read_in_weeks_and_pages() {
    const PATH: &str = "/fapi/v1/userTrades";
    let (server, binance) = binance(MarketType::Swap).await;
    // One every hour for forty days, and 2500 within a minute ten days ago.
    let now = timestamp_ms();
    let busy = now - 240 * HOUR_MS + 1_000;
    let mut times: Vec<i64> = (0..960).map(|n| now - (960 - n) * HOUR_MS).collect();
    times.extend((0..2_500).map(|n| busy + n * 20));
    times.sort();
    let rows: Vec<(i64, i64)> = (1..).zip(times).collect();
    let all = rows.clone();
    server.on_fn("GET", PATH, move |request| {
        fills(MarketType::Swap, by_time(request, &all, "fromId"))
    });
    let from = |since: i64| {
        rows.iter()
            .filter(move |row| row.1 >= since)
            .map(|row| row.0)
    };
    for (days, limit) in [(30, 100), (30, 9_999), (11, 2_000), (3, 9_999)] {
        let since = now - days * 24 * HOUR_MS;
        let found = binance.fills(Some(SWAP), Some(since * 1_000), limit).await;
        let expected: Vec<i64> = from(since).take(limit as usize).collect();
        assert_eq!(ids(&found.unwrap()), expected, "{days} days, {limit}");
    }
    let found = binance.fills(Some(SWAP), None, 3).await.unwrap();
    assert_eq!(ids(&found), [3_458, 3_459, 3_460]);
}

#[tokio::test]
async fn a_list_of_the_past_needs_a_symbol() {
    for market in [MarketType::Spot, MarketType::Swap] {
        let (server, binance) = binance(market).await;
        let errors = [
            binance.fills(None, None, 5).await.err(),
            binance.order_history(None, None, 5).await.err(),
        ];
        for error in errors {
            assert_eq!(error.unwrap().kind(), ErrorKind::Unsupported);
        }
        assert!(server.requests().is_empty());
    }
}

fn with(mut row: Value, changes: &[(&str, Value)]) -> Value {
    for (name, value) in changes {
        row[name] = value.clone();
    }
    row
}

/// `id status` of the orders.
fn statuses(orders: &[Order]) -> Vec<String> {
    let text = |order: &Order| format!("{} {:?}", order.order_id, order.status);
    orders.iter().map(text).collect()
}

#[tokio::test]
async fn the_history_has_every_order_that_ended() {
    let (server, binance) = binance(MarketType::Swap).await;
    let now = timestamp_ms();
    let at = |hours: i64| ("time", json!(now - hours * HOUR_MS));
    let orders = json!([
        with(order(1, "FILLED"), &[at(50)]),
        with(order(2, "CANCELED"), &[at(30)]),
        with(order(3, "NEW"), &[at(20)]),
        with(order(4, "EXPIRED"), &[at(10)]),
    ]);
    let at = |hours: i64| ("createTime", json!(now - hours * HOUR_MS));
    let algos = json!([
        with(algo(1, "CANCELED"), &[at(40)]),
        with(algo(2, "NEW"), &[at(35)]),
        // It became the order 1, which is in the other list.
        with(
            algo(3, "FINISHED"),
            &[at(51), ("actualOrderId", json!("1"))]
        ),
    ]);
    for (path, rows) in [
        ("/fapi/v1/allOrders", orders),
        ("/fapi/v1/allAlgoOrders", algos),
    ] {
        server.on("GET", path, Answer::json(rows));
    }
    let history = binance.order_history(Some(SWAP), None, 10).await.unwrap();
    let expected = ["1 Filled", "algo-1 Cancelled", "2 Cancelled", "4 Expired"];
    assert_eq!(statuses(&history), expected);
    let newest = binance.order_history(Some(SWAP), None, 2).await.unwrap();
    assert_eq!(statuses(&newest), expected[2..]);
    let since = Some((now - 60 * HOUR_MS) * 1_000);
    let oldest = binance.order_history(Some(SWAP), since, 2).await.unwrap();
    assert_eq!(statuses(&oldest), expected[..2]);
}

#[tokio::test]
async fn orders_of_contracts_are_kept_for_ninety_days() {
    let (server, binance) = binance(MarketType::Swap).await;
    let now = timestamp_ms();
    for path in ["/fapi/v1/allOrders", "/fapi/v1/allAlgoOrders"] {
        server.on_fn("GET", path, move |request| {
            let (start, end) = (number(request, "startTime"), number(request, "endTime"));
            assert!((0..WEEK_MS).contains(&(end - start)));
            assert!(start > now - 90 * 24 * HOUR_MS, "Binance refuses it");
            Answer::json(json!([]))
        });
    }
    let found = binance.order_history(Some(SWAP), Some(0), 10).await;
    assert!(found.unwrap().is_empty());
    let windows = server.requests_to("GET", "/fapi/v1/allOrders").len();
    assert_eq!(windows, 13, "ninety days in weeks");
}

#[tokio::test]
async fn spot_orders_of_the_past_are_found_by_id() {
    let (server, binance) = binance(MarketType::Spot).await;
    let now = timestamp_ms();
    // Every third one is still open.
    let rows: Vec<(i64, i64)> = (0..2_400)
        .map(|n| (100 + n, now - (2_400 - n) * HOUR_MS))
        .collect();
    let all = rows.clone();
    server.on_fn("GET", "/api/v3/allOrders", move |request| {
        let rows = by_id(request, &all, "orderId").into_iter();
        let row = |(id, time)| {
            let status = if id % 3 == 0 { "NEW" } else { "FILLED" };
            with(order(id, status), &[("time", json!(time))])
        };
        Answer::json(rows.map(row).collect::<Vec<Value>>().into())
    });
    let since = Some(rows[50].1 * 1_000);
    let found = binance
        .order_history(Some(SPOT), since, 1_200)
        .await
        .unwrap();
    let expected: Vec<i64> = (150..).filter(|id| id % 3 != 0).take(1_200).collect();
    let id = |order: &Order| order.order_id.parse().unwrap();
    assert_eq!(found.iter().map(id).collect::<Vec<i64>>(), expected);
}

#[tokio::test]
async fn open_orders_are_read_from_both_lists() {
    let (server, binance) = binance(MarketType::Swap).await;
    let usdc = ("symbol", json!("BTCUSDC"));
    for (path, rows) in [
        (
            "/fapi/v1/openOrders",
            json!([with(order(5, "PARTIALLY_FILLED"), &[usdc]), order(4, "NEW")]),
        ),
        ("/fapi/v1/openAlgoOrders", json!([algo(9, "NEW")])),
    ] {
        server.on("GET", path, Answer::json(rows));
    }
    let found = binance.open_orders(None).await.unwrap();
    let expected = ["5 PartiallyFilled", "4 New", "algo-9 New"];
    assert_eq!(statuses(&found), expected);
    assert_eq!(found[0].symbol, "BTC/USDC:USDC");
    binance.open_orders(Some(SWAP)).await.unwrap();
    for path in ["/fapi/v1/openOrders", "/fapi/v1/openAlgoOrders"] {
        let asked: Vec<_> = server.requests_to("GET", path).iter().map(fields).collect();
        let symbol = vec![("symbol".to_owned(), "BTCUSDT".to_owned())];
        assert_eq!(asked, [Vec::new(), symbol]);
    }

    // An order that cannot be read is not left out.
    let rows = json!([order(4, "NEW"), {"symbol": "BTCUSDT", "orderId": 6}]);
    server.on("GET", "/fapi/v1/openOrders", Answer::json(rows));
    let error = binance.open_orders(None).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidResponse);
}

/// An account stream that gives this answer to the subscription.
async fn stream(market: MarketType, answer: Value) -> (MockHttp, MockWs, BinanceTrader) {
    let socket = MockWs::start(move |_| vec![answer.clone()]).await;
    let server = MockHttp::start().await;
    mount(&server, market);
    server.on("POST", LISTEN, Answer::json(json!({"listenKey": "key-1"})));
    let config = ExchangeConfig::new(market)
        .credentials(credentials())
        .http_host(server.url())
        .ws_host(socket.url());
    (server, socket, BinanceTrader::with_config(config).unwrap())
}

/// The event about an order of a spot account.
fn spot_event(happened: &str, status: &str) -> Value {
    json!({"subscriptionId": 0, "event": {
        "e": "executionReport", "E": 1_798_100_005_001_i64, "s": "BTCUSDT", "c": "mine-7",
        "S": "BUY", "o": "LIMIT", "f": "GTC", "q": "0.05000000", "p": "47000.10000000",
        "P": "0.00000000", "F": "0.00000000", "g": -1, "C": "", "x": happened, "X": status,
        "r": "NONE", "i": 7, "l": "0.02000000", "z": "0.02000000", "L": "46999.50000000",
        "n": "0.00002000", "N": "BTC", "T": 1_798_100_005_000_i64, "t": 991, "v": 3,
        "I": 12345, "w": true, "m": true, "M": false, "O": 1_798_100_000_000_i64,
        "Z": "939.99000000", "Y": "939.99000000", "Q": "0.00000000",
        "W": 1_798_100_000_000_i64, "V": "EXPIRE_MAKER",
    }})
}

#[tokio::test]
async fn events_of_a_spot_account_arrive() {
    let answer = json!({"id": "1", "status": 200, "result": {"subscriptionId": 0}});
    let (_server, socket, binance) = stream(MarketType::Spot, answer).await;
    let mut events = binance.account_events(16).await.unwrap();
    assert_eq!(socket.connections(), ["/ws-api/v3"]);
    let frames = socket.frames();
    let method = "userDataStream.subscribe.signature";
    assert_eq!(frames[0]["method"], json!(method));
    let params = &frames[0]["params"];
    let timestamp = params["timestamp"].as_i64().unwrap();
    assert!((timestamp_ms() - timestamp).abs() < 5_000);
    let keys = credentials();
    let key = keys.api_key.expose();
    let payload = format!("apiKey={key}&timestamp={timestamp}");
    let expected = hmac_sign(keys.api_secret.expose(), &payload);
    assert_eq!(
        (&params["apiKey"], &params["signature"]),
        (&json!(key), &json!(expected))
    );

    socket.push(spot_event("TRADE", "PARTIALLY_FILLED"));
    let Some(AccountEvent::Order(order)) = events.recv().await else {
        panic!("no order")
    };
    assert_eq!(
        (order.order_id.as_str(), order.symbol.as_str()),
        ("7", SPOT)
    );
    assert_eq!(order.status, OrderStatus::PartiallyFilled);
    assert_eq!(
        (order.filled, order.avg_price),
        (d("0.02"), Some(d("46999.5")))
    );
    assert_eq!(order.trigger_price, None);
    let Some(AccountEvent::Fill(fill)) = events.recv().await else {
        panic!("no fill")
    };
    assert_eq!(
        (fill.fill_id.as_str(), fill.order_id.as_str()),
        ("991", "7")
    );
    assert_eq!((fill.price, fill.quantity), (d("46999.5"), d("0.02")));
    let fee = fill.fee.unwrap();
    assert_eq!((fee.amount, fee.asset.as_str()), (d("0.00002"), "BTC"));
    assert_eq!(
        (fill.is_maker, fill.ts_us),
        (Some(true), 1_798_100_005_000_000)
    );

    // A cancellation has an id of its own.
    let mut event = spot_event("CANCELED", "CANCELED");
    event["event"]["c"] = json!("web_31");
    event["event"]["C"] = json!("mine-7");
    socket.push(event);
    let Some(AccountEvent::Order(order)) = events.recv().await else {
        panic!("no order")
    };
    assert_eq!(order.status, OrderStatus::Cancelled);
    assert_eq!(order.client_order_id.as_deref(), Some("mine-7"));

    // An event of the balance is not for this stream, and one in a new shape
    // is not lost without a word.
    socket.push(json!({"subscriptionId": 0, "event": {"e": "balanceUpdate", "a": "BTC"}}));
    socket.push(json!({"subscriptionId": 0, "event": {"e": "executionReport", "i": 8}}));
    let event = events.recv().await;
    assert!(matches!(event, Some(AccountEvent::Unreadable(_))));

    // Binance ends the stream.
    socket.push(json!({"subscriptionId": 0, "event": {"e": "eventStreamTerminated"}}));
    let event = events.recv().await;
    assert!(
        matches!(event, Some(AccountEvent::Reconnected)),
        "{event:?}"
    );
    assert_eq!(socket.frames().len(), 2, "subscribed again");
}

#[tokio::test]
async fn events_of_a_contract_account_arrive() {
    let (server, socket, binance) = stream(MarketType::Swap, Value::Null).await;
    let mut events = binance.account_events(16).await.unwrap();
    assert_eq!(socket.connections(), ["/private/ws?listenKey=key-1"]);
    let requests = server.requests_to("POST", LISTEN);
    assert!(requests[0].params().is_empty(), "it needs the key alone");
    let key = credentials().api_key.expose().to_owned();
    assert_eq!(requests[0].header("X-MBX-APIKEY"), Some(key.as_str()));

    let time = 1_798_100_005_000_i64;
    let event = |happened: &str, status: &str| {
        json!({"e": "ORDER_TRADE_UPDATE", "E": time + 1, "T": time, "o": {
            "s": "BTCUSDT", "c": "mine-7", "S": "SELL", "o": "LIMIT", "f": "GTC",
            "q": "0.021", "p": "48010.5", "ap": "48011.25", "sp": "0", "x": happened,
            "X": status, "i": 7, "l": "0.002", "z": "0.021", "L": "48010.50", "N": "USDT",
            "n": "0.03840840", "T": time, "t": 991, "b": "0", "a": "0", "m": false,
            "R": true, "wt": "CONTRACT_PRICE", "ot": "LIMIT", "ps": "BOTH", "cp": false,
            "rp": "1.5", "pP": false, "si": 0, "ss": 0, "V": "EXPIRE_MAKER", "pm": "NONE",
            "gtd": 0, "er": "0",
        }})
    };
    socket.push(event("TRADE", "FILLED"));
    let Some(AccountEvent::Order(order)) = events.recv().await else {
        panic!("no order")
    };
    assert_eq!(
        (order.status, order.reduce_only),
        (OrderStatus::Filled, true)
    );
    assert_eq!(
        (order.filled, order.avg_price),
        (d("0.021"), Some(d("48011.25")))
    );
    let Some(AccountEvent::Fill(fill)) = events.recv().await else {
        panic!("no fill")
    };
    assert_eq!((fill.symbol.as_str(), fill.quantity), (SWAP, d("0.002")));

    // A change of the order that is no fill.
    socket.push(event("CANCELED", "CANCELED"));
    socket.push(json!({"e": "ALGO_UPDATE", "E": time + 1, "T": time, "o": {
        "caid": "mine-91", "aid": 91, "at": "CONDITIONAL", "o": "STOP_MARKET",
        "s": "BTCUSDT", "S": "SELL", "ps": "BOTH", "f": "GTC", "q": "0.021",
        "X": "CANCELED", "ai": "", "ap": "0.00000", "aq": "0.00000", "act": "0",
        "tp": "45000", "p": "0", "V": "EXPIRE_MAKER", "wt": "CONTRACT_PRICE", "pm": "NONE",
        "cp": false, "pP": false, "R": true, "tt": 0, "gtd": 0,
    }}));
    let mut ids = Vec::new();
    for _ in 0..2 {
        let Some(AccountEvent::Order(order)) = events.recv().await else {
            panic!("no order")
        };
        assert_eq!(order.status, OrderStatus::Cancelled);
        ids.push(order.order_id);
    }
    assert_eq!(ids, ["7", "algo-91"]);

    // The key has ended, so the next connection has a new one.
    server.on("POST", LISTEN, Answer::json(json!({"listenKey": "key-2"})));
    socket.push(json!({"e": "listenKeyExpired", "E": time, "listenKey": "key-1"}));
    let event = events.recv().await;
    assert!(
        matches!(event, Some(AccountEvent::Reconnected)),
        "{event:?}"
    );
    socket.disconnect();
    let event = events.recv().await;
    assert!(
        matches!(event, Some(AccountEvent::Reconnected)),
        "{event:?}"
    );
    let expected = ["key-1", "key-2", "key-2"].map(|key| format!("/private/ws?listenKey={key}"));
    assert_eq!(socket.connections(), expected);
}

#[tokio::test]
async fn a_refused_stream_is_an_error() {
    let message = "Invalid API-key, IP, or permissions for action.";
    let error = json!({"code": -2015, "msg": message});
    let answer = json!({"id": "1", "status": 401, "error": error});
    let (_server, _socket, spot) = stream(MarketType::Spot, answer).await;
    let error = spot.account_events(16).await.err().unwrap();
    assert_eq!(error.kind(), ErrorKind::Authentication, "{error}");

    let (server, socket, swap) = stream(MarketType::Swap, Value::Null).await;
    server.on("POST", LISTEN, refused(-2015, message));
    let error = swap.account_events(16).await.err().unwrap();
    assert_eq!(error.kind(), ErrorKind::Authentication, "{error}");
    assert!(socket.connections().is_empty());
}
