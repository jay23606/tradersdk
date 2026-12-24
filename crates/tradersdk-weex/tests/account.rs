//! The account: balances, orders and fills of the past, and events.

mod common;

use std::io::{BufRead, BufReader, Write};
use std::net::TcpListener;
use std::sync::mpsc;

use common::{contract_order, d, mount, spot_order, weex, SPOT, SWAP};
use serde_json::{json, Value};
use tradersdk_core::exchange::*;
use tradersdk_core::utils::{hmac_sign_base64, timestamp_ms};
use tradersdk_testkit::{credentials, Answer, MockHttp, MockWs, Request};
use tradersdk_weex::WeexTrader;

const HOUR_MS: i64 = 3_600_000;

fn number(request: &Request, name: &str) -> i64 {
    request.field(name).unwrap().parse().unwrap()
}

/// A private stream. `refused` is the channel it says no to.
async fn stream(market: MarketType, refused: &'static str) -> (MockHttp, MockWs, WeexTrader) {
    let socket = MockWs::start(move |frame| {
        if frame["method"] != "SUBSCRIBE" {
            return Vec::new();
        }
        match frame["params"][0] == refused {
            true => vec![json!({"result": false, "id": frame["id"], "msg": "no permission"})],
            false => vec![json!({"result": true, "id": frame["id"]})],
        }
    })
    .await;
    let server = MockHttp::start().await;
    mount(&server, market);
    let config = ExchangeConfig::new(market)
        .credentials(credentials())
        .http_host(server.url())
        .ws_host(socket.url());
    (server, socket, WeexTrader::with_config(config).unwrap())
}

/// A row of the order channel, as the documentation shows it.
fn order_push(id: &str, status: &str, kind: &str) -> Value {
    json!({
        "id": id, "coin": "USDT", "symbol": "BTCUSDT", "positionSide": "LONG",
        "orderSide": "BUY", "price": "0.0", "size": "0.10000",
        "clientOrderId": "mine", "type": kind, "timeInForce": "IOC",
        "reduceOnly": false, "triggerPrice": "0", "status": status,
        "latestFillPrice": "0", "cumFillSize": "0", "cumFillValue": "0",
        "cumFillFee": "0", "createdTime": "1747203188148", "updatedTime": "1747203188149",
    })
}

fn push(socket: &MockWs, channel: &str, rows: Value) {
    socket.push(json!({"e": channel, "E": 1, "v": 1, "msgEvent": "OrderUpdate", "d": rows}));
}

#[tokio::test]
async fn orders_and_fills_of_contracts_arrive_as_events() {
    let (_server, socket, weex) = stream(MarketType::Swap, "").await;
    let mut events = weex.account_events(16).await.unwrap();
    assert_eq!(socket.connections(), ["/v3/ws/private"]);
    let asked: Vec<Value> = socket
        .frames()
        .iter()
        .map(|f| f["params"].clone())
        .collect();
    assert_eq!(asked, [json!(["orders"]), json!(["fill"])]);

    socket.push(json!({"type": "ping", "time": "1"}));
    socket
        .until("a pong", |socket| {
            socket.frames().iter().any(|f| f["method"] == "PONG")
        })
        .await;

    let rows = json!([
        order_push("7", "PENDING", "MARKET"),
        order_push("8", "UNTRIGGERED", "STOP_MARKET"),
        {"symbol": "BTCUSDT"},
    ]);
    push(&socket, "orders", rows);
    let Some(AccountEvent::Order(order)) = events.recv().await else {
        panic!("no order")
    };
    assert_eq!(
        (order.order_id.as_str(), order.symbol.as_str()),
        ("7", SWAP)
    );
    assert_eq!(order.client_order_id.as_deref(), Some("mine"));
    assert_eq!(
        (order.status, order.quantity),
        (OrderStatus::New, Some(d("0.1")))
    );
    assert_eq!(order.price, None);
    assert_eq!(order.updated_us, Some(1_747_203_188_149_000));
    let Some(AccountEvent::Order(waiting)) = events.recv().await else {
        panic!("no trigger order")
    };
    assert_eq!(waiting.order_id, "algo-8");
    // A row in a new shape is not lost without a word.
    assert!(matches!(
        events.recv().await,
        Some(AccountEvent::Unreadable(_))
    ));

    push(
        &socket,
        "fill",
        json!([{
            "id": "617414920887075482", "coin": "USDT", "symbol": "BTCUSDT",
            "orderId": "617414920861909658", "positionSide": "LONG", "orderSide": "BUY",
            "fillSize": "0.10000", "fillValue": "10381.270000", "fillFee": "6.228762",
            "realizePnl": "0", "direction": "TAKER",
            "createdTime": "1747203188154", "updatedTime": "1747203188154",
        }]),
    );
    let Some(AccountEvent::Fill(fill)) = events.recv().await else {
        panic!("no fill")
    };
    assert_eq!(fill.order_id, "617414920861909658");
    assert_eq!((fill.price, fill.quantity), (d("103812.7"), d("0.1")));
    let fee = Fee {
        amount: d("6.228762"),
        asset: "USDT".into(),
    };
    assert_eq!((fill.fee, fill.is_maker), (Some(fee), Some(false)));
    assert_eq!(fill.ts_us, 1_747_203_188_154_000);

    socket.disconnect();
    assert!(matches!(
        events.recv().await,
        Some(AccountEvent::Reconnected)
    ));
    assert_eq!(socket.connections().len(), 2);
    let subscribed = socket.frames();
    let subscribed = subscribed.iter().filter(|f| f["method"] == "SUBSCRIBE");
    assert_eq!(subscribed.count(), 4, "subscribed again");
}

#[tokio::test]
async fn a_spot_market_buy_is_counted_in_money() {
    let (_server, socket, weex) = stream(MarketType::Spot, "").await;
    let mut events = weex.account_events(16).await.unwrap();
    let mut row = order_push("9", "FILLED", "MARKET");
    (row["size"], row["value"]) = (json!("0"), json!("100.0000000"));
    (row["cumFillSize"], row["cumFillValue"]) = (json!("0.000952"), json!("99.9676160"));
    row["cumFillFee"] = json!("0.00000095");
    push(&socket, "orders", json!([row]));
    let Some(AccountEvent::Order(order)) = events.recv().await else {
        panic!("no order")
    };
    assert_eq!(order.symbol, SPOT);
    assert_eq!(
        (order.quantity, order.quote_quantity),
        (None, Some(d("100")))
    );
    assert_eq!(order.avg_price, Some(d("105008")));
    assert_eq!(
        order.fee.unwrap().asset,
        "BTC",
        "a buy pays in what it buys"
    );
}

#[tokio::test]
async fn a_refused_subscription_is_an_error() {
    for channel in ["orders", "fill"] {
        let (_server, _socket, weex) = stream(MarketType::Swap, channel).await;
        let error = weex.account_events(16).await.err().unwrap();
        assert_eq!(error.kind(), ErrorKind::PermissionDenied, "{error}");
    }
}

/// A server that reads one upgrade request and refuses it with `status`.
fn refusing(status: &'static str) -> (String, mpsc::Receiver<Vec<String>>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let (send, received) = mpsc::channel();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let mut stream = stream.unwrap();
            let lines = BufReader::new(&stream).lines();
            let head: Vec<String> = lines
                .map(Result::unwrap)
                .take_while(|line| !line.is_empty())
                .collect();
            let answer = format!("HTTP/1.1 {status}\r\ncontent-length: 0\r\n\r\n");
            stream.write_all(answer.as_bytes()).unwrap();
            let _ = send.send(head);
        }
    });
    (url, received)
}

#[tokio::test]
async fn the_key_signs_the_upgrade_of_the_private_stream() {
    for (status, kind) in [
        ("401 Unauthorized", ErrorKind::Authentication),
        ("403 Forbidden", ErrorKind::PermissionDenied),
    ] {
        let (url, received) = refusing(status);
        let server = MockHttp::start().await;
        mount(&server, MarketType::Swap);
        let config = ExchangeConfig::new(MarketType::Swap)
            .credentials(credentials())
            .http_host(server.url())
            .ws_host(url);
        let weex = WeexTrader::with_config(config).unwrap();
        let error = weex.account_events(16).await.err().unwrap();
        assert_eq!(error.kind(), kind, "{error}");

        let head = received.recv().unwrap();
        assert!(head[0].starts_with("GET /v3/ws/private "), "{}", head[0]);
        let header = |name: &str| {
            let found = head.iter().find_map(|line| {
                let (key, value) = line.split_once(':')?;
                key.eq_ignore_ascii_case(name).then(|| value.trim())
            });
            found.unwrap_or_else(|| panic!("no header {name}"))
        };
        let keys = credentials();
        assert_eq!(header("ACCESS-KEY"), keys.api_key.expose());
        assert_eq!(
            header("ACCESS-PASSPHRASE"),
            keys.passphrase.as_ref().unwrap().expose()
        );
        let time: i64 = header("ACCESS-TIMESTAMP").parse().unwrap();
        assert!((timestamp_ms() - time).abs() < 60_000);
        let text = format!("{time}/v3/ws/private");
        let expected = hmac_sign_base64(keys.api_secret.expose(), &text);
        assert_eq!(header("ACCESS-SIGN"), expected);
        assert!(!header("User-Agent").is_empty());
    }
}

#[tokio::test]
async fn balances_are_read_for_both_markets() {
    let (server, weex_) = weex(MarketType::Swap).await;
    server.on(
        "GET",
        "/capi/v3/account/balance",
        Answer::json(json!([
            {"asset": "USDT", "balance": "1000.5", "availableBalance": "800", "frozen": "200.5"},
            {"asset": "SUSDT", "balance": "3", "availableBalance": "3", "frozen": "0"},
        ])),
    );
    let balances = weex_.balances().await.unwrap();
    assert_eq!(balances.available, Some(d("800")));
    assert_eq!(balances.assets[0].total, d("1000.5"));
    assert_eq!(balances.assets.len(), 2);

    let (server, spot) = weex(MarketType::Spot).await;
    let row = json!({"asset": "BTC", "free": "0.4", "locked": "0.1"});
    server.on(
        "GET",
        "/api/v3/account",
        Answer::json(json!({"balances": [row]})),
    );
    let balances = spot.balances().await.unwrap();
    let btc = &balances.assets[0];
    assert_eq!((btc.total, btc.available), (d("0.5"), d("0.4")));

    for broken in [json!({}), json!({"balances": [{"asset": "BTC"}]})] {
        server.on("GET", "/api/v3/account", Answer::json(broken));
        let error = spot.balances().await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidResponse);
    }
}

/// The newest of `times` within the asked stretch, as page `page` of the exchange.
fn page_of(request: &Request, times: &[(usize, i64)]) -> Vec<(usize, i64)> {
    let limit = number(request, "limit") as usize;
    let page = request
        .field("page")
        .map_or(0, |page| page.parse().unwrap());
    let span = match request.field("startTime") {
        Some(_) => number(request, "startTime")..=number(request, "endTime"),
        None => 0..=i64::MAX,
    };
    let mut found: Vec<_> = times.iter().filter(|(_, t)| span.contains(t)).collect();
    found.sort_by_key(|(_, time)| -time);
    found
        .into_iter()
        .skip(page * limit)
        .take(limit)
        .copied()
        .collect()
}

/// An entry every hour for 300 hours, and `burst` more within one instant.
fn past(burst: usize, apart_ms: i64) -> Vec<(usize, i64)> {
    let now = timestamp_ms();
    let hourly = (0..300).map(|n| (n, now - (n as i64 + 1) * HOUR_MS));
    let then = now - 100 * HOUR_MS - HOUR_MS / 2;
    let burst = (0..burst).map(|n| (1_000 + n, then + n as i64 * apart_ms));
    hourly.chain(burst).collect()
}

fn ids(times: &[(usize, i64)]) -> Vec<String> {
    let mut times = times.to_vec();
    times.sort_by_key(|(_, time)| *time);
    times.iter().map(|(n, _)| n.to_string()).collect()
}

#[tokio::test]
async fn the_order_history_of_contracts_is_read_over_many_pages() {
    let (server, weex) = weex(MarketType::Swap).await;
    // More orders in one millisecond than a page holds.
    let times = past(150, 0);
    let served = times.clone();
    server.on_fn("GET", "/capi/v3/order/history", move |request| {
        let rows = page_of(request, &served).into_iter().map(|(n, time)| {
            let mut row = contract_order(&n.to_string(), "CANCELED");
            row["time"] = json!(time);
            row
        });
        Answer::json(Value::Array(rows.collect()))
    });
    server.on(
        "GET",
        "/capi/v3/allAlgoOrders",
        Answer::json(json!({"orders": [], "hasMore": false})),
    );
    let since = (timestamp_ms() - 400 * HOUR_MS) * 1_000;
    let found = weex
        .order_history(Some(SWAP), Some(since), 9_999)
        .await
        .unwrap();
    assert!(found.windows(2).all(|w| w[0].created_us <= w[1].created_us));
    let mut got: Vec<_> = found.iter().map(|o| o.order_id.clone()).collect();
    let mut all = ids(&times);
    got.sort();
    all.sort();
    assert_eq!(got, all);

    let first = weex.order_history(None, Some(since), 50).await.unwrap();
    let got: Vec<_> = first.iter().map(|o| o.order_id.clone()).collect();
    assert_eq!(got, ids(&times)[..50]);
}

#[tokio::test]
async fn the_order_history_of_spot_is_read_by_narrowing_the_time() {
    let (server, weex) = weex(MarketType::Spot).await;
    let times = past(300, 10_000);
    let served = times.clone();
    server.on_fn("GET", "/api/v3/allOrders", move |request| {
        let rows = page_of(request, &served).into_iter().map(|(n, time)| {
            let mut row = spot_order(&n.to_string(), "FILLED");
            row["time"] = json!(time);
            row
        });
        Answer::json(Value::Array(rows.collect()))
    });
    let since = (timestamp_ms() - 400 * HOUR_MS) * 1_000;
    let found = weex
        .order_history(Some(SPOT), Some(since), 9_999)
        .await
        .unwrap();
    let got: Vec<_> = found.iter().map(|o| o.order_id.clone()).collect();
    assert_eq!(got, ids(&times));
}

#[tokio::test]
async fn fills_are_read_over_weeks_and_past_a_full_page() {
    for (market, path, symbol) in [
        (MarketType::Swap, "/capi/v3/userTrades", SWAP),
        (MarketType::Spot, "/api/v3/myTrades", SPOT),
    ] {
        let (server, weex) = weex(market).await;
        // Within one second: only halving the time gets them all.
        let times = past(250, 2);
        let served = times.clone();
        server.on_fn("GET", path, move |request| {
            let rows = page_of(request, &served).into_iter().map(|(n, time)| {
                json!({
                    "id": n.to_string(), "orderId": "5", "symbol": "BTCUSDT",
                    "side": "SELL", "price": "47000.5", "qty": "0.001",
                    "commission": "0.02", "maker": false, "time": time,
                })
            });
            Answer::json(Value::Array(rows.collect()))
        });
        let since = (timestamp_ms() - 400 * HOUR_MS) * 1_000;
        let found = weex.fills(Some(symbol), Some(since), 9_999).await.unwrap();
        let got: Vec<_> = found.iter().map(|f| f.fill_id.clone()).collect();
        assert_eq!(got, ids(&times), "{market:?}");
        let fee = found[0].fee.clone().unwrap();
        assert_eq!((fee.amount, fee.asset.as_str()), (d("0.02"), "USDT"));
    }
}
