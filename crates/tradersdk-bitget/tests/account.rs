//! The account: balances, orders and fills of the past, and events.

mod common;

use common::*;
use serde_json::{json, Value};
use tradersdk_bitget::BitgetTrader;
use tradersdk_core::exchange::*;
use tradersdk_core::utils::{hmac_sign_base64, timestamp_ms};
use tradersdk_testkit::{credentials, MockHttp, MockWs, Request, Signature};

const DAY_MS: i64 = 86_400_000;

#[tokio::test]
async fn contract_balances_leave_the_open_profit_out_of_the_total() {
    let (server, bitget) = bitget(MarketType::Swap).await;
    server.on_fn("GET", "/api/v2/mix/account/accounts", |request| {
        ok(match request.field("productType").as_deref() {
            Some("USDT-FUTURES") => json!([{
                "marginCoin": "USDT", "available": "90", "accountEquity": "110",
                "unrealizedPL": "10", "locked": "0",
            }]),
            _ => json!([{
                "marginCoin": "USDC", "available": "50", "accountEquity": "40",
                "unrealizedPL": "",
            }]),
        })
    });
    let balances = bitget.balances().await.unwrap();
    let found: Vec<_> = balances
        .assets
        .iter()
        .map(|asset| (asset.asset.as_str(), asset.total, asset.available))
        .collect();
    assert_eq!(
        found,
        [("USDT", d("100"), d("90")), ("USDC", d("40"), d("40"))]
    );
    for request in server.requests_to("GET", "/api/v2/mix/account/accounts") {
        assert!(matches!(
            signature(&request, &credentials()),
            Signature::Valid
        ));
    }
}

#[tokio::test]
async fn a_spot_total_has_what_is_frozen_and_locked() {
    let (server, bitget) = bitget(MarketType::Spot).await;
    let path = "/api/v2/spot/account/assets";
    server.on(
        "GET",
        path,
        ok(json!([{"coin": "USDT", "available": "100", "frozen": "5", "locked": "1"}])),
    );
    let balances = bitget.balances().await.unwrap();
    assert_eq!(
        (balances.assets[0].total, balances.assets[0].available),
        (d("106"), d("100"))
    );

    server.on("GET", path, refused("40014", "Incorrect permissions"));
    let error = bitget.balances().await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::PermissionDenied);
    assert_eq!(error.code(), Some("40014"));
}

/// A page as Bitget cuts it: the newest first, at most `limit`, older than
/// `idLessThan`, inside the window.
fn page(request: &Request, rows: &[(i64, Value)]) -> Vec<(i64, Value)> {
    let number = |name: &str| request.field(name).and_then(|v| v.parse::<i64>().ok());
    let limit = number("limit").expect("a limit") as usize;
    assert!(limit <= 100, "a page of {limit}");
    let older = number("idLessThan").unwrap_or(i64::MAX);
    let (start, end) = (
        number("startTime").unwrap_or(0),
        number("endTime").unwrap_or(i64::MAX),
    );
    if let (Some(start), Some(end)) = (number("startTime"), number("endTime")) {
        assert!(end - start <= 90 * DAY_MS, "a window of {}", end - start);
    }
    rows.iter()
        .rev()
        .filter(|(id, row)| {
            let time: i64 = row["cTime"].as_str().unwrap().parse().unwrap();
            *id < older && (start..=end).contains(&time)
        })
        .take(limit)
        .cloned()
        .collect()
}

/// 250 rows, five of them in each millisecond.
fn rows(row: impl Fn(i64, i64) -> Value) -> Vec<(i64, Value)> {
    let first = timestamp_ms() - DAY_MS;
    (1..=250)
        .map(|id| (id, row(id, first + (id - 1) / 5)))
        .collect()
}

fn ids<'a>(found: impl Iterator<Item = &'a String>) -> Vec<i64> {
    let mut ids: Vec<i64> = found.map(|id| id.parse().unwrap()).collect();
    ids.sort_unstable();
    ids
}

#[tokio::test]
async fn order_history_is_read_over_several_pages() {
    let (server, bitget) = bitget(MarketType::Swap).await;
    let all = rows(|id, time| {
        let mut row = order(&id.to_string(), "filled");
        row["cTime"] = json!(time.to_string());
        row
    });
    let served = all.clone();
    server.on_fn("GET", "/api/v2/mix/order/orders-history", move |request| {
        let found = page(request, &served);
        let end = found.last().map(|(id, _)| id.to_string());
        let rows: Vec<Value> = found.into_iter().map(|(_, row)| row).collect();
        ok(json!({"entrustedList": rows, "endId": end}))
    });
    // A trigger order that was carried out goes on as a regular one.
    server.on_fn("GET", "/api/v2/mix/order/orders-plan-history", |request| {
        let rows = match (
            request.field("planType").as_deref(),
            request.field("idLessThan"),
        ) {
            (Some("normal_plan"), None) => {
                let mut row = order("9000", "x");
                row["planStatus"] = json!("executed");
                row["state"] = Value::Null;
                row["cTime"] = json!((timestamp_ms() - DAY_MS).to_string());
                json!([row])
            }
            _ => Value::Null,
        };
        ok(json!({"entrustedList": rows, "endId": "9000"}))
    });

    let found = bitget.order_history(Some(SWAP), None, 150).await.unwrap();
    assert_eq!(
        ids(found.iter().map(|order| &order.order_id)),
        (101..=250).collect::<Vec<_>>()
    );
    let since = (timestamp_ms() - 2 * DAY_MS) * 1_000;
    let found = bitget
        .order_history(Some(SWAP), Some(since), 1_000)
        .await
        .unwrap();
    assert_eq!(
        ids(found.iter().map(|order| &order.order_id)),
        (1..=250).collect::<Vec<_>>()
    );
    assert!(found
        .windows(2)
        .all(|two| two[0].created_us <= two[1].created_us));
}

#[tokio::test]
async fn fills_of_spot_are_paged_by_the_last_trade() {
    let (server, bitget) = bitget(MarketType::Spot).await;
    let all = rows(|id, time| {
        json!({
            "orderId": "1", "tradeId": id.to_string(), "symbol": "BTCUSDT", "side": "sell",
            "orderType": "limit", "priceAvg": "47000", "size": "0.001", "amount": "47",
            "tradeScope": "maker", "cTime": time.to_string(),
            "feeDetail": {"feeCoin": "USDT", "totalFee": "-0.047"},
        })
    });
    server.on_fn("GET", "/api/v2/spot/trade/fills", move |request| {
        let found = page(request, &all);
        ok(found
            .into_iter()
            .map(|(_, row)| row)
            .collect::<Vec<_>>()
            .into())
    });
    let found = bitget.fills(Some(SPOT), None, 150).await.unwrap();
    assert_eq!(
        ids(found.iter().map(|fill| &fill.fill_id)),
        (101..=250).collect::<Vec<_>>()
    );
    let last = found.last().unwrap();
    assert_eq!(
        (last.side, last.price, last.quantity, last.is_maker),
        (OrderSide::Sell, d("47000"), d("0.001"), Some(true))
    );
    assert_eq!(last.fee.as_ref().unwrap().amount, d("0.047"));

    // Longer ago than Bitget keeps: what it has is read.
    let since = (timestamp_ms() - 200 * DAY_MS) * 1_000;
    let found = bitget.fills(Some(SPOT), Some(since), 1_000).await.unwrap();
    assert_eq!(
        ids(found.iter().map(|fill| &fill.fill_id)),
        (1..=250).collect::<Vec<_>>()
    );
    let oldest = server
        .requests_to("GET", "/api/v2/spot/trade/fills")
        .iter()
        .filter_map(|request| request.field("startTime")?.parse::<i64>().ok())
        .min()
        .unwrap();
    assert!(oldest > timestamp_ms() - 90 * DAY_MS);
}

/// The private stream. `refused` is the request it says no to, `silent` the one
/// it does not answer.
async fn stream(refused: &'static str, silent: &'static str) -> (MockHttp, MockWs, BitgetTrader) {
    let socket = MockWs::start(move |frame| {
        let op = frame["op"].as_str().unwrap_or_default();
        if op == silent {
            return Vec::new();
        }
        if op == refused {
            return vec![json!({"event": "error", "code": 30005, "msg": "error"})];
        }
        match op {
            "login" => vec![json!({"event": "login", "code": "0", "msg": ""})],
            "subscribe" => frame["args"]
                .as_array()
                .unwrap()
                .iter()
                .map(|arg| json!({"event": "subscribe", "arg": arg}))
                .collect(),
            _ => Vec::new(),
        }
    })
    .await;
    let server = MockHttp::start().await;
    mount(&server, MarketType::Swap);
    let config = ExchangeConfig::new(MarketType::Swap)
        .credentials(credentials())
        .http_host(server.url())
        .ws_host(socket.url());
    (server, socket, BitgetTrader::with_config(config).unwrap())
}

fn push(socket: &MockWs, channel: &str, rows: Value) {
    let arg = json!({"instType": "USDT-FUTURES", "channel": channel, "instId": "default"});
    socket.push(json!({"action": "snapshot", "arg": arg, "data": rows, "ts": 1}));
}

#[tokio::test]
async fn orders_and_fills_arrive_as_events() {
    let (_server, socket, bitget) = stream("", "").await;
    let mut events = bitget.account_events(16).await.unwrap();
    let frames = socket.frames();
    assert_eq!(socket.connections(), ["/v2/ws/private"]);
    let login = &frames[0]["args"][0];
    let keys = credentials();
    let time = login["timestamp"].as_str().unwrap();
    assert!((time.parse::<i64>().unwrap() - timestamp_ms() / 1_000).abs() < 30);
    let expected = hmac_sign_base64(keys.api_secret.expose(), &format!("{time}GET/user/verify"));
    assert_eq!(login["sign"], json!(expected));
    assert_eq!(login["apiKey"], keys.api_key.expose());
    assert_eq!(
        login["passphrase"],
        keys.passphrase.as_ref().unwrap().expose()
    );
    let channels: Vec<String> = frames[1]["args"]
        .as_array()
        .unwrap()
        .iter()
        .map(|arg| {
            let text = |name: &str| arg[name].as_str().unwrap().to_owned();
            format!("{} {}", text("instType"), text("channel"))
        })
        .collect();
    assert_eq!(channels.len(), 6, "{channels:?}");

    push(
        &socket,
        "orders",
        json!([{
            "instId": "BTCUSDT", "orderId": "7", "clientOid": "mine-7", "price": "47000.1",
            "size": "0.05", "posMode": "one_way_mode", "tradeSide": "buy_single",
            "posSide": "net", "orderType": "limit", "force": "gtc", "side": "buy",
            "marginCoin": "USDT", "baseVolume": "0.01", "accBaseVolume": "0.02",
            "priceAvg": "47000", "status": "partially_filled",
            "feeDetail": [{"feeCoin": "USDT", "fee": "-0.188"}], "reduceOnly": "no",
            "cTime": "1798106000000", "uTime": "1798106001000",
        }]),
    );
    let Some(AccountEvent::Order(order)) = events.recv().await else {
        panic!("no order")
    };
    assert_eq!(
        (order.order_id.as_str(), order.symbol.as_str(), order.status),
        ("7", SWAP, OrderStatus::PartiallyFilled)
    );
    assert_eq!(order.client_order_id.as_deref(), Some("mine-7"));
    assert_eq!(order.order_type, Some(OrderType::Limit));
    // The size of the last fill is not the filled size.
    assert_eq!(
        (order.quantity, order.filled, order.price, order.avg_price),
        (
            Some(d("0.05")),
            d("0.02"),
            Some(d("47000.1")),
            Some(d("47000"))
        )
    );
    assert_eq!(order.fee.as_ref().unwrap().amount, d("0.188"));

    // A row in a new shape is not lost without a word.
    let fill = json!({
        "orderId": "7", "clientOid": "mine-7", "tradeId": "f-1", "symbol": "BTCUSDT",
        "side": "sell", "orderType": "limit", "posMode": "hedge_mode", "tradeSide": "close",
        "price": "47000", "baseVolume": "0.02", "tradeScope": "taker",
        "feeDetail": [{"feeCoin": "USDT", "totalFee": "-0.564"}], "cTime": "1798106001000",
    });
    push(&socket, "fill", json!([{"symbol": "BTCUSDT"}, fill]));
    assert!(matches!(
        events.recv().await,
        Some(AccountEvent::Unreadable(_))
    ));
    let Some(AccountEvent::Fill(fill)) = events.recv().await else {
        panic!("no fill")
    };
    // The stream of fills writes the side that traded.
    assert_eq!(
        (fill.fill_id.as_str(), fill.side, fill.ts_us),
        ("f-1", OrderSide::Sell, 1_798_106_001_000_000)
    );

    socket.disconnect();
    assert!(matches!(
        events.recv().await,
        Some(AccountEvent::Reconnected)
    ));
    assert_eq!(socket.connections().len(), 2);
    assert_eq!(socket.frames().len(), 4, "signed in and subscribed again");
}

#[tokio::test]
async fn a_silent_stream_is_opened_again_and_says_so() {
    let (_server, socket, bitget) = stream("", "").await;
    let mut events = bitget.account_events(16).await.unwrap();
    // Nothing comes, not even the answer to a ping.
    tokio::time::pause();
    tokio::time::advance(std::time::Duration::from_secs(76)).await;
    tokio::time::resume();
    let event = tokio::time::timeout(std::time::Duration::from_secs(10), events.recv()).await;
    assert!(matches!(event, Ok(Some(AccountEvent::Reconnected))));
    assert_eq!(socket.connections().len(), 2);
}

#[tokio::test]
async fn a_refused_stream_is_an_error() {
    for (request, kind) in [
        ("login", ErrorKind::Authentication),
        ("subscribe", ErrorKind::PermissionDenied),
    ] {
        let (_server, _socket, bitget) = stream(request, "").await;
        let error = bitget.account_events(16).await.err().unwrap();
        assert_eq!(error.kind(), kind, "{error}");
        assert_eq!(error.code(), Some("30005"));
    }
}

#[tokio::test]
async fn a_sign_in_without_an_answer_times_out() {
    let (_server, _socket, bitget) = stream("", "login").await;
    let error = bitget.account_events(16).await.err().unwrap();
    assert_eq!(error.kind(), ErrorKind::Timeout, "{error}");
}

#[tokio::test]
async fn a_key_without_a_passphrase_cannot_sign_in() {
    let config = ExchangeConfig::new(MarketType::Spot)
        .credentials(tradersdk_core::Credentials::new("key", "secret"))
        .http_host("http://127.0.0.1:1")
        .ws_host("ws://127.0.0.1:1");
    let bitget = BitgetTrader::with_config(config).unwrap();
    let error = bitget.account_events(16).await.err().unwrap();
    assert_eq!(error.kind(), ErrorKind::Authentication);
}
