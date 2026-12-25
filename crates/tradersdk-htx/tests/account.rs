//! The private stream and how failed calls are told.

mod common;

use common::*;
use rust_decimal::Decimal;
use serde_json::{json, Value};
use tradersdk_core::exchange::*;
use tradersdk_core::utils::hmac_sign_base64;
use tradersdk_core::ErrorKind;
use tradersdk_htx::HtxTrader;
use tradersdk_testkit::{credentials, Answer, MockHttp, MockWs};

/// Accept the sign-in and every subscription, as HTX words it.
fn accept(frame: &Value) -> Vec<Value> {
    if frame["ch"] == "auth" {
        vec![json!({"action": "req", "ch": "auth", "code": 200, "data": {}})]
    } else if frame["action"] == "sub" {
        vec![json!({"action": "sub", "ch": frame["ch"], "code": 200, "data": {}})]
    } else if frame["op"] == "auth" {
        vec![json!({"op": "auth", "type": "api", "err-code": 0, "data": {}})]
    } else if frame["op"] == "sub" {
        vec![json!({"op": "sub", "cid": frame["cid"], "topic": frame["topic"], "err-code": 0})]
    } else {
        Vec::new()
    }
}

async fn streaming(
    market: MarketType,
    reply: impl Fn(&Value) -> Vec<Value> + Send + Sync + 'static,
) -> (MockHttp, MockWs, ExchangeResult<AccountStream>) {
    let server = MockHttp::start().await;
    mount(&server, market);
    let ws = MockWs::start(reply).await;
    let config = ExchangeConfig::new(market)
        .credentials(credentials())
        .http_host(server.url())
        .ws_host(ws.url());
    let htx = HtxTrader::with_config(config).unwrap();
    let stream = htx.account_events(64).await;
    (server, ws, stream)
}

async fn next(stream: &mut AccountStream) -> AccountEvent {
    tokio::time::timeout(MockWs::PATIENCE, stream.recv())
        .await
        .expect("an event")
        .expect("an open stream")
}

async fn order(stream: &mut AccountStream) -> Order {
    match next(stream).await {
        AccountEvent::Order(order) => order,
        other => panic!("not an order: {other:?}"),
    }
}

async fn fill(stream: &mut AccountStream) -> Fill {
    match next(stream).await {
        AccountEvent::Fill(fill) => fill,
        other => panic!("not a fill: {other:?}"),
    }
}

/// The signature is over the address the socket was opened at, with the path
/// of the real host.
fn signed(path: &str, host: &str, names: &[(&str, &Value)]) -> String {
    let sorted = names
        .iter()
        .map(|(name, value)| {
            let value = value.as_str().unwrap().replace(':', "%3A");
            format!("{name}={value}")
        })
        .collect::<Vec<_>>()
        .join("&");
    let text = format!("GET\n{host}\n{path}\n{sorted}");
    hmac_sign_base64(credentials().api_secret.expose(), &text)
}

#[tokio::test]
async fn spot_signs_in_and_subscribes_before_the_stream_is_given() {
    let (_server, ws, stream) = streaming(MarketType::Spot, accept).await;
    stream.unwrap();
    let frames = ws.frames();
    let auth = &frames[0]["params"];
    assert_eq!(auth["authType"], "api");
    assert_eq!(auth["signatureVersion"], "2.1");
    let host = ws.url().trim_start_matches("ws://").to_string();
    let expected = signed(
        "/ws/v2",
        &host,
        &[
            ("accessKey", &auth["accessKey"]),
            ("signatureMethod", &auth["signatureMethod"]),
            ("signatureVersion", &auth["signatureVersion"]),
            ("timestamp", &auth["timestamp"]),
        ],
    );
    assert_eq!(auth["signature"], expected.as_str());
    assert_eq!(frames[1]["ch"], "orders#*");
    assert_eq!(frames[2]["ch"], "trade.clearing#*#0");
    assert_eq!(ws.connections(), ["/ws/v2"]);
}

#[tokio::test]
async fn contracts_sign_in_on_both_sockets() {
    let (_server, ws, stream) = streaming(MarketType::Swap, accept).await;
    stream.unwrap();
    let frames = ws.frames();
    let auth = frames.iter().find(|frame| frame["op"] == "auth").unwrap();
    let host = ws.url().trim_start_matches("ws://").to_string();
    let expected = signed(
        "/ws/v5/notification",
        &host,
        &[
            ("AccessKeyId", &auth["AccessKeyId"]),
            ("SignatureMethod", &auth["SignatureMethod"]),
            ("SignatureVersion", &auth["SignatureVersion"]),
            ("Timestamp", &auth["Timestamp"]),
        ],
    );
    assert_eq!(auth["Signature"], expected.as_str());
    assert_eq!(
        ws.connections(),
        ["/ws/v5/notification", "/swap-notification"]
    );
    let topics: Vec<&str> = frames
        .iter()
        .filter(|frame| frame["op"] == "sub")
        .map(|frame| frame["topic"].as_str().unwrap())
        .collect();
    assert_eq!(topics, ["orders", "trade", "orders.*"]);
}

#[tokio::test]
async fn an_account_without_coin_contracts_still_hears_the_others() {
    let (_server, ws, stream) = streaming(MarketType::Swap, |frame| {
        if frame["topic"] == "orders.*" {
            vec![json!({"op": "sub", "err-code": 1220, "err-msg": "not opened"})]
        } else {
            accept(frame)
        }
    })
    .await;
    let mut stream = stream.unwrap();
    let mut row = linear_order("9", "filled");
    row["trade_volume"] = json!("50");
    ws.push_to(
        "/ws/v5",
        json!({"op": "notify", "topic": "orders", "data": row}),
    );
    assert_eq!(order(&mut stream).await.status, OrderStatus::Filled);
}

#[tokio::test]
async fn a_refused_key_is_an_error_of_the_call() {
    let (_server, _ws, stream) = streaming(MarketType::Swap, |_| {
        vec![json!({"op": "auth", "err-code": 2002, "err-msg": "Authentication failed"})]
    })
    .await;
    let error = stream.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Authentication);
    let text = format!("{error} {error:?}");
    assert!(!text.contains(credentials().api_secret.expose()), "{text}");
}

/// USDT margined contracts tell orders and executions on two topics, sizes in
/// contracts of 0.001 BTC.
#[tokio::test]
async fn a_linear_fill_is_one_order_and_one_execution() {
    let (_server, ws, stream) = streaming(MarketType::Swap, accept).await;
    let mut stream = stream.unwrap();
    let mut row = linear_order("9", "filled");
    row["trade_volume"] = json!("50");
    row["trade_avg_price"] = json!("46999.9");
    row["fee"] = json!("-0.94");
    ws.push_to(
        "/ws/v5",
        json!({"op": "notify", "topic": "orders", "data": row}),
    );
    ws.push_to(
        "/ws/v5",
        json!({"op": "notify", "topic": "trade", "data": [{
            "contract_code": "BTC-USDT", "order_id": "9", "trade_id": "31",
            "direction": "buy", "role": "taker", "trade_price": "46999.9",
            "trade_volume": "50", "created_time": "1798126002000",
        }]}),
    );
    let order = order(&mut stream).await;
    assert_eq!(order.symbol, SWAP);
    assert_eq!(order.status, OrderStatus::Filled);
    assert_eq!((order.quantity, order.filled), (Some(d("0.05")), d("0.05")));
    assert_eq!(order.avg_price, Some(d("46999.9")));
    assert_eq!(order.client_order_id.as_deref(), Some("7310043"));
    assert_eq!(
        order.fee,
        Some(Fee {
            amount: d("0.94"),
            asset: "USDT".into()
        })
    );
    let fill = fill(&mut stream).await;
    assert_eq!((fill.order_id.as_str(), fill.fill_id.as_str()), ("9", "31"));
    assert_eq!((fill.quantity, fill.price), (d("0.05"), d("46999.9")));
    assert_eq!((fill.side, fill.is_maker), (OrderSide::Buy, Some(false)));
    // The push has no fee.
    assert_eq!(fill.fee, None);
    assert_eq!(fill.ts_us, 1_798_126_002_000_000);
}

/// Coin margined contracts put the executions inside the order.
#[tokio::test]
async fn a_coin_margined_push_is_its_executions_then_the_order() {
    let (_server, ws, stream) = streaming(MarketType::Swap, accept).await;
    let mut stream = stream.unwrap();
    ws.push_to(
        "/swap-notification",
        json!({
            "op": "notify", "topic": "orders.btc", "contract_code": "BTC-USD",
            "order_id": 9, "order_id_str": "9", "client_order_id": 12, "direction": "sell",
            "offset": "close", "order_price_type": "limit", "price": 47000, "volume": 3,
            "trade_volume": 3, "trade_avg_price": 47000, "status": 6, "fee": -0.0001,
            "fee_asset": "BTC", "created_at": 1_798_126_000_000_i64,
            "trade": [{
                "trade_id": 31, "trade_volume": 3, "trade_price": 47000,
                "trade_fee": -0.0001, "role": "maker",
                "created_at": 1_798_126_002_000_i64,
            }],
        }),
    );
    let fill = fill(&mut stream).await;
    assert_eq!(fill.symbol, INVERSE);
    // Three contracts of 100 USD.
    assert_eq!(fill.quantity, d("300"));
    assert_eq!(
        fill.fee,
        Some(Fee {
            amount: d("0.0001"),
            asset: "BTC".into()
        })
    );
    assert_eq!(fill.client_order_id.as_deref(), Some("12"));
    let order = order(&mut stream).await;
    assert_eq!(order.status, OrderStatus::Filled);
    assert_eq!((order.side, order.reduce_only), (OrderSide::Sell, true));
    assert_eq!(order.filled, d("300"));
}

fn spot_push(data: Value) -> Value {
    json!({"action": "push", "ch": "orders#btcusdt", "data": data})
}

/// HTX counts a market buy in money, so the coins are added up from the trades.
/// A limit order has its total in `execAmt`.
#[tokio::test]
async fn spot_orders_count_what_is_done_in_coins() {
    let (_server, ws, stream) = streaming(MarketType::Spot, accept).await;
    let mut stream = stream.unwrap();
    for (status, spent, coins) in [
        ("partial-filled", "14.1", "0.0003"),
        ("filled", "23.5", "0.0002"),
    ] {
        ws.push(spot_push(json!({
            "eventType": "trade", "symbol": "btcusdt", "orderId": 9, "type": "buy-market",
            "orderStatus": status, "orderValue": "23.5", "execAmt": spent,
            "tradeVolume": coins, "tradeTime": 1_798_126_002_000_i64,
        })));
    }
    assert_eq!(order(&mut stream).await.filled, d("0.0003"));
    let done = order(&mut stream).await;
    assert_eq!(
        (done.filled, done.status),
        (d("0.0005"), OrderStatus::Filled)
    );
    assert_eq!(done.quantity, None);
    assert_eq!(done.quote_quantity, Some(d("23.5")));
    assert_eq!(done.avg_price, Some(d("47000")));

    ws.push(spot_push(json!({
        "eventType": "trade", "symbol": "btcusdt", "orderId": 10, "type": "sell-limit",
        "orderStatus": "partial-filled", "orderSize": "0.05", "orderPrice": "47000",
        "execAmt": "0.03", "tradeVolume": "0.01", "tradeTime": 1_798_126_003_000_i64,
    })));
    let limit = order(&mut stream).await;
    assert_eq!((limit.quantity, limit.filled), (Some(d("0.05")), d("0.03")));
}

#[tokio::test]
async fn a_spot_execution_names_its_fee() {
    let (_server, ws, stream) = streaming(MarketType::Spot, accept).await;
    let mut stream = stream.unwrap();
    ws.push(
        json!({"action": "push", "ch": "trade.clearing#btcusdt#0", "data": {
            "eventType": "trade", "symbol": "btcusdt", "orderId": 9, "tradeId": 31,
            "orderSide": "buy", "tradePrice": "47000", "tradeVolume": "0.0005",
            "transactFee": "0.000001", "feeCurrency": "btc", "aggressor": true,
            "tradeTime": 1_798_126_002_000_i64,
        }}),
    );
    let fill = fill(&mut stream).await;
    assert_eq!((fill.symbol.as_str(), fill.quantity), (SPOT, d("0.0005")));
    assert_eq!(fill.is_maker, Some(false));
    let fee = Fee {
        amount: Decimal::new(1, 6),
        asset: "BTC".into(),
    };
    assert_eq!(fill.fee, Some(fee));
}

#[tokio::test]
async fn pings_are_answered_with_the_time_as_it_came() {
    let (_server, ws, stream) = streaming(MarketType::Spot, accept).await;
    let _stream = stream.unwrap();
    ws.push(json!({"action": "ping", "data": {"ts": 1_798_126_002_000_i64}}));
    let pong = json!({"action": "pong", "data": {"ts": 1_798_126_002_000_i64}});
    ws.until("a pong", |ws| ws.frames().contains(&pong)).await;

    let (_server, ws, stream) = streaming(MarketType::Swap, accept).await;
    let _stream = stream.unwrap();
    ws.push_to("/ws/v5", json!({"op": "ping", "ts": "1798126002000"}));
    let pong = json!({"op": "pong", "ts": "1798126002000"});
    ws.until("a pong", |ws| ws.frames().contains(&pong)).await;
}

#[tokio::test]
async fn a_lost_socket_comes_back_and_says_so_and_a_bad_row_does_not_stop_it() {
    let (_server, ws, stream) = streaming(MarketType::Spot, accept).await;
    let mut stream = stream.unwrap();
    ws.disconnect();
    assert!(matches!(next(&mut stream).await, AccountEvent::Reconnected));
    ws.push(spot_push(json!({"symbol": "btcusdt"})));
    assert!(matches!(
        next(&mut stream).await,
        AccountEvent::Unreadable(_)
    ));
    ws.push(spot_push(json!({
        "symbol": "btcusdt", "orderId": 10, "type": "sell-limit", "orderStatus": "submitted",
    })));
    assert_eq!(order(&mut stream).await.status, OrderStatus::New);
}

#[tokio::test]
async fn refusals_of_the_three_apis_keep_their_code_and_kind() {
    for (market, path, answer, code) in [
        (
            MarketType::Spot,
            "/v1/account/accounts/7000002/balance",
            spot_refused("api-signature-not-valid", "Signature not valid"),
            "api-signature-not-valid",
        ),
        (
            MarketType::Swap,
            "/v5/account/balance",
            v5_refused(1003, "Verification failure"),
            "1003",
        ),
        (
            MarketType::Swap,
            "/v5/account/balance",
            v5_refused(401, "Incorrect Access key [Access key错误]"),
            "401",
        ),
    ] {
        let (server, htx) = htx(market).await;
        server.on("GET", path, answer);
        let error = htx.balances().await.unwrap_err();
        assert_eq!(error.code(), Some(code));
        assert_eq!(error.kind(), ErrorKind::Authentication);
    }
}

#[tokio::test]
async fn too_many_requests_are_a_rate_limit() {
    let (server, htx) = htx(MarketType::Spot).await;
    server.on(
        "GET",
        "/market/depth",
        Answer::text(429, "Too Many Requests").with_header("retry-after", "1"),
    );
    let error = htx.order_book(SPOT, 5).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::RateLimited);
    assert!(error.retry_after().is_some());
}

/// The key and the signature are in the address of a signed request, and an
/// error of the connection must not repeat them.
#[tokio::test]
async fn an_unreachable_server_is_told_without_the_signed_address() {
    let config = ExchangeConfig::new(MarketType::Spot)
        .credentials(credentials())
        .http_host("http://127.0.0.1:1");
    let htx = HtxTrader::with_config(config).unwrap();
    let error = htx.balances().await.unwrap_err();
    let text = format!("{error} {error:?}");
    assert!(!text.contains("Signature="), "{text}");
    assert!(!text.contains(credentials().api_key.expose()), "{text}");
}
