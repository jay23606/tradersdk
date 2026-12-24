//! The private stream.

mod common;

use common::*;
use serde_json::{json, Value};
use std::time::Duration;
use tradersdk_core::exchange::*;
use tradersdk_core::utils::{hmac_sign_base64, timestamp_ms};
use tradersdk_okx::OkxTrader;
use tradersdk_testkit::{credentials, Logs, MockHttp, MockWs};

/// A server that accepts the sign-in and the subscription, except the request
/// named `refused`.
async fn stream(refused: &'static str) -> (MockHttp, MockWs, OkxTrader) {
    let socket = MockWs::start(move |frame| {
        let op = frame["op"].as_str().unwrap_or_default();
        if op == refused {
            let code = match op {
                "login" => "60009",
                _ => "60018",
            };
            vec![json!({"event": "error", "code": code, "msg": "Refused."})]
        } else if op == "login" {
            vec![json!({"event": "login", "code": "0", "msg": ""})]
        } else {
            vec![json!({"event": "subscribe", "arg": frame["args"][0]})]
        }
    })
    .await;
    let server = MockHttp::start().await;
    mount(&server, MarketType::Swap);
    let config = ExchangeConfig::new(MarketType::Swap)
        .credentials(credentials())
        .http_host(server.url())
        .ws_host(socket.url());
    (server, socket, OkxTrader::with_config(config).unwrap())
}

fn orders(rows: Value) -> Value {
    json!({"arg": {"channel": "orders", "instType": "SWAP"}, "data": rows})
}

fn filled_part() -> Value {
    let mut row = order("7", "partially_filled");
    row["sz"] = json!("10");
    row["accFillSz"] = json!("7");
    row["fillSz"] = json!("2");
    row["fillPx"] = json!("47000.1");
    row["tradeId"] = json!("900");
    row["fillTime"] = json!("1798085001000");
    row["fillFee"] = json!("-0.02");
    row["fillFeeCcy"] = json!("USDT");
    row["execType"] = json!("M");
    row
}

async fn expect_reconnect(events: &mut tradersdk_core::exchange::AccountStream) {
    let event = tokio::time::timeout(Duration::from_secs(45), events.recv()).await;
    let event = event.expect("an event");
    assert!(
        matches!(event, Some(AccountEvent::Reconnected)),
        "{event:?}"
    );
}

#[tokio::test]
async fn orders_and_fills_arrive_as_events() {
    let logs = Logs::capture();
    let (_server, socket, okx) = stream("").await;
    let mut events = okx.account_events(16).await.unwrap();
    assert_eq!(socket.connections(), ["/ws/v5/private"]);
    let frames = socket.frames();
    let keys = credentials();
    let login = &frames[0]["args"][0];
    let time = login["timestamp"].as_str().unwrap();
    assert!((timestamp_ms() / 1_000 - time.parse::<i64>().unwrap()).abs() < 60);
    let secret = keys.api_secret.expose();
    let expected = hmac_sign_base64(secret, &format!("{time}GET/users/self/verify"));
    assert_eq!(login["sign"], expected);
    let id = frames[1]["id"].as_str().unwrap();
    assert!(!id.is_empty() && id.len() <= 32 && id.chars().all(|c| c.is_ascii_alphanumeric()));
    assert_eq!(frames[1]["args"][0]["channel"], "orders");

    // A row that cannot be read is not dropped without a word.
    socket.push(orders(json!([{"instId": "BTC-USDT-SWAP"}, filled_part()])));
    assert!(matches!(
        events.recv().await,
        Some(AccountEvent::Unreadable(_))
    ));
    let Some(AccountEvent::Order(order)) = events.recv().await else {
        panic!("no order")
    };
    assert_eq!(order.symbol, SWAP);
    assert_eq!(
        (order.filled, order.remaining()),
        (d("0.07"), Some(d("0.03")))
    );
    let Some(AccountEvent::Fill(fill)) = events.recv().await else {
        panic!("no fill")
    };
    assert_eq!((fill.quantity, fill.price), (d("0.02"), d("47000.1")));
    assert_eq!(
        (fill.ts_us, fill.is_maker),
        (1_798_085_001_000_000, Some(true))
    );

    socket.disconnect();
    expect_reconnect(&mut events).await;
    assert_eq!(socket.connections().len(), 2);
    assert_eq!(socket.frames().len(), 4, "signed in and subscribed again");

    let logged = logs.text();
    let passphrase = keys.passphrase.as_ref().unwrap().expose();
    for secret in [keys.api_key.expose(), secret, passphrase] {
        assert!(!logged.contains(secret), "{logged}");
    }
}

#[tokio::test]
async fn an_error_or_a_restart_notice_connects_again() {
    let (_server, socket, okx) = stream("").await;
    let mut events = okx.account_events(16).await.unwrap();
    for frame in [
        json!({"event": "error", "code": "60012", "msg": "Invalid request"}),
        json!({"event": "notice", "code": "64008", "msg": "restarting"}),
    ] {
        socket.push(frame);
        expect_reconnect(&mut events).await;
    }
    assert_eq!(socket.connections().len(), 3);
}

/// OKX closes after 30 silent seconds, and so does the client.
#[tokio::test]
async fn a_silent_stream_connects_again() {
    let (_server, socket, okx) = stream("").await;
    let mut events = okx.account_events(16).await.unwrap();
    expect_reconnect(&mut events).await;
    assert_eq!(socket.connections().len(), 2);
}

#[tokio::test]
async fn a_refused_stream_is_an_error() {
    for (request, kind) in [
        ("login", ErrorKind::Authentication),
        ("subscribe", ErrorKind::PermissionDenied),
    ] {
        let (_server, _socket, okx) = stream(request).await;
        let error = okx.account_events(16).await.err().unwrap();
        assert_eq!(error.kind(), kind, "{error}");
    }
}
