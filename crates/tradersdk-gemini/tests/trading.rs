//! Orders: what is sent for them and what their answers mean.

mod common;

use common::{config, d, gemini, hmac, mount, order, payload, refused, signature, SPOT, SWAP};
use serde_json::{json, Value};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tradersdk_core::exchange::*;
use tradersdk_gemini::GeminiTrader;
use tradersdk_testkit::{credentials, Answer, Logs, MockHttp, MockWs, Say, Signature};

const CREATE: &str = "/v1/order/new";
const CANCEL: &str = "/v1/order/cancel";
const STATUS: &str = "/v1/order/status";
const OPEN: &str = "/v1/orders";

fn buy(symbol: &str) -> OrderRequest {
    OrderRequest::limit(symbol, OrderSide::Buy, Amount::Base(d("0.05")), d("47000"))
}

fn accept(server: &MockHttp) {
    server.on("POST", CREATE, Answer::json(order(7_310_042, "btcusd")));
}

/// The signed parameters of the requests to a path.
fn sent(server: &MockHttp, path: &str) -> Vec<Value> {
    let requests = server.requests_to("POST", path);
    for request in &requests {
        assert_eq!(signature(request, &credentials()), Signature::Valid);
        assert_eq!(request.body, "");
    }
    requests.iter().map(payload).collect()
}

#[tokio::test]
async fn a_limit_order_is_signed_and_sent() {
    let (server, gemini) = gemini(MarketType::Spot).await;
    accept(&server);
    let ack = gemini
        .place_order(&buy(SPOT).client_order_id("entry-1"))
        .await
        .unwrap();
    assert_eq!(ack.order_id, "7310042");
    assert_eq!(ack.status, OrderStatus::New);
    assert_eq!(ack.client_order_id.as_deref(), Some("entry-1"));
    let body = &sent(&server, CREATE)[0];
    assert_eq!(body["request"], CREATE);
    assert_eq!(body["symbol"], "btcusd");
    assert_eq!(body["amount"], "0.05");
    assert_eq!(body["price"], "47000");
    assert_eq!(body["side"], "buy");
    assert_eq!(body["type"], "exchange limit");
    assert_eq!(body["client_order_id"], "entry-1");
    assert_eq!(body.get("options"), None);
}

#[tokio::test]
async fn lifetimes_and_stops_have_their_names() {
    let (server, gemini) = gemini(MarketType::Spot).await;
    accept(&server);
    for (lifetime, option) in [
        (TimeInForce::IOC, "immediate-or-cancel"),
        (TimeInForce::FOK, "fill-or-kill"),
        (TimeInForce::PostOnly, "maker-or-cancel"),
    ] {
        gemini
            .place_order(&buy(SPOT).time_in_force(lifetime))
            .await
            .unwrap();
        let body = sent(&server, CREATE).pop().unwrap();
        assert_eq!(body["options"], json!([option]));
    }
    let stop = OrderRequest::new(
        SPOT,
        OrderSide::Buy,
        OrderType::StopLimit,
        Amount::Base(d("0.05")),
    )
    .price(d("60000"))
    .trigger_price(d("59000"));
    gemini.place_order(&stop).await.unwrap();
    let body = sent(&server, CREATE).pop().unwrap();
    assert_eq!(body["type"], "exchange stop limit");
    assert_eq!(body["stop_price"], "59000");
    assert_eq!(body["price"], "60000");
}

#[tokio::test]
async fn what_gemini_cannot_do_is_an_error_and_is_not_sent() {
    let (server, gemini) = gemini(MarketType::Swap).await;
    accept(&server);
    let reduce = gemini.place_order(&buy(SWAP).reduce_only(true)).await;
    assert!(reduce.is_err());
    let bad_id = gemini
        .place_order(&buy(SWAP).client_order_id("no spaces"))
        .await;
    assert_eq!(bad_id.unwrap_err().kind(), ErrorKind::InvalidOrder);
    // A market order goes over the WebSocket, which is refused here.
    let market = OrderRequest::market(SWAP, OrderSide::Buy, Amount::Base(d("0.05")));
    let error = gemini.place_order(&market).await.unwrap_err();
    assert_ne!(error.kind(), ErrorKind::OutcomeUnknown, "{error}");
    assert!(server.requests_to("POST", CREATE).is_empty());
}

#[tokio::test]
async fn a_refusal_keeps_its_reason() {
    let (server, gemini) = gemini(MarketType::Spot).await;
    for (status, reason, kind) in [
        (406, "InsufficientFunds", ErrorKind::InsufficientFunds),
        (400, "InvalidPrice", ErrorKind::InvalidOrder),
        (400, "InvalidQuantity", ErrorKind::InvalidOrder),
        (400, "InvalidSignature", ErrorKind::Authentication),
        (403, "MissingRole", ErrorKind::PermissionDenied),
        (400, "SomethingNew", ErrorKind::Exchange),
    ] {
        server.on("POST", CREATE, refused(status, reason));
        let error = gemini.place_order(&buy(SPOT)).await.unwrap_err();
        assert_eq!(error.kind(), kind, "{reason}");
        assert_eq!(error.code(), Some(reason));
    }
}

#[tokio::test]
async fn a_lost_order_is_unknown_and_not_sent_again() {
    for answer in [
        Answer::Drop,
        Answer::text(502, "<html>bad gateway</html>"),
        Answer::text(200, "<html></html>"),
        Answer::text(200, ""),
        Answer::json(json!({})),
    ] {
        let (server, gemini) = gemini(MarketType::Spot).await;
        server.on("POST", CREATE, answer.clone());
        let error = gemini
            .place_order(&buy(SPOT).client_order_id("lost-1"))
            .await
            .unwrap_err();
        assert_eq!(
            error.kind(),
            ErrorKind::OutcomeUnknown,
            "{answer:?}: {error}"
        );
        assert_eq!(error.client_order_id(), Some("lost-1"));
        assert_eq!(server.requests_to("POST", CREATE).len(), 1);
    }
}

#[tokio::test]
async fn a_rate_limit_is_reported_and_the_order_not_repeated() {
    let (server, gemini) = gemini(MarketType::Spot).await;
    server.on(
        "POST",
        CREATE,
        refused(429, "RateLimit").with_header("Retry-After", "30"),
    );
    let error = gemini.place_order(&buy(SPOT)).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::RateLimited, "{error}");
    assert_eq!(error.retry_after(), Some(Duration::from_secs(30)));
    assert_eq!(server.requests_to("POST", CREATE).len(), 1);
}

#[tokio::test]
async fn nothing_secret_is_logged() {
    let logs = Logs::capture();
    let (server, gemini) = gemini(MarketType::Spot).await;
    let secrets = [credentials().api_key, credentials().api_secret];
    let secrets = secrets.each_ref().map(|secret| secret.expose().to_owned());
    let mut texts = Vec::new();
    for answer in [
        Answer::text(400, format!("bad request of {}", secrets.join(" and "))),
        refused(406, "InsufficientFunds"),
        Answer::Drop,
    ] {
        server.on("POST", CREATE, answer);
        let error = gemini.place_order(&buy(SPOT)).await.unwrap_err();
        texts.push(format!("{error} {error:?}"));
    }
    texts.push(logs.text());
    for text in texts {
        for secret in &secrets {
            assert!(!text.contains(secret.as_str()), "a secret in: {text}");
        }
    }
}

#[tokio::test]
async fn a_cancel_names_the_order() {
    let (server, gemini) = gemini(MarketType::Spot).await;
    let mut row = order(7_310_042, "btcusd");
    row["is_live"] = json!(false);
    row["is_cancelled"] = json!(true);
    server.on("POST", CANCEL, Answer::json(row));
    let id = OrderId::Exchange("7310042".into());
    gemini.cancel_order(SPOT, &id).await.unwrap();
    assert_eq!(sent(&server, CANCEL)[0]["order_id"], 7_310_042);

    // By a client id: looked up, then cancelled by the number.
    server.on(
        "POST",
        STATUS,
        Answer::json(json!([order(7_310_043, "btcusd")])),
    );
    let id = OrderId::Client("mine-7310043".into());
    gemini.cancel_order(SPOT, &id).await.unwrap();
    assert_eq!(sent(&server, STATUS)[0]["client_order_id"], "mine-7310043");
    assert_eq!(sent(&server, CANCEL)[1]["order_id"], 7_310_043);

    // An order that is over is not cancelled again.
    let mut over = order(7_310_043, "btcusd");
    over["is_live"] = json!(false);
    server.on("POST", STATUS, Answer::json(over));
    let error = gemini.cancel_order(SPOT, &id).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::OrderNotFound);
    assert_eq!(server.requests_to("POST", CANCEL).len(), 2);
}

#[tokio::test]
async fn cancel_all_takes_only_what_was_asked_and_reports_a_failure() {
    let (server, gemini) = gemini(MarketType::Spot).await;
    server.on(
        "POST",
        OPEN,
        Answer::json(json!([
            order(1, "btcusd"),
            order(2, "ethbtc"),
            order(3, "btcgusdperp"),
        ])),
    );
    let cancelled = |request: &tradersdk_testkit::Request| {
        let mut row = order(payload(request)["order_id"].as_u64().unwrap(), "btcusd");
        row["is_live"] = json!(false);
        row["is_cancelled"] = json!(true);
        Answer::json(row)
    };
    server.on_fn("POST", CANCEL, cancelled);
    let ids = |server: &MockHttp| -> Vec<u64> {
        let bodies = sent(server, CANCEL);
        bodies
            .iter()
            .map(|body| body["order_id"].as_u64().unwrap())
            .collect()
    };
    gemini.cancel_all_orders(Some(SPOT)).await.unwrap();
    assert_eq!(ids(&server), [1]);
    // The contract belongs to the other market.
    gemini.cancel_all_orders(None).await.unwrap();
    assert_eq!(ids(&server), [1, 1, 2]);

    server.on_each(
        "POST",
        CANCEL,
        vec![
            refused(403, "MissingRole"),
            Answer::json({
                let mut row = order(2, "ethbtc");
                row["is_cancelled"] = json!(true);
                row
            }),
        ],
    );
    let error = gemini.cancel_all_orders(None).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::PermissionDenied);
    assert_eq!(ids(&server).len(), 5, "the second order is still tried");

    let mut unreadable = order(1, "btcusd");
    unreadable["order_id"] = json!("?");
    let rows = json!([unreadable, order(2, "ethbtc")]);
    server.on("POST", OPEN, Answer::json(rows));
    server.on_fn("POST", CANCEL, cancelled);
    gemini.cancel_all_orders(None).await.unwrap_err();
    assert_eq!(ids(&server).last(), Some(&2));
    assert_eq!(ids(&server).len(), 6);
}

/// A trader whose order socket goes to `socket` and is not open yet.
async fn closed(socket: &MockWs) -> (MockHttp, GeminiTrader) {
    let server = MockHttp::start().await;
    mount(&server, MarketType::Spot);
    let config = config(&server, MarketType::Spot).ws_host(socket.url());
    let gemini = GeminiTrader::with_config(config).unwrap();
    (server, gemini)
}

async fn connected(socket: &MockWs) -> (MockHttp, GeminiTrader) {
    let (server, gemini) = closed(socket).await;
    gemini.connect_orders().await.unwrap();
    (server, gemini)
}

#[tokio::test]
async fn a_ping_goes_over_http() {
    let socket = MockWs::start(|_| Vec::new()).await;
    let (server, gemini) = closed(&socket).await;
    server.on("GET", "/v1/symbols", Answer::json(json!(["btcusd"])));
    assert_eq!(gemini.ping().await.unwrap(), None);
    assert_eq!(server.requests_to("GET", "/v1/symbols").len(), 1);
    assert!(socket.connections().is_empty());
}

#[tokio::test]
async fn a_market_order_waits_for_the_connection() {
    let socket = MockWs::start(|asked| {
        vec![json!({"id": asked["id"], "status": 200,
            "result": {"orderId": 7310042, "status": "NEW"}})]
    })
    .await;
    let (_server, gemini) = closed(&socket).await;
    let market = OrderRequest::market(SPOT, OrderSide::Buy, Amount::Base(d("0.05")));
    let ack = gemini.place_order(&market).await.unwrap();
    assert_eq!(ack.order_id, "7310042");
}

#[tokio::test]
async fn a_refused_cancel_of_a_live_order_stays_the_refusal() {
    let socket = MockWs::start(|asked| {
        let error = json!({"code": -2010, "msg": "Cancel rejected"});
        vec![json!({"id": asked["id"], "status": 400, "error": error})]
    })
    .await;
    let (server, gemini) = connected(&socket).await;
    server.on("POST", STATUS, Answer::json(order(5, "btcusd")));
    let id = OrderId::Exchange("5".into());
    let error = gemini.cancel_order(SPOT, &id).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidOrder);
    assert!(server.requests_to("POST", CANCEL).is_empty());

    let mut over = order(5, "btcusd");
    over["is_live"] = json!(false);
    server.on("POST", STATUS, Answer::json(over));
    let error = gemini.cancel_order(SPOT, &id).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::OrderNotFound);
}

#[tokio::test]
async fn an_order_lost_with_the_socket_is_not_sent_over_http() {
    let socket = MockWs::saying(None, |_| vec![Say::Close]).await;
    let (server, gemini) = connected(&socket).await;
    accept(&server);
    let error = gemini.place_order(&buy(SPOT)).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::OutcomeUnknown, "{error}");
    assert!(server.requests_to("POST", CREATE).is_empty());
}

#[tokio::test]
async fn orders_go_over_the_open_socket() {
    let socket = MockWs::start(|asked| {
        vec![json!({"id": asked["id"], "status": 200,
            "result": {"orderId": 73101234567890123_u64, "status": "NEW"}})]
    })
    .await;
    let (server, gemini) = connected(&socket).await;
    let market = OrderRequest::market(SPOT, OrderSide::Sell, Amount::Base(d("0.05")));
    let ack = gemini.place_order(&market).await.unwrap();
    assert_eq!(ack.order_id, "73101234567890123");
    let asked = &socket.frames()[0];
    assert_eq!(asked["method"], "order.place");
    assert_eq!(asked["params"]["symbol"], "BTCUSD");
    assert_eq!(asked["params"]["side"], "SELL");
    assert_eq!(asked["params"]["type"], "MARKET");
    assert_eq!(asked["params"]["quantity"], "0.05");
    assert!(server.requests_to("POST", CREATE).is_empty());
}

/// Gemini signs a WebSocket in the headers of its handshake.
#[tokio::test]
async fn the_socket_is_signed_in_its_handshake() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let (heard, mut requests) = tokio::sync::mpsc::unbounded_channel();
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let mut head = Vec::new();
            let mut part = [0; 1024];
            while !head.windows(4).any(|end| end == b"\r\n\r\n") {
                match stream.read(&mut part).await {
                    Ok(read) if read > 0 => head.extend_from_slice(&part[..read]),
                    _ => break,
                }
            }
            let _ = heard.send(String::from_utf8_lossy(&head).into_owned());
            let answer = "HTTP/1.1 401 Unauthorized\r\nContent-Length: 0\r\n\r\n";
            let _ = stream.write_all(answer.as_bytes()).await;
        }
    });
    let server = MockHttp::start().await;
    let gemini = GeminiTrader::with_config(config(&server, MarketType::Spot).ws_host(url)).unwrap();
    let error = gemini.connect_orders().await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Authentication, "{error}");
    let head = requests.recv().await.unwrap();
    let header = |name: &str| -> String {
        head.lines()
            .filter_map(|line| line.split_once(':'))
            .find(|(key, _)| key.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.trim().to_owned())
            .unwrap_or_else(|| panic!("no {name}"))
    };
    let nonce: i64 = header("X-GEMINI-NONCE").parse().unwrap();
    assert!((nonce - tradersdk_core::utils::timestamp_secs()).abs() <= 30);
    let encoded = base64::Engine::encode(
        &base64::engine::general_purpose::STANDARD,
        nonce.to_string(),
    );
    assert_eq!(header("X-GEMINI-PAYLOAD"), encoded);
    assert_eq!(header("X-GEMINI-APIKEY"), credentials().api_key.expose());
    let secret = credentials().api_secret;
    assert_eq!(
        header("X-GEMINI-SIGNATURE"),
        hmac(secret.expose(), &encoded)
    );
}
