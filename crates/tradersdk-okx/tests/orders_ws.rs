//! What is special about orders over the WebSocket of OKX. The test kit checks
//! the rest.

mod common;

use common::*;
use serde_json::{json, Value};
use tradersdk_core::exchange::*;
use tradersdk_okx::OkxTrader;
use tradersdk_testkit::{credentials, Answer, MockHttp, MockWs};

/// A socket that accepts the sign-in and answers each order with `refusal`, a
/// message that names no order, or else accepts it.
async fn open(refusal: Option<&'static str>) -> (MockHttp, MockWs, OkxTrader) {
    let socket = MockWs::start(move |frame| {
        let answer = match (frame["op"].as_str(), refusal) {
            (Some("login"), _) => json!({"event": "login", "code": "0", "msg": ""}),
            (Some("subscribe"), _) => json!({"event": "subscribe", "arg": frame["args"][0]}),
            (_, Some("")) => json!({"event": "error", "code": "60012", "msg": "Invalid request"}),
            (_, Some(code)) => {
                json!({"id": frame["id"], "op": frame["op"], "code": code, "msg": "no", "data": []})
            }
            (_, None) => json!({
                "id": frame["id"], "op": frame["op"], "code": "0", "msg": "",
                "data": [{"ordId": "22", "clOrdId": "", "sCode": "0", "sMsg": "", "ts": "1798106480335"}],
            }),
        };
        vec![answer]
    })
    .await;
    let server = MockHttp::start().await;
    mount(&server, MarketType::Swap);
    let config = ExchangeConfig::new(MarketType::Swap)
        .credentials(credentials())
        .http_host(server.url())
        .ws_host(socket.url());
    let okx = OkxTrader::with_config(config).unwrap();
    okx.connect_orders().await.unwrap();
    assert_eq!(socket.connections(), ["/ws/v5/private"]);
    (server, socket, okx)
}

fn market_order() -> OrderRequest {
    OrderRequest::market(SWAP, OrderSide::Buy, Amount::Base(d("0.05")))
}

/// The operations the socket was asked for, without the sign-in.
fn asked(socket: &MockWs) -> Vec<Value> {
    let frames = socket.frames().into_iter();
    let orders = frames.filter(|frame| !frame["id"].is_null());
    orders.map(|frame| frame["op"].clone()).collect()
}

fn posted(server: &MockHttp) -> Vec<String> {
    let requests = server.requests().into_iter();
    let posts = requests.filter(|request| request.method == "POST");
    posts.map(|request| request.path).collect()
}

#[tokio::test]
async fn what_the_socket_does_not_take_goes_over_http() {
    let (server, socket, okx) = open(None).await;
    server.on("POST", ORDER, done("21"));
    server.on("POST", ALGO_ORDER, done("22"));
    server.on("POST", "/api/v5/trade/cancel-algos", done("22"));
    let amended = ok(json!([{"algoId": "22", "algoClOrdId": "", "sCode": "0"}]));
    server.on("POST", "/api/v5/trade/amend-algos", amended);
    server.on("POST", "/api/v5/trade/cancel-batch-orders", done("23"));
    let resting = ok(json!([order("23", "live")]));
    server.on("GET", "/api/v5/trade/orders-pending", resting);
    server.on("GET", "/api/v5/trade/orders-algo-pending", ok(json!([])));

    let stop =
        OrderRequest::stop_market(SWAP, OrderSide::Sell, Amount::Base(d("0.05")), d("45000"));
    Exchange::place_order(&okx, &stop).await.unwrap();
    let protected = market_order().stop_loss(ExitTrigger::market(d("45000")));
    Exchange::place_order(&okx, &protected).await.unwrap();
    let id = OrderId::Exchange("algo-22".into());
    okx.edit_order(SWAP, &id, Some(d("0.05")), None)
        .await
        .unwrap();
    Exchange::cancel_order(&okx, SWAP, &id).await.unwrap();
    okx.cancel_all_orders(Some(SWAP)).await.unwrap();

    assert_eq!(asked(&socket), Vec::<Value>::new());
    assert_eq!(
        posted(&server),
        [
            ALGO_ORDER,
            ORDER,
            "/api/v5/trade/amend-algos",
            "/api/v5/trade/cancel-algos",
            "/api/v5/trade/cancel-batch-orders",
        ]
    );

    // The connection is open all the while.
    let ack = Exchange::place_order(&okx, &market_order()).await.unwrap();
    assert_eq!(ack.order_id, "22");
    assert_eq!(asked(&socket), [json!("order")]);
}

#[tokio::test]
async fn an_instrument_without_a_number_goes_over_http() {
    let (server, socket, okx) = open(None).await;
    let mut instruments = recorded("instruments_swap");
    for row in instruments["data"].as_array_mut().unwrap() {
        row.as_object_mut().unwrap().remove("instIdCode");
    }
    server.on(
        "GET",
        "/api/v5/public/instruments",
        Answer::json(instruments),
    );
    server.on("POST", ORDER, done("21"));
    let ack = Exchange::place_order(&okx, &market_order()).await.unwrap();
    assert_eq!(ack.order_id, "21");
    assert_eq!(asked(&socket), Vec::<Value>::new());
}

#[tokio::test]
async fn an_order_is_never_sent_again_over_http() {
    // An error that names no order, then one that OKX calls its own fault.
    for refusal in ["", "64007"] {
        let (server, socket, okx) = open(Some(refusal)).await;
        let error = Exchange::place_order(&okx, &market_order())
            .await
            .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::OutcomeUnknown, "{error}");
        assert_eq!(asked(&socket), [json!("order")]);
        assert_eq!(posted(&server), Vec::<String>::new());
    }
}

#[tokio::test]
async fn the_notice_of_an_upgrade_moves_orders_to_a_new_connection() {
    let (server, socket, okx) = open(None).await;
    socket.push(json!({"event": "notice", "code": "64008", "msg": "upgrade"}));
    socket
        .until("a second connection", |socket| {
            socket.connections().len() == 2
        })
        .await;
    okx.connect_orders().await.unwrap();
    Exchange::place_order(&okx, &market_order()).await.unwrap();
    assert_eq!(asked(&socket), [json!("order")]);
    assert_eq!(posted(&server), Vec::<String>::new());
}

const POSITIONS: &str = "/api/v5/account/positions";

/// A message of the positions channel.
fn held(event: &str, page: Option<(u32, bool)>, rows: &[Value]) -> Value {
    let mut message = json!({
        "arg": {"channel": "positions", "uid": "77982378738415879", "instType": "SWAP"},
        "eventType": event,
        "data": rows,
    });
    if let Some((number, last)) = page {
        message["curPage"] = json!(number);
        message["lastPage"] = json!(last);
    }
    message
}

fn whole(rows: &[Value]) -> Value {
    held("snapshot", Some((1, true)), rows)
}

fn changed(row: Value) -> Value {
    held("event_update", None, &[row])
}

/// Close a long after these messages. Returns how often the positions were
/// read, and the margin mode of the order. Over HTTP the position is isolated.
async fn close_after(pushes: &[Value], chosen: Option<MarginMode>) -> (usize, Value) {
    let (server, socket, okx) = open(None).await;
    let rows = ok(json!([position("net", "isolated", "5")]));
    server.on("GET", POSITIONS, rows);
    if let Some(mode) = chosen {
        okx.set_margin_mode(SWAP, mode).await.unwrap();
    }
    for push in pushes {
        socket.push(push.clone());
    }
    // Its answer comes after the messages above.
    Exchange::place_order(&okx, &market_order()).await.unwrap();
    let mode = close(&okx, &socket).await;
    (server.requests_to("GET", POSITIONS).len(), mode)
}

fn closing() -> OrderRequest {
    OrderRequest::market(SWAP, OrderSide::Sell, Amount::Base(d("0.05"))).reduce_only(true)
}

/// Close a long and return the margin mode the order names.
async fn close(okx: &OkxTrader, socket: &MockWs) -> Value {
    Exchange::place_order(okx, &closing()).await.unwrap();
    let orders = socket.frames();
    let last = orders.last().unwrap();
    assert_eq!(last["args"][0]["side"], "sell");
    last["args"][0]["tdMode"].clone()
}

#[tokio::test]
async fn a_closing_order_leaves_at_once_when_the_margin_mode_is_known() {
    let cross = || position("net", "cross", "5");
    let isolated = || position("net", "isolated", "5");
    let mut elsewhere = isolated();
    elsewhere["instId"] = json!("ETH-USDT-SWAP");
    for (case, pushes, chosen, mode) in [
        ("cross by default", vec![whole(&[cross()])], None, "cross"),
        (
            "isolated by choice",
            vec![whole(&[isolated()])],
            Some(MarginMode::Isolated),
            "isolated",
        ),
        (
            "opened after the list",
            vec![whole(&[]), changed(cross())],
            None,
            "cross",
        ),
        (
            "a list of two pages",
            vec![
                held("snapshot", Some((1, false)), &[elsewhere]),
                held("snapshot", Some((2, true)), &[cross()]),
            ],
            None,
            "cross",
        ),
        (
            "the other side is isolated",
            vec![whole(&[cross(), position("net", "isolated", "-5")])],
            None,
            "cross",
        ),
    ] {
        let result = close_after(&pushes, chosen).await;
        assert_eq!(result, (0, json!(mode)), "{case}");
    }
}

#[tokio::test]
async fn a_margin_mode_that_is_not_certain_is_read() {
    let cross = || position("net", "cross", "5");
    let isolated = || position("net", "isolated", "5");
    let limit = json!({
        "event": "channel-conn-count-error", "channel": "positions",
        "connCount": "30", "connId": "a4d3ae55",
    });
    let mut unknown = cross();
    unknown["mgnMode"] = json!("other");
    for (case, pushes) in [
        ("no list", vec![]),
        ("a change without a list", vec![changed(cross())]),
        (
            "half a list",
            vec![held("snapshot", Some((1, false)), &[cross()])],
        ),
        (
            "closed since",
            vec![whole(&[cross()]), changed(position("net", "cross", "0"))],
        ),
        (
            "the other side by now",
            vec![whole(&[cross()]), changed(position("net", "cross", "-5"))],
        ),
        (
            "closed between two pages",
            vec![
                held("snapshot", Some((1, false)), &[cross()]),
                changed(position("net", "cross", "0")),
                held("snapshot", Some((2, true)), &[]),
            ],
        ),
        (
            "not in the newest list",
            vec![whole(&[cross()]), whole(&[])],
        ),
        ("both modes", vec![whole(&[cross(), isolated()])]),
        ("not the mode of the trader", vec![whole(&[isolated()])]),
        ("the subscription ended", vec![whole(&[cross()]), limit]),
        ("unreadable", vec![whole(&[cross()]), changed(unknown)]),
    ] {
        let result = close_after(&pushes, None).await;
        assert_eq!(result, (1, json!("isolated")), "{case}");
    }
}

#[tokio::test]
async fn nothing_is_known_from_an_earlier_connection() {
    let (server, socket, okx) = open(None).await;
    let rows = ok(json!([position("net", "isolated", "5")]));
    server.on("GET", POSITIONS, rows);
    server.on("POST", ORDER, done("21"));
    let reads = || server.requests_to("GET", POSITIONS).len();
    socket.push(whole(&[position("net", "cross", "5")]));
    Exchange::place_order(&okx, &market_order()).await.unwrap();
    assert_eq!(close(&okx, &socket).await, "cross");
    assert_eq!(reads(), 0);

    // An order that finds the connection closed goes over HTTP.
    socket.disconnect();
    while posted(&server).is_empty() {
        // One may be sent to the old connection and be lost with it.
        let _ = Exchange::place_order(&okx, &closing()).await;
    }
    assert_eq!(reads(), 1);
    let order = server.requests_to("POST", ORDER)[0].json();
    assert_eq!(order["tdMode"], "isolated");

    // The new connection has not told the positions.
    while okx.connect_orders().await.is_err() {}
    assert_eq!(close(&okx, &socket).await, "isolated");
    assert_eq!(reads(), 2);
}

#[tokio::test]
async fn a_closing_stop_reads_the_margin_mode() {
    let (server, socket, okx) = open(None).await;
    let rows = ok(json!([position("net", "isolated", "5")]));
    server.on("GET", POSITIONS, rows);
    server.on("POST", ALGO_ORDER, done("22"));
    socket.push(whole(&[position("net", "cross", "5")]));
    Exchange::place_order(&okx, &market_order()).await.unwrap();
    let size = Amount::Base(d("0.05"));
    let stop = OrderRequest::stop_market(SWAP, OrderSide::Sell, size, d("45000")).reduce_only(true);
    Exchange::place_order(&okx, &stop).await.unwrap();
    let sent = server.requests_to("POST", ALGO_ORDER)[0].json();
    assert_eq!(sent["tdMode"], "isolated");
}
