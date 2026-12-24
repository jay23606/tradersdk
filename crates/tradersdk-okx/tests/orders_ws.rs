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
