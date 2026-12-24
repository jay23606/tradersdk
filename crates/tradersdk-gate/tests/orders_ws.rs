//! What is special about the order WebSocket of Gate. The checks every adapter
//! has to pass are in `adapter.rs`.

mod common;

use common::socket::{acknowledged, answer, read};
use common::{contract_order, d, mount, on, spot_order, INVERSE, SPOT, SWAP};
use serde_json::{json, Value};
use tradersdk_core::exchange::*;
use tradersdk_gate::GateTrader;
use tradersdk_testkit::{credentials, Answer, Heard, MockHttp, MockWs};

/// A Gate with both ways open. `orders` answers what is asked about orders over
/// the WebSocket.
async fn gate(
    market: MarketType,
    orders: impl Fn(&Value) -> Vec<Value> + Send + Sync + 'static,
) -> (MockHttp, MockWs, GateTrader) {
    let http = MockHttp::start().await;
    mount(&http, market);
    let ws = MockWs::start(move |frame| match read(frame, &credentials()) {
        Ok(Heard::SignIn { accepted, .. }) => vec![accepted],
        Ok(Heard::Order(_)) => orders(frame),
        Ok(Heard::Other(answer)) => answer.into_iter().collect(),
        Err(why) => panic!("refused: {why}: {frame}"),
    })
    .await;
    let config = ExchangeConfig::new(market)
        .credentials(credentials())
        .http_host(http.url())
        .ws_host(ws.url());
    let gate = GateTrader::with_config(config).unwrap();
    (http, ws, gate)
}

fn writes(http: &MockHttp) -> Vec<String> {
    let requests = http.requests();
    let writes = requests.iter().filter(|request| request.method != "GET");
    writes
        .map(|request| format!("{} {}", request.method, request.path))
        .collect()
}

fn buy(symbol: &str) -> OrderRequest {
    OrderRequest::limit(
        symbol,
        OrderSide::Buy,
        Amount::Base(d("0.01")),
        d("47000.1"),
    )
}

/// The orders asked about over the WebSocket: channel and request.
fn asked(ws: &MockWs) -> Vec<(String, Value)> {
    ws.frames()
        .iter()
        .filter(|frame| frame["payload"]["req_param"].is_object())
        .map(|frame| {
            let channel = frame["channel"].as_str().unwrap().to_owned();
            (channel, frame["payload"]["req_param"].clone())
        })
        .collect()
}

#[tokio::test]
async fn an_acknowledged_order_is_not_a_placed_one() {
    let (http, ws, gate) = gate(MarketType::Spot, |frame| vec![acknowledged(frame)]).await;
    gate.connect_orders().await.unwrap();
    let order = buy(SPOT);
    let (placed, ()) = tokio::join!(gate.place_order(&order), async {
        ws.until("the order", |ws| !asked(ws).is_empty()).await;
        // Time for the acknowledgement to be read.
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        ws.disconnect();
    });
    let error = placed.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::OutcomeUnknown, "{error}");
    assert_eq!(asked(&ws).len(), 1);
    assert_eq!(writes(&http), Vec::<String>::new());
}

#[tokio::test]
async fn an_order_is_cancelled_by_your_id_with_one_request() {
    let (http, ws, gate) = gate(MarketType::Spot, |frame| {
        let none = json!({"label": "ORDER_NOT_FOUND", "message": "no"});
        answer(frame, 404, &none)
    })
    .await;
    gate.connect_orders().await.unwrap();
    let id = OrderId::Client("mine".into());
    let error = gate.cancel_order(SPOT, &id).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::OrderNotFound, "{error}");
    let request = json!({"order_id": "t-mine", "currency_pair": "BTC_USDT"});
    assert_eq!(asked(&ws), [("spot.order_cancel".to_owned(), request)]);
    // What Gate answered is not asked again over HTTP.
    assert_eq!(writes(&http), Vec::<String>::new());
}

#[tokio::test]
async fn the_contracts_of_each_coin_have_their_own_connection() {
    let (http, ws, gate) = gate(MarketType::Swap, |frame| {
        let size = frame["payload"]["req_param"]["size"].as_i64().unwrap();
        answer(frame, 201, &contract_order(7_310_042, "open", size, size))
    })
    .await;
    on(
        &http,
        "POST",
        "/futures/btc/orders",
        Answer::json(contract_order(7_310_043, "open", 100, 100)),
    );
    gate.connect_orders().await.unwrap();
    assert_eq!(ws.connections(), ["/v4/ws/usdt"]);

    assert_eq!(
        gate.place_order(&buy(SWAP)).await.unwrap().order_id,
        "7310042"
    );
    let dollars = OrderRequest::limit(INVERSE, OrderSide::Buy, Amount::Base(d("100")), d("47000"));
    // The first order of a coin opens its connection and does not wait for it.
    let first = gate.place_order(&dollars).await.unwrap();
    assert_eq!(first.order_id, "7310043");
    ws.until("the connection", |ws| ws.connections().len() == 2)
        .await;
    assert_eq!(ws.connections()[1], "/v4/ws/btc");
    assert_eq!(writes(&http), ["POST /api/v4/futures/btc/orders"]);
}

#[tokio::test]
async fn what_the_socket_does_not_take_stays_on_http() {
    let (http, ws, gate) = gate(MarketType::Spot, |_| Vec::new()).await;
    let row = spot_order("7310042", "cancelled", "1", "1", "0");
    on(&http, "DELETE", "/spot/orders", Answer::json(json!([row])));
    gate.connect_orders().await.unwrap();
    gate.cancel_all_orders(Some(SPOT)).await.unwrap();
    assert_eq!(asked(&ws), []);
    assert_eq!(writes(&http), ["DELETE /api/v4/spot/orders"]);
}
