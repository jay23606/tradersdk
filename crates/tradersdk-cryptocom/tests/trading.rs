//! Orders, changes and cancellations: what leaves the adapter.

mod common;

use common::{cryptocom, d, list, ok, order, private, refused, sent, SPOT, SWAP};
use serde_json::{json, Value};
use tradersdk_core::exchange::*;
use tradersdk_testkit::{credentials, MockWs, Say};

const CREATE: &str = "private/create-order";
const ADVANCED_CREATE: &str = "private/advanced/create-order";
const DETAIL: &str = "private/get-order-detail";
const ADVANCED_DETAIL: &str = "private/advanced/get-order-detail";
const AMEND: &str = "private/amend-order";
const ADVANCED_AMEND: &str = "private/advanced/amend-order";
const CANCEL: &str = "private/cancel-order";
const ADVANCED_CANCEL: &str = "private/advanced/cancel-order";
const CANCEL_ALL: &str = "private/cancel-all-orders";
const ADVANCED_CANCEL_ALL: &str = "private/advanced/cancel-all-orders";

fn created(id: &str) -> Value {
    json!({ "order_id": id, "client_oid": "c-1" })
}

fn base(size: &str) -> Amount {
    Amount::Base(d(size))
}

fn exchange_id(id: &str) -> OrderId {
    OrderId::Exchange(id.into())
}

#[tokio::test]
async fn a_stop_is_an_advanced_order_with_its_reference_price() {
    let (server, cryptocom) = cryptocom(MarketType::Swap).await;
    private(&server, ADVANCED_CREATE, ok(created("t-1")));
    let order = OrderRequest::stop_market(SWAP, OrderSide::Sell, base("0.0502"), d("47000.04"))
        .trigger_by(TriggerBy::Mark)
        .reduce_only(true);
    cryptocom.place_order(&order).await.unwrap();
    let params = sent(&server, ADVANCED_CREATE).remove(0);
    assert_eq!(params["type"], "STOP_LOSS");
    assert_eq!(params["ref_price"], "47000");
    assert_eq!(params["ref_price_type"], "MARK_PRICE");
    assert_eq!(params["quantity"], "0.0502");
    assert_eq!(params["exec_inst"], json!(["REDUCE_ONLY"]));
    assert_eq!(params.get("price"), None);
    assert_eq!(params.get("time_in_force"), None);
    assert_eq!(sent(&server, CREATE).len(), 0);
}

#[tokio::test]
async fn a_market_order_says_nothing_about_its_lifetime_unless_all_or_nothing() {
    let (server, cryptocom) = cryptocom(MarketType::Swap).await;
    private(&server, CREATE, ok(created("o-1")));
    let order = OrderRequest::market(SWAP, OrderSide::Buy, base("0.01"));
    cryptocom.place_order(&order).await.unwrap();
    let order = order.time_in_force(TimeInForce::FOK);
    cryptocom.place_order(&order).await.unwrap();
    let requests = sent(&server, CREATE);
    assert_eq!(requests[0].get("time_in_force"), None);
    assert_eq!(requests[1]["time_in_force"], "FILL_OR_KILL");
}

#[tokio::test]
async fn post_only_is_a_flag_and_never_goes_with_a_trigger() {
    let (server, cryptocom) = cryptocom(MarketType::Swap).await;
    private(&server, CREATE, ok(created("o-1")));
    let order = OrderRequest::limit(SWAP, OrderSide::Buy, base("0.01"), d("47000"))
        .time_in_force(TimeInForce::PostOnly);
    cryptocom.place_order(&order).await.unwrap();
    let params = sent(&server, CREATE).remove(0);
    assert_eq!(params["time_in_force"], "GOOD_TILL_CANCEL");
    assert_eq!(params["exec_inst"], json!(["POST_ONLY"]));

    let order = OrderRequest::limit(SWAP, OrderSide::Buy, base("0.01"), d("47900"))
        .trigger_price(d("48000"));
    let order = OrderRequest {
        order_type: OrderType::StopLimit,
        ..order
    };
    let order = order.time_in_force(TimeInForce::PostOnly);
    let error = cryptocom.place_order(&order).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidOrder);
    assert_eq!(sent(&server, ADVANCED_CREATE).len(), 0);
}

/// A change needs both values: the one that stays is read from the order.
#[tokio::test]
async fn a_change_sends_the_new_value_and_the_old_one() {
    let (server, cryptocom) = cryptocom(MarketType::Swap).await;
    private(&server, DETAIL, ok(order("o-1", "ACTIVE")));
    private(&server, AMEND, ok(created("o-2")));
    let id = OrderId::Client("mine-o-1".into());
    let edited = cryptocom
        .edit_order(SWAP, &id, None, Some(d("46999.96")))
        .await
        .unwrap();
    assert_eq!(edited.order_id, "o-2");
    let request = sent(&server, AMEND).remove(0);
    assert_eq!(request["orig_client_oid"], "mine-o-1");
    assert_eq!(request["new_price"], "47000");
    assert_eq!(request["new_quantity"], "0.05");
}

#[tokio::test]
async fn a_change_of_a_trigger_order_keeps_a_market_order_a_market_order() {
    let (server, cryptocom) = cryptocom(MarketType::Swap).await;
    private(&server, DETAIL, refused(40_401, "NOT_FOUND"));
    let mut row = order("t-1", "PENDING");
    row["order_type"] = json!("STOP_LOSS");
    row["limit_price"] = json!("0");
    row["ref_price"] = json!("46000");
    private(&server, ADVANCED_DETAIL, ok(row));
    private(&server, ADVANCED_AMEND, ok(created("t-1")));
    let id = exchange_id("t-1");

    let error = cryptocom
        .edit_order(SWAP, &id, None, Some(d("46000")))
        .await
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidOrder);
    assert_eq!(sent(&server, ADVANCED_AMEND).len(), 0);

    cryptocom
        .edit_order(SWAP, &id, Some(d("0.02")), None)
        .await
        .unwrap();
    let request = sent(&server, ADVANCED_AMEND).remove(0);
    assert_eq!(request["order_id"], "t-1");
    assert_eq!(request["new_price"], "0");
    assert_eq!(request["new_quantity"], "0.02");
    assert_eq!(sent(&server, AMEND).len(), 0);
}

#[tokio::test]
async fn an_order_with_a_trigger_is_cancelled_with_its_own_call() {
    let (server, cryptocom) = cryptocom(MarketType::Swap).await;
    private(&server, ADVANCED_CREATE, ok(created("t-1")));
    private(&server, ADVANCED_CANCEL, ok(created("t-1")));
    let order = OrderRequest::stop_market(SWAP, OrderSide::Sell, base("0.01"), d("46000"));
    let ack = cryptocom.place_order(&order).await.unwrap();
    for id in [
        exchange_id("t-1"),
        OrderId::Client(ack.client_order_id.unwrap()),
    ] {
        cryptocom.cancel_order(SWAP, &id).await.unwrap();
    }
    assert_eq!(sent(&server, ADVANCED_CANCEL).len(), 2);
    assert_eq!(sent(&server, CANCEL).len(), 0);
}

/// An order with a trigger that was made elsewhere is unknown to the ordinary
/// cancel.
#[tokio::test]
async fn an_order_the_cancel_does_not_know_is_looked_for_among_triggers() {
    let (server, cryptocom) = cryptocom(MarketType::Swap).await;
    private(
        &server,
        CANCEL,
        refused(316, "NO_ACTIVE_ORDER").with_status(500),
    );
    let mut row = order("t-9", "PENDING");
    row["order_type"] = json!("STOP_LOSS");
    private(&server, ADVANCED_DETAIL, ok(row));
    private(&server, ADVANCED_CANCEL, ok(created("t-9")));
    cryptocom
        .cancel_order(SWAP, &exchange_id("t-9"))
        .await
        .unwrap();
    assert_eq!(sent(&server, ADVANCED_CANCEL), [json!({"order_id": "t-9"})]);

    // A finished one has nothing to cancel.
    private(&server, ADVANCED_DETAIL, ok(order("t-8", "CANCELED")));
    let error = cryptocom
        .cancel_order(SWAP, &exchange_id("t-8"))
        .await
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::OrderNotFound);
    assert_eq!(sent(&server, ADVANCED_CANCEL).len(), 1);
}

#[tokio::test]
async fn cancel_all_names_the_instrument_and_takes_both_kinds() {
    let (server, cryptocom) = cryptocom(MarketType::Swap).await;
    private(&server, CANCEL_ALL, ok(Value::Null));
    private(&server, ADVANCED_CANCEL_ALL, ok(Value::Null));
    cryptocom.cancel_all_orders(Some(SWAP)).await.unwrap();
    assert_eq!(
        sent(&server, CANCEL_ALL),
        [json!({"instrument_name": "BTCUSD-PERP", "type": "ALL"})]
    );
    assert_eq!(
        sent(&server, ADVANCED_CANCEL_ALL),
        [json!({"instrument_name": "BTCUSD-PERP"})]
    );
}

/// The call for all orders with a trigger is described for linked ones only.
#[tokio::test]
async fn cancel_all_takes_the_orders_with_a_trigger_one_by_one() {
    let (server, cryptocom) = cryptocom(MarketType::Swap).await;
    private(&server, CANCEL_ALL, ok(Value::Null));
    private(&server, ADVANCED_CANCEL_ALL, ok(Value::Null));
    let stops = list(json!([order("s-1", "ACTIVE"), order("s-2", "ACTIVE")]));
    private(&server, "private/advanced/get-open-orders", stops);
    private(&server, ADVANCED_CANCEL, ok(created("s-1")));
    cryptocom.cancel_all_orders(Some(SWAP)).await.unwrap();
    assert_eq!(
        sent(&server, ADVANCED_CANCEL),
        [json!({"order_id": "s-1"}), json!({"order_id": "s-2"})]
    );
    // One that has ended in the meantime is no error.
    private(&server, ADVANCED_CANCEL, refused(40_401, "NOT_FOUND"));
    cryptocom.cancel_all_orders(Some(SWAP)).await.unwrap();
}

/// Otherwise the stops would stay because of a refusal that has nothing to do
/// with them.
#[tokio::test]
async fn cancel_all_goes_on_past_a_refusal_and_reports_it() {
    let (server, cryptocom) = cryptocom(MarketType::Swap).await;
    let mut other = order("o-2", "ACTIVE");
    other["instrument_name"] = json!("ETHUSD-PERP");
    private(
        &server,
        "private/get-open-orders",
        list(json!([order("o-1", "ACTIVE"), other])),
    );
    private(&server, CANCEL_ALL, refused(40_101, "UNAUTHORIZED"));
    private(&server, ADVANCED_CANCEL_ALL, ok(Value::Null));
    let error = cryptocom.cancel_all_orders(None).await.unwrap_err();
    assert_eq!(error.code(), Some("40101"));
    let tried: Vec<Value> = sent(&server, ADVANCED_CANCEL_ALL)
        .into_iter()
        .map(|params| params["instrument_name"].clone())
        .collect();
    assert_eq!(tried, ["BTCUSD-PERP", "ETHUSD-PERP"]);
}

/// The call of the exchange for everything would cancel the spot orders too.
#[tokio::test]
async fn cancel_all_without_a_symbol_leaves_the_other_market_alone() {
    let (server, perpetuals) = cryptocom(MarketType::Swap).await;
    let mut spot = order("o-2", "ACTIVE");
    spot["instrument_name"] = json!("BTC_USDT");
    private(
        &server,
        "private/get-open-orders",
        list(json!([order("o-1", "ACTIVE"), spot])),
    );
    private(&server, CANCEL_ALL, ok(Value::Null));
    private(&server, ADVANCED_CANCEL_ALL, ok(Value::Null));
    perpetuals.cancel_all_orders(None).await.unwrap();
    for request in [
        sent(&server, CANCEL_ALL),
        sent(&server, ADVANCED_CANCEL_ALL),
    ] {
        assert_eq!(request.len(), 1);
        assert_eq!(request[0]["instrument_name"], "BTCUSD-PERP");
    }
}

#[tokio::test]
async fn a_market_buy_on_spot_can_be_given_in_the_quote_coin() {
    let (server, cryptocom) = cryptocom(MarketType::Spot).await;
    private(&server, CREATE, ok(created("o-1")));
    let order = OrderRequest::market(SPOT, OrderSide::Buy, Amount::Quote(d("25")));
    cryptocom.place_order(&order).await.unwrap();
    let params = sent(&server, CREATE).remove(0);
    assert_eq!(params["notional"], "25");
    assert_eq!(params.get("quantity"), None);
}

/// Over the socket the same change is sent, after the order is read over HTTP.
#[tokio::test]
async fn a_change_goes_over_the_socket_when_that_is_open() {
    let socket = MockWs::saying(None, |frame| {
        let result = match frame["method"].as_str() {
            Some("public/auth") => Value::Null,
            _ => json!({ "order_id": "o-2", "client_oid": "c-1" }),
        };
        let answer = json!({
            "id": frame["id"], "method": frame["method"], "code": 0, "result": result,
        });
        vec![Say::Frame(answer)]
    })
    .await;
    let server = tradersdk_testkit::MockHttp::start().await;
    common::mount(&server, MarketType::Swap);
    private(&server, DETAIL, ok(order("o-1", "ACTIVE")));
    let config = ExchangeConfig::new(MarketType::Swap)
        .credentials(credentials())
        .http_host(server.url())
        .ws_host(socket.url());
    let cryptocom = tradersdk_cryptocom::CryptocomTrader::with_config(config).unwrap();
    cryptocom.connect_orders().await.unwrap();
    let edited = cryptocom
        .edit_order(SWAP, &exchange_id("o-1"), Some(d("0.02")), None)
        .await
        .unwrap();
    assert_eq!(edited.order_id, "o-2");
    let frame = socket.frames().pop().unwrap();
    assert_eq!(frame["method"], AMEND);
    assert_eq!(frame["params"]["new_quantity"], "0.02");
    assert_eq!(frame["params"]["new_price"], "47000.1");
    assert_eq!(sent(&server, AMEND).len(), 0);
}
