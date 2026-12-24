//! What an order sends, field by field.

mod common;

use common::*;
use serde_json::{json, Value};
use tradersdk_core::exchange::*;

#[tokio::test]
async fn each_field_of_an_order_is_sent_under_its_name() {
    let (server, deribit) = deribit(MarketType::Swap).await;
    server.on(
        "POST",
        "/api/v2/private/*",
        ok(json!({"order": order("1", "BTC-PERPETUAL", "untriggered"), "trades": []})),
    );
    let size = || Amount::Base(d("100"));

    let mut request = OrderRequest::market(INVERSE, OrderSide::Sell, size());
    request.order_type = OrderType::StopMarket;
    request.trigger_price = Some(d("40000"));
    request.trigger_by = Some(TriggerBy::Mark);
    request.reduce_only = true;
    deribit.place_order(&request).await.unwrap();

    let mut request = OrderRequest::limit(INVERSE, OrderSide::Buy, size(), d("40000"));
    request.time_in_force = Some(TimeInForce::PostOnly);
    deribit.place_order(&request).await.unwrap();

    let mut request = OrderRequest::limit(INVERSE, OrderSide::Buy, size(), d("40000"));
    request.take_profit = Some(ExitTrigger::market(d("60000")));
    request.stop_loss = Some(ExitTrigger::market(d("30000")));
    deribit.place_order(&request).await.unwrap();

    let orders = server.requests_to("POST", "/api/v2/private/*");
    let stop = &orders[0];
    assert!(stop.path.ends_with("private/sell"));
    for (name, value) in [
        ("instrument_name", "BTC-PERPETUAL"),
        ("type", "stop_market"),
        ("trigger", "mark_price"),
        ("trigger_price", "40000"),
        ("reduce_only", "true"),
        ("amount", "100"),
    ] {
        assert_eq!(text(stop, name), value, "{name}");
    }
    let resting = &orders[1];
    assert!(resting.path.ends_with("private/buy"));
    for (name, value) in [
        ("type", "limit"),
        ("price", "40000"),
        ("post_only", "true"),
        ("reject_post_only", "true"),
    ] {
        assert_eq!(text(resting, name), value, "{name}");
    }
    let parent = sent(&orders[2]);
    assert_eq!(
        parent["linked_order_type"],
        "one_triggers_one_cancels_other"
    );
    let exits = parent["otoco_config"].as_array().unwrap();
    let kinds: Vec<&Value> = exits.iter().map(|exit| &exit["type"]).collect();
    assert_eq!(kinds, ["take_market", "stop_market"]);
    assert!(exits.iter().all(|exit| exit["direction"] == "sell"));
}
