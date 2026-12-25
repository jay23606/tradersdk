//! The checks that every adapter has to pass.

mod common;

use std::sync::Arc;

use common::*;
use serde_json::{json, Value};
use tradersdk_bithumb::BithumbTrader;
use tradersdk_core::exchange::{ErrorKind, MarketType, OrderSide, OrderStatus};
use tradersdk_testkit::{check, credentials, Answer, Request, Subject, WireAmount, WireOrder};

/// Every state of the documentation, and one that Bithumb does not have yet.
const STATES: &[(&str, OrderStatus)] = &[
    ("wait", OrderStatus::New),
    ("watch", OrderStatus::Pending),
    ("done", OrderStatus::Filled),
    ("cancel", OrderStatus::Cancelled),
    ("teleported", OrderStatus::Unknown),
];

/// An order as the documentation of `POST /v2/orders` reads it.
fn read_order(request: &Request) -> Result<WireOrder, String> {
    let body = request.json();
    let number = |name: &str| body[name].as_str().and_then(|value| value.parse().ok());
    let side = match body["side"].as_str() {
        Some("bid") => OrderSide::Buy,
        Some("ask") => OrderSide::Sell,
        other => return Err(format!("the side is {other:?}")),
    };
    let (market, amount, price) = match (body["order_type"].as_str(), side) {
        (Some("limit"), _) => (
            false,
            number("volume").map(WireAmount::Base),
            number("price"),
        ),
        (Some("price"), OrderSide::Buy) if body["volume"].is_null() => {
            (true, number("price").map(WireAmount::Quote), None)
        }
        (Some("market"), OrderSide::Sell) if body["price"].is_null() => {
            (true, number("volume").map(WireAmount::Base), None)
        }
        other => return Err(format!("the type is {other:?}")),
    };
    let client_order_id = body["client_order_id"].as_str().map(str::to_owned);
    if client_order_id.as_ref().is_some_and(|id| id.len() > 36) {
        return Err("client_order_id is longer than 36 characters".into());
    }
    Ok(WireOrder {
        symbol: body["market"].as_str().ok_or("no market")?.into(),
        side,
        market,
        amount: amount.ok_or("no size")?,
        price,
        reduce_only: false,
        position: None,
        client_order_id,
    })
}

fn accepted(_: &Request) -> Answer {
    let body: Value = json!({
        "order_id": "7310042", "market": NATIVE, "side": "bid",
        "order_type": "limit", "created_at": "2026-12-25T11:00:00+09:00",
    });
    Answer::text(201, body.to_string())
}

#[tokio::test]
async fn bithumb_passes_the_checks() {
    check(&Subject {
        market: MarketType::Spot,
        build: |config| Ok(Arc::new(BithumbTrader::with_config(config)?)),
        testnet: false,
        credentials,
        mount: |server| {
            mount(server);
            mount_account(server);
        },
        symbol: SYMBOL,
        native: NATIVE,
        quantity: "0.05",
        price: "47000000",
        order: ("POST", "/v2/orders"),
        read_order,
        accepted,
        refused: (
            || refused("insufficient_funds_bid"),
            ErrorKind::InsufficientFunds,
            "insufficient_funds_bid",
        ),
        cancel: ("DELETE", "/v2/order"),
        cancel_unknown: || refused("order_not_found"),
        cancel_requests: 1,
        edit: None,
        mount_order: |server, state| {
            let executed = if state == "done" { "0.05" } else { "0" };
            let order = single("7310042", state, executed);
            server.on("GET", "/v1/order", Answer::json(order));
        },
        statuses: STATES,
        hedged: None,
        signature,
        socket: None,
    })
    .await;
}
