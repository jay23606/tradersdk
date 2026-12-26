//! The checks that every adapter has to pass.

mod common;

use std::sync::Arc;

use common::{mount, order, refused, signature};
use serde_json::json;
use tradersdk_core::exchange::{ErrorKind, MarketType, OrderSide, OrderStatus};
use tradersdk_testkit::{
    check, credentials, Answer, EditSubject, Request, Subject, WireAmount, WireOrder,
};
use tradersdk_upbit::UpbitTrader;

/// Every state of the documentation, and one that Upbit does not have.
const STATES: &[(&str, OrderStatus)] = &[
    ("wait", OrderStatus::New),
    ("watch", OrderStatus::Pending),
    ("done", OrderStatus::Filled),
    ("cancel", OrderStatus::Cancelled),
    ("teleported", OrderStatus::Unknown),
];

/// An order as the documentation of `POST /v1/orders` reads it.
fn read_order(request: &Request) -> Result<WireOrder, String> {
    let text = |name: &str| request.field(name);
    let number = |name: &str| text(name).and_then(|value| value.parse().ok());
    let side = match text("side").as_deref() {
        Some("bid") => OrderSide::Buy,
        Some("ask") => OrderSide::Sell,
        other => return Err(format!("the side is {other:?}")),
    };
    let kind = text("ord_type");
    let (market, amount, price) = match (kind.as_deref(), number("volume"), number("price")) {
        (Some("limit"), Some(volume), Some(price)) => {
            (false, WireAmount::Base(volume), Some(price))
        }
        // A market buy: the price is the amount of the quote currency.
        (Some("price"), None, Some(price)) if side == OrderSide::Buy => {
            (true, WireAmount::Quote(price), None)
        }
        (Some("market"), Some(volume), None) if side == OrderSide::Sell => {
            (true, WireAmount::Base(volume), None)
        }
        other => return Err(format!("type and sizes are {other:?}")),
    };
    let client_order_id = text("identifier");
    if client_order_id.as_ref().is_some_and(|id| id.len() > 64) {
        return Err("identifier is longer than 64 characters".into());
    }
    Ok(WireOrder {
        symbol: text("market").ok_or("no market")?,
        side,
        market,
        amount,
        price,
        reduce_only: false,
        position: None,
        client_order_id,
    })
}

fn spot() -> Subject {
    Subject {
        market: MarketType::Spot,
        build: |config| Ok(Arc::new(UpbitTrader::with_config(config)?)),
        testnet: false,
        credentials,
        mount,
        symbol: common::SPOT,
        native: "KRW-BTC",
        quantity: "0.001",
        price: "66000000",
        order: ("POST", "/v1/orders"),
        read_order,
        accepted: |_| Answer::json(order("7310042", "wait")).with_status(201),
        refused: (
            || refused(400, "insufficient_funds_bid"),
            ErrorKind::InsufficientFunds,
            "insufficient_funds_bid",
        ),
        cancel: ("DELETE", "/v1/order"),
        cancel_unknown: || refused(404, "order_not_found"),
        cancel_requests: 1,
        edit: Some(EditSubject {
            mount: |server| {
                let mut row = order("7310042", "wait");
                row["new_order_uuid"] = json!("7310044");
                server.on(
                    "POST",
                    "/v1/orders/cancel_and_new",
                    Answer::json(row).with_status(201),
                );
            },
            id: "7310044",
        }),
        mount_order: |server, state| {
            server.on("GET", "/v1/order", Answer::json(order("7310042", state)));
        },
        statuses: STATES,
        hedged: None,
        signature,
        socket: None,
    }
}

#[tokio::test]
async fn spot_passes() {
    check(&spot()).await;
}
