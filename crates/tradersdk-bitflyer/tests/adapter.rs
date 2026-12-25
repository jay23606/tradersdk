//! The checks that every adapter has to pass.

mod common;

use std::sync::Arc;

use common::{mount, refused, row, signature, CANCEL, ORDERS, SEND};
use serde_json::json;
use tradersdk_bitflyer::BitflyerTrader;
use tradersdk_core::exchange::{ErrorKind, MarketType, OrderSide, OrderStatus};
use tradersdk_testkit::{
    check, credentials, failures, Answer, Request, Subject, WireAmount, WireOrder,
};

/// Every state of the documentation, and one that bitFlyer does not have.
const STATUSES: &[(&str, OrderStatus)] = &[
    ("ACTIVE", OrderStatus::New),
    ("COMPLETED", OrderStatus::Filled),
    ("CANCELED", OrderStatus::Cancelled),
    ("EXPIRED", OrderStatus::Expired),
    ("REJECTED", OrderStatus::Rejected),
    ("TELEPORTED", OrderStatus::Unknown),
];

/// An order as the documentation of `/v1/me/sendchildorder` reads it.
fn read_order(request: &Request) -> Result<WireOrder, String> {
    let body = request.json();
    let number = |name: &str| {
        let value = &body[name];
        value
            .is_number()
            .then(|| value.to_string().parse().ok())
            .flatten()
    };
    Ok(WireOrder {
        symbol: body["product_code"].as_str().ok_or("no product")?.into(),
        side: match body["side"].as_str() {
            Some("BUY") => OrderSide::Buy,
            Some("SELL") => OrderSide::Sell,
            other => return Err(format!("the side is {other:?}")),
        },
        market: match body["child_order_type"].as_str() {
            Some("MARKET") => true,
            Some("LIMIT") => false,
            other => return Err(format!("the type is {other:?}")),
        },
        amount: WireAmount::Base(number("size").ok_or("no size")?),
        price: number("price"),
        reduce_only: false,
        position: None,
        client_order_id: None,
    })
}

fn spot() -> Subject {
    Subject {
        market: MarketType::Spot,
        build: |config| Ok(Arc::new(BitflyerTrader::with_config(config)?)),
        testnet: false,
        credentials,
        mount,
        symbol: common::SPOT,
        native: "BTC_JPY",
        quantity: "0.05",
        price: "7000001",
        order: ("POST", SEND),
        read_order,
        accepted: |_| Answer::json(json!({"child_order_acceptance_id": "7310042"})),
        refused: (
            || refused(-200, "Insufficient funds"),
            ErrorKind::InsufficientFunds,
            "-200",
        ),
        cancel: ("POST", CANCEL),
        // bitFlyer documents no answer for this.
        cancel_unknown: || refused(-111, "Order not found"),
        cancel_requests: 1,
        edit: None,
        mount_order: |server, status| {
            let mut order = row(1, status, "0", "2026-12-24T19:00:00");
            order["child_order_acceptance_id"] = json!("7310042");
            server.on("GET", ORDERS, Answer::json(json!([order])));
        },
        statuses: STATUSES,
        hedged: None,
        signature,
        socket: None,
    }
}

#[tokio::test]
async fn spot_passes() {
    check(&spot()).await;
}

#[tokio::test]
async fn contracts_pass_but_cannot_only_reduce() {
    let contracts = Subject {
        market: MarketType::Swap,
        symbol: common::SWAP,
        native: "FX_BTC_JPY",
        ..spot()
    };
    // bitFlyer has no reduce-only orders and keeps one position for a product:
    // the testkit has no way to say that, so its one complaint is expected.
    assert_eq!(
        failures(&contracts).await,
        [
            "reducing_orders_say_so: a swap market without reduce-only orders cannot close a \
          position safely"
        ]
    );
}
