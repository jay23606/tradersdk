//! The checks that every adapter has to pass.

mod common;

use common::{
    mount, ok, order, position, positions, refused, signature, AMEND, CANCEL, CREATE, DETAIL,
    POSITIONS,
};
use serde_json::json;
use std::sync::Arc;
use tradersdk_core::exchange::{ErrorKind, MarketType, OrderSide, OrderStatus, PositionSide};
use tradersdk_lbank::LbankTrader;
use tradersdk_testkit::{
    check, credentials, EditSubject, HedgeSubject, Request, Subject, WireAmount, WireOrder,
};

/// The words of the documentation, and one that LBank does not have yet.
const STATUSES: &[(&str, OrderStatus)] = &[
    ("NEW", OrderStatus::New),
    ("UNTRIGGERED", OrderStatus::New),
    ("TRIGGERED", OrderStatus::New),
    ("PARTIALLYFILLED", OrderStatus::PartiallyFilled),
    ("PARTIALLY_FILLED", OrderStatus::PartiallyFilled),
    ("FILLED", OrderStatus::Filled),
    ("CANCELED", OrderStatus::Cancelled),
    ("CANCELLED", OrderStatus::Cancelled),
    ("PARTIALLYFILLEDCANCELED", OrderStatus::Cancelled),
    ("DEACTIVATED", OrderStatus::Cancelled),
    ("REJECTED", OrderStatus::Rejected),
    ("TELEPORTED", OrderStatus::Unknown),
];

/// An order as the documentation of `/api/v3/order/create` reads it.
fn read_order(request: &Request) -> Result<WireOrder, String> {
    let body = request.json();
    let text = |name: &str| body[name].as_str();
    let number = |name: &str| text(name).and_then(|value| value.parse().ok());
    let spot = match text("category") {
        Some("spot") => true,
        Some("linear") => false,
        other => return Err(format!("the category is {other:?}")),
    };
    let side = match text("side") {
        Some("BUY") => OrderSide::Buy,
        Some("SELL") => OrderSide::Sell,
        other => return Err(format!("the side is {other:?}")),
    };
    let market = match text("orderType") {
        Some("Market") => true,
        Some("Limit") => false,
        other => return Err(format!("the type is {other:?}")),
    };
    let size = number("qty").ok_or("no size")?;
    Ok(WireOrder {
        symbol: text("symbol").ok_or("no symbol")?.into(),
        side,
        market,
        // A market buy on spot names the money to spend.
        amount: match spot && market && side == OrderSide::Buy {
            true => WireAmount::Quote(size),
            false => WireAmount::Base(size),
        },
        price: number("price"),
        reduce_only: body["reduceOnly"] == true,
        position: match body["positionIdx"].as_u64() {
            None | Some(0) => None,
            Some(1) => Some(PositionSide::Long),
            Some(2) => Some(PositionSide::Short),
            other => return Err(format!("the position is {other:?}")),
        },
        client_order_id: request.field("orderLinkId"),
    })
}

fn swap() -> Subject {
    Subject {
        market: MarketType::Swap,
        build: |config| Ok(Arc::new(LbankTrader::with_config(config)?)),
        testnet: false,
        credentials,
        mount: |server| mount(server, MarketType::Swap),
        symbol: common::SWAP,
        native: "BTCUSDT",
        quantity: "0.05",
        price: "47000.1",
        order: ("POST", CREATE),
        read_order,
        accepted: |request| {
            let id = request.field("orderLinkId");
            ok(json!({"orderId": "7310042", "orderLinkId": id}))
        },
        refused: (
            || refused(2_021_008, "insufficient balance"),
            ErrorKind::InsufficientFunds,
            "2021008",
        ),
        cancel: ("POST", CANCEL),
        cancel_unknown: || refused(2_020_029, "order does not exist"),
        // Plain orders, then those that wait for a price.
        cancel_requests: 2,
        edit: Some(EditSubject {
            mount: |server| {
                let done = ok(json!({"orderId": "7310042", "orderLinkId": "7310043"}));
                server.on("POST", AMEND, done);
            },
            id: "7310042",
        }),
        mount_order: |server, status| {
            let item = order("7310042", "BTCUSDT", status);
            server.on("POST", DETAIL, ok(json!({ "item": item })));
        },
        statuses: STATUSES,
        hedged: Some(HedgeSubject {
            mount: |server| {
                let rows = json!([position(3, "LONG", "0"), position(3, "SHORT", "0")]);
                server.on("GET", POSITIONS, positions(rows));
            },
            named: true,
        }),
        signature,
        socket: None,
    }
}

fn spot() -> Subject {
    Subject {
        market: MarketType::Spot,
        mount: |server| mount(server, MarketType::Spot),
        symbol: common::SPOT,
        native: "btc_usdt",
        mount_order: |server, status| {
            let item = order("7310042", "btc_usdt", status);
            server.on("POST", DETAIL, ok(json!({ "item": item })));
        },
        hedged: None,
        ..swap()
    }
}

#[tokio::test]
async fn perpetuals_pass() {
    check(&swap()).await;
}

#[tokio::test]
async fn spot_passes() {
    check(&spot()).await;
}
