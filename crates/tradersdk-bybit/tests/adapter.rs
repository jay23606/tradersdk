//! The checks that every adapter has to pass.

mod common;

use common::{list, mount, ok, order, refused, signature};
use serde_json::json;
use std::sync::Arc;
use tradersdk_bybit::BybitTrader;
use tradersdk_core::exchange::{ErrorKind, MarketType, OrderSide, OrderStatus, PositionSide};
use tradersdk_testkit::{check, credentials, Request, Subject, WireAmount, WireOrder};

const CREATE: (&str, &str) = ("POST", "/v5/order/create");
const CANCEL: (&str, &str) = ("POST", "/v5/order/cancel");

/// Every status of the documentation, and one that Bybit does not have yet.
const STATUSES: &[(&str, OrderStatus)] = &[
    ("New", OrderStatus::New),
    ("PartiallyFilled", OrderStatus::PartiallyFilled),
    ("Untriggered", OrderStatus::New),
    ("Triggered", OrderStatus::New),
    ("Rejected", OrderStatus::Rejected),
    ("PartiallyFilledCanceled", OrderStatus::Cancelled),
    ("Filled", OrderStatus::Filled),
    ("Cancelled", OrderStatus::Cancelled),
    ("Deactivated", OrderStatus::Cancelled),
    ("Teleported", OrderStatus::Unknown),
];

/// An order as the documentation of `/v5/order/create` reads it.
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
        Some("Buy") => OrderSide::Buy,
        Some("Sell") => OrderSide::Sell,
        other => return Err(format!("the side is {other:?}")),
    };
    let market = match text("orderType") {
        Some("Market") => true,
        Some("Limit") => false,
        other => return Err(format!("the type is {other:?}")),
    };
    let size = number("qty").ok_or("no size")?;
    let by_value = match text("marketUnit") {
        Some("quoteCoin") => true,
        Some("baseCoin") => false,
        None => spot && market && side == OrderSide::Buy,
        other => return Err(format!("the unit is {other:?}")),
    };
    if by_value && !(spot && market) {
        return Err("only a market order on spot has a unit".into());
    }
    Ok(WireOrder {
        symbol: text("symbol").ok_or("no symbol")?.into(),
        side,
        market,
        amount: match by_value {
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
        build: |config| Ok(Arc::new(BybitTrader::with_config(config)?)),
        testnet: true,
        credentials,
        mount: |server| mount(server, MarketType::Swap),
        symbol: common::SWAP,
        native: "BTCUSDT",
        quantity: "0.05",
        price: "47000.1",
        order: CREATE,
        read_order,
        accepted: |request| {
            let id = request.field("orderLinkId");
            ok(json!({"orderId": "7310042", "orderLinkId": id}))
        },
        refused: (
            || refused(110_007, "ab not enough for new order"),
            ErrorKind::InsufficientFunds,
            "110007",
        ),
        cancel: CANCEL,
        cancel_unknown: || refused(110_001, "order not exists or too late to cancel"),
        cancel_requests: 1,
        mount_order: |server, status| {
            let rows = json!([order("7310042", status)]);
            server.on("GET", "/v5/order/realtime", list(rows));
        },
        statuses: STATUSES,
        signature,
    }
}

fn spot() -> Subject {
    Subject {
        market: MarketType::Spot,
        mount: |server| mount(server, MarketType::Spot),
        symbol: common::SPOT,
        refused: (
            || refused(170_131, "Insufficient balance."),
            ErrorKind::InsufficientFunds,
            "170131",
        ),
        cancel_unknown: || refused(170_213, "Order does not exist."),
        // Plain orders, stop orders, and orders with a take profit or a stop loss.
        cancel_requests: 3,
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
