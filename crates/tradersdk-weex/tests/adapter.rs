//! The checks that every adapter has to pass.

mod common;

use common::{contract_order, mount, refused, signature, spot_order};
use serde_json::json;
use std::sync::Arc;
use tradersdk_core::exchange::{ErrorKind, MarketType, OrderSide, OrderStatus};
use tradersdk_testkit::{
    check, credentials, Answer, EditSubject, HedgeSubject, Request, Subject, WireAmount, WireOrder,
};
use tradersdk_weex::WeexTrader;

/// Every status of the documentation, and one that WEEX does not have yet.
const STATUSES: &[(&str, OrderStatus)] = &[
    ("NEW", OrderStatus::New),
    ("PENDING", OrderStatus::New),
    ("UNTRIGGERED", OrderStatus::New),
    ("PARTIALLY_FILLED", OrderStatus::PartiallyFilled),
    ("FILLED", OrderStatus::Filled),
    ("CANCELING", OrderStatus::New),
    ("CANCELED", OrderStatus::Cancelled),
    ("CANCELLED", OrderStatus::Cancelled),
    ("REJECTED", OrderStatus::Rejected),
    ("EXPIRED", OrderStatus::Expired),
    ("TELEPORTED", OrderStatus::Unknown),
];

/// An order as the documentation of the two place-order pages reads it.
///
/// WEEX wants the side of the position on every futures order. Without one
/// named by the caller it has to follow from the side and from whether the
/// order only reduces, so anything else is an error.
fn read_order(request: &Request) -> Result<WireOrder, String> {
    let body = request.json();
    let text = |name: &str| body[name].as_str();
    let number = |name: &str| text(name).and_then(|value| value.parse().ok());
    let side = match text("side") {
        Some("BUY") => OrderSide::Buy,
        Some("SELL") => OrderSide::Sell,
        other => return Err(format!("the side is {other:?}")),
    };
    let market = match text("type") {
        Some("MARKET") => true,
        Some("LIMIT") => false,
        other => return Err(format!("the type is {other:?}")),
    };
    let reduce_only = body["reduceOnly"] == true;
    if request.path.starts_with("/capi/") {
        let closes_long = (side == OrderSide::Sell) == reduce_only;
        let expected = if closes_long { "LONG" } else { "SHORT" };
        if text("positionSide") != Some(expected) {
            return Err(format!(
                "the position is {:?}, not {expected}",
                text("positionSide")
            ));
        }
        if !market && text("timeInForce").is_none() {
            return Err("a limit order without a time in force".into());
        }
    } else if !body["positionSide"].is_null() || !body["reduceOnly"].is_null() {
        return Err("spot has no positions".into());
    }
    let amount = match (number("quantity"), number("quoteOrderQty")) {
        (Some(size), None) => WireAmount::Base(size),
        (None, Some(size)) => WireAmount::Quote(size),
        _ => return Err("not one size".into()),
    };
    Ok(WireOrder {
        symbol: text("symbol").ok_or("no symbol")?.into(),
        side,
        market,
        amount,
        price: number("price"),
        reduce_only,
        position: None,
        client_order_id: request.field("newClientOrderId"),
    })
}

fn swap() -> Subject {
    Subject {
        market: MarketType::Swap,
        build: |config| Ok(Arc::new(WeexTrader::with_config(config)?)),
        testnet: true,
        credentials,
        mount: |server| mount(server, MarketType::Swap),
        symbol: common::SWAP,
        native: "BTCUSDT",
        quantity: "0.05",
        price: "47000.1",
        order: ("POST", "/capi/v3/order"),
        read_order,
        accepted: |request| {
            let id = request.field("newClientOrderId");
            Answer::json(json!({
                "orderId": "7310042", "clientOrderId": id, "success": true,
                "errorCode": "", "errorMessage": "",
            }))
        },
        refused: (
            || refused(-1054, "FAILED_PRECONDITION: available amount not enough."),
            ErrorKind::InsufficientFunds,
            "-1054",
        ),
        cancel: ("DELETE", "/capi/v3/order"),
        cancel_unknown: || {
            Answer::json(json!({
                "orderId": "7310042", "origClientOrderId": "7310043", "success": false,
                "errorCode": "ORDER_NOT_FOUND", "errorMessage": "order not found",
            }))
        },
        cancel_requests: 1,
        edit: None,
        mount_order: |server, status| {
            let row = contract_order("7310042", status);
            server.on("GET", "/capi/v3/order", Answer::json(row));
        },
        statuses: STATUSES,
        hedged: Some(HedgeSubject {
            mount: |_| {},
            // The position is checked by `read_order`.
            named: false,
        }),
        signature,
        socket: None,
    }
}

fn spot() -> Subject {
    Subject {
        market: MarketType::Spot,
        testnet: false,
        mount: |server| mount(server, MarketType::Spot),
        symbol: common::SPOT,
        order: ("POST", "/api/v3/order"),
        accepted: |request| {
            let id = request.field("newClientOrderId");
            Answer::json(json!({
                "symbol": "BTCUSDT", "orderId": 7310042, "clientOrderId": id,
                "transactTime": 1798085000000_i64,
            }))
        },
        cancel: ("DELETE", "/api/v3/order"),
        cancel_unknown: || refused(-2200, "Unknown order sent."),
        edit: Some(EditSubject {
            mount: |server| {
                let done = Answer::json(json!({"orderId": 7310043}));
                server.on("POST", "/api/v3/order/cancelReplace", done);
            },
            id: "7310043",
        }),
        mount_order: |server, status| {
            let row = spot_order("7310042", status);
            server.on("GET", "/api/v3/order", Answer::json(row));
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
