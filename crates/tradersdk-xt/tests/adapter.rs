//! The checks that every adapter has to pass.

mod common;

use std::sync::Arc;

use common::*;
use serde_json::{json, Value};
use tradersdk_core::exchange::{ErrorKind, MarketType, OrderSide, OrderStatus, PositionSide};
use tradersdk_testkit::{
    check, credentials, EditSubject, HedgeSubject, Request, Subject, WireAmount, WireOrder,
};
use tradersdk_xt::XtTrader;

/// Every state of the documentation, and one XT does not have yet.
const STATES: &[(&str, OrderStatus)] = &[
    ("NEW", OrderStatus::New),
    ("PARTIALLY_FILLED", OrderStatus::PartiallyFilled),
    ("FILLED", OrderStatus::Filled),
    ("PARTIALLY_CANCELED", OrderStatus::Cancelled),
    ("CANCELED", OrderStatus::Cancelled),
    ("REJECTED", OrderStatus::Rejected),
    ("EXPIRED", OrderStatus::Expired),
    ("TELEPORTED", OrderStatus::Unknown),
];

fn side(text: Option<&str>) -> Result<OrderSide, String> {
    match text {
        Some("BUY") => Ok(OrderSide::Buy),
        Some("SELL") => Ok(OrderSide::Sell),
        other => Err(format!("the side is {other:?}")),
    }
}

fn market(text: Option<&str>) -> Result<bool, String> {
    match text {
        Some("MARKET") => Ok(true),
        Some("LIMIT") => Ok(false),
        other => Err(format!("the type is {other:?}")),
    }
}

/// An order as the documentation of `/future/trade/v1/order/create` reads it.
fn read_contract(request: &Request) -> Result<WireOrder, String> {
    let body = request.json();
    let number = |name: &str| request.field(name).and_then(|value| value.parse().ok());
    let side = side(body["orderSide"].as_str())?;
    let position = match body["positionSide"].as_str() {
        Some("LONG") => PositionSide::Long,
        Some("SHORT") => PositionSide::Short,
        other => return Err(format!("the position is {other:?}")),
    };
    let market = market(body["orderType"].as_str())?;
    if !market && !body["timeInForce"].is_string() {
        return Err("a limit order without timeInForce".into());
    }
    let client_order_id = request.field("clientOrderId");
    if client_order_id
        .as_ref()
        .is_some_and(|id| !(4..=22).contains(&id.len()))
    {
        return Err("clientOrderId has the wrong length".into());
    }
    Ok(WireOrder {
        symbol: body["symbol"].as_str().ok_or("no symbol")?.into(),
        side,
        market,
        amount: WireAmount::Contracts(number("origQty").ok_or("no size")?),
        price: number("price"),
        // `positionSide` is on every order, the account being hedged always.
        // Together with the side it says whether the order reduces, which is
        // what the kit is told here; `trading.rs` checks the field itself.
        reduce_only: matches!(
            (position, side),
            (PositionSide::Long, OrderSide::Sell) | (PositionSide::Short, OrderSide::Buy)
        ),
        position: None,
        client_order_id,
    })
}

/// An order as the documentation of `POST /v4/order` reads it.
fn read_spot(request: &Request) -> Result<WireOrder, String> {
    let body = request.json();
    let number = |name: &str| request.field(name).and_then(|value| value.parse().ok());
    if body["bizType"] != "SPOT" || !body["timeInForce"].is_string() {
        return Err("bizType and timeInForce are required".into());
    }
    let market = market(body["type"].as_str())?;
    let amount = match (number("quantity"), number("quoteQty")) {
        (Some(base), None) => WireAmount::Base(base),
        (None, Some(quote)) if market => WireAmount::Quote(quote),
        other => return Err(format!("the sizes are {other:?}")),
    };
    Ok(WireOrder {
        symbol: body["symbol"].as_str().ok_or("no symbol")?.into(),
        side: side(body["side"].as_str())?,
        market,
        amount,
        price: number("price"),
        reduce_only: false,
        position: None,
        client_order_id: request.field("clientOrderId"),
    })
}

fn swap() -> Subject {
    Subject {
        market: MarketType::Swap,
        build: |config| Ok(Arc::new(XtTrader::with_config(config)?)),
        testnet: false,
        credentials,
        // XT cancels by its own id only, so a cancel by client id looks the
        // order up first. The order found carries the client id as its id too,
        // for the kit wants to see the id it gave in the cancel.
        mount: |server| {
            mount(server, MarketType::Swap);
            server.on("GET", LIST, ok(page(vec![order("7310043", "NEW")])));
        },
        symbol: SWAP,
        native: "btc_usdt",
        quantity: "0.004",
        price: "47000.1",
        order: ("POST", CREATE),
        read_order: read_contract,
        accepted: |_| ok(json!("7310042")),
        refused: (
            || refused("more_than_available", "more than available"),
            ErrorKind::InsufficientFunds,
            "more_than_available",
        ),
        cancel: ("POST", CANCEL),
        cancel_unknown: || refused("invalid_params", "invalid params"),
        cancel_requests: 1,
        edit: Some(EditSubject {
            mount: |server| server.on("POST", UPDATE, ok(json!(true))),
            id: "7310042",
        }),
        mount_order: |server, state| {
            let row: Value = order("7310042", state);
            server.on("GET", DETAIL, ok(row.clone()));
            server.on("GET", LIST, ok(page(vec![row])));
        },
        statuses: STATES,
        hedged: Some(HedgeSubject {
            mount: |_| {},
            named: false,
        }),
        signature,
        socket: None,
    }
}

fn spot() -> Subject {
    Subject {
        market: MarketType::Spot,
        mount: |server| {
            mount(server, MarketType::Spot);
            let row = spot_order("7310043", "NEW");
            server.on("GET", SPOT_ORDER, spot_ok(row));
        },
        symbol: SPOT,
        quantity: "0.05",
        order: ("POST", SPOT_ORDER),
        read_order: read_spot,
        accepted: |_| spot_ok(json!({"orderId": "7310042"})),
        refused: (
            || spot_refused("ORDER_002"),
            ErrorKind::InsufficientFunds,
            "ORDER_002",
        ),
        cancel: ("DELETE", "/v4/order/*"),
        cancel_unknown: || spot_refused("ORDER_005"),
        edit: Some(EditSubject {
            mount: |server| {
                let result = spot_ok(json!({"orderId": "7310042"}));
                server.on("PUT", "/v4/order/*", result);
            },
            id: "7310042",
        }),
        mount_order: |server, state| {
            let row = spot_order("7310042", state);
            server.on("GET", "/v4/order/*", spot_ok(row.clone()));
            server.on("GET", SPOT_ORDER, spot_ok(row));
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
