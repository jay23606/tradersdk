//! The checks that every adapter has to pass.

mod common;

use common::{mount, ok, order, refused, signature, spot_order, spot_refused};
use serde_json::{json, Value};
use std::sync::Arc;
use tradersdk_core::exchange::{ErrorKind, MarketType, OrderSide, OrderStatus, PositionSide};
use tradersdk_mexc::MexcTrader;
use tradersdk_testkit::{
    check, credentials, Answer, EditSubject, HedgeSubject, Request, Subject, WireAmount, WireOrder,
};

/// Every state of the documentation, and one that MEXC does not have yet.
const STATES: &[(&str, OrderStatus)] = &[
    ("1", OrderStatus::Pending),
    ("2", OrderStatus::New),
    ("3", OrderStatus::Filled),
    ("4", OrderStatus::Cancelled),
    ("5", OrderStatus::Rejected),
    ("9", OrderStatus::Unknown),
];

const SPOT_STATUSES: &[(&str, OrderStatus)] = &[
    ("NEW", OrderStatus::New),
    ("PARTIALLY_FILLED", OrderStatus::PartiallyFilled),
    ("FILLED", OrderStatus::Filled),
    ("CANCELED", OrderStatus::Cancelled),
    ("PARTIALLY_CANCELED", OrderStatus::Cancelled),
    ("TELEPORTED", OrderStatus::Unknown),
];

/// A number of a JSON body, exactly as it was written.
fn written(value: &Value) -> Option<rust_decimal::Decimal> {
    value.is_number().then(|| value.to_string())?.parse().ok()
}

/// An order as the documentation of `/api/v1/private/order/create` reads it.
fn read_contract(request: &Request) -> Result<WireOrder, String> {
    let body = request.json();
    // 1 open long, 2 close short, 3 open short, 4 close long.
    let (side, closes, position) = match body["side"].as_u64() {
        Some(1) => (OrderSide::Buy, false, PositionSide::Long),
        Some(2) => (OrderSide::Buy, true, PositionSide::Short),
        Some(3) => (OrderSide::Sell, false, PositionSide::Short),
        Some(4) => (OrderSide::Sell, true, PositionSide::Long),
        other => return Err(format!("the side is {other:?}")),
    };
    let market = match body["type"].as_u64() {
        Some(5) => true,
        Some(1..=4) => false,
        other => return Err(format!("the type is {other:?}")),
    };
    let hedged = body["positionMode"] == 1;
    if !hedged && (body["reduceOnly"] == true) != closes {
        return Err("one-way: the side and reduceOnly disagree".into());
    }
    if !matches!(body["openType"].as_u64(), Some(1 | 2)) {
        return Err("no margin mode".into());
    }
    let client_order_id = request.field("externalOid");
    if client_order_id.as_ref().is_some_and(|id| id.len() > 32) {
        return Err("externalOid is longer than 32 characters".into());
    }
    Ok(WireOrder {
        symbol: body["symbol"].as_str().ok_or("no symbol")?.into(),
        side,
        market,
        amount: WireAmount::Contracts(written(&body["vol"]).ok_or("no size")?),
        price: written(&body["price"]),
        reduce_only: closes,
        position: hedged.then_some(position),
        client_order_id,
    })
}

/// An order as the documentation of `POST /api/v3/order` reads it.
fn read_spot(request: &Request) -> Result<WireOrder, String> {
    let text = |name: &str| request.field(name);
    let number = |name: &str| text(name).and_then(|value| value.parse().ok());
    let side = match text("side").as_deref() {
        Some("BUY") => OrderSide::Buy,
        Some("SELL") => OrderSide::Sell,
        other => return Err(format!("the side is {other:?}")),
    };
    let market = match text("type").as_deref() {
        Some("MARKET") => true,
        Some("LIMIT" | "LIMIT_MAKER" | "IMMEDIATE_OR_CANCEL" | "FILL_OR_KILL") => false,
        other => return Err(format!("the type is {other:?}")),
    };
    let amount = match (number("quantity"), number("quoteOrderQty")) {
        (Some(base), None) => WireAmount::Base(base),
        (None, Some(quote)) if market => WireAmount::Quote(quote),
        other => return Err(format!("the sizes are {other:?}")),
    };
    Ok(WireOrder {
        symbol: text("symbol").ok_or("no symbol")?,
        side,
        market,
        amount,
        price: number("price"),
        reduce_only: false,
        position: None,
        client_order_id: text("newClientOrderId"),
    })
}

fn swap() -> Subject {
    Subject {
        market: MarketType::Swap,
        build: |config| Ok(Arc::new(MexcTrader::with_config(config)?)),
        testnet: false,
        credentials,
        mount: |server| mount(server, MarketType::Swap),
        symbol: common::SWAP,
        native: "BTC_USDT",
        quantity: "0.05",
        price: "47000.1",
        order: ("POST", common::CREATE),
        read_order: read_contract,
        accepted: |_| ok(json!({"orderId": "7310042", "ts": 1_798_085_400_987_i64})),
        refused: (
            || refused(2005, "Balance insufficient"),
            ErrorKind::InsufficientFunds,
            "2005",
        ),
        // By either id: the two paths start alike.
        cancel: ("POST", "/api/v1/private/order/cancel*"),
        cancel_unknown: || {
            ok(json!([{"orderId": 7_310_042, "errorCode": 2040, "errorMsg": "order not exist"}]))
        },
        cancel_requests: 1,
        edit: Some(EditSubject {
            mount: |server| {
                let path = "/api/v1/private/order/change_limit_order";
                server.on(
                    "POST",
                    path,
                    Answer::json(json!({"success": true, "code": 0})),
                );
            },
            id: "7310042",
        }),
        mount_order: |server, state| {
            let row = order("7310042", state.parse().unwrap());
            for path in [
                "/api/v1/private/order/get/*",
                "/api/v1/private/order/external/*",
            ] {
                server.on("GET", path, ok(row.clone()));
            }
        },
        statuses: STATES,
        hedged: Some(HedgeSubject {
            mount: |server| {
                server.on(
                    "GET",
                    "/api/v1/private/position/position_mode",
                    ok(json!(1)),
                );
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
        native: "BTCUSDT",
        order: ("POST", common::SPOT_ORDER),
        read_order: read_spot,
        accepted: |_| {
            Answer::json(json!({
                "symbol": "BTCUSDT", "orderId": "7310042",
                "transactTime": 1_798_085_400_987_i64,
            }))
        },
        refused: (
            || spot_refused(30004, "Insufficient position"),
            ErrorKind::InsufficientFunds,
            "30004",
        ),
        cancel: ("DELETE", common::SPOT_ORDER),
        cancel_unknown: || spot_refused(-2011, "Unknown order sent."),
        edit: None,
        mount_order: |server, status| {
            let row = spot_order("7310042", status);
            server.on("GET", common::SPOT_ORDER, Answer::json(row));
        },
        statuses: SPOT_STATUSES,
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
