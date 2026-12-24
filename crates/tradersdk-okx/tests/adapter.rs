//! The checks that every adapter has to pass.

mod common;

use common::{done, mount, ok, order, refused_row, signature, ORDER};
use serde_json::json;
use std::sync::Arc;
use tradersdk_core::exchange::{ErrorKind, MarketType, OrderSide, OrderStatus, PositionSide};
use tradersdk_okx::OkxTrader;
use tradersdk_testkit::{
    check, credentials, EditSubject, HedgeSubject, Request, Subject, WireAmount, WireOrder,
};

const CREATE: (&str, &str) = ("POST", ORDER);
const CANCEL: (&str, &str) = ("POST", "/api/v5/trade/cancel-order");

/// Every state of the documentation, and one that OKX does not have yet.
const STATUSES: &[(&str, OrderStatus)] = &[
    ("live", OrderStatus::New),
    ("partially_filled", OrderStatus::PartiallyFilled),
    ("filled", OrderStatus::Filled),
    ("canceled", OrderStatus::Cancelled),
    ("mmp_canceled", OrderStatus::Cancelled),
    ("teleported", OrderStatus::Unknown),
];

/// An order as the documentation of `/api/v5/trade/order` reads it.
fn read_order(request: &Request) -> Result<WireOrder, String> {
    let body = request.json();
    let text = |name: &str| body[name].as_str();
    let number = |name: &str| text(name).and_then(|value| value.parse().ok());
    let symbol = text("instId").ok_or("no instrument")?;
    let spot = !symbol.ends_with("-SWAP");
    match (spot, text("tdMode")) {
        (true, Some("cash")) | (false, Some("cross" | "isolated")) => {}
        (_, other) => return Err(format!("the trade mode is {other:?}")),
    }
    let side = match text("side") {
        Some("buy") => OrderSide::Buy,
        Some("sell") => OrderSide::Sell,
        other => return Err(format!("the side is {other:?}")),
    };
    let market = match text("ordType") {
        Some("market") => true,
        Some("limit") => false,
        other => return Err(format!("the type is {other:?}")),
    };
    let size = number("sz").ok_or("no size")?;
    // Without the field a market buy on spot is sized in the quote currency.
    let by_value = match text("tgtCcy") {
        Some("quote_ccy") => true,
        Some("base_ccy") => false,
        None => spot && market && side == OrderSide::Buy,
        other => return Err(format!("the unit is {other:?}")),
    };
    if body.get("tgtCcy").is_some() && !(spot && market) {
        return Err("only a market order on spot has a unit".into());
    }
    Ok(WireOrder {
        symbol: symbol.into(),
        side,
        market,
        amount: match (spot, by_value) {
            (true, true) => WireAmount::Quote(size),
            (true, false) => WireAmount::Base(size),
            (false, _) => WireAmount::Contracts(size),
        },
        price: number("px"),
        reduce_only: body["reduceOnly"] == true,
        position: match text("posSide") {
            None | Some("net") => None,
            Some("long") => Some(PositionSide::Long),
            Some("short") => Some(PositionSide::Short),
            other => return Err(format!("the position is {other:?}")),
        },
        client_order_id: request.field("clOrdId"),
    })
}

fn swap() -> Subject {
    Subject {
        market: MarketType::Swap,
        build: |config| Ok(Arc::new(OkxTrader::with_config(config)?)),
        testnet: true,
        credentials,
        mount: |server| mount(server, MarketType::Swap),
        symbol: common::SWAP,
        native: "BTC-USDT-SWAP",
        quantity: "0.05",
        price: "47000.1",
        order: CREATE,
        read_order,
        accepted: |_| done("7310042"),
        refused: (
            || {
                refused_row(
                    "51008",
                    "Order failed. Insufficient USDT balance in account.",
                )
            },
            ErrorKind::InsufficientFunds,
            "51008",
        ),
        cancel: CANCEL,
        cancel_unknown: || refused_row("51400", "Order cancellation failed."),
        cancel_requests: 1,
        edit: Some(EditSubject {
            mount: |server| server.on("POST", "/api/v5/trade/amend-order", done("7310042")),
            id: "7310042",
        }),
        mount_order: |server, state| {
            server.on("GET", ORDER, ok(json!([order("7310042", state)])));
        },
        statuses: STATUSES,
        hedged: Some(HedgeSubject {
            mount: |server| {
                let config = ok(common::account_config("long_short_mode"));
                server.on("GET", "/api/v5/account/config", config);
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
        native: "BTC-USDT",
        mount_order: |server, state| {
            let mut row = order("7310042", state);
            row["instId"] = json!("BTC-USDT");
            row["instType"] = json!("SPOT");
            server.on("GET", ORDER, ok(json!([row])));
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
