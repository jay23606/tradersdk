//! The checks that every adapter has to pass.

mod common;

use common::socket::SOCKET;
use common::{contract_order, mount, path, refused, signature, spot_order};
use serde_json::json;
use std::sync::Arc;
use tradersdk_core::exchange::{ErrorKind, MarketType, OrderSide, OrderStatus};
use tradersdk_gate::GateTrader;
use tradersdk_testkit::{
    check, credentials, failures, Answer, EditSubject, Request, Subject, WireAmount, WireOrder,
};

/// `open`, every `finish_as` of a contract order and one that Gate does not have
/// yet.
const STATUSES: &[(&str, OrderStatus)] = &[
    ("open", OrderStatus::New),
    ("filled", OrderStatus::Filled),
    ("cancelled", OrderStatus::Cancelled),
    ("ioc", OrderStatus::Cancelled),
    ("liquidated", OrderStatus::Cancelled),
    ("auto_deleveraged", OrderStatus::Cancelled),
    ("reduce_only", OrderStatus::Cancelled),
    ("position_closed", OrderStatus::Cancelled),
    ("reduce_out", OrderStatus::Cancelled),
    ("stp", OrderStatus::Cancelled),
    ("teleported", OrderStatus::Unknown),
];

/// The `status` of a spot order. `finish_as` says the same of an ended one.
const SPOT_STATUSES: &[(&str, OrderStatus)] = &[
    ("open", OrderStatus::New),
    ("closed", OrderStatus::Filled),
    ("cancelled", OrderStatus::Cancelled),
    ("teleported", OrderStatus::Unknown),
];

fn side(text: Option<&str>) -> Result<OrderSide, String> {
    match text {
        Some("buy") => Ok(OrderSide::Buy),
        Some("sell") => Ok(OrderSide::Sell),
        other => Err(format!("the side is {other:?}")),
    }
}

/// An order as the documentation of `/futures/{settle}/orders` reads it: the sign
/// of the size is the side and a price of zero is a market order.
fn read_contract(request: &Request) -> Result<WireOrder, String> {
    let body = request.json();
    let size: rust_decimal::Decimal = request
        .field("size")
        .ok_or("no size")?
        .parse()
        .map_err(|_| "size")?;
    let price: rust_decimal::Decimal = request
        .field("price")
        .ok_or("no price")?
        .parse()
        .map_err(|_| "price")?;
    let market = price.is_zero();
    if market && !matches!(body["tif"].as_str(), Some("ioc" | "fok")) {
        return Err("a market order cannot rest".into());
    }
    Ok(WireOrder {
        symbol: request.field("contract").ok_or("no contract")?,
        side: match size.is_sign_negative() {
            true => OrderSide::Sell,
            false => OrderSide::Buy,
        },
        market,
        amount: WireAmount::Contracts(size.abs()),
        price: (!market).then_some(price),
        reduce_only: body["reduce_only"] == true,
        // Gate has no field for it: the sign and `reduce_only` say it.
        position: None,
        client_order_id: request.field("text"),
    })
}

/// An order as the documentation of `/spot/orders` reads it: the amount of a
/// market buy is in the quote currency.
fn read_spot(request: &Request) -> Result<WireOrder, String> {
    let body = request.json();
    let market = match body["type"].as_str() {
        Some("market") => true,
        Some("limit") => false,
        other => return Err(format!("the type is {other:?}")),
    };
    if body["account"] != "spot" {
        return Err("not the spot account".into());
    }
    let side = side(body["side"].as_str())?;
    let amount = body["amount"]
        .as_str()
        .and_then(|a| a.parse().ok())
        .ok_or("no amount")?;
    let price = body["price"].as_str().and_then(|p| p.parse().ok());
    Ok(WireOrder {
        symbol: request.field("currency_pair").ok_or("no pair")?,
        side,
        market,
        amount: match market && side == OrderSide::Buy {
            true => WireAmount::Quote(amount),
            false => WireAmount::Base(amount),
        },
        price,
        reduce_only: false,
        position: None,
        client_order_id: request.field("text"),
    })
}

fn swap() -> Subject {
    Subject {
        market: MarketType::Swap,
        build: |config| Ok(Arc::new(GateTrader::with_config(config)?)),
        testnet: true,
        credentials,
        mount: |server| mount(server, MarketType::Swap),
        symbol: common::SWAP,
        native: "BTC_USDT",
        quantity: "0.05",
        price: "47000.1",
        order: ("POST", "/api/v4/futures/usdt/orders"),
        read_order: read_contract,
        accepted: |request| {
            let size: i64 = request.field("size").unwrap().parse().unwrap();
            let mut row = contract_order(7_310_042, "open", size, size);
            row["text"] = json!(request.field("text"));
            Answer::json(row)
        },
        refused: (
            || refused(400, "BALANCE_NOT_ENOUGH"),
            ErrorKind::InsufficientFunds,
            "BALANCE_NOT_ENOUGH",
        ),
        cancel: ("POST", "/api/v4/futures/usdt/batch_cancel_orders"),
        cancel_unknown: || {
            Answer::json(json!([{"id": "7310042", "succeeded": false, "label": "ORDER_NOT_FOUND"}]))
        },
        cancel_requests: 1,
        edit: Some(EditSubject {
            // The order is named in the path: by its id or by `t-` and yours.
            mount: |server| {
                let mut row = contract_order(7_310_042, "open", 500, 500);
                row["text"] = json!("t-7310043");
                let path = path("/futures/usdt/orders/*");
                server.on("PUT", &path, Answer::json(row));
            },
            id: "7310042",
        }),
        mount_order: |server, status| {
            let left = if status == "filled" { 0 } else { 500 };
            let row = contract_order(7_310_042, status, 500, left);
            let answer = Answer::json(row);
            server.on("GET", &path("/futures/usdt/orders/7310042"), answer);
        },
        statuses: STATUSES,
        signature,
        socket: Some(SOCKET),
    }
}

fn spot() -> Subject {
    Subject {
        market: MarketType::Spot,
        mount: |server| mount(server, MarketType::Spot),
        symbol: common::SPOT,
        order: ("POST", "/api/v4/spot/orders"),
        read_order: read_spot,
        accepted: |request| {
            let mut row = spot_order("7310042", "open", "0.05", "0.05", "0");
            row["text"] = json!(request.field("text"));
            row["side"] = json!(request.field("side"));
            row["type"] = json!(request.field("type"));
            Answer::json(row)
        },
        cancel: ("POST", "/api/v4/spot/cancel_batch_orders"),
        edit: Some(EditSubject {
            mount: |server| {
                let mut row = spot_order("7310042", "open", "0.05", "0.05", "0");
                row["text"] = json!("t-7310043");
                row["succeeded"] = json!(true);
                let path = path("/spot/amend_batch_orders");
                server.on("POST", &path, Answer::json(json!([row])));
            },
            id: "7310042",
        }),
        mount_order: |server, status| {
            let filled = if status == "closed" { "0.05" } else { "0" };
            let row = spot_order("7310042", status, "0.05", "0.05", filled);
            server.on("GET", &path("/spot/orders/7310042"), Answer::json(row));
        },
        statuses: SPOT_STATUSES,
        ..swap()
    }
}

/// Gate takes no side of a position with an order: in hedge mode the sign of the
/// size and `reduce_only` choose it, which `a_hedged_account_is_named_by_the_sign`
/// in `trading.rs` checks. The testkit expects the side in the request.
#[tokio::test]
async fn perpetuals_pass() {
    let found = failures(&swap()).await;
    let left: Vec<_> = found
        .iter()
        .filter(|failure| !failure.starts_with("both_sides_of_a_hedged_account_are_named"))
        .collect();
    assert!(left.is_empty(), "{left:#?}");
}

#[tokio::test]
async fn spot_passes() {
    check(&spot()).await;
}
