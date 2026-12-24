//! The checks that every adapter has to pass.

mod common;

use std::sync::Arc;

use common::*;
use serde_json::{json, Value};
use tradersdk_core::exchange::*;
use tradersdk_phemex::PhemexTrader;
use tradersdk_testkit::{
    check, credentials, Answer, EditSubject, HedgeSubject, MockHttp, Request, Subject, WireAmount,
    WireOrder,
};

const STATUSES: &[(&str, OrderStatus)] = &[
    ("Created", OrderStatus::Pending),
    ("Init", OrderStatus::Pending),
    ("Untriggered", OrderStatus::New),
    ("Triggered", OrderStatus::New),
    ("New", OrderStatus::New),
    ("PartiallyFilled", OrderStatus::PartiallyFilled),
    ("Filled", OrderStatus::Filled),
    ("Canceled", OrderStatus::Cancelled),
    ("Deactivated", OrderStatus::Cancelled),
    ("Rejected", OrderStatus::Rejected),
    // A status that is not known must not pass for an open order.
    ("Suspended", OrderStatus::Unknown),
];

fn accepted(request: &Request) -> Answer {
    let id = request.json()["clOrdID"].clone();
    ok(json!({"bizError": 0, "orderID": "7310042", "clOrdID": id, "ordStatus": "Created"}))
}

fn changed(server: &MockHttp, path: &str) {
    let data = json!({"bizError": 0, "orderID": "7310042", "clOrdID": "7310043"});
    server.on("PUT", path, ok(data));
}

/// The parts of an order that every market names the same way.
fn read(body: &Value, amount: WireAmount, price: Option<String>) -> Result<WireOrder, String> {
    let text = |name: &str| body[name].as_str().ok_or(format!("no {name}"));
    Ok(WireOrder {
        symbol: text("symbol")?.into(),
        side: match text("side")? {
            "Buy" => OrderSide::Buy,
            "Sell" => OrderSide::Sell,
            other => return Err(format!("the side is {other}")),
        },
        market: text("ordType")? == "Market",
        amount,
        price: price.map(|price| d(&price)),
        reduce_only: body["reduceOnly"] == true,
        position: match body["posSide"].as_str() {
            None | Some("Merged") => None,
            Some("Long") => Some(PositionSide::Long),
            Some("Short") => Some(PositionSide::Short),
            other => return Err(format!("the position is {other:?}")),
        },
        client_order_id: body["clOrdID"].as_str().map(str::to_owned),
    })
}

fn read_swap(request: &Request) -> Result<WireOrder, String> {
    let body = request.json();
    if body["posSide"].as_str().is_none() {
        return Err("Phemex refuses an order without posSide".into());
    }
    let size = body["orderQtyRq"].as_str().ok_or("no size as text")?;
    let price = body["priceRp"].as_str().map(str::to_owned);
    read(&body, WireAmount::Base(d(size)), price)
}

/// Spot sends integers with eight places.
fn read_spot(request: &Request) -> Result<WireOrder, String> {
    let body = request.json();
    let scaled = |name: &str| {
        let value = body[name].as_i64();
        value.map(|value| rust_decimal::Decimal::new(value, 8).normalize())
    };
    let amount = match body["qtyType"].as_str() {
        Some("ByBase") => WireAmount::Base(scaled("baseQtyEv").ok_or("no baseQtyEv")?),
        Some("ByQuote") => WireAmount::Quote(scaled("quoteQtyEv").ok_or("no quoteQtyEv")?),
        other => return Err(format!("qtyType is {other:?}")),
    };
    read(
        &body,
        amount,
        scaled("priceEp").map(|price| price.to_string()),
    )
}

fn row(status: &str) -> Value {
    json!({
        "orderID": "7310042", "clOrdID": "7310043", "ordStatus": status,
        "side": "Buy", "ordType": "Limit", "posSide": "Merged",
        "priceRp": "47000.1", "orderQtyRq": "0.05",
        "priceEp": 4_700_010_000_000_i64, "baseQtyEv": 5_000_000, "qtyType": "ByBase",
    })
}

fn swap() -> Subject {
    Subject {
        market: MarketType::Swap,
        build: |config| Ok(Arc::new(PhemexTrader::with_config(config)?)),
        testnet: true,
        credentials,
        mount,
        symbol: SWAP,
        native: "BTCUSDT",
        quantity: "0.05",
        price: "47000.1",
        order: ("POST", "/g-orders"),
        read_order: read_swap,
        accepted,
        refused: (
            || refused(11003, "TE_NO_ENOUGH_AVAILABLE_BALANCE"),
            ErrorKind::InsufficientFunds,
            "11003",
        ),
        cancel: ("DELETE", "/g-orders/cancel"),
        cancel_unknown: || refused(10002, "OM_ORDER_NOT_FOUND"),
        cancel_requests: 1,
        edit: Some(EditSubject {
            mount: |server| changed(server, "/g-orders/replace"),
            id: "7310042",
        }),
        mount_order: |server, status| {
            server.on("GET", "/g-orders/activeList", rows(json!([row(status)])));
        },
        statuses: STATUSES,
        hedged: Some(HedgeSubject {
            mount: |_| {},
            named: true,
        }),
        signature,
        socket: None,
    }
}

fn spot() -> Subject {
    Subject {
        market: MarketType::Spot,
        symbol: SPOT,
        native: "sBTCUSDT",
        order: ("POST", "/spot/orders"),
        read_order: read_spot,
        cancel: ("DELETE", "/spot/orders"),
        edit: Some(EditSubject {
            mount: |server| changed(server, "/spot/orders"),
            id: "7310042",
        }),
        mount_order: |server, status| {
            let found = rows(json!([row(status)]));
            server.on("GET", "/spot/orders/active", found.clone());
            server.on("GET", "/spot/orders", found);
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
