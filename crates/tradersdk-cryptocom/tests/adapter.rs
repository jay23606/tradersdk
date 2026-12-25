//! The checks that every adapter has to pass.

mod common;

use std::sync::Arc;

use common::{mount, ok, order, path, private, refused, signature, API};
use serde_json::{json, Value};
use tradersdk_core::exchange::{ErrorKind, MarketType, OrderSide, OrderStatus};
use tradersdk_core::utils::hmac_sign;
use tradersdk_core::Credentials;
use tradersdk_cryptocom::CryptocomTrader;
use tradersdk_testkit::{
    check, credentials, EditSubject, Heard, Request, SocketSubject, Subject, WireAmount, WireOrder,
};

const CREATE: (&str, &str) = ("POST", "/exchange/v1/private/create-order");
const CANCEL: (&str, &str) = ("POST", "/exchange/v1/private/cancel-order");

/// Every status of the documentation, and one that Crypto.com does not have.
const STATUSES: &[(&str, OrderStatus)] = &[
    ("ACTIVE", OrderStatus::New),
    ("NEW", OrderStatus::New),
    ("PENDING", OrderStatus::Pending),
    ("FILLED", OrderStatus::Filled),
    ("CANCELED", OrderStatus::Cancelled),
    ("EXPIRED", OrderStatus::Expired),
    ("REJECTED", OrderStatus::Rejected),
    ("TELEPORTED", OrderStatus::Unknown),
];

/// An order as the documentation of `private/create-order` reads it.
fn read_order(request: &Request) -> Result<WireOrder, String> {
    let params = common::params(request);
    let text = |name: &str| params[name].as_str();
    // Numbers are sent as text.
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
    let amount = match (number("quantity"), number("notional")) {
        (Some(size), None) => WireAmount::Base(size),
        (None, Some(value)) if market && side == OrderSide::Buy => WireAmount::Quote(value),
        other => return Err(format!("the size is {other:?}")),
    };
    let flags = params["exec_inst"].as_array().cloned().unwrap_or_default();
    Ok(WireOrder {
        symbol: text("instrument_name").ok_or("no instrument")?.into(),
        side,
        market,
        amount,
        price: number("price"),
        reduce_only: flags.iter().any(|flag| flag == "REDUCE_ONLY"),
        position: None,
        client_order_id: text("client_oid").map(str::to_owned),
    })
}

/// A message as the documentation of the user WebSocket reads it.
fn read_message(message: &Value, credentials: &Credentials) -> Result<Heard, String> {
    let method = message["method"].as_str().ok_or("no method")?;
    if method == "public/respond-heartbeat" {
        return Ok(Heard::Other(None));
    }
    let id = message["id"]
        .as_i64()
        .ok_or("the id is not a whole number")?;
    let nonce = message["nonce"].as_i64().ok_or("no nonce")?;
    if method == "public/auth" {
        let key = credentials.api_key.expose();
        let text = format!("{method}{id}{key}{nonce}");
        if message["api_key"] != key
            || message["sig"] != hmac_sign(credentials.api_secret.expose(), &text)
        {
            return Err("the signature does not match".into());
        }
        return Ok(Heard::SignIn {
            accepted: json!({"id": id, "method": method, "code": 0}),
            refused: json!({
                "id": id, "method": method, "code": 40_101,
                "message": format!("Unauthorized {key}"),
            }),
        });
    }
    match method {
        "private/create-order"
        | "private/advanced/create-order"
        | "private/amend-order"
        | "private/advanced/amend-order"
        | "private/cancel-order"
        | "private/advanced/cancel-order"
        | "private/cancel-all-orders"
        | "private/advanced/cancel-all-orders" => Ok(Heard::Order(Request::from_socket(
            "POST",
            &path(method),
            message,
        ))),
        other => Err(format!("{API} has no {other} to send here")),
    }
}

const SOCKET: SocketSubject = SocketSubject {
    greeting: None,
    read: read_message,
    answer: |asked, _, body| {
        let mut answer = body.clone();
        answer["id"] = asked["id"].clone();
        answer["method"] = asked["method"].clone();
        vec![answer]
    },
    rate_limited: |asked| {
        vec![json!({
            "id": asked["id"], "method": asked["method"], "code": 42_901,
            "message": "TOO_MANY_REQUESTS",
        })]
    },
    // Changes go over the socket too, but the check of a change counts every
    // read over POST as a write. `trading.rs` checks changes instead.
    edits: false,
};

fn swap() -> Subject {
    Subject {
        market: MarketType::Swap,
        build: |config| Ok(Arc::new(CryptocomTrader::with_config(config)?)),
        testnet: true,
        credentials,
        mount: |server| mount(server, MarketType::Swap),
        symbol: common::SWAP,
        native: "BTCUSD-PERP",
        quantity: "0.05",
        price: "47000.1",
        order: CREATE,
        read_order,
        accepted: |request| {
            let id = common::params(request)["client_oid"].clone();
            ok(json!({"order_id": "7310042", "client_oid": id}))
        },
        refused: (
            || refused(306, "INSUFFICIENT_AVAILABLE_BALANCE").with_status(500),
            ErrorKind::InsufficientFunds,
            "306",
        ),
        cancel: CANCEL,
        cancel_unknown: || refused(316, "NO_ACTIVE_ORDER").with_status(500),
        cancel_requests: 1,
        edit: Some(EditSubject {
            mount: |server| {
                let done = ok(json!({"order_id": "7310042", "client_oid": "7310043"}));
                private(server, "private/amend-order", done);
            },
            id: "7310042",
        }),
        mount_order: |server, status| {
            let answer = ok(order("7310042", status));
            private(server, "private/get-order-detail", answer);
        },
        statuses: STATUSES,
        hedged: None,
        signature,
        socket: Some(SOCKET),
    }
}

fn spot() -> Subject {
    Subject {
        market: MarketType::Spot,
        mount: |server| mount(server, MarketType::Spot),
        symbol: common::SPOT,
        native: "BTC_USDT",
        mount_order: |server, status| {
            let mut row = order("7310042", status);
            row["instrument_name"] = json!("BTC_USDT");
            private(server, "private/get-order-detail", ok(row));
        },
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
