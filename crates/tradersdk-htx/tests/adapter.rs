//! The checks that every adapter has to pass.

mod common;

use common::{linear_order, mount, ok, signature, spot_order, spot_refused, v5, v5_refused};
use serde_json::{json, Value};
use std::sync::Arc;
use tradersdk_core::exchange::{ErrorKind, MarketType, OrderSide, OrderStatus, PositionSide};
use tradersdk_core::Credentials;
use tradersdk_htx::HtxTrader;
use tradersdk_testkit::{
    check, credentials, Heard, HedgeSubject, Request, SocketSubject, Subject, WireAmount, WireOrder,
};

const CREATE: (&str, &str) = ("POST", "/v5/trade/order");
const CANCEL: (&str, &str) = ("POST", "/v5/trade/cancel_order");
const SPOT_CREATE: (&str, &str) = ("POST", "/v1/order/orders/place");
const SPOT_CANCEL: (&str, &str) = ("POST", "/v1/order/orders/batchcancel");

/// The states of v5, the older numbers, and one that HTX does not have yet.
const STATUSES: &[(&str, OrderStatus)] = &[
    ("new", OrderStatus::New),
    ("partially_filled", OrderStatus::PartiallyFilled),
    ("filled", OrderStatus::Filled),
    ("partially_canceled", OrderStatus::Cancelled),
    ("canceled", OrderStatus::Cancelled),
    ("rejected", OrderStatus::Rejected),
    ("1", OrderStatus::New),
    ("2", OrderStatus::New),
    ("3", OrderStatus::New),
    ("4", OrderStatus::PartiallyFilled),
    ("5", OrderStatus::Cancelled),
    ("6", OrderStatus::Filled),
    ("7", OrderStatus::Cancelled),
    ("10", OrderStatus::Rejected),
    ("11", OrderStatus::New),
    ("42", OrderStatus::Unknown),
];

const SPOT_STATUSES: &[(&str, OrderStatus)] = &[
    ("created", OrderStatus::New),
    ("submitted", OrderStatus::New),
    ("partial-filled", OrderStatus::PartiallyFilled),
    ("filled", OrderStatus::Filled),
    ("partial-canceled", OrderStatus::Cancelled),
    ("canceled", OrderStatus::Cancelled),
    ("canceling", OrderStatus::New),
    ("teleported", OrderStatus::Unknown),
];

/// A USDT margined order as the documentation of `/v5/trade/order` reads it.
fn read_order(request: &Request) -> Result<WireOrder, String> {
    let body = request.json();
    let text = |name: &str| body[name].as_str();
    let number = |name: &str| text(name).and_then(|value| value.parse().ok());
    let side = match text("side") {
        Some("buy") => OrderSide::Buy,
        Some("sell") => OrderSide::Sell,
        other => return Err(format!("the side is {other:?}")),
    };
    let market = match text("type") {
        Some("market") => true,
        Some("limit" | "post_only") => false,
        other => return Err(format!("the type is {other:?}")),
    };
    if !matches!(text("margin_mode"), Some("cross" | "isolated")) {
        return Err("no margin mode".into());
    }
    Ok(WireOrder {
        symbol: text("contract_code").ok_or("no contract")?.into(),
        side,
        market,
        amount: WireAmount::Contracts(number("volume").ok_or("no volume")?),
        price: number("price"),
        reduce_only: body["reduce_only"] == 1,
        position: match text("position_side") {
            None => None,
            Some("long") => Some(PositionSide::Long),
            Some("short") => Some(PositionSide::Short),
            other => return Err(format!("the position is {other:?}")),
        },
        client_order_id: request.field("client_order_id"),
    })
}

/// A spot order as the documentation of `/v1/order/orders/place` reads it.
fn read_spot_order(request: &Request) -> Result<WireOrder, String> {
    let body = request.json();
    let text = |name: &str| body[name].as_str();
    let number = |name: &str| text(name).and_then(|value| value.parse().ok());
    let (side, kind) = text("type")
        .and_then(|name| name.split_once('-'))
        .ok_or("no type")?;
    let side = match side {
        "buy" => OrderSide::Buy,
        "sell" => OrderSide::Sell,
        other => return Err(format!("the side is {other:?}")),
    };
    let market = kind == "market";
    let size = number("amount").ok_or("no amount")?;
    if text("account-id") != Some("7000002") || text("source") != Some("spot-api") {
        return Err("not the spot account".into());
    }
    Ok(WireOrder {
        symbol: text("symbol").ok_or("no symbol")?.into(),
        side,
        market,
        // A market buy says how much to spend.
        amount: match market && side == OrderSide::Buy {
            true => WireAmount::Quote(size),
            false => WireAmount::Base(size),
        },
        price: number("price"),
        reduce_only: false,
        position: None,
        client_order_id: request.field("client-order-id"),
    })
}

/// The sign-in of a WebSocket. The signature covers the address of the server,
/// which is not known here: `account.rs` checks it.
fn sign_in(sent: &Value, key: &str, accepted: Value, refused: Value) -> Result<Heard, String> {
    let signature = sent["Signature"]
        .as_str()
        .or_else(|| sent["signature"].as_str());
    let named = sent["AccessKeyId"]
        .as_str()
        .or_else(|| sent["accessKey"].as_str());
    if named != Some(key) || signature.map_or(true, str::is_empty) {
        return Err("the sign-in does not name the key and a signature".into());
    }
    Ok(Heard::SignIn { accepted, refused })
}

/// A message as the documentation of the order WebSockets reads it.
fn read_message(message: &Value, credentials: &Credentials) -> Result<Heard, String> {
    let key = credentials.api_key.expose();
    if message["ch"] == "auth" {
        return sign_in(
            &message["params"],
            key,
            json!({"action": "req", "code": 200, "ch": "auth", "data": {}}),
            json!({"action": "req", "code": 2002, "ch": "auth", "message": "auth.fail"}),
        );
    }
    if message["op"] == "auth" {
        return sign_in(
            message,
            key,
            json!({"op": "auth", "type": "api", "err-code": 0, "data": {"user-id": 1}}),
            json!({"op": "auth", "type": "api", "err-code": 2002, "err-msg": "invalid.auth.state"}),
        );
    }
    if message["op"] == "pong" || message["action"] == "pong" {
        return Ok(Heard::Other(None));
    }
    let (action, data) = match message["ch"].as_str() {
        Some(channel) => (channel, &message["params"]),
        None => (message["op"].as_str().unwrap_or_default(), &message["data"]),
    };
    let (method, path) = match action {
        "place_order" => CREATE,
        "cancel_order" => CANCEL,
        "create-order" => SPOT_CREATE,
        "cancel" => SPOT_CANCEL,
        other => return Err(format!("the operation is {other:?}")),
    };
    if message["cid"].as_str().map_or(true, str::is_empty) {
        return Err("no id of the request".into());
    }
    Ok(Heard::Order(Request::from_socket(method, path, data)))
}

const SOCKET: SocketSubject = SocketSubject {
    greeting: None,
    read: read_message,
    answer: |asked, _, body| {
        let mut message = body.clone();
        message["cid"] = asked["cid"].clone();
        vec![message]
    },
    rate_limited: |asked| {
        vec![json!({"code": 1032, "message": "Too many requests", "cid": asked["cid"]})]
    },
    edits: false,
};

fn swap() -> Subject {
    Subject {
        market: MarketType::Swap,
        build: |config| Ok(Arc::new(HtxTrader::with_config(config)?)),
        testnet: false,
        credentials,
        mount: |server| mount(server, MarketType::Swap),
        symbol: common::SWAP,
        native: "BTC-USDT",
        quantity: "0.05",
        price: "47000.1",
        order: CREATE,
        read_order,
        accepted: |request| {
            let id = request.field("client_order_id");
            v5(json!({"order_id": "7310042", "client_order_id": id}))
        },
        refused: (
            || v5_refused(1047, "Insufficient margin available."),
            ErrorKind::InsufficientFunds,
            "1047",
        ),
        cancel: CANCEL,
        cancel_unknown: || v5_refused(1061, "This order doesnt exist."),
        cancel_requests: 1,
        edit: None,
        mount_order: |server, status| {
            server.on(
                "GET",
                "/v5/trade/order",
                v5(linear_order("7310042", status)),
            );
        },
        statuses: STATUSES,
        hedged: Some(HedgeSubject {
            mount: |_| {},
            named: true,
        }),
        signature,
        socket: Some(SOCKET),
    }
}

fn spot() -> Subject {
    Subject {
        market: MarketType::Spot,
        mount: |server| mount(server, MarketType::Spot),
        symbol: common::SPOT,
        native: "btcusdt",
        order: SPOT_CREATE,
        read_order: read_spot_order,
        accepted: |_| ok(json!("7310042")),
        refused: (
            || {
                spot_refused(
                    "account-frozen-balance-insufficient-error",
                    "trade account balance is not enough",
                )
            },
            ErrorKind::InsufficientFunds,
            "account-frozen-balance-insufficient-error",
        ),
        cancel: SPOT_CANCEL,
        // The cancel names what it could not cancel.
        cancel_unknown: || {
            ok(json!({"success": [], "failed": [{
                "order-id": "7310042", "err-code": "base-not-found",
                "err-msg": "the record is not found",
            }]}))
        },
        mount_order: |server, status| {
            let row = ok(spot_order("7310042", status));
            server.on("GET", "/v1/order/orders/7310042", row);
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
