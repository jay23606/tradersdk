//! The checks that every adapter has to pass.

mod common;

use common::{mount, order, refused, signature, ALGO};
use serde_json::{json, Value};
use std::sync::Arc;
use tradersdk_binance::BinanceTrader;
use tradersdk_core::exchange::{ErrorKind, MarketType, OrderSide, OrderStatus, PositionSide};
use tradersdk_core::utils::{hmac_sign, timestamp_ms};
use tradersdk_core::Credentials;
use tradersdk_testkit::{
    check, credentials, Answer, EditSubject, Heard, HedgeSubject, Request, SocketSubject, Subject,
    WireAmount, WireOrder,
};

const SPOT_ORDER: &str = "/api/v3/order";
const SWAP_ORDER: &str = "/fapi/v1/order";

/// Every status of the documentation of both markets, and one that Binance does
/// not have yet.
const STATUSES: &[(&str, OrderStatus)] = &[
    ("NEW", OrderStatus::New),
    ("PENDING_NEW", OrderStatus::New),
    ("NEW_INSURANCE", OrderStatus::New),
    ("NEW_ADL", OrderStatus::New),
    ("PARTIALLY_FILLED", OrderStatus::PartiallyFilled),
    ("FILLED", OrderStatus::Filled),
    ("CANCELED", OrderStatus::Cancelled),
    ("PENDING_CANCEL", OrderStatus::Cancelled),
    ("REJECTED", OrderStatus::Rejected),
    ("EXPIRED", OrderStatus::Expired),
    ("EXPIRED_IN_MATCH", OrderStatus::Expired),
    ("TELEPORTED", OrderStatus::Unknown),
];

/// An order as the documentation of both order calls reads it.
fn read_order(request: &Request) -> Result<WireOrder, String> {
    let text = |name: &str| request.field(name);
    let number = |name: &str| text(name).and_then(|value| value.parse().ok());
    let side = match text("side").as_deref() {
        Some("BUY") => OrderSide::Buy,
        Some("SELL") => OrderSide::Sell,
        other => return Err(format!("the side is {other:?}")),
    };
    let market = match text("type").as_deref() {
        Some("MARKET") => true,
        Some("LIMIT") => false,
        other => return Err(format!("the type is {other:?}")),
    };
    // Binance refuses a parameter that the type does not have.
    if market && (text("price").is_some() || text("timeInForce").is_some()) {
        return Err("a market order has no price and no time in force".into());
    }
    if !market && text("timeInForce").is_none() {
        return Err("a limit order needs a time in force".into());
    }
    let amount = match (number("quantity"), number("quoteOrderQty")) {
        (Some(size), None) => WireAmount::Base(size),
        (None, Some(value)) if market && request.path == SPOT_ORDER => WireAmount::Quote(value),
        both => return Err(format!("the size is {both:?}")),
    };
    let reduce_only = text("reduceOnly").as_deref() == Some("true");
    let position = match text("positionSide").as_deref() {
        None | Some("BOTH") => None,
        Some("LONG") => Some(PositionSide::Long),
        Some("SHORT") => Some(PositionSide::Short),
        other => return Err(format!("the position is {other:?}")),
    };
    if position.is_some() && text("reduceOnly").is_some() {
        return Err("a hedged account does not take reduceOnly".into());
    }
    Ok(WireOrder {
        symbol: text("symbol").ok_or("no symbol")?,
        side,
        market,
        amount,
        price: number("price"),
        reduce_only,
        position,
        client_order_id: text("newClientOrderId"),
    })
}

/// A message as the documentation of the WebSocket API reads it. Both markets
/// have one, with orders at `order` in their HTTP API.
fn read_message(message: &Value, credentials: &Credentials, order: &str) -> Result<Heard, String> {
    let swap = order == SWAP_ORDER;
    let (method, path) = match message["method"].as_str() {
        Some("order.place") => ("POST", order),
        Some("order.modify") if swap => ("PUT", order),
        Some("order.cancel") => ("DELETE", order),
        Some("algoOrder.place") if swap => ("POST", ALGO),
        Some("algoOrder.cancel") if swap => ("DELETE", ALGO),
        other => return Err(format!("the method is {other:?}")),
    };
    if !matches!(message["id"].as_str().map(str::len), Some(1..=36)) {
        return Err("no id, or a longer one than 36 characters".into());
    }
    let params = &message["params"];
    if params["apiKey"] != credentials.api_key.expose() {
        return Err("another key".into());
    }
    let mut signed: Vec<String> = params
        .as_object()
        .ok_or("no parameters")?
        .iter()
        .filter(|(name, _)| *name != "signature")
        .map(|(name, value)| match value {
            Value::String(text) => format!("{name}={text}"),
            other => format!("{name}={other}"),
        })
        .collect();
    signed.sort();
    if params["signature"] != hmac_sign(credentials.api_secret.expose(), &signed.join("&")) {
        return Err("the signature does not match".into());
    }
    Ok(Heard::Order(Request::from_socket(method, path, params)))
}

/// There is no sign-in: every message is signed.
const SWAP_SOCKET: SocketSubject = SocketSubject {
    greeting: None,
    read: |message, credentials| read_message(message, credentials, SWAP_ORDER),
    answer: |asked, status, body| {
        let what = if status == 200 { "result" } else { "error" };
        vec![json!({"id": asked["id"], "status": status, what: body})]
    },
    rate_limited: |asked| {
        let now = timestamp_ms();
        let error = json!({
            "code": -1003, "msg": "Too much request weight used.",
            "data": {"serverTime": now, "retryAfter": now + 7_000},
        });
        vec![json!({"id": asked["id"], "status": 429, "error": error})]
    },
    edits: true,
};

const SPOT_SOCKET: SocketSubject = SocketSubject {
    read: |message, credentials| read_message(message, credentials, SPOT_ORDER),
    ..SWAP_SOCKET
};

fn swap() -> Subject {
    Subject {
        market: MarketType::Swap,
        build: |config| Ok(Arc::new(BinanceTrader::with_config(config)?)),
        testnet: true,
        credentials,
        mount: |server| mount(server, MarketType::Swap),
        symbol: common::SWAP,
        native: "BTCUSDT",
        quantity: "0.05",
        price: "47000.1",
        order: ("POST", SWAP_ORDER),
        read_order,
        accepted: |request| {
            let mut row = order(7_310_042, "NEW");
            row["clientOrderId"] = json!(request.field("newClientOrderId"));
            Answer::json(row)
        },
        refused: (
            || refused(-2019, "Margin is insufficient."),
            ErrorKind::InsufficientFunds,
            "-2019",
        ),
        cancel: ("DELETE", SWAP_ORDER),
        cancel_unknown: || refused(-2011, "Unknown order sent."),
        // A conditional order is looked for at another address.
        cancel_requests: 1,
        edit: Some(EditSubject {
            mount: |server| {
                let changed = Answer::json(order(7_310_042, "NEW"));
                server.on("PUT", SWAP_ORDER, changed);
            },
            id: "7310042",
        }),
        mount_order: |server, status| {
            let row = Answer::json(order(7_310_042, status));
            server.on("GET", SWAP_ORDER, row);
        },
        statuses: STATUSES,
        hedged: Some(HedgeSubject {
            mount: |server| common::hedged(server, true),
            named: true,
        }),
        signature,
        socket: Some(SWAP_SOCKET),
    }
}

fn spot() -> Subject {
    Subject {
        market: MarketType::Spot,
        mount: |server| mount(server, MarketType::Spot),
        symbol: common::SPOT,
        order: ("POST", SPOT_ORDER),
        refused: (
            || {
                refused(
                    -2010,
                    "Account has insufficient balance for requested action.",
                )
            },
            ErrorKind::InsufficientFunds,
            "-2010",
        ),
        cancel: ("DELETE", SPOT_ORDER),
        edit: None,
        mount_order: |server, status| {
            let row = Answer::json(order(7_310_042, status));
            server.on("GET", SPOT_ORDER, row);
        },
        socket: Some(SPOT_SOCKET),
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
