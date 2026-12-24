//! The checks that every adapter has to pass.

mod common;

use common::{list, mount, ok, order, refused, signature};
use serde_json::{json, Value};
use std::sync::Arc;
use tradersdk_bybit::BybitTrader;
use tradersdk_core::exchange::{ErrorKind, MarketType, OrderSide, OrderStatus, PositionSide};
use tradersdk_core::utils::{hmac_sign, timestamp_ms};
use tradersdk_core::Credentials;
use tradersdk_testkit::{
    check, credentials, EditSubject, Heard, HedgeSubject, Request, SocketSubject, Subject,
    WireAmount, WireOrder,
};

const CREATE: (&str, &str) = ("POST", "/v5/order/create");
const CANCEL: (&str, &str) = ("POST", "/v5/order/cancel");
const AMEND: (&str, &str) = ("POST", "/v5/order/amend");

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

/// A message as the documentation of the WebSocket trade guideline reads it.
fn read_message(message: &Value, credentials: &Credentials) -> Result<Heard, String> {
    let args = &message["args"];
    let (method, path) = match message["op"].as_str() {
        Some("auth") => return read_sign_in(args, credentials),
        Some("order.create") => CREATE,
        Some("order.amend") => AMEND,
        Some("order.cancel") => CANCEL,
        other => return Err(format!("the operation is {other:?}")),
    };
    if !matches!(message["reqId"].as_str().map(str::len), Some(1..=36)) {
        return Err("no id, or a longer one than 36 characters".into());
    }
    let time = message["header"]["X-BAPI-TIMESTAMP"].as_str();
    if time.and_then(|time| time.parse::<i64>().ok()).is_none() {
        return Err("no time".into());
    }
    match args.as_array().map(Vec::as_slice) {
        Some([order]) => Ok(Heard::Order(Request::from_socket(method, path, order))),
        _ => Err("not one order".into()),
    }
}

fn read_sign_in(args: &Value, credentials: &Credentials) -> Result<Heard, String> {
    let key = credentials.api_key.expose();
    let expires = args[1].as_i64().ok_or("no end of the sign-in")?;
    if expires <= timestamp_ms() {
        return Err("the sign-in is too old".into());
    }
    let text = format!("GET/realtime{expires}");
    if args[0] != key || args[2] != hmac_sign(credentials.api_secret.expose(), &text) {
        return Err("the signature does not match".into());
    }
    let answer = |code: i64, text: String| json!({"retCode": code, "retMsg": text, "op": "auth", "connId": "cnt5leec0hvan15eukcg-2t"});
    Ok(Heard::SignIn {
        accepted: answer(0, "OK".into()),
        refused: answer(10_003, format!("API key {key} is invalid.")),
    })
}

/// The answer of the HTTP API as a message.
fn message(asked: &Value, body: &Value, header: Value) -> Value {
    let mut message = json!({"reqId": asked["reqId"], "op": asked["op"], "header": header});
    for (name, of_body) in [
        ("retCode", "retCode"),
        ("retMsg", "retMsg"),
        ("data", "result"),
    ] {
        if let Some(value) = body.get(of_body) {
            message[name] = value.clone();
        }
    }
    message
}

const SOCKET: SocketSubject = SocketSubject {
    greeting: None,
    read: read_message,
    answer: |asked, _, body| vec![message(asked, body, json!({}))],
    rate_limited: |asked| {
        let body = json!({"retCode": 10_006, "retMsg": "Too many visits!", "result": {}});
        let ends = (timestamp_ms() + 2_000).to_string();
        let header = json!({"X-Bapi-Limit-Reset-Timestamp": ends});
        vec![message(asked, &body, header)]
    },
    edits: true,
};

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
        edit: Some(EditSubject {
            mount: |server| {
                let done = ok(json!({"orderId": "7310042", "orderLinkId": "7310043"}));
                server.on(AMEND.0, AMEND.1, done);
            },
            id: "7310042",
        }),
        mount_order: |server, status| {
            let rows = json!([order("7310042", status)]);
            server.on("GET", "/v5/order/realtime", list(rows));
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
        refused: (
            || refused(170_131, "Insufficient balance."),
            ErrorKind::InsufficientFunds,
            "170131",
        ),
        cancel_unknown: || refused(170_213, "Order does not exist."),
        // Plain orders, stop orders, and orders with a take profit or a stop loss.
        cancel_requests: 3,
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
