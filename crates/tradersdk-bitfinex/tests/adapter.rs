//! The checks that every adapter has to pass.

mod common;

use std::sync::Arc;

use common::{accepted, error, mount, note, signature, Row, SPOT_NATIVE, SWAP_NATIVE};
use serde_json::{json, Value};
use tradersdk_bitfinex::BitfinexTrader;
use tradersdk_core::exchange::{ErrorKind, MarketType, OrderSide, OrderStatus};
use tradersdk_core::Credentials;
use tradersdk_testkit::{
    check, credentials, Answer, EditSubject, Heard, MockHttp, Request, SocketSubject, Subject,
    WireAmount, WireOrder,
};

const CREATE: (&str, &str) = ("POST", "/v2/auth/w/order/submit");
const AMEND: (&str, &str) = ("POST", "/v2/auth/w/order/update");
const CANCEL: (&str, &str) = ("POST", "/v2/auth/w/order/cancel");

const STATUSES: &[(&str, OrderStatus)] = &[
    ("ACTIVE", OrderStatus::New),
    ("EXECUTED @ 47001.0(0.05)", OrderStatus::Filled),
    (
        "INSUFFICIENT BALANCE (G1) was: ACTIVE",
        OrderStatus::Rejected,
    ),
    ("CANCELED", OrderStatus::Cancelled),
    (
        "CANCELED was: PARTIALLY FILLED @ 47001.0(0.02)",
        OrderStatus::Cancelled,
    ),
    ("POSTONLY CANCELED", OrderStatus::Cancelled),
    ("FILLORKILL CANCELED", OrderStatus::Cancelled),
    ("IOC CANCELED", OrderStatus::Cancelled),
    (
        "RSN_DUST (amount is less than 0.00000001)",
        OrderStatus::Cancelled,
    ),
    ("RSN_PAUSE (trading is paused)", OrderStatus::Cancelled),
    ("SOMETHING NEW", OrderStatus::Unknown),
];

/// The order of a request, by the documentation of the order routes.
fn read_order(request: &Request) -> Result<WireOrder, String> {
    let body = request.json();
    let kind = body["type"].as_str().ok_or("no type")?;
    let kind = kind.strip_prefix("EXCHANGE ").unwrap_or(kind);
    let amount = body["amount"].as_str().ok_or("the amount is not text")?;
    let amount = common::d(amount);
    let cid = body["cid"].as_i64().ok_or("the cid is not a number")?;
    // A client order id has 45 bits.
    if !(0..1 << 45).contains(&cid) {
        return Err(format!("the cid {cid} is out of range"));
    }
    let price = body["price"].as_str().map(common::d);
    Ok(WireOrder {
        symbol: body["symbol"].as_str().ok_or("no symbol")?.to_owned(),
        side: match amount.is_sign_negative() {
            true => OrderSide::Sell,
            false => OrderSide::Buy,
        },
        market: kind == "MARKET",
        amount: WireAmount::Base(amount.abs()),
        price,
        reduce_only: body["flags"].as_i64().unwrap_or(0) & 1024 != 0,
        position: None,
        client_order_id: Some(cid.to_string()),
    })
}

fn sign_in(message: &Value, credentials: &Credentials) -> Result<Heard, String> {
    let text = |name: &str| message[name].as_str().unwrap_or_default().to_owned();
    let key = credentials.api_key.expose();
    let nonce = message["authNonce"].as_i64().ok_or("no nonce")?;
    let payload = format!("AUTH{nonce}");
    let signed = common::hmac384(credentials.api_secret.expose(), &payload);
    if text("apiKey") != key || text("authPayload") != payload || text("authSig") != signed {
        return Err("the sign-in does not match".into());
    }
    if message.get("dms").is_some() {
        return Err("orders must not be cancelled with the connection".into());
    }
    Ok(Heard::SignIn {
        accepted: json!({"event": "auth", "status": "OK", "chanId": 0, "userId": 1}),
        refused: json!({
            "event": "auth", "status": "FAILED", "chanId": 0, "code": 10100,
            "msg": format!("apikey: invalid {key}"),
        }),
    })
}

/// A frame of the account channel, `[0, operation, null, body]`.
fn read_message(message: &Value, credentials: &Credentials) -> Result<Heard, String> {
    if message["event"] == "auth" {
        return sign_in(message, credentials);
    }
    if message["event"] == "ping" {
        return Ok(Heard::Other(Some(
            json!({"event": "pong", "cid": message["cid"]}),
        )));
    }
    let (method, path) = match message[1].as_str() {
        Some("on") => CREATE,
        Some("ou") => AMEND,
        Some("oc") => CANCEL,
        Some("oc_multi") => ("POST", "/v2/auth/w/order/cancel/multi"),
        other => return Err(format!("the operation is {other:?}")),
    };
    if message[0] != 0 || !message[3].is_object() {
        return Err("not an order of the account channel".into());
    }
    Ok(Heard::Order(Request::from_socket(
        method,
        path,
        &message[3],
    )))
}

/// What the account channel says about a request: a notification, and after a
/// success the event of the order.
fn answer(asked: &Value, _: u16, body: &Value) -> Vec<Value> {
    let operation = asked[1].as_str().unwrap_or_default();
    let request = format!("{operation}-req");
    if body[0] == "error" {
        let mut row = vec![Value::Null; 32];
        row[0] = asked[3]["id"].clone();
        row[2] = asked[3]["cid"].clone();
        let code = body[1].as_i64().unwrap_or_default();
        let message = body[2].as_str().unwrap_or_default();
        let failure = common::failure(&request, json!(row), code, message);
        return vec![json!([0, "n", failure])];
    }
    if body[6].is_null() {
        return Vec::new();
    }
    let row = match body[4][0].is_array() {
        true => body[4][0].clone(),
        false => body[4].clone(),
    };
    let mut note = body.clone();
    note[1] = json!(request);
    note[4] = row.clone();
    let mut frames = vec![json!([0, "n", note])];
    if body[6] == "SUCCESS" && operation != "oc_multi" {
        frames.push(json!([0, operation, row]));
    }
    frames
}

const SOCKET: SocketSubject = SocketSubject {
    greeting: Some(|| json!({"event": "info", "version": 2, "platform": {"status": 1}})),
    read: read_message,
    answer,
    rate_limited: |asked| {
        let request = format!("{}-req", asked[1].as_str().unwrap_or_default());
        let mut row = vec![Value::Null; 32];
        row[2] = asked[3]["cid"].clone();
        let failure = common::failure(&request, json!(row), 11010, "ERR_RATE_LIMIT");
        vec![json!([0, "n", failure])]
    },
    edits: true,
};

fn cancelled(row: Value) -> Answer {
    Answer::json(note("oc-req", row))
}

fn mount_status(server: &MockHttp, symbol: &'static str, status: &str) {
    let kind = match symbol {
        SPOT_NATIVE => "EXCHANGE LIMIT",
        _ => "LIMIT",
    };
    let row = Row {
        symbol,
        kind,
        status: status.to_owned(),
        ..Row::default()
    };
    let open = status.starts_with("ACTIVE") || status.starts_with("PARTIALLY");
    let rows = |listed: bool| match listed {
        true => Answer::json(json!([row.json()])),
        false => Answer::json(json!([])),
    };
    let path = format!("/v2/auth/r/orders/{symbol}");
    server.on("POST", &path, rows(open));
    server.on("POST", &format!("{path}/hist"), rows(!open));
    server.on(CANCEL.0, CANCEL.1, cancelled(row.json()));
}

fn swap() -> Subject {
    Subject {
        market: MarketType::Swap,
        build: |config| Ok(Arc::new(BitfinexTrader::with_config(config)?)),
        testnet: true,
        credentials,
        mount: |server| mount(server, MarketType::Swap),
        symbol: common::SWAP,
        native: SWAP_NATIVE,
        quantity: "0.05",
        price: "47001",
        order: CREATE,
        read_order,
        accepted,
        refused: (
            || error(10001, "Invalid order: not enough exchange balance"),
            ErrorKind::InsufficientFunds,
            "10001",
        ),
        cancel: CANCEL,
        cancel_unknown: || error(10020, "Order not found."),
        cancel_requests: 1,
        edit: Some(EditSubject {
            mount: |server| {
                let row = Row {
                    price: "47002",
                    ..Row::default()
                };
                server.on(AMEND.0, AMEND.1, Answer::json(note("ou-req", row.json())));
                server.on(CANCEL.0, CANCEL.1, cancelled(row.json()));
            },
            id: "7310042",
        }),
        hedged: None,
        mount_order: |server, status| mount_status(server, SWAP_NATIVE, status),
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
        native: SPOT_NATIVE,
        mount_order: |server, status| mount_status(server, SPOT_NATIVE, status),
        ..swap()
    }
}

#[tokio::test]
async fn the_swap_adapter_passes_the_checks() {
    check(&swap()).await;
}

#[tokio::test]
async fn the_spot_adapter_passes_the_checks() {
    check(&spot()).await;
}
