//! The checks that every adapter has to pass.

mod common;

use common::{done, mount, ok, order, refused_row, signature, ORDER};
use serde_json::{json, Value};
use std::sync::Arc;
use tradersdk_core::exchange::{ErrorKind, MarketType, OrderSide, OrderStatus, PositionSide};
use tradersdk_core::utils::{hmac_sign_base64, timestamp_ms};
use tradersdk_core::Credentials;
use tradersdk_okx::OkxTrader;
use tradersdk_testkit::{
    check, credentials, EditSubject, Heard, HedgeSubject, Request, SocketSubject, Subject,
    WireAmount, WireOrder,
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

/// The number of BTC-USDT in the recorded instruments.
const SPOT_CODE: u64 = 3;

/// A message as the documentation of the private WebSocket reads it.
fn read_message(message: &Value, credentials: &Credentials) -> Result<Heard, String> {
    let (method, path, allowed): (_, _, &[&str]) = match message["op"].as_str() {
        Some("login") => return read_sign_in(message, credentials),
        Some("subscribe") => {
            let positions = json!([{"channel": "positions", "instType": "SWAP"}]);
            if message["args"] != positions {
                return Err("the channel is not positions".into());
            }
            let answer = json!({"event": "subscribe", "arg": positions[0], "connId": "a4d3ae55"});
            return Ok(Heard::Other(Some(answer)));
        }
        Some("order") => (
            "POST",
            ORDER,
            &[
                "instIdCode",
                "tdMode",
                "clOrdId",
                "side",
                "posSide",
                "ordType",
                "sz",
                "px",
                "reduceOnly",
                "tgtCcy",
                "banAmend",
            ],
        ),
        Some("amend-order") => (
            "POST",
            "/api/v5/trade/amend-order",
            &["instIdCode", "ordId", "clOrdId", "newSz", "newPx"],
        ),
        Some("cancel-order") => (CANCEL.0, CANCEL.1, &["instIdCode", "ordId", "clOrdId"]),
        other => return Err(format!("the operation is {other:?}")),
    };
    let id = message["id"].as_str().unwrap_or_default();
    if !(1..=32).contains(&id.len()) || !id.bytes().all(|byte| byte.is_ascii_alphanumeric()) {
        return Err(format!("the id is {id:?}"));
    }
    if message.as_object().is_none_or(|fields| fields.len() != 3) {
        return Err("fields besides id, op and args".into());
    }
    let Some([order]) = message["args"].as_array().map(Vec::as_slice) else {
        return Err("not one order".into());
    };
    let Some(fields) = order.as_object() else {
        return Err("the order is not an object".into());
    };
    for (name, value) in fields {
        if !allowed.contains(&name.as_str()) {
            return Err(format!("unknown field {name}"));
        }
        let typed = match name.as_str() {
            "instIdCode" => value.is_u64(),
            "reduceOnly" | "banAmend" => value.is_boolean(),
            _ => value.is_string(),
        };
        if !typed {
            return Err(format!("{name} has the wrong type"));
        }
    }
    // The numbers of the recorded instruments.
    let symbol = match order["instIdCode"].as_u64() {
        Some(10459) => "BTC-USDT-SWAP",
        Some(SPOT_CODE) => "BTC-USDT",
        other => return Err(format!("the instrument is {other:?}")),
    };
    let mut order = order.clone();
    order["instId"] = json!(symbol);
    Ok(Heard::Order(Request::from_socket(method, path, &order)))
}

fn read_sign_in(message: &Value, credentials: &Credentials) -> Result<Heard, String> {
    let Some([login]) = message["args"].as_array().map(Vec::as_slice) else {
        return Err("not one account".into());
    };
    let time = login["timestamp"].as_str().ok_or("no time")?;
    let seconds: i64 = time.parse().map_err(|_| "the time is not a number")?;
    if (timestamp_ms() / 1_000 - seconds).abs() > 30 {
        return Err("the sign-in has expired".into());
    }
    let key = credentials.api_key.expose();
    let passphrase = credentials
        .passphrase
        .as_ref()
        .map(|secret| secret.expose());
    let text = format!("{time}GET/users/self/verify");
    if login["apiKey"] != key
        || login["passphrase"].as_str() != passphrase
        || login["sign"] != hmac_sign_base64(credentials.api_secret.expose(), &text)
    {
        return Err("the signature does not match".into());
    }
    Ok(Heard::SignIn {
        accepted: json!({"event": "login", "code": "0", "msg": "", "connId": "a4d3ae55"}),
        refused: json!({
            "event": "error", "code": "60005",
            "msg": format!("Invalid apiKey {key}"), "connId": "a4d3ae55",
        }),
    })
}

/// The answer of the HTTP API as a message.
fn answer(asked: &Value, body: &Value) -> Value {
    json!({
        "id": asked["id"], "op": asked["op"], "data": body["data"],
        "code": body["code"], "msg": body["msg"],
        "inTime": "1695190491421339", "outTime": "1695190491423240",
    })
}

const SOCKET: SocketSubject = SocketSubject {
    greeting: None,
    read: read_message,
    answer: |asked, _, body| vec![answer(asked, body)],
    rate_limited: |asked| {
        let body = json!({"code": "60014", "msg": "Requests too frequent", "data": []});
        vec![answer(asked, &body)]
    },
    edits: true,
};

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
        socket: Some(SOCKET),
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
