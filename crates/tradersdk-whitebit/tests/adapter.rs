//! The checks that every adapter has to pass.

mod common;

use common::{mount, order, refused, signature, HISTORY, OPEN, TOKEN};
use serde_json::{json, Value};
use std::sync::Arc;
use tradersdk_core::exchange::{ErrorKind, MarketType, OrderSide, OrderStatus, PositionSide};
use tradersdk_core::Credentials;
use tradersdk_testkit::{
    check, credentials, Answer, EditSubject, Heard, HedgeSubject, Request, SocketSubject, Subject,
    WireAmount, WireOrder,
};
use tradersdk_whitebit::WhitebitTrader;

const CANCEL: (&str, &str) = ("POST", "/api/v4/order/cancel");
const MODIFY: (&str, &str) = ("POST", "/api/v4/order/modify");

/// Every status of the documentation, and one that WhiteBIT does not have yet.
const STATUSES: &[(&str, OrderStatus)] = &[
    ("OPEN", OrderStatus::New),
    ("PARTIALLY_FILLED", OrderStatus::PartiallyFilled),
    ("FILLED", OrderStatus::Filled),
    ("CANCELED", OrderStatus::Cancelled),
    ("CANCELED_STP", OrderStatus::Cancelled),
    ("CANCELED_TAKER_BAND", OrderStatus::Cancelled),
    ("CANCELED_RPI", OrderStatus::Cancelled),
    ("AUTO_CANCELED_REDUCE_ONLY", OrderStatus::Cancelled),
    ("AUTO_CANCELED_LIQUIDATION", OrderStatus::Cancelled),
    ("DELISTING", OrderStatus::Cancelled),
    ("TELEPORTED", OrderStatus::Unknown),
];

/// The methods of the order connection and the REST paths that do the same.
const METHODS: &[(&str, &str)] = &[
    (
        "collateral_order_limit_place",
        "/api/v4/order/collateral/limit",
    ),
    (
        "collateral_order_market_place",
        "/api/v4/order/collateral/market",
    ),
    (
        "collateral_order_stop_limit_place",
        "/api/v4/order/collateral/stop-limit",
    ),
    (
        "collateral_order_stop_market_place",
        "/api/v4/order/collateral/trigger-market",
    ),
    ("order_limit_place", "/api/v4/order/new"),
    ("order_stop_limit_place", "/api/v4/order/stop_limit"),
    ("order_market_stock_place", "/api/v4/order/stock_market"),
    ("order_market_place", "/api/v4/order/market"),
    ("order_stop_market_place", "/api/v4/order/stop_market"),
    ("order_modify", "/api/v4/order/modify"),
    ("order_cancel", "/api/v4/order/cancel"),
];

/// An order as the documentation reads it, over REST or over the connection.
fn read_order(request: &Request) -> Result<WireOrder, String> {
    let body = request.json();
    let text = |names: [&str; 2]| names.iter().find_map(|name| body[*name].as_str());
    let number = |name: &str| body[name].as_str().and_then(|value| value.parse().ok());
    let flag = |names: [&str; 2]| names.iter().any(|name| body[*name] == true);
    // The path, or the method, says what kind of order it is.
    let path = request.path.as_str();
    let spot = !path.contains("/collateral/");
    let market = !path.ends_with("/limit") && !path.ends_with("/new") && !path.ends_with("_limit");
    let side = match body["side"].as_str() {
        Some("buy") => OrderSide::Buy,
        Some("sell") => OrderSide::Sell,
        other => return Err(format!("the side is {other:?}")),
    };
    let size = number("amount").ok_or("no size")?;
    let in_money = spot
        && market
        && side == OrderSide::Buy
        && (path.ends_with("/market") || path.ends_with("/stop_market"));
    Ok(WireOrder {
        symbol: body["market"].as_str().ok_or("no market")?.into(),
        side,
        market,
        amount: match in_money {
            true => WireAmount::Quote(size),
            false => WireAmount::Base(size),
        },
        price: number("price"),
        reduce_only: flag(["reduceOnly", "reduce_only"]),
        position: match text(["positionSide", "position_side"]) {
            None => None,
            Some("LONG") => Some(PositionSide::Long),
            Some("SHORT") => Some(PositionSide::Short),
            other => return Err(format!("the position is {other:?}")),
        },
        client_order_id: text(["clientOrderId", "client_order_id"]).map(str::to_string),
    })
}

/// A message as the documentation of the private WebSocket reads it.
fn read_message(message: &Value, credentials: &Credentials) -> Result<Heard, String> {
    if !message["id"].is_u64() {
        return Err("the request id is not a number".into());
    }
    let answer = |result: Value, error: Value| json!({"id": message["id"], "result": result, "error": error});
    let done = json!({"status": "success"});
    let method = match message["method"].as_str() {
        Some("ping") => return Ok(Heard::Other(Some(answer(json!("pong"), Value::Null)))),
        Some("authorize") => {
            if message["params"] != json!([TOKEN, "public"]) {
                return Err("another token".into());
            }
            let key = credentials.api_key.expose();
            let error = json!({"code": 6, "message": format!("authorization of {key} failed")});
            return Ok(Heard::SignIn {
                accepted: answer(done, Value::Null),
                refused: answer(Value::Null, error),
            });
        }
        Some("order_cancel_all") => "order_cancel_all",
        other => other.ok_or("no method")?,
    };
    let path = METHODS
        .iter()
        .find(|(name, _)| *name == method)
        .map(|(_, path)| *path)
        .ok_or_else(|| format!("the method is {method}"))?;
    match message["params"].as_array().map(Vec::as_slice) {
        Some([order]) => Ok(Heard::Order(Request::from_socket("POST", path, order))),
        _ => Err("not one order".into()),
    }
}

/// The answer of the HTTP API as a message.
fn answer(asked: &Value, status: u16, body: &Value) -> Vec<Value> {
    let refused = status >= 300 || body.get("success") == Some(&Value::Bool(false));
    let message = match refused {
        false => json!({"id": asked["id"], "result": body, "error": null}),
        true => {
            let code = body["code"].as_i64().unwrap_or(6);
            let text = body["message"].as_str().unwrap_or("order not found");
            json!({"id": asked["id"], "result": null, "error": {"code": code, "message": text}})
        }
    };
    vec![message]
}

const SOCKET: SocketSubject = SocketSubject {
    greeting: None,
    read: read_message,
    answer,
    rate_limited: |asked| {
        let error = json!({"code": 10_000, "message": "Too many requests"});
        vec![json!({"id": asked["id"], "result": null, "error": error})]
    },
    edits: true,
};

/// The answer to a placement: the order as the lists show it.
fn accepted(request: &Request) -> Answer {
    let body = request.json();
    let id = body["clientOrderId"]
        .as_str()
        .or_else(|| body["client_order_id"].as_str());
    let mut answer = order(7_310_042, "BTC_PERP", "OPEN");
    answer["market"] = body["market"].clone();
    answer["side"] = body["side"].clone();
    answer["clientOrderId"] = json!(id.unwrap_or_default());
    Answer::json(answer)
}

fn swap() -> Subject {
    Subject {
        market: MarketType::Swap,
        build: |config| Ok(Arc::new(WhitebitTrader::with_config(config)?)),
        testnet: false,
        credentials,
        mount,
        symbol: common::SWAP,
        native: "BTC_PERP",
        quantity: "0.05",
        price: "47000.1",
        order: ("POST", "/api/v4/order/collateral/*"),
        read_order,
        accepted,
        refused: (
            || refused(422, 10, "Not enough balance."),
            ErrorKind::InsufficientFunds,
            "10",
        ),
        cancel: CANCEL,
        cancel_unknown: || {
            let message = json!({"order_id": ["Unexecuted order was not found."]});
            Answer::json(json!({"success": false, "message": message})).with_status(422)
        },
        cancel_requests: 1,
        edit: Some(EditSubject {
            mount: |server| {
                let changed = order(7_310_099, "BTC_PERP", "OPEN");
                let mut changed = changed;
                changed["clientOrderId"] = json!("7310043");
                server.on(MODIFY.0, MODIFY.1, Answer::json(changed));
            },
            id: "7310099",
        }),
        mount_order: |server, status| {
            let row = order(7_310_042, "BTC_PERP", status);
            server.on("POST", OPEN, Answer::json(json!([row])));
            server.on("POST", HISTORY, Answer::json(json!({})));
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
        symbol: common::SPOT,
        native: "BTC_USDT",
        order: ("POST", "/api/v4/order/*"),
        mount_order: |server, status| {
            let row = order(7_310_042, "BTC_USDT", status);
            server.on("POST", OPEN, Answer::json(json!([row])));
            server.on("POST", HISTORY, Answer::json(json!({})));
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
