//! The checks that every adapter has to pass.

mod common;

use std::sync::Arc;

use common::{found, keys, mount, mount_with, resting, row, signature, statuses};
use serde_json::{json, Value};
use tradersdk_core::exchange::{ErrorKind, MarketType, OrderSide, OrderStatus};
use tradersdk_core::Credentials;
use tradersdk_hyperliquid::HyperliquidTrader;
use tradersdk_testkit::{
    check, EditSubject, Heard, Request, SocketSubject, Subject, WireAmount, WireOrder,
};

const EXCHANGE: (&str, &str) = ("POST", "/exchange");

const STATUSES: &[(&str, OrderStatus)] = &[
    ("open", OrderStatus::New),
    ("filled", OrderStatus::Filled),
    ("triggered", OrderStatus::New),
    ("canceled", OrderStatus::Cancelled),
    ("marginCanceled", OrderStatus::Cancelled),
    ("reduceOnlyCanceled", OrderStatus::Cancelled),
    ("selfTradeCanceled", OrderStatus::Cancelled),
    ("siblingFilledCanceled", OrderStatus::Cancelled),
    ("scheduledCancel", OrderStatus::Cancelled),
    ("rejected", OrderStatus::Rejected),
    ("tickRejected", OrderStatus::Rejected),
    ("minTradeNtlRejected", OrderStatus::Rejected),
    ("teleported", OrderStatus::Unknown),
];

/// An order as the documentation of the exchange endpoint reads it.
fn read_order(request: &Request) -> Result<WireOrder, String> {
    let body = request.json();
    let action = &body["action"];
    if action["type"] != "order" || action["grouping"] != "na" {
        return Err(format!("not a single order: {action}"));
    }
    let order = &action["orders"][0];
    let symbol = match order["a"].as_u64() {
        Some(0) => "BTC",
        Some(10_000) => "PURR/USDC",
        other => return Err(format!("the asset is {other:?}")),
    };
    let number = |name: &str| order[name].as_str().and_then(|text| text.parse().ok());
    // A market order is an immediate one with a bound on its price.
    let market = order["t"]["limit"]["tif"] == "Ioc";
    Ok(WireOrder {
        symbol: symbol.into(),
        side: match order["b"].as_bool() {
            Some(true) => OrderSide::Buy,
            Some(false) => OrderSide::Sell,
            None => return Err("no side".into()),
        },
        market,
        amount: WireAmount::Base(number("s").ok_or("no size")?),
        price: number("p").filter(|_| !market),
        reduce_only: order["r"] == true,
        position: None,
        client_order_id: order["c"].as_str().map(str::to_owned),
    })
}

/// A message as the documentation of the post requests reads it.
fn read_message(message: &Value, _: &Credentials) -> Result<Heard, String> {
    match message["method"].as_str() {
        Some("ping") => Ok(Heard::Other(Some(json!({ "channel": "pong" })))),
        Some("post") => {
            if message["id"].as_u64().is_none() {
                return Err("a post without a number".into());
            }
            let path = match message["request"]["type"].as_str() {
                Some("action") => EXCHANGE.1,
                Some("info") => "/info",
                other => return Err(format!("a post of {other:?}")),
            };
            let payload = &message["request"]["payload"];
            Ok(Heard::Order(Request::from_socket("POST", path, payload)))
        }
        other => Err(format!("the method is {other:?}")),
    }
}

fn posted(asked: &Value, response: Value) -> Value {
    json!({ "channel": "post", "data": { "id": asked["id"], "response": response } })
}

const SOCKET: SocketSubject = SocketSubject {
    greeting: None,
    read: read_message,
    answer: |asked, status, body| {
        let request = &asked["request"];
        let response = match status {
            200 if request["type"] == "info" => json!({
                "type": "info",
                "payload": { "type": request["payload"]["type"], "data": body },
            }),
            200 => json!({ "type": "action", "payload": body }),
            _ => json!({ "type": "error", "payload": format!("{status} {body}") }),
        };
        vec![posted(asked, response)]
    },
    rate_limited: |asked| {
        let response = json!({ "type": "error", "payload": "429 Too Many Requests" });
        vec![posted(asked, response)]
    },
    edits: true,
};

fn swap() -> Subject {
    Subject {
        market: MarketType::Swap,
        build: |config| Ok(Arc::new(HyperliquidTrader::with_config(config)?)),
        testnet: true,
        credentials: keys,
        mount,
        symbol: common::SWAP,
        native: "BTC",
        quantity: "0.05",
        price: "47000",
        order: EXCHANGE,
        read_order,
        accepted: |_| resting(7_310_042),
        refused: (
            || {
                let why = "Insufficient margin to place order. asset=0";
                statuses("order", json!([{ "error": why }]))
            },
            ErrorKind::InsufficientFunds,
            "error",
        ),
        cancel: EXCHANGE,
        cancel_unknown: || {
            let why = "Order was never placed, already canceled, or filled. asset=0";
            statuses("cancel", json!([{ "error": why }]))
        },
        cancel_requests: 1,
        edit: Some(EditSubject {
            mount: |server| server.on(EXCHANGE.0, EXCHANGE.1, resting(7_310_099)),
            id: "7310099",
        }),
        mount_order: |server, status| {
            let order = row(7_310_042, "BTC", "0.05", "0.05");
            mount_with(server, vec![("orderStatus", found(order, status))]);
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
        symbol: common::SPOT,
        native: "PURR/USDC",
        quantity: "200",
        price: "0.075",
        mount_order: |server, status| {
            let order = row(7_310_042, "PURR/USDC", "200", "200");
            mount_with(server, vec![("orderStatus", found(order, status))]);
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
