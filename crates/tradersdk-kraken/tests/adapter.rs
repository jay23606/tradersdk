//! The checks that every adapter has to pass.
//!
//! Kraken takes no contract order over HTTP with an ordinary key. The checks
//! that place one without the WebSocket therefore cannot pass for contracts;
//! the list of them is spelled out, so that nothing else hides among them.

mod common;

use common::{mount, ok, refused, signature};
use serde_json::{json, Value};
use std::sync::Arc;
use tradersdk_core::exchange::{ErrorKind, MarketType, OrderSide, OrderStatus};
use tradersdk_core::Credentials;
use tradersdk_kraken::KrakenTrader;
use tradersdk_testkit::{
    failures, Answer, EditSubject, Heard, Request, SocketSubject, Subject, WireAmount, WireOrder,
};

const ADD: (&str, &str) = ("POST", "/0/private/AddOrder");
const CANCEL: (&str, &str) = ("POST", "/0/private/CancelOrder");
const AMEND: (&str, &str) = ("POST", "/0/private/AmendOrder");

/// The statuses of an order, and one Kraken does not have.
const STATUSES: &[(&str, OrderStatus)] = &[
    ("pending", OrderStatus::Pending),
    ("open", OrderStatus::New),
    ("closed", OrderStatus::Filled),
    ("canceled", OrderStatus::Cancelled),
    ("expired", OrderStatus::Expired),
    ("teleported", OrderStatus::Unknown),
];

/// A row of `QueryOrders`.
fn order_row(status: &str) -> Value {
    json!({
        "status": status,
        "descr": {"pair": "XBTUSD", "type": "buy", "ordertype": "limit", "price": "47000.1", "price2": "0"},
        "vol": "0.05",
        "vol_exec": if status == "closed" { "0.05" } else { "0" },
        "opentm": 1_784_000_000.5,
        "price": "0",
        "fee": "0",
        "oflags": "fciq",
    })
}

/// An order as the documentation of `AddOrder` reads it, or that of
/// `add_order` for one that came over the WebSocket.
fn read_order(request: &Request) -> Result<WireOrder, String> {
    let body = request.socket.then(|| request.json());
    let field = |rest: &str, socket: &str| match &body {
        None => request.field(rest),
        Some(body) => match &body[socket] {
            Value::String(text) => Some(text.clone()),
            Value::Number(number) => Some(number.to_string()),
            _ => None,
        },
    };
    let number = |rest: &str, socket: &str| field(rest, socket).and_then(|text| text.parse().ok());
    let side = match field("type", "side").as_deref() {
        Some("buy") => OrderSide::Buy,
        Some("sell") => OrderSide::Sell,
        other => return Err(format!("the side is {other:?}")),
    };
    let market = match field("ordertype", "order_type").as_deref() {
        Some("market") => true,
        Some("limit") => false,
        other => return Err(format!("the type is {other:?}")),
    };
    let amount = match &body {
        Some(body) if !body["cash_order_qty"].is_null() => {
            WireAmount::Quote(number("", "cash_order_qty").ok_or("no size")?)
        }
        _ => {
            let size = number("volume", "order_qty").ok_or("no size")?;
            let in_quote = request
                .field("oflags")
                .is_some_and(|flags| flags.contains("viqc"));
            match in_quote {
                true => WireAmount::Quote(size),
                false => WireAmount::Base(size),
            }
        }
    };
    let reduce_only = body
        .as_ref()
        .is_some_and(|body| body["reduce_only"] == true);
    Ok(WireOrder {
        // One pair has one name over HTTP and another over the WebSocket.
        symbol: match field("pair", "symbol").ok_or("no symbol")? {
            name if name == "BTC/USD" && request.socket => "XBTUSD".into(),
            name => name,
        },
        side,
        market,
        amount,
        price: number("price", "limit_price"),
        reduce_only,
        position: None,
        client_order_id: field("cl_ord_id", "cl_ord_id"),
    })
}

fn data(channel: &str, data: Value) -> Value {
    json!({"channel": channel, "type": "snapshot", "data": data})
}

/// A message as the documentation of the WebSocket API reads it.
fn read_message(message: &Value, _: &Credentials) -> Result<Heard, String> {
    let params = &message["params"];
    let method = message["method"].as_str().ok_or("no method")?;
    if method == "ping" {
        return Ok(Heard::Other(Some(json!({"method": "pong"}))));
    }
    if params["token"] != common::TOKEN {
        return Err("no token".into());
    }
    if method == "subscribe" {
        // Nothing is held, and nothing is open.
        let answer = match params["channel"].as_str() {
            Some("executions") => data("executions", json!([])),
            Some("balances") => data("balances", json!([])),
            Some("margin") => data("margin", json!({})),
            Some("positions") => data("positions", json!({"futures": []})),
            other => return Err(format!("the channel is {other:?}")),
        };
        return Ok(Heard::Other(Some(answer)));
    }
    let spot = params["asset_class"].is_null();
    let path = match method {
        "add_order" if spot => ADD.1,
        "amend_order" if spot => AMEND.1,
        "cancel_order" if spot => CANCEL.1,
        "add_order" => CONTRACT_ADD.1,
        "amend_order" => "/contracts/amend_order",
        "cancel_order" => "/contracts/cancel_order",
        "cancel_all" => "/0/private/CancelAll",
        "set_preference" => "/set_preference",
        other => return Err(format!("the method is {other:?}")),
    };
    if message["req_id"].as_u64().is_none() {
        return Err("the id of the request is not a number".into());
    }
    Ok(Heard::Order(Request::from_socket("POST", path, params)))
}

/// The answer of the HTTP API as the answer to a WebSocket request.
fn answer(asked: &Value, _: u16, body: &Value) -> Vec<Value> {
    let mut message = json!({
        "method": asked["method"],
        "req_id": asked["req_id"],
        "time_in": "2026-12-24T19:00:00.000001Z",
        "time_out": "2026-12-24T19:00:00.000002Z",
    });
    let error = body["error"].as_array().and_then(|errors| errors.first());
    match error {
        Some(error) => {
            message["success"] = json!(false);
            message["error"] = error.clone();
        }
        None => {
            message["success"] = json!(true);
            let result = &body["result"];
            if !result.is_null() {
                message["result"] = json!({
                    "order_id": result["txid"][0],
                    "cl_ord_id": asked["params"]["cl_ord_id"],
                });
            }
        }
    }
    vec![message]
}

const SOCKET: SocketSubject = SocketSubject {
    greeting: None,
    read: read_message,
    answer,
    rate_limited: |asked| {
        vec![json!({
            "method": asked["method"],
            "req_id": asked["req_id"],
            "success": false,
            "error": "EOrder:Rate limit exceeded",
        })]
    },
    edits: true,
};

fn accepted(request: &Request) -> Answer {
    let id = request.field("cl_ord_id");
    ok(json!({"txid": ["7310042"], "descr": {"order": "as asked"}, "cl_ord_id": id}))
}

fn spot() -> Subject {
    Subject {
        market: MarketType::Spot,
        build: |config| Ok(Arc::new(KrakenTrader::with_config(config)?)),
        testnet: false,
        credentials: common::credentials,
        mount: |server| mount(server, MarketType::Spot),
        symbol: common::SPOT,
        native: "XBTUSD",
        quantity: "0.05",
        price: "47000.1",
        order: ADD,
        read_order,
        accepted,
        refused: (
            || refused("EOrder:Insufficient funds"),
            ErrorKind::InsufficientFunds,
            "EOrder:Insufficient funds",
        ),
        cancel: CANCEL,
        cancel_unknown: || refused("EOrder:Unknown order"),
        cancel_requests: 1,
        edit: Some(EditSubject {
            mount: |server| {
                server.on(AMEND.0, AMEND.1, ok(json!({"amend_id": "TXUVSQ"})));
                let row = json!({"7310042": order_row("open")});
                server.on(
                    "POST",
                    "/0/private/OpenOrders",
                    ok(json!({"open": row.clone()})),
                );
            },
            id: "7310042",
        }),
        mount_order: |server, status| {
            let rows = json!({"7310042": order_row(status)});
            server.on("POST", "/0/private/QueryOrders", ok(rows));
        },
        statuses: STATUSES,
        hedged: None,
        signature,
        socket: Some(SOCKET),
    }
}

/// There is no such path on Kraken: contract orders exist on the WebSocket only.
const CONTRACT_ADD: (&str, &str) = ("POST", "/contracts/add_order");

fn contracts() -> Subject {
    Subject {
        market: MarketType::Swap,
        mount: |server| mount(server, MarketType::Swap),
        symbol: common::SWAP,
        native: common::PERP,
        // The tick of this contract is 1.
        price: "47000",
        order: CONTRACT_ADD,
        cancel: ("POST", "/contracts/cancel_order"),
        edit: Some(EditSubject {
            mount: |server| {
                let done = ok(json!({"amend_id": "TTW6PD"}));
                server.on("POST", "/contracts/amend_order", done);
            },
            id: "7310042",
        }),
        ..spot()
    }
}

#[tokio::test]
async fn perpetuals_pass_over_the_websocket() {
    let failed = failures(&contracts()).await;
    let (over_socket, over_http): (Vec<_>, Vec<_>) = failed
        .into_iter()
        .partition(|line| line.split(':').next().unwrap().ends_with("over WebSocket"));
    // Balances, positions and orders of contracts are read over a connection
    // of their own, which the check counts as a second order socket, and whose
    // token is read by a POST, which it counts as an order sent over HTTP.
    let expected = [
        "reads_open_no_order_socket over WebSocket",
        "an_edited_order_can_be_cancelled over WebSocket: POST /0/private/GetWebSocketsToken",
    ];
    let other: Vec<_> = over_socket
        .iter()
        .filter(|line| !expected.iter().any(|name| line.starts_with(name)))
        .collect();
    assert!(other.is_empty(), "{other:#?}");
    let failed: Vec<_> = over_http
        .iter()
        .map(|line| line.split(':').next().unwrap())
        .collect();
    assert_eq!(failed, NEED_A_REST_ORDER, "{over_http:#?}");
}

/// Without a WebSocket a contract order is not sent, so these cannot pass.
const NEED_A_REST_ORDER: &[&str] = &[
    "market_orders_arrive_as_asked",
    "limit_orders_arrive_as_asked",
    "sizes_and_prices_are_rounded",
    "reducing_orders_say_so",
    "a_refusal_is_reported",
    "a_lost_order_is_unknown_and_not_repeated",
    "a_given_client_id_is_sent_or_refused",
    "a_rate_limit_is_reported",
    "cancels_name_the_order",
    "an_edited_order_can_be_cancelled",
    "statuses_are_understood",
    "requests_are_signed",
    "nothing_secret_is_logged",
];

/// Every read of Kraken is a signed POST, which the check takes for an order
/// that went past the open WebSocket. A change by client id reads the order's
/// exchange id, as the answer does not name it.
const READ_BY_POST: &str = "an_edited_order_can_be_cancelled over WebSocket: \
     POST /0/private/OpenOrders went over HTTP although the order WebSocket is open";

#[tokio::test]
async fn spot_passes() {
    assert_eq!(failures(&spot()).await, [READ_BY_POST]);
}
