//! The checks that every adapter has to pass.

mod common;

use common::{mount, order, payload, refused, signature};
use serde_json::{json, Value};
use std::sync::Arc;
use tradersdk_core::exchange::{ErrorKind, MarketType, OrderSide, OrderStatus};
use tradersdk_core::Credentials;
use tradersdk_gemini::GeminiTrader;
use tradersdk_testkit::{
    credentials, failures, Answer, Heard, MockHttp, Request, SocketSubject, Subject, WireAmount,
    WireOrder,
};

const CREATE: (&str, &str) = ("POST", "/v1/order/new");
const CANCEL: (&str, &str) = ("POST", "/v1/order/cancel");

/// The states the flags of an order can be in. Gemini has no status text.
const STATUSES: &[(&str, OrderStatus)] = &[
    ("live", OrderStatus::New),
    ("cancelled", OrderStatus::Cancelled),
    ("live,cancelled", OrderStatus::Unknown),
    ("closed", OrderStatus::Unknown),
];

/// An order as `/v1/order/new` or `order.place` reads it.
fn read_order(request: &Request) -> Result<WireOrder, String> {
    let body = if request.socket {
        request.json()
    } else {
        payload(request)
    };
    let text = |name: &str| body[name].as_str();
    let number = |name: &str| text(name).and_then(|value| value.parse().ok());
    let side = match text("side") {
        Some("BUY" | "buy") => OrderSide::Buy,
        Some("SELL" | "sell") => OrderSide::Sell,
        other => return Err(format!("the side is {other:?}")),
    };
    let market = match text("type") {
        Some("MARKET") => true,
        Some("LIMIT" | "exchange limit") => false,
        other => return Err(format!("the type is {other:?}")),
    };
    let (size, id) = if request.socket {
        if !matches!(text("timeInForce"), Some("GTC" | "IOC" | "FOK" | "MOC")) {
            return Err("no time in force".into());
        }
        (number("quantity"), "clientOrderId")
    } else {
        (number("amount"), "client_order_id")
    };
    Ok(WireOrder {
        symbol: text("symbol").ok_or("no symbol")?.to_uppercase(),
        side,
        market,
        amount: WireAmount::Base(size.ok_or("no size")?),
        price: number("price"),
        reduce_only: false,
        position: None,
        client_order_id: text(id).map(str::to_owned),
    })
}

/// A message as the documentation of the WebSocket API reads it.
fn read_message(message: &Value, _credentials: &Credentials) -> Result<Heard, String> {
    let (method, path) = match message["method"].as_str() {
        Some("order.place") => CREATE,
        Some("order.cancel") => CANCEL,
        other => return Err(format!("the method is {other:?}")),
    };
    if message["id"].as_str().is_none_or(str::is_empty) {
        return Err("no id".into());
    }
    let order = &message["params"];
    Ok(Heard::Order(Request::from_socket(method, path, order)))
}

/// The answer of the socket to what the HTTP mock says.
fn answer(asked: &Value, status: u16, body: &Value) -> Vec<Value> {
    let id = &asked["id"];
    let message = if status == 200 {
        let result = match body["order_id"].as_str() {
            Some(order_id) => json!({"orderId": order_id, "status": "NEW"}),
            None => body.clone(),
        };
        json!({"id": id, "status": 200, "result": result})
    } else {
        let code = match body["reason"].as_str() {
            Some("OrderNotFound") => -2013,
            _ => -2010,
        };
        let msg = &body["message"];
        json!({"id": id, "status": 400, "error": {"code": code, "msg": msg}})
    };
    vec![message]
}

fn rate_limited(asked: &Value) -> Vec<Value> {
    let error = json!({"code": -1003, "msg": "Too many requests"});
    vec![json!({"id": asked["id"], "status": 429, "error": error})]
}

/// The connection is signed in its handshake, which the bridge does not show;
/// `trading.rs` checks it.
const SOCKET: SocketSubject = SocketSubject {
    greeting: None,
    read: read_message,
    answer,
    rate_limited,
    edits: false,
};

/// The order 7310043 is the one that was placed with that client id.
fn mount_all(server: &MockHttp, market: MarketType) {
    mount(server, market);
    let symbol = match market {
        MarketType::Spot => "btcusd",
        MarketType::Swap => "btcgusdperp",
    };
    server.on_fn("POST", "/v1/order/status", move |request| {
        match payload(request)["client_order_id"].as_str() {
            Some("7310043") => Answer::json(order(7_310_043, symbol)),
            _ => refused(404, "OrderNotFound"),
        }
    });
}

fn mount_spot(server: &MockHttp) {
    mount_all(server, MarketType::Spot);
}

fn mount_swap(server: &MockHttp) {
    mount_all(server, MarketType::Swap);
}

fn mount_order(server: &MockHttp, status: &str, symbol: &str) {
    let mut row = order(7_310_042, symbol);
    row["is_live"] = json!(status.contains("live"));
    row["is_cancelled"] = json!(status.contains("cancelled"));
    server.on("POST", "/v1/order/status", Answer::json(row));
}

fn subject(market: MarketType) -> Subject {
    let spot = market == MarketType::Spot;
    Subject {
        market,
        build: |config| Ok(Arc::new(GeminiTrader::with_config(config)?)),
        testnet: true,
        credentials,
        mount: if spot { mount_spot } else { mount_swap },
        symbol: if spot { common::SPOT } else { common::SWAP },
        native: if spot { "BTCUSD" } else { "BTCGUSDPERP" },
        quantity: "0.05",
        price: if spot { "47000.01" } else { "47000.5" },
        order: CREATE,
        read_order,
        accepted: |request| {
            let symbol = payload_of(request)["symbol"].clone();
            let symbol = symbol.as_str().unwrap_or_default().to_lowercase();
            Answer::json(order(7_310_042, &symbol))
        },
        refused: (
            || refused(406, "InsufficientFunds"),
            ErrorKind::InsufficientFunds,
            "-2010",
        ),
        cancel: CANCEL,
        cancel_unknown: || refused(404, "OrderNotFound"),
        cancel_requests: 1,
        edit: None,
        hedged: None,
        mount_order: if spot {
            |server, status| mount_order(server, status, "btcusd")
        } else {
            |server, status| mount_order(server, status, "btcgusdperp")
        },
        statuses: STATUSES,
        signature,
        socket: Some(SOCKET),
    }
}

fn payload_of(request: &Request) -> Value {
    if request.socket {
        request.json()
    } else {
        payload(request)
    }
}

/// The checks that cannot pass here, and why. Every other check has to.
///
/// The HTTP way: Gemini takes a market order over its WebSocket only, so the
/// checks that place one have nothing to look at (`trading.rs` does their work
/// with limit orders), and the parameters of a signed request travel in a header,
/// where the check of a cancellation does not look (`trading.rs` reads them).
/// Both ways: Gemini has no reduce-only order.
fn expected(market: MarketType) -> Vec<&'static str> {
    let mut names = vec![
        "market_orders_arrive_as_asked",
        "a_refusal_is_reported",
        "a_lost_order_is_unknown_and_not_repeated",
        "a_given_client_id_is_sent_or_refused",
        "a_rate_limit_is_reported",
        "cancels_name_the_order",
        "nothing_secret_is_logged",
    ];
    if market == MarketType::Spot {
        names.insert(1, "a_spot_buy_can_be_sized_in_quote");
    } else {
        names.insert(1, "reducing_orders_say_so");
        names.push("reducing_orders_say_so over WebSocket");
    }
    names
}

async fn check_except_the_known(market: MarketType) {
    let failed = failures(&subject(market)).await;
    let names: Vec<&str> = failed
        .iter()
        .map(|line| line.split(':').next().unwrap_or_default())
        .collect();
    assert_eq!(names, expected(market), "{}", failed.join("\n"));
}

#[tokio::test]
async fn spot() {
    check_except_the_known(MarketType::Spot).await;
}

#[tokio::test]
async fn swap() {
    check_except_the_known(MarketType::Swap).await;
}
