//! The checks that every adapter has to pass.

mod common;

use common::{credentials, futures_order, mount, ok, refused, signature, spot_order};
use serde_json::{json, Value};
use std::sync::Arc;
use tradersdk_core::exchange::{ErrorKind, MarketType, OrderSide, OrderStatus, PositionSide};
use tradersdk_core::utils::hmac_sign_base64;
use tradersdk_core::Credentials;
use tradersdk_kucoin::KucoinTrader;
use tradersdk_testkit::{
    check, EditSubject, Heard, HedgeSubject, Request, SocketSubject, Subject, WireAmount, WireOrder,
};

/// An order as the documentation of both order calls reads it.
fn read_order(request: &Request) -> Result<WireOrder, String> {
    let text = |name: &str| request.field(name);
    let number = |name: &str| text(name).and_then(|value| value.parse().ok());
    let side = match text("side").as_deref() {
        Some("buy") => OrderSide::Buy,
        Some("sell") => OrderSide::Sell,
        other => return Err(format!("the side is {other:?}")),
    };
    let market = match text("type").as_deref() {
        Some("market") => true,
        Some("limit") => false,
        other => return Err(format!("the type is {other:?}")),
    };
    if market && text("price").is_some() {
        return Err("a market order has no price".into());
    }
    let futures = request.json().get("marginMode").is_some();
    let amount = match (number("size"), number("funds")) {
        (Some(size), None) if futures => WireAmount::Contracts(size),
        (Some(size), None) => WireAmount::Base(size),
        (None, Some(value)) if market && !futures => WireAmount::Quote(value),
        both => return Err(format!("the size is {both:?}")),
    };
    let position = match text("positionSide").as_deref() {
        None | Some("BOTH") => None,
        Some("LONG") => Some(PositionSide::Long),
        Some("SHORT") => Some(PositionSide::Short),
        other => return Err(format!("the position is {other:?}")),
    };
    Ok(WireOrder {
        symbol: text("symbol").ok_or("no symbol")?,
        side,
        market,
        amount,
        price: number("price"),
        reduce_only: text("reduceOnly").as_deref() == Some("true"),
        position,
        client_order_id: text("clientOid"),
    })
}

/// What the exchange sends first.
fn greeting() -> Value {
    json!({ "sessionId": "5be4a0c1-1f7e-4a53-9d0a-6b0c3f2a9d11", "timestamp": 1798106618957_i64 })
}

/// A message as the documentation of the WebSocket order calls reads it.
fn read_message(message: &Value, credentials: &Credentials) -> Result<Heard, String> {
    if let Value::String(signed) = message {
        let secret = credentials.api_secret.expose();
        if *signed != hmac_sign_base64(secret, &greeting().to_string()) {
            return Err("the session signature does not match".into());
        }
        let key = credentials.api_key.expose();
        return Ok(Heard::SignIn {
            accepted: json!({ "sessionId": greeting()["sessionId"], "data": "welcome",
                "pingInterval": 18000, "pingTimeout": 10000 }),
            refused: json!({ "code": "400003", "msg": format!("KC-API-KEY {key} not exists.") }),
        });
    }
    let id = message["id"].as_str().unwrap_or_default();
    if !named(id, 40) {
        return Err(format!("the id of the request is {id:?}"));
    }
    if message["op"] == "ping" {
        message["timestamp"].as_i64().ok_or("no time")?;
        let pong = json!({ "id": id, "op": "pong", "timestamp": message["timestamp"] });
        return Ok(Heard::Other(Some(pong)));
    }
    if message.as_object().map(serde_json::Map::len) != Some(3) {
        return Err("a request is an id, an operation and its arguments".into());
    }
    let args = &message["args"];
    let (method, path) = match message["op"].as_str() {
        Some("spot.order") => {
            read_args(args, false)?;
            ("POST", "/api/v1/hf/orders".to_owned())
        }
        Some("futures.order") => {
            read_args(args, true)?;
            ("POST", "/api/v1/orders".to_owned())
        }
        Some("spot.cancel") => ("DELETE", cancel_path(args, "/api/v1/hf/orders")?),
        Some("futures.cancel") => ("DELETE", cancel_path(args, "/api/v1/orders")?),
        other => return Err(format!("the operation is {other:?}")),
    };
    Ok(Heard::Order(Request::from_socket(method, &path, args)))
}

fn named(id: &str, longest: usize) -> bool {
    let allowed = |c: char| c.is_ascii_alphanumeric() || c == '-' || c == '_';
    (1..=longest).contains(&id.len()) && id.chars().all(allowed)
}

/// Every argument of a new order, with the type the documentation gives it.
fn read_args(args: &Value, futures: bool) -> Result<(), String> {
    let args = args.as_object().ok_or("no arguments")?;
    for required in ["clientOid", "side", "symbol", "type"] {
        if !args.contains_key(required) {
            return Err(format!("no {required}"));
        }
    }
    if futures && !args.contains_key("marginMode") {
        return Err("no marginMode".into());
    }
    let decimal = |value: &Value| {
        value
            .as_str()
            .is_some_and(|text| text.parse::<f64>().is_ok())
    };
    for (name, value) in args {
        let fits = match name.as_str() {
            "clientOid" => value.as_str().is_some_and(|id| named(id, 40)),
            "side" | "symbol" | "type" => value.is_string(),
            "price" => decimal(value),
            "timeInForce" => matches!(value.as_str(), Some("GTC" | "IOC" | "FOK")),
            "postOnly" => value.is_boolean(),
            "size" if futures => value.as_u64().is_some(),
            "size" => decimal(value),
            "funds" if !futures => decimal(value),
            "reduceOnly" if futures => value.is_boolean(),
            "positionSide" if futures => matches!(value.as_str(), Some("LONG" | "SHORT")),
            "marginMode" if futures => matches!(value.as_str(), Some("CROSS" | "ISOLATED")),
            "leverage" if futures => value.as_u64().is_some(),
            _ => return Err(format!("an unknown argument {name}")),
        };
        if !fits {
            return Err(format!("{name} is {value}"));
        }
    }
    Ok(())
}

/// Where the same cancel goes over HTTP.
fn cancel_path(args: &Value, root: &str) -> Result<String, String> {
    if args.as_object().map(serde_json::Map::len) != Some(2) || !args["symbol"].is_string() {
        return Err("a cancel names the symbol and the order".into());
    }
    match (args["orderId"].as_str(), args["clientOid"].as_str()) {
        (Some(id), None) => Ok(format!("{root}/{id}")),
        (None, Some(id)) if named(id, 40) => Ok(format!("{root}/client-order/{id}")),
        other => Err(format!("the order is {other:?}")),
    }
}

/// The answer of the HTTP API as a message.
fn answer(asked: &Value, body: &Value) -> Value {
    let mut message = json!({ "id": asked["id"], "op": asked["op"],
        "inTime": 1798106618957_i64, "outTime": 1798106618960_i64 });
    for name in ["code", "msg", "data"] {
        if let Some(value) = body.get(name) {
            message[name] = value.clone();
        }
    }
    message
}

const SOCKET: SocketSubject = SocketSubject {
    greeting: Some(greeting),
    read: read_message,
    answer: |asked, _, body| vec![answer(asked, body)],
    rate_limited: |asked| {
        let mut message = answer(
            asked,
            &json!({ "code": "429000", "msg": "Too many requests" }),
        );
        message["rateLimit"] = json!({ "limit": 1600, "reset": 2000, "remaining": 0 });
        vec![message]
    },
    edits: false,
};

fn swap() -> Subject {
    Subject {
        market: MarketType::Swap,
        build: |config| Ok(Arc::new(KucoinTrader::with_config(config)?)),
        testnet: false,
        credentials,
        mount: |server| mount(server, MarketType::Swap),
        symbol: common::SWAP,
        native: "XBTUSDTM",
        quantity: "0.05",
        price: "47000.1",
        order: ("POST", "/api/v1/orders"),
        read_order,
        accepted: |_| common::created(),
        refused: (
            || refused("200004", "Balance insufficient!"),
            ErrorKind::InsufficientFunds,
            "200004",
        ),
        cancel: ("DELETE", "/api/v1/orders/*"),
        cancel_unknown: || refused("100004", "The order cannot be canceled."),
        cancel_requests: 1,
        edit: None,
        mount_order: |server, status| {
            let filled = if status == "done" { 10 } else { 0 };
            let row = futures_order(status, 10, filled, "480", false);
            server.on("GET", "/api/v1/orders/7310042", ok(row));
        },
        statuses: &[
            ("open", OrderStatus::New),
            ("done", OrderStatus::Filled),
            ("teleported", OrderStatus::Unknown),
        ],
        hedged: Some(HedgeSubject {
            mount: |server| common::position_mode(server, 1),
            named: true,
        }),
        signature,
        socket: Some(SOCKET),
    }
}

fn spot() -> Subject {
    Subject {
        market: MarketType::Spot,
        mount: |server| {
            mount(server, MarketType::Spot);
            // A cancel that finds nothing goes on to the stop orders.
            for path in [
                "/api/v1/stop-order/7310042",
                "/api/v1/stop-order/cancelOrderByClientOid",
            ] {
                server.on(
                    "DELETE",
                    path,
                    refused("100004", "The order does not exist."),
                );
            }
        },
        symbol: common::SPOT,
        native: "BTC-USDT",
        order: ("POST", "/api/v1/hf/orders"),
        cancel: ("DELETE", "/api/v1/hf/orders/*"),
        edit: Some(EditSubject {
            // A change makes a new order with the same id of yours.
            mount: |server| {
                let changed = json!({"newOrderId": "7310099", "clientOid": "7310043"});
                server.on("POST", "/api/v1/hf/orders/alter", ok(changed));
            },
            id: "7310099",
        }),
        mount_order: |server, status| {
            let hf = "/api/v1/hf/orders/7310042";
            let row = match status {
                "active" => spot_order(true, false, "0", "0"),
                "cancelled" => spot_order(false, true, "0", "0"),
                "done" => spot_order(false, false, "0.01", "480"),
                // Not an order yet: a stop order.
                _ => {
                    server.on("GET", hf, ok(json!(null)));
                    let stop = json!({ "id": "7310042", "symbol": "BTC-USDT", "side": "buy",
                        "type": "limit", "status": status, "stop": "loss",
                        "stopPrice": "47000", "price": "46900", "size": "0.01" });
                    server.on("GET", "/api/v1/stop-order/7310042", ok(stop));
                    return;
                }
            };
            server.on("GET", hf, ok(row));
        },
        statuses: &[
            ("active", OrderStatus::New),
            ("cancelled", OrderStatus::Cancelled),
            ("done", OrderStatus::Filled),
            ("NEW", OrderStatus::New),
            ("TRIGGERED", OrderStatus::New),
            ("TELEPORTED", OrderStatus::Unknown),
        ],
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

#[tokio::test]
async fn cancels_name_the_order_in_the_path() {
    use tradersdk_core::exchange::{Exchange, OrderId};
    let unknown = || refused("100004", "The order cannot be canceled.");
    for (market, symbol, native, root) in [
        (MarketType::Swap, common::SWAP, "XBTUSDTM", "/api/v1/orders"),
        (
            MarketType::Spot,
            common::SPOT,
            "BTC-USDT",
            "/api/v1/hf/orders",
        ),
    ] {
        let (server, trader) = common::stand(market).await;
        let ids = [
            (
                OrderId::Exchange("7310042".into()),
                format!("{root}/7310042"),
            ),
            (
                OrderId::Client("mine-1".into()),
                format!("{root}/client-order/mine-1"),
            ),
        ];
        for (id, path) in ids {
            server.on(
                "DELETE",
                &path,
                ok(json!({ "cancelledOrderIds": ["7310042"] })),
            );
            trader.cancel_order(symbol, &id).await.unwrap();
            let sent = server.requests_to("DELETE", &path);
            assert_eq!(sent.len(), 1, "{path}");
            if path.contains("client-order") || market == MarketType::Spot {
                assert_eq!(sent[0].query, format!("symbol={native}"));
            }
            server.on("DELETE", &path, unknown());
            if market == MarketType::Spot {
                // Then it is looked for among the stop orders.
                let stop = match id {
                    OrderId::Exchange(_) => "/api/v1/stop-order/7310042",
                    OrderId::Client(_) => "/api/v1/stop-order/cancelOrderByClientOid",
                };
                server.on("DELETE", stop, unknown());
            }
            let error = trader.cancel_order(symbol, &id).await.unwrap_err();
            assert_eq!(error.kind(), ErrorKind::OrderNotFound, "{path}: {error}");
        }
    }
}
