//! The checks that every adapter has to pass.

mod common;

use common::{mount, ok, order, refused, sent, signature};
use serde_json::{json, Value};
use std::sync::Arc;
use tradersdk_core::exchange::{ErrorKind, MarketType, OrderSide, OrderStatus};
use tradersdk_core::utils::hmac_sign;
use tradersdk_core::Credentials;
use tradersdk_deribit::DeribitTrader;
use tradersdk_testkit::{
    check, credentials, Answer, EditSubject, Heard, MockHttp, Request, SocketSubject, Subject,
    WireAmount, WireOrder,
};

/// Buying and selling are two methods, and no other private call writes while an
/// order is placed.
const PLACE: (&str, &str) = ("POST", "/api/v2/private/*");
const CANCEL: (&str, &str) = ("POST", "/api/v2/private/cancel*");
const EDIT: (&str, &str) = ("POST", "/api/v2/private/edit");

/// Every order state of the documentation, and one that Deribit does not have.
const STATUSES: &[(&str, OrderStatus)] = &[
    ("open", OrderStatus::New),
    ("untriggered", OrderStatus::New),
    ("triggered", OrderStatus::New),
    ("filled", OrderStatus::Filled),
    ("rejected", OrderStatus::Rejected),
    ("cancelled", OrderStatus::Cancelled),
    ("teleported", OrderStatus::Unknown),
];

/// An order as the documentation of `private/buy` and `private/sell` reads it.
fn read_order(request: &Request) -> Result<WireOrder, String> {
    let params = sent(request);
    let text = |name: &str| params[name].as_str();
    let number = |name: &str| {
        let value = params.get(name)?;
        value.to_string().parse().ok()
    };
    let side = match request.path.as_str() {
        "/api/v2/private/buy" => OrderSide::Buy,
        "/api/v2/private/sell" => OrderSide::Sell,
        other => return Err(format!("an order sent to {other}")),
    };
    let market = match text("type") {
        Some("market") => true,
        Some("limit") => false,
        other => return Err(format!("the type is {other:?}")),
    };
    Ok(WireOrder {
        symbol: text("instrument_name").ok_or("no instrument")?.into(),
        side,
        market,
        // Base currency, and dollars on an inverse perpetual.
        amount: WireAmount::Base(number("amount").ok_or("no amount")?),
        price: number("price"),
        reduce_only: params["reduce_only"] == true,
        position: None,
        client_order_id: text("label").map(str::to_owned),
    })
}

/// The answer of `private/buy`, for the order that was asked.
fn accepted(request: &Request) -> Answer {
    let params = sent(request);
    let row = json!({
        "order_id": "7310042", "label": params["label"], "order_state": "open",
        "order_type": params["type"], "instrument_name": params["instrument_name"],
        "direction": "buy", "amount": params["amount"], "filled_amount": 0,
    });
    ok(json!({"order": row, "trades": []}))
}

/// A message as the documentation of the WebSocket API reads it.
fn read_message(message: &Value, credentials: &Credentials) -> Result<Heard, String> {
    let params = &message["params"];
    let method = message["method"].as_str().ok_or("no method")?;
    let id = &message["id"];
    if !(id.is_string() || id.is_i64()) {
        return Err("no id".into());
    }
    match method {
        "public/auth" => read_sign_in(id, params, credentials),
        "public/set_heartbeat" | "public/test" => Ok(Heard::Other(Some(
            json!({"jsonrpc": "2.0", "id": id, "result": "ok"}),
        ))),
        "private/buy"
        | "private/sell"
        | "private/edit"
        | "private/cancel"
        | "private/cancel_by_label" => {
            if params["access_token"] != "token-1" {
                return Err("no access token".into());
            }
            let mut order = params.clone();
            if let Some(fields) = order.as_object_mut() {
                fields.remove("access_token");
            }
            let path = format!("/api/v2/{method}");
            Ok(Heard::Order(Request::from_socket("POST", &path, &order)))
        }
        other => Err(format!("the method is {other}")),
    }
}

fn read_sign_in(id: &Value, params: &Value, credentials: &Credentials) -> Result<Heard, String> {
    let key = credentials.api_key.expose();
    let time = params["timestamp"].as_i64().ok_or("no timestamp")?;
    let nonce = params["nonce"].as_str().ok_or("no nonce")?;
    let data = params["data"].as_str().unwrap_or_default();
    let text = format!("{time}\n{nonce}\n{data}");
    if params["grant_type"] != "client_signature"
        || params["client_id"] != key
        || params["signature"] != hmac_sign(credentials.api_secret.expose(), &text)
    {
        return Err("the signature does not match".into());
    }
    let grant = json!({"access_token": "token-1", "expires_in": 900, "refresh_token": "r-1"});
    Ok(Heard::SignIn {
        accepted: json!({"jsonrpc": "2.0", "id": id, "result": grant}),
        refused: json!({"jsonrpc": "2.0", "id": id, "error": {
            "code": 13004, "message": format!("invalid_credentials of {key}"),
        }}),
    })
}

const SOCKET: SocketSubject = SocketSubject {
    greeting: None,
    read: read_message,
    answer: |asked, _, body| {
        let mut answer = body.clone();
        answer["id"] = asked["id"].clone();
        vec![answer]
    },
    rate_limited: |asked| {
        let error = json!({"code": 10_028, "message": "too_many_requests"});
        vec![json!({"jsonrpc": "2.0", "id": asked["id"], "error": error})]
    },
    edits: true,
};

fn mount_order(server: &MockHttp, instrument: &str, state: &str) {
    let mut row = order("7310042", instrument, state);
    row["label"] = json!("7310043");
    let path = "/api/v2/private/get_order_state";
    server.on("GET", path, ok(row.clone()));
    let path = "/api/v2/private/get_order_state_by_label";
    server.on("GET", path, ok(json!([row])));
}

fn mount_edit(server: &MockHttp, instrument: &str) {
    let mut row = order("7310042", instrument, "open");
    row["label"] = json!("7310043");
    server.on(EDIT.0, EDIT.1, ok(json!({"order": row, "trades": []})));
}

fn subject(market: MarketType) -> Subject {
    Subject {
        market,
        build: |config| Ok(Arc::new(DeribitTrader::with_config(config)?)),
        testnet: true,
        credentials,
        mount: |server| mount(server, "ticker_inverse"),
        symbol: common::INVERSE,
        native: "BTC-PERPETUAL",
        quantity: "100",
        price: "47000.5",
        order: PLACE,
        read_order,
        accepted,
        refused: (
            || refused(10_009, "not_enough_funds"),
            ErrorKind::InsufficientFunds,
            "10009",
        ),
        cancel: CANCEL,
        cancel_unknown: || refused(11_044, "not_open_order"),
        cancel_requests: 1,
        edit: Some(EditSubject {
            mount: |server| mount_edit(server, "BTC-PERPETUAL"),
            id: "7310042",
        }),
        mount_order: |server, state| mount_order(server, "BTC-PERPETUAL", state),
        statuses: STATUSES,
        hedged: None,
        signature,
        socket: Some(SOCKET),
    }
}

#[tokio::test]
async fn inverse_perpetuals_pass_the_checks() {
    check(&subject(MarketType::Swap)).await;
}

#[tokio::test]
async fn linear_perpetuals_pass_the_checks() {
    check(&Subject {
        mount: |server| mount(server, "ticker_linear"),
        symbol: common::LINEAR,
        native: "BTC_USDC-PERPETUAL",
        quantity: "0.001",
        price: "47000.1",
        edit: Some(EditSubject {
            mount: |server| mount_edit(server, "BTC_USDC-PERPETUAL"),
            id: "7310042",
        }),
        mount_order: |server, state| mount_order(server, "BTC_USDC-PERPETUAL", state),
        ..subject(MarketType::Swap)
    })
    .await;
}

#[tokio::test]
async fn spot_passes_the_checks() {
    check(&Subject {
        mount: |server| mount(server, "ticker_spot"),
        symbol: common::SPOT,
        native: "BTC_USDC",
        quantity: "0.001",
        price: "47000.01",
        edit: Some(EditSubject {
            mount: |server| mount_edit(server, "BTC_USDC"),
            id: "7310042",
        }),
        mount_order: |server, state| mount_order(server, "BTC_USDC", state),
        ..subject(MarketType::Spot)
    })
    .await;
}
