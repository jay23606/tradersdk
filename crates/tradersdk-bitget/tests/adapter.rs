//! The checks that every adapter has to pass.

mod common;

use std::sync::Arc;

use common::{mount, ok, order, refused, settings, signature, spot_order};
use serde_json::{json, Value};
use tradersdk_bitget::BitgetTrader;
use tradersdk_core::exchange::{ErrorKind, MarketType, OrderSide, OrderStatus, PositionSide};
use tradersdk_core::utils::hmac_sign_base64;
use tradersdk_core::Credentials;
use tradersdk_testkit::{
    check, credentials, Answer, EditSubject, Heard, HedgeSubject, Request, SocketSubject, Subject,
    WireAmount, WireOrder,
};

/// Every status of the documentation, and one that Bitget does not have yet.
const STATUSES: &[(&str, OrderStatus)] = &[
    ("live", OrderStatus::New),
    ("partially_filled", OrderStatus::PartiallyFilled),
    ("filled", OrderStatus::Filled),
    ("canceled", OrderStatus::Cancelled),
    ("teleported", OrderStatus::Unknown),
];
const SPOT_STATUSES: &[(&str, OrderStatus)] = &[
    ("live", OrderStatus::New),
    ("partially_filled", OrderStatus::PartiallyFilled),
    ("filled", OrderStatus::Filled),
    ("cancelled", OrderStatus::Cancelled),
    ("teleported", OrderStatus::Unknown),
];

/// An order as the documentation of the two `place-order` calls reads it.
fn read_order(request: &Request) -> Result<WireOrder, String> {
    let body = request.json();
    let text = |name: &str| body[name].as_str();
    let number = |name: &str| text(name).and_then(|value| value.parse().ok());
    let spot = request.path.contains("/spot/");
    let written = match text("side") {
        Some("buy") => OrderSide::Buy,
        Some("sell") => OrderSide::Sell,
        other => return Err(format!("the side is {other:?}")),
    };
    // With a long and a short, `side` names the position and `tradeSide` says
    // whether it is opened or closed. With one position, which takes reduce
    // only, `side` is that of the order.
    let one_way = !body["reduceOnly"].is_null();
    let of = |side: OrderSide| match side {
        OrderSide::Buy => PositionSide::Long,
        OrderSide::Sell => PositionSide::Short,
    };
    let opposite = |side: OrderSide| match side {
        OrderSide::Buy => OrderSide::Sell,
        OrderSide::Sell => OrderSide::Buy,
    };
    let (side, position) = match text("tradeSide") {
        None => (written, None),
        Some("open") => (written, Some(of(written))),
        Some("close") if one_way => (written, Some(of(opposite(written)))),
        Some("close") => (opposite(written), Some(of(written))),
        other => return Err(format!("the trade side is {other:?}")),
    };
    let market = match text("orderType") {
        Some("market") => true,
        Some("limit") => false,
        other => return Err(format!("the type is {other:?}")),
    };
    if !spot {
        let product = text("productType");
        if product != Some("USDT-FUTURES") || text("marginCoin") != Some("USDT") {
            return Err(format!("the product is {product:?}"));
        }
        if text("marginMode") != Some("crossed") {
            return Err("the margin mode is not that of the account".into());
        }
    }
    let size = number("size").ok_or("no size")?;
    Ok(WireOrder {
        symbol: text("symbol").ok_or("no symbol")?.into(),
        side,
        market,
        // The size of a market buy on spot is a value of the quote coin.
        amount: match spot && market && side == OrderSide::Buy {
            true => WireAmount::Quote(size),
            false => WireAmount::Base(size),
        },
        price: number("price"),
        reduce_only: text("reduceOnly") == Some("YES") || text("tradeSide") == Some("close"),
        position,
        client_order_id: request.field("clientOid"),
    })
}

/// The object has these fields and no others, all of them text.
fn texts(object: &Value, required: &[&str], optional: &[&str]) -> Result<(), String> {
    let object = object.as_object().ok_or("not an object")?;
    for name in required {
        if !object.contains_key(*name) {
            return Err(format!("no {name}"));
        }
    }
    for (name, value) in object {
        if !required.contains(&name.as_str()) && !optional.contains(&name.as_str()) {
            return Err(format!("{name} is not a field"));
        }
        if !value.is_string() {
            return Err(format!("{name} is not a text"));
        }
    }
    Ok(())
}

/// A sign-in: the time in seconds, signed with the method and the path.
fn read_sign_in(login: &Value, credentials: &Credentials) -> Result<Heard, String> {
    texts(login, &["apiKey", "passphrase", "timestamp", "sign"], &[])?;
    let field = |name: &str| login[name].as_str().unwrap_or_default();
    let passphrase = credentials.passphrase.as_ref().ok_or("no passphrase")?;
    if field("apiKey") != credentials.api_key.expose() || field("passphrase") != passphrase.expose()
    {
        return Err("another key or passphrase".into());
    }
    let time = field("timestamp");
    if time.len() != 10 || time.parse::<u64>().is_err() {
        return Err("the time is not in seconds".into());
    }
    let signed = format!("{time}GET/user/verify");
    if field("sign") != hmac_sign_base64(credentials.api_secret.expose(), &signed) {
        return Err("the signature does not match".into());
    }
    let echo = format!(
        "bad {} {} {}",
        credentials.api_key.expose(),
        credentials.api_secret.expose(),
        passphrase.expose()
    );
    Ok(Heard::SignIn {
        accepted: json!({"event": "login", "code": "0", "msg": ""}),
        refused: json!({"event": "error", "code": "30005", "msg": echo}),
    })
}

/// The id of a request, as the channels document it.
fn good_id(id: &str) -> bool {
    let fits = |c: char| c.is_ascii_alphanumeric() || "_:#-+ \t".contains(c);
    !id.is_empty() && id.len() <= 40 && id.chars().all(fits)
}

/// A frame as the sign-in and the two order channels document it.
fn read_frame(frame: &Value, credentials: &Credentials) -> Result<Heard, String> {
    let [arg] = frame["args"].as_array().ok_or("no args")?.as_slice() else {
        return Err("one request a frame".into());
    };
    if frame.as_object().map_or(0, |frame| frame.len()) != 2 {
        return Err("a field next to op and args".into());
    }
    match frame["op"].as_str() {
        Some("login") => return read_sign_in(arg, credentials),
        Some("trade") => {}
        other => return Err(format!("the op is {other:?}")),
    }
    if arg.as_object().map_or(0, |arg| arg.len()) != 5 {
        return Err("a request has an id, a type, a symbol, a channel and parameters".into());
    }
    if !arg["id"].as_str().is_some_and(good_id) {
        return Err("a bad id".into());
    }
    let spot = match arg["instType"].as_str() {
        Some("SPOT") => true,
        Some("USDT-FUTURES") => false,
        other => return Err(format!("the instrument type is {other:?}")),
    };
    let symbol = arg["instId"].as_str().ok_or("no symbol")?;
    let params = &arg["params"];
    let (action, mut body) = match arg["channel"].as_str() {
        Some("place-order") => {
            match spot {
                true => texts(
                    params,
                    &["orderType", "side", "size", "force"],
                    &["price", "clientOid", "stpMode"],
                )?,
                false => texts(
                    params,
                    &[
                        "orderType",
                        "side",
                        "size",
                        "force",
                        "marginCoin",
                        "marginMode",
                    ],
                    &[
                        "price",
                        "clientOid",
                        "tradeSide",
                        "reduceOnly",
                        "presetStopSurplusPrice",
                        "presetStopLossPrice",
                        "stpMode",
                    ],
                )?,
            }
            if let Some(id) = params["clientOid"].as_str() {
                if !good_id(id) {
                    return Err("a bad client id".into());
                }
            }
            ("place-order", params.clone())
        }
        Some("cancel-order") => {
            texts(params, &[], &["orderId", "clientOid"])?;
            if params.as_object().is_some_and(|params| params.is_empty()) {
                return Err("a cancel names no order".into());
            }
            ("cancel-order", params.clone())
        }
        other => return Err(format!("the channel is {other:?}")),
    };
    body["symbol"] = json!(symbol);
    let path = match spot {
        true => format!("/api/v2/spot/trade/{action}"),
        false => {
            body["productType"] = json!("USDT-FUTURES");
            format!("/api/v2/mix/order/{action}")
        }
    };
    Ok(Heard::Order(Request::from_socket("POST", &path, &body)))
}

/// The answer to an order: the code of the HTTP answer, and the ids with it.
fn reply(asked: &Value, code: &Value, msg: &Value, params: &Value) -> Value {
    let mut arg = asked["args"][0].clone();
    arg["params"] = params.clone();
    let done = code == "00000";
    json!({
        "event": if done { "trade" } else { "error" },
        "arg": [arg],
        "code": if done { json!(0) } else { code.clone() },
        "msg": msg,
    })
}

const SOCKET: SocketSubject = SocketSubject {
    greeting: None,
    read: read_frame,
    answer: |asked, _, body| vec![reply(asked, &body["code"], &body["msg"], &body["data"])],
    rate_limited: |asked| {
        let (code, msg) = (json!("30006"), json!("request too many"));
        vec![reply(asked, &code, &msg, &Value::Null)]
    },
    edits: false,
};

/// Both markets make a new order out of a changed one.
fn changed() -> Answer {
    ok(json!({"orderId": "7310099", "clientOid": "mine-99", "success": "success", "msg": null}))
}

fn swap() -> Subject {
    Subject {
        market: MarketType::Swap,
        build: |config| Ok(Arc::new(BitgetTrader::with_config(config)?)),
        testnet: true,
        credentials,
        mount: |server| mount(server, MarketType::Swap),
        symbol: common::SWAP,
        native: "BTCUSDT",
        quantity: "0.05",
        price: "47000.1",
        order: ("POST", common::PLACE),
        read_order,
        accepted: |request| {
            let id = request.field("clientOid");
            ok(json!({"orderId": "7310042", "clientOid": id}))
        },
        refused: (
            || refused("40762", "The order amount exceeds the balance"),
            ErrorKind::InsufficientFunds,
            "40762",
        ),
        cancel: ("POST", "/api/v2/mix/order/cancel-order"),
        cancel_unknown: || refused("43001", "The order does not exist"),
        cancel_requests: 1,
        edit: Some(EditSubject {
            mount: |server| server.on("POST", "/api/v2/mix/order/modify-order", changed()),
            id: "7310099",
        }),
        mount_order: |server, status| {
            let row = order("7310042", status);
            server.on("GET", common::ORDER_DETAIL, ok(row));
        },
        statuses: STATUSES,
        hedged: Some(HedgeSubject {
            mount: |server| server.on("GET", common::SETTINGS, settings("crossed", "hedge_mode")),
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
        order: ("POST", common::PLACE_SPOT),
        refused: (
            || refused("43012", "Insufficient balance"),
            ErrorKind::InsufficientFunds,
            "43012",
        ),
        cancel: ("POST", "/api/v2/spot/trade/cancel-order"),
        edit: Some(EditSubject {
            mount: |server| {
                let path = "/api/v2/spot/trade/cancel-replace-order";
                server.on("POST", path, changed());
            },
            id: "7310099",
        }),
        mount_order: |server, status| {
            let rows = json!([spot_order("7310042", status)]);
            server.on("GET", "/api/v2/spot/trade/orderInfo", ok(rows));
        },
        statuses: SPOT_STATUSES,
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
