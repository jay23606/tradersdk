//! The order WebSocket of Gate as its documentation describes it. It is as
//! strict as Gate: a field it does not know is a refusal.

use std::time::{SystemTime, UNIX_EPOCH};

use hmac::{Hmac, Mac};
use serde_json::{json, Map, Value};
use sha2::Sha512;
use tradersdk_core::Credentials;
use tradersdk_testkit::{Heard, Request, SocketSubject};

pub const SOCKET: SocketSubject = SocketSubject {
    greeting: None,
    read,
    answer,
    rate_limited,
    edits: true,
};

type Fields = Map<String, Value>;

fn millis() -> u128 {
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    now.as_millis()
}

/// The object `value` with every field of `required` and no other than those
/// of `optional`.
fn object<'a>(
    value: &'a Value,
    required: &[&str],
    optional: &[&str],
) -> Result<&'a Fields, String> {
    let fields = value.as_object().ok_or("not an object")?;
    if let Some(name) = required.iter().find(|name| !fields.contains_key(**name)) {
        return Err(format!("no {name}"));
    }
    let known = |name: &&String| {
        let name = name.as_str();
        required.contains(&name) || optional.contains(&name)
    };
    match fields.keys().find(|name| !known(name)) {
        Some(name) => Err(format!("an unknown field {name}")),
        None => Ok(fields),
    }
}

/// Every one of the fields that is there has to be text.
fn texts(fields: &Fields, names: &[&str]) -> Result<(), String> {
    let number = names
        .iter()
        .find(|name| fields.get(**name).is_some_and(|field| !field.is_string()));
    match number {
        Some(name) => Err(format!("{name} is not text")),
        None => Ok(()),
    }
}

pub fn read(frame: &Value, credentials: &Credentials) -> Result<Heard, String> {
    let channel = frame["channel"].as_str().ok_or("no channel")?;
    let (market, name) = channel.split_once('.').ok_or("a channel without a dot")?;
    if !matches!(market, "spot" | "futures") {
        return Err(format!("the market {market}"));
    }
    if name == "ping" {
        object(frame, &["time", "channel"], &[])?;
        let pong = json!({"time": 1, "channel": format!("{market}.pong"), "result": null});
        return Ok(Heard::Other(Some(pong)));
    }
    object(frame, &["time", "channel", "event", "payload"], &[])?;
    let time = frame["time"].as_u64().ok_or("time is not a number")?;
    if u128::from(time).abs_diff(millis() / 1_000) > 60 {
        return Err("the time is too far off".into());
    }
    if frame["event"] != "api" {
        return Err("the event is not api".into());
    }
    let payload = &frame["payload"];
    let id = payload["req_id"].as_str().ok_or("no req_id")?;
    if id.is_empty() || id.len() > 32 || !id.bytes().all(|b| b.is_ascii_alphanumeric()) {
        return Err(format!("the req_id {id:?}"));
    }
    if name == "login" {
        return sign_in(channel, id, payload, credentials);
    }
    object(payload, &["req_id", "req_param"], &[])?;
    order(market, name, &payload["req_param"])
}

fn sign_in(
    channel: &str,
    id: &str,
    payload: &Value,
    credentials: &Credentials,
) -> Result<Heard, String> {
    let fields = ["req_id", "api_key", "signature", "timestamp"];
    let payload = object(payload, &fields, &[])?;
    texts(payload, &fields)?;
    let time = payload["timestamp"].as_str().unwrap_or_default();
    let secret = credentials.api_secret.expose().as_bytes();
    let mut mac = Hmac::<Sha512>::new_from_slice(secret).unwrap();
    mac.update(format!("api\n{channel}\n\n{time}").as_bytes());
    let expected = hex::encode(mac.finalize().into_bytes());
    let key = credentials.api_key.expose();
    if payload["api_key"] != key || payload["signature"] != expected.as_str() {
        return Err("a wrong key or signature".into());
    }
    let header = |status| json!({"status": status, "channel": channel, "event": "api"});
    let refusal = json!({"label": "INVALID_KEY", "message": format!("no such key: {key}")});
    Ok(Heard::SignIn {
        accepted: json!({
            "request_id": id,
            "header": header("200"),
            "data": {"result": {"api_key": key, "uid": "1234"}},
        }),
        refused: json!({
            "request_id": id,
            "header": header("401"),
            "data": {"errs": refusal},
        }),
    })
}

/// An order request as the HTTP API would get it.
fn order(market: &str, name: &str, param: &Value) -> Result<Heard, String> {
    let spot = market == "spot";
    let (method, path, body) = match (spot, name) {
        (true, "order_place") => {
            let fields = object(
                param,
                &["currency_pair", "side", "amount"],
                &["text", "type", "account", "price", "time_in_force"],
            )?;
            let all: Vec<&str> = fields.keys().map(String::as_str).collect();
            texts(fields, &all)?;
            ("POST", "/api/v4/spot/orders".to_owned(), param.clone())
        }
        (false, "order_place") => {
            let fields = object(
                param,
                &["contract", "size", "price"],
                &["tif", "text", "reduce_only", "close", "auto_size"],
            )?;
            texts(fields, &["contract", "price", "tif", "text", "auto_size"])?;
            let path = "/api/v4/futures/usdt/orders".to_owned();
            ("POST", path, param.clone())
        }
        (true, "order_cancel") => {
            let fields = object(param, &["order_id", "currency_pair"], &[])?;
            texts(fields, &["order_id", "currency_pair"])?;
            let row = json!({"currency_pair": param["currency_pair"], "id": param["order_id"]});
            let path = "/api/v4/spot/cancel_batch_orders".to_owned();
            ("POST", path, json!([row]))
        }
        (false, "order_cancel") => {
            let fields = object(param, &["order_id"], &[])?;
            texts(fields, &["order_id"])?;
            let path = "/api/v4/futures/usdt/batch_cancel_orders".to_owned();
            ("POST", path, json!([param["order_id"]]))
        }
        (true, "order_amend") => {
            let fields = object(param, &["order_id", "currency_pair"], &["amount", "price"])?;
            texts(fields, &["order_id", "currency_pair", "amount", "price"])?;
            let path = "/api/v4/spot/amend_batch_orders".to_owned();
            ("POST", path, json!([param]))
        }
        (false, "order_amend") => {
            let fields = object(param, &["order_id"], &["size", "price"])?;
            texts(fields, &["order_id", "price"])?;
            let id = param["order_id"].as_str().unwrap_or_default();
            let mut body = fields.clone();
            body.remove("order_id");
            let path = format!("/api/v4/futures/usdt/orders/{id}");
            ("PUT", path, Value::Object(body))
        }
        _ => return Err(format!("the channel {market}.{name}")),
    };
    Ok(Heard::Order(Request::from_socket(method, &path, &body)))
}

/// The first of the two answers to a new order.
pub fn acknowledged(asked: &Value) -> Value {
    let mut echo = asked["payload"].clone();
    echo["req_header"] = Value::Null;
    last(asked, "200", true, json!({"result": echo}))
}

fn last(asked: &Value, status: &str, ack: bool, data: Value) -> Value {
    json!({
        "request_id": asked["payload"]["req_id"],
        "ack": ack,
        "header": {"status": status, "channel": asked["channel"], "event": "api"},
        "data": data,
    })
}

/// The answers to a request, from the answer of the HTTP API to it.
pub fn answer(asked: &Value, status: u16, body: &Value) -> Vec<Value> {
    // A list answers for one order here.
    let body = body.as_array().map_or(body, |rows| &rows[0]);
    let refused = status >= 300 || body["succeeded"] == false;
    let status = match refused {
        true => status.max(400).to_string(),
        false => status.to_string(),
    };
    let data = match refused {
        true => json!({"errs": {"label": body["label"], "message": body["message"]}}),
        false => json!({"result": body}),
    };
    let done = last(asked, &status, false, data);
    let new = asked["channel"]
        .as_str()
        .is_some_and(|c| c.ends_with(".order_place"));
    match new {
        true => vec![acknowledged(asked), done],
        false => vec![done],
    }
}

fn rate_limited(asked: &Value) -> Vec<Value> {
    let errs =
        json!({"label": "TOO_MANY_REQUESTS", "message": "Request Rate limit Exceeded (311)"});
    let mut frame = last(asked, "429", false, json!({"errs": errs}));
    frame["header"]["x_gate_ratelimit_reset_timestamp"] = json!((millis() + 2_000) as u64);
    vec![frame]
}
