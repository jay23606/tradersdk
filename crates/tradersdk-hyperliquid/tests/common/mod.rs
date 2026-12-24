//! A Hyperliquid for the tests. Public answers were recorded from the real API
//! and cut down, addresses replaced; the others follow its documentation.
#![allow(dead_code)]

use k256::ecdsa::{RecoveryId, Signature as Ecdsa, SigningKey, VerifyingKey};
use rust_decimal::Decimal;
use serde_json::{json, Value};
use sha3::{Digest, Keccak256};
use tradersdk_core::exchange::{ExchangeConfig, MarketType};
use tradersdk_core::Credentials;
use tradersdk_hyperliquid::HyperliquidTrader;
use tradersdk_testkit::{Answer, MockHttp, Request, Signature};

pub const SWAP: &str = "BTC/USDC:USDC";
pub const SPOT: &str = "PURR/USDC";

/// A key of the examples of the official Python SDK.
pub const KEY: &str = "0x0123456789012345678901234567890123456789012345678901234567890123";

pub fn d(text: &str) -> Decimal {
    text.parse().unwrap()
}

fn keccak(bytes: &[u8]) -> [u8; 32] {
    Keccak256::digest(bytes).into()
}

fn address_of(key: &VerifyingKey) -> String {
    let point = key.to_encoded_point(false);
    let hash = keccak(&point.as_bytes()[1..]);
    let hex: String = hash[12..]
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    format!("0x{hex}")
}

fn bytes(hex: &str) -> Vec<u8> {
    let hex = hex.trim_start_matches("0x");
    let hex = if hex.len() % 2 == 1 {
        format!("0{hex}")
    } else {
        hex.to_owned()
    };
    (0..hex.len())
        .step_by(2)
        .map(|at| u8::from_str_radix(&hex[at..at + 2], 16).unwrap())
        .collect()
}

pub fn address() -> String {
    let key = SigningKey::from_slice(&bytes(KEY)).unwrap();
    address_of(key.verifying_key())
}

pub fn keys() -> Credentials {
    Credentials::new(address(), KEY)
}

pub fn recorded(name: &str) -> Value {
    let path = format!("{}/tests/data/{name}.json", env!("CARGO_MANIFEST_DIR"));
    let text = std::fs::read_to_string(&path).unwrap_or_else(|error| panic!("{path}: {error}"));
    serde_json::from_str(&text).unwrap()
}

/// An accepted action with these statuses.
pub fn statuses(kind: &str, statuses: Value) -> Answer {
    Answer::json(json!({
        "status": "ok",
        "response": { "type": kind, "data": { "statuses": statuses } },
    }))
}

pub fn resting(oid: u64) -> Answer {
    statuses("order", json!([{ "resting": { "oid": oid } }]))
}

pub fn success() -> Answer {
    statuses("cancel", json!(["success"]))
}

pub fn done() -> Answer {
    Answer::json(json!({ "status": "ok", "response": { "type": "default" } }))
}

/// An order as `frontendOpenOrders` and `orderStatus` write it.
pub fn row(oid: u64, coin: &str, left: &str, size: &str) -> Value {
    json!({
        "coin": coin, "side": "B", "limitPx": "47000.0", "sz": left, "oid": oid,
        "timestamp": 1_798_085_000_000_i64, "triggerCondition": "N/A",
        "isTrigger": false, "triggerPx": "0.0", "children": [], "isPositionTpsl": false,
        "reduceOnly": false, "orderType": "Limit", "origSz": size, "tif": "Gtc",
        "cloid": "0x000000000000000000000000000000aa",
    })
}

/// The answer of `orderStatus`.
pub fn found(row: Value, status: &str) -> Answer {
    Answer::json(json!({
        "status": "order",
        "order": { "order": row, "status": status, "statusTimestamp": 1_798_085_001_000_i64 },
    }))
}

/// What `/info` answers unless a test says otherwise.
pub fn info(request: &Request) -> Answer {
    let body = request.json();
    let file = |name| Answer::json(recorded(name));
    match body["type"].as_str().unwrap_or_default() {
        "meta" => file("meta"),
        "spotMeta" => file("spot_meta"),
        "metaAndAssetCtxs" => file("meta_ctxs"),
        "spotMetaAndAssetCtxs" => file("spot_meta_ctxs"),
        "l2Book" if body["coin"] == "PURR/USDC" => Answer::json(json!({
            "coin": "PURR/USDC",
            "time": 1_798_126_676_716_i64,
            "levels": [
                [{ "px": "0.074", "sz": "1000.0", "n": 1 }],
                [{ "px": "0.075", "sz": "900.0", "n": 1 }],
            ],
        })),
        "l2Book" => file("l2_book"),
        "allMids" => Answer::json(json!({ "BTC": "49000.0", "PURR/USDC": "0.075" })),
        "exchangeStatus" => {
            Answer::json(json!({ "specialStatuses": null, "time": 1_798_126_676_716_i64 }))
        }
        "recentTrades" => file("recent_trades"),
        "candleSnapshot" => file("candles"),
        "orderStatus" => Answer::json(json!({ "status": "unknownOid" })),
        "frontendOpenOrders" => Answer::json(json!([row(7_310_042, "BTC", "0.05", "0.05")])),
        "historicalOrders" => file("historical"),
        "userFills" | "userFillsByTime" => file("user_fills"),
        "userAbstraction" => Answer::json(json!("disabled")),
        "clearinghouseState" => file("clearinghouse"),
        "spotClearinghouseState" => file("spot_state_unified"),
        "activeAssetData" => Answer::json(json!({ "leverage": { "type": "cross", "value": 20 } })),
        other => Answer::text(422, format!("unknown request {other:?}")),
    }
}

/// Answer `/info`, with these kinds answered otherwise.
pub fn mount_with(server: &MockHttp, other: Vec<(&'static str, Answer)>) {
    server.on_fn("POST", "/info", move |request| {
        let kind = request.json()["type"]
            .as_str()
            .unwrap_or_default()
            .to_owned();
        match other.iter().find(|(name, _)| *name == kind) {
            Some((_, answer)) => answer.clone(),
            None => info(request),
        }
    });
}

pub fn mount(server: &MockHttp) {
    mount_with(server, Vec::new());
}

pub fn config(server: &MockHttp, market: MarketType) -> ExchangeConfig {
    ExchangeConfig::new(market)
        .credentials(keys())
        .http_host(server.url())
        .ws_host(server.ws_url())
}

pub async fn trader(market: MarketType) -> (MockHttp, HyperliquidTrader) {
    let server = MockHttp::start().await;
    mount(&server);
    let trader = HyperliquidTrader::with_config(config(&server, market)).unwrap();
    (server, trader)
}

/// The bodies sent to `/exchange`.
pub fn actions(server: &MockHttp) -> Vec<Value> {
    server
        .requests_to("POST", "/exchange")
        .iter()
        .map(|request| request.json()["action"].clone())
        .collect()
}

// The signature is checked against a second writing of the scheme, out of its
// description: MessagePack of the action with its fields in order, the nonce, a
// zero for "no vault", and the EIP-712 message of an `Agent`.

/// The order of the fields of every action.
const FIELDS: &[&str] = &[
    "type",
    "oid",
    "order",
    "modifies",
    "orders",
    "cancels",
    "grouping",
    "a",
    "asset",
    "isCross",
    "leverage",
    "b",
    "p",
    "s",
    "r",
    "t",
    "c",
    "o",
    "cloid",
    "limit",
    "trigger",
    "tif",
    "isMarket",
    "triggerPx",
    "tpsl",
];

fn pack(value: &Value, out: &mut Vec<u8>) {
    let length = |out: &mut Vec<u8>, short: u8, long: u8, count: usize| {
        if count < 16 {
            out.push(short | count as u8);
        } else {
            out.push(long);
            out.extend_from_slice(&(count as u16).to_be_bytes());
        }
    };
    match value {
        Value::Bool(value) => out.push(if *value { 0xc3 } else { 0xc2 }),
        Value::Number(number) => {
            let n = number.as_u64().expect("no other numbers");
            match n {
                0..=127 => out.push(n as u8),
                128..=255 => out.extend_from_slice(&[0xcc, n as u8]),
                256..=65_535 => {
                    out.push(0xcd);
                    out.extend_from_slice(&(n as u16).to_be_bytes());
                }
                65_536..=4_294_967_295 => {
                    out.push(0xce);
                    out.extend_from_slice(&(n as u32).to_be_bytes());
                }
                _ => {
                    out.push(0xcf);
                    out.extend_from_slice(&n.to_be_bytes());
                }
            }
        }
        Value::String(text) => {
            match text.len() {
                0..=31 => out.push(0xa0 | text.len() as u8),
                32..=255 => out.extend_from_slice(&[0xd9, text.len() as u8]),
                _ => panic!("a long text"),
            }
            out.extend_from_slice(text.as_bytes());
        }
        Value::Array(items) => {
            length(out, 0x90, 0xdc, items.len());
            items.iter().for_each(|item| pack(item, out));
        }
        Value::Object(map) => {
            length(out, 0x80, 0xde, map.len());
            let mut fields: Vec<_> = map.iter().collect();
            fields.sort_by_key(|(name, _)| {
                FIELDS
                    .iter()
                    .position(|field| field == name)
                    .unwrap_or_else(|| panic!("unknown field {name}"))
            });
            for (name, value) in fields {
                pack(&Value::String(name.clone()), out);
                pack(value, out);
            }
        }
        Value::Null => panic!("nothing is null"),
    }
}

/// Who signed a request, for the live exchange (`a`) or the test one (`b`).
pub fn signer(body: &Value, source: &str) -> Option<String> {
    let mut action = Vec::new();
    pack(&body["action"], &mut action);
    action.extend_from_slice(&body["nonce"].as_u64()?.to_be_bytes());
    action.push(0);

    let word = |value: u64| {
        let mut word = [0; 32];
        word[24..].copy_from_slice(&value.to_be_bytes());
        word
    };
    let domain = keccak(
        &[
            keccak(b"EIP712Domain(string name,string version,uint256 chainId,address verifyingContract)"),
            keccak(b"Exchange"),
            keccak(b"1"),
            word(1337),
            [0; 32],
        ]
        .concat(),
    );
    let agent = keccak(
        &[
            keccak(b"Agent(string source,bytes32 connectionId)"),
            keccak(source.as_bytes()),
            keccak(&action),
        ]
        .concat(),
    );
    let digest = keccak(&[&[0x19, 0x01], &domain[..], &agent[..]].concat());

    let part = |name: &str| {
        let mut word = [0; 32];
        let value = bytes(body["signature"][name].as_str()?);
        word[32 - value.len()..].copy_from_slice(&value);
        Some(word)
    };
    let signature = Ecdsa::from_scalars(part("r")?, part("s")?).ok()?;
    let v = u8::try_from(body["signature"]["v"].as_u64()?.checked_sub(27)?).ok()?;
    let id = RecoveryId::from_byte(v)?;
    let key = VerifyingKey::recover_from_prehash(&digest, &signature, id).ok()?;
    Some(address_of(&key))
}

/// Reads are not signed: they name the address of the account.
pub fn signature(request: &Request, credentials: &Credentials) -> Signature {
    let body = request.json();
    let account = credentials.api_key.expose();
    if body.get("signature").is_some() {
        let own = ["a", "b"]
            .iter()
            .any(|source| signer(&body, source).as_deref() == Some(account));
        return match own {
            true => Signature::Valid,
            false => Signature::Wrong("signed by another key".into()),
        };
    }
    match body["user"].as_str() {
        Some(user) if user == account => Signature::Valid,
        Some(_) => Signature::Wrong("another account".into()),
        None => Signature::Missing,
    }
}
