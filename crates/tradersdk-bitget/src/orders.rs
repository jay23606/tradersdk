//! Orders over the WebSocket.
//!
//! Only regular orders of spot and of USDT perpetuals can be placed and
//! cancelled this way:
//! <https://www.bitget.com/docs/classic/websocket/contract/private/Place-Order-Channel>.
//! There is no channel to change an order, for trigger orders or for many
//! orders at once.

use async_trait::async_trait;
use serde::de::DeserializeOwned;
use serde::Deserialize;
use serde_json::{json, Map, Value};
use tradersdk_core::exchange::*;
use tradersdk_core::num;
use tradersdk_core::ws::WsConnection;

use crate::account::sign_in;
use crate::api::{refusal, Answer};
use crate::config::{private_ws, NAME};

/// The product whose orders the contract channels take.
const PRODUCT: &str = "USDT-FUTURES";

/// The instrument type of spot.
const SPOT: &str = "SPOT";

/// The fields a place channel documents. A body with any other field has to go
/// over HTTP: nothing says what the socket would do with it.
const SPOT_PLACE: &[&str] = &[
    "orderType",
    "side",
    "size",
    "force",
    "price",
    "clientOid",
    "stpMode",
];
const CONTRACT_PLACE: &[&str] = &[
    "orderType",
    "side",
    "size",
    "force",
    "price",
    "clientOid",
    "marginCoin",
    "marginMode",
    "tradeSide",
    "reduceOnly",
    "presetStopSurplusPrice",
    "presetStopLossPrice",
    "stpMode",
];

/// The fields of the cancel channels of both markets.
const CANCEL: &[&str] = &["orderId", "clientOid"];

/// The order connection of an account.
pub(crate) struct Protocol {
    pub config: ExchangeConfig,
}

#[derive(Deserialize)]
struct Reply {
    #[serde(default)]
    event: String,
    #[serde(default, with = "num::text_opt")]
    code: Option<String>,
    #[serde(default)]
    msg: String,
    #[serde(default)]
    arg: Vec<Arg>,
}

#[derive(Deserialize)]
struct Arg {
    #[serde(default)]
    id: String,
    #[serde(default)]
    params: Value,
}

#[async_trait]
impl OrderProtocol for Protocol {
    async fn open(&self) -> ExchangeResult<WsConnection> {
        // Nothing says that demo trading takes orders over a socket.
        if self.config.testnet {
            let message = "demo trading has no order WebSocket";
            return Err(ExchangeError::unsupported(NAME, message));
        }
        sign_in(&self.config, private_ws().0).await
    }

    /// The answer to a ping is the text `pong`, which is no JSON.
    fn read(&self, text: &str) -> Incoming {
        let Ok(reply) = serde_json::from_str::<Reply>(text) else {
            return Incoming::Other;
        };
        match (reply.event.as_str(), reply.arg.into_iter().next()) {
            ("trade" | "error", Some(arg)) if !arg.id.is_empty() => Incoming::Answer(arg.id),
            _ => Incoming::Other,
        }
    }
}

/// A request the socket takes, made out of the one for the HTTP API.
pub(crate) struct Frame {
    channel: &'static str,
    inst_type: &'static str,
    inst_id: String,
    params: Map<String, Value>,
}

impl Frame {
    /// `None` when the request has to go over HTTP: the path has no channel, or
    /// the body has a field or a product that the channel does not document.
    pub fn new(path: &str, body: &Value) -> Option<Self> {
        let (channel, spot, fields) = match path {
            "/api/v2/spot/trade/place-order" => ("place-order", true, SPOT_PLACE),
            "/api/v2/spot/trade/cancel-order" => ("cancel-order", true, CANCEL),
            "/api/v2/mix/order/place-order" => ("place-order", false, CONTRACT_PLACE),
            "/api/v2/mix/order/cancel-order" => ("cancel-order", false, CANCEL),
            _ => return None,
        };
        let mut params = body.as_object()?.clone();
        let inst_id = params.remove("symbol")?.as_str()?.to_owned();
        let inst_type = match spot {
            true => SPOT,
            false => {
                if params.remove("productType")? != PRODUCT {
                    return None;
                }
                // The HTTP cancel names the margin coin, the channel does not.
                if channel == "cancel-order" {
                    params.remove("marginCoin");
                }
                PRODUCT
            }
        };
        if !params.keys().all(|key| fields.contains(&key.as_str())) {
            return None;
        }
        Some(Self {
            channel,
            inst_type,
            inst_id,
            params,
        })
    }

    pub fn message(&self, id: &str) -> String {
        json!({
            "op": "trade",
            "args": [{
                "id": id,
                "instType": self.inst_type,
                "instId": self.inst_id,
                "channel": self.channel,
                "params": self.params,
            }],
        })
        .to_string()
    }
}

/// Read an answer. The codes go through the table of the HTTP API.
pub(crate) fn decode<T: DeserializeOwned>(text: &str) -> ExchangeResult<Answer<T>> {
    let unreadable = |what: &dyn std::fmt::Display| {
        ExchangeError::invalid_response(NAME, format!("order connection: {what}"))
    };
    let reply: Reply = serde_json::from_str(text).map_err(|error| unreadable(&error))?;
    let code = reply
        .code
        .ok_or_else(|| unreadable(&"an answer without a code"))?;
    if code != "0" {
        return Err(refusal(&code, &reply.msg));
    }
    if reply.event != "trade" {
        return Err(unreadable(&"an error with the code of a success"));
    }
    // Only an answer that names the order says that it was taken.
    let params = reply.arg.into_iter().next().map(|arg| arg.params);
    let named = params.filter(|params| {
        ["orderId", "clientOid"]
            .iter()
            .any(|field| !params[field].is_null())
    });
    let params = named.ok_or_else(|| unreadable(&"an answer that names no order"))?;
    let data = serde_json::from_value(params).map_err(|error| unreadable(&error))?;
    Ok(Answer {
        data,
        time_us: None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wire::Ids;

    fn protocol() -> Protocol {
        Protocol {
            config: ExchangeConfig::new(MarketType::Swap),
        }
    }

    fn answer(event: &str, code: Value, params: Value) -> String {
        json!({
            "event": event,
            "arg": [{"id": "abc", "instType": "SPOT", "channel": "place-order",
                "instId": "BTCUSDT", "params": params}],
            "code": code,
            "msg": "Success",
        })
        .to_string()
    }

    #[test]
    fn answers_are_told_apart_from_the_rest() {
        let protocol = protocol();
        for event in ["trade", "error"] {
            let text = answer(event, json!(0), json!({}));
            assert!(matches!(protocol.read(&text), Incoming::Answer(id) if id == "abc"));
        }
        for text in [
            "pong",
            r#"{"event":"login","code":"0","msg":""}"#,
            r#"{"event":"error","code":30004,"msg":"not logged in"}"#,
        ] {
            assert!(matches!(protocol.read(text), Incoming::Other), "{text}");
        }
    }

    #[test]
    fn only_an_accepted_and_named_order_is_a_success() {
        let ids = json!({"orderId": "7310042", "clientOid": "mine"});
        for code in [json!(0), json!("0")] {
            let text = answer("trade", code, ids.clone());
            let ids = decode::<Ids>(&text).map(|answer| answer.data.order_id);
            assert_eq!(ids.unwrap().as_deref(), Some("7310042"));
        }
        for (text, kind) in [
            (
                answer("error", json!(43012), ids.clone()),
                ErrorKind::InsufficientFunds,
            ),
            (
                answer("trade", json!("43012"), ids.clone()),
                ErrorKind::InsufficientFunds,
            ),
            (
                answer("error", json!(0), ids.clone()),
                ErrorKind::InvalidResponse,
            ),
            (
                answer("trade", json!(0), json!({})),
                ErrorKind::InvalidResponse,
            ),
            (
                r#"{"event":"trade","arg":[{"id":"abc"}]}"#.to_owned(),
                ErrorKind::InvalidResponse,
            ),
        ] {
            let error = decode::<Ids>(&text).map(|_| ()).unwrap_err();
            assert_eq!(error.kind(), kind, "{text}");
        }
    }

    #[test]
    fn what_the_channel_does_not_document_goes_over_http() {
        let place = "/api/v2/mix/order/place-order";
        let body = json!({"symbol": "BTCUSDT", "productType": "USDT-FUTURES", "size": "1"});
        assert!(Frame::new(place, &body).is_some());
        let mut usdc = body.clone();
        usdc["productType"] = json!("USDC-FUTURES");
        let mut execute = body.clone();
        execute["presetStopLossExecutePrice"] = json!("1");
        for body in [usdc, execute] {
            assert!(Frame::new(place, &body).is_none(), "{body}");
        }
        assert!(Frame::new("/api/v2/mix/order/place-plan-order", &body).is_none());
        let exit = json!({"symbol": "BTCUSDT", "orderId": "1", "tpslType": "tpsl"});
        assert!(Frame::new("/api/v2/spot/trade/cancel-order", &exit).is_none());
    }
}
