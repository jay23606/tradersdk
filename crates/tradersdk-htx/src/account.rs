//! Orders and fills of the account as they happen.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use rust_decimal::Decimal;
use serde_json::{json, Value};
use tradersdk_core::exchange::*;
use tradersdk_core::http::query;
use tradersdk_core::utils::timestamp_ms;
use tradersdk_core::ws::{Frame, Packing, WsConfig, WsConnection};

use crate::api::{check, host_of, sign, utc};
use crate::config::{INVERSE_ACCOUNT_WS, LINEAR_ACCOUNT_WS, NAME, SPOT_ACCOUNT_WS};
use crate::orders::{pong, Venue};
use crate::trader::HtxTrader;
use crate::wire::{self, ContractFill, ContractOrder, Names};

/// HTX pings contract connections every 5 seconds and spot ones every 20, so a
/// longer silence is a dead connection.
const CONTRACT_SILENCE: Duration = Duration::from_secs(30);
const SPOT_SILENCE: Duration = Duration::from_secs(60);

/// How long to wait for the answer to the sign-in and to a subscription.
const ANSWER: Duration = Duration::from_secs(10);

/// How often new listings are looked for.
const NEW_LISTINGS: Duration = Duration::from_secs(3_600);

/// Send a request and wait for the message that answers it, answering pings
/// meanwhile.
async fn ask(
    socket: &mut WsConnection,
    venue: Venue,
    request: Value,
    refused: ErrorKind,
    answers: impl Fn(&Value) -> bool,
) -> ExchangeResult<()> {
    socket.send(request.to_string()).await?;
    let answer = async {
        loop {
            let Frame::Text(text) = socket.next().await? else {
                continue;
            };
            let message: Value = serde_json::from_str(&text).map_err(|error| {
                ExchangeError::invalid_response(NAME, format!("account stream: {error}"))
            })?;
            if let Some(reply) = pong(venue, &message) {
                socket.send(reply).await?;
            } else if answers(&message) {
                return ExchangeResult::Ok(message);
            }
        }
    };
    let message = tokio::time::timeout(ANSWER, answer)
        .await
        .map_err(|_| ExchangeError::new(ErrorKind::Timeout, NAME, "no answer on the socket"))??;
    check(&message).map_err(|error| match error.kind() {
        ErrorKind::Exchange => {
            let code = error.code().unwrap_or_default().to_owned();
            ExchangeError::new(refused, NAME, error.to_string()).with_code(code)
        }
        _ => error,
    })
}

/// Open a connection to `host` and sign in.
pub(crate) async fn sign_in(
    config: &ExchangeConfig,
    host: &str,
    venue: Venue,
) -> ExchangeResult<WsConnection> {
    let credentials = config.require_credentials(NAME)?;
    let url = config.ws_url(host);
    let mut settings = WsConfig::new(NAME, url.clone());
    settings = match venue {
        Venue::Spot => settings.idle_timeout(SPOT_SILENCE),
        Venue::Linear | Venue::Inverse => settings
            .packed(Packing::Gzip)
            .idle_timeout(CONTRACT_SILENCE),
    };
    let mut socket = WsConnection::connect(settings).await?;

    let key = credentials.api_key.expose();
    let stamp = utc(timestamp_ms());
    // The path of the address that is signed is that of the real host.
    let path = &host[host.find("://").map_or(0, |at| at + 3)..];
    let path = path.find('/').map_or("/", |at| &path[at..]);
    let (names, version) = match venue {
        Venue::Spot => (
            [
                "accessKey",
                "signatureMethod",
                "signatureVersion",
                "timestamp",
            ],
            "2.1",
        ),
        Venue::Linear | Venue::Inverse => (
            [
                "AccessKeyId",
                "SignatureMethod",
                "SignatureVersion",
                "Timestamp",
            ],
            "2",
        ),
    };
    let values = [key, "HmacSHA256", version, stamp.as_str()];
    let sorted = query(names.into_iter().zip(values));
    let signature = sign(
        credentials.api_secret.expose(),
        "GET",
        host_of(&url),
        path,
        &sorted,
    );
    let request = match venue {
        Venue::Spot => json!({
            "action": "req",
            "ch": "auth",
            "params": {
                "authType": "api",
                "accessKey": key,
                "signatureMethod": "HmacSHA256",
                "signatureVersion": version,
                "timestamp": stamp,
                "signature": signature,
            },
        }),
        Venue::Linear | Venue::Inverse => json!({
            "op": "auth",
            "type": "api",
            "AccessKeyId": key,
            "SignatureMethod": "HmacSHA256",
            "SignatureVersion": version,
            "Timestamp": stamp,
            "Signature": signature,
        }),
    };
    let answers = |message: &Value| match venue {
        Venue::Spot => message["ch"] == "auth",
        Venue::Linear | Venue::Inverse => message["op"] == "auth",
    };
    ask(
        &mut socket,
        venue,
        request,
        ErrorKind::Authentication,
        answers,
    )
    .await?;
    Ok(socket)
}

fn unreadable(error: serde_json::Error) -> ExchangeError {
    ExchangeError::invalid_response(NAME, format!("account stream: {error}"))
}

/// The private stream of one venue.
pub(crate) struct Feed {
    trader: HtxTrader,
    venue: Venue,
    book: Arc<InstrumentBook>,
    /// Coins bought by spot market buys that are still running, by order id.
    /// HTX counts what such an order has done in the money spent.
    bought: HashMap<String, Decimal>,
}

impl Feed {
    pub fn new(trader: HtxTrader, venue: Venue) -> Self {
        Self {
            trader,
            venue,
            book: Arc::default(),
            bought: HashMap::new(),
        }
    }

    fn contract_order(&self, row: &Value) -> ExchangeResult<AccountEvent> {
        let row: ContractOrder = serde_json::from_value(row.clone()).map_err(unreadable)?;
        let names = Names { book: &self.book };
        Ok(AccountEvent::Order(row.order(names)?))
    }

    fn contract_fill(&self, row: Value) -> ExchangeResult<AccountEvent> {
        let row: ContractFill = serde_json::from_value(row).map_err(unreadable)?;
        let names = Names { book: &self.book };
        Ok(AccountEvent::Fill(row.fill(names)?))
    }

    fn linear(&self, message: &Value, out: &mut Vec<ExchangeResult<AccountEvent>>) {
        match message["topic"].as_str() {
            Some("orders") => out.push(self.contract_order(&message["data"])),
            Some("trade") => {
                for row in message["data"].as_array().into_iter().flatten() {
                    out.push(self.contract_fill(row.clone()));
                }
            }
            _ => {}
        }
    }

    /// A push of coin margined contracts is an order with its fills in it.
    fn inverse(&self, message: &Value, out: &mut Vec<ExchangeResult<AccountEvent>>) {
        let topic = message["topic"].as_str().unwrap_or_default();
        if !topic.starts_with("orders") {
            return;
        }
        for trade in message["trade"].as_array().into_iter().flatten() {
            let mut row = trade.clone();
            for name in [
                "contract_code",
                "direction",
                "order_id_str",
                "client_order_id",
                "fee_asset",
            ] {
                row[name] = message[name].clone();
            }
            out.push(self.contract_fill(row));
        }
        out.push(self.contract_order(message));
    }

    fn spot(&mut self, message: &Value, out: &mut Vec<ExchangeResult<AccountEvent>>) {
        let channel = message["ch"].as_str().unwrap_or_default();
        if message["action"] != "push" {
            return;
        }
        let names = Names { book: &self.book };
        let data = &message["data"];
        if channel.starts_with("orders#") {
            out.push(wire::spot_push(data, names, &mut self.bought));
        } else if channel.starts_with("trade.clearing#") && data["eventType"] == "trade" {
            out.push(wire::spot_clearing(data, names));
        }
    }
}

#[async_trait]
impl AccountFeed for Feed {
    async fn open(&mut self) -> ExchangeResult<WsConnection> {
        let config = self.trader.api().config();
        config.require_credentials(NAME)?;
        let host = match self.venue {
            Venue::Spot => SPOT_ACCOUNT_WS,
            Venue::Linear => LINEAR_ACCOUNT_WS,
            Venue::Inverse => INVERSE_ACCOUNT_WS,
        };
        self.book = self.trader.instruments().await?;
        // A buy that filled while the stream was down is not known in full.
        self.bought.clear();
        let venue = self.venue;
        let mut socket = sign_in(config, host, venue).await?;
        let refused = ErrorKind::PermissionDenied;
        match venue {
            Venue::Spot => {
                for channel in ["orders#*", "trade.clearing#*#0"] {
                    let request = json!({ "action": "sub", "ch": channel });
                    let answers =
                        |message: &Value| message["action"] == "sub" && message["ch"] == channel;
                    ask(&mut socket, venue, request, refused, answers).await?;
                }
            }
            Venue::Linear => {
                for topic in ["orders", "trade"] {
                    let request = json!({
                        "op": "sub",
                        "cid": topic,
                        "topic": topic,
                        "contract_code": "*",
                    });
                    let answers =
                        |message: &Value| message["op"] == "sub" && message["topic"] == topic;
                    ask(&mut socket, venue, request, refused, answers).await?;
                }
            }
            Venue::Inverse => {
                let topic = "orders.*";
                let request = json!({ "op": "sub", "cid": "orders", "topic": topic });
                let answers = |message: &Value| message["op"] == "sub";
                ask(&mut socket, venue, request, refused, answers).await?;
            }
        }
        Ok(socket)
    }

    fn on_frame(&mut self, frame: Frame, out: &mut FeedOutput) -> ExchangeResult<()> {
        let Frame::Text(text) = frame else {
            return Ok(());
        };
        let message: Value = serde_json::from_str(&text).map_err(unreadable)?;
        if let Some(reply) = pong(self.venue, &message) {
            out.replies.push(reply);
            return Ok(());
        }
        if message["op"] == "close" {
            return Err(ExchangeError::new(
                ErrorKind::WebSocket,
                NAME,
                "HTX closes the connection",
            ));
        }
        let mut events = Vec::new();
        match self.venue {
            Venue::Spot => self.spot(&message, &mut events),
            Venue::Linear if message["op"] == "notify" => self.linear(&message, &mut events),
            Venue::Inverse if message["op"] == "notify" => self.inverse(&message, &mut events),
            _ => {}
        }
        out.events.extend(
            events
                .into_iter()
                .map(|event| event.unwrap_or_else(AccountEvent::Unreadable)),
        );
        Ok(())
    }

    fn refresh_every(&self) -> Option<Duration> {
        Some(NEW_LISTINGS)
    }

    async fn refresh(&mut self) -> ExchangeResult<()> {
        // The old list serves until the next time.
        if let Ok(book) = self.trader.instruments().await {
            self.book = book;
        }
        Ok(())
    }
}
