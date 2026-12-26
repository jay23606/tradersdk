//! Orders and fills of the account as they happen.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use serde::Deserialize;
use serde_json::{json, Value};
use tradersdk_core::exchange::*;
use tradersdk_core::utils::{hmac_sign, timestamp_ms};
use tradersdk_core::ws::{Frame, Ping, WsConfig, WsConnection};

use crate::api::refusal;
use crate::config::{NAME, PRIVATE_WS};
use crate::history::numbered;
use crate::md5;
use crate::trader::LbankTrader;
use crate::wire::{ExecutionRow, Names, OrderRow};

/// LBank asks for a ping every 20 seconds and answers it, so a longer silence
/// is a dead connection.
const PING_EVERY: Duration = Duration::from_secs(20);
const SILENCE: Duration = Duration::from_secs(60);

/// How long to wait for the answer to the sign-in and to a subscription.
const ANSWER: Duration = Duration::from_secs(10);

/// How often new listings are looked for.
const NEW_LISTINGS: Duration = Duration::from_secs(3_600);

/// Fills without an id that are remembered to tell equal ones apart.
const REMEMBERED: usize = 10_000;

/// Signed in as one of these, the answer is a success.
const SIGNED_IN: &str = "200";

#[derive(Deserialize)]
struct Message {
    op: Option<String>,
    ts: Option<Value>,
    tid: Option<String>,
    #[serde(default)]
    tps: Value,
    #[serde(default)]
    data: Value,
}

fn read(text: &str) -> ExchangeResult<Message> {
    serde_json::from_str(text)
        .map_err(|error| ExchangeError::invalid_response(NAME, format!("account stream: {error}")))
}

fn ping() -> String {
    json!({ "op": "ping", "ts": timestamp_ms() }).to_string()
}

/// The answer to a ping of the server.
fn pong(message: &Message) -> Option<String> {
    (message.op.as_deref() == Some("ping"))
        .then(|| json!({ "op": "pong", "ts": message.ts }).to_string())
}

/// The signature of the sign-in: the parameters in order, their MD5 in capital
/// hex, and the HMAC of that.
pub(crate) fn sign_in_signature(secret: &str, key: &str, at_ms: i64) -> String {
    let params = format!("api_key={key}&timestamp={at_ms}");
    let digest = hex::encode_upper(md5::digest(params.as_bytes()));
    hmac_sign(secret, &digest)
}

pub(crate) struct Feed {
    trader: LbankTrader,
    book: Arc<InstrumentBook>,
    numbers: HashMap<String, u32>,
}

impl Feed {
    pub fn new(trader: LbankTrader) -> Self {
        Self {
            trader,
            book: Arc::default(),
            numbers: HashMap::new(),
        }
    }

    fn event(&mut self, topic: &str, row: Value) -> ExchangeResult<Option<AccountEvent>> {
        let unreadable = |error: serde_json::Error| {
            ExchangeError::invalid_response(NAME, format!("account stream, {topic}: {error}"))
        };
        if topic.ends_with("TradingOrders") {
            let row: OrderRow = serde_json::from_value(row).map_err(unreadable)?;
            let order = row.order(Names(&self.book), self.trader.market_type())?;
            return Ok(Some(AccountEvent::Order(order)));
        }
        if topic.ends_with("TradingTrade") {
            let row: ExecutionRow = serde_json::from_value(row).map_err(unreadable)?;
            let made = row.made_id();
            let mut fill = row.fill(Names(&self.book))?;
            if let Some(made) = made {
                if self.numbers.len() >= REMEMBERED {
                    self.numbers.clear();
                }
                fill.fill_id = numbered(&mut self.numbers, made);
            }
            return Ok(Some(AccountEvent::Fill(fill)));
        }
        Ok(None)
    }
}

/// Send a request and wait until it is accepted.
async fn ask(socket: &mut WsConnection, op: &str, tid: &str, request: Value) -> ExchangeResult<()> {
    socket.send(request.to_string()).await?;
    let answer = async {
        loop {
            let Frame::Text(text) = socket.next().await? else {
                continue;
            };
            let message = read(&text)?;
            if let Some(pong) = pong(&message) {
                socket.send(pong).await?;
                continue;
            }
            let ours = message
                .tid
                .as_deref()
                .is_none_or(|got| got.is_empty() || got == tid);
            if message.op.as_deref() == Some(op) && ours {
                return ExchangeResult::Ok(message);
            }
        }
    };
    let message = tokio::time::timeout(ANSWER, answer).await.map_err(|_| {
        ExchangeError::new(ErrorKind::Timeout, NAME, format!("no answer to {op}"))
    })??;
    let code = match &message.data["code"] {
        Value::String(code) => code.clone(),
        code => code.to_string(),
    };
    if code == SIGNED_IN {
        return Ok(());
    }
    let text = message.data["message"]
        .as_str()
        .unwrap_or("no reason given");
    let kind = match (op, code.as_str()) {
        ("login", "1000001" | "1703401") => ErrorKind::Authentication,
        (_, "40001" | "1703401" | "1703403") => ErrorKind::PermissionDenied,
        _ => refusal(&code, text).kind(),
    };
    Err(ExchangeError::new(kind, NAME, format!("{op}: {text}")).with_code(code))
}

#[async_trait]
impl AccountFeed for Feed {
    async fn open(&mut self) -> ExchangeResult<WsConnection> {
        let config = self.trader.api().config();
        let credentials = config.require_credentials(NAME)?;
        let host = config.choose(NAME, PRIVATE_WS, None)?;
        self.book = self.trader.instruments().await?;
        let settings = WsConfig::new(NAME, config.ws_url(host))
            .ping(Ping::Text(PING_EVERY, ping))
            .idle_timeout(SILENCE);
        let mut socket = WsConnection::connect(settings).await?;

        let now = timestamp_ms();
        let key = credentials.api_key.expose();
        let secret = credentials.api_secret.expose();
        let login = json!({
            "op": "login",
            "isPrivate": true,
            "ts": now,
            "tid": "login",
            "tps": [{ "p": {
                "api_key": key,
                "timestamp": now,
                "sign": sign_in_signature(secret, key, now),
            }}],
        });
        ask(&mut socket, "login", "login", login).await?;

        let market = match self.trader.market_type() {
            MarketType::Spot => "spot",
            MarketType::Swap => "future",
        };
        for rows in ["Orders", "Trade"] {
            let topic = format!("{market}Trading{rows}");
            let request = json!({
                "op": "sub",
                "ts": timestamp_ms(),
                "tid": topic,
                "tps": [{ "t": topic, "ch": "tradingMaker", "p": {} }],
            });
            ask(&mut socket, "sub", &topic, request).await?;
        }
        Ok(socket)
    }

    fn on_frame(&mut self, frame: Frame, out: &mut FeedOutput) -> ExchangeResult<()> {
        let Frame::Text(text) = frame else {
            return Ok(());
        };
        let message = read(&text)?;
        if let Some(pong) = pong(&message) {
            out.replies.push(pong);
            return Ok(());
        }
        // Answers to requests name the request, pushes only the topic.
        if message.op.is_some() {
            return Ok(());
        }
        let topic = match &message.tps {
            Value::Array(topics) => topics.first().unwrap_or(&Value::Null),
            topic => topic,
        };
        let Some(topic) = topic["t"].as_str().map(str::to_owned) else {
            return Ok(());
        };
        let rows = match message.data {
            Value::Array(rows) => rows,
            Value::Null => Vec::new(),
            row => vec![row],
        };
        for row in rows {
            let event = self.event(&topic, row);
            out.events
                .extend(event.unwrap_or_else(|error| Some(AccountEvent::Unreadable(error))));
        }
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

#[cfg(test)]
mod tests {
    use super::*;

    /// Made with openssl from the rule in the documentation, not with this
    /// code.
    #[test]
    fn signs_the_sign_in() {
        assert_eq!(
            sign_in_signature("test-secret", "your-api-key", 1_710_000_000_000),
            "5c39466baee846f0df819481f14420db56ea32987870ea1ad69d5c41cdfa0944"
        );
    }
}
