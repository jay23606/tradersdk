//! Orders and fills of the account as they happen.

use std::collections::{HashSet, VecDeque};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use serde::Deserialize;
use serde_json::{json, Value};
use tradersdk_core::exchange::*;
use tradersdk_core::utils::{hmac_sign, timestamp_ms};
use tradersdk_core::ws::{Frame, WsConfig, WsConnection};

use crate::api::refusal;
use crate::config::{NAME, SETTLE, SILENCE, USER_WS, USER_WS_TEST};
use crate::orders::heartbeat;
use crate::trader::CryptocomTrader;
use crate::wire::{FillRow, Head, OrderRow};

/// How long to wait for the answer to the sign-in and to the subscription.
const ANSWER: Duration = Duration::from_secs(10);

/// How often new listings are looked for.
const NEW_LISTINGS: Duration = Duration::from_secs(3_600);

/// Most trades remembered, so that one sent again is not reported again.
const REMEMBERED: usize = 4096;

const CHANNELS: [&str; 3] = ["user.order", "user.trade", "user.advance.order"];

/// Rows of a channel.
#[derive(Deserialize)]
struct Push {
    result: Option<Rows>,
}

#[derive(Deserialize)]
struct Rows {
    #[serde(default)]
    channel: String,
    #[serde(default)]
    data: Vec<Value>,
}

fn unreadable(error: serde_json::Error) -> ExchangeError {
    ExchangeError::invalid_response(NAME, format!("account stream: {error}"))
}

pub(crate) struct Feed {
    trader: CryptocomTrader,
    book: Arc<InstrumentBook>,
    trades: VecDeque<String>,
    seen: HashSet<String>,
}

impl Feed {
    pub fn new(trader: CryptocomTrader) -> Self {
        Self {
            trader,
            book: Arc::default(),
            trades: VecDeque::new(),
            seen: HashSet::new(),
        }
    }

    /// Whether this is the first time a trade is seen.
    fn is_new(&mut self, trade_id: &str) -> bool {
        if !self.seen.insert(trade_id.to_owned()) {
            return false;
        }
        if self.trades.len() == REMEMBERED {
            if let Some(oldest) = self.trades.pop_front() {
                self.seen.remove(&oldest);
            }
        }
        self.trades.push_back(trade_id.to_owned());
        true
    }

    /// `None` for a row of the other market or a trade already reported.
    fn event(&mut self, channel: &str, row: Value) -> ExchangeResult<Option<AccountEvent>> {
        Ok(match channel {
            "user.order" | "user.advance.order" => {
                let row: OrderRow = serde_json::from_value(row).map_err(unreadable)?;
                let names = self.trader.names(&self.book);
                if !names.has(&row.instrument_name) {
                    return Ok(None);
                }
                self.trader.note(&row);
                Some(AccountEvent::Order(row.order(names)?))
            }
            "user.trade" => {
                let row: FillRow = serde_json::from_value(row).map_err(unreadable)?;
                let names = self.trader.names(&self.book);
                if !names.has(&row.instrument_name) {
                    return Ok(None);
                }
                let trade_id = row.trade_id.clone();
                let fill = row.fill(names)?;
                self.is_new(&trade_id).then_some(AccountEvent::Fill(fill))
            }
            _ => None,
        })
    }
}

/// The next message that is not a heartbeat.
async fn answer(socket: &mut WsConnection, id: i64, what: &str) -> ExchangeResult<Head> {
    let answer = async {
        loop {
            let Frame::Text(text) = socket.next().await? else {
                continue;
            };
            let head: Head = serde_json::from_str(&text).map_err(unreadable)?;
            if head.method.as_deref() == Some("public/heartbeat") {
                if let Some(beat) = head.id {
                    socket.send(heartbeat(beat)).await?;
                }
                continue;
            }
            if head.code.is_some() && (head.id == Some(id) || head.id == Some(-1)) {
                // Updates of channels come with -1 too and are not an answer.
                if head.id == Some(-1) && head.code == Some(0) {
                    continue;
                }
                return ExchangeResult::Ok(head);
            }
        }
    };
    tokio::time::timeout(ANSWER, answer)
        .await
        .map_err(|_| ExchangeError::new(ErrorKind::Timeout, NAME, format!("no answer to {what}")))?
}

/// Fail unless the answer says that the request was taken.
fn accepted(head: &Head, what: &str, otherwise: ErrorKind) -> ExchangeResult<()> {
    let code = head.code.unwrap_or_default();
    if code == 0 {
        return Ok(());
    }
    let error = refusal(code, head.message.as_deref().unwrap_or_default(), what);
    Err(match error.kind() {
        ErrorKind::Exchange | ErrorKind::InvalidOrder => error.with_kind(otherwise),
        _ => error,
    })
}

/// Open a connection to `host` and sign in.
pub(crate) async fn sign_in(config: &ExchangeConfig, host: &str) -> ExchangeResult<WsConnection> {
    let credentials = config.require_credentials(NAME)?;
    let settings = WsConfig::new(NAME, config.ws_url(host)).idle_timeout(SILENCE);
    let mut socket = WsConnection::connect(settings).await?;
    // The exchange asks to wait before the first request, so that the request
    // limit of the connection is not counted on a part of a second.
    if config.ws_host.is_none() {
        tokio::time::sleep(SETTLE).await;
    }
    let method = "public/auth";
    let id = 1;
    let key = credentials.api_key.expose();
    let nonce = timestamp_ms();
    let payload = format!("{method}{id}{key}{nonce}");
    let request = json!({
        "id": id,
        "method": method,
        "api_key": key,
        "sig": hmac_sign(credentials.api_secret.expose(), &payload),
        "nonce": nonce,
    });
    socket.send(request.to_string()).await?;
    let head = answer(&mut socket, id, method).await?;
    accepted(&head, method, ErrorKind::Authentication)?;
    Ok(socket)
}

#[async_trait]
impl AccountFeed for Feed {
    async fn open(&mut self) -> ExchangeResult<WsConnection> {
        let config = self.trader.api().config();
        config.require_credentials(NAME)?;
        let host = config.choose(NAME, USER_WS, Some(USER_WS_TEST))?;
        self.book = self.trader.instruments().await?;
        let mut socket = sign_in(config, host).await?;
        let id = 2;
        let request = json!({
            "id": id,
            "method": "subscribe",
            "params": { "channels": CHANNELS },
            "nonce": timestamp_ms(),
        });
        socket.send(request.to_string()).await?;
        let head = answer(&mut socket, id, "subscribe").await?;
        accepted(&head, "subscribe", ErrorKind::PermissionDenied)?;
        Ok(socket)
    }

    fn on_frame(&mut self, frame: Frame, out: &mut FeedOutput) -> ExchangeResult<()> {
        let Frame::Text(text) = frame else {
            return Ok(());
        };
        let head: Head = serde_json::from_str(&text).map_err(unreadable)?;
        if head.method.as_deref() == Some("public/heartbeat") {
            out.replies.extend(head.id.map(heartbeat));
            return Ok(());
        }
        // A refused channel would leave the reader without its events.
        accepted(&head, "subscribe", ErrorKind::PermissionDenied)?;
        let push: Push = serde_json::from_str(&text).map_err(unreadable)?;
        let Some(rows) = push.result else {
            return Ok(());
        };
        for row in rows.data {
            let event = self.event(&rows.channel, row);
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
