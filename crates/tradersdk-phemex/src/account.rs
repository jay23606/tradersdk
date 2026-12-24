//! Orders and fills of the account as they happen.
//!
//! Perpetuals send them on two topics, one for USDT and USDC contracts and one
//! for inverse ones. Spot sends them with the wallets.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{json, Value};
use tradersdk_core::exchange::*;
use tradersdk_core::utils::{hmac_sign, timestamp_secs};
use tradersdk_core::ws::{Frame, Ping, WsConfig, WsConnection};

use crate::api::refusal;
use crate::config::{NAME, PING, PING_EVERY, SILENCE, WS, WS_TEST};
use crate::trader::PhemexTrader;
use crate::wire::{self, Row};

/// How long to wait for the answer to the sign-in and to a subscription.
const ANSWER: Duration = Duration::from_secs(10);

/// How long a signature of the sign-in is valid. Phemex allows two minutes.
const VALID_SECS: i64 = 60;

/// How often new listings are looked for.
const NEW_LISTINGS: Duration = Duration::from_secs(3_600);

fn read(text: &str) -> ExchangeResult<Value> {
    serde_json::from_str(text)
        .map_err(|error| ExchangeError::invalid_response(NAME, format!("account stream: {error}")))
}

pub(crate) struct Feed {
    trader: PhemexTrader,
    book: Arc<InstrumentBook>,
}

impl Feed {
    pub fn new(trader: PhemexTrader) -> Self {
        Self {
            trader,
            book: Arc::default(),
        }
    }

    /// The events of one row of orders: the state of the order, and the trade
    /// when the row reports one.
    fn order_row(&self, row: &Value, out: &mut Vec<AccountEvent>) -> ExchangeResult<()> {
        let row = Row(row);
        let Some(instrument) = self.instrument_of(row)? else {
            return Ok(());
        };
        let meta = self.trader.meta(&instrument)?;
        self.trader.remember(row);
        out.push(AccountEvent::Order(wire::order(row, &instrument, &meta)?));
        let traded = matches!(row.text(&["execStatus"]), Some("MakerFill" | "TakerFill"));
        if traded && wire::is_trade(row) {
            out.push(AccountEvent::Fill(wire::fill(row, &instrument, &meta)?));
        }
        Ok(())
    }

    fn fill_row(&self, row: &Value, out: &mut Vec<AccountEvent>) -> ExchangeResult<()> {
        let row = Row(row);
        let Some(instrument) = self.instrument_of(row)? else {
            return Ok(());
        };
        let meta = self.trader.meta(&instrument)?;
        if wire::is_trade(row) {
            out.push(AccountEvent::Fill(wire::fill(row, &instrument, &meta)?));
        }
        Ok(())
    }

    /// `None` for a symbol of the other market: a key of both gets all of
    /// them.
    fn instrument_of(&self, row: Row<'_>) -> ExchangeResult<Option<Arc<Instrument>>> {
        let symbol = row.need_text(&["symbol"])?;
        let spot = self.trader.market_type() == MarketType::Spot;
        if symbol.starts_with('s') != spot {
            return Ok(None);
        }
        self.book.find(NAME, symbol).map(Some)
    }
}

/// Send a request and wait until it is accepted.
async fn ask(
    socket: &mut WsConnection,
    id: u64,
    method: &str,
    params: Value,
) -> ExchangeResult<()> {
    let request = json!({ "method": method, "params": params, "id": id });
    socket.send(request.to_string()).await?;
    let answer = async {
        loop {
            let Frame::Text(text) = socket.next().await? else {
                continue;
            };
            let message = read(&text)?;
            // The answer to a ping has the id 0.
            if message["id"] == id {
                return ExchangeResult::Ok(message);
            }
        }
    };
    let message = tokio::time::timeout(ANSWER, answer).await.map_err(|_| {
        ExchangeError::new(ErrorKind::Timeout, NAME, format!("no answer to {method}"))
    })??;
    let error = &message["error"];
    if error.is_null() && message["result"]["status"] == "success" {
        return Ok(());
    }
    let code = error["code"].as_i64().unwrap_or_default();
    let text = error["message"].as_str().unwrap_or("refused");
    let text = format!("{method}: {text}");
    let refused = refusal(code, &text);
    // A sign-in that is refused does not get better by trying again.
    match (method, refused.kind()) {
        (_, ErrorKind::RateLimited | ErrorKind::Unavailable | ErrorKind::PermissionDenied) => {
            Err(refused)
        }
        ("user.auth", _) => {
            Err(ExchangeError::new(ErrorKind::Authentication, NAME, text).with_code(code))
        }
        _ => Err(refused),
    }
}

#[async_trait]
impl AccountFeed for Feed {
    async fn open(&mut self) -> ExchangeResult<WsConnection> {
        let api = self.trader.api();
        let credentials = api.config().require_credentials(NAME)?;
        let host = api.config().choose(NAME, WS, Some(WS_TEST))?;
        self.book = self.trader.instruments().await?;
        let settings = WsConfig::new(NAME, api.config().ws_url(host))
            .ping(Ping::Text(PING_EVERY, || PING.to_owned()))
            .idle_timeout(SILENCE);
        let mut socket = WsConnection::connect(settings).await?;
        let expiry = timestamp_secs() + VALID_SECS;
        let key = credentials.api_key.expose();
        let signature = hmac_sign(credentials.api_secret.expose(), &format!("{key}{expiry}"));
        let params = json!(["API", key, signature, expiry]);
        ask(&mut socket, 1, "user.auth", params).await?;
        let topics: &[&str] = match self.trader.market_type() {
            MarketType::Spot => &["wo.subscribe"],
            MarketType::Swap => &["aop_p.subscribe", "aop.subscribe"],
        };
        for (id, topic) in (2..).zip(topics) {
            ask(&mut socket, id, topic, json!([])).await?;
        }
        Ok(socket)
    }

    fn on_frame(&mut self, frame: Frame, out: &mut FeedOutput) -> ExchangeResult<()> {
        let Frame::Text(text) = frame else {
            return Ok(());
        };
        let message = read(&text)?;
        let list = |value: &Value| value.as_array().cloned().unwrap_or_default();
        let mut read_all = |rows: Vec<Value>, fills: bool| {
            for row in rows {
                let read = match fills {
                    true => self.fill_row(&row, &mut out.events),
                    false => self.order_row(&row, &mut out.events),
                };
                if let Err(error) = read {
                    out.events.push(AccountEvent::Unreadable(error));
                }
            }
        };
        match self.trader.market_type() {
            MarketType::Spot => {
                let orders = &message["orders"];
                // What was in the account before the subscription is not news.
                if message["type"] == "snapshot" {
                    return Ok(());
                }
                read_all(list(&orders["open"]), false);
                read_all(list(&orders["closed"]), false);
                read_all(list(&orders["fills"]), true);
            }
            MarketType::Swap => {
                if message["type"] == "snapshot" {
                    return Ok(());
                }
                read_all(list(&message["orders_p"]), false);
                let inverse = &message["orders"];
                read_all(list(inverse), false);
                read_all(list(&inverse["open"]), false);
                read_all(list(&inverse["closed"]), false);
                read_all(list(&inverse["fills"]), true);
            }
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
