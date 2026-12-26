//! Orders and fills of the account as they happen.
//!
//! Cancellations, expiries and failures do not say on which side the order was,
//! so the stream remembers the orders it has seen: those open when it connects,
//! those placed through the same [`BitflyerTrader`](crate::BitflyerTrader) and
//! those it was told about. An event of any other order is
//! [`AccountEvent::Unreadable`].

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::{json, Value};
use tradersdk_core::exchange::*;
use tradersdk_core::num;
use tradersdk_core::utils::{hmac_sign, timestamp_ms};
use tradersdk_core::ws::{Frame, WsConfig, WsConnection};

use crate::config::{ANSWER, NAME, SILENCE, WS};
use crate::time::parse_us;
use crate::trader::BitflyerTrader;
use crate::wire::{invalid, order_type, symbol};

const CHANNEL: &str = "child_order_events";

/// How often new listings are looked for.
const NEW_LISTINGS: Duration = Duration::from_secs(3_600);

/// Most orders and executions that are remembered.
const REMEMBERED: usize = 10_000;

/// What events leave out about an order.
#[derive(Debug, Clone)]
pub(crate) struct Known {
    pub side: OrderSide,
    pub order_type: Option<OrderType>,
    pub price: Option<Decimal>,
    pub quantity: Decimal,
    pub filled: Decimal,
}

/// The newest [`REMEMBERED`] orders, by acceptance id.
#[derive(Default)]
pub(crate) struct Orders(Mutex<(HashMap<String, Known>, VecDeque<String>)>);

impl Orders {
    fn lock(&self) -> MutexGuard<'_, (HashMap<String, Known>, VecDeque<String>)> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub fn remember(&self, id: &str, known: Known) {
        Self::insert(&mut self.lock(), id, known);
    }

    fn insert(orders: &mut (HashMap<String, Known>, VecDeque<String>), id: &str, known: Known) {
        if orders.0.insert(id.to_owned(), known).is_none() {
            orders.1.push_back(id.to_owned());
            if orders.1.len() > REMEMBERED {
                if let Some(oldest) = orders.1.pop_front() {
                    orders.0.remove(&oldest);
                }
            }
        }
    }

    /// An order that was just sent. Its events can be faster than the answer to
    /// it, and they know more.
    pub fn placed(&self, id: &str, known: Known) {
        let mut orders = self.lock();
        if !orders.0.contains_key(id) {
            Self::insert(&mut orders, id, known);
        }
    }

    fn get(&self, id: &str) -> Option<Known> {
        self.lock().0.get(id).cloned()
    }
}

#[derive(Deserialize)]
struct Event {
    product_code: String,
    child_order_acceptance_id: String,
    event_date: String,
    event_type: String,
    child_order_type: Option<String>,
    side: Option<String>,
    #[serde(default, with = "num::dec_opt")]
    price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    size: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    outstanding_size: Option<Decimal>,
    exec_id: Option<i64>,
    reason: Option<String>,
}

pub(crate) struct Feed {
    trader: BitflyerTrader,
    book: Arc<InstrumentBook>,
    /// Executions already reported.
    reported: (HashSet<i64>, VecDeque<i64>),
}

impl Feed {
    pub fn new(trader: BitflyerTrader) -> Self {
        Self {
            trader,
            book: Arc::default(),
            reported: Default::default(),
        }
    }

    fn is_new(&mut self, execution: i64) -> bool {
        let (seen, order) = &mut self.reported;
        if !seen.insert(execution) {
            return false;
        }
        order.push_back(execution);
        if order.len() > REMEMBERED {
            if let Some(oldest) = order.pop_front() {
                seen.remove(&oldest);
            }
        }
        true
    }

    fn event(&mut self, row: Value, out: &mut Vec<AccountEvent>) -> ExchangeResult<()> {
        let row: Event = serde_json::from_value(row)
            .map_err(|error| invalid(format!("account stream: {error}")))?;
        let id = row.child_order_acceptance_id.clone();
        let name = symbol(&self.book, &row.product_code);
        let time = parse_us(&row.event_date)
            .ok_or_else(|| invalid(format!("account stream, event time of {id}")))?;
        let side = match row.side.as_deref() {
            Some("BUY") => Some(OrderSide::Buy),
            Some("SELL") => Some(OrderSide::Sell),
            _ => None,
        };
        let missing = |what: &str| {
            let kind = &row.event_type;
            invalid(format!(
                "account stream: {kind} of order {id} without {what}"
            ))
        };
        let orders = self.trader.orders().clone();
        let status = match row.event_type.as_str() {
            "ORDER" => {
                let known = Known {
                    side: side.ok_or_else(|| missing("a side"))?,
                    order_type: row.child_order_type.as_deref().and_then(order_type),
                    price: row.price.filter(|price| !price.is_zero()),
                    quantity: row.size.ok_or_else(|| missing("a size"))?,
                    filled: orders.get(&id).map_or(Decimal::ZERO, |known| known.filled),
                };
                orders.remember(&id, known);
                OrderStatus::New
            }
            "EXECUTION" => {
                let execution = row.exec_id.ok_or_else(|| missing("an execution id"))?;
                let fill = Fill {
                    fill_id: execution.to_string(),
                    order_id: id.clone(),
                    client_order_id: None,
                    symbol: name.clone(),
                    side: side.ok_or_else(|| missing("a side"))?,
                    price: row.price.ok_or_else(|| missing("a price"))?,
                    quantity: row.size.ok_or_else(|| missing("a size"))?,
                    fee: None,
                    is_maker: None,
                    ts_us: time,
                };
                if !self.is_new(execution) {
                    return Ok(());
                }
                out.push(AccountEvent::Fill(fill));
                // How much of the order is filled follows from what is left of
                // it, so a missed execution does not make the sum wrong.
                let (Some(mut known), Some(left)) = (orders.get(&id), row.outstanding_size) else {
                    return Ok(());
                };
                known.filled = (known.quantity - left).max(Decimal::ZERO);
                orders.remember(&id, known);
                match left.is_zero() {
                    true => OrderStatus::Filled,
                    false => OrderStatus::PartiallyFilled,
                }
            }
            "CANCEL" => OrderStatus::Cancelled,
            "EXPIRE" => OrderStatus::Expired,
            "ORDER_FAILED" => OrderStatus::Rejected,
            // The order stays as it was. There is no event for this.
            "CANCEL_FAILED" => {
                tracing::warn!("bitflyer: the cancellation of order {id} failed");
                return Ok(());
            }
            _ => OrderStatus::Unknown,
        };
        let known = orders
            .get(&id)
            .ok_or_else(|| missing("having been seen before"))?;
        let raw = match &row.reason {
            Some(reason) => format!("{}: {reason}", row.event_type),
            None => row.event_type.clone(),
        };
        let mut order = Order::new(&id, name, known.side, status, raw);
        order.order_type = known.order_type;
        order.price = known.price;
        order.quantity = Some(known.quantity);
        order.filled = known.filled;
        order.updated_us = Some(time);
        out.push(AccountEvent::Order(order));
        Ok(())
    }
}

/// Send a request and wait for its answer. `refused` is the kind of a refusal.
async fn ask(
    socket: &mut WsConnection,
    id: u32,
    method: &str,
    params: Value,
    refused: ErrorKind,
) -> ExchangeResult<()> {
    let request = json!({ "jsonrpc": "2.0", "method": method, "params": params, "id": id });
    socket.send(request.to_string()).await?;
    let answer = async {
        loop {
            let Frame::Text(text) = socket.next().await? else {
                continue;
            };
            let message: Value = serde_json::from_str(&text)
                .map_err(|error| invalid(format!("account stream: {error}")))?;
            if message["id"] == id {
                return ExchangeResult::Ok(message);
            }
        }
    };
    let message = tokio::time::timeout(ANSWER, answer).await.map_err(|_| {
        ExchangeError::new(ErrorKind::Timeout, NAME, format!("no answer to {method}"))
    })??;
    if message["result"] == true {
        return Ok(());
    }
    let text = message["error"]["message"].as_str().unwrap_or("refused");
    let error = ExchangeError::new(refused, NAME, format!("{method}: {text}"));
    Err(match message["error"]["code"].as_i64() {
        Some(code) => error.with_code(code),
        None => error,
    })
}

#[async_trait]
impl AccountFeed for Feed {
    async fn open(&mut self) -> ExchangeResult<WsConnection> {
        let config = self.trader.api().config();
        let credentials = config.require_credentials(NAME)?;
        let url = config.ws_url(WS);
        let timestamp = timestamp_ms();
        let nonce = uuid::Uuid::new_v4().simple().to_string();
        let signature = hmac_sign(
            credentials.api_secret.expose(),
            &format!("{timestamp}{nonce}"),
        );
        let login = json!({
            "api_key": credentials.api_key.expose(),
            "timestamp": timestamp,
            "nonce": nonce,
            "signature": signature,
        });
        self.book = self.trader.instruments().await?;
        let settings = WsConfig::new(NAME, url).idle_timeout(SILENCE);
        let mut socket = WsConnection::connect(settings).await?;
        ask(&mut socket, 1, "auth", login, ErrorKind::Authentication).await?;
        let channel = json!({ "channel": CHANNEL });
        let denied = ErrorKind::PermissionDenied;
        ask(&mut socket, 2, "subscribe", channel, denied).await?;
        // After the subscription, so that no order slips in between.
        self.trader.remember_open_orders().await?;
        Ok(socket)
    }

    fn on_frame(&mut self, frame: Frame, out: &mut FeedOutput) -> ExchangeResult<()> {
        let Frame::Text(text) = frame else {
            return Ok(());
        };
        let message: Value = serde_json::from_str(&text)
            .map_err(|error| invalid(format!("account stream: {error}")))?;
        if message["method"] != "channelMessage" || message["params"]["channel"] != CHANNEL {
            return Ok(());
        }
        let Some(rows) = message["params"]["message"].as_array() else {
            return Err(invalid("account stream: events that are not a list"));
        };
        for row in rows {
            if let Err(error) = self.event(row.clone(), &mut out.events) {
                out.events.push(AccountEvent::Unreadable(error));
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
