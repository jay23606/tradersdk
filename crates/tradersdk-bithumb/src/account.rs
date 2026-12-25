//! Orders and fills of the account as they happen.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::value::RawValue;
use serde_json::{json, Value};
use tradersdk_core::exchange::*;
use tradersdk_core::utils::timestamp_ms;
use tradersdk_core::ws::{Frame, Ping, WsConfig, WsConnection};

use crate::config::{NAME, PRIVATE_WS};
use crate::num::{dec, dec_opt};
use crate::trader::BithumbTrader;
use crate::wire::{quote_of, side};

/// An idle connection is closed after two minutes. The server answers a ping
/// every ten seconds after that.
const PING_EVERY: Duration = Duration::from_secs(30);
const SILENCE: Duration = Duration::from_secs(70);

/// How long to wait for the first answer.
const ANSWER: Duration = Duration::from_secs(10);

/// How often new listings are looked for.
const NEW_LISTINGS: Duration = Duration::from_secs(3_600);

/// How far the clock of this machine may be from that of Bithumb.
const SKEW_MS: i64 = 5_000;

/// Trades and orders that are remembered.
const REMEMBERED: usize = 10_000;

#[derive(Deserialize)]
struct MyOrder {
    code: String,
    order_id: String,
    client_order_id: Option<String>,
    side: String,
    order_type: String,
    state: String,
    time_in_force: Option<String>,
    cancel_type: Option<String>,
    #[serde(default, deserialize_with = "dec_opt")]
    order_price: Option<Decimal>,
    #[serde(default, deserialize_with = "dec_opt")]
    order_quantity: Option<Decimal>,
    #[serde(default, deserialize_with = "dec_opt")]
    order_amount: Option<Decimal>,
    order_timestamp: i64,
    timestamp: i64,
}

/// What a message of a trade has on top.
#[derive(Deserialize)]
struct MyTrade {
    trade_id: Box<RawValue>,
    #[serde(deserialize_with = "dec")]
    trade_price: Decimal,
    #[serde(deserialize_with = "dec")]
    trade_quantity: Decimal,
    trade_timestamp: i64,
    #[serde(deserialize_with = "dec")]
    executed_quantity: Decimal,
    #[serde(default, deserialize_with = "dec_opt")]
    executed_amount: Option<Decimal>,
    #[serde(default, deserialize_with = "dec_opt")]
    paid_fee: Option<Decimal>,
}

/// What is known to be filled of an open order. The messages that end an order
/// do not say it.
#[derive(Clone, Copy, Default)]
struct Filled {
    size: Decimal,
    amount: Option<Decimal>,
}

pub(crate) struct Feed {
    trader: BithumbTrader,
    book: Arc<InstrumentBook>,
    /// Orders that were seen on this connection.
    open: HashMap<String, Filled>,
    /// When this connection was opened, in milliseconds.
    since_ms: i64,
    seen: HashSet<String>,
    order_of_seen: VecDeque<String>,
}

fn unreadable(what: impl std::fmt::Display) -> ExchangeError {
    ExchangeError::invalid_response(NAME, format!("account stream: {what}"))
}

/// How an order that has ended is remembered among the seen trades.
fn ended_mark(order_id: &str) -> String {
    format!("end of {order_id}")
}

/// The error for an `error` message.
fn refused(error: &Value) -> ExchangeError {
    let error = crate::api::refusal(error, "myOrder");
    match error.kind() {
        ErrorKind::Exchange => error.with_kind(ErrorKind::WebSocket),
        _ => error,
    }
}

impl Feed {
    pub fn new(trader: BithumbTrader) -> Self {
        Self {
            trader,
            book: Arc::default(),
            open: HashMap::new(),
            since_ms: i64::MAX,
            seen: HashSet::new(),
            order_of_seen: VecDeque::new(),
        }
    }

    /// Whether this trade has been reported already.
    fn repeated(&mut self, id: String) -> bool {
        if !self.seen.insert(id.clone()) {
            return true;
        }
        self.order_of_seen.push_back(id);
        if self.order_of_seen.len() > REMEMBERED {
            if let Some(oldest) = self.order_of_seen.pop_front() {
                self.seen.remove(&oldest);
            }
        }
        false
    }

    /// The events of a message. It is read from its text, so that no number
    /// passes through a float.
    fn events(&mut self, text: &str) -> ExchangeResult<Vec<AccountEvent>> {
        let row: MyOrder = serde_json::from_str(text).map_err(unreadable)?;
        let symbol = BithumbTrader::symbol_of(&self.book, &row.code);
        let order_side = side(&row.side)?;
        let mut events = Vec::new();
        let known = self.open.get(&row.order_id).copied();
        let quantity = row.order_quantity.filter(|size| !size.is_zero());
        let cancelled = row.state == "cancel" || row.cancel_type.is_some();
        let (status, filled) = match row.state.as_str() {
            "wait" => {
                // Messages can arrive out of order.
                if self.has_ended(&row.order_id) {
                    return Ok(events);
                }
                let filled = known.unwrap_or_default();
                self.remember(&row.order_id, filled);
                let status = match filled.size.is_zero() {
                    true => OrderStatus::New,
                    false => OrderStatus::PartiallyFilled,
                };
                (status, filled)
            }
            "trade" => {
                let trade: MyTrade = serde_json::from_str(text).map_err(unreadable)?;
                let id = trade.trade_id.get().trim_matches('"').to_owned();
                if self.repeated(id.clone()) {
                    return Ok(events);
                }
                events.push(AccountEvent::Fill(Fill {
                    fill_id: id,
                    order_id: row.order_id.clone(),
                    client_order_id: row.client_order_id.clone(),
                    symbol: symbol.clone(),
                    side: order_side,
                    price: trade.trade_price,
                    quantity: trade.trade_quantity,
                    fee: trade.paid_fee.map(|amount| Fee {
                        amount,
                        asset: quote_of(&row.code),
                    }),
                    is_maker: None,
                    ts_us: trade.trade_timestamp * 1_000,
                }));
                // A late execution must not take the order back.
                if self.has_ended(&row.order_id) {
                    return Ok(events);
                }
                let filled = match known {
                    Some(known) if known.size > trade.executed_quantity => known,
                    _ => Filled {
                        size: trade.executed_quantity,
                        amount: trade.executed_amount,
                    },
                };
                self.remember(&row.order_id, filled);
                (OrderStatus::PartiallyFilled, filled)
            }
            "done" | "cancel" => {
                self.open.remove(&row.order_id);
                self.repeated(ended_mark(&row.order_id));
                // A new order whose trades would all have come here.
                let new = row.order_timestamp > self.since_ms.saturating_add(SKEW_MS);
                let filled = match (known, quantity) {
                    // Nothing was cancelled, so all of it was filled.
                    (_, Some(size)) if !cancelled => Filled {
                        size,
                        amount: known.filter(|k| k.size == size).and_then(|k| k.amount),
                    },
                    (Some(filled), _) => filled,
                    (None, _) if new && cancelled => Filled::default(),
                    _ => {
                        let what = format!(
                            "order {} ({}) has ended, what it filled is not said: read it",
                            row.order_id,
                            row.client_order_id.as_deref().unwrap_or("no client id"),
                        );
                        return Err(unreadable(what));
                    }
                };
                let status = match cancelled {
                    true => OrderStatus::Cancelled,
                    false => OrderStatus::Filled,
                };
                (status, filled)
            }
            _ => (OrderStatus::Unknown, known.unwrap_or_default()),
        };
        let mut order = Order::new(row.order_id, symbol, order_side, status, row.state.clone());
        order.client_order_id = row.client_order_id;
        order.order_type = match row.order_type.as_str() {
            "limit" => Some(OrderType::Limit),
            "price" | "market" => Some(OrderType::Market),
            _ => None,
        };
        order.price = row.order_price.filter(|_| row.order_type == "limit");
        order.quote_quantity = row.order_amount.filter(|_| row.order_type == "price");
        order.quantity = quantity;
        order.filled = filled.size;
        order.avg_price = filled
            .amount
            .and_then(|amount| amount.checked_div(filled.size))
            .filter(|price| !price.is_zero());
        order.time_in_force = match row.time_in_force.as_deref() {
            Some("ioc") => Some(TimeInForce::IOC),
            Some("fok") => Some(TimeInForce::FOK),
            Some("post_only") => Some(TimeInForce::PostOnly),
            _ => None,
        };
        order.created_us = Some(row.order_timestamp * 1_000);
        order.updated_us = Some(row.timestamp * 1_000);
        events.push(AccountEvent::Order(order));
        Ok(events)
    }

    fn has_ended(&self, order_id: &str) -> bool {
        self.seen.contains(&ended_mark(order_id))
    }

    fn remember(&mut self, order_id: &str, filled: Filled) {
        // Orders whose end was never told must not pile up.
        if self.open.len() >= REMEMBERED {
            self.open.clear();
        }
        self.open.insert(order_id.to_owned(), filled);
    }
}

#[async_trait]
impl AccountFeed for Feed {
    async fn open(&mut self) -> ExchangeResult<WsConnection> {
        let api = self.trader.api();
        let authorization = api.authorization("")?;
        let url = api.config().ws_url(PRIVATE_WS);
        self.book = self.trader.instruments().await?;
        let settings = WsConfig::new(NAME, url)
            .header("authorization", authorization)
            .ping(Ping::Text(PING_EVERY, || "PING".to_owned()))
            .idle_timeout(SILENCE);
        let mut socket = WsConnection::connect(settings).await.map_err(|error| {
            let message = error.to_string();
            match message.contains("HTTP 401") || message.contains("HTTP 403") {
                true => error.with_kind(ErrorKind::Authentication),
                false => error,
            }
        })?;
        let request = json!([
            { "ticket": uuid::Uuid::new_v4().to_string() },
            { "type": "myOrder" },
        ]);
        socket.send(request.to_string()).await?;
        // A subscription gets no answer of its own, a ping does. A refusal of
        // the subscription comes before it.
        socket.send("PING".to_owned()).await?;
        let answer = async {
            loop {
                let text = match socket.next().await? {
                    Frame::Text(text) => text,
                    Frame::Binary(bytes) => String::from_utf8_lossy(&bytes).into_owned(),
                };
                let message: Value = serde_json::from_str(&text).map_err(unreadable)?;
                if let Some(error) = message.get("error") {
                    return Err(refused(error));
                }
                if message.get("status").is_some() {
                    return ExchangeResult::Ok(());
                }
            }
        };
        tokio::time::timeout(ANSWER, answer).await.map_err(|_| {
            ExchangeError::new(ErrorKind::Timeout, NAME, "no answer to the subscription")
        })??;
        // Changes of orders while there was no connection are lost.
        self.open.clear();
        self.since_ms = timestamp_ms();
        Ok(socket)
    }

    fn on_frame(&mut self, frame: Frame, out: &mut FeedOutput) -> ExchangeResult<()> {
        let text = match frame {
            Frame::Text(text) => text,
            Frame::Binary(bytes) => String::from_utf8_lossy(&bytes).into_owned(),
        };
        let message: Value = serde_json::from_str(&text).map_err(unreadable)?;
        if let Some(error) = message.get("error") {
            return Err(refused(error));
        }
        if message["type"].as_str() == Some("myOrder") {
            out.events.extend(self.events(&text)?);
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
