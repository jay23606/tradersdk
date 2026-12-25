//! Orders and fills of the account as they happen.
//!
//! The private socket is signed by the token of its handshake. Upbit does not
//! acknowledge a subscription, so a ping is sent after it: the pong says that
//! the request was read without an error.

use std::collections::VecDeque;
use std::time::Duration;

use async_trait::async_trait;
use serde::Deserialize;
use serde_json::{json, Value};
use tradersdk_core::exchange::*;
use tradersdk_core::ws::{Frame, Ping, WsConfig, WsConnection};
use uuid::Uuid;

use crate::api::token;
use crate::config::{NAME, PRIVATE_WS};
use crate::trader::UpbitTrader;
use crate::wire::{order_type, symbol, taker_side, time_in_force, Num};

/// Upbit closes a connection that was silent for 120 seconds.
const PING_EVERY: Duration = Duration::from_secs(30);
const SILENCE: Duration = Duration::from_secs(90);
/// How long to wait for the pong after the subscription.
const ANSWER: Duration = Duration::from_secs(10);
/// Executions remembered, so that one that is sent twice is one fill.
const REMEMBERED: usize = 1_000;

pub(crate) struct Feed {
    trader: UpbitTrader,
    fills: VecDeque<String>,
}

#[derive(Deserialize)]
struct Message {
    #[serde(rename = "type")]
    kind: String,
    code: String,
    uuid: String,
    identifier: Option<String>,
    ask_bid: String,
    order_type: String,
    state: String,
    trade_uuid: Option<String>,
    price: Option<Num>,
    avg_price: Option<Num>,
    volume: Option<Num>,
    remaining_volume: Option<Num>,
    executed_volume: Option<Num>,
    paid_fee: Option<Num>,
    trade_fee: Option<Num>,
    is_maker: Option<bool>,
    time_in_force: Option<String>,
    trade_timestamp: Option<i64>,
    order_timestamp: Option<i64>,
    timestamp: Option<i64>,
}

fn unreadable(what: impl std::fmt::Display) -> ExchangeError {
    ExchangeError::invalid_response(NAME, format!("account stream: {what}"))
}

fn text_of(frame: Frame) -> ExchangeResult<String> {
    match frame {
        Frame::Text(text) => Ok(text),
        Frame::Binary(bytes) => String::from_utf8(bytes).map_err(unreadable),
    }
}

/// The error that a message is, if it is one.
fn refusal(value: &Value) -> Option<ExchangeError> {
    let error = value.get("error")?;
    let name = error["name"].as_str().unwrap_or("error");
    let kind = match name {
        "INVALID_AUTH" => ErrorKind::Authentication,
        "Too Many Requests" => ErrorKind::RateLimited,
        _ => ErrorKind::Exchange,
    };
    let message = error["message"].as_str().unwrap_or_default();
    Some(
        ExchangeError::new(kind, NAME, format!("account stream: {message}"))
            .with_code(name.to_owned()),
    )
}

fn value(number: Option<Num>) -> Option<rust_decimal::Decimal> {
    number
        .map(|Num(value)| value)
        .filter(|value| !value.is_zero())
}

impl Message {
    fn events(self, seen: &mut VecDeque<String>, out: &mut FeedOutput) -> ExchangeResult<()> {
        let symbol = symbol(&self.code)?;
        let side = taker_side(&self.ask_bid)?;
        let filled = value(self.executed_volume).unwrap_or_default();
        let remaining = value(self.remaining_volume);
        let trade = self.state == "trade";
        let kind = order_type(&self.order_type);
        // A buy for an amount of money, placed as `price` or as `best`.
        let by_amount = match self.order_type.as_str() {
            "price" => true,
            "best" => side == OrderSide::Buy,
            _ => false,
        };
        // Such a buy has no size in coins, so only `done` or `cancel` says
        // that it has ended.
        let status = match self.state.as_str() {
            "trade" if remaining.is_none() && !by_amount => OrderStatus::Filled,
            "trade" => OrderStatus::PartiallyFilled,
            "wait" | "prevented" if filled.is_zero() => OrderStatus::New,
            "wait" | "prevented" => OrderStatus::PartiallyFilled,
            "watch" => OrderStatus::Pending,
            "done" => OrderStatus::Filled,
            "cancel" => OrderStatus::Cancelled,
            _ => OrderStatus::Unknown,
        };
        let client = self.identifier.filter(|id| !id.is_empty());
        let mut order = Order::new(
            self.uuid.clone(),
            symbol.clone(),
            side,
            status,
            self.state.clone(),
        );
        order.client_order_id = client.clone();
        order.order_type = kind;
        order.time_in_force = time_in_force(self.time_in_force.as_deref());
        if kind == Some(OrderType::Limit) && order.time_in_force.is_none() {
            order.time_in_force = Some(TimeInForce::GTC);
        }
        order.filled = filled;
        order.avg_price = value(self.avg_price).filter(|_| !filled.is_zero());
        order.fee = value(self.paid_fee).map(|amount| Fee {
            amount,
            asset: quote(&self.code),
        });
        order.created_us = self.order_timestamp.map(|ms| ms * 1_000);
        order.updated_us = self.timestamp.map(|ms| ms * 1_000);
        // In a `trade` message the price and size are those of the execution.
        if trade {
            if !by_amount {
                order.quantity = Some(filled + remaining.unwrap_or_default());
            }
        } else if by_amount {
            order.quote_quantity = value(self.price);
        } else {
            order.quantity = value(self.volume);
            if kind == Some(OrderType::Limit) {
                order.price = value(self.price);
            }
        }
        out.events.push(AccountEvent::Order(order));
        if !trade {
            return Ok(());
        }
        let (Some(fill_id), Some(price), Some(quantity), Some(ms)) = (
            self.trade_uuid,
            value(self.price),
            value(self.volume),
            self.trade_timestamp,
        ) else {
            return Err(unreadable("a trade without id, price, size or time"));
        };
        if seen.contains(&fill_id) {
            return Ok(());
        }
        if seen.len() == REMEMBERED {
            seen.pop_front();
        }
        seen.push_back(fill_id.clone());
        out.events.push(AccountEvent::Fill(Fill {
            fill_id,
            order_id: self.uuid,
            client_order_id: client,
            symbol,
            side,
            price,
            quantity,
            fee: value(self.trade_fee).map(|amount| Fee {
                amount,
                asset: quote(&self.code),
            }),
            is_maker: self.is_maker,
            ts_us: ms * 1_000,
        }));
        Ok(())
    }
}

/// The fee is taken in the quote currency.
fn quote(market: &str) -> String {
    market.split('-').next().unwrap_or_default().to_owned()
}

impl Feed {
    pub fn new(trader: UpbitTrader) -> Self {
        Self {
            trader,
            fills: VecDeque::new(),
        }
    }
}

#[async_trait]
impl AccountFeed for Feed {
    async fn open(&mut self) -> ExchangeResult<WsConnection> {
        let config = self.trader.api().config();
        let credentials = config.require_credentials(NAME)?;
        let token = token(credentials, None, &Uuid::new_v4().to_string());
        let settings = WsConfig::new(NAME, config.ws_url(PRIVATE_WS))
            .header("Authorization", format!("Bearer {token}"))
            .ping(Ping::Text(PING_EVERY, || "PING".to_owned()))
            .idle_timeout(SILENCE);
        let mut socket = WsConnection::connect(settings).await?;
        // No `codes`: the orders of every market.
        let request = json!([{"ticket": Uuid::new_v4().to_string()}, {"type": "myOrder"}]);
        socket.send(request.to_string()).await?;
        socket.send("PING".to_owned()).await?;
        let wait = async {
            loop {
                let text = text_of(socket.next().await?)?;
                let message: Value = serde_json::from_str(&text).map_err(unreadable)?;
                if let Some(error) = refusal(&message) {
                    return Err(error);
                }
                if message["status"] == "UP" {
                    return ExchangeResult::Ok(());
                }
            }
        };
        tokio::time::timeout(ANSWER, wait).await.map_err(|_| {
            ExchangeError::new(ErrorKind::Timeout, NAME, "no answer to the subscription")
        })??;
        Ok(socket)
    }

    fn on_frame(&mut self, frame: Frame, out: &mut FeedOutput) -> ExchangeResult<()> {
        let text = text_of(frame)?;
        let message: Value = serde_json::from_str(&text).map_err(unreadable)?;
        if let Some(error) = refusal(&message) {
            return Err(error);
        }
        if message.get("status").is_some() {
            return Ok(());
        }
        // From the text, so that no number goes through a float.
        let message: Message = serde_json::from_str(&text).map_err(unreadable)?;
        if message.kind != "myOrder" {
            return Ok(());
        }
        message.events(&mut self.fills, out)
    }
}
