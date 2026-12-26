//! The private WebSocket: how a connection is opened, what its messages say,
//! and the reads of the contract account that exist nowhere else.
//!
//! Kraken has no REST API for contracts that takes an ordinary key, so their
//! balances, positions and orders are read from the snapshot a subscription
//! sends first.

use std::collections::HashMap;
use std::time::Duration;

use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::value::RawValue;
use serde_json::{json, Value};
use tradersdk_core::exchange::*;
use tradersdk_core::ws::{Frame, Ping, WsConfig, WsConnection};

use crate::api::{refusal, Api};
use crate::config::{FUTURES_PRIVATE_WS, NAME, SPOT_PRIVATE_WS};
use crate::num::{dec_opt, rfc3339_us};
use crate::wire::{
    self, asset_name, invalid, is_triggered, order_status, order_type, pair_of, set,
};

const PING_EVERY: Duration = Duration::from_secs(20);
const SILENCE: Duration = Duration::from_secs(60);
const ANSWER: Duration = Duration::from_secs(10);

/// The snapshot of `executions` holds no more trades than this.
pub(crate) const SNAPSHOT_TRADES: usize = 50;

fn ping() -> String {
    r#"{"method":"ping"}"#.to_owned()
}

/// A connection and the token its requests carry. The token is a secret.
pub(crate) async fn connect(api: &Api) -> ExchangeResult<(WsConnection, String)> {
    let token = api.token().await?;
    let host = match api.config().market_type {
        MarketType::Spot => SPOT_PRIVATE_WS,
        MarketType::Swap => FUTURES_PRIVATE_WS,
    };
    let settings = WsConfig::new(NAME, api.config().ws_url(host))
        .ping(Ping::Text(PING_EVERY, ping))
        .idle_timeout(SILENCE);
    Ok((WsConnection::connect(settings).await?, token))
}

#[derive(Deserialize)]
pub(crate) struct Message {
    pub method: Option<String>,
    pub success: Option<bool>,
    pub error: Option<String>,
    pub channel: Option<String>,
    pub data: Option<Box<RawValue>>,
}

pub(crate) fn read(text: &str) -> ExchangeResult<Message> {
    serde_json::from_str(text).map_err(|error| invalid(format!("account stream: {error}")))
}

/// Ask for a channel. `asset_class` is left out for the channels that have none.
pub(crate) async fn subscribe(
    socket: &mut WsConnection,
    token: &str,
    channel: &str,
    mut params: Value,
) -> ExchangeResult<()> {
    params["channel"] = json!(channel);
    params["token"] = json!(token);
    let request = json!({ "method": "subscribe", "params": params });
    socket.send(request.to_string()).await
}

/// The next message of the connection.
pub(crate) async fn next(socket: &mut WsConnection) -> ExchangeResult<Message> {
    loop {
        if let Frame::Text(text) = socket.next().await? {
            return read(&text);
        }
    }
}

pub(crate) async fn within<T>(
    work: impl std::future::Future<Output = ExchangeResult<T>>,
) -> ExchangeResult<T> {
    tokio::time::timeout(ANSWER, work)
        .await
        .unwrap_or_else(|_| {
            let message = "no answer on the private connection";
            Err(ExchangeError::new(ErrorKind::Timeout, NAME, message))
        })
}

/// One channel to read a snapshot of.
pub(crate) struct Ask {
    pub channel: &'static str,
    pub params: Value,
    /// Whether the read goes on without this channel when it is refused.
    pub optional: bool,
}

/// The first data of each channel, over a connection of its own.
pub(crate) async fn snapshot(
    api: &Api,
    asks: Vec<Ask>,
) -> ExchangeResult<HashMap<&'static str, Box<RawValue>>> {
    let (mut socket, token) = connect(api).await?;
    for ask in &asks {
        subscribe(&mut socket, &token, ask.channel, ask.params.clone()).await?;
    }
    within(async {
        let mut found = HashMap::new();
        let mut waiting: Vec<&Ask> = asks.iter().collect();
        while !waiting.is_empty() {
            let message = next(&mut socket).await?;
            let channel = message.channel.as_deref();
            if let Some(error) = message.error.as_deref() {
                // A refusal names the channel in the message or in its result.
                let at = waiting
                    .iter()
                    .position(|ask| channel == Some(ask.channel))
                    .unwrap_or(0);
                if !waiting[at].optional {
                    return Err(refusal(error));
                }
                waiting.remove(at);
                continue;
            }
            let Some(at) = waiting.iter().position(|ask| channel == Some(ask.channel)) else {
                continue;
            };
            if let Some(data) = message.data {
                found.insert(waiting.remove(at).channel, data);
            }
        }
        Ok(found)
    })
    .await
}

pub(crate) fn data<T: serde::de::DeserializeOwned>(
    found: &HashMap<&'static str, Box<RawValue>>,
    channel: &str,
) -> ExchangeResult<T> {
    let raw = found
        .get(channel)
        .ok_or_else(|| invalid(format!("no {channel} snapshot")))?;
    wire::row(raw)
}

#[derive(Deserialize, Clone)]
struct FeeRow {
    asset: String,
    #[serde(default, deserialize_with = "dec_opt")]
    qty: Option<Decimal>,
}

#[derive(Deserialize, Clone)]
struct Trigger {
    #[serde(default, deserialize_with = "dec_opt")]
    price: Option<Decimal>,
}

/// A row of `executions`. Later messages of an order carry only what changed.
#[derive(Deserialize, Default, Clone)]
pub(crate) struct Execution {
    #[serde(default)]
    pub order_id: String,
    pub cl_ord_id: Option<String>,
    pub symbol: Option<String>,
    side: Option<String>,
    order_type: Option<String>,
    #[serde(default, deserialize_with = "dec_opt")]
    order_qty: Option<Decimal>,
    #[serde(default, deserialize_with = "dec_opt")]
    cash_order_qty: Option<Decimal>,
    #[serde(default, deserialize_with = "dec_opt")]
    cum_qty: Option<Decimal>,
    #[serde(default, deserialize_with = "dec_opt")]
    avg_price: Option<Decimal>,
    #[serde(default, deserialize_with = "dec_opt")]
    limit_price: Option<Decimal>,
    #[serde(default, deserialize_with = "dec_opt")]
    stop_price: Option<Decimal>,
    triggers: Option<Trigger>,
    time_in_force: Option<String>,
    post_only: Option<bool>,
    reduce_only: Option<bool>,
    order_status: Option<String>,
    pub exec_type: Option<String>,
    exec_id: Option<String>,
    #[serde(default, deserialize_with = "dec_opt")]
    last_qty: Option<Decimal>,
    #[serde(default, deserialize_with = "dec_opt")]
    last_price: Option<Decimal>,
    liquidity_ind: Option<String>,
    fees: Option<Vec<FeeRow>>,
    reason: Option<String>,
    pub timestamp: Option<String>,
    #[serde(skip)]
    created_us: Option<i64>,
}

macro_rules! keep {
    ($into:ident, $from:ident, $($field:ident),+) => {
        $(if $from.$field.is_some() {
            $into.$field = $from.$field;
        })+
    };
}

impl Execution {
    pub fn time_us(&self) -> Option<i64> {
        self.timestamp.as_deref().and_then(rfc3339_us)
    }

    /// Take what a later message says about the same order.
    pub fn merge(&mut self, new: Execution) {
        if self.created_us.is_none() {
            self.created_us = new.time_us();
        }
        if self.order_id.is_empty() {
            self.order_id.clone_from(&new.order_id);
        }
        let old = self;
        keep!(
            old,
            new,
            cl_ord_id,
            symbol,
            side,
            order_type,
            order_qty,
            cash_order_qty
        );
        keep!(
            old,
            new,
            cum_qty,
            avg_price,
            limit_price,
            stop_price,
            triggers
        );
        keep!(
            old,
            new,
            time_in_force,
            post_only,
            reduce_only,
            order_status,
            reason,
            timestamp
        );
    }

    fn instrument<'a>(&self, book: &'a InstrumentBook) -> ExchangeResult<&'a Instrument> {
        let symbol = self.symbol.as_deref().ok_or_else(|| {
            invalid(format!(
                "an update of order {} seen for the first time",
                self.order_id
            ))
        })?;
        pair_of(book, symbol).ok_or_else(|| invalid(format!("an order of an unknown {symbol}")))
    }

    fn order_side(&self) -> ExchangeResult<OrderSide> {
        match self.side.as_deref() {
            Some("buy") => Ok(OrderSide::Buy),
            Some("sell") => Ok(OrderSide::Sell),
            _ => Err(invalid(format!("order {} without a side", self.order_id))),
        }
    }

    /// The order as far as the messages merged into this row tell it.
    pub fn order(&self, book: &InstrumentBook) -> ExchangeResult<Order> {
        let filled = self.cum_qty.unwrap_or_default();
        let raw = self
            .order_status
            .clone()
            .or_else(|| self.exec_type.clone())
            .unwrap_or_default();
        let status = order_status(&raw, filled);
        let raw = match self.reason.as_deref().filter(|reason| !reason.is_empty()) {
            Some(reason) => format!("{raw}: {reason}"),
            None => raw,
        };
        let symbol = self.instrument(book)?.symbol.clone();
        let mut order = Order::new(
            self.order_id.clone(),
            symbol,
            self.order_side()?,
            status,
            raw,
        );
        order.client_order_id = self.cl_ord_id.clone().filter(|id| !id.is_empty());
        order.order_type = self.order_type.as_deref().and_then(order_type);
        order.price = set(self.limit_price);
        if is_triggered(order.order_type) {
            let trigger = self.triggers.as_ref().and_then(|trigger| trigger.price);
            order.trigger_price = set(self.stop_price.or(trigger));
        }
        order.quantity = set(self.order_qty);
        order.quote_quantity = set(self.cash_order_qty);
        order.filled = filled;
        order.avg_price = set(self.avg_price);
        order.time_in_force = match (self.post_only, self.time_in_force.as_deref()) {
            (Some(true), _) => Some(TimeInForce::PostOnly),
            (_, Some("GTC" | "gtc")) => Some(TimeInForce::GTC),
            (_, Some("IOC" | "ioc")) => Some(TimeInForce::IOC),
            (_, Some("FOK" | "fok")) => Some(TimeInForce::FOK),
            _ => None,
        };
        order.reduce_only = self.reduce_only.unwrap_or(false);
        order.created_us = self.created_us;
        order.updated_us = self.time_us().or(self.created_us);
        Ok(order)
    }

    /// Whether the row reports one trade.
    pub fn is_trade(&self) -> bool {
        self.last_qty.is_some_and(|quantity| !quantity.is_zero()) && self.exec_id.is_some()
    }

    /// The size of the trade the row reports.
    pub fn traded(&self) -> Option<Decimal> {
        self.last_qty.filter(|_| self.is_trade())
    }

    /// The fill of a trade. `known` is what was seen of its order before.
    pub fn fill(&self, known: Option<&Execution>, book: &InstrumentBook) -> ExchangeResult<Fill> {
        let mut whole = known.cloned().unwrap_or_default();
        whole.merge(self.clone());
        let missing = || invalid("a trade without its size, price or time");
        Ok(Fill {
            fill_id: self.exec_id.clone().ok_or_else(missing)?,
            order_id: whole.order_id.clone(),
            client_order_id: whole.cl_ord_id.clone().filter(|id| !id.is_empty()),
            symbol: whole.instrument(book)?.symbol.clone(),
            side: whole.order_side()?,
            price: self.last_price.ok_or_else(missing)?,
            quantity: self.last_qty.ok_or_else(missing)?,
            fee: self
                .fees
                .as_ref()
                .and_then(|fees| fees.first())
                .and_then(|fee| {
                    fee.qty.map(|amount| Fee {
                        amount,
                        asset: asset_name(&fee.asset),
                    })
                }),
            is_maker: self.liquidity_ind.as_deref().map(|side| side == "m"),
            ts_us: self.time_us().ok_or_else(missing)?,
        })
    }
}
