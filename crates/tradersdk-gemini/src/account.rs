//! Orders and fills of the account as they happen.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::{json, Value};
use tradersdk_core::exchange::*;
use tradersdk_core::num;
use tradersdk_core::ws::{Frame, WsConnection};

use crate::config::NAME;
use crate::orders;
use crate::trader::GeminiTrader;
use crate::wire::{self, price, Names};

/// How long to wait for the answer to the subscription.
const ANSWER: Duration = Duration::from_secs(10);

/// How often new listings are looked for.
const NEW_LISTINGS: Duration = Duration::from_secs(3_600);

/// An `orderUpdate`. Gemini leaves out fields that are empty or zero.
#[derive(Deserialize)]
struct Update {
    /// The symbol.
    s: String,
    /// The order.
    i: u64,
    /// The client order id.
    #[serde(default)]
    c: Option<String>,
    #[serde(rename = "S", default)]
    side: Option<String>,
    #[serde(default)]
    o: Option<String>,
    /// What happened.
    #[serde(rename = "X")]
    status: String,
    #[serde(default, with = "num::dec_opt")]
    p: Option<Decimal>,
    /// The stop price.
    #[serde(rename = "P", default, with = "num::dec_opt")]
    stop: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    q: Option<Decimal>,
    /// What is left.
    #[serde(default, with = "num::dec_opt")]
    z: Option<Decimal>,
    /// The size of the last fill in a fill, the filled size in a cancel.
    #[serde(rename = "Z", default, with = "num::dec_opt")]
    executed: Option<Decimal>,
    /// The price of the last fill.
    #[serde(rename = "L", default, with = "num::dec_opt")]
    last_price: Option<Decimal>,
    #[serde(default, with = "num::dec_opt")]
    a: Option<Decimal>,
    /// The trade.
    #[serde(default)]
    t: Option<Value>,
    /// Whether the fill made liquidity.
    #[serde(default)]
    m: Option<bool>,
    /// When it happened, in nanoseconds.
    #[serde(rename = "T")]
    time_ns: i64,
}

/// What earlier updates said about an order.
#[derive(Clone, Default)]
pub(crate) struct Known {
    side: Option<OrderSide>,
    order_type: Option<OrderType>,
    quantity: Option<Decimal>,
    price: Option<Decimal>,
    trigger_price: Option<Decimal>,
    client_order_id: Option<String>,
    filled: Decimal,
}

impl Known {
    fn of(order: &Order) -> Option<(u64, Self)> {
        let known = Self {
            side: Some(order.side),
            order_type: order.order_type,
            quantity: order.quantity,
            price: order.price,
            trigger_price: order.trigger_price,
            client_order_id: order.client_order_id.clone(),
            filled: order.filled,
        };
        Some((order.order_id.parse().ok()?, known))
    }
}

/// Read one update and remember what it says.
fn events(
    update: Update,
    names: Names<'_>,
    memory: &mut HashMap<u64, Known>,
) -> ExchangeResult<Vec<AccountEvent>> {
    // Orders of the other market come on the same stream.
    let Some(instrument) = names.instrument(&update.s) else {
        return Ok(Vec::new());
    };
    let known = memory.get(&update.i).cloned().unwrap_or_default();
    let side = update.side.as_deref().and_then(wire::side).or(known.side);
    let side = side
        .ok_or_else(|| wire::invalid(format!("an update of order {} without a side", update.i)))?;
    let order_type = match update.o.as_deref() {
        Some("LIMIT") => Some(OrderType::Limit),
        Some("MARKET") => Some(OrderType::Market),
        Some("STOP_LIMIT") => Some(OrderType::StopLimit),
        _ => known.order_type,
    };
    let quantity = update.q.filter(|size| !size.is_zero()).or(known.quantity);
    let is_fill = matches!(update.status.as_str(), "FILLED" | "PARTIALLY_FILLED");
    let last = update.executed.unwrap_or_default();
    let left = update.z.unwrap_or_default();
    let filled = match update.status.as_str() {
        "FILLED" => quantity.unwrap_or(known.filled + last),
        "PARTIALLY_FILLED" => match update.q {
            Some(size) => size - left,
            None => known.filled + last,
        },
        // In a cancel this is the whole filled size.
        "CANCELED" => update.executed.unwrap_or(known.filled),
        "REJECTED" => Decimal::ZERO,
        _ => match (update.executed, update.q, update.z) {
            (Some(filled), ..) => filled,
            (None, Some(size), Some(left)) => size - left,
            _ => known.filled,
        },
    };
    let status = match update.status.as_str() {
        "NEW" | "OPEN" | "MODIFIED" if filled > Decimal::ZERO => OrderStatus::PartiallyFilled,
        "NEW" | "OPEN" | "MODIFIED" => OrderStatus::New,
        "PARTIALLY_FILLED" => OrderStatus::PartiallyFilled,
        "FILLED" => OrderStatus::Filled,
        "CANCELED" if quantity.is_some_and(|size| filled >= size) => OrderStatus::Filled,
        "CANCELED" => OrderStatus::Cancelled,
        "REJECTED" => OrderStatus::Rejected,
        _ => OrderStatus::Unknown,
    };
    let known = Known {
        side: Some(side),
        order_type,
        quantity,
        price: price(update.p).or(known.price),
        trigger_price: price(update.stop).or(known.trigger_price),
        client_order_id: update
            .c
            .filter(|id| !id.is_empty())
            .or(known.client_order_id),
        filled,
    };

    let order_id = update.i.to_string();
    let ts_us = update.time_ns / 1_000;
    let mut order = Order::new(
        order_id.clone(),
        instrument.symbol.clone(),
        side,
        status,
        update.status.clone(),
    );
    order.client_order_id = known.client_order_id.clone();
    order.order_type = known.order_type;
    order.price = known.price;
    order.trigger_price = known.trigger_price;
    order.quantity = known.quantity;
    order.filled = known.filled;
    order.avg_price = price(update.a);
    order.updated_us = Some(ts_us);
    let mut events = vec![AccountEvent::Order(order)];

    let trade = match update.t {
        Some(Value::String(id)) if !id.is_empty() => Some(id),
        Some(Value::Number(id)) if id.as_u64() != Some(0) => Some(id.to_string()),
        _ => None,
    };
    if let (true, Some(fill_id), Some(price), Some(quantity)) = (
        is_fill,
        trade,
        price(update.last_price),
        price(update.executed),
    ) {
        events.push(AccountEvent::Fill(Fill {
            fill_id,
            order_id,
            client_order_id: known.client_order_id.clone(),
            symbol: instrument.symbol.clone(),
            side,
            price,
            quantity,
            // The event names no currency for its fee: see `fills`.
            fee: None,
            is_maker: update.m,
            ts_us,
        }));
    }

    if status.is_final() {
        memory.remove(&update.i);
    } else {
        memory.insert(update.i, known);
    }
    Ok(events)
}

pub(crate) struct Feed {
    trader: GeminiTrader,
    book: Arc<InstrumentBook>,
    memory: HashMap<u64, Known>,
}

impl Feed {
    pub(crate) fn new(trader: GeminiTrader) -> Self {
        Self {
            trader,
            book: Arc::default(),
            memory: HashMap::new(),
        }
    }
}

/// Subscribe and wait until Gemini confirms it.
async fn subscribe(connection: &mut WsConnection) -> ExchangeResult<()> {
    let request = orders::request("1", "subscribe", &json!(["orders@account"]));
    connection.send(request).await?;
    let confirmed = async {
        loop {
            let Frame::Text(text) = connection.next().await? else {
                continue;
            };
            let answer: Value =
                serde_json::from_str(&text).map_err(|error| wire::invalid(error.to_string()))?;
            if answer["id"] == "1" {
                return orders::decode(&text).map(|_| ());
            }
        }
    };
    tokio::time::timeout(ANSWER, confirmed)
        .await
        .unwrap_or_else(|_| {
            let message = "no answer to the subscription";
            Err(ExchangeError::new(ErrorKind::Timeout, NAME, message))
        })
}

#[async_trait]
impl AccountFeed for Feed {
    async fn open(&mut self) -> ExchangeResult<WsConnection> {
        let api = self.trader.api();
        api.config().require_credentials(NAME)?;
        self.book = self.trader.instruments().await?;
        let mut connection = orders::connect(api.config(), api.ws_url()).await?;
        subscribe(&mut connection).await?;
        // An update can leave out what it did not change: start from the open
        // orders. Without them the updates still say what happened.
        match self.trader.open_orders(None).await {
            Ok(open) => self.memory = open.iter().filter_map(Known::of).collect(),
            Err(error) => tracing::warn!("gemini: the open orders were not read: {error}"),
        }
        Ok(connection)
    }

    fn on_frame(&mut self, frame: Frame, out: &mut FeedOutput) -> ExchangeResult<()> {
        let Frame::Text(text) = frame else {
            return Ok(());
        };
        let message: Value =
            serde_json::from_str(&text).map_err(|error| wire::invalid(error.to_string()))?;
        if message["e"] != "orderUpdate" {
            return Ok(());
        }
        let names = self.trader.names(&self.book);
        let read = serde_json::from_value::<Update>(message)
            .map_err(|error| wire::invalid(error.to_string()))
            .and_then(|update| events(update, names, &mut self.memory));
        match read {
            Ok(events) => out.events.extend(events),
            Err(error) => out.events.push(AccountEvent::Unreadable(error)),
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
