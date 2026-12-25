//! Orders: what goes over the order connection, with the HTTP API as the way
//! while it is not open.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use rust_decimal::Decimal;
use serde_json::{json, Value};
use tradersdk_core::exchange::*;
use tradersdk_core::num::plain;
use tradersdk_core::ws::WsConnection;

use crate::account::sign_in;
use crate::api::{notification, Api};
use crate::config::NAME;
use crate::trader::{checked_leverage, BitfinexTrader};
use crate::wire::{self, dec, int, POST_ONLY, REDUCE_ONLY, SPOT_TYPE};

/// The leverage of an order that names none.
const DEFAULT_LEVERAGE: u32 = 10;

/// How an order is named: by the number Bitfinex gave it, or by the client's.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) enum Named {
    Id(i64),
    Client(i64),
}

impl Named {
    pub fn read(id: &OrderId) -> ExchangeResult<Self> {
        let number = id.as_str().parse::<i64>().map_err(|_| {
            let message = format!("no order {}: an order id is a number", id.as_str());
            ExchangeError::new(ErrorKind::OrderNotFound, NAME, message)
        })?;
        Ok(match id {
            OrderId::Exchange(_) => Self::Id(number),
            OrderId::Client(_) => Self::Client(number),
        })
    }

    /// Whether an order row is the named order.
    pub fn is(self, row: &Value) -> bool {
        match self {
            Self::Id(id) => int(&row[0]) == Some(id),
            Self::Client(cid) => int(&row[2]) == Some(cid),
        }
    }
}

/// An answer that the order connection has to bring.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) enum Wait {
    New(i64),
    Change(Named),
    Cancel(Named),
    CancelMany,
}

struct Pending {
    id: String,
    wait: Wait,
    /// The request was accepted, the next event of the order is the answer.
    accepted: bool,
}

/// The open orders, as the order connection and the requests tell them, and
/// the requests that wait for an answer.
#[derive(Default)]
pub(crate) struct OrderCache {
    orders: Mutex<HashMap<i64, Value>>,
    pending: Mutex<Vec<Pending>>,
    /// The order connection has been open: it sends every change of every
    /// order, so the orders here are complete.
    listening: AtomicBool,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl OrderCache {
    pub fn keep(&self, row: &Value) {
        if let Some(id) = int(&row[0]) {
            lock(&self.orders).insert(id, row.clone());
        }
    }

    fn forget(&self, row: &Value) {
        if let Some(id) = int(&row[0]) {
            lock(&self.orders).remove(&id);
        }
    }

    /// The row of an open order.
    pub fn row(&self, named: Named) -> Option<Value> {
        let orders = lock(&self.orders);
        match named {
            Named::Id(id) => orders.get(&id).cloned(),
            Named::Client(_) => orders
                .values()
                .filter(|row| named.is(row))
                .max_by_key(|row| int(&row[4]))
                .cloned(),
        }
    }

    pub fn is_listening(&self) -> bool {
        self.listening.load(Ordering::Relaxed)
    }

    fn expect(&self, id: &str, wait: Wait) {
        lock(&self.pending).push(Pending {
            id: id.to_owned(),
            wait,
            accepted: false,
        });
    }

    /// Take the oldest waiting request that `matches`.
    fn answered(&self, matches: impl Fn(&Pending) -> bool) -> Option<String> {
        let mut pending = lock(&self.pending);
        let index = pending.iter().position(matches)?;
        Some(pending.remove(index).id)
    }

    /// An order was opened, changed or closed.
    fn event(&self, kind: &str, row: &Value) -> Option<String> {
        let closed = kind == "oc";
        match closed {
            true => self.forget(row),
            false => self.keep(row),
        }
        let cancelled = row[13]
            .as_str()
            .is_some_and(|status| status.starts_with("CANCELED"));
        self.answered(|pending| match pending.wait {
            Wait::New(cid) => kind != "ou" && int(&row[2]) == Some(cid),
            Wait::Change(named) => pending.accepted && kind != "on" && named.is(row),
            Wait::Cancel(named) => closed && (pending.accepted || cancelled) && named.is(row),
            Wait::CancelMany => false,
        })
    }

    /// A notification says whether a request was accepted. A refusal is the
    /// answer of its request.
    fn noted(&self, note: &Value) -> Option<String> {
        let kind = note[1].as_str()?;
        let row = &note[4];
        let success = note[6].as_str() == Some("SUCCESS");
        let is_of = |wait: Wait| match wait {
            Wait::New(cid) => kind == "on-req" && int(&row[2]).is_none_or(|got| got == cid),
            Wait::Change(named) | Wait::Cancel(named) => {
                let wanted = match wait {
                    Wait::Change(_) => "ou-req",
                    _ => "oc-req",
                };
                let nameless = int(&row[0]).is_none() && int(&row[2]).is_none();
                kind == wanted && (nameless || named.is(row))
            }
            Wait::CancelMany => kind == "oc_multi-req",
        };
        if kind == "oc_multi-req" || !success {
            return self.answered(|pending| is_of(pending.wait));
        }
        // Accepted: the event of the order follows.
        let mut pending = lock(&self.pending);
        if let Some(found) = pending
            .iter_mut()
            .find(|pending| !pending.accepted && is_of(pending.wait))
        {
            found.accepted = true;
        }
        None
    }
}

/// The order connection: `[0, "on", null, order]` and the like.
pub(crate) struct Protocol {
    config: ExchangeConfig,
    cache: Arc<OrderCache>,
}

impl Protocol {
    pub fn new(config: ExchangeConfig, cache: Arc<OrderCache>) -> Self {
        Self { config, cache }
    }
}

#[async_trait]
impl OrderProtocol for Protocol {
    async fn open(&self) -> ExchangeResult<WsConnection> {
        let socket = sign_in(&self.config, None).await?;
        lock(&self.cache.pending).clear();
        lock(&self.cache.orders).clear();
        self.cache.listening.store(true, Ordering::Relaxed);
        Ok(socket)
    }

    fn read(&self, text: &str) -> Incoming {
        let Ok(value) = serde_json::from_str::<Value>(text) else {
            return Incoming::Other;
        };
        // Bitfinex asks to connect again before it restarts or after its
        // maintenance.
        if value["event"] == "info" {
            return match value["code"].as_i64() {
                Some(20051 | 20060) => Incoming::Leaving { refused: None },
                _ => Incoming::Other,
            };
        }
        let answered = match value[1].as_str() {
            Some("os") => {
                for row in value[2].as_array().into_iter().flatten() {
                    self.cache.keep(row);
                }
                None
            }
            Some(kind @ ("on" | "ou" | "oc")) => self.cache.event(kind, &value[2]),
            Some("n") => self.cache.noted(&value[2]),
            _ => None,
        };
        answered.map_or(Incoming::Other, Incoming::Answer)
    }
}

/// What the frame that answers a request says: the order, or the refusal.
fn answer(text: &str) -> ExchangeResult<Value> {
    let mut frame: Value = serde_json::from_str(text).map_err(|_| wire::unreadable("answer"))?;
    let noted = frame[1] == "n";
    let value = frame[2].take();
    match noted {
        true => notification(value),
        false => Ok(value),
    }
}

impl Api {
    /// Send an order request once: over the WebSocket, or over HTTP while that
    /// is not open. Returns the order row, or the list that the HTTP API gives.
    pub(crate) async fn order(
        &self,
        op: &str,
        wait: Wait,
        path: &str,
        body: &Value,
    ) -> ExchangeResult<Value> {
        let request = |id: &str| {
            self.cache().expect(id, wait);
            Ok(json!([0, op, null, body]).to_string())
        };
        match self.orders().call(request, answer).await {
            Some(answer) => answer,
            None => self.write(path, body).await,
        }
    }
}

/// The body of a new order.
fn new_order(order: &PreparedOrder, leverage: Option<u32>) -> ExchangeResult<Value> {
    let spot = order.instrument.market_type == MarketType::Spot;
    let Amount::Base(size) = order.amount else {
        let message = "an order is sized in the base currency";
        return Err(ExchangeError::invalid_order(NAME, message));
    };
    let cid: i64 = order
        .client_id()
        .parse()
        .map_err(|_| ExchangeError::invalid_order(NAME, "a client order id is a number here"))?;
    let amount = match order.side {
        OrderSide::Buy => size,
        OrderSide::Sell => -size,
    };
    let price = |price: Option<Decimal>| {
        price
            .map(plain)
            .ok_or_else(|| ExchangeError::invalid_order(NAME, "the order needs a price"))
    };
    let post_only = matches!(
        order.time_in_force,
        TimeInForce::PostOnly | TimeInForce::GTX
    );
    let mut flags = 0;
    let mut body = json!({
        "cid": cid,
        "symbol": order.instrument.native,
        "amount": plain(amount),
    });
    let kind = match (order.order_type, order.time_in_force) {
        (OrderType::Market, _) => "MARKET",
        (OrderType::Limit, time_in_force) => {
            body["price"] = json!(price(order.price)?);
            match time_in_force {
                TimeInForce::IOC => "IOC",
                TimeInForce::FOK => "FOK",
                _ => {
                    if post_only {
                        flags |= POST_ONLY;
                    }
                    "LIMIT"
                }
            }
        }
        // A stop order to the market comes here as "immediate or cancel",
        // which is what it becomes when its price is reached.
        (OrderType::StopMarket, TimeInForce::GTC | TimeInForce::IOC) => {
            body["price"] = json!(price(order.trigger_price)?);
            "STOP"
        }
        (OrderType::StopLimit, TimeInForce::GTC) => {
            body["price"] = json!(price(order.trigger_price)?);
            body["price_aux_limit"] = json!(price(order.price)?);
            "STOP LIMIT"
        }
        (other, time_in_force) => {
            let message = format!("{other:?} with {time_in_force:?} is not sent to Bitfinex");
            return Err(ExchangeError::invalid_order(NAME, message));
        }
    };
    body["type"] = match spot {
        true => json!(format!("{SPOT_TYPE}{kind}")),
        false => json!(kind),
    };
    if order.reduce_only {
        flags |= REDUCE_ONLY;
    }
    if flags != 0 {
        body["flags"] = json!(flags);
    }
    if let Some(leverage) = leverage.filter(|_| !spot) {
        body["lev"] = json!(leverage);
    }
    Ok(body)
}

fn now_us() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |time| time.as_micros() as i64)
}

impl BitfinexTrader {
    /// The rows of the open orders, of one instrument or of all of them.
    pub(crate) async fn open_rows(
        &self,
        instrument: Option<&Instrument>,
        body: Value,
    ) -> ExchangeResult<Vec<Value>> {
        let path = match instrument {
            Some(instrument) => format!("auth/r/orders/{}", instrument.native),
            None => "auth/r/orders".to_owned(),
        };
        let answer = self.api().read(&path, &body).await?;
        let rows = wire::rows(&answer, "open orders")?;
        for row in rows {
            self.api().cache().keep(row);
        }
        Ok(rows.to_vec())
    }

    /// What is known of an open order, read when the order connection has not
    /// been telling.
    async fn known(
        &self,
        instrument: &Instrument,
        named: Named,
        must: bool,
    ) -> ExchangeResult<Option<Value>> {
        let cache = self.api().cache();
        if let Some(row) = cache.row(named) {
            return Ok(Some(row));
        }
        if cache.is_listening() && !must {
            return Ok(None);
        }
        let rows = self.open_rows(Some(instrument), json!({})).await?;
        Ok(rows
            .into_iter()
            .filter(|row| named.is(row))
            .max_by_key(|row| int(&row[4])))
    }

    /// The fields that name an order in a request. A client order id goes with
    /// the day the order was made, today when nothing else is known.
    fn naming(named: Named, known: Option<&Value>) -> Value {
        match named {
            Named::Id(id) => json!({ "id": id }),
            Named::Client(cid) => {
                let made = known.and_then(|row| wire::time_us(&row[4]));
                json!({ "cid": cid, "cid_date": wire::day(made.unwrap_or_else(now_us)) })
            }
        }
    }

    pub(crate) async fn send_order(&self, order: &PreparedOrder) -> ExchangeResult<OrderAck> {
        let leverage = match order.leverage {
            Some(leverage) => Some(checked_leverage(&order.instrument, leverage)?),
            None => self.leverage_of(&order.instrument.native),
        };
        let body = new_order(order, leverage)?;
        let cid = int(&body["cid"]).unwrap_or_default();
        let path = "auth/w/order/submit";
        let data = self.api().order("on", Wait::New(cid), path, &body).await?;
        // The HTTP API gives a list of orders.
        let row = if data[0].is_array() { &data[0] } else { &data };
        let id = int(&row[0]).ok_or_else(|| {
            ExchangeError::new(
                ErrorKind::OutcomeUnknown,
                NAME,
                "the order was accepted without an id",
            )
        })?;
        let mut ack = OrderAck::new(order, id.to_string());
        let amount = dec(&row[7]).zip(dec(&row[6]));
        let filled = amount.map(|(amount, remaining)| amount.abs() - remaining.abs());
        // These leave nothing on the book.
        let live = order.order_type != OrderType::Market
            && !matches!(order.time_in_force, TimeInForce::IOC | TimeInForce::FOK);
        if let Some(raw) = row[13].as_str() {
            // An order that was just taken is open, whatever its kind.
            let live = live || raw.starts_with("ACTIVE");
            ack.status = wire::status(raw, filled.unwrap_or_default(), live);
        }
        ack.filled = filled;
        ack.avg_price = dec(&row[17]).filter(|price| *price > Decimal::ZERO);
        ack.ts_us = wire::time_us(&row[5]);
        Ok(ack)
    }

    pub(crate) async fn change_order(
        &self,
        symbol: &str,
        id: &OrderId,
        quantity: Option<Decimal>,
        price: Option<Decimal>,
    ) -> ExchangeResult<EditAck> {
        let instrument = self.instrument(symbol).await?;
        let named = Named::read(id)?;
        if quantity.is_none() && price.is_none() {
            let message = "a change needs a new size or a new price";
            return Err(ExchangeError::invalid_order(NAME, message));
        }
        let quantity = quantity.map(|size| instrument.round_qty(size));
        let price = price.map(|price| instrument.nearest_price(price));
        if [quantity, price]
            .into_iter()
            .flatten()
            .any(|value| value <= Decimal::ZERO)
        {
            let message = format!("the new value is too small for {}", instrument.symbol);
            return Err(ExchangeError::invalid_order(NAME, message));
        }
        // The size in a request is what is left to fill, with the sign of the
        // side: both come from the order as it is.
        let known = self.known(&instrument, named, quantity.is_some()).await?;
        let mut body = Self::naming(named, known.as_ref());
        if let Some(quantity) = quantity {
            let missing = || {
                let message = format!("no open order {}", id.as_str());
                ExchangeError::new(ErrorKind::OrderNotFound, NAME, message)
            };
            let row = known.as_ref().ok_or_else(missing)?;
            let amount = wire::need(&row[7], "order original amount")?;
            let remaining = wire::need(&row[6], "order amount")?;
            let left = quantity - (amount.abs() - remaining.abs());
            if left <= Decimal::ZERO {
                let message = "the new size is not above what is filled";
                return Err(ExchangeError::invalid_order(NAME, message));
            }
            let left = match wire::side(amount) {
                OrderSide::Buy => left,
                OrderSide::Sell => -left,
            };
            body["amount"] = json!(plain(left));
        }
        if let Some(price) = price {
            let stop_limit = known
                .as_ref()
                .and_then(|row| row[8].as_str())
                .is_some_and(|kind| kind.ends_with("STOP LIMIT"));
            // The price of a stop-limit order is the one after its trigger.
            let field = if stop_limit {
                "price_aux_limit"
            } else {
                "price"
            };
            body[field] = json!(plain(price));
        }
        if instrument.market_type == MarketType::Swap {
            // A change of a contract order has to name the leverage. The order
            // keeps its own.
            let of_order = known
                .as_ref()
                .and_then(|row| int(&row[31]["$F33"]))
                .and_then(|leverage| u32::try_from(leverage).ok());
            let leverage = of_order.or(self.leverage_of(&instrument.native));
            body["lev"] = json!(leverage.unwrap_or(DEFAULT_LEVERAGE));
        }
        let path = "auth/w/order/update";
        let row = self
            .api()
            .order("ou", Wait::Change(named), path, &body)
            .await?;
        let order_id = int(&row[0]).map(|id| id.to_string());
        let client = int(&row[2]).map(|cid| cid.to_string());
        Ok(EditAck::kept(NAME, id, order_id, client)?.at(wire::time_us(&row[5])))
    }

    pub(crate) async fn cancel_one(&self, symbol: &str, id: &OrderId) -> ExchangeResult<()> {
        let instrument = self.instrument(symbol).await?;
        let named = Named::read(id)?;
        let known = match named {
            Named::Id(_) => None,
            Named::Client(_) => self.known(&instrument, named, false).await?,
        };
        let body = Self::naming(named, known.as_ref());
        let path = "auth/w/order/cancel";
        self.api()
            .order("oc", Wait::Cancel(named), path, &body)
            .await?;
        Ok(())
    }

    /// Cancels the orders of this market that are open now, by their ids:
    /// Bitfinex's own "all" would also take margin and other markets' orders.
    pub(crate) async fn cancel_many(&self, symbol: Option<&str>) -> ExchangeResult<()> {
        let ids: Vec<i64> = self
            .open_of(symbol)
            .await?
            .iter()
            .filter_map(|order| order.order_id.parse().ok())
            .collect();
        if ids.is_empty() {
            return Ok(());
        }
        let body = json!({ "id": ids });
        let path = "auth/w/order/cancel/multi";
        self.api()
            .order("oc_multi", Wait::CancelMany, path, &body)
            .await?;
        Ok(())
    }
}
