//! Orders over the private WebSocket, with REST for spot when it is not open.
//!
//! The contract API that takes an ordinary key has no REST order path, so an
//! order for a contract is either sent over the connection or not sent at all.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use rust_decimal::Decimal;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use tradersdk_core::exchange::*;
use tradersdk_core::http::Mode;
use tradersdk_core::num::plain;
use tradersdk_core::ws::WsConnection;

use crate::api::{refusal, Api};
use crate::config::NAME;
use crate::num::{json, rfc3339_us};
use crate::private::connect;
use crate::wire::invalid;

/// A token not used to subscribe lasts 15 minutes.
const TOKEN_AGE: Duration = Duration::from_secs(14 * 60);
/// How long a contract order waits for the connection before it is given up.
const CONNECT_WAIT: Duration = Duration::from_secs(5);
/// Requests without an answer whose ids are still remembered.
const REMEMBERED: usize = 1_024;

/// What the connection and the requests built for it share.
#[derive(Default)]
struct Session {
    token: Mutex<String>,
    /// Kraken takes a number as the id of a request, the core a text.
    asked: Mutex<BTreeMap<u64, String>>,
    last: AtomicU64,
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

#[derive(Clone)]
pub(crate) struct Orders {
    socket: OrderSocket,
    session: Arc<Session>,
}

struct Protocol {
    api: Api,
    session: Arc<Session>,
}

#[derive(Deserialize)]
struct Head {
    req_id: Option<u64>,
    #[serde(default)]
    error: String,
}

#[async_trait]
impl OrderProtocol for Protocol {
    async fn open(&self) -> ExchangeResult<WsConnection> {
        let (socket, token) = connect(&self.api).await?;
        *lock(&self.session.token) = token;
        lock(&self.session.asked).clear();
        Ok(socket)
    }

    fn read(&self, text: &str) -> Incoming {
        let Ok(head) = serde_json::from_str::<Head>(text) else {
            return Incoming::Other;
        };
        let asked = head.req_id;
        let Some(id) = asked.and_then(|number| lock(&self.session.asked).remove(&number)) else {
            return Incoming::Other;
        };
        // The token of this connection is no longer taken: the request was not
        // carried out, and a new connection gets a new token.
        match head.error.starts_with("ESession:") {
            true => Incoming::Leaving { refused: Some(id) },
            false => Incoming::Answer(id),
        }
    }

    fn renew_after(&self) -> Option<Duration> {
        Some(TOKEN_AGE)
    }
}

#[derive(Serialize)]
struct Request<'a, P> {
    method: &'a str,
    params: P,
    req_id: u64,
}

#[derive(Deserialize)]
struct Answer {
    #[serde(default)]
    success: bool,
    #[serde(default)]
    error: String,
    result: Option<Box<RawValue>>,
    time_out: Option<String>,
}

pub(crate) struct Answered<T> {
    pub result: T,
    pub time_us: Option<i64>,
}

fn decode<T: DeserializeOwned>(text: &str) -> ExchangeResult<Answered<T>> {
    let unreadable = |error| invalid(format!("order connection: {error}"));
    let answer: Answer = serde_json::from_str(text).map_err(unreadable)?;
    if !answer.success {
        return Err(refusal(&answer.error));
    }
    let result = answer
        .result
        .ok_or_else(|| invalid("an answer without a result"))?;
    Ok(Answered {
        result: serde_json::from_str(result.get()).map_err(unreadable)?,
        time_us: answer.time_out.as_deref().and_then(rfc3339_us),
    })
}

impl Orders {
    pub fn new(api: &Api) -> Self {
        let session = Arc::new(Session::default());
        let protocol = Protocol {
            api: api.clone(),
            session: session.clone(),
        };
        Self {
            socket: OrderSocket::new(api.http(), protocol),
            session,
        }
    }

    pub async fn open(&self) -> ExchangeResult<()> {
        self.socket.open().await
    }

    /// Wait for the connection, for an order that has no other way.
    pub async fn ready(&self) -> ExchangeResult<()> {
        let waited = tokio::time::timeout(CONNECT_WAIT, self.open()).await;
        waited.unwrap_or_else(|_| Err(not_open()))
    }

    /// Send `method` over the connection. `None` when nothing was sent.
    pub async fn call<P: Serialize, T: DeserializeOwned>(
        &self,
        method: &str,
        params: impl FnOnce(String) -> P,
    ) -> Option<ExchangeResult<Answered<T>>> {
        let session = &self.session;
        let build = |id: &str| {
            let number = session.last.fetch_add(1, Ordering::Relaxed) + 1;
            let mut asked = lock(&session.asked);
            while asked.len() >= REMEMBERED {
                asked.pop_first();
            }
            asked.insert(number, id.to_string());
            let token = lock(&session.token).clone();
            let request = Request {
                method,
                params: params(token),
                req_id: number,
            };
            serde_json::to_string(&request).map_err(|error| invalid(error.to_string()))
        };
        self.socket.call(build, decode).await
    }
}

/// The error for a contract order when the connection is not there.
pub(crate) fn not_open() -> ExchangeError {
    let message = "the order connection is not open and contracts take orders no other \
                   way: nothing was sent";
    ExchangeError::new(ErrorKind::WebSocket, NAME, message)
}

fn is_uuid(id: &str) -> bool {
    id.len() == 36
        && id.bytes().enumerate().all(|(i, b)| match i {
            8 | 13 | 18 | 23 => b == b'-',
            _ => b.is_ascii_hexdigit(),
        })
}

/// Spot takes a UUID or up to 18 characters, contracts only a UUID with dashes.
fn check_client_id(market: MarketType, id: &str) -> ExchangeResult<()> {
    let fits = match market {
        MarketType::Spot => {
            (id.len() <= 18 && id.bytes().all(|b| b.is_ascii_graphic()))
                || is_uuid(id)
                || (id.len() == 32 && id.bytes().all(|b| b.is_ascii_hexdigit()))
        }
        MarketType::Swap => is_uuid(id),
    };
    match fits {
        true => Ok(()),
        false => {
            let message = match market {
                MarketType::Spot => "a client order id is a UUID or up to 18 characters",
                MarketType::Swap => "a client order id of a contract order is a UUID with dashes",
            };
            Err(ExchangeError::invalid_order(NAME, message))
        }
    }
}

fn type_name(order_type: OrderType) -> ExchangeResult<&'static str> {
    Ok(match order_type {
        OrderType::Market => "market",
        OrderType::Limit => "limit",
        OrderType::StopMarket => "stop-loss",
        OrderType::StopLimit => "stop-loss-limit",
        OrderType::TakeProfitMarket => "take-profit",
        OrderType::TakeProfitLimit => "take-profit-limit",
        OrderType::TrailingStop => {
            return Err(ExchangeError::unsupported(NAME, "trailing stop orders"))
        }
    })
}

fn side_name(side: OrderSide) -> &'static str {
    match side {
        OrderSide::Buy => "buy",
        OrderSide::Sell => "sell",
    }
}

fn reference(trigger_by: TriggerBy) -> ExchangeResult<&'static str> {
    match trigger_by {
        TriggerBy::Last => Ok("last"),
        TriggerBy::Index => Ok("index"),
        TriggerBy::Mark => Err(ExchangeError::unsupported(NAME, "a mark price trigger")),
    }
}

#[derive(Serialize)]
struct Triggers {
    reference: &'static str,
    price: Box<RawValue>,
    price_type: &'static str,
}

#[derive(Serialize)]
struct Add {
    #[serde(skip_serializing_if = "Option::is_none")]
    asset_class: Option<&'static str>,
    order_type: &'static str,
    side: &'static str,
    symbol: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    order_qty: Option<Box<RawValue>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    cash_order_qty: Option<Box<RawValue>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    limit_price: Option<Box<RawValue>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    triggers: Option<Triggers>,
    #[serde(skip_serializing_if = "Option::is_none")]
    time_in_force: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    post_only: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    reduce_only: Option<bool>,
    cl_ord_id: String,
    token: String,
}

fn asset_class(market: MarketType) -> Option<&'static str> {
    (market == MarketType::Swap).then_some("derivatives")
}

fn add(order: &PreparedOrder, market: MarketType) -> ExchangeResult<Add> {
    let order_type = type_name(order.order_type)?;
    let triggers = match order.trigger_price {
        Some(price) => Some(Triggers {
            reference: reference(order.trigger_by)?,
            price: json(price),
            // The spot default measures the price from the market.
            price_type: "static",
        }),
        None => None,
    };
    let limit = matches!(
        order.order_type,
        OrderType::Limit | OrderType::StopLimit | OrderType::TakeProfitLimit
    );
    let (order_qty, cash_order_qty) = match order.amount {
        Amount::Base(quantity) => (Some(json(quantity)), None),
        Amount::Quote(amount) => (None, Some(json(amount))),
    };
    let post_only = matches!(
        order.time_in_force,
        TimeInForce::PostOnly | TimeInForce::GTX
    );
    let time_in_force = match order.time_in_force {
        _ if order.order_type == OrderType::Market => None,
        TimeInForce::GTC => Some("gtc"),
        TimeInForce::IOC => Some("ioc"),
        TimeInForce::FOK => Some("fok"),
        TimeInForce::PostOnly | TimeInForce::GTX => None,
    };
    Ok(Add {
        asset_class: asset_class(market),
        order_type,
        side: side_name(order.side),
        symbol: order.instrument.native.clone(),
        order_qty,
        cash_order_qty,
        limit_price: order.price.filter(|_| limit).map(json),
        triggers,
        time_in_force,
        post_only: post_only.then_some(true),
        reduce_only: order.reduce_only.then_some(true),
        cl_ord_id: order.client_order_id.clone(),
        token: String::new(),
    })
}

/// The parameters of `/0/private/AddOrder`.
fn add_params(order: &PreparedOrder) -> ExchangeResult<Vec<(&'static str, String)>> {
    let instrument = &order.instrument;
    let pair = instrument.native_id.as_ref().unwrap_or(&instrument.native);
    let mut params = vec![
        ("ordertype", type_name(order.order_type)?.to_string()),
        ("type", side_name(order.side).to_string()),
        ("pair", pair.clone()),
        ("cl_ord_id", order.client_order_id.clone()),
    ];
    let mut flags = Vec::new();
    match order.amount {
        Amount::Base(quantity) => params.push(("volume", plain(quantity))),
        Amount::Quote(amount) => {
            params.push(("volume", plain(amount)));
            flags.push("viqc");
        }
    }
    match order.trigger_price {
        Some(trigger) => {
            params.push(("price", plain(trigger)));
            params.push(("trigger", reference(order.trigger_by)?.to_string()));
            if let Some(price) = order.price {
                params.push(("price2", plain(price)));
            }
        }
        None => params.extend(order.price.map(|price| ("price", plain(price)))),
    }
    let time_in_force = match order.time_in_force {
        _ if order.order_type == OrderType::Market => None,
        TimeInForce::GTC => Some("GTC"),
        TimeInForce::IOC => Some("IOC"),
        TimeInForce::FOK => Some("FOK"),
        TimeInForce::PostOnly | TimeInForce::GTX => {
            flags.push("post");
            None
        }
    };
    params.extend(time_in_force.map(|name| ("timeinforce", name.to_string())));
    if !flags.is_empty() {
        params.push(("oflags", flags.join(",")));
    }
    Ok(params)
}

#[derive(Serialize)]
struct Amend {
    #[serde(skip_serializing_if = "Option::is_none")]
    asset_class: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    order_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    cl_ord_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    order_qty: Option<Box<RawValue>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    limit_price: Option<Box<RawValue>>,
    token: String,
}

#[derive(Serialize)]
struct Cancel {
    #[serde(skip_serializing_if = "Option::is_none")]
    asset_class: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    order_id: Option<[String; 1]>,
    #[serde(skip_serializing_if = "Option::is_none")]
    cl_ord_id: Option<[String; 1]>,
    token: String,
}

#[derive(Serialize)]
struct CancelAll {
    #[serde(skip_serializing_if = "Option::is_none")]
    asset_class: Option<&'static str>,
    token: String,
}

#[derive(Deserialize)]
pub(crate) struct Ids {
    pub order_id: Option<String>,
    pub cl_ord_id: Option<String>,
}

#[derive(Deserialize)]
struct Added {
    #[serde(default)]
    txid: Vec<String>,
}

/// The exchange id and the client id of `id`, one of them.
fn named(id: &OrderId) -> (Option<String>, Option<String>) {
    match id {
        OrderId::Exchange(id) => (Some(id.clone()), None),
        OrderId::Client(id) => (None, Some(id.clone())),
    }
}

/// The sending side of the trade calls.
pub(crate) struct Sender<'a> {
    pub api: &'a Api,
    pub orders: &'a Orders,
}

impl Sender<'_> {
    fn market(&self) -> MarketType {
        self.api.config().market_type
    }

    pub async fn submit(&self, order: &PreparedOrder) -> ExchangeResult<OrderAck> {
        let market = self.market();
        check_client_id(market, &order.client_order_id)?;
        let mut params = add(order, market)?;
        self.api.config().require_credentials(NAME)?;
        if market == MarketType::Swap {
            self.orders.ready().await?;
        }
        let sent = self
            .orders
            .call::<_, Ids>("add_order", |token| {
                params.token = token;
                params
            })
            .await;
        let (id, time_us) = match sent {
            Some(answer) => {
                let answer = answer?;
                (answer.result.order_id, answer.time_us)
            }
            None if market == MarketType::Swap => return Err(not_open()),
            None => {
                let params = add_params(order)?;
                let added: Added = self
                    .api
                    .spot_private(Mode::Write, "AddOrder", &params)
                    .await?;
                (added.txid.into_iter().next(), None)
            }
        };
        let id = id.filter(|id| !id.is_empty()).ok_or_else(|| {
            let message = "the order was answered without an id";
            ExchangeError::new(ErrorKind::OutcomeUnknown, NAME, message)
        })?;
        let mut ack = OrderAck::new(order, id);
        ack.ts_us = time_us;
        Ok(ack)
    }

    /// Change size or price; the order keeps its id. Returns the ids Kraken named.
    pub async fn amend(
        &self,
        id: &OrderId,
        quantity: Option<Decimal>,
        price: Option<Decimal>,
    ) -> ExchangeResult<Answered<Ids>> {
        let market = self.market();
        let (order_id, cl_ord_id) = named(id);
        self.api.config().require_credentials(NAME)?;
        if market == MarketType::Swap {
            self.orders.ready().await?;
        }
        let params = |token| Amend {
            asset_class: asset_class(market),
            order_id: order_id.clone(),
            cl_ord_id: cl_ord_id.clone(),
            order_qty: quantity.map(json),
            limit_price: price.map(json),
            token,
        };
        match self.orders.call("amend_order", params).await {
            Some(answer) => answer,
            None if market == MarketType::Swap => Err(not_open()),
            None => {
                let mut params: Vec<(&str, String)> = Vec::new();
                params.extend(order_id.clone().map(|id| ("txid", id)));
                params.extend(cl_ord_id.clone().map(|id| ("cl_ord_id", id)));
                params.extend(quantity.map(|size| ("order_qty", plain(size))));
                params.extend(price.map(|price| ("limit_price", plain(price))));
                let _: serde_json::Value = self
                    .api
                    .spot_private(Mode::Write, "AmendOrder", &params)
                    .await?;
                Ok(Answered {
                    result: Ids {
                        order_id: None,
                        cl_ord_id: None,
                    },
                    time_us: None,
                })
            }
        }
    }

    pub async fn cancel(&self, id: &OrderId) -> ExchangeResult<()> {
        let market = self.market();
        let (order_id, cl_ord_id) = named(id);
        self.api.config().require_credentials(NAME)?;
        if market == MarketType::Swap {
            self.orders.ready().await?;
        }
        let params = |token| Cancel {
            asset_class: asset_class(market),
            order_id: order_id.clone().map(|id| [id]),
            cl_ord_id: cl_ord_id.clone().map(|id| [id]),
            token,
        };
        match self.orders.call::<_, Ids>("cancel_order", params).await {
            Some(answer) => answer.map(drop),
            None if market == MarketType::Swap => Err(not_open()),
            None => {
                let mut params: Vec<(&str, String)> = Vec::new();
                params.extend(order_id.clone().map(|id| ("txid", id)));
                params.extend(cl_ord_id.clone().map(|id| ("cl_ord_id", id)));
                #[derive(Deserialize)]
                struct Cancelled {
                    #[serde(default)]
                    count: u32,
                    #[serde(default)]
                    pending: bool,
                }
                let done: Cancelled = self
                    .api
                    .spot_private(Mode::Write, "CancelOrder", &params)
                    .await?;
                match done.count > 0 || done.pending {
                    true => Ok(()),
                    false => Err(refusal("EOrder:Unknown order")),
                }
            }
        }
    }

    /// Cancel every order of the market.
    pub async fn cancel_all(&self) -> ExchangeResult<()> {
        let market = self.market();
        self.api.config().require_credentials(NAME)?;
        if market == MarketType::Swap {
            self.orders.ready().await?;
        }
        let params = |token| CancelAll {
            asset_class: asset_class(market),
            token,
        };
        match self
            .orders
            .call::<_, serde_json::Value>("cancel_all", params)
            .await
        {
            Some(answer) => answer.map(drop),
            None if market == MarketType::Swap => Err(not_open()),
            None => {
                let _: serde_json::Value =
                    self.api.spot_private(Mode::Write, "CancelAll", &[]).await?;
                Ok(())
            }
        }
    }
}
