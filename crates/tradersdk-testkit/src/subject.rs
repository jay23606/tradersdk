//! One market of one adapter, described for the checks.

use crate::{Answer, MockHttp, Request};
use rust_decimal::Decimal;
use serde_json::Value;
use std::sync::Arc;
use tradersdk_core::exchange::{
    ErrorKind, Exchange, ExchangeConfig, ExchangeResult, MarketType, OrderSide, OrderStatus,
    PositionSide,
};
use tradersdk_core::Credentials;

/// What the checks need to know about one market of an adapter.
///
/// The functions that read requests are written from the documentation of the
/// exchange, not from the code of the adapter: otherwise both make the same
/// mistake and the checks see nothing.
pub struct Subject {
    /// Spot or swap.
    pub market: MarketType,
    /// Make the adapter.
    pub build: fn(ExchangeConfig) -> ExchangeResult<Arc<dyn Exchange>>,
    /// The market has a test environment.
    pub testnet: bool,
    /// Key, secret and, where the exchange has one, passphrase.
    /// [`credentials`] suits exchanges that take any text.
    pub credentials: fn() -> Credentials,
    /// Mount what the adapter reads before it can place an order: instruments,
    /// ticker, clock, position mode. The account is in one-way mode.
    pub mount: fn(&MockHttp),
    /// Unified symbol of a mounted instrument.
    pub symbol: &'static str,
    /// Its symbol on the exchange.
    pub native: &'static str,
    /// A valid order size in base coins, a multiple of the step.
    pub quantity: &'static str,
    /// A valid limit price, a multiple of the tick.
    pub price: &'static str,
    /// Method and path an order is sent to.
    pub order: (&'static str, &'static str),
    /// Read an order out of its request.
    pub read_order: fn(&Request) -> Result<WireOrder, String>,
    /// The answer to an accepted order.
    pub accepted: fn(&Request) -> Answer,
    /// An order refused by the exchange: the answer, the kind of error it means
    /// and the code of the exchange.
    pub refused: (fn() -> Answer, ErrorKind, &'static str),
    /// Method and path a cancel is sent to. Where the id of the order is in the
    /// path, `*` stands for it: `/v1/orders/*`.
    pub cancel: (&'static str, &'static str),
    /// The answer to the cancel of an order that does not exist.
    pub cancel_unknown: fn() -> Answer,
    /// How many requests that cancel takes: 1, or more on an exchange that looks
    /// for an order among one kind of orders at a time.
    pub cancel_requests: usize,
    /// How an order is changed, for a market with `Capability::EditOrder`.
    pub edit: Option<EditSubject>,
    /// An account with a long and a short at once, for a market with
    /// `OrderRules::position_side`.
    pub hedged: Option<HedgeSubject>,
    /// Mount an order with a given status for `Exchange::order`.
    pub mount_order: fn(&MockHttp, &str),
    /// Every status in the documentation and its meaning, and one the exchange
    /// does not have, which means [`OrderStatus::Unknown`].
    pub statuses: &'static [(&'static str, OrderStatus)],
    /// Check the signature of a request.
    pub signature: fn(&Request, &Credentials) -> Signature,
    /// The order WebSocket, for a market with `Capability::ConnectOrders`.
    pub socket: Option<SocketSubject>,
}

/// How an exchange takes the orders of a hedged account.
#[derive(Clone, Copy)]
pub struct HedgeSubject {
    /// Make the account hedged: mount what the adapter reads of its mode before
    /// an order. Nothing to do where an order says it all.
    pub mount: fn(&MockHttp),
    /// Whether an order names the position it is for. Where it does not, its
    /// side and `reduce_only` choose the position.
    pub named: bool,
}

/// How an exchange answers a change of an order.
#[derive(Clone, Copy)]
pub struct EditSubject {
    /// Mount the answer to a new price of the order that [`Subject::mount_order`]
    /// mounts. The checks name it by its id `7310042` and by your id `7310043`.
    pub mount: fn(&MockHttp),
    /// The id the exchange has for the order after the change: another one where
    /// a change makes a new order.
    pub id: &'static str,
}

/// The order WebSocket of an exchange.
///
/// The checks run a local WebSocket that turns every order into the request the
/// HTTP API would get, and the answer to that request back into a frame. So one
/// description of requests and answers serves both ways.
#[derive(Clone, Copy)]
pub struct SocketSubject {
    /// What the exchange sends first, where it speaks before the adapter does.
    pub greeting: Option<fn() -> Value>,
    /// Understand a frame of the adapter. An error says why the exchange would
    /// refuse it, a wrong signature for example.
    pub read: fn(&Value, &Credentials) -> Result<Heard, String>,
    /// The frames that answer an order: the order's frame, and status and body of
    /// the HTTP answer. More than one where the exchange first says that it has
    /// the order and then what became of it.
    pub answer: fn(&Value, u16, &Value) -> Vec<Value>,
    /// The frames that answer an order over the rate limit, with the time to wait.
    pub rate_limited: fn(&Value) -> Vec<Value>,
    /// Orders are changed over it too.
    pub edits: bool,
}

/// What a frame of the adapter means.
pub enum Heard {
    /// The adapter signs in, with a valid signature.
    SignIn {
        /// The answer to a good key.
        accepted: Value,
        /// The answer to a key the exchange does not know. It repeats the key,
        /// to see that the adapter does not.
        refused: Value,
    },
    /// An order, a change or a cancellation, see [`Request::from_socket`].
    Order(Request),
    /// Anything else, and the answer to it.
    Other(Option<Value>),
}

/// An order as the exchange understands the request.
#[derive(Debug, Clone, PartialEq)]
pub struct WireOrder {
    /// Symbol of the exchange.
    pub symbol: String,
    /// Buy or sell. An exchange with "open long" and "close short" buys in both.
    pub side: OrderSide,
    /// A market order.
    pub market: bool,
    /// Size and its unit.
    pub amount: WireAmount,
    /// Limit price.
    pub price: Option<Decimal>,
    /// The order can only reduce a position.
    pub reduce_only: bool,
    /// Position the order works on in hedge mode.
    pub position: Option<PositionSide>,
    /// Your id of the order.
    pub client_order_id: Option<String>,
}

/// Size of an order in the unit of the request.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum WireAmount {
    /// Base coins.
    Base(Decimal),
    /// Quote currency.
    Quote(Decimal),
    /// Contracts.
    Contracts(Decimal),
}

/// What a request says about its sender.
#[derive(Debug, Clone, PartialEq)]
pub enum Signature {
    /// Signed as the exchange expects.
    Valid,
    /// Signed, and the exchange would refuse it. Says what is wrong.
    Wrong(String),
    /// Not signed: a public call.
    Missing,
}

/// Credentials for exchanges that take any text.
pub fn credentials() -> Credentials {
    Credentials::new("testkit-key-5f1c", "testkit-secret-a93e").with_passphrase("testkit-phrase-77")
}
