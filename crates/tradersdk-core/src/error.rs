//! The error every exchange call returns.

use serde::ser::SerializeStruct;
use serde::{Serialize, Serializer};
use std::fmt;
use std::time::Duration;

/// Result of an exchange call.
pub type ExchangeResult<T> = Result<T, ExchangeError>;

/// What went wrong, in terms a caller can act on.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum ErrorKind {
    /// No connection could be made. The request never reached the exchange.
    Network,
    /// A read got no answer in time.
    Timeout,
    /// The exchange answered that it cannot serve the request now.
    Unavailable,
    /// The key, the signature or the timestamp was refused, or there is no key.
    Authentication,
    /// The key is valid and lacks the permission, or the IP is not allowed.
    PermissionDenied,
    /// Too many requests. [`ExchangeError::retry_after`] says how long to wait.
    RateLimited,
    /// Not enough balance or margin.
    InsufficientFunds,
    /// The exchange does not list the symbol, or the symbol is ambiguous.
    SymbolNotFound,
    /// No order with this id.
    OrderNotFound,
    /// The order breaks the rules of the instrument. Nothing was sent.
    InvalidOrder,
    /// The exchange received the order and refused it.
    OrderRejected,
    /// No open position to act on.
    PositionNotFound,
    /// The answer could not be read.
    InvalidResponse,
    /// The adapter or the exchange cannot do this. Nothing was sent.
    Unsupported,
    /// A request that changes state was sent and its result is unknown.
    ///
    /// The order may exist. Look it up by [`ExchangeError::client_order_id`]
    /// before sending another one.
    OutcomeUnknown,
    /// The WebSocket connection failed or closed.
    WebSocket,
    /// Another error reported by the exchange.
    Exchange,
    /// Anything else.
    Other,
}

impl ErrorKind {
    fn text(self) -> &'static str {
        match self {
            Self::Network => "cannot connect",
            Self::Timeout => "no answer in time",
            Self::Unavailable => "service unavailable",
            Self::Authentication => "authentication failed",
            Self::PermissionDenied => "permission denied",
            Self::RateLimited => "rate limited",
            Self::InsufficientFunds => "insufficient funds",
            Self::SymbolNotFound => "symbol not found",
            Self::OrderNotFound => "order not found",
            Self::InvalidOrder => "invalid order",
            Self::OrderRejected => "order rejected",
            Self::PositionNotFound => "position not found",
            Self::InvalidResponse => "unreadable answer",
            Self::Unsupported => "not supported",
            Self::OutcomeUnknown => "outcome unknown",
            Self::WebSocket => "websocket error",
            Self::Exchange => "exchange error",
            Self::Other => "error",
        }
    }
}

/// An error of an exchange call.
///
/// ```
/// use tradersdk_core::{ErrorKind, ExchangeError};
///
/// let error = ExchangeError::new(ErrorKind::InsufficientFunds, "bybit", "ab not enough")
///     .with_code("110007");
/// assert_eq!(error.kind(), ErrorKind::InsufficientFunds);
/// assert_eq!(error.to_string(), "bybit: insufficient funds: ab not enough (code 110007)");
/// ```
#[derive(Clone, PartialEq, Eq)]
pub struct ExchangeError(Box<Inner>);

#[derive(Clone, PartialEq, Eq)]
struct Inner {
    kind: ErrorKind,
    exchange: &'static str,
    code: Option<String>,
    message: String,
    retry_after: Option<Duration>,
    client_order_id: Option<String>,
    no_credentials: bool,
}

impl ExchangeError {
    /// Create an error. `exchange` is the lowercase name of the adapter.
    pub fn new(kind: ErrorKind, exchange: &'static str, message: impl Into<String>) -> Self {
        Self(Box::new(Inner {
            kind,
            exchange,
            code: None,
            message: message.into(),
            retry_after: None,
            client_order_id: None,
            no_credentials: false,
        }))
    }

    /// The call needs an account and the client has no API key. Nothing was
    /// sent.
    pub fn no_credentials(exchange: &'static str) -> Self {
        let message = "this call needs an API key";
        let mut error = Self::new(ErrorKind::Authentication, exchange, message);
        error.0.no_credentials = true;
        error
    }

    /// The adapter or the exchange cannot do `what`.
    pub fn unsupported(exchange: &'static str, what: impl fmt::Display) -> Self {
        Self::new(ErrorKind::Unsupported, exchange, what.to_string())
    }

    /// The order breaks a rule and was not sent.
    pub fn invalid_order(exchange: &'static str, message: impl Into<String>) -> Self {
        Self::new(ErrorKind::InvalidOrder, exchange, message)
    }

    /// The answer could not be read.
    pub fn invalid_response(exchange: &'static str, message: impl Into<String>) -> Self {
        Self::new(ErrorKind::InvalidResponse, exchange, message)
    }

    /// The exchange does not list `symbol`.
    pub fn symbol_not_found(exchange: &'static str, symbol: &str) -> Self {
        Self::new(ErrorKind::SymbolNotFound, exchange, symbol)
    }

    /// The request limit is reached.
    pub fn rate_limited(exchange: &'static str, retry_after: Option<Duration>) -> Self {
        let mut error = Self::new(ErrorKind::RateLimited, exchange, "too many requests");
        error.0.retry_after = retry_after;
        error
    }

    /// Keep the code of the exchange, as it was sent.
    pub fn with_code(mut self, code: impl fmt::Display) -> Self {
        self.0.code = Some(code.to_string());
        self
    }

    /// Say how long to wait before the next request.
    pub fn with_retry_after(mut self, wait: Duration) -> Self {
        self.0.retry_after = Some(wait);
        self
    }

    /// Name the order the error is about.
    pub fn with_client_order_id(mut self, id: impl Into<String>) -> Self {
        self.0.client_order_id = Some(id.into());
        self
    }

    /// The same error with another kind.
    pub fn with_kind(mut self, kind: ErrorKind) -> Self {
        self.0.kind = kind;
        self
    }

    /// Rewrite the message, for example to remove a secret from it.
    pub fn map_message(mut self, change: impl FnOnce(String) -> String) -> Self {
        self.0.message = change(std::mem::take(&mut self.0.message));
        self
    }

    /// What went wrong.
    pub fn kind(&self) -> ErrorKind {
        self.0.kind
    }

    /// The adapter that returned the error.
    pub fn exchange(&self) -> &'static str {
        self.0.exchange
    }

    /// The code of the exchange, when it sent one.
    pub fn code(&self) -> Option<&str> {
        self.0.code.as_deref()
    }

    /// The message of the exchange or of the adapter.
    pub fn message(&self) -> &str {
        &self.0.message
    }

    /// How long to wait before the next request.
    pub fn retry_after(&self) -> Option<Duration> {
        self.0.retry_after
    }

    /// The client id of the order the error is about.
    ///
    /// Always present when the kind of a failed order is
    /// [`ErrorKind::OutcomeUnknown`].
    pub fn client_order_id(&self) -> Option<&str> {
        self.0.client_order_id.as_deref()
    }

    /// Whether the client has no API key at all. A key the exchange refuses is
    /// [`ErrorKind::Authentication`] too, and not this.
    pub fn is_no_credentials(&self) -> bool {
        self.0.no_credentials
    }

    /// Whether the same request can be sent again without a risk.
    ///
    /// False for [`ErrorKind::OutcomeUnknown`]: the first one may have worked.
    pub fn is_retryable(&self) -> bool {
        matches!(
            self.0.kind,
            ErrorKind::Network
                | ErrorKind::Timeout
                | ErrorKind::Unavailable
                | ErrorKind::RateLimited
                | ErrorKind::WebSocket
        )
    }

    /// Whether the request limit is reached.
    pub fn is_rate_limited(&self) -> bool {
        self.0.kind == ErrorKind::RateLimited
    }
}

impl fmt::Display for ExchangeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let inner = &self.0;
        write!(f, "{}: {}", inner.exchange, inner.kind.text())?;
        if !inner.message.is_empty() {
            write!(f, ": {}", inner.message)?;
        }
        if let Some(code) = &inner.code {
            write!(f, " (code {code})")?;
        }
        if let Some(id) = &inner.client_order_id {
            write!(f, " (client order id {id})")?;
        }
        if let Some(wait) = inner.retry_after {
            write!(f, " (retry after {} ms)", wait.as_millis())?;
        }
        Ok(())
    }
}

impl fmt::Debug for ExchangeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "ExchangeError({:?}: {self})", self.0.kind)
    }
}

impl std::error::Error for ExchangeError {}

impl Serialize for ExchangeError {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let inner = &self.0;
        let wait = inner.retry_after.map(|wait| wait.as_micros() as u64);
        let mut fields = serializer.serialize_struct("ExchangeError", 6)?;
        fields.serialize_field("kind", &inner.kind)?;
        fields.serialize_field("exchange", inner.exchange)?;
        fields.serialize_field("code", &inner.code)?;
        fields.serialize_field("message", &inner.message)?;
        fields.serialize_field("client_order_id", &inner.client_order_id)?;
        fields.serialize_field("retry_after_us", &wait)?;
        fields.end()
    }
}

/// A word that is not one of the names a type has, such as `"up"` for the side
/// of an order.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{got:?} is not {expected}")]
pub struct UnknownName {
    /// What was expected.
    pub expected: &'static str,
    /// What came.
    pub got: String,
}

impl UnknownName {
    /// `got` came where `expected` was needed.
    pub fn new(expected: &'static str, got: &str) -> Self {
        Self {
            expected,
            got: got.to_string(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unknown_outcome_is_not_retryable() {
        let error = ExchangeError::new(ErrorKind::OutcomeUnknown, "okx", "timeout")
            .with_client_order_id("abc");
        assert!(!error.is_retryable());
        assert_eq!(error.client_order_id(), Some("abc"));
        assert!(error.to_string().contains("client order id abc"));
    }

    #[test]
    fn rate_limit_says_how_long_to_wait() {
        let error = ExchangeError::rate_limited("binance", Some(Duration::from_secs(2)));
        assert!(error.is_retryable());
        assert!(error.is_rate_limited());
        assert_eq!(error.retry_after(), Some(Duration::from_secs(2)));
        assert_eq!(
            error.to_string(),
            "binance: rate limited: too many requests (retry after 2000 ms)"
        );
    }

    #[test]
    fn result_stays_small_and_converts_to_anyhow() {
        assert_eq!(std::mem::size_of::<ExchangeResult<()>>(), 8);
        let error: anyhow::Error = ExchangeError::unsupported("gate", "edit_order").into();
        let back = error.downcast_ref::<ExchangeError>().unwrap();
        assert_eq!(back.kind(), ErrorKind::Unsupported);
    }
}
