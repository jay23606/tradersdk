//! Retry utilities with exponential backoff.

use std::future::Future;
use std::time::Duration;
use tokio::time::sleep;
use tracing::warn;
use tradersdk_core::ExchangeError;

/// Configuration for retry behavior.
#[derive(Debug, Clone)]
pub struct RetryConfig {
    /// Maximum number of retry attempts.
    pub max_retries: u32,
    /// Initial delay between retries (ms).
    pub base_delay_ms: u64,
    /// Maximum delay between retries (ms).
    pub max_delay_ms: u64,
    /// Exponential backoff multiplier.
    pub multiplier: f64,
    /// Random jitter factor (0.0 - 1.0).
    pub jitter: f64,
}

impl Default for RetryConfig {
    fn default() -> Self {
        Self {
            max_retries: 3,
            base_delay_ms: 100,
            max_delay_ms: 10000,
            multiplier: 2.0,
            jitter: 0.1,
        }
    }
}

impl RetryConfig {
    /// Create a new retry config.
    pub fn new(max_retries: u32) -> Self {
        Self {
            max_retries,
            ..Default::default()
        }
    }

    /// Set base delay.
    pub fn with_base_delay(mut self, delay_ms: u64) -> Self {
        self.base_delay_ms = delay_ms;
        self
    }

    /// Set max delay.
    pub fn with_max_delay(mut self, delay_ms: u64) -> Self {
        self.max_delay_ms = delay_ms;
        self
    }

    /// Set multiplier.
    pub fn with_multiplier(mut self, multiplier: f64) -> Self {
        self.multiplier = multiplier;
        self
    }

    /// Calculate delay for a given attempt.
    pub fn delay_for_attempt(&self, attempt: u32) -> Duration {
        let delay = self.base_delay_ms as f64 * self.multiplier.powi(attempt as i32);
        let delay = delay.min(self.max_delay_ms as f64);

        // Add jitter
        let jitter_range = delay * self.jitter;
        let jitter = rand_jitter() * jitter_range;
        let final_delay = delay + jitter;

        Duration::from_millis(final_delay as u64)
    }
}

/// Simple pseudo-random jitter (deterministic for testing).
fn rand_jitter() -> f64 {
    use std::time::SystemTime;
    let nanos = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map(|d| d.subsec_nanos())
        .unwrap_or(0);
    (nanos % 1000) as f64 / 1000.0
}

/// What to do after a failed attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Retry {
    /// Give up and return the error.
    Stop,
    /// Try again after the usual pause.
    Backoff,
    /// Try again, but not before this much time has passed.
    After(Duration),
}

impl Retry {
    /// The answer for an error of an exchange call.
    ///
    /// Only errors that say the call had no effect are repeated. An order with
    /// an unknown outcome is not one of them: a second attempt could place it
    /// twice.
    pub fn for_exchange(error: &ExchangeError) -> Self {
        match error.retry_after() {
            _ if !error.is_retryable() => Self::Stop,
            Some(pause) => Self::After(pause),
            None => Self::Backoff,
        }
    }
}

/// Repeat a failed async operation with growing pauses.
///
/// `decide` looks at each error and says whether another attempt makes sense.
/// When it asks for a pause longer than `max_delay_ms`, the error is returned at
/// once: trying earlier would only prolong a ban.
///
/// # Example
/// ```rust,no_run
/// use tradersdk_core::exchange::{Exchange, Ticker};
/// use tradersdk_core::ExchangeResult;
/// use tradersdk_utils::{retry_with_backoff, Retry, RetryConfig};
///
/// async fn ticker(exchange: &dyn Exchange) -> ExchangeResult<Ticker> {
///     let config = RetryConfig::new(3);
///     retry_with_backoff(&config, Retry::for_exchange, || exchange.ticker("BTC/USDT")).await
/// }
/// ```
pub async fn retry_with_backoff<F, Fut, T, E>(
    config: &RetryConfig,
    decide: impl Fn(&E) -> Retry,
    mut operation: F,
) -> Result<T, E>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, E>>,
    E: std::fmt::Display,
{
    let mut attempt = 0;
    loop {
        let error = match operation().await {
            Ok(result) => return Ok(result),
            Err(error) => error,
        };
        let usual = config.delay_for_attempt(attempt);
        let delay = match decide(&error) {
            _ if attempt >= config.max_retries => None,
            Retry::Stop => None,
            Retry::Backoff => Some(usual),
            Retry::After(pause) if pause > Duration::from_millis(config.max_delay_ms) => None,
            Retry::After(pause) => Some(usual.max(pause)),
        };
        attempt += 1;
        let Some(delay) = delay else {
            warn!("Attempt {attempt} failed, giving up: {error}");
            return Err(error);
        };
        warn!("Attempt {attempt} failed: {error}. Next one in {delay:?}");
        sleep(delay).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;
    use tradersdk_core::ErrorKind;

    #[test]
    fn test_delay_calculation() {
        let config = RetryConfig {
            base_delay_ms: 100,
            max_delay_ms: 10000,
            multiplier: 2.0,
            jitter: 0.0,
            ..Default::default()
        };

        // With 0 jitter, delays should be predictable
        let delay0 = config.delay_for_attempt(0);
        let delay1 = config.delay_for_attempt(1);
        let delay2 = config.delay_for_attempt(2);

        assert!(delay0.as_millis() >= 100 && delay0.as_millis() <= 110);
        assert!(delay1.as_millis() >= 200 && delay1.as_millis() <= 220);
        assert!(delay2.as_millis() >= 400 && delay2.as_millis() <= 440);
    }

    #[tokio::test]
    async fn test_retry_success_first_try() {
        let config = RetryConfig::new(3);
        let mut calls = 0;

        let result = retry_with_backoff(
            &config,
            |_| Retry::Backoff,
            || {
                calls += 1;
                async { Ok::<_, &str>(42) }
            },
        )
        .await;

        assert_eq!(result, Ok(42));
        assert_eq!(calls, 1);
    }

    /// How often an operation runs that always fails, and how long it took.
    async fn attempts(decide: impl Fn(&ExchangeError) -> Retry, error: ExchangeError) -> u32 {
        let config = RetryConfig {
            max_retries: 2,
            base_delay_ms: 1,
            max_delay_ms: 20,
            multiplier: 1.0,
            jitter: 0.0,
        };
        let calls = Cell::new(0);
        let result = retry_with_backoff(&config, decide, || {
            calls.set(calls.get() + 1);
            std::future::ready(Err::<(), _>(error.clone()))
        })
        .await;
        assert_eq!(result.unwrap_err().kind(), error.kind());
        calls.get()
    }

    #[tokio::test]
    async fn only_harmless_errors_are_repeated() {
        for (kind, expected) in [
            (ErrorKind::Network, 3),
            (ErrorKind::Unavailable, 3),
            (ErrorKind::OutcomeUnknown, 1),
            (ErrorKind::InsufficientFunds, 1),
            (ErrorKind::Authentication, 1),
        ] {
            let error = ExchangeError::new(kind, "test", "");
            assert_eq!(
                attempts(Retry::for_exchange, error).await,
                expected,
                "{kind:?}"
            );
        }
    }

    #[tokio::test]
    async fn a_long_ban_is_not_waited_out() {
        for (pause, expected) in [(5, 3), (60_000, 1)] {
            let error = ExchangeError::rate_limited("test", Some(Duration::from_millis(pause)));
            assert_eq!(attempts(Retry::for_exchange, error).await, expected);
        }
    }
}
