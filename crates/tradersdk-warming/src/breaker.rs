//! Leaves an exchange alone after several failures in a row.

use std::time::Duration;
use tokio::time::Instant;

/// When a circuit breaker opens and when it lets a request through again.
#[derive(Debug, Clone)]
pub struct CircuitBreakerConfig {
    /// Failures in a row that open the breaker.
    pub failure_threshold: u32,
    /// How long every request is blocked after the breaker has opened.
    pub open_for: Duration,
    /// After that one request is let through at this interval, until one of
    /// them succeeds.
    pub probe_every: Duration,
}

impl Default for CircuitBreakerConfig {
    fn default() -> Self {
        Self {
            failure_threshold: 5,
            open_for: Duration::from_secs(30),
            probe_every: Duration::from_secs(5),
        }
    }
}

/// The breaker of one connection.
#[derive(Debug, Default)]
pub(crate) struct Breaker {
    failures: u32,
    /// Set while the breaker is open: when the next request may go.
    next_probe: Option<Instant>,
}

impl Breaker {
    /// Whether a request may go now. While the breaker is open, a yes also
    /// moves the next probe, so only one request goes at a time.
    pub fn allow(&mut self, config: &CircuitBreakerConfig, now: Instant) -> bool {
        match self.next_probe {
            None => true,
            Some(at) if now >= at => {
                self.next_probe = Some(now + config.probe_every);
                true
            }
            Some(_) => false,
        }
    }

    /// Returns whether this success closed the breaker.
    pub fn succeeded(&mut self) -> bool {
        self.failures = 0;
        self.next_probe.take().is_some()
    }

    /// Returns whether this failure opened the breaker.
    pub fn failed(&mut self, config: &CircuitBreakerConfig, now: Instant) -> bool {
        self.failures = self.failures.saturating_add(1);
        match self.next_probe {
            // A request sent before the breaker opened may fail after it. It
            // must not bring the next probe closer.
            Some(at) => {
                self.next_probe = Some(at.max(now + config.probe_every));
                false
            }
            None if self.failures >= config.failure_threshold => {
                self.next_probe = Some(now + config.open_for);
                true
            }
            None => false,
        }
    }

    pub fn failures(&self) -> u32 {
        self.failures
    }

    pub fn is_open(&self) -> bool {
        self.next_probe.is_some()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SECOND: Duration = Duration::from_secs(1);

    fn opened(config: &CircuitBreakerConfig, now: Instant) -> Breaker {
        let mut breaker = Breaker::default();
        for failure in 1..=config.failure_threshold {
            assert!(breaker.allow(config, now));
            let opened = breaker.failed(config, now);
            assert_eq!(opened, failure == config.failure_threshold);
        }
        assert!(breaker.is_open());
        breaker
    }

    #[test]
    fn nothing_goes_until_the_open_time_is_over() {
        let config = CircuitBreakerConfig::default();
        let start = Instant::now();
        let mut breaker = opened(&config, start);
        for second in [0, 5, 10, 29] {
            assert!(!breaker.allow(&config, start + SECOND * second), "{second}");
        }
        assert!(breaker.allow(&config, start + SECOND * 30));
    }

    #[test]
    fn a_failed_probe_blocks_again() {
        let config = CircuitBreakerConfig::default();
        let start = Instant::now();
        let mut breaker = opened(&config, start);
        let probe = start + SECOND * 31;
        assert!(breaker.allow(&config, probe));
        assert!(!breaker.allow(&config, probe), "one probe at a time");
        breaker.failed(&config, probe + SECOND);
        assert!(!breaker.allow(&config, probe + SECOND));
        assert!(!breaker.allow(&config, probe + SECOND * 5));
        assert!(breaker.allow(&config, probe + SECOND * 6));
    }

    #[test]
    fn a_late_failure_does_not_shorten_the_open_time() {
        let config = CircuitBreakerConfig::default();
        let start = Instant::now();
        let mut breaker = opened(&config, start);
        breaker.failed(&config, start + SECOND);
        assert!(!breaker.allow(&config, start + SECOND * 10));
        assert!(breaker.allow(&config, start + SECOND * 30));
    }

    #[test]
    fn a_success_closes_the_breaker() {
        let config = CircuitBreakerConfig::default();
        let start = Instant::now();
        let mut breaker = opened(&config, start);
        assert!(breaker.succeeded());
        assert!(!breaker.is_open());
        assert!(!breaker.succeeded(), "it was closed already");
        for _ in 1..config.failure_threshold {
            assert!(!breaker.failed(&config, start), "the count starts again");
        }
        assert!(breaker.allow(&config, start));
    }
}
