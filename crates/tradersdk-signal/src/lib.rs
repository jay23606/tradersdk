//! # tradersdk-signal
//!
//! Signal deduplication: tells a new message from a repeated or an outdated one.
//!
//! The same announcement often comes several times: through several channels, or
//! again after a reconnect. [`SignalProcessor`] says which message to act on. It
//! does not parse the text: what to buy is for the caller to find out.
//!
//! - **[`DedupKey`]**: what makes two messages the same one, the text, the source
//!   with the text, or the source with the message id.
//! - **[`SignalProcessor::open`]** keeps the processed messages in a file, so a
//!   message redelivered after a restart is still a duplicate.
//! - **[`SignalConfig::max_age`]** refuses messages published too long ago.
//!
//! The crate has no transport (no gRPC, no HTTP server): the caller receives the
//! messages in its own way.
//!
//! ## Quick start
//!
//! ```rust
//! use std::time::Duration;
//! use tradersdk_signal::{SignalConfig, SignalMessage, SignalOutcome, SignalProcessor};
//!
//! # fn main() -> std::io::Result<()> {
//! # let directory = tempfile::tempdir()?;
//! # let file = directory.path().join("signals.seen");
//! # let now_us = tradersdk_core::utils::timestamp_us();
//! let config = SignalConfig {
//!     max_age: Some(Duration::from_secs(60)),
//!     ..SignalConfig::default()
//! };
//! let mut processor = SignalProcessor::open(config, &file)?;
//!
//! let message = SignalMessage {
//!     message_text: "BTC listing on Binance".to_string(),
//!     message_id: "tg_123".to_string(),
//!     published_at_us: now_us - 200_000,
//!     detected_at_us: now_us,
//!     source: "telegram".to_string(),
//!     city: "Frankfurt".to_string(),
//!     ip: "10.0.0.1".to_string(),
//! };
//! assert!(processor.process(&message).is_new());
//! assert_eq!(processor.process(&message).outcome, SignalOutcome::Duplicate);
//! # Ok(())
//! # }
//! ```

pub mod cache;
pub mod processor;
mod seen;
pub mod types;

// Re-export main types for convenience
pub use cache::{CacheStats, MessageCache};
pub use processor::{DedupKey, SignalConfig, SignalProcessor};
pub use types::{SignalMessage, SignalOutcome, SignalResponse, SignalStats};

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_response_as_json() {
        let response = SignalResponse {
            outcome: SignalOutcome::TooOld,
            server_time_us: 1_700_000_000_000_000,
        };
        let json = r#"{"outcome":"too_old","server_time_us":1700000000000000}"#;
        assert_eq!(serde_json::to_string(&response).unwrap(), json);
        assert_eq!(
            serde_json::from_str::<SignalResponse>(json).unwrap(),
            response
        );
    }
}
