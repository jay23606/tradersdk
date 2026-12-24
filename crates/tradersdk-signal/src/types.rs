use std::fmt;

use serde::{Deserialize, Serialize};

/// Incoming signal message from external parser.
///
/// Independent of the transport: it works with gRPC, HTTP, WebSocket and so on.
/// Times are in microseconds since the Unix epoch.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SignalMessage {
    /// Raw message text content
    pub message_text: String,
    /// Identifier of the message, unique within its source (e.g. "tg_1234567890")
    pub message_id: String,
    /// When the message was originally published
    pub published_at_us: i64,
    /// When the message was detected by the parser
    pub detected_at_us: i64,
    /// Where the message comes from: a channel, a feed, "telegram" etc.
    pub source: String,
    /// City of the parser node
    pub city: String,
    /// IP address of the parser node
    pub ip: String,
}

/// What a message turned out to be. Act only on [`SignalOutcome::New`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SignalOutcome {
    /// The message was not seen before.
    New,
    /// The message was already processed.
    Duplicate,
    /// The message was published too long ago ([`SignalConfig::max_age`]).
    ///
    /// [`SignalConfig::max_age`]: crate::SignalConfig::max_age
    TooOld,
}

impl fmt::Display for SignalOutcome {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::New => "new",
            Self::Duplicate => "duplicate",
            Self::TooOld => "too old",
        })
    }
}

/// Response after processing a signal.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SignalResponse {
    pub outcome: SignalOutcome,
    /// When the message was processed, in microseconds since the Unix epoch
    pub server_time_us: i64,
}

impl SignalResponse {
    /// Whether the message is to be acted on.
    pub fn is_new(&self) -> bool {
        self.outcome == SignalOutcome::New
    }
}

/// Counters of a [`SignalProcessor`](crate::SignalProcessor).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct SignalStats {
    /// Total number of messages received, whatever their outcome
    pub total_messages_received: u64,
    /// Number of messages that were identified as duplicates
    pub deduplicated_count: u64,
    /// Number of messages that were too old
    pub too_old_count: u64,
    /// Number of new messages that could not be written to the file: after a
    /// restart their duplicates would count as new
    pub unsaved_count: u64,
    /// Current number of entries in the deduplication cache
    pub cache_size: usize,
    /// Maximum capacity of the deduplication cache
    pub cache_max_size: usize,
    /// Cache hit rate (0.0 to 1.0)
    pub cache_hit_rate: f64,
    /// Time since the processor was started, in microseconds
    pub uptime_us: i64,
}
