use std::io;
use std::path::Path;
use std::time::Duration;

use tracing::{info, warn};
use tradersdk_core::utils::timestamp_us;

use crate::cache::MessageCache;
use crate::seen::SeenFile;
use crate::types::{SignalMessage, SignalOutcome, SignalResponse, SignalStats};

/// What makes two messages the same one.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum DedupKey {
    /// The text, whatever the source: one announcement that came through several
    /// channels counts once. Spaces and line breaks at the ends and repeated ones
    /// do not matter. A text that is published twice on purpose counts once too.
    #[default]
    Text,
    /// The source and the text.
    SourceAndText,
    /// The source and the message id: the same text under a new id is a new
    /// message. A message without an id is compared by its source and text.
    MessageId,
}

impl DedupKey {
    fn of(self, message: &SignalMessage) -> String {
        let text = || {
            let words: Vec<&str> = message.message_text.split_whitespace().collect();
            words.join(" ")
        };
        // The length keeps "ab" + "c" apart from "a" + "bc".
        let source = format!("{}:{}", message.source.len(), message.source);
        match self {
            Self::Text => text(),
            Self::MessageId if !message.message_id.is_empty() => {
                format!("{source} id {}", message.message_id)
            }
            Self::SourceAndText | Self::MessageId => format!("{source} text {}", text()),
        }
    }
}

/// Settings of a [`SignalProcessor`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SignalConfig {
    /// What makes two messages the same one.
    pub key: DedupKey,
    /// How many messages to remember. With more, the oldest are forgotten.
    pub max_entries: usize,
    /// How long to remember a message.
    pub ttl: Duration,
    /// A message published longer ago is [`SignalOutcome::TooOld`]. `None` accepts
    /// messages of any age.
    pub max_age: Option<Duration>,
}

impl Default for SignalConfig {
    /// 10,000 messages for 30 days, compared by text, of any age.
    fn default() -> Self {
        Self {
            key: DedupKey::Text,
            max_entries: 10_000,
            ttl: Duration::from_secs(30 * 24 * 3600),
            max_age: None,
        }
    }
}

/// Tells new signals from repeated and outdated ones.
///
/// It does not read the text of a signal and does not know about gRPC, HTTP or any
/// other transport: the caller receives the messages and acts on the new ones.
pub struct SignalProcessor {
    config: SignalConfig,
    cache: MessageCache,
    seen: Option<SeenFile>,
    total_received: u64,
    deduplicated: u64,
    too_old: u64,
    unsaved: u64,
    started_us: i64,
}

impl SignalProcessor {
    /// A processor that keeps the messages in memory only. After a restart a
    /// repeated message counts as new: use [`SignalProcessor::open`] when a signal
    /// opens a trade.
    pub fn new(config: SignalConfig) -> Self {
        Self {
            cache: MessageCache::new(config.max_entries, config.ttl),
            config,
            seen: None,
            total_received: 0,
            deduplicated: 0,
            too_old: 0,
            unsaved: 0,
            started_us: timestamp_us(),
        }
    }

    /// A processor that also keeps the messages in a file, so that they are known
    /// after a restart. The file holds hashes, not texts, and belongs to one
    /// processor at a time. With another [`DedupKey`] take another file.
    ///
    /// A new message is in the file before [`SignalProcessor::process`] returns.
    /// That is a short blocking write.
    pub fn open(config: SignalConfig, path: impl AsRef<Path>) -> io::Result<Self> {
        let mut processor = Self::new(config);
        processor.seen = Some(SeenFile::open(
            path.as_ref(),
            &mut processor.cache,
            processor.started_us,
        )?);
        Ok(processor)
    }

    /// Process an incoming signal message.
    ///
    /// A message that cannot be written to the file is still reported as new; see
    /// [`SignalStats::unsaved_count`].
    pub fn process(&mut self, msg: &SignalMessage) -> SignalResponse {
        self.process_at(msg, timestamp_us())
    }

    fn process_at(&mut self, msg: &SignalMessage, now_us: i64) -> SignalResponse {
        self.total_received += 1;
        let hash = MessageCache::hash(&self.config.key.of(msg));

        let outcome = if self.cache.contains_hash(&hash, now_us) {
            self.deduplicated += 1;
            SignalOutcome::Duplicate
        } else if self.is_too_old(msg, now_us) {
            self.too_old += 1;
            SignalOutcome::TooOld
        } else {
            self.remember(hash, now_us);
            SignalOutcome::New
        };

        info!(
            message_id = %msg.message_id,
            city = %msg.city,
            ip = %msg.ip,
            source = %msg.source,
            %outcome,
            "Message received"
        );
        SignalResponse {
            outcome,
            server_time_us: now_us,
        }
    }

    fn is_too_old(&self, msg: &SignalMessage, now_us: i64) -> bool {
        self.config.max_age.is_some_and(|max_age| {
            let age_us = i128::from(now_us) - i128::from(msg.published_at_us);
            age_us > max_age.as_micros() as i128
        })
    }

    fn remember(&mut self, hash: String, now_us: i64) {
        self.cache.add_hash(hash.clone(), now_us);
        if let Some(seen) = &mut self.seen {
            if let Err(error) = seen.append(&self.cache, now_us, &hash) {
                self.unsaved += 1;
                warn!(%error, "A processed message was not saved");
            }
        }
    }

    /// Get a snapshot of current statistics.
    pub fn stats(&self) -> SignalStats {
        let cache_stats = self.cache.stats();
        SignalStats {
            total_messages_received: self.total_received,
            deduplicated_count: self.deduplicated,
            too_old_count: self.too_old,
            unsaved_count: self.unsaved,
            cache_size: cache_stats.size,
            cache_max_size: cache_stats.max_size,
            cache_hit_rate: cache_stats.hit_rate,
            uptime_us: timestamp_us() - self.started_us,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use SignalOutcome::{Duplicate, New, TooOld};

    fn message(text: &str) -> SignalMessage {
        SignalMessage {
            message_text: text.to_string(),
            message_id: "1".to_string(),
            published_at_us: timestamp_us(),
            detected_at_us: timestamp_us(),
            source: "test".to_string(),
            city: "localhost".to_string(),
            ip: "127.0.0.1".to_string(),
        }
    }

    fn with_key(key: DedupKey) -> SignalProcessor {
        SignalProcessor::new(SignalConfig {
            key,
            ..Default::default()
        })
    }

    #[test]
    fn a_repeated_message_is_a_duplicate() {
        let mut processor = with_key(DedupKey::Text);
        let response = processor.process(&message("BTC listing"));
        assert!(response.is_new());
        assert!(response.server_time_us > 0);
        assert_eq!(processor.process(&message("ETH listing")).outcome, New);
        let again = processor.process(&message("BTC listing"));
        assert!(!again.is_new());
        assert_eq!(again.outcome, Duplicate);

        let stats = processor.stats();
        assert_eq!(stats.total_messages_received, 3);
        assert_eq!(stats.deduplicated_count, 1);
        assert_eq!((stats.cache_size, stats.cache_max_size), (2, 10_000));
        assert_eq!((stats.too_old_count, stats.unsaved_count), (0, 0));
    }

    #[test]
    fn the_key_decides_what_is_the_same_message() {
        let first = message("BTC listing");
        let spaces = message(" BTC  listing\n");
        let other_source = SignalMessage {
            source: "other".into(),
            ..first.clone()
        };
        let other_id = SignalMessage {
            message_id: "2".into(),
            ..first.clone()
        };
        let edited = message("BTC listing, updated");
        for (key, expected) in [
            (DedupKey::Text, [Duplicate, Duplicate, Duplicate, New]),
            (DedupKey::SourceAndText, [Duplicate, New, Duplicate, New]),
            (DedupKey::MessageId, [Duplicate, New, New, Duplicate]),
        ] {
            let mut processor = with_key(key);
            assert_eq!(processor.process(&first).outcome, New);
            let outcomes = [&spaces, &other_source, &other_id, &edited]
                .map(|message| processor.process(message).outcome);
            assert_eq!(outcomes, expected, "{key:?}");
        }
    }

    #[test]
    fn messages_without_an_id_are_compared_by_text() {
        let mut processor = with_key(DedupKey::MessageId);
        let [first, second] = ["BTC listing", "ETH listing"].map(|text| SignalMessage {
            message_id: String::new(),
            ..message(text)
        });
        assert_eq!(processor.process(&first).outcome, New);
        assert_eq!(processor.process(&second).outcome, New);
        assert_eq!(processor.process(&first).outcome, Duplicate);
    }

    #[test]
    fn an_old_message_is_not_new() {
        let mut processor = SignalProcessor::new(SignalConfig {
            max_age: Some(Duration::from_micros(100)),
            ..Default::default()
        });
        let published = |text: &str, published_at_us| SignalMessage {
            published_at_us,
            ..message(text)
        };
        assert_eq!(
            processor.process_at(&published("a", 900), 1000).outcome,
            New
        );
        assert_eq!(
            processor.process_at(&published("b", 899), 1000).outcome,
            TooOld
        );
        assert_eq!(
            processor.process_at(&published("b", 0), 1000).outcome,
            TooOld
        );
        // A known message stays a duplicate when it grows old.
        assert_eq!(
            processor.process_at(&published("a", 900), 5000).outcome,
            Duplicate
        );
        assert_eq!(processor.stats().too_old_count, 2);

        // Without a limit any age will do.
        assert!(with_key(DedupKey::Text)
            .process(&published("a", 0))
            .is_new());
    }

    #[test]
    fn messages_are_known_after_a_restart() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("new").join("seen");
        let open = || SignalProcessor::open(SignalConfig::default(), &path).unwrap();

        let mut processor = open();
        assert!(processor.process(&message("one")).is_new());
        assert!(processor.process(&message("two")).is_new());
        drop(processor);
        // The process died in the middle of a line.
        let mut bytes = fs::read(&path).unwrap();
        bytes.extend_from_slice(b"17000000 9f86d0");
        fs::write(&path, bytes).unwrap();

        let mut processor = open();
        assert_eq!(processor.stats().cache_size, 2);
        assert_eq!(processor.process(&message("one")).outcome, Duplicate);
        assert!(processor.process(&message("three")).is_new());
        drop(processor);

        let mut processor = open();
        for text in ["one", "two", "three"] {
            assert_eq!(processor.process(&message(text)).outcome, Duplicate);
        }
        assert!(!fs::read_to_string(&path).unwrap().contains("three"));
    }

    #[test]
    fn expired_messages_leave_the_file() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("seen");
        let config = SignalConfig {
            ttl: Duration::from_secs(1),
            ..Default::default()
        };
        let mut processor = SignalProcessor::open(config.clone(), &path).unwrap();
        let now_us = timestamp_us();
        processor.process_at(&message("old"), now_us - 2_000_000);
        processor.process_at(&message("later"), now_us + 60_000_000);
        drop(processor);

        let processor = SignalProcessor::open(config, &path).unwrap();
        assert_eq!(processor.stats().cache_size, 1);
        assert_eq!(fs::read_to_string(&path).unwrap().lines().count(), 2);
    }

    #[test]
    fn the_file_does_not_grow_for_ever() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("seen");
        let config = SignalConfig {
            max_entries: 3,
            ..Default::default()
        };
        let mut processor = SignalProcessor::open(config.clone(), &path).unwrap();
        for n in 0..2500 {
            assert!(processor.process(&message(&n.to_string())).is_new());
        }
        assert!(fs::read_to_string(&path).unwrap().lines().count() < 1100);
        drop(processor);

        let mut processor = SignalProcessor::open(config, &path).unwrap();
        for (text, outcome) in [("2499", Duplicate), ("2497", Duplicate), ("2496", New)] {
            assert_eq!(processor.process(&message(text)).outcome, outcome, "{text}");
        }
    }

    #[test]
    fn a_foreign_file_is_not_touched() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("notes.txt");
        fs::write(&path, "my notes\n").unwrap();
        let error = SignalProcessor::open(SignalConfig::default(), &path)
            .err()
            .unwrap();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
        assert_eq!(fs::read_to_string(&path).unwrap(), "my notes\n");
    }
}
