use std::collections::{BTreeMap, HashMap};
use std::time::Duration;

use sha2::{Digest, Sha256};
use tracing::debug;
use tradersdk_core::utils::timestamp_us;

/// Cache statistics snapshot.
#[derive(Debug, Clone)]
pub struct CacheStats {
    /// Current number of entries in the cache
    pub size: usize,
    /// Maximum capacity of the cache
    pub max_size: usize,
    /// Number of cache hits (duplicate lookups that found a match)
    pub hits: u64,
    /// Number of cache misses (lookups that did not find a match)
    pub misses: u64,
    /// Hit rate (0.0 to 1.0)
    pub hit_rate: f64,
}

struct Entry {
    seen_us: i64,
    /// Its place in `MessageCache::order`.
    turn: u64,
}

/// LRU message deduplication cache with TTL.
///
/// It keeps SHA-256 hashes, not texts. When it is full, the entry that was seen
/// or asked for longest ago makes room. An entry expires `ttl` after it was added.
pub struct MessageCache {
    max_size: usize,
    ttl_us: i64,
    entries: HashMap<String, Entry>,
    /// Hashes, the least recently used first.
    order: BTreeMap<u64, String>,
    next_turn: u64,
    hits: u64,
    misses: u64,
}

impl MessageCache {
    /// Create a new message cache for at most `max_size` entries.
    pub fn new(max_size: usize, ttl: Duration) -> Self {
        Self {
            max_size,
            ttl_us: i64::try_from(ttl.as_micros()).unwrap_or(i64::MAX),
            entries: HashMap::new(),
            order: BTreeMap::new(),
            next_turn: 0,
            hits: 0,
            misses: 0,
        }
    }

    /// The name of a key in the cache.
    pub(crate) fn hash(key: &str) -> String {
        hex::encode(Sha256::digest(key.as_bytes()))
    }

    /// Check if a key exists in the cache and has not expired.
    ///
    /// It becomes the most recently used one; its age stays. An expired entry is
    /// removed.
    pub fn contains(&mut self, key: &str) -> bool {
        self.contains_hash(&Self::hash(key), timestamp_us())
    }

    pub(crate) fn contains_hash(&mut self, hash: &str, now_us: i64) -> bool {
        let found = match self.entries.get(hash).map(|entry| entry.seen_us) {
            Some(seen_us) if self.is_expired(seen_us, now_us) => {
                self.remove(hash);
                false
            }
            Some(seen_us) => {
                self.put(hash.to_string(), seen_us);
                true
            }
            None => false,
        };
        if found {
            self.hits += 1;
        } else {
            self.misses += 1;
        }
        found
    }

    /// Add a key to the cache, as seen now.
    pub fn add(&mut self, key: &str) {
        self.add_hash(Self::hash(key), timestamp_us());
    }

    pub(crate) fn add_hash(&mut self, hash: String, seen_us: i64) {
        self.put(hash, seen_us);
        while self.entries.len() > self.max_size {
            if let Some((_, oldest)) = self.order.pop_first() {
                debug!("Evicted oldest message from cache: {}...", &oldest[..8]);
                self.entries.remove(&oldest);
            }
        }
    }

    /// Insert or move to the end.
    fn put(&mut self, hash: String, seen_us: i64) {
        self.remove(&hash);
        let turn = self.next_turn;
        self.next_turn += 1;
        self.order.insert(turn, hash.clone());
        self.entries.insert(hash, Entry { seen_us, turn });
    }

    fn remove(&mut self, hash: &str) {
        if let Some(entry) = self.entries.remove(hash) {
            self.order.remove(&entry.turn);
        }
    }

    fn is_expired(&self, seen_us: i64, now_us: i64) -> bool {
        now_us.saturating_sub(seen_us) >= self.ttl_us
    }

    /// Remove expired entries from the cache.
    ///
    /// # Returns
    /// The number of entries removed.
    pub fn cleanup_expired(&mut self) -> usize {
        self.remove_expired(timestamp_us())
    }

    pub(crate) fn remove_expired(&mut self, now_us: i64) -> usize {
        let expired: Vec<String> = self
            .entries
            .iter()
            .filter(|(_, entry)| self.is_expired(entry.seen_us, now_us))
            .map(|(hash, _)| hash.clone())
            .collect();
        for hash in &expired {
            self.remove(hash);
        }
        if !expired.is_empty() {
            debug!("Cleaned up {} expired cache entries", expired.len());
        }
        expired.len()
    }

    /// The hashes with the time they were seen, the least recently used first.
    pub(crate) fn records(&self) -> impl Iterator<Item = (i64, &str)> {
        self.order
            .values()
            .map(|hash| (self.entries[hash].seen_us, hash.as_str()))
    }

    /// Get the current number of entries in the cache.
    pub fn size(&self) -> usize {
        self.entries.len()
    }

    /// Get a snapshot of cache statistics.
    pub fn stats(&self) -> CacheStats {
        let total = self.hits + self.misses;
        CacheStats {
            size: self.entries.len(),
            max_size: self.max_size,
            hits: self.hits,
            misses: self.misses,
            hit_rate: if total > 0 {
                self.hits as f64 / total as f64
            } else {
                0.0
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const HOUR: Duration = Duration::from_secs(3600);

    #[test]
    fn test_add_and_contains() {
        let mut cache = MessageCache::new(100, HOUR);
        assert!(!cache.contains("hello world"));
        cache.add("hello world");
        assert!(cache.contains("hello world"));
        assert!(!cache.contains("goodbye world"));
    }

    #[test]
    fn the_least_recently_used_entry_makes_room() {
        let mut cache = MessageCache::new(3, HOUR);
        cache.add("msg1");
        cache.add("msg2");
        cache.add("msg3");
        // Adding a known message again takes no room, and it is not the oldest now.
        cache.add("msg1");
        assert_eq!(cache.size(), 3);
        assert!(cache.contains("msg2"));

        cache.add("msg4");
        assert_eq!(cache.size(), 3);
        assert!(!cache.contains("msg3"));
        for kept in ["msg1", "msg2", "msg4"] {
            assert!(cache.contains(kept), "{kept}");
        }
    }

    #[test]
    fn entries_expire_by_the_time_they_were_added() {
        let mut cache = MessageCache::new(100, Duration::from_micros(10));
        cache.add_hash("a".into(), 0);
        cache.add_hash("b".into(), 5);
        // A question does not make an entry younger.
        assert!(cache.contains_hash("a", 9));
        assert!(!cache.contains_hash("a", 10));
        assert_eq!(cache.size(), 1);

        cache.add_hash("c".into(), 12);
        assert_eq!(cache.remove_expired(15), 1);
        assert_eq!(cache.records().collect::<Vec<_>>(), [(12, "c")]);
        assert_eq!(cache.order.len(), 1);
    }

    #[test]
    fn test_stats() {
        let mut cache = MessageCache::new(100, HOUR);
        assert_eq!(cache.stats().hit_rate, 0.0);

        cache.contains("test"); // miss
        cache.add("test");
        cache.contains("test"); // hit

        let stats = cache.stats();
        assert_eq!((stats.size, stats.max_size), (1, 100));
        assert_eq!((stats.hits, stats.misses), (1, 1));
        assert!((stats.hit_rate - 0.5).abs() < f64::EPSILON);
    }

    #[test]
    fn test_sha256_hash() {
        assert_eq!(
            MessageCache::hash("test"),
            "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08"
        );
    }
}
