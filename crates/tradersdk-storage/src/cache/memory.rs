//! Generic in-memory cache with TTL support.

use std::collections::{BTreeMap, HashMap};
use std::hash::Hash;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::RwLock;

/// Cache entry with value and optional expiration.
#[derive(Clone)]
struct CacheEntry<V> {
    value: V,
    expires_at: Option<Instant>,
    /// Its place in `Entries::order`.
    turn: u64,
}

impl<V> CacheEntry<V> {
    fn new(value: V, ttl: Option<Duration>, turn: u64) -> Self {
        Self {
            value,
            expires_at: ttl.map(|d| Instant::now() + d),
            turn,
        }
    }

    fn is_expired(&self) -> bool {
        self.expires_at.map(|t| Instant::now() > t).unwrap_or(false)
    }
}

/// The entries, and the order in which they were written.
struct Entries<K, V> {
    map: HashMap<K, CacheEntry<V>>,
    order: BTreeMap<u64, K>,
    next_turn: u64,
}

impl<K: Eq + Hash + Clone, V> Entries<K, V> {
    fn new(capacity: usize) -> Self {
        Self {
            map: HashMap::with_capacity(capacity),
            order: BTreeMap::new(),
            next_turn: 0,
        }
    }

    fn insert(&mut self, key: K, value: V, ttl: Option<Duration>) {
        let turn = self.next_turn;
        self.next_turn += 1;
        self.order.insert(turn, key.clone());
        if let Some(old) = self.map.insert(key, CacheEntry::new(value, ttl, turn)) {
            self.order.remove(&old.turn);
        }
    }

    fn remove(&mut self, key: &K) -> Option<V> {
        let entry = self.map.remove(key)?;
        self.order.remove(&entry.turn);
        Some(entry.value)
    }

    fn remove_oldest(&mut self) {
        if let Some((_, key)) = self.order.pop_first() {
            self.map.remove(&key);
        }
    }

    fn remove_expired(&mut self) {
        let order = &mut self.order;
        self.map.retain(|_, entry| {
            let keep = !entry.is_expired();
            if !keep {
                order.remove(&entry.turn);
            }
            keep
        });
    }
}

/// Generic in-memory cache with TTL support.
///
/// Thread-safe cache implementation using RwLock.
/// Supports optional TTL for entries. A cache with a maximum size drops the
/// entry that was written longest ago.
///
/// # Example
/// ```rust,no_run
/// use tradersdk_storage::MemoryCache;
/// use std::time::Duration;
///
/// #[tokio::main]
/// async fn main() {
///     let cache: MemoryCache<String, f64> = MemoryCache::new();
///
///     // Set with TTL
///     cache.set("BTC".to_string(), 50000.0, Some(Duration::from_secs(60))).await;
///
///     // Get value
///     if let Some(price) = cache.get(&"BTC".to_string()).await {
///         println!("BTC price: {}", price);
///     }
/// }
/// ```
pub struct MemoryCache<K, V> {
    data: Arc<RwLock<Entries<K, V>>>,
    max_size: Option<usize>,
    default_ttl: Option<Duration>,
}

impl<K, V> MemoryCache<K, V>
where
    K: Eq + Hash + Clone + Send + Sync,
    V: Clone + Send + Sync,
{
    /// Create a new cache with no size limit.
    pub fn new() -> Self {
        Self {
            data: Arc::new(RwLock::new(Entries::new(0))),
            max_size: None,
            default_ttl: None,
        }
    }

    /// Create a new cache with a maximum size.
    pub fn with_max_size(max_size: usize) -> Self {
        Self {
            data: Arc::new(RwLock::new(Entries::new(max_size))),
            max_size: Some(max_size),
            default_ttl: None,
        }
    }

    /// Create a new cache with a default TTL.
    pub fn with_default_ttl(default_ttl: Duration) -> Self {
        Self {
            data: Arc::new(RwLock::new(Entries::new(0))),
            max_size: None,
            default_ttl: Some(default_ttl),
        }
    }

    /// Set a value in the cache with optional TTL.
    pub async fn set(&self, key: K, value: V, ttl: Option<Duration>) {
        let ttl = ttl.or(self.default_ttl);
        let mut data = self.data.write().await;

        // Check size limit
        if let Some(max) = self.max_size {
            if data.map.len() >= max && !data.map.contains_key(&key) {
                // Remove expired entries first
                data.remove_expired();

                if data.map.len() >= max {
                    data.remove_oldest();
                }
            }
        }

        data.insert(key, value, ttl);
    }

    /// Get a value from the cache.
    ///
    /// Returns None if the key doesn't exist or the entry has expired.
    pub async fn get(&self, key: &K) -> Option<V> {
        let data = self.data.read().await;

        data.map.get(key).and_then(|entry| {
            if entry.is_expired() {
                None
            } else {
                Some(entry.value.clone())
            }
        })
    }

    /// Check if a key exists in the cache and is not expired.
    pub async fn contains(&self, key: &K) -> bool {
        let data = self.data.read().await;

        data.map
            .get(key)
            .map(|entry| !entry.is_expired())
            .unwrap_or(false)
    }

    /// Remove a value from the cache.
    pub async fn remove(&self, key: &K) -> Option<V> {
        let mut data = self.data.write().await;
        data.remove(key)
    }

    /// Clear all entries from the cache.
    pub async fn clear(&self) {
        let mut data = self.data.write().await;
        data.map.clear();
        data.order.clear();
    }

    /// Get the number of entries in the cache (including expired).
    pub async fn len(&self) -> usize {
        let data = self.data.read().await;
        data.map.len()
    }

    /// Check if the cache is empty.
    pub async fn is_empty(&self) -> bool {
        let data = self.data.read().await;
        data.map.is_empty()
    }

    /// Remove expired entries.
    pub async fn cleanup_expired(&self) {
        let mut data = self.data.write().await;
        data.remove_expired();
    }

    /// Get all keys (including expired).
    pub async fn keys(&self) -> Vec<K> {
        let data = self.data.read().await;
        data.map.keys().cloned().collect()
    }
}

impl<K, V> Default for MemoryCache<K, V>
where
    K: Eq + Hash + Clone + Send + Sync,
    V: Clone + Send + Sync,
{
    fn default() -> Self {
        Self::new()
    }
}

impl<K, V> Clone for MemoryCache<K, V> {
    fn clone(&self) -> Self {
        Self {
            data: Arc::clone(&self.data),
            max_size: self.max_size,
            default_ttl: self.default_ttl,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::time::sleep;

    #[tokio::test]
    async fn test_basic_operations() {
        let cache: MemoryCache<String, i32> = MemoryCache::new();

        cache.set("key1".to_string(), 42, None).await;
        assert_eq!(cache.get(&"key1".to_string()).await, Some(42));
        assert!(cache.contains(&"key1".to_string()).await);

        cache.remove(&"key1".to_string()).await;
        assert_eq!(cache.get(&"key1".to_string()).await, None);
    }

    #[tokio::test]
    async fn test_ttl_expiration() {
        let cache: MemoryCache<String, i32> = MemoryCache::new();

        cache
            .set("key1".to_string(), 42, Some(Duration::from_millis(50)))
            .await;

        assert_eq!(cache.get(&"key1".to_string()).await, Some(42));

        sleep(Duration::from_millis(100)).await;

        assert_eq!(cache.get(&"key1".to_string()).await, None);
    }

    #[tokio::test]
    async fn test_max_size() {
        let cache: MemoryCache<String, i32> = MemoryCache::with_max_size(2);

        cache.set("key1".to_string(), 1, None).await;
        cache.set("key2".to_string(), 2, None).await;
        cache.set("key3".to_string(), 3, None).await;

        assert_eq!(cache.len().await, 2);
    }

    #[tokio::test]
    async fn a_full_cache_drops_the_oldest_entry() {
        let cache: MemoryCache<u32, u32> = MemoryCache::with_max_size(50);
        for key in 0..80 {
            cache.set(key, key, None).await;
            assert!(cache.len().await <= 50);
        }
        let mut keys = cache.keys().await;
        keys.sort_unstable();
        assert_eq!(keys, (30..80).collect::<Vec<_>>());

        // Writing a key again makes it the newest one; a removed key leaves no trace.
        cache.set(30, 0, None).await;
        cache.remove(&31).await;
        cache.set(80, 80, None).await;
        cache.set(81, 81, None).await;
        assert!(cache.contains(&30).await);
        assert!(!cache.contains(&32).await);
        assert!(cache.contains(&33).await);
        assert_eq!(cache.len().await, 50);
    }

    #[tokio::test]
    async fn expired_entries_go_first() {
        let cache: MemoryCache<u32, u32> = MemoryCache::with_max_size(2);
        cache.set(1, 1, None).await;
        cache.set(2, 2, Some(Duration::ZERO)).await;
        sleep(Duration::from_millis(5)).await;
        cache.set(3, 3, None).await;
        assert!(cache.contains(&1).await);
        assert!(cache.contains(&3).await);
    }
}
