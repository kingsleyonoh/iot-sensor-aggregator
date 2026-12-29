//! In-memory token bucket rate limiter keyed by SHA-256 digest of the caller key.
//!
//! Uses DashMap for concurrent access with bounded capacity and idle
//! eviction so rotating keys cannot exhaust memory or retain raw secrets.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use dashmap::DashMap;
use sha2::{Digest, Sha256};

/// Maximum number of distinct rate-limit buckets held in memory.
const MAX_BUCKETS: usize = 10_000;
/// Buckets idle longer than this are fully refilled and safe to evict.
const IDLE_EVICTION_AGE: Duration = Duration::from_secs(120);
/// Minimum interval between full-map idle-bucket scans when at capacity.
const PRUNE_COOLDOWN_MS: u64 = 10_000;

/// A single token bucket entry.
#[derive(Debug, Clone)]
struct Bucket {
    /// Remaining tokens.
    tokens: f64,
    /// When the bucket was last refilled.
    last_refill: Instant,
}

/// Hash a rate-limit key so raw secrets (such as API keys) are never stored in memory.
fn hash_key(key: &str) -> [u8; 32] {
    let digest = Sha256::digest(key.as_bytes());
    let mut out = [0u8; 32];
    out.copy_from_slice(&digest);
    out
}

/// In-memory rate limiter using token buckets per hashed key.
///
/// Thread-safe via DashMap. Each key is independently rate-limited.
/// Tokens refill at `max_tokens` per 60 seconds (1 token per
/// `60/max` seconds).
pub struct RateLimiter {
    buckets: DashMap<[u8; 32], Bucket>,
    max_buckets: usize,
    created_at: Instant,
    last_prune_ms: AtomicU64,
}

impl RateLimiter {
    /// Create a new rate limiter with default capacity.
    pub fn new() -> Self {
        Self::with_capacity(MAX_BUCKETS)
    }

    /// Create a new rate limiter with an explicit bucket cap.
    pub fn with_capacity(max_buckets: usize) -> Self {
        Self {
            buckets: DashMap::new(),
            max_buckets: max_buckets.max(1),
            created_at: Instant::now(),
            last_prune_ms: AtomicU64::new(u64::MAX),
        }
    }

    /// Return the current number of tracked buckets.
    pub fn len(&self) -> usize {
        self.buckets.len()
    }

    /// Return whether no buckets are currently tracked.
    pub fn is_empty(&self) -> bool {
        self.buckets.is_empty()
    }

    /// Evict idle buckets (older than `IDLE_EVICTION_AGE`), throttled by
    /// `PRUNE_COOLDOWN_MS` so an active-key flood cannot trigger a full-map
    /// `retain()` on every unknown-key request.
    fn evict_idle(&self, now: Instant) {
        let now_ms = now
            .saturating_duration_since(self.created_at)
            .as_millis()
            .min(u64::MAX as u128 - 1) as u64;
        let last = self.last_prune_ms.load(Ordering::Relaxed);
        if last != u64::MAX && now_ms.saturating_sub(last) < PRUNE_COOLDOWN_MS {
            return;
        }
        if self
            .last_prune_ms
            .compare_exchange(last, now_ms, Ordering::Relaxed, Ordering::Relaxed)
            .is_ok()
        {
            self.buckets.retain(|_, bucket| {
                now.saturating_duration_since(bucket.last_refill) < IDLE_EVICTION_AGE
            });
        }
    }

    /// Check if the request is allowed under the given limit.
    ///
    /// `max_per_minute` is the maximum requests allowed per 60 seconds.
    /// Returns `true` if allowed, `false` if rate limited.
    ///
    /// The bucket refills continuously at `max_per_minute / 60.0` tokens
    /// per second.
    pub fn check(&self, key: &str, max_per_minute: u32) -> bool {
        if max_per_minute == 0 {
            return false;
        }

        let now = Instant::now();
        let hashed_key = hash_key(key);
        let max = max_per_minute as f64;
        let refill_rate = max / 60.0; // tokens per second

        // If this is a new key and the map is at capacity, evict idle buckets first.
        // If still full, fail closed to keep memory strictly bounded.
        if !self.buckets.contains_key(&hashed_key) && self.buckets.len() >= self.max_buckets {
            self.evict_idle(now);
            if self.buckets.len() >= self.max_buckets {
                return false;
            }
        }

        let mut entry = self.buckets.entry(hashed_key).or_insert(Bucket {
            tokens: max,
            last_refill: now,
        });

        let bucket = entry.value_mut();

        // Refill tokens based on elapsed time
        let elapsed = now
            .saturating_duration_since(bucket.last_refill)
            .as_secs_f64();
        bucket.tokens = (bucket.tokens + elapsed * refill_rate).min(max);
        bucket.last_refill = now;

        // Try to consume one token
        if bucket.tokens >= 1.0 {
            bucket.tokens -= 1.0;
            true
        } else {
            false
        }
    }
}

impl Default for RateLimiter {
    fn default() -> Self {
        Self::new()
    }
}
