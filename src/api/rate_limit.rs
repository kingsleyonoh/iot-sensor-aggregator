//! In-memory token bucket rate limiter keyed by API key.
//!
//! Uses DashMap for concurrent access. Each key gets an independent
//! bucket with a configurable max tokens and refill rate.

use std::time::Instant;

use dashmap::DashMap;

/// A single token bucket entry.
#[derive(Debug, Clone)]
struct Bucket {
    /// Remaining tokens.
    tokens: f64,
    /// When the bucket was last refilled.
    last_refill: Instant,
}

/// In-memory rate limiter using token buckets per API key.
///
/// Thread-safe via DashMap. Each key is independently rate-limited.
/// Tokens refill at `max_tokens` per 60 seconds (1 token per
/// `60/max` seconds).
pub struct RateLimiter {
    buckets: DashMap<String, Bucket>,
}

impl RateLimiter {
    /// Create a new rate limiter.
    pub fn new() -> Self {
        Self {
            buckets: DashMap::new(),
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
        let max = max_per_minute as f64;
        let refill_rate = max / 60.0; // tokens per second

        let mut entry = self.buckets.entry(key.to_string()).or_insert(Bucket {
            tokens: max,
            last_refill: now,
        });

        let bucket = entry.value_mut();

        // Refill tokens based on elapsed time
        let elapsed = now.duration_since(bucket.last_refill).as_secs_f64();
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
