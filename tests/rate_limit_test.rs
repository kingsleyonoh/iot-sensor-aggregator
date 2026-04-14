//! Rate limiting tests — token bucket per API key. Verifies that requests
//! within the limit pass and requests exceeding the limit return 429.

use iot_sensor_aggregator::api::rate_limit::RateLimiter;

// ===================================================================
// Requests within limit pass
// ===================================================================

#[test]
fn rate_limiter_allows_requests_within_limit() {
    let limiter = RateLimiter::new();
    let key = "test-api-key-within-limit";

    // With a default limit (e.g. 100/min), first few requests should pass
    for _ in 0..5 {
        assert!(
            limiter.check(key, 100),
            "Request within limit should be allowed"
        );
    }
}

// ===================================================================
// Requests exceeding limit return false (would be 429)
// ===================================================================

#[test]
fn rate_limiter_blocks_requests_exceeding_limit() {
    let limiter = RateLimiter::new();
    let key = "test-api-key-exceeding";

    // Exhaust all tokens (limit = 5 for this test)
    for _ in 0..5 {
        assert!(limiter.check(key, 5), "First 5 requests should pass");
    }

    // 6th request should be blocked
    assert!(
        !limiter.check(key, 5),
        "Request exceeding limit should be blocked"
    );
}

// ===================================================================
// Different keys have independent buckets
// ===================================================================

#[test]
fn rate_limiter_independent_buckets_per_key() {
    let limiter = RateLimiter::new();

    // Exhaust key A
    for _ in 0..3 {
        limiter.check("key-a", 3);
    }
    assert!(
        !limiter.check("key-a", 3),
        "Key A should be exhausted"
    );

    // Key B should still have tokens
    assert!(
        limiter.check("key-b", 3),
        "Key B should still have tokens"
    );
}

// ===================================================================
// Zero limit blocks immediately
// ===================================================================

#[test]
fn rate_limiter_zero_limit_blocks_immediately() {
    let limiter = RateLimiter::new();
    assert!(
        !limiter.check("any-key", 0),
        "Zero limit should block immediately"
    );
}
