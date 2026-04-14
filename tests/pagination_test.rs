//! Pagination tests — cursor encode/decode round-trip, invalid cursor
//! handling, page size clamping (default 100, max 1000, min 1).

use time::OffsetDateTime;
use uuid::Uuid;

use iot_sensor_aggregator::api::pagination::{Cursor, PaginationParams};

// ===================================================================
// Cursor encode/decode round-trip
// ===================================================================

#[test]
fn cursor_encode_decode_round_trip() {
    let original = Cursor {
        time: OffsetDateTime::now_utc(),
        id: Uuid::new_v4(),
    };
    let encoded = original.encode();
    let decoded = Cursor::decode(&encoded).expect("Failed to decode valid cursor");

    // Time may lose sub-nanosecond precision through JSON serialization,
    // so compare at millisecond level.
    let diff = (original.time - decoded.time).whole_milliseconds().abs();
    assert!(diff < 2, "Time should round-trip within 1ms, got {diff}ms");
    assert_eq!(decoded.id, original.id);
}

#[test]
fn cursor_encode_decode_preserves_specific_values() {
    let time =
        OffsetDateTime::from_unix_timestamp(1_700_000_000).expect("valid timestamp");
    let id = Uuid::parse_str("550e8400-e29b-41d4-a716-446655440000").unwrap();

    let cursor = Cursor { time, id };
    let encoded = cursor.encode();
    let decoded = Cursor::decode(&encoded).expect("Failed to decode");

    assert_eq!(decoded.id, id);
    let diff = (decoded.time - time).whole_milliseconds().abs();
    assert!(diff < 2, "Specific time should round-trip within 1ms");
}

// ===================================================================
// Invalid cursor handling
// ===================================================================

#[test]
fn cursor_decode_rejects_empty_string() {
    let result = Cursor::decode("");
    assert!(result.is_err(), "Empty string should fail to decode");
}

#[test]
fn cursor_decode_rejects_invalid_base64() {
    let result = Cursor::decode("not-valid-base64!!!");
    assert!(result.is_err(), "Invalid base64 should fail to decode");
}

#[test]
fn cursor_decode_rejects_valid_base64_but_invalid_json() {
    // "hello" in base64
    let result = Cursor::decode("aGVsbG8=");
    assert!(
        result.is_err(),
        "Valid base64 but invalid JSON should fail"
    );
}

#[test]
fn cursor_decode_rejects_json_missing_fields() {
    // {"foo":"bar"} in base64
    use base64::Engine;
    let json = r#"{"foo":"bar"}"#;
    let encoded = base64::engine::general_purpose::STANDARD.encode(json);
    let result = Cursor::decode(&encoded);
    assert!(result.is_err(), "JSON missing cursor fields should fail");
}

// ===================================================================
// Page size clamping
// ===================================================================

#[test]
fn pagination_params_default_page_size_is_100() {
    let params = PaginationParams {
        cursor: None,
        page_size: None,
    };
    assert_eq!(params.effective_page_size(), 100);
}

#[test]
fn pagination_params_respects_explicit_page_size() {
    let params = PaginationParams {
        cursor: None,
        page_size: Some(50),
    };
    assert_eq!(params.effective_page_size(), 50);
}

#[test]
fn pagination_params_clamps_page_size_to_max_1000() {
    let params = PaginationParams {
        cursor: None,
        page_size: Some(5000),
    };
    assert_eq!(params.effective_page_size(), 1000);
}

#[test]
fn pagination_params_clamps_page_size_to_min_1() {
    let params = PaginationParams {
        cursor: None,
        page_size: Some(0),
    };
    assert_eq!(params.effective_page_size(), 1);
}

#[test]
fn pagination_params_clamps_negative_page_size_to_min() {
    // usize can't be negative, but 0 is the edge case
    let params = PaginationParams {
        cursor: None,
        page_size: Some(0),
    };
    assert_eq!(params.effective_page_size(), 1);
}
