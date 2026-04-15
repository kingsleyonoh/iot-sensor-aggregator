/// Tests for `AppError` — verifies each variant produces the correct
/// HTTP status code and consistent JSON error format (PRD Section 8b).
///
/// Expected JSON structure:
/// ```json
/// {
///   "error": {
///     "code": "ERROR_CODE",
///     "message": "Human-readable description",
///     "details": []
///   }
/// }
/// ```
use axum::http::StatusCode;
use axum::response::IntoResponse;
use http_body_util::BodyExt;

use iot_sensor_aggregator::shared::errors::AppError;

/// Extract the status code and parsed JSON body from an AppError response.
async fn error_response(err: AppError) -> (StatusCode, serde_json::Value) {
    let response = err.into_response();
    let status = response.status();
    let body_bytes = response
        .into_body()
        .collect()
        .await
        .expect("Failed to read response body")
        .to_bytes();
    let json: serde_json::Value =
        serde_json::from_slice(&body_bytes).expect("Response body is not valid JSON");

    (status, json)
}

/// Helper to assert the common JSON structure is correct.
fn assert_error_structure(json: &serde_json::Value, expected_code: &str) {
    let error_obj = json.get("error").expect("Missing 'error' key in response");
    let code = error_obj
        .get("code")
        .expect("Missing 'code' in error object")
        .as_str()
        .expect("'code' is not a string");
    assert_eq!(code, expected_code);

    assert!(
        error_obj.get("message").is_some(),
        "Missing 'message' in error object"
    );
    assert!(
        error_obj.get("message").expect("checked above").is_string(),
        "'message' must be a string"
    );

    let details = error_obj
        .get("details")
        .expect("Missing 'details' in error object")
        .as_array()
        .expect("'details' must be an array");

    // For non-validation errors, details should be empty
    if expected_code != "VALIDATION_ERROR" {
        assert!(
            details.is_empty(),
            "Non-validation errors should have empty details"
        );
    }
}

// ── Status code + error code tests for every variant ──

#[tokio::test]
async fn validation_error_returns_400_with_details() {
    let err = AppError::ValidationError {
        message: "Validation failed".to_string(),
        details: vec![
            "name: required field is empty".to_string(),
            "threshold: must be > 0".to_string(),
        ],
    };

    let (status, json) = error_response(err).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_error_structure(&json, "VALIDATION_ERROR");

    let details = json["error"]["details"]
        .as_array()
        .expect("details is array");
    assert_eq!(details.len(), 2);
    assert_eq!(
        details[0].as_str().unwrap(),
        "name: required field is empty"
    );
    assert_eq!(details[1].as_str().unwrap(), "threshold: must be > 0");
}

#[tokio::test]
async fn device_not_found_returns_404() {
    let err = AppError::DeviceNotFound("abc-123".to_string());
    let (status, json) = error_response(err).await;

    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_error_structure(&json, "DEVICE_NOT_FOUND");
    assert!(
        json["error"]["message"]
            .as_str()
            .unwrap()
            .contains("abc-123"),
        "Message should include the device ID"
    );
}

#[tokio::test]
async fn alert_not_found_returns_404() {
    let err = AppError::AlertNotFound("alert-xyz".to_string());
    let (status, json) = error_response(err).await;

    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_error_structure(&json, "ALERT_NOT_FOUND");
    assert!(
        json["error"]["message"]
            .as_str()
            .unwrap()
            .contains("alert-xyz")
    );
}

#[tokio::test]
async fn rule_not_found_returns_404() {
    let err = AppError::RuleNotFound("rule-456".to_string());
    let (status, json) = error_response(err).await;

    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_error_structure(&json, "RULE_NOT_FOUND");
    assert!(
        json["error"]["message"]
            .as_str()
            .unwrap()
            .contains("rule-456")
    );
}

#[tokio::test]
async fn alert_already_resolved_returns_409() {
    let err = AppError::AlertAlreadyResolved("resolved-id".to_string());
    let (status, json) = error_response(err).await;

    assert_eq!(status, StatusCode::CONFLICT);
    assert_error_structure(&json, "ALERT_ALREADY_RESOLVED");
    assert!(
        json["error"]["message"]
            .as_str()
            .unwrap()
            .contains("resolved-id")
    );
}

#[tokio::test]
async fn tenant_not_found_returns_404() {
    let err = AppError::TenantNotFound;
    let (status, json) = error_response(err).await;

    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_error_structure(&json, "TENANT_NOT_FOUND");
}

#[tokio::test]
async fn registration_disabled_returns_403() {
    let err = AppError::RegistrationDisabled;
    let (status, json) = error_response(err).await;

    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_error_structure(&json, "REGISTRATION_DISABLED");
}

#[tokio::test]
async fn unauthorized_returns_401() {
    let err = AppError::Unauthorized;
    let (status, json) = error_response(err).await;

    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_error_structure(&json, "UNAUTHORIZED");
}

#[tokio::test]
async fn rate_limited_returns_429() {
    let err = AppError::RateLimited;
    let (status, json) = error_response(err).await;

    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS);
    assert_error_structure(&json, "RATE_LIMITED");
}

#[tokio::test]
async fn internal_error_returns_500() {
    let err = AppError::InternalError("something broke".to_string());
    let (status, json) = error_response(err).await;

    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    assert_error_structure(&json, "INTERNAL_ERROR");
    assert!(
        json["error"]["message"]
            .as_str()
            .unwrap()
            .contains("something broke")
    );
}

// ── Display trait test ──

#[test]
fn display_includes_code_and_message() {
    let err = AppError::DeviceNotFound("test-id".to_string());
    let display = format!("{err}");
    assert!(display.contains("DEVICE_NOT_FOUND"));
    assert!(display.contains("test-id"));
}

// ── Validation error with empty details ──

#[tokio::test]
async fn validation_error_with_empty_details() {
    let err = AppError::ValidationError {
        message: "Bad input".to_string(),
        details: vec![],
    };

    let (status, json) = error_response(err).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_error_structure(&json, "VALIDATION_ERROR");

    let details = json["error"]["details"].as_array().unwrap();
    assert!(details.is_empty());
}
