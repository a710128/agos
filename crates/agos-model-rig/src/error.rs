//! Mapping of rig provider errors into neutral Agos model errors.
//!
//! Spec: docs/architecture/models.md

use agos_model::ModelError;
use rig_core::error::{ErrorKind, ErrorReport, ProviderError};
use std::time::{Duration, SystemTime};

/// Stable machine code for a cancelled model call.
pub(crate) const AGOS_CODE_CANCELLED: &str = "cancelled";
/// Stable machine code for a timeout-class model call.
pub(crate) const AGOS_CODE_TIMEOUT: &str = "timeout";
/// Stable machine code for HTTP 429 rate limiting.
pub(crate) const AGOS_CODE_RATE_LIMITED: &str = "rate_limited";
/// Stable machine code for HTTP 401/403 authentication failures.
pub(crate) const AGOS_CODE_AUTH_FAILED: &str = "auth_failed";
/// Stable machine code for invalid provider requests.
pub(crate) const AGOS_CODE_INVALID_REQUEST: &str = "invalid_request";
/// Stable machine code for context overflow failures.
pub(crate) const AGOS_CODE_CONTEXT_OVERFLOW: &str = "context_overflow";
/// Stable machine code for HTTP 5xx provider availability failures.
pub(crate) const AGOS_CODE_PROVIDER_UNAVAILABLE: &str = "provider_unavailable";
/// Stable machine code for retryable network transport failures.
pub(crate) const AGOS_CODE_NETWORK_ERROR: &str = "network_error";
/// Stable machine code for truncated provider streams.
pub(crate) const AGOS_CODE_STREAM_TRUNCATED: &str = "stream_truncated";
/// Stable machine code for unclassified provider failures.
pub(crate) const AGOS_CODE_PROVIDER_ERROR: &str = "provider_error";
/// Stable machine code for response decoding failures.
pub(crate) const AGOS_CODE_RESPONSE_ERROR: &str = "response_error";
/// Stable machine code for driver-side input conversion failures.
pub(crate) const AGOS_CODE_INVALID_INPUT: &str = "invalid_input";

const MAX_PROVIDER_CODE_CHARS: usize = 128;

/// Construct the neutral non-retryable cancellation error.
pub(crate) fn cancelled_error() -> ModelError {
    ModelError::cancelled().with_agos_code(AGOS_CODE_CANCELLED)
}

/// Construct the neutral retryable timeout error.
pub(crate) fn timeout_error() -> ModelError {
    ModelError::failed("model request timed out")
        .with_agos_code(AGOS_CODE_TIMEOUT)
        .with_retryable(true)
        .with_timeout(true)
}

/// Construct a non-retryable hard driver error from an input validation failure.
pub(crate) fn driver_error(message: impl Into<String>) -> ModelError {
    ModelError::driver(message).with_agos_code(AGOS_CODE_INVALID_INPUT)
}

/// Map a rig [`ProviderError`] into a neutral [`ModelError`].
///
/// `secret` is the configured credential; it is scrubbed from any carried
/// provider code and is never copied into the message.
pub(crate) fn map_provider_error(error: &ProviderError, secret: Option<&str>) -> ModelError {
    let report = error.report();
    let retry_after = report.retry_after(SystemTime::now());
    map_error_report(&report, retry_after, secret)
}

/// Deterministically classify an [`ErrorReport`] with an optional retry-after hint.
///
/// Retryability rules:
/// - cancellation is never retryable;
/// - HTTP 408, 429, and 5xx are retryable;
/// - timeouts and transient network/transport failures are retryable;
/// - other 4xx, 2xx error envelopes, context overflow, and unknown failures
///   are never retryable;
/// - unknown reports default to `retryable = false`.
///
/// The human-readable message is a fixed neutral string per category and
/// never includes raw provider responses.
pub(crate) fn map_error_report(
    report: &ErrorReport,
    retry_after: Option<Duration>,
    secret: Option<&str>,
) -> ModelError {
    let retry_after_ms =
        retry_after.map(|duration| u64::try_from(duration.as_millis()).unwrap_or(u64::MAX));
    let provider_code = report
        .code
        .as_deref()
        .map(|code| sanitize(code, secret))
        .filter(|code| !code.is_empty());
    let with_metadata = |error: ModelError| {
        error
            .with_http_status(report.http_status)
            .with_provider_code(provider_code.clone())
            .with_retry_after_ms(retry_after_ms)
    };

    if matches!(report.kind, ErrorKind::Cancelled) {
        return with_metadata(cancelled_error());
    }

    if report.is_context_overflow() {
        return with_metadata(failed_with(
            "model context overflow",
            AGOS_CODE_CONTEXT_OVERFLOW,
            false,
        ));
    }

    let combined = format!(
        "{} {} {}",
        report.message,
        report.code.as_deref().unwrap_or(""),
        report.provider_response_body().unwrap_or("")
    )
    .to_ascii_lowercase();
    let timeout_hint = matches!(report.kind, ErrorKind::Timeout)
        || report.http_status == Some(408)
        || (report.http_status.is_none() && looks_like_timeout(&combined));
    if timeout_hint {
        return with_metadata(timeout_error());
    }

    match report.http_status {
        Some(429) => with_metadata(failed_with(
            "model rate limited",
            AGOS_CODE_RATE_LIMITED,
            true,
        )),
        Some(401 | 403) => with_metadata(failed_with(
            "model authentication failed",
            AGOS_CODE_AUTH_FAILED,
            false,
        )),
        Some(413) => with_metadata(failed_with(
            "model context overflow",
            AGOS_CODE_CONTEXT_OVERFLOW,
            false,
        )),
        Some(400 | 422) => with_metadata(failed_with(
            "model request rejected",
            AGOS_CODE_INVALID_REQUEST,
            false,
        )),
        Some(500..=599) => with_metadata(
            failed_with(
                "model provider unavailable",
                AGOS_CODE_PROVIDER_UNAVAILABLE,
                true,
            )
            .with_timeout(looks_like_timeout(&combined)),
        ),
        Some(400..=499) => with_metadata(failed_with(
            "model request rejected",
            AGOS_CODE_INVALID_REQUEST,
            false,
        )),
        Some(200..=299) => with_metadata(failed_with(
            "model provider returned an error envelope",
            AGOS_CODE_PROVIDER_ERROR,
            false,
        )),
        Some(_) => with_metadata(failed_with(
            "model provider error",
            AGOS_CODE_PROVIDER_ERROR,
            false,
        )),
        None => {
            match report.kind {
                ErrorKind::Http => with_metadata(failed_with(
                    "model network error",
                    AGOS_CODE_NETWORK_ERROR,
                    report.retryable,
                )),
                ErrorKind::Response => {
                    let code = if report.retryable {
                        AGOS_CODE_STREAM_TRUNCATED
                    } else {
                        AGOS_CODE_RESPONSE_ERROR
                    };
                    with_metadata(failed_with("model response error", code, report.retryable))
                }
                ErrorKind::Timeout => with_metadata(timeout_error()),
                ErrorKind::Cancelled => with_metadata(cancelled_error()),
                ErrorKind::Json | ErrorKind::Url | ErrorKind::Request => with_metadata(
                    failed_with("model request rejected", AGOS_CODE_INVALID_REQUEST, false),
                ),
                ErrorKind::Provider
                | ErrorKind::ProviderResponse
                | ErrorKind::Tool(_)
                | ErrorKind::Internal
                | ErrorKind::HandlerUnavailable
                | ErrorKind::Divergence
                | ErrorKind::Denied
                | ErrorKind::Other => with_metadata(failed_with(
                    "model provider error",
                    AGOS_CODE_PROVIDER_ERROR,
                    false,
                )),
            }
        }
    }
}

fn failed_with(message: &str, code: &str, retryable: bool) -> ModelError {
    ModelError::failed(message)
        .with_agos_code(code)
        .with_retryable(retryable)
}

fn looks_like_timeout(lowered: &str) -> bool {
    lowered.contains("timeout")
        || lowered.contains("timed out")
        || lowered.contains("timed_out")
        || lowered.contains("deadline exceeded")
        || lowered.contains("deadline_exceeded")
}

fn sanitize(value: &str, secret: Option<&str>) -> String {
    let mut sanitized = value.to_owned();
    if let Some(secret) = secret.map(str::trim).filter(|secret| !secret.is_empty()) {
        sanitized = sanitized.replace(secret, "[redacted]");
    }
    if sanitized.chars().count() > MAX_PROVIDER_CODE_CHARS {
        sanitized = sanitized.chars().take(MAX_PROVIDER_CODE_CHARS).collect();
    }
    sanitized
}

#[cfg(test)]
mod tests {
    use super::*;
    use agos_model::ModelErrorKind;
    use rig_core::http_client::{HeaderMap, HeaderValue, StatusCode};

    fn assert_secret_absent(error: &ModelError, secret: &str) {
        let debug = format!("{error:?}");
        let display = error.to_string();
        for text in [
            error.message(),
            error.agos_code().unwrap_or(""),
            error.provider_code().unwrap_or(""),
            error.diagnostic().unwrap_or(""),
            debug.as_str(),
            display.as_str(),
        ] {
            assert!(
                !text.contains(secret),
                "secret leaked in error text: {text:?}"
            );
        }
    }

    #[test]
    fn error_mapping_classifies_http_statuses_and_retry_after() {
        let retryable_statuses = [
            (
                408,
                AGOS_CODE_TIMEOUT,
                true,
                true,
                "model request timed out",
            ),
            (
                429,
                AGOS_CODE_RATE_LIMITED,
                true,
                false,
                "model rate limited",
            ),
            (
                500,
                AGOS_CODE_PROVIDER_UNAVAILABLE,
                true,
                false,
                "model provider unavailable",
            ),
            (
                503,
                AGOS_CODE_PROVIDER_UNAVAILABLE,
                true,
                false,
                "model provider unavailable",
            ),
        ];
        for (status, code, retryable, timeout, message) in retryable_statuses {
            let status_code = StatusCode::from_u16(status).expect("status");
            let error = map_provider_error(
                &ProviderError::from_http_response(status_code, "provider detail"),
                None,
            );
            assert_eq!(error.kind(), ModelErrorKind::Failed);
            assert_eq!(error.retryable(), retryable, "status {status}");
            assert_eq!(error.is_timeout(), timeout, "status {status}");
            assert_eq!(error.http_status(), Some(status));
            assert_eq!(error.agos_code(), Some(code));
            assert_eq!(error.message(), message);
            assert!(!error.message().contains("provider detail"));
        }

        let non_retryable_statuses = [
            (400, AGOS_CODE_INVALID_REQUEST),
            (401, AGOS_CODE_AUTH_FAILED),
            (403, AGOS_CODE_AUTH_FAILED),
            (404, AGOS_CODE_INVALID_REQUEST),
            (413, AGOS_CODE_CONTEXT_OVERFLOW),
            (422, AGOS_CODE_INVALID_REQUEST),
            (425, AGOS_CODE_INVALID_REQUEST),
        ];
        for (status, code) in non_retryable_statuses {
            let status_code = StatusCode::from_u16(status).expect("status");
            let error = map_provider_error(
                &ProviderError::from_http_response(status_code, "provider detail"),
                None,
            );
            assert_eq!(error.kind(), ModelErrorKind::Failed);
            assert!(!error.retryable(), "status {status}");
            assert_eq!(error.http_status(), Some(status));
            assert_eq!(error.agos_code(), Some(code));
        }

        let overflow = map_provider_error(
            &ProviderError::from_http_response(
                StatusCode::BAD_REQUEST,
                r#"{"error":{"code":"context_length_exceeded","message":"too long"}}"#,
            ),
            None,
        );
        assert!(!overflow.retryable());
        assert_eq!(overflow.agos_code(), Some(AGOS_CODE_CONTEXT_OVERFLOW));
        assert_eq!(overflow.provider_code(), Some("context_length_exceeded"));

        let envelope = map_provider_error(
            &ProviderError::from_http_response(StatusCode::OK, r#"{"error":"failed"}"#),
            None,
        );
        assert!(!envelope.retryable());
        assert_eq!(envelope.agos_code(), Some(AGOS_CODE_PROVIDER_ERROR));

        let mut headers = HeaderMap::new();
        headers.insert("retry-after-ms", HeaderValue::from_static("1500"));
        let limited = ProviderError::from_http_response(StatusCode::TOO_MANY_REQUESTS, "slow")
            .with_response_headers(Some(headers));
        let mapped = map_provider_error(&limited, None);
        assert!(mapped.retryable());
        assert_eq!(mapped.retry_after_ms(), Some(1500));
        assert_eq!(mapped.http_status(), Some(429));

        let mut seconds = HeaderMap::new();
        seconds.insert("retry-after", HeaderValue::from_static("3"));
        let limited = ProviderError::from_http_response(StatusCode::TOO_MANY_REQUESTS, "slow")
            .with_response_headers(Some(seconds));
        assert_eq!(
            map_provider_error(&limited, None).retry_after_ms(),
            Some(3000)
        );
    }

    #[test]
    fn error_mapping_classifies_reports_and_unknown_failures() {
        let timeout = map_error_report(
            &ErrorReport::new(ErrorKind::Timeout, "request exceeded deadline"),
            Some(Duration::from_millis(700)),
            None,
        );
        assert!(timeout.retryable());
        assert!(timeout.is_timeout());
        assert_eq!(timeout.agos_code(), Some(AGOS_CODE_TIMEOUT));
        assert_eq!(timeout.retry_after_ms(), Some(700));

        let cancelled = map_error_report(
            &ErrorReport::new(ErrorKind::Cancelled, "cancelled"),
            None,
            None,
        );
        assert_eq!(cancelled.kind(), ModelErrorKind::Cancelled);
        assert!(!cancelled.retryable());
        assert_eq!(cancelled.agos_code(), Some(AGOS_CODE_CANCELLED));

        let transient = map_error_report(
            &ErrorReport::new(ErrorKind::Http, "connection reset").with_retryable(true),
            None,
            None,
        );
        assert!(transient.retryable());
        assert_eq!(transient.agos_code(), Some(AGOS_CODE_NETWORK_ERROR));

        let permanent = map_error_report(
            &ErrorReport::new(ErrorKind::Http, "invalid client").with_retryable(false),
            None,
            None,
        );
        assert!(!permanent.retryable());
        assert_eq!(permanent.agos_code(), Some(AGOS_CODE_NETWORK_ERROR));

        let truncated = map_error_report(
            &ErrorReport::new(ErrorKind::Response, "reply ended early").with_retryable(true),
            None,
            None,
        );
        assert!(truncated.retryable());
        assert_eq!(truncated.agos_code(), Some(AGOS_CODE_STREAM_TRUNCATED));

        for (kind, code) in [
            (ErrorKind::Json, AGOS_CODE_INVALID_REQUEST),
            (ErrorKind::Url, AGOS_CODE_INVALID_REQUEST),
            (ErrorKind::Request, AGOS_CODE_INVALID_REQUEST),
            (ErrorKind::Provider, AGOS_CODE_PROVIDER_ERROR),
            (ErrorKind::Other, AGOS_CODE_PROVIDER_ERROR),
            (ErrorKind::Denied, AGOS_CODE_PROVIDER_ERROR),
        ] {
            let mapped = map_error_report(&ErrorReport::new(kind, "mystery"), None, None);
            assert!(!mapped.retryable(), "kind {kind:?}");
            assert_eq!(mapped.agos_code(), Some(code), "kind {kind:?}");
        }

        let provider = map_provider_error(&ProviderError::Truncated, None);
        assert!(provider.retryable());
        assert_eq!(provider.agos_code(), Some(AGOS_CODE_STREAM_TRUNCATED));

        let stalled = map_provider_error(&ProviderError::Stalled(Duration::from_secs(1)), None);
        assert!(stalled.retryable());
        assert!(stalled.is_timeout());
        assert_eq!(stalled.agos_code(), Some(AGOS_CODE_TIMEOUT));
    }

    #[test]
    fn error_mapping_redacts_secret_and_never_echoes_raw_provider_body() {
        let secret = "sk-super-secret-key";
        let body = format!(r#"{{"error":{{"code":"{secret}","message":"echo {secret}"}}}}"#);
        let error = map_provider_error(
            &ProviderError::from_http_response(StatusCode::UNAUTHORIZED, body),
            Some(secret),
        );
        assert_eq!(error.kind(), ModelErrorKind::Failed);
        assert!(!error.retryable());
        assert_eq!(error.http_status(), Some(401));
        assert_secret_absent(&error, secret);
        assert_eq!(error.provider_code(), Some("[redacted]"));
    }
}
