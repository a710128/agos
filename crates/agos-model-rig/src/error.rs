//! Mapping of rig provider errors into neutral Agos model errors.
//!
//! Spec: docs/architecture/models.md

use agos_model::ModelError;
use rig_core::error::{ErrorKind, ErrorReport, ProviderError};
use std::time::{Duration, SystemTime};

/// Map a rig `ProviderError` into a neutral [`ModelError`].
pub(crate) fn map_provider_error(error: &ProviderError) -> ModelError {
    let report = error.report();
    let retry_after = report.retry_after(SystemTime::now());
    map_error_report(&report, retry_after)
}

/// Deterministically classify an `ErrorReport` with an optional retry-after hint.
///
/// The mapping follows the error table in `docs/architecture/models.md`:
/// temporary network/transport failures, HTTP 429 and 5xx are retryable;
/// request timeouts are retryable and marked `timeout`; authentication,
/// invalid request, context overflow, cancellation, and unknown failures are
/// final non-retryable.
pub(crate) fn map_error_report(report: &ErrorReport, retry_after: Option<Duration>) -> ModelError {
    let retry_after_ms =
        retry_after.map(|duration| u64::try_from(duration.as_millis()).unwrap_or(u64::MAX));
    let with_metadata = |error: ModelError| {
        let mut error = error
            .with_http_status(report.http_status)
            .with_provider_code(report.code.clone())
            .with_retry_after_ms(retry_after_ms);
        if !report.source_chain.is_empty() {
            error = error.with_diagnostic(report.source_chain.join(": "));
        }
        error
    };

    if matches!(report.kind, ErrorKind::Cancelled) {
        return with_metadata(ModelError::cancelled());
    }

    let combined = format!(
        "{} {} {}",
        report.message,
        report.code.as_deref().unwrap_or(""),
        report.provider_response_body().unwrap_or("")
    )
    .to_ascii_lowercase();

    if report.is_context_overflow() {
        return with_metadata(
            ModelError::failed(report.message.clone())
                .with_agos_code("context_overflow")
                .with_retryable(false),
        );
    }

    let timeout_hint = matches!(report.kind, ErrorKind::Timeout)
        || report.http_status == Some(408)
        || (report.http_status.is_none() && looks_like_timeout(&combined));
    if timeout_hint {
        return with_metadata(
            ModelError::failed(report.message.clone())
                .with_agos_code("timeout")
                .with_retryable(true)
                .with_timeout(true),
        );
    }

    match report.http_status {
        Some(429) => with_metadata(
            ModelError::failed(report.message.clone())
                .with_agos_code("rate_limited")
                .with_retryable(true),
        ),
        Some(401 | 403) => with_metadata(
            ModelError::failed(report.message.clone())
                .with_agos_code("auth_failed")
                .with_retryable(false),
        ),
        Some(400 | 422) => with_metadata(
            ModelError::failed(report.message.clone())
                .with_agos_code("invalid_request")
                .with_retryable(false),
        ),
        Some(413) => with_metadata(
            ModelError::failed(report.message.clone())
                .with_agos_code("context_overflow")
                .with_retryable(false),
        ),
        Some(500..=599) => with_metadata(
            ModelError::failed(report.message.clone())
                .with_agos_code("provider_unavailable")
                .with_retryable(true)
                .with_timeout(looks_like_timeout(&combined)),
        ),
        Some(400..=499) => with_metadata(
            ModelError::failed(report.message.clone())
                .with_agos_code("invalid_request")
                .with_retryable(false),
        ),
        Some(_) => with_metadata(
            ModelError::failed(report.message.clone())
                .with_agos_code("provider_error")
                .with_retryable(report.retryable),
        ),
        None => match report.kind {
            ErrorKind::Http => with_metadata(
                ModelError::failed(report.message.clone())
                    .with_agos_code("network_error")
                    .with_retryable(report.retryable),
            ),
            ErrorKind::Response => with_metadata(
                ModelError::failed(report.message.clone())
                    .with_agos_code(if report.retryable {
                        "transport_error"
                    } else {
                        "response_error"
                    })
                    .with_retryable(report.retryable),
            ),
            ErrorKind::Provider => with_metadata(
                ModelError::failed(report.message.clone())
                    .with_agos_code("provider_error")
                    .with_retryable(false),
            ),
            ErrorKind::Request | ErrorKind::Json | ErrorKind::Url => with_metadata(
                ModelError::failed(report.message.clone())
                    .with_agos_code("invalid_request")
                    .with_retryable(false),
            ),
            ErrorKind::Timeout => with_metadata(
                ModelError::failed(report.message.clone())
                    .with_agos_code("timeout")
                    .with_retryable(true)
                    .with_timeout(true),
            ),
            _ => with_metadata(
                ModelError::failed(report.message.clone())
                    .with_agos_code("provider_error")
                    .with_retryable(false),
            ),
        },
    }
}

fn looks_like_timeout(lowered: &str) -> bool {
    lowered.contains("timeout")
        || lowered.contains("timed out")
        || lowered.contains("timed_out")
        || lowered.contains("deadline exceeded")
        || lowered.contains("deadline_exceeded")
}

#[cfg(test)]
mod tests {
    use super::*;
    use agos_model::ModelErrorKind;
    use http::{HeaderMap, HeaderValue, StatusCode};
    use rig_core::error::{ErrorKind, ErrorReport, ProviderError};
    use std::time::Duration;

    #[test]
    fn inv_model_1_error_mapping_follows_error_table_and_metadata() {
        // INV-MODEL-1: rig/SDK/HTTP errors map to neutral
        // ModelError with final retryable classification, codes, HTTP status,
        // retry-after and timeout metadata; unknown failures stay non-retryable.
        let too_many =
            ProviderError::from_http_response(StatusCode::TOO_MANY_REQUESTS, "slow down");
        let error = map_provider_error(&too_many);
        assert!(error.retryable());
        assert_eq!(error.http_status(), Some(429));
        assert_eq!(error.agos_code(), Some("rate_limited"));
        assert_eq!(error.kind(), ModelErrorKind::Failed);

        let server_error =
            ProviderError::from_http_response(StatusCode::INTERNAL_SERVER_ERROR, "boom");
        let error = map_provider_error(&server_error);
        assert!(error.retryable());
        assert_eq!(error.http_status(), Some(500));
        assert_eq!(error.agos_code(), Some("provider_unavailable"));

        for status in [StatusCode::UNAUTHORIZED, StatusCode::FORBIDDEN] {
            let error = map_provider_error(&ProviderError::from_http_response(status, "denied"));
            assert!(!error.retryable());
            assert_eq!(error.agos_code(), Some("auth_failed"));
            assert_eq!(error.http_status(), Some(status.as_u16()));
        }

        for status in [StatusCode::BAD_REQUEST, StatusCode::UNPROCESSABLE_ENTITY] {
            let error = map_provider_error(&ProviderError::from_http_response(status, "bad"));
            assert!(!error.retryable());
            assert_eq!(error.agos_code(), Some("invalid_request"));
        }

        let overflow = ProviderError::from_http_response(
            StatusCode::BAD_REQUEST,
            r#"{"error":{"code":"context_length_exceeded","message":"context length exceeded"}}"#,
        );
        let error = map_provider_error(&overflow);
        assert!(!error.retryable());
        assert_eq!(error.agos_code(), Some("context_overflow"));
        assert_eq!(error.provider_code(), Some("context_length_exceeded"));

        let timeout = map_error_report(
            &ErrorReport::new(ErrorKind::Timeout, "request timed out"),
            Some(Duration::from_millis(1500)),
        );
        assert!(timeout.retryable());
        assert!(timeout.is_timeout());
        assert_eq!(timeout.agos_code(), Some("timeout"));
        assert_eq!(timeout.retry_after_ms(), Some(1500));

        let cancelled =
            map_error_report(&ErrorReport::new(ErrorKind::Cancelled, "cancelled"), None);
        assert_eq!(cancelled.kind(), ModelErrorKind::Cancelled);
        assert!(!cancelled.retryable());
        assert_eq!(cancelled.agos_code(), None);

        let transport = map_error_report(
            &ErrorReport::new(ErrorKind::Http, "connection reset").with_retryable(true),
            None,
        );
        assert!(transport.retryable());
        assert_eq!(transport.agos_code(), Some("network_error"));

        let unknown = map_error_report(&ErrorReport::new(ErrorKind::Other, "mystery"), None);
        assert!(!unknown.retryable());
        assert_eq!(unknown.agos_code(), Some("provider_error"));

        let mut headers = HeaderMap::new();
        headers.insert("retry-after-ms", HeaderValue::from_static("1500"));
        let with_header = ProviderError::from_http_response(StatusCode::TOO_MANY_REQUESTS, "slow")
            .with_response_headers(Some(headers));
        let error = map_provider_error(&with_header);
        assert_eq!(error.retry_after_ms(), Some(1500));
    }

    #[test]
    fn inv_model_1_error_mapping_boundary_statuses_envelopes_auth_and_truncation() {
        // INV-MODEL-1: timeout (408), payload too large (413), 5xx with a
        // timeout body, 2xx provider error envelopes, InvalidAuthentication,
        // and truncated/stalled streams map to final neutral classifications.
        let timeout = map_provider_error(&ProviderError::from_http_response(
            StatusCode::REQUEST_TIMEOUT,
            "request took too long",
        ));
        assert!(timeout.retryable());
        assert!(timeout.is_timeout());
        assert_eq!(timeout.agos_code(), Some("timeout"));
        assert_eq!(timeout.http_status(), Some(408));

        let too_large = map_provider_error(&ProviderError::from_http_response(
            StatusCode::PAYLOAD_TOO_LARGE,
            "payload too large",
        ));
        assert!(!too_large.retryable());
        assert_eq!(too_large.agos_code(), Some("context_overflow"));
        assert_eq!(too_large.http_status(), Some(413));

        let unavailable = map_provider_error(&ProviderError::from_http_response(
            StatusCode::SERVICE_UNAVAILABLE,
            "upstream request timeout",
        ));
        assert!(unavailable.retryable());
        assert!(unavailable.is_timeout());
        assert_eq!(unavailable.agos_code(), Some("provider_unavailable"));
        assert_eq!(unavailable.http_status(), Some(503));

        let envelope = map_provider_error(&ProviderError::from_http_response(
            StatusCode::OK,
            r#"{"error":{"code":"invalid_request","message":"bad request"}}"#,
        ));
        assert!(!envelope.retryable());
        assert_eq!(envelope.agos_code(), Some("provider_error"));
        assert_eq!(envelope.http_status(), Some(200));

        let invalid_auth = map_provider_error(&ProviderError::InvalidAuthentication(
            rig_core::ProviderResponseError::new(StatusCode::UNAUTHORIZED, "denied"),
        ));
        assert!(!invalid_auth.retryable());
        assert_eq!(invalid_auth.agos_code(), Some("auth_failed"));
        assert_eq!(invalid_auth.http_status(), Some(401));

        let truncated = map_provider_error(&ProviderError::Truncated);
        assert!(truncated.retryable());
        assert_eq!(truncated.agos_code(), Some("transport_error"));

        let stalled = map_provider_error(&ProviderError::Stalled(Duration::from_secs(30)));
        assert!(stalled.retryable());
        assert!(stalled.is_timeout());
        assert_eq!(stalled.agos_code(), Some("timeout"));
    }
}
