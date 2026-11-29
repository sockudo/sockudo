//! Single-pass `sonic_rs`-backed JSON responses and zero-allocation size helpers.
//!
//! HTTP handlers frequently need the serialized byte length (for API metrics or
//! cache storage) before returning the response. Returning `SonicJsonResponse`
//! avoids serializing once with `sonic_rs::to_vec` for metrics/caching and a
//! second time with `axum::Json` (`serde_json`).

use axum::body::Bytes;
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use serde::Serialize;
use tracing::warn;

use super::AppError;

std::thread_local! {
    static JSON_LEN_SCRATCH: std::cell::RefCell<Vec<u8>> = const { std::cell::RefCell::new(Vec::new()) };
}

/// Measure the serialized JSON byte length of `value` using `sonic_rs` without
/// per-call heap allocations (reusing a bounded thread-local scratch buffer).
#[inline]
pub(super) fn serialized_json_len<T: Serialize>(value: &T) -> usize {
    JSON_LEN_SCRATCH.with(|cell| {
        let mut buf = cell.borrow_mut();
        buf.clear();
        let ok = sonic_rs::to_writer(&mut *buf, value).is_ok();
        let len = buf.len();
        buf.clear();
        if buf.capacity() > 64 * 1024 {
            buf.shrink_to(4096);
        }
        if ok {
            len
        } else {
            warn!("failed to measure serialized json length");
            0
        }
    })
}

/// Compute incoming JSON request size for metrics, preferring the `Content-Length`
/// header when present to avoid re-serializing the deserialized request body.
#[inline]
pub(super) fn incoming_json_size_hint<T: Serialize>(headers: &HeaderMap, payload: &T) -> usize {
    if let Some(len) = headers
        .get(header::CONTENT_LENGTH)
        .and_then(|value| value.to_str().ok())
        .and_then(|raw| raw.parse::<usize>().ok())
    {
        return len;
    }
    serialized_json_len(payload)
}

/// Pre-serialized JSON HTTP response backed by `sonic_rs`.
pub(super) struct SonicJsonResponse {
    status: StatusCode,
    body: Bytes,
}

impl SonicJsonResponse {
    /// Serialize `payload` once with `sonic_rs` for a `200 OK` JSON response.
    pub(super) fn ok<T: Serialize>(payload: &T) -> Result<Self, AppError> {
        Self::with_status(StatusCode::OK, payload)
    }

    /// Serialize `payload` once with `sonic_rs` for an arbitrary status code.
    pub(super) fn with_status<T: Serialize>(
        status: StatusCode,
        payload: &T,
    ) -> Result<Self, AppError> {
        let body = Bytes::from(sonic_rs::to_vec(payload)?);
        Ok(Self { status, body })
    }

    /// Return a cached JSON string directly without deserializing and
    /// re-serializing it, falling back to `fallback` if the cached bytes are
    /// not valid JSON.
    pub(super) fn from_cached_json(cached: String, fallback: &'static str) -> Self {
        let body = if sonic_rs::from_str::<sonic_rs::LazyValue>(&cached).is_ok() {
            Bytes::from(cached)
        } else {
            warn!(
                cached_bytes = cached.len(),
                "cached idempotency response is not valid json, falling back"
            );
            Bytes::from_static(fallback.as_bytes())
        };
        Self {
            status: StatusCode::OK,
            body,
        }
    }

    #[inline]
    pub(super) fn len(&self) -> usize {
        self.body.len()
    }

    #[inline]
    pub(super) fn as_bytes(&self) -> &[u8] {
        self.body.as_ref()
    }
}

impl IntoResponse for SonicJsonResponse {
    fn into_response(self) -> Response {
        (
            self.status,
            [(
                header::CONTENT_TYPE,
                HeaderValue::from_static("application/json"),
            )],
            self.body,
        )
            .into_response()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::to_bytes;
    use sonic_rs::json;

    #[tokio::test]
    async fn sonic_json_response_sets_content_type_and_matches_len() {
        let payload = json!({"ok": true, "count": 42});
        let resp = SonicJsonResponse::ok(&payload).unwrap();
        let expected_len = resp.len();
        assert_eq!(expected_len, serialized_json_len(&payload));

        let http_resp = resp.into_response();
        assert_eq!(http_resp.status(), StatusCode::OK);
        assert_eq!(
            http_resp.headers().get(header::CONTENT_TYPE),
            Some(&HeaderValue::from_static("application/json"))
        );
        let body = to_bytes(http_resp.into_body(), usize::MAX).await.unwrap();
        assert_eq!(body.len(), expected_len);
        let parsed: sonic_rs::Value = sonic_rs::from_slice(&body).unwrap();
        assert_eq!(parsed, payload);
    }

    #[test]
    fn from_cached_json_preserves_valid_json_and_falls_back_on_corrupt_bytes() {
        let valid = SonicJsonResponse::from_cached_json(r#"{"ok":true}"#.to_string(), "{}");
        assert_eq!(valid.as_bytes(), br#"{"ok":true}"#);

        let corrupt = SonicJsonResponse::from_cached_json("not-json".to_string(), r#"{"ok":true}"#);
        assert_eq!(corrupt.as_bytes(), br#"{"ok":true}"#);
    }

    #[test]
    fn incoming_json_size_hint_prefers_content_length_header() {
        let payload = json!({"name": "evt", "data": "hello"});
        let mut headers = HeaderMap::new();
        assert_eq!(
            incoming_json_size_hint(&headers, &payload),
            serialized_json_len(&payload)
        );

        headers.insert(header::CONTENT_LENGTH, HeaderValue::from_static("999"));
        assert_eq!(incoming_json_size_hint(&headers, &payload), 999);
    }

    #[test]
    fn serialized_json_len_clears_and_shrinks_oversized_scratch_buffer() {
        let large = json!({"blob": "x".repeat(128 * 1024)});
        let len = serialized_json_len(&large);
        assert!(len > 128 * 1024);

        JSON_LEN_SCRATCH.with(|cell| {
            let buf = cell.borrow();
            assert!(buf.is_empty());
            assert!(
                buf.capacity() <= 64 * 1024,
                "expected scratch capacity to shrink after oversized payload, got {}",
                buf.capacity()
            );
        });
    }
}
