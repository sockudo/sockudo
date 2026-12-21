use crate::{app::App, error::Result, metrics::MetricsInterface};
use async_trait::async_trait;
use std::sync::Arc;

/// Configuration for rate limiters
#[derive(Debug, Clone)]
pub struct RateLimitConfig {
    /// Maximum number of requests
    pub max_requests: u32,
    /// Time window in seconds
    pub window_secs: u64,
    /// Optional identifier for the limiter (e.g., "api_calls", "websocket_connects")
    pub identifier: Option<String>,
}

impl Default for RateLimitConfig {
    fn default() -> Self {
        Self {
            max_requests: 60,
            window_secs: 60, // 60 requests per minute by default
            identifier: None,
        }
    }
}

/// Rate limit check result
#[derive(Debug, Clone)]
pub struct RateLimitResult {
    /// Whether the request should be allowed
    pub allowed: bool,
    /// Number of remaining requests in the current window
    pub remaining: u32,
    /// When the rate limit will reset (in seconds)
    pub reset_after: u64,
    /// Total limit for the window
    pub limit: u32,
}

/// Common trait for all rate limiters
#[async_trait]
pub trait RateLimiter: Send + Sync + 'static {
    /// Check if a request is allowed for a given key
    async fn check(&self, key: &str) -> Result<RateLimitResult>;
    /// Increment the counter for a key and check if the request is allowed
    /// Returns the same result as `check` but also increments the counter
    async fn increment(&self, key: &str) -> Result<RateLimitResult>;
    /// Consume `cost` units for a key against an explicit `max_requests` per
    /// `window_secs` instead of the limiter's configured limit, so limits that
    /// differ per key (e.g. per-app API limits) share one backend.
    async fn increment_with_limit(
        &self,
        key: &str,
        cost: u32,
        max_requests: u32,
        window_secs: u64,
    ) -> Result<RateLimitResult>;
    /// Reset the counter for a key
    async fn reset(&self, key: &str) -> Result<()>;
    /// Get the remaining requests for a key without incrementing
    async fn get_remaining(&self, key: &str) -> Result<u32>;
}

/// Shared backend for the per-app HTTP API limits. Present as a request
/// extension when `[rate_limiter]` is enabled and its backend initialized, so
/// the limits are enforced through the configured rate limiter driver
/// (cluster-wide with Redis, per node with `memory`).
#[derive(Clone)]
pub struct AppApiRateLimiter(pub Arc<dyn RateLimiter + Send + Sync>);

/// Which per-app limit a request counts against, and how many units it costs.
#[derive(Debug, PartialEq, Eq)]
pub struct AppApiLimit {
    pub kind: &'static str,
    pub max_per_second: u32,
    pub cost: u32,
}

impl AppApiLimit {
    pub fn read(app: &App) -> Option<Self> {
        Some(Self {
            kind: "read_requests",
            max_per_second: app
                .policy
                .limits
                .max_read_requests_per_second
                .filter(|n| *n > 0)?,
            cost: 1,
        })
    }

    /// Avoid parsing the body to count events on unlimited apps.
    pub fn events(app: &App, count: impl FnOnce() -> usize) -> Option<Self> {
        Some(Self {
            kind: "backend_events",
            max_per_second: app
                .policy
                .limits
                .max_backend_events_per_second
                .filter(|n| *n > 0)?,
            cost: u32::try_from(count().max(1)).unwrap_or(u32::MAX),
        })
    }

    pub fn message(&self) -> String {
        format!(
            "App {} limit of {} per second exceeded",
            self.kind.replace('_', " "),
            self.max_per_second
        )
    }
}

impl AppApiRateLimiter {
    /// Charge the same app budget across HTTP protocols. Return the number of
    /// seconds until a denied request can be retried.
    pub async fn retry_after(
        &self,
        app_id: &str,
        limit: &AppApiLimit,
        metrics: Option<&(dyn MetricsInterface + Send + Sync)>,
    ) -> Option<u64> {
        if let Some(metrics) = metrics {
            metrics.mark_rate_limit_check_with_context(app_id, limit.kind, "http_api");
        }
        let key = format!("{}:{}", limit.kind, app_id);
        match self
            .0
            .increment_with_limit(&key, limit.cost, limit.max_per_second, 1)
            .await
        {
            Ok(result) if !result.allowed => {
                if let Some(metrics) = metrics {
                    metrics.mark_rate_limit_triggered_with_context(app_id, limit.kind, "http_api");
                }
                tracing::warn!(
                    app_id,
                    limit = limit.kind,
                    max_per_second = limit.max_per_second,
                    cost = limit.cost,
                    "per-app api rate limit exceeded"
                );
                Some(result.reset_after.max(1))
            }
            Ok(_) => None,
            Err(e) => {
                // App limits fail open on backend outages. The per-IP limiter is separate.
                tracing::warn!(app_id, error = %e, "per-app api rate limit check failed, allowing request");
                None
            }
        }
    }
}
