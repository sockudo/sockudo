use super::SockudoServer;
use axum::extract::Request;
#[cfg(unix)]
use axum::extract::connect_info::{self};
use axum::http::header;
use axum::http::uri::Authority;
use axum::http::{StatusCode, Uri};
use axum::response::Redirect;
#[cfg(unix)]
use axum::serve::IncomingStream;
use axum::{BoxError, Router, ServiceExt};
use axum_server::tls_rustls::{RustlsAcceptor, RustlsConfig};
use futures_util::stream::{FuturesUnordered, StreamExt};
use sockudo_core::error::{Error, Result};
use sockudo_core::metrics::WsShutdownCloseOutcome;
use sockudo_core::namespace::Namespace;
use sockudo_core::websocket::ShutdownCloseTarget;
use std::net::SocketAddr;
#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;
use tokio::net::TcpListener;
#[cfg(unix)]
use tokio::net::UnixListener;
use tokio::signal;
use tokio_util::sync::CancellationToken;
use tower::Layer;
use tracing::{debug, error, info, warn};

#[cfg(unix)]
#[derive(Clone, Debug)]
struct UdsConnectInfo {
    peer_addr: Arc<tokio::net::unix::SocketAddr>,
    peer_cred: tokio::net::unix::UCred,
}

#[cfg(unix)]
/// Convert octal permission mode to human-readable string (e.g., 0o755 -> "rwxr-xr-x")
fn format_permission_string(mode: u32) -> String {
    let owner = [
        (mode & 0o400) != 0,
        (mode & 0o200) != 0,
        (mode & 0o100) != 0,
    ];
    let group = [
        (mode & 0o040) != 0,
        (mode & 0o020) != 0,
        (mode & 0o010) != 0,
    ];
    let other = [
        (mode & 0o004) != 0,
        (mode & 0o002) != 0,
        (mode & 0o001) != 0,
    ];

    [owner, group, other]
        .iter()
        .map(|perms| {
            format!(
                "{}{}{}",
                if perms[0] { 'r' } else { '-' },
                if perms[1] { 'w' } else { '-' },
                if perms[2] { 'x' } else { '-' }
            )
        })
        .collect::<Vec<_>>()
        .join("")
}

#[cfg(unix)]
impl connect_info::Connected<IncomingStream<'_, UnixListener>> for UdsConnectInfo {
    fn connect_info(stream: IncomingStream<'_, UnixListener>) -> Self {
        let peer_addr = stream
            .io()
            .peer_addr()
            .expect("Failed to get peer address from Unix socket");
        let peer_cred = stream
            .io()
            .peer_cred()
            .expect("Failed to get peer credentials from Unix socket");
        Self {
            peer_addr: Arc::new(peer_addr),
            peer_cred,
        }
    }
}

/// Normalize URI path by removing trailing slashes (except for root "/")
fn normalize_uri_path(path: &str) -> String {
    if path.len() > 1 && path.ends_with('/') {
        path[..path.len() - 1].to_string()
    } else {
        path.to_string()
    }
}

/// Common logic for URI normalization
fn normalize_request_uri<B>(mut req: Request<B>) -> Request<B> {
    let uri = req.uri();
    let normalized_path = normalize_uri_path(uri.path());

    if normalized_path != uri.path() {
        let mut parts = uri.clone().into_parts();
        if let Some(path_and_query) = &parts.path_and_query {
            let query = path_and_query
                .query()
                .map(|q| format!("?{q}"))
                .unwrap_or_default();
            let new_path_and_query = format!("{normalized_path}{query}");
            if let Ok(new_pq) = new_path_and_query.parse() {
                parts.path_and_query = Some(new_pq);
                if let Ok(new_uri) = Uri::from_parts(parts) {
                    *req.uri_mut() = new_uri;
                }
            }
        }
    }
    req
}

/// Keep HTTP/1 connections open between requests, closing one that stays idle
/// for `timeout_seconds`. Hyper starts the header read timer when it begins
/// waiting for the next request, so it also bounds idle keep-alive time (and
/// slow request headers). `0` disables keep-alive: one request per connection.
/// WebSocket connections leave hyper at the upgrade and are not affected.
fn configure_http1_keep_alive(
    builder: &mut hyper_util::server::conn::auto::Builder<hyper_util::rt::TokioExecutor>,
    timeout_seconds: u64,
) {
    let mut http1 = builder.http1();
    if timeout_seconds == 0 {
        http1.keep_alive(false);
    } else {
        http1
            .keep_alive(true)
            .header_read_timeout(Duration::from_secs(timeout_seconds));
    }
}

/// Request URI rewriter for SSL connections (axum_server with TLS)
fn rewrite_request_uri_ssl(req: Request<hyper::body::Incoming>) -> Request<hyper::body::Incoming> {
    let (mut parts, body) = req.into_parts();
    let normalized_path = normalize_uri_path(parts.uri.path());

    if normalized_path != parts.uri.path()
        && let Some(path_and_query) = &parts.uri.path_and_query()
    {
        let query = path_and_query
            .query()
            .map(|q| format!("?{q}"))
            .unwrap_or_default();
        let new_path_and_query = format!("{normalized_path}{query}");
        if let Ok(new_pq) = new_path_and_query.parse() {
            let mut uri_parts = parts.uri.clone().into_parts();
            uri_parts.path_and_query = Some(new_pq);
            if let Ok(new_uri) = Uri::from_parts(uri_parts) {
                parts.uri = new_uri;
            }
        }
    }
    Request::from_parts(parts, body)
}

/// Request URI rewriter for non-SSL connections (regular axum)
fn rewrite_request_uri(req: Request<axum::body::Body>) -> Request<axum::body::Body> {
    normalize_request_uri(req)
}

/// Request URI rewriter for HTTP connections with axum_server (uses hyper::body::Incoming)
fn rewrite_request_uri_http(req: Request<hyper::body::Incoming>) -> Request<hyper::body::Incoming> {
    let (mut parts, body) = req.into_parts();
    let normalized_path = normalize_uri_path(parts.uri.path());

    if normalized_path != parts.uri.path()
        && let Some(path_and_query) = &parts.uri.path_and_query()
    {
        let query = path_and_query
            .query()
            .map(|q| format!("?{q}"))
            .unwrap_or_default();
        let new_path_and_query = format!("{normalized_path}{query}");
        if let Ok(new_pq) = new_path_and_query.parse() {
            let mut uri_parts = parts.uri.clone().into_parts();
            uri_parts.path_and_query = Some(new_pq);
            if let Ok(new_uri) = Uri::from_parts(uri_parts) {
                parts.uri = new_uri;
            }
        }
    }
    Request::from_parts(parts, body)
}

impl SockudoServer {
    async fn get_http_addr(&self) -> SocketAddr {
        sockudo_core::utils::resolve_socket_addr(&self.config.host, self.config.port, "HTTP server")
            .await
    }

    async fn get_metrics_addr(&self) -> SocketAddr {
        sockudo_core::utils::resolve_socket_addr(
            &self.config.metrics.host,
            self.config.metrics.port,
            "Metrics server",
        )
        .await
    }

    pub(crate) async fn start(&self) -> Result<()> {
        info!("Starting Sockudo server services (after init)...");

        // Start metrics server (always runs independently)
        if self.config.metrics.enabled {
            let metrics_router = self.configure_metrics_routes();
            let metrics_addr = self.get_metrics_addr().await;

            match TcpListener::bind(metrics_addr).await {
                Ok(metrics_listener) => {
                    info!(listen_addr = %metrics_addr, "metrics server listening");
                    let metrics_router_clone = metrics_router.clone();
                    tokio::spawn(async move {
                        if let Err(e) =
                            axum::serve(metrics_listener, metrics_router_clone.into_make_service())
                                .await
                        {
                            error!(error = %e, "metrics server error");
                        }
                    });
                }
                Err(e) => {
                    warn!(listen_addr = %metrics_addr, error = %e, "failed to bind metrics server, metrics will not be available");
                }
            }
        }

        let http_router = self.configure_http_routes();

        // Embedded MCP surface drives this same router in-process, so it is
        // built from (and optionally merged into) the finished API router.
        #[cfg(feature = "mcp")]
        let http_router = match self.build_mcp(&http_router)? {
            Some(mcp) => match mcp.dedicated {
                Some((host, port)) => {
                    let addr =
                        sockudo_core::utils::resolve_socket_addr(&host, port, "MCP server").await;
                    match TcpListener::bind(addr).await {
                        Ok(listener) => {
                            info!(listen_addr = %addr, path = %self.config.mcp.path, "mcp server listening");
                            let mcp_router = mcp.router;
                            tokio::spawn(async move {
                                if let Err(e) = axum::serve(
                                    listener,
                                    mcp_router.into_make_service_with_connect_info::<SocketAddr>(),
                                )
                                .await
                                {
                                    error!(error = %e, "mcp server error");
                                }
                            });
                        }
                        Err(e) => {
                            return Err(Error::Internal(format!(
                                "failed to bind MCP listener on {addr}: {e}"
                            )));
                        }
                    }
                    http_router
                }
                None => {
                    info!(path = %self.config.mcp.path, "mcp served on the main http listener");
                    http_router.merge(mcp.router)
                }
            },
            None => http_router,
        };

        #[cfg(not(feature = "mcp"))]
        if self.config.mcp.enabled {
            warn!(
                "mcp.enabled is set but this binary was built without the `mcp` Cargo feature; rebuild with --features mcp to serve MCP"
            );
        }

        // Choose between Unix socket OR HTTP/HTTPS for main server
        #[cfg(unix)]
        if self.config.unix_socket.enabled {
            return self.start_unix_socket_server(http_router).await;
        }

        // Fail fast if Unix socket is requested on non-Unix platform
        #[cfg(not(unix))]
        if self.config.unix_socket.enabled {
            error!(
                "Unix socket support is only available on Unix-like systems (Linux, macOS, BSD)."
            );
            error!(
                "Please disable unix_socket.enabled in your configuration to use HTTP/HTTPS instead."
            );
            return Err(Error::Configuration(
                "Unix sockets are not supported on this platform (Windows). Please set unix_socket.enabled to false.".to_string()
            ));
        }

        self.start_http_server(http_router).await
    }

    #[cfg(unix)]
    async fn start_unix_socket_server(&self, http_router: Router) -> Result<()> {
        info!(listen_addr = %self.config.unix_socket.path, "starting unix socket server");
        let path = std::path::PathBuf::from(&self.config.unix_socket.path);

        if path.exists() {
            match tokio::fs::remove_file(&path).await {
                Ok(()) => {
                    debug!(socket_path = %path.display(), "removed existing unix socket file");
                }
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                    debug!(socket_path = %path.display(), "unix socket file was already removed");
                }
                Err(e) => {
                    warn!(error = %e, "failed to remove existing unix socket file");
                }
            }
        }

        if let Some(parent) = path.parent() {
            if let Err(e) = tokio::fs::create_dir_all(parent).await {
                error!(error = %e, "failed to create parent directory for unix socket");
                return Err(Error::Internal(format!(
                    "Failed to create Unix socket directory: {}",
                    e
                )));
            }

            if let Err(e) = std::fs::set_permissions(parent, std::fs::Permissions::from_mode(0o755))
            {
                warn!(error = %e, "failed to set secure permissions on unix socket parent directory");
            } else {
                info!(socket_dir = %parent.display(), "set secure permissions on unix socket parent directory");
            }
        }

        let uds = UnixListener::bind(&path)
            .map_err(|e| Error::Internal(format!("Failed to bind Unix socket: {}", e)))?;

        if let Err(e) = std::fs::set_permissions(
            &path,
            std::fs::Permissions::from_mode(self.config.unix_socket.permission_mode),
        ) {
            warn!(error = %e, "failed to set unix socket permissions");
        } else {
            info!(
                permission_mode = self.config.unix_socket.permission_mode,
                permission_str = %format_permission_string(self.config.unix_socket.permission_mode),
                "set unix socket permissions"
            );
        }

        let middleware = tower::util::MapRequestLayer::new(rewrite_request_uri);
        let router_with_middleware = middleware.layer(http_router);

        info!(listen_addr = %path.display(), "unix socket server listening");
        let app = router_with_middleware.into_make_service_with_connect_info::<UdsConnectInfo>();

        self.serve_until_shutdown(axum::serve(uds, app), "unix socket")
            .await;

        info!("Unix socket server stopped. Initiating final stop sequence.");
        Ok(())
    }

    async fn start_http_server(&self, http_router: Router) -> Result<()> {
        let http_addr = self.get_http_addr().await;

        let middleware = tower::util::MapRequestLayer::new(rewrite_request_uri);
        let router_with_middleware = middleware.layer(http_router.clone());

        let middleware_ssl = tower::util::MapRequestLayer::new(rewrite_request_uri_ssl);
        let router_with_middleware_ssl = middleware_ssl.layer(http_router.clone());

        let middleware_http = tower::util::MapRequestLayer::new(rewrite_request_uri_http);
        let router_with_middleware_http = middleware_http.layer(http_router);

        if self.config.ssl.enabled
            && !self.config.ssl.cert_path.is_empty()
            && !self.config.ssl.key_path.is_empty()
        {
            info!("SSL is enabled, starting HTTPS server");
            let tls_config = self.load_tls_config().await?;

            if self.config.ssl.redirect_http {
                let http_port = self.config.ssl.http_port.unwrap_or(80);
                let host_ip = self
                    .config
                    .host
                    .parse::<std::net::IpAddr>()
                    .unwrap_or_else(|_| "0.0.0.0".parse().unwrap());
                let redirect_addr = SocketAddr::from((host_ip, http_port));
                info!(listen_addr = %redirect_addr, "starting http to https redirect server");

                let https_port = self.config.port;
                let redirect_app =
                    Router::new().fallback(move |headers: axum::http::HeaderMap, uri: Uri| async move {
                        let host = headers
                            .get(header::HOST)
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or("localhost");
                        match make_https(host, uri, https_port) {
                            Ok(uri_https) => Ok(Redirect::permanent(&uri_https.to_string())),
                            Err(error) => {
                                error!(error = ?error, "failed to convert URI to HTTPS for redirect");
                                Err(StatusCode::BAD_REQUEST)
                            }
                        }
                    });

                match TcpListener::bind(redirect_addr).await {
                    Ok(redirect_listener) => {
                        tokio::spawn(async move {
                            if let Err(e) = axum::serve(
                                redirect_listener,
                                redirect_app.into_make_service_with_connect_info::<SocketAddr>(),
                            )
                            .await
                            {
                                error!(error = %e, "http redirect server error");
                            }
                        });
                    }
                    Err(e) => {
                        warn!(listen_addr = %redirect_addr, error = %e, "failed to bind http redirect server, redirect will not be available")
                    }
                }
            }

            info!(listen_addr = %http_addr, "https server listening");
            let mut server = axum_server::bind(http_addr).acceptor(
                RustlsAcceptor::new(tls_config)
                    .acceptor(axum_server::accept::NoDelayAcceptor::new()),
            );
            configure_http1_keep_alive(
                server.http_builder(),
                self.config.http_api.keep_alive_timeout_seconds,
            );
            let server = server.serve(
                router_with_middleware_ssl.into_make_service_with_connect_info::<SocketAddr>(),
            );

            self.serve_until_shutdown(server, "https").await;
        } else {
            info!("SSL is not enabled, starting HTTP server");
            info!(listen_addr = %http_addr, "http server listening");

            let mut http_server =
                axum_server::bind(http_addr).acceptor(axum_server::accept::NoDelayAcceptor::new());
            configure_http1_keep_alive(
                http_server.http_builder(),
                self.config.http_api.keep_alive_timeout_seconds,
            );
            let http_server = http_server.serve(
                router_with_middleware_http.into_make_service_with_connect_info::<SocketAddr>(),
            );

            self.serve_until_shutdown(http_server, "http").await;
        }

        info!("HTTP server stopped. Initiating final stop sequence.");
        Ok(())
    }

    async fn load_tls_config(&self) -> Result<RustlsConfig> {
        let cert_path = std::path::PathBuf::from(&self.config.ssl.cert_path);
        let key_path = std::path::PathBuf::from(&self.config.ssl.key_path);
        if !cert_path.exists() {
            return Err(Error::ConfigFile(format!(
                "SSL cert_path not found: {cert_path:?}"
            )));
        }
        if !key_path.exists() {
            return Err(Error::ConfigFile(format!(
                "SSL key_path not found: {key_path:?}"
            )));
        }
        RustlsConfig::from_pem_file(cert_path, key_path)
            .await
            .map_err(|e| Error::Internal(format!("Failed to load TLS configuration: {e}")))
    }

    async fn serve_until_shutdown<F>(&self, server: F, name: &str)
    where
        F: IntoFuture<Output = std::io::Result<()>>,
    {
        serve_until_shutdown(
            server,
            || self.shutdown_signal(),
            &self.state.running,
            Duration::from_secs(self.config.shutdown_grace_period),
            Some(|cancel: CancellationToken| {
                let server = self;
                async move { server.close_all_connections_paced(&cancel).await }
            }),
            name,
        )
        .await;
    }

    async fn shutdown_signal(&self) {
        let ctrl_c = async {
            signal::ctrl_c()
                .await
                .expect("Failed to install Ctrl+C handler");
        };

        #[cfg(unix)]
        let terminate = async {
            signal::unix::signal(signal::unix::SignalKind::terminate())
                .expect("Failed to install signal handler")
                .recv()
                .await;
        };

        #[cfg(not(unix))]
        let terminate = std::future::pending::<()>();

        tokio::select! {
            _ = ctrl_c => info!("Ctrl+C received, initiating shutdown..."),
            _ = terminate => info!("Terminate signal received, initiating shutdown..."),
        }
    }

    /// Close every live websocket with `4200 Server shutting down` at once.
    /// Used by direct `stop()` callers; the signal path uses
    /// [`Self::close_all_connections_paced`].
    pub(crate) async fn close_all_connections(&self) {
        self.close_shutdown_targets(Duration::ZERO, &CancellationToken::new())
            .await;
    }

    /// Close every live websocket with `4200 Server shutting down` so clients
    /// reconnect before the listener grace period or an LB deregistration
    /// cutoff ends. Waits `shutdown_close_delay_ms` first (while `/ready`
    /// already reports 503) and spreads the closes over
    /// `shutdown_close_spread_ms` so a node's whole population does not
    /// reconnect onto the remaining nodes in the same instant. Cancelling
    /// `cancel` (a second shutdown signal) closes the remainder immediately.
    pub(crate) async fn close_all_connections_paced(&self, cancel: &CancellationToken) {
        let delay = Duration::from_millis(self.config.shutdown_close_delay_ms);
        let spread = Duration::from_millis(self.config.shutdown_close_spread_ms);
        if !delay.is_zero() {
            info!(
                delay_ms = self.config.shutdown_close_delay_ms,
                "waiting before closing connections so load balancers observe draining"
            );
            tokio::select! {
                _ = tokio::time::sleep(delay) => {}
                _ = cancel.cancelled() => {}
            }
        }
        self.close_shutdown_targets(spread, cancel).await;
    }

    async fn close_shutdown_targets(&self, spread: Duration, cancel: &CancellationToken) {
        use WsShutdownCloseOutcome as Outcome;

        let targets = self.collect_shutdown_targets().await;
        let total = targets.len();
        if total == 0 {
            debug!("drain collected no sockets");
        }

        let metrics = self.handler.metrics().as_deref();
        let outcomes = Arc::new(DrainOutcomeCounts::default());
        close_in_batches(targets, spread, cancel, {
            let outcomes = Arc::clone(&outcomes);
            move |(namespace, target)| {
                let outcomes = Arc::clone(&outcomes);
                async move {
                    let socket = namespace.get_connection(&target.socket_id);
                    if let Some(outcome) = target
                        .close(socket.as_ref(), ShutdownCloseTarget::TIMEOUT)
                        .await
                    {
                        outcomes.record(outcome);
                        if let Some(metrics) = metrics {
                            metrics.mark_ws_shutdown_close(outcome);
                        }
                    }
                }
            }
        })
        .await;

        // A second sweep (stop() or a second listener) finds the same sockets
        // but every close reports None, so nothing is recorded: stay quiet.
        if outcomes.total() > 0 {
            info!(
                targets = total,
                flushed = outcomes.count(Outcome::Flushed),
                already_gone = outcomes.count(Outcome::AlreadyGone),
                already_closing = outcomes.count(Outcome::AlreadyClosing),
                queue_full = outcomes.count(Outcome::QueueFull),
                write_failed = outcomes.count(Outcome::WriteFailed),
                lock_timeout = outcomes.count(Outcome::LockTimeout),
                flush_timeout = outcomes.count(Outcome::FlushTimeout),
                "shutdown drain complete"
            );
            let failed = outcomes.failed();
            if failed > 0 {
                warn!(
                    failed,
                    targets = total,
                    "some sockets could not be closed with 4200"
                );
            }
        }
    }

    async fn collect_shutdown_targets(&self) -> Vec<(Arc<Namespace>, ShutdownCloseTarget)> {
        let mut targets = Vec::new();

        match self.state.connection_manager.get_namespaces().await {
            Ok(namespaces_vec) => {
                for (_app_id, namespace) in namespaces_vec {
                    targets.reserve(namespace.sockets.len());
                    targets.extend(
                        namespace
                            .sockets
                            .iter()
                            .map(|socket| (Arc::clone(&namespace), socket.shutdown_close_target())),
                    );
                }
            }
            Err(e) => {
                warn!(error = %e, "failed to get namespaces during shutdown");
            }
        }

        info!(
            connection_count = targets.len(),
            "collected connections to cleanup"
        );
        targets
    }

    pub(crate) async fn stop(&self) -> Result<()> {
        info!("Stopping server...");
        self.state.running.store(false, Ordering::SeqCst);
        self.handler.shutdown_ai_workers().await;

        // Connections were already closed with 4200 by the first shutdown
        // signal; this covers direct stop() callers that skip the signal path.
        self.close_all_connections().await;

        // Keep adapters, caches and queue workers alive until every disconnect producer
        // has finished. Presence leases retain their reconnect suppression deadlines.
        let drain_timeout =
            Duration::from_millis(self.config.queue.reliability.shutdown_timeout_ms);
        match tokio::time::timeout(drain_timeout, self.drain_shutdown_webhooks()).await {
            Ok(Ok(job_count)) => info!(job_count, "shutdown webhook drain completed"),
            Ok(Err(error)) => error!(error = %error, "shutdown webhook drain failed"),
            Err(error) => warn!(
                error = %error,
                timeout_ms = self.config.queue.reliability.shutdown_timeout_ms,
                "shutdown webhook drain timed out, pending lifecycle events may be lost"
            ),
        }
        self.state.cleanup_cancellation.cancel();

        // Keep this node's presence visible to peers until its leases and reconnect
        // checks finish. NodeDead removes its replicated presence from peer registries.
        if !self.config.server_role.is_api()
            && let Err(e) = self
                .state
                .connection_manager
                .announce_node_departure()
                .await
        {
            warn!(error = %e, "failed to announce node departure");
        }

        #[cfg(all(feature = "push", feature = "monolith"))]
        {
            for handle in &self.state.push_worker_handles {
                handle.abort();
            }
            info!(
                worker_count = self.state.push_worker_handles.len(),
                "aborted push worker supervisor tasks"
            );
        }

        // Stop delta compression cleanup task gracefully
        #[cfg(feature = "delta")]
        self.state.delta_compression.stop_cleanup_task().await;

        // Disconnect from backend services
        if let Some(queue_manager_arc) = &self.state.queue_manager
            && let Err(e) = queue_manager_arc.disconnect().await
        {
            warn!(error = %e, "error disconnecting queue manager");
        }
        if let Err(e) = self.state.cache_manager.disconnect().await {
            warn!(error = %e, "error disconnecting cache manager");
        }

        // Clean up Unix socket file if it exists (with race condition handling)
        #[cfg(unix)]
        if self.config.unix_socket.enabled {
            let path = std::path::PathBuf::from(&self.config.unix_socket.path);
            match tokio::fs::remove_file(&path).await {
                Ok(()) => {
                    info!(socket_path = %self.config.unix_socket.path, "removed unix socket file");
                }
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                    debug!(socket_path = %path.display(), "unix socket file was already removed");
                }
                Err(e) => {
                    warn!(error = %e, "failed to remove unix socket file during shutdown");
                }
            }
        }

        info!("Server stopped");
        Ok(())
    }

    async fn drain_shutdown_webhooks(&self) -> Result<usize> {
        self.handler.drain_connection_cleanup().await;
        self.state.cleanup_cancellation.cancel();
        let workers = std::mem::take(&mut *self.state.cleanup_worker_handles.lock().await);
        let mut worker_error = None;
        for (worker_id, worker) in workers.into_iter().enumerate() {
            if let Err(error) = worker.await {
                warn!(worker_id, error = %error, "cleanup worker failed during shutdown");
                worker_error.get_or_insert(error);
            }
        }
        // A failed worker must not discard work produced by healthy workers. Finish
        // the remaining drain within the caller's budget before reporting its error.
        self.handler
            .presence_manager()
            .drain_pending_removals()
            .await;
        let job_count = self.state.webhooks_integration.shutdown().await?;
        match worker_error {
            Some(error) => Err(Error::Internal(format!("cleanup worker failed: {error}"))),
            None => Ok(job_count),
        }
    }
}

/// Terminal outcome of every socket selected for the drain. The counter metric
/// alone is not enough to verify a drain: the pod stops being scrapeable when
/// it turns not-ready, which is before these closes run.
#[derive(Default)]
struct DrainOutcomeCounts {
    flushed: AtomicUsize,
    already_gone: AtomicUsize,
    already_closing: AtomicUsize,
    queue_full: AtomicUsize,
    write_failed: AtomicUsize,
    lock_timeout: AtomicUsize,
    flush_timeout: AtomicUsize,
}

impl DrainOutcomeCounts {
    fn record(&self, outcome: WsShutdownCloseOutcome) {
        self.counter(outcome).fetch_add(1, Ordering::Relaxed);
    }

    fn count(&self, outcome: WsShutdownCloseOutcome) -> usize {
        self.counter(outcome).load(Ordering::Relaxed)
    }

    fn total(&self) -> usize {
        WsShutdownCloseOutcome::ALL
            .into_iter()
            .map(|outcome| self.count(outcome))
            .sum()
    }

    fn failed(&self) -> usize {
        WsShutdownCloseOutcome::ALL
            .into_iter()
            .filter(|outcome| {
                matches!(
                    outcome,
                    WsShutdownCloseOutcome::QueueFull
                        | WsShutdownCloseOutcome::WriteFailed
                        | WsShutdownCloseOutcome::LockTimeout
                        | WsShutdownCloseOutcome::FlushTimeout
                )
            })
            .map(|outcome| self.count(outcome))
            .sum()
    }

    fn counter(&self, outcome: WsShutdownCloseOutcome) -> &AtomicUsize {
        use WsShutdownCloseOutcome as Outcome;
        match outcome {
            Outcome::Flushed => &self.flushed,
            Outcome::AlreadyGone => &self.already_gone,
            Outcome::AlreadyClosing => &self.already_closing,
            Outcome::QueueFull => &self.queue_full,
            Outcome::WriteFailed => &self.write_failed,
            Outcome::LockTimeout => &self.lock_timeout,
            Outcome::FlushTimeout => &self.flush_timeout,
        }
    }
}

/// Granularity of paced shutdown closes: connections are closed in at most
/// one batch per tick of the spread window.
const SHUTDOWN_CLOSE_TICK: Duration = Duration::from_millis(10);

/// Runs `close` for every item, spreading the work evenly over `spread` in
/// batches no more frequent than [`SHUTDOWN_CLOSE_TICK`]. A zero `spread`
/// closes everything at once; cancelling `cancel` closes the remainder at once.
async fn close_in_batches<T, F, Fut>(
    items: Vec<T>,
    spread: Duration,
    cancel: &CancellationToken,
    close: F,
) where
    F: Fn(T) -> Fut,
    Fut: Future<Output = ()>,
{
    let total = items.len();
    if total == 0 {
        info!("No connections to cleanup.");
        return;
    }

    let ticks = (spread.as_millis() / SHUTDOWN_CLOSE_TICK.as_millis()).max(1);
    let max_batches = usize::try_from(ticks).unwrap_or(usize::MAX).min(total);
    let batch_size = total.div_ceil(max_batches);
    // Rounding the batch size up can leave fewer batches than ticks; pace
    // over the batches that actually exist so the last lands near `spread`.
    let batches = total.div_ceil(batch_size);
    let interval = spread / u32::try_from(batches).unwrap_or(u32::MAX);
    if batches > 1 {
        info!(
            connection_count = total,
            spread_ms = spread.as_millis() as u64,
            batch_size,
            "closing connections spread over the shutdown window"
        );
    }

    let started = tokio::time::Instant::now();
    let mut remaining = items.into_iter();
    let mut in_flight = FuturesUnordered::new();
    let mut batch_index: u32 = 0;
    loop {
        let take = if cancel.is_cancelled() {
            remaining.len()
        } else {
            batch_size
        };
        for item in remaining.by_ref().take(take) {
            in_flight.push(close(item));
        }
        if remaining.len() == 0 {
            while in_flight.next().await.is_some() {}
            break;
        }
        batch_index = batch_index.saturating_add(1);
        let next_tick = started + interval * batch_index;
        // Drain finished closes while waiting for the next batch so a slow TCP
        // flush cannot delay the schedule and burst the backlog later.
        loop {
            tokio::select! {
                biased;
                _ = cancel.cancelled() => break,
                _ = tokio::time::sleep_until(next_tick) => break,
                Some(()) = in_flight.next(), if !in_flight.is_empty() => {}
            }
        }
    }
    info!("All connection cleanup tasks have been processed.");
}

/// Runs `server` until a shutdown signal, closes existing connections via
/// `on_shutdown` (typically with code 4200 so clients reconnect immediately),
/// and keeps the listener open until `grace_period` after the signal so load
/// balancers can observe the 503s from `/up` and `/ready` before it closes.
/// The listener keeps serving while `on_shutdown` runs. A second signal
/// cancels the token passed to `on_shutdown` (which should then finish its
/// closes at once) and ends the grace period early.
async fn serve_until_shutdown<F, S, T>(
    server: F,
    shutdown: impl Fn() -> S,
    running: &AtomicBool,
    grace_period: Duration,
    on_shutdown: Option<impl FnOnce(CancellationToken) -> T>,
    name: &str,
) where
    F: IntoFuture<Output = std::io::Result<()>>,
    S: Future<Output = ()>,
    T: Future<Output = ()>,
{
    let server = server.into_future();
    tokio::pin!(server);

    tokio::select! {
        result = &mut server => {
            if let Err(err) = result {
                error!(error = %err, "{name} server error");
            }
            return;
        }
        _ = shutdown() => {
            info!("Shutdown signal received, stopping {name} server...");
            running.store(false, Ordering::SeqCst);
        }
    }
    let grace_deadline = tokio::time::Instant::now() + grace_period;

    // Close existing connections inside the grace period so clients get the
    // WebSocket Close frame (4200) instead of an LB cutoff or process kill.
    if let Some(on_shutdown) = on_shutdown {
        let cancel = CancellationToken::new();
        let closing = on_shutdown(cancel.clone());
        tokio::pin!(closing);
        tokio::select! {
            () = &mut closing => {}
            result = &mut server => {
                if let Err(err) = result {
                    error!(error = %err, "{name} server error");
                }
                closing.await;
                return;
            }
            _ = shutdown() => {
                info!("Second shutdown signal received, closing remaining connections now");
                cancel.cancel();
                closing.await;
                return;
            }
        }
    }

    if grace_period.is_zero() {
        return;
    }

    info!(
        grace_period_s = grace_period.as_secs(),
        "reporting not ready before closing {name} listener"
    );
    tokio::select! {
        result = &mut server => {
            if let Err(err) = result {
                error!(error = %err, "{name} server error");
            }
        }
        _ = tokio::time::sleep_until(grace_deadline) => {}
        _ = shutdown() => {
            info!("Second shutdown signal received, ending grace period early");
        }
    }
}

fn make_https(host: &str, uri: Uri, https_port: u16) -> core::result::Result<Uri, BoxError> {
    let mut parts = uri.into_parts();
    parts.scheme = Some(http::uri::Scheme::HTTPS);

    if parts.path_and_query.is_none() {
        parts.path_and_query = Some("/".parse().unwrap());
    }

    let authority_val: Authority = host
        .parse()
        .map_err(|e| format!("Failed to parse host '{host}' into authority: {e}"))?;

    let bare_host_str = authority_val.host();

    parts.authority = Some(
        format!("{bare_host_str}:{https_port}")
            .parse()
            .map_err(|e| {
                format!("Failed to create new authority '{bare_host_str}:{https_port}': {e}")
            })?,
    );

    Uri::from_parts(parts).map_err(Into::into)
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::routing::get;
    use sockudo_core::app::{App, AppPolicy};
    use sockudo_core::metrics::WsShutdownCloseOutcome;
    use sockudo_core::webhook_types::Webhook;
    use sockudo_core::websocket::{ConnectionStatus, SocketId};
    use std::time::Instant;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;

    /// Serves `GET /` with the listener's HTTP/1 keep-alive settings.
    async fn keep_alive_server(timeout_seconds: u64) -> SocketAddr {
        let handle = axum_server::Handle::new();
        let mut server =
            axum_server::bind("127.0.0.1:0".parse::<SocketAddr>().unwrap()).handle(handle.clone());
        configure_http1_keep_alive(server.http_builder(), timeout_seconds);
        let app = Router::new().route("/", get(|| async { "ok" }));
        tokio::spawn(server.serve(app.into_make_service()));
        handle.listening().await.expect("server listening")
    }

    /// Sends one request and reads its whole response (headers and the 2-byte body).
    async fn round_trip(stream: &mut TcpStream) -> String {
        stream
            .write_all(b"GET / HTTP/1.1\r\nHost: localhost\r\n\r\n")
            .await
            .unwrap();
        let mut response = Vec::new();
        let mut chunk = [0u8; 512];
        while !response.ends_with(b"\r\n\r\nok") {
            let read = tokio::time::timeout(Duration::from_secs(5), stream.read(&mut chunk))
                .await
                .expect("response in time")
                .unwrap();
            assert!(read > 0, "connection closed before the response ended");
            response.extend_from_slice(&chunk[..read]);
        }
        String::from_utf8(response).unwrap().to_ascii_lowercase()
    }

    async fn closed_by_peer(stream: &mut TcpStream, within: Duration) -> bool {
        let mut byte = [0u8; 1];
        matches!(
            tokio::time::timeout(within, stream.read(&mut byte)).await,
            Ok(Ok(0)) | Ok(Err(_))
        )
    }

    #[tokio::test]
    async fn http1_keep_alive_reuses_connection_then_closes_it_when_idle() {
        let addr = keep_alive_server(1).await;
        let mut stream = TcpStream::connect(addr).await.unwrap();

        let first = round_trip(&mut stream).await;
        let second = round_trip(&mut stream).await;
        assert!(first.starts_with("http/1.1 200"), "{first}");
        assert!(second.starts_with("http/1.1 200"), "{second}");
        assert!(!first.contains("connection: close"), "{first}");

        assert!(
            closed_by_peer(&mut stream, Duration::from_secs(4)).await,
            "idle keep-alive connection should be closed after the timeout"
        );
    }

    #[tokio::test]
    async fn http1_keep_alive_zero_closes_after_each_response() {
        let addr = keep_alive_server(0).await;
        let mut stream = TcpStream::connect(addr).await.unwrap();

        let response = round_trip(&mut stream).await;
        assert!(response.contains("connection: close"), "{response}");
        assert!(closed_by_peer(&mut stream, Duration::from_secs(2)).await);
    }

    async fn assert_worker_failure_still_drains_webhooks(cancel_worker: bool) {
        let delivered = Arc::new(std::sync::Mutex::new(Vec::<serde_json::Value>::new()));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let receiver = Router::new().route(
            "/hook",
            axum::routing::post({
                let delivered = delivered.clone();
                move |axum::Json(body): axum::Json<serde_json::Value>| {
                    let delivered = delivered.clone();
                    async move {
                        delivered.lock().unwrap().push(body);
                    }
                }
            }),
        );
        let receiver = tokio::spawn(async move { axum::serve(listener, receiver).await.unwrap() });
        let config = serde_json::from_value(serde_json::json!({
            "adapter": {"driver": "local"},
            "cache": {"driver": "memory"},
            "queue": {"driver": "memory"},
            // CI enables push; this local fixture explicitly opts into memory drivers.
            "push": {"storage_driver": "memory", "queue_driver": "memory", "allow_memory_drivers": true},
            "metrics": {"enabled": false},
            "rate_limiter": {"enabled": false},
            "cleanup": {"async_enabled": false},
            "webhooks": {"batching": {"enabled": true, "duration": 60_000, "size": 100}}
        }))
        .unwrap();
        let server = SockudoServer::new(config).await.unwrap();
        server.state.running.store(false, Ordering::SeqCst);
        let app = App::from_policy(
            "drain-test".into(),
            "key".into(),
            "secret".into(),
            true,
            AppPolicy {
                webhooks: Some(vec![Webhook {
                    url: Some(format!("http://{addr}/hook").parse().unwrap()),
                    event_types: vec!["member_removed".into()],
                    ..Default::default()
                }]),
                ..Default::default()
            },
        );
        server
            .state
            .app_manager
            .create_app(app.clone())
            .await
            .unwrap();
        let failed_worker = if cancel_worker {
            let worker = tokio::spawn(std::future::pending::<()>());
            worker.abort();
            worker
        } else {
            tokio::spawn(async { panic!("injected cleanup worker failure") })
        };
        while !failed_worker.is_finished() {
            tokio::task::yield_now().await;
        }
        let (finish_worker, worker_release) = tokio::sync::oneshot::channel();
        let (finish_producer, producer_release) = tokio::sync::oneshot::channel();
        let (worker_finished, worker_done) = tokio::sync::oneshot::channel();
        let healthy_worker = tokio::spawn({
            let webhooks = server.state.webhooks_integration.clone();
            let app = app.clone();
            async move {
                worker_release.await.unwrap();
                webhooks.spawn_deferred({
                    let webhooks = webhooks.clone();
                    async move {
                        producer_release.await.unwrap();
                        webhooks
                            .send_member_removed(&app, "presence-room", "healthy-user")
                            .await
                            .unwrap();
                    }
                });
                worker_finished.send(()).unwrap();
            }
        });
        *server.state.cleanup_worker_handles.lock().await = vec![failed_worker, healthy_worker];

        let mut drain = std::pin::pin!(server.drain_shutdown_webhooks());
        assert!(
            futures_util::poll!(&mut drain).is_pending(),
            "a failed worker must not skip the healthy worker"
        );
        finish_worker.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(2), worker_done)
            .await
            .unwrap()
            .unwrap();
        assert!(
            futures_util::poll!(&mut drain).is_pending(),
            "the healthy worker's deferred producer must also drain"
        );
        finish_producer.send(()).unwrap();
        let error = tokio::time::timeout(Duration::from_secs(2), &mut drain)
            .await
            .unwrap()
            .unwrap_err();
        assert!(error.to_string().contains("cleanup worker failed"));
        {
            let jobs = delivered.lock().unwrap();
            assert_eq!(
                jobs.len(),
                1,
                "the final batch must reach the receiver before returning the worker error"
            );
            assert_eq!(
                jobs[0]["events"][0]["user_id"].as_str(),
                Some("healthy-user")
            );
        }
        assert!(
            server
                .state
                .webhooks_integration
                .send_member_removed(&app, "presence-room", "late-user")
                .await
                .is_err()
        );
        server.stop().await.unwrap();
        receiver.abort();
    }

    #[tokio::test]
    async fn panicked_cleanup_worker_does_not_skip_webhook_drain() {
        assert_worker_failure_still_drains_webhooks(false).await;
    }

    #[tokio::test]
    async fn cancelled_cleanup_worker_does_not_skip_webhook_drain() {
        assert_worker_failure_still_drains_webhooks(true).await;
    }

    async fn shutdown_socket_pair() -> (
        Arc<Namespace>,
        sockudo_core::websocket::WebSocketRef,
        sockudo_ws::axum_integration::WebSocketReader,
        TcpStream,
    ) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let peer = tokio::net::TcpSocket::new_v4().unwrap();
        peer.set_recv_buffer_size(4096).unwrap();
        let (peer, accepted) = tokio::join!(
            peer.connect(listener.local_addr().unwrap()),
            listener.accept(),
        );
        let (stream, _) = accepted.unwrap();
        let (reader, writer) =
            sockudo_ws::axum_integration::WebSocket::from_tcp(stream, Default::default()).split();

        let namespace = Arc::new(Namespace::new("shutdown-test".into()));
        let socket_id = SocketId::new();
        let socket = sockudo_core::websocket::WebSocketRef::new(
            sockudo_core::websocket::WebSocket::new(socket_id, writer),
        );
        namespace.sockets.insert(socket_id, socket.clone());
        (namespace, socket, reader, peer.unwrap())
    }

    #[tokio::test]
    async fn shutdown_reports_lock_timeout_before_starting_close() {
        let (_namespace, socket, _reader, _peer) = shutdown_socket_pair().await;
        let guard = socket.inner.lock().await;
        let outcome = socket
            .shutdown_close_target()
            .close(Some(&socket), Duration::from_millis(25))
            .await;

        assert_eq!(outcome, Some(WsShutdownCloseOutcome::LockTimeout));
        assert_eq!(guard.state.status, ConnectionStatus::Active);
        assert!(socket.shutdown_token.is_cancelled());
    }

    #[tokio::test]
    async fn shutdown_reports_flush_timeout_if_writer_is_blocked() {
        let (_namespace, socket, _reader, _peer) = shutdown_socket_pair().await;
        {
            // The peer keeps its small receive window open without reading.
            let guard = socket.inner.lock().await;
            guard
                .message_sender
                .send(sockudo_ws::Message::Binary(vec![0; 8 * 1024 * 1024].into()))
                .unwrap();
        }
        let outcome = socket
            .shutdown_close_target()
            .close(Some(&socket), Duration::from_millis(100))
            .await;

        assert_eq!(outcome, Some(WsShutdownCloseOutcome::FlushTimeout));
        assert_eq!(
            socket.inner.lock().await.state.status,
            ConnectionStatus::Closed
        );
        assert!(socket.shutdown_token.is_cancelled());
    }

    #[tokio::test]
    async fn shutdown_snapshot_does_not_recount_a_late_close_after_removal() {
        let (namespace, socket, _reader, _peer) = shutdown_socket_pair().await;
        let snapshot = socket.shutdown_close_target();
        let outcome = socket
            .shutdown_close_target()
            .close(Some(&socket), Duration::from_secs(2))
            .await;
        assert_eq!(outcome, Some(WsShutdownCloseOutcome::Flushed));

        namespace.remove_connection(&socket.socket_id);
        let gone = namespace.get_connection(&snapshot.socket_id);
        assert_eq!(snapshot.close(gone.as_ref(), Duration::ZERO).await, None);
    }

    #[tokio::test]
    async fn shutdown_duplicate_finishes_if_first_lookup_found_no_socket() {
        let (_namespace, socket, _reader, _peer) = shutdown_socket_pair().await;
        let target = socket.shutdown_close_target();
        assert_eq!(
            target.close(None, Duration::ZERO).await,
            Some(WsShutdownCloseOutcome::AlreadyGone)
        );
        assert_eq!(
            tokio::time::timeout(
                Duration::from_secs(1),
                target.close(Some(&socket), Duration::ZERO)
            )
            .await
            .expect("no shutdown Close is still running"),
            None
        );
        assert!(!socket.shutdown_token.is_cancelled());
    }

    #[tokio::test]
    async fn shutdown_waiter_reports_when_the_first_owner_is_cancelled() {
        let (_namespace, socket, _reader, _peer) = shutdown_socket_pair().await;
        let guard = socket.inner.lock().await;
        let target = socket.shutdown_close_target();
        let budget = Duration::from_secs(2);
        let mut owner = Box::pin(target.close(Some(&socket), budget));
        let mut waiter = Box::pin(target.close(Some(&socket), budget));
        assert!(futures_util::poll!(owner.as_mut()).is_pending());
        assert!(futures_util::poll!(waiter.as_mut()).is_pending());

        drop(owner);
        assert!(socket.shutdown_token.is_cancelled());
        drop(guard);

        assert_eq!(
            tokio::time::timeout(budget, waiter).await.unwrap(),
            Some(WsShutdownCloseOutcome::AlreadyGone)
        );
        assert_eq!(target.close(Some(&socket), budget).await, None);
    }

    #[tokio::test]
    async fn shutdown_does_not_claim_a_socket_that_reached_eof_while_waiting_for_lock() {
        use sockudo_core::websocket::DisconnectCause;

        let (_namespace, socket, _reader, _peer) = shutdown_socket_pair().await;
        let guard = socket.inner.lock().await;
        let target = socket.shutdown_close_target();
        let close = target.close(Some(&socket), Duration::from_secs(2));
        tokio::pin!(close);
        assert!(futures_util::poll!(&mut close).is_pending());
        let termination = socket.termination_handle();
        termination.finish_reader_eof().await;
        drop(guard);

        assert_eq!(close.await, Some(WsShutdownCloseOutcome::AlreadyGone));
        assert_eq!(termination.cause(), DisconnectCause::TransportEof);
    }

    async fn ready_status_line(addr: SocketAddr) -> std::io::Result<String> {
        let mut stream = TcpStream::connect(addr).await?;
        stream
            .write_all(b"GET /ready HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            .await?;
        let mut response = String::new();
        stream.read_to_string(&mut response).await?;
        Ok(response.lines().next().unwrap_or_default().to_string())
    }

    struct TestServer {
        addr: SocketAddr,
        running: Arc<AtomicBool>,
        signal: Arc<tokio::sync::Notify>,
        handle: tokio::task::JoinHandle<()>,
    }

    async fn spawn_test_server(grace_period: Duration) -> TestServer {
        let running = Arc::new(AtomicBool::new(true));
        let flag = running.clone();
        let app = Router::new().route(
            "/ready",
            get(move || {
                let flag = flag.clone();
                async move {
                    if flag.load(Ordering::SeqCst) {
                        StatusCode::OK
                    } else {
                        StatusCode::SERVICE_UNAVAILABLE
                    }
                }
            }),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let signal = Arc::new(tokio::sync::Notify::new());

        let server_running = running.clone();
        let server_signal = signal.clone();
        let handle = tokio::spawn(async move {
            serve_until_shutdown(
                axum::serve(listener, app),
                || {
                    let signal = server_signal.clone();
                    async move { signal.notified().await }
                },
                &server_running,
                grace_period,
                None::<fn(CancellationToken) -> std::future::Ready<()>>,
                "test",
            )
            .await;
        });

        TestServer {
            addr,
            running,
            signal,
            handle,
        }
    }

    async fn wait_until_draining(running: &AtomicBool) {
        tokio::time::timeout(Duration::from_secs(5), async {
            while running.load(Ordering::SeqCst) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("running flag was not cleared after the shutdown signal");
    }

    #[tokio::test]
    async fn listener_stays_open_and_reports_draining_during_grace_period() {
        let grace_period = Duration::from_millis(500);
        let server = spawn_test_server(grace_period).await;

        assert_eq!(
            ready_status_line(server.addr).await.unwrap(),
            "HTTP/1.1 200 OK"
        );

        let signalled_at = Instant::now();
        server.signal.notify_one();
        wait_until_draining(&server.running).await;

        assert_eq!(
            ready_status_line(server.addr).await.unwrap(),
            "HTTP/1.1 503 Service Unavailable"
        );

        server.handle.await.unwrap();
        assert!(signalled_at.elapsed() >= grace_period);
        assert!(ready_status_line(server.addr).await.is_err());
    }

    #[tokio::test]
    async fn second_signal_ends_grace_period_early() {
        let server = spawn_test_server(Duration::from_secs(60)).await;

        server.signal.notify_one();
        wait_until_draining(&server.running).await;
        server.signal.notify_one();

        tokio::time::timeout(Duration::from_secs(5), server.handle)
            .await
            .expect("grace period did not end on the second signal")
            .unwrap();
    }

    /// The on_shutdown hook must run before the grace period elapses so
    /// existing connections receive their Close frame (4200) while the
    /// listener is still open, instead of being cut by a process kill or LB
    /// deregistration first.
    #[tokio::test]
    async fn on_shutdown_closes_connections_before_grace_period_ends() {
        let closed_at: Arc<AtomicBool> = Arc::new(AtomicBool::new(false));
        let grace_period = Duration::from_millis(500);

        let running = Arc::new(AtomicBool::new(true));
        let signal = Arc::new(tokio::sync::Notify::new());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server_running = running.clone();
        let server_signal = signal.clone();
        let hook_closed = closed_at.clone();
        let handle = tokio::spawn(async move {
            serve_until_shutdown(
                axum::serve(
                    listener,
                    Router::new()
                        .route("/ready", get(|| async { StatusCode::SERVICE_UNAVAILABLE })),
                ),
                || {
                    let signal = server_signal.clone();
                    async move { signal.notified().await }
                },
                &server_running,
                grace_period,
                Some(move |_cancel: CancellationToken| {
                    let hook_closed = hook_closed.clone();
                    async move {
                        hook_closed.store(true, Ordering::SeqCst);
                    }
                }),
                "test",
            )
            .await;
        });

        signal.notify_one();
        wait_until_draining(&running).await;

        // The hook must have completed long before the 500 ms grace period ends.
        tokio::time::timeout(Duration::from_millis(100), async {
            while !closed_at.load(Ordering::SeqCst) {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("on_shutdown hook did not run before the grace period elapsed");

        // Listener must still be serving during the grace period.
        let mut stream = TcpStream::connect(addr).await.unwrap();
        stream
            .write_all(b"GET /ready HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        let mut response = String::new();
        stream.read_to_string(&mut response).await.unwrap();
        assert_eq!(
            response.lines().next().unwrap_or_default(),
            "HTTP/1.1 503 Service Unavailable"
        );

        handle.await.unwrap();
    }

    async fn record_close_times(
        count: usize,
        spread: Duration,
        cancel: &CancellationToken,
    ) -> Vec<Duration> {
        let started = Instant::now();
        let times = Arc::new(std::sync::Mutex::new(Vec::new()));
        close_in_batches((0..count).collect(), spread, cancel, |_item: usize| {
            let times = times.clone();
            async move { times.lock().unwrap().push(started.elapsed()) }
        })
        .await;
        Arc::try_unwrap(times).unwrap().into_inner().unwrap()
    }

    #[tokio::test]
    async fn a_slow_close_does_not_delay_later_batches() {
        let started = Instant::now();
        let times = Arc::new(std::sync::Mutex::new(Vec::new()));
        close_in_batches(
            (0..10).collect(),
            Duration::from_millis(200),
            &CancellationToken::new(),
            |item: usize| {
                let times = times.clone();
                async move {
                    if item == 0 {
                        tokio::time::sleep(Duration::from_secs(1)).await;
                    }
                    times.lock().unwrap().push((item, started.elapsed()));
                }
            },
        )
        .await;

        let times = Arc::try_unwrap(times).unwrap().into_inner().unwrap();
        let last_started = times
            .iter()
            .filter(|(item, _)| *item != 0)
            .map(|(_, elapsed)| *elapsed)
            .max()
            .unwrap();
        assert!(
            last_started < Duration::from_millis(700),
            "a slow close delayed later batches: last non-slow close at {last_started:?}"
        );
        assert_eq!(times.len(), 10);
    }

    #[tokio::test]
    async fn zero_spread_closes_every_connection_at_once() {
        let times = record_close_times(500, Duration::ZERO, &CancellationToken::new()).await;
        assert_eq!(times.len(), 500);
        assert!(times.iter().all(|t| *t < Duration::from_millis(50)));
    }

    #[tokio::test]
    async fn spread_closes_connections_evenly_over_the_window() {
        let spread = Duration::from_millis(300);
        let times = record_close_times(100, spread, &CancellationToken::new()).await;
        assert_eq!(times.len(), 100);

        let first = *times.iter().min().unwrap();
        let last = *times.iter().max().unwrap();
        assert!(
            first < Duration::from_millis(50),
            "first close at {first:?}"
        );
        // 25 batches of 4 connections, one every 12 ms.
        assert!(last >= Duration::from_millis(250), "last close at {last:?}");
        assert!(last < Duration::from_millis(600), "last close at {last:?}");
        let early = times
            .iter()
            .filter(|t| **t < Duration::from_millis(100))
            .count();
        assert!(early < 60, "{early} of 100 closed in the first third");
    }

    #[tokio::test]
    async fn cancelling_a_spread_closes_the_remainder_immediately() {
        let cancel = CancellationToken::new();
        let canceller = cancel.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(100)).await;
            canceller.cancel();
        });
        let started = Instant::now();
        let times = record_close_times(100, Duration::from_secs(30), &cancel).await;
        assert_eq!(times.len(), 100);
        assert!(started.elapsed() < Duration::from_secs(2));
    }

    /// The listener must keep answering `/ready` with 503 while a slow
    /// on_shutdown hook (delayed / spread closes) is still running, and the
    /// grace period is measured from the signal, not from the end of the hook.
    #[tokio::test]
    async fn listener_serves_while_paced_closes_run() {
        let grace_period = Duration::from_millis(600);
        let running = Arc::new(AtomicBool::new(true));
        let signal = Arc::new(tokio::sync::Notify::new());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let hook_done = Arc::new(AtomicBool::new(false));

        let server_running = running.clone();
        let server_signal = signal.clone();
        let hook_flag = hook_done.clone();
        let signalled_at = Instant::now();
        let handle = tokio::spawn(async move {
            serve_until_shutdown(
                axum::serve(
                    listener,
                    Router::new()
                        .route("/ready", get(|| async { StatusCode::SERVICE_UNAVAILABLE })),
                ),
                || {
                    let signal = server_signal.clone();
                    async move { signal.notified().await }
                },
                &server_running,
                grace_period,
                Some(move |_cancel: CancellationToken| async move {
                    tokio::time::sleep(Duration::from_millis(400)).await;
                    hook_flag.store(true, Ordering::SeqCst);
                }),
                "test",
            )
            .await;
        });

        signal.notify_one();
        wait_until_draining(&running).await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!hook_done.load(Ordering::SeqCst));
        assert_eq!(
            ready_status_line(addr).await.unwrap(),
            "HTTP/1.1 503 Service Unavailable"
        );

        handle.await.unwrap();
        assert!(hook_done.load(Ordering::SeqCst));
        let elapsed = signalled_at.elapsed();
        assert!(elapsed >= grace_period, "{elapsed:?}");
        assert!(elapsed < Duration::from_millis(950), "{elapsed:?}");
    }

    #[tokio::test]
    async fn second_signal_cancels_paced_closes() {
        let running = Arc::new(AtomicBool::new(true));
        let signal = Arc::new(tokio::sync::Notify::new());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let cancelled = Arc::new(AtomicBool::new(false));

        let server_running = running.clone();
        let server_signal = signal.clone();
        let hook_cancelled = cancelled.clone();
        let handle = tokio::spawn(async move {
            serve_until_shutdown(
                axum::serve(listener, Router::new()),
                || {
                    let signal = server_signal.clone();
                    async move { signal.notified().await }
                },
                &server_running,
                Duration::from_secs(60),
                Some(move |cancel: CancellationToken| async move {
                    cancel.cancelled().await;
                    hook_cancelled.store(true, Ordering::SeqCst);
                }),
                "test",
            )
            .await;
        });

        signal.notify_one();
        wait_until_draining(&running).await;
        signal.notify_one();

        tokio::time::timeout(Duration::from_secs(5), handle)
            .await
            .expect("second signal did not end paced closes")
            .unwrap();
        assert!(cancelled.load(Ordering::SeqCst));
    }

    #[test]
    fn drain_outcome_counts_cover_every_variant() {
        let counts = DrainOutcomeCounts::default();
        for outcome in WsShutdownCloseOutcome::ALL {
            counts.record(outcome);
        }
        for outcome in WsShutdownCloseOutcome::ALL {
            assert_eq!(counts.count(outcome), 1, "{outcome:?} counted once");
        }
        assert_eq!(
            counts.failed(),
            4,
            "queue_full, write_failed, lock_timeout and flush_timeout are failures"
        );
    }

    #[tokio::test]
    async fn drain_collects_registered_sockets() {
        use crate::http_handler::test_support::test_websocket_writer;
        use sockudo_core::websocket::WebSocketBufferConfig;

        let config = serde_json::from_value(serde_json::json!({
            "adapter": {"driver": "local"},
            "cache": {"driver": "memory"},
            "queue": {"driver": "memory"},
            "push": {"storage_driver": "memory", "queue_driver": "memory", "allow_memory_drivers": true},
            "metrics": {"enabled": false},
            "rate_limiter": {"enabled": false},
            "cleanup": {"async_enabled": false}
        }))
        .unwrap();
        let server = SockudoServer::new(config).await.unwrap();
        assert!(
            server.collect_shutdown_targets().await.is_empty(),
            "a fresh server has nothing to drain"
        );

        let app = App::from_policy(
            "drain-targets".into(),
            "key".into(),
            "secret".into(),
            true,
            AppPolicy::default(),
        );
        server
            .state
            .app_manager
            .create_app(app.clone())
            .await
            .unwrap();

        let socket_id = SocketId::new();
        server
            .state
            .connection_manager
            .add_socket(
                socket_id,
                test_websocket_writer().await,
                &app.id,
                server.state.app_manager.clone(),
                WebSocketBufferConfig::default(),
                sockudo_protocol::ProtocolVersion::V2,
                sockudo_protocol::WireFormat::Json,
                true,
                sockudo_protocol::AppendMode::Delta,
            )
            .await
            .unwrap();

        assert_eq!(
            server.collect_shutdown_targets().await.len(),
            1,
            "drain must see the registered socket"
        );
    }
}
