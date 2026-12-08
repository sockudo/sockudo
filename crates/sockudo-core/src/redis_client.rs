//! Shared standalone and Sentinel-aware Redis connection provider.
//!
//! Command connections are cached and cheap to clone. Worker/listener paths can
//! request a fresh connection so a blocking command never stalls unrelated work.
//!
//! Sentinel-backed clients watch the primary address in the background. When
//! Sentinel promotes a new primary, cached connections are dropped so the next
//! caller reconnects to it, and [`MasterChanges`] wakes long-lived listeners
//! (Pub/Sub) so they can resubscribe.
//!
//! Standalone clients check the role of the server behind their cached
//! connections instead. A failover that moves a DNS endpoint leaves open
//! connections on the demoted primary; when one answers `ROLE` as a replica,
//! the same reconnect and [`MasterChanges`] notification happen.
//!
//! Cluster connections do not retry initial node discovery on their own;
//! use [`cluster_connect_with_retry`] at startup.

use std::sync::{Arc, Weak};
use std::time::Duration;

use parking_lot::Mutex;
use redis::aio::{ConnectionManager, ConnectionManagerConfig, MultiplexedConnection, PubSub};
use redis::sentinel::{SentinelClient, SentinelClientBuilder, SentinelServerType};
use redis::{
    ClientTlsConfig, ConnectionAddr, IntoConnectionInfo, RedisConnectionInfo, TlsCertificates,
    TlsMode,
};
use tokio::sync::{Notify, watch};
use tracing::{debug, info, warn};

use crate::error::{Error, Result};
use crate::options::{RedisTlsOptions, SentinelSpec};

/// Maximum number of connection attempts before giving up.
const CONNECT_MAX_RETRIES: usize = 5;

/// Exponential backoff multiplier between retries.
const CONNECT_EXPONENT_BASE: f32 = 2.0;

/// Upper bound on the delay between retries.
const CONNECT_MAX_DELAY: Duration = Duration::from_millis(5_000);

/// Initial delay (ms) for the cluster startup retry loop.
const CLUSTER_CONNECT_BASE_DELAY_MS: u64 = 200;

/// How often a Sentinel-backed client asks Sentinel for the current primary.
const SENTINEL_MASTER_CHECK_INTERVAL: Duration = Duration::from_secs(1);

/// Upper bound on a single Sentinel primary lookup, including connecting.
const SENTINEL_QUERY_TIMEOUT: Duration = Duration::from_secs(2);

/// How often a standalone client checks that its cached connections still
/// reach a primary.
const ROLE_CHECK_INTERVAL: Duration = Duration::from_secs(1);

/// Minimum spacing between `READONLY`-triggered cache resets on a standalone
/// client, so a burst of failing writes does not reconnect on every command.
const READ_ONLY_RESET_COOLDOWN: Duration = ROLE_CHECK_INTERVAL;

/// Upper bound on a single `ROLE` probe.
const ROLE_QUERY_TIMEOUT: Duration = Duration::from_secs(2);

/// Minimum spacing between role checks requested by failed commands.
const ROLE_WAKE_MIN_INTERVAL: Duration = Duration::from_millis(250);

/// Upper bound on the delay between reconnects while the endpoint keeps
/// answering as a replica (for example until DNS moves to the new primary).
const REPLICA_RECONNECT_MAX_DELAY: Duration = Duration::from_secs(10);

/// How often to re-emit a `warn` while a standalone endpoint keeps answering
/// as a replica (for example a misconfigured read-only reader endpoint).
const REPLICA_STILL_WARN_INTERVAL: Duration = Duration::from_secs(60);

pub fn connection_manager_config() -> ConnectionManagerConfig {
    ConnectionManagerConfig::new()
        .set_number_of_retries(CONNECT_MAX_RETRIES)
        .set_exponent_base(CONNECT_EXPONENT_BASE)
        .set_max_delay(CONNECT_MAX_DELAY)
}

enum ClientSource {
    Standalone(redis::Client),
    // redis-rs master resolution requires &mut SentinelClient. This lock only
    // serializes the short topology lookup and is never used on command hot paths.
    Sentinel(tokio::sync::Mutex<SentinelClient>),
}

/// What the background primary watcher needs to query Sentinel directly.
struct SentinelWatch {
    master_name: String,
    /// One client per configured Sentinel, with the Sentinel credentials/TLS.
    nodes: Vec<redis::Client>,
}

/// Host and port of a Redis primary, as Sentinel reports it.
type MasterAddr = (String, u16);

struct Inner {
    source: ClientSource,
    /// Present for Sentinel sources.
    sentinel_watch: Option<SentinelWatch>,
    manager_config: ConnectionManagerConfig,
    connection: Mutex<Option<ConnectionManager>>,
    events_connection: Mutex<Option<ConnectionManager>>,
    health_connection: Mutex<Option<ConnectionManager>>,
    /// Primary the most recent Sentinel resolution returned.
    master_addr: Mutex<Option<MasterAddr>>,
    /// Incremented each time the primary moves: a Sentinel promotion, or a
    /// standalone connection found on a replica.
    master_changes: watch::Sender<u64>,
    /// Wakes the standalone role watch ahead of its next poll.
    role_check: Arc<Notify>,
    /// When a `READONLY` reply last dropped the cached connections, so a burst
    /// of failing commands reconnects at most once per [`READ_ONLY_RESET_COOLDOWN`].
    last_read_only_reset: Mutex<Option<tokio::time::Instant>>,
}

impl Inner {
    fn clear_slots(&self) {
        *self.connection.lock() = None;
        *self.events_connection.lock() = None;
        *self.health_connection.lock() = None;
    }

    fn notify_primary_change(&self) {
        self.master_changes
            .send_modify(|generation| *generation = generation.wrapping_add(1));
    }

    /// Drops cached connections after one of them reached a replica and wakes
    /// listeners, so every consumer reconnects through the configured endpoint.
    fn replica_detected(&self) {
        self.clear_slots();
        self.notify_primary_change();
    }

    /// Drops the cached connections after a `READONLY` reply, unless that
    /// already happened less than [`READ_ONLY_RESET_COOLDOWN`] before `now`.
    /// Returns whether it did.
    fn reset_after_read_only(&self, now: tokio::time::Instant) -> bool {
        {
            // Held through the clear, so a concurrent caller that sees the cooldown
            // can't fetch the rejected connection before it is dropped.
            let mut last = self.last_read_only_reset.lock();
            if last.is_some_and(|at| now.duration_since(at) < READ_ONLY_RESET_COOLDOWN) {
                return false;
            }
            *last = Some(now);
            self.clear_slots();
        }
        ::metrics::counter!("sockudo_redis_standalone_readonly_resets_total").increment(1);
        true
    }

    fn cached_managers(&self) -> Vec<ConnectionManager> {
        [
            &self.connection,
            &self.events_connection,
            &self.health_connection,
        ]
        .into_iter()
        .filter_map(|slot| slot.lock().clone())
        .collect()
    }

    /// Records the primary Sentinel currently reports. When it differs from the
    /// one cached connections were built against, drops them and notifies
    /// listeners. Returns whether the primary changed.
    fn observe_master(&self, current: MasterAddr) -> bool {
        let previous = {
            let mut recorded = self.master_addr.lock();
            if recorded.as_ref() == Some(&current) {
                return false;
            }
            recorded.replace(current.clone())
        };
        let Some(previous) = previous else {
            return false;
        };
        info!(
            previous_master = %format_args!("{}:{}", previous.0, previous.1),
            current_master = %format_args!("{}:{}", current.0, current.1),
            "redis sentinel primary changed, reconnecting"
        );
        self.clear_slots();
        self.notify_primary_change();
        true
    }
}

/// Wakes a long-lived listener when the primary moves: a Sentinel promotion,
/// or a standalone endpoint whose connections reached a replica.
pub struct MasterChanges(watch::Receiver<u64>);

impl MasterChanges {
    /// Resolves after the next primary change and stays pending until then,
    /// so it is safe to `select!` on unconditionally.
    pub async fn changed(&mut self) {
        if self.0.changed().await.is_err() {
            std::future::pending::<()>().await;
        }
    }

    /// Marks every change so far as handled. Call before re-resolving the
    /// primary so a change that is already being acted on does not fire again.
    pub fn mark_seen(&mut self) {
        self.0.borrow_and_update();
    }
}

/// Cheap-to-clone handle over standalone Redis/rediss or a Sentinel primary.
#[derive(Clone)]
pub struct RedisClient {
    inner: Arc<Inner>,
}

/// Connection settings shared by standalone and Sentinel-backed Redis clients.
#[derive(Debug, Clone, Default)]
pub struct RedisClientOptions {
    /// Native Sentinel topology. When present, `url` is not parsed.
    pub sentinel: Option<SentinelSpec>,
    /// TLS settings for a direct Redis data connection.
    ///
    /// Sentinel clients use the TLS settings embedded in [`SentinelSpec`].
    pub tls: RedisTlsOptions,
    /// Optional command-response timeout for cached connection managers.
    pub response_timeout: Option<Duration>,
}

impl RedisClient {
    /// Wraps an already configured standalone client.
    pub async fn from_client(client: redis::Client) -> Result<Self> {
        Self::from_source(
            ClientSource::Standalone(client),
            None,
            connection_manager_config(),
        )
        .await
    }

    /// Connects and eagerly verifies the command path.
    pub async fn connect(url: &str, sentinel: Option<SentinelSpec>) -> Result<Self> {
        Self::connect_with_options(
            url,
            RedisClientOptions {
                sentinel,
                ..Default::default()
            },
        )
        .await
    }

    /// Connects with explicit direct-TLS and timeout settings.
    pub async fn connect_with_options(url: &str, options: RedisClientOptions) -> Result<Self> {
        let manager_config =
            connection_manager_config().set_response_timeout(options.response_timeout);

        let (source, sentinel_watch) = match options.sentinel {
            Some(spec) => (
                ClientSource::Sentinel(tokio::sync::Mutex::new(
                    build_sentinel_client(&spec).await?,
                )),
                Some(SentinelWatch {
                    master_name: spec.master_name.clone(),
                    nodes: build_sentinel_node_clients(&spec).await?,
                }),
            ),
            None => (
                ClientSource::Standalone(build_standalone_client(url, &options.tls).await?),
                None,
            ),
        };

        Self::from_source(source, sentinel_watch, manager_config).await
    }

    async fn from_source(
        source: ClientSource,
        sentinel_watch: Option<SentinelWatch>,
        manager_config: ConnectionManagerConfig,
    ) -> Result<Self> {
        let client = Self {
            inner: Arc::new(Inner {
                source,
                sentinel_watch,
                manager_config,
                connection: Mutex::new(None),
                events_connection: Mutex::new(None),
                health_connection: Mutex::new(None),
                master_addr: Mutex::new(None),
                master_changes: watch::Sender::new(0),
                role_check: Arc::new(Notify::new()),
                last_read_only_reset: Mutex::new(None),
            }),
        };
        let _ = client.command_connection().await?;
        let _ = client.events_connection().await?;
        match &client.inner.source {
            ClientSource::Sentinel(_) => spawn_master_watch(Arc::downgrade(&client.inner)),
            ClientSource::Standalone(_) => spawn_role_watch(
                Arc::downgrade(&client.inner),
                client.inner.role_check.clone(),
            ),
        }
        Ok(client)
    }

    async fn master_client(&self) -> Result<redis::Client> {
        match &self.inner.source {
            ClientSource::Standalone(client) => Ok(client.clone()),
            ClientSource::Sentinel(sentinel) => {
                let client = sentinel
                    .lock()
                    .await
                    .async_get_client()
                    .await
                    .map_err(|error| {
                        Error::Redis(format!("failed to resolve Redis Sentinel primary: {error}"))
                    })?;
                if let Some(addr) = master_addr_of(client.get_connection_info().addr()) {
                    self.inner.observe_master(addr);
                }
                Ok(client)
            }
        }
    }

    async fn build_manager_with_config(
        &self,
        manager_config: ConnectionManagerConfig,
    ) -> Result<ConnectionManager> {
        self.master_client()
            .await?
            .get_connection_manager_with_config(manager_config)
            .await
            .map_err(|error| Error::Redis(format!("failed to connect to Redis: {error}")))
    }

    async fn build_manager(&self) -> Result<ConnectionManager> {
        self.build_manager_with_config(self.inner.manager_config.clone())
            .await
    }

    async fn get_or_build(
        &self,
        slot: &Mutex<Option<ConnectionManager>>,
    ) -> Result<ConnectionManager> {
        if let Some(manager) = slot.lock().as_ref() {
            return Ok(manager.clone());
        }
        let manager = self.build_manager().await?;
        *slot.lock() = Some(manager.clone());
        Ok(manager)
    }

    pub async fn command_connection(&self) -> Result<ConnectionManager> {
        self.get_or_build(&self.inner.connection).await
    }

    pub async fn events_connection(&self) -> Result<ConnectionManager> {
        self.get_or_build(&self.inner.events_connection).await
    }

    /// Independent, reconnecting probe connection, reused across health checks.
    pub async fn health_connection(&self) -> Result<ConnectionManager> {
        self.get_or_build(&self.inner.health_connection).await
    }

    /// Returns an independently multiplexed connection suitable for a worker
    /// that may issue a blocking command.
    pub async fn fresh_connection_manager(&self) -> Result<ConnectionManager> {
        self.build_manager().await
    }

    /// Returns an independent connection manager with a caller-specific
    /// response timeout. Blocking-command users can extend the deadline beyond
    /// the server-side wait without changing cached command connections.
    pub async fn fresh_connection_manager_with_response_timeout(
        &self,
        response_timeout: Option<Duration>,
    ) -> Result<ConnectionManager> {
        let manager_config = self
            .inner
            .manager_config
            .clone()
            .set_response_timeout(response_timeout);
        self.build_manager_with_config(manager_config).await
    }

    /// Called after a failed command. A Sentinel client drops its cached
    /// connections so the next caller re-resolves the primary. A standalone
    /// client keeps them (the connection manager reconnects after I/O errors)
    /// and checks their role right away instead of at the next poll: a
    /// `READONLY` reply means a connection reached a replica, typically a
    /// primary demoted by failover, and is then rebuilt.
    pub fn invalidate(&self) {
        match self.inner.source {
            ClientSource::Sentinel(_) => self.inner.clear_slots(),
            ClientSource::Standalone(_) => self.inner.role_check.notify_one(),
        }
    }

    /// Like [`invalidate`](Self::invalidate), for a caller that has the
    /// command error. A Sentinel client drops its cached connections on every
    /// error, as `invalidate` does, because each rebuild re-resolves the
    /// primary. For a standalone client, `READONLY` means the connection
    /// reached a replica, so the cached connections are dropped right away
    /// without waiting for the role check to confirm it (it may be unable to,
    /// for example when `ROLE` is denied by ACLs). A rebuild there goes through
    /// the same endpoint, which can still lead to the replica, so this happens
    /// at most once per second.
    pub fn invalidate_for(&self, error: &redis::RedisError) {
        match self.inner.source {
            ClientSource::Sentinel(_) => self.inner.clear_slots(),
            ClientSource::Standalone(_) => {
                if is_read_only(error) {
                    self.inner
                        .reset_after_read_only(tokio::time::Instant::now());
                }
                self.inner.role_check.notify_one();
            }
        }
    }

    /// Drops cached connections when `error` is `READONLY`; a no-op otherwise,
    /// so a Sentinel client does not drop them on an unrelated command error
    /// and a standalone client does not wake the role check on non-topology
    /// failures.
    pub fn invalidate_if_read_only(&self, error: &redis::RedisError) {
        if is_read_only(error) {
            self.invalidate_for(error);
        }
    }

    /// Subscribes to primary changes: Sentinel promotions, and standalone
    /// connections found on a replica. Long-lived connections that are not
    /// rebuilt per call, such as Pub/Sub, should reconnect when it fires.
    #[must_use]
    pub fn master_changes(&self) -> MasterChanges {
        MasterChanges(self.inner.master_changes.subscribe())
    }

    #[must_use]
    pub fn is_sentinel(&self) -> bool {
        matches!(self.inner.source, ClientSource::Sentinel(_))
    }

    pub async fn pubsub(&self) -> Result<PubSub> {
        self.master_client()
            .await?
            .get_async_pubsub()
            .await
            .map_err(|error| {
                Error::Redis(format!("failed to get Redis pub/sub connection: {error}"))
            })
    }

    pub async fn multiplexed(&self) -> Result<MultiplexedConnection> {
        self.master_client()
            .await?
            .get_multiplexed_async_connection()
            .await
            .map_err(|error| Error::Redis(format!("failed to get Redis connection: {error}")))
    }
}

/// Builds a direct Redis client, applying private-CA and mutual-TLS material
/// when configured. Enabling TLS upgrades a `redis://` address to a TLS socket,
/// so callers do not need to encode certificate behavior in the URL.
pub async fn build_standalone_client(url: &str, tls: &RedisTlsOptions) -> Result<redis::Client> {
    let connection_info = url.into_connection_info().map_err(|error| {
        Error::Redis(format!("failed to parse direct Redis connection: {error}"))
    })?;

    if !tls.enabled {
        return redis::Client::open(connection_info)
            .map_err(|error| Error::Redis(format!("failed to create Redis client: {error}")));
    }

    let tls_addr = match connection_info.addr() {
        ConnectionAddr::Tcp(host, port) => ConnectionAddr::TcpTls {
            host: host.clone(),
            port: *port,
            insecure: tls.accept_invalid_certs,
            tls_params: None,
        },
        ConnectionAddr::TcpTls { host, port, .. } => ConnectionAddr::TcpTls {
            host: host.clone(),
            port: *port,
            insecure: tls.accept_invalid_certs,
            tls_params: None,
        },
        ConnectionAddr::Unix(_) => {
            return Err(Error::Redis(
                "direct Redis TLS cannot be used with a Unix socket".to_string(),
            ));
        }
        _ => {
            return Err(Error::Redis(
                "unsupported direct Redis address for TLS".to_string(),
            ));
        }
    };
    let connection_info = connection_info.set_addr(tls_addr);

    match load_tls_certificates(tls, "direct").await? {
        Some(certificates) => {
            redis::Client::build_with_tls(connection_info, certificates).map_err(|error| {
                Error::Redis(format!("failed to create direct Redis TLS client: {error}"))
            })
        }
        None => redis::Client::open(connection_info).map_err(|error| {
            Error::Redis(format!("failed to create direct Redis TLS client: {error}"))
        }),
    }
}

fn tls_mode(tls: &RedisTlsOptions) -> TlsMode {
    if tls.accept_invalid_certs {
        TlsMode::Insecure
    } else {
        TlsMode::Secure
    }
}

pub async fn load_tls_certificates(
    tls: &RedisTlsOptions,
    hop: &str,
) -> Result<Option<TlsCertificates>> {
    if (tls.client_cert_path.is_some()) ^ (tls.client_key_path.is_some()) {
        warn!(
            hop = %hop,
            "partial redis mutual tls configuration ignored"
        );
    }
    if tls.ca_path.is_none() && !tls.has_client_cert() {
        return Ok(None);
    }

    let root_cert = match &tls.ca_path {
        Some(path) => Some(tokio::fs::read(path).await.map_err(|error| {
            Error::Redis(format!(
                "failed to read Redis {hop} TLS CA certificate {path}: {error}"
            ))
        })?),
        None => None,
    };
    let client_tls = match (&tls.client_cert_path, &tls.client_key_path) {
        (Some(cert_path), Some(key_path)) => Some(ClientTlsConfig {
            client_cert: tokio::fs::read(cert_path).await.map_err(|error| {
                Error::Redis(format!(
                    "failed to read Redis {hop} client certificate {cert_path}: {error}"
                ))
            })?,
            client_key: tokio::fs::read(key_path).await.map_err(|error| {
                Error::Redis(format!(
                    "failed to read Redis {hop} client key {key_path}: {error}"
                ))
            })?,
        }),
        _ => None,
    };
    Ok(Some(TlsCertificates {
        client_tls,
        root_cert,
    }))
}

/// Applies shared Redis data-plane TLS settings to a cluster client builder.
pub async fn configure_cluster_builder(
    mut builder: redis::cluster::ClusterClientBuilder,
    tls: &RedisTlsOptions,
) -> Result<redis::cluster::ClusterClientBuilder> {
    if !tls.enabled {
        return Ok(builder);
    }

    builder = builder.tls(tls_mode(tls));
    if let Some(certificates) = load_tls_certificates(tls, "cluster").await? {
        builder = builder.certs(certificates);
    }
    Ok(builder)
}

/// Wraps `ClusterClient::get_async_connection` with exponential-backoff retry.
/// The cluster client does not retry initial node discovery on its own.
pub async fn cluster_connect_with_retry(
    client: &redis::cluster::ClusterClient,
) -> Result<redis::cluster_async::ClusterConnection> {
    let mut delay_ms = CLUSTER_CONNECT_BASE_DELAY_MS;
    let mut last_err = None;

    for attempt in 1..=CONNECT_MAX_RETRIES {
        match client.get_async_connection().await {
            Ok(conn) => {
                if attempt > 1 {
                    info!(attempt, "redis cluster connection established after retry");
                }
                return Ok(conn);
            }
            Err(e) => {
                warn!(
                    attempt,
                    max_retries = CONNECT_MAX_RETRIES,
                    retry_in_ms = delay_ms,
                    error = %e,
                    "redis cluster initial connection failed, retrying"
                );
                last_err = Some(e);
                let jitter = (delay_ms / 4) as i64;
                let jittered = (delay_ms as i64 + rand::random_range(-jitter..=jitter)).max(50);
                tokio::time::sleep(Duration::from_millis(jittered as u64)).await;
                delay_ms = delay_ms
                    .saturating_mul(2)
                    .min(CONNECT_MAX_DELAY.as_millis() as u64);
            }
        }
    }

    Err(Error::Redis(format!(
        "redis cluster connection failed after {} attempts: {}",
        CONNECT_MAX_RETRIES,
        last_err.expect("at least one attempt was made")
    )))
}

/// Extracts the host and port a resolved primary client connects to.
fn master_addr_of(addr: &ConnectionAddr) -> Option<MasterAddr> {
    match addr {
        ConnectionAddr::Tcp(host, port) | ConnectionAddr::TcpTls { host, port, .. } => {
            Some((host.clone(), *port))
        }
        _ => None,
    }
}

/// Polls Sentinel for the current primary until every [`RedisClient`] handle is
/// dropped. Only a [`Weak`] reference is held between polls.
fn spawn_master_watch(inner: Weak<Inner>) {
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(SENTINEL_MASTER_CHECK_INTERVAL);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        ticker.tick().await;
        let mut node = 0usize;
        let mut connection = None;
        let mut failing = false;

        loop {
            ticker.tick().await;
            let Some(inner) = inner.upgrade() else {
                break;
            };
            let Some(watch) = &inner.sentinel_watch else {
                break;
            };
            match query_master_addr(watch, &mut node, &mut connection).await {
                Ok(addr) => {
                    if failing {
                        info!("redis sentinel primary lookup recovered");
                        failing = false;
                    }
                    inner.observe_master(addr);
                }
                Err(error) => {
                    if !failing {
                        warn!(error = %error, "redis sentinel primary lookup failed");
                        failing = true;
                    }
                }
            }
        }
        debug!("redis sentinel primary watch stopped");
    });
}

/// Whether a command failed with `READONLY`: it reached a replica, such as a
/// primary demoted by failover.
#[must_use]
pub fn is_read_only(error: &redis::RedisError) -> bool {
    error.kind() == redis::ErrorKind::Server(redis::ServerErrorKind::ReadOnly)
}

/// Replication role a server reports in its `ROLE` reply.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ServerRole {
    Primary,
    Replica,
    /// A Sentinel, or a role this client does not know.
    Other,
}

fn parse_role(reply: &redis::Value) -> Option<ServerRole> {
    let redis::Value::Array(items) = reply else {
        return None;
    };
    let role = match items.first()? {
        redis::Value::BulkString(bytes) => std::str::from_utf8(bytes).ok()?,
        redis::Value::SimpleString(text) => text.as_str(),
        _ => return None,
    };
    Some(match role {
        "master" | "primary" => ServerRole::Primary,
        "slave" | "replica" => ServerRole::Replica,
        _ => ServerRole::Other,
    })
}

enum RoleProbe {
    Primary,
    Replica,
    /// No usable answer this time, with a bounded cause for logs: `timeout`,
    /// `error` (I/O or transient server error), or `unexpected reply`.
    Unknown(&'static str),
    /// The server or a proxy in front of it does not offer `ROLE` to this
    /// client, so asking again will not help. Holds a bounded reason for logs.
    Unsupported(&'static str),
}

/// Why `ROLE` can never succeed for this client, if the error says so. Other
/// `ERR` replies, such as a proxy reporting its upstream as unavailable during
/// the failover itself, are transient.
fn role_unsupported_reason(error: &redis::RedisError) -> Option<&'static str> {
    match error.kind() {
        redis::ErrorKind::Server(redis::ServerErrorKind::NoPerm) => Some("permission denied"),
        redis::ErrorKind::Server(redis::ServerErrorKind::ResponseError) => {
            let message = error.to_string().to_ascii_lowercase();
            (message.contains("unknown command") || message.contains("unsupported command"))
                .then_some("unknown command")
        }
        _ => None,
    }
}

async fn probe_role(mut connection: ConnectionManager) -> RoleProbe {
    let reply = tokio::time::timeout(
        ROLE_QUERY_TIMEOUT,
        redis::cmd("ROLE").query_async::<redis::Value>(&mut connection),
    )
    .await;
    match reply {
        Ok(Ok(reply)) => match parse_role(&reply) {
            Some(ServerRole::Primary) => RoleProbe::Primary,
            Some(ServerRole::Replica) => RoleProbe::Replica,
            Some(ServerRole::Other) | None => RoleProbe::Unknown("unexpected reply"),
        },
        // The connection manager reconnects after I/O errors on its own.
        Ok(Err(error)) => role_unsupported_reason(&error)
            .map_or(RoleProbe::Unknown("error"), RoleProbe::Unsupported),
        Err(_) => RoleProbe::Unknown("timeout"),
    }
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
struct SweepOutcome {
    probed: bool,
    primary: bool,
    replica: bool,
    no_answer: Option<&'static str>,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
enum ReplicaState {
    #[default]
    Healthy,
    OnReplica {
        next_reconnect: tokio::time::Instant,
        delay: Duration,
        next_warn: tokio::time::Instant,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DegradedTransition {
    None,
    Degraded(&'static str),
    Recovered,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReplicaAction {
    None,
    FirstReplicaDetected,
    StillReplicaReconnect { retry_in: Duration },
    StillReplicaWarnReconnect { retry_in: Duration },
    PrimaryRecovered,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct SweepDecision {
    degraded: DegradedTransition,
    replica: ReplicaAction,
}

#[derive(Debug, Default)]
struct RoleWatchState {
    replica: ReplicaState,
    degraded: bool,
}

impl RoleWatchState {
    fn is_on_replica(&self) -> bool {
        matches!(self.replica, ReplicaState::OnReplica { .. })
    }

    fn apply_sweep(&mut self, outcome: SweepOutcome, now: tokio::time::Instant) -> SweepDecision {
        // A connection whose role is unknown may be the one that reached the
        // replica, so a sweep only clears degraded state when every probe answered.
        let degraded = match outcome.no_answer {
            Some(cause) if !outcome.replica && !self.degraded => {
                self.degraded = true;
                DegradedTransition::Degraded(cause)
            }
            None if outcome.probed && self.degraded => {
                self.degraded = false;
                DegradedTransition::Recovered
            }
            _ => DegradedTransition::None,
        };

        let replica = if outcome.replica {
            match self.replica {
                ReplicaState::Healthy => {
                    self.replica = ReplicaState::OnReplica {
                        next_reconnect: now + ROLE_CHECK_INTERVAL,
                        delay: (ROLE_CHECK_INTERVAL * 2).min(REPLICA_RECONNECT_MAX_DELAY),
                        next_warn: now + REPLICA_STILL_WARN_INTERVAL,
                    };
                    ReplicaAction::FirstReplicaDetected
                }
                ReplicaState::OnReplica {
                    next_reconnect,
                    delay,
                    next_warn,
                } => {
                    if now < next_reconnect {
                        ReplicaAction::None
                    } else if now >= next_warn {
                        self.replica = ReplicaState::OnReplica {
                            next_reconnect: now + delay,
                            delay: (delay * 2).min(REPLICA_RECONNECT_MAX_DELAY),
                            next_warn: now + REPLICA_STILL_WARN_INTERVAL,
                        };
                        ReplicaAction::StillReplicaWarnReconnect { retry_in: delay }
                    } else {
                        self.replica = ReplicaState::OnReplica {
                            next_reconnect: now + delay,
                            delay: (delay * 2).min(REPLICA_RECONNECT_MAX_DELAY),
                            next_warn,
                        };
                        ReplicaAction::StillReplicaReconnect { retry_in: delay }
                    }
                }
            }
        } else if outcome.primary && self.is_on_replica() {
            // The endpoint answers as a primary again. A connection whose role is
            // unknown (for example a half-open socket to the demoted host) must
            // not hold back the resubscribe; if it later answers as a replica,
            // the next sweep detects it immediately without backoff.
            self.replica = ReplicaState::Healthy;
            ReplicaAction::PrimaryRecovered
        } else {
            ReplicaAction::None
        };

        SweepDecision { degraded, replica }
    }
}

enum SweepTargets {
    Managers(Vec<ConnectionManager>),
    ConnectFailed(&'static str),
}

/// Standalone counterpart of [`spawn_master_watch`]. A failover that moves a
/// DNS endpoint (for example a managed primary endpoint) can leave open
/// connections on the demoted primary. Writes there fail with `READONLY`, and
/// `PUBLISH` still succeeds but reaches only that server's own subscribers, so
/// nothing drops the connection. Every interval, or when
/// [`RedisClient::invalidate`] asks (at most every [`ROLE_WAKE_MIN_INTERVAL`]),
/// sends `ROLE` on each cached connection.
///
/// When one answers as a replica, drops them all and notifies listeners, so new
/// connections go through the endpoint again; while the endpoint keeps
/// answering as a replica, reconnects back off up to
/// [`REPLICA_RECONNECT_MAX_DELAY`]. A listener that resubscribed during that
/// time may still sit on the replica, so listeners are notified once more when
/// the endpoint answers as a primary again. Stops when every [`RedisClient`]
/// handle is dropped (only a [`Weak`] reference is held) or the server rejects
/// `ROLE`.
fn spawn_role_watch(inner: Weak<Inner>, wake: Arc<Notify>) {
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(ROLE_CHECK_INTERVAL);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        ticker.tick().await;
        let mut state = RoleWatchState::default();
        let mut last_sweep = tokio::time::Instant::now();

        loop {
            tokio::select! {
                _ = ticker.tick() => {}
                () = wake.notified() => {
                    // A burst of failed commands must not become a burst of probes.
                    tokio::time::sleep_until(last_sweep + ROLE_WAKE_MIN_INTERVAL).await;
                }
            }
            let Some(targets) = sweep_targets(&inner, state.is_on_replica()).await else {
                break;
            };
            let mut outcome = SweepOutcome::default();
            match targets {
                SweepTargets::Managers(managers) => {
                    outcome.probed = !managers.is_empty();
                    for manager in managers {
                        match probe_role(manager).await {
                            RoleProbe::Primary => outcome.primary = true,
                            RoleProbe::Replica => {
                                outcome.replica = true;
                                break;
                            }
                            RoleProbe::Unknown(cause) => outcome.no_answer = Some(cause),
                            RoleProbe::Unsupported(reason) => {
                                ::metrics::counter!(
                                    "sockudo_redis_standalone_role_check_disabled_total",
                                    "reason" => reason
                                )
                                .increment(1);
                                warn!(
                                    reason,
                                    "redis role unavailable, standalone replica detection disabled"
                                );
                                return;
                            }
                        }
                    }
                }
                SweepTargets::ConnectFailed(cause) => {
                    outcome.no_answer = Some(cause);
                }
            }
            let now = tokio::time::Instant::now();
            last_sweep = now;
            let Some(inner) = inner.upgrade() else {
                break;
            };

            let decision = state.apply_sweep(outcome, now);
            match decision.degraded {
                DegradedTransition::Degraded(cause) => {
                    ::metrics::counter!(
                        "sockudo_redis_standalone_role_check_degraded_total",
                        "cause" => cause
                    )
                    .increment(1);
                    warn!(
                        cause,
                        "redis role check got no answer, replica detection degraded"
                    );
                }
                DegradedTransition::Recovered => {
                    info!("redis role check recovered");
                }
                DegradedTransition::None => {}
            }

            match decision.replica {
                ReplicaAction::FirstReplicaDetected => {
                    ::metrics::counter!(
                        "sockudo_redis_standalone_replica_detected_total",
                        "phase" => "initial"
                    )
                    .increment(1);
                    warn!("redis connection reached a replica, reconnecting to the primary");
                    inner.replica_detected();
                }
                ReplicaAction::StillReplicaReconnect { retry_in } => {
                    ::metrics::counter!(
                        "sockudo_redis_standalone_replica_detected_total",
                        "phase" => "retry"
                    )
                    .increment(1);
                    debug!(
                        retry_in_ms = u64::try_from(retry_in.as_millis()).unwrap_or(u64::MAX),
                        "redis endpoint still answers as a replica, reconnecting"
                    );
                    inner.replica_detected();
                }
                ReplicaAction::StillReplicaWarnReconnect { retry_in } => {
                    ::metrics::counter!(
                        "sockudo_redis_standalone_replica_detected_total",
                        "phase" => "retry"
                    )
                    .increment(1);
                    warn!(
                        retry_in_ms = u64::try_from(retry_in.as_millis()).unwrap_or(u64::MAX),
                        "redis endpoint still answers as a replica, reconnecting"
                    );
                    inner.replica_detected();
                }
                ReplicaAction::PrimaryRecovered => {
                    info!("redis endpoint answers as a primary again, resubscribing");
                    inner.notify_primary_change();
                }
                ReplicaAction::None => {}
            }
        }
        debug!("redis role watch stopped");
    });
}

/// Connections the role watch probes this round, or `None` once every
/// [`RedisClient`] handle is gone. After a replica was detected the cache may
/// stay empty, for example on a node that only listens on Pub/Sub, so the
/// watch then opens the health connection itself to see when the endpoint
/// answers as a primary again.
async fn sweep_targets(inner: &Weak<Inner>, on_replica: bool) -> Option<SweepTargets> {
    let inner = inner.upgrade()?;
    let managers = inner.cached_managers();
    if !managers.is_empty() || !on_replica {
        return Some(SweepTargets::Managers(managers));
    }
    let client = RedisClient { inner };
    match tokio::time::timeout(ROLE_QUERY_TIMEOUT, client.health_connection()).await {
        Ok(Ok(manager)) => Some(SweepTargets::Managers(vec![manager])),
        Ok(Err(_)) => Some(SweepTargets::ConnectFailed("connect failed")),
        Err(_) => Some(SweepTargets::ConnectFailed("connect timeout")),
    }
}

/// Asks the configured Sentinels, starting with the last one that answered,
/// for the primary address. Rotates to the next Sentinel on any failure.
async fn query_master_addr(
    source: &SentinelWatch,
    node: &mut usize,
    connection: &mut Option<MultiplexedConnection>,
) -> Result<MasterAddr> {
    let mut last_error = None;
    for _ in 0..source.nodes.len() {
        let attempt = tokio::time::timeout(SENTINEL_QUERY_TIMEOUT, async {
            if connection.is_none() {
                *connection = Some(
                    source.nodes[*node]
                        .get_multiplexed_async_connection()
                        .await?,
                );
            }
            let conn = connection.as_mut().expect("sentinel connection is set");
            redis::cmd("SENTINEL")
                .arg("get-master-addr-by-name")
                .arg(&source.master_name)
                .query_async::<Option<(String, String)>>(conn)
                .await
        })
        .await;

        let error = match attempt {
            Ok(Ok(Some((host, port)))) => match port.parse::<u16>() {
                Ok(port) => return Ok((host, port)),
                Err(_) => format!("sentinel returned invalid port {port}"),
            },
            Ok(Ok(None)) => format!("sentinel does not know primary {}", source.master_name),
            Ok(Err(error)) => error.to_string(),
            Err(_) => "sentinel query timed out".to_string(),
        };
        last_error = Some(error);
        *connection = None;
        *node = (*node + 1) % source.nodes.len();
    }
    Err(Error::Redis(last_error.unwrap_or_else(|| {
        "Redis Sentinel configured without any hosts".to_string()
    })))
}

/// Builds one direct client per Sentinel with the Sentinel credentials and TLS
/// material, for topology queries outside redis-rs master resolution.
async fn build_sentinel_node_clients(spec: &SentinelSpec) -> Result<Vec<redis::Client>> {
    let certificates = if spec.sentinel_tls.enabled {
        load_tls_certificates(&spec.sentinel_tls, "sentinel").await?
    } else {
        None
    };
    let mut settings = RedisConnectionInfo::default();
    if let Some(username) = &spec.sentinel_username {
        settings = settings.set_username(username);
    }
    if let Some(password) = &spec.sentinel_password {
        settings = settings.set_password(password);
    }

    spec.hosts
        .iter()
        .map(|(host, port)| {
            let addr = if spec.sentinel_tls.enabled {
                ConnectionAddr::TcpTls {
                    host: host.clone(),
                    port: *port,
                    insecure: spec.sentinel_tls.accept_invalid_certs,
                    tls_params: None,
                }
            } else {
                ConnectionAddr::Tcp(host.clone(), *port)
            };
            let info = addr
                .into_connection_info()
                .map_err(|error| Error::Redis(format!("invalid Redis Sentinel address: {error}")))?
                .set_redis_settings(settings.clone());
            match &certificates {
                Some(certificates) => redis::Client::build_with_tls(info, certificates.clone()),
                None => redis::Client::open(info),
            }
            .map_err(|error| {
                Error::Redis(format!("failed to create Redis Sentinel client: {error}"))
            })
        })
        .collect()
}

async fn build_sentinel_client(spec: &SentinelSpec) -> Result<SentinelClient> {
    if spec.hosts.is_empty() {
        return Err(Error::Redis(
            "Redis Sentinel configured without any hosts".to_string(),
        ));
    }

    let addresses: Vec<ConnectionAddr> = spec
        .hosts
        .iter()
        .map(|(host, port)| {
            if spec.sentinel_tls.enabled {
                ConnectionAddr::TcpTls {
                    host: host.clone(),
                    port: *port,
                    insecure: spec.sentinel_tls.accept_invalid_certs,
                    tls_params: None,
                }
            } else {
                ConnectionAddr::Tcp(host.clone(), *port)
            }
        })
        .collect();

    let mut builder = SentinelClientBuilder::new(
        addresses,
        spec.master_name.clone(),
        SentinelServerType::Master,
    )
    .map_err(|error| Error::Redis(format!("failed to initialize Redis Sentinel: {error}")))?;

    if let Some(username) = &spec.sentinel_username {
        builder = builder.set_client_to_sentinel_username(username);
    }
    if let Some(password) = &spec.sentinel_password {
        builder = builder.set_client_to_sentinel_password(password);
    }
    if spec.sentinel_tls.enabled
        && let Some(certificates) = load_tls_certificates(&spec.sentinel_tls, "sentinel").await?
    {
        builder = builder.set_client_to_sentinel_certificates(certificates);
    }

    builder = builder.set_client_to_redis_db(spec.db);
    if let Some(username) = &spec.redis_username {
        builder = builder.set_client_to_redis_username(username);
    }
    if let Some(password) = &spec.redis_password {
        builder = builder.set_client_to_redis_password(password);
    }
    if spec.master_tls.enabled {
        builder = builder.set_client_to_redis_tls_mode(tls_mode(&spec.master_tls));
        if let Some(certificates) = load_tls_certificates(&spec.master_tls, "master").await? {
            builder = builder.set_client_to_redis_certificates(certificates);
        }
    }

    builder
        .build()
        .map_err(|error| Error::Redis(format!("failed to build Redis Sentinel client: {error}")))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn spec() -> SentinelSpec {
        SentinelSpec {
            hosts: vec![("127.0.0.1".to_string(), 26379)],
            master_name: "mymaster".to_string(),
            db: 0,
            redis_username: None,
            redis_password: None,
            sentinel_username: None,
            sentinel_password: None,
            master_tls: RedisTlsOptions::default(),
            sentinel_tls: RedisTlsOptions::default(),
        }
    }

    #[tokio::test]
    async fn sentinel_client_build_is_offline_safe() {
        build_sentinel_client(&spec()).await.unwrap();
    }

    fn offline_inner() -> Inner {
        Inner {
            source: ClientSource::Standalone(
                redis::Client::open("redis://127.0.0.1:1/").expect("client metadata"),
            ),
            sentinel_watch: None,
            manager_config: connection_manager_config(),
            connection: Mutex::new(None),
            events_connection: Mutex::new(None),
            health_connection: Mutex::new(None),
            master_addr: Mutex::new(None),
            master_changes: watch::Sender::new(0),
            role_check: Arc::new(Notify::new()),
            last_read_only_reset: Mutex::new(None),
        }
    }

    #[test]
    fn parse_role_reads_primary_and_replica_replies() {
        let bulk = |role: &str| {
            redis::Value::Array(vec![
                redis::Value::BulkString(role.as_bytes().to_vec()),
                redis::Value::Int(0),
            ])
        };
        assert_eq!(parse_role(&bulk("master")), Some(ServerRole::Primary));
        assert_eq!(parse_role(&bulk("slave")), Some(ServerRole::Replica));
        assert_eq!(parse_role(&bulk("sentinel")), Some(ServerRole::Other));
        assert_eq!(
            parse_role(&redis::Value::Array(vec![redis::Value::SimpleString(
                "replica".to_string()
            )])),
            Some(ServerRole::Replica)
        );
        assert_eq!(parse_role(&redis::Value::Array(vec![])), None);
        assert_eq!(parse_role(&redis::Value::Okay), None);
    }

    #[test]
    fn is_read_only_matches_only_readonly_replies() {
        let read_only = redis::RedisError::from((
            redis::ErrorKind::Server(redis::ServerErrorKind::ReadOnly),
            "You can't write against a read only replica.",
        ));
        assert!(is_read_only(&read_only));

        let response = redis::RedisError::from((
            redis::ErrorKind::Server(redis::ServerErrorKind::ResponseError),
            "unknown command",
        ));
        assert!(!is_read_only(&response));
        let dropped =
            redis::RedisError::from(std::io::Error::from(std::io::ErrorKind::ConnectionReset));
        assert!(!is_read_only(&dropped));
    }

    #[test]
    fn role_check_stops_only_when_role_can_never_succeed() {
        let error = |kind, detail: &'static str| {
            redis::RedisError::from((redis::ErrorKind::Server(kind), detail))
        };
        assert_eq!(
            role_unsupported_reason(&error(
                redis::ServerErrorKind::ResponseError,
                "unknown command 'ROLE', with args beginning with: "
            )),
            Some("unknown command")
        );
        assert_eq!(
            role_unsupported_reason(&error(
                redis::ServerErrorKind::NoPerm,
                "this user has no permissions to run the 'role' command"
            )),
            Some("permission denied")
        );
        // A proxy can answer ERR while its upstream fails over: keep probing.
        assert_eq!(
            role_unsupported_reason(&error(
                redis::ServerErrorKind::ResponseError,
                "upstream unavailable"
            )),
            None
        );
        assert_eq!(
            role_unsupported_reason(&error(redis::ServerErrorKind::BusyLoading, "loading")),
            None
        );
    }

    #[tokio::test]
    async fn replica_detection_wakes_listeners() {
        let inner = offline_inner();
        let mut changes = MasterChanges(inner.master_changes.subscribe());

        inner.replica_detected();
        assert_eq!(*inner.master_changes.borrow(), 1);
        tokio::time::timeout(Duration::from_secs(1), changes.changed())
            .await
            .expect("listeners resubscribe after a replica is detected");
        assert!(inner.cached_managers().is_empty());
    }

    #[tokio::test]
    async fn invalidate_wakes_the_role_check_only_for_standalone_clients() {
        let standalone = RedisClient {
            inner: Arc::new(offline_inner()),
        };
        standalone.invalidate();
        tokio::time::timeout(
            Duration::from_millis(50),
            standalone.inner.role_check.notified(),
        )
        .await
        .expect("a failed command asks for an immediate role check");

        let read_only = redis::RedisError::from((
            redis::ErrorKind::Server(redis::ServerErrorKind::ReadOnly),
            "You can't write against a read only replica.",
        ));
        standalone.invalidate_for(&read_only);
        assert!(standalone.inner.last_read_only_reset.lock().is_some());
        tokio::time::timeout(
            Duration::from_millis(50),
            standalone.inner.role_check.notified(),
        )
        .await
        .expect("a READONLY reply asks for an immediate role check");

        let mut sentinel_inner = offline_inner();
        sentinel_inner.source = ClientSource::Sentinel(tokio::sync::Mutex::new(
            build_sentinel_client(&spec()).await.unwrap(),
        ));
        let sentinel = RedisClient {
            inner: Arc::new(sentinel_inner),
        };
        sentinel.invalidate();
        assert!(
            tokio::time::timeout(
                Duration::from_millis(50),
                sentinel.inner.role_check.notified()
            )
            .await
            .is_err()
        );
    }

    /// Fills every connection slot with a lazy manager, which never connects.
    fn fill_slots(inner: &Inner) {
        for slot in [
            &inner.connection,
            &inner.events_connection,
            &inner.health_connection,
        ] {
            let client = redis::Client::open("redis://127.0.0.1:1/").expect("client metadata");
            *slot.lock() = Some(
                ConnectionManager::new_lazy_with_config(client, connection_manager_config())
                    .expect("lazy connection manager"),
            );
        }
    }

    fn read_only_error() -> redis::RedisError {
        redis::RedisError::from((
            redis::ErrorKind::Server(redis::ServerErrorKind::ReadOnly),
            "You can't write against a read only replica.",
        ))
    }

    #[tokio::test]
    async fn read_only_resets_cached_connections_at_most_once_per_second() {
        let inner = offline_inner();
        let start = tokio::time::Instant::now();

        fill_slots(&inner);
        assert!(inner.reset_after_read_only(start));
        assert!(inner.cached_managers().is_empty());

        // Late errors from the old connections keep their replacements.
        fill_slots(&inner);
        assert!(!inner.reset_after_read_only(start + Duration::from_millis(999)));
        assert_eq!(inner.cached_managers().len(), 3);

        assert!(inner.reset_after_read_only(start + READ_ONLY_RESET_COOLDOWN));
        assert!(inner.cached_managers().is_empty());
    }

    #[test]
    fn role_watch_recovers_on_primary_even_when_another_slot_has_no_answer() {
        let mut state = RoleWatchState::default();
        let t0 = tokio::time::Instant::now();

        let first = state.apply_sweep(
            SweepOutcome {
                probed: true,
                replica: true,
                ..SweepOutcome::default()
            },
            t0,
        );
        assert_eq!(
            first,
            SweepDecision {
                degraded: DegradedTransition::None,
                replica: ReplicaAction::FirstReplicaDetected,
            }
        );
        assert!(state.is_on_replica());

        // One slot reached the new primary while another stayed half-open (timeout).
        // Listeners must still be notified so Pub/Sub leaves the replica, while
        // degraded stays set until every cached slot answers cleanly.
        let recovery = state.apply_sweep(
            SweepOutcome {
                probed: true,
                primary: true,
                no_answer: Some("timeout"),
                ..SweepOutcome::default()
            },
            t0 + Duration::from_secs(1),
        );
        assert_eq!(
            recovery,
            SweepDecision {
                degraded: DegradedTransition::Degraded("timeout"),
                replica: ReplicaAction::PrimaryRecovered,
            }
        );
        assert!(!state.is_on_replica());

        // While that half-open slot keeps timing out, subsequent sweeps stay
        // degraded without re-warning or re-notifying listeners.
        let still_degraded = state.apply_sweep(
            SweepOutcome {
                probed: true,
                primary: true,
                no_answer: Some("timeout"),
                ..SweepOutcome::default()
            },
            t0 + Duration::from_secs(2),
        );
        assert_eq!(
            still_degraded,
            SweepDecision {
                degraded: DegradedTransition::None,
                replica: ReplicaAction::None,
            }
        );

        // If that previously-unknown slot later answers as a replica, it is
        // evicted immediately with no lingering backoff, and degraded clears
        // because every probe answered.
        let redetected = state.apply_sweep(
            SweepOutcome {
                probed: true,
                primary: true,
                replica: true,
                ..SweepOutcome::default()
            },
            t0 + Duration::from_secs(3),
        );
        assert_eq!(
            redetected,
            SweepDecision {
                degraded: DegradedTransition::Recovered,
                replica: ReplicaAction::FirstReplicaDetected,
            }
        );
        assert!(state.is_on_replica());

        // Once every slot answers as primary, listeners are notified again.
        let clean = state.apply_sweep(
            SweepOutcome {
                probed: true,
                primary: true,
                ..SweepOutcome::default()
            },
            t0 + Duration::from_secs(4),
        );
        assert_eq!(
            clean,
            SweepDecision {
                degraded: DegradedTransition::None,
                replica: ReplicaAction::PrimaryRecovered,
            }
        );
        assert!(!state.is_on_replica());
    }

    #[test]
    fn role_watch_backs_off_while_endpoint_stays_a_replica() {
        let mut state = RoleWatchState::default();
        let t0 = tokio::time::Instant::now();
        let replica_sweep = SweepOutcome {
            probed: true,
            replica: true,
            ..SweepOutcome::default()
        };

        assert_eq!(
            state.apply_sweep(replica_sweep, t0).replica,
            ReplicaAction::FirstReplicaDetected
        );
        // Before 1s initial backoff elapses, do not reconnect again.
        assert_eq!(
            state
                .apply_sweep(replica_sweep, t0 + Duration::from_millis(999))
                .replica,
            ReplicaAction::None
        );

        let mut now = t0 + Duration::from_secs(1);
        for expected_retry_in in [2, 4, 8, 10, 10] {
            let decision = state.apply_sweep(replica_sweep, now);
            assert_eq!(
                decision.replica,
                ReplicaAction::StillReplicaReconnect {
                    retry_in: Duration::from_secs(expected_retry_in),
                }
            );
            assert_eq!(
                state
                    .apply_sweep(
                        replica_sweep,
                        now + Duration::from_secs(expected_retry_in) - Duration::from_millis(1)
                    )
                    .replica,
                ReplicaAction::None
            );
            now += Duration::from_secs(expected_retry_in);
        }

        // Continuously staying on a replica re-warns once per REPLICA_STILL_WARN_INTERVAL.
        let warn_at = t0 + REPLICA_STILL_WARN_INTERVAL + REPLICA_RECONNECT_MAX_DELAY;
        assert_eq!(
            state.apply_sweep(replica_sweep, warn_at).replica,
            ReplicaAction::StillReplicaWarnReconnect {
                retry_in: REPLICA_RECONNECT_MAX_DELAY,
            }
        );
        assert_eq!(
            state
                .apply_sweep(replica_sweep, warn_at + REPLICA_RECONNECT_MAX_DELAY)
                .replica,
            ReplicaAction::StillReplicaReconnect {
                retry_in: REPLICA_RECONNECT_MAX_DELAY,
            }
        );
    }

    #[tokio::test]
    async fn invalidate_if_read_only_ignores_other_errors_for_standalone_and_sentinel() {
        let standalone = RedisClient {
            inner: Arc::new(offline_inner()),
        };
        fill_slots(&standalone.inner);
        let wrong_type = redis::RedisError::from((
            redis::ErrorKind::Server(redis::ServerErrorKind::ResponseError),
            "WRONGTYPE Operation against a key holding the wrong kind of value",
        ));
        standalone.invalidate_if_read_only(&wrong_type);
        assert_eq!(standalone.inner.cached_managers().len(), 3);
        assert!(
            tokio::time::timeout(
                Duration::from_millis(20),
                standalone.inner.role_check.notified(),
            )
            .await
            .is_err(),
            "non-READONLY error must not wake the standalone role check"
        );

        standalone.invalidate_if_read_only(&read_only_error());
        assert!(standalone.inner.cached_managers().is_empty());
        tokio::time::timeout(
            Duration::from_millis(50),
            standalone.inner.role_check.notified(),
        )
        .await
        .expect("READONLY wakes the standalone role check");

        let mut sentinel_inner = offline_inner();
        sentinel_inner.source = ClientSource::Sentinel(tokio::sync::Mutex::new(
            build_sentinel_client(&spec()).await.unwrap(),
        ));
        let sentinel = RedisClient {
            inner: Arc::new(sentinel_inner),
        };
        fill_slots(&sentinel.inner);
        sentinel.invalidate_if_read_only(&wrong_type);
        assert_eq!(
            sentinel.inner.cached_managers().len(),
            3,
            "Sentinel keeps cached connections on non-READONLY errors"
        );

        sentinel.invalidate_if_read_only(&read_only_error());
        assert!(sentinel.inner.cached_managers().is_empty());
    }

    #[test]
    fn role_watch_does_not_clear_degraded_without_probing() {
        let mut state = RoleWatchState::default();
        let t0 = tokio::time::Instant::now();

        assert_eq!(
            state
                .apply_sweep(
                    SweepOutcome {
                        no_answer: Some("connect failed"),
                        ..SweepOutcome::default()
                    },
                    t0,
                )
                .degraded,
            DegradedTransition::Degraded("connect failed")
        );
        // An empty sweep (no cached connections) does not count as recovery.
        assert_eq!(
            state
                .apply_sweep(SweepOutcome::default(), t0 + Duration::from_secs(1))
                .degraded,
            DegradedTransition::None
        );
        assert_eq!(
            state
                .apply_sweep(
                    SweepOutcome {
                        probed: true,
                        primary: true,
                        ..SweepOutcome::default()
                    },
                    t0 + Duration::from_secs(2),
                )
                .degraded,
            DegradedTransition::Recovered
        );
    }

    #[tokio::test]
    async fn invalidate_for_resets_standalone_connections_only_on_read_only() {
        let client = RedisClient {
            inner: Arc::new(offline_inner()),
        };
        fill_slots(&client.inner);

        // The connection manager reconnects after I/O errors on its own, so a
        // standalone cache survives them (checked before any READONLY cooldown).
        let dropped =
            redis::RedisError::from(std::io::Error::from(std::io::ErrorKind::ConnectionReset));
        client.invalidate_for(&dropped);
        assert_eq!(client.inner.cached_managers().len(), 3);

        client.invalidate_for(&read_only_error());
        assert!(
            client.inner.cached_managers().is_empty(),
            "READONLY drops every cached connection"
        );
    }

    #[tokio::test]
    async fn invalidate_for_resets_sentinel_connections_on_every_error() {
        let mut inner = offline_inner();
        inner.source = ClientSource::Sentinel(tokio::sync::Mutex::new(
            build_sentinel_client(&spec()).await.unwrap(),
        ));
        let client = RedisClient {
            inner: Arc::new(inner),
        };

        // Each rebuild re-resolves the primary through Sentinel, so READONLY
        // replies in a row each drop the cache, without the standalone cooldown.
        for _ in 0..2 {
            fill_slots(&client.inner);
            client.invalidate_for(&read_only_error());
            assert!(client.inner.cached_managers().is_empty());
        }
        assert!(client.inner.last_read_only_reset.lock().is_none());

        fill_slots(&client.inner);
        let dropped =
            redis::RedisError::from(std::io::Error::from(std::io::ErrorKind::ConnectionReset));
        client.invalidate_for(&dropped);
        assert!(client.inner.cached_managers().is_empty());
    }

    #[tokio::test]
    async fn observe_master_notifies_only_when_the_primary_moves() {
        let inner = offline_inner();
        let mut changes = MasterChanges(inner.master_changes.subscribe());

        // The first resolution records the primary without a notification.
        assert!(!inner.observe_master(("10.0.0.1".to_string(), 6379)));
        assert!(!inner.observe_master(("10.0.0.1".to_string(), 6379)));
        assert_eq!(*inner.master_changes.borrow(), 0);

        assert!(inner.observe_master(("10.0.0.2".to_string(), 6379)));
        assert_eq!(*inner.master_changes.borrow(), 1);
        tokio::time::timeout(Duration::from_secs(1), changes.changed())
            .await
            .expect("listeners are woken after a primary change");
        assert_eq!(
            inner.master_addr.lock().clone(),
            Some(("10.0.0.2".to_string(), 6379))
        );

        // A port change on the same host is a different primary.
        assert!(inner.observe_master(("10.0.0.2".to_string(), 6380)));
        assert_eq!(*inner.master_changes.borrow(), 2);

        // A change that is already being handled does not fire again.
        changes.mark_seen();
        assert!(
            tokio::time::timeout(Duration::from_millis(50), changes.changed())
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn master_changes_never_fire_without_a_primary_change() {
        let inner = offline_inner();
        let mut changes = MasterChanges(inner.master_changes.subscribe());
        inner.observe_master(("10.0.0.1".to_string(), 6379));
        assert!(
            tokio::time::timeout(Duration::from_millis(50), changes.changed())
                .await
                .is_err()
        );

        // A dropped sender must not turn `changed()` into a busy loop.
        let mut closed = MasterChanges(watch::Sender::new(0u64).subscribe());
        assert!(
            tokio::time::timeout(Duration::from_millis(50), closed.changed())
                .await
                .is_err()
        );
    }

    #[test]
    fn master_addr_of_reads_tcp_and_tls_addresses() {
        assert_eq!(
            master_addr_of(&ConnectionAddr::Tcp("10.0.0.1".to_string(), 6379)),
            Some(("10.0.0.1".to_string(), 6379))
        );
        assert_eq!(
            master_addr_of(&ConnectionAddr::TcpTls {
                host: "redis.internal".to_string(),
                port: 6380,
                insecure: false,
                tls_params: None,
            }),
            Some(("redis.internal".to_string(), 6380))
        );
        assert_eq!(
            master_addr_of(&ConnectionAddr::Unix("/tmp/redis.sock".into())),
            None
        );
    }

    #[tokio::test]
    async fn sentinel_node_clients_carry_sentinel_credentials() {
        let mut value = spec();
        value.hosts.push(("127.0.0.1".to_string(), 26380));
        value.sentinel_username = Some("watcher".to_string());
        value.sentinel_password = Some("sentinel-secret".to_string());
        value.redis_password = Some("master-secret".to_string());

        let nodes = build_sentinel_node_clients(&value).await.unwrap();
        assert_eq!(nodes.len(), 2);
        let info = nodes[1].get_connection_info();
        assert!(matches!(info.addr(), ConnectionAddr::Tcp(host, 26380) if host == "127.0.0.1"));
        assert_eq!(info.redis_settings().username(), Some("watcher"));
        assert_eq!(info.redis_settings().password(), Some("sentinel-secret"));
    }

    #[tokio::test]
    async fn sentinel_requires_hosts() {
        let mut value = spec();
        value.hosts.clear();
        assert!(build_sentinel_client(&value).await.is_err());
    }

    #[tokio::test]
    async fn standalone_tls_upgrades_plain_redis_url() {
        let client = build_standalone_client(
            "redis://127.0.0.1:6379/0",
            &RedisTlsOptions {
                enabled: true,
                ..Default::default()
            },
        )
        .await
        .expect("TLS client metadata should build without connecting");

        assert!(matches!(
            client.get_connection_info().addr(),
            ConnectionAddr::TcpTls {
                host,
                port: 6379,
                insecure: false,
                ..
            } if host == "127.0.0.1"
        ));
    }

    #[tokio::test]
    async fn standalone_tls_applies_insecure_mode_explicitly() {
        let client = build_standalone_client(
            "rediss://redis.internal:6380/0",
            &RedisTlsOptions {
                enabled: true,
                accept_invalid_certs: true,
                ..Default::default()
            },
        )
        .await
        .expect("insecure TLS client metadata should build without connecting");

        assert!(matches!(
            client.get_connection_info().addr(),
            ConnectionAddr::TcpTls {
                host,
                port: 6380,
                insecure: true,
                ..
            } if host == "redis.internal"
        ));
    }

    #[tokio::test]
    async fn standalone_tls_reports_missing_private_ca() {
        let result = build_standalone_client(
            "redis://127.0.0.1:6379/0",
            &RedisTlsOptions {
                enabled: true,
                ca_path: Some("/definitely/missing/sockudo-redis-ca.pem".to_string()),
                ..Default::default()
            },
        )
        .await;

        assert!(matches!(result, Err(Error::Redis(message)) if message.contains("TLS CA")));
    }
}
