//! Load generator for the horizontal adapter benchmark. It runs the
//! `adapter-horizontal.js` workload: Pusher WebSocket subscribers spread over
//! nodes and channels, plus signed HTTP publishes at a fixed rate over
//! keep-alive connections.
//!
//! Prints `MEASURE_START` and `MEASURE_END` when the measured window opens and
//! closes, then a JSON summary shaped like the k6 script's.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Display;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use clap::Parser;
use futures_util::{SinkExt, StreamExt};
use hdrhistogram::Histogram;
use hmac::{Hmac, KeyInit, Mac};
use serde_json::{Value, json};
use sha2::Sha256;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::Message;

type Res<T> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

const SETUP_TIMEOUT: Duration = Duration::from_secs(60);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);
/// A publish sent this long after its slot counts as late. Tokio timers fire
/// up to 1 ms late, so this flags a generator that falls behind.
const LATE: Duration = Duration::from_millis(10);
const PONG: &str = r#"{"event":"pusher:pong","data":{}}"#;

/// Failure kinds already logged, so each kind reaches stderr once.
static LOGGED: Mutex<BTreeSet<String>> = Mutex::new(BTreeSet::new());

/// Logs the first failure of each kind to stderr.
fn log_once(scope: &str, kind: &str, err: &dyn Display) {
    let first = LOGGED
        .lock()
        .map_or(true, |mut seen| seen.insert(format!("{scope} {kind}")));
    if first {
        eprintln!("{scope} failure ({kind}): {err}; later ones are only counted");
    }
}

/// Failure counts by kind.
#[derive(Default)]
struct Failures(BTreeMap<String, u64>);

impl Failures {
    fn add(&mut self, kind: String) {
        *self.0.entry(kind).or_insert(0) += 1;
    }

    fn total(&self) -> u64 {
        self.0.values().sum()
    }

    fn merge(&mut self, other: &Self) {
        for (kind, n) in &other.0 {
            *self.0.entry(kind.clone()).or_insert(0) += n;
        }
    }
}

/// Bounded failure kind for an error: the IO error kind, or `response` for
/// a malformed or truncated HTTP response.
fn error_kind(e: &(dyn std::error::Error + 'static)) -> String {
    e.downcast_ref::<std::io::Error>()
        .map_or_else(|| "response".into(), |io| format!("io {:?}", io.kind()))
}

#[derive(Debug, Parser)]
#[command(
    name = "horizontal-load",
    about = "Load generator for the horizontal adapter benchmark"
)]
struct Args {
    /// Sockudo nodes as `host:port`, comma-separated.
    #[arg(
        long,
        env = "NODES",
        value_delimiter = ',',
        default_value = "127.0.0.1:6001,127.0.0.1:6002,127.0.0.1:6003"
    )]
    nodes: Vec<String>,

    /// WebSocket subscribers, spread evenly over nodes and channels.
    #[arg(long, env = "SUBSCRIBERS", default_value_t = 900)]
    subscribers: usize,

    /// Public channels, named `benchmark-N`.
    #[arg(long, env = "CHANNELS", default_value_t = 100)]
    channels: usize,

    /// Publishes per second, across all connections.
    #[arg(long, env = "MESSAGES_PER_SECOND", default_value_t = 1000)]
    rate: u64,

    /// Keep-alive HTTP connections for publishes, spread evenly over nodes.
    #[arg(long, env = "CONNECTIONS", default_value_t = 48)]
    connections: usize,

    /// Seconds of publishing before the measured window.
    #[arg(long, env = "WARMUP_SECONDS", default_value_t = 2)]
    warmup: u64,

    /// Seconds of the measured publish window.
    #[arg(long, env = "DURATION_SECONDS", default_value_t = 20)]
    duration: u64,

    /// Seconds to wait for deliveries after the last publish.
    #[arg(long, env = "DRAIN_SECONDS", default_value_t = 12)]
    drain: u64,

    /// Tokio worker threads. Defaults to one per CPU.
    #[arg(long, env = "WORKERS")]
    workers: Option<usize>,

    #[arg(long, env = "APP_ID", default_value = "bench-app")]
    app_id: String,

    #[arg(long, env = "APP_KEY", default_value = "bench-key")]
    app_key: String,

    #[arg(long, env = "APP_SECRET", default_value = "bench-secret")]
    app_secret: String,

    #[arg(long, env = "EVENT_NAME", default_value = "adapter-benchmark")]
    event_name: String,

    /// Also write the JSON summary to this file.
    #[arg(long, env = "RESULT_PATH")]
    result_path: Option<PathBuf>,
}

impl Args {
    fn validate(&self) -> Res<()> {
        let nodes = self.nodes.len();
        if nodes == 0 || self.subscribers == 0 || self.channels == 0 {
            return Err("NODES, SUBSCRIBERS and CHANNELS must be non-empty".into());
        }
        if self.rate == 0 || self.duration == 0 {
            return Err("MESSAGES_PER_SECOND and DURATION_SECONDS must be positive".into());
        }
        if !self.subscribers.is_multiple_of(self.channels * nodes) {
            return Err(format!(
                "SUBSCRIBERS ({}) must be divisible by CHANNELS * nodes ({})",
                self.subscribers,
                self.channels * nodes
            )
            .into());
        }
        if self.connections == 0 || !self.connections.is_multiple_of(nodes) {
            return Err(format!(
                "CONNECTIONS ({}) must be a positive multiple of the node count ({nodes})",
                self.connections
            )
            .into());
        }
        Ok(())
    }
}

fn now_us() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_micros() as u64)
}

fn hex(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut s = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        s.push(DIGITS[usize::from(b >> 4)] as char);
        s.push(DIGITS[usize::from(b & 15)] as char);
    }
    s
}

/// Microseconds, 1 us to 2 minutes, 3 significant digits.
fn histogram() -> Histogram<u64> {
    Histogram::new_with_bounds(1, 120_000_000, 3).expect("valid histogram bounds")
}

/// k6-style trend stats in milliseconds.
fn trend(h: &Histogram<u64>) -> Value {
    let ms = |us: u64| us as f64 / 1000.0;
    json!({
        "avg": h.mean().round() / 1000.0,
        "min": ms(h.min()),
        "med": ms(h.value_at_quantile(0.5)),
        "p(90)": ms(h.value_at_quantile(0.9)),
        "p(95)": ms(h.value_at_quantile(0.95)),
        "p(99)": ms(h.value_at_quantile(0.99)),
        "max": ms(h.max()),
    })
}

/// Measured window, as wall-clock microseconds of the publish time.
struct Window {
    start: AtomicU64,
    end: AtomicU64,
}

impl Window {
    fn contains(&self, t: u64) -> bool {
        // Acquire pairs with the Release stores made before publishing starts.
        t >= self.start.load(Ordering::Acquire) && t < self.end.load(Ordering::Acquire)
    }
}

struct SubResult {
    received: u64,
    failures: Failures,
    lat: Histogram<u64>,
}

impl SubResult {
    fn new() -> Self {
        Self {
            received: 0,
            failures: Failures::default(),
            lat: histogram(),
        }
    }

    fn merge(&mut self, other: &Self) -> Res<()> {
        self.received += other.received;
        self.failures.merge(&other.failures);
        self.lat.add(&other.lat)?;
        Ok(())
    }

    /// Records a failure after setup; the caller stops reading.
    fn fail(&mut self, kind: &str, err: &dyn Display) {
        log_once("websocket", kind, err);
        self.failures.add(kind.into());
    }
}

/// Parses the publish time out of a delivered event's `data` string.
fn sent_us(text: &[u8]) -> Option<u64> {
    let pos = memchr::memmem::find(text, b"sent_us")? + 7;
    let digits = text[pos..].iter().skip_while(|b| !b.is_ascii_digit());
    let mut v: u64 = 0;
    let mut any = false;
    for b in digits.take_while(|b| b.is_ascii_digit()) {
        v = v * 10 + u64::from(b - b'0');
        any = true;
    }
    any.then_some(v)
}

async fn subscribe(idx: usize, args: &Args) -> Res<WebSocketStream<TcpStream>> {
    // Subscriber `idx` joins channel `idx % channels`. Each channel's
    // subscribers rotate over the nodes.
    let node = &args.nodes[(idx / args.channels) % args.nodes.len()];
    let channel = idx % args.channels;
    let tcp = TcpStream::connect(node).await?;
    tcp.set_nodelay(true)?;
    let url = format!(
        "ws://{node}/app/{}?protocol=7&client=horizontal-load&version=1.0",
        args.app_key
    );
    let (mut ws, _) = tokio_tungstenite::client_async(url, tcp).await?;
    loop {
        let Some(msg) = ws.next().await else {
            return Err("connection closed before subscribe".into());
        };
        let Message::Text(t) = msg? else { continue };
        if t.contains("pusher:connection_established") {
            let sub = format!(
                r#"{{"event":"pusher:subscribe","data":{{"channel":"benchmark-{channel}"}}}}"#
            );
            ws.send(Message::text(sub)).await?;
        } else if t.contains("pusher_internal:subscription_succeeded") {
            return Ok(ws);
        } else if t.contains("pusher:error") {
            return Err(format!("subscribe failed: {}", t.as_str()).into());
        }
    }
}

async fn subscriber(
    idx: usize,
    args: Arc<Args>,
    ready: Arc<AtomicUsize>,
    win: Arc<Window>,
    mut stop: watch::Receiver<bool>,
) -> Res<SubResult> {
    let mut ws = subscribe(idx, &args)
        .await
        .map_err(|e| format!("subscriber {idx}: {e}"))?;
    ready.fetch_add(1, Ordering::Relaxed);

    let mut out = SubResult::new();
    loop {
        tokio::select! {
            // StreamExt::next is cancel-safe: unread frames stay in the stream.
            msg = ws.next() => match msg {
                Some(Ok(Message::Text(t))) => {
                    let b = t.as_bytes();
                    if let Some(sent) = sent_us(b) {
                        if win.contains(sent) {
                            out.received += 1;
                            out.lat.saturating_record(now_us().saturating_sub(sent).max(1));
                        }
                    } else if memchr::memmem::find(b, b"pusher:ping").is_some()
                        && let Err(e) = ws.send(Message::text(PONG)).await
                    {
                        out.fail("pong", &e);
                        break;
                    }
                }
                Some(Ok(_)) => {}
                Some(Err(e)) => {
                    out.fail("read", &e);
                    break;
                }
                None => {
                    out.fail("closed", &"server closed the connection");
                    break;
                }
            },
            // watch::Receiver::changed is cancel-safe.
            _ = stop.changed() => break,
        }
    }
    Ok(out)
}

/// Waits until every subscriber has joined its channel.
async fn wait_ready(
    subs: &mut Vec<JoinHandle<Res<SubResult>>>,
    ready: &AtomicUsize,
    want: usize,
) -> Res<()> {
    let deadline = Instant::now() + SETUP_TIMEOUT;
    while ready.load(Ordering::Relaxed) < want {
        if let Some(i) = subs.iter().position(JoinHandle::is_finished) {
            return Err(match subs.swap_remove(i).await? {
                Err(e) => e,
                Ok(_) => "subscriber closed during setup".into(),
            });
        }
        if Instant::now() > deadline {
            return Err(format!(
                "only {} of {want} subscribers ready",
                ready.load(Ordering::Relaxed)
            )
            .into());
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    Ok(())
}

struct PubResult {
    ok: u64,
    late: u64,
    connects: u64,
    failures: Failures,
    lat: Histogram<u64>,
}

impl PubResult {
    fn new() -> Self {
        Self {
            ok: 0,
            late: 0,
            connects: 0,
            failures: Failures::default(),
            lat: histogram(),
        }
    }

    fn merge(&mut self, other: &Self) -> Res<()> {
        self.ok += other.ok;
        self.late += other.late;
        self.connects += other.connects;
        self.failures.merge(&other.failures);
        self.lat.add(&other.lat)?;
        Ok(())
    }
}

/// Reads one HTTP/1.1 response with a `Content-Length` body. Returns the
/// status and whether the server closes the connection after it.
async fn read_response<S: AsyncRead + Unpin>(s: &mut S, buf: &mut Vec<u8>) -> Res<(u16, bool)> {
    let mut chunk = [0u8; 4096];
    loop {
        if let Some(h) = memchr::memmem::find(buf, b"\r\n\r\n") {
            let head = std::str::from_utf8(&buf[..h])?.to_ascii_lowercase();
            let status: u16 = head.get(9..12).ok_or("short status line")?.parse()?;
            if head.contains("transfer-encoding: chunked") {
                return Err("chunked responses are not supported".into());
            }
            let len: usize = head
                .split("\r\n")
                .find_map(|l| l.strip_prefix("content-length:"))
                .ok_or("no content-length")?
                .trim()
                .parse()?;
            let total = h + 4 + len;
            while buf.len() < total {
                let n = s.read(&mut chunk).await?;
                if n == 0 {
                    return Err("eof in body".into());
                }
                buf.extend_from_slice(&chunk[..n]);
            }
            buf.drain(..total);
            return Ok((status, head.contains("connection: close")));
        }
        let n = s.read(&mut chunk).await?;
        if n == 0 {
            return Err("eof in head".into());
        }
        buf.extend_from_slice(&chunk[..n]);
    }
}

/// Sends one request, connecting first when needed.
async fn post(
    conn: &mut Option<TcpStream>,
    node: &str,
    req: &[u8],
    buf: &mut Vec<u8>,
    connects: &mut u64,
) -> Res<u16> {
    let s = match conn.as_mut() {
        Some(s) => s,
        None => {
            let s = TcpStream::connect(node).await?;
            s.set_nodelay(true)?;
            *connects += 1;
            conn.insert(s)
        }
    };
    s.write_all(req).await?;
    let (status, close) = read_response(s, buf).await?;
    if close {
        *conn = None;
        buf.clear();
    }
    Ok(status)
}

/// Pusher auth query for a publish body, without `auth_signature`.
fn auth_query(key: &str, timestamp: u64, body: &str) -> String {
    format!(
        "auth_key={key}&auth_timestamp={timestamp}&auth_version=1.0&body_md5={:x}",
        md5::compute(body)
    )
}

/// Hex HMAC-SHA256 signature of a Pusher `POST` request.
fn sign(mac: &Hmac<Sha256>, path: &str, query: &str) -> String {
    let mut mac = mac.clone();
    mac.update(format!("POST\n{path}\n{query}").as_bytes());
    hex(&mac.finalize().into_bytes())
}

/// Builds a signed `POST /apps/{app_id}/events` request.
fn publish_request(args: &Args, mac: &Hmac<Sha256>, node: &str, seq: u64, sent_us: u64) -> Vec<u8> {
    let path = format!("/apps/{}/events", args.app_id);
    let body = json!({
        "channel": format!("benchmark-{}", seq % args.channels as u64),
        "name": args.event_name,
        "data": format!(r#"{{"sequence":{seq},"sent_us":{sent_us}}}"#),
    })
    .to_string();
    let qs = auth_query(&args.app_key, sent_us / 1_000_000, &body);
    let sig = sign(mac, &path, &qs);
    format!(
        "POST {path}?{qs}&auth_signature={sig} HTTP/1.1\r\nHost: {node}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    )
    .into_bytes()
}

/// Publishes on connection `c` at `rate / connections` per second, staggered
/// against the other connections, from `start` until `end`. A connection
/// that falls behind skips the slots it cannot send before `end`.
async fn publisher(
    c: usize,
    args: Arc<Args>,
    start: Instant,
    end: Instant,
    win: Arc<Window>,
) -> Res<PubResult> {
    let node = &args.nodes[c % args.nodes.len()];
    let mac = Hmac::<Sha256>::new_from_slice(args.app_secret.as_bytes())?;
    let period = Duration::from_secs_f64(args.connections as f64 / args.rate as f64);
    let offset = period.mul_f64(c as f64 / args.connections as f64);
    let mut conn = None;
    let mut buf = Vec::with_capacity(4096);
    let mut out = PubResult::new();
    for k in 0u64.. {
        let due = start + offset + period.mul_f64(k as f64);
        if due >= end {
            break;
        }
        tokio::time::sleep_until(due.into()).await;
        let t0 = Instant::now();
        if t0 >= end {
            break;
        }
        let late = t0.saturating_duration_since(due) > LATE;
        let t = now_us();
        let req = publish_request(&args, &mac, node, k * args.connections as u64 + c as u64, t);
        let sent = post(&mut conn, node, &req, &mut buf, &mut out.connects);
        // A complete response keeps the connection; an error or timeout drops it.
        let (answered, failure) = match tokio::time::timeout(REQUEST_TIMEOUT, sent).await {
            Ok(Ok(200)) => (true, None),
            Ok(Ok(status)) => {
                let kind = format!("status {status}");
                log_once("publish", &kind, &"unexpected response status");
                (true, Some(kind))
            }
            Ok(Err(e)) => {
                let kind = error_kind(e.as_ref());
                log_once("publish", &kind, &e);
                (false, Some(kind))
            }
            Err(e) => {
                log_once("publish", "timeout", &e);
                (false, Some("timeout".to_owned()))
            }
        };
        if !answered {
            conn = None;
            buf.clear();
        }
        if win.contains(t) {
            out.late += u64::from(late);
            if answered {
                out.lat
                    .saturating_record((t0.elapsed().as_micros() as u64).max(1));
            }
            match failure {
                None => out.ok += 1,
                Some(kind) => out.failures.add(kind),
            }
        }
    }
    Ok(out)
}

fn summary(args: &Args, p: &PubResult, s: &SubResult) -> Value {
    let per_publish = (args.subscribers / args.channels) as u64;
    let expected = p.ok * per_publish;
    let ratio = if expected == 0 {
        0.0
    } else {
        s.received as f64 / expected as f64
    };
    json!({
        "workload": {
            "nodes": args.nodes.len(),
            "subscribers": args.subscribers,
            "channels": args.channels,
            "messages_per_second": args.rate,
            "deliveries_per_publish": per_publish,
            "connections": args.connections,
            "warmup_seconds": args.warmup,
            "duration_seconds": args.duration,
            "drain_seconds": args.drain,
        },
        "outcome": {
            "publish_success": p.ok,
            "publish_failure": p.failures.total(),
            "publish_failures_by_kind": p.failures.0,
            "publish_rate": p.ok as f64 / args.duration as f64,
            "late_publishes": p.late,
            "http_connections": p.connects,
            "subscriptions_ready": args.subscribers,
            "websocket_errors": s.failures.total(),
            "websocket_errors_by_kind": s.failures.0,
            "delivery_messages": s.received,
            "expected_deliveries": expected,
            "delivery_ratio": ratio,
        },
        "delivery_latency_ms": trend(&s.lat),
        "publish_latency_ms": trend(&p.lat),
    })
}

async fn run(args: Arc<Args>) -> Res<Value> {
    let ready = Arc::new(AtomicUsize::new(0));
    let win = Arc::new(Window {
        start: AtomicU64::new(u64::MAX),
        end: AtomicU64::new(0),
    });
    let (stop_tx, stop_rx) = watch::channel(false);

    let mut subs: Vec<_> = (0..args.subscribers)
        .map(|i| {
            tokio::spawn(subscriber(
                i,
                args.clone(),
                ready.clone(),
                win.clone(),
                stop_rx.clone(),
            ))
        })
        .collect();
    wait_ready(&mut subs, &ready, args.subscribers).await?;
    println!("READY");

    let lead = Duration::from_millis(200);
    let start = Instant::now() + lead;
    let win_start = now_us() + lead.as_micros() as u64 + args.warmup * 1_000_000;
    win.start.store(win_start, Ordering::Release);
    win.end
        .store(win_start + args.duration * 1_000_000, Ordering::Release);
    let end = start + Duration::from_secs(args.warmup + args.duration);

    let pubs: Vec<_> = (0..args.connections)
        .map(|c| tokio::spawn(publisher(c, args.clone(), start, end, win.clone())))
        .collect();
    tokio::time::sleep_until((start + Duration::from_secs(args.warmup)).into()).await;
    println!("MEASURE_START");
    tokio::time::sleep_until(end.into()).await;
    println!("MEASURE_END");

    let mut p = PubResult::new();
    for h in pubs {
        p.merge(&h.await??)?;
    }
    tokio::time::sleep(Duration::from_secs(args.drain)).await;
    let _ = stop_tx.send(true);

    let mut s = SubResult::new();
    for h in subs {
        s.merge(&h.await??)?;
    }
    Ok(summary(&args, &p, &s))
}

fn main() -> Res<()> {
    let args = Args::parse();
    args.validate()?;
    let mut rt = tokio::runtime::Builder::new_multi_thread();
    if let Some(n) = args.workers {
        rt.worker_threads(n);
    }
    let result_path = args.result_path.clone();
    let summary = rt.enable_all().build()?.block_on(run(Arc::new(args)))?;
    let text = serde_json::to_string_pretty(&summary)?;
    if let Some(path) = result_path {
        std::fs::write(path, format!("{text}\n"))?;
    }
    println!("{text}");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::TcpListener;

    fn args(node: &str, rate: u64) -> Arc<Args> {
        let rate = rate.to_string();
        Arc::new(Args::parse_from([
            "horizontal-load",
            "--nodes",
            node,
            "--rate",
            rate.as_str(),
            "--connections",
            "1",
            "--subscribers",
            "1",
            "--channels",
            "1",
        ]))
    }

    fn window(start: u64, end: u64) -> Arc<Window> {
        Arc::new(Window {
            start: AtomicU64::new(start),
            end: AtomicU64::new(end),
        })
    }

    /// Length of the first complete request in `buf`.
    fn request_len(buf: &[u8]) -> Option<usize> {
        let h = memchr::memmem::find(buf, b"\r\n\r\n")?;
        let head = std::str::from_utf8(&buf[..h]).ok()?.to_ascii_lowercase();
        let len: usize = head
            .split("\r\n")
            .find_map(|l| l.strip_prefix("content-length:"))?
            .trim()
            .parse()
            .ok()?;
        (buf.len() >= h + 4 + len).then_some(h + 4 + len)
    }

    /// HTTP server that answers every request with `status` after `delay`.
    async fn server(status: u16, delay: Duration) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        tokio::spawn(async move {
            while let Ok((mut s, _)) = listener.accept().await {
                tokio::spawn(async move {
                    let mut buf = Vec::new();
                    let mut chunk = [0u8; 4096];
                    loop {
                        while let Some(n) = request_len(&buf) {
                            buf.drain(..n);
                            tokio::time::sleep(delay).await;
                            let resp =
                                format!("HTTP/1.1 {status} X\r\ncontent-length: 2\r\n\r\n{{}}");
                            if s.write_all(resp.as_bytes()).await.is_err() {
                                return;
                            }
                        }
                        match s.read(&mut chunk).await {
                            Ok(0) | Err(_) => return,
                            Ok(n) => buf.extend_from_slice(&chunk[..n]),
                        }
                    }
                });
            }
        });
        addr
    }

    async fn publish(args: Arc<Args>, run: Duration, win: Arc<Window>) -> PubResult {
        let start = Instant::now();
        let publisher = publisher(0, args, start, start + run, win);
        tokio::time::timeout(Duration::from_secs(5), publisher)
            .await
            .expect("publisher stops")
            .unwrap()
    }

    #[test]
    fn signs_like_the_pusher_docs_example() {
        let body = r#"{"name":"foo","channels":["project-3"],"data":"{\"some\":\"data\"}"}"#;
        let query = auth_query("278d425bdf160c739803", 1_353_088_179, body);
        assert_eq!(
            query,
            "auth_key=278d425bdf160c739803&auth_timestamp=1353088179&auth_version=1.0&body_md5=ec365a775a4cd0599faeb73354201b6f"
        );
        let mac = Hmac::<Sha256>::new_from_slice(b"7ad3773142a6692b25b8").unwrap();
        assert_eq!(
            sign(&mac, "/apps/3/events", &query),
            "da454824c97ba181a32ccc17a72625ba02771f50b50e1e7430e47a1f3f457e6c"
        );
    }

    #[test]
    fn sent_us_reads_the_publish_time_from_event_data() {
        let msg = br#"{"event":"adapter-benchmark","channel":"benchmark-1","data":"{\"sequence\":5,\"sent_us\":1733150000123456}"}"#;
        assert_eq!(sent_us(msg), Some(1_733_150_000_123_456));
        assert_eq!(sent_us(br#"{"event":"pusher:ping","data":{}}"#), None);
    }

    #[tokio::test]
    async fn read_response_handles_split_and_back_to_back_responses() {
        // An 8-byte pipe makes every read return a fragment.
        let (mut client, mut server) = tokio::io::duplex(8);
        tokio::spawn(async move {
            server
                .write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n{}\
                      HTTP/1.1 503 Service Unavailable\r\nConnection: close\r\ncontent-length: 0\r\n\r\n",
                )
                .await
                .unwrap();
        });
        let mut buf = Vec::new();
        assert_eq!(
            read_response(&mut client, &mut buf).await.unwrap(),
            (200, false)
        );
        assert_eq!(
            read_response(&mut client, &mut buf).await.unwrap(),
            (503, true)
        );
        assert!(buf.is_empty());
    }

    #[tokio::test]
    async fn read_response_rejects_chunked_bodies() {
        let (mut client, mut server) = tokio::io::duplex(64);
        server
            .write_all(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n")
            .await
            .unwrap();
        assert!(read_response(&mut client, &mut Vec::new()).await.is_err());
    }

    #[tokio::test]
    async fn publisher_stops_at_end_when_responses_are_slow() {
        // 50/s on one connection is a slot every 20 ms. With 100 ms responses
        // 25 slots fall before `end`, but only about 5 publishes fit.
        let node = server(200, Duration::from_millis(100)).await;
        let start = Instant::now();
        let out = publish(
            args(&node, 50),
            Duration::from_millis(500),
            window(0, u64::MAX),
        )
        .await;
        assert!(
            start.elapsed() < Duration::from_secs(1),
            "took {:?}",
            start.elapsed()
        );
        assert!((3..=6).contains(&out.ok), "ok = {}", out.ok);
        assert!(out.late > 0);
        assert_eq!(out.failures.total(), 0);
        assert_eq!(out.connects, 1);
    }

    #[tokio::test]
    async fn publisher_counts_only_the_measured_window() {
        // 200 ms of a 400 ms run at 50/s is 10 publishes.
        let node = server(200, Duration::ZERO).await;
        let t = now_us();
        let win = window(t + 200_000, t + 400_000);
        let out = publish(args(&node, 50), Duration::from_millis(400), win).await;
        assert!((8..=11).contains(&out.ok), "ok = {}", out.ok);
    }

    #[tokio::test]
    async fn publisher_counts_failed_responses_by_status() {
        let node = server(503, Duration::ZERO).await;
        let out = publish(
            args(&node, 50),
            Duration::from_millis(100),
            window(0, u64::MAX),
        )
        .await;
        assert_eq!(out.ok, 0);
        assert!(out.failures.total() > 0);
        assert_eq!(
            out.failures.0.get("status 503"),
            Some(&out.failures.total())
        );
        assert_eq!(
            out.connects, 1,
            "a complete error response keeps the connection"
        );
    }

    #[tokio::test]
    async fn publisher_counts_refused_connections() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let node = listener.local_addr().unwrap().to_string();
        drop(listener);
        let out = publish(
            args(&node, 50),
            Duration::from_millis(100),
            window(0, u64::MAX),
        )
        .await;
        assert_eq!(out.ok, 0);
        assert!(out.failures.total() > 0);
        assert_eq!(
            out.failures.0.get("io ConnectionRefused"),
            Some(&out.failures.total())
        );
    }
}
