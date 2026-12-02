//! Load generator for the horizontal adapter benchmark. It runs the
//! `adapter-horizontal.js` workload: Pusher WebSocket subscribers spread over
//! nodes and channels, plus signed HTTP publishes at a fixed rate over
//! keep-alive connections.
//!
//! Prints `MEASURE_START` and `MEASURE_END` when the measured window opens and
//! closes, then a JSON summary shaped like the k6 script's.

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use clap::Parser;
use futures_util::{SinkExt, StreamExt};
use hdrhistogram::Histogram;
use hmac::{Hmac, KeyInit, Mac};
use serde_json::{Value, json};
use sha2::Sha256;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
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
    errors: u64,
    lat: Histogram<u64>,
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
    let mut ws = subscribe(idx, &args).await?;
    ready.fetch_add(1, Ordering::Relaxed);

    let mut out = SubResult {
        received: 0,
        errors: 0,
        lat: histogram(),
    };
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
                        && ws.send(Message::text(PONG)).await.is_err()
                    {
                        out.errors += 1;
                        break;
                    }
                }
                Some(Ok(_)) => {}
                Some(Err(_)) | None => {
                    out.errors += 1;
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
    fail: u64,
    late: u64,
    connects: u64,
    lat: Histogram<u64>,
}

impl PubResult {
    fn new() -> Self {
        Self {
            ok: 0,
            fail: 0,
            late: 0,
            connects: 0,
            lat: histogram(),
        }
    }

    fn merge(&mut self, other: &Self) -> Res<()> {
        self.ok += other.ok;
        self.fail += other.fail;
        self.late += other.late;
        self.connects += other.connects;
        self.lat.add(&other.lat)?;
        Ok(())
    }
}

/// Reads one HTTP/1.1 response with a `Content-Length` body. Returns the
/// status and whether the server closes the connection after it.
async fn read_response(s: &mut TcpStream, buf: &mut Vec<u8>) -> Res<(u16, bool)> {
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

/// Builds a signed `POST /apps/{app_id}/events` request.
fn publish_request(args: &Args, mac: &Hmac<Sha256>, node: &str, seq: u64, sent_us: u64) -> Vec<u8> {
    let path = format!("/apps/{}/events", args.app_id);
    let body = json!({
        "channel": format!("benchmark-{}", seq % args.channels as u64),
        "name": args.event_name,
        "data": format!(r#"{{"sequence":{seq},"sent_us":{sent_us}}}"#),
    })
    .to_string();
    let qs = format!(
        "auth_key={}&auth_timestamp={}&auth_version=1.0&body_md5={:x}",
        args.app_key,
        sent_us / 1_000_000,
        md5::compute(&body)
    );
    let mut mac = mac.clone();
    mac.update(format!("POST\n{path}\n{qs}").as_bytes());
    let sig = hex(&mac.finalize().into_bytes());
    format!(
        "POST {path}?{qs}&auth_signature={sig} HTTP/1.1\r\nHost: {node}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    )
    .into_bytes()
}

/// Publishes on connection `c` at `rate / connections` per second, staggered
/// against the other connections, from `start` until `end`.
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
        let late = Instant::now().saturating_duration_since(due) > LATE;
        let t = now_us();
        let req = publish_request(&args, &mac, node, k * args.connections as u64 + c as u64, t);
        let t0 = Instant::now();
        let sent = post(&mut conn, node, &req, &mut buf, &mut out.connects);
        let status = match tokio::time::timeout(REQUEST_TIMEOUT, sent).await {
            Ok(Ok(status)) => Some(status),
            _ => {
                conn = None;
                buf.clear();
                None
            }
        };
        if win.contains(t) {
            out.late += u64::from(late);
            if status.is_some() {
                out.lat
                    .saturating_record((t0.elapsed().as_micros() as u64).max(1));
            }
            if status == Some(200) {
                out.ok += 1;
            } else {
                out.fail += 1;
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
            "publish_failure": p.fail,
            "publish_rate": p.ok as f64 / args.duration as f64,
            "late_publishes": p.late,
            "http_connections": p.connects,
            "subscriptions_ready": args.subscribers,
            "websocket_errors": s.errors,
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

    let mut s = SubResult {
        received: 0,
        errors: 0,
        lat: histogram(),
    };
    for h in subs {
        let r = h.await??;
        s.received += r.received;
        s.errors += r.errors;
        s.lat.add(&r.lat)?;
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
