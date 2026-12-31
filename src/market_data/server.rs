//! The market-data HTTP server: keep-alive HTTP/1.1 on its own tokio runtime and threads,
//! answering from the snapshot cell alone.
//!
//! **Strict framing.** A connection is kept alive, so any disagreement with a proxy about where a
//! request ends could put one URL's answer under another's cache key. The server therefore has its
//! own head reader and parser rather than [`crate::sinks::http`]'s, which is lenient in ways that
//! are harmless only with one request per connection. It answers `400` and closes on: a head with
//! no `\r\n\r\n` within [`MAX_REQUEST_BYTES`] or EOF before one, a bare LF or CR, a request line
//! that is not `METHOD SP /target SP HTTP/1.1` (or `HTTP/1.0`), an obs-fold, a header line without
//! a `:` or with a name that is not a token, any `Transfer-Encoding`, any `Content-Length` other
//! than one header with the value `0`, more than one `Host`, and an HTTP/1.1 request with none
//! (RFC 9112 §3.2). There is no pipelining: when bytes are already waiting behind
//! a head as it is answered, that one request gets `Connection: close` and the bytes are never read
//! as a next request.
//!
//! **Bounds.** At most `max_conns` connections are served. One over that has its head read, gets
//! [`routes::shed_response`] with `Connection: close` and is closed; one over twice that is closed
//! without reading, to bound file descriptors. A connection over the cap also closes every
//! connection waiting idle for its next request, so idle keep-alive sockets (a client's pool, a
//! CDN's) cannot hold the server full; the new connection is served if that made room by the time
//! its head is read. A connection waits at most `idle_timeout` for a
//! request to start, `head_timeout` for it to finish (`408`), and closes after `max_requests`.
//!
//! **No ingest lock.** A request reads only the [`SnapshotReader`]: one `Arc` clone under the
//! cell's lock, so a slow build or a busy ingest store never holds an answer up.
//!
//! **Metrics.** Every response counts on `dz_market_data_requests_total{status}`, a framing
//! refusal on `dz_market_data_framing_refused_total{reason}` and a shed connection on
//! `dz_market_data_shed_total`. `dz_market_data_ready` and `dz_market_data_snapshot_age_seconds`
//! are set every second from the snapshot the server would answer from, so a builder that stops
//! shows as unready there too.

use std::{
    net::SocketAddr,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    thread::JoinHandle,
    time::Duration,
};

use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::Notify,
    time::{sleep_until, timeout, timeout_at, Instant},
};
use tracing::{debug, warn};

use crate::{
    market_data::{
        build::SnapshotReader,
        response::ProblemKind,
        routes::{self, RouteConfig},
        snapshot::MarketDataSnapshot,
    },
    metrics::metrics,
    model::now_ns,
    sinks::http::{percent_decode, IO_TIMEOUT, MAX_REQUEST_BYTES},
};

pub const DEFAULT_THREADS: usize = 2;
pub const DEFAULT_MAX_CONNS: usize = 256;
pub const IDLE_TIMEOUT: Duration = Duration::from_secs(60);
pub const MAX_REQUESTS_PER_CONN: u32 = 10_000;

/// How long a closing connection is drained after its last response, so a peer still sending is
/// not answered with a reset that destroys the response it has not read yet.
const LINGER: Duration = Duration::from_secs(1);
const LINGER_BYTES: usize = 64 * 1024;

/// A strictly parsed request head.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Request {
    pub method: String,
    /// The target's path as sent, not percent-decoded: routes match it exactly.
    pub path: String,
    /// Every query pair, percent-decoded, in wire order. Repeats and empty values are kept; empty
    /// segments (`a=1&&b=2`) are skipped here and refused by the routes that read a query.
    pub params: Vec<(String, String)>,
    /// `key_encoded[i]` is true when `params[i]`'s key held a `%` on the wire, so a route can refuse
    /// a key that only matches its name once decoded (`%76enue`).
    pub key_encoded: Vec<bool>,
    /// The query as sent, after the first `?`; empty when there is none.
    pub raw_query: String,
    /// Every header, names as sent and values with surrounding whitespace removed, in wire order.
    pub headers: Vec<(String, String)>,
    pub http10: bool,
}

impl Request {
    /// The first value of a header, its name matched case-insensitively.
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(n, _)| n.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }
}

/// A route's answer. The server adds only `Content-Length`, `Connection` and `Date`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FtResponse {
    pub status: u16,
    pub content_type: &'static str,
    pub headers: Vec<(&'static str, String)>,
    pub body: Vec<u8>,
}

/// What a route reads besides the request: the snapshot loaded for this request, the time it was
/// loaded, and the server's fixed configuration.
#[derive(Debug, Clone)]
pub struct RequestCtx {
    pub snapshot: Arc<MarketDataSnapshot>,
    pub now_ns: u64,
    pub config: Arc<RouteConfig>,
}

#[derive(Debug, Clone)]
pub struct ServerConfig {
    pub bind: SocketAddr,
    /// Worker threads of the server's own runtime. Zero is refused.
    pub threads: usize,
    /// Connections served at once. Zero is refused.
    pub max_conns: usize,
    /// How long a connection may wait for a request to start.
    pub idle_timeout: Duration,
    /// How long a request may take to arrive once it has started.
    pub head_timeout: Duration,
    /// Requests answered on one connection before it closes.
    pub max_requests: u32,
    pub routes: Arc<RouteConfig>,
}

impl ServerConfig {
    pub fn new(bind: SocketAddr) -> Self {
        Self {
            bind,
            threads: DEFAULT_THREADS,
            max_conns: DEFAULT_MAX_CONNS,
            idle_timeout: IDLE_TIMEOUT,
            head_timeout: IO_TIMEOUT,
            max_requests: MAX_REQUESTS_PER_CONN,
            routes: Arc::new(RouteConfig::default()),
        }
    }
}

/// A server error answer: [`routes::server_problem`]'s body for `req`'s path, never cached.
pub(crate) fn own_error(kind: ProblemKind, req: &Request, cfg: &RouteConfig) -> FtResponse {
    let mut resp = routes::server_problem(kind, req, cfg);
    no_store(&mut resp);
    resp
}

/// The problem for a framing refusal: a body is its own case, the rest is a malformed head.
fn refusal_kind(reason: &str) -> ProblemKind {
    match reason {
        "content_length" | "transfer_encoding" => ProblemKind::BodyNotAllowed,
        _ => ProblemKind::MalformedRequest,
    }
}

fn no_store(resp: &mut FtResponse) {
    resp.headers
        .retain(|(n, _)| !n.eq_ignore_ascii_case("cache-control"));
    resp.headers.push(("Cache-Control", "no-store".to_string()));
}

/// RFC 9110 `tchar`.
fn is_tchar(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&b)
}

fn is_token(s: &str) -> bool {
    !s.is_empty() && s.bytes().all(is_tchar)
}

/// Visible ASCII and anything past it; no controls, no space.
fn is_visible(b: u8) -> bool {
    b > 0x20 && b != 0x7f
}

/// Parse one head, `\r\n\r\n` included. [`scan`] has already refused a bare CR or LF, so every
/// line break here is a CRLF.
fn parse_head(head: &[u8]) -> Result<Request, &'static str> {
    let text = std::str::from_utf8(head).map_err(|_| "encoding")?;
    let text = text.strip_suffix("\r\n\r\n").ok_or("unterminated")?;
    let mut lines = text.split("\r\n");
    let line = lines.next().unwrap_or_default();

    let parts: Vec<&str> = line.split(' ').collect();
    let [method, target, version] = parts[..] else {
        return Err("request_line");
    };
    if !is_token(method) {
        return Err("request_line");
    }
    if !target.starts_with('/') || !target.bytes().all(is_visible) {
        return Err("target");
    }
    let http10 = match version {
        "HTTP/1.1" => false,
        "HTTP/1.0" => true,
        _ => return Err("version"),
    };

    let mut headers = Vec::new();
    let (mut content_lengths, mut hosts) = (0, 0);
    for l in lines {
        if l.starts_with([' ', '\t']) {
            return Err("obs_fold");
        }
        let (name, value) = l.split_once(':').ok_or("header")?;
        let value = value.trim_matches([' ', '\t']);
        if !is_token(name)
            || value
                .bytes()
                .any(|b| b != b'\t' && !is_visible(b) && b != b' ')
        {
            return Err("header");
        }
        if name.eq_ignore_ascii_case("transfer-encoding") {
            return Err("transfer_encoding");
        }
        if name.eq_ignore_ascii_case("content-length") {
            content_lengths += 1;
            if content_lengths > 1 || value != "0" {
                return Err("content_length");
            }
        }
        if name.eq_ignore_ascii_case("host") {
            hosts += 1;
        }
        headers.push((name.to_string(), value.to_string()));
    }
    // RFC 9112 §3.2: a 1.1 request names exactly one host; a 1.0 one at most one.
    if hosts > 1 || (hosts == 0 && !http10) {
        return Err("host");
    }

    let (path, raw_query) = target.split_once('?').unwrap_or((target, ""));
    let (mut params, mut key_encoded) = (Vec::new(), Vec::new());
    for pair in raw_query.split('&').filter(|p| !p.is_empty()) {
        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
        key_encoded.push(k.contains('%'));
        params.push((percent_decode(k), percent_decode(v)));
    }
    Ok(Request {
        method: method.to_string(),
        path: path.to_string(),
        params,
        key_encoded,
        raw_query: raw_query.to_string(),
        headers,
        http10,
    })
}

/// Scan bytes from `*from` on: the head's length once `\r\n\r\n` is seen, or a refusal for a bare
/// CR or LF. Bytes after the terminator are not looked at.
fn scan(buf: &[u8], from: &mut usize) -> Option<Result<usize, &'static str>> {
    for i in *from..buf.len() {
        let prev = i.checked_sub(1).map(|j| buf[j]);
        if prev == Some(b'\r') && buf[i] != b'\n' {
            return Some(Err("bare_cr"));
        }
        if buf[i] == b'\n' {
            if prev != Some(b'\r') {
                return Some(Err("bare_lf"));
            }
            if i >= 3 && &buf[i - 3..=i] == b"\r\n\r\n" {
                return Some(Ok(i + 1));
            }
        }
    }
    *from = buf.len();
    None
}

enum ReadHead {
    /// The head is `buf[..len]`; anything after it arrived behind it.
    Head(usize),
    /// Nothing of a request arrived: EOF, a read error or the wait for one ran out.
    Closed,
    /// Part of a request arrived, then the head deadline passed.
    TimedOut,
    Refused(&'static str),
}

/// Read one head into `buf`, waiting up to `first_wait` for its first byte and `head_timeout` from
/// then for the rest.
async fn read_head(
    stream: &mut TcpStream,
    buf: &mut Vec<u8>,
    first_wait: Duration,
    head_timeout: Duration,
) -> ReadHead {
    let mut chunk = [0u8; 4096];
    let mut scanned = 0;
    let mut deadline = None;
    loop {
        let until = deadline.unwrap_or_else(|| Instant::now() + first_wait);
        let room = (MAX_REQUEST_BYTES - buf.len()).min(chunk.len());
        let n = match timeout_at(until, stream.read(&mut chunk[..room])).await {
            Err(_) if buf.is_empty() => return ReadHead::Closed,
            Err(_) => return ReadHead::TimedOut,
            Ok(Err(_)) => return ReadHead::Closed,
            Ok(Ok(0)) if buf.is_empty() => return ReadHead::Closed,
            Ok(Ok(0)) => return ReadHead::Refused("eof"),
            Ok(Ok(n)) => n,
        };
        deadline.get_or_insert_with(|| Instant::now() + head_timeout);
        buf.extend_from_slice(&chunk[..n]);
        match scan(buf, &mut scanned) {
            Some(Ok(len)) => return ReadHead::Head(len),
            Some(Err(reason)) => return ReadHead::Refused(reason),
            None if buf.len() >= MAX_REQUEST_BYTES => return ReadHead::Refused("too_large"),
            None => {}
        }
    }
}

/// Whether the client asked to keep the connection: HTTP/1.1 unless `close`, HTTP/1.0 only with
/// `keep-alive`.
fn wants_keep_alive(req: &Request) -> bool {
    let tokens = || {
        req.headers
            .iter()
            .filter(|(n, _)| n.eq_ignore_ascii_case("connection"))
            .flat_map(|(_, v)| v.split(','))
            .map(str::trim)
    };
    if tokens().any(|t| t.eq_ignore_ascii_case("close")) {
        return false;
    }
    !req.http10 || tokens().any(|t| t.eq_ignore_ascii_case("keep-alive"))
}

fn reason(status: u16) -> &'static str {
    match status {
        200 => "OK",
        308 => "Permanent Redirect",
        400 => "Bad Request",
        404 => "Not Found",
        405 => "Method Not Allowed",
        408 => "Request Timeout",
        409 => "Conflict",
        410 => "Gone",
        429 => "Too Many Requests",
        500 => "Internal Server Error",
        503 => "Service Unavailable",
        _ => "",
    }
}

const DAYS: [&str; 7] = ["Thu", "Fri", "Sat", "Sun", "Mon", "Tue", "Wed"];
const MONTHS: [&str; 12] = [
    "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
];

/// RFC 9110 IMF-fixdate.
fn http_date(unix_secs: u64) -> String {
    let (days, rem) = (unix_secs / 86_400, unix_secs % 86_400);
    let (y, m, d) = crate::market_data::native::civil_from_days(days as i64);
    format!(
        "{}, {d:02} {} {y:04} {:02}:{:02}:{:02} GMT",
        DAYS[(days % 7) as usize],
        MONTHS[m as usize - 1],
        rem / 3600,
        rem % 3600 / 60,
        rem % 60
    )
}

/// The bytes of a response. `HEAD` gets the head alone, with the body's length.
fn encode(resp: &FtResponse, head_only: bool, keep: bool) -> Vec<u8> {
    use std::fmt::Write as _;
    let mut head = format!(
        "HTTP/1.1 {} {}\r\nContent-Type: {}\r\n",
        resp.status,
        reason(resp.status),
        resp.content_type
    );
    for (name, value) in &resp.headers {
        // `headers_ok` has replaced any response with such a value; this keeps a mistake there
        // from splitting the response.
        if !header_value_ok(value) {
            continue;
        }
        let _ = write!(head, "{name}: {value}\r\n");
    }
    let _ = write!(
        head,
        "Content-Length: {}\r\nConnection: {}\r\nDate: {}\r\n\r\n",
        resp.body.len(),
        if keep { "keep-alive" } else { "close" },
        http_date(now_ns() / 1_000_000_000)
    );
    let mut out = head.into_bytes();
    if !head_only {
        out.extend_from_slice(&resp.body);
    }
    out
}

struct Shared {
    reader: SnapshotReader,
    cfg: ServerConfig,
    active: AtomicUsize,
    /// Woken when a connection arrives over the cap: idle connections close to make room.
    reclaim: Notify,
}

/// One accepted connection's place in the count, released when its task ends.
struct Slot(Arc<Shared>);

impl Drop for Slot {
    fn drop(&mut self) {
        self.0.active.fetch_sub(1, Ordering::Release);
        metrics().market_data_connections.dec();
    }
}

/// How often the readiness gauges are refreshed.
const GAUGE_INTERVAL: Duration = Duration::from_secs(1);

/// Keep `dz_market_data_ready` and the snapshot's age current. Read on a timer rather than by the
/// builder, which cannot report its own hang.
async fn update_gauges(reader: SnapshotReader) {
    let m = metrics();
    loop {
        let snapshot = reader.load();
        let now = now_ns();
        m.market_data_ready.set(i64::from(snapshot.is_ready(now)));
        m.market_data_snapshot_age_seconds
            .set(now.saturating_sub(snapshot.built_at_ns) as f64 / 1e9);
        tokio::time::sleep(GAUGE_INTERVAL).await;
    }
}

async fn accept_loop(listener: TcpListener, shared: Arc<Shared>) {
    let cap = shared.cfg.max_conns;
    loop {
        let stream = match listener.accept().await {
            Ok((stream, _)) => stream,
            Err(e) => {
                // Out of descriptors, most likely: let some connections finish.
                debug!(error = %e, "market data: accept failed");
                tokio::time::sleep(Duration::from_millis(50)).await;
                continue;
            }
        };
        let n = shared.active.fetch_add(1, Ordering::Relaxed) + 1;
        metrics().market_data_connections.inc();
        let slot = Slot(shared.clone());
        if n > cap.saturating_mul(2) {
            continue; // dropped unread
        }
        if n > cap {
            shared.reclaim.notify_waiters();
        }
        tokio::spawn(async move {
            serve(stream, slot, n > cap).await;
        });
    }
}

/// Serve one connection until it closes. A shed connection gets the shed answer to its first head.
///
/// Holds the connection's [`Slot`]. A connection closed to make room releases it before its socket
/// closes, so a client that sees the close and retries finds the room already counted.
async fn serve(mut stream: TcpStream, slot: Slot, mut shed: bool) {
    let shared = slot.0.clone();
    let sh = &*shared;
    let _ = stream.set_nodelay(true);
    let cfg = &sh.cfg;
    let mut buf = Vec::with_capacity(1024);
    let mut served = 0u32;
    loop {
        buf.clear();
        let first_wait = if shed {
            cfg.head_timeout
        } else {
            match idle(&stream, &sh.reclaim, cfg.idle_timeout).await {
                Some(left) => left,
                None => {
                    drop(slot);
                    drop(stream);
                    return;
                }
            }
        };
        let outcome = read_head(&mut stream, &mut buf, first_wait, cfg.head_timeout).await;
        // Idle connections closed when this one arrived: if that made room, serve it.
        if shed && sh.active.load(Ordering::Acquire) <= cfg.max_conns {
            shed = false;
        }
        // Read off the bytes rather than the parsed request, so a refused or timed-out `HEAD`
        // still gets no body.
        let bodyless = buf.starts_with(b"HEAD ");
        let parsed = match outcome {
            ReadHead::Closed => return,
            ReadHead::TimedOut => Err((ProblemKind::RequestTimeout, "timeout")),
            ReadHead::Refused(why) => Err((refusal_kind(why), why)),
            ReadHead::Head(len) => {
                let trailing = buf.len() > len || waiting(&stream).await;
                parse_head(&buf[..len])
                    .map(|req| (req, trailing))
                    .map_err(|why| (refusal_kind(why), why))
            }
        };
        let (req, mut resp, mut keep) = match parsed {
            _ if shed => {
                metrics().market_data_shed.inc();
                let req = parsed.map(|(r, _)| r).unwrap_or_default();
                let mut resp = routes::shed_response(&req, &cfg.routes);
                no_store(&mut resp);
                (req, resp, false)
            }
            Err((kind, why)) => {
                debug!(
                    reason = why,
                    status = kind.status(),
                    "market data: request refused"
                );
                metrics()
                    .market_data_framing_refused
                    .with_label_values(&[why])
                    .inc();
                let req = Request::default();
                let resp = own_error(kind, &req, &cfg.routes);
                (req, resp, false)
            }
            Ok((req, trailing)) => {
                served += 1;
                let keep = !trailing && served < cfg.max_requests && wants_keep_alive(&req);
                let resp = if req.method == "GET" || req.method == "HEAD" {
                    let ctx = RequestCtx {
                        snapshot: sh.reader.load(),
                        now_ns: now_ns(),
                        config: cfg.routes.clone(),
                    };
                    routes::route(&req, &ctx)
                } else {
                    // `finish` adds `Allow`.
                    own_error(ProblemKind::MethodNotAllowed, &req, &cfg.routes)
                };
                (req, resp, keep)
            }
        };
        routes::finish(&mut resp, &req, &cfg.routes);
        if !headers_ok(&mut resp, &req, &cfg.routes) {
            keep = false;
        }
        metrics()
            .market_data_requests
            .with_label_values(&[status_label(resp.status)])
            .inc();
        let bytes = encode(&resp, bodyless, keep);
        match timeout(IO_TIMEOUT, stream.write_all(&bytes)).await {
            Ok(Ok(())) => {}
            _ => return,
        }
        if !keep {
            linger(stream).await;
            return;
        }
    }
}

/// Wait for the next request to start. `None` when `wait` runs out, or when a connection over the
/// cap wants this one's slot; otherwise what is left of `wait`.
async fn idle(stream: &TcpStream, reclaim: &Notify, wait: Duration) -> Option<Duration> {
    let deadline = Instant::now() + wait;
    tokio::select! {
        ready = stream.readable() => {
            ready.ok().map(|()| deadline.saturating_duration_since(Instant::now()))
        }
        () = reclaim.notified() => None,
        () = sleep_until(deadline) => None,
    }
}

/// Whether a header value can go on the wire: no CR, LF or NUL, which would end the line or the
/// head early and let the value write headers or a response of its own.
fn header_value_ok(value: &str) -> bool {
    !value.bytes().any(|b| matches!(b, b'\r' | b'\n' | 0))
}

/// Check a finished response's header values. One that cannot go on the wire replaces the whole
/// response with a `500` (passed through [`routes::finish`] in turn): dropping only that header
/// could drop one such as `Cache-Control`. Returns `false` when it replaced the response.
fn headers_ok(resp: &mut FtResponse, req: &Request, cfg: &RouteConfig) -> bool {
    let Some((name, _)) = resp.headers.iter().find(|(_, v)| !header_value_ok(v)) else {
        return true;
    };
    warn!(
        header = name,
        status = resp.status,
        "market data: a header value holds a line break; answering 500"
    );
    *resp = own_error(ProblemKind::InternalError, req, cfg);
    routes::finish(resp, req, cfg);
    false
}

/// The status as a label, from a fixed set so a route can never mint a series.
fn status_label(status: u16) -> &'static str {
    match status {
        200 => "200",
        308 => "308",
        400 => "400",
        404 => "404",
        405 => "405",
        408 => "408",
        409 => "409",
        410 => "410",
        429 => "429",
        500 => "500",
        503 => "503",
        _ => "other",
    }
}

/// Whether more bytes are already waiting behind the head just read. Polls once and never waits.
async fn waiting(stream: &TcpStream) -> bool {
    let mut one = [0u8; 1];
    matches!(
        timeout(Duration::ZERO, stream.peek(&mut one)).await,
        Ok(Ok(n)) if n > 0
    )
}

/// Close after the last response: send FIN, then read and discard until the peer closes, so data
/// it is still sending does not turn the close into a reset that destroys the response.
async fn linger(mut stream: TcpStream) {
    if stream.shutdown().await.is_err() {
        return;
    }
    let mut sink = [0u8; 4096];
    let mut drained = 0;
    let deadline = Instant::now() + LINGER;
    while drained < LINGER_BYTES {
        match timeout_at(deadline, stream.read(&mut sink)).await {
            Ok(Ok(n)) if n > 0 => drained += n,
            _ => return,
        }
    }
}

/// Bind `cfg.bind` and serve it on a dedicated runtime (`market-data-http` workers) inside a named
/// OS thread (`market-data-server`). Binding happens before this returns, so a taken port is the
/// caller's error. Zero threads or a zero connection cap is refused.
pub fn spawn_server(
    cfg: ServerConfig,
    reader: SnapshotReader,
) -> std::io::Result<(SocketAddr, JoinHandle<()>)> {
    if cfg.threads == 0 || cfg.max_conns == 0 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "the market-data server needs at least one thread and one connection",
        ));
    }
    let listener = std::net::TcpListener::bind(cfg.bind)?;
    listener.set_nonblocking(true)?;
    let addr = listener.local_addr()?;
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(cfg.threads)
        .thread_name("market-data-http")
        .enable_all()
        .build()?;
    let shared = Arc::new(Shared {
        reader,
        cfg,
        active: AtomicUsize::new(0),
        reclaim: Notify::new(),
    });
    let handle = std::thread::Builder::new()
        .name("market-data-server".into())
        .spawn(move || {
            runtime.block_on(async move {
                tokio::spawn(update_gauges(shared.reader.clone()));
                match TcpListener::from_std(listener) {
                    Ok(listener) => accept_loop(listener, shared).await,
                    Err(e) => warn!(error = %e, "market data: server listener failed"),
                }
            })
        })?;
    Ok((addr, handle))
}

#[cfg(test)]
mod tests {
    use std::{
        io::{BufRead, BufReader, Read, Write},
        net::TcpStream as StdStream,
    };

    use super::*;
    use crate::{
        ingest::channel_filter::ChannelFilter,
        market_data::{
            snapshot::{HostState, SnapshotParts},
            testing,
        },
        model::{lock, BookSnapshot, DepthSnapshot, InstrumentSnapshot, QuoteMap},
    };

    fn snapshot() -> MarketDataSnapshot {
        MarketDataSnapshot::from_parts(SnapshotParts {
            seq: 1,
            built_at_ns: now_ns(),
            host: HostState {
                dz_connected: true,
                warmed_up: true,
                interval_ns: 250_000_000,
            },
            index: Arc::from(&b"index"[..]),
            entries: Vec::new(),
            channels: Vec::new(),
            retired: Vec::new(),
            venues: Vec::new(),
            reference: Vec::new(),
            cold: Vec::new(),
        })
    }

    /// The server's defaults, with the routes [`testing::spawn`] serves.
    fn base() -> ServerConfig {
        ServerConfig {
            routes: Arc::new(testing::route_config()),
            ..ServerConfig::new("127.0.0.1:0".parse().unwrap())
        }
    }

    fn short() -> ServerConfig {
        ServerConfig {
            idle_timeout: Duration::from_millis(300),
            head_timeout: Duration::from_millis(300),
            ..base()
        }
    }

    /// The server's own answer for `kind`, as the test servers render it.
    fn own(kind: ProblemKind) -> FtResponse {
        routes::server_problem(kind, &Request::default(), &testing::route_config())
    }

    fn spawn_with(cfg: ServerConfig) -> SocketAddr {
        spawn_server(cfg, SnapshotReader::fixed(snapshot()))
            .unwrap()
            .0
    }

    struct Client(BufReader<StdStream>);

    #[derive(Debug)]
    struct Resp {
        status: u16,
        headers: Vec<(String, String)>,
        body: Vec<u8>,
    }

    impl Resp {
        fn header(&self, name: &str) -> Option<&str> {
            self.headers
                .iter()
                .find(|(n, _)| n.eq_ignore_ascii_case(name))
                .map(|(_, v)| v.as_str())
        }
        fn count(&self, name: &str) -> usize {
            self.headers
                .iter()
                .filter(|(n, _)| n.eq_ignore_ascii_case(name))
                .count()
        }
        fn closes(&self) -> bool {
            self.header("connection") == Some("close")
        }
    }

    impl Client {
        fn new(addr: SocketAddr) -> Self {
            let s = StdStream::connect(addr).unwrap();
            s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
            Self(BufReader::new(s))
        }
        fn send(&mut self, bytes: &[u8]) {
            self.0.get_mut().write_all(bytes).unwrap();
        }
        /// Start a head and leave it unfinished, so the server is mid-read and the connection
        /// is not idle; waits for the server to have read it.
        fn busy(&mut self, partial: &[u8]) {
            self.send(partial);
            std::thread::sleep(Duration::from_millis(100));
        }
        fn get(&mut self, path: &str) -> Resp {
            self.send(format!("GET {path} HTTP/1.1\r\nHost: x\r\n\r\n").as_bytes());
            self.read(false)
        }
        fn read(&mut self, head: bool) -> Resp {
            let mut line = String::new();
            assert!(
                self.0.read_line(&mut line).unwrap() > 0,
                "EOF before a response"
            );
            let status = line.split(' ').nth(1).unwrap().parse().unwrap();
            let mut headers = Vec::new();
            loop {
                line.clear();
                self.0.read_line(&mut line).unwrap();
                let l = line.trim_end_matches("\r\n");
                if l.is_empty() {
                    break;
                }
                let (n, v) = l.split_once(':').unwrap();
                headers.push((n.to_string(), v.trim().to_string()));
            }
            let mut resp = Resp {
                status,
                headers,
                body: Vec::new(),
            };
            if !head {
                let len: usize = resp.header("content-length").unwrap().parse().unwrap();
                resp.body = vec![0; len];
                self.0.read_exact(&mut resp.body).unwrap();
            }
            resp
        }
        /// The server closes: EOF, or a reset once it has gone.
        fn assert_closed(&mut self) {
            let mut rest = Vec::new();
            match self.0.read_to_end(&mut rest) {
                Ok(_) => assert!(rest.is_empty(), "bytes after the last response: {rest:?}"),
                Err(e) => assert_eq!(e.kind(), std::io::ErrorKind::ConnectionReset, "{e}"),
            }
        }
    }

    fn refused(addr: SocketAddr, bytes: &[u8]) -> Resp {
        let mut c = Client::new(addr);
        c.send(bytes);
        let r = c.read(false);
        assert_eq!(r.status, 400, "{:?}", String::from_utf8_lossy(bytes));
        assert!(r.closes());
        c.assert_closed();
        r
    }

    // --- parsing ---

    #[test]
    fn params_are_decoded_in_wire_order_beside_the_raw_query() {
        let r = parse_head(
            b"GET /v1/quote?venue=%68l&%76enue=x&symbol=A%2FB&venue= HTTP/1.1\r\nHost: x\r\n\r\n",
        )
        .unwrap();
        assert_eq!(r.path, "/v1/quote");
        assert_eq!(r.raw_query, "venue=%68l&%76enue=x&symbol=A%2FB&venue=");
        let p: Vec<(&str, &str)> = r
            .params
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_str()))
            .collect();
        assert_eq!(
            p,
            [
                ("venue", "hl"),
                ("venue", "x"),
                ("symbol", "A/B"),
                ("venue", "")
            ]
        );
        assert_eq!(r.key_encoded, [false, true, false, false]);
    }

    #[test]
    fn the_path_is_kept_as_sent() {
        let r = parse_head(b"GET /v1/%71uote HTTP/1.1\r\nHost: x\r\n\r\n").unwrap();
        assert_eq!(r.path, "/v1/%71uote");
        assert!(r.params.is_empty() && r.raw_query.is_empty());
    }

    #[test]
    fn malformed_heads_are_refused_by_the_parser() {
        for head in [
            &b"GET  / HTTP/1.1\r\nHost: x\r\n\r\n"[..],
            b"GET /nope HTTP/1.1 x\r\n\r\n",
            b"GET /nope HTTP/2\r\n\r\n",
            b"GET / http/1.1\r\n\r\n",
            b"G(T / HTTP/1.1\r\nHost: x\r\n\r\n",
            b"GET /nope HTTP/1.1\r\nHost : x\r\n\r\n",
            b"GET /nope HTTP/1.1\r\n: x\r\n\r\n",
            b"GET /nope HTTP/1.1\r\nA: x\r\n b\r\n\r\n",
            b"GET /nope HTTP/1.1\r\nA: x\x01\r\n\r\n",
            b"GET /nope HTTP/1.1\r\nContent-Length: 00\r\n\r\n",
            b"GET /nope HTTP/1.1\r\nTransfer-Encoding: identity\r\n\r\n",
            b"GET /\xff HTTP/1.1\r\nHost: x\r\n\r\n",
            b"GET /nope HTTP/1.1\r\n\r\n",
            b"GET /nope HTTP/1.1\r\nHost: x\r\nHost: y\r\n\r\n",
            b"GET /nope HTTP/1.0\r\nHost: x\r\nhost: x\r\n\r\n",
        ] {
            assert!(
                parse_head(head).is_err(),
                "{:?}",
                String::from_utf8_lossy(head)
            );
        }
    }

    #[test]
    fn a_header_value_with_a_line_break_becomes_a_500() {
        let cfg = testing::route_config();
        for bad in ["a\r\nSet-Cookie: x", "a\nb", "a\rb", "a\0b"] {
            let mut resp = own(ProblemKind::UnknownRoute);
            resp.headers
                .push(("Cache-Control", "max-age=1".to_string()));
            resp.headers.push(("X-Bad", bad.to_string()));
            assert!(!headers_ok(&mut resp, &Request::default(), &cfg), "{bad:?}");
            assert_eq!(resp.status, 500);
            assert_eq!(resp.body, own(ProblemKind::InternalError).body);
            assert_eq!(
                resp.headers.iter().filter(|(n, _)| *n == "X-Bad").count(),
                0
            );
            let cc: Vec<_> = resp
                .headers
                .iter()
                .filter(|(n, _)| *n == "Cache-Control")
                .collect();
            assert_eq!(cc, [&("Cache-Control", "no-store".to_string())]);
            assert_eq!(resp.headers.iter().filter(|(n, _)| *n == "Link").count(), 1);
        }
        let mut ok = own(ProblemKind::UnknownRoute);
        ok.headers.push(("X-Fine", "a, b\tc".to_string()));
        assert!(headers_ok(&mut ok, &Request::default(), &cfg));
        assert_eq!(ok.status, 404);
    }

    #[test]
    fn encode_never_writes_a_line_break_from_a_header_value() {
        let mut resp = own(ProblemKind::UnknownRoute);
        resp.headers
            .push(("X-Bad", "a\r\nSet-Cookie: x".to_string()));
        let bytes = encode(&resp, false, true);
        let text = String::from_utf8(bytes).unwrap();
        assert!(!text.contains("Set-Cookie"), "{text}");
        assert!(!text.contains("X-Bad"), "{text}");
    }

    #[test]
    fn the_date_is_an_imf_fixdate() {
        assert_eq!(http_date(0), "Thu, 01 Jan 1970 00:00:00 GMT");
        assert_eq!(http_date(1_700_000_000), "Tue, 14 Nov 2023 22:13:20 GMT");
    }

    // --- keep-alive ---

    #[test]
    fn serves_several_requests_on_one_connection() {
        let mut c = Client::new(testing::spawn(snapshot()));
        for _ in 0..3 {
            let r = c.get("/nope");
            assert_eq!(r.status, 404);
            assert_eq!(r.header("connection"), Some("keep-alive"));
        }
    }

    #[test]
    fn responses_carry_length_connection_and_date() {
        let mut c = Client::new(testing::spawn(snapshot()));
        let r = c.get("/nope");
        assert_eq!(r.header("content-length"), Some(&*r.body.len().to_string()));
        assert!(r.header("date").unwrap().ends_with(" GMT"));
        assert_eq!(
            r.header("content-type"),
            Some(own(ProblemKind::UnknownRoute).content_type)
        );
    }

    #[test]
    fn connection_close_closes() {
        let mut c = Client::new(testing::spawn(snapshot()));
        c.send(b"GET /nope HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n");
        assert!(c.read(false).closes());
        c.assert_closed();
    }

    #[test]
    fn http_1_0_closes_unless_keep_alive() {
        let addr = testing::spawn(snapshot());
        let mut c = Client::new(addr);
        c.send(b"GET /nope HTTP/1.0\r\n\r\n");
        assert!(c.read(false).closes());
        c.assert_closed();

        let mut c = Client::new(addr);
        for _ in 0..2 {
            c.send(b"GET /nope HTTP/1.0\r\nConnection: Keep-Alive\r\n\r\n");
            assert_eq!(c.read(false).header("connection"), Some("keep-alive"));
        }
    }

    #[test]
    fn a_connection_closes_after_max_requests() {
        let mut c = Client::new(spawn_with(ServerConfig {
            max_requests: 2,
            ..short()
        }));
        assert!(!c.get("/nope").closes());
        assert!(c.get("/nope").closes());
        c.assert_closed();
    }

    #[test]
    fn bytes_after_a_head_get_one_answer_then_close() {
        let mut c = Client::new(testing::spawn(snapshot()));
        c.send(b"GET /a HTTP/1.1\r\nHost: x\r\n\r\nGET /b HTTP/1.1\r\nHost: x\r\n\r\n");
        let r = c.read(false);
        assert_eq!(r.status, 404);
        assert!(r.closes());
        c.assert_closed();
    }

    // --- framing refusals ---

    #[test]
    fn an_unterminated_head_at_the_cap_is_refused_and_closed() {
        let mut head = b"GET /".to_vec();
        head.resize(MAX_REQUEST_BYTES, b'a');
        refused(testing::spawn(snapshot()), &head);
    }

    #[test]
    fn eof_mid_head_closes() {
        let mut c = Client::new(testing::spawn(snapshot()));
        c.send(b"GET /nope HTTP/1.1\r\nHost: x\r\n");
        c.0.get_ref().shutdown(std::net::Shutdown::Write).unwrap();
        let r = c.read(false);
        assert_eq!(r.status, 400);
        assert!(r.closes());
        c.assert_closed();
    }

    #[test]
    fn transfer_encoding_is_refused_and_closed() {
        refused(
            testing::spawn(snapshot()),
            b"GET /nope HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n",
        );
    }

    #[test]
    fn content_length_5_is_refused_and_closed() {
        refused(
            testing::spawn(snapshot()),
            b"GET /nope HTTP/1.1\r\nContent-Length: 5\r\n\r\nhello",
        );
    }

    #[test]
    fn an_unparseable_content_length_is_refused() {
        refused(
            testing::spawn(snapshot()),
            b"GET /nope HTTP/1.1\r\nContent-Length: x\r\n\r\n",
        );
    }

    #[test]
    fn a_repeated_content_length_is_refused() {
        refused(
            testing::spawn(snapshot()),
            b"GET /nope HTTP/1.1\r\nContent-Length: 0\r\nContent-Length: 0\r\n\r\n",
        );
    }

    #[test]
    fn content_length_0_is_accepted() {
        let mut c = Client::new(testing::spawn(snapshot()));
        for _ in 0..2 {
            c.send(b"GET /nope HTTP/1.1\r\ncontent-length:  0 \r\nHost: x\r\n\r\n");
            let r = c.read(false);
            assert_eq!(r.status, 404);
            assert!(!r.closes());
        }
    }

    #[test]
    fn a_bare_lf_is_refused() {
        let addr = testing::spawn(snapshot());
        refused(addr, b"GET /nope HTTP/1.1\nHost: x\n\n");
        refused(addr, b"GET /nope HTTP/1.1\r\nHost: x\n\r\n\r\n");
        refused(addr, b"GET /nope HTTP/1.1\r\nHost: x\rY\r\n\r\n");
    }

    #[test]
    fn a_header_without_colon_is_refused() {
        refused(
            testing::spawn(snapshot()),
            b"GET /nope HTTP/1.1\r\nHost x\r\n\r\n",
        );
    }

    #[test]
    fn a_target_not_starting_with_slash_is_refused() {
        let addr = testing::spawn(snapshot());
        refused(addr, b"GET http://x/ HTTP/1.1\r\nHost: x\r\n\r\n");
        refused(addr, b"OPTIONS * HTTP/1.1\r\nHost: x\r\n\r\n");
    }

    #[test]
    fn a_missing_or_repeated_host_is_refused() {
        let addr = testing::spawn(snapshot());
        refused(addr, b"GET /nope HTTP/1.1\r\n\r\n");
        refused(addr, b"GET /nope HTTP/1.1\r\nHost: x\r\nHost: y\r\n\r\n");
        refused(addr, b"GET /nope HTTP/1.1\r\nHost: x\r\nhost: x\r\n\r\n");
        refused(addr, b"GET /nope HTTP/1.0\r\nHost: x\r\nHost: x\r\n\r\n");
    }

    /// The refused or shed `HEAD`: a head and nothing after it.
    fn bodyless(c: &mut Client, status: u16) {
        let r = c.read(true);
        assert_eq!(r.status, status);
        assert!(r.closes());
        c.assert_closed();
    }

    #[test]
    fn a_refused_head_request_gets_no_body() {
        let addr = spawn_with(short());
        let mut c = Client::new(addr);
        c.send(b"HEAD /nope HTTP/1.1\r\nHost: x\r\nContent-Length: 1\r\n\r\nx");
        bodyless(&mut c, 400);
        let mut c = Client::new(addr);
        c.send(b"HEAD /nope HTTP/1.1\r\n\r\n");
        bodyless(&mut c, 400);
        let mut c = Client::new(addr);
        c.send(b"HEAD /nope HT");
        bodyless(&mut c, 408);
    }

    #[test]
    fn a_shed_head_request_gets_no_body() {
        let addr = spawn_with(ServerConfig {
            max_conns: 1,
            ..base()
        });
        let mut held = Client::new(addr);
        held.busy(b"GET /nope HT");
        let mut over = Client::new(addr);
        over.send(b"HEAD /nope HTTP/1.1\r\nHost: x\r\n\r\n");
        bodyless(&mut over, 429);
    }

    // --- methods, timeouts, the cap ---

    #[test]
    fn other_methods_get_405() {
        let mut c = Client::new(testing::spawn(snapshot()));
        for m in ["POST", "PUT", "DELETE", "OPTIONS", "get"] {
            c.send(format!("{m} / HTTP/1.1\r\nHost: x\r\n\r\n").as_bytes());
            let r = c.read(false);
            assert_eq!(r.status, 405, "{m}");
            assert_eq!(r.header("allow"), Some("GET, HEAD"));
            assert!(!r.closes(), "a 405 leaves the framing intact");
        }
    }

    #[test]
    fn a_reference_path_gets_reference_bodies_from_the_server() {
        const PING: &str = "/hyperliquid/api/v3/ping";
        let json = |r: &Resp| serde_json::from_slice::<serde_json::Value>(&r.body).unwrap();
        let mut c = Client::new(testing::spawn(snapshot()));
        c.send(format!("POST {PING} HTTP/1.1\r\nHost: x\r\n\r\n").as_bytes());
        let r = c.read(false);
        assert_eq!(r.status, 405);
        assert_eq!(r.header("content-type"), Some("application/json"));
        assert_eq!(r.header("allow"), Some("GET, HEAD"));
        assert_eq!(r.header("cache-control"), Some("no-store"));
        assert_eq!(json(&r)["code"], -1020);
        // This snapshot is ready and puts no venue on the surface.
        let r = c.get(PING);
        assert_eq!(r.status, 404);
        assert_eq!(json(&r)["code"], -1020);
        // A head that does not parse has no path, so it keeps the problem body.
        let r = refused(
            testing::spawn(snapshot()),
            format!("GET {PING} HTTP/1.1\r\nHost: x\r\nContent-Length: 5\r\n\r\n").as_bytes(),
        );
        assert_eq!(r.header("content-type"), Some("application/problem+json"));

        // Two held, so the second shed connection stays under the drop-unread limit even while
        // the first one's slot is still being released.
        let addr = spawn_with(ServerConfig {
            max_conns: 2,
            ..base()
        });
        let mut held = [Client::new(addr), Client::new(addr)];
        for c in &mut held {
            c.busy(b"GET /nope HT");
        }
        let r = Client::new(addr).get(PING);
        assert_eq!(r.status, 429);
        assert_eq!(r.header("content-type"), Some("application/json"));
        assert_eq!(r.header("retry-after"), Some("1"));
        assert_eq!(json(&r)["code"], -1003);
        let r = Client::new(addr).get("/nope");
        assert_eq!(r.status, 429);
        assert_eq!(r.header("content-type"), Some("application/problem+json"));
    }

    #[test]
    fn head_has_no_body() {
        let mut c = Client::new(testing::spawn(snapshot()));
        c.send(b"HEAD /nope HTTP/1.1\r\nHost: x\r\n\r\n");
        let r = c.read(true);
        assert_eq!(r.status, 404);
        let len = own(ProblemKind::UnknownRoute).body.len().to_string();
        assert_eq!(r.header("content-length"), Some(len.as_str()));
        // The next response starts right after the head: no body was written.
        assert_eq!(c.get("/nope").status, 404);
    }

    #[test]
    fn idle_connection_closes() {
        let mut c = Client::new(spawn_with(short()));
        assert_eq!(c.get("/nope").status, 404);
        let t = std::time::Instant::now();
        c.assert_closed();
        assert!(t.elapsed() < Duration::from_secs(3));
    }

    #[test]
    fn a_slow_head_gets_408_and_closes() {
        let mut c = Client::new(spawn_with(short()));
        c.send(b"GET /nope HT");
        let r = c.read(false);
        assert_eq!(r.status, 408);
        assert!(r.closes());
        c.assert_closed();
    }

    #[test]
    fn a_connection_over_the_cap_gets_429_and_closes() {
        let addr = spawn_with(ServerConfig {
            max_conns: 1,
            ..base()
        });
        let mut held = Client::new(addr);
        assert_eq!(held.get("/nope").status, 404);
        held.busy(b"GET /nope HT");

        let mut over = Client::new(addr);
        let r = over.get("/nope");
        assert_eq!(r.status, 429);
        assert!(r.closes());
        assert_eq!(r.header("retry-after"), Some("1"));
        assert_eq!(r.header("cache-control"), Some("no-store"));
        assert_eq!(
            r.body,
            routes::shed_response(&Request::default(), &testing::route_config()).body
        );
        over.assert_closed();

        // The held connection is still served.
        held.send(b"TP/1.1\r\nHost: x\r\n\r\n");
        assert_eq!(held.read(false).status, 404);
    }

    #[test]
    fn an_idle_connection_is_closed_for_one_over_the_cap() {
        let addr = spawn_with(ServerConfig {
            max_conns: 1,
            ..base()
        });
        let mut held = Client::new(addr);
        assert_eq!(held.get("/nope").status, 404);
        let t = std::time::Instant::now();
        let mut over = Client::new(addr);
        held.assert_closed();
        assert!(t.elapsed() < Duration::from_secs(1), "{:?}", t.elapsed());
        // The idle one made room, so the new one is served and kept alive.
        for _ in 0..2 {
            let r = over.get("/nope");
            assert_eq!(r.status, 404);
            assert!(!r.closes());
        }
    }

    #[test]
    fn above_twice_the_cap_connections_close_unread() {
        let addr = spawn_with(ServerConfig {
            max_conns: 1,
            ..base()
        });
        let mut held = Client::new(addr);
        held.busy(b"GET /nope HT");
        // Sends nothing, so it holds the one shedding slot while its head is awaited.
        let _shedding = Client::new(addr);
        std::thread::sleep(Duration::from_millis(100));
        let mut c = Client::new(addr);
        c.assert_closed();
    }

    // --- hooks ---

    #[test]
    fn every_response_passes_through_finish() {
        let addr = spawn_with(ServerConfig {
            max_conns: 1,
            head_timeout: Duration::from_secs(1),
            ..short()
        });
        let mut held = Client::new(addr);
        let mut seen = vec![held.get("/nope")];
        held.send(b"HEAD /nope HTTP/1.1\r\nHost: x\r\n\r\n");
        seen.push(held.read(true));
        held.send(b"POST / HTTP/1.1\r\nHost: x\r\n\r\n");
        seen.push(held.read(false));
        held.busy(b"GET /nope HTTP/1.1");
        let mut over = Client::new(addr);
        seen.push(over.get("/nope"));
        over.assert_closed();
        drop(over);
        held.send(b"\nHost: x\n\n");
        seen.push(held.read(false));
        held.assert_closed();
        drop(held);
        // Both slots are released once the server sees the clients go.
        std::thread::sleep(Duration::from_millis(200));
        let mut slow = Client::new(addr);
        slow.send(b"GET /nope HT");
        seen.push(slow.read(false));

        let statuses: Vec<u16> = seen.iter().map(|r| r.status).collect();
        assert_eq!(statuses, [404, 404, 405, 429, 400, 408]);
        for r in &seen {
            for name in ["x-content-type-options", "vary", "link", "cache-control"] {
                assert_eq!(r.count(name), 1, "{name} on {}", r.status);
            }
        }
    }

    #[test]
    fn server_errors_come_from_server_problem_with_no_store() {
        let addr = spawn_with(short());
        let mut c = Client::new(addr);
        let mut seen = vec![c.get("/nope")];
        c.send(b"PATCH / HTTP/1.1\r\nHost: x\r\n\r\n");
        seen.push(c.read(false));
        c.send(b"GET /nope HT");
        seen.push(c.read(false));
        seen.push(refused(
            addr,
            b"GET /nope HTTP/1.1\r\nContent-Length: 1\r\n\r\nx",
        ));
        seen.push(refused(addr, b"GET /nope HTTP/1.1\nHost: x\n\n"));
        let kinds = [
            ProblemKind::UnknownRoute,
            ProblemKind::MethodNotAllowed,
            ProblemKind::RequestTimeout,
            ProblemKind::BodyNotAllowed,
            ProblemKind::MalformedRequest,
        ];
        assert_eq!(seen.len(), kinds.len());
        for (r, kind) in seen.iter().zip(kinds) {
            assert_eq!(r.status, kind.status());
            assert_eq!(r.body, own(kind).body, "{}", kind.slug());
            assert_eq!(r.header("content-type"), Some("application/problem+json"));
            assert_eq!(r.header("cache-control"), Some("no-store"), "{}", r.status);
        }
    }

    #[test]
    fn answers_while_every_ingest_store_is_locked() {
        let instruments = InstrumentSnapshot::default();
        let quotes = QuoteMap::default();
        let books = BookSnapshot::default();
        let depth = DepthSnapshot::default();
        let filter: Arc<std::sync::Mutex<ChannelFilter>> = Default::default();
        let _held = (
            lock(&instruments),
            lock(&quotes),
            lock(&books),
            lock(&depth),
            lock(&filter),
        );
        let mut c = Client::new(testing::spawn(snapshot()));
        for _ in 0..3 {
            assert_eq!(c.get("/nope").status, 404);
        }
    }
}
