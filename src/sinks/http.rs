//! Shared hand-rolled HTTP/1.1 scaffolding for the crate's small on-demand HTTP sinks (currently
//! [`crate::sinks::metrics`]; a query API sink is a second consumer). This crate deliberately
//! carries no HTTP framework dependency, so the accept loop, request-line parsing and response
//! writing live here once rather than being duplicated per sink.
//!
//! A sink supplies a handler — `Fn(&Request) -> (status, content_type, body)` — and gets a
//! connection-accepting server built on it via [`serve_loop`]. Every request is answered with
//! `Connection: close`, so there is no keep-alive bookkeeping. No TLS (consistent with the rest of
//! the service surface); terminate at a reverse proxy if a sink built on this is exposed beyond a
//! trusted network.

use std::{sync::Arc, time::Duration};

use anyhow::Result;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::Semaphore,
    time::timeout,
};
use tracing::debug;

/// Cap on request bytes read before giving up parsing the request line — these are tiny GET
/// requests; anything larger is malformed or hostile and gets a `400`.
pub const MAX_REQUEST_BYTES: usize = 8192;

/// Per-connection read/write deadline. An exchange is a few KiB and completes in milliseconds; a
/// client that trickles a request (slowloris) or stops reading the response is dropped at this
/// bound rather than parking a task + fd indefinitely.
pub const IO_TIMEOUT: Duration = Duration::from_secs(5);

/// `text/plain` content type shared by the plain-text (non-encoded-body) responses.
pub const TEXT_PLAIN: &str = "text/plain; charset=utf-8";

/// A parsed request line: method, path (query stripped), the decoded query parameters and the
/// header block.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Request {
    pub method: String,
    pub path: String,
    /// `(key, value)` pairs from the query string, in wire order, percent-decoded.
    pub params: Vec<(String, String)>,
    /// The `Content-Length` header value, `0` if absent or unparseable. This scaffolding never
    /// reads a request body (every sink built on it takes its input from the query string), so this
    /// exists only so a handler can **detect and refuse** one — see `sinks::admin`'s `POST`, which
    /// must not silently ignore a caller's body while treating an empty one as "clear everything".
    pub content_length: usize,
    /// `(name, value)` pairs for every other header line, in wire order, names as received
    /// (compare via [`Request::header`], which is case-insensitive per RFC 7230). Kept general
    /// rather than picking out one more named field, so the next sink that needs a header (e.g.
    /// `sinks::admin`'s CSRF-defeating header) reads it without a second parser.
    pub headers: Vec<(String, String)>,
}

impl Request {
    /// The first value bound to `key` in the query string, if present.
    pub fn query(&self, key: &str) -> Option<&str> {
        self.params
            .iter()
            .find(|(k, _)| k == key)
            .map(|(_, v)| v.as_str())
    }

    /// The first value bound to `name` among the request headers, case-insensitively (header names
    /// are case-insensitive on the wire — RFC 7230 §3.2).
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HostPolicy {
    Any,
    LoopbackOnly,
    LoopbackAndDockerHost,
}

pub fn validate_host_header(req: &Request, port: u16, policy: HostPolicy) -> bool {
    if policy == HostPolicy::Any {
        return true;
    }
    let mut hosts = req
        .headers
        .iter()
        .filter(|(k, _)| k.eq_ignore_ascii_case("host"));
    let Some((_, value)) = hosts.next() else {
        return false;
    };
    let Some((host, requested_port)) = value.rsplit_once(':') else {
        return false;
    };
    hosts.next().is_none()
        && requested_port == port.to_string()
        && (matches!(host, "127.0.0.1" | "[::1]")
            || host.eq_ignore_ascii_case("localhost")
            || (policy == HostPolicy::LoopbackAndDockerHost
                && host.eq_ignore_ascii_case("host.docker.internal")))
}

/// Extract a [`Request`] from the request line (e.g. `GET /v1/p?id=A%3AB HTTP/1.1`), uppercasing
/// the method and percent-decoding query keys/values. Returns `None` if the line is missing or
/// malformed (no method, or no target).
pub fn parse_request(buf: &[u8]) -> Option<Request> {
    let text = std::str::from_utf8(buf).ok()?;
    let mut lines = text.lines();
    let line = lines.next()?;
    let mut parts = line.split_whitespace();
    let method = parts.next()?.to_ascii_uppercase();
    let target = parts.next()?;
    let mut target_parts = target.splitn(2, '?');
    let path = target_parts.next().unwrap_or(target).to_string();
    let params = target_parts
        .next()
        .map(parse_query_params)
        .unwrap_or_default();
    let headers = parse_headers(lines);
    let content_length = headers
        .iter()
        .find(|(k, _)| k.eq_ignore_ascii_case("content-length"))
        .and_then(|(_, v)| v.trim().parse().ok())
        .unwrap_or(0);
    Some(Request {
        method,
        path,
        params,
        content_length,
        headers,
    })
}

/// Parse every header line (everything after the request line, up to the blank-line terminator or
/// the end of what's buffered so far) into `(name, value)` pairs, names and values as received
/// (untrimmed of nothing but the standard `": "` split — comparisons go through
/// [`Request::header`], which is case-insensitive). A line with no `:` is skipped rather than
/// rejected, so one malformed header doesn't take an otherwise-parseable request down.
fn parse_headers<'a>(header_lines: impl Iterator<Item = &'a str>) -> Vec<(String, String)> {
    let mut headers = Vec::new();
    for line in header_lines {
        if line.is_empty() {
            break; // the blank line ends the headers
        }
        if let Some((name, value)) = line.split_once(':') {
            headers.push((name.trim().to_string(), value.trim().to_string()));
        }
    }
    headers
}

/// Split a query string on `&` into percent-decoded `(key, value)` pairs. A pair with no `=` gets
/// an empty value; empty segments (e.g. a trailing `&`) are skipped.
pub fn parse_query_params(query: &str) -> Vec<(String, String)> {
    query
        .split('&')
        .filter(|pair| !pair.is_empty())
        .map(|pair| {
            let mut kv = pair.splitn(2, '=');
            let key = kv.next().unwrap_or("");
            let value = kv.next().unwrap_or("");
            (percent_decode(key), percent_decode(value))
        })
        .collect()
}

/// Hand-written percent-decoder: maps each `%XX` escape to its byte; anything else passes through
/// unchanged. This is a query-string decoder, not full `application/x-www-form-urlencoded` — `+`
/// is left as a literal plus, not turned into a space. A truncated or non-hex escape (malformed
/// input) is left as literal characters rather than rejected, so one bad escape doesn't take an
/// otherwise-parseable request down.
///
/// `pub` (not just used internally for query values): a sink that decodes its own path segments —
/// e.g. `sinks::api`, where a suffixed product id's `#` must survive as a literal path byte rather
/// than being read as a URI fragment by a client that builds the request through URL parsing — reuses
/// this rather than carrying a second decoder that could silently drift from it.
pub fn percent_decode(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            let hi = (bytes[i + 1] as char).to_digit(16);
            let lo = (bytes[i + 2] as char).to_digit(16);
            if let (Some(hi), Some(lo)) = (hi, lo) {
                out.push(((hi * 16) + lo) as u8);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// Accumulate the request head until the blank-line terminator (`\r\n\r\n`) or the byte cap. Scans
/// only the freshly-appended tail (plus a 3-byte carry across the append boundary) instead of
/// rescanning the whole buffer each read.
pub async fn read_request_head(stream: &mut TcpStream, buf: &mut Vec<u8>) -> Result<()> {
    let mut tmp = [0u8; 1024];
    loop {
        let n = stream.read(&mut tmp).await?;
        if n == 0 {
            break; // client closed before sending a full request
        }
        let scan_from = buf.len().saturating_sub(3);
        buf.extend_from_slice(&tmp[..n]);
        if buf[scan_from..].windows(4).any(|w| w == b"\r\n\r\n") || buf.len() > MAX_REQUEST_BYTES {
            break;
        }
    }
    Ok(())
}

/// Write a complete `HTTP/1.1` response and flush it, all under [`IO_TIMEOUT`]. Bounding the write
/// too matters: a client that opened the connection but never drains the response must not pin the
/// task/fd past the deadline.
pub async fn write_response(
    stream: &mut TcpStream,
    status: &str,
    content_type: &str,
    body: &[u8],
) -> Result<()> {
    let header = format!(
        "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    timeout(IO_TIMEOUT, async {
        stream.write_all(header.as_bytes()).await?;
        stream.write_all(body).await?;
        stream.flush().await?;
        Ok::<_, anyhow::Error>(())
    })
    .await??;
    Ok(())
}

/// A response as `(status line, content type, body)`; `status` and a fixed set of content types are
/// always `'static` string literals in practice, but `content_type` is owned since an encoder (e.g.
/// the Prometheus text encoder) may hand back a computed value.
pub type Response = (&'static str, String, Vec<u8>);

/// Read one request off `stream`, dispatch it to `handler`, and write the response — all the
/// per-connection plumbing every hand-rolled sink here needs: a read-deadline `408`, a
/// malformed-request `400`, then whatever `handler` decides for a well-formed request (a `405` for
/// an unsupported method is the handler's call, since some future sink might reasonably serve more
/// than `GET`).
pub async fn handle_conn<H>(mut stream: TcpStream, handler: &H) -> Result<()>
where
    H: Fn(&Request) -> Response,
{
    let mut buf = Vec::with_capacity(1024);
    match timeout(IO_TIMEOUT, read_request_head(&mut stream, &mut buf)).await {
        Ok(Ok(())) => {}
        Ok(Err(e)) => return Err(e),
        Err(_elapsed) => {
            return write_response(
                &mut stream,
                "408 Request Timeout",
                TEXT_PLAIN,
                b"request timeout\n",
            )
            .await;
        }
    }

    let Some(request) = buf
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .filter(|end| end + 4 <= MAX_REQUEST_BYTES)
        .and_then(|end| parse_request(&buf[..end + 4]))
    else {
        return write_response(&mut stream, "400 Bad Request", TEXT_PLAIN, b"bad request\n").await;
    };

    let (status, content_type, body) = handler(&request);
    write_response(&mut stream, status, &content_type, &body).await
}

/// The shared accept loop: bounds concurrent connections to `max_conns` (excess clients wait in the
/// OS accept queue instead of each costing a task + fd) and spawns [`handle_conn`] per connection
/// with `handler`. Returns only on a fatal accept error.
pub async fn serve_loop<H>(listener: TcpListener, max_conns: usize, handler: Arc<H>) -> Result<()>
where
    H: Fn(&Request) -> Response + Send + Sync + 'static,
{
    serve_loop_with_policy(listener, max_conns, HostPolicy::Any, handler).await
}

/// Non-loopback listeners use [`HostPolicy::Any`]. Rejected hosts receive `403 Forbidden` before dispatch to `handler`.
pub async fn serve_loop_with_policy<H>(
    listener: TcpListener,
    max_conns: usize,
    loopback_policy: HostPolicy,
    handler: Arc<H>,
) -> Result<()>
where
    H: Fn(&Request) -> Response + Send + Sync + 'static,
{
    let addr = listener.local_addr()?;
    let policy = if addr.ip().is_loopback() {
        loopback_policy
    } else {
        HostPolicy::Any
    };
    let handler = Arc::new(move |req: &Request| {
        if validate_host_header(req, addr.port(), policy) {
            handler(req)
        } else {
            (
                "403 Forbidden",
                TEXT_PLAIN.to_string(),
                b"forbidden\n".to_vec(),
            )
        }
    });
    let limiter = Arc::new(Semaphore::new(max_conns));
    loop {
        // Acquire a slot *before* accepting, so at most `max_conns` connections are in flight.
        let permit = limiter
            .clone()
            .acquire_owned()
            .await
            .expect("http connection semaphore never closed");
        let (stream, _peer) = listener.accept().await?;
        let handler = handler.clone();
        tokio::spawn(async move {
            let _permit = permit; // held for the connection's lifetime; released on task end
            if let Err(e) = handle_conn(stream, handler.as_ref()).await {
                debug!("http connection ended: {e}");
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn truncated_and_oversized_request_heads_receive_400() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let task = tokio::spawn(serve_loop(
            listener,
            1,
            Arc::new(|_: &Request| panic!("incomplete head reached handler")),
        ));
        for length in [64, MAX_REQUEST_BYTES + 1] {
            let mut head = b"GET / HTTP/1.1\r\nHost: ".to_vec();
            head.resize(length, b'x');
            let mut stream = TcpStream::connect(addr).await.unwrap();
            stream.write_all(&head).await.unwrap();
            if length <= MAX_REQUEST_BYTES {
                stream.shutdown().await.unwrap();
            }
            let mut reply = String::new();
            timeout(IO_TIMEOUT, stream.read_to_string(&mut reply))
                .await
                .unwrap()
                .unwrap();
            assert!(reply.starts_with("HTTP/1.1 400 Bad Request\r\n"), "{reply}");
        }
        task.abort();
    }

    #[test]
    fn restricted_hosts_require_one_matching_authority_and_port() {
        use HostPolicy::*;
        let mut req = parse_request(b"GET / HTTP/1.1\r\n\r\n").unwrap();
        assert!(!validate_host_header(&req, 9098, LoopbackOnly));
        assert!(!validate_host_header(&req, 9098, LoopbackAndDockerHost));
        assert!(validate_host_header(&req, 9098, Any));
        for (value, admin, api) in [
            ("127.0.0.1:9098", true, true),
            ("LOCALHOST:9098", true, true),
            ("[::1]:9098", true, true),
            ("host.docker.internal:9098", false, true),
            ("localhost", false, false),
            ("localhost:9099", false, false),
            ("localhost.example:9098", false, false),
            ("example@localhost:9098", false, false),
        ] {
            req.headers = vec![("hOsT".into(), value.into())];
            assert_eq!(
                validate_host_header(&req, 9098, LoopbackOnly),
                admin,
                "{value}"
            );
            assert_eq!(
                validate_host_header(&req, 9098, LoopbackAndDockerHost),
                api,
                "{value}"
            );
            assert!(validate_host_header(&req, 9098, Any));
        }
        req.headers = vec![("Host".into(), "localhost:9098".into()); 2];
        assert!(!validate_host_header(&req, 9098, LoopbackAndDockerHost));
    }

    #[tokio::test]
    async fn host_policy_follows_the_listener_bind() {
        for (bind, expected) in [("127.0.0.1:0", 403), ("0.0.0.0:0", 200)] {
            let listener = TcpListener::bind(bind).await.unwrap();
            let port = listener.local_addr().unwrap().port();
            let task = tokio::spawn(serve_loop_with_policy(
                listener,
                1,
                HostPolicy::LoopbackOnly,
                Arc::new(|_: &Request| ("200 OK", TEXT_PLAIN.into(), Vec::new())),
            ));
            let response = reqwest::Client::new()
                .get(format!("http://127.0.0.1:{port}/"))
                .header("Host", format!("collector.example:{port}"))
                .send()
                .await
                .unwrap();
            assert_eq!(response.status().as_u16(), expected);
            task.abort();
        }
    }

    #[test]
    fn a_request_line_splits_into_method_path_and_query() {
        let r = parse_request(b"GET /v1/products?limit=5&x=1 HTTP/1.1\r\nHost: x\r\n\r\n").unwrap();
        assert_eq!(r.method, "GET");
        assert_eq!(r.path, "/v1/products");
        assert_eq!(r.query("limit"), Some("5"));
        assert_eq!(r.query("x"), Some("1"));
        assert_eq!(r.query("absent"), None);
    }

    #[test]
    fn a_path_without_a_query_yields_no_params() {
        let r = parse_request(b"GET /metrics HTTP/1.1\r\n\r\n").unwrap();
        assert_eq!(r.path, "/metrics");
        assert_eq!(r.query("anything"), None);
    }

    /// Percent-encoding matters: a product id carries `:` and `#`, and `#` in particular must survive
    /// as a value rather than being read as a fragment delimiter.
    #[test]
    fn percent_encoded_values_are_decoded() {
        let r = parse_request(b"GET /v1/p?id=HYPERLIQUID%3ABTC%232.41 HTTP/1.1\r\n\r\n").unwrap();
        assert_eq!(r.query("id"), Some("HYPERLIQUID:BTC#2.41"));
    }

    #[test]
    fn a_malformed_request_line_is_rejected() {
        assert!(parse_request(b"nonsense\r\n\r\n").is_none());
    }

    /// A `Content-Length` header is picked up case-insensitively — the one signal
    /// `sinks::admin`'s `POST` handler needs to refuse a body-bearing request.
    #[test]
    fn a_content_length_header_is_parsed_case_insensitively() {
        // The capitalised form (`Content-Length:`) is what real clients send (`curl -d`, browsers,
        // every HTTP library's default) — a lowercase fixture would also satisfy a case-*sensitive*
        // `==` comparison, so it could never fail on the bug this test is named for.
        let r =
            parse_request(b"POST /admin/channels HTTP/1.1\r\nContent-Length: 11\r\n\r\n").unwrap();
        assert_eq!(r.content_length, 11);
    }

    /// No header at all (the common case: every real sink here is `GET`-only, or a `POST` with
    /// nothing but a query string) reads as zero, not an error.
    #[test]
    fn a_missing_content_length_header_reads_as_zero() {
        let r = parse_request(b"GET /v1/products HTTP/1.1\r\nHost: x\r\n\r\n").unwrap();
        assert_eq!(r.content_length, 0);
    }

    /// `Request::header` is a general, case-insensitive lookup over every header line — not just
    /// `Content-Length` — since `sinks::admin`'s CSRF-defeating header needs the same mechanism.
    #[test]
    fn header_looks_up_any_header_case_insensitively() {
        let r = parse_request(
            b"POST /admin/channels HTTP/1.1\r\nX-DZ-Admin-Request: 1\r\nHost: x\r\n\r\n",
        )
        .unwrap();
        assert_eq!(r.header("x-dz-admin-request"), Some("1"));
        assert_eq!(r.header("X-DZ-ADMIN-REQUEST"), Some("1"));
        assert_eq!(r.header("nonexistent"), None);
    }

    /// A request with no headers at all still parses, with an empty header list rather than a
    /// panic or a `None` request.
    #[test]
    fn a_request_with_no_headers_has_an_empty_header_list() {
        let r = parse_request(b"GET /metrics HTTP/1.1\r\n\r\n").unwrap();
        assert!(r.headers.is_empty());
        assert_eq!(r.header("anything"), None);
    }
}
