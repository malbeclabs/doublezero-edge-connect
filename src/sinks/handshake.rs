use std::{sync::OnceLock, time::Duration};

use anyhow::{Context, Result};
use tokio::net::{TcpListener, TcpStream};
use tokio_tungstenite::{
    tungstenite::{
        handshake::server::{Callback, ErrorResponse, NoCallback, Request},
        http::StatusCode,
        protocol::WebSocketConfig,
    },
    WebSocketStream,
};

// Bound how long a stalled upgrade can occupy a client slot.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
// Cap inbound frames and messages to bound memory while allowing large outbound books.
pub(super) const MAX_FRAME: usize = 64 * 1024;

static ALLOWED_ORIGINS: OnceLock<Vec<reqwest::Url>> = OnceLock::new();

/// Configure additional origins before starting any WebSocket sinks and return the canonical
/// origins loaded. Only the first call takes effect.
pub fn init_allowed_origins(raw: &str) -> Vec<String> {
    serialized_origins(ALLOWED_ORIGINS.get_or_init(|| parse_allowed_origins(raw)))
}

fn serialized_origins(origins: &[reqwest::Url]) -> Vec<String> {
    origins
        .iter()
        .map(|url| url.origin().ascii_serialization())
        .collect()
}

pub(super) fn listener_is_loopback(listener: &TcpListener) -> bool {
    listener
        .local_addr()
        .map_or(true, |addr| addr.ip().is_loopback())
}

fn parse_allowed_origins(raw: &str) -> Vec<reqwest::Url> {
    let mut allowed = Vec::new();
    for (index, entry) in raw.split(',').map(str::trim).enumerate() {
        if entry.is_empty() {
            continue;
        }
        match normalized_origin(entry) {
            Some(origin) => allowed.push(origin),
            None => tracing::warn!(
                entry = index + 1,
                "ignoring invalid DZ_WS_ALLOWED_ORIGINS entry (expected an HTTP or HTTPS origin)"
            ),
        }
    }
    allowed
}

fn normalized_origin(value: &str) -> Option<reqwest::Url> {
    let url = reqwest::Url::parse(value).ok()?;
    let default_port = match url.scheme() {
        "http" => ":80",
        "https" => ":443",
        _ => return None,
    };
    let origin = url.origin().ascii_serialization();
    let value = value.strip_suffix(default_port).unwrap_or(value);
    value.eq_ignore_ascii_case(&origin).then_some(url)
}

fn origin_allowed(request: &Request, allowed: &[reqwest::Url], listener_is_loopback: bool) -> bool {
    let mut origins = request.headers().get_all("origin").iter();
    let Some(value) = origins.next() else {
        // Native non-browser clients can omit Origin.
        return true;
    };
    if origins.next().is_some() {
        return false;
    }
    let Some(origin) = value.to_str().ok().and_then(normalized_origin) else {
        return false;
    };
    if matches!(
        origin.host_str(),
        Some("localhost" | "127.0.0.1" | "[::1]" | "host.docker.internal")
    ) || allowed.contains(&origin)
    {
        return true;
    }
    if listener_is_loopback {
        return false;
    }
    let mut hosts = request.headers().get_all("host").iter();
    let Some(host) = hosts.next().and_then(|v| v.to_str().ok()) else {
        return false;
    };
    hosts.next().is_none()
        && normalized_origin(&format!("{}://{host}", origin.scheme())).as_ref() == Some(&origin)
}

pub(super) async fn accept(
    stream: TcpStream,
    listener_is_loopback: bool,
) -> Result<WebSocketStream<TcpStream>> {
    accept_with_route(stream, listener_is_loopback, MAX_FRAME, NoCallback).await
}

#[allow(
    clippy::result_large_err,
    reason = "tungstenite fixes the callback error type"
)]
pub(super) async fn accept_with_route(
    stream: TcpStream,
    listener_is_loopback: bool,
    max_frame: usize,
    route: impl Callback + Unpin,
) -> Result<WebSocketStream<TcpStream>> {
    // Send every frame at once. Without TCP_NODELAY, Linux holds a small write while an earlier one
    // waits for its ACK, and the reader's delayed ACK can make that wait up to ~40 ms: a reader then
    // gets burst messages late. A failure only warns, the connection still works.
    if let Err(e) = stream.set_nodelay(true) {
        tracing::warn!("could not enable TCP_NODELAY on a WebSocket connection: {e}");
    }
    let limits = WebSocketConfig::default()
        .max_message_size(Some(max_frame))
        .max_frame_size(Some(max_frame));
    let ws = tokio::time::timeout(
        HANDSHAKE_TIMEOUT,
        tokio_tungstenite::accept_hdr_async_with_config(
            stream,
            |request: &Request, response| {
                let allowed = ALLOWED_ORIGINS.get_or_init(|| {
                    parse_allowed_origins(
                        &std::env::var("DZ_WS_ALLOWED_ORIGINS").unwrap_or_default(),
                    )
                });
                if !origin_allowed(request, allowed, listener_is_loopback) {
                    let mut refusal = ErrorResponse::new(None);
                    *refusal.status_mut() = StatusCode::FORBIDDEN;
                    return Err(refusal);
                }
                route.on_request(request, response)
            },
            Some(limits),
        ),
    )
    .await
    .context("handshake timed out")??;
    Ok(ws)
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;

    pub(in crate::sinks) async fn assert_origin_forbidden(addr: std::net::SocketAddr, path: &str) {
        use tokio_tungstenite::tungstenite::{client::IntoClientRequest, Error};

        let mut request = format!("ws://{addr}{path}").into_client_request().unwrap();
        request
            .headers_mut()
            .insert("Origin", "null".parse().unwrap());
        let error = tokio_tungstenite::connect_async(request).await.unwrap_err();
        assert!(
            matches!(error, Error::Http(response) if response.status() == StatusCode::FORBIDDEN)
        );
    }

    #[tokio::test]
    async fn accepted_connections_send_without_delay() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let client = tokio::spawn(async move {
            tokio_tungstenite::connect_async(format!("ws://{addr}/"))
                .await
                .unwrap()
        });
        let (stream, _) = listener.accept().await.unwrap();
        // The accepted socket starts without it, so the check below proves the handshake set it.
        assert!(!stream.nodelay().unwrap());
        let ws = accept(stream, true).await.unwrap();
        assert!(ws.get_ref().nodelay().unwrap());
        drop(client.await.unwrap());
    }

    #[test]
    fn allowed_origins_keep_only_valid_normalized_entries() {
        use std::sync::{Arc, Mutex};

        #[derive(Clone, Default)]
        struct Log(Arc<Mutex<Vec<u8>>>);
        impl std::io::Write for Log {
            fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(buf);
                Ok(buf.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }

        let log = Log::default();
        let writer = log.clone();
        let _guard = tracing::subscriber::set_default(
            tracing_subscriber::fmt()
                .with_ansi(false)
                .with_writer(move || writer.clone())
                .finish(),
        );

        let allowed = parse_allowed_origins(
            " , HTTP://one.example:80 ,https://user:secret-pass@bad.example,https://two.example:443, https://x/, x, null,, https://three.example:444 ",
        );
        assert_eq!(
            serialized_origins(&allowed),
            [
                "http://one.example",
                "https://two.example",
                "https://three.example:444"
            ]
        );
        let output = String::from_utf8(log.0.lock().unwrap().clone()).unwrap();
        assert!(output.contains("entry=3"), "{output}");
        assert!(!output.contains("secret-pass"), "{output}");
        assert!(!output.contains("bad.example"), "{output}");
    }

    #[test]
    fn same_authority_requires_a_non_loopback_bind() {
        let mut request = Request::default();
        request
            .headers_mut()
            .insert("origin", "https://feed.example".parse().unwrap());
        assert!(!origin_allowed(&request, &[], false));
        request
            .headers_mut()
            .append("host", "feed.example".parse().unwrap());
        request
            .headers_mut()
            .append("host", "feed.example".parse().unwrap());
        assert!(!origin_allowed(&request, &[], false));
        for (origin, host, expected) in [
            ("https://feed.example", "FEED.example:443", true),
            ("http://feed.example:80", "feed.example", true),
            ("https://feed.example:8000", "feed.example:8000", true),
            ("https://feed.example:8000", "feed.example", false),
            ("https://feed.example", "feed.example:80", false),
            ("https://feed.example", "foreign.example", false),
            ("https://feed.example", "feed.example/", false),
        ] {
            request
                .headers_mut()
                .insert("origin", origin.parse().unwrap());
            request.headers_mut().insert("host", host.parse().unwrap());
            assert_eq!(
                origin_allowed(&request, &[], false),
                expected,
                "{origin} {host}"
            );
            assert!(!origin_allowed(&request, &[], true));
        }
        for origin in [
            "http://localhost:9999",
            "http://127.0.0.1:8081",
            "http://[::1]:8082",
            "http://host.docker.internal:8082",
            "https://host.docker.internal:8443",
            "http://HOST.DOCKER.INTERNAL:8082",
            "http://host.docker.internal",
        ] {
            request
                .headers_mut()
                .insert("origin", origin.parse().unwrap());
            assert!(origin_allowed(&request, &[], true), "{origin}");
            assert!(origin_allowed(&request, &[], false), "{origin}");
        }
    }

    #[test]
    fn origin_must_match_one_complete_allowed_origin() {
        let allowed = [normalized_origin("HTTPS://Dashboard.example:443").unwrap()];
        let mut request = Request::default();
        assert!(origin_allowed(&request, &[], true));
        for value in ["https://dashboard.example", "https://DASHBOARD.example:443"] {
            request
                .headers_mut()
                .insert("origin", value.parse().unwrap());
            assert!(origin_allowed(&request, &allowed, true));
            assert!(!origin_allowed(&request, &[], true));
        }
        for value in [
            "null",
            "",
            "https://dashboard.example:444",
            "http://dashboard.example",
            "https://dashboard.example.test",
            "https://user@dashboard.example",
            "https://dashboard.example/",
            "https://dashboard.example?x",
            "https://dashboard.example#x",
            "http://host.docker.internal.example:8082",
            "http://not-host.docker.internal:8082",
            "http://host.docker.internal.:8082",
            "ws://host.docker.internal:8082",
            "http://host.docker.internal:8082/",
        ] {
            request
                .headers_mut()
                .insert("origin", value.parse().unwrap());
            assert!(!origin_allowed(&request, &allowed, true), "{value}");
        }
        request
            .headers_mut()
            .insert("origin", "https://dashboard.example".parse().unwrap());
        request
            .headers_mut()
            .append("origin", "https://dashboard.example".parse().unwrap());
        assert!(!origin_allowed(&request, &allowed, true));
    }
}
