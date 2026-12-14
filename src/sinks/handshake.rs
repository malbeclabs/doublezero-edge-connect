use std::{sync::LazyLock, time::Duration};

use anyhow::{Context, Result};
use tokio::net::TcpStream;
use tokio_tungstenite::{
    tungstenite::{
        handshake::server::{Callback, ErrorResponse, NoCallback, Request},
        http::StatusCode,
        protocol::WebSocketConfig,
    },
    WebSocketStream,
};

const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
pub(super) const MAX_FRAME: usize = 64 * 1024;

static ALLOWED_ORIGINS: LazyLock<Vec<String>> = LazyLock::new(|| {
    parse_allowed_origins(&std::env::var("DZ_WS_ALLOWED_ORIGINS").unwrap_or_default())
});

fn parse_allowed_origins(raw: &str) -> Vec<String> {
    let mut allowed = Vec::new();
    for (index, entry) in raw.split(',').map(str::trim).enumerate() {
        if entry.is_empty() {
            continue;
        }
        match normalized_origin(entry) {
            Some(origin) => allowed.push(origin),
            None => tracing::warn!(
                entry = index + 1,
                "ignoring invalid DZ_WS_ALLOWED_ORIGINS entry"
            ),
        }
    }
    allowed
}

fn normalized_origin(value: &str) -> Option<String> {
    let url = reqwest::Url::parse(value).ok()?;
    let default_port = match url.scheme() {
        "http" => ":80",
        "https" => ":443",
        _ => return None,
    };
    let origin = url.origin().ascii_serialization();
    let value = value.strip_suffix(default_port).unwrap_or(value);
    value.eq_ignore_ascii_case(&origin).then_some(origin)
}

fn origin_allowed(request: &Request, allowed: &[String]) -> bool {
    let mut origins = request.headers().get_all("origin").iter();
    let Some(value) = origins.next() else {
        return true;
    };
    origins.next().is_none()
        && !allowed.is_empty()
        && value
            .to_str()
            .ok()
            .and_then(normalized_origin)
            .is_some_and(|origin| allowed.contains(&origin))
}

pub(super) async fn accept(stream: TcpStream) -> Result<WebSocketStream<TcpStream>> {
    accept_with_route(stream, MAX_FRAME, NoCallback).await
}

#[allow(
    clippy::result_large_err,
    reason = "tungstenite fixes the callback error type"
)]
pub(super) async fn accept_with_route(
    stream: TcpStream,
    max_frame: usize,
    route: impl Callback + Unpin,
) -> Result<WebSocketStream<TcpStream>> {
    let limits = WebSocketConfig::default()
        .max_message_size(Some(max_frame))
        .max_frame_size(Some(max_frame));
    let ws = tokio::time::timeout(
        HANDSHAKE_TIMEOUT,
        tokio_tungstenite::accept_hdr_async_with_config(
            stream,
            |request: &Request, response| {
                if !origin_allowed(request, &ALLOWED_ORIGINS) {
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

    #[test]
    fn allowed_origins_keep_only_valid_normalized_entries() {
        assert_eq!(
            parse_allowed_origins(" , HTTP://one.example:80 ,https://two.example:443, https://x/, x, null,, https://three.example:444 "),
            ["http://one.example", "https://two.example", "https://three.example:444"]
        );
    }

    #[test]
    fn origin_must_match_one_complete_allowed_origin() {
        let allowed = [normalized_origin("HTTPS://Dashboard.example:443").unwrap()];
        let mut request = Request::default();
        assert!(origin_allowed(&request, &[]));
        for value in ["https://dashboard.example", "https://DASHBOARD.example:443"] {
            request
                .headers_mut()
                .insert("origin", value.parse().unwrap());
            assert!(origin_allowed(&request, &allowed));
            assert!(!origin_allowed(&request, &[]));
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
        ] {
            request
                .headers_mut()
                .insert("origin", value.parse().unwrap());
            assert!(!origin_allowed(&request, &allowed), "{value}");
        }
        request
            .headers_mut()
            .insert("origin", allowed[0].parse().unwrap());
        request
            .headers_mut()
            .append("origin", allowed[0].parse().unwrap());
        assert!(!origin_allowed(&request, &allowed));
    }
}
