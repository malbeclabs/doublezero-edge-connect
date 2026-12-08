//! The market-data routes, and the hooks the server calls on every response.
//!
//! The server ([`crate::market_data::server`]) owns framing, the connection cap and the method
//! check; everything else is answered here. [`route`] answers `GET /readyz` itself, then dispatches
//! from [`ROUTES`] alone, so the table is the one list of public paths there is. `/readyz` stays
//! out of it: it is for the proxy's health check, not a public path.
//!
//! Every response the server writes passes through [`finish`] once, its own `400`, `405`, `408`
//! and `429` included, so headers common to every answer are set in one place.
//!
//! **Readiness is asked per request.** A data route reads
//! [`MarketDataSnapshot::is_ready`](crate::market_data::snapshot::MarketDataSnapshot::is_ready)
//! at the request's time, so a builder that stops turns every data route to `503` on its own.

use crate::market_data::{
    native::Links,
    native_routes,
    server::{own_error, FtResponse, Request, RequestCtx},
};

/// A route handler. Pure: reads the request and the loaded snapshot, never an ingest store.
pub type Handler = fn(&Request, &RequestCtx) -> FtResponse;

/// The proxy's health check. Answered by [`route`] before [`ROUTES`] and never listed in it.
pub const READYZ: &str = "/readyz";

pub const QUOTE: &str = "/v1/quote";
pub const MARKETS: &str = "/v1/markets";

/// `(method, path, handler)`, matched on the exact path as sent. A `GET` route answers `HEAD`
/// too; the server drops the body.
pub const ROUTES: &[(&str, &str, Handler)] = &[
    ("GET", "/", index),
    ("GET", QUOTE, native_routes::quote_route),
    ("GET", MARKETS, native_routes::markets_route),
];

/// Links and terms the routes put in their answers, built once at server start so a handler never
/// takes one from the request.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RouteConfig {
    /// The base, docs and attribution URLs, each checked by
    /// [`check_url`](crate::market_data::native::check_url) at startup.
    pub links: Links,
    pub terms_url: String,
}

const TEXT_PLAIN: &str = "text/plain; charset=utf-8";

/// Answer a `GET` or `HEAD` request: `/readyz`, else from [`ROUTES`]; anything else is `404`.
pub fn route(req: &Request, ctx: &RequestCtx) -> FtResponse {
    let method = if req.method == "HEAD" {
        "GET"
    } else {
        req.method.as_str()
    };
    if method == "GET" && req.path == READYZ {
        return readyz(ctx);
    }
    ROUTES
        .iter()
        .find(|(m, p, _)| *m == method && *p == req.path)
        .map(|(_, _, handler)| handler(req, ctx))
        .unwrap_or_else(|| own_error(404))
}

/// Set what every response carries. Called once per response, after the route or the server
/// built it. A header value holding CR, LF or NUL is refused after this runs: the response is
/// replaced by `server_problem(500)`, which is passed through here in turn. Leaves a `Cache-Control` the server set alone. For a head the server refused or timed
/// out on, `req` is `Request::default()`: there is no request to read.
pub fn finish(resp: &mut FtResponse, req: &Request, cfg: &RouteConfig) {
    let _ = (req, cfg);
    // Lets the server's tests count the calls per response.
    #[cfg(test)]
    resp.headers.push(("X-Test-Finished", "1".to_string()));
    #[cfg(not(test))]
    let _ = resp;
}

/// The answer to a connection over the cap. The server adds `Connection: close` and closes.
pub fn shed_response() -> FtResponse {
    FtResponse {
        status: 429,
        content_type: TEXT_PLAIN,
        headers: vec![("Retry-After", "1".to_string())],
        body: b"too many connections\n".to_vec(),
    }
}

/// The body of an error the server raises itself: `400` (framing), `404` (no route), `405`, `408`
/// and `500` (a header value that cannot go on the wire). The server adds `Cache-Control: no-store`.
pub fn server_problem(status: u16) -> FtResponse {
    let body: &[u8] = match status {
        400 => b"bad request\n",
        404 => b"not found\n",
        405 => b"method not allowed\n",
        408 => b"request timeout\n",
        500 => b"internal server error\n",
        _ => b"error\n",
    };
    FtResponse {
        status,
        content_type: TEXT_PLAIN,
        headers: Vec::new(),
        body: body.to_vec(),
    }
}

fn text(status: u16, body: &str) -> FtResponse {
    FtResponse {
        status,
        content_type: TEXT_PLAIN,
        headers: vec![("Cache-Control", "no-store".to_string())],
        body: body.as_bytes().to_vec(),
    }
}

/// `200 ready`, or `503` with the first failing readiness input as a fixed sentence. Never cached.
fn readyz(ctx: &RequestCtx) -> FtResponse {
    match ctx.snapshot.not_ready_reason(ctx.now_ns) {
        None => text(200, "ready\n"),
        Some(why) => text(503, &format!("{why}\n")),
    }
}

/// `GET /`: the index the builder rendered when the allowlist loaded. Not gated on readiness: it
/// describes the API, not the market.
fn index(_: &Request, ctx: &RequestCtx) -> FtResponse {
    FtResponse {
        status: 200,
        content_type: TEXT_PLAIN,
        headers: Vec::new(),
        body: ctx.snapshot.index.to_vec(),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::{
        market_data::{snapshot::MarketDataSnapshot, testing::fixture},
        model::now_ns,
    };

    fn ctx(snapshot: MarketDataSnapshot) -> RequestCtx {
        RequestCtx {
            snapshot: Arc::new(snapshot),
            now_ns: now_ns(),
            config: Arc::new(RouteConfig::default()),
        }
    }

    fn get(target: &str) -> Request {
        let (path, query) = target.split_once('?').unwrap_or((target, ""));
        let params: Vec<(String, String)> = query
            .split('&')
            .filter(|p| !p.is_empty())
            .map(|p| {
                let (k, v) = p.split_once('=').unwrap_or((p, ""));
                (k.to_string(), v.to_string())
            })
            .collect();
        Request {
            method: "GET".into(),
            path: path.into(),
            key_encoded: vec![false; params.len()],
            params,
            raw_query: query.into(),
            headers: vec![("Host".into(), "x".into())],
            http10: false,
        }
    }

    fn header<'a>(r: &'a FtResponse, name: &str) -> Option<&'a str> {
        r.headers
            .iter()
            .find(|(n, _)| n.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }

    fn unready_fixture() -> MarketDataSnapshot {
        let mut s = fixture();
        s.host.dz_connected = false;
        s
    }

    #[test]
    fn readyz_200_when_ready() {
        let r = route(&get(READYZ), &ctx(fixture()));
        assert_eq!(r.status, 200);
        assert_eq!(r.body, b"ready\n");
        assert_eq!(header(&r, "cache-control"), Some("no-store"));
    }

    #[test]
    fn readyz_503_when_not() {
        let r = route(&get(READYZ), &ctx(unready_fixture()));
        assert_eq!(r.status, 503);
        assert_eq!(r.body, b"the DoubleZero connection is down\n");
        assert_eq!(header(&r, "cache-control"), Some("no-store"));
    }

    #[test]
    fn readyz_503_when_the_snapshot_is_stale() {
        let mut s = fixture();
        s.built_at_ns -= 3 * s.host.interval_ns;
        let r = route(&get(READYZ), &ctx(s));
        assert_eq!(r.status, 503);
        assert_eq!(r.body, b"the market-data snapshot is stale\n");
        assert_eq!(header(&r, "cache-control"), Some("no-store"));
    }

    #[test]
    fn route_dispatches_only_from_routes() {
        for (method, path, _) in ROUTES {
            let req = Request {
                method: (*method).into(),
                ..get(path)
            };
            assert_ne!(route(&req, &ctx(fixture())).status, 404, "{method} {path}");
        }
        // A path differing only in a trailing slash or case is not a route.
        for path in [
            "/v1/quote/",
            "/V1/quote",
            "/v1/%71uote",
            "/_market_data/lookup",
            "/index",
        ] {
            assert_eq!(route(&get(path), &ctx(fixture())).status, 404, "{path}");
        }
    }

    #[test]
    fn readyz_is_not_in_routes() {
        assert!(ROUTES.iter().all(|(_, p, _)| *p != READYZ));
    }

    #[test]
    fn root_returns_the_snapshot_index() {
        let s = fixture();
        let index = s.index.to_vec();
        let r = route(&get("/"), &ctx(s));
        assert_eq!(r.status, 200);
        assert_eq!(r.body, index);
        // Served while not ready too: it describes the API, not the market.
        assert_eq!(route(&get("/"), &ctx(unready_fixture())).status, 200);
    }

    #[test]
    fn unknown_path_404() {
        let r = route(&get("/nope"), &ctx(fixture()));
        assert_eq!(r.status, 404);
        assert_eq!(header(&r, "cache-control"), Some("no-store"));
    }

    #[test]
    fn head_is_answered_like_get() {
        let req = Request {
            method: "HEAD".into(),
            ..get(READYZ)
        };
        assert_eq!(route(&req, &ctx(fixture())).status, 200);
    }
}
