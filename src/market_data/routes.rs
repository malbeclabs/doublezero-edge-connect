//! The market-data routes, and the hooks the server calls on every response.
//!
//! The server ([`crate::market_data::server`]) owns framing, the connection cap and the method
//! check; everything else is answered here. [`route`] answers `GET /readyz` itself, then dispatches
//! from [`ROUTES`], so the table is the one list of native paths there is, then sends a
//! `/{venue}/api/v3/` path to the reference surface ([`reference_routes`]). `/readyz` stays out of
//! the table: it is for the proxy's health check, not a public path.
//!
//! Every response the server writes passes through [`finish`] once, its own `400`, `405`, `408`
//! and `429` included, so the headers common to every answer are set in one place and only there.
//! The server's own errors are chosen by path: a reference path gets a reference body, any other
//! path, and a head with no path, a problem.
//!
//! **Readiness is asked per request.** A data route reads
//! [`MarketDataSnapshot::is_ready`](crate::market_data::snapshot::MarketDataSnapshot::is_ready)
//! at the request's time, so a builder that stops turns every data route to `503` on its own.

use crate::market_data::{
    native::Links,
    native_routes::{self, Outcome},
    params::{self, MARKETS_KEYS, QUOTE_KEYS},
    reference::RefError,
    reference_routes,
    response::{cache_control, common_headers, CachePolicy, Problem, ProblemKind},
    selfdesc::Files,
    server::{own_error, FtResponse, Request, RequestCtx},
};

/// A route handler. Pure: reads the request and the loaded snapshot, never an ingest store.
pub type Handler = fn(&Request, &RequestCtx) -> FtResponse;

/// The proxy's health check. Answered by [`route`] before [`ROUTES`] and never listed in it.
pub const READYZ: &str = "/readyz";

pub const QUOTE: &str = "/v1/quote";
pub const MARKETS: &str = "/v1/markets";

/// `(method, path, parameters, handler)`, matched on the exact path as sent. `parameters` are the
/// query keys the route takes besides `client`, which `/openapi.json` must list. A `GET` route
/// answers `HEAD` too; the server drops the body.
pub const ROUTES: &[(&str, &str, &[&str], Handler)] = &[
    ("GET", "/", &[], index),
    ("GET", "/openapi.json", &[], openapi),
    ("GET", "/llms.txt", &[], llms),
    ("GET", "/robots.txt", &[], robots),
    ("GET", QUOTE, QUOTE_KEYS, native_routes::quote_route),
    ("GET", MARKETS, MARKETS_KEYS, native_routes::markets_route),
];

/// Links and terms the routes put in their answers, built once at server start so a handler never
/// takes one from the request.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RouteConfig {
    /// The base, docs and attribution URLs, each checked by
    /// [`check_url`](crate::market_data::native::check_url) at startup.
    pub links: Links,
    /// The terms `Link` value every response carries, from [`terms_link`]. Empty sends none; `main`
    /// refuses to start the server without a terms URL.
    pub terms_link: String,
    /// `/openapi.json`, `/llms.txt` and `/robots.txt` as served.
    pub files: Files,
}

/// The `Link` header value naming the terms of service (RFC 6903). `url` has passed
/// [`check_url`](crate::market_data::native::check_url), which refuses `<`, `>` and whitespace.
pub fn terms_link(url: &str) -> String {
    format!("<{url}>; rel=\"terms-of-service\"")
}

const TEXT_PLAIN: &str = "text/plain; charset=utf-8";
const PROBLEM_JSON: &str = "application/problem+json";

/// Answer a `GET` or `HEAD` request: `/readyz`, else from [`ROUTES`], else a reference path;
/// anything else is `404`.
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
        .find(|(m, p, ..)| *m == method && *p == req.path)
        .map(|(.., handler)| handler(req, ctx))
        .or_else(|| reference_routes::route(req, ctx))
        .unwrap_or_else(|| own_error(ProblemKind::UnknownRoute, req, &ctx.config))
}

/// Set what every response carries: `no-store` when the response names no `Cache-Control` (one it
/// names is kept), the common headers for its path and status, and the terms `Link`. Called once
/// per response, after the route or the server built it, so no header is sent twice. A header
/// value holding CR, LF or NUL is refused after this runs: the response is replaced by
/// `server_problem(InternalError)`, which is passed through here in turn. For a head the server
/// refused or timed out on, `req` is `Request::default()`: there is no request to read.
pub fn finish(resp: &mut FtResponse, req: &Request, cfg: &RouteConfig) {
    if !resp
        .headers
        .iter()
        .any(|(n, _)| n.eq_ignore_ascii_case("cache-control"))
    {
        resp.headers
            .push(("Cache-Control", cache_control(CachePolicy::NoStore).into()));
    }
    for &(name, value) in common_headers(&req.path, resp.status) {
        resp.headers.push((name, value.into()));
    }
    if !cfg.terms_link.is_empty() {
        resp.headers.push(("Link", cfg.terms_link.clone()));
    }
}

/// The answer to a connection over the cap. The server adds `Connection: close` and closes. `req`
/// is the head it read, or `Request::default()` when that head was refused.
pub fn shed_response(req: &Request, cfg: &RouteConfig) -> FtResponse {
    if reference_routes::split(&req.path).is_some() {
        return RefError::server(ProblemKind::Overloaded).response();
    }
    let mut resp = problem_response(
        ProblemKind::Overloaded,
        "This server is at its connection limit; retry after the given seconds.",
        vec![("retry_after_s", 1.into())],
        cfg,
    );
    resp.headers.push(("Retry-After", "1".into()));
    resp
}

/// An error the server raises itself: `400` (framing, or a body), `404` (no route), `405`, `408`
/// and `500` (a header value that cannot go on the wire). [`own_error`] adds `no-store`. `req` is
/// `Request::default()` for a head the server refused.
pub fn server_problem(kind: ProblemKind, req: &Request, cfg: &RouteConfig) -> FtResponse {
    if reference_routes::split(&req.path).is_some() {
        return RefError::server(kind).response();
    }
    let detail = match kind {
        ProblemKind::BodyNotAllowed => "Requests to this server carry no body.",
        ProblemKind::MalformedRequest => "The request head is not one this server accepts.",
        ProblemKind::UnknownRoute => "No route has this path.",
        ProblemKind::MethodNotAllowed => "Only GET and HEAD are served.",
        ProblemKind::RequestTimeout => "The request head did not arrive in time.",
        _ => "The server could not answer this request.",
    };
    problem_response(kind, detail, Vec::new(), cfg)
}

fn problem_response(
    kind: ProblemKind,
    detail: &str,
    extensions: Vec<(&'static str, serde_json::Value)>,
    cfg: &RouteConfig,
) -> FtResponse {
    let problem = Problem {
        kind,
        detail: detail.into(),
        extensions,
    };
    let mut body = problem.to_json(cfg.links.docs.as_deref());
    body.push(b'\n');
    FtResponse {
        status: kind.status(),
        content_type: PROBLEM_JSON,
        headers: Vec::new(),
        body,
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
/// describes the API, not the market. It depends on nothing but the snapshot, so it is cached like
/// any other answer fixed by the cache key and the snapshot.
fn index(req: &Request, ctx: &RequestCtx) -> FtResponse {
    let body = &ctx.snapshot.index;
    // Only the placeholder before the builder's first snapshot is empty.
    if body.is_empty() {
        return native_routes::render(Outcome::NotReady, &ctx.config.links);
    }
    meta(req, ctx, "application/json", body, CachePolicy::Negative)
}

fn openapi(req: &Request, ctx: &RequestCtx) -> FtResponse {
    let body = &ctx.config.files.openapi;
    meta(req, ctx, "application/json", body, CachePolicy::Static)
}

fn llms(req: &Request, ctx: &RequestCtx) -> FtResponse {
    meta(
        req,
        ctx,
        TEXT_PLAIN,
        &ctx.config.files.llms,
        CachePolicy::Static,
    )
}

fn robots(req: &Request, ctx: &RequestCtx) -> FtResponse {
    meta(
        req,
        ctx,
        TEXT_PLAIN,
        &ctx.config.files.robots,
        CachePolicy::Static,
    )
}

/// A route that takes no parameter but `client`, under the same rules as the data routes. Its
/// answer is cached only with no query: it reads none, so each query would be one more cached copy
/// a caller could mint.
fn meta(
    req: &Request,
    ctx: &RequestCtx,
    content_type: &'static str,
    body: &[u8],
    policy: CachePolicy,
) -> FtResponse {
    if let Err(e) = params::parse_none(req) {
        return native_routes::render(Outcome::Refused(e), &ctx.config.links);
    }
    let policy = if req.raw_query.is_empty() {
        policy
    } else {
        CachePolicy::NoStore
    };
    FtResponse {
        status: 200,
        content_type,
        headers: vec![("Cache-Control", cache_control(policy).into())],
        body: body.to_vec(),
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
        for (method, path, ..) in ROUTES {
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
        assert!(ROUTES.iter().all(|(_, p, ..)| *p != READYZ));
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
        // Before the first build there is no index to serve.
        let mut s = fixture();
        s.index = Arc::from(&[][..]);
        let r = route(&get("/"), &ctx(s));
        assert_eq!(r.status, 503);
        assert_eq!(header(&r, "cache-control"), Some("no-store"));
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

    #[test]
    fn meta_routes_are_cached_only_with_no_query() {
        for (path, policy) in [
            ("/", CachePolicy::Negative),
            ("/openapi.json", CachePolicy::Static),
            ("/llms.txt", CachePolicy::Static),
            ("/robots.txt", CachePolicy::Static),
        ] {
            let r = route(&get(path), &ctx(fixture()));
            assert_eq!(r.status, 200, "{path}");
            assert_eq!(header(&r, "cache-control"), Some(cache_control(policy)));
            let r = route(&get(&format!("{path}?client=a")), &ctx(fixture()));
            assert_eq!(r.status, 200, "{path}");
            assert_eq!(header(&r, "cache-control"), Some("no-store"), "{path}");
        }
    }

    #[test]
    fn meta_routes_refuse_any_parameter_but_client() {
        for path in ["/", "/openapi.json", "/llms.txt", "/robots.txt"] {
            for query in ["x=1", "venue=hyperliquid", "&", "client=a&client=b&x"] {
                let r = route(&get(&format!("{path}?{query}")), &ctx(fixture()));
                assert_eq!(r.status, 400, "{path}?{query}");
                assert_eq!(header(&r, "cache-control"), Some("no-store"));
                let b: serde_json::Value = serde_json::from_slice(&r.body).unwrap();
                assert!(b["code"] == "unknown-parameter" || b["code"] == "invalid-parameter");
            }
            let r = route(&get(&format!("{path}?x=1")), &ctx(fixture()));
            let b: serde_json::Value = serde_json::from_slice(&r.body).unwrap();
            assert_eq!(b["allowed"], serde_json::json!([]), "{path}");
        }
    }

    #[test]
    fn missing_cache_control_becomes_no_store() {
        let mut r = FtResponse {
            status: 200,
            content_type: TEXT_PLAIN,
            headers: Vec::new(),
            body: Vec::new(),
        };
        finish(&mut r, &get("/x"), &RouteConfig::default());
        assert_eq!(header(&r, "cache-control"), Some("no-store"));
    }

    #[test]
    fn server_no_store_is_kept() {
        for set in ["no-store", "public, max-age=0, s-maxage=60"] {
            let mut r = text(200, "x");
            r.headers.retain(|(n, _)| *n != "Cache-Control");
            r.headers.push(("Cache-Control", set.into()));
            finish(&mut r, &get("/"), &RouteConfig::default());
            let all: Vec<_> = r
                .headers
                .iter()
                .filter(|(n, _)| *n == "Cache-Control")
                .collect();
            assert_eq!(all, [&("Cache-Control", set.to_string())]);
        }
    }

    #[test]
    fn the_terms_link_is_added_once_and_only_when_set() {
        let cfg = RouteConfig {
            terms_link: terms_link("https://md.example/terms"),
            ..RouteConfig::default()
        };
        let mut r = text(404, "x");
        finish(&mut r, &get("/x"), &cfg);
        let links: Vec<_> = r.headers.iter().filter(|(n, _)| *n == "Link").collect();
        assert_eq!(
            links,
            [&(
                "Link",
                "<https://md.example/terms>; rel=\"terms-of-service\"".to_string()
            )]
        );
        let mut r = text(404, "x");
        finish(&mut r, &get("/x"), &RouteConfig::default());
        assert_eq!(header(&r, "link"), None);
    }

    /// Every response through a real listener: the response-semantics rows, the server's own
    /// answers and the headers they all carry.
    mod http {
        use std::{
            io::{Read, Write},
            net::{SocketAddr, TcpStream},
            sync::Arc,
            time::Duration,
        };

        use serde_json::Value;

        use crate::market_data::{
            response::{cache_control, CachePolicy},
            server::ServerConfig,
            snapshot::{ChannelState, InstrumentEntry, MarketDataSnapshot},
            testing::{self, fixture_parts},
        };

        const S: u64 = 1_000_000_000;
        /// A catalog symbol that the builder's filter would refuse, built past it.
        const EVIL: &str = "EV\r\nX-Evil: 1:\u{e9}";
        const DOWN: &str = "DOWN";
        const RETIRING: &str = "LATER";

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
            fn json(&self) -> Value {
                serde_json::from_slice(&self.body).expect("a JSON body")
            }
            fn cache(&self) -> &str {
                self.header("cache-control").expect("a Cache-Control")
            }
        }

        /// The fixture, plus a feed-down instrument, a retiring one and [`EVIL`], current for an
        /// hour so a slow test run never finds it stale.
        fn snapshot() -> MarketDataSnapshot {
            let mut p = fixture_parts();
            p.host.interval_ns = 3_600 * S;
            let down = p.channels.len() as u16;
            p.channels.push(ChannelState {
                receiver_up: false,
                channel: 6,
                ..p.channels[0].clone()
            });
            let template = p.entries[0].clone();
            let at = |symbol: &str, ch: u8, id: u32, channels: Vec<u16>| InstrumentEntry {
                key: testing::key(ch, id),
                symbol: Arc::from(symbol),
                channels,
                ..template.clone()
            };
            p.entries.push(at(DOWN, 6, 40, vec![down]));
            p.entries.push(InstrumentEntry {
                retiring: Some(Arc::from("2027-01-31")),
                ..at(RETIRING, 0, 41, vec![0])
            });
            p.entries.push(at(EVIL, 0, 42, vec![0]));
            MarketDataSnapshot::from_parts(p)
        }

        fn server() -> SocketAddr {
            testing::spawn(snapshot())
        }

        fn send(addr: SocketAddr, raw: &str) -> Resp {
            let mut s = TcpStream::connect(addr).unwrap();
            s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
            s.write_all(raw.as_bytes()).unwrap();
            let mut out = Vec::new();
            let _ = s.read_to_end(&mut out);
            let end = out
                .windows(4)
                .position(|w| w == b"\r\n\r\n")
                .expect("a head")
                + 4;
            let head = std::str::from_utf8(&out[..end]).unwrap();
            let mut lines = head.trim_end().split("\r\n");
            let status = lines
                .next()
                .unwrap()
                .split(' ')
                .nth(1)
                .unwrap()
                .parse()
                .unwrap();
            let headers = lines
                .map(|l| {
                    let (n, v) = l.split_once(": ").unwrap();
                    (n.to_string(), v.to_string())
                })
                .collect();
            Resp {
                status,
                headers,
                body: out[end..].to_vec(),
            }
        }

        fn request(addr: SocketAddr, method: &str, target: &str) -> Resp {
            send(
                addr,
                &format!(
                    "{method} {target} HTTP/1.1\r\nHost: md.example\r\nConnection: close\r\n\r\n"
                ),
            )
        }

        fn get(addr: SocketAddr, target: &str) -> Resp {
            request(addr, "GET", target)
        }

        fn quote(addr: SocketAddr, symbol: &str) -> Resp {
            get(
                addr,
                &format!("/v1/quote?venue={}&symbol={symbol}", testing::VENUE),
            )
        }

        fn problem(r: &Resp, status: u16, code: &str) -> Value {
            assert_eq!(r.status, status, "{}", String::from_utf8_lossy(&r.body));
            assert_eq!(r.header("content-type"), Some("application/problem+json"));
            let b = r.json();
            assert_eq!(b["code"], code);
            assert_eq!(b["status"], status);
            b
        }

        const FRESH: &str =
            "public, max-age=0, s-maxage=1, stale-while-revalidate=5, stale-if-error=5";
        const STALE: &str =
            "public, max-age=0, s-maxage=1, stale-while-revalidate=0, stale-if-error=0";
        const NEGATIVE: &str = "public, max-age=0, s-maxage=60";

        #[test]
        fn the_policies_are_the_documented_values() {
            assert_eq!(cache_control(CachePolicy::Fresh), FRESH);
            assert_eq!(cache_control(CachePolicy::Stale), STALE);
            assert_eq!(cache_control(CachePolicy::Negative), NEGATIVE);
        }

        #[test]
        fn host_not_ready_is_503_even_for_an_unknown_name() {
            let mut s = snapshot();
            s.host.dz_connected = false;
            let addr = testing::spawn(s);
            for target in [
                "/v1/quote?venue=hyperliquid&symbol=BTC",
                "/v1/quote?venue=hyperliquid&symbol=NOPE",
                "/v1/markets?venue=hyperliquid",
            ] {
                let r = get(addr, target);
                problem(&r, 503, "not-ready");
                assert_eq!(r.header("retry-after"), Some("5"));
                assert_eq!(r.cache(), "no-store");
            }
        }

        #[test]
        fn unknown_with_complete_lists_is_404_negative() {
            let r = quote(server(), "NOPE");
            problem(&r, 404, "unknown-instrument");
            assert_eq!(r.cache(), NEGATIVE);
        }

        #[test]
        fn unknown_while_a_list_fills_is_503_no_store() {
            let r = get(
                server(),
                &format!("/v1/quote?venue={}&symbol=X", testing::FILLING_VENUE),
            );
            problem(&r, 503, "not-warm");
            assert_eq!(r.header("retry-after"), Some("5"));
            assert_eq!(r.cache(), "no-store");
        }

        #[test]
        fn cold_channel_is_503_with_its_retry_after_and_another_channel_is_200() {
            let addr = server();
            let r = quote(addr, testing::NOT_WARM);
            let b = problem(&r, 503, "not-warm");
            assert_eq!(r.header("retry-after"), Some("7"));
            assert_eq!(b["retry_after_s"], 7);
            assert_eq!(r.cache(), "no-store");
            assert_eq!(quote(addr, testing::FRESH).status, 200);
        }

        #[test]
        fn quiet_market_is_200_with_a_null_side_and_live_policy() {
            let r = quote(server(), testing::QUIET);
            assert_eq!(r.status, 200);
            let b = r.json();
            assert_eq!(b["quote"]["bid"], Value::Null);
            assert_eq!(b["quote"]["empty_reason"], "no_quote_yet");
            assert_eq!(r.cache(), FRESH);
        }

        #[test]
        fn live_quote_is_fresh() {
            let r = quote(server(), testing::FRESH);
            assert_eq!(r.status, 200);
            assert_eq!(r.header("content-type"), Some("application/json"));
            assert_eq!(r.json()["freshness"]["status"], "live");
            assert_eq!(r.cache(), FRESH);
        }

        #[test]
        fn stale_feed_down_and_halted_are_stale_policy() {
            let addr = server();
            for (symbol, status) in [
                (testing::STALE, "stale"),
                (DOWN, "feed_down"),
                (testing::HALTED, "halted"),
            ] {
                let r = quote(addr, symbol);
                assert_eq!(r.status, 200, "{symbol}");
                assert_eq!(r.json()["freshness"]["status"], status);
                assert_eq!(r.cache(), STALE, "{symbol}");
            }
        }

        #[test]
        fn retiring_is_a_normal_200() {
            let r = quote(server(), RETIRING);
            assert_eq!(r.status, 200);
            assert_eq!(r.cache(), FRESH);
        }

        #[test]
        fn retired_is_410_with_reason_and_date() {
            let r = quote(server(), testing::RETIRED);
            let b = problem(&r, 410, "retired");
            assert_eq!(b["reason"], "rights withdrawn");
            assert_eq!(b["date"], "2026-11-30");
            assert_eq!(r.cache(), NEGATIVE);
        }

        #[test]
        fn markets_incomplete_is_stale_policy_and_complete_is_sixty_seconds() {
            let addr = server();
            let r = get(addr, &format!("/v1/markets?venue={}", testing::VENUE));
            assert_eq!((r.status, r.cache()), (200, NEGATIVE));
            let r = get(
                addr,
                &format!("/v1/markets?venue={}", testing::FILLING_VENUE),
            );
            assert_eq!((r.status, r.cache()), (200, STALE));
        }

        #[test]
        fn ambiguous_and_lookup_404s_are_sixty_seconds_and_unknown_route_is_no_store() {
            let addr = server();
            let r = quote(addr, testing::AMBIGUOUS);
            problem(&r, 409, "ambiguous-instrument");
            assert_eq!(r.cache(), NEGATIVE);
            let r = get(addr, "/v1/quote?venue=nonesuch&symbol=BTC");
            problem(&r, 404, "unknown-venue");
            assert_eq!(r.cache(), NEGATIVE);
            let r = get(addr, "/v1/nope");
            problem(&r, 404, "unknown-route");
            assert_eq!(r.cache(), "no-store");
        }

        #[test]
        fn every_400_is_no_store() {
            let addr = server();
            for target in [
                "/v1/quote?%76enue=hyperliquid&symbol=BTC",
                "/v1/quote?venue=hyperliquid&symbol=BTC&x=1",
                "/v1/quote?venue=hyperliquid&venue=hyperliquid&symbol=BTC",
                "/v1/quote?venue=hyperliquid&symbol=",
                "/v1/quote?venue=hyperliquid",
                "/v1/quote?venue=Hyperliquid&symbol=BTC",
                "/v1/markets?venue=hyperliquid&cursor=1:hl-perps:0:999",
                "/v1/quote?venue=hyperliquid&&symbol=BTC",
            ] {
                let r = get(addr, target);
                assert_eq!(r.status, 400, "{target}");
                assert_eq!(r.cache(), "no-store", "{target}");
            }
            let r = get(addr, "/v1/quote?%76enue=hyperliquid&symbol=BTC");
            assert_eq!(
                problem(&r, 400, "unknown-parameter")["parameter"],
                "%76enue"
            );
        }

        /// The cases above, the server's own `400`, `404`, `405` and `408`, and a `HEAD`.
        fn every_case(addr: SocketAddr) -> Vec<(String, Resp)> {
            let mut out = Vec::new();
            for target in [
                "/".to_string(),
                "/robots.txt".into(),
                "/openapi.json".into(),
                "/llms.txt".into(),
                "/?x=1".into(),
                "/v1/markets?venue=hyperliquid".into(),
                "/v1/markets?venue=kalshi".into(),
                "/v1/markets?venue=phoenix".into(),
                "/v1/quote?venue=hyperliquid&id=1:hl-perps:0:42".into(),
                "/v1/quote?venue=hyperliquid&symbol=NOPE".into(),
                "/v1/quote?venue=nonesuch&symbol=BTC".into(),
                "/v1/quote?venue=kalshi&symbol=BTC".into(),
                "/v1/quote?venue=hyperliquid&symbol=EV%0D%0AX-Evil%3A%201%3A%C3%A9".into(),
                "/v1/quote?venue=hyperliquid&x=1".into(),
                "/readyz".into(),
                format!("/v1/quote?venue=hyperliquid&symbol={}", testing::FRESH),
                format!("/v1/quote?venue=hyperliquid&symbol={}", testing::STALE),
                format!("/v1/quote?venue=hyperliquid&symbol={}", testing::NOT_WARM),
                format!("/v1/quote?venue=hyperliquid&symbol={}", testing::AMBIGUOUS),
                format!("/v1/quote?venue=hyperliquid&symbol={}", testing::RETIRED),
            ] {
                let r = get(addr, &target);
                out.push((target, r));
            }
            out.push(("POST /".into(), request(addr, "POST", "/")));
            out.push((
                "body".into(),
                send(
                    addr,
                    "GET / HTTP/1.1\r\nHost: x\r\nContent-Length: 1\r\n\r\nx",
                ),
            ));
            out.push(("bare LF".into(), send(addr, "GET / HTTP/1.1\nHost: x\n\n")));
            out
        }

        fn common(name: &str, r: &Resp) {
            for (h, v) in [
                ("x-content-type-options", "nosniff"),
                ("vary", "Accept-Encoding"),
                ("access-control-allow-origin", "*"),
                (
                    "link",
                    "<https://md.example/terms>; rel=\"terms-of-service\"",
                ),
            ] {
                assert_eq!(r.count(h), 1, "{h} on {name}");
                assert_eq!(r.header(h), Some(v), "{h} on {name}");
            }
            assert_eq!(r.count("cache-control"), 1, "{name}");
        }

        #[test]
        fn every_row_carries_the_common_headers_and_the_terms_once() {
            let addr = server();
            for (name, r) in every_case(addr) {
                common(&name, &r);
            }
        }

        #[test]
        fn timeout_and_shed_carry_them_too() {
            let addr = spawn_with(ServerConfig {
                max_conns: 1,
                head_timeout: Duration::from_millis(300),
                ..ServerConfig::new("127.0.0.1:0".parse().unwrap())
            });
            let r = send(addr, "GET / HT");
            problem(&r, 408, "request-timeout");
            common("408", &r);

            let mut held = TcpStream::connect(addr).unwrap();
            held.write_all(b"GET / HT").unwrap();
            std::thread::sleep(Duration::from_millis(100));
            let r = get(addr, "/");
            let b = problem(&r, 429, "overloaded");
            assert_eq!(b["retry_after_s"], 1);
            assert_eq!(r.header("retry-after"), Some("1"));
            assert_eq!(r.header("connection"), Some("close"));
            assert_eq!(r.cache(), "no-store");
            common("429", &r);
        }

        fn spawn_with(cfg: ServerConfig) -> SocketAddr {
            let cfg = ServerConfig {
                routes: Arc::new(testing::route_config()),
                ..cfg
            };
            crate::market_data::server::spawn_server(
                cfg,
                crate::market_data::build::SnapshotReader::fixed(snapshot()),
            )
            .unwrap()
            .0
        }

        fn indexable(name: &str, r: &Resp) -> bool {
            r.status == 200 && ["/", "/openapi.json", "/llms.txt"].contains(&name)
        }

        #[test]
        fn noindex_on_every_response_but_the_indexable_200s() {
            for (name, r) in every_case(server()) {
                let indexable = indexable(&name, &r);
                assert_eq!(r.header("x-robots-tag").is_none(), indexable, "{name}");
                if !indexable {
                    assert_eq!(r.header("x-robots-tag"), Some("noindex"), "{name}");
                }
            }
        }

        #[test]
        fn header_names_are_exactly_the_expected_set() {
            for (name, r) in every_case(server()) {
                let mut want = vec![
                    "access-control-allow-origin",
                    "access-control-expose-headers",
                    "cache-control",
                    "connection",
                    "content-length",
                    "content-type",
                    "date",
                    "link",
                    "vary",
                    "x-content-type-options",
                ];
                if !indexable(&name, &r) {
                    want.push("x-robots-tag");
                }
                if r.status == 405 {
                    want.push("allow");
                }
                if r.status == 503 || r.status == 429 {
                    want.push("retry-after");
                }
                want.sort_unstable();
                let mut got: Vec<String> = r
                    .headers
                    .iter()
                    .map(|(n, _)| n.to_ascii_lowercase())
                    .collect();
                got.sort_unstable();
                assert_eq!(got, want, "{name} ({})", r.status);
            }
        }

        #[test]
        fn meta_routes_answer_with_their_content_types_and_files() {
            let addr = server();
            let files = &testing::route_config().files;
            for (path, ty, body) in [
                ("/", "application/json", &snapshot().index),
                ("/openapi.json", "application/json", &files.openapi),
                ("/llms.txt", "text/plain; charset=utf-8", &files.llms),
                ("/robots.txt", "text/plain; charset=utf-8", &files.robots),
            ] {
                let r = get(addr, path);
                assert_eq!(r.status, 200, "{path}");
                assert_eq!(r.header("content-type"), Some(ty), "{path}");
                assert!(!body.is_empty(), "{path}");
                assert_eq!(&r.body[..], &body[..], "{path}");
                let r = request(addr, "POST", path);
                problem(&r, 405, "method-not-allowed");
                assert_eq!(r.header("allow"), Some("GET, HEAD"));
            }
        }

        #[test]
        fn method_not_allowed_carries_allow() {
            let r = request(server(), "DELETE", "/v1/quote");
            problem(&r, 405, "method-not-allowed");
            assert_eq!(r.header("allow"), Some("GET, HEAD"));
            assert_eq!(r.count("allow"), 1);
        }

        #[test]
        fn no_feed_or_request_text_in_any_header() {
            let addr = server();
            // The catalog symbol reaches the body, which is where it belongs.
            let r = get(addr, "/v1/quote?venue=hyperliquid&id=1:hl-perps:0:42");
            assert_eq!(r.json()["instrument"]["symbol"], EVIL);
            for (name, r) in every_case(addr) {
                for (h, v) in &r.headers {
                    for needle in ["Evil", "EV", "\u{e9}", "NOPE", "nonesuch", "BTC"] {
                        assert!(!v.contains(needle), "{h}: {v} on {name}");
                    }
                    assert!(v.is_ascii(), "{h}: {v} on {name}");
                }
                assert_eq!(r.count("x-evil"), 0, "{name}");
            }
        }

        #[test]
        fn allow_origin_is_static() {
            let addr = server();
            for origin in ["", "Origin: https://evil.example\r\n"] {
                let r = send(
                    addr,
                    &format!(
                        "GET /v1/quote?venue=hyperliquid&symbol=BTC HTTP/1.1\r\nHost: x\r\n{origin}Connection: close\r\n\r\n"
                    ),
                );
                assert_eq!(r.header("access-control-allow-origin"), Some("*"));
            }
        }

        #[test]
        fn a_cross_origin_script_can_read_the_terms_and_retry_after() {
            for (name, r) in every_case(server()) {
                assert_eq!(
                    r.header("access-control-expose-headers"),
                    Some("Link, Retry-After"),
                    "{name}"
                );
            }
        }

        #[test]
        fn head_gets_the_same_headers_as_get() {
            let addr = server();
            for target in [
                "/",
                "/v1/quote?venue=hyperliquid&symbol=BTC",
                "/v1/quote?venue=hyperliquid&symbol=NOPE",
                "/nope",
            ] {
                let strip = |r: Resp| -> Vec<(String, String)> {
                    r.headers.into_iter().filter(|(n, _)| n != "Date").collect()
                };
                let head = request(addr, "HEAD", target);
                assert!(head.body.is_empty());
                assert_eq!(strip(head), strip(get(addr, target)), "{target}");
            }
        }

        /// The one header holding request text: a `308`'s location, which is the configured base
        /// and the decoded values, each limited to characters a URL carries as they are.
        #[test]
        fn a_redirect_carries_only_the_canonical_location() {
            let addr = server();
            let r = get(
                addr,
                "/v1/quote?venue=hyperliquid&symbol=xyz%3ATSLA&client=%0D%0A",
            );
            assert_eq!(r.status, 308);
            assert_eq!(
                r.header("location"),
                Some("https://md.example/v1/quote?venue=hyperliquid&symbol=xyz:TSLA")
            );
            assert_eq!(r.cache(), NEGATIVE);
            common("308", &r);
            let mut names: Vec<String> = r
                .headers
                .iter()
                .map(|(n, _)| n.to_ascii_lowercase())
                .collect();
            names.sort_unstable();
            assert_eq!(
                names,
                [
                    "access-control-allow-origin",
                    "access-control-expose-headers",
                    "cache-control",
                    "connection",
                    "content-length",
                    "content-type",
                    "date",
                    "link",
                    "location",
                    "vary",
                    "x-content-type-options",
                    "x-robots-tag",
                ]
            );
            // A value that would need encoding again is refused, never placed in a location.
            let r = get(
                addr,
                "/v1/quote?venue=hyperliquid&symbol=EV%0D%0AX-Evil%3A%201",
            );
            assert_eq!(r.status, 400);
            assert_eq!(r.header("location"), None);
        }

        #[test]
        fn no_detail_contains_a_symbol() {
            let addr = server();
            let symbols = [
                "NOPE",
                testing::FRESH,
                testing::QUIET,
                testing::STALE,
                testing::HALTED,
                testing::NOT_WARM,
                testing::AMBIGUOUS,
                testing::RETIRED,
                DOWN,
                RETIRING,
                EVIL,
            ];
            for (name, r) in every_case(addr) {
                if r.header("content-type") != Some("application/problem+json") {
                    continue;
                }
                let detail = r.json()["detail"].as_str().unwrap().to_owned();
                for s in &symbols {
                    assert!(!detail.contains(s), "{s:?} in {detail:?} on {name}");
                }
            }
        }
    }
}
