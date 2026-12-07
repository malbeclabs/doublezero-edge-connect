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
//! **Readiness is asked per request.** A data route calls [`unready`] first, which reads
//! [`MarketDataSnapshot::is_ready`](crate::market_data::snapshot::MarketDataSnapshot::is_ready)
//! at the request's time, so a builder that stops turns every data route to `503` on its own.

use serde_json::{json, Value};

use crate::market_data::{
    native::NativeId,
    server::{own_error, FtResponse, Request, RequestCtx},
    snapshot::{InstrumentEntry, Lookup},
};

/// A route handler. Pure: reads the request and the loaded snapshot, never an ingest store.
pub type Handler = fn(&Request, &RequestCtx) -> FtResponse;

/// The proxy's health check. Answered by [`route`] before [`ROUTES`] and never listed in it.
pub const READYZ: &str = "/readyz";

/// The lookup route that exercises the server until the native quote route replaces it. Not
/// public: the proxy never routes it.
pub const LOOKUP: &str = "/_market_data/lookup";

/// `(method, path, handler)`, matched on the exact path as sent. A `GET` route answers `HEAD`
/// too; the server drops the body.
pub const ROUTES: &[(&str, &str, Handler)] = &[("GET", "/", index), ("GET", LOOKUP, lookup)];

/// Links and terms the routes put in their answers, built once at server start so a handler never
/// takes one from the request.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RouteConfig {
    pub base_url: String,
    pub docs_url: String,
    pub attribution_url: String,
    pub terms_url: String,
}

const TEXT_PLAIN: &str = "text/plain; charset=utf-8";
const JSON: &str = "application/json";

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

/// The answer every data route gives while the host is not ready, `None` when it is. Call it
/// first: the snapshot's own values are not to be served from a host the proxy should not use.
pub fn unready(ctx: &RequestCtx) -> Option<FtResponse> {
    let why = ctx.snapshot.not_ready_reason(ctx.now_ns)?;
    let mut resp = text(503, &format!("{why}\n"));
    resp.headers.push(("Retry-After", "1".to_string()));
    Some(resp)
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

fn json_response(status: u16, body: Value) -> FtResponse {
    let mut body = serde_json::to_vec(&body).unwrap_or_default();
    body.push(b'\n');
    FtResponse {
        status,
        content_type: JSON,
        headers: vec![("Cache-Control", "no-store".to_string())],
        body,
    }
}

fn native_id(e: &InstrumentEntry) -> String {
    NativeId {
        source_id: e.key.0.id(),
        category: e.key.1.clone(),
        channel: e.key.2,
        instrument_id: e.key.3,
    }
    .render()
}

fn entry_json(e: &InstrumentEntry, ctx: &RequestCtx) -> Value {
    let side = |s: Option<(f64, f64)>| s.map(|(price, size)| json!([price, size]));
    let channels: Vec<Value> = e
        .channels
        .iter()
        .map(|&id| {
            let c = ctx.snapshot.channel(id);
            json!({
                "code": &*c.code,
                "channel": c.channel,
                "warm": c.warm,
                "live": c.is_live(ctx.now_ns),
                "halted": c.halted,
                "confirms_quote": e.quote.is_some_and(|q| c.confirms(q.as_of_ns, ctx.now_ns)),
            })
        })
        .collect();
    json!({
        "id": native_id(e),
        "venue": &*e.venue,
        "symbol": &*e.symbol,
        "quote": e.quote.map(|q| json!({
            "bid": side(q.bid),
            "ask": side(q.ask),
            "source": format!("{:?}", q.source).to_lowercase(),
            "as_of_ns": q.as_of_ns,
        })),
        "quote_source_ts_ns": e.quote_source_ts_ns,
        "channels": channels,
    })
}

/// `GET /_market_data/lookup?venue=&symbol=`: a small JSON view of
/// [`MarketDataSnapshot::lookup`](crate::market_data::snapshot::MarketDataSnapshot::lookup), to
/// exercise the server before the native routes exist. `200` found, `409` ambiguous (with the
/// candidates' ids), `503` + `Retry-After` for a cold instrument or a venue whose lists are still
/// filling, `410` retired, `404` unknown once the lists are complete, `400` without both
/// parameters. Never cached.
fn lookup(req: &Request, ctx: &RequestCtx) -> FtResponse {
    if let Some(resp) = unready(ctx) {
        return resp;
    }
    let param = |name: &str| {
        let mut values = req.params.iter().filter(|(k, _)| k == name);
        match (values.next(), values.next()) {
            (Some((_, v)), None) if !v.is_empty() => Some(v.as_str()),
            _ => None,
        }
    };
    let (Some(venue), Some(symbol)) = (param("venue"), param("symbol")) else {
        return json_response(
            400,
            json!({ "error": "venue and symbol are each required once" }),
        );
    };
    let retry = |s: u32, body: Value| {
        let mut resp = json_response(503, body);
        resp.headers.push(("Retry-After", s.to_string()));
        resp
    };
    match ctx.snapshot.lookup(venue, symbol) {
        Lookup::Found(e) => json_response(200, entry_json(e, ctx)),
        Lookup::Ambiguous(es) => json_response(
            409,
            json!({ "error": "ambiguous", "candidates": es.iter().map(|e| native_id(e)).collect::<Vec<_>>() }),
        ),
        Lookup::NotWarm { retry_after_s } => retry(retry_after_s, json!({ "error": "not_warm" })),
        Lookup::Retired(r) => json_response(
            410,
            json!({ "error": "retired", "reason": &*r.reason, "date": &*r.date }),
        ),
        Lookup::Unknown {
            lists_complete: true,
        } => json_response(404, json!({ "error": "unknown_symbol" })),
        Lookup::Unknown {
            lists_complete: false,
        } => retry(
            crate::market_data::allowlist::DEFAULT_RETRY_AFTER_S,
            json!({ "error": "lists_filling" }),
        ),
        Lookup::UnknownVenue => json_response(404, json!({ "error": "unknown_venue" })),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::{
        market_data::{
            snapshot::MarketDataSnapshot,
            testing::{self, fixture},
        },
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

    fn body(r: &FtResponse) -> Value {
        serde_json::from_slice(&r.body).expect("a JSON body")
    }

    fn look(snapshot: MarketDataSnapshot, venue: &str, symbol: &str) -> FtResponse {
        route(
            &get(&format!("{LOOKUP}?venue={venue}&symbol={symbol}")),
            &ctx(snapshot),
        )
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
    fn data_routes_answer_503_when_is_ready_is_false() {
        let r = look(unready_fixture(), testing::VENUE, testing::FRESH);
        assert_eq!(r.status, 503);
        assert_eq!(header(&r, "retry-after"), Some("1"));
        assert_eq!(header(&r, "cache-control"), Some("no-store"));
    }

    #[test]
    fn placeholder_found() {
        let r = look(fixture(), testing::VENUE, testing::FRESH);
        assert_eq!(r.status, 200);
        assert_eq!(r.content_type, JSON);
        let b = body(&r);
        assert_eq!(b["id"], "1:hl-perps:0:1");
        assert_eq!(b["symbol"], testing::FRESH);
        assert_eq!(b["quote"]["bid"], json!([100.25, 1.5]));
        assert_eq!(b["quote"]["source"], "tob");
        assert_eq!(b["channels"][0]["confirms_quote"], true);
    }

    #[test]
    fn placeholder_serves_quiet_stale_and_halted_instruments_as_found() {
        let quiet = body(&look(fixture(), testing::VENUE, testing::QUIET));
        assert_eq!(quiet["quote"], Value::Null);
        let stale = body(&look(fixture(), testing::VENUE, testing::STALE));
        assert_eq!(stale["channels"][0]["live"], true);
        assert_eq!(stale["channels"][0]["confirms_quote"], false);
        let halted = body(&look(fixture(), testing::VENUE, testing::HALTED));
        assert_eq!(halted["channels"][0]["halted"], true);
    }

    #[test]
    fn placeholder_ambiguous_lists_candidates() {
        let r = look(fixture(), testing::VENUE, testing::AMBIGUOUS);
        assert_eq!(r.status, 409);
        assert_eq!(
            body(&r)["candidates"],
            json!(["1:hl-perps:0:10", "1:hl-perps:1:11"])
        );
    }

    #[test]
    fn placeholder_cold_channel_503_with_retry_after_for_its_instruments_only() {
        let r = look(fixture(), testing::VENUE, testing::NOT_WARM);
        assert_eq!(r.status, 503);
        assert_eq!(header(&r, "retry-after"), Some("7"));
        // Another channel's instrument on the same venue is served, and the host stays ready.
        assert_eq!(look(fixture(), testing::VENUE, testing::FRESH).status, 200);
        assert_eq!(route(&get(READYZ), &ctx(fixture())).status, 200);
    }

    #[test]
    fn placeholder_retired_410() {
        let r = look(fixture(), testing::VENUE, testing::RETIRED);
        assert_eq!(r.status, 410);
        assert_eq!(body(&r)["reason"], "rights withdrawn");
        assert_eq!(look(fixture(), testing::RETIRED_VENUE, "ANY").status, 410);
    }

    #[test]
    fn placeholder_unknown_404_only_when_lists_complete() {
        assert_eq!(look(fixture(), testing::VENUE, "NOPE").status, 404);
        let filling = look(fixture(), testing::FILLING_VENUE, "NOPE");
        assert_eq!(filling.status, 503);
        assert_eq!(header(&filling, "retry-after"), Some("5"));
        assert_eq!(look(fixture(), "nowhere", "NOPE").status, 404);
    }

    #[test]
    fn placeholder_needs_each_parameter_once() {
        for target in [
            format!("{LOOKUP}?venue=hyperliquid"),
            format!("{LOOKUP}?symbol=BTC"),
            format!("{LOOKUP}?venue=hyperliquid&symbol="),
            format!("{LOOKUP}?venue=hyperliquid&symbol=BTC&symbol=ETH"),
        ] {
            assert_eq!(
                route(&get(&target), &ctx(fixture())).status,
                400,
                "{target}"
            );
        }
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
        for path in ["/_market_data/lookup/", "/_MARKET_DATA/lookup", "/index"] {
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
