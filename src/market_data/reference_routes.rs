//! The reference surface's routes: `/{venue}/api/v3/{route}`, the market data under the structure
//! of the API described in [`crate::market_data::reference`].
//!
//! [`routes::route`](crate::market_data::routes::route) tries the native [`ROUTES`] first and sends
//! a path of this shape here, so [`REFERENCE_ROUTES`] is the one list of what the surface serves and
//! the native table, which `/openapi.json` describes, stays as it is. Every answer on such a path,
//! the server's own `404`, `405`, `429` and `500` included, carries a reference body.
//!
//! **The route comes first, then the venue.** A path that is no route is `-1020` and never cached,
//! whatever its venue. Only a venue the allowlist puts on this surface, with one quote currency, is
//! served ([`MarketDataSnapshot::reference_currency`]); any other is `-1020`, cached only when its
//! segment is spelled as a venue id can be. `ping`
//! and `time` answer whether or not the host is ready, since clients call them to test the
//! connection; a host that is not ready answers an unknown venue `-1001`, never a cacheable `404`.
//!
//! [`ROUTES`]: crate::market_data::routes::ROUTES
//! [`MarketDataSnapshot::reference_currency`]:
//!     crate::market_data::snapshot::MarketDataSnapshot::reference_currency

use serde_json::json;

use crate::market_data::{
    params,
    reference::{ok, RefError},
    response::CachePolicy,
    server::{FtResponse, Request, RequestCtx},
};

/// What a reference handler reads besides the request: the venue id and its quote currency.
pub struct Venue<'a> {
    pub id: &'a str,
    pub currency: &'a str,
}

/// A reference route handler. Pure, like a native one.
pub type Handler = fn(&Request, &RequestCtx, &Venue) -> FtResponse;

/// The path segment between the venue and a route.
pub const PREFIX: &str = "/api/v3/";

pub const PING: &str = "ping";
pub const TIME: &str = "time";

/// `(route, handler)`: the path after `/{venue}/api/v3/`, matched exactly as sent. A route answers
/// `GET` and `HEAD`.
pub const REFERENCE_ROUTES: &[(&str, Handler)] = &[(PING, ping), (TIME, time)];

/// The venue segment and route of a reference path, `None` for any other path. The venue segment
/// is as sent; only one the snapshot names exactly is served.
pub fn split(path: &str) -> Option<(&str, &str)> {
    let (venue, rest) = path.strip_prefix('/')?.split_once('/')?;
    let route = rest.strip_prefix(&PREFIX[1..])?;
    (!venue.is_empty()).then_some((venue, route))
}

/// Answer a reference path, or `None` when the path is not one.
pub fn route(req: &Request, ctx: &RequestCtx) -> Option<FtResponse> {
    let (venue, route) = split(&req.path)?;
    // The route first: an answer for a path that is no route is never cached, so a path a CDN
    // would normalize (`/x/api/v3/../../v1/quote`) cannot store an answer under another's key.
    let Some((_, handler)) = REFERENCE_ROUTES.iter().find(|(r, _)| *r == route) else {
        return Some(RefError::unsupported().response());
    };
    let snap = &*ctx.snapshot;
    let Some(currency) = snap.reference_currency(venue) else {
        let e = if !snap.is_ready(ctx.now_ns) {
            RefError::not_ready()
        } else {
            let venues = snap.reference_venues().map(str::to_owned).collect();
            // Only a spelling a venue id can have is a lookup answer; any other (`%68yperliquid`,
            // `Hyperliquid`) is not cached, as the native `invalid-venue` is not.
            let well_formed = venue
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-');
            RefError::unknown_venue(venues, well_formed)
        };
        return Some(e.response());
    };
    Some(handler(
        req,
        ctx,
        &Venue {
            id: venue,
            currency,
        },
    ))
}

/// `ping`: `{}`, cached like `GET /`.
fn ping(req: &Request, _: &RequestCtx, _: &Venue) -> FtResponse {
    no_parameters(req, &json!({}), CachePolicy::Negative)
}

/// `time`: the request time in milliseconds, cached for a second with no stale window.
fn time(req: &Request, ctx: &RequestCtx, _: &Venue) -> FtResponse {
    let ms = ctx.now_ns / 1_000_000;
    no_parameters(req, &json!({ "serverTime": ms }), CachePolicy::Stale)
}

/// A route that takes no parameter but `client`. As on the native routes that take none, the
/// answer is cached only with no query, so a caller cannot mint a cached copy per query.
fn no_parameters(req: &Request, body: &serde_json::Value, policy: CachePolicy) -> FtResponse {
    if let Err(e) = params::parse_none(req) {
        return RefError::refused(&e).response();
    }
    let policy = if req.raw_query.is_empty() {
        policy
    } else {
        CachePolicy::NoStore
    };
    ok(body, policy)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use serde_json::Value;

    use super::*;
    use crate::{
        market_data::{
            response::cache_control,
            routes::{self, RouteConfig},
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

    fn answer(target: &str, snapshot: MarketDataSnapshot) -> (FtResponse, Value) {
        let r = routes::route(&get(target), &ctx(snapshot));
        let body = serde_json::from_slice(&r.body).unwrap();
        (r, body)
    }

    fn cache(r: &FtResponse) -> &str {
        r.headers
            .iter()
            .find(|(n, _)| n.eq_ignore_ascii_case("cache-control"))
            .map(|(_, v)| v.as_str())
            .unwrap()
    }

    fn unready() -> MarketDataSnapshot {
        let mut s = fixture();
        s.host.dz_connected = false;
        s
    }

    fn path(route: &str) -> String {
        format!("/{}{PREFIX}{route}", testing::VENUE)
    }

    #[test]
    fn split_takes_only_a_venue_then_the_prefix() {
        assert_eq!(
            split("/hyperliquid/api/v3/ping"),
            Some(("hyperliquid", "ping"))
        );
        assert_eq!(
            split("/hyperliquid/api/v3/ticker/bookTicker"),
            Some(("hyperliquid", "ticker/bookTicker"))
        );
        assert_eq!(split("/hyperliquid/api/v3/"), Some(("hyperliquid", "")));
        for other in [
            "/hyperliquid/api/v3",
            "/api/v3/ping",
            "//api/v3/ping",
            "/a/b/api/v3/ping",
            "/hyperliquid/api/v1/ping",
            "/v1/quote",
            "",
        ] {
            assert_eq!(split(other), None, "{other}");
        }
    }

    #[test]
    fn ping_and_time_answer_while_not_ready() {
        for snapshot in [fixture as fn() -> MarketDataSnapshot, unready] {
            let (r, b) = answer(&path(PING), snapshot());
            assert_eq!(r.status, 200);
            assert_eq!(r.content_type, "application/json");
            assert_eq!(b, json!({}));
            assert_eq!(cache(&r), cache_control(CachePolicy::Negative));
            let before = now_ns() / 1_000_000;
            let (r, b) = answer(&path(TIME), snapshot());
            assert_eq!(r.status, 200);
            let ms = b["serverTime"].as_u64().unwrap();
            assert!(ms >= before && ms <= now_ns() / 1_000_000 + 1);
            assert_eq!(cache(&r), cache_control(CachePolicy::Stale));
        }
    }

    #[test]
    fn a_query_is_never_cached_and_only_client_is_taken() {
        let (r, _) = answer(&format!("{}?client=a", path(PING)), fixture());
        assert_eq!(r.status, 200);
        assert_eq!(cache(&r), "no-store");
        for (query, code) in [("symbol=BTCUSDC", -1103), ("&", -1100), ("%73=1", -1103)] {
            for route in [PING, TIME] {
                let (r, b) = answer(&format!("{}?{query}", path(route)), fixture());
                assert_eq!(r.status, 400, "{route}?{query}");
                assert_eq!(b["code"], code, "{route}?{query}");
                assert_eq!(cache(&r), "no-store");
            }
        }
    }

    #[test]
    fn an_unserved_route_is_1020() {
        for route in [
            "ticker/24hr",
            "depth",
            "klines",
            "account",
            "",
            "PING",
            "ping/",
        ] {
            let (r, b) = answer(&path(route), fixture());
            assert_eq!(r.status, 404, "{route}");
            assert_eq!(b["code"], -1020);
            assert_eq!(b["msg"], "This operation is not supported.");
            assert_eq!(cache(&r), "no-store");
        }
    }

    #[test]
    fn a_venue_off_the_surface_is_1020_with_the_venues() {
        // Served natively but not flagged, unknown, retired; then not a venue id at all.
        for (venue, policy) in [
            (testing::FILLING_VENUE, CachePolicy::Negative),
            ("nope", CachePolicy::Negative),
            (testing::RETIRED_VENUE, CachePolicy::Negative),
            ("Hyperliquid", CachePolicy::NoStore),
            ("%68yperliquid", CachePolicy::NoStore),
            ("..", CachePolicy::NoStore),
        ] {
            let (r, b) = answer(&format!("/{venue}{PREFIX}{PING}"), fixture());
            assert_eq!(r.status, 404, "{venue}");
            assert_eq!(b["code"], -1020);
            assert_eq!(b["venues"], json!([testing::VENUE]));
            assert_eq!(cache(&r), cache_control(policy), "{venue}");
        }
        // Not ready, an unknown venue is never a cacheable answer.
        let (r, b) = answer(&format!("/nope{PREFIX}{PING}"), unready());
        assert_eq!(r.status, 503);
        assert_eq!(b["code"], -1001);
        assert_eq!(cache(&r), "no-store");
    }

    #[test]
    fn a_path_that_is_no_route_is_never_cached_whatever_the_venue() {
        for p in [
            "/x/api/v3/../../v1/quote",
            "/nope/api/v3/ticker/24hr",
            "/hyperliquid/api/v3/%70ing",
        ] {
            let (r, b) = answer(p, fixture());
            assert_eq!(r.status, 404, "{p}");
            assert_eq!(b["code"], -1020);
            assert_eq!(cache(&r), "no-store", "{p}");
        }
    }

    #[test]
    fn native_routes_are_untouched() {
        let r = routes::route(&get("/nope"), &ctx(fixture()));
        assert_eq!(r.content_type, "application/problem+json");
        let r = routes::route(
            &get(&format!("{}?symbol=BTC", routes::QUOTE)),
            &ctx(fixture()),
        );
        assert_eq!(r.content_type, "application/problem+json");
    }
}
