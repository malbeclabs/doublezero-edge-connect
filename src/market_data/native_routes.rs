//! `GET /v1/quote` and `GET /v1/markets`: resolve one instrument, or one page of a venue's
//! instruments, from the loaded snapshot and answer in the native format.
//!
//! Every request runs the same steps in the same order: the parameter rules
//! ([`crate::market_data::params`]), then readiness, then the venue, then resolution. A host that
//! is not ready never answers `unknown-venue` or `404`. Each handler maps its case to an
//! [`Outcome`] and [`render`] alone picks the status, body and headers.
//!
//! Nothing here takes an ingest lock or builds a [`SourceKey`] from request input.

use std::sync::Arc;

use serde_json::{json, Value};

use crate::{
    ingest::{
        feeds::FeedKind,
        quote_map::{Bbo, QuoteSource},
    },
    market_data::{
        allowlist::DEFAULT_RETRY_AFTER_S,
        native::{
            ambiguous_instrument, markets_body, quote_body, unknown_instrument, FreshnessReport,
            InstrumentView, Links, MarketView, NativeId,
        },
        near_match::near_matches,
        params::{
            check_venue, parse_markets, parse_quote, Invalid, ParamError, Target, MARKETS_KEYS,
        },
        response::{cache_control, CachePolicy, Problem, ProblemKind},
        server::{FtResponse, Request, RequestCtx},
        snapshot::{InstrumentEntry, Lookup, MarketDataSnapshot, Retired},
    },
    model::{BookKey, SourceKey},
};

/// Instruments per markets page. Fixed, so the page size never multiplies the cache keys.
pub const PAGE_SIZE: usize = 500;

const PROBLEM_JSON: &str = "application/problem+json";
const JSON: &str = "application/json";
const TEXT_PLAIN: &str = "text/plain; charset=utf-8";

/// What one request resolved to. [`render`] turns it into the response.
#[derive(Debug)]
pub enum Outcome<'a> {
    Quote(Value, FreshnessReport),
    /// A page, and whether the venue's lists are complete.
    Markets(Value, bool),
    Ambiguous(Problem),
    /// A parameter or venue rule refused the request.
    Refused(ParamError),
    /// A cursor the venue does not list, and the venue's markets list to start again from.
    UnlistedCursor(ParamError, String),
    /// A valid request sent with a percent-encoded value: the canonical URL to redirect to.
    Redirect(String),
    /// Nothing by that symbol or id, and the venue's lists are complete.
    Unknown(Problem),
    /// Nothing by that symbol or id while the venue's lists are still filling.
    Filling,
    NotReady,
    NotWarm {
        retry_after_s: u32,
    },
    /// Defined once, but no publisher's current list names it.
    NotListed,
    Retired(&'a Retired),
}

/// The `GET /v1/quote` handler.
pub fn quote_route(req: &Request, ctx: &RequestCtx) -> FtResponse {
    render(quote(req, ctx), &ctx.config.links)
}

/// The `GET /v1/markets` handler.
pub fn markets_route(req: &Request, ctx: &RequestCtx) -> FtResponse {
    render(markets(req, ctx), &ctx.config.links)
}

pub fn quote<'a>(req: &Request, ctx: &'a RequestCtx) -> Outcome<'a> {
    let p = match parse_quote(req) {
        Ok(p) => p,
        Err(e) => return Outcome::Refused(e),
    };
    let snap = &*ctx.snapshot;
    if let Some(early) = ready_venue(snap, &p.venue, ctx.now_ns) {
        return early;
    }
    let links = &ctx.config.links;
    if p.encoded {
        return Outcome::Redirect(match &p.target {
            Target::Symbol(symbol) => links.quote_by_symbol(&p.venue, symbol),
            Target::Id(id) => links.quote_by_id(&p.venue, id),
        });
    }
    let found = match &p.target {
        Target::Symbol(symbol) => snap.lookup(&p.venue, symbol),
        Target::Id(id) => snap.lookup_key(&p.venue, &book_key(snap, &p.venue, id)),
    };
    match found {
        Lookup::Found(e) => {
            // A value with neither side is no value, for the body and the verdict alike.
            let quote = e.quote.filter(|q| q.bid.is_some() || q.ask.is_some());
            let freshness = freshness(snap, e, quote.as_ref(), ctx.now_ns);
            let body = quote_body(
                &p.venue,
                &view(e),
                quote.as_ref().map(|q| (q, e.quote_source_ts_ns)),
                e.last_trade.as_ref(),
                &freshness,
                links,
            );
            Outcome::Quote(body, freshness)
        }
        Lookup::Ambiguous(es) => {
            let views: Vec<InstrumentView> = es.into_iter().map(view).collect();
            Outcome::Ambiguous(ambiguous_instrument(&p.venue, &views, links))
        }
        Lookup::NotWarm { retry_after_s } => Outcome::NotWarm { retry_after_s },
        Lookup::NotListed => Outcome::NotListed,
        Lookup::Retired(r) => Outcome::Retired(r),
        Lookup::Unknown {
            lists_complete: false,
        } => Outcome::Filling,
        Lookup::Unknown {
            lists_complete: true,
        } => {
            let hints = match &p.target {
                Target::Symbol(symbol) => {
                    let names = snap.symbols(&p.venue);
                    near_matches(symbol, names, |&id| &*snap.entry(id).symbol)
                        .into_iter()
                        .map(|&id| (view(snap.entry(id)), !snap.entry(id).ambiguous))
                        .collect()
                }
                Target::Id(_) => Vec::new(),
            };
            Outcome::Unknown(unknown_instrument(&p.venue, &hints, links))
        }
        // Unreachable: `check_venue` has passed, so the snapshot serves or retires the venue.
        Lookup::UnknownVenue => {
            debug_assert!(false, "check_venue passed an unknown venue");
            Outcome::Refused(ParamError {
                kind: ProblemKind::UnknownVenue,
                parameter: None,
                invalid: None,
                allowed: &[],
                venues: snap.venues().map(str::to_owned).collect(),
            })
        }
    }
}

pub fn markets<'a>(req: &Request, ctx: &'a RequestCtx) -> Outcome<'a> {
    let p = match parse_markets(req) {
        Ok(p) => p,
        Err(e) => return Outcome::Refused(e),
    };
    let snap = &*ctx.snapshot;
    if let Some(early) = ready_venue(snap, &p.venue, ctx.now_ns) {
        return early;
    }
    if let Some(r) = snap.retired_venue(&p.venue) {
        return Outcome::Retired(r);
    }
    let ids = snap.venue_entries(&p.venue);
    // Only a cursor the venue lists pages: any other well-formed one would be its own cache key
    // holding a full page, so a caller could mint them without end.
    let start = match &p.cursor {
        None => 0,
        Some(c) => {
            let at = (c.source_id, &*c.category, c.channel, c.instrument_id);
            match ids.binary_search_by(|&id| {
                let k = &snap.entry(id).key;
                (k.0.id(), &*k.1, k.2, k.3).cmp(&at)
            }) {
                Ok(i) => i + 1,
                Err(_) => {
                    return Outcome::UnlistedCursor(
                        ParamError::invalid("cursor", Invalid::NotListed, MARKETS_KEYS),
                        ctx.config.links.markets(&p.venue, None),
                    )
                }
            }
        }
    };
    if p.encoded {
        return Outcome::Redirect(ctx.config.links.markets(&p.venue, p.cursor.as_ref()));
    }
    let page = &ids[start..ids.len().min(start + PAGE_SIZE)];
    let next = page
        .last()
        .filter(|_| start + page.len() < ids.len())
        .map(|&id| view(snap.entry(id)).id);
    let views: Vec<MarketView> = page
        .iter()
        .map(|&id| {
            let e = snap.entry(id);
            MarketView {
                instrument: view(e),
                retiring_on: e.retiring.clone(),
                symbol_unique: !e.ambiguous,
            }
        })
        .collect();
    let complete = snap.venue_lists_complete(&p.venue);
    let body = markets_body(
        &p.venue,
        &views,
        p.cursor.as_ref(),
        next.as_ref(),
        ids.len(),
        complete,
        &ctx.config.links,
    );
    Outcome::Markets(body, complete)
}

/// Readiness, then the venue rule: the answer when either refuses, else `None`.
fn ready_venue<'a>(snap: &MarketDataSnapshot, venue: &str, now_ns: u64) -> Option<Outcome<'a>> {
    if !snap.is_ready(now_ns) {
        return Some(Outcome::NotReady);
    }
    check_venue(snap, venue).err().map(Outcome::Refused)
}

/// The snapshot key an id names. Its source is one the venue serves, never one built through
/// [`SourceKey::from_id`], which registers a label for each unknown ID. An ID the venue does not
/// serve gets a label no entry carries, so only a retired identity can answer for it.
fn book_key(snap: &MarketDataSnapshot, venue: &str, id: &NativeId) -> BookKey {
    let source = snap
        .venue_sources(venue)
        .iter()
        .find(|s| s.id() == id.source_id)
        .cloned()
        .unwrap_or_else(|| SourceKey::new(id.source_id, Arc::from("")));
    (source, id.category.clone(), id.channel, id.instrument_id)
}

fn view(e: &InstrumentEntry) -> InstrumentView {
    InstrumentView {
        id: NativeId {
            source_id: e.key.0.id(),
            category: e.key.1.clone(),
            channel: e.key.2,
            instrument_id: e.key.3,
        },
        symbol: e.symbol.clone(),
        quote_currency: e.quote_currency.clone(),
        asset_class: e.asset_class.clone(),
        price_exponent: e.price_exponent,
        qty_exponent: e.qty_exponent,
    }
}

/// Judged on one channel: the one that supplied the quote; with no quote, the top-of-book
/// channel; with neither, the first channel carrying the instrument.
fn freshness(
    snap: &MarketDataSnapshot,
    e: &InstrumentEntry,
    quote: Option<&Bbo>,
    now_ns: u64,
) -> FreshnessReport {
    let kind = match quote.map(|q| q.source) {
        None | Some(QuoteSource::Tob) => FeedKind::TopOfBook,
        Some(QuoteSource::Mbp) => FeedKind::MarketByPrice,
        Some(QuoteSource::Mbo) => FeedKind::MarketByOrder,
    };
    let channels = || e.channels.iter().map(|&c| snap.channel(c));
    let own = channels().find(|c| c.kind == kind);
    let Some(ch) = own.or_else(|| channels().next()) else {
        // A found entry has a warm channel, so this is never reached; nothing would confirm it.
        return FreshnessReport::of(false, false, false, 0, 0, now_ns);
    };
    // Only the quote's own feed can vouch for it: another kind's heartbeats say nothing of it.
    let confirmed = match quote {
        Some(q) => own.is_some_and(|c| c.confirms(q.as_of_ns, now_ns)),
        None => ch.is_live(now_ns),
    };
    FreshnessReport::of(
        ch.halted,
        ch.receiver_up,
        confirmed,
        ch.live_at_ns,
        ch.threshold_ms,
        now_ns,
    )
}

/// The response for an outcome, with its cache policy. Every header value but a redirect's
/// `Location` is a constant or a number, so no feed or request text reaches a header.
pub fn render(outcome: Outcome, links: &Links) -> FtResponse {
    let problem = |kind, detail: &str, extensions| Problem {
        kind,
        detail: detail.to_owned(),
        extensions,
    };
    let retry = |kind, detail: &str, s: u32| {
        (
            problem(kind, detail, vec![("retry_after_s", json!(s))]),
            Some(s),
        )
    };
    let (problem, retry_after) = match outcome {
        Outcome::Quote(body, freshness) => {
            return ok(&body, CachePolicy::from(freshness.status()));
        }
        // A short list is refetched within a second, not held for a minute.
        Outcome::Markets(body, complete) => {
            let policy = if complete {
                CachePolicy::Negative
            } else {
                CachePolicy::Stale
            };
            return ok(&body, policy);
        }
        // Cached like any answer fixed by the key and the snapshot: one per encoded spelling, each
        // naming the one canonical URL. The location is built from the configured base and the
        // decoded values, which `params` has limited to characters a URL carries as they are.
        // The body names the location too, for a client that does not follow redirects.
        Outcome::Redirect(location) => {
            let body = format!("Moved to {location}\n").into_bytes();
            let mut r = response(308, TEXT_PLAIN, body, CachePolicy::Negative, None);
            r.headers.push(("Location", location));
            return r;
        }
        Outcome::Ambiguous(p) | Outcome::Unknown(p) => (p, None),
        Outcome::Refused(e) => (refusal(&e, None), None),
        Outcome::UnlistedCursor(e, markets) => (refusal(&e, Some(markets)), None),
        Outcome::Filling => retry(
            ProblemKind::NotWarm,
            "The venue's instrument list is still loading; retry after the given seconds.",
            DEFAULT_RETRY_AFTER_S,
        ),
        Outcome::NotWarm { retry_after_s } => retry(
            ProblemKind::NotWarm,
            "The instrument's feed is not ready yet; retry after the given seconds.",
            retry_after_s,
        ),
        Outcome::NotListed => (
            problem(
                ProblemKind::NotListed,
                "No publisher currently lists this instrument; it may have been delisted.",
                Vec::new(),
            ),
            None,
        ),
        Outcome::NotReady => retry(
            ProblemKind::NotReady,
            "This server is not ready to answer; retry after the given seconds.",
            DEFAULT_RETRY_AFTER_S,
        ),
        Outcome::Retired(r) => (
            problem(
                ProblemKind::Retired,
                "The feed that served this instrument has been retired.",
                vec![("reason", json!(&*r.reason)), ("date", json!(&*r.date))],
            ),
            None,
        ),
    };
    let mut body = problem.to_json(links.docs.as_deref());
    body.push(b'\n');
    let policy = problem.kind.cache_policy();
    response(
        problem.kind.status(),
        PROBLEM_JSON,
        body,
        policy,
        retry_after,
    )
}

/// The problem for a refused request, with `links.markets` when there is a list to start from.
fn refusal(e: &ParamError, markets: Option<String>) -> Problem {
    let mut extensions = Vec::new();
    if let Some(key) = &e.parameter {
        extensions.push(("parameter", json!(key)));
    }
    // An unknown parameter's detail points at `allowed`, so it is sent even empty.
    if !e.allowed.is_empty() || e.kind == ProblemKind::UnknownParameter {
        extensions.push(("allowed", json!(e.allowed)));
    }
    if matches!(
        e.kind,
        ProblemKind::InvalidVenue | ProblemKind::UnknownVenue
    ) {
        extensions.push(("venues", json!(e.venues)));
    }
    if let Some(markets) = markets {
        extensions.push(("links", json!({ "markets": markets })));
    }
    Problem {
        kind: e.kind,
        detail: refusal_detail(e).to_owned(),
        extensions,
    }
}

fn ok(body: &Value, policy: CachePolicy) -> FtResponse {
    let mut body = serde_json::to_vec(body).unwrap_or_default();
    body.push(b'\n');
    response(200, JSON, body, policy, None)
}

fn response(
    status: u16,
    content_type: &'static str,
    body: Vec<u8>,
    policy: CachePolicy,
    retry_after: Option<u32>,
) -> FtResponse {
    let mut headers = vec![("Cache-Control", cache_control(policy).to_string())];
    if let Some(s) = retry_after {
        headers.push(("Retry-After", s.to_string()));
    }
    FtResponse {
        status,
        content_type,
        headers,
        body,
    }
}

fn refusal_detail(e: &ParamError) -> &'static str {
    match (e.kind, e.invalid) {
        (ProblemKind::UnknownParameter, _) => {
            "The route does not take this parameter; allowed lists the ones it does."
        }
        (ProblemKind::RepeatedParameter, _) => "A parameter may appear only once.",
        (ProblemKind::InstrumentRequired, _) => "Name exactly one instrument, by symbol or by id.",
        (ProblemKind::InvalidVenue, _) => "Venue ids are lowercase; use one of the listed venues.",
        (ProblemKind::UnknownVenue, _) => {
            "No venue by that id is served; use one of the listed venues."
        }
        (_, Some(Invalid::Missing)) => "This parameter is required.",
        (_, Some(Invalid::Empty)) => "The parameter's value is empty.",
        (_, Some(Invalid::TooLong)) => "The parameter's value is longer than 128 bytes.",
        (_, Some(Invalid::Encoded)) => {
            "The parameter's value, percent-decoded, holds a character no instrument name or id has."
        }
        (_, Some(Invalid::NotListed)) => {
            "The cursor names no instrument this venue lists; start again from the markets list."
        }
        (_, Some(Invalid::EmptySegment)) => {
            "The query has an empty segment: a leading, trailing or doubled &."
        }
        // `NotCanonical`, raised for `id` and `cursor` alone.
        _ => {
            "The value is not an instrument id in its canonical form, \
             <source_id>:<category>:<channel>:<instrument_id>."
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        market_data::{
            routes::{route, RouteConfig, MARKETS, QUOTE},
            snapshot::{ChannelState, ExpectedCode, SnapshotParts, VenueParts},
            testing::{self, fixture, fixture_parts},
        },
        metrics::metrics,
        model::now_ns,
        sinks::http::percent_decode,
    };

    const BASE: &str = "https://md.example";
    const XYZ: &str = "hyperliquid-xyz";
    const BULK: &str = "bulk";
    /// Two categories of Source ID 1 list it at the same `(channel, instrument_id)`.
    const TWIN: &str = "TWIN";
    /// Carried only by a market-by-price channel, with no quote yet.
    const BOOK_ONLY: &str = "BOOKY";

    fn links() -> Links {
        Links {
            base: BASE.into(),
            docs: Some("https://docs.example/md".into()),
            attribution: "https://doublezero.xyz".into(),
        }
    }

    fn ctx_at(snapshot: MarketDataSnapshot, now_ns: u64) -> RequestCtx {
        RequestCtx {
            snapshot: Arc::new(snapshot),
            now_ns,
            config: Arc::new(RouteConfig {
                links: links(),
                ..RouteConfig::default()
            }),
        }
    }

    fn ctx(snapshot: MarketDataSnapshot) -> RequestCtx {
        ctx_at(snapshot, now_ns())
    }

    /// A request as the server parses it, from a path and query as sent.
    fn get(target: &str) -> Request {
        let (path, query) = target.split_once('?').unwrap_or((target, ""));
        let (mut params, mut key_encoded) = (Vec::new(), Vec::new());
        for pair in query.split('&').filter(|p| !p.is_empty()) {
            let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
            key_encoded.push(k.contains('%'));
            params.push((percent_decode(k), percent_decode(v)));
        }
        Request {
            method: "GET".into(),
            path: path.into(),
            params,
            key_encoded,
            raw_query: query.into(),
            headers: vec![("Host".into(), "md.example".into())],
            http10: false,
        }
    }

    fn body(r: &FtResponse) -> Value {
        serde_json::from_slice(&r.body).expect("a JSON body")
    }

    fn header<'a>(r: &'a FtResponse, name: &str) -> Option<&'a str> {
        r.headers
            .iter()
            .find(|(n, _)| n.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }

    fn quote_of(c: &RequestCtx, venue: &str, symbol: &str) -> FtResponse {
        route(&get(&format!("{QUOTE}?venue={venue}&symbol={symbol}")), c)
    }

    fn by_id(c: &RequestCtx, venue: &str, id: &str) -> FtResponse {
        route(&get(&format!("{QUOTE}?venue={venue}&id={id}")), c)
    }

    /// Follow an absolute link from a body to its response.
    fn follow(c: &RequestCtx, url: &str) -> FtResponse {
        route(&get(url.strip_prefix(BASE).expect(url)), c)
    }

    fn problem(r: &FtResponse, status: u16, code: &str) -> Value {
        assert_eq!(r.status, status, "{}", String::from_utf8_lossy(&r.body));
        assert_eq!(r.content_type, PROBLEM_JSON);
        let b = body(r);
        assert_eq!(b["code"], code);
        assert_eq!(b["status"], status);
        b
    }

    fn with_key(e: &InstrumentEntry, source: (u16, &str), ch: u8, id: u32) -> BookKey {
        let label = if source.0 == 1 {
            e.key.0.name()
        } else {
            "HYPERLIQUID"
        };
        (
            SourceKey::new(source.0, Arc::from(label)),
            Arc::from(source.1),
            ch,
            id,
        )
    }

    /// The fixture plus: [`XYZ`] listing `BTC`; [`TWIN`] in two categories; [`BOOK_ONLY`];
    /// [`BULK`] with `n` instruments; and an identity on the retired [`testing::RETIRED`] entry.
    fn parts(n: u32) -> SnapshotParts {
        let mut p = fixture_parts();
        let now = p.built_at_ns;
        let template = p.entries[0].clone();
        let entry = |symbol: &str, venue: &str, key: BookKey, channels: Vec<u16>| InstrumentEntry {
            key,
            venue: Arc::from(venue),
            symbol: Arc::from(symbol),
            channels,
            ..template.clone()
        };
        let live: ChannelState = p.channels[0].clone();
        let xyz_channel = p.channels.len() as u16;
        p.channels.push(ChannelState {
            code: Arc::from("edge-hyper-xyz-tob"),
            venue: Arc::from(XYZ),
            category: Arc::from("xyz-perps"),
            ..live.clone()
        });
        let mbp_channel = p.channels.len() as u16;
        p.channels.push(ChannelState {
            code: Arc::from("edge-hyper-hl-mbp"),
            kind: FeedKind::MarketByPrice,
            channel: 5,
            live_at_ns: now - 1_234,
            ..live.clone()
        });
        p.entries.push(entry(
            "BTC",
            XYZ,
            with_key(&template, (7, "xyz-perps"), 0, 1),
            vec![xyz_channel],
        ));
        for category in ["hl-perps", "hl-spot"] {
            p.entries.push(entry(
                TWIN,
                testing::VENUE,
                with_key(&template, (1, category), 0, 20),
                vec![0],
            ));
        }
        p.entries.push(InstrumentEntry {
            quote: None,
            last_trade: None,
            ..entry(
                BOOK_ONLY,
                testing::VENUE,
                with_key(&template, (1, "hl-perps"), 5, 30),
                vec![mbp_channel],
            )
        });
        for i in 0..n {
            p.entries.push(entry(
                &format!("B{i}"),
                BULK,
                with_key(&template, (1, "hl-perps"), 0, 1_000 + i),
                vec![0],
            ));
        }
        let registered = |code: &str| ExpectedCode {
            code: Arc::from(code),
            registered: true,
            channels: Vec::new(),
        };
        p.venues.push(VenueParts {
            venue: Arc::from(XYZ),
            codes: vec![registered("edge-hyper-xyz-tob")],
        });
        p.venues.push(VenueParts {
            venue: Arc::from(BULK),
            codes: vec![registered("edge-hyper-hl-tob")],
        });
        let r = &mut p.retired[0];
        r.source_id = Some(1);
        r.category = Some(Arc::from("hl-perps"));
        r.channels = vec![9];
        p
    }

    fn snapshot() -> MarketDataSnapshot {
        MarketDataSnapshot::from_parts(parts(0))
    }

    #[test]
    fn quote_by_symbol() {
        let c = ctx(snapshot());
        let r = quote_of(&c, testing::VENUE, testing::FRESH);
        assert_eq!(r.status, 200);
        assert_eq!(r.content_type, JSON);
        let b = body(&r);
        assert_eq!(b["venue"], "hyperliquid");
        assert_eq!(b["instrument"]["id"], "1:hl-perps:0:1");
        assert_eq!(b["instrument"]["quote_currency"], "USDC");
        assert_eq!(
            b["quote"]["bid"],
            json!({ "price": "100.25", "size": "1.500" })
        );
        assert_eq!(b["quote"]["source"], "top_of_book");
        assert_eq!(b["quote"]["empty_reason"], Value::Null);
        assert_eq!(b["freshness"]["status"], "live");
        assert_eq!(
            b["links"]["self"],
            "https://md.example/v1/quote?venue=hyperliquid&id=1:hl-perps:0:1"
        );
        assert_eq!(
            b["links"]["markets"],
            "https://md.example/v1/markets?venue=hyperliquid"
        );
        assert_eq!(b["links"]["docs"], "https://docs.example/md");
        assert_eq!(
            header(&r, "cache-control"),
            Some(cache_control(CachePolicy::Fresh))
        );
    }

    #[test]
    fn quote_by_id() {
        let c = ctx(snapshot());
        let by_symbol = quote_of(&c, testing::VENUE, testing::FRESH);
        let followed = follow(&c, body(&by_symbol)["links"]["self"].as_str().unwrap());
        assert_eq!(followed, by_symbol);
        assert_eq!(by_id(&c, testing::VENUE, "1:hl-perps:0:1"), by_symbol);
    }

    #[test]
    fn unknown_symbol_404() {
        let c = ctx(snapshot());
        let b = problem(
            &quote_of(&c, testing::VENUE, "NOPE"),
            404,
            "unknown-instrument",
        );
        assert_eq!(b["type"], "https://docs.example/md#unknown-instrument");
        assert!(
            !b.to_string().contains("NOPE"),
            "no request text in the body"
        );
        problem(
            &by_id(&c, testing::VENUE, "1:hl-perps:0:999"),
            404,
            "unknown-instrument",
        );
    }

    #[test]
    fn id_under_another_venue_404() {
        let c = ctx(snapshot());
        // `hyperliquid-xyz`'s BTC, asked for under `hyperliquid`, and the reverse.
        problem(
            &by_id(&c, testing::VENUE, "7:xyz-perps:0:1"),
            404,
            "unknown-instrument",
        );
        problem(&by_id(&c, XYZ, "1:hl-perps:0:1"), 404, "unknown-instrument");
    }

    #[test]
    fn retired_is_410_by_symbol_and_by_id() {
        let c = ctx(snapshot());
        for r in [
            quote_of(&c, testing::VENUE, testing::RETIRED),
            by_id(&c, testing::VENUE, "1:hl-perps:9:77"),
        ] {
            let b = problem(&r, 410, "retired");
            assert_eq!(b["reason"], "rights withdrawn");
            assert_eq!(b["date"], "2026-11-30");
        }
        // Another channel, category or Source ID is not that identity.
        for id in ["1:hl-perps:8:77", "1:hl-spot:9:77", "2:hl-perps:9:77"] {
            problem(&by_id(&c, testing::VENUE, id), 404, "unknown-instrument");
        }
        // A venue whose every feed is retired, on both routes.
        problem(&quote_of(&c, testing::RETIRED_VENUE, "ANY"), 410, "retired");
        let r = route(
            &get(&format!("{MARKETS}?venue={}", testing::RETIRED_VENUE)),
            &c,
        );
        problem(&r, 410, "retired");
    }

    #[test]
    fn id_never_builds_a_key_from_request_input() {
        let c = ctx(snapshot());
        let m = metrics();
        let labels = || m.unregistered_sources.get() + m.unregistered_source_labels_capped.get();
        let before = labels();
        for source_id in 40_000..41_000u16 {
            let r = by_id(&c, testing::VENUE, &format!("{source_id}:hl-perps:0:1"));
            assert_eq!(r.status, 404);
        }
        // Each request labelling its ID would add at least 1,000; other tests may add a few.
        assert!(labels() - before < 1_000);
    }

    #[test]
    fn unknown_while_list_filling_is_503() {
        let c = ctx(snapshot());
        let r = quote_of(&c, testing::FILLING_VENUE, "KXBTC");
        let b = problem(&r, 503, "not-warm");
        assert_eq!(header(&r, "retry-after"), Some("5"));
        assert_eq!(b["retry_after_s"], 5);
    }

    #[test]
    fn an_instrument_no_list_names_is_an_uncached_404() {
        let mut p = parts(0);
        let key = p.entries[0].key.clone();
        p.cold = vec![crate::market_data::snapshot::ColdEntry {
            venue: Arc::from(testing::VENUE),
            symbol: Arc::from("DELISTED"),
            key: (key.0, key.1, key.2, 999_999),
            retry_after_s: None,
        }];
        let c = ctx(MarketDataSnapshot::from_parts(p));
        let r = quote_of(&c, testing::VENUE, "DELISTED");
        let b = problem(&r, 404, "not-listed");
        assert_eq!(header(&r, "cache-control"), Some("no-store"));
        assert_eq!(header(&r, "retry-after"), None);
        assert!(b.get("retry_after_s").is_none());
    }

    #[test]
    fn host_not_ready_is_503_on_both_routes() {
        let mut down = parts(0);
        down.host.dz_connected = false;
        let mut stale = parts(0);
        stale.built_at_ns -= 3 * stale.host.interval_ns;
        for p in [down, stale] {
            let c = ctx(MarketDataSnapshot::from_parts(p));
            for target in [
                format!("{QUOTE}?venue=hyperliquid&symbol=BTC"),
                format!("{QUOTE}?venue=hyperliquid&symbol=NOPE"),
                format!("{QUOTE}?venue=nonesuch&symbol=BTC"),
                format!("{QUOTE}?venue=Hyperliquid&symbol=BTC"),
                format!("{MARKETS}?venue=hyperliquid"),
                format!("{MARKETS}?venue=nonesuch"),
            ] {
                let r = route(&get(&target), &c);
                let b = problem(&r, 503, "not-ready");
                assert_eq!(header(&r, "retry-after"), Some("5"), "{target}");
                assert_eq!(b["retry_after_s"], 5);
            }
        }
    }

    #[test]
    fn venue_refusals_list_the_venues() {
        let c = ctx(snapshot());
        let b = problem(&quote_of(&c, "Hyperliquid", "BTC"), 400, "invalid-venue");
        assert_eq!(
            b["venues"],
            json!(["bulk", "hyperliquid", "hyperliquid-xyz", "kalshi"])
        );
        let r = route(&get(&format!("{MARKETS}?venue=nonesuch")), &c);
        let b = problem(&r, 404, "unknown-venue");
        assert_eq!(b["venues"].as_array().unwrap().len(), 4);
    }

    #[test]
    fn parameter_refusals_name_the_key() {
        let c = ctx(snapshot());
        for (target, code, key) in [
            (
                format!("{QUOTE}?venue=hyperliquid&symbol=BTC&x=1"),
                "unknown-parameter",
                "x",
            ),
            (
                format!("{QUOTE}?%76enue=hyperliquid&symbol=BTC"),
                "unknown-parameter",
                "%76enue",
            ),
            (
                format!("{QUOTE}?venue=hyperliquid&venue=kalshi&symbol=BTC"),
                "repeated-parameter",
                "venue",
            ),
            (
                format!("{QUOTE}?venue=hyperliquid&id=01:hl-perps:0:1"),
                "invalid-parameter",
                "id",
            ),
            (
                format!("{MARKETS}?venue=hyperliquid&cursor=1:HL:0:1"),
                "invalid-parameter",
                "cursor",
            ),
        ] {
            let b = problem(&route(&get(&target), &c), 400, code);
            assert_eq!(b["parameter"], key, "{target}");
        }
        let b = problem(
            &route(&get(&format!("{QUOTE}?venue=hyperliquid")), &c),
            400,
            "instrument-required",
        );
        assert!(b.get("parameter").is_none());
    }

    #[test]
    fn ambiguous_within_a_venue() {
        let c = ctx(snapshot());
        let b = problem(
            &quote_of(&c, testing::VENUE, testing::AMBIGUOUS),
            409,
            "ambiguous-instrument",
        );
        let candidates = b["candidates"].as_array().unwrap();
        assert_eq!(candidates.len(), 2);
        for candidate in candidates {
            let r = follow(&c, candidate["links"]["quote"].as_str().unwrap());
            assert_eq!(r.status, 200);
            assert_eq!(body(&r)["instrument"]["id"], candidate["instrument"]["id"]);
        }
        assert_eq!(b["attribution"]["venue"], "hyperliquid");
        // One symbol under two venue ids is two unambiguous answers.
        let hl = body(&quote_of(&c, testing::VENUE, "BTC"));
        let xyz = body(&quote_of(&c, XYZ, "BTC"));
        assert_eq!(hl["instrument"]["id"], "1:hl-perps:0:1");
        assert_eq!(xyz["instrument"]["id"], "7:xyz-perps:0:1");
        assert_eq!(xyz["venue"], XYZ);
    }

    #[test]
    fn ambiguous_across_categories() {
        let c = ctx(snapshot());
        let b = problem(
            &quote_of(&c, testing::VENUE, TWIN),
            409,
            "ambiguous-instrument",
        );
        let ids: Vec<&str> = b["candidates"]
            .as_array()
            .unwrap()
            .iter()
            .map(|c| c["instrument"]["id"].as_str().unwrap())
            .collect();
        assert_eq!(ids, ["1:hl-perps:0:20", "1:hl-spot:0:20"]);
    }

    #[test]
    fn not_warm_channel_503_only_for_its_instruments() {
        let c = ctx(snapshot());
        let r = quote_of(&c, testing::VENUE, testing::NOT_WARM);
        let b = problem(&r, 503, "not-warm");
        assert_eq!(header(&r, "retry-after"), Some("7"));
        assert_eq!(b["retry_after_s"], 7);
        problem(
            &by_id(&c, testing::VENUE, "1:hl-perps:2:5"),
            503,
            "not-warm",
        );
        assert_eq!(quote_of(&c, testing::VENUE, testing::FRESH).status, 200);
    }

    #[test]
    fn freshness_and_empty_reasons() {
        let c = ctx(snapshot());
        let stale = body(&quote_of(&c, testing::VENUE, testing::STALE));
        assert_eq!(stale["freshness"]["status"], "stale");
        assert_eq!(stale["quote"]["empty_reason"], Value::Null);
        let quiet = body(&quote_of(&c, testing::VENUE, testing::QUIET));
        assert_eq!(quiet["freshness"]["status"], "live");
        assert_eq!(quiet["quote"]["empty_reason"], "no_quote_yet");
        let halted = body(&quote_of(&c, testing::VENUE, testing::HALTED));
        assert_eq!(halted["freshness"]["status"], "halted");
        assert_eq!(halted["quote"]["empty_reason"], "halted");
    }

    #[test]
    fn book_only_instrument_takes_its_book_channel_freshness() {
        let s = snapshot();
        let now = s.built_at_ns;
        let c = ctx_at(s, now);
        let b = body(&quote_of(&c, testing::VENUE, BOOK_ONLY));
        assert_eq!(
            b["freshness"]["live_at"],
            crate::market_data::native::rfc3339_ns(now - 1_234)
        );
        assert_eq!(b["freshness"]["status"], "live");
        assert_eq!(b["quote"]["empty_reason"], "no_quote_yet");
    }

    #[test]
    fn a_quote_is_never_confirmed_by_another_kinds_channel() {
        let s = fixture();
        let now = s.built_at_ns;
        let Lookup::Found(e) = s.lookup(testing::VENUE, testing::FRESH) else {
            panic!("the fresh instrument resolves");
        };
        let tob = e.quote.expect("the fixture quotes it");
        // Its only channel is top-of-book, which is live and confirms the top-of-book quote.
        let ch = s.channel(e.channels[0]);
        let report = |confirmed| {
            FreshnessReport::of(
                ch.halted,
                ch.receiver_up,
                confirmed,
                ch.live_at_ns,
                ch.threshold_ms,
                now,
            )
        };
        assert_eq!(freshness(&s, e, Some(&tob), now), report(true));
        let book = Bbo {
            source: QuoteSource::Mbp,
            ..tob
        };
        assert_eq!(freshness(&s, e, Some(&book), now), report(false));
    }

    fn markets_page(c: &RequestCtx, target: &str) -> Value {
        let r = route(&get(target), c);
        assert_eq!(r.status, 200, "{}", String::from_utf8_lossy(&r.body));
        body(&r)
    }

    fn page_ids(b: &Value) -> Vec<String> {
        b["markets"]
            .as_array()
            .unwrap()
            .iter()
            .map(|m| m["instrument"]["id"].as_str().unwrap().to_owned())
            .collect()
    }

    #[test]
    fn markets_paging() {
        let c = ctx(MarketDataSnapshot::from_parts(parts(1_201)));
        let mut target = format!("{MARKETS}?venue={BULK}");
        let (mut sizes, mut ids) = (Vec::new(), Vec::new());
        loop {
            let b = markets_page(&c, &target);
            assert_eq!(b["total"], 1_201);
            assert_eq!(b["links"]["self"], format!("{BASE}{target}"));
            sizes.push(b["markets"].as_array().unwrap().len());
            ids.extend(page_ids(&b));
            match b["links"]["next"].as_str() {
                Some(next) => target = next.strip_prefix(BASE).unwrap().to_owned(),
                None => break,
            }
        }
        assert_eq!(sizes, [PAGE_SIZE, PAGE_SIZE, 201]);
        let want: Vec<String> = (0..1_201)
            .map(|i| format!("1:hl-perps:0:{}", 1_000 + i))
            .collect();
        assert_eq!(ids, want);
    }

    #[test]
    fn cursor_survives_an_insert() {
        let first = ctx(MarketDataSnapshot::from_parts(parts(600)));
        let page1 = markets_page(&first, &format!("{MARKETS}?venue={BULK}"));
        let next = page1["links"]["next"].as_str().unwrap().to_owned();
        // An instrument sorting before the cursor arrives between the two requests.
        let mut p = parts(600);
        let mut early = p.entries.last().unwrap().clone();
        early.key.3 = 999;
        early.symbol = Arc::from("EARLY");
        p.entries.push(early);
        let second = ctx(MarketDataSnapshot::from_parts(p));
        let page2 = markets_page(&second, next.strip_prefix(BASE).unwrap());
        let ids = page_ids(&page2);
        assert_eq!(ids.len(), 100);
        assert_eq!(ids[0], "1:hl-perps:0:1500");
        assert_eq!(page2["total"], 601);
    }

    /// Each well-formed cursor would be its own cache key holding a full page, so only one the venue
    /// lists pages, and any other is refused uncached.
    #[test]
    fn only_a_listed_cursor_pages() {
        let c = ctx(MarketDataSnapshot::from_parts(parts(600)));
        let listed = markets_page(
            &c,
            &format!("{MARKETS}?venue={BULK}&cursor=1:hl-perps:0:1499"),
        );
        assert_eq!(page_ids(&listed)[0], "1:hl-perps:0:1500");
        for cursor in [
            "1:hl-perps:0:999999",
            "1:hl-perps:0:1",
            "1:hl-perps:7:1499",
            "1:hl-spot:0:1499",
            "2:hl-perps:0:1499",
        ] {
            let r = route(&get(&format!("{MARKETS}?venue={BULK}&cursor={cursor}")), &c);
            let b = problem(&r, 400, "invalid-parameter");
            assert_eq!(b["parameter"], "cursor", "{cursor}");
            let markets = b["links"]["markets"].as_str().unwrap();
            assert_eq!(markets, format!("{BASE}{MARKETS}?venue={BULK}"), "{cursor}");
            assert_eq!(follow(&c, markets).status, 200);
            assert_eq!(header(&r, "cache-control"), Some("no-store"), "{cursor}");
        }
        // Another venue's entry is not this venue's cursor.
        let r = route(
            &get(&format!(
                "{MARKETS}?venue={}&cursor=1:hl-perps:0:1000",
                testing::VENUE
            )),
            &c,
        );
        problem(&r, 400, "invalid-parameter");
    }

    #[test]
    fn markets_complete_follows_venue_lists_complete() {
        let c = ctx(snapshot());
        for (venue, complete) in [(testing::VENUE, true), (testing::FILLING_VENUE, false)] {
            let req = get(&format!("{MARKETS}?venue={venue}"));
            let Outcome::Markets(b, flag) = markets(&req, &c) else {
                panic!("{venue} is served");
            };
            assert_eq!(flag, complete);
            assert_eq!(b["complete"], complete);
        }
    }

    #[test]
    fn markets_quote_links_resolve() {
        let c = ctx(snapshot());
        let b = markets_page(&c, &format!("{MARKETS}?venue={}", testing::VENUE));
        for m in b["markets"].as_array().unwrap() {
            let link = m["links"]["quote"].as_str().unwrap();
            // An ambiguous symbol is linked by id, so every link answers what its id does.
            let id = m["instrument"]["id"].as_str().unwrap();
            assert_eq!(follow(&c, link), by_id(&c, testing::VENUE, id), "{link}");
        }
    }

    #[test]
    fn client_does_not_change_the_response() {
        let c = ctx(snapshot());
        let long = "c".repeat(200);
        for base in [
            format!("{QUOTE}?venue=hyperliquid&symbol=BTC"),
            format!("{QUOTE}?venue=hyperliquid&symbol=NOPE"),
            format!("{QUOTE}?venue=Hyperliquid&symbol=BTC"),
            format!("{QUOTE}?venue=hyperliquid&symbol=DUP"),
            format!("{MARKETS}?venue=hyperliquid"),
        ] {
            let want = route(&get(&base), &c);
            for extra in [
                "client=x".to_string(),
                "client=".into(),
                "client=&client=".into(),
                format!("client={long}"),
                "%63lient=x".into(),
            ] {
                assert_eq!(
                    route(&get(&format!("{base}&{extra}")), &c),
                    want,
                    "{base} {extra}"
                );
            }
        }
    }

    #[test]
    fn request_headers_do_not_change_links() {
        let c = ctx(snapshot());
        let target = format!("{QUOTE}?venue=hyperliquid&symbol=BTC");
        let want = route(&get(&target), &c);
        let mut forged = get(&target);
        forged.headers = vec![
            ("Host".into(), "evil.example".into()),
            ("X-Forwarded-Host".into(), "evil.example".into()),
            ("X-Forwarded-Proto".into(), "http".into()),
        ];
        assert_eq!(route(&forged, &c), want);
        assert!(!String::from_utf8_lossy(&want.body).contains("evil"));
    }

    #[test]
    fn no_docs_url_gives_about_blank_and_no_docs_link() {
        let mut c = ctx(snapshot());
        c.config = Arc::new(RouteConfig {
            links: Links {
                docs: None,
                ..links()
            },
            ..RouteConfig::default()
        });
        let b = problem(
            &quote_of(&c, testing::VENUE, "NOPE"),
            404,
            "unknown-instrument",
        );
        assert_eq!(b["type"], "about:blank");
        assert_eq!(b["title"], "Not Found");
        let q = body(&quote_of(&c, testing::VENUE, testing::FRESH));
        assert!(q["links"].get("docs").is_none());
    }

    #[test]
    fn the_unmodified_fixture_answers_too() {
        let c = ctx(fixture());
        assert_eq!(quote_of(&c, testing::VENUE, testing::FRESH).status, 200);
    }

    #[test]
    fn an_encoded_value_redirects_to_the_canonical_url() {
        let c = ctx(snapshot());
        for (target, want) in [
            (
                format!("{QUOTE}?venue=hyperliquid&symbol=%42TC"),
                format!("{BASE}{QUOTE}?venue=hyperliquid&symbol=BTC"),
            ),
            (
                format!("{QUOTE}?venue=%68yperliquid&id=1%3Ahl-perps%3A0%3A1&client=x"),
                format!("{BASE}{QUOTE}?venue=hyperliquid&id=1:hl-perps:0:1"),
            ),
            // Redirected before the lookup: the canonical URL answers the 404 once.
            (
                format!("{QUOTE}?venue=hyperliquid&symbol=xyz%3ANOPE"),
                format!("{BASE}{QUOTE}?venue=hyperliquid&symbol=xyz:NOPE"),
            ),
            (
                format!("{MARKETS}?venue=hyperliquid&cursor=1%3Ahl-perps%3A0%3A1"),
                format!("{BASE}{MARKETS}?venue=hyperliquid&cursor=1:hl-perps:0:1"),
            ),
        ] {
            let r = route(&get(&target), &c);
            assert_eq!(r.status, 308, "{target}");
            assert_eq!(header(&r, "location"), Some(want.as_str()), "{target}");
            assert_eq!(
                header(&r, "cache-control"),
                Some(cache_control(CachePolicy::Negative))
            );
            assert_eq!(
                std::str::from_utf8(&r.body).unwrap(),
                format!("Moved to {want}\n"),
                "{target}"
            );
            // The location answers directly.
            assert_ne!(follow(&c, &want).status, 308);
        }
    }

    #[test]
    fn an_encoded_request_that_fails_a_rule_is_not_redirected() {
        let c = ctx(snapshot());
        for (target, status, code) in [
            (
                format!("{QUOTE}?venue=hyperliquid&symbol=A%20B"),
                400,
                "invalid-parameter",
            ),
            (
                format!("{QUOTE}?%73ymbol=BTC&venue=hyperliquid"),
                400,
                "unknown-parameter",
            ),
            (
                format!("{QUOTE}?venue=hyperliquid&symbol=%42TC&x=1"),
                400,
                "unknown-parameter",
            ),
            (
                format!("{QUOTE}?venue=%48yperliquid&symbol=BTC"),
                400,
                "invalid-venue",
            ),
            (
                format!("{QUOTE}?venue=nonesuc%68&symbol=BTC"),
                404,
                "unknown-venue",
            ),
            (
                format!("{MARKETS}?venue=hyperliquid&cursor=1%3Ahl-perps%3A0%3A999"),
                400,
                "invalid-parameter",
            ),
        ] {
            problem(&route(&get(&target), &c), status, code);
        }
        // A host that is not ready answers that first.
        let mut down = parts(0);
        down.host.dz_connected = false;
        let c = ctx(MarketDataSnapshot::from_parts(down));
        let r = route(&get(&format!("{QUOTE}?venue=hyperliquid&symbol=%42TC")), &c);
        problem(&r, 503, "not-ready");
    }

    #[test]
    fn invalid_parameter_says_why_and_lists_the_keys() {
        let c = ctx(snapshot());
        let long = "A".repeat(129);
        for (target, words) in [
            (format!("{QUOTE}?symbol=BTC"), "required"),
            (format!("{QUOTE}?venue=hyperliquid&symbol="), "empty"),
            (
                format!("{QUOTE}?venue=hyperliquid&symbol={long}"),
                "longer than",
            ),
            (
                format!("{QUOTE}?venue=hyperliquid&&symbol=BTC"),
                "empty segment",
            ),
            (
                format!("{QUOTE}?venue=hyperliquid&symbol=A%20B"),
                "percent-decoded",
            ),
            (
                format!("{QUOTE}?venue=hyperliquid&id=01:hl-perps:0:1"),
                "<source_id>:<category>:<channel>:<instrument_id>",
            ),
            (
                format!("{MARKETS}?venue=hyperliquid&cursor=1:HL:0:1"),
                "<source_id>:<category>:<channel>:<instrument_id>",
            ),
            (
                format!("{MARKETS}?venue=hyperliquid&cursor=1:hl-perps:0:999"),
                "names no instrument",
            ),
        ] {
            let b = problem(&route(&get(&target), &c), 400, "invalid-parameter");
            let detail = b["detail"].as_str().unwrap();
            assert!(detail.contains(words), "{target}: {detail}");
        }
        for (target, allowed) in [
            (
                format!("{QUOTE}?venue=hyperliquid&x=1"),
                json!(["venue", "symbol", "id"]),
            ),
            (
                format!("{QUOTE}?venue=hyperliquid"),
                json!(["venue", "symbol", "id"]),
            ),
            (
                format!("{MARKETS}?venue=hyperliquid&symbol=x"),
                json!(["venue", "cursor"]),
            ),
        ] {
            assert_eq!(
                body(&route(&get(&target), &c))["allowed"],
                allowed,
                "{target}"
            );
        }
        let b = body(&quote_of(&c, "Hyperliquid", "BTC"));
        assert!(b.get("allowed").is_none(), "a venue problem lists venues");
        let too_long = ParamError::invalid("symbol", Invalid::TooLong, &[]);
        let bytes = format!("{} bytes", crate::market_data::params::MAX_VALUE_BYTES);
        assert!(refusal_detail(&too_long).contains(&bytes));
    }

    #[test]
    fn unknown_instrument_links_the_markets_and_hints_the_nearest_names() {
        let c = ctx(snapshot());
        let b = problem(
            &quote_of(&c, testing::VENUE, "btx"),
            404,
            "unknown-instrument",
        );
        assert_eq!(
            b["links"]["markets"],
            format!("{BASE}{MARKETS}?venue=hyperliquid")
        );
        let hints = b["hints"].as_array().unwrap();
        assert_eq!(hints[0]["symbol"], "BTC");
        // Every hint resolves, a shared symbol by id.
        let dup = body(&quote_of(&c, testing::VENUE, "DUQ"));
        let dup = dup["hints"].as_array().unwrap();
        assert_eq!(dup.iter().filter(|h| h["symbol"] == "DUP").count(), 2);
        for h in hints.iter().chain(dup) {
            let r = follow(&c, h["links"]["quote"].as_str().unwrap());
            assert!(matches!(r.status, 200 | 503), "{h}");
        }
        assert!(!b["detail"].as_str().unwrap().contains("btx"));
        // By id there is no name to be near, but the list is still linked.
        let b = problem(
            &by_id(&c, testing::VENUE, "1:hl-perps:0:999"),
            404,
            "unknown-instrument",
        );
        assert_eq!(b["hints"], json!([]));
        assert!(b["links"]["markets"].is_string());
    }
}
