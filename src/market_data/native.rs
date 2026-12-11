//! The native market-data format: instrument ids, freshness, and the quote, markets and
//! ambiguous-instrument bodies, as pure functions over plain values.
//!
//! Nothing here reads a store or takes a lock: the caller hands in what one instrument (or one
//! page) holds and gets JSON back. A field with no source is `null` or left out, never `0`.
//! Prices and sizes are decimal strings at the exponent the value was published with (the
//! instrument's, where the value carries no wire integers); times are RFC 3339 UTC with
//! nanoseconds.

use std::{fmt::Write as _, sync::Arc};

use serde::Serialize;
use serde_json::{json, Map, Value};

use super::response::{Freshness as Status, Problem, ProblemKind};
use crate::{
    ingest::{
        quote_map::{Bbo, QuoteSource, TradeEntry},
        registry::is_category,
    },
    model::{QuoteWire, Side, TradeWire},
};

/// One catalog entry named by its full key, `<source_id>:<category>:<channel>:<instrument_id>`.
/// The category is part of it because one Source ID can carry several universes whose
/// `(channel, instrument_id)` pairs and symbols collide.
/// Ordered field by field, which is key order with each number compared as a number.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct NativeId {
    pub source_id: u16,
    pub category: Arc<str>,
    pub channel: u8,
    pub instrument_id: u32,
}

impl NativeId {
    pub fn render(&self) -> String {
        format!(
            "{}:{}:{}:{}",
            self.source_id, self.category, self.channel, self.instrument_id
        )
    }

    /// Accepts only the canonical spelling, so `parse(s).map(|i| i.render()) == Some(s)`: every
    /// other spelling of one id would be its own cache key and its own origin build.
    pub fn parse(s: &str) -> Option<NativeId> {
        let mut parts = s.split(':');
        let (source_id, category, channel, instrument_id) =
            (parts.next()?, parts.next()?, parts.next()?, parts.next()?);
        if parts.next().is_some() || !is_category(category) {
            return None;
        }
        Some(NativeId {
            source_id: canonical_number(source_id)?,
            category: category.into(),
            channel: canonical_number(channel)?,
            instrument_id: canonical_number(instrument_id)?,
        })
    }
}

/// Plain ASCII decimal with no sign and no leading zero but `0` itself, within `T`. The digit
/// check comes first because `str::parse` accepts a leading `+`.
fn canonical_number<T: std::str::FromStr>(s: &str) -> Option<T> {
    let digits = !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
    if !digits || (s.len() > 1 && s.starts_with('0')) {
        return None;
    }
    s.parse().ok()
}

/// What the format needs to know about one instrument. The quote currency and asset class are
/// the operator's, from the allowlist, passed through as written.
#[derive(Debug, Clone)]
pub struct InstrumentView {
    pub id: NativeId,
    pub symbol: Arc<str>,
    pub quote_currency: Arc<str>,
    pub asset_class: Option<Arc<str>>,
    pub price_exponent: i8,
    pub qty_exponent: i8,
}

#[derive(Serialize)]
struct InstrumentJson<'a> {
    id: String,
    symbol: &'a str,
    category: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    asset_class: Option<&'a str>,
    quote_currency: &'a str,
}

impl InstrumentView {
    fn to_json(&self) -> Value {
        json!(InstrumentJson {
            id: self.id.render(),
            symbol: &self.symbol,
            category: &self.id.category,
            asset_class: self.asset_class.as_deref(),
            quote_currency: &self.quote_currency,
        })
    }
}

fn status_str(s: Status) -> &'static str {
    match s {
        Status::Live => "live",
        Status::Stale => "stale",
        Status::FeedDown => "feed_down",
        Status::Halted => "halted",
    }
}

/// One response's freshness verdict and the values it was judged from, so a caller with its own
/// clock can judge it again.
/// Built only through [`FreshnessReport::of`], so no status skips its precedence.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FreshnessReport {
    status: Status,
    /// The channel's last confirmation of life, `0` if never.
    live_at_ns: u64,
    threshold_ms: u32,
    /// The request time the status was judged at.
    built_at_ns: u64,
}

impl FreshnessReport {
    /// The status is [`Status::of`]'s; staleness never comes from `as_of` alone.
    pub fn of(
        halted: bool,
        receiver_up: bool,
        confirmed: bool,
        live_at_ns: u64,
        threshold_ms: u32,
        now_ns: u64,
    ) -> Self {
        FreshnessReport {
            status: Status::of(halted, receiver_up, confirmed),
            live_at_ns,
            threshold_ms,
            built_at_ns: now_ns,
        }
    }

    pub fn status(&self) -> Status {
        self.status
    }

    fn to_json(self) -> Value {
        json!({
            "status": status_str(self.status),
            "live_at": opt_time(self.live_at_ns),
            "threshold_ms": self.threshold_ms,
            "built_at": rfc3339_ns(self.built_at_ns),
        })
    }
}

/// `value` as a fixed-point decimal string at `exponent`'s precision, never scientific notation.
/// `value` must be finite: `NaN` and the infinities have no decimal form. Decoded wire values
/// always are, being integers scaled by a power of ten.
pub fn decimal(value: f64, exponent: i8) -> String {
    debug_assert!(value.is_finite(), "decimal({value}) has no decimal form");
    // `unsigned_abs`, not negation: an exponent of `i8::MIN` comes off the wire unchecked.
    let decimals = exponent.min(0).unsigned_abs() as usize;
    format!("{value:.decimals$}")
}

/// `mantissa x 10^exponent` as a fixed-point decimal string at `exponent`'s precision, by integer
/// arithmetic: exact at any number of significant digits, where [`decimal`]'s `f64` rounds past
/// about 15. Formats every value `decimal` renders exactly the same way, so trailing zeros are kept:
/// the string carries the instrument's declared precision.
pub fn wire_decimal(mantissa: i128, exponent: i8) -> String {
    if exponent >= 0 {
        return match mantissa {
            0 => "0".into(),
            m => format!("{m}{}", "0".repeat(exponent.unsigned_abs().into())),
        };
    }
    let dp = usize::from(exponent.unsigned_abs());
    let digits = format!("{:0>width$}", mantissa.unsigned_abs(), width = dp + 1);
    let (int, frac) = digits.split_at(digits.len() - dp);
    let sign = if mantissa < 0 { "-" } else { "" };
    format!("{sign}{int}.{frac}")
}

/// Nanoseconds since the Unix epoch as RFC 3339 UTC, always with nine fractional digits.
pub fn rfc3339_ns(ns: u64) -> String {
    let secs = ns / 1_000_000_000;
    let (days, rem) = (secs / 86_400, secs % 86_400);
    let (y, m, d) = civil_from_days(days as i64);
    format!(
        "{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}.{:09}Z",
        rem / 3600,
        rem % 3600 / 60,
        rem % 60,
        ns % 1_000_000_000
    )
}

/// A time whose `0` means the source gave none.
fn opt_time(ns: u64) -> Option<String> {
    (ns != 0).then(|| rfc3339_ns(ns))
}

/// Days since 1970-01-01 to a proleptic Gregorian date (H. Hinnant's `civil_from_days`).
pub(crate) fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    let y = yoe + era * 400 + i64::from(m <= 2);
    (y, m, d)
}

/// The URLs the bodies link to, all from configuration and never from the request, so a response
/// depends on nothing a caller can vary outside the cache key.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Links {
    /// The public base URL, e.g. `https://host`.
    pub base: Arc<str>,
    /// The docs page; `None` while it is not published.
    pub docs: Option<Arc<str>>,
    /// `attribution.url`.
    pub attribution: Arc<str>,
}

impl Links {
    pub fn quote_by_id(&self, venue: &str, id: &NativeId) -> String {
        self.url("quote", &[("venue", venue), ("id", &id.render())])
    }

    pub fn quote_by_symbol(&self, venue: &str, symbol: &str) -> String {
        self.url("quote", &[("venue", venue), ("symbol", symbol)])
    }

    /// A markets page: the first with no cursor, else the page after `cursor`.
    pub fn markets(&self, venue: &str, cursor: Option<&NativeId>) -> String {
        match cursor {
            None => self.url("markets", &[("venue", venue)]),
            Some(c) => self.url("markets", &[("venue", venue), ("cursor", &c.render())]),
        }
    }

    fn url(&self, route: &str, params: &[(&str, &str)]) -> String {
        let mut url = format!("{}/v1/{route}", self.base.trim_end_matches('/'));
        for (i, (k, v)) in params.iter().enumerate() {
            url.push(if i == 0 { '?' } else { '&' });
            url.push_str(k);
            url.push('=');
            percent_encode(v, &mut url);
        }
        url
    }

    fn attribution_json(&self, venue: &str) -> Value {
        json!({ "venue": venue, "source": "DoubleZero", "url": &*self.attribution })
    }

    fn with_docs(&self, mut links: Map<String, Value>) -> Value {
        if let Some(docs) = &self.docs {
            links.insert("docs".into(), json!(&**docs));
        }
        Value::Object(links)
    }
}

/// Whether a configured URL can be linked as given: an absolute `https` URL naming a host, with no
/// credentials, query or fragment, in URI characters only. The links append their own path and
/// query to it, and a body built from it is shared by every caller of a URL.
pub fn check_url(url: &str) -> Result<(), &'static str> {
    const WHY: &str =
        "it must be an absolute https:// URL with a host, and no credentials, query, \
                       fragment, space or other character a URL cannot hold";
    let rest = url.strip_prefix("https://").ok_or(WHY)?;
    let host = rest.split('/').next().unwrap_or_default();
    // `?`, `#` and `@` are outside the set, which refuses a query, a fragment and credentials.
    // `'`, `(` and `)` are refused too: a URL is also a Markdown link target in `/llms.txt`.
    let uri_char = |b: u8| b.is_ascii_alphanumeric() || b"-._~:/[]!$&*+,;=%".contains(&b);
    if host.is_empty() || host.starts_with(':') || !url.bytes().all(uri_char) {
        return Err(WHY);
    }
    // The character set cannot judge a port or a bracketed host.
    match reqwest::Url::parse(url) {
        Ok(u) if u.host().is_some() => Ok(()),
        _ => Err(WHY),
    }
}

/// [`check_url`], plus no path but `/`: the API is served from the host root, and the OpenAPI
/// `servers` entry and the `/llms.txt` links are the base plus a root path, so a base under a path
/// would send a client to URLs the server does not answer.
pub fn check_base_url(url: &str) -> Result<(), &'static str> {
    check_url(url)?;
    match reqwest::Url::parse(url) {
        Ok(u) if u.path() == "/" => Ok(()),
        _ => Err("it must be the host root, with no path but `/`: the API is served from `/`"),
    }
}

/// Every byte outside RFC 3986's unreserved set, `:` and `/` as `%XX`. `:` and `/` stay raw because
/// the routes redirect an encoded value to this spelling, and both are legal in a query.
///
/// A link is valid only while this leaves every character a `Clean` symbol may hold
/// ([`crate::symbol::verdict`]) raw: one encoded byte and the route refuses the link. Widening that
/// set means widening this one; `every_clean_symbol_character_is_left_raw` fails until both agree.
fn percent_encode(s: &str, out: &mut String) {
    for b in s.bytes() {
        if super::params::link_safe(b) {
            out.push(b as char);
        } else {
            let _ = write!(out, "%{b:02X}");
        }
    }
}

fn source_name(s: QuoteSource) -> &'static str {
    match s {
        QuoteSource::Tob => "top_of_book",
        QuoteSource::Mbp => "market_by_price",
        QuoteSource::Mbo => "market_by_order",
    }
}

/// The `GET /v1/quote` body. `quote` is the chosen source's best bid and ask paired with that
/// source's venue time (`0` when the feed gave none), so the time cannot come from another source.
pub fn quote_body(
    venue: &str,
    inst: &InstrumentView,
    quote: Option<(&Bbo, u64)>,
    trade: Option<&TradeEntry>,
    freshness: &FreshnessReport,
    links: &Links,
) -> Value {
    // A side with size has a non-zero wire size from every input that carries the integers, so a
    // zero one means there are none. Not `== QuoteWire::default()`: the public inputs set `channel`.
    let level =
        |side: Option<(f64, f64)>, wire: Option<&QuoteWire>, raw: fn(&QuoteWire) -> (i64, u64)| {
            side.map(|(price, size)| {
                let exact = wire.map(|w| (w, raw(w))).filter(|(_, (_, qty))| *qty != 0);
                let (price, size) = match exact {
                    Some((w, (p, q))) => (
                        wire_decimal(p.into(), w.price_exponent),
                        wire_decimal(q.into(), w.qty_exponent),
                    ),
                    None => (
                        decimal(price, inst.price_exponent),
                        decimal(size, inst.qty_exponent),
                    ),
                };
                json!({ "price": price, "size": size })
            })
        };
    // A value with neither side is no value: nothing to date or attribute.
    let quote = quote.filter(|(q, _)| q.bid.is_some() || q.ask.is_some());
    let quote_json = match quote {
        Some((q, source_ts_ns)) => json!({
            "bid": level(q.bid, q.wire.as_ref(), |w| (w.bid_price, w.bid_qty)),
            "ask": level(q.ask, q.wire.as_ref(), |w| (w.ask_price, w.ask_qty)),
            "as_of": opt_time(q.as_of_ns),
            "source_time": opt_time(source_ts_ns),
            "source": source_name(q.source),
            "empty_reason": (q.bid.is_none() || q.ask.is_none()).then_some("one_sided"),
        }),
        None => json!({
            "bid": null,
            "ask": null,
            "as_of": null,
            "source_time": null,
            "source": null,
            "empty_reason": if freshness.status == Status::Halted { "halted" } else { "no_quote_yet" },
        }),
    };
    let last_trade = trade.map(|t| {
        let w = &t.wire;
        let (price, size) = if *w == TradeWire::default() {
            (
                decimal(t.price, inst.price_exponent),
                decimal(t.size, inst.qty_exponent),
            )
        } else {
            (
                wire_decimal(w.price.into(), w.price_exponent),
                wire_decimal(w.qty.into(), w.qty_exponent),
            )
        };
        json!({
            "price": price,
            "size": size,
            "side": match t.side {
                Side::Buy => Some("buy"),
                Side::Sell => Some("sell"),
                Side::Unknown => None,
            },
            "as_of": opt_time(t.as_of_ns),
            "source_time": opt_time(t.source_ts_ns),
        })
    });
    let mut link_map = Map::new();
    link_map.insert("self".into(), json!(links.quote_by_id(venue, &inst.id)));
    link_map.insert("markets".into(), json!(links.markets(venue, None)));
    json!({
        "venue": venue,
        "instrument": inst.to_json(),
        "quote": quote_json,
        "last_trade": last_trade,
        "freshness": freshness.to_json(),
        "attribution": links.attribution_json(venue),
        "links": links.with_docs(link_map),
    })
}

/// One `GET /v1/markets` entry: price-free by construction, since it holds no value to render.
#[derive(Debug, Clone)]
pub struct MarketView {
    pub instrument: InstrumentView,
    /// The allowlist's retirement date, when the feed is retiring.
    pub retiring_on: Option<Arc<str>>,
    /// Whether no other instrument in the venue shares the symbol, which lets the quote link name
    /// the symbol instead of the id.
    pub symbol_unique: bool,
}

/// The `GET /v1/markets` body for the page after `cursor` (`None` for the first page). `next` is
/// the cursor of the following page, `None` on the last.
pub fn markets_body(
    venue: &str,
    page: &[MarketView],
    cursor: Option<&NativeId>,
    next: Option<&NativeId>,
    total: usize,
    complete: bool,
    links: &Links,
) -> Value {
    let markets: Vec<Value> = page
        .iter()
        .map(|m| {
            let inst = &m.instrument;
            let quote = if m.symbol_unique {
                links.quote_by_symbol(venue, &inst.symbol)
            } else {
                links.quote_by_id(venue, &inst.id)
            };
            let mut entry = json!({ "instrument": inst.to_json(), "links": { "quote": quote } });
            if let Some(date) = &m.retiring_on {
                entry["retiring_on"] = json!(&**date);
            }
            entry
        })
        .collect();
    let mut link_map = Map::new();
    link_map.insert("self".into(), json!(links.markets(venue, cursor)));
    if let Some(next) = next {
        link_map.insert("next".into(), json!(links.markets(venue, Some(next))));
    }
    json!({
        "venue": venue,
        "markets": markets,
        "complete": complete,
        "total": total,
        "attribution": links.attribution_json(venue),
        "links": links.with_docs(link_map),
    })
}

/// The unknown-instrument problem: the venue's markets list to look the name up in, and `hints`,
/// the nearest names (each linked by symbol, or by id where the venue lists the symbol twice).
pub fn unknown_instrument(venue: &str, hints: &[(InstrumentView, bool)], links: &Links) -> Problem {
    let hints: Vec<Value> = hints
        .iter()
        .map(|(h, unique)| {
            let quote = if *unique {
                links.quote_by_symbol(venue, &h.symbol)
            } else {
                links.quote_by_id(venue, &h.id)
            };
            json!({ "symbol": &*h.symbol, "links": { "quote": quote } })
        })
        .collect();
    Problem {
        kind: ProblemKind::UnknownInstrument,
        detail: "No instrument of this venue matches the request; hints lists the nearest names \
                 and links.markets lists them all."
            .into(),
        extensions: vec![
            ("hints", Value::Array(hints)),
            ("links", json!({ "markets": links.markets(venue, None) })),
        ],
    }
}

/// The most candidates an ambiguous-symbol problem lists. The catalog is fed from an unauthenticated
/// wire, so the number of instruments one symbol names is not bounded by anything a venue does, and
/// this body is public and cached.
pub const MAX_CANDIDATES: usize = 16;

/// The ambiguous-symbol problem: the first [`MAX_CANDIDATES`] candidates in key order, each with a
/// quote link by its own id, how many there are in all, and the attribution.
pub fn ambiguous_instrument(venue: &str, candidates: &[InstrumentView], links: &Links) -> Problem {
    debug_assert!(
        candidates.len() >= 2,
        "a 409 needs two candidates to choose between"
    );
    let total = candidates.len();
    let mut sorted: Vec<&InstrumentView> = candidates.iter().collect();
    // Only the listed ones are sorted, so a symbol named many times costs a linear pass.
    if total > MAX_CANDIDATES {
        sorted.select_nth_unstable_by(MAX_CANDIDATES, |a, b| a.id.cmp(&b.id));
        sorted.truncate(MAX_CANDIDATES);
    }
    sorted.sort_by(|a, b| a.id.cmp(&b.id));
    let candidates: Vec<Value> = sorted
        .into_iter()
        .map(|c| {
            json!({
                "instrument": c.to_json(),
                "links": { "quote": links.quote_by_id(venue, &c.id) },
            })
        })
        .collect();
    Problem {
        kind: ProblemKind::AmbiguousInstrument,
        detail: "The symbol names more than one instrument; request one by id.".into(),
        extensions: vec![
            ("candidates", Value::Array(candidates)),
            ("candidates_total", json!(total)),
            ("attribution", links.attribution_json(venue)),
        ],
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn id(source_id: u16, category: &str, channel: u8, instrument_id: u32) -> NativeId {
        NativeId {
            source_id,
            category: category.into(),
            channel,
            instrument_id,
        }
    }

    fn inst(symbol: &str, instrument_id: u32) -> InstrumentView {
        InstrumentView {
            id: id(1, "hl-perps", 0, instrument_id),
            symbol: symbol.into(),
            quote_currency: "USDC".into(),
            asset_class: Some("perpetual_future".into()),
            price_exponent: -1,
            qty_exponent: -2,
        }
    }

    fn links() -> Links {
        Links {
            base: "https://md.example".into(),
            docs: Some("https://docs.example/md/".into()),
            attribution: "https://doublezero.xyz".into(),
        }
    }

    fn live() -> FreshnessReport {
        FreshnessReport::of(false, true, true, 2_000, 5_000, 3_000)
    }

    fn bbo(bid: Option<(f64, f64)>, ask: Option<(f64, f64)>) -> Bbo {
        Bbo {
            bid,
            ask,
            source: QuoteSource::Tob,
            as_of_ns: 1_795_010_587_120_451_022,
            wire: None,
        }
    }

    fn trade(side: Side) -> TradeEntry {
        TradeEntry {
            price: 97012.0,
            size: 0.01,
            side,
            trade_id: 7,
            source_ts_ns: 1_795_010_586_900_000_000,
            as_of_ns: 1_795_010_586_902_114_377,
            wire: TradeWire::default(),
        }
    }

    #[test]
    fn native_id_round_trips() {
        let i = id(1, "hl-perps", 0, 3);
        assert_eq!(i.render(), "1:hl-perps:0:3");
        assert_eq!(NativeId::parse("1:hl-perps:0:3"), Some(i));
        let max = id(u16::MAX, "a-0", u8::MAX, u32::MAX);
        assert_eq!(NativeId::parse(&max.render()), Some(max));
    }

    #[test]
    fn native_id_accepts_only_canonical() {
        for bad in [
            "1:hl-perps:0",
            "1:hl-perps:0:3:4",
            "+1:hl-perps:0:3",
            "1:hl-perps:0:+3",
            "1:hl-perps:0:03",
            "1:hl-perps:00:3",
            "1:hl-perps:-0:3",
            "1:hl-perps:0: 3",
            "1:hl-perps:0:3 ",
            "1:hl-perps:256:3",
            "65536:hl-perps:0:3",
            "1:hl-perps:0:4294967296",
            "1::0:3",
            "1:HL-perps:0:3",
            "1:hl_perps:0:3",
            "1:hl-perps::3",
            "",
            ":::",
            "1:hl-perps:0:٣",
        ] {
            assert_eq!(NativeId::parse(bad), None, "{bad:?}");
        }
        for good in [
            "0:a:0:0",
            "1:hl-perps:0:3",
            "65535:xyz-perps:255:4294967295",
        ] {
            let parsed = NativeId::parse(good).expect(good);
            assert_eq!(parsed.render(), good);
        }
    }

    #[test]
    fn every_registry_category_is_id_safe() {
        let doc: Value = serde_json::from_str(include_str!("../ingest/registry.json")).unwrap();
        let feeds = doc["feeds"].as_array().unwrap();
        assert!(!feeds.is_empty());
        for feed in feeds {
            let category = feed["category"].as_str().unwrap();
            assert!(is_category(category), "{category:?}");
        }
    }

    #[test]
    fn stale_when_not_confirmed() {
        // The verdict follows the channel's confirmation, whatever the value's own age.
        let f = FreshnessReport::of(false, true, true, 9, 5_000, 10);
        assert_eq!(f.status(), Status::Live);
        let f = FreshnessReport::of(false, true, false, 9, 5_000, 10);
        assert_eq!(f.status(), Status::Stale);
        let f = FreshnessReport::of(false, true, false, 0, 5_000, 10);
        assert_eq!(f.status(), Status::Stale);
        assert_eq!(f.to_json()["live_at"], Value::Null);
        assert_eq!(f.to_json()["status"], "stale");
        assert_eq!(f.built_at_ns, 10);
    }

    #[test]
    fn freshness_json_fields() {
        let f = FreshnessReport::of(false, false, true, 1_000_000_001, 5_000, 2_000_000_000);
        assert_eq!(
            f.to_json(),
            json!({
                "status": "feed_down",
                "live_at": "1970-01-01T00:00:01.000000001Z",
                "threshold_ms": 5000,
                "built_at": "1970-01-01T00:00:02.000000000Z",
            })
        );
    }

    #[test]
    fn decimal_is_never_scientific() {
        assert_eq!(decimal(1e-9, -9), "0.000000001");
        assert_eq!(decimal(1e12, -2), "1000000000000.00");
        assert_eq!(decimal(1e21, 0), "1000000000000000000000");
        assert_eq!(decimal(97012.0, -1), "97012.0");
        assert_eq!(decimal(5.0, 2), "5");
        assert_eq!(decimal(1.0, i8::MIN), format!("1.{}", "0".repeat(128)));
    }

    /// Past about 15 significant digits an `f64` cannot hold the value, so its last digit is wrong.
    #[test]
    fn wire_decimal_is_exact_past_f64() {
        let scaled = |m: i64, e: i8| crate::ingest::codec_common::apply_exponent(m, e);
        // 16 and 17 significant digits.
        assert_eq!(wire_decimal(1_234_567_890_123_457, -8), "12345678.90123457");
        assert_eq!(
            wire_decimal(12_345_678_901_234_567, -8),
            "123456789.01234567"
        );
        assert_ne!(
            decimal(scaled(12_345_678_901_234_567, -8), -8),
            "123456789.01234567"
        );
        assert_eq!(wire_decimal(u64::MAX.into(), -8), "184467440737.09551615");
        assert_eq!(wire_decimal(i64::MIN.into(), -2), "-92233720368547758.08");
    }

    #[test]
    fn wire_decimal_exponent_extremes() {
        assert_eq!(wire_decimal(1, i8::MIN), format!("0.{}1", "0".repeat(127)));
        assert_eq!(wire_decimal(1, i8::MAX), format!("1{}", "0".repeat(127)));
        assert_eq!(wire_decimal(0, i8::MIN), format!("0.{}", "0".repeat(128)));
        assert_eq!(wire_decimal(0, i8::MAX), "0");
    }

    /// The wire's prices are signed, so a negative value renders with its sign.
    #[test]
    fn wire_decimal_zero_and_negative() {
        assert_eq!(wire_decimal(0, -3), "0.000");
        assert_eq!(wire_decimal(0, 0), "0");
        assert_eq!(wire_decimal(-15, -1), "-1.5");
        assert_eq!(wire_decimal(-5, -3), "-0.005");
        assert_eq!(wire_decimal(-12, 2), "-1200");
    }

    /// Wherever the `f64` holds the value exactly, the two renderers agree, so switching a field to
    /// the wire integers changes no output it already rendered correctly.
    #[test]
    fn wire_decimal_matches_decimal_where_f64_is_exact() {
        let scaled = |m: i64, e: i8| crate::ingest::codec_common::apply_exponent(m, e);
        // The largest value in the Hyperliquid market-by-order capture: 15 digits at -8.
        assert_eq!(wire_decimal(111_013_600_000_000, -8), "1110136.00000000");
        for m in [
            0,
            1,
            5,
            9,
            10,
            182,
            970_120,
            -15,
            123_456_789,
            111_013_600_000_000,
        ] {
            for e in -12..=4 {
                assert_eq!(
                    wire_decimal(m.into(), e),
                    decimal(scaled(m, e), e),
                    "{m}e{e}"
                );
            }
        }
    }

    #[test]
    fn quote_body_renders_the_wire_integers() {
        let mut q = bbo(Some((0.0, 1.0)), Some((0.0, 2.0)));
        q.wire = Some(QuoteWire {
            channel: 0,
            bid_price: 12_345_678_901_234_567,
            bid_qty: 100,
            ask_price: 12_345_678_901_234_568,
            ask_qty: 200,
            price_exponent: -8,
            qty_exponent: -2,
        });
        let mut t = trade(Side::Buy);
        t.wire = TradeWire {
            price: 1_234_567_890_123_457,
            qty: 1,
            price_exponent: -8,
            qty_exponent: -2,
        };
        let body = quote_body(
            "hyperliquid",
            &inst("BTC", 3),
            Some((&q, 0)),
            Some(&t),
            &live(),
            &links(),
        );
        assert_eq!(
            body["quote"]["bid"],
            json!({ "price": "123456789.01234567", "size": "1.00" })
        );
        assert_eq!(
            body["quote"]["ask"],
            json!({ "price": "123456789.01234568", "size": "2.00" })
        );
        assert_eq!(body["last_trade"]["price"], "12345678.90123457");
        assert_eq!(body["last_trade"]["size"], "0.01");
    }

    /// A side whose wire size is zero, or a trade with no wire integers at all, came from an input
    /// that has none, and renders from the scaled values at the instrument's exponent.
    #[test]
    fn quote_body_without_wire_integers_renders_the_scaled_values() {
        let mut q = bbo(Some((97012.0, 1.82)), None);
        q.wire = Some(QuoteWire::default());
        let body = quote_body(
            "hyperliquid",
            &inst("BTC", 3),
            Some((&q, 0)),
            Some(&trade(Side::Buy)),
            &live(),
            &links(),
        );
        assert_eq!(
            body["quote"]["bid"],
            json!({ "price": "97012.0", "size": "1.82" })
        );
        assert_eq!(body["last_trade"]["price"], "97012.0");
    }

    #[test]
    fn rfc3339_known_instants() {
        assert_eq!(rfc3339_ns(0), "1970-01-01T00:00:00.000000000Z");
        assert_eq!(
            rfc3339_ns(1_709_210_096_123_456_789),
            "2024-02-29T12:34:56.123456789Z"
        );
        assert_eq!(
            rfc3339_ns(951_868_800_000_000_000),
            "2000-03-01T00:00:00.000000000Z"
        );
        assert_eq!(
            rfc3339_ns(1_795_010_587_120_451_022),
            "2026-11-18T14:03:07.120451022Z"
        );
        assert_eq!(rfc3339_ns(u64::MAX), "2554-07-21T23:34:33.709551615Z");
    }

    #[test]
    fn quote_body_two_sided() {
        let q = bbo(Some((97012.0, 1.82)), Some((97013.0, 0.4)));
        let t = trade(Side::Sell);
        let body = quote_body(
            "hyperliquid",
            &inst("BTC", 3),
            Some((&q, 1_795_010_587_118_000_000)),
            Some(&t),
            &live(),
            &links(),
        );
        assert_eq!(
            body,
            json!({
                "venue": "hyperliquid",
                "instrument": {
                    "id": "1:hl-perps:0:3",
                    "symbol": "BTC",
                    "category": "hl-perps",
                    "asset_class": "perpetual_future",
                    "quote_currency": "USDC",
                },
                "quote": {
                    "bid": { "price": "97012.0", "size": "1.82" },
                    "ask": { "price": "97013.0", "size": "0.40" },
                    "as_of": "2026-11-18T14:03:07.120451022Z",
                    "source_time": "2026-11-18T14:03:07.118000000Z",
                    "source": "top_of_book",
                    "empty_reason": null,
                },
                "last_trade": {
                    "price": "97012.0",
                    "size": "0.01",
                    "side": "sell",
                    "as_of": "2026-11-18T14:03:06.902114377Z",
                    "source_time": "2026-11-18T14:03:06.900000000Z",
                },
                "freshness": {
                    "status": "live",
                    "live_at": "1970-01-01T00:00:00.000002000Z",
                    "threshold_ms": 5000,
                    "built_at": "1970-01-01T00:00:00.000003000Z",
                },
                "attribution": {
                    "venue": "hyperliquid",
                    "source": "DoubleZero",
                    "url": "https://doublezero.xyz",
                },
                "links": {
                    "self": "https://md.example/v1/quote?venue=hyperliquid&id=1:hl-perps:0:3",
                    "markets": "https://md.example/v1/markets?venue=hyperliquid",
                    "docs": "https://docs.example/md/",
                },
            })
        );
    }

    #[test]
    fn quote_body_one_sided() {
        let mut q = bbo(None, Some((97013.0, 0.4)));
        q.source = QuoteSource::Mbp;
        let body = quote_body(
            "hyperliquid",
            &inst("BTC", 3),
            Some((&q, 0)),
            None,
            &live(),
            &links(),
        );
        let quote = &body["quote"];
        assert_eq!(quote["bid"], Value::Null);
        assert_eq!(quote["ask"]["price"], "97013.0");
        assert_eq!(quote["as_of"], "2026-11-18T14:03:07.120451022Z");
        assert_eq!(quote["source"], "market_by_price");
        assert_eq!(quote["empty_reason"], "one_sided");
    }

    #[test]
    fn quote_body_no_quote_yet() {
        let stale = FreshnessReport::of(false, true, false, 0, 5_000, 3_000);
        for q in [None, Some(bbo(None, None))] {
            let body = quote_body(
                "hyperliquid",
                &inst("BTC", 3),
                q.as_ref().map(|q| (q, 123)),
                None,
                &stale,
                &links(),
            );
            assert_eq!(
                body["quote"],
                json!({
                    "bid": null, "ask": null, "as_of": null, "source_time": null,
                    "source": null, "empty_reason": "no_quote_yet",
                })
            );
            assert_eq!(body["freshness"]["status"], "stale");
        }
    }

    #[test]
    fn quote_body_halted() {
        let halted = FreshnessReport::of(true, true, true, 2_000, 5_000, 3_000);
        let t = trade(Side::Buy);
        let body = quote_body(
            "hyperliquid",
            &inst("BTC", 3),
            None,
            Some(&t),
            &halted,
            &links(),
        );
        assert_eq!(body["quote"]["empty_reason"], "halted");
        assert_eq!(body["quote"]["bid"], Value::Null);
        assert_eq!(body["last_trade"]["side"], "buy");
        assert_eq!(body["freshness"]["status"], "halted");
        // A halted feed still holding a value keeps it, and its reason describes the value.
        let q = bbo(Some((1.0, 1.0)), Some((2.0, 1.0)));
        let body = quote_body(
            "hyperliquid",
            &inst("BTC", 3),
            Some((&q, 0)),
            None,
            &halted,
            &links(),
        );
        assert_eq!(body["quote"]["empty_reason"], Value::Null);
        assert_eq!(body["quote"]["bid"]["price"], "1.0");
    }

    #[test]
    fn quote_body_venue_time_zero_is_null() {
        let q = bbo(Some((1.0, 1.0)), Some((2.0, 1.0)));
        let mut t = trade(Side::Buy);
        t.source_ts_ns = 0;
        let body = quote_body(
            "hyperliquid",
            &inst("BTC", 3),
            Some((&q, 0)),
            Some(&t),
            &live(),
            &links(),
        );
        assert_eq!(body["quote"]["source_time"], Value::Null);
        assert_eq!(body["last_trade"]["source_time"], Value::Null);
        assert_eq!(
            body["last_trade"]["as_of"],
            "2026-11-18T14:03:06.902114377Z"
        );
    }

    #[test]
    fn trade_with_unknown_side_is_null() {
        let t = trade(Side::Unknown);
        let body = quote_body(
            "hyperliquid",
            &inst("BTC", 3),
            None,
            Some(&t),
            &live(),
            &links(),
        );
        assert_eq!(body["last_trade"]["side"], Value::Null);
        assert_eq!(body["last_trade"]["price"], "97012.0");
    }

    #[test]
    fn no_trade_is_null() {
        let body = quote_body(
            "hyperliquid",
            &inst("BTC", 3),
            None,
            None,
            &live(),
            &links(),
        );
        assert_eq!(body["last_trade"], Value::Null);
    }

    #[test]
    fn asset_class_absent_when_unset() {
        let mut i = inst("BTC", 3);
        i.asset_class = None;
        i.quote_currency = "USDT".into();
        let body = quote_body("hyperliquid", &i, None, None, &live(), &links());
        let instrument = body["instrument"].as_object().unwrap();
        assert!(!instrument.contains_key("asset_class"));
        assert_eq!(instrument["quote_currency"], "USDT");
    }

    #[test]
    fn docs_link_absent_when_unset() {
        let mut l = links();
        l.docs = None;
        let body = quote_body("hyperliquid", &inst("BTC", 3), None, None, &live(), &l);
        assert!(!body["links"].as_object().unwrap().contains_key("docs"));
        let body = markets_body("hyperliquid", &[], None, None, 0, true, &l);
        assert!(!body["links"].as_object().unwrap().contains_key("docs"));
    }

    fn market(symbol: &str, instrument_id: u32, symbol_unique: bool) -> MarketView {
        MarketView {
            instrument: inst(symbol, instrument_id),
            retiring_on: None,
            symbol_unique,
        }
    }

    fn keys(v: &Value, out: &mut Vec<String>) {
        match v {
            Value::Object(m) => {
                for (k, v) in m {
                    out.push(k.clone());
                    keys(v, out);
                }
            }
            Value::Array(a) => a.iter().for_each(|v| keys(v, out)),
            _ => {}
        }
    }

    #[test]
    fn markets_body_has_no_price_or_status() {
        let mut m = market("BTC", 3, true);
        m.retiring_on = Some("2026-12-31".into());
        let body = markets_body("hyperliquid", &[m], None, None, 1, false, &links());
        let mut all = Vec::new();
        keys(&body, &mut all);
        for banned in [
            "price",
            "size",
            "bid",
            "ask",
            "as_of",
            "last_trade",
            "status",
            "freshness",
        ] {
            assert!(!all.iter().any(|k| k == banned), "{banned} in {body}");
        }
        assert_eq!(body["markets"][0]["retiring_on"], "2026-12-31");
        assert_eq!(body["complete"], false);
        assert_eq!(body["total"], 1);
        assert_eq!(body["attribution"]["source"], "DoubleZero");
    }

    #[test]
    fn markets_quote_link_by_symbol_or_id() {
        let page = [market("BTC", 3, true), market("ETH", 4, false)];
        let body = markets_body("hyperliquid", &page, None, None, 2, true, &links());
        assert_eq!(
            body["markets"][0]["links"]["quote"],
            "https://md.example/v1/quote?venue=hyperliquid&symbol=BTC"
        );
        assert_eq!(
            body["markets"][1]["links"]["quote"],
            "https://md.example/v1/quote?venue=hyperliquid&id=1:hl-perps:0:4"
        );
        assert!(body["markets"][1].get("retiring_on").is_none());
    }

    #[test]
    fn markets_links_page_with_cursors() {
        let (cursor, next) = (id(1, "hl-perps", 0, 3), id(1, "hl-perps", 0, 900));
        let body = markets_body(
            "hyperliquid",
            &[],
            Some(&cursor),
            Some(&next),
            1201,
            true,
            &links(),
        );
        assert_eq!(
            body["links"]["self"],
            "https://md.example/v1/markets?venue=hyperliquid&cursor=1:hl-perps:0:3"
        );
        assert_eq!(
            body["links"]["next"],
            "https://md.example/v1/markets?venue=hyperliquid&cursor=1:hl-perps:0:900"
        );
        let last = markets_body("hyperliquid", &[], Some(&next), None, 1201, true, &links());
        assert!(!last["links"].as_object().unwrap().contains_key("next"));
    }

    /// Percent-decodes a query value the way a strict server would (`+` is a literal).
    fn decode(s: &str) -> String {
        let b = s.as_bytes();
        let mut out = Vec::new();
        let mut i = 0;
        while i < b.len() {
            if b[i] == b'%' {
                out.push(u8::from_str_radix(&s[i + 1..i + 3], 16).unwrap());
                i += 3;
            } else {
                out.push(b[i]);
                i += 1;
            }
        }
        String::from_utf8(out).unwrap()
    }

    #[test]
    fn links_are_absolute_and_carry_symbols_raw() {
        let mut l = links();
        l.base = "https://md.example/".into();
        assert_eq!(
            l.quote_by_symbol("hyperliquid", "xyz:TSLA/USD.1"),
            "https://md.example/v1/quote?venue=hyperliquid&symbol=xyz:TSLA/USD.1"
        );
        // Only clean symbols are linked, and the routes refuse an encoded value, so each goes raw.
        for symbol in [
            "xyz:TSLA/USD.1",
            "KXBTCD-25NOV1817-T95000",
            "PURR/USDC",
            "A.B_C",
        ] {
            assert!(crate::symbol::verdict(symbol).is_clean(), "{symbol}");
            assert_eq!(
                l.quote_by_symbol("hyperliquid", symbol),
                format!("https://md.example/v1/quote?venue=hyperliquid&symbol={symbol}")
            );
        }
    }

    #[test]
    fn every_clean_symbol_character_is_left_raw() {
        for c in char::MIN..=char::MAX {
            let s = c.to_string();
            if crate::symbol::verdict(&s).is_clean() {
                let mut out = String::new();
                percent_encode(&s, &mut out);
                assert_eq!(out, s, "{c:?}");
            }
        }
    }

    #[test]
    fn check_url_takes_an_absolute_https_url_only() {
        for good in [
            "https://md.example",
            "https://md.example/",
            "https://docs.example:8443/api",
            "https://doublezero.xyz",
            "https://docs.example/market-data-api/",
            "https://[::1]:8443",
        ] {
            assert_eq!(check_url(good), Ok(()), "{good}");
        }
        for bad in [
            "",
            "http://md.example",
            "HTTPS://md.example",
            "md.example",
            "//md.example",
            "https://",
            "https:///path",
            "https://:443",
            "https://md.example?x=1",
            "https://md.example/#top",
            "https://user:pw@md.example",
            "https://md.example/a b",
            "https://md.example/\r\n",
            "https://md.example/\"",
            "https://md.example/<x>",
            "https://md.exämple",
            "https://md.example:abc",
            "https://md.example:99999",
            "https://[broken",
            "https://md.example/'",
            "https://md.example/(x)",
            "https://md.example/`",
            "https://md.example/\t",
        ] {
            assert!(check_url(bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn check_base_url_takes_the_host_root_only() {
        for good in [
            "https://md.example",
            "https://md.example/",
            "https://[::1]:8443",
        ] {
            assert_eq!(check_base_url(good), Ok(()), "{good}");
        }
        for bad in [
            "https://md.example:8443/api",
            "https://md.example/api/",
            "https://md.example//",
            "http://md.example",
        ] {
            assert!(check_base_url(bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn candidates_each_link_their_own_id() {
        let a = inst("BTC", 3);
        let mut b = inst("BTC", 3);
        b.id.category = "xyz-perps".into();
        let problem = ambiguous_instrument("hyperliquid", &[a, b], &links());
        let body: Value = serde_json::from_slice(&problem.to_json(None)).unwrap();
        assert_eq!(body["status"], 409);
        assert_eq!(body["code"], "ambiguous-instrument");
        let c = body["candidates"].as_array().unwrap();
        assert_eq!(c.len(), 2);
        assert_eq!(c[0]["instrument"]["id"], "1:hl-perps:0:3");
        assert_eq!(c[1]["instrument"]["id"], "1:xyz-perps:0:3");
        for entry in c {
            let id = entry["instrument"]["id"].as_str().unwrap();
            let url = entry["links"]["quote"].as_str().unwrap();
            let (_, encoded) = url.split_once("&id=").unwrap();
            assert_eq!(decode(encoded), id);
        }
        assert_eq!(body["attribution"]["venue"], "hyperliquid");
        assert_eq!(body["candidates_total"], 2);
        assert_eq!(body.as_object().unwrap().len(), 8);
    }

    /// The list is capped, and `candidates_total` says how many the symbol names.
    #[test]
    fn candidates_are_capped_with_the_total() {
        // Given in reverse, so the first sixteen have to be selected, not just taken.
        let given: Vec<InstrumentView> = (0..20u8)
            .rev()
            .map(|channel| {
                let mut i = inst("BTC", 3);
                i.id.channel = channel;
                i
            })
            .collect();
        let body: Value = serde_json::from_slice(
            &ambiguous_instrument("hyperliquid", &given, &links()).to_json(None),
        )
        .unwrap();
        let c = body["candidates"].as_array().unwrap();
        assert_eq!(c.len(), MAX_CANDIDATES);
        assert_eq!(body["candidates_total"], 20);
        assert_eq!(c[0]["instrument"]["id"], "1:hl-perps:0:3");
        assert_eq!(c[15]["instrument"]["id"], "1:hl-perps:15:3");
    }

    #[test]
    fn candidates_are_in_key_order_whatever_the_callers() {
        let at = |category: &str, channel: u8| {
            let mut i = inst("BTC", 3);
            i.id.category = category.into();
            i.id.channel = channel;
            i
        };
        let given = [at("xyz-perps", 0), at("hl-perps", 10), at("hl-perps", 9)];
        let body: Value = serde_json::from_slice(
            &ambiguous_instrument("hyperliquid", &given, &links()).to_json(None),
        )
        .unwrap();
        let ids: Vec<&str> = body["candidates"]
            .as_array()
            .unwrap()
            .iter()
            .map(|c| c["instrument"]["id"].as_str().unwrap())
            .collect();
        assert_eq!(
            ids,
            ["1:hl-perps:9:3", "1:hl-perps:10:3", "1:xyz-perps:0:3"]
        );
    }

    #[test]
    #[cfg(debug_assertions)]
    #[should_panic(expected = "two candidates")]
    fn one_candidate_is_not_ambiguous() {
        ambiguous_instrument("hyperliquid", &[inst("BTC", 3)], &links());
    }

    #[test]
    fn a_zero_as_of_is_null_not_1970() {
        let mut q = bbo(Some((1.0, 1.0)), None);
        q.as_of_ns = 0;
        let mut t = trade(Side::Buy);
        t.as_of_ns = 0;
        let body = quote_body(
            "hyperliquid",
            &inst("BTC", 3),
            Some((&q, 0)),
            Some(&t),
            &live(),
            &links(),
        );
        assert_eq!(body["quote"]["as_of"], Value::Null);
        assert_eq!(body["last_trade"]["as_of"], Value::Null);
    }
}
