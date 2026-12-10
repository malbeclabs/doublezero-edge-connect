//! Strict query parameters for the native quote and markets routes.
//!
//! A response may depend only on its cache key, so every rule here is a refusal, never a guess:
//! keys outside the route's list, a key percent-encoded on the wire, a repeated key, an empty or
//! over-long value and a non-canonical id are each refused, in that order, before the snapshot is
//! read. A value percent-encoded on the wire is judged decoded and, if it passes, marked
//! [`encoded`](QuoteParams::encoded) so the route redirects to the one canonical spelling rather
//! than answering under every encoding's cache key. Such a request is refused instead when any of its
//! values, encoded or not, would need encoding in the location, since no instrument name or id has
//! such a character; a request with no encoded value is looked up as sent. `client` is dropped
//! first, whatever its form or count: the cache key leaves it out, so a refusal it caused would be
//! served to every caller of the clean URL.

use std::sync::Arc;

use super::{native::NativeId, response::ProblemKind, snapshot::MarketDataSnapshot};
use crate::market_data::server::Request;

/// The longest value accepted: a 64-byte symbol with room for an id.
pub const MAX_VALUE_BYTES: usize = 128;
/// How much of a refused key a problem echoes.
const MAX_ECHOED_KEY_BYTES: usize = 64;

/// The keys each route accepts besides `client`, which every route ignores.
pub const QUOTE_KEYS: &[&str] = &["venue", "symbol", "id"];
pub const MARKETS_KEYS: &[&str] = &["venue", "cursor"];

/// Why a value was refused as `invalid-parameter`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Invalid {
    Missing,
    Empty,
    TooLong,
    /// Decoded, it holds a character no instrument name or id has.
    Encoded,
    /// Not an id in its one canonical spelling.
    NotCanonical,
    /// A well-formed cursor the venue does not list.
    NotListed,
    /// The query holds an empty segment (`?&venue=x`, `a=1&&b=2`), another spelling of one URL.
    EmptySegment,
}

/// A refused request: its problem kind, the key it names for the per-parameter kinds, why an
/// `invalid-parameter` was refused, the keys the route accepts, and the served venue ids for the
/// venue kinds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParamError {
    pub kind: ProblemKind,
    pub parameter: Option<String>,
    pub invalid: Option<Invalid>,
    pub allowed: &'static [&'static str],
    pub venues: Vec<String>,
}

impl ParamError {
    /// An `invalid-parameter` for `key`, on a route accepting `allowed`.
    pub fn invalid(key: &str, why: Invalid, allowed: &'static [&'static str]) -> Self {
        ParamError {
            invalid: Some(why),
            allowed,
            ..ParamError::new(ProblemKind::InvalidParameter, Some(key))
        }
    }

    fn new(kind: ProblemKind, parameter: Option<&str>) -> Self {
        let parameter = parameter.map(|p| {
            let mut end = p.len().min(MAX_ECHOED_KEY_BYTES);
            while !p.is_char_boundary(end) {
                end -= 1;
            }
            p[..end].to_owned()
        });
        ParamError {
            kind,
            parameter,
            invalid: None,
            allowed: &[],
            venues: Vec::new(),
        }
    }
}

/// The one instrument a quote names.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Target {
    Symbol(Arc<str>),
    Id(NativeId),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QuoteParams {
    pub venue: String,
    pub target: Target,
    /// Some value was percent-encoded on the wire: answer with a redirect to the canonical URL.
    pub encoded: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MarketsParams {
    pub venue: String,
    pub cursor: Option<NativeId>,
    /// As [`QuoteParams::encoded`].
    pub encoded: bool,
}

pub fn parse_quote(req: &Request) -> Result<QuoteParams, ParamError> {
    let p = checked(req, QUOTE_KEYS)?;
    let venue = p.required("venue")?;
    let target = match (p.value("symbol"), p.value("id")) {
        (Some(symbol), None) => Target::Symbol(symbol.into()),
        (None, Some(id)) => Target::Id(canonical(id, "id", QUOTE_KEYS)?),
        _ => {
            return Err(ParamError {
                allowed: QUOTE_KEYS,
                ..ParamError::new(ProblemKind::InstrumentRequired, None)
            })
        }
    };
    Ok(QuoteParams {
        venue,
        target,
        encoded: p.encoded,
    })
}

pub fn parse_markets(req: &Request) -> Result<MarketsParams, ParamError> {
    let p = checked(req, MARKETS_KEYS)?;
    let venue = p.required("venue")?;
    let cursor = p
        .value("cursor")
        .map(|c| canonical(c, "cursor", MARKETS_KEYS))
        .transpose()?;
    Ok(MarketsParams {
        venue,
        cursor,
        encoded: p.encoded,
    })
}

/// The parameter rules for a route that takes none but `client`.
pub fn parse_none(req: &Request) -> Result<(), ParamError> {
    checked(req, &[]).map(|_| ())
}

/// The venue rule, run once the host is known ready: exactly one of the venue ids the snapshot
/// serves, byte for byte, or one whose every feed is retired, which resolves to `410`. Any other
/// value that could be a venue id is `404`; one that could not (`Hyperliquid`) is `400`.
pub fn check_venue(snapshot: &MarketDataSnapshot, venue: &str) -> Result<(), ParamError> {
    if snapshot.venues().any(|v| v == venue) || snapshot.retired_venue(venue).is_some() {
        return Ok(());
    }
    let well_formed = venue
        .bytes()
        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-');
    let kind = if well_formed {
        ProblemKind::UnknownVenue
    } else {
        ProblemKind::InvalidVenue
    };
    Err(ParamError {
        venues: snapshot.venues().map(str::to_owned).collect(),
        ..ParamError::new(kind, None)
    })
}

fn canonical(
    value: &str,
    key: &str,
    allowed: &'static [&'static str],
) -> Result<NativeId, ParamError> {
    NativeId::parse(value).ok_or_else(|| ParamError::invalid(key, Invalid::NotCanonical, allowed))
}

/// Whether the links leave `b` as it is ([`Links`](super::native::Links) encodes every other byte).
/// Every name the snapshot serves is made of these alone, so an encoded value decoding to
/// anything else names nothing, and redirecting it would only reach another encoded URL.
pub fn link_safe(b: u8) -> bool {
    b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~' | b':' | b'/')
}

/// The pairs that passed the per-key rules: each allowed key at most once, with its decoded value,
/// and whether any value was percent-encoded on the wire.
struct Checked<'a> {
    pairs: Vec<(&'a str, &'a str)>,
    allowed: &'static [&'static str],
    encoded: bool,
}

impl<'a> Checked<'a> {
    fn value(&self, key: &str) -> Option<&'a str> {
        self.pairs.iter().find(|(k, _)| *k == key).map(|(_, v)| *v)
    }

    fn required(&self, key: &str) -> Result<String, ParamError> {
        self.value(key)
            .map(str::to_owned)
            .ok_or_else(|| ParamError::invalid(key, Invalid::Missing, self.allowed))
    }
}

/// Rules 2 to 6, each over every pair before the next, so the first rule broken is the one
/// reported whatever the order of the pairs.
fn checked<'a>(
    req: &'a Request,
    allowed: &'static [&'static str],
) -> Result<Checked<'a>, ParamError> {
    if !req.raw_query.is_empty() && req.raw_query.split('&').any(str::is_empty) {
        return Err(ParamError {
            invalid: Some(Invalid::EmptySegment),
            allowed,
            ..ParamError::new(ProblemKind::InvalidParameter, None)
        });
    }
    let raw_pairs = req
        .raw_query
        .split('&')
        .filter(|p| !p.is_empty())
        .map(|p| p.split_once('=').unwrap_or((p, "")));
    let pairs: Vec<(&str, &str, &str, bool, &str)> = req
        .params
        .iter()
        .zip(raw_pairs)
        .zip(&req.key_encoded)
        .map(|(((k, v), (raw, raw_v)), &encoded)| (k.as_str(), v.as_str(), raw, encoded, raw_v))
        .filter(|(k, ..)| *k != "client")
        .collect();
    // A key that only matches once decoded would get past a filter matching it by name.
    if let Some((_, _, raw, ..)) = pairs
        .iter()
        .find(|(k, _, _, encoded, _)| *encoded || !allowed.contains(k))
    {
        return Err(ParamError {
            allowed,
            ..ParamError::new(ProblemKind::UnknownParameter, Some(raw))
        });
    }
    for (i, (k, ..)) in pairs.iter().enumerate() {
        if pairs[..i].iter().any(|(earlier, ..)| earlier == k) {
            return Err(ParamError {
                allowed,
                ..ParamError::new(ProblemKind::RepeatedParameter, Some(k))
            });
        }
    }
    let refuse = |why, test: &dyn Fn(&str, &str) -> bool| {
        pairs
            .iter()
            .find(|(_, v, .., raw_v)| test(v, raw_v))
            .map_or(Ok(()), |(k, ..)| Err(ParamError::invalid(k, why, allowed)))
    };
    refuse(Invalid::Empty, &|v, _| v.is_empty())?;
    refuse(Invalid::TooLong, &|v, _| v.len() > MAX_VALUE_BYTES)?;
    // Only a request that would be redirected: every value then goes into the location as it is.
    let encoded = pairs.iter().any(|(.., raw_v)| raw_v.contains('%'));
    refuse(Invalid::Encoded, &|v, _| {
        encoded && !v.bytes().all(link_safe)
    })?;
    Ok(Checked {
        encoded,
        pairs: pairs.into_iter().map(|(k, v, ..)| (k, v)).collect(),
        allowed,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{market_data::testing::fixture, sinks::http::percent_decode};

    /// A request as the server parses it.
    pub(crate) fn req(query: &str) -> Request {
        let (mut params, mut key_encoded) = (Vec::new(), Vec::new());
        for pair in query.split('&').filter(|p| !p.is_empty()) {
            let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
            key_encoded.push(k.contains('%'));
            params.push((percent_decode(k), percent_decode(v)));
        }
        Request {
            method: "GET".into(),
            params,
            key_encoded,
            raw_query: query.into(),
            ..Request::default()
        }
    }

    fn quote_err(query: &str) -> (ProblemKind, Option<String>) {
        let e = parse_quote(&req(query)).expect_err(query);
        (e.kind, e.parameter)
    }

    fn markets_err(query: &str) -> (ProblemKind, Option<String>) {
        let e = parse_markets(&req(query)).expect_err(query);
        (e.kind, e.parameter)
    }

    fn named(kind: ProblemKind, key: &str) -> (ProblemKind, Option<String>) {
        (kind, Some(key.into()))
    }

    use ProblemKind::*;

    #[test]
    fn unknown_key_is_named() {
        assert_eq!(
            quote_err("venue=hyperliquid&symbol=BTC&symbols=ETH"),
            named(UnknownParameter, "symbols")
        );
    }

    #[test]
    fn a_percent_encoded_key_is_unknown() {
        assert_eq!(
            quote_err("%76enue=kalshi&symbol=BTC"),
            named(UnknownParameter, "%76enue")
        );
    }

    #[test]
    fn repeated_key() {
        assert_eq!(
            quote_err("venue=hyperliquid&venue=kalshi&symbol=BTC"),
            named(RepeatedParameter, "venue")
        );
    }

    #[test]
    fn empty_value() {
        assert_eq!(
            quote_err("venue=hyperliquid&symbol="),
            named(InvalidParameter, "symbol")
        );
        assert_eq!(
            quote_err("venue&symbol=BTC"),
            named(InvalidParameter, "venue")
        );
    }

    #[test]
    fn value_over_128_bytes() {
        let at = |n: usize| format!("venue=hyperliquid&symbol={}", "A".repeat(n));
        assert!(parse_quote(&req(&at(MAX_VALUE_BYTES))).is_ok());
        assert_eq!(
            quote_err(&at(MAX_VALUE_BYTES + 1)),
            named(InvalidParameter, "symbol")
        );
    }

    #[test]
    fn exactly_one_of_symbol_and_id() {
        assert_eq!(quote_err("venue=hyperliquid"), (InstrumentRequired, None));
        assert_eq!(
            quote_err("venue=hyperliquid&symbol=BTC&id=1:hl-perps:0:3"),
            (InstrumentRequired, None)
        );
    }

    #[test]
    fn venue_is_required() {
        assert_eq!(quote_err("symbol=BTC"), named(InvalidParameter, "venue"));
        assert_eq!(markets_err(""), named(InvalidParameter, "venue"));
    }

    #[test]
    fn ids_and_cursors_must_be_canonical() {
        for bad in [
            "%2B3",
            "03",
            "-0",
            "1:hl-perps:256:3",
            "1:HL-perps:0:3",
            "1:hl-perps:0:03",
        ] {
            assert_eq!(
                quote_err(&format!("venue=hyperliquid&id={bad}")),
                named(InvalidParameter, "id"),
                "{bad}"
            );
            assert_eq!(
                markets_err(&format!("venue=hyperliquid&cursor={bad}")),
                named(InvalidParameter, "cursor"),
                "{bad}"
            );
        }
        let p = parse_quote(&req("venue=hyperliquid&id=1:hl-perps:0:3")).unwrap();
        assert_eq!(
            p.target,
            Target::Id(NativeId::parse("1:hl-perps:0:3").unwrap())
        );
        let m = parse_markets(&req("venue=hyperliquid&cursor=1:hl-perps:0:3")).unwrap();
        assert_eq!(m.cursor, NativeId::parse("1:hl-perps:0:3"));
    }

    #[test]
    fn each_route_refuses_the_others_key() {
        assert_eq!(
            quote_err("venue=hyperliquid&symbol=BTC&cursor=1:hl-perps:0:3"),
            named(UnknownParameter, "cursor")
        );
        assert_eq!(
            markets_err("venue=hyperliquid&symbol=BTC"),
            named(UnknownParameter, "symbol")
        );
    }

    #[test]
    fn rule_order_is_pinned() {
        // An unknown key outranks a repeated venue, wherever it sits.
        assert_eq!(
            quote_err("venue=a&venue=b&nope=1&symbol=BTC"),
            named(UnknownParameter, "nope")
        );
        // A repeat outranks an empty value.
        assert_eq!(
            quote_err("symbol=&venue=a&venue=b"),
            named(RepeatedParameter, "venue")
        );
    }

    #[test]
    fn an_echoed_key_is_capped() {
        let key = "k".repeat(500);
        let (_, parameter) = quote_err(&format!("{key}=1"));
        assert_eq!(parameter.unwrap().len(), MAX_ECHOED_KEY_BYTES);
    }

    #[test]
    fn client_is_ignored() {
        let base = "venue=hyperliquid&symbol=BTC";
        let want = parse_quote(&req(base));
        assert!(want.is_ok());
        let long = "c".repeat(200);
        for extra in [
            "client=x".to_string(),
            "client=x&client=y".into(),
            "client=".into(),
            "client".into(),
            "client=&client=".into(),
            format!("client={long}"),
            "%63lient=x".into(),
            "client=%ZZ%00".into(),
        ] {
            assert_eq!(
                parse_quote(&req(&format!("{extra}&{base}"))),
                want,
                "{extra}"
            );
            assert_eq!(
                parse_quote(&req(&format!("{base}&{extra}"))),
                want,
                "{extra}"
            );
        }
        assert_eq!(
            parse_markets(&req("client=1&venue=hyperliquid&client=2")),
            parse_markets(&req("venue=hyperliquid"))
        );
    }

    #[test]
    fn a_percent_encoded_value_is_judged_decoded_and_marked() {
        for (query, venue, target) in [
            ("venue=%68yperliquid&symbol=BTC", "hyperliquid", "BTC"),
            (
                "venue=hyperliquid&symbol=xyz%3ATSLA",
                "hyperliquid",
                "xyz:TSLA",
            ),
            ("venue=hyperliquid&symbol=%42TC", "hyperliquid", "BTC"),
            ("venue=hyperliquid&symbol=A%2FB", "hyperliquid", "A/B"),
        ] {
            let p = parse_quote(&req(query)).expect(query);
            assert!(p.encoded, "{query}");
            assert_eq!(p.venue, venue);
            assert_eq!(p.target, Target::Symbol(target.into()), "{query}");
        }
        for query in [
            "venue=hyperliquid&id=1%3Ahl-perps%3A0%3A42",
            "venue=hyperliquid&id=1%3ahl-perps%3a0%3a42",
            "venue=hyperliquid&id=%31:hl-perps:0:42",
        ] {
            let p = parse_quote(&req(query)).expect(query);
            assert!(p.encoded);
            assert_eq!(
                p.target,
                Target::Id(NativeId::parse("1:hl-perps:0:42").unwrap())
            );
        }
        let m = parse_markets(&req("venue=hyperliquid&cursor=1%3Ahl-perps%3A0%3A42")).unwrap();
        assert!(m.encoded);
        assert_eq!(m.cursor, NativeId::parse("1:hl-perps:0:42"));
        // Plain values are not marked, `client` never is.
        assert!(
            !parse_quote(&req("venue=hyperliquid&symbol=xyz:TSLA/USD"))
                .unwrap()
                .encoded
        );
        assert!(
            !parse_quote(&req("venue=hyperliquid&symbol=BTC&client=%41"))
                .unwrap()
                .encoded
        );
    }

    #[test]
    fn an_encoded_value_invalid_once_decoded_is_refused() {
        for (query, key, why) in [
            ("venue=hyperliquid&symbol=A%20B", "symbol", Invalid::Encoded),
            (
                "venue=hyperliquid&symbol=%C3%A9",
                "symbol",
                Invalid::Encoded,
            ),
            (
                "venue=hyperliquid&symbol=A%0D%0AX",
                "symbol",
                Invalid::Encoded,
            ),
            // Decodes to `%41`, so its canonical URL would be encoded again.
            ("venue=hyperliquid&symbol=%2541", "symbol", Invalid::Encoded),
            ("venue=hyperliquid&symbol=%", "symbol", Invalid::Encoded),
            (
                "venue=hyperliquid&id=1%3Ahl-perps%3A0%3A042",
                "id",
                Invalid::NotCanonical,
            ),
            (
                "venue=hyperliquid&id=1%3AHL%3A0%3A42",
                "id",
                Invalid::NotCanonical,
            ),
        ] {
            let e = parse_quote(&req(query)).expect_err(query);
            assert_eq!(
                (e.kind, e.parameter.as_deref(), e.invalid),
                (InvalidParameter, Some(key), Some(why)),
                "{query}"
            );
        }
        // A raw value is judged too once the request would be redirected: it goes into the location.
        for query in [
            "venue=%68yperliquid&symbol=A\"B",
            "venue=%68yperliquid&symbol=A+B",
        ] {
            let e = parse_quote(&req(query)).expect_err(query);
            assert_eq!(
                (e.parameter.as_deref(), e.invalid),
                (Some("symbol"), Some(Invalid::Encoded))
            );
        }
        // With nothing encoded, it is looked up as sent.
        assert!(parse_quote(&req("venue=hyperliquid&symbol=A+B")).is_ok());
        let e = parse_markets(&req("venue=hyperliquid&cursor=1:hl-perps:0:4%32%20")).unwrap_err();
        assert_eq!(e.invalid, Some(Invalid::Encoded));
    }

    #[test]
    fn an_empty_segment_is_refused() {
        for query in [
            "&venue=hyperliquid&symbol=BTC",
            "venue=hyperliquid&symbol=BTC&",
            "venue=hyperliquid&&symbol=BTC",
        ] {
            let e = parse_quote(&req(query)).expect_err(query);
            assert_eq!(
                (e.kind, e.parameter, e.invalid),
                (InvalidParameter, None, Some(Invalid::EmptySegment))
            );
            assert_eq!(e.allowed, QUOTE_KEYS);
        }
        assert_eq!(
            parse_markets(&req("venue=hyperliquid&"))
                .unwrap_err()
                .invalid,
            Some(Invalid::EmptySegment)
        );
        // An empty query is no segment at all.
        assert_eq!(
            parse_quote(&req("")).unwrap_err().invalid,
            Some(Invalid::Missing)
        );
    }

    #[test]
    fn a_refusal_says_why_and_lists_the_keys() {
        for (query, key, why) in [
            ("symbol=BTC", "venue", Invalid::Missing),
            ("venue=hyperliquid&symbol=", "symbol", Invalid::Empty),
            (
                "venue=hyperliquid&id=01:hl-perps:0:1",
                "id",
                Invalid::NotCanonical,
            ),
        ] {
            let e = parse_quote(&req(query)).expect_err(query);
            assert_eq!((e.parameter.as_deref(), e.invalid), (Some(key), Some(why)));
            assert_eq!(e.allowed, QUOTE_KEYS);
        }
        let long = format!(
            "venue=hyperliquid&symbol={}",
            "A".repeat(MAX_VALUE_BYTES + 1)
        );
        assert_eq!(
            parse_quote(&req(&long)).unwrap_err().invalid,
            Some(Invalid::TooLong)
        );
        for query in ["venue=a&x=1", "venue=a&venue=b", "venue=a"] {
            assert_eq!(
                parse_quote(&req(query)).unwrap_err().allowed,
                QUOTE_KEYS,
                "{query}"
            );
        }
        assert_eq!(
            parse_markets(&req("x=1")).unwrap_err().allowed,
            MARKETS_KEYS
        );
        // The venue rule names venues, not keys.
        assert!(check_venue(&fixture(), "Nope")
            .unwrap_err()
            .allowed
            .is_empty());
    }

    #[test]
    fn venue_must_be_served_byte_for_byte() {
        let s = fixture();
        assert_eq!(check_venue(&s, "hyperliquid"), Ok(()));
        // A venue whose every feed is retired is resolved, to answer `410`.
        assert_eq!(
            check_venue(&s, crate::market_data::testing::RETIRED_VENUE),
            Ok(())
        );
        for bad in ["Hyperliquid", "HYPERLIQUID", "hyperliquid ", "hyper_liquid"] {
            assert_eq!(
                check_venue(&s, bad).unwrap_err().kind,
                InvalidVenue,
                "{bad}"
            );
        }
        let e = check_venue(&s, "nonesuch").unwrap_err();
        assert_eq!(e.kind, UnknownVenue);
        assert_eq!(e.venues, ["hyperliquid", "kalshi"]);
    }
}
