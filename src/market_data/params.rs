//! Strict query parameters for the native quote and markets routes.
//!
//! A response may depend only on its cache key, so every rule here is a refusal, never a guess:
//! keys outside the route's list, a key percent-encoded on the wire, a repeated key, an empty or
//! over-long value and a non-canonical id are each refused, in that order, before the snapshot is
//! read. An `id`, `cursor` or `symbol` percent-encoded on the wire is refused too: every encoding
//! would be its own cache key and origin build. `client` is dropped first, whatever its form or count: the cache key leaves it out, so a
//! refusal it caused would be served to every caller of the clean URL.

use std::sync::Arc;

use super::{native::NativeId, response::ProblemKind, snapshot::MarketDataSnapshot};
use crate::market_data::server::Request;

/// The longest value accepted, after percent-decoding: a 64-byte symbol with room for an id.
pub const MAX_VALUE_BYTES: usize = 128;
/// How much of a refused key a problem echoes.
const MAX_ECHOED_KEY_BYTES: usize = 64;

/// A refused request: its problem kind, the key it names for the per-parameter kinds, and the
/// served venue ids for the venue kinds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParamError {
    pub kind: ProblemKind,
    pub parameter: Option<String>,
    pub venues: Vec<String>,
}

impl ParamError {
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
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MarketsParams {
    pub venue: String,
    pub cursor: Option<NativeId>,
}

pub fn parse_quote(req: &Request) -> Result<QuoteParams, ParamError> {
    let p = checked(req, &["venue", "symbol", "id"])?;
    let venue = p.required("venue")?;
    let target = match (p.plain("symbol")?, p.plain("id")?) {
        (Some(symbol), None) => Target::Symbol(symbol.into()),
        (None, Some(id)) => Target::Id(canonical(id, "id")?),
        _ => return Err(ParamError::new(ProblemKind::InstrumentRequired, None)),
    };
    Ok(QuoteParams { venue, target })
}

pub fn parse_markets(req: &Request) -> Result<MarketsParams, ParamError> {
    let p = checked(req, &["venue", "cursor"])?;
    let venue = p.required("venue")?;
    let cursor = p
        .plain("cursor")?
        .map(|c| canonical(c, "cursor"))
        .transpose()?;
    Ok(MarketsParams { venue, cursor })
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

fn canonical(value: &str, key: &str) -> Result<NativeId, ParamError> {
    NativeId::parse(value).ok_or_else(|| ParamError::new(ProblemKind::InvalidParameter, Some(key)))
}

/// The pairs that passed the per-key rules: each allowed key at most once, with its decoded and
/// raw value.
struct Checked<'a>(Vec<(&'a str, &'a str, &'a str)>);

impl<'a> Checked<'a> {
    fn get(&self, key: &str) -> Option<&'a str> {
        self.0.iter().find(|(k, ..)| *k == key).map(|(_, v, _)| *v)
    }

    /// The value, refused if it was percent-encoded on the wire.
    fn plain(&self, key: &str) -> Result<Option<&'a str>, ParamError> {
        match self.0.iter().find(|(k, ..)| *k == key) {
            Some((_, _, raw)) if raw.contains('%') => {
                Err(ParamError::new(ProblemKind::InvalidParameter, Some(key)))
            }
            found => Ok(found.map(|(_, v, _)| *v)),
        }
    }

    fn required(&self, key: &str) -> Result<String, ParamError> {
        self.get(key)
            .map(str::to_owned)
            .ok_or_else(|| ParamError::new(ProblemKind::InvalidParameter, Some(key)))
    }
}

/// Rules 2 to 5, each over every pair before the next, so the first rule broken is the one
/// reported whatever the order of the pairs.
fn checked<'a>(req: &'a Request, allowed: &[&str]) -> Result<Checked<'a>, ParamError> {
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
        return Err(ParamError::new(ProblemKind::UnknownParameter, Some(raw)));
    }
    for (i, (k, ..)) in pairs.iter().enumerate() {
        if pairs[..i].iter().any(|(earlier, ..)| earlier == k) {
            return Err(ParamError::new(ProblemKind::RepeatedParameter, Some(k)));
        }
    }
    if let Some((k, ..)) = pairs.iter().find(|(_, v, ..)| v.is_empty()) {
        return Err(ParamError::new(ProblemKind::InvalidParameter, Some(k)));
    }
    if let Some((k, ..)) = pairs.iter().find(|(_, v, ..)| v.len() > MAX_VALUE_BYTES) {
        return Err(ParamError::new(ProblemKind::InvalidParameter, Some(k)));
    }
    Ok(Checked(
        pairs
            .into_iter()
            .map(|(k, v, .., raw_v)| (k, v, raw_v))
            .collect(),
    ))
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
        // Measured after decoding: `%41` is one byte.
        let encoded = format!("venue={}&symbol=BTC", "%61".repeat(MAX_VALUE_BYTES));
        assert!(parse_quote(&req(&encoded)).is_ok());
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
    fn a_percent_encoded_venue_is_decoded() {
        let p = parse_quote(&req("venue=%68yperliquid&symbol=A/B")).unwrap();
        assert_eq!(p.venue, "hyperliquid");
        assert_eq!(p.target, Target::Symbol("A/B".into()));
    }

    #[test]
    fn a_percent_encoded_id_cursor_or_symbol_is_refused() {
        for (query, key) in [
            ("venue=hyperliquid&id=1%3Ahl-perps%3A0%3A42", "id"),
            ("venue=hyperliquid&id=1%3ahl-perps%3a0%3a42", "id"),
            ("venue=hyperliquid&id=%31:hl-perps:0:42", "id"),
            ("venue=hyperliquid&symbol=xyz%3ATSLA", "symbol"),
            ("venue=hyperliquid&symbol=%42TC", "symbol"),
        ] {
            assert_eq!(quote_err(query), named(InvalidParameter, key), "{query}");
        }
        for query in [
            "venue=hyperliquid&cursor=1%3Ahl-perps%3A0%3A42",
            "venue=hyperliquid&cursor=1:hl-perps:0:4%32",
        ] {
            assert_eq!(
                markets_err(query),
                named(InvalidParameter, "cursor"),
                "{query}"
            );
        }
        let p = parse_quote(&req("venue=hyperliquid&id=1:hl-perps:0:42")).unwrap();
        assert!(matches!(p.target, Target::Id(_)));
        parse_quote(&req("venue=hyperliquid&symbol=xyz:TSLA/USD")).unwrap();
        parse_markets(&req("venue=hyperliquid&cursor=1:hl-perps:0:42")).unwrap();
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
