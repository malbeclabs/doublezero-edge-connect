//! What the reference surface ([`crate::market_data::reference_routes`]) answers with: its
//! `{"code", "msg"}` error bodies and its symbols.
//!
//! The surface follows the structure of an established exchange API, the spot REST API (`/api/v3`)
//! of Binance, whose public docs are `github.com/binance/binance-spot-api-docs`. Its clients branch
//! on `code`, so every error here uses one of that API's own codes and fixed sentences, and a code
//! outside its list is never sent.
//!
//! **A reference symbol is the venue's symbol followed by the venue's quote currency, verbatim**
//! (`BTC` quoted in `USDC` is `BTCUSDC`; case is kept, since Hyperliquid's `k` prefix means a
//! thousand units). Only a venue symbol of letters and digits takes part: a separator would not
//! survive a client that builds or splits symbols, and two could join into one name.

use serde_json::{json, Map, Value};

use crate::market_data::{
    params::ParamError,
    response::{cache_control, CachePolicy, ProblemKind},
    server::FtResponse,
};

/// The longest reference symbol accepted or produced.
pub const MAX_SYMBOL_BYTES: usize = 64;

const JSON: &str = "application/json";

/// How long a client waits before retrying a `-1001`, as the native `not-ready` problem says.
const RETRY_AFTER_S: u32 = 5;

/// An error on a reference path: the status, the reference `code` and `msg`, the cache policy and
/// the fields added beside them. `msg` is one of the fixed sentences below, never request text.
#[derive(Debug, Clone)]
pub struct RefError {
    pub status: u16,
    pub code: i32,
    pub msg: &'static str,
    pub policy: CachePolicy,
    pub retry_after_s: Option<u32>,
    pub extra: Vec<(&'static str, Value)>,
}

const UNSUPPORTED: &str = "This operation is not supported.";
const UNKNOWN: &str = "An unknown error occurred while processing the request.";

impl RefError {
    fn new(status: u16, code: i32, msg: &'static str) -> Self {
        RefError {
            status,
            code,
            msg,
            policy: CachePolicy::NoStore,
            retry_after_s: None,
            extra: Vec::new(),
        }
    }

    /// `-1020`: a path under `/api/v3/` this surface does not serve.
    pub fn unsupported() -> Self {
        Self::new(404, -1020, UNSUPPORTED)
    }

    /// `-1020`: a venue not on this surface, with the venues that are. Cached like the native
    /// `unknown-venue` only when `well_formed` (a spelling a venue id can have); otherwise not,
    /// like `invalid-venue`.
    pub fn unknown_venue(venues: Vec<String>, well_formed: bool) -> Self {
        let kind = if well_formed {
            ProblemKind::UnknownVenue
        } else {
            ProblemKind::InvalidVenue
        };
        RefError {
            policy: kind.cache_policy(),
            extra: vec![("venues", json!(venues))],
            ..Self::new(
                404,
                -1020,
                "This operation is not supported. Unknown venue; see venues.",
            )
        }
    }

    /// `-1001`: the host is not ready.
    pub fn not_ready() -> Self {
        Self::retry(
            503,
            -1001,
            "Internal error; unable to process your request. Please try again.",
            RETRY_AFTER_S,
        )
    }

    fn retry(status: u16, code: i32, msg: &'static str, s: u32) -> Self {
        RefError {
            retry_after_s: Some(s),
            extra: vec![("retryAfterS", json!(s))],
            ..Self::new(status, code, msg)
        }
    }

    /// The server's own error on a reference path (no route, a method other than `GET` and
    /// `HEAD`, a connection over the cap, a header it cannot send), keeping its status.
    pub fn server(kind: ProblemKind) -> Self {
        match kind {
            ProblemKind::UnknownRoute | ProblemKind::MethodNotAllowed => {
                Self::new(kind.status(), -1020, UNSUPPORTED)
            }
            ProblemKind::Overloaded => Self::retry(
                429,
                -1003,
                "Too much request weight used; retry after the given seconds.",
                1,
            ),
            ProblemKind::NotReady | ProblemKind::NotWarm => Self::not_ready(),
            _ => Self::new(kind.status(), -1000, UNKNOWN),
        }
    }

    /// A refused parameter. A route taking no parameter refuses only an unknown key or an empty
    /// query segment; the routes that take one add the per-parameter codes.
    pub fn refused(e: &ParamError) -> Self {
        match e.kind {
            ProblemKind::UnknownParameter => {
                Self::new(400, -1103, "An unknown parameter was sent.")
            }
            ProblemKind::RepeatedParameter => {
                Self::new(400, -1101, "Duplicate values for a parameter detected.")
            }
            _ => Self::new(400, -1100, "Illegal characters found in a parameter."),
        }
    }

    pub fn response(&self) -> FtResponse {
        let mut body = Map::new();
        body.insert("code".into(), json!(self.code));
        body.insert("msg".into(), json!(self.msg));
        for (k, v) in &self.extra {
            body.insert((*k).into(), v.clone());
        }
        let mut bytes = serde_json::to_vec(&Value::Object(body)).unwrap_or_default();
        bytes.push(b'\n');
        let mut headers = vec![("Cache-Control", cache_control(self.policy).to_string())];
        if let Some(s) = self.retry_after_s {
            headers.push(("Retry-After", s.to_string()));
        }
        FtResponse {
            status: self.status,
            content_type: JSON,
            headers,
            body: bytes,
        }
    }
}

/// A `200` JSON answer on a reference path.
pub fn ok(body: &Value, policy: CachePolicy) -> FtResponse {
    let mut bytes = serde_json::to_vec(body).unwrap_or_default();
    bytes.push(b'\n');
    FtResponse {
        status: 200,
        content_type: JSON,
        headers: vec![("Cache-Control", cache_control(policy).into())],
        body: bytes,
    }
}

fn alphanumeric(s: &str) -> bool {
    !s.is_empty() && s.bytes().all(|b| b.is_ascii_alphanumeric())
}

/// The reference symbol of a venue symbol, or `None` when the instrument stays off this surface:
/// a venue symbol that is not `[A-Za-z0-9]+`, or a result longer than [`MAX_SYMBOL_BYTES`].
pub fn compose(venue_symbol: &str, currency: &str) -> Option<String> {
    (alphanumeric(venue_symbol) && venue_symbol.len() + currency.len() <= MAX_SYMBOL_BYTES)
        .then(|| format!("{venue_symbol}{currency}"))
}

/// The venue symbol a reference symbol names, or `None` when it names none: longer than
/// [`MAX_SYMBOL_BYTES`], not ending in `currency`, or leaving something that is not
/// `[A-Za-z0-9]+`. The inverse of [`compose`].
pub fn strip<'a>(symbol: &'a str, currency: &str) -> Option<&'a str> {
    if symbol.len() > MAX_SYMBOL_BYTES {
        return None;
    }
    symbol
        .strip_suffix(currency)
        .filter(|venue_symbol| alphanumeric(venue_symbol))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compose_appends_the_currency_verbatim() {
        assert_eq!(compose("BTC", "USDC").as_deref(), Some("BTCUSDC"));
        assert_eq!(compose("kPEPE", "USDC").as_deref(), Some("kPEPEUSDC"));
        for refused in ["", "xyz:BTC", "BTC/USD", "BTC-PERP", "B.TC", "BTC ", "ÄBC"] {
            assert_eq!(compose(refused, "USDC"), None, "{refused}");
        }
        let longest = "A".repeat(MAX_SYMBOL_BYTES - 4);
        assert!(compose(&longest, "USDC").is_some());
        assert_eq!(compose(&format!("{longest}A"), "USDC"), None);
    }

    #[test]
    fn strip_is_the_inverse_of_compose() {
        assert_eq!(strip("BTCUSDC", "USDC"), Some("BTC"));
        assert_eq!(strip("kPEPEUSDC", "USDC"), Some("kPEPE"));
        for symbol in ["BTC", "kPEPE", "A1"] {
            assert_eq!(
                strip(&compose(symbol, "USDC").unwrap(), "USDC"),
                Some(symbol)
            );
        }
        // No suffix, the suffix alone, a separator, another case of the suffix, too long.
        for refused in [
            "BTC",
            "USDC",
            "BTCUSDT",
            "BTC-USDC",
            "xyz:BTCUSDC",
            "BTCusdc",
            "",
        ] {
            assert_eq!(strip(refused, "USDC"), None, "{refused}");
        }
        let long = format!("{}USDC", "A".repeat(MAX_SYMBOL_BYTES - 3));
        assert_eq!(strip(&long, "USDC"), None);
    }

    fn body(e: &RefError) -> Value {
        serde_json::from_slice(&e.response().body).unwrap()
    }

    #[test]
    fn an_error_is_a_json_code_and_msg() {
        let r = RefError::unsupported().response();
        assert_eq!(r.status, 404);
        assert_eq!(r.content_type, "application/json");
        assert_eq!(
            body(&RefError::unsupported()),
            json!({"code": -1020, "msg": "This operation is not supported."})
        );
    }

    #[test]
    fn server_errors_keep_their_status() {
        for (kind, status, code) in [
            (ProblemKind::UnknownRoute, 404, -1020),
            (ProblemKind::MethodNotAllowed, 405, -1020),
            (ProblemKind::Overloaded, 429, -1003),
            (ProblemKind::InternalError, 500, -1000),
            (ProblemKind::NotReady, 503, -1001),
        ] {
            let e = RefError::server(kind);
            assert_eq!((e.status, e.code), (status, code), "{kind:?}");
            assert_eq!(body(&e)["code"], code);
            assert_eq!(e.policy, CachePolicy::NoStore, "{kind:?}");
        }
        let r = RefError::server(ProblemKind::Overloaded).response();
        assert!(r.headers.contains(&("Retry-After", "1".into())));
        assert_eq!(
            body(&RefError::server(ProblemKind::Overloaded))["retryAfterS"],
            1
        );
    }

    #[test]
    fn an_unknown_venue_is_cached_and_lists_the_venues() {
        let e = RefError::unknown_venue(vec!["hyperliquid".into()], true);
        assert_eq!((e.status, e.code), (404, -1020));
        assert_eq!(e.policy, CachePolicy::Negative);
        assert_eq!(body(&e)["venues"], json!(["hyperliquid"]));
        let e = RefError::unknown_venue(Vec::new(), false);
        assert_eq!((e.status, e.code), (404, -1020));
        assert_eq!(e.policy, CachePolicy::NoStore);
    }
}
