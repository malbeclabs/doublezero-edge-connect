//! What the market-data server says about itself: the `GET /` index, `/openapi.json`, `/llms.txt`
//! and `/robots.txt`.
//!
//! The three files are reviewed text compiled in, so the bytes served are the bytes reviewed. At
//! start-up [`Files::new`] inserts the only values that are not: the terms URL into the document's
//! `info.termsOfService`, and the docs, status and terms links into `llms.txt`. An unset docs or
//! status URL leaves no line, never a placeholder. The index is rendered by the builder each time
//! the allowlist loads ([`render_index`]), so a venue taken off the allowlist leaves it in the same
//! snapshot that stops serving it. Neither the index nor `llms.txt` reads the catalog: both are
//! indexable, and a symbol is publisher text.

use std::sync::Arc;

use serde_json::{json, Value};

use super::{allowlist::Allowlist, native::Links};

const OPENAPI: &str = include_str!("openapi.json");
const LLMS: &str = include_str!("llms.txt");
const ROBOTS: &str = include_str!("robots.txt");
/// `info.termsOfService` in the reviewed document, quotes included, so the file is valid as it is.
const TERMS_MARKER: &str = "\"https://terms.invalid/\"";
/// The `llms.txt` line its docs, status and terms links replace.
const LINKS_MARKER: &str = "<!-- links -->";

const NAME: &str = "DoubleZero market data API";
const DESCRIPTION: &str = "Free, keyless current quotes for instruments on DoubleZero Edge \
                           feeds. One named instrument per request.";

/// The URLs the index and `llms.txt` link to, each checked by
/// [`check_url`](super::native::check_url) at start-up.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct IndexUrls {
    /// The base, docs and attribution URLs.
    pub links: Links,
    /// The status page; `None` while it is not published.
    pub status: Option<Arc<str>>,
    pub terms: Arc<str>,
}

/// The three files as served, built once at start-up.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Files {
    pub openapi: Arc<[u8]>,
    pub llms: Arc<[u8]>,
    pub robots: Arc<[u8]>,
}

impl Files {
    pub fn new(urls: &IndexUrls) -> Self {
        let terms = serde_json::to_string(&*urls.terms).expect("a string serializes");
        let mut links = Vec::new();
        if let Some(docs) = &urls.links.docs {
            links.push(format!(
                "- [Docs]({docs}): the guide, limits, and what each error means"
            ));
        }
        if let Some(status) = &urls.status {
            links.push(format!(
                "- [Status]({status}): whether the API is up and its data current"
            ));
        }
        links.push(format!(
            "- [Terms]({}): calling the API accepts the Protocol T&Cs and any feed-specific \
             T&Cs that apply",
            urls.terms
        ));
        Files {
            openapi: OPENAPI
                .replacen(TERMS_MARKER, &terms, 1)
                .into_bytes()
                .into(),
            llms: LLMS
                .replacen(LINKS_MARKER, &links.join("\n"), 1)
                .into_bytes()
                .into(),
            robots: ROBOTS.as_bytes().into(),
        }
    }
}

/// The `GET /` body: the served venues in allowlist order, each with its markets list and, where
/// the operator gave an `example_symbol`, an example quote URL. Every URL is absolute.
pub fn render_index(allow: &Allowlist, urls: &IndexUrls) -> Arc<[u8]> {
    let links = &urls.links;
    let base = links.base.trim_end_matches('/');
    // Several entries can share a venue id; the first example symbol among them is the venue's.
    let mut venues: Vec<(&str, Option<&str>)> = Vec::new();
    for f in allow.feeds.iter().filter(|f| !f.status.is_retired()) {
        match venues.iter_mut().find(|(v, _)| *v == &*f.venue) {
            Some((_, example)) => *example = example.or(f.example_symbol.as_deref()),
            None => venues.push((&f.venue, f.example_symbol.as_deref())),
        }
    }
    let venues: Vec<Value> = venues
        .into_iter()
        .map(|(venue, example)| {
            let mut v = json!({ "venue": venue, "markets": links.markets(venue, None) });
            if let Some(symbol) = example {
                v["example_quote"] = json!(links.quote_by_symbol(venue, symbol));
            }
            v
        })
        .collect();
    let mut index = json!({
        "name": NAME,
        "description": DESCRIPTION,
        "openapi": format!("{base}/openapi.json"),
        "llms_txt": format!("{base}/llms.txt"),
        "terms": &*urls.terms,
        "venues": venues,
        "attribution": { "source": "DoubleZero", "url": &*links.attribution },
    });
    if let Some(docs) = &links.docs {
        index["docs"] = json!(&**docs);
    }
    if let Some(status) = &urls.status {
        index["status"] = json!(&**status);
    }
    let mut body = serde_json::to_vec(&index).expect("a JSON value serializes");
    body.push(b'\n');
    body.into()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::market_data::{
        allowlist::{AllowedFeed, FeedStatus},
        params::{MARKETS_KEYS, QUOTE_KEYS},
        response::ProblemKind,
        routes::ROUTES,
    };

    fn urls(docs: Option<&str>, status: Option<&str>) -> IndexUrls {
        IndexUrls {
            links: Links {
                base: "https://api.test".into(),
                docs: docs.map(Arc::from),
                attribution: "https://doublezero.xyz".into(),
            },
            status: status.map(Arc::from),
            terms: "https://terms.test/t".into(),
        }
    }

    fn feed(venue: &str, status: FeedStatus, example: Option<&str>) -> AllowedFeed {
        AllowedFeed {
            code: "edge-x".into(),
            venue: venue.into(),
            quote_currency: Some("USDC".into()),
            threshold_ms: 5_000,
            retry_after_s: 5,
            asset_class: None,
            example_symbol: example.map(Arc::from),
            status,
            registry_scope: None,
        }
    }

    fn allow(feeds: Vec<AllowedFeed>) -> Allowlist {
        Allowlist {
            feeds,
            sha256: [0; 32],
        }
    }

    fn index(a: &Allowlist, u: &IndexUrls) -> Value {
        serde_json::from_slice(&render_index(a, u)).unwrap()
    }

    fn retired() -> FeedStatus {
        FeedStatus::Retired {
            reason: "r".into(),
            date: "2026-11-30".into(),
            instruments: Vec::new(),
            source_id: None,
            category: None,
            channels: Vec::new(),
        }
    }

    fn document() -> Value {
        serde_json::from_str(OPENAPI).expect("openapi.json is JSON")
    }

    #[test]
    fn index_links_the_api_routes_absolutely() {
        let i = index(&allow(Vec::new()), &urls(None, None));
        assert_eq!(i["openapi"], "https://api.test/openapi.json");
        assert_eq!(i["llms_txt"], "https://api.test/llms.txt");
        assert_eq!(i["terms"], "https://terms.test/t");
        assert_eq!(i["attribution"]["url"], "https://doublezero.xyz");
    }

    #[test]
    fn index_lists_served_venues_once_in_allowlist_order() {
        let a = allow(vec![
            feed("hyperliquid", FeedStatus::Active, None),
            feed("old", retired(), Some("X")),
            feed("hyperliquid-xyz", FeedStatus::Halted, None),
            feed("hyperliquid", FeedStatus::Active, Some("BTC")),
        ]);
        let i = index(&a, &urls(None, None));
        let venues = i["venues"].as_array().unwrap();
        assert_eq!(venues.len(), 2);
        assert_eq!(venues[0]["venue"], "hyperliquid");
        assert_eq!(
            venues[0]["markets"],
            "https://api.test/v1/markets?venue=hyperliquid"
        );
        // The second entry of a venue supplies its example when the first has none.
        assert_eq!(
            venues[0]["example_quote"],
            "https://api.test/v1/quote?venue=hyperliquid&symbol=BTC"
        );
        assert_eq!(
            venues[1]["markets"],
            "https://api.test/v1/markets?venue=hyperliquid-xyz"
        );
        assert!(venues[1].get("example_quote").is_none());
    }

    #[test]
    fn index_example_is_a_canonical_quote_url() {
        let a = allow(vec![feed("v", FeedStatus::Active, Some("xyz:TSLA/B"))]);
        assert_eq!(
            index(&a, &urls(None, None))["venues"][0]["example_quote"],
            "https://api.test/v1/quote?venue=v&symbol=xyz:TSLA/B"
        );
    }

    #[test]
    fn index_omits_unset_links() {
        let body = render_index(&allow(Vec::new()), &urls(None, None));
        let text = std::str::from_utf8(&body).unwrap();
        assert!(
            !text.contains("\"docs\"") && !text.contains("\"status\""),
            "{text}"
        );
        let i = index(
            &allow(Vec::new()),
            &urls(Some("https://docs.test/"), Some("https://status.test/")),
        );
        assert_eq!(i["docs"], "https://docs.test/");
        assert_eq!(i["status"], "https://status.test/");
    }

    #[test]
    fn robots_allows_every_path() {
        let files = Files::new(&urls(None, None));
        let robots = std::str::from_utf8(&files.robots).unwrap();
        assert!(robots.lines().any(|l| l == "User-agent: *"));
        assert!(robots.lines().any(|l| l == "Allow: /"));
        for l in robots.lines() {
            let l = l.to_ascii_lowercase();
            assert!(
                !l.starts_with("crawl-delay")
                    && l.strip_prefix("disallow:")
                        .is_none_or(|v| v.trim().is_empty()),
                "{l}"
            );
        }
    }

    #[test]
    fn llms_lists_docs_and_status_only_when_set_and_the_terms_always() {
        for (docs, status) in [
            (None, None),
            (Some("https://docs.test/"), None),
            (None, Some("https://status.test/")),
            (Some("https://docs.test/"), Some("https://status.test/")),
        ] {
            let files = Files::new(&urls(docs, status));
            let llms = std::str::from_utf8(&files.llms).unwrap();
            assert!(!llms.contains(LINKS_MARKER));
            assert_eq!(
                llms.contains("- [Docs](https://docs.test/)"),
                docs.is_some()
            );
            assert_eq!(
                llms.contains("- [Status](https://status.test/)"),
                status.is_some()
            );
            assert_eq!(llms.matches("- [Terms](https://terms.test/t)").count(), 1);
            assert!(!llms.contains("[Docs]") || docs.is_some());
            assert!(!llms.contains("[Status]") || status.is_some());
        }
    }

    #[test]
    fn the_templates_carry_no_hostname() {
        assert!(!LLMS.contains("://"));
        assert!(!ROBOTS.contains("://"));
        assert_eq!(document()["servers"], json!([{ "url": "/" }]));
    }

    #[test]
    fn llms_relative_links_are_routes() {
        let mut rest = LLMS;
        let mut seen = 0;
        while let Some(at) = rest.find("](/") {
            let target = &rest[at + 2..];
            let end = target.find(')').unwrap();
            let path = target[..end].split('?').next().unwrap();
            assert!(ROUTES.iter().any(|r| r.1 == path), "{path}");
            seen += 1;
            rest = &target[end..];
        }
        assert_eq!(seen, 2);
    }

    #[test]
    fn openapi_carries_the_terms_url_and_nothing_else_changes() {
        assert_eq!(OPENAPI.matches(TERMS_MARKER).count(), 1);
        let served = Files::new(&urls(Some("https://docs.test/"), None)).openapi;
        let doc: Value = serde_json::from_slice(&served).unwrap();
        assert_eq!(doc["info"]["termsOfService"], "https://terms.test/t");
        let mut reviewed = document();
        reviewed["info"]["termsOfService"] = json!("https://terms.test/t");
        assert_eq!(doc, reviewed);
        assert!(!std::str::from_utf8(&served)
            .unwrap()
            .contains("terms.invalid"));
    }

    /// `(method, path)` in the document equals the table `route()` dispatches from, and each
    /// operation lists exactly the parameters its route takes, `client` included.
    #[test]
    fn openapi_routes_and_parameters_match_the_router() {
        let doc = document();
        let mut documented: Vec<(String, String)> = Vec::new();
        for (path, item) in doc["paths"].as_object().unwrap() {
            for method in item.as_object().unwrap().keys() {
                documented.push((method.to_ascii_uppercase(), path.clone()));
            }
        }
        let mut served: Vec<(String, String)> = ROUTES
            .iter()
            .map(|r| (r.0.to_string(), r.1.to_string()))
            .collect();
        documented.sort();
        served.sort();
        assert_eq!(documented, served);
        assert!(doc["paths"].get("/readyz").is_none());

        for (method, path, keys, _) in ROUTES {
            let op = &doc["paths"][path][method.to_ascii_lowercase()];
            let mut names: Vec<String> = op["parameters"]
                .as_array()
                .unwrap()
                .iter()
                .map(|p| {
                    let name = p["$ref"].as_str().unwrap().rsplit('/').next().unwrap();
                    let param = &doc["components"]["parameters"][name];
                    assert_eq!(param["in"], "query", "{name}");
                    param["name"].as_str().unwrap().to_string()
                })
                .collect();
            let mut want: Vec<String> = keys.iter().map(|k| k.to_string()).collect();
            want.push("client".into());
            names.sort();
            want.sort();
            assert_eq!(names, want, "{method} {path}");
        }
        // The data routes' keys are the ones their parsers accept.
        let keys = |p: &str| ROUTES.iter().find(|r| r.1 == p).unwrap().2;
        assert_eq!(keys("/v1/quote"), QUOTE_KEYS);
        assert_eq!(keys("/v1/markets"), MARKETS_KEYS);
    }

    /// Every problem code is named in the document's `code` and in `llms.txt`, under its status.
    #[test]
    fn every_problem_code_is_documented() {
        let doc = document();
        let codes = doc["components"]["schemas"]["Problem"]["properties"]["code"]["oneOf"]
            .as_array()
            .unwrap();
        let mut documented: Vec<&str> =
            codes.iter().map(|c| c["const"].as_str().unwrap()).collect();
        let mut slugs: Vec<&str> = ProblemKind::ALL.iter().map(|k| k.slug()).collect();
        documented.sort_unstable();
        slugs.sort_unstable();
        assert_eq!(documented, slugs);
        for c in codes {
            let kind = ProblemKind::ALL
                .into_iter()
                .find(|k| k.slug() == c["const"])
                .unwrap();
            let status = kind.status().to_string();
            assert!(c["description"].as_str().unwrap().starts_with(&status));
            let line = LLMS
                .split("\n- `")
                .filter(|l| l.starts_with(|c: char| c.is_ascii_digit()))
                .find(|l| l.contains(&format!("`{}`", kind.slug())))
                .unwrap_or_else(|| panic!("{} not in llms.txt", kind.slug()));
            assert!(line.starts_with(&format!("{status}`")), "{}", kind.slug());
        }
    }

    /// An object schema that is not closed lets a renamed field validate.
    #[test]
    fn every_object_schema_is_closed() {
        fn walk(v: &Value, at: &str) {
            match v {
                Value::Object(m) => {
                    let object = match m.get("type") {
                        Some(Value::String(t)) => t == "object",
                        Some(Value::Array(ts)) => ts.iter().any(|t| t == "object"),
                        _ => false,
                    };
                    if object && m.contains_key("properties") {
                        assert_eq!(m.get("unevaluatedProperties"), Some(&json!(false)), "{at}");
                        assert!(m.contains_key("required"), "{at}");
                    }
                    for (k, v) in m {
                        walk(v, &format!("{at}/{k}"));
                    }
                }
                Value::Array(a) => a
                    .iter()
                    .enumerate()
                    .for_each(|(i, v)| walk(v, &format!("{at}/{i}"))),
                _ => {}
            }
        }
        walk(&document(), "#");
    }

    /// Every `$ref` names something the document holds.
    #[test]
    fn every_ref_resolves() {
        fn walk(v: &Value, doc: &Value) {
            match v {
                Value::Object(m) => {
                    if let Some(Value::String(r)) = m.get("$ref") {
                        let pointer = r.strip_prefix('#').unwrap();
                        assert!(doc.pointer(pointer).is_some(), "{r}");
                    }
                    m.values().for_each(|v| walk(v, doc));
                }
                Value::Array(a) => a.iter().for_each(|v| walk(v, doc)),
                _ => {}
            }
        }
        let doc = document();
        walk(&doc, &doc);
    }
}
