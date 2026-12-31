//! What the market-data server says about itself: the `GET /` index, `/openapi.json`, `/llms.txt`
//! and `/robots.txt`.
//!
//! The three files are reviewed text compiled in, so the bytes served are the bytes reviewed. At
//! start-up [`Files::new`] inserts the only values that are not: the base URL into the document's
//! `servers` and in front of each root-relative `llms.txt` link, the terms URL into
//! `info.termsOfService`, and the docs, status and terms links into `llms.txt`. An unset docs or
//! status URL leaves no line, never a placeholder. The links are absolute because a file can reach
//! its reader without the URL it was fetched from: a fetch tool that returns only the body, or a
//! saved document fed to a code generator. The index is rendered by the builder each time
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
/// `servers` in the reviewed document, which the base URL replaces.
const SERVERS_MARKER: &str = r#""servers": [{ "url": "/" }]"#;
/// How a root-relative link target starts in the reviewed `llms.txt`.
const ROOT_LINK: &str = "](/";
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
        let base = urls.links.base.trim_end_matches('/');
        let terms = serde_json::to_string(&*urls.terms).expect("a string serializes");
        let servers = format!(
            r#""servers": [{{ "url": {} }}]"#,
            serde_json::to_string(base).expect("a string serializes")
        );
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
                .replacen(SERVERS_MARKER, &servers, 1)
                .into_bytes()
                .into(),
            // The base goes in before the links line is filled, which holds absolute URLs only.
            llms: LLMS
                .replace(ROOT_LINK, &format!("]({base}/"))
                .replacen(LINKS_MARKER, &links.join("\n"), 1)
                .into_bytes()
                .into(),
            robots: ROBOTS.as_bytes().into(),
        }
    }
}

/// The served venues in allowlist order, each with its example symbol if any entry gives one.
/// Several entries can share a venue id; the first example symbol among them is the venue's.
pub fn venue_examples(allow: &Allowlist) -> Vec<(&str, Option<&str>)> {
    let mut venues: Vec<(&str, Option<&str>)> = Vec::new();
    for f in allow.feeds.iter().filter(|f| !f.status.is_retired()) {
        match venues.iter_mut().find(|(v, _)| *v == &*f.venue) {
            Some((_, example)) => *example = example.or(f.example_symbol.as_deref()),
            None => venues.push((&f.venue, f.example_symbol.as_deref())),
        }
    }
    venues
}

/// The `GET /` body: the served venues in allowlist order, each with its markets list and, where
/// the operator gave an `example_symbol`, an example quote URL. Every URL is absolute.
pub fn render_index(allow: &Allowlist, urls: &IndexUrls) -> Arc<[u8]> {
    let links = &urls.links;
    let base = links.base.trim_end_matches('/');
    let venues: Vec<Value> = venue_examples(allow)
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
    use crate::{
        market_data::{
            allowlist::{AllowedFeed, FeedStatus},
            params::{MARKETS_KEYS, QUOTE_KEYS},
            response::ProblemKind,
            routes::ROUTES,
            testing::Resp,
        },
        sinks::http::percent_decode,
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

    fn active() -> FeedStatus {
        FeedStatus::Active {
            quote_currency: "USDC".into(),
        }
    }

    fn feed(venue: &str, status: FeedStatus, example: Option<&str>) -> AllowedFeed {
        AllowedFeed {
            code: "edge-x".into(),
            venue: venue.into(),
            threshold_ms: 5_000,
            retry_after_s: 5,
            asset_class: None,
            example_symbol: example.map(Arc::from),
            status,
            reference: false,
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
            quote_currency: None,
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
            feed("hyperliquid", active(), None),
            feed("old", retired(), Some("X")),
            feed(
                "hyperliquid-xyz",
                FeedStatus::Halted {
                    quote_currency: "USDC".into(),
                },
                None,
            ),
            feed("hyperliquid", active(), Some("BTC")),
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
        let a = allow(vec![feed("v", active(), Some("xyz:TSLA/B"))]);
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
    fn served_files_link_absolutely_from_the_base() {
        for base in ["https://api.test", "https://api.test/"] {
            let mut u = urls(Some("https://docs.test/"), None);
            u.links.base = base.into();
            let files = Files::new(&u);
            let llms = std::str::from_utf8(&files.llms).unwrap();
            assert!(!llms.contains(ROOT_LINK), "{llms}");
            assert!(llms.contains("[API index](https://api.test/)"), "{llms}");
            assert!(
                llms.contains("[OpenAPI document](https://api.test/openapi.json)"),
                "{llms}"
            );
            assert!(llms.contains("[Docs](https://docs.test/)"), "{llms}");
            let doc: Value = serde_json::from_slice(&files.openapi).unwrap();
            assert_eq!(doc["servers"], json!([{ "url": "https://api.test" }]));
        }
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
    fn openapi_carries_the_terms_and_base_urls_and_nothing_else_changes() {
        assert_eq!(OPENAPI.matches(TERMS_MARKER).count(), 1);
        assert_eq!(OPENAPI.matches(SERVERS_MARKER).count(), 1);
        let served = Files::new(&urls(Some("https://docs.test/"), None)).openapi;
        let doc: Value = serde_json::from_slice(&served).unwrap();
        assert_eq!(doc["info"]["termsOfService"], "https://terms.test/t");
        let mut reviewed = document();
        reviewed["info"]["termsOfService"] = json!("https://terms.test/t");
        reviewed["servers"] = json!([{ "url": "https://api.test" }]);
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

    /// The OpenAPI 3.1 meta-schema, entry point first: `$id` and text of each document, vendored
    /// so no test reaches the network (`tests/fixtures/PROVENANCE.md`).
    const OAS_31: [(&str, &str); 4] = [
        (
            "https://spec.openapis.org/oas/3.1/schema-base/2026-11-05",
            include_str!("../../../tests/fixtures/openapi-3.1/schema-base-2026-11-05.json"),
        ),
        (
            "https://spec.openapis.org/oas/3.1/schema/2026-11-05",
            include_str!("../../../tests/fixtures/openapi-3.1/schema-2026-11-05.json"),
        ),
        (
            "https://spec.openapis.org/oas/3.1/dialect/2024-11-10",
            include_str!("../../../tests/fixtures/openapi-3.1/dialect-2024-11-10.json"),
        ),
        (
            "https://spec.openapis.org/oas/3.1/meta/2024-11-10",
            include_str!("../../../tests/fixtures/openapi-3.1/meta-2024-11-10.json"),
        ),
    ];

    /// A compiler that loads no URL, so every schema it compiles was added to it, with formats
    /// asserted rather than annotated.
    fn compiler() -> boon::Compiler {
        let mut c = boon::Compiler::new();
        c.use_loader(Box::new(boon::SchemeUrlLoader::new()));
        c.enable_format_assertions();
        c
    }

    /// What schema `at` reports against `instance`; empty when it is valid.
    fn errors(schemas: &boon::Schemas, at: boon::SchemaIndex, instance: &Value) -> String {
        match schemas.validate(instance, at) {
            Ok(()) => String::new(),
            Err(e) => format!("{e:#}"),
        }
    }

    #[test]
    fn openapi_is_a_valid_openapi_3_1_document() {
        let mut c = compiler();
        for (uri, text) in OAS_31 {
            c.add_resource(uri, serde_json::from_str(text).unwrap())
                .unwrap();
        }
        let mut schemas = boon::Schemas::new();
        let oas = c.compile(OAS_31[0].0, &mut schemas).unwrap();
        let served = Files::new(&urls(Some("https://docs.test/"), Some("https://s.test/")));
        for doc in [document(), serde_json::from_slice(&served.openapi).unwrap()] {
            let errors = errors(&schemas, oas, &doc);
            assert!(errors.is_empty(), "{errors}");
        }
        // The meta-schema checks the operations and, through the dialect, every Schema Object.
        let mut broken = document();
        broken["paths"]["/"]["get"]["responses"]["200"]
            .as_object_mut()
            .unwrap()
            .remove("description");
        assert!(schemas.validate(&broken, oas).is_err());
        let mut broken = document();
        broken["components"]["schemas"]["Level"]["required"] = json!("price");
        assert!(schemas.validate(&broken, oas).is_err());
    }

    /// The document as a schema resource, so a schema taken from it resolves its `$ref`s.
    struct Doc {
        doc: Value,
        /// Behind a `RefCell` because the schemas compiled are borrowed from `doc`.
        compiled: std::cell::RefCell<Compiled>,
    }

    struct Compiled {
        compiler: boon::Compiler,
        schemas: boon::Schemas,
        /// Schemas added so far, which names the next one's URI.
        added: usize,
    }

    impl Doc {
        const URI: &'static str = "https://md.test/openapi.json";

        fn new() -> Self {
            let doc = document();
            let mut c = compiler();
            c.add_resource(Self::URI, doc.clone()).unwrap();
            Doc {
                doc,
                compiled: Compiled {
                    compiler: c,
                    schemas: boon::Schemas::new(),
                    added: 0,
                }
                .into(),
            }
        }

        /// `v` with its Reference Object followed, if it is one.
        fn deref<'a>(&'a self, v: &'a Value) -> &'a Value {
            match v["$ref"].as_str() {
                Some(r) => self.doc.pointer(r.strip_prefix('#').unwrap()).unwrap(),
                None => v,
            }
        }

        /// What `schema`, a Schema Object in the document, reports against `instance`; empty
        /// when it is valid.
        fn errors(&self, schema: &Value, instance: &Value) -> String {
            fn absolute(v: &mut Value) {
                match v {
                    Value::Object(m) => {
                        if let Some(Value::String(r)) = m.get_mut("$ref") {
                            *r = format!("{}{r}", Doc::URI);
                        }
                        m.values_mut().for_each(absolute);
                    }
                    Value::Array(a) => a.iter_mut().for_each(absolute),
                    _ => {}
                }
            }
            let mut schema = schema.clone();
            absolute(&mut schema);
            let c = &mut *self.compiled.borrow_mut();
            c.added += 1;
            let uri = format!("https://md.test/schema/{}", c.added);
            c.compiler.add_resource(&uri, schema).unwrap();
            let at = c.compiler.compile(&uri, &mut c.schemas).unwrap();
            errors(&c.schemas, at, instance)
        }

        /// The operation's Parameter Objects, by name.
        fn parameters(&self, method: &str, path: &str) -> Vec<(&str, &Value)> {
            self.doc["paths"][path][method.to_ascii_lowercase()]["parameters"]
                .as_array()
                .unwrap()
                .iter()
                .map(|p| {
                    let p = self.deref(p);
                    (p["name"].as_str().unwrap(), p)
                })
                .collect()
        }

        /// Fails unless the document describes `resp` as an answer to `method target`. Only a
        /// `200` or `308` has its parameters checked: the other answers include refusals of
        /// parameters the document rejects.
        fn check(&self, method: &str, target: &str, resp: &Resp) {
            let (path, query) = target.split_once('?').unwrap_or((target, ""));
            let at = format!("{method} {target} -> {}", resp.status);
            if matches!(resp.status, 200 | 308) {
                let params = self.parameters(method, path);
                for pair in query.split('&').filter(|p| !p.is_empty()) {
                    let (k, v) = pair.split_once('=').unwrap();
                    let (_, p) = params
                        .iter()
                        .find(|(name, _)| *name == k)
                        .unwrap_or_else(|| panic!("{at}: {k} is not a parameter"));
                    let errors = self.errors(&p["schema"], &json!(percent_decode(v)));
                    assert!(errors.is_empty(), "{at}: {k}: {errors}");
                }
                for (name, p) in &params {
                    let sent = query
                        .split('&')
                        .any(|pair| pair.split('=').next() == Some(name));
                    assert!(sent || p["required"] != true, "{at}: {name} is required");
                }
            }
            let op = &self.doc["paths"][path][method.to_ascii_lowercase()];
            let documented = op["responses"]
                .get(resp.status.to_string())
                .unwrap_or_else(|| panic!("{at}: the status is not listed"));
            let documented = self.deref(documented);
            for (name, header) in documented["headers"].as_object().unwrap() {
                let header = self.deref(header);
                let Some(value) = resp.header(name) else {
                    assert_ne!(header["required"], true, "{at}: {name} is required");
                    continue;
                };
                let value = match header["schema"]["type"].as_str() {
                    Some("integer") => json!(value.parse::<i64>().unwrap()),
                    _ => json!(value),
                };
                let errors = self.errors(&header["schema"], &value);
                assert!(errors.is_empty(), "{at}: {name}: {errors}");
            }
            let content_type = resp.header("content-type").unwrap();
            let media = documented["content"]
                .get(content_type)
                .unwrap_or_else(|| panic!("{at}: {content_type} is not listed"));
            let body = if content_type.ends_with("json") {
                serde_json::from_slice(&resp.body).unwrap()
            } else {
                json!(std::str::from_utf8(&resp.body).unwrap())
            };
            let errors = self.errors(&media["schema"], &body);
            assert!(errors.is_empty(), "{at}: {errors}");
        }
    }

    /// The test snapshot: the fixture, current for an hour, plus `hyperliquid-xyz` listing
    /// `xyz:TSLA` for the `builder_dex` examples, and the index rendered from an allowlist of the
    /// served venues.
    fn served_snapshot() -> crate::market_data::snapshot::MarketDataSnapshot {
        use crate::market_data::{
            snapshot::{
                ChannelState, ExpectedCode, InstrumentEntry, MarketDataSnapshot, VenueParts,
            },
            testing::{self, fixture_parts, route_config, VENUE},
        };
        const XYZ: &str = "hyperliquid-xyz";
        let mut p = fixture_parts();
        p.host.interval_ns = 3_600_000_000_000;
        let xyz_channel = p.channels.len() as u16;
        p.channels.push(ChannelState {
            code: "edge-hyper-xyz-tob".into(),
            venue: XYZ.into(),
            category: "xyz-perps".into(),
            ..p.channels[0].clone()
        });
        let mut key = testing::key(0, 1);
        key.0 = crate::model::SourceKey::new(7, "HYPERLIQUID".into());
        key.1 = "xyz-perps".into();
        p.entries.push(InstrumentEntry {
            key,
            venue: XYZ.into(),
            symbol: "xyz:TSLA".into(),
            channels: vec![xyz_channel],
            ..p.entries[0].clone()
        });
        p.cold.push(crate::market_data::snapshot::ColdEntry {
            venue: VENUE.into(),
            symbol: "DELISTED".into(),
            key: testing::key(0, 999_999),
            retry_after_s: None,
        });
        p.venues.push(VenueParts {
            venue: XYZ.into(),
            codes: vec![ExpectedCode {
                code: "edge-hyper-xyz-tob".into(),
                registered: true,
                channels: Vec::new(),
            }],
        });
        let cfg = route_config();
        let urls = IndexUrls {
            links: cfg.links,
            status: Some("https://status.example".into()),
            terms: testing::TERMS_URL.into(),
        };
        let allow = allow(vec![
            feed(VENUE, active(), Some(testing::FRESH)),
            feed(XYZ, active(), Some("xyz:TSLA")),
        ]);
        p.index = render_index(&allow, &urls);
        MarketDataSnapshot::from_parts(p)
    }

    /// A route's answers, built in process so the server's own (`408`, `429`, `500`) are among
    /// them, each passed through `finish` as the server does, and checked against the document.
    #[test]
    fn every_response_matches_the_document() {
        use crate::{
            market_data::{
                routes::{finish, route, server_problem, shed_response},
                server::{Request, RequestCtx},
                snapshot::MarketDataSnapshot,
                testing::{
                    self, AMBIGUOUS, FILLING_VENUE, FRESH, HALTED, NOT_WARM, QUIET, RETIRED, STALE,
                    VENUE,
                },
            },
            model::now_ns,
        };
        let doc = Doc::new();
        let cfg = testing::route_config();

        let get = |target: &str| {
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
                key_encoded,
                params,
                raw_query: query.into(),
                ..Request::default()
            }
        };
        let ctx = |snapshot| RequestCtx {
            snapshot: Arc::new(snapshot),
            now_ns: now_ns(),
            config: Arc::new(cfg.clone()),
        };
        let resp = |mut r: crate::market_data::server::FtResponse, req: &Request| {
            finish(&mut r, req, &cfg);
            let mut headers: Vec<(String, String)> = r
                .headers
                .into_iter()
                .map(|(n, v)| (n.to_owned(), v))
                .collect();
            headers.push(("Content-Type".into(), r.content_type.into()));
            Resp {
                status: r.status,
                headers,
                body: r.body,
            }
        };
        let mut down = testing::fixture_parts();
        down.host.dz_connected = false;
        let (up, down) = (
            ctx(served_snapshot()),
            ctx(MarketDataSnapshot::from_parts(down)),
        );
        let q = |rest: &str| format!("/v1/quote?venue={VENUE}&{rest}");
        let mut targets: Vec<String> = vec![
            q(&format!("symbol={FRESH}")),
            q(&format!("symbol={FRESH}&client=docs")),
            q("symbol=%42TC"),
            q("id=1:hl-perps:0:1"),
            q(&format!("symbol={QUIET}")),
            q(&format!("symbol={STALE}")),
            q(&format!("symbol={HALTED}")),
            q(&format!("symbol={NOT_WARM}")),
            q(&format!("symbol={AMBIGUOUS}")),
            q(&format!("symbol={RETIRED}")),
            q("symbol=NOPE"),
            q("symbol=DELISTED"),
            q("symbol=BTC&symbol=BTC"),
            q("symbol=BTC&x=1"),
            q("id=1:x"),
            format!("/v1/quote?venue={VENUE}"),
            format!("/v1/quote?venue={FILLING_VENUE}&symbol=X"),
            "/v1/quote?venue=Hyperliquid&symbol=BTC".into(),
            "/v1/quote?venue=nonesuch&symbol=BTC".into(),
            format!("/v1/markets?venue={VENUE}"),
            format!("/v1/markets?venue={VENUE}&cursor=1:hl-perps:0:1"),
            format!("/v1/markets?venue={VENUE}&cursor=1:hl-perps:0:999999"),
        ];
        for (_, path, ..) in ROUTES.iter().filter(|r| r.2.is_empty()) {
            targets.push((*path).into());
            targets.push(format!("{path}?client=docs"));
            targets.push(format!("{path}?x=1"));
        }
        let mut codes = Vec::new();
        let mut check = |target: &str, r: Resp| {
            doc.check("GET", target, &r);
            if r.header("content-type") == Some("application/problem+json") {
                codes.push(r.json()["code"].as_str().unwrap().to_owned());
            }
        };
        for t in &targets {
            let req = get(t);
            check(t, resp(route(&req, &up), &req));
        }
        let t = q(&format!("symbol={FRESH}"));
        let req = get(&t);
        check(&t, resp(route(&req, &down), &req));
        // What the server answers itself, on any route.
        for kind in [
            ProblemKind::BodyNotAllowed,
            ProblemKind::MalformedRequest,
            ProblemKind::MethodNotAllowed,
            ProblemKind::RequestTimeout,
            ProblemKind::InternalError,
        ] {
            check(
                "/v1/quote",
                resp(
                    server_problem(kind, &Request::default(), &cfg),
                    &Request::default(),
                ),
            );
        }
        check(
            "/v1/quote",
            resp(
                shed_response(&Request::default(), &cfg),
                &Request::default(),
            ),
        );
        // `unknown-route` is the one answer on a path the document cannot list.
        let req = get("/nope");
        let r = resp(route(&req, &up), &req);
        assert_eq!(r.json()["code"], "unknown-route");
        doc.check("GET", "/v1/quote", &r);
        codes.push("unknown-route".into());

        for kind in ProblemKind::ALL {
            assert!(codes.iter().any(|c| c == kind.slug()), "{}", kind.slug());
        }
    }

    /// Each operation's named examples, `(name, target)`: the parameters carrying an example of
    /// that name make one request. A required parameter must carry every name its operation uses,
    /// and each example must match its parameter's schema.
    fn named_examples(doc: &Doc) -> Vec<(String, String)> {
        let mut out = Vec::new();
        for (method, path, ..) in ROUTES {
            let params = doc.parameters(method, path);
            let mut names: Vec<&str> = params
                .iter()
                .filter_map(|(_, p)| p["examples"].as_object())
                .flat_map(|e| e.keys().map(String::as_str))
                .collect();
            names.sort_unstable();
            names.dedup();
            let required = params.iter().any(|(_, p)| p["required"] == true);
            assert!(!required || !names.is_empty(), "{path} has no example");
            for name in names {
                let mut query = Vec::new();
                for (key, p) in &params {
                    match p["examples"].get(name) {
                        Some(example) => {
                            let value = &doc.deref(example)["value"];
                            let errors = doc.errors(&p["schema"], value);
                            assert!(errors.is_empty(), "{path} {name} {key}: {errors}");
                            query.push(format!("{key}={}", value.as_str().unwrap()));
                        }
                        None => assert_ne!(p["required"], true, "{path} {name} lacks {key}"),
                    }
                }
                out.push((name.to_owned(), format!("{path}?{}", query.join("&"))));
            }
        }
        out
    }

    /// Every named example, sent to a server over the test snapshot, is a `200` the document
    /// describes.
    #[test]
    fn named_examples_answer_200_from_a_test_server() {
        let doc = Doc::new();
        let examples = named_examples(&doc);
        // The document's description names the first.
        for want in [
            ("native", "/v1/quote?venue=hyperliquid&symbol=BTC"),
            ("builder_dex", "/v1/markets?venue=hyperliquid-xyz"),
        ] {
            assert!(
                examples
                    .iter()
                    .any(|(n, t)| (n.as_str(), t.as_str()) == want),
                "{examples:?}"
            );
        }
        let addr = crate::market_data::testing::spawn(served_snapshot());
        for (name, target) in &examples {
            let r = crate::market_data::testing::request(addr, "GET", target);
            assert_eq!(
                r.status,
                200,
                "{name}: {target}: {}",
                String::from_utf8_lossy(&r.body)
            );
            doc.check("GET", target, &r);
        }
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
