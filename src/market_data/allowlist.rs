//! The market-data allowlist: the operator's file naming which feeds the market-data surface
//! serves, under which caller-facing venue id, and what it says about each.
//!
//! **Only allowlisted feeds are served.** Being subscribed is not enough: a feed this host ingests
//! for another reason must never appear on a public surface by accident. The file is therefore the
//! one place that says what is served, and it is validated against the loaded feed registry so a
//! typo cannot quietly serve nothing.
//!
//! ```json
//! {
//!   "version": 1,
//!   "feeds": [
//!     { "code": "edge-hyper-hl-tob", "venue": "hyperliquid", "quote_currency": "USDC",
//!       "threshold_ms": 5000, "status": "active", "example_symbol": "BTC" },
//!     { "code": "edge-hyper-xyz-tob", "venue": "hyperliquid-xyz", "quote_currency": "USDC",
//!       "threshold_ms": 5000, "status": "retiring", "date": "2026-12-15" },
//!     { "code": "edge-example-tob", "venue": "example", "status": "retired",
//!       "reason": "rights withdrawn", "date": "2026-11-30", "instruments": ["ABC"],
//!       "source_id": 7, "category": "example", "channels": [1, 2] }
//!   ]
//! }
//! ```
//!
//! - `code` names a registry row. A served entry (`active`, `retiring`, `halted`) whose code is
//!   not in the registry is refused. A `retired` entry needs no row: a withdrawn feed's row may
//!   have left the registry, and the entry exists to keep answering for it.
//! - `venue` is the id callers send: lowercase `[a-z0-9-]`, 1 to 32 characters, chosen here rather
//!   than derived from the registry's venue name, and stable once published because it is in every
//!   URL. **One id per engine**: the registry files several engines under one name (Hyperliquid's
//!   native perps and each builder DEX are all `HYPERLIQUID`), and one shared id would make every
//!   symbol the engines have in common ambiguous for good. So every row of one registry
//!   `(venue, category)` must carry the same id, and different categories may carry different
//!   ones.
//! - `quote_currency` and `asset_class` are optional and come only from here; the wire does not
//!   state them reliably. `threshold_ms` is the freshness threshold and is required on a served
//!   entry. `retry_after_s` (default 5) is what a cold channel's instruments send in
//!   `Retry-After`. `example_symbol` is an operator-written symbol for documentation examples.
//! - `status` is `active`; `retiring` with a `date`; `halted`, set by an operator and served with
//!   the last values; or `retired` with a `reason` and `date`. A retired entry may list its former
//!   `instruments` and, so an instrument asked for by its native id still gets an answer, the
//!   `source_id`, `category` and `channels` it was served under. Those three are taken from the
//!   registry row while it exists and from the file once it does not. The retired-only fields are
//!   refused on any other status, and every unknown field is refused, so a misspelled optional key
//!   cannot quietly default.
//!
//! The file's SHA-256 is kept so the running copy can be identified against the one on disk.

use std::collections::HashMap;
use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use serde::Deserialize;
use sha2::{Digest, Sha256};

use crate::ingest::feeds::Feed;
use crate::ingest::sources;

/// The only file version this build reads.
pub const SUPPORTED_VERSION: u32 = 1;

/// `retry_after_s` when an entry does not state one.
pub const DEFAULT_RETRY_AFTER_S: u32 = 5;

/// The longest venue id accepted.
pub const MAX_VENUE_ID_LEN: usize = 32;

/// What the allowlist says about a feed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FeedStatus {
    Active,
    /// Served normally; `date` is when it stops, shown to callers.
    Retiring {
        date: Arc<str>,
    },
    /// Set by an operator: served with the last values, marked halted.
    Halted,
    /// No longer served. Its instruments answer as retired, with this reason and date.
    Retired {
        reason: Arc<str>,
        date: Arc<str>,
        /// Former symbols, as the file lists them.
        instruments: Vec<Arc<str>>,
        /// Former native-id parts: from the registry row while it exists, else as written.
        /// `None`/empty when neither states them; such an entry answers by symbol only.
        source_id: Option<u16>,
        category: Option<Arc<str>>,
        channels: Vec<u8>,
    },
}

impl FeedStatus {
    pub fn is_retired(&self) -> bool {
        matches!(self, FeedStatus::Retired { .. })
    }
}

/// One validated allowlist entry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AllowedFeed {
    /// The registry row's group code.
    pub code: Arc<str>,
    /// The caller-facing venue id.
    pub venue: Arc<str>,
    pub quote_currency: Option<Arc<str>>,
    /// Freshness threshold. `0` only on a retired entry that does not state one.
    pub threshold_ms: u32,
    pub retry_after_s: u32,
    pub asset_class: Option<Arc<str>>,
    pub example_symbol: Option<Arc<str>>,
    pub status: FeedStatus,
}

/// The loaded allowlist.
#[derive(Debug, Clone)]
pub struct Allowlist {
    /// In file order.
    pub feeds: Vec<AllowedFeed>,
    /// SHA-256 of the file's bytes as read.
    pub sha256: [u8; 32],
    /// Per feed, the registry `(venue, category)` of its row, `None` for a retired entry with no
    /// row. Parallel to `feeds`.
    rows: Vec<Option<(&'static str, &'static str)>>,
}

impl Allowlist {
    /// The served (non-retired) entry for a registry `(venue, category)`, if any. Every row of one
    /// `(venue, category)` carries the same venue id, so this answers which id a catalog entry is
    /// served under; per-row fields such as `status` and `threshold_ms` are [`Self::by_code`]'s.
    pub fn serves(&self, venue: &str, category: &str) -> Option<&AllowedFeed> {
        self.feeds
            .iter()
            .zip(&self.rows)
            .find(|(f, row)| !f.status.is_retired() && **row == Some((venue, category)))
            .map(|(f, _)| f)
    }

    /// The entry for a group code, retired ones included.
    pub fn by_code(&self, code: &str) -> Option<&AllowedFeed> {
        self.feeds.iter().find(|f| &*f.code == code)
    }
}

/// Why an allowlist was refused.
#[derive(Debug)]
pub enum AllowlistError {
    Read {
        path: PathBuf,
        error: std::io::Error,
    },
    /// Malformed JSON, a missing required field, an unknown field or an unknown status.
    Parse(serde_json::Error),
    UnsupportedVersion(u32),
    DuplicateCode(String),
    /// A served entry names a code the registry does not have.
    UnknownCode(String),
    BadVenueId(String),
    MissingField {
        code: String,
        field: &'static str,
    },
    /// A field that only a retired entry (or only a dated one) may carry.
    FieldNotAllowed {
        code: String,
        field: &'static str,
    },
    BadDate {
        code: String,
        date: String,
    },
    ZeroThreshold(String),
    /// Two entries whose rows share a registry `(venue, category)` name different venue ids.
    SplitVenue {
        registry_venue: String,
        category: String,
        ids: (String, String),
    },
}

impl fmt::Display for AllowlistError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Read { path, error } => {
                write!(f, "reading allowlist {}: {error}", path.display())
            }
            Self::Parse(e) => write!(f, "allowlist is not a valid document: {e}"),
            Self::UnsupportedVersion(v) => write!(
                f,
                "allowlist version {v} is not supported (this build reads {SUPPORTED_VERSION})"
            ),
            Self::DuplicateCode(c) => write!(f, "allowlist lists code {c:?} more than once"),
            Self::UnknownCode(c) => write!(
                f,
                "allowlist serves code {c:?}, which is not in the feed registry"
            ),
            Self::BadVenueId(v) => write!(
                f,
                "allowlist venue id {v:?} must be 1 to {MAX_VENUE_ID_LEN} characters of [a-z0-9-]"
            ),
            Self::MissingField { code, field } => {
                write!(f, "allowlist entry {code:?} needs {field:?} for its status")
            }
            Self::FieldNotAllowed { code, field } => {
                write!(f, "allowlist entry {code:?} may not carry {field:?} with its status")
            }
            Self::BadDate { code, date } => write!(
                f,
                "allowlist entry {code:?} has date {date:?}; expected YYYY-MM-DD"
            ),
            Self::ZeroThreshold(c) => {
                write!(f, "allowlist entry {c:?} has threshold_ms 0")
            }
            Self::SplitVenue {
                registry_venue,
                category,
                ids,
            } => write!(
                f,
                "allowlist names registry venue {registry_venue} category {category} both {:?} and {:?}; \
                 one engine has one venue id",
                ids.0, ids.1
            ),
        }
    }
}

impl std::error::Error for AllowlistError {}

/// The file as written. Every level refuses unknown fields.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FileDoc {
    version: u32,
    feeds: Vec<FileEntry>,
}

#[derive(Deserialize, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
enum FileStatus {
    Active,
    Retiring,
    Halted,
    Retired,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FileEntry {
    code: String,
    venue: String,
    status: FileStatus,
    threshold_ms: Option<u32>,
    retry_after_s: Option<u32>,
    quote_currency: Option<String>,
    asset_class: Option<String>,
    example_symbol: Option<String>,
    date: Option<String>,
    reason: Option<String>,
    instruments: Option<Vec<String>>,
    source_id: Option<u16>,
    category: Option<String>,
    channels: Option<Vec<u8>>,
}

/// Read and validate the allowlist at `path` against the loaded registry rows.
pub fn load(path: &Path, registry: &[Feed]) -> Result<Allowlist, AllowlistError> {
    let bytes = std::fs::read(path).map_err(|error| AllowlistError::Read {
        path: path.to_path_buf(),
        error,
    })?;
    parse(&bytes, registry)
}

/// Validate an allowlist document against the loaded registry rows.
pub fn parse(bytes: &[u8], registry: &[Feed]) -> Result<Allowlist, AllowlistError> {
    let sha256: [u8; 32] = Sha256::digest(bytes).into();
    let doc: FileDoc = serde_json::from_slice(bytes).map_err(AllowlistError::Parse)?;
    if doc.version != SUPPORTED_VERSION {
        return Err(AllowlistError::UnsupportedVersion(doc.version));
    }

    let mut feeds = Vec::with_capacity(doc.feeds.len());
    let mut rows = Vec::with_capacity(doc.feeds.len());
    // Registry (venue, category) -> the venue id the first entry on it chose.
    let mut ids: HashMap<(&'static str, &'static str), Arc<str>> = HashMap::new();

    for e in doc.feeds {
        if feeds.iter().any(|f: &AllowedFeed| *f.code == *e.code) {
            return Err(AllowlistError::DuplicateCode(e.code));
        }
        if !valid_venue_id(&e.venue) {
            return Err(AllowlistError::BadVenueId(e.venue));
        }
        // The first row carrying the code: codes are unique per row in every published registry.
        let row = registry.iter().find(|f| f.code == e.code);
        if row.is_none() && e.status != FileStatus::Retired {
            return Err(AllowlistError::UnknownCode(e.code));
        }
        let venue: Arc<str> = e.venue.as_str().into();
        if let Some(row) = row {
            let key = (row.venue, row.category);
            match ids.get(&key) {
                Some(id) if **id != *venue => {
                    return Err(AllowlistError::SplitVenue {
                        registry_venue: row.venue.to_owned(),
                        category: row.category.to_owned(),
                        ids: (id.to_string(), e.venue),
                    });
                }
                Some(_) => {}
                None => {
                    ids.insert(key, venue.clone());
                }
            }
        }
        rows.push(row.map(|r| (r.venue, r.category)));
        feeds.push(entry(e, venue, row)?);
    }
    Ok(Allowlist {
        feeds,
        sha256,
        rows,
    })
}

/// Validate one entry's status and the fields that depend on it.
fn entry(e: FileEntry, venue: Arc<str>, row: Option<&Feed>) -> Result<AllowedFeed, AllowlistError> {
    let code = e.code;
    let missing = |field| AllowlistError::MissingField {
        code: code.clone(),
        field,
    };
    let not_allowed = |field| AllowlistError::FieldNotAllowed {
        code: code.clone(),
        field,
    };
    let dated = |date: Option<String>| -> Result<Arc<str>, AllowlistError> {
        let date = date.ok_or_else(|| missing("date"))?;
        if !valid_date(&date) {
            return Err(AllowlistError::BadDate {
                code: code.clone(),
                date,
            });
        }
        Ok(date.into())
    };

    if e.status != FileStatus::Retired {
        let retired_only = [
            ("reason", e.reason.is_some()),
            ("instruments", e.instruments.is_some()),
            ("source_id", e.source_id.is_some()),
            ("category", e.category.is_some()),
            ("channels", e.channels.is_some()),
        ];
        if let Some((field, _)) = retired_only.into_iter().find(|(_, set)| *set) {
            return Err(not_allowed(field));
        }
        match e.threshold_ms {
            None => return Err(missing("threshold_ms")),
            Some(0) => return Err(AllowlistError::ZeroThreshold(code)),
            Some(_) => {}
        }
    }

    let status = match e.status {
        FileStatus::Active | FileStatus::Halted if e.date.is_some() => {
            return Err(not_allowed("date"));
        }
        FileStatus::Active => FeedStatus::Active,
        FileStatus::Halted => FeedStatus::Halted,
        FileStatus::Retiring => FeedStatus::Retiring {
            date: dated(e.date)?,
        },
        FileStatus::Retired => {
            let reason: Arc<str> = e.reason.ok_or_else(|| missing("reason"))?.into();
            let date = dated(e.date)?;
            // The row wins while it exists; the written parts stand in once it has left the
            // registry, or where the row cannot say (an undeclared Source ID shared by two
            // engines, a flat row whose publishers carry no channel id).
            let row_source = row.and_then(|r| {
                r.source_id
                    .or_else(|| match sources::source_ids_of(r.venue)[..] {
                        [one] => Some(one),
                        _ => None,
                    })
            });
            let mut row_channels: Vec<u8> = row
                .map(|r| r.publishers.iter().filter_map(|p| p.channel).collect())
                .unwrap_or_default();
            row_channels.sort_unstable();
            row_channels.dedup();
            FeedStatus::Retired {
                reason,
                date,
                instruments: e
                    .instruments
                    .unwrap_or_default()
                    .into_iter()
                    .map(Arc::from)
                    .collect(),
                source_id: row_source.or(e.source_id),
                category: row
                    .map(|r| Arc::from(r.category))
                    .or_else(|| e.category.map(Arc::from)),
                channels: if row_channels.is_empty() {
                    e.channels.unwrap_or_default()
                } else {
                    row_channels
                },
            }
        }
    };

    Ok(AllowedFeed {
        code: code.as_str().into(),
        venue,
        quote_currency: e.quote_currency.map(Arc::from),
        threshold_ms: e.threshold_ms.unwrap_or(0),
        retry_after_s: e.retry_after_s.unwrap_or(DEFAULT_RETRY_AFTER_S),
        asset_class: e.asset_class.map(Arc::from),
        example_symbol: e.example_symbol.map(Arc::from),
        status,
    })
}

/// Lowercase `[a-z0-9-]`, 1 to [`MAX_VENUE_ID_LEN`] characters.
fn valid_venue_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= MAX_VENUE_ID_LEN
        && id
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

/// `YYYY-MM-DD` by shape: four digits, two, two. The date is shown to callers, never computed on.
fn valid_date(date: &str) -> bool {
    let b = date.as_bytes();
    b.len() == 10
        && b.iter().enumerate().all(|(i, c)| match i {
            4 | 7 => *c == b'-',
            _ => c.is_ascii_digit(),
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ingest::feeds;

    fn reg() -> &'static [feeds::Feed] {
        feeds::feeds()
    }

    fn ok(doc: &str) -> Allowlist {
        parse(doc.as_bytes(), reg()).expect("the allowlist parses")
    }

    fn err(doc: &str) -> AllowlistError {
        parse(doc.as_bytes(), reg()).expect_err("the allowlist is refused")
    }

    const EXAMPLE: &str = r#"{
      "version": 1,
      "feeds": [
        { "code": "edge-hyper-hl-tob", "venue": "hyperliquid",
          "quote_currency": "USDC", "threshold_ms": 5000, "status": "active",
          "example_symbol": "BTC" },
        { "code": "edge-hyper-hl-mbo", "venue": "hyperliquid",
          "quote_currency": "USDC", "threshold_ms": 5000, "status": "retiring",
          "date": "2026-12-15" },
        { "code": "edge-hyper-xyz-tob", "venue": "hyperliquid-xyz",
          "quote_currency": "USDC", "threshold_ms": 5000, "status": "active" },
        { "code": "edge-example-tob", "venue": "example", "status": "retired",
          "reason": "rights withdrawn", "date": "2026-11-30", "instruments": ["ABC", "DEF"],
          "source_id": 7, "category": "example", "channels": [1, 2] }
      ]
    }"#;

    #[test]
    fn a_valid_allowlist_parses() {
        let a = ok(EXAMPLE);
        assert_eq!(a.feeds.len(), 4);
        let tob = a.by_code("edge-hyper-hl-tob").unwrap();
        assert_eq!(&*tob.venue, "hyperliquid");
        assert_eq!(tob.quote_currency.as_deref(), Some("USDC"));
        assert_eq!(tob.threshold_ms, 5000);
        assert_eq!(tob.example_symbol.as_deref(), Some("BTC"));
        assert_eq!(tob.asset_class, None);
        assert_eq!(tob.status, FeedStatus::Active);
        let mbo = a.by_code("edge-hyper-hl-mbo").unwrap();
        assert_eq!(
            mbo.status,
            FeedStatus::Retiring {
                date: "2026-12-15".into()
            }
        );
        let gone = a.by_code("edge-example-tob").unwrap();
        match &gone.status {
            FeedStatus::Retired {
                reason,
                date,
                instruments,
                ..
            } => {
                assert_eq!(&**reason, "rights withdrawn");
                assert_eq!(&**date, "2026-11-30");
                assert_eq!(instruments, &vec![Arc::from("ABC"), Arc::from("DEF")]);
            }
            other => panic!("expected retired, got {other:?}"),
        }
        assert!(a.by_code("edge-phoenix-tob").is_none());
    }

    #[test]
    fn serves_finds_a_non_retired_feed_by_registry_venue_and_category() {
        let a = ok(EXAMPLE);
        assert_eq!(
            &*a.serves("HYPERLIQUID", "hl-perps").unwrap().venue,
            "hyperliquid"
        );
        assert_eq!(
            &*a.serves("HYPERLIQUID", "xyz-perps").unwrap().venue,
            "hyperliquid-xyz"
        );
        assert!(a.serves("PHOENIX", "perps").is_none());
        assert!(a.serves("HYPERLIQUID", "no-such-category").is_none());
    }

    #[test]
    fn serves_skips_a_retired_feed_whose_row_is_still_registered() {
        let a = ok(r#"{ "version": 1, "feeds": [
            { "code": "edge-phoenix-tob", "venue": "phoenix", "status": "retired",
              "reason": "r", "date": "2026-11-30" } ] }"#);
        let row = reg().iter().find(|f| f.code == "edge-phoenix-tob").unwrap();
        assert!(a.serves(row.venue, row.category).is_none());
        assert!(a.by_code("edge-phoenix-tob").is_some());
    }

    #[test]
    fn an_unknown_code_on_an_active_entry_is_refused() {
        for status in [
            r#""active""#,
            r#""halted""#,
            r#""retiring", "date": "2026-12-01""#,
        ] {
            let doc = format!(
                r#"{{ "version": 1, "feeds": [
                    {{ "code": "edge-nowhere-tob", "venue": "nowhere", "threshold_ms": 1000,
                       "status": {status} }} ] }}"#
            );
            assert!(
                matches!(err(&doc), AllowlistError::UnknownCode(c) if c == "edge-nowhere-tob"),
                "status {status}"
            );
        }
    }

    #[test]
    fn a_retired_entry_whose_code_left_the_registry_loads() {
        let a = ok(r#"{ "version": 1, "feeds": [
            { "code": "edge-gone-tob", "venue": "gone", "status": "retired",
              "reason": "venue closed", "date": "2026-10-01" } ] }"#);
        let f = a.by_code("edge-gone-tob").unwrap();
        assert_eq!(&*f.venue, "gone");
        assert!(matches!(f.status, FeedStatus::Retired { .. }));
    }

    #[test]
    fn a_retired_entry_takes_source_category_and_channels_from_its_row() {
        // The Kalshi sports book row is derived (one channel per league) and its Source ID
        // resolves from its venue name alone. What the file writes is overridden by the row.
        let row = reg()
            .iter()
            .find(|f| f.code == "edge-kalshi-sports-mbp")
            .unwrap();
        let mut want: Vec<u8> = row.publishers.iter().filter_map(|p| p.channel).collect();
        want.sort_unstable();
        want.dedup();
        assert!(!want.is_empty(), "the sports row is derived");
        let a = ok(r#"{ "version": 1, "feeds": [
            { "code": "edge-kalshi-sports-mbp", "venue": "kalshi", "status": "retired",
              "reason": "r", "date": "2026-11-30",
              "source_id": 99, "category": "written", "channels": [250] } ] }"#);
        match &a.by_code("edge-kalshi-sports-mbp").unwrap().status {
            FeedStatus::Retired {
                source_id,
                category,
                channels,
                ..
            } => {
                assert_eq!(*source_id, Some(3));
                assert_eq!(category.as_deref(), Some(row.category));
                assert_eq!(channels, &want);
            }
            other => panic!("expected retired, got {other:?}"),
        }
    }

    #[test]
    fn a_retired_entry_without_a_row_keeps_the_written_ones() {
        let a = ok(EXAMPLE);
        match &a.by_code("edge-example-tob").unwrap().status {
            FeedStatus::Retired {
                source_id,
                category,
                channels,
                ..
            } => {
                assert_eq!(*source_id, Some(7));
                assert_eq!(category.as_deref(), Some("example"));
                assert_eq!(channels, &vec![1, 2]);
            }
            other => panic!("expected retired, got {other:?}"),
        }
    }

    #[test]
    fn a_retired_entry_with_neither_has_no_native_id_parts() {
        let a = ok(r#"{ "version": 1, "feeds": [
            { "code": "edge-gone-tob", "venue": "gone", "status": "retired",
              "reason": "r", "date": "2026-10-01" } ] }"#);
        match &a.by_code("edge-gone-tob").unwrap().status {
            FeedStatus::Retired {
                source_id,
                category,
                channels,
                instruments,
                ..
            } => {
                assert_eq!(*source_id, None);
                assert_eq!(*category, None);
                assert!(channels.is_empty());
                assert!(instruments.is_empty());
            }
            other => panic!("expected retired, got {other:?}"),
        }
    }

    #[test]
    fn one_registry_venue_and_category_with_two_venue_ids_is_refused() {
        let e = err(r#"{ "version": 1, "feeds": [
            { "code": "edge-hyper-hl-tob", "venue": "hyperliquid", "threshold_ms": 5000,
              "status": "active" },
            { "code": "edge-hyper-hl-mbo", "venue": "hyperliquid-perps", "threshold_ms": 5000,
              "status": "active" } ] }"#);
        assert!(matches!(e, AllowlistError::SplitVenue { .. }), "got {e:?}");
    }

    #[test]
    fn two_engines_of_one_registry_venue_get_separate_ids() {
        let a = ok(r#"{ "version": 1, "feeds": [
            { "code": "edge-hyper-hl-tob", "venue": "hyperliquid", "threshold_ms": 5000,
              "status": "active" },
            { "code": "edge-hyper-xyz-tob", "venue": "hyperliquid-xyz", "threshold_ms": 5000,
              "status": "active" } ] }"#);
        assert_eq!(
            &*a.by_code("edge-hyper-hl-tob").unwrap().venue,
            "hyperliquid"
        );
        assert_eq!(
            &*a.by_code("edge-hyper-xyz-tob").unwrap().venue,
            "hyperliquid-xyz"
        );
    }

    #[test]
    fn a_bad_venue_id_is_refused() {
        let long = "a".repeat(33);
        for venue in [
            "Hyperliquid",
            "hyper_liquid",
            "",
            "hyper liquid",
            long.as_str(),
        ] {
            let doc = format!(
                r#"{{ "version": 1, "feeds": [
                    {{ "code": "edge-hyper-hl-tob", "venue": "{venue}", "threshold_ms": 5000,
                       "status": "active" }} ] }}"#
            );
            assert!(
                matches!(err(&doc), AllowlistError::BadVenueId(_)),
                "venue {venue:?}"
            );
        }
        // Exactly 32 is allowed.
        let max = "a".repeat(32);
        ok(&format!(
            r#"{{ "version": 1, "feeds": [
                {{ "code": "edge-hyper-hl-tob", "venue": "{max}", "threshold_ms": 5000,
                   "status": "active" }} ] }}"#
        ));
    }

    #[test]
    fn halted_parses() {
        let a = ok(r#"{ "version": 1, "feeds": [
            { "code": "edge-phoenix-tob", "venue": "phoenix", "threshold_ms": 2000,
              "status": "halted" } ] }"#);
        assert_eq!(
            a.by_code("edge-phoenix-tob").unwrap().status,
            FeedStatus::Halted
        );
    }

    #[test]
    fn retired_without_reason_or_date_is_refused() {
        for fields in [r#""date": "2026-11-30""#, r#""reason": "r""#] {
            let doc = format!(
                r#"{{ "version": 1, "feeds": [
                    {{ "code": "edge-gone-tob", "venue": "gone", "status": "retired",
                       {fields} }} ] }}"#
            );
            assert!(
                matches!(err(&doc), AllowlistError::MissingField { .. }),
                "fields {fields}"
            );
        }
    }

    #[test]
    fn retiring_without_date_is_refused() {
        let e = err(r#"{ "version": 1, "feeds": [
            { "code": "edge-phoenix-tob", "venue": "phoenix", "threshold_ms": 2000,
              "status": "retiring" } ] }"#);
        assert!(
            matches!(e, AllowlistError::MissingField { field: "date", .. }),
            "got {e:?}"
        );
    }

    #[test]
    fn a_malformed_date_is_refused() {
        let e = err(r#"{ "version": 1, "feeds": [
            { "code": "edge-phoenix-tob", "venue": "phoenix", "threshold_ms": 2000,
              "status": "retiring", "date": "15 Dec 2026" } ] }"#);
        assert!(matches!(e, AllowlistError::BadDate { .. }), "got {e:?}");
    }

    #[test]
    fn a_retired_only_field_on_a_served_entry_is_refused() {
        let e = err(r#"{ "version": 1, "feeds": [
            { "code": "edge-phoenix-tob", "venue": "phoenix", "threshold_ms": 2000,
              "status": "active", "reason": "r" } ] }"#);
        assert!(
            matches!(
                e,
                AllowlistError::FieldNotAllowed {
                    field: "reason",
                    ..
                }
            ),
            "got {e:?}"
        );
    }

    #[test]
    fn a_served_entry_needs_a_threshold() {
        let e = err(r#"{ "version": 1, "feeds": [
            { "code": "edge-phoenix-tob", "venue": "phoenix", "status": "active" } ] }"#);
        assert!(
            matches!(
                e,
                AllowlistError::MissingField {
                    field: "threshold_ms",
                    ..
                }
            ),
            "got {e:?}"
        );
        let e = err(r#"{ "version": 1, "feeds": [
            { "code": "edge-phoenix-tob", "venue": "phoenix", "threshold_ms": 0,
              "status": "active" } ] }"#);
        assert!(matches!(e, AllowlistError::ZeroThreshold(_)), "got {e:?}");
    }

    #[test]
    fn an_unknown_version_is_refused() {
        for v in [0, 2] {
            let doc = format!(r#"{{ "version": {v}, "feeds": [] }}"#);
            assert!(
                matches!(err(&doc), AllowlistError::UnsupportedVersion(x) if x == v),
                "version {v}"
            );
        }
    }

    #[test]
    fn a_duplicate_code_is_refused() {
        let e = err(r#"{ "version": 1, "feeds": [
            { "code": "edge-phoenix-tob", "venue": "phoenix", "threshold_ms": 2000,
              "status": "active" },
            { "code": "edge-phoenix-tob", "venue": "phoenix", "threshold_ms": 2000,
              "status": "halted" } ] }"#);
        assert!(
            matches!(e, AllowlistError::DuplicateCode(ref c) if c == "edge-phoenix-tob"),
            "got {e:?}"
        );
    }

    #[test]
    fn unknown_fields_are_refused() {
        // At the top level and on an entry: a misspelled optional key must not quietly default.
        for doc in [
            r#"{ "version": 1, "feeds": [], "extra": true }"#,
            r#"{ "version": 1, "feeds": [
                { "code": "edge-phoenix-tob", "venue": "phoenix", "threshold_ms": 2000,
                  "status": "active", "retry_after": 9 } ] }"#,
        ] {
            assert!(matches!(err(doc), AllowlistError::Parse(_)), "doc {doc}");
        }
        assert!(matches!(
            err(r#"{ "version": 1, "feeds": [
                { "code": "edge-phoenix-tob", "venue": "phoenix", "threshold_ms": 2000,
                  "status": "paused" } ] }"#),
            AllowlistError::Parse(_)
        ));
    }

    #[test]
    fn defaults_apply() {
        let a = ok(r#"{ "version": 1, "feeds": [
            { "code": "edge-phoenix-tob", "venue": "phoenix", "threshold_ms": 2000,
              "status": "active" },
            { "code": "edge-phoenix-mbp", "venue": "phoenix", "threshold_ms": 2000,
              "status": "active", "retry_after_s": 30, "asset_class": "perpetual" } ] }"#);
        let tob = a.by_code("edge-phoenix-tob").unwrap();
        assert_eq!(tob.retry_after_s, 5);
        assert_eq!(tob.quote_currency, None);
        assert_eq!(tob.asset_class, None);
        assert_eq!(tob.example_symbol, None);
        let mbp = a.by_code("edge-phoenix-mbp").unwrap();
        assert_eq!(mbp.retry_after_s, 30);
        assert_eq!(mbp.asset_class.as_deref(), Some("perpetual"));
    }

    #[test]
    fn the_hash_is_the_files_sha256() {
        use sha2::{Digest, Sha256};
        let a = ok(EXAMPLE);
        let want: [u8; 32] = Sha256::digest(EXAMPLE.as_bytes()).into();
        assert_eq!(a.sha256, want);
        // Of the bytes, not the meaning: reformatting the same document changes it.
        let compact: String = EXAMPLE.split_whitespace().collect::<Vec<_>>().join(" ");
        assert_ne!(ok(&compact).sha256, a.sha256);
    }

    #[test]
    fn load_reads_the_file_and_names_it_on_failure() {
        let dir = std::env::temp_dir().join(format!("dz-allowlist-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("allowlist.json");
        std::fs::write(&path, EXAMPLE).unwrap();
        assert_eq!(load(&path, reg()).unwrap().feeds.len(), 4);
        let missing = dir.join("missing.json");
        let e = load(&missing, reg()).unwrap_err();
        assert!(matches!(e, AllowlistError::Read { .. }), "got {e:?}");
        assert!(e.to_string().contains("missing.json"), "{e}");
        std::fs::remove_dir_all(&dir).ok();
    }
}
