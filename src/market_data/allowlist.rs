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
//!   `(venue, category)` must carry the same id, and two scopes may share one only when both
//!   resolve to the same single Source ID (a row's declared one, else the only ID its venue name
//!   has): Kalshi's categories, all ID 3, may; Hyperliquid's native perps and builder DEX may not.
//! - **The registry `(venue, category)` is the unit that is served**, not the code: the catalog is
//!   keyed by it, so listing any served row of a scope serves the scope's instruments, whichever
//!   row carries them. A scope's entries must therefore have the same status, date and reason,
//!   and a served scope's the same `quote_currency`.
//! - `quote_currency` and `asset_class` come only from here; the wire does not state them
//!   reliably. `quote_currency` and `threshold_ms` (the freshness threshold) are required on a
//!   served entry; `asset_class` is optional. `retry_after_s` (default 5) is what a cold channel's instruments send in
//!   `Retry-After`. `example_symbol` is an operator-written symbol for documentation examples.
//!   A retired entry may keep its `quote_currency`, which the reference surface strips from a
//!   symbol, so the venue still answers there by symbol once retired.
//! - `reference` (default `false`) puts the venue id on the reference surface
//!   (`/{venue}/api/v3/`, [`crate::market_data::reference`]). It names the venue, not the feed, so
//!   every entry of one venue id must carry the same value, and its entries, served or retired,
//!   must name exactly one quote currency, which its reference symbols end in.
//! - `status` is `active`; `retiring` with a `date`; `halted`, set by an operator and served with
//!   the last values; or `retired` with a `reason` and `date`. A retired entry may list its former
//!   `instruments` and, so an instrument asked for by its native id still gets an answer, the
//!   `source_id`, `category` and `channels` it was served under. Those three are taken from the
//!   registry row while it exists and from the file once it does not. The retired-only fields are
//!   refused on any other status, and every unknown field is refused, so a misspelled optional key
//!   cannot quietly default.
//!
//! The file's SHA-256 is kept so the running copy can be identified against the one on disk.

use std::{
    collections::HashMap,
    fmt,
    path::{Path, PathBuf},
    sync::Arc,
};

use serde::Deserialize;
use sha2::{Digest, Sha256};

use crate::ingest::{feeds::Feed, registry::is_category, sources};

/// The only file version this build reads.
pub const SUPPORTED_VERSION: u32 = 1;

/// `retry_after_s` when an entry does not state one.
pub const DEFAULT_RETRY_AFTER_S: u32 = 5;

/// The longest venue id accepted.
pub const MAX_VENUE_ID_LEN: usize = 32;

/// The longest quote currency accepted.
pub const MAX_QUOTE_CURRENCY_LEN: usize = 16;

/// What the allowlist says about a feed. Every served status carries its quote currency, which
/// the wire does not supply.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FeedStatus {
    Active {
        quote_currency: Arc<str>,
    },
    /// Served normally; `date` is when it stops, shown to callers.
    Retiring {
        date: Arc<str>,
        quote_currency: Arc<str>,
    },
    /// Set by an operator: served with the last values, marked halted.
    Halted {
        quote_currency: Arc<str>,
    },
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
        /// The currency it was quoted in, if the file keeps it: the reference surface reads it to
        /// strip a symbol. Never the served currency, which [`FeedStatus::quote_currency`] is.
        quote_currency: Option<Arc<str>>,
    },
}

impl FeedStatus {
    pub fn is_retired(&self) -> bool {
        matches!(self, FeedStatus::Retired { .. })
    }

    /// `None` exactly when the feed is retired.
    pub fn quote_currency(&self) -> Option<&Arc<str>> {
        match self {
            FeedStatus::Active { quote_currency }
            | FeedStatus::Retiring { quote_currency, .. }
            | FeedStatus::Halted { quote_currency } => Some(quote_currency),
            FeedStatus::Retired { .. } => None,
        }
    }
}

/// One validated allowlist entry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AllowedFeed {
    /// The registry row's group code.
    pub code: Arc<str>,
    /// The caller-facing venue id.
    pub venue: Arc<str>,
    /// Freshness threshold. `0` only on a retired entry that does not state one.
    pub threshold_ms: u32,
    pub retry_after_s: u32,
    pub asset_class: Option<Arc<str>>,
    pub example_symbol: Option<Arc<str>>,
    pub status: FeedStatus,
    /// The venue id is on the reference surface. The same on every entry of one venue id.
    pub reference: bool,
    /// The registry `(venue, category)` of the rows carrying `code`; `None` for a retired entry
    /// whose rows have left the registry. Kept on the entry, not beside it, so reordering or
    /// filtering `feeds` cannot pair an entry with another's scope.
    pub registry_scope: Option<(&'static str, &'static str)>,
}

/// The loaded allowlist.
#[derive(Debug, Clone)]
pub struct Allowlist {
    /// In file order.
    pub feeds: Vec<AllowedFeed>,
    /// SHA-256 of the file's bytes as read.
    pub sha256: [u8; 32],
}

impl Allowlist {
    /// The venue id a registry `(venue, category)` is served under, if any entry on it is not
    /// retired. Only the id: every row of one scope carries the same one, while per-row fields such
    /// as `status` differ between them and are [`Self::by_code`]'s.
    pub fn serves(&self, venue: &str, category: &str) -> Option<&Arc<str>> {
        self.feeds
            .iter()
            .find(|f| !f.status.is_retired() && f.registry_scope == Some((venue, category)))
            .map(|f| &f.venue)
    }

    /// The entry for a group code, retired ones included.
    pub fn by_code(&self, code: &str) -> Option<&AllowedFeed> {
        self.feeds.iter().find(|f| &*f.code == code)
    }

    /// The quote currency a venue id's reference symbols end in: `Some` only when its entries
    /// put it on the reference surface and, served or retired, name exactly one currency, which
    /// [`parse`] requires of every venue they put there. A symbol cannot be stripped of one of
    /// several.
    pub fn reference_currency(&self, venue: &str) -> Option<&Arc<str>> {
        let mut entries = self.feeds.iter().filter(|f| &*f.venue == venue).peekable();
        if !entries.peek()?.reference {
            return None;
        }
        let mut currencies = entries.filter_map(|f| match &f.status {
            FeedStatus::Retired { quote_currency, .. } => quote_currency.as_ref(),
            served => served.quote_currency(),
        });
        let first = currencies.next()?;
        currencies.all(|c| c == first).then_some(first)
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
    /// An `example_symbol` a quote URL cannot carry as it is, so its example link would be refused.
    BadExampleSymbol {
        code: String,
        symbol: String,
    },
    /// A `quote_currency` not of the form `[A-Z0-9]{1,16}`.
    BadQuoteCurrency {
        code: String,
        currency: String,
    },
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
    /// A retired entry's written `category` is not one a native id can carry (`[a-z0-9-]+`).
    BadCategory {
        code: String,
        category: String,
    },
    /// The registry has rows of more than one `(venue, category)` under this code, so the entry
    /// cannot say which engine it names.
    MixedCode(String),
    /// One venue id names two scopes that do not resolve to the same single Source ID.
    SharedVenueId {
        id: String,
        codes: (String, String),
    },
    /// A scope's entries disagree on status (or a date or reason); it is served as a whole.
    MixedScopeStatus {
        codes: (String, String),
    },
    /// A served scope's entries name different quote currencies.
    MixedScopeCurrency {
        codes: (String, String),
    },
    /// Entries of one venue id disagree on `reference`.
    MixedReference {
        id: String,
        codes: (String, String),
    },
    /// A venue id on the reference surface whose entries name no quote currency, or several.
    ReferenceCurrency(String),
    /// A retired entry with no registry row writes a `(source_id, category)` a registry row still
    /// carries, so its native ids would also name that row's live instruments.
    RetiredScopeInUse {
        code: String,
        source_id: u16,
        category: String,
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
            Self::BadExampleSymbol { code, symbol } => write!(
                f,
                "allowlist entry {code:?} has example_symbol {symbol:?}: it must be 1 to 128 \
                 characters of letters, digits and ._~:/-"
            ),
            Self::BadQuoteCurrency { code, currency } => write!(
                f,
                "allowlist entry {code:?} has quote_currency {currency:?}; expected 1 to \
                 {MAX_QUOTE_CURRENCY_LEN} characters of [A-Z0-9]"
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
            Self::BadCategory { code, category } => write!(
                f,
                "allowlist entry {code:?} has category {category:?}; expected [a-z0-9-]+"
            ),
            Self::MixedCode(c) => write!(
                f,
                "registry rows under code {c:?} span several (venue, category) pairs; \
                 the allowlist cannot serve one of them alone"
            ),
            Self::SharedVenueId { id, codes } => write!(
                f,
                "allowlist venue id {id:?} names {:?} and {:?}, which are different engines; \
                 give each engine its own id",
                codes.0, codes.1
            ),
            Self::MixedScopeCurrency { codes } => write!(
                f,
                "allowlist entries {:?} and {:?} carry one registry venue and category but \
                 different quote currencies; give them the same quote_currency",
                codes.0, codes.1
            ),
            Self::MixedReference { id, codes } => write!(
                f,
                "allowlist entries {:?} and {:?} share venue id {id:?} but not its reference \
                 flag; give every entry of a venue id the same reference value",
                codes.0, codes.1
            ),
            Self::ReferenceCurrency(id) => write!(
                f,
                "allowlist venue id {id:?} sets reference, so its entries, retired ones included, \
                 must name exactly one quote_currency"
            ),
            Self::MixedScopeStatus { codes } => write!(
                f,
                "allowlist entries {:?} and {:?} carry one registry venue and category but \
                 different statuses; give them the same status, date and reason",
                codes.0, codes.1
            ),
            Self::RetiredScopeInUse {
                code,
                source_id,
                category,
            } => write!(
                f,
                "retired allowlist entry {code:?} writes source_id {source_id} and category \
                 {category:?}, which a registry row still carries; remove them or correct them"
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

/// Only the version, read leniently first so a newer file is refused for its version rather than
/// for the fields it added.
#[derive(Deserialize)]
struct VersionOnly {
    version: u32,
}

/// The file as written. Every level refuses unknown fields.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FileDoc {
    /// Checked by [`VersionOnly`]; declared so `deny_unknown_fields` accepts it.
    #[serde(rename = "version")]
    _version: u32,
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
    reference: Option<bool>,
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
    let VersionOnly { version } = serde_json::from_slice(bytes).map_err(AllowlistError::Parse)?;
    if version != SUPPORTED_VERSION {
        return Err(AllowlistError::UnsupportedVersion(version));
    }
    let doc: FileDoc = serde_json::from_slice(bytes).map_err(AllowlistError::Parse)?;

    let mut feeds = Vec::with_capacity(doc.feeds.len());
    // Registry scope -> the venue id, status and code of the first entry on it.
    type First = (Arc<str>, FeedStatus, String);
    let mut scopes: HashMap<Scope, First> = HashMap::new();
    // Venue id -> per scope named by it, its resolved Source ID and the first entry's code.
    let mut engines: HashMap<Arc<str>, Vec<(Option<u16>, String)>> = HashMap::new();
    // Venue id -> the reference flag and code of its first entry.
    let mut reference: HashMap<Arc<str>, (bool, String)> = HashMap::new();

    for e in doc.feeds {
        if feeds.iter().any(|f: &AllowedFeed| *f.code == *e.code) {
            return Err(AllowlistError::DuplicateCode(e.code));
        }
        if !valid_venue_id(&e.venue) {
            return Err(AllowlistError::BadVenueId(e.venue));
        }
        // `GET /` links it as a quote; the route refuses a value that would need encoding there.
        if let Some(symbol) = &e.example_symbol {
            if symbol.is_empty()
                || symbol.len() > crate::market_data::params::MAX_VALUE_BYTES
                || !symbol.bytes().all(crate::market_data::params::link_safe)
            {
                return Err(AllowlistError::BadExampleSymbol {
                    code: e.code,
                    symbol: symbol.clone(),
                });
            }
        }
        // Every row carrying the code. A group may carry several rows (a venue's top-of-book and
        // book on one group); they must all belong to one engine for the entry to name it.
        let rows: Vec<&Feed> = registry.iter().filter(|f| f.code == e.code).collect();
        if rows.is_empty() && e.status != FileStatus::Retired {
            return Err(AllowlistError::UnknownCode(e.code));
        }
        if rows
            .iter()
            .any(|r| (r.venue, r.category) != (rows[0].venue, rows[0].category))
        {
            return Err(AllowlistError::MixedCode(e.code));
        }
        let venue: Arc<str> = e.venue.as_str().into();
        let (code, id) = (e.code.clone(), e.venue.clone());
        let allowed = entry(e, venue.clone(), &rows, registry)?;
        match reference.get(&venue) {
            Some((flag, first)) if *flag != allowed.reference => {
                return Err(AllowlistError::MixedReference {
                    id,
                    codes: (first.clone(), code),
                });
            }
            Some(_) => {}
            None => {
                reference.insert(venue.clone(), (allowed.reference, code.clone()));
            }
        }
        if let Some(row) = rows.first() {
            let scope = (row.venue, row.category);
            let state = scope_state(&allowed.status);
            match scopes.get(&scope) {
                Some((first_id, ..)) if **first_id != *venue => {
                    return Err(AllowlistError::SplitVenue {
                        registry_venue: row.venue.to_owned(),
                        category: row.category.to_owned(),
                        ids: (first_id.to_string(), id),
                    });
                }
                // Otherwise file order would decide the currency the scope is served with.
                Some((_, first_state, first))
                    if matches!(
                        (first_state.quote_currency(), state.quote_currency()),
                        (Some(a), Some(b)) if a != b
                    ) =>
                {
                    return Err(AllowlistError::MixedScopeCurrency {
                        codes: (first.clone(), code),
                    });
                }
                Some((_, first_state, first)) if *first_state != state => {
                    return Err(AllowlistError::MixedScopeStatus {
                        codes: (first.clone(), code),
                    });
                }
                Some(_) => {}
                None => {
                    scopes.insert(scope, (venue.clone(), state, code.clone()));
                    let engine = engine_id(row);
                    let named = engines.entry(venue.clone()).or_default();
                    // Checked against every scope already under the id, so order cannot matter.
                    if let Some((_, other)) = named
                        .iter()
                        .find(|(id, _)| engine.is_none() || *id != engine)
                    {
                        return Err(AllowlistError::SharedVenueId {
                            id,
                            codes: (other.clone(), code),
                        });
                    }
                    named.push((engine, code));
                }
            }
        }
        feeds.push(allowed);
    }
    let allowlist = Allowlist { feeds, sha256 };
    // Refused rather than left off the surface, where it would read only as an unknown venue.
    if let Some(f) = allowlist
        .feeds
        .iter()
        .find(|f| f.reference && allowlist.reference_currency(&f.venue).is_none())
    {
        return Err(AllowlistError::ReferenceCurrency(f.venue.to_string()));
    }
    Ok(allowlist)
}

/// Validate one entry's status and the fields that depend on it.
/// `rows` are the registry rows under the entry's code, all of one `(venue, category)`.
fn entry(
    e: FileEntry,
    venue: Arc<str>,
    rows: &[&Feed],
    registry: &[Feed],
) -> Result<AllowedFeed, AllowlistError> {
    let row = rows.first().copied();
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
    if let Some(currency) = e
        .quote_currency
        .as_ref()
        .filter(|c| !valid_quote_currency(c))
    {
        return Err(AllowlistError::BadQuoteCurrency {
            code: code.clone(),
            currency: currency.clone(),
        });
    }
    // Checked only where the status needs it, so a retired entry may still omit it.
    let served_currency = || -> Result<Arc<str>, AllowlistError> {
        Ok(e.quote_currency
            .as_deref()
            .ok_or_else(|| missing("quote_currency"))?
            .into())
    };

    let status = match e.status {
        FileStatus::Active | FileStatus::Halted if e.date.is_some() => {
            return Err(not_allowed("date"));
        }
        FileStatus::Active => FeedStatus::Active {
            quote_currency: served_currency()?,
        },
        FileStatus::Halted => FeedStatus::Halted {
            quote_currency: served_currency()?,
        },
        FileStatus::Retiring => FeedStatus::Retiring {
            quote_currency: served_currency()?,
            date: dated(e.date)?,
        },
        FileStatus::Retired => {
            let reason: Arc<str> = e.reason.ok_or_else(|| missing("reason"))?.into();
            let date = dated(e.date)?;
            // The rows win while they exist; the written parts stand in once they have left the
            // registry, or where the rows cannot say (an undeclared Source ID shared by two
            // engines, rows that disagree on one, a flat row whose publishers carry no channel).
            let resolved: Vec<Option<u16>> = rows.iter().map(|r| engine_id(r)).collect();
            let row_source = match resolved.first() {
                Some(&first) if resolved.iter().all(|s| *s == first) => first,
                _ => None,
            };
            let mut row_channels: Vec<u8> = rows
                .iter()
                .flat_map(|r| r.publishers.iter().filter_map(|p| p.channel))
                .collect();
            row_channels.sort_unstable();
            row_channels.dedup();
            if row.is_none() {
                if let Some(category) = e.category.as_ref().filter(|c| !is_category(c)) {
                    return Err(AllowlistError::BadCategory {
                        code,
                        category: category.clone(),
                    });
                }
                if let (Some(source_id), Some(category)) = (e.source_id, e.category.as_ref()) {
                    let live = registry.iter().any(|r| {
                        r.category == category
                            && (r.source_id == Some(source_id)
                                || sources::source_ids_of(r.venue).contains(&source_id))
                    });
                    if live {
                        return Err(AllowlistError::RetiredScopeInUse {
                            code,
                            source_id,
                            category: category.clone(),
                        });
                    }
                }
            }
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
                quote_currency: e.quote_currency.map(Arc::from),
            }
        }
    };

    Ok(AllowedFeed {
        code: code.as_str().into(),
        venue,
        threshold_ms: e.threshold_ms.unwrap_or(0),
        retry_after_s: e.retry_after_s.unwrap_or(DEFAULT_RETRY_AFTER_S),
        asset_class: e.asset_class.map(Arc::from),
        example_symbol: e.example_symbol.map(Arc::from),
        status,
        reference: e.reference.unwrap_or(false),
        registry_scope: row.map(|r| (r.venue, r.category)),
    })
}

/// A registry `(venue, category)`.
type Scope = (&'static str, &'static str);

/// What a scope's entries must agree on: the status with a retired entry's per-code former
/// instruments and native-id parts left out, since those differ between a scope's rows.
fn scope_state(status: &FeedStatus) -> FeedStatus {
    match status {
        FeedStatus::Retired { reason, date, .. } => FeedStatus::Retired {
            reason: reason.clone(),
            date: date.clone(),
            instruments: Vec::new(),
            source_id: None,
            category: None,
            channels: Vec::new(),
            quote_currency: None,
        },
        other => other.clone(),
    }
}

/// The Source ID a row's engine has: its declared one, else the only one its venue name has.
/// `None` where the name carries several and the row declares none.
fn engine_id(row: &Feed) -> Option<u16> {
    row.source_id
        .or_else(|| match sources::source_ids_of(row.venue)[..] {
            [one] => Some(one),
            _ => None,
        })
}

/// Lowercase `[a-z0-9-]`, 1 to [`MAX_VENUE_ID_LEN`] characters.
fn valid_quote_currency(c: &str) -> bool {
    !c.is_empty()
        && c.len() <= MAX_QUOTE_CURRENCY_LEN
        && c.bytes()
            .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
}

fn valid_venue_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= MAX_VENUE_ID_LEN
        && id
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

/// A real calendar date spelled `YYYY-MM-DD`. It is shown to callers as the feed's date, so an
/// impossible one (`2026-02-30`) is refused rather than published.
fn valid_date(date: &str) -> bool {
    let b = date.as_bytes();
    let shaped = b.len() == 10
        && b.iter().enumerate().all(|(i, c)| match i {
            4 | 7 => *c == b'-',
            _ => c.is_ascii_digit(),
        });
    if !shaped {
        return false;
    }
    let num = |r: std::ops::Range<usize>| date[r].parse::<u32>().unwrap_or(0);
    let (year, month, day) = (num(0..4), num(5..7), num(8..10));
    let leap = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
    let days = match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if leap => 29,
        2 => 28,
        _ => return false,
    };
    (1..=days).contains(&day)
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
          "quote_currency": "USDC", "threshold_ms": 5000, "status": "active" },
        { "code": "edge-hyper-xyz-tob", "venue": "hyperliquid-xyz",
          "quote_currency": "USDC", "threshold_ms": 5000, "status": "retiring",
          "date": "2026-12-15" },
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
        assert_eq!(tob.threshold_ms, 5000);
        assert_eq!(tob.example_symbol.as_deref(), Some("BTC"));
        assert_eq!(tob.asset_class, None);
        let usdc = || Arc::from("USDC");
        assert_eq!(
            tob.status,
            FeedStatus::Active {
                quote_currency: usdc()
            }
        );
        assert_eq!(
            a.by_code("edge-hyper-hl-mbo").unwrap().status,
            FeedStatus::Active {
                quote_currency: usdc()
            }
        );
        let xyz = a.by_code("edge-hyper-xyz-tob").unwrap();
        assert_eq!(
            xyz.status,
            FeedStatus::Retiring {
                date: "2026-12-15".into(),
                quote_currency: usdc()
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
            &**a.serves("HYPERLIQUID", "hl-perps").unwrap(),
            "hyperliquid"
        );
        assert_eq!(
            &**a.serves("HYPERLIQUID", "xyz-perps").unwrap(),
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
            { "code": "edge-hyper-hl-tob", "venue": "hyperliquid", "quote_currency": "USDC", "threshold_ms": 5000,
              "status": "active" },
            { "code": "edge-hyper-hl-mbo", "venue": "hyperliquid-perps", "quote_currency": "USDC", "threshold_ms": 5000,
              "status": "active" } ] }"#);
        assert!(matches!(e, AllowlistError::SplitVenue { .. }), "got {e:?}");
    }

    #[test]
    fn reference_is_off_unless_set_and_one_per_venue_id() {
        let a = ok(EXAMPLE);
        assert!(a.feeds.iter().all(|f| !f.reference));
        assert_eq!(a.reference_currency("hyperliquid"), None);
        let a = ok(r#"{ "version": 1, "feeds": [
            { "code": "edge-hyper-hl-tob", "venue": "hyperliquid", "quote_currency": "USDC",
              "threshold_ms": 5000, "status": "active", "reference": true },
            { "code": "edge-hyper-hl-mbo", "venue": "hyperliquid", "quote_currency": "USDC",
              "threshold_ms": 5000, "status": "active", "reference": true } ] }"#);
        assert_eq!(
            a.reference_currency("hyperliquid").map(|c| &**c),
            Some("USDC")
        );
        assert_eq!(a.reference_currency("phoenix"), None);
        // One entry of the venue id set and one not, in either order.
        for (first, second) in [("true", "false"), ("false", "true")] {
            let e = err(&format!(
                r#"{{ "version": 1, "feeds": [
                {{ "code": "edge-hyper-hl-tob", "venue": "hyperliquid", "quote_currency": "USDC",
                  "threshold_ms": 5000, "status": "active", "reference": {first} }},
                {{ "code": "edge-hyper-hl-mbo", "venue": "hyperliquid", "quote_currency": "USDC",
                  "threshold_ms": 5000, "status": "active", "reference": {second} }} ] }}"#
            ));
            assert!(
                matches!(e, AllowlistError::MixedReference { .. }),
                "got {e:?}"
            );
        }
        // Left out is the same as false.
        let e = err(r#"{ "version": 1, "feeds": [
            { "code": "edge-hyper-hl-tob", "venue": "hyperliquid", "quote_currency": "USDC",
              "threshold_ms": 5000, "status": "active", "reference": true },
            { "code": "edge-hyper-hl-mbo", "venue": "hyperliquid", "quote_currency": "USDC",
              "threshold_ms": 5000, "status": "active" } ] }"#);
        assert!(
            matches!(e, AllowlistError::MixedReference { .. }),
            "got {e:?}"
        );
    }

    #[test]
    fn a_retired_venue_keeps_its_reference_currency_only_when_written() {
        let doc = |currency: &str| {
            format!(
                r#"{{ "version": 1, "feeds": [
                {{ "code": "edge-gone-tob", "venue": "gone", "status": "retired", "reason": "r",
                  "date": "2026-10-01", "reference": true {currency} }} ] }}"#
            )
        };
        let a = ok(&doc(r#", "quote_currency": "USDC""#));
        let gone = a.by_code("edge-gone-tob").unwrap();
        // Kept for the reference surface, never served.
        assert_eq!(gone.status.quote_currency(), None);
        assert_eq!(a.reference_currency("gone").map(|c| &**c), Some("USDC"));
        assert!(matches!(
            err(&doc("")),
            AllowlistError::ReferenceCurrency(id) if id == "gone"
        ));
        assert!(matches!(
            err(&doc(r#", "quote_currency": "usdc""#)),
            AllowlistError::BadQuoteCurrency { .. }
        ));
    }

    #[test]
    fn a_reference_venue_id_naming_two_currencies_is_refused() {
        // Kalshi's categories may share an id, each with its own currency.
        let e = err(r#"{ "version": 1, "feeds": [
            { "code": "edge-kalshi-perps-mbp", "venue": "kalshi", "quote_currency": "USD",
              "threshold_ms": 5000, "status": "active", "reference": true },
            { "code": "edge-kalshi-sports-mbp", "venue": "kalshi", "quote_currency": "USDC",
              "threshold_ms": 5000, "status": "active", "reference": true } ] }"#);
        assert!(
            matches!(e, AllowlistError::ReferenceCurrency(_)),
            "got {e:?}"
        );
        // A retired entry's kept currency counts too.
        let e = err(r#"{ "version": 1, "feeds": [
            { "code": "edge-kalshi-perps-mbp", "venue": "kalshi", "quote_currency": "USD",
              "threshold_ms": 5000, "status": "active", "reference": true },
            { "code": "edge-kalshi-sports-mbp", "venue": "kalshi", "quote_currency": "USDC",
              "status": "retired", "reason": "r", "date": "2026-10-01", "reference": true } ] }"#);
        assert!(
            matches!(e, AllowlistError::ReferenceCurrency(_)),
            "got {e:?}"
        );
        // Off the surface, the same venue id loads.
        assert!(ok(r#"{ "version": 1, "feeds": [
            { "code": "edge-kalshi-perps-mbp", "venue": "kalshi", "quote_currency": "USD",
              "threshold_ms": 5000, "status": "active" },
            { "code": "edge-kalshi-sports-mbp", "venue": "kalshi", "quote_currency": "USDC",
              "threshold_ms": 5000, "status": "active" } ] }"#)
        .reference_currency("kalshi")
        .is_none());
    }

    #[test]
    fn two_engines_of_one_registry_venue_get_separate_ids() {
        let a = ok(r#"{ "version": 1, "feeds": [
            { "code": "edge-hyper-hl-tob", "venue": "hyperliquid", "quote_currency": "USDC", "threshold_ms": 5000,
              "status": "active" },
            { "code": "edge-hyper-xyz-tob", "venue": "hyperliquid-xyz", "quote_currency": "USDC", "threshold_ms": 5000,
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
                    {{ "code": "edge-hyper-hl-tob", "venue": "{venue}", "quote_currency": "USDC", "threshold_ms": 5000,
                       "status": "active" }} ] }}"#
            );
            assert!(
                matches!(err(&doc), AllowlistError::BadVenueId(_)),
                "venue {venue:?}"
            );
        }
        // Exactly 32 is allowed.
        let max = "a".repeat(32);
        for symbol in ["", "A B", "A%20B", "BTC\\n"] {
            let doc = format!(
                r#"{{ "version": 1, "feeds": [
                    {{ "code": "edge-hyper-hl-tob", "venue": "hyperliquid", "quote_currency": "USDC", "threshold_ms": 5000,
                       "status": "active", "example_symbol": "{symbol}" }} ] }}"#
            );
            assert!(
                matches!(err(&doc), AllowlistError::BadExampleSymbol { .. }),
                "example_symbol {symbol:?}"
            );
        }
        ok(&format!(
            r#"{{ "version": 1, "feeds": [
                {{ "code": "edge-hyper-hl-tob", "venue": "{max}", "quote_currency": "USDC", "threshold_ms": 5000,
                   "status": "active" }} ] }}"#
        ));
    }

    #[test]
    fn halted_parses() {
        let a = ok(r#"{ "version": 1, "feeds": [
            { "code": "edge-phoenix-tob", "venue": "phoenix", "quote_currency": "USDC", "threshold_ms": 2000,
              "status": "halted" } ] }"#);
        assert_eq!(
            a.by_code("edge-phoenix-tob").unwrap().status,
            FeedStatus::Halted {
                quote_currency: "USDC".into()
            }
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
            { "code": "edge-phoenix-tob", "venue": "phoenix", "quote_currency": "USDC", "threshold_ms": 2000,
              "status": "retiring" } ] }"#);
        assert!(
            matches!(e, AllowlistError::MissingField { field: "date", .. }),
            "got {e:?}"
        );
    }

    #[test]
    fn a_malformed_date_is_refused() {
        let e = err(r#"{ "version": 1, "feeds": [
            { "code": "edge-phoenix-tob", "venue": "phoenix", "quote_currency": "USDC", "threshold_ms": 2000,
              "status": "retiring", "date": "15 Dec 2026" } ] }"#);
        assert!(matches!(e, AllowlistError::BadDate { .. }), "got {e:?}");
    }

    #[test]
    fn an_impossible_date_is_refused() {
        for date in [
            "2026-00-10",
            "2026-13-01",
            "2026-02-30",
            "2026-02-29",
            "2026-04-31",
            "2026-01-00",
            "1900-02-29",
        ] {
            let doc = format!(
                r#"{{ "version": 1, "feeds": [
                    {{ "code": "edge-phoenix-tob", "venue": "phoenix", "quote_currency": "USDC", "threshold_ms": 2000,
                       "status": "retiring", "date": "{date}" }} ] }}"#
            );
            assert!(
                matches!(err(&doc), AllowlistError::BadDate { .. }),
                "date {date}"
            );
        }
        for date in ["2028-02-29", "2000-02-29", "2026-12-31"] {
            ok(&format!(
                r#"{{ "version": 1, "feeds": [
                    {{ "code": "edge-phoenix-tob", "venue": "phoenix", "quote_currency": "USDC", "threshold_ms": 2000,
                       "status": "retiring", "date": "{date}" }} ] }}"#
            ));
        }
    }

    #[test]
    fn a_written_category_a_native_id_cannot_carry_is_refused() {
        for category in ["hl:perps", "", "Perps"] {
            let doc = format!(
                r#"{{ "version": 1, "feeds": [
                    {{ "code": "edge-gone-tob", "venue": "gone", "status": "retired",
                       "reason": "r", "date": "2026-10-01", "category": "{category}" }} ] }}"#
            );
            assert!(
                matches!(err(&doc), AllowlistError::BadCategory { .. }),
                "category {category:?}"
            );
        }
    }

    #[test]
    fn serves_survives_reordering_the_feeds() {
        let mut a = ok(EXAMPLE);
        a.feeds.reverse();
        a.feeds.retain(|f| &*f.code != "edge-hyper-hl-mbo");
        assert_eq!(
            &**a.serves("HYPERLIQUID", "hl-perps").unwrap(),
            "hyperliquid"
        );
        assert_eq!(
            &**a.serves("HYPERLIQUID", "xyz-perps").unwrap(),
            "hyperliquid-xyz"
        );
    }

    #[test]
    fn a_code_on_rows_of_one_engine_resolves_every_row() {
        // Two rows on one group code, as a venue's top-of-book and book can be.
        let base = *reg()
            .iter()
            .find(|f| f.code == "edge-kalshi-sports-mbp")
            .unwrap();
        let tob = *reg()
            .iter()
            .find(|f| f.code == "edge-kalshi-sports-tob")
            .unwrap();
        let sibling = Feed {
            code: base.code,
            ..tob
        };
        assert_eq!(
            (sibling.venue, sibling.category),
            (base.venue, base.category)
        );
        let registry = [base, sibling];
        let doc = r#"{ "version": 1, "feeds": [
            { "code": "edge-kalshi-sports-mbp", "venue": "kalshi", "status": "retired",
              "reason": "r", "date": "2026-11-30" } ] }"#;
        let a = parse(doc.as_bytes(), &registry).unwrap();
        let mut want: Vec<u8> = registry
            .iter()
            .flat_map(|r| r.publishers.iter().filter_map(|p| p.channel))
            .collect();
        want.sort_unstable();
        want.dedup();
        match &a.by_code("edge-kalshi-sports-mbp").unwrap().status {
            FeedStatus::Retired { channels, .. } => assert_eq!(channels, &want),
            other => panic!("expected retired, got {other:?}"),
        }
    }

    #[test]
    fn a_code_on_rows_of_two_engines_is_refused() {
        let hl = *reg()
            .iter()
            .find(|f| f.code == "edge-hyper-hl-tob")
            .unwrap();
        let xyz = *reg()
            .iter()
            .find(|f| f.code == "edge-hyper-xyz-tob")
            .unwrap();
        let registry = [
            hl,
            Feed {
                code: hl.code,
                ..xyz
            },
        ];
        let doc = r#"{ "version": 1, "feeds": [
            { "code": "edge-hyper-hl-tob", "venue": "hyperliquid", "quote_currency": "USDC", "threshold_ms": 5000,
              "status": "active" } ] }"#;
        let e = parse(doc.as_bytes(), &registry).unwrap_err();
        assert!(
            matches!(e, AllowlistError::MixedCode(ref c) if c == "edge-hyper-hl-tob"),
            "got {e:?}"
        );
    }

    #[test]
    fn one_venue_id_on_two_registry_venues_is_refused() {
        let e = err(r#"{ "version": 1, "feeds": [
            { "code": "edge-hyper-hl-tob", "venue": "x", "quote_currency": "USDC", "threshold_ms": 5000, "status": "active" },
            { "code": "edge-phoenix-tob", "venue": "x", "quote_currency": "USDC", "threshold_ms": 5000, "status": "active" } ] }"#);
        assert!(
            matches!(e, AllowlistError::SharedVenueId { .. }),
            "got {e:?}"
        );
    }

    #[test]
    fn one_venue_id_on_two_declared_source_ids_is_refused() {
        // Binance's USD-M and spot rows share the name and declare Source IDs 6 and 10.
        let e = err(r#"{ "version": 1, "feeds": [
            { "code": "edge-binance-usdsm-tob", "venue": "binance", "quote_currency": "USDC", "threshold_ms": 5000,
              "status": "active" },
            { "code": "edge-binance-spotp-tob", "venue": "binance", "quote_currency": "USDC", "threshold_ms": 5000,
              "status": "active" } ] }"#);
        assert!(
            matches!(e, AllowlistError::SharedVenueId { .. }),
            "got {e:?}"
        );
    }

    #[test]
    fn one_venue_id_on_two_engines_of_one_name_is_refused_in_either_order() {
        // Native perps (ID 1) and the XYZ builder DEX (ID 7): neither row declares an ID and the
        // name carries both, so they cannot be shown to be one engine.
        let hl = r#"{ "code": "edge-hyper-hl-tob", "venue": "hyperliquid", "quote_currency": "USDC", "threshold_ms": 5000,
                      "status": "active" }"#;
        let xyz = r#"{ "code": "edge-hyper-xyz-tob", "venue": "hyperliquid", "quote_currency": "USDC", "threshold_ms": 5000,
                       "status": "active" }"#;
        for (a, b) in [(hl, xyz), (xyz, hl)] {
            let doc = format!(r#"{{ "version": 1, "feeds": [ {a}, {b} ] }}"#);
            assert!(
                matches!(err(&doc), AllowlistError::SharedVenueId { .. }),
                "doc {doc}"
            );
        }
    }

    #[test]
    fn undeclared_rows_of_a_name_with_two_ids_cannot_share_an_id() {
        // As the hosted registry has Binance: both rows without a declared Source ID.
        let usdsm = Feed {
            source_id: None,
            ..*reg()
                .iter()
                .find(|f| f.code == "edge-binance-usdsm-tob")
                .unwrap()
        };
        let spot = Feed {
            source_id: None,
            ..*reg()
                .iter()
                .find(|f| f.code == "edge-binance-spotp-tob")
                .unwrap()
        };
        let doc = r#"{ "version": 1, "feeds": [
            { "code": "edge-binance-usdsm-tob", "venue": "binance", "quote_currency": "USDC", "threshold_ms": 5000,
              "status": "active" },
            { "code": "edge-binance-spotp-tob", "venue": "binance", "quote_currency": "USDC", "threshold_ms": 5000,
              "status": "active" } ] }"#;
        let e = parse(doc.as_bytes(), &[usdsm, spot]).unwrap_err();
        assert!(
            matches!(e, AllowlistError::SharedVenueId { .. }),
            "got {e:?}"
        );
    }

    #[test]
    fn a_scope_cannot_be_partly_retired() {
        let e = err(r#"{ "version": 1, "feeds": [
            { "code": "edge-hyper-hl-tob", "venue": "hyperliquid", "quote_currency": "USDC", "threshold_ms": 5000,
              "status": "active" },
            { "code": "edge-hyper-hl-mbo", "venue": "hyperliquid", "status": "retired",
              "reason": "r", "date": "2026-11-30" } ] }"#);
        assert!(
            matches!(e, AllowlistError::MixedScopeStatus { .. }),
            "got {e:?}"
        );
    }

    #[test]
    fn a_scopes_entries_must_share_one_status() {
        let tob = r#"{ "code": "edge-hyper-hl-tob", "venue": "hyperliquid", "quote_currency": "USDC", "threshold_ms": 5000,
                       "status": "active" }"#;
        for mbo in [
            r#""status": "halted""#,
            r#""status": "retiring", "date": "2026-12-15""#,
        ] {
            let doc = format!(
                r#"{{ "version": 1, "feeds": [ {tob},
                    {{ "code": "edge-hyper-hl-mbo", "venue": "hyperliquid", "quote_currency": "USDC", "threshold_ms": 5000,
                       {mbo} }} ] }}"#
            );
            assert!(
                matches!(err(&doc), AllowlistError::MixedScopeStatus { .. }),
                "mbo {mbo}"
            );
        }
        let retiring = |code: &str, date: &str| {
            format!(
                r#"{{ "code": "{code}", "venue": "hyperliquid", "quote_currency": "USDC", "threshold_ms": 5000,
                      "status": "retiring", "date": "{date}" }}"#
            )
        };
        let doc = |d2: &str| {
            format!(
                r#"{{ "version": 1, "feeds": [ {}, {} ] }}"#,
                retiring("edge-hyper-hl-tob", "2026-12-15"),
                retiring("edge-hyper-hl-mbo", d2)
            )
        };
        assert!(matches!(
            err(&doc("2026-12-31")),
            AllowlistError::MixedScopeStatus { .. }
        ));
        ok(&doc("2026-12-15"));
    }

    #[test]
    fn a_served_entry_needs_a_quote_currency() {
        for status in [
            r#""status": "active""#,
            r#""status": "halted""#,
            r#""status": "retiring", "date": "2026-12-15""#,
        ] {
            let doc = format!(
                r#"{{ "version": 1, "feeds": [
                    {{ "code": "edge-phoenix-tob", "venue": "phoenix", "threshold_ms": 2000,
                       {status} }} ] }}"#
            );
            assert!(
                matches!(
                    err(&doc),
                    AllowlistError::MissingField {
                        field: "quote_currency",
                        ..
                    }
                ),
                "{status}"
            );
        }
    }

    #[test]
    fn a_quote_currency_must_be_1_to_16_capitals_or_digits() {
        let doc = |currency: &str| {
            format!(
                r#"{{ "version": 1, "feeds": [
                    {{ "code": "edge-phoenix-tob", "venue": "phoenix", "threshold_ms": 2000,
                       "status": "active", "quote_currency": "{currency}" }} ] }}"#
            )
        };
        for good in ["USDC", "USD", "X", "ABCDEFGHIJKLMNOP", "1INCH"] {
            ok(&doc(good));
        }
        for bad in [
            "",
            "usdc",
            "USD C",
            "USD-C",
            "ABCDEFGHIJKLMNOPQ",
            "US\\u0000",
        ] {
            assert!(
                matches!(err(&doc(bad)), AllowlistError::BadQuoteCurrency { .. }),
                "{bad:?}"
            );
        }
    }

    #[test]
    fn a_served_scopes_entries_must_share_one_quote_currency() {
        let doc = |tob: &str, mbo: &str| {
            format!(
                r#"{{ "version": 1, "feeds": [
                    {{ "code": "edge-hyper-hl-tob", "venue": "hyperliquid", "threshold_ms": 5000,
                       "status": "active", "quote_currency": "{tob}" }},
                    {{ "code": "edge-hyper-hl-mbo", "venue": "hyperliquid", "threshold_ms": 5000,
                       "status": "active", "quote_currency": "{mbo}" }} ] }}"#
            )
        };
        assert!(matches!(
            err(&doc("USDC", "USDT")),
            AllowlistError::MixedScopeCurrency { .. }
        ));
        ok(&doc("USDC", "USDC"));
    }

    #[test]
    fn categories_of_one_undeclared_venue_may_share_an_id() {
        let a = ok(r#"{ "version": 1, "feeds": [
            { "code": "edge-kalshi-perps-tob", "venue": "kalshi", "quote_currency": "USDC", "threshold_ms": 5000,
              "status": "active" },
            { "code": "edge-kalshi-sports-mbp", "venue": "kalshi", "quote_currency": "USDC", "threshold_ms": 5000,
              "status": "active" } ] }"#);
        assert_eq!(a.feeds.len(), 2);
    }

    #[test]
    fn a_rowless_retired_entry_cannot_claim_a_registry_rows_scope() {
        let row = reg()
            .iter()
            .find(|f| f.code == "edge-binance-spotp-tob")
            .unwrap();
        let doc = format!(
            r#"{{ "version": 1, "feeds": [
                {{ "code": "edge-gone-tob", "venue": "other", "status": "retired",
                   "reason": "r", "date": "2026-10-01",
                   "source_id": {}, "category": "{}" }} ] }}"#,
            row.source_id.unwrap(),
            row.category
        );
        assert!(
            matches!(err(&doc), AllowlistError::RetiredScopeInUse { .. }),
            "doc {doc}"
        );
    }

    #[test]
    fn a_newer_version_is_refused_for_its_version_whatever_it_adds() {
        let e = err(r#"{ "version": 2, "feeds": [], "new": 1 }"#);
        assert!(
            matches!(e, AllowlistError::UnsupportedVersion(2)),
            "got {e:?}"
        );
    }

    #[test]
    fn a_retired_only_field_on_a_served_entry_is_refused() {
        let e = err(r#"{ "version": 1, "feeds": [
            { "code": "edge-phoenix-tob", "venue": "phoenix", "quote_currency": "USDC", "threshold_ms": 2000,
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
            { "code": "edge-phoenix-tob", "venue": "phoenix", "quote_currency": "USDC", "threshold_ms": 2000,
              "status": "active" },
            { "code": "edge-phoenix-tob", "venue": "phoenix", "quote_currency": "USDC", "threshold_ms": 2000,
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
                { "code": "edge-phoenix-tob", "venue": "phoenix", "quote_currency": "USDC", "threshold_ms": 2000,
                  "status": "active", "retry_after": 9 } ] }"#,
        ] {
            assert!(matches!(err(doc), AllowlistError::Parse(_)), "doc {doc}");
        }
        assert!(matches!(
            err(r#"{ "version": 1, "feeds": [
                { "code": "edge-phoenix-tob", "venue": "phoenix", "quote_currency": "USDC", "threshold_ms": 2000,
                  "status": "paused" } ] }"#),
            AllowlistError::Parse(_)
        ));
    }

    #[test]
    fn defaults_apply() {
        let a = ok(r#"{ "version": 1, "feeds": [
            { "code": "edge-phoenix-tob", "venue": "phoenix", "quote_currency": "USDC", "threshold_ms": 2000,
              "status": "active" },
            { "code": "edge-phoenix-mbp", "venue": "phoenix", "quote_currency": "USDC", "threshold_ms": 2000,
              "status": "active", "retry_after_s": 30, "asset_class": "perpetual" } ] }"#);
        let tob = a.by_code("edge-phoenix-tob").unwrap();
        assert_eq!(tob.retry_after_s, 5);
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
