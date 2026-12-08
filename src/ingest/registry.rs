//! The feed registry as **data**, not code.
//!
//! Which group carries which feed, on which ports, with which published set of channels, is the
//! publisher's to decide and it changes without our involvement — upstream reallocated it four
//! times in dated specs, each reversing the last. Compiling those numbers in makes every such
//! change a rebuild, and makes a stale copy invisible: a wrong port binds a socket that stays silent, and a wrong
//! group code activates nothing, with no warning either way.
//!
//! So the document is supplied to the container at runtime, from one of three sources, in
//! precedence order. This is also the seam the DoubleZero ledger drops into: it becomes a fourth
//! [`Origin`] and nothing else here changes.
//!
//! The parsed document is **leaked once into `'static`** at startup. The registry is immutable and
//! process-lived, so this allocates once and never grows, and it is what keeps the seam free
//! downstream: `FeedKey`, every metric label and every `&'static str` field on [`Feed`] stay
//! exactly as they were. There is deliberately no hot reload — a feed set that changed under a
//! running receiver would leave books and reference data keyed to a topology no longer in effect.

use std::{net::Ipv4Addr, path::PathBuf, time::Duration};

use serde::Deserialize;
use tracing::{info, warn};

use crate::ingest::{
    feeds::{ArbitrationMode, Feed, FeedKind, FeedPorts, FeedPublisher},
    sources::{self, SourceAssignment},
};

/// The document compiled in, so the container runs standalone and always has a fallback.
const BUILT_IN: &str = include_str!("registry.json");

/// The schema version this build understands.
///
/// This is for a change that reinterprets what a field *means*, not for one that adds a field —
/// additive changes are handled by ignoring and reporting unknown keys, so they never bump this and
/// never reach a rejection. A document whose version this build does not know is one whose existing
/// fields it may read wrongly, which is why it is refused rather than applied: under a URL origin
/// that refusal degrades to the built-in copy, under a file it is fatal (see [`load`]).
const SUPPORTED_VERSION: u32 = 1;

/// How long to wait on a registry fetch before falling back to the built-in document. Bounded
/// because this runs on the startup path: an unreachable registry host must not hang the boot.
const FETCH_TIMEOUT: Duration = Duration::from_secs(10);

/// Where the registry document comes from, in precedence order.
#[derive(Debug, Clone)]
pub enum Origin {
    /// `--feed-registry-url` — fetched once at startup. The precursor to reading the ledger.
    Url(String),
    /// `--feed-registry <path>` — a bind-mounted document.
    File(PathBuf),
    /// The document compiled in via `include_str!`, so the container runs standalone.
    BuiltIn,
}

impl Origin {
    /// Resolve the two CLI flags to an origin. A URL wins over a path; neither set means built-in.
    pub fn from_flags(url: &str, path: &str) -> Origin {
        if !url.is_empty() {
            Origin::Url(url.to_string())
        } else if !path.is_empty() {
            Origin::File(PathBuf::from(path))
        } else {
            Origin::BuiltIn
        }
    }
}

/// Why a registry document was refused: it means the document we read is **wrong**, not missing.
///
/// Whether that is fatal depends on where the document came from, and [`load`] is where that is
/// decided — a bind-mounted file or the built-in copy dies here, a URL degrades to the built-in
/// copy with a warning. Unknown *keys* are deliberately not in this enum: they are reported by
/// [`warn_unknown`] and ignored, so an additive upstream change never lands on this path at all.
#[derive(Debug)]
pub enum RegistryError {
    Parse(serde_json::Error),
    UnsupportedVersion(u32),
    NoFeeds,
    EmptyField {
        venue: String,
        field: &'static str,
    },
    UnknownVenue(String),
    /// A `category` outside `[a-z0-9-]+`, which a market-data instrument id cannot carry.
    BadCategory {
        venue: String,
        code: String,
        category: String,
    },
    /// A row declares a `source_id` the resolving `sources` table does not assign to its `venue` —
    /// unassigned, or assigned to another name.
    SourceIdMismatch {
        venue: String,
        category: String,
        source_id: u16,
        /// What the table names that ID, if anything.
        assigned: Option<String>,
    },
    /// A `sources` row carries no `name`, or a name that is not the uppercase form consumers see.
    BadSourceName {
        id: u16,
        name: String,
    },
    /// Two `sources` rows claim the same `id`, giving one wire value two names.
    DuplicateSource {
        id: u16,
        name: String,
    },
    EmptyPublishedSet {
        venue: String,
        category: String,
    },
    /// A row's publisher list is empty, whichever shape (`explicit` or `derived`) produced it — it
    /// would bind nothing and serve nothing while the process reports healthy.
    EmptyPublishers {
        venue: String,
        category: String,
    },
    /// A `--feed-registry` file could not be read. Unlike a `Url` origin, this is an operator's
    /// explicit instruction about this one container, so it must not silently degrade.
    ReadFailed {
        path: PathBuf,
        error: std::io::Error,
    },
    BadRange {
        venue: String,
        lo: u8,
        hi: u8,
    },
    DuplicateBasePort {
        venue: String,
        category: String,
        port: u16,
    },
    PortOverflow {
        venue: String,
        base: u16,
        id: u8,
    },
    /// Two rows share a `(venue, category, kind)` identity.
    DuplicateRow {
        venue: String,
        category: String,
        kind: &'static str,
    },
    /// A venue's rows declare more than one arbitration mode.
    ArbitrationDisagreement {
        venue: String,
    },
    /// A `(venue, category)`'s book rows disagree on `shared_batch_id`.
    SharedBatchIdDisagreement {
        venue: String,
        category: String,
    },
    /// A row that carries no book declares `shared_batch_id`.
    SharedBatchIdOnNonBookRow {
        venue: String,
        category: String,
        kind: &'static str,
    },
    /// Two rows of one `(venue, category)` declare different Source IDs (or one declares an ID and
    /// the other none). Rows sharing a category are one universe to tape ownership and the book
    /// authority, so two engines there would contest one tape and one row would mute the other's
    /// trades.
    SourceIdDisagreement {
        venue: String,
        category: String,
    },
    /// Two tape-claiming rows of one `(venue, category)` disagree on shape: one derives a port per
    /// channel and the other shares one port block. Tape ownership pairs derived rows per channel and
    /// shared-block rows per category, so a mix would elect an owner on each and print twice.
    MixedChannelShape {
        venue: String,
        category: String,
    },
    /// A row's `emit_trades` contradicts whether its kind can ever own a tape.
    EmitTradesDisagrees {
        venue: String,
        category: String,
        kind: &'static str,
    },
    /// Two venues' Market-by-Order rows share a `category`.
    SharedOrderBookCategory {
        category: String,
        venues: [String; 2],
    },
    /// Two receivers would bind the same `(group, port)`.
    DuplicateGroupPort {
        venue: String,
        group: Ipv4Addr,
        port: u16,
    },
    /// A publisher's port block does not match the port-role count its protocol binds.
    PortShape {
        venue: String,
        category: String,
        kind: &'static str,
        base_port: u16,
        expected: u8,
        found: u8,
    },
    /// A row's `group` is not a multicast address. Such a group can never be joined: the receiver
    /// fails on every reconcile tick while the process reports itself up.
    NotMulticast {
        venue: String,
        category: String,
        group: Ipv4Addr,
    },
}

impl std::fmt::Display for RegistryError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            RegistryError::Parse(e) => write!(f, "feed registry does not parse: {e}"),
            RegistryError::UnsupportedVersion(v) => write!(
                f,
                "feed registry is version {v}; this build understands {SUPPORTED_VERSION}"
            ),
            RegistryError::NoFeeds => write!(f, "feed registry lists no feeds"),
            RegistryError::EmptyField { venue, field } => {
                write!(f, "{venue}: `{field}` is empty")
            }
            RegistryError::BadSourceName { id, name } => write!(
                f,
                "source id {id}: `{name}` is not a usable assignment. The id must be non-zero (`0` \
                 is the wire's \"names no registry row\" sentinel), and the name non-empty, \
                 uppercase — the form that reaches consumers as `venue`, as every `venue=` metric \
                 label value and as the `SOURCE:SYMBOL` product identifier — and neither \
                 `UNREGISTERED` nor `SOURCE_<id>`, which are synthesized for an unassigned id"
            ),
            RegistryError::DuplicateSource { id, name } => {
                write!(f, "source id {id} (`{name}`) is assigned twice")
            }
            RegistryError::BadCategory {
                venue,
                code,
                category,
            } => write!(
                f,
                "{venue} row `{code}`: category `{category}` is not `[a-z0-9-]+`, so the \
                 market-data instrument id `<source_id>:<category>:<channel>:<instrument_id>` \
                 could not carry it; use lowercase letters, digits and `-`"
            ),
            RegistryError::UnknownVenue(v) => write!(
                f,
                "venue `{v}` resolves to no Source ID; its messages would be dropped and its \
                 status feed would go unrecorded"
            ),
            RegistryError::SourceIdMismatch {
                venue,
                category,
                source_id,
                assigned,
            } => match assigned {
                Some(name) => write!(
                    f,
                    "{venue}/{category}: `source_id` {source_id} is assigned to `{name}`, not \
                     `{venue}`; the row's health and status would report under another venue's \
                     engine"
                ),
                None => write!(
                    f,
                    "{venue}/{category}: `source_id` {source_id} is not assigned in the `sources` \
                     table; its traffic would be labelled unregistered"
                ),
            },
            RegistryError::EmptyPublishedSet { venue, category } => {
                write!(f, "{venue}/{category}: derived published set is empty")
            }
            RegistryError::NotMulticast {
                venue,
                category,
                group,
            } => write!(
                f,
                "{venue}/{category}: group {group} is not a multicast address; a receiver could \
                 never join it"
            ),
            RegistryError::EmptyPublishers { venue, category } => write!(
                f,
                "{venue}/{category}: publisher list is empty; the row would bind nothing and \
                 serve nothing while reporting healthy"
            ),
            RegistryError::ReadFailed { path, error } => write!(
                f,
                "feed registry file {} could not be read: {error}; a bind-mounted file is an \
                 operator's explicit instruction about this container, so it must not silently \
                 start on the built-in document",
                path.display()
            ),
            RegistryError::BadRange { venue, lo, hi } => {
                write!(f, "{venue}: channel range [{lo}, {hi}] is descending")
            }
            RegistryError::DuplicateBasePort {
                venue,
                category,
                port,
            } => write!(f, "{venue}/{category}: repeats base port {port}"),
            RegistryError::PortOverflow { venue, base, id } => {
                write!(f, "{venue}: port base {base} + channel {id} overflows u16")
            }
            RegistryError::DuplicateRow {
                venue,
                category,
                kind,
            } => write!(
                f,
                "{venue}/{category}: two `{kind}` rows share one identity; the second would be \
                 dropped by feed selection and never bound"
            ),
            RegistryError::SourceIdDisagreement { venue, category } => write!(
                f,
                "{venue}/{category}: rows declare different `source_id`s; rows sharing a category \
                 are one universe to tape ownership, so one engine's row would mute the other's \
                 trades — give each engine its own category"
            ),
            RegistryError::MixedChannelShape { venue, category } => write!(
                f,
                "{venue}/{category}: tape-claiming rows mix a per-channel (`derived`) shape with a \
                 shared port block; tape ownership pairs the first per channel and the second per \
                 category, so each would elect its own owner and the tape would print twice"
            ),
            RegistryError::ArbitrationDisagreement { venue } => write!(
                f,
                "{venue}: rows declare two arbitration modes; the venue's mode is keyed by venue \
                 alone, so it would depend on document order"
            ),
            RegistryError::SharedBatchIdDisagreement { venue, category } => write!(
                f,
                "{venue}/{category}: book rows disagree on `shared_batch_id`; the arbiter reads one \
                 value per venue and category"
            ),
            RegistryError::SharedBatchIdOnNonBookRow {
                venue,
                category,
                kind,
            } => write!(
                f,
                "{venue}/{category}: `shared_batch_id` is declared on a `{kind}` row, which carries \
                 no book; declare it on the market-by-price or market-by-order row"
            ),
            RegistryError::EmitTradesDisagrees {
                venue,
                category,
                kind,
            } => write!(
                f,
                "{venue}/{category}: `emit_trades` disagrees with whether `{kind}` can own a tape"
            ),
            RegistryError::SharedOrderBookCategory { category, venues } => write!(
                f,
                "market-by-order rows on `{}` and `{}` share category `{category}`; a departing \
                 receiver releases its publishers' book standing by category, so each exit would \
                 release the other venue's live paths",
                venues[0], venues[1]
            ),
            RegistryError::DuplicateGroupPort { venue, group, port } => write!(
                f,
                "{venue}: two receivers would bind ({group}, {port}); the kernel would split that \
                 group's datagrams arbitrarily between them"
            ),
            RegistryError::PortShape {
                venue,
                category,
                kind,
                base_port,
                expected,
                found,
            } => write!(
                f,
                "{venue}/{category}: a `{kind}` publisher binds {expected} ports, but block \
                 {base_port} lists {found}. A missing `snapshot` leaves the book in recovery \
                 forever, so the feed connects and produces nothing; an unexpected one binds a \
                 socket the protocol never fills"
            ),
        }
    }
}

impl std::error::Error for RegistryError {}

// -------------------------------------------------------------------------------------------
// The wire model
// -------------------------------------------------------------------------------------------
//
// Deliberately a separate set of types from `feeds::*` rather than serde derives on the domain
// enums: the JSON spellings are a contract with an upstream document, and deriving on `FeedKind`
// would make a Rust variant rename a silent change to that contract.
//
// **No `deny_unknown_fields` anywhere in this module** — the same rule `doublezero-edge/src/types.rs`
// states for the REST types, for the same reason. A field a newer publisher adds must be ignored by
// an older binary, not rejected: the registry is infrastructure that moves underneath a running
// fleet, and rejecting an additive change would take every process down at its next restart. What
// `deny_unknown_fields` was actually buying — a misspelled key not silently defaulting — is bought
// instead by capturing the leftovers in [`Unknown`] and warning about each one by path.

/// Keys the schema does not know, captured rather than rejected so they can be reported.
///
/// `BTreeMap` so the warnings come out in a stable order; a `#[serde(flatten)]` field collects
/// exactly the keys no declared field claimed, which means it needs no maintenance as fields are
/// added.
type Unknown = std::collections::BTreeMap<String, serde_json::Value>;

/// Warn about every key the schema did not recognise, naming its path in the document.
///
/// A `warn` and not an error: an unknown key is either an upstream addition this build predates
/// (harmless, and refusing it is what would crash-loop a fleet) or a typo (harmless to the loader,
/// but it means the author's intent was silently dropped — which is exactly what must not be
/// invisible).
fn warn_unknown(path: &str, unknown: &Unknown) {
    for key in unknown.keys() {
        warn!(key = %format!("{path}.{key}"), "feed registry: unrecognised key, ignored");
    }
}

#[derive(Debug, Deserialize)]
struct Document {
    version: u32,
    /// Documentation carried in the document itself, since JSON has no comments. Never read.
    #[serde(default)]
    #[allow(dead_code)]
    notes: serde_json::Value,
    /// The `Source ID` -> registry-name allocation, generated from `edge-feed-spec/sources/spec.md`.
    ///
    /// Optional: adding it bumps no [`SUPPORTED_VERSION`], so a document written before it existed
    /// is legal and resolves against the compiled-in table in `sources.rs` instead.
    #[serde(default)]
    sources: Vec<SourceRow>,
    feeds: Vec<FeedRow>,
    #[serde(flatten)]
    unknown: Unknown,
}

#[derive(Debug, Deserialize)]
struct SourceRow {
    id: u16,
    name: String,
    #[serde(default)]
    #[allow(dead_code)]
    notes: serde_json::Value,
    #[serde(flatten)]
    unknown: Unknown,
}

#[derive(Debug, Deserialize)]

struct FeedRow {
    venue: String,
    category: String,
    code: String,
    kind: WireKind,
    group: Ipv4Addr,
    emit_trades: bool,
    arbitration: WireArbitration,
    /// Whether this row's publishers stamp `batch_id` from one venue coordinate, so two paths at an
    /// equal slot with equal levels hold the same book. See `Feed::shared_batch_id`.
    #[serde(default)]
    shared_batch_id: bool,
    publishers: Publishers,
    /// A second publisher mirrors this row's whole published set on the **same ports**, stamping every
    /// wire `channel_id` raised by this amount — so a socket bound for channel `N` also receives
    /// datagrams stamped `N + publisher_offset`. Row-level, not shape-specific: which mirror scheme
    /// (if any) a deployment runs is a property of the *feed*, not of whether the document happens
    /// to write its ports out explicitly or derive them from a published set — an `explicit` row is
    /// exactly as capable of being mirrored as a `derived` one (confirmed live: two publishers
    /// sharing one explicit port block, separated only by `channel_id`). `None` (the default)
    /// means no such mirror. See [`crate::ingest::feeds::Feed::mirror_offset`] for what this
    /// becomes downstream.
    #[serde(default)]
    publisher_offset: Option<u8>,
    /// The Source ID this row's publishers stamp. Optional so every existing document still loads,
    /// and an older binary ignores it (no `deny_unknown_fields`) rather than refusing the document.
    /// See [`crate::ingest::feeds::Feed::source_id`].
    #[serde(default)]
    source_id: Option<u16>,
    #[serde(default)]
    #[allow(dead_code)]
    notes: serde_json::Value,
    #[serde(flatten)]
    unknown: Unknown,
}

#[derive(Debug, Clone, Copy, Deserialize)]
enum WireKind {
    TopOfBook,
    Midpoint,
    MarketByOrder,
    MarketByPrice,
}

impl From<WireKind> for FeedKind {
    fn from(k: WireKind) -> FeedKind {
        match k {
            WireKind::TopOfBook => FeedKind::TopOfBook,
            WireKind::Midpoint => FeedKind::Midpoint,
            WireKind::MarketByOrder => FeedKind::MarketByOrder,
            WireKind::MarketByPrice => FeedKind::MarketByPrice,
        }
    }
}

#[derive(Debug, Clone, Copy, Deserialize)]
enum WireArbitration {
    Coordinated,
    Sticky,
}

impl From<WireArbitration> for ArbitrationMode {
    fn from(a: WireArbitration) -> ArbitrationMode {
        match a {
            WireArbitration::Coordinated => ArbitrationMode::Coordinated,
            WireArbitration::Sticky => ArbitrationMode::Sticky,
        }
    }
}

/// How a row lists its publishers: port blocks verbatim, or a published set of channels to expand.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Publishers {
    /// One entry per publisher, ports written out.
    Explicit(Vec<PortBlock>),
    /// A published set of channels plus per-role bases; one publisher per channel at `base + id`.
    Derived(Derived),
}

#[derive(Debug, Deserialize)]
struct PortBlock {
    mktdata: u16,
    refdata: u16,
    /// Present only for the protocols with an in-band snapshot feed (market-by-order and
    /// market-by-price). A two-port block leaves it out rather than repeating a port role.
    #[serde(default)]
    snapshot: Option<u16>,
    #[serde(default)]
    #[allow(dead_code)]
    notes: serde_json::Value,
    #[serde(flatten)]
    unknown: Unknown,
}

#[derive(Debug, Deserialize)]
struct Derived {
    channels: Vec<ChannelSpec>,
    ports: PortBases,
    // `publisher_offset` moved to `FeedRow` (row-level, not shape-specific — a mirror is a
    // property of the feed, not of whether its ports are written out explicitly or derived). A
    // document still nesting it here falls into `unknown` below and is warned about like any
    // other unrecognised key, never silently applied.
    #[serde(default)]
    #[allow(dead_code)]
    notes: serde_json::Value,
    #[serde(flatten)]
    unknown: Unknown,
}

/// One entry of a `derived.channels` published set: either an inclusive `[lo, hi]` span, or a single
/// channel id optionally carrying a display `label`.
///
/// **Untagged, not the externally-tagged form the rest of this module uses**, and deliberately so:
/// the labelled shape (`{"id": 10, "label": "sports.nfl"}`) needs `label` as a sibling of the tag
/// key itself, which the single-field externally-tagged representation cannot express. Trying each
/// variant in order is unambiguous here — `Range` requires a `range` field `Id` does not have, and
/// vice versa.
///
/// A `label` is deliberately **not a field of `Range`**: a range names many channels, not one, so
/// there is no single channel a range-level label could describe. That is enforced structurally
/// rather than by a runtime check — `Range` has no `label` field to populate, so a document that
/// writes one on a range falls into `unknown` and is warned about like any other unrecognised key
/// (see [`report_unknown_keys`]), never applied and never fatal.
#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum ChannelSpec {
    Range {
        range: [u8; 2],
        #[serde(flatten)]
        unknown: Unknown,
    },
    Id {
        id: u8,
        /// A short human label for this one channel (e.g. `"sports.nfl"`), owned by the upstream
        /// deployment inventory. Display-only downstream (see [`crate::ingest::feeds::FeedPublisher::label`])
        /// — never read for lookup, matching or identity here either.
        #[serde(default)]
        label: Option<String>,
        #[serde(flatten)]
        unknown: Unknown,
    },
}

#[derive(Debug, Deserialize)]
struct PortBases {
    mktdata: u16,
    refdata: u16,
    /// Optional because top-of-book binds a **pair** of ports — there is no in-band
    /// snapshot feed on it, and the `5xxxx` slot is left unallocated rather than reused so the
    /// leading digit keeps naming the traffic class.
    #[serde(default)]
    snapshot: Option<u16>,
    #[serde(flatten)]
    unknown: Unknown,
}

// -------------------------------------------------------------------------------------------
// Loading
// -------------------------------------------------------------------------------------------

/// A resolved registry: the leaked rows plus what they came from.
///
/// The origin and version ride along rather than being logged inside [`build`] because the caller
/// installs the rows and the install can lose a race — logging "registry resolved" for a document
/// that was then discarded is precisely the breadcrumb a drift investigation must not be given.
pub struct Loaded {
    pub rows: &'static [Feed],
    /// The document's `Source ID` assignments, or `None` when it carried no `sources` block — in
    /// which case `sources.rs`'s compiled-in table stays in force.
    pub sources: Option<&'static [SourceAssignment]>,
    origin: String,
    version: u32,
    /// Lowercase hex SHA-256 of the exact document text this was built from.
    sha256: String,
}

/// The resolved registry's provenance and shape — the exact figures [`Loaded::log_resolved`]
/// announces once at startup, kept alive afterward (see `ingest::feeds::registry_info`) so
/// `/v1/status` can report them without recomputing anything or reading a log.
#[derive(Debug, Clone)]
pub struct RegistryInfo {
    /// What the rows came from: a URL, a bind-mounted file path, or "built-in" (with a reason
    /// suffix on a fallback, e.g. `"built-in (fetch of <url> failed)"`).
    pub origin: String,
    pub version: u32,
    pub rows: usize,
    pub receivers: usize,
    /// Lowercase hex SHA-256 of the exact document bytes installed: on a URL fallback, the
    /// built-in document's, never the rejected body's. Two hosts reporting the same value run the
    /// same document, whatever their `origin` says.
    pub sha256: String,
}

impl Loaded {
    /// Snapshot of what got installed — the identical figures [`log_resolved`](Self::log_resolved)
    /// announces, for a caller that wants them without going through `tracing`.
    pub fn info(&self) -> RegistryInfo {
        RegistryInfo {
            origin: self.origin.clone(),
            version: self.version,
            rows: self.rows.len(),
            receivers: self.rows.iter().map(|f| f.publishers.len()).sum(),
            sha256: self.sha256.clone(),
        }
    }

    /// Announce the installed registry. Which one a process is running is the first question any
    /// drift investigation asks, and it must not require guessing from behaviour.
    pub fn log_resolved(&self) {
        let snap = self.info();
        info!(
            origin = snap.origin,
            version = snap.version,
            rows = snap.rows,
            receivers = snap.receivers,
            sha256 = snap.sha256,
            "feed registry resolved"
        );
    }

    /// What the rows came from, for a caller that needs to say so without logging.
    pub fn origin(&self) -> &str {
        &self.origin
    }
}

/// Resolve and validate the registry, leaking the rows into `'static`.
///
/// Async only because the `Url` origin fetches; the file and built-in ones never await.
///
/// **A rejected document degrades or refuses depending on where it came from, and the asymmetry is
/// the whole point:**
///
/// - [`Origin::Url`] — *any* failure (unreachable host, malformed body, a `version` this build
///   predates, a validation error) warns and falls back to the built-in copy. A remote registry is
///   infrastructure that moves underneath a running fleet, and because resolution happens only at
///   startup, refusing would not kill the fleet when the document changed — it would kill each
///   process at its next reschedule, hours later and far from the cause. A host that is *up* and
///   serving one new field must not be worse than a host that is down.
/// - [`Origin::File`] and [`Origin::BuiltIn`] — fatal. A bind-mounted file is an operator's explicit
///   instruction about this one container, so a wrong one must not run; and a built-in copy that
///   does not load is a build defect.
///
/// The built-in copy is by construction last-known-good, which is what makes the fallback safe.
pub async fn load(origin: Origin) -> Result<Loaded, RegistryError> {
    match &origin {
        Origin::Url(url) => {
            let fallback = |reason: &str| {
                build(BUILT_IN, &format!("built-in ({reason})"))
                    .expect("the built-in feed registry document is valid")
            };
            match fetch(url).await {
                Err(e) => {
                    warn!(%url, error = %e,
                          "feed registry fetch failed; falling back to the built-in document");
                    Ok(fallback(&format!("fetch of {url} failed")))
                }
                Ok(text) => match build(&text, &format!("url {url}")) {
                    Ok(loaded) => Ok(loaded),
                    Err(e) => {
                        warn!(%url, error = %e,
                              "fetched feed registry was rejected; falling back to the built-in \
                               document");
                        Ok(fallback(&format!("url {url} rejected")))
                    }
                },
            }
        }
        Origin::File(path) => match std::fs::read_to_string(path) {
            // Fatal, like the parse errors beside it: a bind-mounted file is an operator's
            // explicit instruction about this one container, and a wrong or missing one (an
            // unmounted volume, a typo'd path) must not silently start on the built-in copy — that
            // is the stale-copy failure mode this registry exists to surface, not hide.
            Err(e) => Err(RegistryError::ReadFailed {
                path: path.clone(),
                error: e,
            }),
            Ok(text) => build(&text, &format!("file {}", path.display())),
        },
        Origin::BuiltIn => load_built_in(),
    }
}

/// The built-in document, parsed. The fallback path and the one tests use.
pub fn load_built_in() -> Result<Loaded, RegistryError> {
    build(BUILT_IN, "built-in")
}

/// Hard cap on a fetched registry response body.
///
/// A hostile or compromised registry endpoint could otherwise stream an unbounded body through
/// `.text()`, OOM-killing the process instead of ever reaching the fallback — and then
/// crash-looping re-fetching under `--restart unless-stopped`. Far beyond any real registry
/// document (the built-in one, our largest, is a few KB), so this never binds in practice.
const MAX_FETCH_BYTES: u64 = 8 * 1024 * 1024;

/// [`fetch`]'s error: an HTTP/transport failure, or a body that crossed [`MAX_FETCH_BYTES`].
/// Exceeding the cap is treated exactly like any other fetch failure — [`load`] degrades to the
/// built-in document for either.
#[derive(Debug)]
enum FetchError {
    Http(reqwest::Error),
    TooLarge,
    NotUtf8,
}

impl std::fmt::Display for FetchError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            FetchError::Http(e) => write!(f, "{e}"),
            FetchError::TooLarge => {
                write!(f, "response body exceeds the {MAX_FETCH_BYTES}-byte cap")
            }
            FetchError::NotUtf8 => write!(f, "response body is not valid UTF-8"),
        }
    }
}

impl std::error::Error for FetchError {}

impl From<reqwest::Error> for FetchError {
    fn from(e: reqwest::Error) -> Self {
        FetchError::Http(e)
    }
}

async fn fetch(url: &str) -> Result<String, FetchError> {
    let mut resp = reqwest::Client::builder()
        .timeout(FETCH_TIMEOUT)
        .build()?
        .get(url)
        .send()
        .await?
        .error_for_status()?;

    // Refuse a declared oversize body before reading any of it, then enforce the same cap while
    // accumulating: a chunked reply declares no length, so the header check alone would miss it.
    if resp.content_length().is_some_and(|n| n > MAX_FETCH_BYTES) {
        return Err(FetchError::TooLarge);
    }

    let mut body = Vec::new();
    while let Some(chunk) = resp.chunk().await? {
        if body.len() as u64 + chunk.len() as u64 > MAX_FETCH_BYTES {
            return Err(FetchError::TooLarge);
        }
        body.extend_from_slice(&chunk);
    }
    String::from_utf8(body).map_err(|_| FetchError::NotUtf8)
}

/// Parse, validate, expand and leak. The single place a document becomes feed rows.
fn build(text: &str, origin: &str) -> Result<Loaded, RegistryError> {
    let doc: Document = serde_json::from_str(text).map_err(RegistryError::Parse)?;
    if doc.version != SUPPORTED_VERSION {
        return Err(RegistryError::UnsupportedVersion(doc.version));
    }
    if doc.feeds.is_empty() {
        return Err(RegistryError::NoFeeds);
    }
    report_unknown_keys(&doc);

    let sources = source_assignments(&doc.sources)?;
    let mut rows = Vec::with_capacity(doc.feeds.len());
    for row in &doc.feeds {
        rows.push(feed_from(row, sources)?);
    }
    check_cross_row_invariants(&rows)?;
    let table = sources.unwrap_or_else(sources::assignments);
    for (venue, category) in undeclared_shared_rows(&rows, table) {
        info!(
            venue,
            category,
            "feed registry row declares no source_id although several Source IDs share its \
             venue name; its engines' health and status are reported together under the name"
        );
    }

    Ok(Loaded {
        rows: Box::leak(rows.into_boxed_slice()),
        sources,
        origin: origin.to_string(),
        version: doc.version,
        sha256: sha256_hex(text.as_bytes()),
    })
}

/// Lowercase hex SHA-256 of `bytes`.
fn sha256_hex(bytes: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    use std::fmt::Write;
    Sha256::digest(bytes)
        .iter()
        .fold(String::with_capacity(64), |mut s, b| {
            let _ = write!(s, "{b:02x}");
            s
        })
}

/// The `(venue, category)` of every row that declares no `source_id` although the resolving table
/// gives its venue name several Source IDs — the rows whose engines `FeedHealth` cannot tell apart,
/// so one engine streaming masks another's outage under the shared name.
///
/// Reported, not refused (#187): the hosted Hyperliquid rows are such rows today. Refusing them is the
/// follow-up once their fragments declare a `source_id` — and infra's validator has to refuse them
/// first.
fn undeclared_shared_rows(
    rows: &[Feed],
    table: &[SourceAssignment],
) -> Vec<(&'static str, &'static str)> {
    let mut out: Vec<(&'static str, &'static str)> = rows
        .iter()
        .filter(|f| f.source_id.is_none())
        .filter(|f| table.iter().filter(|a| a.name == f.venue).count() > 1)
        .map(|f| (f.venue, f.category))
        .collect();
    out.sort_unstable();
    out.dedup();
    out
}

/// Whether `s` is a category a row may carry: `[a-z0-9-]+`, so the market-data instrument id
/// `<source_id>:<category>:<channel>:<instrument_id>` can carry it.
pub fn is_category(s: &str) -> bool {
    !s.is_empty()
        && s.bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

/// Names `sources::source_label` synthesizes for an unassigned Source ID, so a block may not claim
/// one.
fn reserved(name: &str) -> bool {
    name == "UNREGISTERED"
        || name
            .strip_prefix("SOURCE_")
            .is_some_and(|rest| !rest.is_empty() && rest.chars().all(|c| c.is_ascii_digit()))
}

/// Validate and leak the document's `sources` block, or `None` if it carried none.
///
/// Leaked like every other `'static` field a document produces, so a resolved name stays a
/// `&'static str` all the way to the metric labels and the wire.
fn source_assignments(
    rows: &[SourceRow],
) -> Result<Option<&'static [SourceAssignment]>, RegistryError> {
    if rows.is_empty() {
        return Ok(None);
    }
    let mut out: Vec<SourceAssignment> = Vec::with_capacity(rows.len());
    for r in rows {
        // `0` is the wire's "names no registry row" sentinel (see `NormalizedQuote::source_id`), and
        // `SOURCE_<id>`/`UNREGISTERED` are the labels `sources::source_label` synthesizes for an id
        // this block does not assign — a row claiming either collides with an unregistered source in
        // the arbiter's `(venue, symbol)` dedup key, the collision `DuplicateSource` refuses one
        // level in.
        if r.id == 0 || r.name.is_empty() || r.name != r.name.to_uppercase() || reserved(&r.name) {
            return Err(RegistryError::BadSourceName {
                id: r.id,
                name: r.name.clone(),
            });
        }
        if out.iter().any(|a| a.id == r.id) {
            return Err(RegistryError::DuplicateSource {
                id: r.id,
                name: r.name.clone(),
            });
        }
        out.push(SourceAssignment {
            id: r.id,
            name: leak(&r.name),
        });
    }
    Ok(Some(Box::leak(out.into_boxed_slice())))
}

/// Walk the document warning about every key the schema did not claim.
fn report_unknown_keys(doc: &Document) {
    warn_unknown("$", &doc.unknown);
    for (i, s) in doc.sources.iter().enumerate() {
        warn_unknown(&format!("$.sources[{i}]"), &s.unknown);
    }
    for (i, row) in doc.feeds.iter().enumerate() {
        let at = format!("$.feeds[{i}]");
        warn_unknown(&at, &row.unknown);
        match &row.publishers {
            Publishers::Explicit(blocks) => {
                for (j, b) in blocks.iter().enumerate() {
                    warn_unknown(&format!("{at}.publishers.explicit[{j}]"), &b.unknown);
                }
            }
            Publishers::Derived(d) => {
                warn_unknown(&format!("{at}.publishers.derived"), &d.unknown);
                warn_unknown(&format!("{at}.publishers.derived.ports"), &d.ports.unknown);
                for (k, spec) in d.channels.iter().enumerate() {
                    let at = format!("{at}.publishers.derived.channels[{k}]");
                    match spec {
                        // Also where a `label` written on a `range` entry is caught: `Range` has no
                        // `label` field, so it lands here and is reported, never applied.
                        ChannelSpec::Range { unknown, .. } => warn_unknown(&at, unknown),
                        ChannelSpec::Id { unknown, .. } => warn_unknown(&at, unknown),
                    }
                }
            }
        }
    }
}

/// The invariants that span rows, and so cannot be checked while building one.
///
/// These were previously asserted only by `#[cfg(test)]` tests over the built-in document. That was
/// sufficient while the registry was compiled in — a violation could not reach a running process
/// without failing the build first — and stopped being sufficient the moment a document could be
/// supplied at runtime, because a supplied document that violates any of them loads and runs.
/// Checking them here puts the built-in document through the same path an operator's document takes;
/// the tests that pin them still pass, now as coverage of this code rather than as a parallel
/// assertion.
/// How many ports one publisher of this protocol binds.
///
/// A real property of the protocols rather than a convention: market-by-order and market-by-price
/// recover their books from an **in-band snapshot feed** on a dedicated port, and top-of-book and
/// midpoint have no such feed — which is why the `5xxxx` slot is left unallocated for them rather
/// than reused, so the leading digit keeps naming the traffic class.
fn port_roles_for(kind: FeedKind) -> u8 {
    match kind {
        FeedKind::TopOfBook | FeedKind::Midpoint => 2,
        FeedKind::MarketByOrder | FeedKind::MarketByPrice => 3,
    }
}

fn check_cross_row_invariants(rows: &[Feed]) -> Result<(), RegistryError> {
    let mut triples = std::collections::HashSet::new();
    let mut modes: std::collections::HashMap<&str, ArbitrationMode> =
        std::collections::HashMap::new();
    let mut declared: std::collections::HashMap<(&str, &str), Option<u16>> =
        std::collections::HashMap::new();
    let mut shapes: std::collections::HashMap<(&str, &str), bool> =
        std::collections::HashMap::new();
    let mut group_ports = std::collections::HashSet::new();
    let mut mbo_categories: std::collections::HashMap<&str, &str> =
        std::collections::HashMap::new();
    let mut shared_slots: std::collections::HashMap<(&str, &str), bool> =
        std::collections::HashMap::new();

    for f in rows {
        // `(venue, category, kind)` is the identity of a row. A duplicate is silently dropped by
        // `main`'s feed selection, so the second row's publishers would never be bound.
        if !triples.insert((f.venue, f.category, f.kind)) {
            return Err(RegistryError::DuplicateRow {
                venue: f.venue.to_string(),
                category: f.category.to_string(),
                kind: f.kind.label(),
            });
        }

        // Scoped per **venue**, not per `(venue, category)`: the arbiter's mode map is keyed by
        // venue alone (`Arbiter::set_mode`), so two rows that disagree resolve last-write-wins and
        // the venue's arbitration then depends on document order. Enforcing it at the granularity
        // the consumer actually uses is what makes that unreachable.
        match modes.entry(f.venue) {
            std::collections::hash_map::Entry::Occupied(e) if *e.get() != f.arbitration => {
                return Err(RegistryError::ArbitrationDisagreement {
                    venue: f.venue.to_string(),
                })
            }
            std::collections::hash_map::Entry::Occupied(_) => {}
            std::collections::hash_map::Entry::Vacant(e) => {
                e.insert(f.arbitration);
            }
        }

        // Book rows only: the arbiter installs one value per `(venue, category)` and only the book
        // gate reads it, so a top-of-book row declaring it would declare the book scope unchecked.
        let book_row = matches!(f.kind, FeedKind::MarketByPrice | FeedKind::MarketByOrder);
        if f.shared_batch_id && !book_row {
            return Err(RegistryError::SharedBatchIdOnNonBookRow {
                venue: f.venue.to_string(),
                category: f.category.to_string(),
                kind: f.kind.label(),
            });
        }
        if book_row
            && *shared_slots
                .entry((f.venue, f.category))
                .or_insert(f.shared_batch_id)
                != f.shared_batch_id
        {
            return Err(RegistryError::SharedBatchIdDisagreement {
                venue: f.venue.to_string(),
                category: f.category.to_string(),
            });
        }

        // Tape ownership (`reconcile::tape_owners`) and the book authority's scope key on
        // `(venue, category)`, never on the Source ID, so rows sharing one are a single universe.
        // Two engines declared there would contest one tape and the owning row would mute the
        // other's trades outright. `None` against `Some` disagrees too: that is a document that
        // declared an engine on one row of the universe and forgot its sibling.
        match declared.entry((f.venue, f.category)) {
            std::collections::hash_map::Entry::Occupied(e) if *e.get() != f.source_id => {
                return Err(RegistryError::SourceIdDisagreement {
                    venue: f.venue.to_string(),
                    category: f.category.to_string(),
                })
            }
            std::collections::hash_map::Entry::Occupied(_) => {}
            std::collections::hash_map::Entry::Vacant(e) => {
                e.insert(f.source_id);
            }
        }

        // Tape ownership is elected per `(venue, category, channel)` for a derived row and per
        // `(venue, category)` for a shared-block one (`reconcile::Universe`), which is only sound if
        // a category's tape-claiming rows are all one or all the other.
        if crate::ingest::reconcile::tape_rank_is_some(f.kind) {
            let derived = f.publishers.iter().any(|p| p.channel.is_some());
            match shapes.entry((f.venue, f.category)) {
                std::collections::hash_map::Entry::Occupied(e) if *e.get() != derived => {
                    return Err(RegistryError::MixedChannelShape {
                        venue: f.venue.to_string(),
                        category: f.category.to_string(),
                    })
                }
                std::collections::hash_map::Entry::Occupied(_) => {}
                std::collections::hash_map::Entry::Vacant(e) => {
                    e.insert(derived);
                }
            }
        }

        // `emit_trades` is a capability claim the reconciler's ranking has to agree with, in both
        // directions: claiming trades on a kind the ranking never admits mutes a venue that has no
        // other claimant, and not claiming them on a rankable kind gets the row handed the tape and
        // printing anyway — the double print the one-emitter invariant exists to prevent.
        if f.emit_trades != crate::ingest::reconcile::tape_rank_is_some(f.kind) {
            return Err(RegistryError::EmitTradesDisagrees {
                venue: f.venue.to_string(),
                category: f.category.to_string(),
                kind: f.kind.label(),
            });
        }

        // A Market-by-Order receiver releases its publishers' book standing by **category** as it
        // exits (`Arbiter::forget_publisher_books`) — the one scope it and the `MarketKey` provably
        // agree on, since the key is filed under the *wire* venue and the row's venue can differ.
        // That is exact only while one venue's rows own the category: two Market-by-Order rows on
        // different venues, served by one publisher host, would have each exit release the other's
        // live paths, and a recovering path can then wipe a book a healthy peer is serving.
        if f.kind == FeedKind::MarketByOrder {
            match mbo_categories.entry(f.category) {
                std::collections::hash_map::Entry::Occupied(e) if *e.get() != f.venue => {
                    return Err(RegistryError::SharedOrderBookCategory {
                        category: f.category.to_string(),
                        venues: [(*e.get()).to_string(), f.venue.to_string()],
                    })
                }
                std::collections::hash_map::Entry::Occupied(_) => {}
                std::collections::hash_map::Entry::Vacant(e) => {
                    e.insert(f.venue);
                }
            }
        }

        let expected_roles = port_roles_for(f.kind);
        for p in f.publishers {
            // The port-role count is a property of the protocol, so a block that does not match it is a
            // wrong block. This is also what keeps a *typo* in an optional key from failing silently:
            // with no `deny_unknown_fields`, a misspelled `snapshot` is absorbed into the unknown map
            // and the block quietly becomes two-port — a market-by-price row that then binds no
            // snapshot socket, never syncs its book, and serves nothing while reading healthy. That
            // is the exact silent failure this registry exists to eliminate, so it dies at startup.
            let found = if p.ports.snapshot().is_some() { 3 } else { 2 };
            if found != expected_roles {
                return Err(RegistryError::PortShape {
                    venue: f.venue.to_string(),
                    category: f.category.to_string(),
                    kind: f.kind.label(),
                    base_port: p.base_port(),
                    expected: expected_roles,
                    found,
                });
            }

            // Two sockets on one `(group, port)` land in the same `SO_REUSEPORT` set, so the kernel
            // splits that group's datagrams arbitrarily between them: each receiver sees a random
            // subset of publishers, duplicating reference data and scrambling per-publisher metrics.
            let mut ports = vec![p.ports.mktdata(), p.ports.refdata()];
            if let Some(s) = p.ports.snapshot() {
                ports.push(s);
            }
            for port in ports {
                if !group_ports.insert((f.group, port)) {
                    return Err(RegistryError::DuplicateGroupPort {
                        venue: f.venue.to_string(),
                        group: f.group,
                        port,
                    });
                }
            }
        }
    }
    Ok(())
}

fn feed_from(
    row: &FeedRow,
    sources: Option<&'static [SourceAssignment]>,
) -> Result<Feed, RegistryError> {
    for (field, value) in [
        ("venue", &row.venue),
        ("category", &row.category),
        ("code", &row.code),
    ] {
        if value.is_empty() {
            return Err(RegistryError::EmptyField {
                venue: row.venue.clone(),
                field,
            });
        }
    }
    // Otherwise the row would publish instrument ids that `NativeId::parse` refuses.
    if !is_category(&row.category) {
        return Err(RegistryError::BadCategory {
            venue: row.venue.clone(),
            code: row.code.clone(),
            category: row.category.clone(),
        });
    }
    if !row.group.is_multicast() {
        return Err(RegistryError::NotMulticast {
            venue: row.venue.clone(),
            category: row.category.clone(),
            group: row.group,
        });
    }
    // A venue that resolves to no Source ID is dropped by `receiver::record_revealed`, so its
    // `status` feed goes unrecorded — a row that ingests but never reports. Checked against **this
    // document's own** `sources` block, falling back to the compiled-in table only when it carries
    // none: the document supplies the mapping now rather than being validated against code, so a
    // row and the block that names its venue always travel together. Resolution is exact, so a
    // near-miss spelling is refused here rather than splitting every downstream lookup that keys on
    // the venue string (arbitration mode, the channel-filter purge, `--feed` selection).
    let resolves = match sources {
        Some(a) => a.iter().any(|s| s.name == row.venue),
        None => !sources::source_ids_of(&row.venue).is_empty(),
    };
    if !resolves {
        return Err(RegistryError::UnknownVenue(row.venue.clone()));
    }
    // The name resolving is not enough once several IDs share it: with `{6, BINANCE}` alone in
    // the table, a row declaring 8 would validate on its name and its traffic would be labelled
    // unregistered. The declared ID must be one the same table assigns to this very name.
    if let Some(id) = row.source_id {
        let assigned = match sources {
            Some(a) => a.iter().find(|s| s.id == id).map(|s| s.name),
            None => sources::source_name(id),
        };
        if assigned != Some(row.venue.as_str()) {
            return Err(RegistryError::SourceIdMismatch {
                venue: row.venue.clone(),
                category: row.category.clone(),
                source_id: id,
                assigned: assigned.map(str::to_string),
            });
        }
    }

    // Row-level: which mirror scheme (if any) a deployment runs is a property of the feed, not of
    // whether its publishers are written out explicitly or derived — both shapes carry it the same
    // way (see `FeedRow::publisher_offset`).
    let mirror_offset = row.publisher_offset;

    let publishers: Vec<FeedPublisher> = match &row.publishers {
        Publishers::Explicit(blocks) => blocks.iter().map(block_to_publisher).collect(),
        Publishers::Derived(d) => expand(row, d)?,
    };

    // A row with no publishers binds nothing and serves nothing, but validates cleanly and reads
    // healthy — the desired feed set is simply empty. `Derived` already refuses an empty published set
    // (`EmptyPublishedSet`, above), but `explicit` had no equivalent check; this catches both shapes,
    // whichever produced the empty list.
    if publishers.is_empty() {
        return Err(RegistryError::EmptyPublishers {
            venue: row.venue.clone(),
            category: row.category.clone(),
        });
    }

    // Base ports are the `publisher` metric label and the reconciler's task-key component, so a
    // duplicate would silently merge two publishers' state machines into one receiver task.
    let mut seen = std::collections::HashSet::new();
    for p in &publishers {
        if !seen.insert(p.base_port()) {
            return Err(RegistryError::DuplicateBasePort {
                venue: row.venue.clone(),
                category: row.category.clone(),
                port: p.base_port(),
            });
        }
    }

    Ok(Feed {
        venue: leak(&row.venue),
        category: leak(&row.category),
        code: leak(&row.code),
        kind: row.kind.into(),
        group: row.group,
        publishers: Box::leak(publishers.into_boxed_slice()),
        emit_trades: row.emit_trades,
        arbitration: row.arbitration.into(),
        shared_batch_id: row.shared_batch_id,
        mirror_offset,
        source_id: row.source_id,
    })
}

/// An explicit block carries no channel id: its publishers share a base port and are separated
/// in-band, which is exactly what [`FeedPublisher::channel`]'s `None` states.
fn block_to_publisher(b: &PortBlock) -> FeedPublisher {
    FeedPublisher {
        ports: ports(b.mktdata, b.refdata, b.snapshot),
        channel: None,
        label: None,
    }
}

fn ports(mktdata: u16, refdata: u16, snapshot: Option<u16>) -> FeedPorts {
    match snapshot {
        Some(snapshot) => FeedPorts::ThreePort {
            mktdata,
            refdata,
            snapshot,
        },
        None => FeedPorts::TwoPort { mktdata, refdata },
    }
}

/// Expand a derived published set into one [`FeedPublisher`] per channel, ascending.
///
/// A channel is an independent state machine (its own `Reset Count`, sequence series, manifest seq
/// and snapshot cycle), so one channel is one receiver task with its own processor state and books
/// — the same shape a mirrored publisher already has. Ports are `base + id` on every port role,
/// which
/// is the arithmetic the publisher itself asserts; a subscriber that computes it differently joins
/// the right group and hears silence.
fn expand(row: &FeedRow, d: &Derived) -> Result<Vec<FeedPublisher>, RegistryError> {
    let entries = published_set_entries(row, &d.channels)?;
    let p = &d.ports;
    entries
        .iter()
        .map(|e| {
            let id = e.id;
            let off = u16::from(id);
            let role = |base: u16| {
                base.checked_add(off).ok_or(RegistryError::PortOverflow {
                    venue: row.venue.clone(),
                    base,
                    id,
                })
            };
            Ok(FeedPublisher {
                ports: ports(
                    role(p.mktdata)?,
                    role(p.refdata)?,
                    p.snapshot.map(role).transpose()?,
                ),
                // Recorded, not recomputed downstream: this is the one place the id and the block
                // are both in hand, and it is what lets the channel filter decline a channel by
                // never binding its socket (see `ingest::channel_filter`).
                channel: Some(id),
                // Leaked alongside every other `'static` field this row produces (see `leak`);
                // display-only downstream, never a lookup key.
                label: e.label.as_deref().map(leak),
            })
        })
        .collect()
}

/// One published set id, with its label if the document supplied one (always `None` for an id that
/// came from a `range` — see [`ChannelSpec`]).
struct PublishedSetEntry {
    id: u8,
    label: Option<String>,
}

/// Flatten ranges and singletons into a deduped, ascending list of ids with their labels.
///
/// Deduped rather than rejected on repeat: the same id reaching the expander twice would produce two
/// publishers on one port block, and the published set is a human-edited list where a singleton overlapping
/// a range is a plausible edit, not a corrupt document. The dedup is **reported** rather than
/// swallowed — silently accepting it would hide the one case where it is not benign, an author who
/// wrote the id twice meaning two different channels and got one.
///
/// A duplicate keeps whichever label was supplied first (a range's `None` never overrides a
/// singleton's label seen earlier or later for the same id) — dedup is about the id, not about
/// picking a winning label, and the ordering is document order via a stable merge rather than an
/// artifact of sort order.
fn published_set_entries(
    row: &FeedRow,
    channels: &[ChannelSpec],
) -> Result<Vec<PublishedSetEntry>, RegistryError> {
    let mut merged: std::collections::BTreeMap<u8, Option<String>> =
        std::collections::BTreeMap::new();
    let mut listed = 0usize;
    for spec in channels {
        match spec {
            ChannelSpec::Range {
                range: [lo, hi], ..
            } => {
                let (lo, hi) = (*lo, *hi);
                if lo > hi {
                    return Err(RegistryError::BadRange {
                        venue: row.venue.clone(),
                        lo,
                        hi,
                    });
                }
                for id in lo..=hi {
                    listed += 1;
                    merged.entry(id).or_insert(None);
                }
            }
            ChannelSpec::Id { id, label, .. } => {
                listed += 1;
                merged
                    .entry(*id)
                    .and_modify(|existing| match (existing.as_deref(), label.as_deref()) {
                        // Two labels for one id: the published set disagrees with itself about what this
                        // channel is called. Keeping the first silently would show an operator a
                        // name the document does not unambiguously assign — and the duplicate-id
                        // case already warns, so saying nothing here is the inconsistent choice.
                        // Not fatal: a label is display-only and never resolves anything, so a
                        // conflict must not cost the fleet a feed.
                        (Some(kept), Some(dropped)) if kept != dropped => warn!(
                            venue = %row.venue,
                            channel = id,
                            kept,
                            dropped,
                            "registry: channel id listed twice with different labels; keeping the first"
                        ),
                        (None, Some(_)) => existing.clone_from(label),
                        _ => {}
                    })
                    .or_insert_with(|| label.clone());
            }
        }
    }
    let distinct = merged.len();
    if distinct != listed {
        warn!(
            venue = row.venue,
            category = row.category,
            listed,
            distinct,
            "feed registry: the published set repeats channel ids; the duplicates were collapsed"
        );
    }
    if merged.is_empty() {
        return Err(RegistryError::EmptyPublishedSet {
            venue: row.venue.clone(),
            category: row.category.clone(),
        });
    }
    Ok(merged
        .into_iter()
        .map(|(id, label)| PublishedSetEntry { id, label })
        .collect())
}

/// Leak one document string into `'static`. Runs once per field at startup over a handful of rows.
fn leak(s: &str) -> &'static str {
    Box::leak(s.to_string().into_boxed_str())
}

/// The `events` row's published set of channels (group code `edge-kalshi-sports-mbp`), read from the
/// **document** rather than from the expanded rows.
///
/// A test helper, not the authority: reading the document is what lets the port tests assert
/// the `base + id` derivation instead of merely echoing whatever the expander produced.
#[cfg(test)]
pub(crate) fn sports_channel_ids() -> Vec<u8> {
    let doc: Document = serde_json::from_str(BUILT_IN).expect("built-in document parses");
    let row = doc
        .feeds
        .iter()
        .find(|f| f.code == "edge-kalshi-sports-mbp")
        .expect("built-in document has no events row");
    match &row.publishers {
        Publishers::Derived(d) => published_set_entries(row, &d.channels)
            .expect("events published set")
            .into_iter()
            .map(|e| e.id)
            .collect(),
        Publishers::Explicit(_) => panic!("the events row must carry a derived published set"),
    }
}

/// Parse a single feed row (wrapped in a one-row document) and return the resulting [`Feed`].
///
/// A cross-module test helper: `processor.rs`'s mirror tests want a `Feed::mirror_offset` that
/// actually came from parsing a document — not one poked directly onto a hand-built `DatagramCtx` —
/// so the registry's own parsing is what is under test, exactly like the live defect was.
#[cfg(test)]
pub(crate) fn parse_one_row(feed_json: &str) -> Feed {
    let doc = format!(r#"{{"version":1,"feeds":[{feed_json}]}}"#);
    build(&doc, "test").expect("document parses").rows[0]
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    fn doc_with(feeds: &str) -> String {
        format!(r#"{{"version":1,"feeds":[{feeds}]}}"#)
    }

    const SPORTS_ROW: &str = r#"{
        "venue":"KALSHI","category":"sports","code":"c","kind":"MarketByPrice",
        "group":"233.84.178.20","emit_trades":true,"arbitration":"Sticky",
        "publishers":{"derived":{
            "channels":[{"range":[10,12]},{"id":49}],
            "ports":{"mktdata":33000,"refdata":43000,"snapshot":53000}}}}"#;

    /// A second row on the same venue, disjoint in every dimension the invariants key on.
    const PERPS_ROW: &str = r#"{
        "venue":"KALSHI","category":"perps","code":"d","kind":"TopOfBook",
        "group":"233.84.178.3","emit_trades":true,"arbitration":"Sticky",
        "publishers":{"explicit":[{"mktdata":7576,"refdata":7577}]}}"#;

    /// Serve one fixed body over HTTP on an ephemeral port, forever. Returns the URL.
    ///
    /// Hand-rolled rather than pulling in a test HTTP server: the loader only ever issues a plain
    /// GET and reads the body, so a fixed response is a complete oracle for it.
    async fn serve(body: &'static str) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                let mut buf = [0u8; 2048];
                let _ = sock.read(&mut buf).await;
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\
                     Connection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                let _ = sock.write_all(resp.as_bytes()).await;
            }
        });
        format!("http://{addr}/registry.json")
    }

    fn built_in_row_count() -> usize {
        load_built_in().unwrap().rows.len()
    }

    /// The fallback actually happened — not merely "no error", which an empty registry would also
    /// satisfy. Both halves matter: the origin says built-in, and the rows *are* the built-in rows.
    fn assert_fell_back(loaded: &Loaded) {
        assert!(
            loaded.origin().starts_with("built-in"),
            "origin does not name the built-in document: {}",
            loaded.origin()
        );
        assert_eq!(
            loaded.rows.len(),
            built_in_row_count(),
            "fell back to something that is not the built-in registry"
        );
    }

    #[test]
    fn built_in_document_loads() {
        let loaded = load_built_in().expect("built-in document is valid");
        assert!(!loaded.rows.is_empty());
    }

    /// Ranges and singletons flatten to one ascending, deduped list, and every port role is offset by
    /// the id — the property the whole derived form exists for.
    #[test]
    fn derived_rows_expand_to_base_plus_id() {
        let loaded = build(&doc_with(SPORTS_ROW), "test").unwrap();
        let ports: Vec<(u16, u16, Option<u16>)> = loaded.rows[0]
            .publishers
            .iter()
            .map(|p| (p.ports.mktdata(), p.ports.refdata(), p.ports.snapshot()))
            .collect();
        assert_eq!(
            ports,
            vec![
                (33010, 43010, Some(53010)),
                (33011, 43011, Some(53011)),
                (33012, 43012, Some(53012)),
                (33049, 43049, Some(53049)),
            ]
        );
    }

    /// A row with no `publisher_offset` carries no mirror — the state every row but the mirrored
    /// ones is in today. True of either shape: `PERPS_ROW` here is `explicit` and declares
    /// nothing, `SPORTS_ROW` is `derived` and declares nothing.
    #[test]
    fn a_row_with_no_publisher_offset_has_no_mirror_offset() {
        let loaded = build(&doc_with(&format!("{SPORTS_ROW},{PERPS_ROW}")), "test").unwrap();
        let sports = loaded.rows.iter().find(|f| f.category == "sports").unwrap();
        assert_eq!(sports.mirror_offset, None);
        let perps = loaded.rows.iter().find(|f| f.category == "perps").unwrap();
        assert_eq!(perps.mirror_offset, None);
    }

    /// `publisher_offset` is row-level, so a `derived` row still records it as data exactly as
    /// before, and it changes nothing about port derivation — the mirror sends to the identical
    /// ports, only its wire `channel_id` is raised.
    #[test]
    fn a_derived_row_records_publisher_offset_without_touching_port_derivation() {
        let row = SPORTS_ROW.replacen(
            r#""publishers":{"derived""#,
            r#""publisher_offset":100,"publishers":{"derived""#,
            1,
        );
        let loaded = build(&doc_with(&row), "test").unwrap();
        let sports = &loaded.rows[0];
        assert_eq!(sports.mirror_offset, Some(100));
        let ports: Vec<(u16, u16, Option<u16>)> = sports
            .publishers
            .iter()
            .map(|p| (p.ports.mktdata(), p.ports.refdata(), p.ports.snapshot()))
            .collect();
        assert_eq!(
            ports,
            vec![
                (33010, 43010, Some(53010)),
                (33011, 43011, Some(53011)),
                (33012, 43012, Some(53012)),
                (33049, 43049, Some(53049)),
            ],
            "publisher_offset must not shift ports; the mirror binds nothing new"
        );
    }

    /// **The regression this change fixes.** An `explicit` row is exactly as capable of declaring
    /// a mirror as a `derived` one — the mirror on the live host is two publishers sharing one
    /// explicit port block, separated only by `channel_id` (N vs N+100). Under the bug,
    /// `publisher_offset` lived only inside `derived` and every `explicit` row's `mirror_offset`
    /// was hard-wired to `None`, so this row's mirror never canonicalised and every market it
    /// carried entered the catalog twice.
    #[test]
    fn an_explicit_row_can_declare_a_publisher_offset() {
        let row = PERPS_ROW.replacen(
            r#""publishers":{"explicit""#,
            r#""publisher_offset":100,"publishers":{"explicit""#,
            1,
        );
        let loaded = build(&doc_with(&row), "test").unwrap();
        let perps = &loaded.rows[0];
        assert_eq!(
            perps.mirror_offset,
            Some(100),
            "an explicit row must be able to declare the same mirror a derived row can"
        );
        // Ports are the one explicit block, untouched: the mirror shares the socket, it does not
        // bind a new one.
        assert_eq!(
            (
                perps.publishers[0].ports.mktdata(),
                perps.publishers[0].ports.refdata(),
            ),
            (7576, 7577),
        );
    }

    /// A derived publisher records the channel its block came from, and an explicit one records
    /// `None`. That distinction is the whole basis of the bind-time channel filter: `Some` means one
    /// socket per channel (declinable), `None` means a shared base port separated in-band (not).
    /// Recomputing it downstream from the base port is impossible — the derived block's base does
    /// not survive into the `'static` rows — so a slip here would silently make every row look flat.
    #[test]
    fn a_derived_publisher_records_its_channel_and_an_explicit_one_does_not() {
        let loaded = build(&doc_with(&format!("{SPORTS_ROW},{PERPS_ROW}")), "test").unwrap();
        let sports = loaded.rows.iter().find(|f| f.category == "sports").unwrap();
        assert_eq!(
            sports
                .publishers
                .iter()
                .map(|p| p.channel)
                .collect::<Vec<_>>(),
            vec![Some(10), Some(11), Some(12), Some(49)]
        );
        let perps = loaded.rows.iter().find(|f| f.category == "perps").unwrap();
        assert_eq!(
            perps
                .publishers
                .iter()
                .map(|p| p.channel)
                .collect::<Vec<_>>(),
            vec![None]
        );
    }

    /// No snapshot base means a two-port block, not a snapshot port role silently aliased onto
    /// another.
    ///
    /// On a **top-of-book** row, because that is the protocol the two-role shape is legal for — the
    /// derived form has to support it for the sibling row that arrives with its own publisher.
    #[test]
    fn a_derived_row_without_a_snapshot_base_binds_two_ports() {
        let row = SPORTS_ROW
            .replace(r#","snapshot":53000"#, "")
            .replace(r#""kind":"MarketByPrice""#, r#""kind":"TopOfBook""#);
        let loaded = build(&doc_with(&row), "test").unwrap();
        assert_eq!(loaded.rows[0].publishers[0].ports.snapshot(), None);
        assert_eq!(loaded.rows[0].publishers.len(), 4, "the row still expanded");
    }

    // ---------------------------------------------------------------------------------------
    // Forward compatibility: an additive upstream change must not stop an older binary
    // ---------------------------------------------------------------------------------------

    /// A key this build does not know is **ignored and reported**, never rejected. The registry is
    /// infrastructure that moves underneath a running fleet, so a publisher adding a field must not
    /// take every process down at its next restart. Same rule `doublezero-edge/src/types.rs` states.
    #[test]
    fn an_unrecognised_key_is_ignored_at_every_level() {
        let row = SPORTS_ROW
            .replace(
                r#""venue":"KALSHI""#,
                r#""venue":"KALSHI","future_row_field":1"#,
            )
            .replace(
                r#""ports":{"mktdata":33000"#,
                r#""ports":{"future_port_field":true,"mktdata":33000"#,
            );
        let doc = doc_with(&row).replace(r#""version":1"#, r#""version":1,"future_doc_field":[]"#);
        let loaded = build(&doc, "test").expect("an additive change must still load");
        assert_eq!(loaded.rows.len(), 1);
        assert_eq!(loaded.rows[0].publishers.len(), 4, "the row still expanded");
    }

    /// The one thing `deny_unknown_fields` was buying stays bought a different way: a *required*
    /// field that is missing (because it was misspelled) is still fatal, so a typo cannot quietly
    /// default. `emit_trades` defaulting to false would be a muted tape with nothing to show for it.
    #[test]
    fn a_misspelled_required_field_is_still_fatal() {
        let row = SPORTS_ROW.replace(r#""emit_trades""#, r#""emit_trads""#);
        assert!(matches!(
            build(&doc_with(&row), "test"),
            Err(RegistryError::Parse(_))
        ));
    }

    // ---------------------------------------------------------------------------------------
    // Where a rejected document is fatal, and where it degrades
    // ---------------------------------------------------------------------------------------

    /// A URL-sourced document that does not parse falls back rather than erroring. A remote registry
    /// is infrastructure; refusing here would crash-loop a fleet through the *success* path.
    #[tokio::test]
    async fn an_unparseable_url_document_falls_back() {
        let url = serve("this is not json").await;
        let loaded = load(Origin::Url(url))
            .await
            .expect("fallback, not an error");
        assert_fell_back(&loaded);
    }

    /// Same for a `version` this build predates — otherwise the version gate is the identical trap
    /// one layer up, and no upstream change, additive or versioned, would be tolerable.
    #[tokio::test]
    async fn a_future_version_from_a_url_falls_back() {
        let url = serve(r#"{"version":99,"feeds":[]}"#).await;
        let loaded = load(Origin::Url(url))
            .await
            .expect("fallback, not an error");
        assert_fell_back(&loaded);
    }

    /// And for a document that parses but violates an invariant.
    #[tokio::test]
    async fn an_invalid_url_document_falls_back() {
        let url = serve(r#"{"version":1,"feeds":[]}"#).await;
        let loaded = load(Origin::Url(url))
            .await
            .expect("fallback, not an error");
        assert_fell_back(&loaded);
    }

    /// A URL that *is* good is used, so the fallback tests above are not passing vacuously.
    #[tokio::test]
    async fn a_valid_url_document_is_used() {
        let url = serve(
            r#"{"version":1,"feeds":[{
                "venue":"PHOENIX","category":"spot","code":"c","kind":"TopOfBook",
                "group":"233.84.178.18","emit_trades":true,"arbitration":"Coordinated",
                "publishers":{"explicit":[{"mktdata":9201,"refdata":9202}]}}]}"#,
        )
        .await;
        let loaded = load(Origin::Url(url)).await.expect("valid document");
        assert!(loaded.origin().starts_with("url "), "{}", loaded.origin());
        assert_eq!(loaded.rows.len(), 1);
    }

    /// A bind-mounted file is an operator's explicit instruction about this one container, so a
    /// wrong one must **not** run — the asymmetry with the URL origin is the whole point.
    #[tokio::test]
    async fn an_unparseable_file_document_is_fatal() {
        let path = std::env::temp_dir().join("dz-registry-bad.json");
        std::fs::write(&path, "this is not json").unwrap();
        let err = load(Origin::File(path.clone())).await;
        std::fs::remove_file(&path).ok();
        assert!(matches!(err, Err(RegistryError::Parse(_))));
    }

    /// A file that cannot be *read* is fatal, like the parse errors beside it — it is an operator's
    /// explicit instruction about this one container (an unmounted volume, a typo'd path), and must
    /// not silently start on the built-in copy the way the `Url` origin does.
    #[tokio::test]
    async fn an_unreadable_file_is_fatal() {
        let err = load(Origin::File(PathBuf::from("/nonexistent/registry.json")))
            .await
            .map(|_| ())
            .expect_err("an unreadable file must not fall back");
        assert!(matches!(err, RegistryError::ReadFailed { .. }), "{err:?}");
    }

    /// The `Url` origin's degrade-on-failure behavior is unchanged: a fetch failure (as opposed to
    /// the file case above, now fatal) still falls back to the built-in document.
    #[tokio::test]
    async fn an_unreachable_url_still_falls_back() {
        // Nothing listens on this loopback port: the connection is refused.
        let loaded = load(Origin::Url("http://127.0.0.1:1".to_string()))
            .await
            .expect("fallback, not an error");
        assert_fell_back(&loaded);
    }

    /// The built-in copy failing to load is a build defect, so it stays fatal at `build`.
    #[test]
    fn an_unsupported_version_is_fatal_when_not_from_a_url() {
        let doc = doc_with(SPORTS_ROW).replace(r#""version":1"#, r#""version":2"#);
        assert!(matches!(
            build(&doc, "test"),
            Err(RegistryError::UnsupportedVersion(2))
        ));
    }

    // ---------------------------------------------------------------------------------------
    // Per-row validation
    // ---------------------------------------------------------------------------------------

    /// A venue with no Source ID ingests but never reports — `record_revealed` drops it.
    #[test]
    fn an_unresolvable_venue_is_fatal() {
        let row = SPORTS_ROW.replace(r#""venue":"KALSHI""#, r#""venue":"NOPE""#);
        assert!(matches!(
            build(&doc_with(&row), "test"),
            Err(RegistryError::UnknownVenue(v)) if v == "NOPE"
        ));
    }

    #[test]
    fn an_empty_code_is_fatal() {
        let row = SPORTS_ROW.replace(r#""code":"c""#, r#""code":"""#);
        assert!(matches!(
            build(&doc_with(&row), "test"),
            Err(RegistryError::EmptyField { field: "code", .. })
        ));
    }

    #[test]
    fn an_empty_published_set_is_fatal() {
        let row = SPORTS_ROW.replace(r#"{"range":[10,12]},{"id":49}"#, "");
        assert!(matches!(
            build(&doc_with(&row), "test"),
            Err(RegistryError::EmptyPublishedSet { .. })
        ));
    }

    #[test]
    fn a_descending_range_is_fatal() {
        let row = SPORTS_ROW.replace(r#"{"range":[10,12]}"#, r#"{"range":[12,10]}"#);
        assert!(matches!(
            build(&doc_with(&row), "test"),
            Err(RegistryError::BadRange { lo: 12, hi: 10, .. })
        ));
    }

    /// `base + id` past `u16::MAX` must fail loudly rather than wrap onto an unrelated port.
    #[test]
    fn a_port_overflow_is_fatal() {
        let row = SPORTS_ROW.replace(r#""mktdata":33000"#, r#""mktdata":65530"#);
        assert!(matches!(
            build(&doc_with(&row), "test"),
            Err(RegistryError::PortOverflow { .. })
        ));
    }

    /// Two publishers on one base port collapse into one reconciler task key and one metric child.
    #[test]
    fn a_duplicate_base_port_within_a_row_is_fatal() {
        let row = r#"{
            "venue":"PHOENIX","category":"spot","code":"c","kind":"TopOfBook",
            "group":"233.84.178.18","emit_trades":true,"arbitration":"Coordinated",
            "publishers":{"explicit":[
                {"mktdata":9201,"refdata":9202},{"mktdata":9201,"refdata":9302}]}}"#;
        assert!(matches!(
            build(&doc_with(row), "test"),
            Err(RegistryError::DuplicateBasePort { port: 9201, .. })
        ));
    }

    /// A singleton that also falls inside a range yields one publisher, not two on one port block.
    #[test]
    fn overlapping_published_set_entries_dedup() {
        let row = SPORTS_ROW.replace(r#"{"id":49}"#, r#"{"id":11}"#);
        let loaded = build(&doc_with(&row), "test").unwrap();
        assert_eq!(loaded.rows[0].publishers.len(), 3);
    }

    // ---------------------------------------------------------------------------------------
    // Channel labels
    // ---------------------------------------------------------------------------------------

    /// A single-channel published-set entry may carry a `label`; a sibling entry with none must
    /// report the field **absent**, not `null` — the field is display-only and its absence is the
    /// normal case (the built-in document ships with none at all), so a spurious `null` would be a
    /// regression a bare "no error" check could not catch.
    #[test]
    fn a_channel_label_is_carried_and_an_unlabelled_sibling_has_none() {
        let row = SPORTS_ROW.replace(r#"{"id":49}"#, r#"{"id":49,"label":"sports.catchall"}"#);
        let loaded = build(&doc_with(&row), "test").unwrap();
        let by_channel = |id: u8| {
            loaded.rows[0]
                .publishers
                .iter()
                .find(|p| p.channel == Some(id))
                .unwrap_or_else(|| panic!("no publisher for channel {id}"))
        };
        assert_eq!(by_channel(49).label, Some("sports.catchall"));
        assert_eq!(
            by_channel(10).label,
            None,
            "an unlabelled published set entry must carry no label, not an empty one"
        );
    }

    /// A `range` entry names many channels, not one, so it may never carry a `label`. Enforced
    /// structurally (only the single-id shape has the field), so a document that writes one on a
    /// range degrades to an ignored, warned-about unknown key rather than mislabelling — or worse,
    /// rejecting — the whole span.
    #[test]
    fn a_label_on_a_range_entry_is_ignored_not_applied() {
        let row = SPORTS_ROW.replace(
            r#"{"range":[10,12]}"#,
            r#"{"range":[10,12],"label":"should-never-apply"}"#,
        );
        let loaded = build(&doc_with(&row), "test").expect("an extra key must not be fatal");
        for id in [10u8, 11, 12] {
            let p = loaded.rows[0]
                .publishers
                .iter()
                .find(|p| p.channel == Some(id))
                .unwrap_or_else(|| panic!("no publisher for channel {id}"));
            assert_eq!(
                p.label, None,
                "a range's label must never be applied to its channels: channel {id}"
            );
        }
    }

    #[test]
    fn a_document_with_no_feeds_is_fatal() {
        assert!(matches!(
            build(r#"{"version":1,"feeds":[]}"#, "test"),
            Err(RegistryError::NoFeeds)
        ));
    }

    // ---------------------------------------------------------------------------------------
    // Cross-row invariants
    //
    // Enforced here rather than only by tests over the built-in document: a *supplied* document
    // that violates any of these otherwise loads and runs, and each one fails silently downstream.
    // ---------------------------------------------------------------------------------------

    /// Two rows sharing `(venue, category, kind)`: feed selection dedups on that triple, so the
    /// second row's publishers would be dropped and never bound.
    #[test]
    fn a_duplicate_row_identity_is_fatal() {
        let twin = SPORTS_ROW
            .replace(r#""code":"c""#, r#""code":"other""#)
            .replace(r#""group":"233.84.178.20""#, r#""group":"233.84.178.21""#);
        assert!(matches!(
            build(&doc_with(&format!("{SPORTS_ROW},{twin}")), "test"),
            Err(RegistryError::DuplicateRow { .. })
        ));
    }

    /// A venue's rows must agree on arbitration: the arbiter's mode map is keyed by venue alone, so
    /// disagreement resolves last-write-wins and the venue's mode depends on document order.
    #[test]
    fn disagreeing_arbitration_within_a_venue_is_fatal() {
        let other = PERPS_ROW.replace(
            r#""arbitration":"Sticky""#,
            r#""arbitration":"Coordinated""#,
        );
        assert!(matches!(
            build(&doc_with(&format!("{SPORTS_ROW},{other}")), "test"),
            Err(RegistryError::ArbitrationDisagreement { .. })
        ));
    }

    /// The book rows of one `(venue, category)` must agree on `shared_batch_id`.
    #[test]
    fn shared_batch_id_disagreeing_within_a_venue_category_is_fatal() {
        let mbp = SPORTS_ROW.replace(
            r#""arbitration":"Sticky","#,
            r#""arbitration":"Sticky","shared_batch_id":true,"#,
        );
        let mbo = r#"{"venue":"KALSHI","category":"sports","code":"e","kind":"MarketByOrder",
            "group":"233.84.178.30","emit_trades":false,"arbitration":"Sticky",
            "publishers":{"explicit":[{"mktdata":7600,"refdata":7601,"snapshot":7602}]}}"#;
        assert!(matches!(
            build(&doc_with(&format!("{mbp},{mbo}")), "test"),
            Err(RegistryError::SharedBatchIdDisagreement { .. })
        ));
        let agreeing = mbo.replace(
            r#""arbitration":"Sticky","#,
            r#""arbitration":"Sticky","shared_batch_id":true,"#,
        );
        assert!(build(&doc_with(&format!("{mbp},{agreeing}")), "test").is_ok());
        assert!(
            build(&doc_with(&format!("{mbp},{PERPS_ROW}")), "test").is_ok(),
            "a top-of-book row need not repeat it"
        );
    }

    /// Only the book gate reads it, so a row with no book declaring it is a mistake, not a no-op.
    #[test]
    fn shared_batch_id_on_a_row_with_no_book_is_fatal() {
        let tob = PERPS_ROW.replace(
            r#""arbitration":"Sticky","#,
            r#""arbitration":"Sticky","shared_batch_id":true,"#,
        );
        assert!(matches!(
            build(&doc_with(&tob), "test"),
            Err(RegistryError::SharedBatchIdOnNonBookRow { .. })
        ));
    }

    #[test]
    fn a_document_without_shared_batch_id_defaults_to_false() {
        let loaded = build(&doc_with(SPORTS_ROW), "test").unwrap();
        assert!(loaded.rows.iter().all(|f| !f.shared_batch_id));
    }

    /// Two venues' Market-by-Order rows must not share a `category`. A departing receiver releases
    /// its publishers' book standing by category — the one scope it and the `MarketKey` provably
    /// agree on — so each venue's exit would release the other's live paths, and a recovering path can
    /// then wipe a book a healthy peer is serving. Nothing downstream notices; the invariant is the
    /// only thing that says so, and it is written where whoever adds the second row will read it.
    #[test]
    fn two_venues_sharing_an_order_book_category_is_fatal() {
        let mbo = |venue: &str, code: &str, group: &str, port: u16| {
            format!(
                r#"{{"venue":"{venue}","category":"perps","code":"{code}","kind":"MarketByOrder",
                "group":"{group}","emit_trades":false,"arbitration":"Sticky",
                "publishers":{{"explicit":[{{"mktdata":{port},"refdata":{},"snapshot":{}}}]}}}}"#,
                port + 1,
                port + 2
            )
        };
        // One venue owning the category is the legitimate case and must still load.
        assert!(build(
            &doc_with(&mbo("KALSHI", "a", "233.84.178.30", 7600)),
            "test"
        )
        .is_ok());

        let two_venues = format!(
            "{},{}",
            mbo("KALSHI", "a", "233.84.178.30", 7600),
            mbo("HYPERLIQUID", "b", "233.84.178.31", 7610)
        );
        assert!(matches!(
            build(&doc_with(&two_venues), "test"),
            Err(RegistryError::SharedOrderBookCategory { .. })
        ));
    }

    /// `emit_trades` must agree with the tape ranking in both directions. A depth-only kind claiming
    /// the tape has a flag stuck false and silently emits nothing.
    #[test]
    fn emit_trades_disagreeing_with_the_tape_ranking_is_fatal() {
        let row = SPORTS_ROW.replace(r#""kind":"MarketByPrice""#, r#""kind":"MarketByOrder""#);
        assert!(matches!(
            build(&doc_with(&row), "test"),
            Err(RegistryError::EmitTradesDisagrees { .. })
        ));
    }

    /// Two receivers on one `(group, port)` land in the same `SO_REUSEPORT` set, so the kernel
    /// splits that group's datagrams arbitrarily between them.
    #[test]
    fn a_reused_group_port_across_rows_is_fatal() {
        let clash = PERPS_ROW
            .replace(r#""group":"233.84.178.3""#, r#""group":"233.84.178.20""#)
            .replace(
                r#"{"mktdata":7576,"refdata":7577}"#,
                r#"{"mktdata":33010,"refdata":7577}"#,
            );
        assert!(matches!(
            build(&doc_with(&format!("{SPORTS_ROW},{clash}")), "test"),
            Err(RegistryError::DuplicateGroupPort { port: 33010, .. })
        ));
    }

    /// A book protocol without its snapshot port is refused at startup rather than binding a
    /// two-port block that never syncs.
    ///
    /// This is the structural close on the one sharp edge of dropping `deny_unknown_fields`: a
    /// *misspelled optional* key is absorbed into the unknown map and warned, so a typo'd `snapshot`
    /// would otherwise silently produce this exact block — a feed that connects, reads healthy and
    /// serves nothing, which is far harder to diagnose than a startup error.
    #[test]
    fn a_market_by_price_row_without_a_snapshot_port_is_fatal() {
        let row = SPORTS_ROW.replace(r#","snapshot":53000"#, "");
        assert!(matches!(
            build(&doc_with(&row), "test"),
            Err(RegistryError::PortShape {
                kind: "mbp",
                expected: 3,
                found: 2,
                base_port: 33010,
                ..
            })
        ));
    }

    /// And the same typo the other way: a top-of-book row carries no in-band snapshot feed, so a
    /// third port would bind a socket the protocol never fills.
    #[test]
    fn a_top_of_book_row_with_a_snapshot_port_is_fatal() {
        let row = PERPS_ROW.replace(
            r#"{"mktdata":7576,"refdata":7577}"#,
            r#"{"mktdata":7576,"refdata":7577,"snapshot":7578}"#,
        );
        assert!(matches!(
            build(&doc_with(&row), "test"),
            Err(RegistryError::PortShape {
                kind: "tob",
                expected: 2,
                found: 3,
                ..
            })
        ));
    }

    /// The two rows above are otherwise legal together, so the four tests are not passing because
    /// any two-row document is rejected.
    #[test]
    fn two_disjoint_rows_on_one_venue_load() {
        let loaded = build(&doc_with(&format!("{SPORTS_ROW},{PERPS_ROW}")), "test").unwrap();
        assert_eq!(loaded.rows.len(), 2);
    }

    #[test]
    fn flags_resolve_in_precedence_order() {
        assert!(matches!(Origin::from_flags("", ""), Origin::BuiltIn));
        assert!(matches!(Origin::from_flags("", "/p"), Origin::File(_)));
        assert!(matches!(
            Origin::from_flags("http://x", "/p"),
            Origin::Url(_)
        ));
    }

    // ---------------------------------------------------------------------------------------
    // Venue resolution
    // ---------------------------------------------------------------------------------------

    /// The retired pre-launch codename now resolves to nothing, so a document still naming it is
    /// refused outright rather than validating and then splitting every downstream lookup that keys
    /// on the venue string.
    #[test]
    fn the_retired_venue_codename_is_fatal() {
        let row = PERPS_ROW.replace(r#""venue":"KALSHI""#, r#""venue":"LASHAY""#);
        assert!(matches!(
            build(&doc_with(&row), "test"),
            Err(RegistryError::UnknownVenue(v)) if v == "LASHAY"
        ));
    }

    // ---------------------------------------------------------------------------------------
    // The `sources` block
    // ---------------------------------------------------------------------------------------

    /// Build a document carrying an explicit `sources` block.
    fn doc_with_sources(sources: &str, feeds: &str) -> String {
        format!(r#"{{"version":1,"sources":[{sources}],"feeds":[{feeds}]}}"#)
    }

    /// The point of moving the mapping into the document: a venue the compiled-in table has never
    /// heard of resolves because the block assigns it, with no code change and no version bump.
    #[test]
    fn a_source_the_document_assigns_resolves_without_a_code_change() {
        let row = SPORTS_ROW.replace(r#""venue":"KALSHI""#, r#""venue":"NEWVENUE""#);
        let loaded = build(
            &doc_with_sources(r#"{"id":9,"name":"NEWVENUE"}"#, &row),
            "test",
        )
        .expect("a document that assigns its own venue must load");
        assert_eq!(
            loaded.sources.expect("the block must be installed"),
            &[SourceAssignment {
                id: 9,
                name: "NEWVENUE"
            }]
        );
        assert!(
            sources::source_ids_of("NEWVENUE").is_empty(),
            "not installed"
        );
    }

    /// A document with no block is legal (adding it bumps no `SUPPORTED_VERSION`), so its rows are
    /// validated against the compiled-in table and nothing is installed over it. The hosted document
    /// will take exactly this path until it is republished.
    #[test]
    fn a_document_with_no_sources_block_falls_back_to_the_compiled_in_table() {
        let loaded = build(&doc_with(SPORTS_ROW), "test").expect("legal without the block");
        assert!(loaded.sources.is_none());
        assert_eq!(sources::source_ids_of("KALSHI"), vec![3]);
    }

    /// The validation inverts with the mapping: once a document carries the block, a `venue` that
    /// block does not assign is refused even if the compiled-in table would have resolved it.
    #[test]
    fn a_venue_the_block_does_not_assign_is_fatal() {
        assert!(matches!(
            build(&doc_with_sources(r#"{"id":1,"name":"HYPERLIQUID"}"#, SPORTS_ROW), "test"),
            Err(RegistryError::UnknownVenue(v)) if v == "KALSHI"
        ));
    }

    /// A name that is not the uppercase form consumers see is refused: it is emitted verbatim as
    /// `venue` and as every `venue=` metric label value, so a lowercase row would split a consumer's
    /// `SOURCE:SYMBOL` join against the same upstream source seen from another host.
    #[test]
    fn a_non_uppercase_source_name_is_fatal() {
        assert!(matches!(
            build(
                &doc_with_sources(r#"{"id":3,"name":"Kalshi"}"#, SPORTS_ROW),
                "test"
            ),
            Err(RegistryError::BadSourceName { id: 3, .. })
        ));
    }

    /// Two rows sharing an id would give one wire value two names.
    #[test]
    fn a_duplicate_source_id_is_fatal() {
        let block = r#"{"id":3,"name":"KALSHI"},{"id":3,"name":"OTHER"}"#;
        assert!(matches!(
            build(&doc_with_sources(block, SPORTS_ROW), "test"),
            Err(RegistryError::DuplicateSource { .. })
        ));
    }

    /// Several ids may share a name; a row naming it resolves.
    #[test]
    fn ids_sharing_a_name_load() {
        let block = r#"{"id":3,"name":"KALSHI"},{"id":4,"name":"KALSHI"}"#;
        let loaded = build(&doc_with_sources(block, SPORTS_ROW), "test").expect("loads");
        assert_eq!(loaded.sources.expect("installed").len(), 2);
    }

    /// Two engines under one name, each row declaring its own Source ID — the shape the Binance
    /// rows take. `{source_id}` placeholders let each test vary one row.
    fn two_engine_rows(perp_id: &str, spot_id: &str) -> String {
        format!(
            r#"{{
            "venue":"BINANCE","category":"usdsm","code":"edge-binance-usdsm-tob","kind":"TopOfBook",
            "group":"233.84.178.23","emit_trades":true,"arbitration":"Sticky"{perp_id},
            "publishers":{{"explicit":[{{"mktdata":30001,"refdata":30002}}]}}}},{{
            "venue":"BINANCE","category":"spot","code":"edge-binance-spot-tob","kind":"TopOfBook",
            "group":"233.84.178.31","emit_trades":true,"arbitration":"Sticky"{spot_id},
            "publishers":{{"explicit":[{{"mktdata":30001,"refdata":30002}}]}}}}"#
        )
    }
    const BOTH_BINANCE_IDS: &str = r#"{"id":6,"name":"BINANCE"},{"id":8,"name":"BINANCE"}"#;

    /// Each row carries the ID it declares, so health and status can tell the engines apart.
    #[test]
    fn a_row_carries_its_declared_source_id() {
        let rows = two_engine_rows(r#","source_id":6"#, r#","source_id":8"#);
        let loaded = build(&doc_with_sources(BOTH_BINANCE_IDS, &rows), "test").expect("loads");
        let ids: Vec<_> = loaded
            .rows
            .iter()
            .map(|f| (f.category, f.source_id))
            .collect();
        assert_eq!(ids, vec![("usdsm", Some(6)), ("spot", Some(8))]);
    }

    /// The name resolving is not enough: with only `{6, BINANCE}` assigned, the spot row's name
    /// resolves while its declared ID does not, and its traffic would be labelled unregistered.
    #[test]
    fn a_source_id_the_block_does_not_assign_is_fatal() {
        let rows = two_engine_rows(r#","source_id":6"#, r#","source_id":8"#);
        let err = build(
            &doc_with_sources(r#"{"id":6,"name":"BINANCE"}"#, &rows),
            "test",
        )
        .map(|_| ())
        .expect_err("ID 8 is unassigned");
        assert!(
            matches!(
                &err,
                RegistryError::SourceIdMismatch { category, source_id: 8, assigned: None, .. }
                    if category == "spot"
            ),
            "{err:?}"
        );
    }

    /// An ID assigned to another name would file this row's health under that venue's engine.
    #[test]
    fn a_source_id_assigned_to_another_venue_is_fatal() {
        let block = format!(r#"{BOTH_BINANCE_IDS},{{"id":1,"name":"HYPERLIQUID"}}"#);
        let rows = two_engine_rows(r#","source_id":6"#, r#","source_id":1"#);
        let err = build(&doc_with_sources(&block, &rows), "test")
            .map(|_| ())
            .expect_err("ID 1 is HYPERLIQUID's");
        assert!(
            matches!(
                &err,
                RegistryError::SourceIdMismatch { source_id: 1, assigned: Some(n), .. }
                    if n == "HYPERLIQUID"
            ),
            "{err:?}"
        );
    }

    /// Rows sharing a `(venue, category)` are one universe to tape ownership, so declaring two
    /// engines there would let one row mute the other's trades. A second row of the usdsm category
    /// (a market-by-price sibling) declaring spot's ID is refused, and so is one declaring none.
    #[test]
    fn rows_of_one_category_declaring_different_source_ids_are_refused() {
        let sibling = |id: &str| {
            format!(
                r#",{{
            "venue":"BINANCE","category":"usdsm","code":"x","kind":"MarketByPrice",
            "group":"233.84.178.40","emit_trades":true,"arbitration":"Sticky"{id},
            "publishers":{{"explicit":[{{"mktdata":31001,"refdata":31002,"snapshot":31003}}]}}}}"#
            )
        };
        let rows = two_engine_rows(r#","source_id":6"#, r#","source_id":8"#);
        for id in [r#","source_id":8"#, ""] {
            let doc = doc_with_sources(BOTH_BINANCE_IDS, &format!("{rows}{}", sibling(id)));
            let err = build(&doc, "test")
                .map(|_| ())
                .expect_err("one universe, two engines");
            assert!(
                matches!(&err, RegistryError::SourceIdDisagreement { category, .. } if category == "usdsm"),
                "{id:?}: {err:?}"
            );
        }
        let doc = doc_with_sources(
            BOTH_BINANCE_IDS,
            &format!("{rows}{}", sibling(r#","source_id":6"#)),
        );
        build(&doc, "test").expect("a sibling agreeing on the ID loads");
    }

    /// A category whose tape-claiming rows mix a derived row with a shared-block one is refused:
    /// ownership would be elected per channel for one and per category for the other, and both would
    /// print. Two derived rows (the Kalshi events and elections pairs) load.
    #[test]
    fn a_category_mixing_channel_shapes_is_refused() {
        let flat_tob = r#"{
            "venue":"KALSHI","category":"sports","code":"t","kind":"TopOfBook",
            "group":"233.84.178.17","emit_trades":true,"arbitration":"Sticky",
            "publishers":{"explicit":[{"mktdata":33000,"refdata":43000}]}}"#;
        let err = build(&doc_with(&format!("{SPORTS_ROW},{flat_tob}")), "test")
            .map(|_| ())
            .expect_err("a derived and a shared-block row in one category");
        assert!(
            matches!(&err, RegistryError::MixedChannelShape { category, .. } if category == "sports"),
            "{err:?}"
        );
        let derived_tob = r#"{
            "venue":"KALSHI","category":"sports","code":"t","kind":"TopOfBook",
            "group":"233.84.178.17","emit_trades":true,"arbitration":"Sticky",
            "publishers":{"derived":{"channels":[{"range":[10,12]},{"id":49}],
                "ports":{"mktdata":35000,"refdata":45000}}}}"#;
        build(&doc_with(&format!("{SPORTS_ROW},{derived_tob}")), "test")
            .expect("two derived rows share a category");
    }

    /// A row is reported when its venue name has several Source IDs and it declares none — the
    /// hosted Hyperliquid rows' state — and not when it declares one, or when its name has a
    /// single id. Reported per `(venue, category)`, once.
    #[test]
    fn undeclared_rows_of_a_shared_name_are_reported() {
        let block = r#"{"id":1,"name":"HYPERLIQUID"},{"id":7,"name":"HYPERLIQUID"},
            {"id":6,"name":"BINANCE"},{"id":8,"name":"BINANCE"},{"id":3,"name":"KALSHI"}"#;
        let hl = |category: &str, code: &str, group: &str| {
            format!(
                r#"{{"venue":"HYPERLIQUID","category":"{category}","code":"{code}",
                "kind":"TopOfBook","group":"{group}","emit_trades":true,
                "arbitration":"Coordinated",
                "publishers":{{"explicit":[{{"mktdata":20000,"refdata":20001}}]}}}}"#
            )
        };
        let rows = [
            hl("hl-perps", "a", "233.84.178.27"),
            hl("xyz-perps", "b", "233.84.178.29"),
            two_engine_rows(r#","source_id":6"#, r#","source_id":8"#),
            PERPS_ROW.to_string(),
        ]
        .join(",");
        let loaded = build(&doc_with_sources(block, &rows), "test").expect("loads");
        let table = loaded.sources.expect("block installed");
        assert_eq!(
            undeclared_shared_rows(loaded.rows, table),
            vec![("HYPERLIQUID", "hl-perps"), ("HYPERLIQUID", "xyz-perps")],
            "BINANCE declares its ids and KALSHI has one: neither is reported"
        );
    }

    /// Optional: a row declaring none loads exactly as before, at the name-level status key.
    #[test]
    fn a_row_without_a_source_id_loads_as_before() {
        let loaded = build(
            &doc_with_sources(BOTH_BINANCE_IDS, &two_engine_rows("", "")),
            "test",
        )
        .expect("loads");
        assert!(loaded.rows.iter().all(|f| f.source_id.is_none()));
    }

    /// The arbitration mode is keyed by venue alone, and the two Binance engines share one. The
    /// built-in document with its spot row switched to `Coordinated` is refused rather than having
    /// the venue's mode depend on which row the document happens to list last.
    #[test]
    fn the_binance_rows_disagreeing_on_arbitration_are_refused() {
        let spot = r#""code": "edge-binance-spotp-tob","#;
        let at = BUILT_IN.find(spot).expect("the built-in spot row");
        let (head, tail) = BUILT_IN.split_at(at);
        let tail = tail.replacen(
            r#""arbitration": "Sticky""#,
            r#""arbitration": "Coordinated""#,
            1,
        );
        let err = build(&format!("{head}{tail}"), "test")
            .map(|_| ())
            .expect_err("two modes for BINANCE");
        assert!(
            matches!(&err, RegistryError::ArbitrationDisagreement { venue } if venue == "BINANCE"),
            "{err:?}"
        );
    }

    /// A document with no `sources` block checks the declared ID against the compiled-in table,
    /// the same table its `venue` resolves against.
    #[test]
    fn with_no_block_a_source_id_is_checked_against_the_compiled_in_table() {
        let with = |id: &str| {
            SPORTS_ROW.replace(
                r#""arbitration":"Sticky""#,
                &format!(r#""arbitration":"Sticky","source_id":{id}"#),
            )
        };
        let loaded = build(&doc_with(&with("3")), "test").expect("3 is KALSHI's");
        assert_eq!(loaded.rows[0].source_id, Some(3));
        assert!(matches!(
            build(&doc_with(&with("2")), "test"),
            Err(RegistryError::SourceIdMismatch { source_id: 2, .. })
        ));
    }

    /// The synthesized-label namespace and the `0` sentinel are reserved: a block claiming either
    /// would collapse an assigned source with an unregistered one in the arbiter's `(venue, symbol)`
    /// dedup key, merging unrelated markets.
    #[test]
    fn a_reserved_source_name_or_a_zero_id_is_fatal() {
        for block in [
            r#"{"id":3,"name":"SOURCE_7"}"#,
            r#"{"id":3,"name":"UNREGISTERED"}"#,
            r#"{"id":0,"name":"KALSHI"}"#,
        ] {
            assert!(
                matches!(
                    build(&doc_with_sources(block, SPORTS_ROW), "test"),
                    Err(RegistryError::BadSourceName { .. })
                ),
                "{block}"
            );
        }
        // `SOURCE_` with a non-numeric tail is an ordinary name, not a synthesized label.
        let row = SPORTS_ROW.replace(r#""venue":"KALSHI""#, r#""venue":"SOURCE_OF_TRADES""#);
        assert!(build(
            &doc_with_sources(r#"{"id":3,"name":"SOURCE_OF_TRADES"}"#, &row),
            "test"
        )
        .is_ok());
    }

    /// A malformed block under a `Url` origin degrades to the built-in document like every other
    /// rejection there, rather than killing a fleet at its next reschedule.
    #[tokio::test]
    async fn a_url_document_with_a_bad_sources_block_degrades() {
        let url = serve(
            r#"{"version":1,"sources":[{"id":3,"name":"kalshi"}],
                "feeds":[{"venue":"KALSHI","category":"perps","code":"d","kind":"TopOfBook",
                "group":"233.84.178.3","emit_trades":true,"arbitration":"Sticky",
                "publishers":{"explicit":[{"mktdata":7576,"refdata":7577}]}}]}"#,
        )
        .await;
        let loaded = load(Origin::Url(url)).await.expect("must degrade, not die");
        assert!(
            loaded.origin().starts_with("built-in ("),
            "{}",
            loaded.origin()
        );
    }

    // ---------------------------------------------------------------------------------------
    // Empty publisher lists
    // ---------------------------------------------------------------------------------------

    /// An empty `explicit` list has no published set to reject the way `derived` does (see
    /// `an_empty_published_set_is_fatal` above, which covers the derived shape) — it must be checked on
    /// the resulting publisher list itself, whichever shape produced it.
    #[test]
    fn an_empty_explicit_publisher_list_is_fatal() {
        let row = PERPS_ROW.replace(
            r#""publishers":{"explicit":[{"mktdata":7576,"refdata":7577}]}"#,
            r#""publishers":{"explicit":[]}"#,
        );
        assert!(matches!(
            build(&doc_with(&row), "test"),
            Err(RegistryError::EmptyPublishers { .. })
        ));
    }

    // ---------------------------------------------------------------------------------------
    // Bounded fetch
    // ---------------------------------------------------------------------------------------

    /// A declared `Content-Length` over the cap is rejected before a single body byte is read —
    /// the server here writes only the headers and never sends the (huge) declared body, so a bug
    /// that read before checking the header would hang the test rather than pass it.
    async fn serve_oversized_declared_length() -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                let mut buf = [0u8; 2048];
                let _ = sock.read(&mut buf).await;
                let declared = MAX_FETCH_BYTES + 1;
                let head = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n\
                     Content-Length: {declared}\r\nConnection: close\r\n\r\n"
                );
                let _ = sock.write_all(head.as_bytes()).await;
                // Deliberately never writes the declared body: the length check alone must reject.
            }
        });
        format!("http://{addr}/registry.json")
    }

    /// Exercises `fetch` directly rather than through `load`: any fetch failure falls back to the
    /// built-in document (see `an_unreachable_url_still_falls_back`), so asserting only that would
    /// pass even without a cap — a broken connection produces a different, also-Err outcome. This
    /// pins the *specific* rejection reason.
    #[tokio::test]
    async fn a_declared_oversized_content_length_is_rejected() {
        let url = serve_oversized_declared_length().await;
        assert!(matches!(fetch(&url).await, Err(FetchError::TooLarge)));
    }

    /// A chunked response over the cap with **no** declared length at all — the shape a
    /// `content_length()`-only check misses entirely, since there is no header to inspect. Only the
    /// accumulation loop over `.chunk()` catches this one.
    async fn serve_oversized_chunked() -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                let mut buf = [0u8; 2048];
                let _ = sock.read(&mut buf).await;
                let _ = sock
                    .write_all(
                        b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n\
                          Transfer-Encoding: chunked\r\nConnection: close\r\n\r\n",
                    )
                    .await;
                let chunk = vec![b'a'; 1024 * 1024];
                let mut sent = 0u64;
                while sent < MAX_FETCH_BYTES + 1 {
                    let _ = sock
                        .write_all(format!("{:x}\r\n", chunk.len()).as_bytes())
                        .await;
                    let _ = sock.write_all(&chunk).await;
                    let _ = sock.write_all(b"\r\n").await;
                    sent += chunk.len() as u64;
                }
                let _ = sock.write_all(b"0\r\n\r\n").await;
            }
        });
        format!("http://{addr}/registry.json")
    }

    #[tokio::test]
    async fn a_chunked_response_over_the_cap_is_rejected() {
        let url = serve_oversized_chunked().await;
        assert!(matches!(fetch(&url).await, Err(FetchError::TooLarge)));
    }

    // ---------------------------------------------------------------------------------------
    // The loaded document's SHA-256, and the multicast check
    // ---------------------------------------------------------------------------------------

    /// Computed here rather than through the module's own helper, so the tests check it.
    fn expected_sha256(bytes: &[u8]) -> String {
        use sha2::{Digest, Sha256};
        Sha256::digest(bytes)
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect()
    }

    /// The hash names the exact bytes of the document that was installed, so two hosts reporting
    /// the same value are running the same document.
    #[tokio::test]
    async fn the_hash_is_of_the_file_bytes() {
        let path =
            std::env::temp_dir().join(format!("dz-registry-hash-{}.json", std::process::id()));
        std::fs::write(&path, BUILT_IN).unwrap();
        let loaded = load(Origin::File(path.clone())).await;
        let bytes = std::fs::read(&path).unwrap();
        std::fs::remove_file(&path).ok();
        assert_eq!(
            loaded.expect("valid document").info().sha256,
            expected_sha256(&bytes)
        );
    }

    /// On a URL fallback the hash is the built-in document's, never the rejected body's: it names
    /// what the process runs, not what it was offered.
    #[tokio::test]
    async fn a_url_fallback_reports_the_built_in_hash() {
        let built_in = load_built_in().expect("built-in loads").info().sha256;
        let unreachable = load(Origin::Url("http://127.0.0.1:1".to_string()))
            .await
            .expect("fallback, not an error");
        assert_eq!(unreachable.info().sha256, built_in);

        let rejected = load(Origin::Url(serve("this is not json").await))
            .await
            .expect("fallback, not an error");
        assert_eq!(rejected.info().sha256, built_in);
        assert_ne!(built_in, expected_sha256(b"this is not json"));
    }

    #[test]
    fn the_hash_is_lowercase_hex_of_64() {
        let h = load_built_in().expect("built-in loads").info().sha256;
        assert_eq!(h.len(), 64, "{h}");
        assert!(
            h.chars()
                .all(|c| c.is_ascii_digit() || ('a'..='f').contains(&c)),
            "{h}"
        );
        assert_eq!(h, expected_sha256(BUILT_IN.as_bytes()));
    }

    /// A unicast group can never be joined: the receiver fails on every reconcile tick while the
    /// process reports itself up. Refused at load instead, naming the row.
    #[test]
    fn a_unicast_group_is_refused() {
        let row = SPORTS_ROW.replace(r#""group":"233.84.178.20""#, r#""group":"10.0.0.1""#);
        let err = build(&doc_with(&row), "test")
            .err()
            .expect("a unicast group was accepted");
        assert!(
            matches!(&err, RegistryError::NotMulticast { venue, category, group }
                if venue == "KALSHI" && category == "sports"
                    && *group == Ipv4Addr::new(10, 0, 0, 1)),
            "refused for the wrong reason: {err}"
        );
        let msg = err.to_string();
        assert!(
            msg.contains("KALSHI/sports") && msg.contains("10.0.0.1"),
            "{msg}"
        );
        assert!(msg.contains("not a multicast"), "{msg}");
    }

    #[tokio::test]
    async fn a_unicast_group_in_a_file_is_fatal() {
        let row = SPORTS_ROW.replace(r#""group":"233.84.178.20""#, r#""group":"10.0.0.1""#);
        let path =
            std::env::temp_dir().join(format!("dz-registry-unicast-{}.json", std::process::id()));
        std::fs::write(&path, doc_with(&row)).unwrap();
        let err = load(Origin::File(path.clone())).await;
        std::fs::remove_file(&path).ok();
        assert!(matches!(err, Err(RegistryError::NotMulticast { .. })));
    }

    /// From a URL the refusal degrades like any other rejected document.
    #[tokio::test]
    async fn a_unicast_group_from_a_url_falls_back() {
        let row = SPORTS_ROW.replace(r#""group":"233.84.178.20""#, r#""group":"10.0.0.1""#);
        let body: &'static str = Box::leak(doc_with(&row).into_boxed_str());
        let loaded = load(Origin::Url(serve(body).await))
            .await
            .expect("must degrade, not die");
        assert_fell_back(&loaded);
    }

    const BAD_CATEGORIES: [&str; 4] = ["HL-perps", "hl_perps", "hl:perps", "hl perps"];

    fn with_category(category: &str) -> String {
        doc_with(&SPORTS_ROW.replace(
            r#""category":"sports""#,
            &format!(r#""category":"{category}""#),
        ))
    }

    /// The built-in document takes this path, so a bad category there is a build defect.
    #[test]
    fn a_category_an_id_cannot_carry_is_fatal() {
        for bad in BAD_CATEGORIES {
            let err = build(&with_category(bad), "test").err().expect(bad);
            assert!(
                matches!(&err, RegistryError::BadCategory { category, .. } if category == bad),
                "{bad}: refused for the wrong reason: {err}"
            );
            let message = err.to_string();
            assert!(
                message.contains("row `c`")
                    && message.contains("use lowercase letters, digits and `-`"),
                "{message}"
            );
        }
    }

    #[tokio::test]
    async fn a_category_an_id_cannot_carry_in_a_file_is_fatal() {
        let path =
            std::env::temp_dir().join(format!("dz-registry-category-{}.json", std::process::id()));
        for bad in BAD_CATEGORIES {
            std::fs::write(&path, with_category(bad)).unwrap();
            let err = load(Origin::File(path.clone())).await;
            assert!(
                matches!(err, Err(RegistryError::BadCategory { .. })),
                "{bad}"
            );
        }
        std::fs::remove_file(&path).ok();
    }

    #[tokio::test]
    async fn a_category_an_id_cannot_carry_from_a_url_falls_back() {
        for bad in BAD_CATEGORIES {
            let body: &'static str = Box::leak(with_category(bad).into_boxed_str());
            let loaded = load(Origin::Url(serve(body).await))
                .await
                .expect("must degrade, not die");
            assert_fell_back(&loaded);
        }
    }

    #[test]
    fn the_built_in_document_has_id_safe_categories() {
        let loaded = load_built_in().expect("built-in loads");
        assert!(loaded.rows.iter().all(|f| is_category(f.category)));
    }

    #[test]
    fn the_built_in_document_is_all_multicast() {
        let loaded = load_built_in().expect("built-in loads");
        assert!(loaded.rows.iter().all(|f| f.group.is_multicast()));
    }
}
