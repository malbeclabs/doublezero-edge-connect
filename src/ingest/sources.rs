//! The `Source ID` -> registry-name mirror.
//!
//! `edge-feed-spec/sources/spec.md` is the sole authority for this allocation; nothing here decides
//! it. A Source ID identifies the upstream source whose order book a price was derived from, IDs are stable
//! and are never reused, and the wire value is authoritative — a publisher stamping the wrong ID is
//! a publisher defect fixed at the publisher, reported here as-is and never substituted.
//!
//! The mapping arrives with the **feed registry document** (`registry.rs`'s optional `sources`
//! block), so assigning a venue is a document republish rather than a code change and a release —
//! but only once the fleet runs a binary that reads the block; see `docs/self-hosting.md`.
//! [`BUILT_IN`] is the compiled-in fallback for a document that carries no block — which is not
//! hypothetical, since adding the block bumps no schema version and an older document is legal.

use std::{
    collections::HashMap,
    sync::{OnceLock, RwLock},
};

/// One `Source ID` -> registry-name assignment.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SourceAssignment {
    pub id: u16,
    pub name: &'static str,
}

/// Hyperliquid's Source ID, shared by the public backstop (`ingest::ws_input`) and the
/// Hyperliquid-schema sink (`sinks::hyperliquid`) so the two cannot drift apart.
pub const HYPERLIQUID_SOURCE_ID: u16 = 1;

/// Kalshi's Source ID, named here for the Kalshi-schema sink (`sinks::kalshi`).
pub const KALSHI_SOURCE_ID: u16 = 3;

/// The Binance Source IDs the Binance-schema sink (`sinks::binance`) serves: USD-margined perpetuals,
/// and spot read through its JSON interface (spotp), the live spot feed.
pub const BINANCE_USDSM_SOURCE_ID: u16 = 6;
pub const BINANCE_SPOTP_SOURCE_ID: u16 = 10;

/// The compiled-in mirror, used when the resolved document carries no `sources` block. It carries
/// **every** ID `edge-feed-spec/sources/spec.md` assigns, not only the ones a built-in row uses: a
/// document with no block validates every row against this table, so a missing ID refuses a valid
/// row declaring it, and labels that ID's traffic `SOURCE_<id>` instead of its name.
const BUILT_IN: [SourceAssignment; 10] = [
    SourceAssignment {
        id: HYPERLIQUID_SOURCE_ID,
        name: "HYPERLIQUID",
    },
    SourceAssignment {
        id: 2,
        name: "PHOENIX",
    },
    SourceAssignment {
        id: KALSHI_SOURCE_ID,
        name: KALSHI,
    },
    // Setai's two platforms. They predate the rule that a `Code` names the venue, so each keeps its
    // engine-level name (`sources/spec.md`).
    SourceAssignment {
        id: 4,
        name: "SETAI_FINANCIALS",
    },
    SourceAssignment {
        id: 5,
        name: "SETAI_COMMODITIES",
    },
    // Three matching engines under one name — USD-margined perpetuals, spot and coin-margined
    // futures. Carried here as well as in the document because a document with no `sources` block
    // resolves against this table, and the Binance rows must still resolve there.
    SourceAssignment {
        id: BINANCE_USDSM_SOURCE_ID,
        name: BINANCE,
    },
    // Hyperliquid's XYZ builder DEX: a second engine sharing ID 1's name.
    SourceAssignment {
        id: 7,
        name: "HYPERLIQUID",
    },
    SourceAssignment {
        id: 8,
        name: BINANCE,
    },
    // Coin-margined futures. Named here, though `sinks::binance` does not serve it.
    SourceAssignment {
        id: 9,
        name: BINANCE,
    },
    // ID 8's spot engine, read through its JSON interface.
    SourceAssignment {
        id: BINANCE_SPOTP_SOURCE_ID,
        name: BINANCE,
    },
];

/// Source IDs 6 (USD-margined perpetuals), 8 (spot), 9 (coin-margined futures) and 10 (spot, JSON
/// interface)'s shared registry name.
const BINANCE: &str = "BINANCE";

/// The assignments in force, installed once by `ingest::feeds::init` alongside the feed rows.
static INSTALLED: OnceLock<&'static [SourceAssignment]> = OnceLock::new();

/// Install the document's assignments. Called once from `feeds::init`, before any receiver spawns;
/// a repeat call is ignored for the same reason the feed rows' is — a venue name that changed under
/// a running receiver would leave books and reference data keyed to a mapping no longer in effect.
pub fn install(assignments: &'static [SourceAssignment]) -> bool {
    INSTALLED.set(assignments).is_ok()
}

/// The assignments to resolve against: the document's if it carried a block, else [`BUILT_IN`].
pub fn assignments() -> &'static [SourceAssignment] {
    INSTALLED.get().copied().unwrap_or(&BUILT_IN)
}

/// Map a wire `Source ID` to its registered source name.
///
/// Returns `None` only for IDs the document assigns no row. Names are **uppercase**, which is the
/// form that reaches consumers: this is what `venue`/`source_name` carry on the WebSocket and what every
/// `venue=` metric label holds, so it is also the form a product identifier like `HYPERLIQUID:BTC`
/// composes from.
pub fn source_name(source_id: u16) -> Option<&'static str> {
    assignments()
        .iter()
        .find(|a| a.id == source_id)
        .map(|a| a.name)
}

/// Source ID 3's registry name. The pre-launch codename it used to also answer to is gone: the
/// ledger re-registered the groups under their `edge-kalshi-*` codes, so nothing feeds the old name
/// in on input either.
const KALSHI: &str = "KALSHI";

/// Every `Source ID` assigned a registry source *name*, ascending — the inverse of [`source_name`].
/// Several IDs may share one name; empty when the name is unassigned.
pub fn source_ids_of(source: &str) -> Vec<u16> {
    ids_in(assignments(), source)
}

fn ids_in(table: &[SourceAssignment], source: &str) -> Vec<u16> {
    let mut ids: Vec<u16> = table
        .iter()
        .filter(|a| a.name == source)
        .map(|a| a.id)
        .collect();
    ids.sort_unstable();
    ids
}

/// Cap on distinct synthesized labels for unregistered Source IDs. Bounded like every other
/// per-key map in this crate so a garbage or hostile wire cannot grow it without limit.
pub const MAX_UNREGISTERED_SOURCES: usize = 64;

/// The label every unregistered ID shares past [`MAX_UNREGISTERED_SOURCES`].
pub const UNREGISTERED: &str = "UNREGISTERED";

/// Which branch [`label_in`] took, so the caller owns the metrics.
pub(crate) enum LabelOutcome {
    Existing,
    New,
    Capped,
}

/// Resolve or synthesize a label within `map`. Pure with respect to the caller's state — the
/// process-global map lives in `source_label`, so tests can exercise the cap in isolation
/// instead of racing each other through one shared static.
pub(crate) fn label_in(
    map: &mut HashMap<u16, &'static str>,
    source_id: u16,
) -> (&'static str, LabelOutcome) {
    if let Some(label) = map.get(&source_id) {
        return (label, LabelOutcome::Existing);
    }
    if map.len() >= MAX_UNREGISTERED_SOURCES {
        return (UNREGISTERED, LabelOutcome::Capped);
    }
    let leaked: &'static str = Box::leak(format!("SOURCE_{source_id}").into_boxed_str());
    map.insert(source_id, leaked);
    (leaked, LabelOutcome::New)
}

/// The label to stamp as `source_name`/`venue` for a Source ID. Total — `venue` is never blank.
///
/// A registered ID yields its registry name. An unregistered one yields a stable synthesized
/// `SOURCE_<id>`, distinct per ID, so consumers can tell them apart. Past
/// [`MAX_UNREGISTERED_SOURCES`] distinct IDs, everything shares [`UNREGISTERED`], and
/// `model::SourceKey` collapses those IDs to one key, which is what bounds per-source state.
///
/// Labels are leaked deliberately — `venue` is `&'static str` throughout the ingest hot path, and
/// the leak is bounded by the cap.
pub fn source_label(source_id: u16) -> &'static str {
    if let Some(name) = source_name(source_id) {
        return name;
    }
    static UNREGISTERED: OnceLock<RwLock<HashMap<u16, &'static str>>> = OnceLock::new();
    let map = UNREGISTERED.get_or_init(|| RwLock::new(HashMap::new()));
    if let Some(label) = map
        .read()
        .unwrap_or_else(|e| e.into_inner())
        .get(&source_id)
    {
        return label;
    }
    let mut w = map.write().unwrap_or_else(|e| e.into_inner());
    if let Some(label) = w.get(&source_id) {
        return label;
    }
    let (label, outcome) = label_in(&mut w, source_id);
    match outcome {
        LabelOutcome::Existing => {}
        LabelOutcome::New => crate::metrics::metrics().unregistered_sources.inc(),
        LabelOutcome::Capped => crate::metrics::metrics()
            .unregistered_source_labels_capped
            .inc(),
    }
    label
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The two hand-maintained copies of one allocation must agree.
    ///
    /// [`BUILT_IN`] is what resolves whenever the document in force carries no `sources` block — the
    /// hosted document's state until it is republished — so drift means the same host resolves a
    /// different Source ID -> name mapping depending on which document won a startup race, with no
    /// signal. A *renamed* source is worse than an added one: it splits the fleet's wire identity
    /// across the URL-failure boundary, one host emitting a venue its neighbour does not, and a
    /// consumer joining `SOURCE:SYMBOL` across hosts sees two products for one market.
    #[test]
    fn the_compiled_in_table_matches_the_built_in_document() {
        let doc = crate::ingest::registry::load_built_in()
            .expect("the built-in feed registry document is valid");
        let mut from_doc = doc
            .sources
            .expect("the built-in document carries a `sources` block")
            .to_vec();
        from_doc.sort_by_key(|a| a.id);
        let mut compiled = BUILT_IN.to_vec();
        compiled.sort_by_key(|a| a.id);
        assert_eq!(compiled, from_doc);
    }

    #[test]
    fn registered_ids_map_to_their_names() {
        assert_eq!(source_name(1), Some("HYPERLIQUID"));
        assert_eq!(source_name(2), Some("PHOENIX"));
    }

    /// Every assigned production ID resolves. The wire value is authoritative — a publisher
    /// stamping the wrong ID is a publisher defect, fixed at the publisher; this crate reports what
    /// the wire says and never substitutes a row's own venue for it.
    #[test]
    fn every_assigned_id_resolves() {
        assert_eq!(source_name(1), Some("HYPERLIQUID"));
        assert_eq!(source_name(2), Some("PHOENIX"));
        assert_eq!(source_name(3), Some(KALSHI));
        assert_eq!(source_name(4), Some("SETAI_FINANCIALS"));
        assert_eq!(source_name(5), Some("SETAI_COMMODITIES"));
        assert_eq!(source_name(6), Some(BINANCE));
        assert_eq!(source_name(7), Some("HYPERLIQUID"));
        assert_eq!(source_name(8), Some(BINANCE));
        assert_eq!(source_name(9), Some(BINANCE));
        assert_eq!(source_name(10), Some(BINANCE));
    }

    /// Every Binance Source ID resolves under the one name, and none swallows another.
    #[test]
    fn every_binance_source_id_resolves_under_one_name() {
        assert_eq!(source_ids_of(BINANCE), vec![6, 8, 9, 10]);
    }

    /// Registry names are uppercase, so a consumer composing `SOURCE:SYMBOL` never has to case-fold
    /// what the wire gave it.
    #[test]
    fn registry_names_are_uppercase() {
        for id in 0u16..1024 {
            if let Some(name) = source_name(id) {
                assert_eq!(name, name.to_uppercase(), "id {id} is not uppercase");
            }
        }
    }

    /// A label is always available, so `venue` is never blank. Registered ids only, so this
    /// exercises the real `source_label` entry point without touching the process-global
    /// unregistered-id map (see `label_in` below for that logic, tested against injected state).
    #[test]
    fn assigned_ids_label_as_their_name() {
        assert_eq!(source_label(1), "HYPERLIQUID");
        assert_eq!(source_label(3), KALSHI);
    }

    /// The pre-launch codename resolves to nothing now that the ledger no longer serves it, so a
    /// document or operator string still carrying it is refused rather than silently accepted under
    /// a second name for the same ID.
    #[test]
    fn only_the_registry_name_resolves_to_id_3() {
        assert_eq!(source_ids_of(KALSHI), vec![3]);
        assert!(source_ids_of("LASHAY").is_empty());
    }

    /// The public entry point's unregistered branch: read-lock miss, write-lock re-check,
    /// delegation, and the counter wiring. `label_in`'s own tests use local maps, so without this
    /// the whole locking wrapper is uncovered. Deliberately does NOT loop toward the cap (that is
    /// exactly what caused the original race) and uses an id no other test touches, so this is the
    /// only test in the suite that contacts the global map and cannot race `label_in`'s tests.
    #[test]
    fn source_label_synthesizes_and_memoizes_an_unregistered_id() {
        let first = source_label(54321);
        assert_eq!(first, "SOURCE_54321");
        assert_eq!(
            source_label(54321),
            first,
            "second call must return the same leaked label"
        );
    }

    /// Distinct unregistered ids must get distinct labels: the arbiter keys dedup on
    /// `(venue, symbol)`, so a shared label would merge unrelated markets into one bucket.
    /// Drives `label_in` with its own `HashMap` rather than `source_label`'s process-global
    /// static, so this can't race another test filling the shared cap (#write-up in review).
    #[test]
    fn unregistered_ids_get_distinct_stable_labels() {
        let mut map = HashMap::new();
        let (a, outcome_a) = label_in(&mut map, 900);
        assert_eq!(a, "SOURCE_900");
        assert!(matches!(outcome_a, LabelOutcome::New));
        let (b, outcome_b) = label_in(&mut map, 901);
        assert_ne!(a, b);
        assert!(matches!(outcome_b, LabelOutcome::New));
        let (again, outcome_again) = label_in(&mut map, 900);
        assert_eq!(again, a, "same id must return the same label every time");
        assert!(matches!(outcome_again, LabelOutcome::Existing));
    }

    /// Past the cap they share one label — bounded state, like every other per-key map here. Own
    /// `HashMap` for the same reason as above: filling it to the cap must not affect any other
    /// test's view of the (otherwise shared) unregistered-id map.
    #[test]
    fn unregistered_labels_are_bounded() {
        let mut map = HashMap::new();
        let (first, _) = label_in(&mut map, 1000);
        for id in 1001..(1000 + MAX_UNREGISTERED_SOURCES as u16) {
            label_in(&mut map, id);
        }
        assert_eq!(map.len(), MAX_UNREGISTERED_SOURCES);
        let (over_cap, outcome) = label_in(&mut map, 60000);
        assert_eq!(over_cap, "UNREGISTERED");
        assert!(matches!(outcome, LabelOutcome::Capped));
        // An id assigned before the cap keeps its own label rather than collapsing.
        let (still_first, outcome_first) = label_in(&mut map, 1000);
        assert_eq!(still_first, first);
        assert!(matches!(outcome_first, LabelOutcome::Existing));
    }

    #[test]
    fn unassigned_and_reserved_ids_are_unmapped() {
        assert_eq!(source_name(0), None);
        assert_eq!(source_name(9999), None);
    }

    #[test]
    fn names_map_back_to_their_registry_ids() {
        assert_eq!(source_ids_of("HYPERLIQUID"), vec![1, 7]);
        assert_eq!(source_ids_of("PHOENIX"), vec![2]);
        assert!(source_ids_of("Nonesuch").is_empty());
    }

    /// A shared name maps back to every id carrying it, in id order.
    #[test]
    fn a_shared_name_maps_back_to_every_id() {
        let table = [
            SourceAssignment {
                id: 10,
                name: "SHARED",
            },
            SourceAssignment {
                id: 4,
                name: "SHARED",
            },
            SourceAssignment {
                id: 5,
                name: "OTHER",
            },
        ];
        assert_eq!(ids_in(&table, "SHARED"), vec![4, 10]);
    }

    /// Every name the forward table yields maps back to a set containing its id, or the two tables
    /// have drifted apart.
    #[test]
    fn forward_and_reverse_tables_agree() {
        for id in 0u16..1024 {
            if let Some(name) = source_name(id) {
                assert!(
                    source_ids_of(name).contains(&id),
                    "id {id} ({name}) does not round-trip"
                );
            }
        }
    }
}
