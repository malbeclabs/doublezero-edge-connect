//! Reference-data subscriber state machine (DoubleZero Edge reference-data supplement).
//!
//! Collects instrument definitions tagged with the latest `ManifestSummary` sequence,
//! decides `ready()`, and resets on a channel reset.
//!
//! The state machine is identical across the edge-feed-spec protocols (Top-of-Book, Midpoint,
//! Market-by-Order), which differ only in their instrument-definition *layout*, so it is generic
//! over any definition type that implements [`InstrumentDef`] (its key + manifest sequence).
//!
//! One instance tracks **one publisher**: `reset_count` and the manifest era are scoped to
//! `(source_ip, group, port)`. The per-publisher map lives in the processors
//! (`processor::PerPublisher`), which keeps this state machine single-publisher and unit-testable.

use std::{
    collections::HashMap,
    sync::Mutex,
    time::{Duration, Instant},
};

/// Cap on the definitions one publisher's state holds. Definitions arrive on an unauthenticated
/// wire, so without one a flood of new ids would grow memory without limit; past the cap a new id
/// is refused and an update to a held one still applies. The largest a real publisher sends one
/// receiver is a Kalshi sports league channel, measured at 11,488 and designed to about 15,000, so
/// this leaves over 4x.
pub const MAX_DEFINITIONS_PER_PUBLISHER: usize = 65_536;

/// Count a definition refused at a cap (`reason`: `publisher_cap` or `catalog_cap`), and log it at
/// `warn` at most once a minute per reason: a refused definition leaves its instrument unserved, and
/// a flood must not flood the log.
pub(crate) fn note_instrument_refused(reason: &'static str) {
    static LAST: Mutex<Vec<(&'static str, Instant)>> = Mutex::new(Vec::new());
    crate::metrics::metrics()
        .instruments_refused
        .with_label_values(&[reason])
        .inc();
    let now = Instant::now();
    let mut last = crate::model::lock(&LAST);
    match last.iter_mut().find(|(r, _)| *r == reason) {
        Some((_, at)) if now.duration_since(*at) < Duration::from_secs(60) => return,
        Some((_, at)) => *at = now,
        None => last.push((reason, now)),
    }
    drop(last);
    tracing::warn!(
        reason,
        "refused a new instrument definition at a cap; that instrument is not served (further \
         refusals counted on dz_instruments_refused_total, logged at most once a minute)"
    );
}

/// The two fields the reference-data state machine needs from any protocol's instrument
/// definition: its numeric key, and the manifest sequence it was published under. The processors
/// read the rest (symbol, exponents) from the concrete type.
pub trait InstrumentDef {
    fn id(&self) -> u32;
    fn manifest_seq(&self) -> u16;
}

/// Wraparound-safe u16 ordering: true if `b` is after `a`.
pub fn is_later(b: u16, a: u16) -> bool {
    let diff = b.wrapping_sub(a);
    diff != 0 && diff < 32768
}

pub struct RefDataState<D> {
    pub valid: bool,
    pub latest_seq: u16,
    pub expected_count: u32,
    pub last_reset_count: u8,
    pub defs: HashMap<u32, D>,
}

impl<D: InstrumentDef> Default for RefDataState<D> {
    fn default() -> Self {
        Self::new()
    }
}

impl<D: InstrumentDef> RefDataState<D> {
    pub fn new() -> Self {
        // Not `#[derive(Default)]`: that would impose `D: Default`, which the definition types
        // don't (and needn't) implement - only the `HashMap` needs defaulting.
        Self {
            valid: false,
            latest_seq: 0,
            expected_count: 0,
            last_reset_count: 0,
            defs: HashMap::new(),
        }
    }

    pub fn on_datagram(&mut self, reset_count: u8) {
        if reset_count != self.last_reset_count {
            self.valid = false;
            self.latest_seq = 0;
            self.expected_count = 0;
            self.last_reset_count = reset_count;
            self.defs.clear();
        }
    }

    pub fn on_manifest(&mut self, valid: bool, manifest_seq: u16, instrument_count: u32) {
        if !valid {
            self.valid = false;
            self.latest_seq = 0;
            self.expected_count = 0;
            self.defs.clear();
            return;
        }
        if !self.valid || is_later(manifest_seq, self.latest_seq) {
            self.valid = true;
            self.latest_seq = manifest_seq;
            self.expected_count = instrument_count;
            self.defs.clear();
        }
    }

    pub fn on_instrument_definition(&mut self, def: D) {
        if self.valid && def.manifest_seq() == self.latest_seq {
            if self.defs.len() >= MAX_DEFINITIONS_PER_PUBLISHER
                && !self.defs.contains_key(&def.id())
            {
                note_instrument_refused("publisher_cap");
                return;
            }
            self.defs.insert(def.id(), def);
        }
    }

    /// True once the *whole* instrument set for the current manifest era is known. Quote
    /// emission no longer gates on this (it gates per instrument via [`Self::definition`]); kept
    /// as the documented "full set complete" invariant and exercised by the tests.
    #[allow(dead_code)]
    pub fn ready(&self) -> bool {
        self.valid && self.defs.len() as u32 == self.expected_count
    }

    pub fn definition(&self, instrument_id: u32) -> Option<&D> {
        self.defs.get(&instrument_id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ingest::codec::InstrumentDefinition;

    fn defn(iid: u32, seq: u16) -> InstrumentDefinition {
        InstrumentDefinition {
            tick_size: 0,
            instrument_id: iid,
            source_id: None,
            symbol: format!("SYM{iid}").into(),
            asset_class: 0,
            price_exponent: -2,
            qty_exponent: -2,
            manifest_seq: seq,
        }
    }

    #[test]
    fn ready_after_all_defs() {
        let mut s = RefDataState::new();
        s.on_manifest(true, 1, 2);
        assert!(!s.ready());
        s.on_instrument_definition(defn(10, 1));
        s.on_instrument_definition(defn(20, 1));
        assert!(s.ready());
    }

    #[test]
    fn definition_resolves_per_instrument_before_full_set() {
        // The quote path gates on `definition(id)`, not `ready()`: a known instrument's
        // definition must resolve even while the set is incomplete, so its quotes flow without
        // waiting for the rest of the burst (the fragility that wedged the live Phoenix feed).
        let mut s = RefDataState::new();
        s.on_manifest(true, 1, 3); // expect 3, only one has arrived
        s.on_instrument_definition(defn(10, 1));
        assert!(!s.ready(), "set is incomplete");
        assert!(
            s.definition(10).is_some(),
            "known instrument resolves despite !ready()"
        );
        assert!(s.definition(20).is_none(), "unknown instrument still drops");
    }

    #[test]
    fn reset_clears_state() {
        let mut s = RefDataState::new();
        s.on_manifest(true, 1, 1);
        s.on_instrument_definition(defn(10, 1));
        assert!(s.ready());
        s.on_datagram(1);
        assert!(!s.valid);
    }

    /// Past the cap a new id is refused and a held one still updates.
    #[test]
    fn definitions_past_the_cap_are_refused() {
        let mut s = RefDataState::new();
        s.on_manifest(true, 1, u32::MAX);
        for id in 0..MAX_DEFINITIONS_PER_PUBLISHER as u32 {
            s.on_instrument_definition(defn(id, 1));
        }
        s.on_instrument_definition(defn(u32::MAX, 1));
        assert_eq!(s.defs.len(), MAX_DEFINITIONS_PER_PUBLISHER);
        assert!(s.definition(u32::MAX).is_none(), "a new id past the cap");
        let mut update = defn(7, 1);
        update.price_exponent = -6;
        s.on_instrument_definition(update);
        assert_eq!(
            s.definition(7).unwrap().price_exponent,
            -6,
            "a held id updates"
        );
    }

    #[test]
    fn is_later_wraps() {
        assert!(is_later(0, 65535));
        assert!(!is_later(65535, 0));
        assert!(!is_later(4, 4));
    }
}
