//! The market-data snapshot: one immutable copy of everything the market-data routes answer from,
//! with the indexes they look instruments up by.
//!
//! **Plain data, no locks.** A builder assembles a [`SnapshotParts`] off every ingest lock and
//! [`MarketDataSnapshot::from_parts`] indexes it once; nothing mutates it afterwards, so a request
//! reads one consistent view however long it takes and never contends with ingest.
//!
//! **Time-dependent answers are computed per request, never frozen.** Liveness
//! ([`ChannelState::is_live`]) and readiness ([`MarketDataSnapshot::is_ready`]) take `now`, and the
//! snapshot carries only their inputs: a builder that hangs stops moving `built_at_ns`, and a
//! frozen verdict would keep saying the host was fine.

use std::{
    collections::{BTreeMap, HashMap},
    sync::Arc,
};

use crate::{
    ingest::{
        feeds::FeedKind,
        quote_map::{Bbo, TradeEntry},
    },
    market_data::allowlist::DEFAULT_RETRY_AFTER_S,
    model::{BookKey, SourceKey},
};

/// An instrument's position in the snapshot's entry list.
pub type EntryId = u32;

/// A channel's position in the snapshot's channel list.
pub type ChannelId = u16;

/// How many snapshot intervals may pass before the host stops counting its snapshot as current.
const STALE_INTERVALS: u64 = 3;

/// The readiness inputs, as of the build. Never a verdict: see [`MarketDataSnapshot::is_ready`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HostState {
    /// The tunnel interface had an address and the last good `doublezero status` showed a healthy
    /// session.
    pub dz_connected: bool,
    /// The start-up warm-up has finished. Latched once per process: a channel going cold later
    /// answers for its own instruments only and never takes the host out of rotation.
    pub warmed_up: bool,
    /// The snapshot interval, which bounds how old a current snapshot can be.
    pub interval_ns: u64,
}

/// One allowlisted instrument, with the values the routes serve for it.
#[derive(Debug, Clone, PartialEq)]
pub struct InstrumentEntry {
    /// `(SourceKey, category, channel, instrument_id)`: the identity, since a symbol is not one.
    pub key: BookKey,
    /// The allowlist's venue id, lowercase, as callers send it.
    pub venue: Arc<str>,
    /// As received from the feed.
    pub symbol: Arc<str>,
    /// More than one entry shares `(venue, symbol)`; a caller must name it by key. Set by
    /// [`MarketDataSnapshot::from_parts`], whatever the parts said.
    pub ambiguous: bool,
    /// From the allowlist entry; the wire does not state it reliably. An instrument whose feed
    /// names none is left out of the snapshot.
    pub quote_currency: Arc<str>,
    pub price_exponent: i8,
    pub qty_exponent: i8,
    /// `0` when the definition does not state one.
    pub tick_size: i64,
    /// The chosen quote: the top-of-book one while its channel confirms it, else the best book's.
    pub quote: Option<Bbo>,
    pub last_trade: Option<TradeEntry>,
    /// The venue's time of the chosen quote, `0` when unavailable.
    pub quote_source_ts_ns: u64,
    /// Every allowlisted feed-channel carrying this instrument (a top-of-book channel and a book
    /// channel, say), as indexes into the snapshot's channels.
    pub channels: Vec<ChannelId>,
    /// The date its feed retires, when it is retiring.
    pub retiring: Option<Arc<str>>,
    /// From the allowlist entry, if set.
    pub asset_class: Option<Arc<str>>,
}

/// One allowlisted feed-channel, its publishers' instances merged.
#[derive(Debug, Clone, PartialEq)]
pub struct ChannelState {
    pub code: Arc<str>,
    pub venue: Arc<str>,
    pub category: Arc<str>,
    pub kind: FeedKind,
    pub channel: u8,
    /// Our receive time of the latest datagram confirming the channel live; `0` = never confirmed.
    pub live_at_ns: u64,
    /// When the current unbroken live run began; `0` = not live.
    pub live_since_ns: u64,
    /// Some instance's receiver is up.
    pub receiver_up: bool,
    pub threshold_ms: u32,
    /// Some listing instance (a live one, or the most recently live when none is) has a complete
    /// list (and books, where the kind has them), so a channel whose publishers fall silent keeps
    /// serving its last values as stale. See `build::assemble`.
    pub warm: bool,
    /// Some listing instance has a complete list.
    pub list_complete: bool,
    /// The allowlist says halted. Operator-set only: a publisher's `EndOfSession` is what it sends
    /// on shutdown while its peers stay live, so it is not taken as a halt.
    pub halted: bool,
    /// What a cold channel's instruments send in `Retry-After`.
    pub retry_after_s: u32,
}

impl ChannelState {
    /// A receiver is up and the channel has been confirmed within its threshold.
    pub fn is_live(&self, now_ns: u64) -> bool {
        self.receiver_up
            && self.live_at_ns != 0
            && now_ns.saturating_sub(self.live_at_ns) <= u64::from(self.threshold_ms) * 1_000_000
    }

    /// A value received at `as_of_ns` is current: the channel is live and has stayed live since
    /// the value. After a gap a quiet instrument's older value is not confirmed when heartbeats
    /// resume, because updates during the gap may have been missed; it reads stale until it next
    /// changes.
    pub fn confirms(&self, as_of_ns: u64, now_ns: u64) -> bool {
        self.is_live(now_ns) && self.live_since_ns != 0 && as_of_ns >= self.live_since_ns
    }
}

/// An allowlist entry the operator has retired, kept so callers get an answer for it rather than
/// an unknown venue or symbol.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Retired {
    pub code: Arc<str>,
    pub venue: Arc<str>,
    pub reason: Arc<str>,
    pub date: Arc<str>,
    /// The identity it was served under, so a lookup by native id is answered too.
    pub source_id: Option<u16>,
    pub category: Option<Arc<str>>,
    pub channels: Vec<u8>,
    /// The symbols it served, answered as retired even while the venue's other feeds are active.
    pub instruments: Vec<Arc<str>>,
}

/// What a `(venue, symbol)` lookup found.
#[derive(Debug)]
pub enum Lookup<'a> {
    Found(&'a InstrumentEntry),
    /// Sorted by key.
    Ambiguous(Vec<&'a InstrumentEntry>),
    /// None of its channels is warm.
    NotWarm {
        retry_after_s: u32,
    },
    /// Its channels have completed lists, and none of them lists it: it may have been delisted.
    NotListed,
    Retired(&'a Retired),
    /// `false` means the venue's lists are still filling, so the symbol may yet appear: answer
    /// `503`, never a cacheable `404`.
    Unknown {
        lists_complete: bool,
    },
    UnknownVenue,
}

/// A served venue as the builder saw it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VenueParts {
    pub venue: Arc<str>,
    /// Every allowlisted, non-retired code of the venue. Its lists are complete only when every
    /// one of these is ([`ExpectedCode`]), worked out by [`MarketDataSnapshot::from_parts`] against
    /// the parts' channels; a venue with none is never complete.
    pub codes: Vec<ExpectedCode>,
}

/// One allowlisted, non-retired code of a served venue, and the channels its list must cover.
///
/// Its list is complete when its receiver is registered, at least one of its channels has been
/// seen, every channel seen has a complete list, and every channel in `channels` has been seen.
/// The last rule is what keeps a row with one channel per league (the 31 of
/// `edge-kalshi-sports-mbp`) incomplete until every league has listed: without it, one complete
/// league would let an instrument on a channel not seen yet get a cacheable `404`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExpectedCode {
    pub code: Arc<str>,
    /// Its receiver is registered.
    pub registered: bool,
    /// The channels it is expected to carry: a derived row's published channels that the channel
    /// filter admits (an excluded channel is never bound, so waiting for it would never end).
    /// Empty for a flat row, whose channels are the ones seen so far.
    pub channels: Vec<u8>,
}

impl ExpectedCode {
    fn lists_complete(&self, channels: &[ChannelState]) -> bool {
        let seen = || channels.iter().filter(|c| c.code == self.code);
        self.registered
            && seen().next().is_some()
            && seen().all(|c| c.list_complete)
            && self
                .channels
                .iter()
                .all(|&ch| seen().any(|c| c.channel == ch))
    }
}

/// A catalog entry no listing instance lists. Not served and not counted toward ambiguity. A
/// lookup of it answers as not warm, with its channel's `Retry-After`, while the channel has no
/// completed list, and as not listed once it has one that leaves the entry out.
#[derive(Debug, Clone, PartialEq)]
pub struct ColdEntry {
    pub venue: Arc<str>,
    pub symbol: Arc<str>,
    pub key: BookKey,
    /// `None` when the channel's completed lists leave the entry out.
    pub retry_after_s: Option<u32>,
}

/// What a builder hands [`MarketDataSnapshot::from_parts`]: plain lists, in any order.
#[derive(Debug, Clone)]
pub struct SnapshotParts {
    pub seq: u64,
    pub built_at_ns: u64,
    pub host: HostState,
    pub index: Arc<[u8]>,
    /// Each entry's `ambiguous` is ignored and recomputed.
    pub entries: Vec<InstrumentEntry>,
    /// Kept in this order: entries refer to channels by position.
    pub channels: Vec<ChannelState>,
    pub retired: Vec<Retired>,
    /// Every served venue, including one with no instruments yet, which answers `Unknown` rather
    /// than `UnknownVenue` while its lists fill. A venue an entry names but this omits is served
    /// with its lists never complete.
    pub venues: Vec<VenueParts>,
    /// The venue ids on the reference surface, with the quote currency their reference symbols
    /// end in ([`Allowlist::reference_currency`](crate::market_data::allowlist::Allowlist::reference_currency)).
    pub reference: Vec<(Arc<str>, Arc<str>)>,
    pub cold: Vec<ColdEntry>,
}

#[derive(Debug, Default)]
struct VenueIndex {
    by_symbol: HashMap<Arc<str>, Vec<EntryId>>,
    by_key: Vec<EntryId>,
    by_name: Vec<EntryId>,
    sources: Vec<SourceKey>,
    lists_complete: bool,
    /// [`ColdEntry`]s by symbol, the least `Retry-After` of those sharing one: a warming entry
    /// outranks an unlisted one, since its list may yet name the symbol.
    cold: HashMap<Arc<str>, Option<u32>>,
}

/// One build's view of everything the market-data routes serve.
#[derive(Debug)]
pub struct MarketDataSnapshot {
    pub seq: u64,
    /// Our clock.
    pub built_at_ns: u64,
    /// Inputs only; ask [`is_ready`](Self::is_ready).
    pub host: HostState,
    /// The `GET /` body, rendered when the allowlist loads, so a venue taken off it leaves the
    /// index in the same snapshot that stops serving it.
    pub index: Arc<[u8]>,
    entries: Vec<InstrumentEntry>,
    channels: Vec<ChannelState>,
    by_key: HashMap<BookKey, EntryId>,
    venues: BTreeMap<Arc<str>, VenueIndex>,
    retired: Vec<Retired>,
    reference: BTreeMap<Arc<str>, Arc<str>>,
    /// [`ColdEntry`]s by identity: their venue and `Retry-After`.
    cold_by_key: HashMap<BookKey, (Arc<str>, Option<u32>)>,
}

impl MarketDataSnapshot {
    /// Index a build's parts. Entries are stored in key order, so a venue's key-ordered list is its
    /// ids ascending; a key given twice keeps its first entry.
    pub fn from_parts(parts: SnapshotParts) -> Self {
        let mut entries = parts.entries;
        entries.sort_by(|a, b| a.key.cmp(&b.key));
        entries.dedup_by(|later, kept| later.key == kept.key);
        assert!(
            EntryId::try_from(entries.len()).is_ok(),
            "entry ids are 32-bit"
        );

        let mut venues: BTreeMap<Arc<str>, VenueIndex> = parts
            .venues
            .into_iter()
            .map(|v| {
                let index = VenueIndex {
                    lists_complete: !v.codes.is_empty()
                        && v.codes.iter().all(|c| c.lists_complete(&parts.channels)),
                    ..VenueIndex::default()
                };
                (v.venue, index)
            })
            .collect();
        let mut by_key = HashMap::with_capacity(entries.len());
        for (i, e) in entries.iter_mut().enumerate() {
            let id = i as EntryId;
            e.ambiguous = false;
            by_key.insert(e.key.clone(), id);
            let v = venues.entry(e.venue.clone()).or_default();
            v.by_key.push(id);
            v.by_symbol.entry(e.symbol.clone()).or_default().push(id);
        }

        for v in venues.values_mut() {
            for ids in v.by_symbol.values().filter(|ids| ids.len() > 1) {
                for &id in ids {
                    entries[id as usize].ambiguous = true;
                }
            }
            // Stable over key order, so a shared symbol's entries tie-break by key.
            v.by_name = v.by_key.clone();
            v.by_name
                .sort_by(|&a, &b| entries[a as usize].symbol.cmp(&entries[b as usize].symbol));
            v.sources = v
                .by_key
                .iter()
                .map(|&id| entries[id as usize].key.0.clone())
                .collect();
            v.sources.sort();
            v.sources.dedup();
        }

        let mut retired = parts.retired;
        retired.sort_by(|a, b| (&a.venue, &a.code).cmp(&(&b.venue, &b.code)));

        let mut cold_by_key = HashMap::with_capacity(parts.cold.len());
        for e in parts.cold {
            if by_key.contains_key(&e.key) {
                continue;
            }
            let v = venues.entry(e.venue.clone()).or_default();
            let r = v.cold.entry(e.symbol).or_insert(e.retry_after_s);
            *r = (*r).into_iter().chain(e.retry_after_s).min();
            // An id lookup resolves its source through this index, so a source with only cold
            // entries must be in it or the lookup misses `cold_by_key`.
            if let Err(at) = v.sources.binary_search(&e.key.0) {
                v.sources.insert(at, e.key.0.clone());
            }
            cold_by_key.insert(e.key, (e.venue, e.retry_after_s));
        }

        Self {
            seq: parts.seq,
            built_at_ns: parts.built_at_ns,
            host: parts.host,
            index: parts.index,
            entries,
            channels: parts.channels,
            by_key,
            venues,
            retired,
            reference: parts.reference.into_iter().collect(),
            cold_by_key,
        }
    }

    /// Whether the host should serve: the snapshot is current, its DoubleZero connection is up and
    /// the start-up warm-up is done. Asked per request, so a builder that stops turns the host
    /// unready within three intervals even though its last snapshot said all was well.
    pub fn is_ready(&self, now_ns: u64) -> bool {
        self.not_ready_reason(now_ns).is_none()
    }

    /// The first failing readiness input as a fixed sentence, `None` when ready. Fixed so no feed
    /// or CLI text reaches a response.
    pub fn not_ready_reason(&self, now_ns: u64) -> Option<&'static str> {
        let max_age = self.host.interval_ns.saturating_mul(STALE_INTERVALS);
        if now_ns.saturating_sub(self.built_at_ns) >= max_age {
            Some("the market-data snapshot is stale")
        } else if !self.host.dz_connected {
            Some("the DoubleZero connection is down")
        } else if !self.host.warmed_up {
            Some("warming up")
        } else {
            None
        }
    }

    /// Resolve a caller's `(venue, symbol)`. A served entry outranks a retired entry listing the
    /// same symbol: the operator retired a feed, not the name, and another feed may carry it now.
    /// For the same reason a retired listing is answered only once the venue's lists are complete.
    pub fn lookup(&self, venue: &str, symbol: &str) -> Lookup<'_> {
        let listing = self
            .retired
            .iter()
            .find(|r| &*r.venue == venue && r.instruments.iter().any(|s| &**s == symbol));
        let Some(v) = self.venues.get(venue) else {
            return self.unserved_venue(venue, listing);
        };
        match v.by_symbol.get(symbol).map(Vec::as_slice) {
            Some([id]) => self.found_or_cold(self.entry(*id)),
            Some(ids) if !ids.is_empty() => {
                Lookup::Ambiguous(ids.iter().map(|&id| self.entry(id)).collect())
            }
            _ => match v.cold.get(symbol) {
                Some(&retry_after_s) => Self::cold(retry_after_s),
                None => Self::not_served(v, listing),
            },
        }
    }

    /// Resolve a caller's native id within `venue`, by the same rules as [`lookup`](Self::lookup):
    /// `Found` only when a carrying channel is warm, and a retired identity
    /// ([`retired_for`](Self::retired_for)) only once the venue's lists are complete. Use this
    /// rather than [`by_key`](Self::by_key) to answer a request, which would serve a cold
    /// instrument as found.
    pub fn lookup_key(&self, venue: &str, key: &BookKey) -> Lookup<'_> {
        if let Some(e) = self.by_key(key).filter(|e| &*e.venue == venue) {
            return self.found_or_cold(e);
        }
        if let Some((_, retry_after_s)) = self.cold_by_key.get(key).filter(|(v, _)| &**v == venue) {
            return Self::cold(*retry_after_s);
        }
        let retired = self.retired_for(venue, key.0.id(), &key.1, key.2);
        match self.venues.get(venue) {
            Some(v) => Self::not_served(v, retired),
            None => self.unserved_venue(venue, retired),
        }
    }

    fn cold<'a>(retry_after_s: Option<u32>) -> Lookup<'a> {
        match retry_after_s {
            Some(retry_after_s) => Lookup::NotWarm { retry_after_s },
            None => Lookup::NotListed,
        }
    }

    /// A venue not served: retired for anything when every entry of it is, preferring the entry
    /// that served what was asked for, since two retired feeds can have different dates and reasons.
    fn unserved_venue<'a>(&'a self, venue: &str, matching: Option<&'a Retired>) -> Lookup<'a> {
        match matching.or_else(|| self.retired.iter().find(|r| &*r.venue == venue)) {
            Some(r) => Lookup::Retired(r),
            None => Lookup::UnknownVenue,
        }
    }

    /// A served venue's answer for something it serves no entry for. A retired match is answered
    /// only once the venue's lists are complete: before then an active feed may yet list it, and a
    /// `410` is as cacheable as a `404`.
    fn not_served<'a>(v: &VenueIndex, retired: Option<&'a Retired>) -> Lookup<'a> {
        match retired {
            Some(r) if v.lists_complete => Lookup::Retired(r),
            _ => Lookup::Unknown {
                lists_complete: v.lists_complete,
            },
        }
    }

    /// `Found` when any carrying channel is warm; otherwise the soonest of their retry hints.
    fn found_or_cold<'a>(&'a self, e: &'a InstrumentEntry) -> Lookup<'a> {
        let channels = || {
            e.channels
                .iter()
                .filter_map(|&c| self.channels.get(usize::from(c)))
        };
        if channels().any(|c| c.warm) {
            return Lookup::Found(e);
        }
        Lookup::NotWarm {
            retry_after_s: channels()
                .map(|c| c.retry_after_s)
                .min()
                .unwrap_or(DEFAULT_RETRY_AFTER_S),
        }
    }

    /// The entry with this identity, warm or not. To answer a request, use
    /// [`lookup_key`](Self::lookup_key), which applies the warmth rule.
    pub fn by_key(&self, key: &BookKey) -> Option<&InstrumentEntry> {
        self.by_key.get(key).map(|&id| self.entry(id))
    }

    pub fn entry(&self, id: EntryId) -> &InstrumentEntry {
        &self.entries[id as usize]
    }

    pub fn channel(&self, id: ChannelId) -> &ChannelState {
        &self.channels[usize::from(id)]
    }

    /// The served venue ids, sorted. A venue whose every entry is retired is not served.
    pub fn venues(&self) -> impl Iterator<Item = &str> {
        self.venues.keys().map(|v| &**v)
    }

    /// The venue's entries in key order, so a cursor naming the last key pages by binary search.
    pub fn venue_entries(&self, venue: &str) -> &[EntryId] {
        self.venues.get(venue).map_or(&[], |v| &v.by_key)
    }

    /// The venue's entries in symbol order, ties by key, for near-match hints.
    pub fn symbols(&self, venue: &str) -> &[EntryId] {
        self.venues.get(venue).map_or(&[], |v| &v.by_name)
    }

    /// Whether an unknown symbol is really unknown, or the venue's lists are still filling.
    pub fn venue_lists_complete(&self, venue: &str) -> bool {
        self.venues.get(venue).is_some_and(|v| v.lists_complete)
    }

    /// The quote currency of a venue on the reference surface; `None` keeps it off that surface.
    pub fn reference_currency(&self, venue: &str) -> Option<&str> {
        self.reference.get(venue).map(|c| &**c)
    }

    /// The venue ids on the reference surface, sorted.
    pub fn reference_venues(&self) -> impl Iterator<Item = &str> {
        self.reference.keys().map(|v| &**v)
    }

    /// The retired entry answering for a venue no active feed serves, if one names it.
    pub fn retired_venue(&self, venue: &str) -> Option<&Retired> {
        if self.venues.contains_key(venue) {
            return None;
        }
        self.retired.iter().find(|r| &*r.venue == venue)
    }

    /// The distinct sources the venue's served and cold entries come from, sorted.
    pub fn venue_sources(&self, venue: &str) -> &[SourceKey] {
        self.venues.get(venue).map_or(&[], |v| &v.sources)
    }

    /// The retired entry an instrument named by its native id was served under, if one states that
    /// identity. One that states none matches nothing here.
    pub fn retired_for(
        &self,
        venue: &str,
        source_id: u16,
        category: &str,
        channel: u8,
    ) -> Option<&Retired> {
        self.retired.iter().find(|r| {
            &*r.venue == venue
                && r.source_id == Some(source_id)
                && r.category.as_deref() == Some(category)
                && r.channels.contains(&channel)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MS: u64 = 1_000_000;

    fn key(source_id: u16, category: &str, channel: u8, instrument_id: u32) -> BookKey {
        (
            SourceKey::new(source_id, Arc::from("HYPERLIQUID")),
            Arc::from(category),
            channel,
            instrument_id,
        )
    }

    fn chan(venue: &str, channel: u8, kind: FeedKind, warm: bool) -> ChannelState {
        ChannelState {
            code: Arc::from(format!("edge-{venue}-{channel}")),
            venue: Arc::from(venue),
            category: Arc::from("perps"),
            kind,
            channel,
            live_at_ns: 0,
            live_since_ns: 0,
            receiver_up: false,
            threshold_ms: 5_000,
            warm,
            list_complete: warm,
            halted: false,
            retry_after_s: 7,
        }
    }

    fn entry(venue: &str, key: BookKey, symbol: &str, channels: Vec<ChannelId>) -> InstrumentEntry {
        InstrumentEntry {
            key,
            venue: Arc::from(venue),
            symbol: Arc::from(symbol),
            ambiguous: false,
            quote_currency: Arc::from("USDC"),
            price_exponent: -2,
            qty_exponent: -3,
            tick_size: 0,
            quote: None,
            last_trade: None,
            quote_source_ts_ns: 0,
            channels,
            retiring: None,
            asset_class: None,
        }
    }

    fn retired(venue: &str, instruments: &[&str]) -> Retired {
        Retired {
            code: Arc::from(format!("edge-{venue}-old")),
            venue: Arc::from(venue),
            reason: Arc::from("rights withdrawn"),
            date: Arc::from("2026-11-30"),
            source_id: None,
            category: None,
            channels: Vec::new(),
            instruments: instruments.iter().map(|s| Arc::from(*s)).collect(),
        }
    }

    fn host() -> HostState {
        HostState {
            dz_connected: true,
            warmed_up: true,
            interval_ns: 250 * MS,
        }
    }

    /// Every venue of `entries` and `channels` is served, each channel's code registered and
    /// expected to carry the channels seen. A venue with no channel has no code, so its lists are
    /// never complete.
    fn parts(entries: Vec<InstrumentEntry>, channels: Vec<ChannelState>) -> SnapshotParts {
        let mut venues: Vec<VenueParts> = Vec::new();
        for v in entries
            .iter()
            .map(|e| e.venue.clone())
            .chain(channels.iter().map(|c| c.venue.clone()))
        {
            if !venues.iter().any(|p| p.venue == v) {
                venues.push(VenueParts {
                    venue: v,
                    codes: Vec::new(),
                });
            }
        }
        for c in &channels {
            let v = venues
                .iter_mut()
                .find(|p| p.venue == c.venue)
                .expect("added");
            if !v.codes.iter().any(|e| e.code == c.code) {
                v.codes.push(ExpectedCode {
                    code: c.code.clone(),
                    registered: true,
                    channels: Vec::new(),
                });
            }
        }
        SnapshotParts {
            seq: 1,
            built_at_ns: 1_000 * MS,
            host: host(),
            index: Arc::from(&b"{}"[..]),
            entries,
            channels,
            retired: Vec::new(),
            venues,
            reference: Vec::new(),
            cold: Vec::new(),
        }
    }

    fn one_venue() -> MarketDataSnapshot {
        MarketDataSnapshot::from_parts(parts(
            vec![
                entry("hyperliquid", key(1, "perps", 0, 1), "BTC", vec![0]),
                entry("hyperliquid", key(1, "perps", 0, 2), "ETH", vec![0]),
            ],
            vec![chan("hyperliquid", 0, FeedKind::TopOfBook, true)],
        ))
    }

    fn found<'a>(l: Lookup<'a>) -> &'a InstrumentEntry {
        match l {
            Lookup::Found(e) => e,
            other => panic!("expected Found, got {other:?}"),
        }
    }

    #[test]
    fn lookup_by_symbol_finds_the_entry() {
        let s = one_venue();
        let e = found(s.lookup("hyperliquid", "ETH"));
        assert_eq!(e.key, key(1, "perps", 0, 2));
        assert!(!e.ambiguous);
    }

    #[test]
    fn by_key_finds_it() {
        let s = one_venue();
        assert_eq!(
            s.by_key(&key(1, "perps", 0, 1)).map(|e| &*e.symbol),
            Some("BTC")
        );
        assert!(s.by_key(&key(1, "perps", 0, 9)).is_none());
    }

    #[test]
    fn two_instruments_sharing_a_symbol_are_ambiguous() {
        let (a, b) = (key(1, "perps", 2, 5), key(1, "perps", 1, 9));
        let s = MarketDataSnapshot::from_parts(parts(
            vec![
                entry("kalshi", a.clone(), "KXBTC", vec![1]),
                entry("kalshi", b.clone(), "KXBTC", vec![0]),
                entry("kalshi", key(1, "perps", 1, 1), "KXETH", vec![0]),
            ],
            vec![
                chan("kalshi", 1, FeedKind::MarketByPrice, true),
                chan("kalshi", 2, FeedKind::MarketByPrice, true),
            ],
        ));
        match s.lookup("kalshi", "KXBTC") {
            Lookup::Ambiguous(es) => {
                let keys: Vec<_> = es.iter().map(|e| e.key.clone()).collect();
                assert_eq!(keys, vec![b.clone(), a.clone()], "sorted by key");
                assert!(es.iter().all(|e| e.ambiguous));
            }
            other => panic!("expected Ambiguous, got {other:?}"),
        }
        for k in [&a, &b] {
            let e = s.by_key(k).expect("each key resolves");
            assert_eq!(&e.key, k);
            assert!(e.ambiguous);
        }
        assert!(!found(s.lookup("kalshi", "KXETH")).ambiguous);
    }

    #[test]
    fn unknown_before_lists_complete_says_so() {
        let mut p = parts(
            vec![entry("hyperliquid", key(1, "perps", 0, 1), "BTC", vec![0])],
            vec![chan("hyperliquid", 0, FeedKind::TopOfBook, true)],
        );
        p.channels[0].list_complete = false;
        let s = MarketDataSnapshot::from_parts(p);
        assert!(matches!(
            s.lookup("hyperliquid", "DOGE"),
            Lookup::Unknown {
                lists_complete: false
            }
        ));
        assert!(!s.venue_lists_complete("hyperliquid"));
    }

    #[test]
    fn unknown_after_lists_complete_says_so() {
        let s = one_venue();
        assert!(matches!(
            s.lookup("hyperliquid", "DOGE"),
            Lookup::Unknown {
                lists_complete: true
            }
        ));
        assert!(s.venue_lists_complete("hyperliquid"));
    }

    #[test]
    fn not_warm_is_per_channel() {
        let mut cold = chan("kalshi", 1, FeedKind::MarketByPrice, false);
        cold.retry_after_s = 11;
        let s = MarketDataSnapshot::from_parts(parts(
            vec![
                entry("kalshi", key(3, "events", 1, 1), "A", vec![0]),
                entry("kalshi", key(3, "events", 2, 1), "B", vec![1]),
            ],
            vec![cold, chan("kalshi", 2, FeedKind::MarketByPrice, true)],
        ));
        assert!(matches!(
            s.lookup("kalshi", "A"),
            Lookup::NotWarm { retry_after_s: 11 }
        ));
        assert_eq!(found(s.lookup("kalshi", "B")).symbol.as_ref(), "B");
    }

    #[test]
    fn found_when_any_carrying_channel_is_warm() {
        let s = MarketDataSnapshot::from_parts(parts(
            vec![entry(
                "hyperliquid",
                key(1, "perps", 0, 1),
                "BTC",
                vec![0, 1],
            )],
            vec![
                chan("hyperliquid", 0, FeedKind::TopOfBook, false),
                chan("hyperliquid", 0, FeedKind::MarketByOrder, true),
            ],
        ));
        assert_eq!(found(s.lookup("hyperliquid", "BTC")).channels, vec![0, 1]);
    }

    #[test]
    fn retired_venue_answers_retired_for_any_symbol() {
        let mut p = parts(Vec::new(), Vec::new());
        p.retired = vec![retired("example", &["ABC"])];
        let s = MarketDataSnapshot::from_parts(p);
        for sym in ["ABC", "ANYTHING"] {
            match s.lookup("example", sym) {
                Lookup::Retired(r) => assert_eq!(r.reason.as_ref(), "rights withdrawn"),
                other => panic!("expected Retired, got {other:?}"),
            }
        }
        assert_eq!(s.venues().count(), 0, "a retired venue is not served");
    }

    #[test]
    fn retired_listed_instrument_answers_retired() {
        let mut p = parts(
            vec![entry("hyperliquid", key(1, "perps", 0, 1), "BTC", vec![0])],
            vec![chan("hyperliquid", 0, FeedKind::TopOfBook, true)],
        );
        p.retired = vec![retired("hyperliquid", &["OLD", "BTC"])];
        let s = MarketDataSnapshot::from_parts(p);
        assert!(matches!(s.lookup("hyperliquid", "OLD"), Lookup::Retired(_)));
        // An active feed serving the symbol outranks a retired listing of it.
        found(s.lookup("hyperliquid", "BTC"));
        assert!(matches!(
            s.lookup("hyperliquid", "NEW"),
            Lookup::Unknown {
                lists_complete: true
            }
        ));
    }

    #[test]
    fn unknown_venue() {
        let s = one_venue();
        assert!(matches!(s.lookup("nowhere", "BTC"), Lookup::UnknownVenue));
        assert!(s.venue_entries("nowhere").is_empty());
        assert!(s.symbols("nowhere").is_empty());
        assert!(s.venue_sources("nowhere").is_empty());
        assert!(!s.venue_lists_complete("nowhere"));
    }

    #[test]
    fn is_live_uses_receiver_and_threshold() {
        let mut c = chan("hyperliquid", 0, FeedKind::TopOfBook, true);
        c.live_at_ns = 10_000 * MS;
        c.receiver_up = true;
        assert!(c.is_live(10_000 * MS + 5_000 * MS), "up and inside");
        assert!(!c.is_live(10_000 * MS + 5_001 * MS), "up and outside");
        c.receiver_up = false;
        assert!(!c.is_live(10_000 * MS + 1_000 * MS), "down and inside");
        c.receiver_up = true;
        c.live_at_ns = 0;
        assert!(!c.is_live(1_000 * MS), "never confirmed");
    }

    #[test]
    fn confirms_needs_as_of_inside_the_live_run() {
        let mut c = chan("hyperliquid", 0, FeedKind::TopOfBook, true);
        c.receiver_up = true;
        c.live_at_ns = 20_000 * MS;
        c.live_since_ns = 15_000 * MS;
        let now = 21_000 * MS;
        assert!(!c.confirms(14_000 * MS, now), "before the run began");
        assert!(c.confirms(15_000 * MS, now));
        assert!(c.confirms(19_000 * MS, now));
        c.receiver_up = false;
        assert!(!c.confirms(19_000 * MS, now), "not live");
    }

    #[test]
    fn is_ready_turns_false_when_the_snapshot_ages() {
        let s = one_venue();
        let built = s.built_at_ns;
        assert!(s.is_ready(built));
        assert!(s.is_ready(built + 3 * 250 * MS - 1));
        assert!(!s.is_ready(built + 3 * 250 * MS));
    }

    #[test]
    fn is_ready_needs_dz_and_warm_up() {
        let mut p = parts(Vec::new(), Vec::new());
        p.host.dz_connected = false;
        let s = MarketDataSnapshot::from_parts(p);
        assert!(!s.is_ready(s.built_at_ns));
        let mut p = parts(Vec::new(), Vec::new());
        p.host.warmed_up = false;
        let s = MarketDataSnapshot::from_parts(p);
        assert!(!s.is_ready(s.built_at_ns));
    }

    #[test]
    fn not_ready_reason_names_the_first_failing_input() {
        let mut p = parts(Vec::new(), Vec::new());
        p.host.dz_connected = false;
        p.host.warmed_up = false;
        let s = MarketDataSnapshot::from_parts(p);
        let built = s.built_at_ns;
        let stale = s.not_ready_reason(built + 3 * 250 * MS);
        let down = s.not_ready_reason(built);
        assert!(stale.is_some() && down.is_some());
        assert_ne!(stale, down, "staleness is reported before the connection");

        let mut p = parts(Vec::new(), Vec::new());
        p.host.warmed_up = false;
        let s = MarketDataSnapshot::from_parts(p);
        let warming = s.not_ready_reason(built);
        assert!(warming.is_some());
        assert_ne!(warming, down);
        assert_eq!(one_venue().not_ready_reason(built), None);
    }

    #[test]
    fn venue_entries_are_sorted_by_key() {
        let keys = [
            key(1, "perps", 2, 1),
            key(1, "perps", 0, 30),
            key(1, "perps", 0, 4),
        ];
        let s = MarketDataSnapshot::from_parts(parts(
            keys.iter()
                .enumerate()
                .map(|(i, k)| entry("hyperliquid", k.clone(), &format!("S{i}"), vec![]))
                .chain([entry("other", key(9, "spot", 0, 0), "X", vec![])])
                .collect(),
            Vec::new(),
        ));
        let got: Vec<_> = s
            .venue_entries("hyperliquid")
            .iter()
            .map(|&id| s.entry(id).key.clone())
            .collect();
        assert_eq!(got, vec![keys[2].clone(), keys[1].clone(), keys[0].clone()]);
        assert_eq!(s.venues().collect::<Vec<_>>(), vec!["hyperliquid", "other"]);
    }

    #[test]
    fn symbols_are_sorted_by_symbol() {
        let s = MarketDataSnapshot::from_parts(parts(
            vec![
                entry("hyperliquid", key(1, "perps", 0, 1), "SOL", vec![]),
                entry("hyperliquid", key(1, "perps", 0, 2), "BTC", vec![]),
                entry("hyperliquid", key(1, "perps", 1, 3), "ETH", vec![]),
                entry("hyperliquid", key(1, "perps", 0, 9), "ETH", vec![]),
            ],
            Vec::new(),
        ));
        let got: Vec<_> = s
            .symbols("hyperliquid")
            .iter()
            .map(|&id| (s.entry(id).symbol.to_string(), s.entry(id).key.3))
            .collect();
        assert_eq!(
            got,
            vec![
                ("BTC".into(), 2),
                ("ETH".into(), 9),
                ("ETH".into(), 3),
                ("SOL".into(), 1),
            ]
        );
    }

    #[test]
    fn halted_only_from_the_allowlist() {
        let mut halted = chan("hyperliquid", 0, FeedKind::TopOfBook, true);
        halted.halted = true;
        let mut running = chan("hyperliquid", 1, FeedKind::TopOfBook, false);
        running.receiver_up = false;
        let s = MarketDataSnapshot::from_parts(parts(
            vec![
                entry("hyperliquid", key(1, "perps", 0, 1), "BTC", vec![0]),
                entry("hyperliquid", key(1, "perps", 1, 1), "ETH", vec![1]),
            ],
            vec![halted, running],
        ));
        // A halted channel is still served, and a down or cold one is never marked halted.
        assert!(s.channel(0).halted);
        assert!(!s.channel(1).halted);
        found(s.lookup("hyperliquid", "BTC"));
    }

    #[test]
    fn an_unlisted_entry_answers_not_listed_unless_a_namesake_is_warming() {
        let cold = |id, retry_after_s| ColdEntry {
            venue: Arc::from("kalshi"),
            symbol: Arc::from("A"),
            key: key(3, "events", id, 1),
            retry_after_s,
        };
        let mut p = parts(Vec::new(), Vec::new());
        p.cold = vec![cold(1, None)];
        let s = MarketDataSnapshot::from_parts(p.clone());
        assert!(matches!(s.lookup("kalshi", "A"), Lookup::NotListed));
        assert!(matches!(
            s.lookup_key("kalshi", &key(3, "events", 1, 1)),
            Lookup::NotListed
        ));
        // Another channel may yet list the symbol, so it answers as warming.
        p.cold.push(cold(2, Some(7)));
        let s = MarketDataSnapshot::from_parts(p);
        assert!(matches!(
            s.lookup("kalshi", "A"),
            Lookup::NotWarm { retry_after_s: 7 }
        ));
        assert!(matches!(
            s.lookup_key("kalshi", &key(3, "events", 1, 1)),
            Lookup::NotListed
        ));
    }

    #[test]
    fn venue_sources_lists_served_and_cold_sources() {
        let mut p = parts(
            vec![
                entry("binance", key(8, "spot", 0, 1), "BTCUSDT", vec![]),
                entry("binance", key(6, "usdsm", 0, 1), "BTCUSDT", vec![]),
                entry("binance", key(6, "usdsm", 0, 2), "ETHUSDT", vec![]),
            ],
            Vec::new(),
        );
        let mut r = retired("binance", &[]);
        r.source_id = Some(4);
        p.retired = vec![r];
        // A source with only cold entries is listed too, so an id lookup can reach them.
        p.cold = vec![ColdEntry {
            venue: Arc::from("binance"),
            symbol: Arc::from("SOLUSDT"),
            key: key(10, "spotp", 0, 3),
            retry_after_s: Some(5),
        }];
        let s = MarketDataSnapshot::from_parts(p);
        let ids: Vec<u16> = s.venue_sources("binance").iter().map(|k| k.id()).collect();
        assert_eq!(ids, vec![6, 8, 10]);
    }

    fn retired_with_identity() -> MarketDataSnapshot {
        let mut p = parts(
            vec![entry("example", key(7, "perps", 0, 1), "LIVE", vec![])],
            Vec::new(),
        );
        let mut r = retired("example", &["ABC"]);
        r.source_id = Some(7);
        r.category = Some(Arc::from("old"));
        r.channels = vec![1, 2];
        p.retired = vec![r, retired("example", &["XYZ"])];
        MarketDataSnapshot::from_parts(p)
    }

    #[test]
    fn retired_for_matches_source_category_and_channel() {
        let s = retired_with_identity();
        let r = s.retired_for("example", 7, "old", 2).expect("matches");
        assert_eq!(&*r.instruments, &[Arc::<str>::from("ABC")]);
        assert!(s.retired_for("example", 8, "old", 2).is_none(), "source");
        assert!(
            s.retired_for("example", 7, "perps", 2).is_none(),
            "category"
        );
        assert!(s.retired_for("example", 7, "old", 3).is_none(), "channel");
        assert!(s.retired_for("other", 7, "old", 2).is_none(), "venue");
    }

    #[test]
    fn a_retired_listing_answers_unknown_while_the_venues_lists_fill() {
        let mut filling = chan("hyperliquid", 0, FeedKind::TopOfBook, true);
        filling.list_complete = false;
        let mut p = parts(
            vec![entry("hyperliquid", key(1, "perps", 0, 1), "BTC", vec![0])],
            vec![filling],
        );
        p.retired = vec![retired("hyperliquid", &["OLD"])];
        let s = MarketDataSnapshot::from_parts(p);
        // A cacheable 410 now would outlive an active feed listing the symbol a moment later.
        assert!(matches!(
            s.lookup("hyperliquid", "OLD"),
            Lookup::Unknown {
                lists_complete: false
            }
        ));
    }

    #[test]
    fn each_retired_entry_answers_for_its_own_symbols() {
        let mut perps = retired("kalshi", &["KXBTC"]);
        perps.code = Arc::from("edge-kalshi-perps-mbp");
        perps.date = Arc::from("2026-11-30");
        perps.reason = Arc::from("perps withdrawn");
        let mut events = retired("kalshi", &["KXNBA"]);
        events.code = Arc::from("edge-kalshi-sports-mbp");
        events.date = Arc::from("2026-12-15");
        events.reason = Arc::from("events withdrawn");
        let mut p = parts(Vec::new(), Vec::new());
        p.retired = vec![events, perps];
        let s = MarketDataSnapshot::from_parts(p);
        let answer = |sym| match s.lookup("kalshi", sym) {
            Lookup::Retired(r) => (r.date.to_string(), r.reason.to_string()),
            other => panic!("expected Retired, got {other:?}"),
        };
        assert_eq!(
            answer("KXBTC"),
            ("2026-11-30".into(), "perps withdrawn".into())
        );
        assert_eq!(
            answer("KXNBA"),
            ("2026-12-15".into(), "events withdrawn".into())
        );
        // An unlisted symbol of a wholly retired venue still gets a retired answer.
        assert!(matches!(s.lookup("kalshi", "KXNEW"), Lookup::Retired(_)));
    }

    #[test]
    fn lookup_key_applies_the_lookup_rules() {
        let mut cold = chan("kalshi", 1, FeedKind::MarketByPrice, false);
        cold.retry_after_s = 11;
        let mut p = parts(
            vec![
                entry("kalshi", key(3, "events", 1, 1), "A", vec![0]),
                entry("kalshi", key(3, "events", 2, 1), "B", vec![1]),
            ],
            vec![cold, chan("kalshi", 2, FeedKind::MarketByPrice, true)],
        );
        // Lists complete despite the cold channel, so the retired identity is answered.
        p.channels[0].list_complete = true;
        let mut r = retired("kalshi", &["GONE"]);
        r.source_id = Some(3);
        r.category = Some(Arc::from("old"));
        r.channels = vec![4];
        p.retired = vec![r];
        let s = MarketDataSnapshot::from_parts(p.clone());
        assert!(matches!(
            s.lookup_key("kalshi", &key(3, "events", 1, 1)),
            Lookup::NotWarm { retry_after_s: 11 }
        ));
        assert_eq!(
            found(s.lookup_key("kalshi", &key(3, "events", 2, 1)))
                .symbol
                .as_ref(),
            "B"
        );
        assert!(
            matches!(
                s.lookup_key("other", &key(3, "events", 2, 1)),
                Lookup::UnknownVenue
            ),
            "a key is found only under its own venue"
        );
        assert!(matches!(
            s.lookup_key("kalshi", &key(3, "events", 2, 9)),
            Lookup::Unknown {
                lists_complete: true
            }
        ));
        assert!(matches!(
            s.lookup_key("kalshi", &key(3, "old", 4, 1)),
            Lookup::Retired(_)
        ));

        p.channels[1].list_complete = false;
        let s = MarketDataSnapshot::from_parts(p);
        assert!(matches!(
            s.lookup_key("kalshi", &key(3, "old", 4, 1)),
            Lookup::Unknown {
                lists_complete: false
            }
        ));
    }

    #[test]
    fn lookup_key_on_a_retired_venue_answers_retired() {
        let mut p = parts(Vec::new(), Vec::new());
        p.retired = vec![retired("example", &["ABC"])];
        let s = MarketDataSnapshot::from_parts(p);
        assert!(matches!(
            s.lookup_key("example", &key(7, "perps", 0, 1)),
            Lookup::Retired(_)
        ));
        assert!(matches!(
            s.lookup_key("nowhere", &key(7, "perps", 0, 1)),
            Lookup::UnknownVenue
        ));
    }

    /// One code of a per-league row carrying channels 10 to 12, of which `seen` are complete.
    fn league_venue(seen: &[u8]) -> MarketDataSnapshot {
        let code: Arc<str> = Arc::from("edge-kalshi-sports-mbp");
        let channels = seen
            .iter()
            .map(|&c| ChannelState {
                code: code.clone(),
                ..chan("kalshi", c, FeedKind::MarketByPrice, true)
            })
            .collect();
        let mut p = parts(
            vec![entry("kalshi", key(3, "events", 10, 1), "KXNBA", vec![0])],
            channels,
        );
        p.venues = vec![VenueParts {
            venue: Arc::from("kalshi"),
            codes: vec![ExpectedCode {
                code,
                registered: true,
                channels: vec![10, 11, 12],
            }],
        }];
        MarketDataSnapshot::from_parts(p)
    }

    #[test]
    fn one_complete_league_does_not_complete_the_venue() {
        let s = league_venue(&[10]);
        assert!(!s.venue_lists_complete("kalshi"));
        assert!(matches!(
            s.lookup("kalshi", "KXNHL"),
            Lookup::Unknown {
                lists_complete: false
            }
        ));
        assert!(!league_venue(&[10, 11]).venue_lists_complete("kalshi"));
        assert!(league_venue(&[10, 11, 12]).venue_lists_complete("kalshi"));
    }

    #[test]
    fn a_flat_code_needs_a_registered_receiver_and_a_channel_seen() {
        let flat = |registered, seen: bool| {
            let channels = if seen {
                vec![chan("hyperliquid", 0, FeedKind::TopOfBook, true)]
            } else {
                Vec::new()
            };
            let code = Arc::from("edge-hyperliquid-0");
            let mut p = parts(Vec::new(), channels);
            p.venues = vec![VenueParts {
                venue: Arc::from("hyperliquid"),
                codes: vec![ExpectedCode {
                    code,
                    registered,
                    channels: Vec::new(),
                }],
            }];
            MarketDataSnapshot::from_parts(p).venue_lists_complete("hyperliquid")
        };
        assert!(flat(true, true));
        assert!(!flat(false, true), "no registered receiver");
        assert!(!flat(true, false), "no channel seen");
        let mut p = parts(Vec::new(), Vec::new());
        p.venues = vec![VenueParts {
            venue: Arc::from("empty"),
            codes: Vec::new(),
        }];
        let s = MarketDataSnapshot::from_parts(p);
        assert!(!s.venue_lists_complete("empty"), "a venue with no codes");
    }

    #[test]
    fn retired_for_is_none_for_an_entry_without_them() {
        let mut p = parts(Vec::new(), Vec::new());
        p.retired = vec![retired("example", &["XYZ"])];
        let s = MarketDataSnapshot::from_parts(p);
        assert!(s.retired_for("example", 0, "", 0).is_none());
        assert!(s.retired_for("example", 7, "old", 1).is_none());
    }
}
