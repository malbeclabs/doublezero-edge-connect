//! Per-channel warm state, written by the processors and read off the hot path.
//!
//! Nothing here tracks whether one channel of a feed is live, has a complete instrument list or a
//! book a reader can trust: [`crate::ingest::health::FeedHealth`] keeps one `up` flag per receiver,
//! so on a row carrying many channels on one port a busy channel keeps a silent one "up", and
//! [`crate::ingest::subscriber::RefDataState`] counts definitions per publisher rather than per
//! channel. The [`ChannelBoard`] keeps those facts per channel **instance** — one channel as one
//! publisher sends it ([`InstanceKey`]) — because a channel can have several redundant publishers,
//! and a `Reset Count` or a snapshot cycle belongs to one of them. A reader merges the instances of
//! a channel itself; one publisher restarting must not un-warm a channel another still covers.
//!
//! **Cost on the hot path.** The board's mutex is taken only when a processor first sees an
//! instance. Each processor keeps its own `Arc<InstanceCell>` per instance in an
//! [`InstanceTracker`], so a datagram costs one local map lookup and a relaxed atomic store. When no
//! board exists (the default) the tracker holds `None` and every call returns at once.

use std::{
    collections::{HashMap, HashSet},
    net::IpAddr,
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc, Mutex,
    },
};

use crate::{
    ingest::{feeds::FeedKind, receiver::DatagramCtx, subscriber::is_later},
    model::{category_arc, lock, venue_arc},
};

/// One channel as one publisher sends it. `channel` is canonical (as the catalog files it), so a
/// mirror publisher's instance lands on the channel it mirrors, under its own `publisher` address.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct InstanceKey {
    pub venue: Arc<str>,
    pub category: Arc<str>,
    pub kind: FeedKind,
    pub channel: u8,
    pub publisher: IpAddr,
}

/// The atomics for one instance. Relaxed throughout: each field is an independent fact, and a
/// reader copies them into a [`CellView`] without needing them mutually consistent.
#[derive(Debug, Default)]
pub struct InstanceCell {
    /// Our receive time of the last datagram that confirms the channel is live: market data, a
    /// heartbeat, a snapshot message or a `ManifestSummary`. `0` = never.
    live_at_ns: AtomicU64,
    /// Market-by-order only: a snapshot cycle has left every book on the channel synced.
    books_ready: AtomicBool,
    /// Our receive time of the last `EndOfSession`. `0` = never. A publisher sends one when it shuts
    /// down, while its peers may still be live, so it is recorded and never read as a halt.
    ended_at_ns: AtomicU64,
    /// The instruments the current manifest listed, once every one it announced has been defined;
    /// `None` while the list is not complete, so it is also the completeness flag. What a reader
    /// serves from this instance: a catalog entry no live instance lists is one this instance's
    /// publisher no longer names, or never did.
    listed: Mutex<Option<Arc<HashSet<u32>>>>,
}

/// A plain copy of one [`InstanceCell`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CellView {
    pub live_at_ns: u64,
    /// `listed.is_some()`.
    pub list_complete: bool,
    pub books_ready: bool,
    pub ended_at_ns: u64,
    /// See [`InstanceCell`]'s field. Shared, so a copy costs a reference count.
    pub listed: Option<Arc<HashSet<u32>>>,
}

impl InstanceCell {
    pub fn mark_live(&self, now_ns: u64) {
        self.live_at_ns.store(now_ns, Ordering::Relaxed);
    }

    /// Record `ids` as the completed list, or clear it with `None`.
    pub fn set_listed(&self, ids: Option<Arc<HashSet<u32>>>) {
        *lock(&self.listed) = ids;
    }

    /// Add `id` to a completed list: a definition under the current manifest that arrived after
    /// the list reached its count. In place unless a reader holds the current copy.
    fn add_listed(&self, id: u32) {
        if let Some(ids) = lock(&self.listed).as_mut() {
            Arc::make_mut(ids).insert(id);
        }
    }

    pub fn set_books_ready(&self, ready: bool) {
        self.books_ready.store(ready, Ordering::Relaxed);
    }

    pub fn mark_ended(&self, now_ns: u64) {
        self.ended_at_ns.store(now_ns, Ordering::Relaxed);
    }

    /// A reset (`ChannelReset`, a new `Reset Count`, a re-registered receiver): the instance must earn
    /// its list and books again. `live_at_ns` stays, since the datagram that carried the reset was
    /// itself traffic.
    pub fn reset(&self) {
        self.books_ready.store(false, Ordering::Relaxed);
        self.set_listed(None);
    }

    pub fn read(&self) -> CellView {
        let listed = lock(&self.listed).clone();
        CellView {
            live_at_ns: self.live_at_ns.load(Ordering::Relaxed),
            list_complete: listed.is_some(),
            books_ready: self.books_ready.load(Ordering::Relaxed),
            ended_at_ns: self.ended_at_ns.load(Ordering::Relaxed),
            listed,
        }
    }
}

/// Cap on the instances the board files. The publisher address and channel id are unauthenticated,
/// so a forged flood could otherwise grow the map without bound. At the cap the board first drops
/// every cell no processor still holds (a publisher its processor evicted, a receiver that exited);
/// only if that frees nothing does a new instance get a cell nobody reads, which costs it its warm
/// state and nothing else. Real deployments run a few hundred instances.
const MAX_INSTANCES: usize = 65_536;

/// Every instance's cell, shared between the processors (writers) and whatever reads the board.
#[derive(Debug, Clone, Default)]
pub struct ChannelBoard(Arc<Mutex<HashMap<InstanceKey, Arc<InstanceCell>>>>);

impl ChannelBoard {
    pub fn new() -> Self {
        Self::default()
    }

    /// The cell for `key`, inserted on first use. One cell per key, so every holder writes the same
    /// atomics.
    pub fn cell(&self, key: InstanceKey) -> Arc<InstanceCell> {
        let mut map = lock(&self.0);
        if let Some(cell) = map.get(&key) {
            return cell.clone();
        }
        let cell = Arc::new(InstanceCell::default());
        if map.len() >= MAX_INSTANCES {
            // Held only by the board: no processor writes it any more, so it would never change.
            map.retain(|_, c| Arc::strong_count(c) > 1);
        }
        if map.len() < MAX_INSTANCES {
            map.insert(key, cell.clone());
        }
        cell
    }

    /// A copy of every cell, sorted by key so two reads compare.
    pub fn views(&self) -> Vec<(InstanceKey, CellView)> {
        let mut out: Vec<_> = lock(&self.0)
            .iter()
            .map(|(k, c)| (k.clone(), c.read()))
            .collect();
        out.sort_by(|(a, _), (b, _)| {
            (
                &a.venue,
                &a.category,
                a.kind.label(),
                a.channel,
                a.publisher,
            )
                .cmp(&(
                    &b.venue,
                    &b.category,
                    b.kind.label(),
                    b.channel,
                    b.publisher,
                ))
        });
        out
    }
}

/// Counts one instance's definitions against the instrument count its latest `ManifestSummary`
/// announced. Per `(publisher, channel)`, unlike `RefDataState`, so a row carrying many channels
/// learns which of them have a complete list.
///
/// It follows `RefDataState`'s rules exactly, so it never calls a list complete that the subscriber
/// would not serve: an invalid manifest empties the list, only a *later* `manifest_seq` (wraparound
/// safe) starts a new one, a stale manifest is ignored, and a definition counts only when it carries
/// the current `manifest_seq`.
#[derive(Debug, Default)]
pub struct ManifestCount {
    seq: Option<u16>,
    expected: Option<u32>,
    ids: HashSet<u32>,
}

/// Cap on the ids one [`ManifestCount`] holds. Definitions are unauthenticated; a count above this
/// would never complete a real list anyway.
const MAX_COUNTED_IDS: usize = 1 << 16;

impl ManifestCount {
    /// A `ManifestSummary`. Returns whether it started a new list (or emptied the old one), which
    /// is what makes the instance's books earn readiness again.
    pub fn on_manifest(&mut self, valid: bool, seq: u16, count: u32) -> bool {
        if !valid {
            let had = self.expected.is_some();
            *self = Self::default();
            return had;
        }
        match self.seq {
            Some(current) if current == seq || !is_later(seq, current) => false,
            _ => {
                self.seq = Some(seq);
                self.expected = Some(count);
                self.ids.clear();
                true
            }
        }
    }

    /// An `InstrumentDefinition` carrying `manifest_seq`. Counted only under the current manifest:
    /// one from an older list is refused by the subscriber, so it must not complete this one.
    /// Returns whether it added an id.
    pub fn on_definition(&mut self, manifest_seq: u16, instrument_id: u32) -> bool {
        self.seq == Some(manifest_seq)
            && self.ids.len() < MAX_COUNTED_IDS
            && self.ids.insert(instrument_id)
    }

    /// True once a valid manifest has been seen and as many distinct instruments defined under it
    /// as it announced.
    pub fn complete(&self) -> bool {
        self.expected
            .is_some_and(|expected| self.ids.len() as u64 >= u64::from(expected))
    }

    /// The instruments defined under the current manifest.
    pub fn ids(&self) -> &HashSet<u32> {
        &self.ids
    }

    fn reset(&mut self) {
        *self = Self::default();
    }
}

#[derive(Debug)]
struct Instance {
    cell: Arc<InstanceCell>,
    manifest: ManifestCount,
    /// The reference-data port's last `Reset Count`. Tracked on that port alone: the three ports
    /// carry one era on separate sockets, so a memo shared across them would flip on every
    /// interleaving of a restart's backlog.
    reset_count: u8,
    /// Whether the cell holds this list's ids (see [`Instance::update_list`]).
    listed: bool,
}

impl Instance {
    /// Publish the list once complete, and `added` (an id this definition added) to a list already
    /// published: a stray definition under the current manifest can complete the count early, and
    /// the real id that follows must still be listed. Copied whole only on completion, and a
    /// reader's copy never changes under it.
    fn update_list(&mut self, added: Option<u32>) {
        let complete = self.manifest.complete();
        match (complete, self.listed) {
            (true, false) => self
                .cell
                .set_listed(Some(Arc::new(self.manifest.ids().clone()))),
            (true, true) => {
                if let Some(id) = added {
                    self.cell.add_listed(id);
                }
            }
            (false, true) => self.cell.set_listed(None),
            (false, false) => {}
        }
        self.listed = complete;
    }
}

/// A processor's view of the board: its own instances' cells, keyed `(publisher, canonical
/// channel)`, so the board's mutex is taken only on a miss.
///
/// An instance is created **only** from a reference-data datagram, after the processor has filed
/// that publisher's reference data, and dropped when the processor evicts the publisher. That keeps
/// this map bounded by the processor's own publisher cap, and a forged market-data flood mints
/// nothing. Every other call touches an existing instance or does nothing.
///
/// Creating an instance resets its cell. A processor starts empty only when its receiver is spawned,
/// so a receiver registered again must earn each instance's list and books afresh, and nothing it
/// does touches an instance it has not heard from.
///
/// Keyed by the **canonical** channel, the one the catalog files an instrument under, because that is
/// the channel a reader asks about. A publisher may send an instrument's market data on a different
/// channel id from its reference data (the 2026-06-30 Phoenix top-of-book capture stamps reference
/// data 2 and market data 1), so market data marks the channel its instrument was defined on
/// ([`InstanceTracker::mark_live_canonical`]), never the market-data datagram's own header.
#[derive(Debug)]
pub struct InstanceTracker {
    board: Option<ChannelBoard>,
    kind: FeedKind,
    instances: HashMap<(IpAddr, u8), Instance>,
}

impl InstanceTracker {
    pub fn new(board: Option<ChannelBoard>, kind: FeedKind) -> Self {
        Self {
            board,
            kind,
            instances: HashMap::new(),
        }
    }

    /// Whether a board exists, so a caller skips work whose only purpose is to write one.
    pub fn enabled(&self) -> bool {
        self.board.is_some()
    }

    fn get(&mut self, ctx: &DatagramCtx, wire_channel: u8) -> Option<&mut Instance> {
        self.instances
            .get_mut(&(ctx.publisher, ctx.canonical_channel(wire_channel)))
    }

    /// A reference-data datagram's header: create the instance on first sight, and reset it when the
    /// port's `Reset Count` changes (any change, so the `255 -> 0` wrap counts).
    pub fn on_refdata(&mut self, ctx: &DatagramCtx, wire_channel: u8, reset_count: u8) {
        let Some(board) = &self.board else { return };
        let channel = ctx.canonical_channel(wire_channel);
        let instance = self
            .instances
            .entry((ctx.publisher, channel))
            .or_insert_with(|| {
                let cell = board.cell(InstanceKey {
                    venue: venue_arc(ctx.venue),
                    category: category_arc(ctx.category),
                    kind: self.kind,
                    channel,
                    publisher: ctx.publisher,
                });
                cell.reset();
                Instance {
                    cell,
                    manifest: ManifestCount::default(),
                    reset_count,
                    listed: false,
                }
            });
        if instance.reset_count != reset_count {
            instance.reset_count = reset_count;
            instance.cell.reset();
            instance.manifest.reset();
            instance.listed = false;
        }
    }

    /// Traffic that belongs to the datagram's own channel: a heartbeat, a manifest, a snapshot
    /// message.
    pub fn mark_live(&mut self, ctx: &DatagramCtx, wire_channel: u8) {
        self.mark_live_canonical(ctx, ctx.canonical_channel(wire_channel));
    }

    /// Market data for an instrument filed under canonical `channel`.
    pub fn mark_live_canonical(&mut self, ctx: &DatagramCtx, channel: u8) {
        let now = ctx.recv_ts_ns;
        if let Some(i) = self.instances.get_mut(&(ctx.publisher, channel)) {
            i.cell.mark_live(now);
        }
    }

    /// A `ManifestSummary`. A new list (or an invalid manifest) takes back `books_ready`, since the
    /// books it was awarded over are no longer the whole channel; completeness is stored true or
    /// false on every update, so a newer list announcing more instruments un-completes it at once.
    pub fn on_manifest(
        &mut self,
        ctx: &DatagramCtx,
        wire_channel: u8,
        valid: bool,
        seq: u16,
        count: u32,
    ) {
        if let Some(i) = self.get(ctx, wire_channel) {
            if i.manifest.on_manifest(valid, seq, count) {
                i.cell.set_books_ready(false);
                // A new list replaces the published one, even an empty list that is complete at once.
                i.cell.set_listed(None);
                i.listed = false;
            }
            i.update_list(None);
        }
    }

    pub fn on_definition(
        &mut self,
        ctx: &DatagramCtx,
        wire_channel: u8,
        manifest_seq: u16,
        instrument_id: u32,
    ) {
        if let Some(i) = self.get(ctx, wire_channel) {
            let added = i.manifest.on_definition(manifest_seq, instrument_id);
            i.update_list(added.then_some(instrument_id));
        }
    }

    /// A reset this processor detected itself (`ChannelReset`, or a market-data era change).
    pub fn reset(&mut self, ctx: &DatagramCtx, wire_channel: u8) {
        if let Some(i) = self.get(ctx, wire_channel) {
            i.cell.reset();
            i.manifest.reset();
            i.listed = false;
        }
    }

    pub fn mark_ended(&mut self, ctx: &DatagramCtx, wire_channel: u8) {
        let now = ctx.recv_ts_ns;
        if let Some(i) = self.get(ctx, wire_channel) {
            i.cell.mark_ended(now);
        }
    }

    /// The instruments whose books decide `books_ready`, when the instance can still earn it: its
    /// list is complete under the current manifest and the flag is not yet set. `None` otherwise,
    /// so a caller walks its books only while the answer can change.
    pub fn books_due(&self, ctx: &DatagramCtx, wire_channel: u8) -> Option<&HashSet<u32>> {
        let i = self
            .instances
            .get(&(ctx.publisher, ctx.canonical_channel(wire_channel)))?;
        (i.manifest.complete() && !i.cell.read().books_ready).then(|| i.manifest.ids())
    }

    pub fn set_books_ready(&mut self, ctx: &DatagramCtx, wire_channel: u8) {
        if let Some(i) = self.get(ctx, wire_channel) {
            i.cell.set_books_ready(true);
        }
    }

    /// The processor evicted `publisher`; its instances go with it. Their cells stay on the board
    /// until it needs the room (see `MAX_INSTANCES`).
    pub fn forget_publisher(&mut self, publisher: IpAddr) {
        self.instances.retain(|(p, _), _| *p != publisher);
    }
}

/// What the reconciler's last `doublezero status` said about this host's own DoubleZero
/// connection. The reconciler is the only writer.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LinkView {
    /// Our clock at the last successful status read. `0` = none yet, which is also what a host with
    /// no `doublezero` CLI keeps for good.
    pub detected_at_ns: u64,
    /// What that read showed about the session: `Some(true)` healthy, `Some(false)` a recognized
    /// unhealthy state or no session, `None` a status this build does not recognize (an upstream
    /// rename or a missing field), which must not be read as the tunnel being down — the same
    /// distinction `diagnostics::diagnose` draws with `tunnel_state_unknown`.
    pub session_up: Option<bool>,
    /// The subscribed codes that read showed, those this process runs a feed row for: a code
    /// `--feed` excludes never binds here, so neither the warm-up nor a venue's lists wait on it.
    pub subscribed_codes: Vec<String>,
    /// Why the latest read failed, when it did. For the log only: it is CLI output.
    pub detail: Option<String>,
}

#[derive(Debug, Clone, Default)]
pub struct HostLink(Arc<Mutex<LinkView>>);

impl HostLink {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn load(&self) -> LinkView {
        lock(&self.0).clone()
    }

    pub(crate) fn store(&self, view: LinkView) {
        *lock(&self.0) = view;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::Ipv4Addr;

    fn key(channel: u8, last_octet: u8) -> InstanceKey {
        InstanceKey {
            venue: Arc::from("TV"),
            category: Arc::from("cat"),
            kind: FeedKind::TopOfBook,
            channel,
            publisher: IpAddr::V4(Ipv4Addr::new(10, 0, 0, last_octet)),
        }
    }

    #[test]
    fn cell_is_shared_per_key() {
        let board = ChannelBoard::new();
        let a = board.cell(key(1, 1));
        let b = board.cell(key(1, 1));
        assert!(Arc::ptr_eq(&a, &b));
        a.mark_live(42);
        assert_eq!(b.read().live_at_ns, 42);
        let other = board.cell(key(1, 2));
        assert!(!Arc::ptr_eq(&a, &other));
        assert_eq!(other.read(), CellView::default());
    }

    #[test]
    fn views_copy_every_cell() {
        let board = ChannelBoard::new();
        board.cell(key(2, 1)).set_listed(Some(Arc::default()));
        let c = board.cell(key(1, 1));
        c.mark_live(7);
        c.set_books_ready(true);
        c.mark_ended(9);
        let views = board.views();
        assert_eq!(views.len(), 2);
        assert_eq!(views[0].0, key(1, 1));
        assert_eq!(
            views[0].1,
            CellView {
                live_at_ns: 7,
                list_complete: false,
                books_ready: true,
                ended_at_ns: 9,
                listed: None,
            }
        );
        assert_eq!(views[1].0, key(2, 1));
        assert!(views[1].1.list_complete);
        // A copy: later writes do not reach it.
        c.mark_live(8);
        assert_eq!(views[0].1.live_at_ns, 7);
        // A reset clears the flags and keeps the times.
        c.reset();
        assert_eq!(
            c.read(),
            CellView {
                live_at_ns: 8,
                list_complete: false,
                books_ready: false,
                ended_at_ns: 9,
                listed: None,
            }
        );
    }

    #[test]
    fn manifest_count_completes_at_the_announced_count() {
        let mut m = ManifestCount::default();
        assert!(!m.complete(), "no manifest yet");
        assert!(
            m.on_manifest(true, 5, 3),
            "the first manifest starts a list"
        );
        m.on_definition(5, 1);
        m.on_definition(5, 2);
        m.on_definition(5, 2); // a repeat counts once
        assert!(!m.complete());
        assert!(
            !m.on_manifest(true, 5, 3),
            "the next burst re-sends the same manifest"
        );
        m.on_definition(5, 3);
        assert!(m.complete());

        let mut empty = ManifestCount::default();
        empty.on_manifest(true, 1, 0);
        assert!(
            empty.complete(),
            "a manifest announcing nothing is complete"
        );
    }

    #[test]
    fn a_new_manifest_seq_restarts_the_count() {
        let mut m = ManifestCount::default();
        m.on_manifest(true, 5, 2);
        m.on_definition(5, 1);
        assert!(m.on_manifest(true, 6, 2));
        m.on_definition(6, 2);
        assert!(
            !m.complete(),
            "the definition under seq 5 does not count for seq 6"
        );
        m.on_definition(6, 1);
        assert!(m.complete());
    }

    /// A definition counts only under the manifest it names, as `RefDataState` accepts it: a late
    /// copy from the previous list must not complete the current one (review on #240).
    #[test]
    fn a_definition_from_another_manifest_is_not_counted() {
        let mut m = ManifestCount::default();
        m.on_manifest(true, 6, 2);
        m.on_definition(6, 1);
        m.on_definition(5, 2); // delayed, from the previous list
        assert!(!m.complete());
        m.on_definition(7, 2); // ahead of any manifest we have seen
        assert!(!m.complete());
        m.on_definition(6, 2);
        assert!(m.complete());
    }

    /// Only a later `manifest_seq` starts a new list, wraparound included; a stale one is ignored,
    /// exactly as `RefDataState::on_manifest` treats it.
    #[test]
    fn a_stale_manifest_is_ignored_and_the_seq_wraps() {
        let mut m = ManifestCount::default();
        m.on_manifest(true, 6, 1);
        m.on_definition(6, 1);
        assert!(
            !m.on_manifest(true, 5, 9),
            "an older manifest changes nothing"
        );
        assert!(m.complete());
        let mut w = ManifestCount::default();
        w.on_manifest(true, u16::MAX, 1);
        assert!(w.on_manifest(true, 0, 1), "0 follows 65535");
        w.on_definition(0, 1);
        assert!(w.complete());
    }

    /// An invalid manifest means no established list, so it empties the count (Midpoint passes the
    /// wire's `Valid`; review on #240).
    #[test]
    fn an_invalid_manifest_empties_the_list() {
        let mut m = ManifestCount::default();
        m.on_manifest(true, 6, 1);
        m.on_definition(6, 1);
        assert!(m.complete());
        assert!(m.on_manifest(false, 6, 0));
        assert!(!m.complete(), "invalid, even announcing zero instruments");
        m.on_definition(6, 1);
        assert!(!m.complete(), "nothing counts until a valid manifest");
        assert!(m.on_manifest(true, 6, 1));
        m.on_definition(6, 1);
        assert!(m.complete());
    }

    /// At the cap, cells no processor holds are dropped before a new instance is refused, so
    /// publisher churn cannot leave new instances off the board for good (review on #240).
    #[test]
    fn a_full_board_reclaims_cells_nobody_holds() {
        let board = ChannelBoard::new();
        let held = board.cell(key(0, 1));
        for i in 1..MAX_INSTANCES {
            let k = InstanceKey {
                channel: (i % 256) as u8,
                publisher: IpAddr::V4(Ipv4Addr::from(0x0b00_0000 + i as u32)),
                ..key(0, 1)
            };
            drop(board.cell(k)); // an evicted publisher: only the board holds it
        }
        assert_eq!(lock(&board.0).len(), MAX_INSTANCES);
        let fresh = board.cell(key(9, 9));
        fresh.mark_live(5);
        let views = board.views();
        assert_eq!(views.len(), 2, "the held cell and the new one");
        assert!(views
            .iter()
            .any(|(k, v)| *k == key(9, 9) && v.live_at_ns == 5));
        held.mark_live(3);
        assert!(board
            .views()
            .iter()
            .any(|(k, v)| *k == key(0, 1) && v.live_at_ns == 3));
    }
}
