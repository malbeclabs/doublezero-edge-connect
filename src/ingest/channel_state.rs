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
    ingest::{feeds::FeedKind, receiver::DatagramCtx},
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
    /// Every instrument the latest `ManifestSummary` announced has been defined.
    list_complete: AtomicBool,
    /// Market-by-order only: a snapshot cycle has left every book on the channel synced.
    books_ready: AtomicBool,
    /// Our receive time of the last `EndOfSession`. `0` = never. A publisher sends one when it shuts
    /// down, while its peers may still be live, so it is recorded and never read as a halt.
    ended_at_ns: AtomicU64,
}

/// A plain copy of one [`InstanceCell`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CellView {
    pub live_at_ns: u64,
    pub list_complete: bool,
    pub books_ready: bool,
    pub ended_at_ns: u64,
}

impl InstanceCell {
    pub fn mark_live(&self, now_ns: u64) {
        self.live_at_ns.store(now_ns, Ordering::Relaxed);
    }

    pub fn set_list_complete(&self, complete: bool) {
        self.list_complete.store(complete, Ordering::Relaxed);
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
        self.list_complete.store(false, Ordering::Relaxed);
        self.books_ready.store(false, Ordering::Relaxed);
    }

    pub fn read(&self) -> CellView {
        CellView {
            live_at_ns: self.live_at_ns.load(Ordering::Relaxed),
            list_complete: self.list_complete.load(Ordering::Relaxed),
            books_ready: self.books_ready.load(Ordering::Relaxed),
            ended_at_ns: self.ended_at_ns.load(Ordering::Relaxed),
        }
    }
}

/// Cap on the instances the board files. The publisher address and channel id are unauthenticated,
/// so a forged flood could otherwise grow the map without bound; past the cap a new instance gets a
/// cell nobody reads, which costs it its warm state and nothing else. Real deployments run a few
/// hundred instances.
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
    /// A `ManifestSummary`. A new `seq` starts a new list, so the count restarts; the same `seq`
    /// repeated (each burst re-sends it) keeps accumulating.
    pub fn on_manifest(&mut self, seq: u16, count: u32) {
        if self.seq != Some(seq) {
            self.seq = Some(seq);
            self.ids.clear();
        }
        self.expected = Some(count);
    }

    pub fn on_definition(&mut self, instrument_id: u32) {
        if self.ids.len() < MAX_COUNTED_IDS {
            self.ids.insert(instrument_id);
        }
    }

    /// True once a manifest has been seen and as many distinct instruments defined as it announced.
    pub fn complete(&self) -> bool {
        self.expected
            .is_some_and(|expected| self.ids.len() as u64 >= u64::from(expected))
    }

    fn reset(&mut self) {
        *self = Self::default();
    }
}

/// One instance as a processor holds it.
#[derive(Debug)]
struct Instance {
    cell: Arc<InstanceCell>,
    manifest: ManifestCount,
    /// The reference-data port's last `Reset Count`. Tracked on that port alone: the three ports
    /// carry one era on separate sockets, so a memo shared across them would flip on every
    /// interleaving of a restart's backlog.
    reset_count: u8,
}

/// A processor's view of the board: its own instances' cells, keyed `(publisher, wire channel)`, so
/// the board's mutex is taken only on a miss.
///
/// An instance is created **only** from a reference-data datagram, after the processor has filed
/// that publisher's reference data, and dropped when the processor evicts the publisher. That keeps
/// this map bounded by the processor's own publisher cap, and a forged market-data flood mints
/// nothing. Every other call touches an existing instance or does nothing.
///
/// Creating an instance resets its cell. A processor starts empty only when its receiver is spawned,
/// so a receiver registered again must earn each instance's list and books afresh, and nothing it
/// does touches an instance it has not heard from.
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

    fn get(&mut self, ctx: &DatagramCtx, wire_channel: u8) -> Option<&mut Instance> {
        self.instances.get_mut(&(ctx.publisher, wire_channel))
    }

    /// A reference-data datagram's header: create the instance on first sight, and reset it when the
    /// port's `Reset Count` changes (any change, so the `255 -> 0` wrap counts).
    pub fn on_refdata(&mut self, ctx: &DatagramCtx, wire_channel: u8, reset_count: u8) {
        let Some(board) = &self.board else { return };
        let instance = self
            .instances
            .entry((ctx.publisher, wire_channel))
            .or_insert_with(|| {
                let cell = board.cell(InstanceKey {
                    venue: venue_arc(ctx.venue),
                    category: category_arc(ctx.category),
                    kind: self.kind,
                    channel: ctx.canonical_channel(wire_channel),
                    publisher: ctx.publisher,
                });
                cell.reset();
                Instance {
                    cell,
                    manifest: ManifestCount::default(),
                    reset_count,
                }
            });
        if instance.reset_count != reset_count {
            instance.reset_count = reset_count;
            instance.cell.reset();
            instance.manifest.reset();
        }
    }

    pub fn mark_live(&mut self, ctx: &DatagramCtx, wire_channel: u8) {
        let now = ctx.recv_ts_ns;
        if let Some(i) = self.get(ctx, wire_channel) {
            i.cell.mark_live(now);
        }
    }

    pub fn on_manifest(&mut self, ctx: &DatagramCtx, wire_channel: u8, seq: u16, count: u32) {
        if let Some(i) = self.get(ctx, wire_channel) {
            i.manifest.on_manifest(seq, count);
            if i.manifest.complete() {
                i.cell.set_list_complete(true);
            }
        }
    }

    pub fn on_definition(&mut self, ctx: &DatagramCtx, wire_channel: u8, instrument_id: u32) {
        if let Some(i) = self.get(ctx, wire_channel) {
            i.manifest.on_definition(instrument_id);
            if i.manifest.complete() {
                i.cell.set_list_complete(true);
            }
        }
    }

    /// A reset this processor detected itself (`ChannelReset`, or a market-data era change).
    pub fn reset(&mut self, ctx: &DatagramCtx, wire_channel: u8) {
        if let Some(i) = self.get(ctx, wire_channel) {
            i.cell.reset();
            i.manifest.reset();
        }
    }

    pub fn mark_ended(&mut self, ctx: &DatagramCtx, wire_channel: u8) {
        let now = ctx.recv_ts_ns;
        if let Some(i) = self.get(ctx, wire_channel) {
            i.cell.mark_ended(now);
        }
    }

    /// Whether the instance exists and has not yet earned `books_ready`, so a caller skips the
    /// per-channel book walk once it has.
    pub fn books_pending(&mut self, ctx: &DatagramCtx, wire_channel: u8) -> bool {
        self.get(ctx, wire_channel)
            .is_some_and(|i| !i.cell.read().books_ready)
    }

    pub fn set_books_ready(&mut self, ctx: &DatagramCtx, wire_channel: u8) {
        if let Some(i) = self.get(ctx, wire_channel) {
            i.cell.set_books_ready(true);
        }
    }

    /// The processor evicted `publisher`; its instances go with it (the cells stay on the board).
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
    /// That read showed a session in the healthy state.
    pub session_up: bool,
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
        board.cell(key(2, 1)).set_list_complete(true);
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
            }
        );
    }

    #[test]
    fn manifest_count_completes_at_the_announced_count() {
        let mut m = ManifestCount::default();
        assert!(!m.complete(), "no manifest yet");
        m.on_manifest(5, 3);
        m.on_definition(1);
        m.on_definition(2);
        m.on_definition(2); // a repeat counts once
        assert!(!m.complete());
        m.on_manifest(5, 3); // the next burst re-sends the same manifest
        m.on_definition(3);
        assert!(m.complete());

        let mut empty = ManifestCount::default();
        empty.on_manifest(1, 0);
        assert!(
            empty.complete(),
            "a manifest announcing nothing is complete"
        );
    }

    #[test]
    fn a_new_manifest_seq_restarts_the_count() {
        let mut m = ManifestCount::default();
        m.on_manifest(5, 2);
        m.on_definition(1);
        m.on_manifest(6, 2);
        m.on_definition(2);
        assert!(
            !m.complete(),
            "the definition under seq 5 does not count for seq 6"
        );
        m.on_definition(1);
        assert!(m.complete());
    }
}
