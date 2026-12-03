//! DoubleZero Edge multicast receiver: bind the group's port(s), decode datagrams, and broadcast
//! normalized `FeedMessage`s.
//!
//! The socket plumbing here is **protocol-agnostic** and shared by every edge-feed-spec feed:
//! interface resolution, the multicast join, kernel RX timestamps, the idle-rejoin watchdog and
//! the venue feed-health status. The per-protocol work (which datagram magic, which messages, what
//! to emit) lives behind the [`DatagramProcessor`] trait, so [`drive`] runs the same receive loop
//! over 1, 2 or 3 ports for Top-of-Book, Midpoint or Market-by-Order alike.
//!
//! Socket setup follows the DoubleZero edge-multicast-ref `kernel-receiver` reference:
//! resolve the interface name (e.g. `doublezero1`) to its IPv4 for `join_multicast_v4`,
//! set `SO_REUSEADDR`/`SO_REUSEPORT`, and a large `SO_RCVBUF`.

#[cfg(any(target_os = "linux", target_os = "android"))]
use std::os::fd::AsRawFd;
use std::{
    cell::RefCell,
    collections::{BTreeSet, HashMap, HashSet},
    net::{IpAddr, Ipv4Addr, SocketAddrV4},
    sync::{Arc, Mutex, OnceLock, RwLock},
    time::Duration,
};

use anyhow::{bail, Context, Result};
#[cfg(any(target_os = "linux", target_os = "android"))]
use nix::sys::socket::{
    recvmsg, setsockopt, sockopt::ReceiveTimestampns, ControlMessageOwned, MsgFlags, RecvMsg,
    SockaddrStorage,
};
use socket2::{Domain, Protocol, Socket, Type};
use tokio::{net::UdpSocket, time::timeout};
use tracing::{info, warn};

/// Re-join the multicast group(s) if no datagram arrives for this long. Guards against a join
/// that landed on the wrong interface (e.g. the bridge started before `doublezero1` had an IP and
/// fell back to the default interface) or a silently wedged socket: when it fires the receiver
/// re-resolves the interface and rebinds, so the feed self-heals without an operator restart.
const IDLE_REJOIN: Duration = Duration::from_secs(30);

/// Ceiling for the escalated idle-rejoin interval (see [`escalate_idle`]).
const IDLE_REJOIN_MAX: Duration = Duration::from_secs(300);

/// The next idle interval after a rejoin that produced no market data: double, capped at
/// [`IDLE_REJOIN_MAX`].
///
/// A permanently-silent port block - a publisher that retired, or a registry row whose endpoint
/// never went live - otherwise rebinds its sockets and logs a warn+info pair every 30s for the
/// life of the process. Escalating cuts that to ~12 rejoins/hour. The socket stays bound while we
/// wait, so a publisher that comes back is picked up on its first datagram regardless of the
/// current interval; only the pointless rebind is deferred. The cap keeps a genuinely wedged
/// socket (a join that landed on the wrong interface) self-healing within a few minutes.
fn escalate_idle(idle: Duration) -> Duration {
    idle.saturating_mul(2).min(IDLE_REJOIN_MAX)
}

/// While waiting for the configured interface to acquire an IPv4, retry this often.
const IFACE_POLL: Duration = Duration::from_millis(500);

use crate::{
    ingest::{
        arbiter::{lock, SharedArbiter, Transport},
        channel_state::ChannelBoard,
        feeds::{feeds, Feed, FeedKind, FeedPorts, FeedPublisher},
        health::{FeedHealth, ReceiverKey, SharedFeedHealth, StatusKey},
        processor::{MboProcessor, MbpProcessor, MidpointProcessor, TobProcessor, MAX_PUBLISHERS},
        reconcile::TapeOwner,
        sources,
    },
    metrics::metrics,
    model::{now_ns, DepthSnapshot, FeedMessage, FeedStatus, InstrumentSnapshot},
};

/// A multicast socket, with kernel RX software timestamps enabled on Linux and Android. `pub` so the
/// shred forwarder (`crate::shred`) can reuse [`bind_multicast`] without re-deriving the socket
/// plumbing.
pub type TsSocket = UdpSocket;

/// The role a feed's port plays. The market-data feed is what the liveness watchdog tracks
/// (reference/snapshot ports keep ticking even when market data is wedged); a processor uses the
/// role to decide which message families to act on for a given datagram.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PortRole {
    /// Market data: quotes / midpoints / order deltas + trades. Resets the watchdog.
    Mktdata,
    /// Reference data: instrument definitions + manifest.
    Refdata,
    /// The in-band snapshot recovery feed of a book protocol (Market-by-Order/-Price).
    Snapshot,
    /// A single port carrying everything (loopback demo): both market and reference data.
    Combined,
}

impl PortRole {
    /// Whether a processor should handle reference-data messages received on this role.
    pub fn handles_refdata(self) -> bool {
        matches!(self, PortRole::Refdata | PortRole::Combined)
    }
    /// Whether a processor should handle market-data (quote/trade/etc.) messages on this role.
    pub fn handles_mktdata(self) -> bool {
        matches!(self, PortRole::Mktdata | PortRole::Combined)
    }
    /// A stable, low-cardinality label for the metrics `role` dimension.
    fn label(self) -> &'static str {
        match self {
            PortRole::Mktdata => "mktdata",
            PortRole::Refdata => "refdata",
            PortRole::Snapshot => "snapshot",
            PortRole::Combined => "combined",
        }
    }
}

/// Per-datagram context handed to a [`DatagramProcessor`]: the shared sinks plus the receive
/// timestamps and which port role the datagram arrived on. Borrowed for the duration of one
/// `on_datagram` call so the processor only needs to hold its own protocol state.
pub struct DatagramCtx<'a> {
    /// `&'static` so the dedup key `(venue, instrument_id)` is allocation-free on the hot path; the
    /// venue ultimately comes from the `&'static` `FEEDS` registry.
    pub venue: &'static str,
    /// The instrument **universe** this receiver's row carries (`Feed::category`), passed straight
    /// through to the arbiter on every emit. Carried here rather than derived from the message
    /// because it is a property of the row, and rows sharing a venue can carry universes that
    /// mirror nothing: without it the arbiter's tape gate elects one path across both and drops the
    /// other universe's prints for good.
    pub category: &'static str,
    /// The shared pre-broadcast arbiter every ingest input emits through (dedup + fan-out).
    pub arbiter: &'a SharedArbiter,
    pub instruments: &'a InstrumentSnapshot,
    /// Kernel `SCM_TIMESTAMPNS` RX timestamp (CLOCK_REALTIME), or 0 if unavailable.
    pub kernel_rx_ts_ns: u64,
    /// User-space wall clock sampled right after the recv syscall returned.
    pub recv_ts_ns: u64,
    /// Which port this datagram arrived on.
    pub role: PortRole,
    /// Source IP address of the datagram — the publisher identity. Independent publishers mirror one feed
    /// onto the same group (sharing `channel_id`), so per-publisher state (sequence tracking, MBO
    /// books) keys on this rather than the port.
    pub publisher: IpAddr,
    /// This row's [`Feed::mirror_offset`], carried per datagram so a processor can canonicalize a
    /// wire channel id for consumer-facing identity without reaching back into the registry.
    /// `None` for every row with no declared mirror.
    pub mirror_offset: Option<u8>,
    /// This row's declared [`Feed::source_id`], if any. Checked against every emitted message's
    /// wire Source ID, because the declaration is a claim about a machine outside this process and
    /// nothing else would notice it being wrong (see [`note_source_id_mismatch`]).
    pub declared_source_id: Option<u16>,
    /// Whether this receiver's row derives a port per channel ([`FeedPublisher::channel`] is
    /// `Some`). Its prints are then tape-gated per channel, the grain the reconciler elects this
    /// receiver's tape ownership at (`reconcile::Universe`); see `Arbiter::emit_scoped`.
    pub per_channel: bool,
    /// Built by [`DatagramProcessor::on_tick`] with no datagram behind it: what it emits is no
    /// evidence its path is alive.
    pub synthesized: bool,
}

impl DatagramCtx<'_> {
    /// Canonicalize a wire channel id for **consumer-facing identity** — the catalog, history, the
    /// book authority's `MarketKey`, and the emitted `channel` field itself. A mirror publisher
    /// (`mirror_offset` set) stamps the same market's datagrams at `N + offset`; subtracting it here
    /// is what makes that one market rather than two.
    ///
    /// **Never call this for producer-side state** (book keys, sequence trackers, reset counts,
    /// snapshot cycles) — those must stay keyed on the raw wire channel id, because the two paths
    /// are independently sequenced and collapsing that corrupts book recovery.
    pub fn canonical_channel(&self, wire_channel: u8) -> u8 {
        match self.mirror_offset {
            Some(offset) if wire_channel >= offset => wire_channel - offset,
            _ => wire_channel,
        }
    }

    /// Emit a normalized message through the shared arbiter, tagged with this datagram's edge
    /// publisher so the quote floor can race it against the other sources for the tick's leadership.
    /// The brief critical section is the arbiter's admit-decision-plus-send.
    ///
    /// Also records the message's own (wire-resolved) venue as one this feed row has revealed data
    /// under (see [`record_revealed`]), so a later `status` for this row names what its receivers
    /// actually emit rather than the row's static `venue`. This runs before the arbiter's own
    /// admit decision, so a copy the arbiter goes on to drop as a cross-publisher duplicate still
    /// counts as revealed — deliberate: revealing records what this row's wire decoded and
    /// attempted to emit, a Source-ID fact, independent of whether the arbiter's dedup floor
    /// later broadcasts that particular copy.
    pub fn emit(&self, msg: FeedMessage) {
        let wire_id = msg.source_id();
        if let Some(declared) = self.declared_source_id {
            if wire_id != declared {
                note_source_id_mismatch(self.venue, self.category, declared, wire_id);
            }
        }
        record_revealed(self.venue, wire_id);
        lock(self.arbiter).emit_scoped(
            msg,
            Transport::Edge(self.publisher),
            self.category,
            self.per_channel,
            self.synthesized,
        );
    }
}

/// Wire venues actually emitted under each feed row's static `venue`, tracked from every
/// [`DatagramCtx::emit`]. `FeedStatus` (built in [`emit_status`]) must report under what consumers'
/// quotes/trades actually carry — a publisher's wire `Source ID` can resolve
/// (`ingest::sources::source_label`) to a different registry name than `venue`, the static identity
/// of the row this receiver was configured from (see the module doc and `ingest::sources`).
///
/// Scoped to the row `venue` — the same granularity `FeedHealth`'s own up/down aggregate already
/// uses — rather than the finer per-receiver `ReceiverKey`, because `DatagramCtx` carries no `kind`/port
/// and is a fixed contract with `processor.rs`'s `DatagramProcessor` implementations (not this fix's to
/// change). This is not a loss of precision where it matters: `emit_status` only ever fires from
/// `FeedHealth::with_edge` on a genuine aggregate flip (the whole point of that gate — see
/// `health.rs`), so whichever receiver(s) of this row caused the flip are exactly the ones whose
/// revealed venues belong in that flip's message. `emit_status` additionally never speaks for a
/// revealed venue that owns its own `FEEDS` row (see there) — this map only records candidates.
///
/// A process-wide static rather than a `DatagramCtx`/`ReceiverRegistration` field for the same reason:
/// `DatagramCtx`'s field set is fixed. The outer key space (row venues) is the small, fixed `FEEDS`
/// registry, never wire-controlled; the inner sets hold only registry-resolved labels (see
/// `record_revealed`), so the whole map is bounded by the registry, never by wire input.
///
/// A `BTreeSet` inner value (not `HashSet`) so [`revealed_venues_for`]'s iteration order — and so
/// the order `emit_status` sends multiple `FeedStatus` messages on a multi-venue edge — is
/// deterministic rather than hash-order-dependent.
type RevealedVenueMap = RwLock<HashMap<&'static str, BTreeSet<u16>>>;
static REVEALED_VENUES: OnceLock<RevealedVenueMap> = OnceLock::new();

thread_local! {
    /// Per-OS-thread mirror of [`REVEALED_VENUES`], so `record_revealed` can skip the global lock
    /// entirely once this thread has already recorded a `(venue, wire_venue)` pair. A receiver task
    /// normally keeps running on the same worker thread across polls, so in steady state this makes
    /// the hot path (every emitted message) fully lock-free; the rare cross-thread migration (or a
    /// second receiver task sharing the worker) just falls through to the global map once per new
    /// thread, not once per message. A plain (unsynchronized) cell is correct here because each OS
    /// thread only ever touches its own copy.
    static LOCAL_REVEALED: RefCell<HashMap<&'static str, HashSet<u16>>> =
        RefCell::new(HashMap::new());
}

/// Record that feed row `venue` has emitted data under wire `source_id`, unless the registry assigns
/// that ID no name. The wire is explicitly unauthenticated and this map never decays, so recording an
/// unassigned ID would let one forged burst permanently seed phantom sources that every later edge
/// for this row would then emit a `status` for. Lock-free in the steady state; see
/// [`LOCAL_REVEALED`].
fn record_revealed(venue: &'static str, source_id: u16) {
    let already_known = LOCAL_REVEALED.with(|local| {
        local
            .borrow()
            .get(venue)
            .is_some_and(|set| set.contains(&source_id))
    });
    if already_known {
        return; // fully lock-free fast path: the steady-state common case
    }
    if sources::source_name(source_id).is_none() {
        return; // not an assigned ID: never recorded (see the doc above)
    }
    let map = REVEALED_VENUES.get_or_init(|| RwLock::new(HashMap::new()));
    if !map
        .read()
        .unwrap_or_else(|e| e.into_inner())
        .get(venue)
        .is_some_and(|set| set.contains(&source_id))
    {
        map.write()
            .unwrap_or_else(|e| e.into_inner())
            .entry(venue)
            .or_default()
            .insert(source_id);
    }
    LOCAL_REVEALED.with(|local| {
        local
            .borrow_mut()
            .entry(venue)
            .or_default()
            .insert(source_id);
    });
}

/// The Source IDs recorded so far for feed row `venue` (see [`record_revealed`]), or an empty set
/// if this row's receivers have not emitted any data yet.
pub(crate) fn revealed_ids_for(venue: &str) -> BTreeSet<u16> {
    let map = REVEALED_VENUES.get_or_init(|| RwLock::new(HashMap::new()));
    map.read()
        .unwrap_or_else(|e| e.into_inner())
        .get(venue)
        .cloned()
        .unwrap_or_default()
}

/// Cap on distinct `(venue, category, wire Source ID)` mismatches warned about. The wire ID is
/// unauthenticated, so a forged flood must not grow the warn-once set without bound; past the cap
/// the counter still counts.
const MAX_SOURCE_ID_MISMATCH_WARNINGS: usize = 64;

/// `(row venue, row category, wire Source ID)` of one warned-about mismatch.
type MismatchKey = (&'static str, &'static str, u16);

/// A row declared `declared` and its traffic stamped `wire`. The declared ID is as much a claim
/// about a publisher as a port is, and it fails just as silently: the row never emits a wire
/// `status` (its ID is never revealed), `/v1/status` reports it under the declared ID, and its
/// products carry the wire ID and read another engine's health. Counted on every such message
/// (`dz_source_id_mismatch_total{venue,category}`) and warned about once per wire ID.
fn note_source_id_mismatch(venue: &'static str, category: &'static str, declared: u16, wire: u16) {
    metrics()
        .source_id_mismatch
        .with_label_values(&[venue, category])
        .inc();
    static WARNED: OnceLock<Mutex<HashSet<MismatchKey>>> = OnceLock::new();
    let mut warned = WARNED
        .get_or_init(|| Mutex::new(HashSet::new()))
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    if warned.len() < MAX_SOURCE_ID_MISMATCH_WARNINGS && warned.insert((venue, category, wire)) {
        warn!(
            venue,
            category,
            declared,
            wire,
            "feed row declares one Source ID but its traffic stamps another; its health and \
             status are reported under the declared ID"
        );
    }
}

/// Which `(name, source_id)` pairs a status for row `venue` speaks for: every revealed ID, except
/// one whose name is another row's own venue (that row reports itself).
///
/// A row that declares its Source ID (`declared`) speaks for that ID alone. `revealed_ids_for` is
/// keyed by the row's *name*, so two engines under one name share one revealed set, and without
/// this the perp receiver's edge would announce a `status` for the spot engine's ID as well. The
/// converse holds too: a row that declares none skips every ID some row declares (`claimed`), since
/// that row reports it — otherwise an undeclared sibling's edge (a document that declares the ID on
/// one row of a name but not another) would declare that engine down, or mask its outage.
///
/// `claimed` deliberately counts a declaration on **any** row of the document, running or not. So
/// when the declaring row is not running (unsubscribed, filtered out) and an undeclared row carries
/// that ID's traffic, the ID gets no wire `status` at all. That is intended, and is the same
/// registry-first rule `FeedHealth::source_up` follows: an ID's health belongs to the row that
/// declares it, and borrowing a sibling's would report an engine nobody is ingesting. Do not narrow
/// it to running rows.
fn status_targets(
    venue: &str,
    declared: Option<u16>,
    ids: &BTreeSet<u16>,
    label: impl Fn(u16) -> &'static str,
    owns_row: impl Fn(&str) -> bool,
    claimed: impl Fn(u16) -> bool,
) -> Vec<(&'static str, u16)> {
    ids.iter()
        .filter(|&&id| match declared {
            Some(d) => d == id,
            None => !claimed(id),
        })
        .map(|&id| (label(id), id))
        .filter(|(name, _)| *name == venue || !owns_row(name))
        .collect()
}

/// Protocol-specific datagram handling. Implementors own their decode (they know their datagram magic
/// and message set) and their persistent state (reference-data state machine, sequence trackers,
/// book state, warn-once flags), and emit normalized `FeedMessage`s via `ctx.emit`.
pub trait DatagramProcessor {
    /// Decode and handle one received datagram. Errors are the processor's own concern (it logs
    /// and drops); the driver only deals with socket/transport errors.
    fn on_datagram(&mut self, buf: &[u8], ctx: &DatagramCtx);

    /// Called when no datagram has arrived on any of the receiver's ports for [`TICK_INTERVAL`], so
    /// time-driven work (the MBP boundary fallback) still runs on a silent block.
    fn on_tick(&mut self, _ctx: &TickCtx) {}
}

/// The longest the receive loop waits without calling [`DatagramProcessor::on_tick`]: the MBP
/// boundary fallback's own timeout, so a dead channel closes its open events at most one interval
/// late.
pub(crate) const TICK_INTERVAL: Duration =
    Duration::from_nanos(crate::ingest::processor::BOUNDARY_TIMEOUT_NS);

/// How long one receive waits: the watchdog's remaining idle time, capped at [`TICK_INTERVAL`].
fn recv_deadline(remaining: Duration) -> Duration {
    remaining.min(TICK_INTERVAL)
}

/// What [`DatagramProcessor::on_tick`] gets: the receiver's shared sinks and the host clock, with no
/// datagram behind it.
pub struct TickCtx<'a> {
    pub venue: &'static str,
    pub category: &'static str,
    pub arbiter: &'a SharedArbiter,
    pub instruments: &'a InstrumentSnapshot,
    pub now_ns: u64,
    pub mirror_offset: Option<u8>,
    pub declared_source_id: Option<u16>,
    pub per_channel: bool,
}

/// The `source_id` label value of `dz_feed_up`/`dz_feed_stale_ms`: the row's declared ID, or empty
/// for a row that declares none (the name-level aggregate).
fn source_id_label(status: StatusKey) -> String {
    status.1.map(|id| id.to_string()).unwrap_or_default()
}

/// Materialize the feed-health gauges for `venue` in their at-rest state at receiver setup, so a
/// venue healthy from boot still exposes a `dz_feed_up{venue}` series (without this the children
/// are created only on the first down/ok edge, making the headline `dz_feed_up == 0` alert
/// un-fireable). Reads the shared aggregate rather than asserting 1, so a depth-only receiver
/// starting while the venue's quote publishers are all down does not paper over that. `stale_ms` is
/// left alone in that case — zeroing it would publish the contradictory pair `feed_up=0,
/// stale_ms=0`.
fn init_feed_health(health: &FeedHealth, status: StatusKey) {
    let up = health.status_up(status);
    let m = metrics();
    let labels = [status.0, &source_id_label(status)];
    m.feed_up.with_label_values(&labels).set(i64::from(up));
    if up {
        m.feed_stale_ms.with_label_values(&labels).set(0);
    }
}

/// Ties one receiver's [`FeedHealth`] entry and its `dz_receiver_up` gauge to the task's lifetime.
///
/// Dropped on **every** exit path — a reconciler `abort()` (which drops the future only after the
/// in-flight poll returns, so this cannot race a late [`Self::set`]), a panic, or a bind error — so
/// a stopped receiver never pins its venue up with nothing serving it, and never leaves a dead
/// publisher reading `dz_receiver_up == 1`. Doing it here rather than in the reconciler is what
/// makes the ordering safe: an external `abort()` + `deregister()` pair can be overtaken by the
/// still-running task's own liveness write.
struct ReceiverRegistration {
    health: SharedFeedHealth,
    arbiter: SharedArbiter,
    key: ReceiverKey,
    /// The key this receiver's `status` edges report under (see `health::StatusKey`).
    status: StatusKey,
    up_gauge: prometheus::IntGauge,
    /// Source IP addresses this receiver has carried, so their book standing and Source ID paths go
    /// with it. Only the book kinds produce either, and a publisher host uses one IP, so this stays
    /// tiny.
    publishers: Vec<IpAddr>,
}

impl ReceiverRegistration {
    fn new(
        health: SharedFeedHealth,
        arbiter: SharedArbiter,
        key: ReceiverKey,
        source_id: Option<u16>,
        up_gauge: prometheus::IntGauge,
    ) -> Self {
        up_gauge.set(1);
        let status = (key.0, source_id);
        health.register(key, source_id, |up| emit_status(&arbiter, status, up, 0));
        Self {
            health,
            arbiter,
            key,
            status,
            up_gauge,
            publishers: Vec::new(),
        }
    }

    /// Note a publisher whose order-level books this receiver is feeding. Bounded like the processors'
    /// own per-publisher state, oldest evicted first: the source IP address is spoofable, and refusing new
    /// at the cap would let 256 forged datagrams stop a real publisher's standing being released on
    /// exit — the wedge this exists to close.
    fn note_publisher(&mut self, publisher: IpAddr) {
        if !matches!(
            self.key.2,
            FeedKind::MarketByOrder | FeedKind::MarketByPrice
        ) || self.publishers.contains(&publisher)
        {
            return;
        }
        if self.publishers.len() >= MAX_PUBLISHERS {
            self.publishers.remove(0);
        }
        self.publishers.push(publisher);
    }

    /// Record this receiver's liveness. The venue-level `status` fires only when the **venue**
    /// aggregate flips, and is published inside `FeedHealth`'s lock so two receivers crossing
    /// opposite edges concurrently can't publish out of order.
    fn set(&self, up: bool, stale_ms: u64) {
        self.up_gauge.set(i64::from(up));
        let (status, arbiter) = (self.status, &self.arbiter);
        self.health.set(self.key, up, |status_up| {
            emit_status(arbiter, status, status_up, stale_ms)
        });
    }
}

impl Drop for ReceiverRegistration {
    fn drop(&mut self) {
        self.up_gauge.set(0);
        let (status, arbiter) = (self.status, &self.arbiter);
        if !self.publishers.is_empty() {
            let mut a = lock(arbiter);
            for &ip in &self.publishers {
                if self.key.2 == FeedKind::MarketByOrder {
                    a.forget_publisher_books(self.key.1, Transport::Edge(ip));
                } else {
                    a.forget_publisher_sources(self.key.1, Transport::Edge(ip));
                }
            }
        }
        self.health.deregister(self.key, |status_up| {
            emit_status(arbiter, status, status_up, 0)
        });
    }
}

/// Broadcast a venue-level feed-health transition (PROTOCOL.md `status`): `"down"` when every one of
/// the venue's quote publishers has gone silent past `IDLE_REJOIN`, `"ok"` when one recovers.
/// Consumers gray out / restore the upstream source on these. Best-effort (ignored if no subscriber is
/// connected). Public for ingest drivers outside `drive`; call it only from a [`FeedHealth`]
/// `on_edge` callback, so each transition is published under the health lock, in aggregate order.
/// It requires `feeds::init`, and broadcasts only for venues revealed through [`DatagramCtx::emit`].
/// It takes the arbiter lock, so never call a [`FeedHealth`] method while holding it.
/// `stale_ms` is only meaningful on a `down` edge.
///
/// `venue` here is the feed **row's** static identity — used only for the health-map lookup above it
/// and the `dz_feed_up`/`dz_feed_stale_ms` gauges, which stay keyed on the row's `StatusKey` (an
/// operational aggregate wired to the registry, not the wire naming this fixes). The **wire** `status`
/// message is
/// different: it must name what this row's receivers have actually emitted quotes/trades under, since
/// a publisher's wire Source ID can resolve to a different registry name than the row (see
/// `record_revealed`). A row that has revealed no venue yet emits no `status` at all here — a receiver
/// that has produced no data has nothing to declare an outage on.
///
/// A revealed venue that is itself the static `venue` of a **different** `FEEDS` row is skipped: that
/// venue owns its own rows and its own independent `FeedHealth` aggregate, and reports itself through
/// its own `emit_status` calls. Without this, a superset group whose publisher(s) also mirror another
/// registered venue's Source ID onto this row (`feeds.rs` documents exactly this for a superset
/// group's Source-ID-3 traffic) would make this row speak for that other venue too — on this row's `down` edge
/// wrongly declaring the other venue down while its own rows still stream, and on this row's `ok` edge
/// worse, silently overwriting a genuine `down` the other venue's own aggregate just published.
///
/// `status` is the row's [`StatusKey`]: a row that declares its Source ID reports that ID alone,
/// and its gauges carry it as the `source_id` label (see `status_targets`).
pub fn emit_status(arbiter: &SharedArbiter, status: StatusKey, up: bool, stale_ms: u64) {
    let venue = status.0;
    let state = if up { "ok" } else { "down" };
    let stale_ms = if up { 0 } else { stale_ms };
    // Mirror the transition into the feed-health gauges (cheap; only fires on a down/ok edge).
    let labels = [venue, &source_id_label(status)];
    metrics()
        .feed_up
        .with_label_values(&labels)
        .set(i64::from(up));
    metrics()
        .feed_stale_ms
        .with_label_values(&labels)
        .set(stale_ms as i64);
    let targets = status_targets(
        venue,
        status.1,
        &revealed_ids_for(venue),
        sources::source_label,
        |name| feeds().iter().any(|f| f.venue == name),
        |id| feeds().iter().any(|f| f.source_id == Some(id)),
    );
    for (name, source_id) in targets {
        let wire_venue = crate::model::venue_arc(name);
        // Status carries no business identity to dedup, so it goes straight to the broadcast sender
        // (the backbone carries `Arc<FeedMessage>`). Only fires on a down/ok edge, so the allocation
        // here is off the per-message hot path.
        let _ = lock(arbiter)
            .sender()
            .send(Arc::new(FeedMessage::Status(FeedStatus {
                venue: wire_venue.clone(),
                source_name: wire_venue,
                source_id,
                state: state.to_string(),
                stale_ms,
                ts_ns: now_ns(),
            })));
    }
}

/// Receive one datagram, returning `(len, kernel_rx_ns, user_recv_ns)`.
///
/// `kernel_rx_ns` is the `SCM_TIMESTAMPNS` kernel software RX timestamp (CLOCK_REALTIME,
/// taken in the driver softirq before user-space), or 0 if the kernel did not attach one.
/// `user_recv_ns` is the wall clock sampled right after the syscall returns - the
/// user-space arrival, kept so the kernel-vs-userspace jitter can be quantified.
#[cfg(any(target_os = "linux", target_os = "android"))]
async fn recv_with_ts(sock: &TsSocket, buf: &mut [u8]) -> Result<(usize, u64, u64, IpAddr)> {
    loop {
        sock.readable().await?;
        let res = sock.try_io(tokio::io::Interest::READABLE, || {
            let fd = sock.as_raw_fd();
            let mut iov = [std::io::IoSliceMut::new(buf)];
            let mut cmsg = nix::cmsg_space!(nix::sys::time::TimeSpec);
            let r = recvmsg::<SockaddrStorage>(fd, &mut iov, Some(&mut cmsg), MsgFlags::empty())
                .map_err(std::io::Error::from)?;
            let kernel_ns = kernel_rx_ns(&r);
            let src = datagram_src_ip(r.address);
            Ok((r.bytes, kernel_ns, src))
        });
        match res {
            Ok((n, kernel_ns, src)) => return Ok((n, kernel_ns, now_ns(), src)),
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => continue,
            Err(e) => return Err(e.into()),
        }
    }
}

/// Without `SO_TIMESTAMPNS` (Linux and Android only) there is never a kernel timestamp.
#[cfg(not(any(target_os = "linux", target_os = "android")))]
async fn recv_with_ts(sock: &TsSocket, buf: &mut [u8]) -> Result<(usize, u64, u64, IpAddr)> {
    let (n, src) = sock.recv_from(buf).await?;
    Ok((n, 0, now_ns(), src.ip()))
}

/// The `SCM_TIMESTAMPNS` timestamp `recvmsg` attached, or 0 if none.
#[cfg(any(target_os = "linux", target_os = "android"))]
fn kernel_rx_ns(r: &RecvMsg<'_, '_, SockaddrStorage>) -> u64 {
    let mut kernel_ns = 0u64;
    if let Ok(cmsgs) = r.cmsgs() {
        for c in cmsgs {
            if let ControlMessageOwned::ScmTimestampns(ts) = c {
                kernel_ns = (ts.tv_sec() as u64) * 1_000_000_000 + ts.tv_nsec() as u64;
            }
        }
    }
    kernel_ns
}

/// The source IP address of a received datagram (its `recvmsg` source address), used to demultiplex
/// independent publishers that mirror one feed onto the same multicast group. Falls back to
/// `0.0.0.0` if the kernel attached no source address.
#[cfg(any(target_os = "linux", target_os = "android"))]
fn datagram_src_ip(addr: Option<SockaddrStorage>) -> IpAddr {
    addr.and_then(|a| a.as_sockaddr_in().map(|s| IpAddr::V4(s.ip())))
        .unwrap_or(IpAddr::V4(Ipv4Addr::UNSPECIFIED))
}

/// Resolve an interface name (e.g. "doublezero1") to its IPv4 address via `ip`, without logging.
/// If `iface` already parses as an IPv4 address it is used directly. Returns `None` when the
/// interface does not exist yet or has no IPv4 (so the caller can wait/retry).
pub fn try_resolve_interface_ip(iface: &str) -> Option<Ipv4Addr> {
    if let Ok(ip) = iface.parse::<Ipv4Addr>() {
        return Some(ip);
    }
    let output = std::process::Command::new("ip")
        .args(["-4", "-o", "addr", "show", iface])
        .output()
        .ok()?;
    let stdout = std::str::from_utf8(&output.stdout).ok()?;
    for part in stdout.split_whitespace() {
        if let Some(ip_str) = part.split('/').next() {
            if let Ok(ip) = ip_str.parse::<Ipv4Addr>() {
                return Some(ip);
            }
        }
    }
    None
}

/// Wait until the configured interface has an IPv4, then return it. Polls every [`IFACE_POLL`],
/// logging once a second while it waits, so a multicast join always happens on the right
/// interface (e.g. `doublezero1`) rather than racing the tunnel coming up and falling back to the
/// default interface. After `max_wait` it gives up and returns `0.0.0.0` (join on the default
/// interface) so a genuinely-misconfigured interface degrades rather than hanging forever.
// `pub` so the shred forwarder (`crate::shred`) joins on the same interface with identical
// tunnel-up race handling instead of re-deriving it.
pub async fn wait_for_interface_ip(iface: &str, max_wait: Duration) -> Ipv4Addr {
    if let Some(ip) = try_resolve_interface_ip(iface) {
        return ip;
    }
    info!(%iface, "interface has no IPv4 yet; waiting before joining multicast");
    let started = std::time::Instant::now();
    let mut last_log = started;
    loop {
        tokio::time::sleep(IFACE_POLL).await;
        if let Some(ip) = try_resolve_interface_ip(iface) {
            info!(%iface, %ip, waited_ms = started.elapsed().as_millis() as u64,
                  "interface is up; joining multicast");
            return ip;
        }
        if started.elapsed() >= max_wait {
            warn!(%iface, waited_s = max_wait.as_secs(),
                  "interface still has no IPv4 after waiting; joining on 0.0.0.0 (default interface)");
            return Ipv4Addr::UNSPECIFIED;
        }
        if last_log.elapsed() >= Duration::from_secs(1) {
            last_log = std::time::Instant::now();
            info!(%iface, waited_s = started.elapsed().as_secs(), "still waiting for interface");
        }
    }
}

/// Join a UDP multicast group and return an async socket bound to `port`.
///
/// `pub` so the shred forwarder (`crate::shred`) reuses the exact bind semantics — crucially the
/// bind-to-GROUP (not INADDR_ANY) behavior documented below, which matters identically there:
/// all `edge-solana-*` groups share port 7733 and differ only by group.
pub fn bind_multicast(
    group: Ipv4Addr,
    port: u16,
    iface_ip: Ipv4Addr,
    recv_buf: usize,
) -> Result<TsSocket> {
    let socket = Socket::new(Domain::IPV4, Type::DGRAM, Some(Protocol::UDP))
        .context("creating UDP socket")?;
    socket.set_reuse_address(true)?;
    #[cfg(unix)]
    socket.set_reuse_port(true)?;

    // Bind to the multicast GROUP address (not INADDR_ANY): feeds share the mktdata/refdata
    // ports and differ only by group, so an INADDR_ANY bind puts every feed's sockets in one
    // SO_REUSEPORT set on the same port. The kernel then reuseport-hashes a group's datagrams
    // to ANY socket in that set regardless of which group each joined, so one venue's quotes
    // leak into another's receiver and get mislabeled. Binding to the group address makes the
    // kernel deliver only that group's datagrams to this socket, keeping feeds isolated.
    let bind_addr = SocketAddrV4::new(group, port);
    socket
        .bind(&bind_addr.into())
        .with_context(|| format!("binding to {group}:{port}"))?;
    socket
        .join_multicast_v4(&group, &iface_ip)
        .with_context(|| format!("join_multicast_v4 {group} on {iface_ip}"))?;
    socket
        .set_recv_buffer_size(recv_buf)
        .context("setting SO_RCVBUF")?;
    socket.set_nonblocking(true)?;

    let std_sock: std::net::UdpSocket = socket.into();
    // Kernel software RX timestamps (SCM_TIMESTAMPNS). Best-effort: if the option is not
    // supported the bridge still works, falling back to the user-space recv timestamp.
    #[cfg(any(target_os = "linux", target_os = "android"))]
    if let Err(e) = setsockopt(&std_sock, ReceiveTimestampns, &true) {
        warn!("SO_TIMESTAMPNS unavailable on port {port}: {e}; using user-space recv ts only");
    }
    Ok(UdpSocket::from_std(std_sock)?)
}

/// Outcome of checking a datagram's header against the per-channel sequence tracker.
///
/// Mirrors the edge-feed-spec datagram-header semantics: the Sequence Number is "monotonically
/// increasing per channel ... Resets to 0 when `Reset Count` changes", and "Subscribers detect a
/// reset by comparing [`Reset Count`] against their last-seen value". Everything but
/// [`Stale`](SeqCheck::Stale) is processed, except that top-of-book also drops a
/// [`Duplicate`](SeqCheck::Duplicate).
///
/// We deliberately do *not* flag forward gaps: on the live feed the publisher's channel-0
/// sequence is effectively global/multiplexed across venues and groups, so any single multicast
/// group sees only a sparse slice of it - a "gap" per group is expected, not packet loss. Only a
/// *lower* sequence on the same group (a reorder/replay) is actionable.
#[derive(Debug, PartialEq, Eq)]
pub enum SeqCheck {
    /// First datagram seen on this channel.
    First,
    /// Sequence above the last seen within the era. Accepted.
    Ok,
    /// Sequence equal to the last seen within the era: that datagram redelivered, since a publisher
    /// numbers every datagram.
    Duplicate,
    /// `Reset Count` changed: the publisher reset the channel and the sequence restarts. Accepted.
    Reset,
    /// Sequence below the last seen within the same reset era - a reordered or duplicated
    /// datagram carrying a now-superseded update. Dropped, so an old message never overwrites
    /// a fresher one.
    Stale,
    /// An advance past [`MAX_SEQ_ADVANCE`] on a bounded tracker. Accepted, but the anchor stays, so
    /// one forged high sequence cannot make the channel's real datagrams read as stale.
    Bounded,
    /// A run of advances past the bound has lasted [`SEQ_RESEAT_NS`]: the anchor re-seats to this
    /// datagram's sequence. Accepted.
    Reseat,
}

/// The furthest one datagram may move a bounded tracker's anchor. Real losses are one or two
/// datagrams an event; a longer outage re-seats through [`SEQ_RESEAT_NS`].
pub(crate) const MAX_SEQ_ADVANCE: u64 = 1_024;

/// How long a run of advances past the bound must last before a bounded tracker re-seats. A run is
/// consecutive such datagrams each within [`MAX_SEQ_ADVANCE`] of the one before, with no in-bound
/// datagram between, so an outlier restarts it rather than becoming the anchor. ⚠️ This does not
/// cover a channel quiet for that long: two consistent far-ahead datagrams that far apart re-seat
/// it, and every real datagram after them is `Stale` until `Reset Count` changes.
pub(crate) const SEQ_RESEAT_NS: u64 = 5_000_000_000;

#[derive(Clone, Copy)]
struct SeqAnchor {
    reset_count: u8,
    sequence: u64,
    /// When the current run of out-of-bound advances began, and its latest sequence.
    bounded: Option<(u64, u64)>,
}

/// Per-`channel_id` datagram-sequence state for gap detection and stale-datagram rejection on the
/// market-data feed, implementing the edge-feed-spec sequence/reset contract (see [`SeqCheck`]).
#[derive(Default)]
pub struct SeqTracker {
    last: HashMap<u8, SeqAnchor>,
    /// Whether an advance is bounded by [`MAX_SEQ_ADVANCE`]. Off where the sequence is not per
    /// channel: a counter shared across groups jumps routinely.
    bounded: bool,
}

impl SeqTracker {
    /// Classify a datagram and advance the tracker. A reset (`reset_count` differs from the
    /// last-seen value, per spec) re-anchors to this datagram's sequence; otherwise the sequence
    /// is compared within the era. The tracker is only advanced for accepted datagrams, so a
    /// dropped stale datagram leaves the anchor on the freshest sequence.
    /// Forget one channel's anchor, so the next datagram on it re-anchors (`SeqCheck::First`).
    /// For the callers whose own state for that channel is gone — a publisher era change, a
    /// session end — where keeping an anchor from the previous era can only refuse the new one.
    pub fn forget_channel(&mut self, channel_id: u8) {
        self.last.remove(&channel_id);
    }

    /// A tracker whose anchor moves at most [`MAX_SEQ_ADVANCE`] per datagram.
    pub fn bounded() -> Self {
        Self {
            bounded: true,
            ..Self::default()
        }
    }

    /// `now_ns` is a monotonic clock, read only by a bounded tracker's re-seat.
    pub fn check(
        &mut self,
        channel_id: u8,
        reset_count: u8,
        sequence: u64,
        now_ns: u64,
    ) -> SeqCheck {
        let anchor = |sequence| SeqAnchor {
            reset_count,
            sequence,
            bounded: None,
        };
        let Some(entry) = self.last.get_mut(&channel_id) else {
            self.last.insert(channel_id, anchor(sequence));
            return SeqCheck::First;
        };
        if reset_count != entry.reset_count {
            *entry = anchor(sequence);
            return SeqCheck::Reset;
        }
        if sequence < entry.sequence {
            return SeqCheck::Stale; // do not advance: keep the anchor on the freshest sequence
        }
        if !self.bounded || sequence - entry.sequence <= MAX_SEQ_ADVANCE {
            let duplicate = sequence == entry.sequence;
            *entry = anchor(sequence);
            return if duplicate {
                SeqCheck::Duplicate
            } else {
                SeqCheck::Ok
            };
        }
        let since = match entry.bounded {
            Some((since, latest)) if sequence.abs_diff(latest) <= MAX_SEQ_ADVANCE => since,
            _ => now_ns,
        };
        if now_ns.saturating_sub(since) >= SEQ_RESEAT_NS {
            *entry = anchor(sequence);
            return SeqCheck::Reseat;
        }
        entry.bounded = Some((since, sequence));
        SeqCheck::Bounded
    }
}

/// A bound multicast socket together with its receive buffer and the role it plays.
struct Channel {
    role: PortRole,
    sock: TsSocket,
    buf: Vec<u8>,
    /// Pre-resolved `dz_datagrams_received_total{venue, role}` child, so the hot path increments
    /// without a per-datagram label lookup.
    dgrams: prometheus::IntCounter,
}

/// Await the next datagram across all of a feed's sockets concurrently. Returns the role it
/// arrived on, the channel index (so the caller can read that channel's buffer), the length, and
/// the kernel/user-space RX timestamps. All in-flight borrows on `channels` are released by the
/// time this returns, so the caller can index `channels[idx].buf`.
async fn recv_any(channels: &mut [Channel]) -> Result<(PortRole, usize, usize, u64, u64, IpAddr)> {
    // A feed binds 1, 2 or 3 ports (see `FeedPorts`). Match on that fixed shape and race the sockets
    // with a biased `select!` over disjoint slice bindings — no per-datagram `Box`/`Vec` allocation on
    // the hot receive loop (the old `select_all` collected a fresh `Vec<Box<dyn Future>>` every call).
    // Each `recv_with_ts` future is cancellation-safe, so the losers are dropped without consuming a
    // datagram. Fields of one `&mut Channel` are borrowed disjointly (`&sock` + `&mut buf`).
    match channels {
        [c0] => {
            let (n, k, r, s) = recv_with_ts(&c0.sock, &mut c0.buf).await?;
            Ok((c0.role, 0, n, k, r, s))
        }
        [c0, c1] => {
            tokio::select! {
                res = recv_with_ts(&c0.sock, &mut c0.buf) => { let (n, k, r, s) = res?; Ok((c0.role, 0, n, k, r, s)) }
                res = recv_with_ts(&c1.sock, &mut c1.buf) => { let (n, k, r, s) = res?; Ok((c1.role, 1, n, k, r, s)) }
            }
        }
        [c0, c1, c2] => {
            tokio::select! {
                res = recv_with_ts(&c0.sock, &mut c0.buf) => { let (n, k, r, s) = res?; Ok((c0.role, 0, n, k, r, s)) }
                res = recv_with_ts(&c1.sock, &mut c1.buf) => { let (n, k, r, s) = res?; Ok((c1.role, 1, n, k, r, s)) }
                res = recv_with_ts(&c2.sock, &mut c2.buf) => { let (n, k, r, s) = res?; Ok((c2.role, 2, n, k, r, s)) }
            }
        }
        _ => unreachable!("a feed binds 1..=3 ports"),
    }
}

/// The shared receive loop for one feed, generic over its [`DatagramProcessor`]. Binds every port in
/// `ports` on `group`, then loops receiving datagrams and handing each to `processor`. The
/// [`IDLE_REJOIN`] watchdog tracks the **market-data** port only (reference/snapshot ports keep
/// ticking even when market data is wedged), and breaks back out to re-resolve the interface and
/// rebind - self-healing a join that landed on the wrong interface or a wedged socket.
#[allow(clippy::too_many_arguments)]
async fn drive<P: DatagramProcessor>(
    group: Ipv4Addr,
    ports: Vec<(PortRole, u16)>,
    iface: String,
    recv_buf: usize,
    venue: &'static str,
    category: &'static str,
    kind: FeedKind,
    publisher_port: u16,
    source_id: Option<u16>,
    per_channel: bool,
    arbiter: SharedArbiter,
    instruments: InstrumentSnapshot,
    health: SharedFeedHealth,
    mirror_offset: Option<u8>,
    mut processor: P,
) -> Result<()> {
    // This receiver's own liveness: true while its market-data multicast is considered down (silent
    // past IDLE_REJOIN). Persists across rejoins so the gauge/aggregate is touched only on the edge;
    // the venue-level `status` fires only when `health` reports the VENUE aggregate flipped.
    let mut down = false;
    // Escalating idle-rejoin interval. Lives outside the rejoin loop so it survives a rebind, and is
    // reset ONLY by market data actually arriving - resetting it on a successful bind would be a
    // no-op guard, since binding a dead port succeeds every time.
    let mut idle = IDLE_REJOIN;

    // Per-feed metric handles resolved once (venue is `&'static`); the per-channel datagram counter
    // is resolved per role at bind time below.
    let m = metrics();
    let kind_label = kind.label();
    // The `publisher` label/log value is the base port, rendered once here - never per datagram.
    let publisher_port_str = publisher_port.to_string();
    let publisher_name: &str = &publisher_port_str;
    // `category` is what keeps two rows of one kind on one base port apart — the two Binance
    // engines are both `BINANCE`/`tob`/`30001` — so without it they share (and overwrite) a series.
    let labels = [venue, category, kind_label, publisher_name];
    let bytes_ctr = m.datagram_bytes.with_label_values(&labels);
    let socket_errors = m.socket_errors.with_label_values(&labels);
    let idle_rejoin = m.idle_rejoin.with_label_values(&labels);
    // Registers this receiver in the shared health map and owns its `dz_receiver_up`; deregisters
    // both when this task ends for any reason (see `ReceiverRegistration`). Deferred until the
    // sockets actually bind: a receiver that can never bind (taken port, bad interface) would
    // otherwise register-then-drop on every reconciler respawn, publishing a `status` down/ok pair
    // per tick. A bind error is a known failure, not silence, so it stays out of the aggregate.
    let mut registration: Option<ReceiverRegistration> = None;
    // Create the feed-health gauge series up front, so a feed that never goes down still exposes
    // `dz_feed_up{venue}` (the venue-level down/ok edges flip it).
    init_feed_health(&health, (venue, source_id));

    'rejoin: loop {
        // Wait for the interface to acquire an IPv4 before joining, so we don't race the tunnel
        // coming up and fall back to the default interface.
        let iface_ip = wait_for_interface_ip(&iface, Duration::from_secs(60)).await;

        let mut channels: Vec<Channel> = Vec::with_capacity(ports.len());
        for &(role, port) in &ports {
            let sock = bind_multicast(group, port, iface_ip, recv_buf)?;
            channels.push(Channel {
                role,
                sock,
                buf: vec![0u8; 2048],
                dgrams: m.datagrams_received.with_label_values(&[
                    venue,
                    category,
                    kind_label,
                    publisher_name,
                    role.label(),
                ]),
            });
        }
        let reg = registration.get_or_insert_with(|| {
            ReceiverRegistration::new(
                health.clone(),
                arbiter.clone(),
                (venue, category, kind, publisher_port),
                source_id,
                m.receiver_up.with_label_values(&labels),
            )
        });
        info!(%group, ?ports, %iface, %iface_ip, recv_buf, venue, kind = kind_label,
              publisher = publisher_name, "DZ Edge multicast receiver bound");

        // Watchdog on the market-data feed specifically: rejoin when no market-data datagram has
        // arrived for IDLE_REJOIN, regardless of refdata/snapshot (which keep ticking even when
        // market data is wedged - the exact symptom of a join on the wrong interface).
        let mut last_mkt = std::time::Instant::now();
        loop {
            let remaining = idle.saturating_sub(last_mkt.elapsed());
            if remaining.is_zero() {
                warn!(%group, venue, kind = kind_label, publisher = publisher_name,
                      idle_s = idle.as_secs(),
                      "no market data; re-resolving interface and rejoining");
                idle_rejoin.inc();
                if !down {
                    down = true;
                    // Only when the venue's LAST up quote receiver goes down is the venue down.
                    reg.set(false, last_mkt.elapsed().as_millis() as u64);
                }
                idle = escalate_idle(idle);
                continue 'rejoin;
            }

            let (role, idx, n, kernel_ns, recv_ns, publisher) =
                match timeout(recv_deadline(remaining), recv_any(&mut channels)).await {
                    Ok(Ok(v)) => v,
                    Ok(Err(e)) => {
                        warn!(%group, "recv error: {e}; rejoining");
                        socket_errors.inc();
                        continue 'rejoin;
                    }
                    // Tick, then let the watchdog at the top of the loop decide whether the idle
                    // interval has run out.
                    Err(_) => {
                        processor.on_tick(&TickCtx {
                            venue,
                            category,
                            arbiter: &arbiter,
                            instruments: &instruments,
                            now_ns: now_ns(),
                            mirror_offset,
                            declared_source_id: source_id,
                            per_channel,
                        });
                        continue;
                    }
                };

            channels[idx].dgrams.inc();
            bytes_ctr.inc_by(n as u64);

            // Reset the liveness watchdog only on the market-data feed; recovery clears `down`
            // and un-escalates the rejoin interval (this is the only thing that proves the block is
            // live, so it is the only thing that may reset it).
            if matches!(role, PortRole::Mktdata | PortRole::Combined) {
                last_mkt = std::time::Instant::now();
                idle = IDLE_REJOIN;
                if down {
                    down = false;
                    reg.set(true, 0);
                }
            }

            reg.note_publisher(publisher);
            let ctx = DatagramCtx {
                venue,
                category,
                arbiter: &arbiter,
                instruments: &instruments,
                kernel_rx_ts_ns: kernel_ns,
                recv_ts_ns: recv_ns,
                role,
                publisher,
                mirror_offset,
                declared_source_id: source_id,
                per_channel,
                synthesized: false,
            };
            processor.on_datagram(&channels[idx].buf[..n], &ctx);
        }
    }
}

/// Map a feed's two-port (or combined single-port) layout to driver port roles. When the publisher
/// sends everything on one port (loopback demo), `mktdata == refdata`, so a single `Combined`
/// socket carries both halves.
fn two_port_roles(ports: FeedPorts) -> Vec<(PortRole, u16)> {
    let (mkt, refd) = (ports.mktdata(), ports.refdata());
    if mkt == refd {
        vec![(PortRole::Combined, mkt)]
    } else {
        vec![(PortRole::Mktdata, mkt), (PortRole::Refdata, refd)]
    }
}

/// Run the receiver for **one publisher** of one feed: pick the protocol's [`DatagramProcessor`] and
/// port roles from the feed's [`FeedKind`], then drive the shared receive loop over that
/// publisher's port block. Returns only on a fatal bind error (it otherwise runs forever).
#[allow(clippy::too_many_arguments)]
pub async fn run_feed(
    feed: Feed,
    publisher: FeedPublisher,
    iface: String,
    recv_buf: usize,
    arbiter: SharedArbiter,
    instruments: InstrumentSnapshot,
    depth: DepthSnapshot,
    health: SharedFeedHealth,
    tape: TapeOwner,
    channel_board: Option<ChannelBoard>,
) -> Result<()> {
    let venue: &'static str = feed.venue;
    match feed.kind {
        FeedKind::TopOfBook => {
            let ports = two_port_roles(publisher.ports);
            drive(
                feed.group,
                ports,
                iface,
                recv_buf,
                venue,
                feed.category,
                feed.kind,
                publisher.base_port(),
                feed.source_id,
                publisher.channel.is_some(),
                arbiter,
                instruments,
                health,
                feed.mirror_offset,
                TobProcessor::new(tape).with_channel_board(channel_board),
            )
            .await
        }
        FeedKind::Midpoint => {
            let ports = two_port_roles(publisher.ports);
            drive(
                feed.group,
                ports,
                iface,
                recv_buf,
                venue,
                feed.category,
                feed.kind,
                publisher.base_port(),
                feed.source_id,
                publisher.channel.is_some(),
                arbiter,
                instruments,
                health,
                feed.mirror_offset,
                MidpointProcessor::new().with_channel_board(channel_board),
            )
            .await
        }
        FeedKind::MarketByOrder => {
            let FeedPorts::ThreePort {
                mktdata,
                refdata,
                snapshot,
            } = publisher.ports
            else {
                bail!(
                    "Market-by-Order feed '{venue}' publisher '{}' must use FeedPorts::ThreePort \
                     (mktdata/refdata/snapshot)",
                    publisher.base_port()
                );
            };
            let ports = vec![
                (PortRole::Mktdata, mktdata),
                (PortRole::Refdata, refdata),
                (PortRole::Snapshot, snapshot),
            ];
            drive(
                feed.group,
                ports,
                iface,
                recv_buf,
                venue,
                feed.category,
                feed.kind,
                publisher.base_port(),
                feed.source_id,
                publisher.channel.is_some(),
                arbiter,
                instruments,
                health,
                feed.mirror_offset,
                MboProcessor::new(depth, tape).with_channel_board(channel_board),
            )
            .await
        }
        FeedKind::MarketByPrice => {
            let FeedPorts::ThreePort {
                mktdata,
                refdata,
                snapshot,
            } = publisher.ports
            else {
                bail!(
                    "Market-by-Price feed '{venue}' publisher '{}' must use FeedPorts::ThreePort \
                     (mktdata/refdata/snapshot)",
                    publisher.base_port()
                );
            };
            let ports = vec![
                (PortRole::Mktdata, mktdata),
                (PortRole::Refdata, refdata),
                (PortRole::Snapshot, snapshot),
            ];
            drive(
                feed.group,
                ports,
                iface,
                recv_buf,
                venue,
                feed.category,
                feed.kind,
                publisher.base_port(),
                feed.source_id,
                publisher.channel.is_some(),
                arbiter,
                instruments,
                health,
                feed.mirror_offset,
                MbpProcessor::new(tape).with_channel_board(channel_board),
            )
            .await
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{
        collections::BTreeSet,
        net::{IpAddr, Ipv4Addr},
    };

    use super::{
        emit_status, init_feed_health, record_revealed, revealed_ids_for, status_targets,
        DatagramCtx, FeedMessage, PortRole, ReceiverRegistration, SeqCheck, SeqTracker,
        SharedArbiter,
    };
    use crate::metrics::metrics;

    #[test]
    fn feed_health_gauges_materialize_up_at_setup() {
        use crate::ingest::{feeds::FeedKind, health::FeedHealth};
        // A unique venue label keeps this independent of any other test touching the shared,
        // process-global metrics registry (see `metrics()` docs).
        let venue = "FeedHealthInitTest";
        let health = FeedHealth::new();
        health.register(
            (venue, "testcategory", FeedKind::TopOfBook, 9101),
            None,
            |_| {},
        );
        init_feed_health(&health, (venue, None));
        // The gauge reads healthy (1) with no prior down/ok transition — the whole point of the
        // up-front init, so the `dz_feed_up == 0` alert has a series to evaluate.
        assert_eq!(metrics().feed_up.with_label_values(&[venue, ""]).get(), 1);
        assert_eq!(
            metrics()
                .feed_stale_ms
                .with_label_values(&[venue, ""])
                .get(),
            0
        );
    }

    fn test_arbiter() -> (
        SharedArbiter,
        tokio::sync::broadcast::Receiver<std::sync::Arc<FeedMessage>>,
    ) {
        use crate::ingest::arbiter::Arbiter;
        let (tx, rx) = tokio::sync::broadcast::channel(8);
        (
            std::sync::Arc::new(std::sync::Mutex::new(Arbiter::new(tx, 8))),
            rx,
        )
    }

    /// A row that has revealed no wire venue yet (no receiver has emitted data) declares no status
    /// at all — deferral, not a guess dressed up as the row's static name.
    #[test]
    fn emit_status_emits_nothing_when_no_venue_revealed_yet() {
        let (arbiter, mut rx) = test_arbiter();
        emit_status(&arbiter, ("EmitStatusNoRevealRow", None), false, 5_000);
        assert!(
            rx.try_recv().is_err(),
            "no revealed venue: nothing to declare an outage on"
        );
    }

    /// `emit_status` reports under the revealed venue (not a hardcoded pass-through of the row
    /// param) and resolves its registry `source_id` correctly. Row and wire are the same real
    /// `FEEDS` venue here — the well-behaved case, where a row's own revealed identity matches
    /// it — because every currently-registered name owns at least one `FEEDS` row, so a wire
    /// venue that both differs from the row *and* survives `emit_status`'s ownership guard does
    /// not exist in today's registry; see `emit_status_never_reports_a_venue_that_owns_its_own_feeds_row`
    /// for the case where a row's revealed set contains a *different* venue.
    #[test]
    fn emit_status_reports_the_revealed_venue_with_its_registry_source_id() {
        let venue = "KALSHI";
        record_revealed(venue, 3);
        let (arbiter, mut rx) = test_arbiter();
        emit_status(&arbiter, (venue, None), true, 5_000);
        match &*rx.try_recv().expect("a status was emitted") {
            FeedMessage::Status(s) => {
                assert_eq!(s.venue.as_ref(), venue);
                assert_eq!(s.source_name.as_ref(), venue);
                assert_eq!(s.source_id, 3);
                assert_eq!(s.state, "ok");
                assert_eq!(s.stale_ms, 0, "an `ok` edge carries no staleness");
            }
            other => panic!("expected a status, got {other:?}"),
        }
    }

    /// Two IDs under one name each get their own status, carrying their own ID.
    #[test]
    fn ids_sharing_a_name_each_get_a_status() {
        let label = |id: u16| {
            if id == 4 || id == 10 {
                "SHARED"
            } else {
                "OTHER"
            }
        };
        let targets = status_targets(
            "SHARED",
            None,
            &BTreeSet::from([4, 10]),
            label,
            |_| true,
            |_| false,
        );
        assert_eq!(targets, vec![("SHARED", 4), ("SHARED", 10)]);
    }

    /// Both engines' IDs are revealed under the one row name they share, so a row that declares
    /// its ID must speak for that ID alone — or the perp receiver's edge announces the spot
    /// engine's `status` too.
    #[test]
    fn a_row_declaring_its_id_speaks_for_that_id_alone() {
        let label = |_| "SHARED";
        let ids = BTreeSet::from([4, 10]);
        assert_eq!(
            status_targets("SHARED", Some(10), &ids, label, |_| true, |_| true),
            vec![("SHARED", 10)]
        );
        assert!(
            status_targets("SHARED", Some(7), &ids, label, |_| true, |_| true).is_empty(),
            "an ID not yet revealed has nothing to report"
        );
    }

    /// A row that declares no ID must not speak for one a sibling row of its name declares: that
    /// sibling reports it, and this row's edge would otherwise declare that engine down (or mask
    /// its outage) whenever the document declares the ID on one row of the name but not another.
    #[test]
    fn an_undeclared_row_skips_ids_another_row_declares() {
        let label = |_| "SHARED";
        let ids = BTreeSet::from([4, 10]);
        assert_eq!(
            status_targets("SHARED", None, &ids, label, |_| true, |id| id == 10),
            vec![("SHARED", 4)]
        );
    }

    /// End to end through `ReceiverRegistration`: two engines under one name, each declaring its
    /// ID. The one that fails goes down on its own `dz_feed_up` series and announces nothing for
    /// its peer, whose `status` and gauge stay up.
    #[test]
    fn one_engine_failing_reports_down_for_its_own_id_only() {
        use crate::ingest::{feeds::FeedKind, health::FeedHealth};

        // KALSHI (ID 3) is the one assigned name whose revealed set these keys can reach; ID 4
        // stands in for a second engine under the same name.
        let venue = "KALSHI";
        record_revealed(venue, 3);
        let (arbiter, mut rx) = test_arbiter();
        let health: crate::ingest::health::SharedFeedHealth = FeedHealth::new().into();
        let gauge = |cat| {
            metrics()
                .receiver_up
                .with_label_values(&[venue, cat, "tob", "39001"])
        };
        let a = ReceiverRegistration::new(
            health.clone(),
            arbiter.clone(),
            (venue, "engine-a", FeedKind::TopOfBook, 39001),
            Some(3),
            gauge("engine-a"),
        );
        let b = ReceiverRegistration::new(
            health.clone(),
            arbiter.clone(),
            (venue, "engine-b", FeedKind::TopOfBook, 39001),
            Some(4),
            gauge("engine-b"),
        );
        while rx.try_recv().is_ok() {}

        b.set(false, 9_000);
        assert!(
            rx.try_recv().is_err(),
            "engine b's outage must not announce a status for engine a's ID"
        );
        let feed_up = |id| metrics().feed_up.with_label_values(&[venue, id]).get();
        assert_eq!(feed_up("4"), 0, "engine b's own series goes down");
        assert_eq!(feed_up("3"), 1, "engine a's stays up");

        a.set(false, 1_000);
        match &*rx.try_recv().expect("engine a's own down edge") {
            FeedMessage::Status(s) => {
                assert_eq!((s.source_id, s.state.as_str()), (3, "down"));
            }
            other => panic!("expected a status, got {other:?}"),
        }
        assert_eq!(feed_up("3"), 0);
    }

    /// A revealed ID whose name owns another row speaks for itself, not through this row.
    #[test]
    fn a_revealed_id_owning_another_row_is_skipped() {
        let label = |id: u16| if id == 1 { "ROW" } else { "ELSEWHERE" };
        let targets = status_targets(
            "ROW",
            None,
            &BTreeSet::from([1, 2]),
            label,
            |n| n == "ELSEWHERE",
            |_| false,
        );
        assert_eq!(targets, vec![("ROW", 1)]);
    }

    /// A row's declared Source ID is checked against what its traffic stamps: a mismatch is counted
    /// (and warned about once), a match is not, and a row declaring none is never checked.
    #[test]
    fn a_declared_source_id_the_wire_contradicts_is_counted() {
        use std::collections::HashMap;

        use crate::model::{InstrumentSnapshot, NormalizedQuote};

        let venue: &'static str = "SourceIdMismatchRow";
        let (arbiter, _rx) = test_arbiter();
        let instruments: InstrumentSnapshot =
            std::sync::Arc::new(std::sync::Mutex::new(HashMap::new()));
        let ctx = |declared| DatagramCtx {
            venue,
            category: "spot",
            arbiter: &arbiter,
            instruments: &instruments,
            kernel_rx_ts_ns: 0,
            recv_ts_ns: 0,
            role: PortRole::Mktdata,
            publisher: IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)),
            mirror_offset: None,
            declared_source_id: declared,
            per_channel: false,
            synthesized: false,
        };
        let quote = |source_id, ts| {
            FeedMessage::Quote(NormalizedQuote {
                venue: "PHOENIX".into(),
                source_name: "PHOENIX".into(),
                source_id,
                symbol: "X".into(),
                bid: 1.0,
                ask: 1.0,
                bid_size: 1.0,
                ask_size: 1.0,
                bid_n: 0,
                ask_n: 0,
                source_ts_ns: ts,
                recv_ts_ns: ts,
                kernel_rx_ts_ns: 0,
                ws_send_ts_ns: 0,
                channel: 0,
                instrument_id: 0,
                category: crate::model::empty_category(),
                venue_update_id: 0,
                wire: crate::model::QuoteWire::default(),
            })
        };
        let count = || {
            metrics()
                .source_id_mismatch
                .with_label_values(&[venue, "spot"])
                .get()
        };
        ctx(Some(8)).emit(quote(8, 1));
        ctx(None).emit(quote(2, 2));
        assert_eq!(
            count(),
            0,
            "a match, and an undeclared row, are never counted"
        );
        ctx(Some(8)).emit(quote(2, 3));
        ctx(Some(8)).emit(quote(2, 4));
        assert_eq!(count(), 2, "every contradicting message counts");
    }

    /// `record_revealed` is idempotent per `(venue, source_id)` pair and distinguishes rows.
    #[test]
    fn record_revealed_is_idempotent_and_scoped_per_row() {
        let a = "RecordRevealedRowA";
        let b = "RecordRevealedRowB";
        record_revealed(a, 1);
        record_revealed(a, 1);
        record_revealed(a, 2);
        record_revealed(b, 3);
        assert_eq!(revealed_ids_for(a), BTreeSet::from([1, 2]));
        assert_eq!(revealed_ids_for(b), BTreeSet::from([3]));
    }

    /// A Source ID the registry assigns no name (`sources::source_name` returns `None`) is never
    /// recorded: the wire is unauthenticated and this map never decays, so one forged burst would
    /// otherwise permanently seed a phantom venue that every later edge for this row emits a
    /// `status` for.
    #[test]
    fn record_revealed_ignores_unregistered_wire_labels() {
        let row = "RecordRevealedUnregisteredRow";
        record_revealed(row, 54321);
        record_revealed(row, 999);
        assert!(
            revealed_ids_for(row).is_empty(),
            "unregistered labels must not be recorded"
        );
    }

    /// A superset group's Source-ID-3 traffic (`feeds.rs`) means a row can reveal a venue
    /// that owns its own `FEEDS` rows and its own independent `FeedHealth` aggregate. That venue
    /// speaks for itself; this row must not also report `status` under its name.
    #[test]
    fn emit_status_never_reports_a_venue_that_owns_its_own_feeds_row() {
        let row = "HYPERLIQUID";
        // This is a real `FEEDS` venue with its own rows — exactly the superset scenario
        // `feeds.rs`/`sources.rs` document for a superset group's Source-ID-3 traffic.
        record_revealed(row, 1);
        record_revealed(row, 3);
        let (arbiter, mut rx) = test_arbiter();
        emit_status(&arbiter, (row, None), false, 1_234);
        match &*rx.try_recv().expect("the row's own venue still reports") {
            FeedMessage::Status(s) => {
                assert_eq!(s.venue.as_ref(), "HYPERLIQUID");
                assert_eq!(s.state, "down");
                assert_eq!(s.stale_ms, 1_234);
            }
            other => panic!("expected a status, got {other:?}"),
        }
        assert!(
            rx.try_recv().is_err(),
            "must not also emit a status under the source name that owns its own aggregate"
        );
    }

    /// `DatagramCtx::emit` is the hook: it must record the message's OWN venue (as `processor.rs`
    /// resolves it from the wire Source ID), not `ctx.venue` (the feed row's static identity) —
    /// those are exactly the two that can differ.
    #[test]
    fn datagram_ctx_emit_records_the_messages_own_venue() {
        use std::collections::HashMap;

        use crate::model::{InstrumentSnapshot, NormalizedQuote};

        let row_venue: &'static str = "FrameCtxEmitRow";
        // Must be a name the registry resolves: `record_revealed` (called by `ctx.emit` below)
        // only records registered names — see `record_revealed_ignores_unregistered_wire_labels`.
        let wire_venue: &'static str = "PHOENIX";
        let (arbiter, _rx) = test_arbiter();
        let instruments: InstrumentSnapshot =
            std::sync::Arc::new(std::sync::Mutex::new(HashMap::new()));
        let ctx = DatagramCtx {
            venue: row_venue,
            category: "testcategory",
            arbiter: &arbiter,
            instruments: &instruments,
            kernel_rx_ts_ns: 0,
            recv_ts_ns: 0,
            role: PortRole::Mktdata,
            publisher: IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)),
            mirror_offset: None,
            declared_source_id: None,
            per_channel: false,
            synthesized: false,
        };
        let quote = NormalizedQuote {
            venue: wire_venue.into(),
            source_name: wire_venue.into(),
            source_id: 2,
            symbol: "X".into(),
            bid: 1.0,
            ask: 1.0,
            bid_size: 1.0,
            ask_size: 1.0,
            bid_n: 0,
            ask_n: 0,
            source_ts_ns: 1,
            recv_ts_ns: 1,
            kernel_rx_ts_ns: 0,
            ws_send_ts_ns: 0,
            channel: 0,
            instrument_id: 0,
            category: crate::model::empty_category(),
            venue_update_id: 0,
            wire: crate::model::QuoteWire::default(),
        };
        ctx.emit(FeedMessage::Quote(quote));
        assert_eq!(
            revealed_ids_for(row_venue),
            BTreeSet::from([2]),
            "ctx.emit must record the message's own Source ID, not the row's"
        );
    }

    /// End-to-end (through the real `ReceiverRegistration` → `FeedHealth` → `emit_status` wiring,
    /// not just the unit-level `emit_status` call): a row whose revealed set picked up a foreign
    /// venue's name (a superset group's Source-ID-3 superset scenario) reports `status` under its own
    /// venue on its up edge and never under the foreign one, which owns its own `FEEDS` rows and
    /// its own independent aggregate.
    #[test]
    fn a_receiver_reports_status_via_its_revealed_venue_and_suppresses_a_foreign_owned_one() {
        use crate::ingest::{feeds::FeedKind, health::FeedHealth};

        // "PHOENIX" is this row's own (real) venue; the second name mirrors the superset-group
        // scenario (`feeds.rs`) where a row's revealed set also picks up a DIFFERENT venue's
        // name, one with its own `FEEDS` rows and its own independent `FeedHealth` aggregate.
        let row_venue = "PHOENIX";
        // Simulates this receiver's own `ctx.emit` calls having already emitted under this row's
        // own ID (2) and a foreign venue's (3).
        record_revealed(row_venue, 2);
        record_revealed(row_venue, 3);

        let (arbiter, mut rx) = test_arbiter();
        let health = FeedHealth::new();
        let key = (row_venue, "testcategory", FeedKind::TopOfBook, 9101);
        let up_gauge =
            metrics()
                .receiver_up
                .with_label_values(&[row_venue, "testcategory", "tob", "9101"]);
        let reg = ReceiverRegistration::new(health.into(), arbiter, key, None, up_gauge);
        // Registering the first (and only) receiver for this venue is an up edge, so `emit_status`
        // fires synchronously from inside `ReceiverRegistration::new` — reporting only this row's
        // own venue, never the foreign one that governs its own aggregate.
        match &*rx
            .try_recv()
            .expect("registering the first receiver is an up edge")
        {
            FeedMessage::Status(s) => assert_eq!(s.venue.as_ref(), row_venue),
            other => panic!("expected a status, got {other:?}"),
        }
        assert!(
            rx.try_recv().is_err(),
            "must not also emit a status under the foreign venue's name"
        );
        drop(reg);
    }

    /// A Market-by-Order receiver's exit is the authoritative signal that its publisher is gone, so it
    /// releases that publisher's book standing. Without this a departed path's stale `synced` claim
    /// suppresses the surviving path's re-baseline until `PEER_SERVING_NS`, which a sub-second
    /// gap-and-recover cycle outruns — and a suppressed re-baseline is never retried.
    ///
    /// A Top-of-Book receiver of the same publisher must not do it: one publisher host serves both
    /// protocols from one source IP address, so its exit would drop a live Market-by-Order path's standing.
    #[test]
    fn an_mbo_receivers_exit_releases_its_publishers_book_standing() {
        use crate::ingest::{
            arbiter::{lock, Arbiter, Transport},
            feeds::FeedKind,
            health::FeedHealth,
        };

        let ip = IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1));
        let market = ("MBODEPART".into(), "test".into(), 2u8, 41u32);
        let registration = |kind, port| {
            let (tx, _rx) = tokio::sync::broadcast::channel(8);
            let arbiter: SharedArbiter =
                std::sync::Arc::new(std::sync::Mutex::new(Arbiter::new(tx, 1_024)));
            lock(&arbiter).set_book_synced(&market, Transport::Edge(ip), true);
            let up_gauge =
                metrics()
                    .receiver_up
                    .with_label_values(&["MBODEPART", "test", "mbo", port]);
            let mut reg = ReceiverRegistration::new(
                FeedHealth::new().into(),
                arbiter.clone(),
                ("MBODEPART", "test", kind, 9101),
                None,
                up_gauge,
            );
            reg.note_publisher(ip);
            drop(reg);
            arbiter
        };

        let mbo = registration(FeedKind::MarketByOrder, "9101");
        assert!(
            !lock(&mbo).book_path_synced(&market, Transport::Edge(ip)),
            "the departed publisher's claim must go with its receiver"
        );
        let tob = registration(FeedKind::TopOfBook, "9102");
        assert!(
            lock(&tob).book_path_synced(&market, Transport::Edge(ip)),
            "a quote receiver's exit says nothing about its publisher's books"
        );
    }

    /// A Market-by-Price receiver's exit releases the Source ID paths it revealed, so a release
    /// waiting on it is carried out; a Top-of-Book receiver of the same host reveals none.
    #[test]
    fn an_mbp_receivers_exit_releases_its_source_paths() {
        use crate::ingest::{
            arbiter::{lock, Arbiter, Transport},
            feeds::FeedKind,
            health::FeedHealth,
        };

        let (ip, peer) = (
            IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)),
            IpAddr::V4(Ipv4Addr::new(10, 0, 0, 2)),
        );
        let market: crate::ingest::authority::MarketKey =
            ("MBPDEPART".into(), "test".into(), 2u8, 41u32);
        let catalog_after_exit = |kind, port| {
            let (tx, _rx) = tokio::sync::broadcast::channel(8);
            let arbiter: SharedArbiter =
                std::sync::Arc::new(std::sync::Mutex::new(Arbiter::new(tx, 1_024)));
            let catalog: crate::model::InstrumentSnapshot = Default::default();
            crate::model::lock(&catalog).insert(
                market.clone(),
                crate::model::NormalizedInstrument {
                    symbol_verdict: crate::symbol::SymbolVerdict::Unchecked,
                    venue: "MBPDEPART".into(),
                    source_name: "MBPDEPART".into(),
                    source_id: 0,
                    symbol: "X".into(),
                    channel: 2,
                    instrument_id: 41,
                    category: "test".into(),
                    price_exponent: 0,
                    qty_exponent: 0,
                    tick_size: 1,
                    asset_class: 0,
                },
            );
            {
                let mut a = lock(&arbiter);
                a.set_instrument_catalog(catalog.clone());
                a.note_source_path(&market, Transport::Edge(ip));
                a.note_source_path(&market, Transport::Edge(peer));
                a.release_source_market(&market, None, Transport::Edge(peer));
            }
            let up_gauge =
                metrics()
                    .receiver_up
                    .with_label_values(&["MBPDEPART", "test", "mbp", port]);
            let mut reg = ReceiverRegistration::new(
                FeedHealth::new().into(),
                arbiter.clone(),
                ("MBPDEPART", "test", kind, 9201),
                None,
                up_gauge,
            );
            reg.note_publisher(ip);
            drop(reg);
            let present = crate::model::lock(&catalog).contains_key(&market);
            present
        };

        assert!(
            !catalog_after_exit(FeedKind::MarketByPrice, "9201"),
            "the waiting release is carried out"
        );
        assert!(
            catalog_after_exit(FeedKind::TopOfBook, "9202"),
            "a quote receiver's exit releases nothing"
        );
    }

    /// The release above must find the market whatever the wire called its venue. Every `MarketKey`
    /// is filed under the **wire** venue the instrument resolved to, and one registry row can carry
    /// instruments whose Source IDs resolve elsewhere (the superset case `reset_all_known_depth_floors`
    /// exists for), so a release filtered by the row's own `venue` matches nothing for exactly those
    /// markets and leaves a departed path's phantom `synced` standing forever. The category is what the
    /// exiting receiver and the key provably share.
    #[test]
    fn an_mbo_receivers_exit_releases_a_market_filed_under_a_different_wire_venue() {
        use crate::ingest::{
            arbiter::{lock, Arbiter, Transport},
            feeds::FeedKind,
            health::FeedHealth,
        };

        let ip = IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1));
        // The row's static venue; the market below is filed under a different one, as a superset
        // row's instruments are.
        let row_venue = "MBOWIREVENUE";
        let market = ("HYPERLIQUID".into(), "wiretest".into(), 2u8, 41u32);
        let (tx, _rx) = tokio::sync::broadcast::channel(8);
        let arbiter: SharedArbiter =
            std::sync::Arc::new(std::sync::Mutex::new(Arbiter::new(tx, 1_024)));
        lock(&arbiter).set_book_synced(&market, Transport::Edge(ip), true);
        let up_gauge = metrics()
            .receiver_up
            .with_label_values(&[row_venue, "wiretest", "mbo", "9103"]);
        let mut reg = ReceiverRegistration::new(
            FeedHealth::new().into(),
            arbiter.clone(),
            (row_venue, "wiretest", FeedKind::MarketByOrder, 9103),
            None,
            up_gauge,
        );
        reg.note_publisher(ip);
        drop(reg);
        assert!(
            !lock(&arbiter).book_path_synced(&market, Transport::Edge(ip)),
            "the departed path's claim must go even when the wire named the venue differently"
        );
    }

    /// A receive never waits past the tick, so a silent block still runs time-driven closes; a
    /// shorter idle remainder still wins, so the watchdog is never delayed.
    #[test]
    fn the_receive_timeout_is_capped_at_the_boundary_tick() {
        use super::{recv_deadline, Duration, TICK_INTERVAL};
        assert_eq!(TICK_INTERVAL, Duration::from_secs(2));
        assert_eq!(recv_deadline(Duration::from_secs(30)), TICK_INTERVAL);
        assert_eq!(
            recv_deadline(Duration::from_millis(500)),
            Duration::from_millis(500)
        );
    }

    #[test]
    fn a_sequence_jump_past_the_bound_does_not_move_the_anchor() {
        use super::{SeqCheck, SeqTracker, MAX_SEQ_ADVANCE};
        let mut s = SeqTracker::bounded();
        assert_eq!(s.check(0, 0, 100, 0), SeqCheck::First);
        assert_eq!(
            s.check(0, 0, u64::MAX, 1),
            SeqCheck::Bounded,
            "a forged sequence"
        );
        assert_eq!(
            s.check(0, 0, 101, 2),
            SeqCheck::Ok,
            "the real channel is not stale"
        );
        assert_eq!(s.check(0, 0, 100, 3), SeqCheck::Stale);
        assert_eq!(
            SeqTracker::default().check(0, 0, 100 + MAX_SEQ_ADVANCE + 1, 0),
            SeqCheck::First
        );
        let mut unbounded = SeqTracker::default();
        unbounded.check(0, 0, 100, 0);
        assert_eq!(
            unbounded.check(0, 0, u64::MAX, 1),
            SeqCheck::Ok,
            "unbounded as before"
        );
    }

    #[test]
    fn a_two_datagram_loss_still_advances() {
        use super::{SeqCheck, SeqTracker, MAX_SEQ_ADVANCE};
        let mut s = SeqTracker::bounded();
        s.check(0, 0, 100, 0);
        assert_eq!(s.check(0, 0, 103, 1), SeqCheck::Ok);
        assert_eq!(s.check(0, 0, 103 + MAX_SEQ_ADVANCE, 2), SeqCheck::Ok);
        assert_eq!(s.check(0, 0, 104, 3), SeqCheck::Stale, "the anchor moved");
    }

    /// A real outage longer than the bound re-seats once every advance has been refused for the
    /// whole window, so the channel is never pinned to its pre-outage anchor.
    #[test]
    fn a_bounded_channel_reseats_after_the_hatch() {
        use super::{SeqCheck, SeqTracker, SEQ_RESEAT_NS};
        let mut s = SeqTracker::bounded();
        s.check(0, 0, 100, 0);
        assert_eq!(s.check(0, 0, 50_000, 1), SeqCheck::Bounded);
        assert_eq!(s.check(0, 0, 50_001, SEQ_RESEAT_NS), SeqCheck::Bounded);
        assert_eq!(s.check(0, 0, 50_002, SEQ_RESEAT_NS + 1), SeqCheck::Reseat);
        assert_eq!(s.check(0, 0, 50_001, SEQ_RESEAT_NS + 2), SeqCheck::Stale);
        assert_eq!(s.check(0, 0, 50_003, SEQ_RESEAT_NS + 3), SeqCheck::Ok);
        // An in-bound datagram ends a run, so the window restarts.
        s.check(0, 0, 90_000, 10 * SEQ_RESEAT_NS);
        s.check(0, 0, 50_004, 10 * SEQ_RESEAT_NS + 1);
        assert_eq!(s.check(0, 0, 90_001, 11 * SEQ_RESEAT_NS), SeqCheck::Bounded);
    }

    /// An outlier inside a real outage's run restarts the run rather than becoming the anchor, and
    /// two far-ahead datagrams that are not a run never re-seat.
    #[test]
    fn a_reseat_lands_on_the_run_never_on_an_outlier() {
        use super::{SeqCheck, SeqTracker, SEQ_RESEAT_NS};
        let mut s = SeqTracker::bounded();
        s.check(0, 0, 100, 0);
        assert_eq!(s.check(0, 0, 50_000, 1), SeqCheck::Bounded);
        assert_eq!(s.check(0, 0, 90_000, SEQ_RESEAT_NS + 1), SeqCheck::Bounded);
        assert_eq!(
            s.check(0, 0, u64::MAX, SEQ_RESEAT_NS + 2),
            SeqCheck::Bounded
        );
        assert_eq!(s.check(0, 0, 50_001, SEQ_RESEAT_NS + 3), SeqCheck::Bounded);
        assert_eq!(
            s.check(0, 0, 50_002, 2 * SEQ_RESEAT_NS + 3),
            SeqCheck::Reseat
        );
        assert_eq!(s.check(0, 0, 50_003, 2 * SEQ_RESEAT_NS + 4), SeqCheck::Ok);
    }

    /// The idle interval doubles per fruitless rejoin and stops at the cap, so a permanently-silent
    /// block settles at one rejoin per `IDLE_REJOIN_MAX` instead of one per 30s forever. The first
    /// escalation happens only *after* the first timeout, so a publisher going silent is still
    /// declared down at the usual 30s.
    #[test]
    fn idle_rejoin_escalates_then_caps() {
        use super::{escalate_idle, Duration, IDLE_REJOIN, IDLE_REJOIN_MAX};
        let mut idle = IDLE_REJOIN;
        let mut seen = vec![idle];
        for _ in 0..8 {
            idle = escalate_idle(idle);
            seen.push(idle);
        }
        assert_eq!(seen[0], Duration::from_secs(30));
        assert_eq!(seen[1], Duration::from_secs(60));
        assert_eq!(seen[2], Duration::from_secs(120));
        assert_eq!(seen[3], Duration::from_secs(240));
        // Doubling 240 would overshoot the cap, so it clamps and stays there.
        assert_eq!(seen[4], IDLE_REJOIN_MAX);
        assert_eq!(*seen.last().unwrap(), IDLE_REJOIN_MAX);
        assert!(
            IDLE_REJOIN_MAX > IDLE_REJOIN,
            "cap must escalate, not shrink"
        );
    }

    #[cfg(any(target_os = "linux", target_os = "android"))]
    #[test]
    fn datagram_src_ip_extracts_v4() {
        use std::net::{SocketAddr, SocketAddrV4};

        use super::{datagram_src_ip, SockaddrStorage};

        let sa = SockaddrStorage::from(SocketAddr::V4(SocketAddrV4::new(
            Ipv4Addr::new(10, 0, 0, 5),
            1234,
        )));
        assert_eq!(
            datagram_src_ip(Some(sa)),
            IpAddr::V4(Ipv4Addr::new(10, 0, 0, 5))
        );
    }

    #[cfg(any(target_os = "linux", target_os = "android"))]
    #[test]
    fn datagram_src_ip_defaults_when_absent() {
        use super::datagram_src_ip;
        assert_eq!(datagram_src_ip(None), IpAddr::V4(Ipv4Addr::UNSPECIFIED));
    }

    /// Pins the platform gate: an inverted one still compiles and silently zeroes `kernel_rx_ts_ns`.
    #[cfg(any(target_os = "linux", target_os = "android"))]
    #[tokio::test]
    async fn recv_with_ts_returns_the_kernel_rx_timestamp() {
        use nix::sys::socket::{setsockopt, sockopt::ReceiveTimestampns};
        let rx = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        rx.set_nonblocking(true).unwrap();
        setsockopt(&rx, ReceiveTimestampns, &true).unwrap();
        let to = rx.local_addr().unwrap();
        let sock = tokio::net::UdpSocket::from_std(rx).unwrap();
        let before = crate::model::now_ns();
        let tx = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        tx.send_to(b"x", to).unwrap();
        let (n, kernel_ns, user_ns, _) = super::recv_with_ts(&sock, &mut [0u8; 8]).await.unwrap();
        assert_eq!(n, 1);
        assert!(
            (before..=user_ns).contains(&kernel_ns),
            "kernel {kernel_ns} outside [{before}, {user_ns}]"
        );
    }

    #[cfg(not(any(target_os = "linux", target_os = "android")))]
    #[tokio::test]
    async fn recv_with_ts_has_no_kernel_rx_timestamp_elsewhere() {
        let sock = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let tx = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        tx.send_to(b"x", sock.local_addr().unwrap()).unwrap();
        let (n, kernel_ns, _, src) = super::recv_with_ts(&sock, &mut [0u8; 8]).await.unwrap();
        assert_eq!((n, kernel_ns, src), (1, 0, tx.local_addr().unwrap().ip()));
    }

    #[test]
    fn first_datagram_on_a_channel() {
        let mut s = SeqTracker::default();
        assert_eq!(s.check(0, 0, 0, 0), SeqCheck::First); // sequence starts at 0 per spec
    }

    #[test]
    fn contiguous_sequence_is_ok() {
        let mut s = SeqTracker::default();
        assert_eq!(s.check(0, 0, 0, 0), SeqCheck::First);
        assert_eq!(s.check(0, 0, 1, 0), SeqCheck::Ok);
        assert_eq!(s.check(0, 0, 2, 0), SeqCheck::Ok);
    }

    #[test]
    fn forward_jump_is_accepted() {
        // The channel-0 sequence is global across groups, so a per-group jump is expected, not
        // loss: a forward jump is plain Ok (no gap accounting).
        let mut s = SeqTracker::default();
        assert_eq!(s.check(0, 0, 10, 0), SeqCheck::First);
        assert_eq!(s.check(0, 0, 13, 0), SeqCheck::Ok);
        assert_eq!(s.check(0, 0, 14, 0), SeqCheck::Ok);
    }

    #[test]
    fn lower_sequence_is_stale_and_anchor_holds() {
        let mut s = SeqTracker::default();
        assert_eq!(s.check(0, 0, 10, 0), SeqCheck::First);
        assert_eq!(s.check(0, 0, 9, 0), SeqCheck::Stale); // reordered/duplicated old datagram
        assert_eq!(s.check(0, 0, 3, 0), SeqCheck::Stale);
        // The anchor stayed at 10 (stale datagrams don't advance it), so 11 is the next contiguous one.
        assert_eq!(s.check(0, 0, 11, 0), SeqCheck::Ok);
    }

    #[test]
    fn duplicate_of_last_is_not_stale() {
        // An equal sequence is the last datagram redelivered; only strictly-lower is stale.
        let mut s = SeqTracker::default();
        assert_eq!(s.check(0, 0, 7, 0), SeqCheck::First);
        assert_eq!(s.check(0, 0, 7, 0), SeqCheck::Duplicate);
        assert_eq!(s.check(0, 0, 8, 0), SeqCheck::Ok);
    }

    #[test]
    fn reset_count_change_is_a_reset() {
        let mut s = SeqTracker::default();
        assert_eq!(s.check(0, 0, 100, 0), SeqCheck::First);
        // Transport reset the channel: reset_count bumped, sequence legitimately restarts at 0.
        // Without the reset_count check this 0 would be misread as a stale datagram.
        assert_eq!(s.check(0, 1, 0, 0), SeqCheck::Reset);
        assert_eq!(s.check(0, 1, 1, 0), SeqCheck::Ok);
        // Within the new era, lower sequences are stale again.
        assert_eq!(s.check(0, 1, 0, 0), SeqCheck::Stale);
    }

    #[test]
    fn channels_are_tracked_independently() {
        let mut s = SeqTracker::default();
        assert_eq!(s.check(0, 0, 10, 0), SeqCheck::First);
        assert_eq!(s.check(1, 0, 2, 0), SeqCheck::First); // a different channel has its own counter
        assert_eq!(s.check(0, 0, 9, 0), SeqCheck::Stale); // channel 0 still drops its own stale datagram
        assert_eq!(s.check(1, 0, 3, 0), SeqCheck::Ok);
    }
}
