//! Process-wide Prometheus metrics: one [`Registry`] plus every metric handle, exposed through a
//! global accessor so any task can record without threading a handle through its call chain.
//!
//! Recording is **always on** — [`metrics`] lazily initializes the registry on first use, and a
//! counter increment is a single relaxed atomic add, so the ingest hot path pays no `Option` check.
//! Only the HTTP exposer ([`crate::sinks::metrics`]) is gated behind `--metrics-bind`; when that is
//! empty the counters still advance, they are simply never scraped.
//!
//! **Label cardinality is bounded by construction.** Labels are `venue` (a handful of feeds),
//! `group`/`dest` (a handful of multicast groups / forward targets), and small fixed enums
//! (`role`, `kind`, `outcome`). There are deliberately **no per-symbol labels** — a venue carries
//! hundreds of symbols, which would explode the series count.
//!
//! On a per-message path, resolve the label-specific child once at task setup
//! (`with_label_values(&[venue])` returns a cheap cloneable handle) and reuse it, rather than doing
//! the label lookup on every datagram.

use std::sync::OnceLock;

use prometheus::{
    Gauge, GaugeVec, HistogramOpts, HistogramVec, IntCounter, IntCounterVec, IntGauge, IntGaugeVec,
    Opts, Registry,
};

/// Buckets (nanoseconds) for the de-dup *lead-time* histograms: how far ahead the winning publisher
/// was when the losing duplicate arrived. Spans ~50µs … 1s, dense in the sub-millisecond range
/// where the edge feed beats the public/cross-group copy in steady state, with a long tail for the
/// tens-to-hundreds-of-ms inter-feed skew seen when a path is slow.
const LEAD_NS_BUCKETS: &[f64] = &[
    50_000.0,
    100_000.0,
    250_000.0,
    500_000.0,
    1_000_000.0,
    2_500_000.0,
    5_000_000.0,
    10_000_000.0,
    25_000_000.0,
    50_000_000.0,
    100_000_000.0,
    250_000_000.0,
    500_000_000.0,
    1_000_000_000.0,
];

/// Buckets for the declined-rotation shortfall: how many levels a complete rotation declared above
/// what the book holds. Small and fixed, because the only readings that matter are near zero —
/// capture jitter is a handful of levels, and anything past the re-anchor threshold is already
/// counted on `dz_mbp_reanchor_total`. The `+Inf` bucket carries the gross shortfalls.
const SHORTFALL_LEVEL_BUCKETS: &[f64] = &[0.0, 1.0, 2.0, 4.0, 8.0, 16.0, 32.0, 64.0];

/// Every metric the bridge exports, plus the [`Registry`] they are registered against. Built once
/// via [`Metrics::new`] and reachable through [`metrics`].
pub struct Metrics {
    registry: Registry,

    // --- Ingest receivers (labelled by `venue`, `category`, `kind`, `publisher` — one receiver per
    // publisher of a feed, where `publisher` is its base port (`FeedPublisher::base_port`) and
    // `category` keeps two rows of one kind on one base port apart; `feed_up`/`feed_stale_ms` are
    // deliberately venue-level aggregates, per `(venue, source_id)`) ---
    /// Datagrams received per publisher, split by port `role` (mktdata/refdata/snapshot/combined).
    pub datagrams_received: IntCounterVec,
    /// Total bytes received per publisher (sum of datagram lengths).
    pub datagram_bytes: IntCounterVec,
    /// Socket/transport receive errors per publisher (each triggers a rejoin).
    pub socket_errors: IntCounterVec,
    /// Idle-rejoin watchdog firings per publisher (market data went silent past the idle window).
    pub idle_rejoin: IntCounterVec,
    /// Feed health: 1 while the venue's market-data multicast is up, 0 while it is considered down.
    /// A **venue-level aggregate** over its publishers (up if any is up) — see
    /// [`receiver_up`](Self::receiver_up) and `ingest::health`. `source_id` is the row's declared
    /// Source ID, so engines sharing a name aggregate apart; empty for a row that declares none.
    pub feed_up: IntGaugeVec,
    /// Market-data staleness: 0 while up; the staleness in milliseconds at the last `down`
    /// transition (reset to 0 on recovery). Venue-level, like [`feed_up`](Self::feed_up).
    pub feed_stale_ms: IntGaugeVec,
    /// Per-receiver health: 1 while this publisher's market-data feed is up, 0 while it is
    /// considered down. The per-publisher counterpart of [`feed_up`](Self::feed_up), which is the
    /// venue-level aggregate (up if ANY publisher is up). A venue can be `dz_feed_up == 1` while
    /// one of its publishers reads `dz_receiver_up == 0`; that is the wedged-mirror signal.
    pub receiver_up: IntGaugeVec,
    /// Datagram-sequence classifications per feed row (`venue`, `category`), by `kind`
    /// (first/ok/duplicate/reset/stale).
    pub seq_events: IntCounterVec,

    // --- Arbiter emit stage (labelled by `venue`) ---
    /// Messages that survived dedup and were broadcast, by wire `source_id` (from the message, so
    /// engines sharing a name count apart) and `kind` (quote/trade/instrument/midpoint/depth).
    /// `status` is structurally possible but currently never routed through the arbiter, so that
    /// child is not recorded in practice.
    pub emit: IntCounterVec,
    /// Quotes admitted by the staleness floor, attributed to the winning `publisher` (edge/public).
    /// A rise in `publisher="public"` is the direct signal of the public backstop filling a gap.
    pub quotes_admitted: IntCounterVec,
    /// Quote `source_ts` ticks *won*: the once-per-tick first delivery, attributed to the winning
    /// `publisher` class. Every tick counts exactly once — a mirror's copy or the leader's later
    /// in-tick contents never re-count it, and a tick the public feed never delivers still counts
    /// for the edge (the walkover) — so `edge / sum` is the published DZ win rate. Contrast
    /// [`quote_lead_ns`](Self::quote_lead_ns), which samples only in-tick head-to-head contests
    /// (at most one per tick, consumed by whichever follower arrives first — a mirror's sub-ms
    /// copy usually) and is a dedup diagnostic, not a win rate. `source_ts == 0` sentinel quotes
    /// bypass the floor and are not counted.
    pub quote_ticks_won: IntCounterVec,
    /// Quotes dropped by the staleness floor (stale tick, non-leader, or a repeat of the leader's last
    /// quote — collapsed).
    pub quotes_dropped: IntCounterVec,
    /// Trades admitted by the windowed dedup, attributed to the winning `publisher` (edge/public) —
    /// the trade-side mirror of [`quotes_admitted`].
    pub trades_admitted: IntCounterVec,
    /// Trades dropped by the windowed dedup (a duplicate `trade_id` still inside the window).
    pub trades_dropped: IntCounterVec,
    /// Trades forwarded with the `trade_id == 0` sentinel, bypassing the dedup window.
    pub trades_no_id: IntCounterVec,
    /// Zero-id trades forwarded from a second publisher for a `(venue, symbol)` another publisher
    /// already owns — the tape is double-printing, since a bypassed sentinel has no window to
    /// collapse against. `Coordinated` venues only: a `Sticky` venue's single-emitter guarantee comes
    /// from the tape gate upstream, which makes this latch redundant there and — since it cannot see a
    /// gate-approved handover — wrong.
    pub trades_no_id_conflict: IntCounterVec,
    /// Instrument definitions dropped as an exact content repeat of the last one broadcast for the
    /// `(venue, symbol)` - the mirrored publishers' identical refdata bursts collapsing.
    pub instruments_dropped: IntCounterVec,
    /// A `(publisher, instrument)` already revealed under one wire Source ID named a DIFFERENT one
    /// on a later message — a real publisher defect (this plan's own fixtures prove one exists), not
    /// a decode issue. Counted, and re-announced under the new id rather than silently kept pinned
    /// to the first one seen, or the new venue would never get a definition anywhere. Labelled by
    /// the NEW (post-change) venue.
    pub source_id_changed: IntCounterVec,
    /// Quote-tick *cross-publisher* contest lead time (ns): on a `source_ts` tick another publisher
    /// already led, how far ahead the leader was when this publisher's first copy arrived, labelled
    /// by the `winner` **and** `loser` (edge/public). Its `_count` is the head-to-head contest
    /// count. Labelling both ends keeps an edge-vs-edge mirror race (small, sub-ms leads in a
    /// multi-mirror deployment) from diluting the headline edge-vs-public margin: the buckets of
    /// `{winner="edge",loser="public"}` are the margin by which DZ (edge) beats the public feed,
    /// while `{winner="edge",loser="edge"}` is the inter-mirror skew. See [`LEAD_NS_BUCKETS`].
    pub quote_lead_ns: HistogramVec,
    /// Trade *cross-publisher* contest lead time (ns): when a duplicate `trade_id` arrives from a
    /// different publisher than the one that first delivered it, how far ahead the first was,
    /// labelled by the `winner` and `loser` (see [`quote_lead_ns`](Self::quote_lead_ns)).
    pub trade_lead_ns: HistogramVec,
    /// MBO `depth` snapshots admitted by the staleness floor, attributed to the winning `publisher`
    /// (edge/public) — the depth mirror of [`quotes_admitted`]. Per-publisher books race on one floor
    /// per (venue, symbol); a rise here for a given publisher class shows which transport is currently
    /// leading the reconstructed book.
    pub depth_admitted: IntCounterVec,
    /// MBO `depth` `source_ts` ticks *won* — the depth mirror of
    /// [`quote_ticks_won`](Self::quote_ticks_won) (for depth, the `source_ts == 0` empty-anchor
    /// tick is real and counts).
    pub depth_ticks_won: IntCounterVec,
    /// MBO `depth` snapshots dropped by the staleness floor (stale tick, non-leader publisher's
    /// redundant book, or the leader's exact content repeat — the cross-publisher collapse),
    /// attributed to the `publisher` class whose copy was dropped — the symmetric counterpart of
    /// [`depth_admitted`](Self::depth_admitted)'s winner attribution, so a lagging publisher (who is
    /// *losing* the book race) is directly visible.
    pub depth_dropped: IntCounterVec,
    /// Depth-floor entries cleared by the session-reset escape hatch, by `reason`
    /// (`end_of_session` / `instrument_reset` / `source_id_changed`). A venue restarting its event clock below the
    /// latched high-water would otherwise wedge depth permanently; see
    /// [`crate::ingest::arbiter::Arbiter::reset_depth_floor_for_symbol`].
    pub depth_floor_resets: IntCounterVec,
    /// Depth *cross-publisher* contest lead time (ns): when a second publisher's book snapshot arrives
    /// at a `source_ts` tick the leader already opened, how far ahead the leader was, labelled by the
    /// `winner` and `loser` — the depth mirror of [`quote_lead_ns`](Self::quote_lead_ns).
    pub depth_lead_ns: HistogramVec,
    /// `depth` rejected for an implausibly-far-future `source_ts` before it could advance the floor.
    pub depth_future_rejected: IntCounterVec,
    /// Quotes rejected for an implausibly-far-future `source_ts` before they could advance the floor.
    pub quotes_future_rejected: IntCounterVec,
    /// Quotes forwarded with the `source_ts == 0` "not available" sentinel (bypass the floor).
    pub quotes_no_source_ts: IntCounterVec,
    /// Quotes admitted on the `Venue Update ID` (a key in the ID regime; see
    /// [`crate::ingest::arbiter::UpdateIdFloor`]). Also counted in `dz_quotes_admitted_total`.
    pub quotes_update_id_admitted: IntCounterVec,
    /// Quotes dropped on the `Venue Update ID`, by `reason`: `duplicate` (the same ID again — the
    /// steady state of a second path), `conflict` (the same ID with other prices or sizes, counts left out: a path is not
    /// carrying a venue counter, for example nonzero padding from an encoder older than the field),
    /// `stale` (an older ID), `regime` (an ID-less copy on a key in
    /// the ID regime; above zero for long outside a rollout means a publisher of that key is not
    /// filling the field), `jump` (a forward jump past `--arb-quote-id-max-jump`) and `skew` (the
    /// same ID scaled under other exponents: two definitions of the instrument in flight, which
    /// disables nothing). Also counted in `dz_quotes_dropped_total`.
    pub quotes_update_id_dropped: IntCounterVec,
    /// `SourceKey`s that stopped using the `Venue Update ID` after a `conflict`, for
    /// `QUOTE_ID_DISABLE_NS`; their quotes take the `source_ts` floor or bypass meanwhile.
    pub quotes_update_id_disabled: IntCounterVec,
    /// Quote keys whose `Venue Update ID` state was cleared, by `reason`: `regime_timeout` (no ID
    /// admitted for the regime timeout, and an ID-less quote took the key back to the `source_ts`
    /// floor), `corroborated_jump` (a second path confirmed a jump past the cap) and `venue_reset`
    /// (the first ID after the timeout still compares as older, or as a jump past the cap: the venue
    /// restarted its counter, or a forged ID held the key). A key that was only quiet reopens without
    /// a count, even after a lone stale copy.
    pub quote_floor_resets: IntCounterVec,
    /// Nanoseconds between the two paths' copies of one **matched trade**, on our own receive clock —
    /// the series `--arb-transfer-margin-us` is read off. Fed only by
    /// [`crate::ingest::path_race::PathRace`] pairs, never by a dropped copy's inter-path phase.
    pub path_lead_ns: HistogramVec,
    /// Authority transfers by `reason` (initial/health/health_revert/silence/margin) and whether the
    /// handover `rebaselined` the consumer (`yes`/`no`). A sustained re-baselining rate means the
    /// thresholds are too loose.
    pub path_transfers: IntCounterVec,
    /// Health overrides held against an early revert, by how the hold ended
    /// (`natural`/`deadline`/`incomplete`).
    pub book_revert_holds: IntCounterVec,
    /// Handovers between paths of a `shared_batch_id` scope that found the two books different at
    /// an equal committed slot, and so re-baselined.
    pub book_path_divergence: IntCounterVec,
    /// Trade-tape ownership moving from one of a venue's **feed rows** to another (the reconciler's
    /// decision, on a subscription change). Each move is a window in which a print may double or
    /// drop, so a sustained rate means subscriptions are flapping.
    pub tape_owner_changes: IntCounterVec,
    /// Trade-tape ownership moving from one **path** to another within a venue — the path-level twin of
    /// [`tape_owner_changes`](Self::tape_owner_changes), and the same read: each transfer is a window
    /// where a print may double or drop.
    pub tape_path_transfers: IntCounterVec,
    /// Prints the per-venue tape gate dropped as a non-serving path's copy. Its own counter rather than
    /// folded into [`trades_dropped`](Self::trades_dropped): on a `Sticky` venue the steady state is
    /// the challenger path's whole feed, so mixing the two would hide a gate holding the tape against
    /// the path that should have it inside expected noise.
    pub tape_path_dropped: IntCounterVec,
    /// Markets each `path` is currently authoritative for. Split across paths means the venue's
    /// authority is fragmented; all on one path is the steady state.
    pub path_markets_held: IntGaugeVec,
    /// Trades an `path` delivered that its peer never did inside the match window — a drop on one path,
    /// or a genuine one-sided print. The denominator for how much of the election's evidence is being
    /// lost; a rate near the trade rate means the paths are barely pairing at all.
    pub path_unmatched_trades: IntCounterVec,
    /// Incremental `book` batches the authority gate did not publish, by the `publisher` class whose
    /// copy was dropped: a non-authoritative path's copy, or a batch withheld while a market waits for
    /// its new path to close a logical event. In steady state this is the challenger's whole feed, so
    /// it tracks its message rate rather than any fault.
    pub book_dropped: IntCounterVec,
    /// Markets evicted from the `book` authority gate's tracked set because the cap was reached. The
    /// key is wire-supplied, so this is the forged-market backstop: an evicted market loses its replay
    /// bootstrap, and its next batch re-baselines the consumer from whatever it accumulates again.
    pub book_markets_evicted: IntCounterVec,
    /// Removed order ids an MBO book forgot at its resurrection-guard cap. Non-zero reopens the
    /// resurrection path for a copy arriving later than that many removals.
    pub mbo_removed_evicted: IntCounter,
    /// Order-level `book` events collapsed because another publisher delivered the same venue event
    /// first. In steady state this is the whole feed of every publisher but the fastest, so it is a
    /// throughput figure rather than a fault.
    pub book_events_deduped: IntCounterVec,
    /// Two publishers reported the same venue event with different resulting state: the identity
    /// matched and the content did not, which is the signature of a book that has silently drifted.
    /// Any sustained non-zero rate is a correctness alarm.
    pub mbo_path_disagreement: IntCounterVec,
    /// Order-level changes dropped because the market had already published that order as gone — a
    /// lagging publisher's stale copy, refused so it cannot resurrect a dead order. This is the guard
    /// order-level racing rests on, so a non-zero rate is the guard working, not a fault.
    pub book_resurrections_dropped: IntCounterVec,
    /// Markets forced to re-baseline, by `reason`: `disagreement` (two paths claimed different
    /// resting state for one order) and `dropped_batch` (the single-path gate dropped a batch from
    /// the path the consumer was following). The `mbo_` in the name is historical.
    pub mbo_forced_rebaselines: IntCounterVec,
    /// Order-level changes refused because the batch carrying them is older than its channel's
    /// retention window — a link returning with a backlog, or a forged replay. Expected to spike once
    /// per recovery and sit at zero otherwise.
    pub mbo_events_past_frontier: IntCounterVec,
    /// Order-level changes refused because they are older than the last change the market published
    /// for that same order. The lagging-copy case the retention window is too coarse to catch, and
    /// what keeps a stale copy of a partially-filled order from reading as a size disagreement.
    pub mbo_events_stale: IntCounterVec,
    /// Batches whose venue stamp was too far ahead of their channel's newest to advance it. The batch
    /// is still processed; a sustained rate means the forward bound is being hit by ordinary jitter
    /// and `--arb-book-ts-jump-secs` is too tight.
    pub mbo_frontier_bounded: IntCounterVec,
    /// Channel frontiers re-seated from the batches actually arriving, because the newest stamp had
    /// stopped moving. One per genuine gap, session restart or clock jump.
    pub mbo_frontier_reseats: IntCounterVec,
    /// Removed-order entries forgotten by the process-wide ceiling rather than by age. Non-zero means
    /// the retention window is holding more than the host was sized for; the guard's reach is shorter
    /// than the window claims for as long as it lasts.
    pub mbo_guard_ceiling_evictions: IntCounter,
    /// Removed orders the resurrection guard holds across every tracked market, against the
    /// process-wide ceiling. The headroom to watch: it is readable long before the guard runs out of it.
    pub mbo_guarded_tombstones: IntGauge,
    /// The largest removed population any single market holds, against the same process-wide ceiling.
    /// Alert on this rather than on the aggregate: one market walking away from the rest is flat
    /// headroom on the sum. Unlabelled: the market is wire-supplied and there are up to 16,384 of them.
    pub mbo_guarded_tombstones_max: IntGauge,

    // --- Market-by-price processor (per `venue`) ---
    /// One publisher-and-channel's books discarded on a datagram-header `Reset Count` change.
    pub mbp_channel_resets: IntCounterVec,
    /// Cross-instrument delta-buffer budget overflows; each dropped the largest instrument's buffer.
    /// Sustained means the publisher's snapshot period is too long for this host's memory budget.
    pub mbp_buffer_overflows: IntCounterVec,
    /// One book's own delta buffer overflowed: it held `pricebook`'s `MAX_BUFFERED_DELTAS` deltas
    /// with no snapshot arriving to anchor them, so the buffer was dropped and the book marked
    /// `Gap`. Separate from the cross-instrument budget above — that is the host's memory ceiling
    /// across books, this is one instrument whose rotation never came.
    pub mbp_book_buffer_overflows: IntCounterVec,
    /// A book discarded because its per-book price-level cap was hit — a malformed or forged feed,
    /// never packet loss. Deliberately not counted as a sequence gap: the cause and the resulting
    /// status differ, and merging them would read a hostile book as a lossy network.
    pub mbp_level_overflows: IntCounterVec,
    /// `SnapshotLevel` with no open group to route it to — a publisher interleaving snapshot groups,
    /// or a lost `SnapshotBegin`. Excludes the groups the processor itself declines to route: those
    /// are `mbp_declined_rotation_levels` and `mbp_snapshot_levels_dropped`.
    pub mbp_orphan_snapshot_levels: IntCounterVec,
    pub mbp_declined_rotation_levels: IntCounterVec,
    /// How many levels a declined **complete** rotation declared above what the book holds. The
    /// jitter tolerance the re-anchor threshold allows is a few levels, so this is what shows a
    /// publisher shipping short complete-flagged groups before any of them crosses it.
    pub mbp_declined_rotation_shortfall: HistogramVec,
    /// Books forced out of `Ready` without installing anything, by `reason`. A declined rotation
    /// is the only place a short install can be caught, and once caught the book has to stop
    /// serving those levels — see `PriceBook::force_resync`.
    pub mbp_reanchor: IntCounterVec,
    /// Snapshot groups that installed, by whether the publisher declared the book `complete`
    /// (`depth_bound == 0`) or `bounded`.
    pub mbp_snapshot_installs: IntCounterVec,
    /// Installs that left the book with fewer levels than it held. Zero by construction on a cold
    /// rebuild, so this is a rotation replacing a live book with a smaller one.
    pub mbp_install_shrank_book: IntCounterVec,
    /// Wire `BookClear`s the book applied, by `scope`. A whole-side clear the publisher never
    /// repopulates produces the same shape as a short install, so the two need telling apart.
    pub mbp_book_clears: IntCounterVec,
    /// Levels of a group the processor deliberately did not route, by `reason`. Expected traffic,
    /// counted apart from the orphan series so that one stays alertable.
    pub mbp_snapshot_levels_dropped: IntCounterVec,
    /// Deltas discarded as duplicates (`seq` at or below the applied baseline). A `Ready` book
    /// emitting nothing but duplicates is the signature of a baseline installed above the
    /// publisher's real counter, which only a routed `Reset Count` clears — so this is the one
    /// series that surfaces that wedge.
    pub mbp_duplicate_deltas: IntCounterVec,
    /// Logical events abandoned because their buffered changes outgrew the accumulator's cap —
    /// counted per accumulator, so one event on a mirrored market scores up to once per path plus
    /// once for the replay map. The serving path re-baselines the market at its next close, so each
    /// one costs connected consumers one extra `Clear`-led re-baseline.
    pub book_events_abandoned: IntCounterVec,
    /// Times a market's replay entry stopped being a complete book, so new subscribers stopped
    /// being bootstrapped with it. Market-labelled, which no other series is.
    pub book_bootstrap_lost: IntCounterVec,
    /// Markets currently withheld from every new subscriber's bootstrap for want of a complete
    /// book. `1` per market while it lasts; the `other` bucket counts past the label cap.
    pub book_bootstrap_withheld: IntGaugeVec,
    /// Closing batches a publish gate refused (mid-rotation, gapped, not yet revealed). The
    /// instrument stays owed its close and is retried at the next boundary; a sustained rate means
    /// one path is holding markets it cannot publish.
    pub mbp_closes_refused: IntCounterVec,
    /// `BatchBoundary` naming a slot at or below the one its channel had already committed. It is
    /// ignored — no event closes on it, the slot does not move — so a consumer's committed slot
    /// never moves backwards; a non-zero rate is one path's boundary stream naming a slot it had
    /// already passed.
    pub mbp_slot_regressions: IntCounterVec,
    /// Crossed inside markets observed at a `BatchBoundary`. Observability only; never acted on.
    pub mbp_crossed: IntCounterVec,
    /// Publisher `Action`-vs-quantity disagreements by `kind`. Never changes the applied result.
    pub mbp_divergence: IntCounterVec,

    // --- WebSocket sink ---
    /// Currently-connected WebSocket clients.
    pub ws_clients: IntGauge,
    /// Connection attempts by `outcome` (accepted/rejected).
    pub ws_connections: IntCounterVec,
    /// Messages forwarded to clients, by `kind` (quote/trade/midpoint/depth/status/instrument).
    pub ws_messages_sent: IntCounterVec,
    /// Bytes forwarded to clients, by `kind` (sum of serialized JSON payload lengths).
    pub ws_bytes_sent: IntCounterVec,
    /// Times a client fell behind and the broadcast dropped messages for it (`Lagged`).
    pub ws_client_lagged: IntCounter,
    /// Book-repair passes run for a client that lagged or missed a serializer loss (which also
    /// moves [`Self::ws_serializer_lagged`], never [`Self::ws_client_lagged`]). Counts the **pass**, not the re-baselines it
    /// wrote: a pass over a client whose filters match no baselined market sends nothing, which is
    /// the ordinary case on a deployment carrying no book-bearing feed at all. Counting the frames
    /// instead would make this metric silent exactly where it is read from — the pace, below.
    ///
    /// Paced per client (`sinks::ws::LAG_REPAIR_MIN_INTERVAL`), so this is **below**
    /// [`Self::ws_client_lagged`] whenever a client is lagging faster than it can be repaired; the
    /// difference is the lag events that were coalesced into a later repair, not lost ones. Only
    /// while [`Self::ws_serializer_lagged`] is flat: each serializer loss adds a pass per book
    /// client and no client lag. A ratio
    /// near 1 with a high lag count means many separate slow moments; a ratio far below 1 means one
    /// client is continuously behind, which is a consumer or link problem — the repair itself is
    /// bounded either way.
    pub ws_lag_repairs: IntCounter,
    /// Times the single serializer task fell behind the backbone and dropped messages (`Lagged`).
    /// Distinct from [`Self::ws_client_lagged`]: this is a global stall (every client misses those
    /// messages), not one slow consumer, so it must not hide behind the per-client counter.
    pub ws_serializer_lagged: IntCounter,
    /// Inbound control messages, by `kind` (ping/subscribe/unsubscribe/error).
    pub ws_inbound: IntCounterVec,
    /// Clients disconnected for exceeding the inbound rate limit.
    pub ws_rate_limited: IntCounter,
    /// Clients reaped for crossing the idle timeout.
    pub ws_idle_timeout: IntCounter,
    /// Market bootstraps a client's join withheld because the market was mid-event, by `venue` and
    /// how the wait ended: `complete` (the event closed, the normal case, sub-second) or `deadline`
    /// (it did not, so the client was bootstrapped from the last complete state anyway). A market
    /// with no complete book anywhere in this process is never released and never counted here —
    /// there is nothing honest to send it.
    pub ws_bootstrap_withheld: IntCounterVec,
    /// Book frames a client was not sent, by `venue` and `reason`: `watermark` (the batch is
    /// already in the bootstrap or repair this client was just handed), `awaiting` (the market is
    /// still withheld) or `repair` (a repair is owed and will carry the batch). Both are correct in the small and pathological in the large — a market whose
    /// `awaiting` drops never stop is a client dark on that book.
    pub ws_frames_dropped: IntCounterVec,

    // --- Hyperliquid-compatible sink (on by default, at loopback) ---
    /// Currently-connected clients of the Hyperliquid-compatible sink.
    pub hl_sink_clients: IntGauge,
    /// Frames sent by the Hyperliquid-compatible sink, by `channel` (l2Book/l4Book/trades/bbo).
    pub hl_sink_messages: IntCounterVec,
    /// What the Hyperliquid-compatible sink did not send, by `reason`: `prepare_lagged` (the shared
    /// stage fell behind the backbone — every client missed those batches), `client_lagged` (one slow
    /// consumer), `ambiguous_market` (two markets share a `coin`, so one of them is not served).
    pub hl_sink_dropped: IntCounterVec,
    /// Market price-folds the Hyperliquid-compatible sink performed. The fold is O(resting orders)
    /// and is the sink's dominant cost, so this is what says whether it is being paid once per batch
    /// (correct) or once per client per batch.
    pub hl_sink_folds: IntCounter,

    // --- Binance-compatible sink (on by default, at loopback) ---
    /// Currently-connected clients of the Binance-compatible sink.
    pub binance_sink_clients: IntGauge,
    /// Frames sent by the Binance-compatible sink, by `stream` kind (bookTicker/aggTrade/trade).
    pub binance_sink_messages: IntCounterVec,
    /// What the Binance-compatible sink did not send, by `reason`: `client_lagged` (one slow consumer
    /// missed messages), `prepare_lagged` (the shared stage fell behind the broadcast, so every
    /// client missed them) or `unknown_aggressor` (a print with no aggressor side, which Binance's
    /// schema cannot express).
    pub binance_sink_dropped: IntCounterVec,

    // --- Kalshi-compatible sink (on by default, at loopback) ---
    /// Currently-connected clients of the Kalshi-compatible sink.
    pub kalshi_sink_clients: IntGauge,
    /// Frames sent by the Kalshi-compatible sink, by message `type`.
    pub kalshi_sink_messages: IntCounterVec,
    /// What the Kalshi-compatible sink did not serve, by `reason`: `client_lagged` (one slow client
    /// skipped a `seq`), `prepare_lagged` (the shared stage fell behind the broadcast and re-read every
    /// book), `evicted` (a book dropped to stay within the stage's market cap), `out_of_range` (a
    /// price no binary contract can have) or `unknown_aggressor`.
    pub kalshi_sink_dropped: IntCounterVec,

    /// Venue-compatible sinks whose task ended, by `sink`. Each stays off until restart.
    pub venue_sink_exits: IntCounterVec,

    // --- Public WS inputs (per-venue backstops; off by default) ---
    /// Input health per `venue`: 1 while the public WebSocket session is connected, 0 while
    /// down/reconnecting.
    pub ws_input_up: IntGaugeVec,
    /// Public WS (re)connect cycles per `venue` — incremented each time a session ends or a connect
    /// attempt fails and the input backs off to retry.
    pub ws_input_reconnects: IntCounterVec,
    /// Public WS frames that failed to decode (undecodable envelope; dropped best-effort), by `venue`.
    pub ws_input_decode_errors: IntCounterVec,
    /// Business messages decoded from the public WS and emitted through the arbiter, by `venue` and
    /// `kind` (quote/trade).
    pub ws_input_messages: IntCounterVec,

    // --- Shred forwarder ---
    /// Shred datagrams received per source `group`.
    pub shred_datagrams_received: IntCounterVec,
    /// Total bytes received per source `group` (sum of shred datagram lengths).
    pub shred_datagram_bytes: IntCounterVec,
    /// Shred datagrams dropped at the receiver per `group` (forwarder queue full — backpressure).
    pub shred_receiver_dropped: IntCounterVec,
    /// Shred datagrams that entered the dedup/forward gate.
    pub shred_processed: IntCounter,
    /// Shred datagrams successfully parsed (signature/slot/index extracted).
    pub shred_parsed: IntCounter,
    /// Shred datagrams that could not be parsed (forwarded undeduped, loss-averse).
    pub shred_unparsed: IntCounter,
    /// Shred datagrams forwarded to destinations.
    pub shred_forwarded: IntCounter,
    /// Shred datagrams dropped by the dedup/sigverify gate.
    pub shred_dropped: IntCounter,
    /// Shreds whose leader signature verified (sigverify mode only).
    pub shred_verify_ok: IntCounter,
    /// Shreds dropped fail-closed for want of a known slot leader (sigverify mode only).
    pub shred_no_leader: IntCounter,
    /// Slots currently tracked by the dedup window.
    pub shred_dedup_tracked_slots: IntGauge,
    /// Cross-group shred contests won, by the multicast `winner` group that delivered first. Each
    /// increment is a duplicate from a *different* group dropped because this group's copy already
    /// forwarded — the head-to-head "this group beat the others" count.
    pub shred_wins: IntCounterVec,
    /// Cross-group shred contest lead time (ns): when a duplicate arrives from a different group
    /// than the one that first forwarded the shred, how far ahead the winner was, labelled by the
    /// `winner` group. See [`LEAD_NS_BUCKETS`].
    pub shred_lead_ns: HistogramVec,
    /// Per-destination forward sends, by `dest` and `outcome` (ok/error).
    pub shred_sends: IntCounterVec,
    /// Bytes successfully forwarded to each destination, by `dest` (sum of datagram lengths on a
    /// successful send; a failed send delivers nothing and is not counted here).
    pub shred_bytes_sent: IntCounterVec,

    // --- Source registry (`ingest::sources`) ---
    /// Distinct Source IDs seen with no registry row.
    pub unregistered_sources: IntCounter,
    /// Messages labelled `UNREGISTERED` because the distinct-unregistered-ID cap was reached.
    pub unregistered_source_labels_capped: IntCounter,
    /// Messages from a feed row that declares a `source_id` but stamp a different one, by the row's
    /// `venue` and `category`. Expect zero: anything else is a wrong declaration or a publisher
    /// stamping the wrong ID, and that row's health and status are reported under the wrong engine.
    pub source_id_mismatch: IntCounterVec,

    // --- Query API history writer (`ingest::reconcile::feed_history`) ---
    /// Trades dropped rather than stored because the catalog carries no `instrument` for the exact
    /// `(venue, channel, instrument_id)` the message names - a definition race (or, on an
    /// unauthenticated wire, a forged identity). Belt-and-braces: keying `history::Key` straight off
    /// the message should make this rare to never for an edge trade, whose own processor already
    /// gates emission on holding that definition. Should stay flat at zero; a nonzero rate is a
    /// venue quietly losing history the way the defect this metric was added for did, invisible
    /// anywhere else.
    pub history_unattributable_trades: IntCounterVec,
    /// Times the history writer fell behind the post-arbiter broadcast and dropped messages
    /// (`Lagged`) - the history-store counterpart of `dz_ws_serializer_lagged_total`. A gap here is a
    /// hole in the rolling window, not a crash.
    pub history_feed_lagged: IntCounter,
    /// Always `1`, labelled with the lowercase hex SHA-256 of the feed-registry document this
    /// process installed, so a fleet query can tell which hosts run which document.
    pub feed_registry_info: IntGaugeVec,
    /// Instrument symbols the market-data API will not serve, by venue and reason (`empty`,
    /// `too_long`, `outside_allowlist`), counted once per catalog write that changes the symbol.
    pub symbols_unservable: IntCounterVec,
    /// New instrument definitions refused at a cap, by `reason`: `publisher_cap` (one publisher's
    /// definitions) or `catalog_cap` (the shared instrument catalog).
    pub instruments_refused: IntCounterVec,
    /// Always `1`, labelled with the deployment profile this process runs (`--profile`).
    pub profile_info: IntGaugeVec,

    // --- The market-data server (`--market-data-bind`). Nothing records these while it is off. ---
    /// `1` while the market-data host is ready to serve, read from the latest snapshot at the time
    /// of the update, so a builder that stops turns it to `0`.
    pub market_data_ready: IntGauge,
    /// How old the snapshot the server answers from is.
    pub market_data_snapshot_age_seconds: Gauge,
    /// How long the last snapshot build took, copies and indexing included.
    pub market_data_build_seconds: Gauge,
    /// The longest hold of each ingest store's lock in the last build (`store`: `instruments`,
    /// `quote_map`, `books`, `depth`, ...).
    pub market_data_lock_hold_seconds: GaugeVec,
    /// Instruments in the latest snapshot.
    pub market_data_entries: IntGauge,
    /// `1` while an allowlisted channel is warm, per `code` and `channel`.
    pub market_data_channel_warm: IntGaugeVec,
    /// Responses by status.
    pub market_data_requests: IntCounterVec,
    /// Connections open on the market-data listener.
    pub market_data_connections: IntGauge,
    /// Connections over the cap, answered `429` and closed.
    pub market_data_shed: IntCounter,
    /// Allowlist reloads refused, the previous allowlist kept.
    pub market_data_allowlist_reload_errors: IntCounter,
    /// Symbols more than one served instrument shares, per venue id.
    pub market_data_ambiguous_symbols: IntGaugeVec,
    /// `EndOfSession`s seen on an allowlisted channel, per `code` and `channel`. Not a halt.
    pub market_data_end_of_session: IntCounterVec,
    /// Request heads refused for their framing, by `reason`.
    pub market_data_framing_refused: IntCounterVec,
}

/// Build an [`IntCounterVec`] and register it, panicking on a registration error (a duplicate name
/// or bad label set is a programming bug, surfaced loudly at startup).
fn counter_vec(reg: &Registry, name: &str, help: &str, labels: &[&str]) -> IntCounterVec {
    let c = IntCounterVec::new(Opts::new(name, help), labels).expect("valid counter vec");
    reg.register(Box::new(c.clone()))
        .expect("register counter vec");
    c
}

fn counter(reg: &Registry, name: &str, help: &str) -> IntCounter {
    let c = IntCounter::with_opts(Opts::new(name, help)).expect("valid counter");
    reg.register(Box::new(c.clone())).expect("register counter");
    c
}

fn gauge_vec(reg: &Registry, name: &str, help: &str, labels: &[&str]) -> IntGaugeVec {
    let g = IntGaugeVec::new(Opts::new(name, help), labels).expect("valid gauge vec");
    reg.register(Box::new(g.clone()))
        .expect("register gauge vec");
    g
}

fn gauge(reg: &Registry, name: &str, help: &str) -> IntGauge {
    let g = IntGauge::with_opts(Opts::new(name, help)).expect("valid gauge");
    reg.register(Box::new(g.clone())).expect("register gauge");
    g
}

fn float_gauge(reg: &Registry, name: &str, help: &str) -> Gauge {
    let g = Gauge::with_opts(Opts::new(name, help)).expect("valid gauge");
    reg.register(Box::new(g.clone())).expect("register gauge");
    g
}

fn float_gauge_vec(reg: &Registry, name: &str, help: &str, labels: &[&str]) -> GaugeVec {
    let g = GaugeVec::new(Opts::new(name, help), labels).expect("valid gauge vec");
    reg.register(Box::new(g.clone()))
        .expect("register gauge vec");
    g
}

fn histogram_vec(
    reg: &Registry,
    name: &str,
    help: &str,
    labels: &[&str],
    buckets: &[f64],
) -> HistogramVec {
    let h = HistogramVec::new(
        HistogramOpts::new(name, help).buckets(buckets.to_vec()),
        labels,
    )
    .expect("valid histogram vec");
    reg.register(Box::new(h.clone()))
        .expect("register histogram vec");
    h
}

impl Metrics {
    fn new() -> Self {
        let registry = Registry::new();

        // Linux process metrics (CPU, resident memory, open fds) — free via the `process` feature.
        #[cfg(target_os = "linux")]
        {
            let pc = prometheus::process_collector::ProcessCollector::for_self();
            registry
                .register(Box::new(pc))
                .expect("register process collector");
        }

        Self {
            datagrams_received: counter_vec(
                &registry,
                "dz_datagrams_received_total",
                "DZ Edge multicast datagrams received per publisher and port role",
                &["venue", "category", "kind", "publisher", "role"],
            ),
            datagram_bytes: counter_vec(
                &registry,
                "dz_datagram_bytes_total",
                "Total bytes received per publisher",
                &["venue", "category", "kind", "publisher"],
            ),
            socket_errors: counter_vec(
                &registry,
                "dz_socket_errors_total",
                "Socket/transport receive errors per publisher (each triggers a rejoin)",
                &["venue", "category", "kind", "publisher"],
            ),
            idle_rejoin: counter_vec(
                &registry,
                "dz_idle_rejoin_total",
                "Idle-rejoin watchdog firings per publisher",
                &["venue", "category", "kind", "publisher"],
            ),
            feed_up: gauge_vec(
                &registry,
                "dz_feed_up",
                "Feed health: 1 if any of the venue's publishers has market data up, 0 if all down",
                &["venue", "source_id"],
            ),
            feed_stale_ms: gauge_vec(
                &registry,
                "dz_feed_stale_ms",
                "Market-data staleness in ms: 0 while up; staleness at the last down transition",
                &["venue", "source_id"],
            ),
            receiver_up: gauge_vec(
                &registry,
                "dz_receiver_up",
                "Per-publisher receiver health: 1 if this publisher's market data is up, 0 if down",
                &["venue", "category", "kind", "publisher"],
            ),
            seq_events: counter_vec(
                &registry,
                "dz_seq_events_total",
                "Datagram-sequence classifications per feed (first/ok/duplicate/reset/stale)",
                &["venue", "category", "kind"],
            ),
            emit: counter_vec(
                &registry,
                "dz_emit_total",
                "Messages broadcast after dedup, by venue and kind",
                &["venue", "source_id", "kind"],
            ),
            quotes_admitted: counter_vec(
                &registry,
                "dz_quotes_admitted_total",
                "Quotes admitted by the staleness floor, by winning transport class (edge/public)",
                &["venue", "transport"],
            ),
            quote_ticks_won: counter_vec(
                &registry,
                "dz_quote_ticks_won_total",
                "Quote source_ts ticks won (first delivery of each tick), by transport class \
                 (edge/public); every tick counts exactly once, so edge/sum is the published \
                 win rate",
                &["venue", "transport"],
            ),
            quotes_dropped: counter_vec(
                &registry,
                "dz_quotes_dropped_total",
                "Quotes dropped by the staleness floor",
                &["venue"],
            ),
            trades_admitted: counter_vec(
                &registry,
                "dz_trades_admitted_total",
                "Trades admitted by the windowed dedup, by winning transport class (edge/public)",
                &["venue", "transport"],
            ),
            trades_dropped: counter_vec(
                &registry,
                "dz_trades_dropped_total",
                "Trades dropped by the windowed dedup",
                &["venue"],
            ),
            instruments_dropped: counter_vec(
                &registry,
                "dz_instruments_dropped_total",
                "Instrument definitions dropped as an exact repeat of the last broadcast content",
                &["venue"],
            ),
            source_id_changed: counter_vec(
                &registry,
                "dz_source_id_changed_total",
                "A publisher named a different wire Source ID for an already-revealed instrument; \
                 re-announced under the new id, labelled by it",
                &["venue"],
            ),
            quote_lead_ns: histogram_vec(
                &registry,
                "dz_quote_lead_ns",
                "Nanoseconds the winning publisher led the losing duplicate by, per quote-tick \
                 cross-publisher contest, by winner and loser (edge/public). Splitting on both ends \
                 keeps an edge-vs-edge mirror race out of the headline edge-vs-public margin: \
                 {winner=\"edge\",loser=\"public\"} is 'DZ beats the public feed'.",
                &["venue", "winner", "loser"],
                LEAD_NS_BUCKETS,
            ),
            trade_lead_ns: histogram_vec(
                &registry,
                "dz_trade_lead_ns",
                "Nanoseconds the winning publisher led the losing duplicate by, per trade \
                 cross-publisher contest, by winner and loser (edge/public). See dz_quote_lead_ns \
                 for why both ends are labelled.",
                &["venue", "winner", "loser"],
                LEAD_NS_BUCKETS,
            ),
            depth_admitted: counter_vec(
                &registry,
                "dz_depth_admitted_total",
                "MBO depth admitted by the staleness floor, by winning transport class (edge/public)",
                &["venue", "transport"],
            ),
            depth_ticks_won: counter_vec(
                &registry,
                "dz_depth_ticks_won_total",
                "MBO depth source_ts ticks won (first delivery of each tick), by transport class \
                 (edge/public); the depth mirror of dz_quote_ticks_won_total",
                &["venue", "transport"],
            ),
            depth_dropped: counter_vec(
                &registry,
                "dz_depth_dropped_total",
                "MBO depth dropped by the staleness floor, by the transport class whose copy was dropped",
                &["venue", "transport"],
            ),
            depth_floor_resets: counter_vec(
                &registry,
                "dz_depth_floor_resets_total",
                "Depth-floor entries cleared by the session-reset escape hatch, by reason",
                &["venue", "reason"],
            ),
            depth_lead_ns: histogram_vec(
                &registry,
                "dz_depth_lead_ns",
                "Nanoseconds the winning publisher led the losing duplicate by, per depth \
                 cross-publisher contest, by winner and loser (edge/public). See dz_quote_lead_ns \
                 for why both ends are labelled.",
                &["venue", "winner", "loser"],
                LEAD_NS_BUCKETS,
            ),
            depth_future_rejected: counter_vec(
                &registry,
                "dz_depth_future_rejected_total",
                "MBO depth rejected for an implausibly-far-future source_ts",
                &["venue"],
            ),
            quotes_future_rejected: counter_vec(
                &registry,
                "dz_quotes_future_rejected_total",
                "Quotes rejected for an implausibly-far-future source_ts",
                &["venue"],
            ),
            quotes_no_source_ts: counter_vec(
                &registry,
                "dz_quotes_no_source_ts_total",
                "Quotes forwarded with the source_ts==0 sentinel (floor bypassed)",
                &["venue"],
            ),
            quotes_update_id_admitted: counter_vec(
                &registry,
                "dz_quotes_update_id_admitted_total",
                "Quotes admitted on the venue update id (key in the id regime)",
                &["venue"],
            ),
            quotes_update_id_dropped: counter_vec(
                &registry,
                "dz_quotes_update_id_dropped_total",
                "Quotes dropped on the venue update id, by reason \
                 (duplicate/conflict/stale/regime/jump/skew)",
                &["venue", "reason"],
            ),
            quotes_update_id_disabled: counter_vec(
                &registry,
                "dz_quotes_update_id_disabled_total",
                "Sources that stopped using the venue update id for a while after a conflict",
                &["venue"],
            ),
            quote_floor_resets: counter_vec(
                &registry,
                "dz_quote_floor_resets_total",
                "Quote keys whose venue update id state was cleared, by reason \
                 (regime_timeout/corroborated_jump/venue_reset)",
                &["venue", "reason"],
            ),
            path_lead_ns: histogram_vec(
                &registry,
                "dz_path_lead_ns",
                "Nanoseconds between the two paths' copies of one matched trade, on our own receive \
                 clock. The series the re-election thresholds are read off.",
                &["venue", "winner"],
                LEAD_NS_BUCKETS,
            ),
            path_transfers: counter_vec(
                &registry,
                "dz_path_authority_transfers_total",
                "Authority transfers by reason (initial/health/health_revert/silence/margin) and \
                 whether the handover re-baselined the consumer (rebaselined=yes/no).",
                &["venue", "reason", "rebaselined"],
            ),
            book_revert_holds: counter_vec(
                &registry,
                "dz_book_revert_holds_total",
                "Health overrides whose revert to the leader was held, by how the hold ended \
                 (natural/deadline/incomplete).",
                &["venue", "release"],
            ),
            book_path_divergence: counter_vec(
                &registry,
                "dz_book_path_divergence_total",
                "Handovers between paths declared to share batch_id that found different books at \
                 an equal committed slot, and re-baselined instead.",
                &["venue"],
            ),
            path_markets_held: gauge_vec(
                &registry,
                "dz_path_markets_held",
                "Markets each path is currently authoritative for.",
                &["venue", "path"],
            ),
            tape_owner_changes: counter_vec(
                &registry,
                "dz_tape_owner_changes_total",
                "Trade-tape ownership moving between a venue's feed rows on a subscription change. \
                 Each move is a window in which a print may double or drop.",
                &["venue"],
            ),
            tape_path_transfers: counter_vec(
                &registry,
                "dz_tape_path_transfers_total",
                "Trade-tape ownership moving between a venue's paths. The path-level twin of \
                 dz_tape_owner_changes_total.",
                &["venue"],
            ),
            tape_path_dropped: counter_vec(
                &registry,
                "dz_tape_path_dropped_total",
                "Prints the per-venue tape gate dropped as a non-serving path's copy. In steady state \
                 this is the challenger path's whole print feed.",
                &["venue"],
            ),
            mbp_channel_resets: counter_vec(
                &registry,
                "dz_mbp_channel_resets_total",
                "Publisher-and-channel book state discarded on a datagram-header Reset Count change",
                &["venue"],
            ),
            mbp_buffer_overflows: counter_vec(
                &registry,
                "dz_mbp_buffer_overflows_total",
                "Cross-instrument delta-buffer budget overflows; the largest instrument's buffer \
                 was dropped. Sustained means the snapshot period is too long for this host.",
                &["venue"],
            ),
            mbp_book_buffer_overflows: counter_vec(
                &registry,
                "dz_mbp_book_buffer_overflows_total",
                "One book's delta buffer overflowed with no snapshot to anchor it; the buffer was \
                 dropped, the book marked Gap and the market failed over to a peer",
                &["venue"],
            ),
            mbp_level_overflows: counter_vec(
                &registry,
                "dz_mbp_level_overflows_total",
                "Books discarded on hitting the per-book price-level cap (malformed or forged \
                 feed, never packet loss — distinct from a sequence gap)",
                &["venue"],
            ),
            mbp_orphan_snapshot_levels: counter_vec(
                &registry,
                "dz_mbp_orphan_snapshot_levels_total",
                "SnapshotLevel with no open group to route it to (interleaved groups, or a lost \
                 SnapshotBegin). An anomaly: a level that should have been attributable was not. \
                 Groups the processor itself declined or dropped are NOT counted here — see \
                 dz_mbp_declined_rotation_levels_total and dz_mbp_snapshot_levels_dropped_total.",
                &["venue"],
            ),
            mbp_declined_rotation_levels: counter_vec(
                &registry,
                "dz_mbp_declined_rotation_levels_total",
                "SnapshotLevel belonging to a rotation the book declined because it is already \
                 synced past it. Expected and benign: publishers rotate snapshots continuously, so \
                 in steady state this tracks the feed's whole snapshot-level rate. Counted apart \
                 from the orphan counter so a real orphan stays visible.",
                &["venue"],
            ),
            mbp_declined_rotation_shortfall: histogram_vec(
                &registry,
                "dz_mbp_declined_rotation_shortfall_levels",
                "Levels a declined complete rotation declared above what the book holds. The \
                 re-anchor threshold tolerates only capture jitter, so this is what makes a \
                 publisher's short complete-flagged groups visible before one crosses it.",
                &["venue"],
                SHORTFALL_LEVEL_BUCKETS,
            ),
            mbp_reanchor: counter_vec(
                &registry,
                "dz_mbp_reanchor_total",
                "Books forced out of Ready without installing anything, by reason. short_book: a \
                 declined complete rotation declared materially more levels than the book holds, \
                 so the short install it is serving is dropped and the next rotation installs \
                 whole. The market is held by its peer path meanwhile.",
                &["venue", "reason"],
            ),
            mbp_snapshot_installs: counter_vec(
                &registry,
                "dz_mbp_snapshot_installs_total",
                "Snapshot groups that installed, by whether the publisher declared the book \
                 complete (depth_bound == 0) or bounded",
                &["venue", "completeness"],
            ),
            mbp_install_shrank_book: counter_vec(
                &registry,
                "dz_mbp_install_shrank_book_total",
                "Snapshot installs that left the book with fewer levels than it held. Zero by \
                 construction on a cold rebuild, so this is a rotation replacing a live book with \
                 a smaller one.",
                &["venue"],
            ),
            mbp_book_clears: counter_vec(
                &registry,
                "dz_mbp_book_clears_total",
                "Wire BookClears the book applied, by scope (entire_side/from_price)",
                &["venue", "scope"],
            ),
            mbp_snapshot_levels_dropped: counter_vec(
                &registry,
                "dz_mbp_snapshot_levels_dropped_total",
                "SnapshotLevel belonging to a group the processor deliberately did not route: \
                 reason=reset (an InstrumentReset killed the anchor it was assembling against), \
                 stale_era (its Reset Count is the publisher's previous run), no_definition (its \
                 instrument's definition had not resolved yet — a cold-start transient), \
                 end_of_session (the session it belonged to ended). All expected; counted apart \
                 from the orphan counter so a real orphan stays visible.",
                &["venue", "reason"],
            ),
            mbp_duplicate_deltas: counter_vec(
                &registry,
                "dz_mbp_duplicate_deltas_total",
                "Deltas discarded as duplicates. A Ready book emitting only these is a baseline \
                 above the publisher's real counter, which only a Reset Count clears.",
                &["venue"],
            ),
            book_events_abandoned: counter_vec(
                &registry,
                "dz_book_events_abandoned_total",
                "Logical events whose buffered changes outgrew the accumulator cap, per \
                 accumulator. The serving path re-baselines the market at its next close.",
                &["venue"],
            ),
            book_bootstrap_lost: counter_vec(
                &registry,
                "dz_book_bootstrap_lost_total",
                "Times a market's replay entry stopped being a complete book, withholding it from \
                 new subscribers' bootstraps.",
                &["venue", "category", "channel", "instrument_id"],
            ),
            book_bootstrap_withheld: gauge_vec(
                &registry,
                "dz_book_bootstrap_withheld",
                "Markets currently withheld from new subscribers' bootstraps for want of a complete \
                 book.",
                &["venue", "category", "channel", "instrument_id"],
            ),
            mbp_closes_refused: counter_vec(
                &registry,
                "dz_mbp_closes_refused_total",
                "Closing batches a publish gate refused. The instrument stays owed its close and \
                 is retried at the next boundary rather than forgotten.",
                &["venue"],
            ),
            mbp_slot_regressions: counter_vec(
                &registry,
                "dz_mbp_slot_regressions_total",
                "BatchBoundary naming a slot at or below the one the channel had already \
                 committed. It is ignored: no event closes on it and the slot does not move, so a \
                 consumer's committed slot never moves backwards.",
                &["venue"],
            ),
            mbp_crossed: counter_vec(
                &registry,
                "dz_mbp_crossed_total",
                "Crossed inside markets observed at a BatchBoundary (observability only)",
                &["venue"],
            ),
            mbp_divergence: counter_vec(
                &registry,
                "dz_mbp_divergence_total",
                "Publisher Action-vs-quantity disagreements by kind; never changes the applied \
                 result",
                &["venue", "kind"],
            ),
            path_unmatched_trades: counter_vec(
                &registry,
                "dz_path_unmatched_trades_total",
                "Trades one path delivered that its peer never did inside the match window — a drop \
                 on that path, or a one-sided print. Election evidence lost.",
                &["venue", "path"],
            ),
            book_dropped: counter_vec(
                &registry,
                "dz_book_dropped_total",
                "Incremental book batches the authority gate did not publish, by the transport class \
                 whose copy was dropped (in steady state, the challenger path's whole feed).",
                &["venue", "transport"],
            ),
            book_markets_evicted: counter_vec(
                &registry,
                "dz_book_markets_evicted_total",
                "Markets evicted from the book authority gate's tracked set because the cap was \
                 reached; an evicted market loses its replay bootstrap.",
                &["venue"],
            ),
            mbo_removed_evicted: counter(
                &registry,
                "dz_mbo_removed_evicted_total",
                "Removed order ids forgotten because a book's resurrection guard hit its cap. \
                 Non-zero means a very late duplicate could resurrect a dead order; sustained \
                 non-zero means the cap is too small for this venue's churn.",
            ),
            book_events_deduped: counter_vec(
                &registry,
                "dz_book_events_deduped_total",
                "Order-level book events collapsed because another publisher delivered the same \
                 venue event first. In steady state this is the whole feed of every publisher but \
                 the fastest, so it is a throughput figure, not a fault.",
                &["venue"],
            ),
            book_resurrections_dropped: counter_vec(
                &registry,
                "dz_book_resurrections_dropped_total",
                "Order-level changes dropped because the market had already published that order as \
                 gone. A venue never reuses an order id, so each one is a lagging publisher's stale \
                 copy refused before it could resurrect a dead order in every consumer's book — the \
                 guard order-level racing rests on, working.",
                &["venue"],
            ),
            mbo_path_disagreement: counter_vec(
                &registry,
                "dz_mbo_path_disagreement_total",
                "Two publishers reported the same venue event with different resulting state. The \
                 identity matched and the content did not, which is the signature of a book that has \
                 silently drifted. Any sustained non-zero rate is a correctness alarm.",
                &["venue"],
            ),
            mbo_forced_rebaselines: counter_vec(
                &registry,
                "dz_mbo_forced_rebaselines_total",
                "Markets withheld and re-baselined because a gate could not carry the consumer's \
                 book forward. reason=disagreement: two paths claimed different resting state for \
                 one order, so neither is known to be right; a sustained rate is the signal to \
                 reconsider the per-publisher book model. reason=dropped_batch: the single-path gate \
                 dropped a batch from the path the consumer was following, so its book has a hole \
                 only a re-baseline can close.",
                &["venue", "reason"],
            ),
            mbo_events_past_frontier: counter_vec(
                &registry,
                "dz_mbo_events_past_frontier_total",
                "Order-level changes refused because their batch is older than the channel's \
                 retention window (--arb-book-retention-secs). A returning link's backlog, or a \
                 replay of one: expected to spike once per recovery and to sit at zero otherwise.",
                &["venue"],
            ),
            mbo_events_stale: counter_vec(
                &registry,
                "dz_mbo_events_stale_total",
                "Order-level changes refused because they are older than the last change published \
                 for that same order. The lagging-copy case the retention window is too coarse to \
                 catch; in steady state this is the trailing publisher's stale copies of orders the \
                 leader has since filled.",
                &["venue"],
            ),
            mbo_frontier_bounded: counter_vec(
                &registry,
                "dz_mbo_frontier_bounded_total",
                "Batches whose venue stamp did not advance their channel's frontier. The batch is \
                 still processed either way. reason=\"jump\" is too far ahead of the channel's own \
                 newest stamp and is answered by --arb-book-ts-jump-secs; a sustained rate there \
                 means the bound is catching ordinary jitter. reason=\"anchor\" is too far ahead of \
                 THIS HOST'S clock, which no flag widens — a sustained rate means either a publisher \
                 stamping the wrong units, or this host's clock is behind the venue's, and the \
                 second of those also makes dz_mbo_path_disagreement_total rise for a reason that has \
                 nothing to do with the publishers disagreeing. Check the host clock before reading \
                 that alarm.",
                &["venue", "reason"],
            ),
            mbo_frontier_reseats: counter_vec(
                &registry,
                "dz_mbo_frontier_reseats_total",
                "Channel frontiers re-seated from the batches actually arriving, after the newest \
                 venue stamp stopped moving for --arb-book-reseat-secs. One per genuine gap, session \
                 restart or publisher clock jump.",
                &["venue"],
            ),
            mbo_guard_ceiling_evictions: counter(
                &registry,
                "dz_mbo_guard_ceiling_evictions_total",
                "Removed-order entries forgotten by the process-wide ceiling rather than by age. \
                 Non-zero means the retention window is holding more than the host was sized for, and \
                 the resurrection guard's reach is shorter than the window claims until it clears.",
            ),
            mbo_guarded_tombstones: gauge(
                &registry,
                "dz_mbo_guarded_tombstones",
                "Removed orders the cross-publisher resurrection guard is holding across every \
                 tracked market, against a process-wide ceiling of 1048576. Sized by the retention \
                 window and the venue's removal rate, not by how far the publishers lag each other.",
            ),
            mbo_guarded_tombstones_max: gauge(
                &registry,
                "dz_mbo_guarded_tombstones_max",
                "The largest removed population any single order-level market holds, against the same \
                 process-wide ceiling of 1048576. Alert on this rather than on the aggregate: one \
                 market whose frontier is stuck is flat headroom on the sum.",
            ),
            trades_no_id: counter_vec(
                &registry,
                "dz_trades_no_id_total",
                "Trades forwarded with the trade_id==0 sentinel (dedup window bypassed)",
                &["venue"],
            ),
            trades_no_id_conflict: counter_vec(
                &registry,
                "dz_trades_no_id_conflict_total",
                "Zero-id trades from a second publisher for a (venue, symbol) another owns \
                 (the tape is double-printing)",
                &["venue"],
            ),
            ws_clients: gauge(
                &registry,
                "dz_ws_clients",
                "Currently-connected WebSocket clients",
            ),
            ws_connections: counter_vec(
                &registry,
                "dz_ws_connections_total",
                "WebSocket connection attempts by outcome (accepted/rejected)",
                &["outcome"],
            ),
            ws_messages_sent: counter_vec(
                &registry,
                "dz_ws_messages_sent_total",
                "Messages forwarded to WebSocket clients, by kind",
                &["kind"],
            ),
            ws_bytes_sent: counter_vec(
                &registry,
                "dz_ws_bytes_sent_total",
                "Bytes forwarded to WebSocket clients, by kind",
                &["kind"],
            ),
            ws_client_lagged: counter(
                &registry,
                "dz_ws_client_lagged_total",
                "Times a slow client fell behind and the broadcast dropped messages for it",
            ),
            ws_lag_repairs: counter(
                &registry,
                "dz_ws_lag_repairs_total",
                "Book-repair passes run for a WebSocket client that lagged or missed a serializer loss, \
                 paced per client (a pass \
                 writes nothing when the client's filters match no baselined market)",
            ),
            ws_serializer_lagged: counter(
                &registry,
                "dz_ws_serializer_lagged_total",
                "Times the serializer task fell behind the backbone and dropped messages (global)",
            ),
            ws_inbound: counter_vec(
                &registry,
                "dz_ws_inbound_total",
                "Inbound control messages from clients, by kind",
                &["kind"],
            ),
            ws_rate_limited: counter(
                &registry,
                "dz_ws_rate_limited_total",
                "Clients disconnected for exceeding the inbound rate limit",
            ),
            ws_idle_timeout: counter(
                &registry,
                "dz_ws_idle_timeout_total",
                "Clients reaped for crossing the idle timeout",
            ),
            ws_bootstrap_withheld: counter_vec(
                &registry,
                "dz_ws_bootstrap_withheld_total",
                "Market bootstraps a client's join withheld for being mid-event, by how the wait \
                 ended (complete/deadline)",
                &["venue", "release"],
            ),
            ws_frames_dropped: counter_vec(
                &registry,
                "dz_ws_frames_dropped_total",
                "Book frames not forwarded to a client, by reason (watermark/awaiting/repair)",
                &["venue", "reason"],
            ),
            hl_sink_clients: gauge(
                &registry,
                "dz_hl_sink_clients",
                "Clients connected to the Hyperliquid-compatible sink",
            ),
            hl_sink_messages: counter_vec(
                &registry,
                "dz_hl_sink_messages_total",
                "Frames sent by the Hyperliquid-compatible sink, by channel",
                &["channel"],
            ),
            hl_sink_dropped: counter_vec(
                &registry,
                "dz_hl_sink_dropped_total",
                "Frames the Hyperliquid-compatible sink did not send, by reason",
                &["reason"],
            ),
            hl_sink_folds: counter(
                &registry,
                "dz_hl_sink_folds_total",
                "Market price-folds performed by the Hyperliquid-compatible sink",
            ),
            binance_sink_clients: gauge(
                &registry,
                "dz_binance_sink_clients",
                "Clients connected to the Binance-compatible sink",
            ),
            binance_sink_messages: counter_vec(
                &registry,
                "dz_binance_sink_messages_total",
                "Frames sent by the Binance-compatible sink, by stream kind",
                &["stream"],
            ),
            binance_sink_dropped: counter_vec(
                &registry,
                "dz_binance_sink_dropped_total",
                "Messages the Binance-compatible sink did not send, by reason",
                &["reason"],
            ),
            kalshi_sink_clients: gauge(
                &registry,
                "dz_kalshi_sink_clients",
                "Clients connected to the Kalshi-compatible sink",
            ),
            kalshi_sink_messages: counter_vec(
                &registry,
                "dz_kalshi_sink_messages_total",
                "Frames sent by the Kalshi-compatible sink, by message type",
                &["type"],
            ),
            kalshi_sink_dropped: counter_vec(
                &registry,
                "dz_kalshi_sink_dropped_total",
                "What the Kalshi-compatible sink did not serve, by reason",
                &["reason"],
            ),
            venue_sink_exits: counter_vec(
                &registry,
                "dz_venue_sink_exits_total",
                "Venue-compatible sinks whose task ended, leaving them off until restart, by sink",
                &["sink"],
            ),
            ws_input_up: gauge_vec(
                &registry,
                "dz_ws_input_up",
                "Public WS input health: 1 while connected, 0 while down/reconnecting",
                &["venue"],
            ),
            ws_input_reconnects: counter_vec(
                &registry,
                "dz_ws_input_reconnects_total",
                "Public WS (re)connect cycles (session ended or connect attempt failed)",
                &["venue"],
            ),
            ws_input_decode_errors: counter_vec(
                &registry,
                "dz_ws_input_decode_errors_total",
                "Public WS frames that failed to decode (dropped best-effort)",
                &["venue"],
            ),
            ws_input_messages: counter_vec(
                &registry,
                "dz_ws_input_messages_total",
                "Business messages decoded from the public WS and emitted, by venue and kind",
                &["venue", "kind"],
            ),
            shred_datagrams_received: counter_vec(
                &registry,
                "dz_shred_datagrams_received_total",
                "Shred datagrams received per source group",
                &["group"],
            ),
            shred_datagram_bytes: counter_vec(
                &registry,
                "dz_shred_datagram_bytes_total",
                "Total bytes received per source group",
                &["group"],
            ),
            shred_receiver_dropped: counter_vec(
                &registry,
                "dz_shred_receiver_dropped_total",
                "Shred datagrams dropped at the receiver (forwarder queue full)",
                &["group"],
            ),
            shred_processed: counter(
                &registry,
                "dz_shred_processed_total",
                "Shred datagrams that entered the dedup/forward gate",
            ),
            shred_parsed: counter(
                &registry,
                "dz_shred_parsed_total",
                "Shred datagrams successfully parsed",
            ),
            shred_unparsed: counter(
                &registry,
                "dz_shred_unparsed_total",
                "Shred datagrams that could not be parsed (forwarded undeduped)",
            ),
            shred_forwarded: counter(
                &registry,
                "dz_shred_forwarded_total",
                "Shred datagrams forwarded to destinations",
            ),
            shred_dropped: counter(
                &registry,
                "dz_shred_dropped_total",
                "Shred datagrams dropped by the dedup/sigverify gate",
            ),
            shred_verify_ok: counter(
                &registry,
                "dz_shred_verify_ok_total",
                "Shreds whose leader signature verified (sigverify mode)",
            ),
            shred_no_leader: counter(
                &registry,
                "dz_shred_no_leader_total",
                "Shreds dropped fail-closed for want of a known slot leader (sigverify mode)",
            ),
            shred_dedup_tracked_slots: gauge(
                &registry,
                "dz_shred_dedup_tracked_slots",
                "Slots currently tracked by the dedup window",
            ),
            shred_wins: counter_vec(
                &registry,
                "dz_shred_wins_total",
                "Cross-group shred contests won, by the multicast group that delivered first",
                &["winner"],
            ),
            shred_lead_ns: histogram_vec(
                &registry,
                "dz_shred_lead_ns",
                "Nanoseconds the winning group led the losing duplicate by, per cross-group shred \
                 contest, by winner group",
                &["winner"],
                LEAD_NS_BUCKETS,
            ),
            shred_sends: counter_vec(
                &registry,
                "dz_shred_sends_total",
                "Per-destination forward sends, by dest and outcome",
                &["dest", "outcome"],
            ),
            shred_bytes_sent: counter_vec(
                &registry,
                "dz_shred_bytes_sent_total",
                "Bytes successfully forwarded to each destination",
                &["dest"],
            ),
            unregistered_sources: counter(
                &registry,
                "dz_unregistered_source_ids_total",
                "Distinct Source IDs seen with no registry row",
            ),
            source_id_mismatch: counter_vec(
                &registry,
                "dz_source_id_mismatch_total",
                "Messages whose wire Source ID differs from the source_id their feed row declares",
                &["venue", "category"],
            ),
            unregistered_source_labels_capped: counter(
                &registry,
                "dz_unregistered_source_id_labels_capped_total",
                "Messages labelled UNREGISTERED because the distinct-unregistered-ID cap was reached",
            ),
            history_unattributable_trades: counter_vec(
                &registry,
                "dz_history_unattributable_trades_total",
                "Trades dropped rather than stored in the query API's history because the catalog \
                 carries no instrument definition for the exact (venue, channel, instrument_id) the \
                 message names (a definition race, or a forged identity). Should stay flat at zero.",
                &["venue"],
            ),
            history_feed_lagged: counter(
                &registry,
                "dz_history_feed_lagged_total",
                "Times the query API's history writer fell behind the post-arbiter broadcast and \
                 dropped messages (a hole in the rolling window, not a crash)",
            ),
            feed_registry_info: gauge_vec(
                &registry,
                "dz_feed_registry_info",
                "Always 1, labelled with the SHA-256 of the installed feed-registry document",
                &["sha256"],
            ),
            symbols_unservable: counter_vec(
                &registry,
                "dz_symbols_unservable_total",
                "Instrument symbols the market-data API will not serve, by venue and reason",
                &["venue", "reason"],
            ),
            instruments_refused: counter_vec(
                &registry,
                "dz_instruments_refused_total",
                "New instrument definitions refused at a cap, by venue and reason",
                &["venue", "reason"],
            ),
            profile_info: gauge_vec(
                &registry,
                "dz_profile_info",
                "Always 1, labelled with the deployment profile this process runs",
                &["profile"],
            ),
            market_data_ready: gauge(
                &registry,
                "dz_market_data_ready",
                "1 while the market-data host is ready to serve (snapshot current, DoubleZero \
                 connection up, warm-up done)",
            ),
            market_data_snapshot_age_seconds: float_gauge(
                &registry,
                "dz_market_data_snapshot_age_seconds",
                "Age of the snapshot the market-data server answers from",
            ),
            market_data_build_seconds: float_gauge(
                &registry,
                "dz_market_data_build_seconds",
                "Duration of the last market-data snapshot build",
            ),
            market_data_lock_hold_seconds: float_gauge_vec(
                &registry,
                "dz_market_data_lock_hold_seconds",
                "Longest hold of each ingest store's lock in the last market-data snapshot build",
                &["store"],
            ),
            market_data_entries: gauge(
                &registry,
                "dz_market_data_entries",
                "Instruments in the latest market-data snapshot",
            ),
            market_data_channel_warm: gauge_vec(
                &registry,
                "dz_market_data_channel_warm",
                "1 while an allowlisted market-data channel is warm",
                &["code", "channel"],
            ),
            market_data_requests: counter_vec(
                &registry,
                "dz_market_data_requests_total",
                "Market-data server responses by status",
                &["status"],
            ),
            market_data_connections: gauge(
                &registry,
                "dz_market_data_connections",
                "Connections open on the market-data listener",
            ),
            market_data_shed: counter(
                &registry,
                "dz_market_data_shed_total",
                "Market-data connections over the cap, answered 429 and closed",
            ),
            market_data_allowlist_reload_errors: counter(
                &registry,
                "dz_market_data_allowlist_reload_errors_total",
                "Market-data allowlist reloads refused; the previous allowlist is kept",
            ),
            market_data_ambiguous_symbols: gauge_vec(
                &registry,
                "dz_market_data_ambiguous_symbols",
                "Symbols more than one served market-data instrument shares, per venue id",
                &["venue"],
            ),
            market_data_end_of_session: counter_vec(
                &registry,
                "dz_market_data_end_of_session_total",
                "EndOfSession messages seen on an allowlisted market-data channel (not a halt)",
                &["code", "channel"],
            ),
            market_data_framing_refused: counter_vec(
                &registry,
                "dz_market_data_framing_refused_total",
                "Market-data request heads refused for their framing, by reason",
                &["reason"],
            ),
            registry,
        }
    }

    /// The registry, for the HTTP exposer to `gather()` and encode.
    pub fn registry(&self) -> &Registry {
        &self.registry
    }
}

static METRICS: OnceLock<Metrics> = OnceLock::new();

/// The process-wide [`Metrics`], initialized on first use. Cheap to call repeatedly.
///
/// **Test isolation.** This registry is a single process-global, shared by every test in a binary
/// that runs in parallel. A test asserting an exact metric *value* must therefore either key on a
/// label value unique to that test (so no other test touches the same child) or assert relative to a
/// captured baseline under `#[serial_test::serial]` — never assume a counter/gauge starts at zero.
pub fn metrics() -> &'static Metrics {
    METRICS.get_or_init(Metrics::new)
}

#[cfg(test)]
mod tests {
    use super::*;
    use prometheus::{Encoder, TextEncoder};

    #[test]
    fn registry_encodes_and_contains_expected_names() {
        let m = metrics();
        // Touch a few families so they appear in the text output (a zero CounterVec child only
        // materializes once a label set is observed).
        m.datagrams_received
            .with_label_values(&["HYPERLIQUID", "cat", "tob", "9201", "mktdata"])
            .inc();
        m.emit
            .with_label_values(&["HYPERLIQUID", "1", "quote"])
            .inc();
        m.ws_clients.set(0);
        m.shred_processed.inc();
        m.trades_admitted
            .with_label_values(&["HYPERLIQUID", "edge"])
            .inc();
        m.quote_lead_ns
            .with_label_values(&["HYPERLIQUID", "edge", "public"])
            .observe(123_456.0);
        m.trade_lead_ns
            .with_label_values(&["HYPERLIQUID", "edge", "public"])
            .observe(123_456.0);
        m.depth_admitted
            .with_label_values(&["HYPERLIQUID", "edge"])
            .inc();
        m.depth_dropped
            .with_label_values(&["HYPERLIQUID", "edge"])
            .inc();
        m.depth_floor_resets
            .with_label_values(&["HYPERLIQUID", "end_of_session"])
            .inc();
        m.quotes_update_id_admitted
            .with_label_values(&["QuoteIdNames"])
            .inc();
        m.quotes_update_id_dropped
            .with_label_values(&["QuoteIdNames", "duplicate"])
            .inc();
        m.quotes_update_id_disabled
            .with_label_values(&["QuoteIdNames"])
            .inc();
        m.quote_floor_resets
            .with_label_values(&["QuoteIdNames", "regime_timeout"])
            .inc();
        m.depth_lead_ns
            .with_label_values(&["HYPERLIQUID", "edge", "public"])
            .observe(123_456.0);
        m.quote_ticks_won
            .with_label_values(&["HYPERLIQUID", "edge"])
            .inc();
        m.depth_ticks_won
            .with_label_values(&["HYPERLIQUID", "edge"])
            .inc();
        m.path_lead_ns
            .with_label_values(&["KALSHI", "leader"])
            .observe(123_456.0);
        m.path_transfers
            .with_label_values(&["KALSHI", "silence", "yes"])
            .inc();
        m.book_revert_holds
            .with_label_values(&["KALSHI", "natural"])
            .inc();
        m.book_path_divergence.with_label_values(&["KALSHI"]).inc();
        m.path_markets_held
            .with_label_values(&["KALSHI", "path0"])
            .set(1);
        m.tape_owner_changes.with_label_values(&["KALSHI"]).inc();
        m.tape_path_transfers.with_label_values(&["KALSHI"]).inc();
        m.tape_path_dropped.with_label_values(&["KALSHI"]).inc();
        m.mbp_channel_resets.with_label_values(&["KALSHI"]).inc();
        m.mbp_buffer_overflows.with_label_values(&["KALSHI"]).inc();
        m.mbp_book_buffer_overflows
            .with_label_values(&["KALSHI"])
            .inc();
        m.mbp_level_overflows.with_label_values(&["KALSHI"]).inc();
        m.mbp_orphan_snapshot_levels
            .with_label_values(&["KALSHI"])
            .inc();
        m.mbp_declined_rotation_levels
            .with_label_values(&["KALSHI"])
            .inc();
        m.mbp_declined_rotation_shortfall
            .with_label_values(&["KALSHI"])
            .observe(3.0);
        m.mbp_reanchor
            .with_label_values(&["KALSHI", "short_book"])
            .inc();
        m.mbp_snapshot_installs
            .with_label_values(&["KALSHI", "complete"])
            .inc();
        m.mbp_install_shrank_book
            .with_label_values(&["KALSHI"])
            .inc();
        m.mbp_book_clears
            .with_label_values(&["KALSHI", "entire_side"])
            .inc();
        m.mbp_snapshot_levels_dropped
            .with_label_values(&["KALSHI", "reset"])
            .inc();
        m.mbp_duplicate_deltas.with_label_values(&["KALSHI"]).inc();
        m.book_events_abandoned.with_label_values(&["KALSHI"]).inc();
        m.book_bootstrap_lost
            .with_label_values(&["KALSHI", "perps", "0", "1"])
            .inc();
        m.book_bootstrap_withheld
            .with_label_values(&["KALSHI", "perps", "0", "1"])
            .inc();
        m.mbp_closes_refused.with_label_values(&["KALSHI"]).inc();
        m.mbp_slot_regressions.with_label_values(&["KALSHI"]).inc();
        m.mbp_crossed.with_label_values(&["KALSHI"]).inc();
        m.mbp_divergence
            .with_label_values(&["KALSHI", "delete_with_quantity"])
            .inc();
        m.path_unmatched_trades
            .with_label_values(&["KALSHI", "path1"])
            .inc();
        m.book_dropped.with_label_values(&["KALSHI", "edge"]).inc();
        m.book_markets_evicted.with_label_values(&["KALSHI"]).inc();
        m.mbo_removed_evicted.inc();
        m.book_events_deduped
            .with_label_values(&["HYPERLIQUID"])
            .inc();
        m.mbo_path_disagreement
            .with_label_values(&["HYPERLIQUID"])
            .inc();
        m.book_resurrections_dropped
            .with_label_values(&["HYPERLIQUID"])
            .inc();
        m.mbo_forced_rebaselines
            .with_label_values(&["HYPERLIQUID", "disagreement"])
            .inc();
        m.mbo_events_past_frontier
            .with_label_values(&["HYPERLIQUID"])
            .inc();
        m.mbo_events_stale.with_label_values(&["HYPERLIQUID"]).inc();
        m.mbo_frontier_bounded
            .with_label_values(&["HYPERLIQUID", "jump"])
            .inc();
        m.mbo_frontier_bounded
            .with_label_values(&["HYPERLIQUID", "anchor"])
            .inc();
        m.mbo_frontier_reseats
            .with_label_values(&["HYPERLIQUID"])
            .inc();
        m.mbo_guard_ceiling_evictions.inc();
        m.mbo_guarded_tombstones.set(7);
        m.mbo_guarded_tombstones_max.set(3);
        m.hl_sink_messages.with_label_values(&["l2Book"]).inc();
        m.binance_sink_messages
            .with_label_values(&["bookTicker"])
            .inc();
        m.kalshi_sink_messages
            .with_label_values(&["orderbook_delta"])
            .inc();
        m.shred_wins.with_label_values(&["239.0.0.1"]).inc();
        m.shred_lead_ns
            .with_label_values(&["239.0.0.1"])
            .observe(123_456.0);
        m.history_unattributable_trades
            .with_label_values(&["Hyperliquid"])
            .inc();
        m.history_feed_lagged.inc();
        m.feed_registry_info.with_label_values(&["0123abcd"]).set(1);
        m.symbols_unservable
            .with_label_values(&["Hyperliquid", "empty"])
            .inc();
        m.profile_info.with_label_values(&["standard"]).set(1);
        m.market_data_lock_hold_seconds
            .with_label_values(&["books"])
            .set(0.001);
        m.market_data_channel_warm
            .with_label_values(&["edge-hyper-hl-tob", "0"])
            .set(1);
        m.market_data_requests.with_label_values(&["200"]).inc();
        m.market_data_ambiguous_symbols
            .with_label_values(&["hyperliquid"])
            .set(0);
        m.market_data_end_of_session
            .with_label_values(&["edge-hyper-hl-tob", "0"])
            .inc();
        m.market_data_framing_refused
            .with_label_values(&["bare_lf"])
            .inc();

        let mut buf = Vec::new();
        let encoder = TextEncoder::new();
        encoder
            .encode(&m.registry().gather(), &mut buf)
            .expect("encode metrics");
        let out = String::from_utf8(buf).expect("utf8 metrics output");

        for name in [
            "dz_feed_registry_info",
            "dz_symbols_unservable_total",
            "dz_profile_info",
            "dz_market_data_ready",
            "dz_market_data_snapshot_age_seconds",
            "dz_market_data_build_seconds",
            "dz_market_data_lock_hold_seconds",
            "dz_market_data_entries",
            "dz_market_data_channel_warm",
            "dz_market_data_requests_total",
            "dz_market_data_connections",
            "dz_market_data_shed_total",
            "dz_market_data_allowlist_reload_errors_total",
            "dz_market_data_ambiguous_symbols",
            "dz_market_data_end_of_session_total",
            "dz_market_data_framing_refused_total",
            "dz_datagrams_received_total",
            "dz_emit_total",
            "dz_ws_clients",
            "dz_shred_processed_total",
            "dz_trades_admitted_total",
            "dz_quote_lead_ns",
            "dz_trade_lead_ns",
            "dz_depth_admitted_total",
            "dz_depth_dropped_total",
            "dz_depth_floor_resets_total",
            "dz_quotes_update_id_admitted_total",
            "dz_quotes_update_id_dropped_total",
            "dz_quotes_update_id_disabled_total",
            "dz_quote_floor_resets_total",
            "dz_depth_lead_ns",
            "dz_quote_ticks_won_total",
            "dz_depth_ticks_won_total",
            "dz_path_lead_ns",
            "dz_path_authority_transfers_total",
            "dz_book_revert_holds_total",
            "dz_book_path_divergence_total",
            "dz_path_markets_held",
            "dz_tape_owner_changes_total",
            "dz_tape_path_transfers_total",
            "dz_tape_path_dropped_total",
            "dz_mbp_channel_resets_total",
            "dz_mbp_buffer_overflows_total",
            "dz_mbp_book_buffer_overflows_total",
            "dz_mbp_level_overflows_total",
            "dz_mbp_orphan_snapshot_levels_total",
            "dz_mbp_declined_rotation_levels_total",
            "dz_mbp_declined_rotation_shortfall_levels",
            "dz_mbp_reanchor_total",
            "dz_mbp_snapshot_installs_total",
            "dz_mbp_install_shrank_book_total",
            "dz_mbp_book_clears_total",
            "dz_mbp_snapshot_levels_dropped_total",
            "dz_mbp_duplicate_deltas_total",
            "dz_book_events_abandoned_total",
            "dz_book_bootstrap_lost_total",
            "dz_book_bootstrap_withheld",
            "dz_mbp_closes_refused_total",
            "dz_mbp_slot_regressions_total",
            "dz_mbp_crossed_total",
            "dz_mbp_divergence_total",
            "dz_path_unmatched_trades_total",
            "dz_book_dropped_total",
            "dz_book_markets_evicted_total",
            "dz_mbo_removed_evicted_total",
            "dz_book_events_deduped_total",
            "dz_mbo_path_disagreement_total",
            "dz_book_resurrections_dropped_total",
            "dz_mbo_forced_rebaselines_total",
            "dz_mbo_events_past_frontier_total",
            "dz_mbo_events_stale_total",
            "dz_mbo_frontier_bounded_total",
            "dz_mbo_frontier_reseats_total",
            "dz_mbo_guard_ceiling_evictions_total",
            "dz_mbo_guarded_tombstones",
            "dz_mbo_guarded_tombstones_max",
            "dz_hl_sink_clients",
            "dz_hl_sink_messages_total",
            "dz_binance_sink_clients",
            "dz_binance_sink_messages_total",
            "dz_kalshi_sink_clients",
            "dz_kalshi_sink_messages_total",
            "dz_shred_wins_total",
            "dz_shred_lead_ns",
            "dz_history_unattributable_trades_total",
            "dz_history_feed_lagged_total",
            "dz_unregistered_source_ids_total",
            "dz_unregistered_source_id_labels_capped_total",
        ] {
            assert!(out.contains(name), "expected `{name}` in metrics output");
        }
    }

    /// The two cardinalities that used to share the `publisher` label must not silently re-merge:
    /// the receiver-side series are per publisher (the value is a base port), the arbiter-side ones
    /// per transport class (`edge`/`public`). A rename that moved a series to the wrong label would
    /// leave a dashboard grouping base ports against `edge` and reading as a single flat series.
    #[test]
    fn the_publisher_and_transport_label_sets_stay_separate() {
        let m = metrics();
        // A CounterVec with no observed label set is absent from `gather()`, so materialize one
        // child of every series under test rather than relying on another test having run first.
        let v = "LabelSplitTest";
        m.datagrams_received
            .with_label_values(&[v, "cat", "tob", "9101", "mktdata"])
            .inc();
        m.datagram_bytes
            .with_label_values(&[v, "cat", "tob", "9101"])
            .inc();
        m.socket_errors
            .with_label_values(&[v, "cat", "tob", "9101"])
            .inc();
        m.idle_rejoin
            .with_label_values(&[v, "cat", "tob", "9101"])
            .inc();
        m.receiver_up
            .with_label_values(&[v, "cat", "tob", "9101"])
            .set(1);
        for c in [
            &m.quotes_admitted,
            &m.quote_ticks_won,
            &m.trades_admitted,
            &m.depth_admitted,
            &m.depth_ticks_won,
            &m.depth_dropped,
            &m.book_dropped,
        ] {
            c.with_label_values(&[v, "edge"]).inc();
        }

        let mut checked = 0;
        for (name, desc) in m
            .registry()
            .gather()
            .iter()
            .map(|f| (f.name().to_string(), f.clone()))
        {
            let labels: Vec<&str> = desc
                .get_metric()
                .first()
                .map(|s| s.get_label().iter().map(|l| l.name()).collect())
                .unwrap_or_default();
            let has = |l: &str| labels.contains(&l);
            match name.as_str() {
                "dz_datagrams_received_total"
                | "dz_datagram_bytes_total"
                | "dz_socket_errors_total"
                | "dz_idle_rejoin_total"
                | "dz_receiver_up" => {
                    assert!(has("publisher"), "{name} must keep the `publisher` label");
                    assert!(!has("transport"), "{name} must not carry `transport`");
                    checked += 1;
                }
                "dz_quotes_admitted_total"
                | "dz_quote_ticks_won_total"
                | "dz_trades_admitted_total"
                | "dz_depth_admitted_total"
                | "dz_depth_ticks_won_total"
                | "dz_depth_dropped_total"
                | "dz_book_dropped_total" => {
                    assert!(has("transport"), "{name} must carry the `transport` label");
                    assert!(!has("publisher"), "{name} must not carry `publisher`");
                    checked += 1;
                }
                _ => {}
            }
        }
        assert_eq!(
            checked, 12,
            "every series under test must have been reached"
        );
    }

    /// Two rows of one venue, kind and base port — the two Binance engines are both
    /// `BINANCE`/`tob`/`30001` — are distinct series only because of `category`. Without it either
    /// receiver overwrites the other's gauge and adds into its counters.
    #[test]
    fn two_rows_on_one_base_port_are_distinct_series() {
        let m = metrics();
        let venue = "TwoRowsOnePortTest";
        let up = |cat| {
            m.receiver_up
                .with_label_values(&[venue, cat, "tob", "30001"])
        };
        let rx = |cat| {
            m.datagrams_received
                .with_label_values(&[venue, cat, "tob", "30001", "mktdata"])
        };
        up("usdsm").set(1);
        up("spot").set(0);
        rx("usdsm").inc_by(5);
        rx("spot").inc();
        assert_eq!((up("usdsm").get(), up("spot").get()), (1, 0));
        assert_eq!((rx("usdsm").get(), rx("spot").get()), (5, 1));
        let feed_up = |id| m.feed_up.with_label_values(&[venue, id]);
        feed_up("6").set(1);
        feed_up("8").set(0);
        assert_eq!((feed_up("6").get(), feed_up("8").get()), (1, 0));
    }

    /// The receiver-side counters carry `kind` and `publisher` so a six-publisher venue's series
    /// don't collapse into one. A unique venue label keeps this independent of other tests
    /// touching the process-global registry.
    #[test]
    fn receiver_metrics_are_labelled_per_publisher() {
        let m = metrics();
        let venue = "PerPublisherLabelTest";
        m.datagrams_received
            .with_label_values(&[venue, "cat", "tob", "9101", "mktdata"])
            .inc();
        m.datagrams_received
            .with_label_values(&[venue, "cat", "tob", "9201", "mktdata"])
            .inc_by(3);
        m.datagram_bytes
            .with_label_values(&[venue, "cat", "tob", "9101"])
            .inc_by(100);
        m.socket_errors
            .with_label_values(&[venue, "cat", "tob", "9101"])
            .inc();
        m.idle_rejoin
            .with_label_values(&[venue, "cat", "mbo", "10601"])
            .inc();
        m.receiver_up
            .with_label_values(&[venue, "cat", "mbo", "10601"])
            .set(0);

        // Distinct publishers are distinct series, not a merged total.
        assert_eq!(
            m.datagrams_received
                .with_label_values(&[venue, "cat", "tob", "9101", "mktdata"])
                .get(),
            1
        );
        assert_eq!(
            m.datagrams_received
                .with_label_values(&[venue, "cat", "tob", "9201", "mktdata"])
                .get(),
            3
        );
        assert_eq!(
            m.receiver_up
                .with_label_values(&[venue, "cat", "mbo", "10601"])
                .get(),
            0
        );
    }
}
