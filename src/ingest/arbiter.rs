//! Shared pre-broadcast arbiter: the single emit stage every ingest input funnels through.
//!
//! When several independent publishers mirror the same feed — the multicast edge publishers
//! (demultiplexed by source IP address so each one's datagram-sequence state stays separate, see
//! `receiver`/`processor`) **and** the Hyperliquid public WebSocket input ([`crate::ingest::ws_input`])
//! — they all converge on one [`Arbiter`] just before the broadcast channel. The arbiter deduplicates
//! the *output* keyed on business identity, so a subscriber sees a clean feed regardless of which
//! transport delivered a given update first. Because every publisher races through the **same** per-`(venue,
//! symbol)` floor, a public-feed copy of an update the edge already emitted collapses into a no-op —
//! and when the edge gaps, the public copy is the first to cross the floor and fills in (the backstop,
//! with no health check; see [`Transport`]).
//!
//! Two dedup primitives, by message semantics:
//! - quotes ([`StalenessFloor`]): a full-state BBO is a *snapshot*, but two distinct BBOs can share
//!   a `source_ts` (the venue stamps coarsely — block-granular — while the book changes faster), so
//!   one `source_ts` "tick" holds a whole sub-sequence of real top-of-book changes. The catch: the
//!   only trustworthy ordering of those changes is a *single* publisher's own feed. Arrival order
//!   across publishers is corrupted by per-publisher network delay (the `hl-bbo-feed-race` board
//!   shows inter-feed skew over 100 ms), so interleaving two transports inside one tick can serve a
//!   stale sample as the freshest — on a falling price, a slower publisher's older, higher sample
//!   landing last reads as a phantom uptick. So the floor **latches to the leader**: per `(venue,
//!   symbol)` tick it emits only the *leader* (first publisher to open the tick — the lowest-delay
//!   publisher for it) and drops other publishers' samples at that `source_ts`; the leader is
//!   re-selected each new tick. Output `source_ts` is non-decreasing per key, and within each tick
//!   the emitted series is one publisher's coherent, in-order subsequence.
//! - trades ([`WindowedDedup`]): a trade is a *point-in-time event*, not state, so a floor would lose
//!   prints. It keeps the windowed `trade_id` identity instead: a competing publisher's copy or an
//!   in-window reorder is dropped, but every distinct print is kept. `trade_id == 0` is the "venue
//!   assigned none" sentinel and is forwarded unkeyed — see the `Trade` branch of [`Arbiter::emit`].
//!
//! MBO `depth` reuses the quote's [`StalenessFloor`] as a *third* path (keyed on [`DepthId`], the
//! full top-N book content): two publishers each reconstruct an independent book and emit full-state
//! snapshots, and the floor collapses the redundant copy exactly as it does redundant BBOs. It
//! diverges from the quote branch in one deliberate way — no `source_ts == 0` bypass; see the `Depth`
//! path of [`Arbiter::emit`].

use std::{
    collections::{HashMap, HashSet, VecDeque},
    hash::Hash,
    net::IpAddr,
    sync::{Arc, Mutex},
};

use prometheus::{Histogram, IntCounter};
use tokio::sync::broadcast;
use tracing::{info, warn};

use crate::{
    ingest::{
        authority::{AuthorityConfig, MarketKey, ScopeKey, StickyAuthority, OTHER_PATH},
        feeds::ArbitrationMode,
        path_race::PathRace,
        processor::WarnRateLimit,
        race::RaceBoard,
    },
    metrics::metrics,
    model::{
        self, category_arc, now_mono_ns, now_ns, BookAccumulator, BookAction, BookChange,
        BookSnapshot, DepthSnapshot, FeedMessage, InstrumentSnapshot, NormalizedBook,
        NormalizedDepth, NormalizedQuote, NormalizedTrade, QuoteWire, ReplayScope, SourceKey,
    },
};

/// Default number of recent `trade_id`s remembered per `(source, symbol)` for cross-transport trade
/// dedup. Const for now; promote to config alongside a multi-publisher trade test that can size it.
pub const TRADE_DEDUP_WINDOW: usize = 8192;

/// How long a zero-id tape's owning publisher may go silent before a challenger takes the tape over
/// without being reported as a double-print (see `Arbiter::no_id_owner`). Well past any inter-print
/// gap on a live tape, and well under how long an operator would tolerate a stalled one, so a
/// genuine failover reads as a handover and two concurrent emitters still read as a conflict.
const NO_ID_TAPE_HANDOVER_NS: u64 = 5_000_000_000; // 5s

/// Reject a quote whose `source_ts` is more than this far ahead of the host wall clock before it can
/// advance the floor. A single bad or hostile public-feed timestamp years in the future would
/// otherwise latch `high_water` ahead and drop every real (now-stamped) quote as stale until restart
/// — wedging the *primary* edge feed for that symbol. The bound caps the worst-case wedge to itself
/// and self-heals; it is generous enough to absorb ordinary clock skew between the venue and host.
const MAX_FUTURE_SKEW_NS: u64 = 5_000_000_000; // 5s

/// How long a quote key may go without an admitted `Venue Update ID` before it drops its ID state
/// and judges the next quote as if it had none. It is the fallback for a mixed fleet (a silent
/// upgraded path cannot black out a key an old path still serves), the escape for a venue that
/// restarts its counter or a forged ID that wedged the key, and what reopens a quiet key fresh after
/// its counter may have moved more than `2^31`. The same order as [`MAX_FUTURE_SKEW_NS`].
pub const QUOTE_ID_REGIME_TIMEOUT_NS: u64 = 5_000_000_000; // 5s

/// Default for `--arb-quote-id-max-jump`: the largest forward advance of a key's `Venue Update ID`
/// admitted without corroboration. The regime timeout already bounds any wedge, so this only has to
/// never refuse an honest advance: 65,536 is 13,107 book changes per second on one instrument for
/// the whole [`QUOTE_ID_REGIME_TIMEOUT_NS`]. Measured over 222 M quotes from two paths of a public
/// feed, the largest advance within the timeout was 2,335.
pub const QUOTE_ID_MAX_JUMP: u32 = 65_536;

/// How long a `SourceKey` stops using the `Venue Update ID` after a `conflict`, as edge-feed-spec
/// top-of-book `3.2.0`'s SHOULD asks: its quotes take the `source_ts` floor or bypass meanwhile.
/// Recoverable rather than for the life of the process, because the wire is unauthenticated and one
/// forged conflicting copy must not turn the field off for good. A publisher whose field is not a
/// counter conflicts again on its next pair of quotes, so it stays off in practice.
pub const QUOTE_ID_DISABLE_NS: u64 = 60_000_000_000; // 60s

/// `dz_quotes_update_id_dropped_total{reason}` values, in [`id_drop_idx`] order.
pub const ID_DROP_DUPLICATE: &str = "duplicate";
pub const ID_DROP_CONFLICT: &str = "conflict";
pub const ID_DROP_STALE: &str = "stale";
pub const ID_DROP_REGIME: &str = "regime";
pub const ID_DROP_JUMP: &str = "jump";
pub const ID_DROP_SKEW: &str = "skew";
const ID_DROP_REASONS: [&str; 6] = [
    ID_DROP_DUPLICATE,
    ID_DROP_CONFLICT,
    ID_DROP_STALE,
    ID_DROP_REGIME,
    ID_DROP_JUMP,
    ID_DROP_SKEW,
];

/// `dz_quote_floor_resets_total{reason}` values.
pub const ID_RESET_REGIME_TIMEOUT: &str = "regime_timeout";
pub const ID_RESET_CORROBORATED_JUMP: &str = "corroborated_jump";
pub const ID_RESET_VENUE_RESET: &str = "venue_reset";

/// Index of a drop reason into `VenueMetrics::quotes_update_id_dropped`.
fn id_drop_idx(reason: &str) -> usize {
    ID_DROP_REASONS
        .iter()
        .position(|r| *r == reason)
        .unwrap_or(0)
}

/// Why a batch's stamp did not advance a channel's frontier. Kept apart because only one of the two
/// is reachable by a flag: widening `--arb-book-ts-jump-secs` answers `jump` and does nothing for
/// `anchor`, whose bound is [`MAX_FUTURE_SKEW_NS`] — a constant this guard shares with the quote and
/// depth floors, so moving it would silently change their staleness too.
const BOUND_JUMP: &str = "jump";
const BOUND_ANCHOR: &str = "anchor";

/// Cap on markets whose `book` state the authority gate tracks, evicting oldest-first. The key is
/// wire-supplied `(channel_id, instrument_id)`, so a forged feed must cost evictions rather than
/// memory; the cap sits an order of magnitude above the largest real venue (~1,200 instruments).
const MAX_BOOK_MARKETS: usize = 16_384;

/// Markets withheld **at once** that get their own `dz_book_bootstrap_withheld` series; past it they
/// share an `other` one. A forged path can withhold a market it invents, so the set needs a bound —
/// far above the ~90 markets a real venue could have dark at once. Released markets leave it.
const MAX_LABELLED_WITHHELD_MARKETS: usize = 1024;

/// Distinct markets **ever** given their own `dz_book_bootstrap_lost_total` series. Lifetime, not
/// concurrent: retiring a counter's series would reset it and break `rate()`.
const MAX_LABELLED_LOST_MARKETS: usize = 4096;

/// Cap on batches withheld from one market while waiting for the new path to close a logical event.
/// `last` is mandatory in PROTOCOL.md, but a producer that stops setting it — a bug, a truncated
/// datagram, a forged publisher — would otherwise withhold that market from the wire forever. Sized like
/// `model`'s pending-change cap, which desynchronizes the accumulator at the same scale, so the
/// abandoned re-baseline degrades to a bare `clear` rather than to a book claiming completeness.
const MAX_WITHHELD_BATCHES: u32 = 8192;

/// How long a peer's last delivered batch keeps its claim to be serving a market. Past it the peer is
/// treated as not serving, so a recovering path's re-baseline goes out: a publisher that stops reaching
/// us — host drained, group withdrawn, publisher forged and then silent — reports nothing on its own
/// behalf, and a claim that never expires would suppress the *only* self-heal this product has for the
/// life of the process. Erring toward publishing is safe (a re-baseline is full state); erring toward
/// suppressing is the wedge.
const PEER_SERVING_NS: u64 = 30_000_000_000; // 30s

/// Cap on order events remembered per order-level market: the count half of the dedup window, and
/// nothing else. **It does not bound the resurrection guard's reach** — that is the channel's
/// venue-time frontier ([`ChannelClock`]) — so a maintainer sizing the guard wants
/// [`BookGuardConfig::retention_ns`], not this.
///
/// Sized against the **product** with [`MAX_BOOK_MARKETS`], not against one market: a per-market cap
/// the size of [`TRADE_DEDUP_WINDOW`] would put the aggregate ceiling in the tens of gigabytes on a
/// wire that mints market keys freely. On a market fast enough to fill it, an evicted event costs a
/// redundant emission, not a corrupt book.
///
/// It is the other half of the dedup window, and the binding half above a second: the effective reach
/// is `min(window, 1024 / event_rate)`, and the right-hand term is about 1.15 s on the flagship market.
/// That is what [`DEFAULT_BOOK_DEDUP_WINDOW_NS`] is sized to, and why raising it further is inert.
/// Crossing it no longer manufactures a false size disagreement: the copy is refused for being older
/// than the last change published for its order, before its size is compared.
const MAX_SEEN_ORDER_EVENTS: usize = 1024;

/// Cap on the live resting-quantity floors one market tracks. A floor's eviction is silent — the
/// order's next update re-seeds it — so this is a drift-detection budget, not a correctness one, and
/// it stays per market and small.
const MAX_GUARDED_ORDERS: usize = MAX_SEEN_ORDER_EVENTS / 2;

/// Process-wide ceiling on removed-order entries across every tracked market — a backstop that should
/// be unreachable, since the retention window is what sizes the population (~119k on the flagship
/// channel at 3,958 removals/s, 11% of this). There is deliberately no per-market cap: a count
/// standing in for a time tolerance is simultaneously far too much for a quiet market and far too
/// little for a busy one, and a per-market cap large enough for a busy market is, multiplied by
/// [`MAX_BOOK_MARKETS`], not a bound at all. ~60 MB at ~56 bytes of map and queue per entry.
///
/// Crossing it forgets the oldest entries **within the market being admitted**, which makes it
/// advisory: that market may hold nothing to forget, so the process can sit over the ceiling. The
/// overshoot is bounded by `reseat_after_ns x removal rate` and is deliberate — charging the largest
/// holder instead costs an O(markets) scan on the ingest hot path.
const MAX_TOMBSTONES_TOTAL: usize = 1 << 20;

/// Removed entries one batch may forget. An upward re-seat after a long gap makes a whole population
/// eligible at once, and taking 119k of them inline is a multi-millisecond stall on the one mutex
/// every receiver takes to emit. Sized well above any one batch's own removals, so it binds only on
/// that one-off.
const MAX_FORGOTTEN_PER_BATCH: usize = 4_096;

/// Cap on the per-channel venue clocks tracked. The channel id is wire-supplied like every other key
/// here, so a forged feed must cost evictions rather than memory; losing a clock degrades that
/// channel to "frontier unset", which its next batch re-seeds.
const MAX_CHANNEL_CLOCKS: usize = MAX_BOOK_MARKETS;

/// Population above which [`MarketEvents::assert_consistent`] skips its O(population) half. Only the
/// tests that deliberately drive a market to its cap are above it, and they would go quadratic.
const AUDIT_POPULATION: usize = 4096;

/// Tracked markets above which [`Arbiter::assert_budget_consistent`] skips the same way.
const AUDIT_MARKETS: usize = 256;

/// Default order-event dedup window, matching `main.rs`'s `--arb-book-dedup-window-ms` so an arbiter
/// built without the flag races on the same window the shipped binary does.
///
/// Sized to [`MAX_SEEN_ORDER_EVENTS`] at the flagship market's rate, because past that the count
/// evicts first and a wider window is inert. Below it, a lagging path's copy of an add for an order the
/// leader has since partially filled stops being recognized as a duplicate and reads as a size
/// *disagreement* instead — a forced re-baseline whose withheld batches are lost, from two healthy
/// mirrored publishers.
const DEFAULT_BOOK_DEDUP_WINDOW_NS: u64 = 1_000_000_000; // 1s

/// Minimum interval between one market's forced re-baselines ([`Arbiter::serve_forced_rebaseline`]).
/// A single datagram can raise the flag and each discharge costs a whole book — O(book) inside the
/// shared arbiter mutex, then serialized to every client — so it is rate-limited.
///
/// **Its own constant, not [`DEFAULT_BOOK_DEDUP_WINDOW_NS`], which it used to share.** They are two
/// different quantities that happened to hold the same number: the window is how long a delivered
/// event is remembered, and widening it to stop healthy paths manufacturing false disagreements
/// (250 ms -> 1 s) silently quadrupled how much of a real disagreement's feed is skipped — batches
/// withheld here are lost, not delayed. Kept at the interval that was in force when the two were the
/// same value, so the cost of a real disagreement is what it was measured at.
const FORCED_REBASELINE_MIN_INTERVAL_NS: u64 = 250_000_000; // 250ms

/// One order-level channel: an arbitration scope plus the wire's `channel_id`. The grain the venue
/// clock is kept at, since a market's own stamps say nothing about how far the venue has moved.
type ChannelKey = (SourceKey, Arc<str>, u8);

/// The `Venue Update ID` arbiter's key: `(SourceKey, canonical channel, symbol)`. The channel is in
/// it because edge-feed-spec compares two update ids only within one Source ID and channel.
type QuoteIdKey = (SourceKey, u8, Arc<str>);

/// The cross-publisher resurrection guard's venue-time tunables (`--arb-book-*`), so the values a
/// test-built arbiter guards on and the ones `--help` advertises cannot drift apart.
#[derive(Clone, Copy, Debug)]
pub struct BookGuardConfig {
    /// How far behind a channel's newest venue stamp an order-level event may be and still be
    /// admitted — and, by the same value, how long a removed order is remembered.
    pub retention_ns: u64,
    /// How far ahead of the channel's newest stamp a batch may be and still advance it.
    pub max_ts_jump_ns: u64,
    /// How long the channel's newest stamp may fail to *move* before it is re-seated from the
    /// batches actually arriving.
    pub reseat_after_ns: u64,
}

impl BookGuardConfig {
    /// Reject a configuration whose bounds contradict each other, at startup rather than as a silent
    /// channel-wide outage. Both failures look identical in production — every honest publisher on a
    /// channel refused, no metric saying why — and one is a typo away.
    pub fn validate(&self) -> Result<(), String> {
        if self.max_ts_jump_ns >= self.retention_ns {
            return Err(format!(
                "--arb-book-ts-jump-secs ({}) must be below --arb-book-retention-secs ({}): one \
                 accepted jump would otherwise put the whole channel outside the retention window",
                self.max_ts_jump_ns / 1_000_000_000,
                self.retention_ns / 1_000_000_000
            ));
        }
        if self.retention_ns <= MAX_FUTURE_SKEW_NS {
            return Err(format!(
                "--arb-book-retention-secs ({}) must exceed the {}s host-clock skew the frontier \
                 tolerates: below it a publisher stamping just inside that skew holds the frontier \
                 above every honest publisher on the channel",
                self.retention_ns / 1_000_000_000,
                MAX_FUTURE_SKEW_NS / 1_000_000_000
            ));
        }
        Ok(())
    }

    /// `retention_ns` is sized against a measured p99.99 inter-path separation of 2.77 s and a
    /// removal rate of 3,958/s per publisher per channel: ~119k removed entries on the flagship
    /// channel, 11% of [`MAX_TOMBSTONES_TOTAL`]. `max_ts_jump_ns` sits comfortably below it, so one
    /// legitimate jump cannot put a later batch outside the window. `reseat_after_ns` is ~3.6x that
    /// separation — below it the hatch fires on ordinary jitter, above it a stuck frontier grows the
    /// population unforgotten for that much longer.
    pub const DEFAULT: Self = Self {
        retention_ns: 30_000_000_000,
        max_ts_jump_ns: 5_000_000_000,
        reseat_after_ns: 10_000_000_000,
    };
}

/// Which ingest input produced an update — the floor's per-tick leader identity. The edge
/// multicast publishers are distinguished by their datagram source IP address; the public WebSocket
/// feed is a single logical input with no multicast IP. Two distinct edge publishers therefore race
/// as distinct leaders, while the public feed always races as one [`Transport::PublicWs`].
///
/// The backstop falls out of this: the edge publishers deliver each `source_ts` tick sub-millisecond
/// while the public copy arrives tens of milliseconds later over the internet, so an edge publisher
/// essentially always opens (leads) a tick and the public copy at that tick is dropped as a
/// non-leader no-op. When the edge feed gaps, no edge publisher opens the next tick, so the public
/// feed's sample is the first to cross the floor — it leads and fills in.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum Transport {
    /// A DZ Edge multicast publisher, carrying its datagram source IP address.
    ///
    /// ⚠️ The address is **not** decoration and this variant cannot collapse to a unit: it is the
    /// per-publisher identity every `path_ordinal`, both staleness floors and the single-path
    /// authority gate key on. Without it every edge publisher would race as one leader and the
    /// mirrored publishers could never be told apart.
    Edge(IpAddr),
    /// The Hyperliquid public WebSocket input (a single logical input).
    PublicWs,
}

impl Transport {
    /// A stable, low-cardinality metric label for the transport class. Deliberately collapses the
    /// edge publisher's source IP address to `"edge"` — the per-IP identity matters to the floor but would
    /// blow up metric cardinality (and is spoofable), so it is never used as a label.
    pub fn label(self) -> &'static str {
        match self {
            Transport::Edge(_) => "edge",
            Transport::PublicWs => "public",
        }
    }
}

/// Canonical BBO scale exponent (`10^-8`), matching the capture service's `bbo_hash`
/// (`malbeclabs/hyperliquid` `StableBBOHash`: `canonicalBBOPriceExp = canonicalBBOQtyExp = -8`).
const CANONICAL_BBO_EXP: i32 = 8;

/// The canonical business identity of a quote at a `source_ts` tick — the components of the spec's
/// `bbo_hash`: bid/ask price + size at the canonical `10^-8` fixed-point scale, plus the
/// `Bid/Ask Source Count`s `bid_n`/`ask_n`. EXCLUDES `source_ts` (the floor tracks that separately).
///
/// Why canonical `-8` integers and not the raw `f64` bits: the two transports publish the same price
/// in different encodings — the edge feed as `raw * 10^exp`, the public WS as a JSON float — and
/// `raw as f64 * 10^exp` is **not** bit-identical to the parsed float for the same value (`0.1` is
/// inexact in binary). Bit-comparing `f64`s would treat the two as distinct, so the *same* BBO from
/// two transports would not share an identity — silently defeating cross-transport dedup. Rounding each
/// value to a fixed `10^-8` integer collapses both encodings to the same canonical key, matching
/// `StableBBOHash`. A change in `bid_n`/`ask_n` (the count at the top) is a distinct BBO.
///
/// The fixed-point integers are `i128`, not `i64`: a float→int cast **saturates**, so with `i64`
/// any value above ~9.2e10 (at the `10^-8` scale) would clamp to `i64::MAX` and two genuinely
/// distinct huge values would collapse to one identity — wrongly deduped. `i128` pushes the
/// saturation bound past ~1.7e30, beyond any representable price/quantity of interest, and agrees
/// with the old `i64` canonicalization for every in-range value, so dedup semantics are otherwise
/// unchanged. (Above ~9e7 the effective grid is the `f64` ULP rather than a true `10^-8` step —
/// inherent to the `f64` inputs; distinct `f64` values still map to distinct integers.)
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub struct QuoteId {
    bid_px: i128,
    bid_sz: i128,
    ask_px: i128,
    ask_sz: i128,
    bid_n: u16,
    ask_n: u16,
}

impl QuoteId {
    /// The canonical content identity of a normalized quote: each BBO `f64` rounded to a `10^-8`
    /// fixed-point integer (so both transports' encodings of the same price collapse), plus the counts.
    pub fn of(q: &NormalizedQuote) -> Self {
        let canon = |x: f64| (x * 10f64.powi(CANONICAL_BBO_EXP)).round() as i128;
        Self {
            bid_px: canon(q.bid),
            bid_sz: canon(q.bid_size),
            ask_px: canon(q.ask),
            ask_sz: canon(q.ask_size),
            bid_n: q.bid_n,
            ask_n: q.ask_n,
        }
    }

    /// This identity without the counts: what two paths must agree on for one `Venue Update ID`. A
    /// path may report a count as `0` (unavailable) while a peer reports it for the same venue
    /// state, so the counts cannot make two copies of one ID a `conflict`.
    pub fn without_counts(self) -> Self {
        Self {
            bid_n: 0,
            ask_n: 0,
            ..self
        }
    }
}

/// The canonical business identity of a `depth` snapshot at a `source_ts` tick — the full top-N book
/// content, EXCLUDING `source_ts` (the floor tracks that separately). Mirrors [`QuoteId`]: each
/// price/qty `f64` is rounded to a `10^-8` fixed-point integer so two publishers' encodings of the
/// same level collapse to one identity (the same reason `QuoteId` canonicalizes — `raw * 10^exp` is
/// not bit-identical to a parsed float). Two publishers that independently reconstruct the *same*
/// book state at one `source_ts` share this identity; genuinely divergent states differ.
///
/// This matches the `no_business_duplicates` depth oracle, which keys on `venue + symbol +
/// source_ts_ns + bids + asks` — content-inclusive by design. The levels are `i128` for the same
/// saturation guard as [`QuoteId`] — an `i64` cast clamps any qty above ~9.2e10 to one value.
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub struct DepthId {
    bids: Vec<(i128, i128)>,
    asks: Vec<(i128, i128)>,
}

/// The content identity of an instrument definition: the precision pair. EXCLUDES `venue`/`symbol`
/// (they are the map key). N publishers mirroring a feed each republish identical definitions on
/// every reference-data burst (~every 8s on the live feed), so un-deduped every WS client receives
/// one copy per publisher of content it already has.
///
/// Unlike quotes and depth this needs no `source_ts` floor: a definition carries no timestamp and
/// is idempotent full state, so content plus a re-announce clock is the whole identity. A genuine
/// precision or tick change differs and re-emits immediately.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
struct InstrumentId {
    price_exponent: i8,
    qty_exponent: i8,
    tick_size: i64,
}

/// How long unchanged instrument content is suppressed before it is re-broadcast.
///
/// Collapsing the mirrored publishers' bursts must NOT make a definition a once-per-process event.
/// A streamed `instrument` can be lost — the WS broadcast is drop-oldest under backpressure
/// (`sinks::ws`) — and the periodic refdata burst is the only thing that heals an established
/// client, since the `InstrumentSnapshot` replay happens on connect only. So the dedup is a rate
/// limit, not a latch: the first copy of a burst wins, its five mirrors collapse, and the content
/// is re-announced on the first burst after this interval. Above the live ~8s burst period so a
/// burst always collapses to one message, but close enough to it that the worst-case repair delay
/// stays the same order as the un-deduped feed's (~16s vs ~8s) — that is the trade this const
/// prices, and lowering the mirror traffic further would buy a slower heal.
const INSTRUMENT_REANNOUNCE_NS: u64 = 15_000_000_000; // 15s

impl DepthId {
    pub fn of(d: &NormalizedDepth) -> Self {
        let canon = |levels: &[[f64; 2]]| -> Vec<(i128, i128)> {
            levels
                .iter()
                .map(|l| {
                    (
                        (l[0] * 10f64.powi(CANONICAL_BBO_EXP)).round() as i128,
                        (l[1] * 10f64.powi(CANONICAL_BBO_EXP)).round() as i128,
                    )
                })
                .collect()
        };
        Self {
            bids: canon(&d.bids),
            asks: canon(&d.asks),
        }
    }
}

/// The outcome of a de-dup admission decision, shared by [`StalenessFloor`] and [`WindowedDedup`].
/// The caller forwards on [`Admit::Emitted`] and drops otherwise; [`Admit::Contest`] additionally
/// reports a head-to-head: another publisher already won this identity, and this is
/// the first losing copy from a different publisher, arriving `lead_ns` after the `winner` did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Admit<P> {
    /// Forwarded: opened a new tick / new content (floor), or a first-seen identity (window).
    /// `opened_tick` is true iff this sample *opened* its identity — the floor's first delivery at
    /// a new `source_ts` tick, as opposed to the leader's later distinct content within the
    /// already-open tick. The window has no tick concept: every first-seen identity is its own
    /// open. One `true` per tick is the once-per-tick win the `dz_*_ticks_won_total` counters
    /// publish (see [`crate::metrics::Metrics::quote_ticks_won`]).
    Emitted { opened_tick: bool },
    /// Dropped with no contest to report: stale tick, exact repeat, a same-publisher
    /// duplicate, or a subsequent follower at a tick whose contest was already counted.
    Dropped,
    /// Dropped as the first losing copy of a contest: `winner` delivered this identity
    /// `lead_ns` nanoseconds earlier. Recorded once per identity so the count is one-per-contest.
    Contest { winner: P, lead_ns: u64 },
}

impl<P> Admit<P> {
    /// Whether the message should be forwarded (true only for [`Admit::Emitted`]).
    pub fn emitted(&self) -> bool {
        matches!(self, Admit::Emitted { .. })
    }
}

/// Per-key tick state for the [`StalenessFloor`]: the leader latched at the current `source_ts`
/// tick, when that leader's opening copy arrived (for the lead-time measure), whether
/// a losing follower has already been counted at this tick, and the content the leader last emitted.
struct TickState<V, P> {
    high_water: u64,
    leader: P,
    /// Arrival wall-clock (ns) of the copy that opened this tick — the baseline a later follower's
    /// arrival is compared against to compute the lead.
    leader_arrival_ns: u64,
    /// Set once the first cross-publisher follower at this tick is counted, so additional followers
    /// of the same tick don't inflate the contest count.
    follower_recorded: bool,
    last: V,
}

/// Per-key **latch-to-leader** floor on `source_ts`. Tracks, per key, the highest `source_ts`
/// emitted, the *leader* publisher latched for that tick, and the content the leader last emitted.
/// The `source_ts` never goes backwards, and within one tick only the leader is emitted:
/// - `source_ts < high_water` → false (stale: a later tick already passed; any publisher).
/// - `source_ts > high_water` → advance the floor, latch the leader to this publisher, true.
/// - `source_ts == high_water` → false if `publisher != leader` (a non-leader sample at this tick:
///   its arrival order relative to the leader is delay-corrupted and untrustworthy, so it is
///   dropped); otherwise true iff the content differs from the leader's last — not from every
///   content in the tick, since the leader's A, B, A is a book returning to A.
///
/// The first sample for a key behaves as the `>` case (it opens the tick and becomes leader). Output
/// `source_ts` is non-decreasing per key; within a tick the emitted series is the leader's coherent,
/// in-order subsequence.
///
/// (`source_ts == 0`, the "not available" sentinel, is handled by the caller — it must not reach
/// the floor as a real tick, or it would pin `high_water` and drop every non-leader forever.)
pub struct StalenessFloor<K, V, P> {
    /// Per key: the latched tick state (high-water `source_ts`, leader + its arrival, last content).
    state: HashMap<K, TickState<V, P>>,
}

impl<K, V, P> Default for StalenessFloor<K, V, P> {
    fn default() -> Self {
        Self {
            state: HashMap::new(),
        }
    }
}

impl<K: Eq + Hash, V: Eq, P: Eq + Copy> StalenessFloor<K, V, P> {
    /// The latch-to-leader decision for this `(source_ts, content)` from `publisher`, arriving at
    /// `arrival_ns` (wall clock). [`Admit::Emitted`] forwards (new tick / leader content that differs
    /// from its last / first sample); a non-leader sample at the current tick returns
    /// [`Admit::Contest`] *the first time* (reporting how far `leader` led) and [`Admit::Dropped`]
    /// thereafter; stale ticks and the leader's repeat of its last content return [`Admit::Dropped`].
    ///
    /// Records on the emit *decision*: in this gateway "emit" == handing the message to the broadcast
    /// channel, the only delivery step. A no-subscriber send desyncs no one, and a unique quote
    /// dropped by a slow per-client channel is unrecoverable regardless — so there is no failed-send
    /// path on which the floor must avoid advancing.
    pub fn admit(
        &mut self,
        key: K,
        source_ts: u64,
        content: V,
        publisher: P,
        arrival_ns: u64,
    ) -> Admit<P> {
        use std::collections::hash_map::Entry;
        match self.state.entry(key) {
            Entry::Vacant(v) => {
                v.insert(TickState {
                    high_water: source_ts,
                    leader: publisher,
                    leader_arrival_ns: arrival_ns,
                    follower_recorded: false,
                    last: content,
                });
                Admit::Emitted { opened_tick: true }
            }
            Entry::Occupied(mut o) => {
                let st = o.get_mut();
                if source_ts < st.high_water {
                    Admit::Dropped
                } else if source_ts > st.high_water {
                    st.high_water = source_ts;
                    st.leader = publisher;
                    st.leader_arrival_ns = arrival_ns;
                    st.follower_recorded = false;
                    st.last = content;
                    Admit::Emitted { opened_tick: true }
                } else if publisher != st.leader {
                    // A non-leader sample at this tick: its arrival order vs the leader is
                    // delay-corrupted so it is dropped, but the *first* one is a contest the
                    // leader won — report the lead once (later followers just drop).
                    if st.follower_recorded {
                        Admit::Dropped
                    } else {
                        st.follower_recorded = true;
                        Admit::Contest {
                            winner: st.leader,
                            lead_ns: arrival_ns.saturating_sub(st.leader_arrival_ns),
                        }
                    }
                } else if content == st.last {
                    Admit::Dropped
                } else {
                    st.last = content;
                    Admit::Emitted { opened_tick: false }
                }
            }
        }
    }

    /// Drop the latched tick state for every key matching `pred`, returning how many entries were
    /// cleared. The next sample for a cleared key behaves as first-seen: it re-opens the tick and
    /// latches a fresh leader, so a legitimately *lower* `source_ts` (a venue that restarted its
    /// event clock at a session boundary) is admitted instead of being dropped as stale forever.
    pub fn reset_where(&mut self, mut pred: impl FnMut(&K) -> bool) -> usize {
        let before = self.state.len();
        self.state.retain(|k, _| !pred(k));
        before - self.state.len()
    }
}

/// Whether `Venue Update ID` `a` is newer than `b` under serial-number arithmetic (RFC 1982), as
/// edge-feed-spec top-of-book `3.2.0` requires. Exactly `2^31` apart is newer in neither direction.
pub fn update_id_newer(a: u32, b: u32) -> bool {
    (a.wrapping_sub(b) as i32) > 0
}

/// The content [`UpdateIdFloor`] compares two copies of one ID on. Equality is exact; `same_scale`
/// says whether the two were scaled under the same instrument definition, without which a
/// difference is definition skew rather than evidence that the field is not a counter.
pub trait IdContent: Eq {
    fn same_scale(&self, other: &Self) -> bool;
}

impl IdContent for QuoteWire {
    fn same_scale(&self, other: &Self) -> bool {
        self.price_exponent == other.price_exponent && self.qty_exponent == other.qty_exponent
    }
}

/// What [`UpdateIdFloor::judge`] decided for one quote.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IdDecision {
    /// The key holds no ID state and the quote carries no ID: today's `source_ts` floor or bypass.
    Legacy,
    /// Forward it.
    Admit,
    /// Drop it, for this `dz_quotes_update_id_dropped_total` reason.
    Drop(&'static str),
}

/// What the arbiter does with a quote after the `Venue Update ID` verdict.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum IdOutcome {
    /// Today's `source_ts` floor or bypass decides it.
    Legacy,
    /// Admitted: send it.
    Forward,
    /// Dropped, counted already.
    Decided,
}

/// [`UpdateIdFloor::judge`]'s verdict, plus the key's ID state being cleared on the way, if it was —
/// a `dz_quote_floor_resets_total` reason.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IdVerdict {
    pub decision: IdDecision,
    pub reset: Option<&'static str>,
}

/// A forward jump past the cap, held until a different path corroborates it. It needs no age of
/// its own: an admit clears it, and with nothing admitted the whole key expires on the regime
/// timeout, which a candidate recorded since the last admit can never outlive.
#[derive(Debug, Clone, Copy)]
struct JumpCandidate<P> {
    id: u32,
    from: P,
}

/// One key's ID-regime state.
#[derive(Debug, Clone)]
struct UpdateIdState<V, P> {
    /// The last admitted ID.
    last: u32,
    /// The admitted quote's content. One ID is one book state, so a copy of it with other content
    /// under the same scale means a path is not carrying a venue counter (`conflict`), and under
    /// another scale is definition skew (`skew`).
    content: V,
    /// When it was admitted, on the monotonic clock.
    last_admit_ns: u64,
    candidate: Option<JumpCandidate<P>>,
}

impl<V, P> UpdateIdState<V, P> {
    fn new(id: u32, content: V, now_ns: u64) -> Self {
        Self {
            last: id,
            content,
            last_admit_ns: now_ns,
            candidate: None,
        }
    }
}

/// Per-key quote dedupe on the `Venue Update ID`: the low 32 bits of a venue-assigned per-instrument
/// book update counter, the same on every path because the venue assigns it. Keyed like the quote
/// [`StalenessFloor`], and a key holding state here is in the **ID regime**:
///
/// | Quote carries | Key state | Decision |
/// |---|---|---|
/// | ID `!= 0` | no ID state | Admit; the key enters the regime |
/// | ID `!= 0` | ID regime | Admit iff newer and within the jump cap |
/// | ID `0` | ID regime | Drop (`regime`), whatever its `source_ts` |
/// | ID `0` | no ID state | [`IdDecision::Legacy`] |
///
/// No leader latch: the ID orders the copies, so arrival order across paths does not matter and the
/// first copy of each ID wins. A forward jump past `max_jump` is refused and kept as a candidate, and
/// accepted when a **different** path delivers an ID within the cap of it. A key with nothing
/// admitted for [`QUOTE_ID_REGIME_TIMEOUT_NS`] drops its state on its next quote.
///
/// **Exempt from every session reset**, like the quote floor: it is the venue's counter, not the
/// publisher's, so a publisher restart or a new `Reset Count` says nothing about it.
pub struct UpdateIdFloor<K, V, P> {
    state: HashMap<K, UpdateIdState<V, P>>,
    max_jump: u32,
}

impl<K: Eq + Hash + Clone, V: IdContent, P: Eq + Copy> UpdateIdFloor<K, V, P> {
    pub fn new(max_jump: u32) -> Self {
        Self {
            state: HashMap::new(),
            max_jump,
        }
    }

    /// Set the jump cap (`--arb-quote-id-max-jump`).
    pub fn set_max_jump(&mut self, max_jump: u32) {
        self.max_jump = max_jump;
    }

    /// Whether no key is in the ID regime, so an ID-less quote can skip the lookup entirely.
    pub fn is_empty(&self) -> bool {
        self.state.is_empty()
    }

    /// Whether `key` is in the ID regime. An ID-less quote asks this before anything else, so one
    /// on a key outside the regime reads no clock and builds no content.
    pub fn contains_key(&self, key: &K) -> bool {
        self.state.contains_key(key)
    }

    /// Drop the ID state of every key matching `pred`, returning how many were dropped.
    pub fn reset_where(&mut self, pred: impl Fn(&K) -> bool) -> usize {
        let before = self.state.len();
        self.state.retain(|k, _| !pred(k));
        before - self.state.len()
    }

    /// Judge one quote for `key` carrying `id` (`0` = none) and `content` from path `from`, at
    /// `now_ns` on a **monotonic** clock: the timeout must not move with a wall-clock step.
    pub fn judge(&mut self, key: &K, id: u32, content: V, from: P, now_ns: u64) -> IdVerdict {
        let verdict = |decision, reset| IdVerdict { decision, reset };
        let Some(st) = self.state.get_mut(key) else {
            if id == 0 {
                return verdict(IdDecision::Legacy, None);
            }
            self.state
                .insert(key.clone(), UpdateIdState::new(id, content, now_ns));
            return verdict(IdDecision::Admit, None);
        };
        if now_ns.saturating_sub(st.last_admit_ns) >= QUOTE_ID_REGIME_TIMEOUT_NS {
            // Classified by the quote that expires the key, not by what was refused before: one
            // delayed mirror's stale copy followed by a quiet spell is not a reset. An ID-less quote
            // is the fallback the timeout exists for. An ID the old state would still refuse — older,
            // or a jump past the cap — means the counter restarted or a forged ID held the key. An
            // ordinary advance (or the same ID again) is a quiet key reopening, which is not counted.
            let advance = id.wrapping_sub(st.last);
            let ordinary =
                advance == 0 || (update_id_newer(id, st.last) && advance <= self.max_jump);
            let reset = if id == 0 {
                Some(ID_RESET_REGIME_TIMEOUT)
            } else if ordinary {
                None
            } else {
                Some(ID_RESET_VENUE_RESET)
            };
            if id == 0 {
                self.state.remove(key);
                return verdict(IdDecision::Legacy, reset);
            }
            *st = UpdateIdState::new(id, content, now_ns);
            return verdict(IdDecision::Admit, reset);
        }
        if id == 0 {
            // An ID-less copy cannot be ordered against the ID-bearing ones, whatever its
            // `source_ts`: edge-feed-spec#98 lets a subscriber that holds a value drop it, with or
            // without a Source Timestamp. The zero collision (the counter's low 32 bits at `0`) lands
            // here too: one quote per `2^32` updates.
            return verdict(IdDecision::Drop(ID_DROP_REGIME), None);
        }
        let advance = id.wrapping_sub(st.last);
        if advance == 0 {
            let reason = if !content.same_scale(&st.content) {
                // Two definitions of the instrument in flight: not evidence either way (#97).
                ID_DROP_SKEW
            } else if content == st.content {
                ID_DROP_DUPLICATE
            } else {
                ID_DROP_CONFLICT
            };
            return verdict(IdDecision::Drop(reason), None);
        }
        if update_id_newer(id, st.last) && advance <= self.max_jump {
            *st = UpdateIdState::new(id, content, now_ns);
            return verdict(IdDecision::Admit, None);
        }
        // Refused. Before classifying it, see whether it corroborates a held jump: checked for any
        // refused ID because one within the cap of a candidate near `2^31` ahead can wrap to compare
        // as older than `last`.
        if let Some(c) = st.candidate {
            let near = (id.wrapping_sub(c.id) as i32).unsigned_abs() <= self.max_jump;
            if c.from != from && near {
                *st = UpdateIdState::new(id, content, now_ns);
                return verdict(IdDecision::Admit, Some(ID_RESET_CORROBORATED_JUMP));
            }
        }
        if update_id_newer(id, st.last) {
            st.candidate = Some(JumpCandidate { id, from });
            verdict(IdDecision::Drop(ID_DROP_JUMP), None)
        } else {
            verdict(IdDecision::Drop(ID_DROP_STALE), None)
        }
    }
}

/// One order-level `book` event's venue identity: which order, what happened to it, and the state it
/// ended in. Every publisher of a distributed venue reports these identically for one venue event, so
/// the first arrival is published and the rest collapse. Never the producer's `per_instrument_seq` —
/// that is per publisher and unrelated across paths (measured: three unrelated bases for one execution).
///
/// `size_bits` is part of the *identity*, not merely content compared after the fact: successive
/// partial fills of one order share the id, the action and the resting price and differ only here, so
/// omitting it would collapse the second fill as a duplicate of the first and leave every consumer's
/// book holding a quantity the venue has already reduced.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct OrderEvent {
    order_id: u64,
    action: BookAction,
    price_bits: u64,
    size_bits: u64,
}

/// Why a market must be re-baselined before it can be served again — also the `reason` label on
/// `dz_mbo_forced_rebaselines_total`, whose per-venue children are pre-resolved in the order
/// [`forced_idx`] gives.
const FORCED_DISAGREEMENT: &str = "disagreement";
const FORCED_DROPPED_BATCH: &str = "dropped_batch";

/// Index of a forced-re-baseline reason into [`VenueMetrics::forced_rebaselines`].
fn forced_idx(reason: &str) -> usize {
    usize::from(reason == FORCED_DROPPED_BATCH)
}

/// One order this market has published anything for.
///
/// The removed entries here are the cross-publisher resurrection guard, and this is the only place
/// that can hold it: a venue never reuses an `order_id`, but `ingest::book`'s per-publisher set
/// cannot see a *peer's* delete, so a lagging publisher's first and only copy of an `Add` for an
/// order another publisher already killed passes every check that book makes.
struct Slot {
    /// The venue time of the last change this market **published** for the order, and the quantity
    /// [`MarketEvents::forget_expired`] ages the entry by.
    ///
    /// ⚠️ **Frozen at the removal.** Refreshing it instead lets one laggard's repeated copies hold
    /// the entry — and everything queued behind it — above the frontier indefinitely.
    ///
    /// Freezing is sound because the stamp derives from that instrument's own
    /// `book.last_event_ts()` under a contiguous per-instrument sequence, so a later copy of the
    /// removal describes the same venue event and the entry's age is the event's age. It is written
    /// through [`ChannelClock::stamp`], which **clamps down** to the channel's newest — the one
    /// deviation from "that instrument's own stamp", and it only ever lowers. A clamped removal
    /// therefore ages out early, so a peer's stale add can land between the clamped value and the
    /// true removal time. Reaching that needs a host clock more than [`MAX_FUTURE_SKEW_NS`] off the
    /// venue's **and** a peer tens of seconds behind at the same moment, against a measured p99.99
    /// inter-path separation of 2.77 s, and it self-heals on that order's next event.
    ///
    /// Any *other* change to where the stamp comes from — a channel-grain stamp that can raise it, a
    /// coalesced multi-instrument batch — breaks the freeze silently and is not covered by that
    /// reasoning.
    last_ts: u64,
    /// The smallest resting quantity any path has claimed for the order; `0.0` means removed.
    size: f64,
    /// Which path claimed that size — `None` for a floor a re-baseline seeded. A re-baseline
    /// republishes the pointwise-minimum view, which belongs to no single path, so an owner no
    /// publisher can match is what keeps the next larger claim challenged whichever path makes it —
    /// including the one whose batch discharged the re-baseline, which would otherwise re-assert its
    /// own stale size unopposed.
    owner: Option<Transport>,
}

impl Slot {
    fn removed(&self) -> bool {
        self.size == 0.0
    }
}

/// The process-wide budget for removed-order entries. Counting them in one place is what lets a busy
/// market hold every removal inside the retention window — which is what the guard actually needs —
/// while the figure that threatened the host, the sum across every tracked market, stays bounded.
#[derive(Default)]
struct GuardBudget {
    held: usize,
    /// The largest removed population any one market holds, and which market holds it.
    ///
    /// Tracked separately because `held` is a sum against [`MAX_TOMBSTONES_TOTAL`]: one market walking
    /// away from the rest — its own frontier stuck, or its removals arriving faster than the window
    /// forgets them — is flat headroom on the aggregate.
    ///
    /// A lagging high-water rather than a true maximum, which would cost a scan of every tracked market
    /// per batch: it follows the market that set it exactly while that market keeps being observed, and
    /// is raised by any market that overtakes it. So it reads stale-**high** for a market that has gone
    /// quiet — the direction an alert can live with — and lags by one batch after the leader shrinks.
    /// What it must never do is read *zero* while the process is at its ceiling, which is why dropping
    /// the market that set it re-seats the figure on the largest survivor
    /// ([`Arbiter::drop_book_events`]) rather than zeroing it.
    peak: usize,
    peak_market: Option<MarketKey>,
    /// Whether the recount has already been paid for the current excursion above the ceiling. The
    /// shed is advisory — it frees only what the admitting market holds — so `over()` can stay true
    /// for a long window, and the recount is an O(markets) scan that only needs to happen once per
    /// crossing. Cleared the moment the process is back under.
    resynced_while_over: bool,
}

impl GuardBudget {
    fn take(&mut self) {
        self.take_n(1);
    }

    fn take_n(&mut self, n: usize) {
        self.held += n;
        self.publish();
    }

    /// `saturating_sub` so an accounting slip degrades to an under-count rather than a panic on the
    /// ingest hot path; `guarded_tombstones_are_counted_exactly` is what actually pins the arithmetic.
    fn release(&mut self, n: usize) {
        debug_assert!(self.held >= n, "released {n} of {} tombstones", self.held);
        self.held = self.held.saturating_sub(n);
        self.publish();
    }

    /// Kept on the mutation rather than on the emit path, so the gauge is not stale-high exactly when
    /// an operator reads it — after a disowning, a session reset or on a market that has gone quiet.
    fn publish(&self) {
        metrics().mbo_guarded_tombstones.set(self.held as i64);
    }

    fn over(&self) -> bool {
        self.held > MAX_TOMBSTONES_TOTAL
    }

    /// Raise the per-market high-water onto `key`, in O(1). A market that *falls* below the figure it
    /// holds is [`Arbiter::observe_market_peak`]'s to re-seat: only that scope can see what the
    /// remaining markets hold.
    fn observe_market(&mut self, key: &MarketKey, n_dead: usize) {
        if n_dead > self.peak {
            self.peak = n_dead;
            self.peak_market = Some(key.clone());
            metrics().mbo_guarded_tombstones_max.set(n_dead as i64);
        }
    }

    /// Whether `key` is the market the high-water currently reports.
    fn peaks(&self, key: &MarketKey) -> bool {
        self.peak_market.as_ref() == Some(key)
    }

    /// Re-seat the high-water on `(key, n_dead)`, the largest market left once the one holding it
    /// stopped describing the figure — dropped, or retired below it.
    fn reseat_peak(&mut self, largest: Option<(MarketKey, usize)>) {
        let (key, n_dead) = largest.unzip();
        self.peak = n_dead.unwrap_or(0);
        self.peak_market = key;
        metrics().mbo_guarded_tombstones_max.set(self.peak as i64);
    }

    /// Recount from the populations themselves. The running total is an optimization; without this it
    /// is a correctness dependency one line deep, and an over-count that no market can pay off leaves
    /// every order-level market in the process disowned on every batch, forever.
    fn resync(&mut self, held: usize) {
        self.held = held;
        self.publish();
    }
}

/// The venue-time clock one `(source, category, channel)` runs on, and the frontier derived from it.
///
/// Per channel rather than per market because most markets on a channel are idle: a market's own
/// stamps say nothing about how far the venue has moved, so a frontier advanced only by a market's
/// own traffic would forget nothing on a quiet one and everything at once when it woke up.
#[derive(Default)]
struct ChannelClock {
    /// The newest venue stamp accepted on this channel. `None` between an `EndOfSession` and the
    /// first batch after it — an `Option`, never a sentinel, because `0` is a real stamp: a snapshot
    /// install with no pending delta past its anchor emits one.
    newest_ts: Option<u64>,
    /// The monotonic time `newest_ts` last **moved**. Keyed on movement rather than on "a batch was
    /// accepted": the forward bound below leaves a past-the-bound batch accepted, so an
    /// acceptance-keyed timer would never fire in the one state the re-seat exists for.
    moved_at: u64,
    /// The monotonic time the forward bound started refusing advances **continuously**, cleared by
    /// any accepted one. The movement-keyed wait above is not enough on its own, and the case that
    /// needs this is an ordinary publisher bug rather than a forged publisher: **a unit mismatch where
    /// the mis-stamping path owns the clock.** Path A stamps milliseconds and seeds the channel; path B
    /// stamps nanoseconds and is a million times ahead of it — but B is *not* past the host-clock
    /// anchor, because B is emitting the correct time, so the anchor cannot recover this. Meanwhile
    /// A's tiny advances are all accepted, keeping `moved_at` fresh forever while every honest path is
    /// refused. The frontier then pins below the whole channel for the life of the process: nothing
    /// is refused (the safe direction) but nothing is forgotten either, so the population grows to
    /// the process ceiling and the guard's reach silently reverts to a count. An old-session replay
    /// reaches the same state by the same route.
    ahead_since: Option<u64>,

    /// The highest stamp seen since a write **consumed** the last one, whether or not it advanced
    /// `newest_ts`. Taken **before** rule 1 can refuse a batch — sampled after the refusal, a session
    /// restarting *lower* leaves the hatch nothing to re-seat from.
    ///
    /// Not a lifetime maximum, which would re-seat to a stale value and is the whole failure the
    /// hatch exists to undo. It does survive any number of accepted advances that land *below* it,
    /// which is deliberate — that is exactly the crawl `ahead_since` is about — so a departed path's
    /// last refused stamp can still win it one interval later. The anchor bounds what that costs.
    sample: Option<u64>,
}

impl ChannelClock {
    /// The **one** place `newest_ts` is written, so the writers that would otherwise diverge —
    /// advance, session unset, first-batch seed, re-seat — cannot disagree about stamping `moved_at`
    /// or about what the sample and the ahead timer then mean.
    fn set(&mut self, ts: Option<u64>, now: u64) {
        // The sample and the ahead timer are cleared only by a write that **consumed** the sample —
        // the one thing that means "caught up with the traffic arriving". A write landing below the
        // highest stamp on the channel is a clock crawling behind it, and clearing either there is
        // what would starve the hatch of the evidence that re-seats past that crawl.
        if ts.is_none_or(|t| self.sample.is_none_or(|s| t >= s)) {
            self.sample = None;
            self.ahead_since = None;
        }
        self.newest_ts = ts;
        self.moved_at = now;
    }

    /// Take one batch's stamp: the hatch's sample first, then the advance the forward bound may
    /// refuse. Returns whether it refused one.
    ///
    /// `wall` is the host clock, and a stamp implausibly ahead of it is refused **before** it can
    /// sample or advance anything. Without that anchor the per-step bound caps one advance while a
    /// *stream* of in-bound ones ratchets the frontier arbitrarily far ahead, refusing every honest
    /// publisher on the channel and leaving the forger's own stamps the only ones inside the window.
    /// [`MAX_FUTURE_SKEW_NS`] is the same absolute check the quote and depth floors already apply to
    /// this field.
    fn observe(
        &mut self,
        ts: u64,
        now: u64,
        wall: u64,
        cfg: &BookGuardConfig,
    ) -> Option<&'static str> {
        let cap = wall.saturating_add(MAX_FUTURE_SKEW_NS);
        let ts = if ts > cap {
            // Sampled **at the cap**, not skipped. A host clock that runs behind venue time by more
            // than the skew anchors every batch on the channel, and a path that samples nothing
            // leaves the hatch with no evidence at all: `newest_ts` freezes, nothing is forgotten,
            // and the population grows to the process ceiling because of an NTP step. Capping
            // instead re-seats the frontier onto the host clock, so retention degrades to being
            // measured in host time rather than stopping.
            self.ahead_since.get_or_insert(now);
            self.sample = Some(self.sample.map_or(cap, |s| s.max(cap)));
            return Some(BOUND_ANCHOR);
        } else {
            ts
        };
        self.sample = Some(self.sample.map_or(ts, |s| s.max(ts)));
        match self.newest_ts {
            // The first batch of a session seeds unconditionally: the bound has nothing to measure
            // against, and a zero plus a forward bound is itself a wedge. The host-clock anchor above
            // is what keeps that seed honest.
            None => {
                self.set(Some(ts), now);
                None
            }
            Some(newest) if ts > newest => {
                if ts - newest <= cfg.max_ts_jump_ns {
                    self.set(Some(ts), now);
                    None
                } else {
                    // **The batch is still processed.** Refusing it wedges the channel permanently:
                    // `newest_ts` only advances from what it accepts, so after one legitimate jump
                    // every later batch is further ahead than the last. The bound cannot tell "the
                    // publisher jumped" from "we were away", and a whole-channel gap is ordinary.
                    self.ahead_since.get_or_insert(now);
                    Some(BOUND_JUMP)
                }
            }
            _ => None,
        }
    }

    /// Re-seat `newest_ts` from the batches actually arriving, once it has failed to move for
    /// `reseat_after_ns` **or** the forward bound has been refusing for that long. May move it in
    /// either direction, and is by construction a bypass of the forward bound — but not of the
    /// host-clock anchor, which filtered the sample on the way in.
    ///
    /// It covers four states: the bound holding the frontier too low after a gap, a session clock
    /// restarting lower, a peer still in the old session re-raising it after a reset, and a crawling
    /// clock holding the channel below every honest path on it.
    fn reseat(&mut self, now: u64, cfg: &BookGuardConfig) -> bool {
        let stuck = now.saturating_sub(self.moved_at) >= cfg.reseat_after_ns;
        let ahead = self
            .ahead_since
            .is_some_and(|t| now.saturating_sub(t) >= cfg.reseat_after_ns);
        if !stuck && !ahead {
            return false;
        }
        // An empty sample is a no-op that does **not** restamp the timer, or a channel whose clock
        // just moved would keep resetting the wait it is meant to be running down.
        let Some(sample) = self.sample.take() else {
            return false;
        };
        self.set(Some(sample), now);
        true
    }

    /// The venue time before which an event is refused and a removed entry is forgotten — one value,
    /// read by both sides of a batch. `None` while `newest_ts` is unset, where rule 1 admits
    /// everything and rule 2 forgets nothing.
    fn frontier(&self, cfg: &BookGuardConfig) -> Option<u64> {
        self.newest_ts.map(|t| t.saturating_sub(cfg.retention_ns))
    }

    /// The stamp a batch is **judged and recorded** by: its own, held down to the newest stamp this
    /// channel has accepted, or to the host-clock cap on a channel that has accepted none.
    ///
    /// Every batch the forward bound refused is still served, so its raw stamp can be unboundedly
    /// above the frontier. Recorded unclamped it pins the head of the forgetting queue — nothing
    /// behind it ages out either — and, on a live order, refuses every genuine later change to that
    /// order as stale. Clamping is a no-op on any batch that advanced the clock, which is every batch
    /// in steady state.
    ///
    /// ⚠️ The `None` branch is not a formality. A batch the *anchor* refused leaves `newest_ts` unset,
    /// so on a channel's first batch — every cold start, and every batch after an `EndOfSession` —
    /// falling back to the raw stamp hands the far-future value straight to the rules it was
    /// filtered out of.
    fn stamp(&self, ts: u64, wall: u64) -> u64 {
        ts.min(
            self.newest_ts
                .unwrap_or_else(|| wall.saturating_add(MAX_FUTURE_SKEW_NS)),
        )
    }
}

/// One order-level market's cross-publisher race state: the events recently delivered to the wire, and
/// the resting state of each order the market has published.
///
/// The dedup window ([`MAX_SEEN_ORDER_EVENTS`] and the caller's time window) is a cost knob. What
/// bounds the resurrection guard is the channel's venue-time frontier ([`ChannelClock`]) — a quantity
/// the wire supplies, rather than a count this process picks or an agreement it waits for.
#[derive(Default)]
struct MarketEvents {
    /// Delivered events mapped to the publisher that delivered each first and when it arrived.
    seen: HashMap<OrderEvent, (Transport, u64)>,
    /// `seen` in delivery order, oldest first, for both bounds.
    order: VecDeque<OrderEvent>,
    /// Per order this market has published anything for, its [`Slot`].
    resting: HashMap<u64, Slot>,
    /// Eviction order for the live floors and forgetting order for the removed entries, oldest first,
    /// **separately bounded** because what dropping one costs depends entirely on which population it
    /// comes from: a live floor re-seeds itself on that order's next update, while nothing re-seeds a
    /// removed entry — it is forgotten on age alone.
    ///
    /// A removal moves its id from `live` to `dead`, so an entry ages from when the order died rather
    /// than from the add it replaced. Entries are removed lazily: an id whose slot no longer matches
    /// the queue it surfaces from is skipped, and [`Self::compact`] bounds the slack. `n_live`/`n_dead`
    /// count the real populations, since the queues carry that slack.
    live: VecDeque<u64>,
    dead: VecDeque<u64>,
    n_live: usize,
    n_dead: usize,
    /// Removed entries this market's forgetting has *looked at*, cumulative. The population says
    /// nothing about the work one batch does, which is the quantity a per-batch bound is about.
    #[cfg(test)]
    examined: u64,
    /// One-shot: why this market can no longer be served from either path's deltas, drained by the
    /// caller. Set when two paths disagreed about an order's resting state, because from then on
    /// neither publisher's feed is known to describe the book a consumer holds.
    forced: Option<&'static str>,
}

/// Whether one order event reached the wire, and why not when it did not.
enum EventVerdict {
    /// First delivery of this venue event: publish it.
    Deliver,
    /// A peer delivered it already: collapse this copy.
    Duplicate,
    /// An order this market has already published as gone. A venue never reuses an id, so this is a
    /// lagging publisher's stale copy — drop it, or every consumer resurrects a dead order.
    Resurrection,
    /// Older than the last change this market published for that order, so it describes a state the
    /// venue has left.
    Stale,
    /// This publisher claims more is resting for the order than a peer already reported, so one of the
    /// two books has drifted. Neither copy is published: the larger rewinds the consumer past a fill
    /// the venue already applied, the smaller lets a forged size mute a real order.
    Disagreement,
}

impl MarketEvents {
    /// The race decision for one order-level change from `publisher`, stamped `source_ts` by the venue
    /// and arriving at `arrival_ns`, with events older than `window_ns` forgotten first.
    ///
    /// **A refused change is never entered into the dedup window.** A returning link's backlog is tens
    /// of thousands of refusals, and recording them would churn the window's [`MAX_SEEN_ORDER_EVENTS`]
    /// entries and evict the healthy paths' genuinely recent ones.
    fn admit(
        &mut self,
        ev: OrderEvent,
        publisher: Transport,
        arrival_ns: u64,
        source_ts: u64,
        window_ns: u64,
        budget: &mut GuardBudget,
    ) -> EventVerdict {
        self.expire(arrival_ns, window_ns);
        if self.seen.contains_key(&ev) {
            return EventVerdict::Duplicate;
        }
        let size = f64::from_bits(ev.size_bits);
        match self.resting.get(&ev.order_id) {
            // Removed. A non-zero size would resurrect it, whatever its stamp says; a repeat of the
            // removal is a no-op the consumer can absorb, so it goes out — and it does not refresh the
            // entry's age (see [`Slot::last_ts`]).
            Some(slot) if slot.removed() => {
                if size != 0.0 {
                    return EventVerdict::Resurrection;
                }
            }
            Some(slot) => {
                // Before the size comparison, deliberately. A stale copy of the add for an order the
                // venue has since partially filled claims more than the peer reported, and testing
                // size first reads that as drift and forces a re-baseline — the false disagreement
                // this rule exists to subsume. A **removal** is never refused here: refusing it
                // strands the order live in every consumer's book.
                if size != 0.0 && source_ts < slot.last_ts {
                    return EventVerdict::Stale;
                }
                let (floor, owner) = (slot.size, slot.owner);
                if size == 0.0 {
                    self.remove_order(ev.order_id, source_ts, budget);
                } else if size > floor && owner != Some(publisher) {
                    // A resting order only shrinks, so one of the two books has missed a fill. Which
                    // one is unknowable here, so the market re-baselines instead of picking.
                    self.force(FORCED_DISAGREEMENT);
                    return EventVerdict::Disagreement;
                } else if let Some(slot) = self.resting.get_mut(&ev.order_id) {
                    // Infallible — the match branch above holds the same key — and written as an `if
                    // let` rather than an `expect` because a panic here kills every feed's ingest.
                    if size < floor {
                        slot.size = size;
                        slot.owner = Some(publisher);
                    }
                    slot.last_ts = source_ts;
                }
            }
            None => {
                if size == 0.0 {
                    self.remove_order(ev.order_id, source_ts, budget);
                } else {
                    self.track_floor(ev.order_id, size, Some(publisher), source_ts, budget);
                }
            }
        }
        self.seen.insert(ev, (publisher, arrival_ns));
        self.order.push_back(ev);
        while self.order.len() > MAX_SEEN_ORDER_EVENTS {
            if let Some(old) = self.order.pop_front() {
                self.seen.remove(&old);
            }
        }
        EventVerdict::Deliver
    }

    /// Track one order's resting floor, `by` the path that claimed it (`None` for a re-baseline's seed).
    fn track_floor(
        &mut self,
        order_id: u64,
        size: f64,
        by: Option<Transport>,
        last_ts: u64,
        budget: &mut GuardBudget,
    ) {
        let slot = Slot {
            last_ts,
            size,
            owner: by,
        };
        match self.resting.insert(order_id, slot) {
            Some(prior) if !prior.removed() => {}
            // Either new, or brought back by the wire's own snapshot: in both cases the order belongs
            // in the live queue, and in the second the removed entry it replaced no longer counts.
            prior => {
                if prior.is_some() {
                    self.n_dead -= 1;
                    budget.release(1);
                }
                self.n_live += 1;
                self.live.push_back(order_id);
            }
        }
        self.bound_live();
    }

    /// Record one order as gone, queued for forgetting from the venue time it died — the stale entry
    /// its add left in `live` is skipped when it surfaces.
    fn remove_order(&mut self, order_id: u64, last_ts: u64, budget: &mut GuardBudget) {
        if let Some(slot) = self.resting.get(&order_id) {
            // Already removed: the age stays the first removal's (see [`Slot::last_ts`]), and
            // re-queuing would leave two entries for one order in `dead`.
            if slot.removed() {
                return;
            }
            self.n_live -= 1;
        }
        self.resting.insert(
            order_id,
            Slot {
                last_ts,
                size: 0.0,
                owner: None,
            },
        );
        self.n_dead += 1;
        budget.take();
        self.dead.push_back(order_id);
        self.assert_consistent();
    }

    /// Hold the live floors to [`MAX_GUARDED_ORDERS`].
    ///
    /// A floor's eviction is silent — the order's next update re-seeds it — so this is a
    /// drift-detection budget, not a correctness one, which is what lets a recovery snapshot far
    /// larger than the cap (the flagship market's is 44,598 orders) seed itself without spending the
    /// guard. The removed entries have no count cap of their own: what sizes them is the retention
    /// window, and a count standing in for a time tolerance is simultaneously far too much for a quiet
    /// market and far too little for a busy one.
    fn bound_live(&mut self) {
        while self.n_live > MAX_GUARDED_ORDERS {
            let Some(id) = Self::pop(&mut self.live, &self.resting, |s| !s.removed()) else {
                break;
            };
            self.resting.remove(&id);
            self.n_live -= 1;
        }
        self.compact();
        self.assert_consistent();
    }

    /// Forget the removed entries older than the channel's frontier — rule 2, on the **same** frontier
    /// value rule 1 refuses on. That sharing is the whole safety argument: an event is admitted only
    /// while its entry is still present, so a stale change can never slip past an entry already
    /// dropped.
    ///
    /// Head of `dead` only, and bounded per batch. `dead` is in removal order, which is only
    /// *approximately* ordered by `last_ts` — two paths' batch stamps interleave, p99.99 2.77 s apart —
    /// so head-of-queue forgetting leaves bounded slack rather than taking everything eligible; it is
    /// still O(1) and the slack is under 10% of the population. The per-batch bound is for the other
    /// end: an upward re-seat after a long gap makes the whole population eligible at once, and
    /// forgetting 119k entries inline would stall every receiver on every feed on the one arbiter
    /// mutex.
    fn forget_expired(&mut self, frontier: Option<u64>, budget: &mut GuardBudget) {
        let Some(frontier) = frontier else {
            return;
        };
        let mut forgotten = 0usize;
        while forgotten < MAX_FORGOTTEN_PER_BATCH {
            let Some(&id) = self.dead.front() else {
                break;
            };
            #[cfg(test)]
            {
                self.examined += 1;
            }
            if let Some(slot) = self.resting.get(&id) {
                // A queue entry whose order is live again is the slack a re-baseline's seeding left
                // behind: drop it **without consulting its age**, which now describes a floor.
                if slot.removed() {
                    if slot.last_ts >= frontier {
                        break;
                    }
                    self.resting.remove(&id);
                    self.n_dead -= 1;
                    budget.release(1);
                }
            }
            self.dead.pop_front();
            forgotten += 1;
        }
        self.compact();
        self.assert_consistent();
    }

    /// Forget this market's oldest removed entry whatever its age — the process-wide ceiling's
    /// backstop, which should be unreachable. Returns whether one went.
    fn forget_oldest_removed(&mut self, budget: &mut GuardBudget) -> bool {
        let Some(id) = Self::pop(&mut self.dead, &self.resting, |s| s.removed()) else {
            return false;
        };
        self.resting.remove(&id);
        self.n_dead -= 1;
        budget.release(1);
        self.assert_consistent();
        true
    }

    /// The oldest queued id whose slot still matches `want`, dropping the stale entries ahead of it.
    fn pop(
        queue: &mut VecDeque<u64>,
        resting: &HashMap<u64, Slot>,
        want: impl Fn(&Slot) -> bool,
    ) -> Option<u64> {
        while let Some(&id) = queue.front() {
            queue.pop_front();
            if resting.get(&id).is_some_and(&want) {
                return Some(id);
            }
        }
        None
    }

    /// Drop the stale entries a removal leaves behind, so the queues stay proportional to the state
    /// they order rather than to the market's whole history. Amortized O(1): each scan halves the
    /// slack, so it costs one pass per population's worth of pushes.
    fn compact(&mut self) {
        if self.live.len() > 2 * MAX_GUARDED_ORDERS {
            let resting = &self.resting;
            self.live
                .retain(|id| resting.get(id).is_some_and(|s| !s.removed()));
        }
        if self.dead.len() > 2 * self.n_dead.max(MAX_GUARDED_ORDERS) {
            let resting = &self.resting;
            self.dead
                .retain(|id| resting.get(id).is_some_and(|s| s.removed()));
        }
        // Capacity, not just length. A market whose paths drift apart for a minute and then recover
        // holds a map and a queue sized for the peak forever, and the process-wide budget counts live
        // entries rather than the memory behind them — so at `MAX_BOOK_MARKETS` the retained capacity,
        // not the population, is what would exhaust the host.
        let population = self.n_live + self.n_dead;
        if self.resting.capacity() > 4 * population.max(MAX_GUARDED_ORDERS) {
            self.resting
                .shrink_to(2 * population.max(MAX_GUARDED_ORDERS));
            self.live.shrink_to(2 * self.n_live.max(MAX_GUARDED_ORDERS));
            self.dead.shrink_to(2 * self.n_dead.max(MAX_GUARDED_ORDERS));
        }
    }

    /// The quantities this struct derives by hand, checked against the state they describe.
    ///
    /// Seven of the nine defects review has found in this guard were one of these disagreeing with
    /// reality — a counter not mirrored on some drop path, a queue that lost an entry — rather than
    /// the rule being wrong. Pinning those one scenario at a time is what let each of them ship green,
    /// so they are asserted on **every** mutation path instead: every test that touches this struct is
    /// now also an accounting test.
    ///
    /// Compiled out of release builds. The O(population) half is skipped on a market large enough for
    /// it to matter, which is only the tests that deliberately drive one to its ceiling — everywhere
    /// else it runs.
    fn assert_consistent(&self) {
        if !cfg!(debug_assertions) {
            return;
        }
        debug_assert_eq!(
            self.seen.len(),
            self.order.len(),
            "seen and its order disagree"
        );
        debug_assert!(
            self.dead.len() >= self.n_dead,
            "the dead queue lost a removed order"
        );
        debug_assert!(
            self.live.len() >= self.n_live,
            "the live queue lost a floor"
        );
        if self.resting.len() > AUDIT_POPULATION {
            return;
        }
        let (mut live, mut dead) = (0usize, 0usize);
        for slot in self.resting.values() {
            if slot.removed() {
                dead += 1;
                // A removal clears the owner. Left set, the path that made it would be exempt from the
                // size gate if the order came back through a re-baseline's seeding.
                debug_assert!(slot.owner.is_none(), "a removed order still names an owner");
            } else {
                live += 1;
            }
        }
        debug_assert_eq!(self.n_live, live, "n_live disagrees with the floors held");
        debug_assert_eq!(
            self.n_dead, dead,
            "n_dead disagrees with the removed orders held"
        );
    }

    /// Record why this market must re-baseline. First cause wins: the flag is one-shot and a second
    /// cause before it is drained describes the same unserveable market.
    fn force(&mut self, reason: &'static str) {
        self.forced.get_or_insert(reason);
    }

    /// Re-point the race state at a re-baseline's book.
    ///
    /// The consumer's book is replaced wholesale, so nothing delivered before it can be a duplicate of
    /// anything that follows and the dedup window goes. The **resurrection guard does not**: a venue
    /// still never reuses an order id, so a peer's stale `Add` for an order this snapshot does not
    /// contain must still be refused. `changes` seeds the floor with the snapshot's own orders, so a
    /// later peer claiming more is resting for one of them is still caught as drift.
    ///
    /// Seeded at `seed_ts` — the channel's newest stamp, **not** the batch's own. A `Clear`-led batch
    /// is stamped with the book's age rather than with a delivery time, and a cold start's is `0`;
    /// seeding from it would leave every seeded order accepting changes the venue has long left.
    ///
    /// The seeded floors are owned by **no path**: what is republished is the pointwise-minimum view of
    /// every path, so stamping `publisher` — whose batch merely discharged the flag — would exempt that
    /// path from the gate and let it re-assert the stale, larger size the re-baseline was called to
    /// correct. Seeding still cannot raise the flag it just discharged: a seed evicts live floors
    /// before anything else, and a live floor's eviction is silent.
    fn rebaselined(&mut self, changes: &[BookChange], seed_ts: u64, budget: &mut GuardBudget) {
        self.seen.clear();
        self.order.clear();
        self.forced = None;
        // An order the market had removed and the snapshot names is seeded like any other: what is
        // republished is what the consumer now holds, and refusing to track it would leave the guard
        // rejecting every later change to an order the consumer can see.
        for c in changes.iter().filter(|c| c.order_id != 0 && c.size != 0.0) {
            self.track_floor(c.order_id, c.size, None, seed_ts, budget);
        }
    }

    /// Forget events delivered more than `window_ns` before `now`. `order` is in delivery order, so the
    /// scan stops at the first entry still inside the window.
    fn expire(&mut self, now: u64, window_ns: u64) {
        while let Some(oldest) = self.order.front() {
            let Some(&(_, arrival)) = self.seen.get(oldest) else {
                self.order.pop_front();
                continue;
            };
            if now.saturating_sub(arrival) <= window_ns {
                return;
            }
            let old = self.order.pop_front();
            if let Some(old) = old {
                self.seen.remove(&old);
            }
        }
    }
}

/// Per-key bounded dedup of recently-seen identities. Keeps the most recent `capacity` values per
/// key, so a duplicate from a second publisher (or a reorder within the window) is dropped while
/// memory stays bounded.
///
/// Window correctness depends on the `no_business_duplicates` oracle's assumption that each identity
/// is unique per `(source, symbol)`: the window must exceed the worst-case number of distinct values
/// between competing publishers' copies of the same value, or a late duplicate re-emits.
/// Per-key window contents: each tracked value mapped to the `(publisher, arrival_ns)` of the copy
/// that first delivered it, plus a FIFO of values for bounded (capacity) eviction.
type DedupSeen<V, P> = (HashMap<V, (P, u64)>, VecDeque<V>);

pub struct WindowedDedup<K, V, P> {
    capacity: usize,
    /// Per key: the most recent `capacity` values and their first-deliverer attribution.
    seen: HashMap<K, DedupSeen<V, P>>,
}

impl<K: Eq + Hash + Clone, V: Eq + Hash + Copy, P: Eq + Copy> WindowedDedup<K, V, P> {
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity,
            seen: HashMap::new(),
        }
    }

    /// [`Admit::Emitted`] if `value` is first-seen for `key` (recording `publisher`/`arrival_ns`);
    /// otherwise a duplicate still in the window — [`Admit::Contest`] (reporting the lead) when it
    /// comes from a *different* publisher than the one that first delivered it, else
    /// [`Admit::Dropped`] (a same-publisher repeat).
    ///
    /// Records on the emit *decision*: in this gateway "emit" == handing the message to the
    /// broadcast channel, the only delivery step. A no-subscriber send desyncs no one, and a unique
    /// update dropped by a slow per-client channel is unrecoverable regardless — so there is no
    /// failed-send path on which the cache must avoid advancing.
    pub fn admit(&mut self, key: K, value: V, publisher: P, arrival_ns: u64) -> Admit<P> {
        let (seen, order) = self.seen.entry(key).or_default();
        if let Some(&(winner, winner_arrival_ns)) = seen.get(&value) {
            return if winner == publisher {
                Admit::Dropped
            } else {
                Admit::Contest {
                    winner,
                    lead_ns: arrival_ns.saturating_sub(winner_arrival_ns),
                }
            };
        }
        seen.insert(value, (publisher, arrival_ns));
        order.push_back(value);
        if order.len() > self.capacity {
            if let Some(old) = order.pop_front() {
                seen.remove(&old);
            }
        }
        Admit::Emitted { opened_tick: true }
    }
}

/// The paths serving one market under its Source ID, and whether an instrument has moved off that
/// ID while they still did: `Some(symbol)` is a purge owed once the last of them leaves.
struct SourcePaths {
    paths: HashSet<Transport>,
    released: Option<Option<Arc<str>>>,
}

/// The shared emit stage: owns the broadcast `Sender` plus the dedup state, and exposes one
/// `emit(msg, publisher)` entry point every ingest input funnels through. Quotes pass through the
/// per-`(source, symbol)` latch-to-leader [`StalenessFloor`] (keyed on [`QuoteId`], `P = Transport`),
/// MBO `depth` through its own latch-to-leader floor (keyed on [`DepthId`] — but with no
/// `source_ts == 0` bypass, see the `Depth` branch), trades through the [`WindowedDedup`] on `trade_id`,
/// and everything else (`Instrument`/`Midpoint`/`Status`) is broadcast unchanged. Wrapped in
/// [`SharedArbiter`] so the multicast receiver tasks and the WS input share one instance — hence one
/// floor per `(source, symbol)`, on which all sources race.
pub struct Arbiter {
    /// The backbone carries `Arc<FeedMessage>` so a per-subscriber delivery is a refcount bump, not
    /// a deep clone of the message's `String`/`Vec`s.
    tx: broadcast::Sender<Arc<FeedMessage>>,
    /// Cross-transport dedup for quotes. Deliberately EXEMPT from the session-reset escape hatch the
    /// depth floor gets (see `depths` below): the TOB `source_ts` is block time in the Unix epoch, monotonic
    /// across sessions by construction, so a session boundary cannot restart it below the latched
    /// high-water — and 0, the "not available" sentinel, bypasses this floor entirely. Revisit if
    /// a venue with a session-scoped quote clock is ever added. The key is `(SourceKey, symbol)`, both
    /// halves interned `Arc`s, so building it allocates nothing.
    quotes: StalenessFloor<(SourceKey, Arc<str>), QuoteId, Transport>,
    /// Cross-transport quote dedupe on the `Venue Update ID`, keyed like `quotes`. A key holding
    /// state here is judged by it instead of by `quotes`; see [`UpdateIdFloor`]. Exempt from the
    /// session-reset path for the reason `quotes` is: the counter is the venue's.
    quote_ids: UpdateIdFloor<QuoteIdKey, QuoteWire, Transport>,
    /// `SourceKey`s that stopped using the `Venue Update ID` after a `conflict`, each until a
    /// monotonic instant ([`QUOTE_ID_DISABLE_NS`] after it). Their quotes take today's floor or
    /// bypass meanwhile; one entry per `SourceKey`, dropped when it expires.
    quote_id_disabled: HashMap<SourceKey, u64>,
    /// The clock the quote ID regime timeout runs on: the host's monotonic clock, so an NTP step
    /// cannot stretch or cut it. A field only so a test can drive it.
    quote_id_clock: Box<dyn Fn() -> u64 + Send>,
    trades: WindowedDedup<(SourceKey, Arc<str>), u64, Transport>,
    /// Cross-publisher dedup for MBO `depth`. Each publisher reconstructs its own book (per
    /// `(publisher, instrument)` in [`crate::ingest::processor::MboProcessor`]) and emits full-state
    /// snapshots; this floor collapses the redundant publishers' depth the same way the quote floor
    /// collapses redundant BBOs — latch-to-leader per `(source, symbol)` tick, keyed on [`DepthId`].
    ///
    /// The floor assumes `source_ts_ns` is monotonic non-decreasing **within a session**; it does
    /// NOT assume monotonicity across session boundaries. If a venue restarts its event clock below
    /// the latched high-water, every later depth would be dropped as stale with no full-state
    /// self-heal (the floor stays latched) — so the MBO processor clears the affected entries on
    /// `EndOfSession` / `InstrumentReset` via [`Arbiter::reset_depth_floor_for_symbol`], the
    /// session-reset escape hatch.
    depths: StalenessFloor<(SourceKey, Arc<str>), DepthId, Transport>,
    /// Shared latest-`depth` map the WS server replays on connect, keyed `(source, symbol)`. Written
    /// here — on the floor's **admit** decision — so the replayed snapshot is always the *leader's*
    /// broadcast book, never a non-leader publisher's (possibly divergent) copy that never crossed
    /// the floor. `None` when no WS replay map is wired (e.g. unit tests that only inspect the
    /// broadcast). The `MboProcessor` still purges this map on book eviction (bounding); it no longer
    /// writes it (single writer = this admit branch). Also purged by `reset_depth_floor_for_*`
    /// (the session-reset escape hatch), so a client connecting across a session boundary is not
    /// replayed the ended session's final book — see those methods' docs.
    depth_replay: Option<DepthSnapshot>,
    /// The latest admitted quote and trade per instrument (`--quote-map`), written by
    /// [`Self::send_admitted`] at every point a quote or trade reaches the broadcast, so it holds
    /// only what went out. `None` (the default) writes nothing and costs nothing.
    quote_map: Option<crate::model::QuoteMap>,
    /// The shared instrument catalog, so a Source ID purge drops the old ID's definition together
    /// with its depth and book, never before them (see [`Self::release_source_market`]).
    instrument_catalog: Option<InstrumentSnapshot>,
    /// Last broadcast content per `(source, channel, instrument_id)` plus the monotonic time it went
    /// out, so mirrored publishers' identical definition bursts collapse to one wire message while
    /// the content is still re-announced every [`INSTRUMENT_REANNOUNCE_NS`]. Keyed on the identity
    /// triple rather than `(source, symbol)`: the market-by-price wire truncates symbols to 16 bytes
    /// and two instrument ids already collide on one truncation in a live capture, so a
    /// symbol-keyed rate limit would starve a `{"channel":N}` subscriber of a definition another
    /// channel announced first. Bounded by the distinct instrument count, like the
    /// `InstrumentSnapshot` `processor::upsert_instrument` maintains.
    instrument_defs: HashMap<(SourceKey, u8, u32), (InstrumentId, u64)>,
    /// Per-venue pre-resolved metric children, so `emit` increments a cached handle instead of doing
    /// a `with_label_values` label-map lookup per message (mirrors the `SeqEvents` pattern in the
    /// receiver). Populated lazily on the first message for each venue; venues are a tiny fixed set.
    venue_metrics: HashMap<Arc<str>, VenueMetrics>,
    /// Per-venue arbitration mode, populated at startup from every `FEEDS` row — not from the
    /// *selected* rows: `emit`'s venue comes from the wire SourceID, so a venue can reach the
    /// arbiter without its feed being ingested (a remapped SourceID, or a public input, neither of
    /// which is `--feed`-gated). A venue absent from the map arbitrates as `Coordinated`. Keyed on
    /// the registry's `&'static str` rather than the `Arc<str>` the dedup keys use; lookups borrow
    /// as `&str`, so this needs no `venue_arc` interning.
    modes: HashMap<&'static str, ArbitrationMode>,
    /// The `(venue, category)` scopes whose paths stamp `batch_id` from one venue coordinate
    /// (`Feed::shared_batch_id`), keyed venue first so a lookup borrows the wire venue.
    shared_slots: HashMap<&'static str, HashSet<&'static str>>,
    /// Rate limit for the path-divergence warning, which runs inside the shared mutex.
    divergence_log: WarnRateLimit,
    /// Who owns each `(source, symbol)` zero-id tape, and when they last printed. A bypassed
    /// `trade_id == 0` has no window to collapse against, so a *concurrent* second publisher's
    /// zero-id prints are pure duplicates; they are still forwarded (dropping is an authority
    /// decision, not a dedup one) but counted and logged.
    ///
    /// Ownership is not a permanent latch: a challenger takes it over once the incumbent has been
    /// silent for [`NO_ID_TAPE_HANDOVER_NS`]. Tape ownership moves at runtime — a failed path, an
    /// authority transfer, a reconciler handing the tape from one feed row to another — and latching
    /// the first publisher forever would report every legitimate failover as a double-print for the
    /// life of the process, which is exactly the alert nobody would then trust.
    ///
    /// Bounded like `instrument_defs`: one entry per `(source, symbol)` that ever carries a zero-id
    /// print, which no live feed does today.
    no_id_owner: HashMap<(SourceKey, Arc<str>), (Transport, u64)>,
    /// Which **path** serves each `Sticky` universe's tape, keyed on `(source, category)` plus — for
    /// a print from a derived row ([`Arbiter::emit_scoped`]'s `per_channel`) — its canonical
    /// `channel`, `None` otherwise. See [`Arbiter::tape_path_admits`]. One entry per `Sticky`
    /// universe and channel that has ever printed — bounded by 257 per universe.
    ///
    /// Per channel because a universe's channels need not come off the same paths: a derived
    /// row's league channels pair with a sibling row's per channel (`reconcile::Universe`), and the
    /// reconciler can hand channel 11's tape to a market-by-price receiver on one host while a
    /// top-of-book receiver on another serves channel 10. One leader per category would then drop
    /// every channel-11 print, and the silence handover would never fire while channel 10 streams.
    /// Mirrored paths still collapse: they stamp the same canonical channel.
    ///
    /// Venue alone would let a publisher on one universe mute a publisher on a disjoint one: a
    /// single Source ID can carry universes that mirror nothing, and the gate below drops every
    /// print from a path that is not the leader. That drop has no bound in practice — the silence
    /// handover only fires once the incumbent stops, and an incumbent streaming its own universe
    /// never does — so the loser's tape goes dark for the life of the process.
    tape_leader: HashMap<(ScopeKey, Option<u8>), TapeLead>,
    /// Whether the zero-id double-print warning has fired; the metric carries the ongoing rate.
    no_id_conflict_logged: bool,
    /// Whether the "batches carry no `last`" warning has fired.
    book_withhold_logged: bool,
    /// Rate limit for the per-transfer log line. `health`/`health_revert` are per market and this
    /// path holds the shared mutex, so an unthrottled line is a synchronous write per market.
    transfer_log: WarnRateLimit,
    /// Single-path authority for the incremental `book` product, in **both** arbitration modes. A
    /// `source_ts` tick can hold several deltas, so the per-tick latch the quote floor uses would
    /// interleave two paths inside one logical event; there is no mode in which that is acceptable.
    books: StickyAuthority,
    /// The cross-path trade matcher: the only producer of the matched leads
    /// [`StickyAuthority::observe_matched_lead`] elects on.
    race: PathRace,
    /// The DoubleZero-vs-public race behind `GET /v1/race`.
    race_board: RaceBoard,
    /// Per-market `book` state, bounded by [`MAX_BOOK_MARKETS`] with `book_order` as the eviction
    /// queue (oldest first, mirroring `processor::PerPublisher`).
    book_markets: HashMap<MarketKey, BookMarket>,
    book_order: VecDeque<MarketKey>,
    /// Shared accumulated-`book` map the WS server replays on connect, keyed by [`MarketKey`].
    /// Mirrors the serving path's state: seeded from its accumulator on every
    /// re-baseline, then advanced by each admitted batch. `None` when no replay map is wired.
    book_replay: Option<BookSnapshot>,
    /// Withheld markets with their own gauge series ([`MAX_LABELLED_WITHHELD_MARKETS`]).
    book_withheld_labelled: HashSet<MarketKey>,
    /// Markets with their own counter series ([`MAX_LABELLED_LOST_MARKETS`]); never pruned.
    book_lost_labelled: HashSet<MarketKey>,
    /// Per order-level market, each publisher's standing (see [`PeerState`]). Bounded twice: evicted
    /// alongside `book_markets`, and the inner map only admits paths the authority already counts, so a
    /// spoofed-publisher flood cannot grow it.
    book_sync: HashMap<MarketKey, HashMap<Transport, PeerState>>,
    /// Per order-level market, the raced order events (see [`MarketEvents`]). Same bound and eviction.
    book_events: HashMap<MarketKey, MarketEvents>,
    /// Which paths have revealed each market under its Source ID, across every receiver, so an
    /// instrument moving off an ID purges that ID's state only once no path still serves it.
    /// Bounded like `book_markets`; a market past the bound is untracked and purges on release.
    source_paths: HashMap<MarketKey, SourcePaths>,
    /// Per `(source, category, channel)` venue clock — the frontier the resurrection guard admits and
    /// forgets on. Bounded by [`MAX_CHANNEL_CLOCKS`], oldest first, with `channel_clock_order` as the
    /// eviction queue.
    channel_clocks: HashMap<ChannelKey, ChannelClock>,
    channel_clock_order: VecDeque<ChannelKey>,
    /// Removed-order entries held across every market in `book_events`, bounded by
    /// [`MAX_TOMBSTONES_TOTAL`].
    guard: GuardBudget,
    /// How long a delivered order event is remembered (`--arb-book-dedup-window-ms`).
    book_dedup_window_ns: u64,
    /// The resurrection guard's venue-time tunables (`--arb-book-*`).
    book_guard: BookGuardConfig,
}

/// Who serves one `Sticky` venue's trade tape, per [`Arbiter::tape_path_admits`].
struct TapeLead {
    path: Transport,
    /// That path's last admitted print, for the silence handover.
    last_ns: u64,
    /// The book election this tape has already deferred to, so the deferral fires once per election
    /// rather than on every print by the elected path.
    honored_election: Option<Transport>,
}

/// One publisher's standing for an order-level market: whether its book is in sync, and when it last
/// delivered a batch. Both are needed — the flag alone cannot tell a healthy peer from a departed one.
#[derive(Default, Clone, Copy)]
struct PeerState {
    synced: bool,
    /// Monotonic time of this publisher's last *published* batch for the market; `0` until it publishes
    /// one, which is what keeps a publisher that only ever sent reference data from claiming to serve.
    last_batch_ns: u64,
}

/// Per-market state behind the `book` authority gate.
#[derive(Default)]
struct BookMarket {
    /// Set once a batch for this market has carried a non-zero `order_id`. **Derived from content, not
    /// from a report**: it survives nothing (eviction drops it) and is re-established by the next
    /// order-level batch, and a forged sync report cannot use it to divert a price-aggregated market off
    /// the single-path gate.
    order_level: bool,
    /// **Every** eligible path's accumulated book, not just the serving one. A transfer re-baselines
    /// the consumer against the new path's *current* levels, which exist only if its feed was folded
    /// in all along. Bounded by the caller's eligibility check (`StickyAuthority::tracks_path`).
    paths: HashMap<Transport, BookAccumulator>,
    /// Set when the serving path changed. The re-baseline then waits for that path to close a logical
    /// event, because a `to_book` of a half-applied one goes out stamped `last` as a torn book.
    rebaseline: bool,
    /// Batches withheld waiting for that event boundary. `last` is mandatory on the wire but the wire
    /// is unauthenticated, so the wait is bounded — see [`MAX_WITHHELD_BATCHES`].
    withheld: u32,
    /// When this market last discharged a *forced* re-baseline, which rate-limits the next one. One
    /// datagram can raise the flag and each discharge costs a whole book, so without it the counter is
    /// a lever rather than an observable.
    rebaselined_ns: u64,
    /// The newest `batch_id` this market has actually published. The processor's high-water is per
    /// publisher, which is the only grain it has; PROTOCOL.md states the promise per **consumer
    /// stream**, and this gate moves that stream between publishers whose boundary streams sit
    /// slots apart. See [`Arbiter::monotonic_slot`].
    ///
    /// Deliberately survives a publisher era change (only [`Arbiter::drop_market_state`] clears it),
    /// unlike the processor's per-publisher high-water: `batch_id` is the venue's own slot, which
    /// keeps rising across a restart, so a new era resumes above it and the field is never withheld
    /// for good. An era that committed below it would withhold permanently; unreachable today.
    wire_slot: Option<u32>,
}

/// The `dz_path_authority_transfers_total` reason for an admitted `book` batch, or `None` when nothing
/// moved. `margin` is counted where it happens (the sampler tick).
///
/// `overridden_from` is the leader this market was overridden *away from*
/// ([`StickyAuthority::overridden_from`], read before the admission), and `healthy` whether the
/// admitted path's own book is healthy here. Together they make the leader taking a market **back**
/// attributable, and only that: by the time its batch arrives the state cannot otherwise tell a
/// revert from the first market to speak after a `margin` transfer, from an election that moved the
/// leader while this market sat under an override, or from both paths being gapped at once — where
/// `serving` falls back to the leader and nothing has recovered.
fn transfer_reason(
    prev: Option<Transport>,
    leader_before: Option<Transport>,
    leader_after: Option<Transport>,
    publisher: Transport,
    overridden_from: Option<Transport>,
    healthy: bool,
) -> Option<&'static str> {
    if leader_before.is_none() {
        return Some("initial"); // the venue's first eligible path
    }
    if leader_before != leader_after {
        return Some("silence"); // only `admit`'s own timeout path moves it
    }
    if leader_after != Some(publisher) && prev != Some(publisher) {
        return Some("health"); // the per-market override took this market
    }
    if prev != Some(publisher) && overridden_from == Some(publisher) && healthy {
        return Some("health_revert"); // the same leader took it back, its own book recovered
    }
    None
}

/// `dz_book_revert_holds_total`. A label lookup, which is fine: a hold ends at most twice per
/// health episode.
fn count_revert_hold(venue: &str, release: &'static str) {
    metrics()
        .book_revert_holds
        .with_label_values(&[venue, release])
        .inc();
}

/// The `rebaselined` label value. A label rather than a second counter: one series per transfer, read
/// with or without the dimension.
fn yes_no(v: bool) -> &'static str {
    if v {
        "yes"
    } else {
        "no"
    }
}

/// A `clear`-only re-baseline for one market: what a consumer gets when the gate has no accumulated
/// levels to republish (an evicted market). Legal on its own, and `last` is why that field is
/// mandatory.
fn clear_only(b: &NormalizedBook) -> NormalizedBook {
    NormalizedBook {
        changes: vec![model::BookChange {
            action: model::BookAction::Clear,
            side: model::BookSide::Both,
            price: 0.0,
            size: 0.0,
            order_id: 0,
        }],
        snapshot: true,
        last: true,
        // Producer-synthesized, like `to_book`'s: the triggering batch's arrival time is not when this
        // message was built.
        recv_ts_ns: now_ns(),
        ..b.clone()
    }
}

/// Index of a [`Transport`] class into the 2-wide `[edge, public]` metric arrays.
fn pub_idx(p: Transport) -> usize {
    match p {
        Transport::Edge(_) => 0,
        Transport::PublicWs => 1,
    }
}

/// Pre-resolved `dz_*` metric children for one venue. Built once per venue via [`VenueMetrics::new`];
/// every field is a cheap-to-`inc()` handle, so the per-message emit path pays no label lookup.
struct VenueMetrics {
    /// This venue's label, for resolving [`Self::emit`] children on first use.
    venue: Arc<str>,
    /// `dz_emit_total{source_id, kind}` per Source ID, indexed by kind:
    /// quote/trade/instrument/midpoint/depth/status/book. Keyed per ID because several IDs may
    /// share one name; bounded by the IDs sharing this label, since every ID past the unregistered
    /// cap shares `UNREGISTERED` and is collapsed to `0` here exactly as `SourceKey` does. A `Vec`
    /// scanned linearly rather than a map: it holds one entry for nearly every name, and this is
    /// read on every emitted message under the arbiter mutex.
    emit: Vec<(u16, [IntCounter; 7])>,
    /// Whether [`Self::venue`] is the shared `UNREGISTERED` label, decided once rather than by a
    /// string comparison per message.
    unregistered: bool,
    /// `dz_quotes_admitted_total{publisher}` / `dz_trades_admitted_total{publisher}`, `[edge, public]`.
    quotes_admitted: [IntCounter; 2],
    trades_admitted: [IntCounter; 2],
    /// `dz_quote_ticks_won_total{publisher}` / `dz_depth_ticks_won_total{publisher}`, `[edge, public]`.
    quote_ticks_won: [IntCounter; 2],
    depth_ticks_won: [IntCounter; 2],
    quotes_dropped: IntCounter,
    trades_dropped: IntCounter,
    trades_no_id: IntCounter,
    trades_no_id_conflict: IntCounter,
    instruments_dropped: IntCounter,
    quotes_future_rejected: IntCounter,
    trades_future_rejected: IntCounter,
    quotes_no_source_ts: IntCounter,
    /// `dz_quotes_update_id_admitted_total` / `dz_quotes_update_id_dropped_total{reason}`, the
    /// latter in [`id_drop_idx`] order.
    quotes_update_id_admitted: IntCounter,
    quotes_update_id_dropped: [IntCounter; 6],
    /// `dz_quotes_update_id_disabled_total`: a `SourceKey` that stopped using the field after a
    /// `conflict`.
    quotes_update_id_disabled: IntCounter,
    /// `dz_depth_admitted_total{publisher}` / `dz_depth_dropped_total{publisher}`, `[edge, public]`.
    depth_admitted: [IntCounter; 2],
    depth_dropped: [IntCounter; 2],
    depth_future_rejected: IntCounter,
    /// `dz_book_dropped_total{publisher}`, `[edge, public]` — the `depth_dropped` shape, keeping the
    /// which-path-is-losing signal a scalar would lose.
    book_dropped: [IntCounter; 2],
    book_markets_evicted: IntCounter,
    /// `dz_mbo_forced_rebaselines_total{reason}` in [`forced_idx`] order — resolved here because
    /// both are raised inside the shared mutex.
    forced_rebaselines: [IntCounter; 2],
    /// `dz_quote_lead_ns{winner,loser}` / `dz_trade_lead_ns{winner,loser}` / `dz_depth_lead_ns
    /// {winner,loser}` indexed `winner_idx * 2 + loser_idx` over `[edge, public]`.
    quote_lead: [Histogram; 4],
    trade_lead: [Histogram; 4],
    depth_lead: [Histogram; 4],
    /// `dz_path_lead_ns{winner}` indexed `[leader, challenger]` — one matched cross-path trade pair.
    path_lead: [Histogram; 2],
}

impl VenueMetrics {
    /// The `dz_emit_total` children for wire `source_id` under this venue, resolved on first use.
    fn emit_for(&mut self, source_id: u16) -> &[IntCounter; 7] {
        let id = if self.unregistered { 0 } else { source_id };
        let idx = match self.emit.iter().position(|(have, _)| *have == id) {
            Some(idx) => idx,
            None => {
                let label = id.to_string();
                let emit_kind = |k: &str| {
                    metrics()
                        .emit
                        .with_label_values(&[self.venue.as_ref(), label.as_str(), k])
                };
                let children = [
                    emit_kind("quote"),
                    emit_kind("trade"),
                    emit_kind("instrument"),
                    emit_kind("midpoint"),
                    emit_kind("depth"),
                    emit_kind("status"),
                    emit_kind("book"),
                ];
                self.emit.push((id, children));
                self.emit.len() - 1
            }
        };
        &self.emit[idx].1
    }

    fn new(venue: &Arc<str>) -> Self {
        let m = metrics();
        // Pre-resolve the `[edge, public]` children of a `{venue, publisher}` counter, in `pub_idx`
        // order (edge=0, public=1) so the emit path indexes with `pub_idx(publisher)`.
        let by_pub = |c: &prometheus::IntCounterVec| {
            [
                c.with_label_values(&[venue, "edge"]),
                c.with_label_values(&[venue, "public"]),
            ]
        };
        let lead = |h: &prometheus::HistogramVec| {
            [
                h.with_label_values(&[venue, "edge", "edge"]),
                h.with_label_values(&[venue, "edge", "public"]),
                h.with_label_values(&[venue, "public", "edge"]),
                h.with_label_values(&[venue, "public", "public"]),
            ]
        };
        Self {
            venue: venue.clone(),
            emit: Vec::new(),
            unregistered: venue.as_ref() == crate::ingest::sources::UNREGISTERED,
            quotes_admitted: by_pub(&m.quotes_admitted),
            trades_admitted: by_pub(&m.trades_admitted),
            quote_ticks_won: by_pub(&m.quote_ticks_won),
            depth_ticks_won: by_pub(&m.depth_ticks_won),
            quotes_dropped: m.quotes_dropped.with_label_values(&[venue]),
            trades_dropped: m.trades_dropped.with_label_values(&[venue]),
            trades_no_id: m.trades_no_id.with_label_values(&[venue]),
            trades_no_id_conflict: m.trades_no_id_conflict.with_label_values(&[venue]),
            instruments_dropped: m.instruments_dropped.with_label_values(&[venue]),
            quotes_future_rejected: m.quotes_future_rejected.with_label_values(&[venue]),
            trades_future_rejected: m.trades_future_rejected.with_label_values(&[venue]),
            quotes_no_source_ts: m.quotes_no_source_ts.with_label_values(&[venue]),
            quotes_update_id_admitted: m.quotes_update_id_admitted.with_label_values(&[venue]),
            quotes_update_id_dropped: ID_DROP_REASONS
                .map(|r| m.quotes_update_id_dropped.with_label_values(&[venue, r])),
            quotes_update_id_disabled: m.quotes_update_id_disabled.with_label_values(&[venue]),
            depth_admitted: by_pub(&m.depth_admitted),
            depth_dropped: by_pub(&m.depth_dropped),
            depth_future_rejected: m.depth_future_rejected.with_label_values(&[venue]),
            book_dropped: by_pub(&m.book_dropped),
            book_markets_evicted: m.book_markets_evicted.with_label_values(&[venue]),
            forced_rebaselines: [
                m.mbo_forced_rebaselines
                    .with_label_values(&[venue, "disagreement"]),
                m.mbo_forced_rebaselines
                    .with_label_values(&[venue, "dropped_batch"]),
            ],
            quote_lead: lead(&m.quote_lead_ns),
            trade_lead: lead(&m.trade_lead_ns),
            depth_lead: lead(&m.depth_lead_ns),
            path_lead: [
                m.path_lead_ns.with_label_values(&[venue, "leader"]),
                m.path_lead_ns.with_label_values(&[venue, "challenger"]),
            ],
        }
    }
}

/// Kind index into [`VenueMetrics::emit`].
const EMIT_QUOTE: usize = 0;
const EMIT_TRADE: usize = 1;
const EMIT_INSTRUMENT: usize = 2;
const EMIT_MIDPOINT: usize = 3;
const EMIT_DEPTH: usize = 4;
const EMIT_STATUS: usize = 5;
const EMIT_BOOK: usize = 6;

impl Arbiter {
    pub fn new(tx: broadcast::Sender<Arc<FeedMessage>>, trade_window: usize) -> Self {
        Self {
            tx,
            quotes: StalenessFloor::default(),
            quote_ids: UpdateIdFloor::new(QUOTE_ID_MAX_JUMP),
            quote_id_disabled: HashMap::new(),
            quote_id_clock: Box::new(now_mono_ns),
            trades: WindowedDedup::new(trade_window),
            depths: StalenessFloor::default(),
            depth_replay: None,
            quote_map: None,
            instrument_catalog: None,
            instrument_defs: HashMap::new(),
            venue_metrics: HashMap::new(),
            modes: HashMap::new(),
            shared_slots: HashMap::new(),
            divergence_log: WarnRateLimit::default(),
            no_id_owner: HashMap::new(),
            tape_leader: HashMap::new(),
            no_id_conflict_logged: false,
            book_withhold_logged: false,
            transfer_log: WarnRateLimit::default(),
            books: StickyAuthority::new(AuthorityConfig::DEFAULT),
            race: PathRace::default(),
            race_board: RaceBoard::default(),
            book_markets: HashMap::new(),
            book_order: VecDeque::new(),
            book_replay: None,
            book_withheld_labelled: HashSet::new(),
            book_lost_labelled: HashSet::new(),
            book_sync: HashMap::new(),
            book_events: HashMap::new(),
            source_paths: HashMap::new(),
            channel_clocks: HashMap::new(),
            channel_clock_order: VecDeque::new(),
            guard: GuardBudget::default(),
            book_dedup_window_ns: DEFAULT_BOOK_DEDUP_WINDOW_NS,
            book_guard: BookGuardConfig::DEFAULT,
        }
    }

    /// How long a delivered order event stays in the racing window (`--arb-book-dedup-window-ms`).
    pub fn set_book_dedup_window(&mut self, window_ns: u64) {
        self.book_dedup_window_ns = window_ns;
    }

    /// Set the largest forward `Venue Update ID` advance a quote key admits without corroboration
    /// (`--arb-quote-id-max-jump`). Called once at startup; without it the cap is
    /// [`QUOTE_ID_MAX_JUMP`].
    pub fn set_quote_id_max_jump(&mut self, max_jump: u32) {
        debug_assert!(
            (1..=i32::MAX as u32).contains(&max_jump),
            "quote id jump cap {max_jump} outside 1..=2^31-1"
        );
        self.quote_ids.set_max_jump(max_jump);
    }

    /// Drive the quote ID regime's clock from a test, in place of the monotonic clock.
    #[cfg(test)]
    fn set_quote_id_clock(&mut self, clock: impl Fn() -> u64 + Send + 'static) {
        self.quote_id_clock = Box::new(clock);
    }

    /// Install the resurrection guard's venue-time tunables (`--arb-book-*`). Called once at
    /// startup; without it the guard takes [`BookGuardConfig::DEFAULT`], the same values `main.rs`'s
    /// clap defaults are derived from.
    pub fn set_book_guard(&mut self, cfg: BookGuardConfig) {
        // `main` validates before calling, but this is `pub` in a crate that ships a mutation
        // surface, and the failure `validate` prevents — a retention window at or below the skew, or
        // a jump bound at or above the window — is a silent channel-wide outage rather than a loud
        // one. Cheap to assert where the value actually lands.
        debug_assert!(
            cfg.validate().is_ok(),
            "book guard config installed without validation: {:?}",
            cfg.validate()
        );
        self.book_guard = cfg;
    }

    /// Report one publisher's order-level book sync state for a market — the seam the Market-by-Order
    /// processor calls on every [`crate::ingest::book::BookState`] status transition.
    ///
    /// **Contract: report `true` before emitting the re-baseline that follows a snapshot install.** The
    /// suppression below reads these states to decide whether a recovering path is alone, and a path that
    /// publishes its full book before saying so would let a simultaneously-recovering peer conclude the
    /// same and wipe the consumer twice.
    ///
    /// Ineligible paths are ignored, exactly as [`StickyAuthority::admit`] ignores them: the report keys
    /// on a spoofable source IP address, so without this a forged flood would both grow the map and mint an
    /// unbounded supply of peers whose claim suppresses a real publisher's re-baseline.
    pub fn set_book_synced(&mut self, key: &MarketKey, publisher: Transport, synced: bool) {
        if self
            .books
            .path_ordinal(&(key.0.clone(), key.1.clone()), publisher)
            == OTHER_PATH
        {
            return;
        }
        if !self.book_markets.contains_key(key) {
            self.track_book_market(key);
        }
        let peer = self
            .book_sync
            .entry(key.clone())
            .or_default()
            .entry(publisher)
            .or_default();
        peer.synced = synced;
    }

    /// Drop a departed publisher's claim to be serving a universe's order-level markets — the seam a
    /// Market-by-Order receiver's registration calls as it exits.
    ///
    /// Departure is the authoritative signal and [`PEER_SERVING_NS`] is only its backstop, for a
    /// publisher that goes quiet without deregistering: a gap-and-recover cycle is sub-second, so the
    /// timer never binds on it, and a suppressed re-baseline is never retried — the surviving path's
    /// market wedges for the life of the process.
    ///
    /// Scoped to the **category**, and to the sync claims only. One publisher host serves several
    /// protocols from one source IP address (the tape-path gate rests on that), so an unscoped clear would let
    /// an exiting Market-by-Order receiver tear down the same host's live Market-by-Price state. The
    /// category is what the exiting receiver and the `MarketKey` provably agree on — both take it
    /// verbatim from the registry row (`DatagramCtx::category`). Its **venue** does not: every key here
    /// is filed under the *wire* venue (`MboProcessor::wire_venue`), and one registry row can carry
    /// instruments whose Source IDs resolve elsewhere — the same superset case that made
    /// `reset_all_known_depth_floors` stop clearing by `ctx.venue`. Filtered by the row's venue this
    /// matched nothing for exactly those markets, which is the wedge it exists to close.
    ///
    /// A category is not unique across venues in general (`perps` already names rows on two of them),
    /// which would make this scope inexact the moment two venues carried `MarketByOrder` rows under
    /// one: each exit would release the other venue's live paths, `peer_serving` would read false, and
    /// a recovering path could wipe a book a healthy peer is serving. That is refused at startup —
    /// `registry::check_cross_row_invariants`, `SharedOrderBookCategory` — rather than left to be
    /// re-derived here, since whoever adds the second row will be reading `registry.json`.
    pub fn forget_publisher_books(&mut self, category: &str, publisher: Transport) {
        for (key, paths) in self.book_sync.iter_mut() {
            if key.1.as_ref() == category {
                paths.remove(&publisher);
            }
        }
        self.forget_publisher_sources(category, publisher);
    }

    /// A book receiver of `category` exited: `publisher` no longer serves any market it revealed
    /// there, so each release waiting on it is carried out ([`Self::forget_source_path`]). The only
    /// half of [`Self::forget_publisher_books`] a Market-by-Price exit runs, since it holds no
    /// order-level standing.
    pub fn forget_publisher_sources(&mut self, category: &str, publisher: Transport) {
        let markets: Vec<MarketKey> = self
            .source_paths
            .keys()
            .filter(|key| key.1.as_ref() == category)
            .cloned()
            .collect();
        for market in markets {
            self.forget_source_path(&market, publisher);
        }
    }

    /// Install the `--arb-*` arbitration tunables: the single-path authority config, and the cross-path
    /// matcher's pairing window. Called once at startup; without it both take
    /// [`AuthorityConfig::DEFAULT`] — the same values `main.rs`'s clap defaults are derived from — so
    /// an arbiter built anywhere still gates `book` rather than interleaving two paths.
    pub fn set_authority(&mut self, cfg: AuthorityConfig, match_window_ns: u64) {
        self.books.set_config(cfg);
        self.race = PathRace::new(match_window_ns);
    }

    /// Wire the shared WS-replay `book` map so a connecting client is bootstrapped with the serving
    /// path's accumulated levels. Without it the gate still arbitrates; there is just no replay state.
    pub fn set_book_replay(&mut self, books: BookSnapshot) {
        self.book_replay = Some(books);
    }

    /// The authority, so a test can assert a processor's health reports landed.
    #[cfg(test)]
    pub(crate) fn authority(&self) -> &StickyAuthority {
        &self.books
    }

    /// Whether one path still claims a synced book for a market, so a test can assert a departure
    /// released it.
    #[cfg(test)]
    pub(crate) fn book_path_synced(&self, key: &MarketKey, publisher: Transport) -> bool {
        self.book_sync
            .get(key)
            .and_then(|paths| paths.get(&publisher))
            .is_some_and(|st| st.synced)
    }

    /// Report one path's book health for a market — the seam the MBP processor calls on every
    /// `PriceBook` status transition, since `books` is private here.
    ///
    /// Health is a **per-market override** on the universe's authority: a path gapped on one market yields
    /// that market only, and takes it back on its own once the book recovers. Under incremental output
    /// a lost level does not self-heal until the next snapshot, so an unhealthy path must not serve.
    pub fn set_book_health(&mut self, key: &MarketKey, publisher: Transport, healthy: bool) {
        self.books.set_health(key, publisher, healthy);
    }

    /// Declare a venue's arbitration mode. Called once per selected feed at startup; a venue's rows
    /// are pinned to one mode by `feeds::tests::arbitration_mode_agrees_across_a_venues_rows`.
    pub fn set_mode(&mut self, venue: &'static str, mode: ArbitrationMode) {
        self.modes.insert(venue, mode);
    }

    /// Declare that `(venue, category)`'s paths share one `batch_id` coordinate. Called at startup
    /// for each row whose `shared_batch_id` is set.
    pub fn set_shared_batch_id(&mut self, venue: &'static str, category: &'static str) {
        self.shared_slots.entry(venue).or_default().insert(category);
    }

    /// Whether a handover of `key` onto `publisher` can go out as a plain delta: the scope is
    /// declared, and what reached the wire and `publisher`'s own book are both complete, between
    /// events, exactly at the same committed slot (not behind the published one) and identical.
    /// Read before `publisher`'s batch is accumulated, since that batch is the first delta from the
    /// shared state.
    ///
    /// A mismatch at an equal slot means two paths disagree about one venue state, so it is counted
    /// and the market re-baselines.
    fn seamless_handover(
        &mut self,
        key: &MarketKey,
        venue: &Arc<str>,
        category: &str,
        publisher: Transport,
    ) -> bool {
        if !self
            .shared_slots
            .get(venue.as_ref())
            .is_some_and(|c| c.contains(category))
        {
            return false;
        }
        let (Some(replay), Some(market)) = (&self.book_replay, self.book_markets.get(key)) else {
            return false;
        };
        let Some(incoming) = market.paths.get(&publisher) else {
            return false;
        };
        let agree = {
            let replay = model::lock(replay);
            let Some(served) = replay.get(key) else {
                return false;
            };
            let whole = |a: &BookAccumulator| a.baselined() && a.pending_empty();
            let slot = served.exact_batch_id();
            if !whole(served)
                || !whole(incoming)
                || slot.is_none()
                || slot != incoming.exact_batch_id()
                || market.wire_slot > slot
            {
                return false;
            }
            served.same_state(incoming)
        };
        if !agree {
            metrics()
                .book_path_divergence
                .with_label_values(&[venue.as_ref()])
                .inc();
            if let Some(suppressed) = self.divergence_log.allow() {
                warn!(
                    venue = %venue,
                    category,
                    channel = key.2,
                    instrument_id = key.3,
                    ?publisher,
                    suppressed,
                    "book paths disagree at an equal slot; re-baselining the handover"
                );
            }
        }
        agree
    }

    fn mode_for(&self, venue: &str) -> ArbitrationMode {
        self.modes
            .get(venue)
            .copied()
            .unwrap_or(ArbitrationMode::Coordinated)
    }

    /// Wire the shared WS-replay `depth` map so the arbiter updates it on each admitted (leader)
    /// depth. The bridge calls this once at startup; without it the depth floor still dedups the
    /// broadcast but maintains no replay snapshot.
    pub fn set_depth_replay(&mut self, depth: DepthSnapshot) {
        self.depth_replay = Some(depth);
    }

    /// Wire the latest-values map (`--quote-map`) so every quote and trade the arbiter sends is
    /// recorded in it. Never called when the flag is off.
    pub fn set_quote_map(&mut self, map: crate::model::QuoteMap) {
        self.quote_map = Some(map);
    }

    /// Broadcast an admitted quote or trade, recording it in the latest-values map first when one
    /// is wired. The single send path for both, so no send point can skip the map. Takes the map's
    /// lock while the arbiter's is held (arbiter, then map); nothing takes them the other way.
    fn send_admitted(&mut self, msg: FeedMessage) {
        if let Some(map) = &self.quote_map {
            use crate::ingest::quote_map::{quote_key, trade_key, QuoteEntry, TradeEntry};
            match &msg {
                FeedMessage::Quote(q) => {
                    if let Some(key) = quote_key(q) {
                        crate::model::lock(map).entry(key).or_default().quote =
                            Some(QuoteEntry::of(q));
                    }
                }
                FeedMessage::Trade(t) => {
                    if let Some(key) = trade_key(t) {
                        // Broadcast regardless; the map keeps only the newest print.
                        let incoming = TradeEntry::of(t);
                        let mut map = crate::model::lock(map);
                        let held = &mut map.entry(key).or_default().trade;
                        if held.is_none_or(|h| incoming.supersedes(&h)) {
                            *held = Some(incoming);
                        }
                    }
                }
                _ => {}
            }
        }
        let _ = self.tx.send(Arc::new(msg));
    }

    /// Wire the shared instrument catalog, which a Source ID purge also clears.
    pub fn set_instrument_catalog(&mut self, instruments: InstrumentSnapshot) {
        self.instrument_catalog = Some(instruments);
    }

    pub fn race_board(&mut self) -> &mut RaceBoard {
        &mut self.race_board
    }

    /// The pre-resolved metric children for `venue`, created on first use.
    fn vm(&mut self, venue: &Arc<str>) -> &mut VenueMetrics {
        self.venue_metrics
            .entry(venue.clone())
            .or_insert_with(|| VenueMetrics::new(venue))
    }

    /// The broadcast sender, so output sinks can `subscribe()` and `Status` can be sent directly
    /// (it carries no business identity to dedup). The backbone carries `Arc<FeedMessage>` so a
    /// per-receiver delivery is a refcount bump, not a deep clone of the message's `String`/`Vec`s.
    pub fn sender(&self) -> &broadcast::Sender<Arc<FeedMessage>> {
        &self.tx
    }

    /// Clear one `(source, symbol)` latched depth-floor entry and its WS-replay entry — the
    /// session-reset escape hatch, called by the MBO processor on `EndOfSession` (per latched
    /// symbol) and `InstrumentReset` (the book re-snapshots, and the post-reset anchor may carry a
    /// lower `source_ts`). Without it a venue restarting its event clock below the latched
    /// high-water would have every later depth dropped as stale, permanently. The replay entry goes
    /// too: it holds the ended session's book, and nothing else removes it for an instrument the
    /// new session never re-lists. Cleared entries are counted in
    /// `dz_depth_floor_resets_total{venue, reason}`.
    ///
    /// The floor entry is shared across publishers while `InstrumentReset` arrives per publisher,
    /// so a one-publisher reset also clears a healthy mirror's latch: worst case the resetting
    /// publisher's post-resync depth (stamped `source_ts = 0`, its event clock was dropped with
    /// the book) transiently wins leadership and reaches the wire/replay map until the live
    /// mirror's next event — full-state, self-healing, and strictly better than skipping the
    /// clear (a venue clock restart would wedge the symbol permanently).
    pub fn reset_depth_floor_for_symbol(
        &mut self,
        source: &SourceKey,
        symbol: &str,
        reason: &'static str,
    ) {
        let cleared = self
            .depths
            .reset_where(|(v, s)| v == source && s.as_ref() == symbol);
        if let Some(replay) = &self.depth_replay {
            model::lock(replay).remove(&(source.clone(), Arc::from(symbol)));
        }
        self.record_floor_resets(source.name(), reason, cleared);
    }

    /// The `Venue Update ID` verdict for one quote on `key`, which carries an ID or is in the
    /// regime, with its metrics counted. [`IdOutcome::Legacy`] hands it to today's `source_ts`
    /// floor or bypass, as for a `SourceKey` disabled after a `conflict`.
    fn judge_update_id(
        &mut self,
        q: &NormalizedQuote,
        key: QuoteIdKey,
        publisher: Transport,
    ) -> IdOutcome {
        let mono = (self.quote_id_clock)();
        if let Some(&until) = self.quote_id_disabled.get(&key.0) {
            if mono < until {
                return IdOutcome::Legacy;
            }
            // The cooldown is over: the `SourceKey` re-enters the regime fresh.
            self.quote_id_disabled.remove(&key.0);
        }
        let now = if q.recv_ts_ns != 0 {
            q.recv_ts_ns
        } else {
            now_ns()
        };
        // The same future-skew check the floor applies, before the quote can touch ID state; a
        // `source_ts` of 0 is never ahead. An ID-less quote headed for the floor gets the same
        // verdict there.
        if q.source_ts_ns > now.saturating_add(MAX_FUTURE_SKEW_NS) {
            self.vm(&q.venue).quotes_future_rejected.inc();
            return IdOutcome::Decided;
        }
        let verdict = self
            .quote_ids
            .judge(&key, q.venue_update_id, q.wire, publisher, mono);
        if let Some(reason) = verdict.reset {
            self.record_quote_floor_reset(&q.venue, reason);
        }
        match verdict.decision {
            IdDecision::Legacy => IdOutcome::Legacy,
            IdDecision::Admit => {
                let vm = self.vm(&q.venue);
                vm.emit_for(q.source_id)[EMIT_QUOTE].inc();
                vm.quotes_admitted[pub_idx(publisher)].inc();
                vm.quotes_update_id_admitted.inc();
                IdOutcome::Forward
            }
            IdDecision::Drop(reason) => {
                let vm = self.vm(&q.venue);
                vm.quotes_dropped.inc();
                vm.quotes_update_id_dropped[id_drop_idx(reason)].inc();
                if reason == ID_DROP_CONFLICT {
                    // One ID with two contents under one scale: this `SourceKey`'s field is not a
                    // venue counter, so stop using it for a while (edge-feed-spec top-of-book
                    // `3.2.0`'s SHOULD), and drop its ID state so the floor takes it from here.
                    vm.quotes_update_id_disabled.inc();
                    let source = key.0.clone();
                    self.quote_ids.reset_where(|k| k.0 == source);
                    self.quote_id_disabled
                        .insert(source, mono.saturating_add(QUOTE_ID_DISABLE_NS));
                    warn!(
                        venue = %q.venue,
                        source_id = q.source_id,
                        symbol = ?q.symbol,
                        id = q.venue_update_id,
                        "two contents under one venue update id: not using the field for this \
                         source for {}s",
                        QUOTE_ID_DISABLE_NS / 1_000_000_000
                    );
                }
                IdOutcome::Decided
            }
        }
    }

    /// Record one quote key's ID state cleared, in `dz_quote_floor_resets_total{venue, reason}` — the
    /// quote twin of [`Self::record_floor_resets`]. Rare by construction, so a label lookup.
    fn record_quote_floor_reset(&self, venue: &str, reason: &'static str) {
        metrics()
            .quote_floor_resets
            .with_label_values(&[venue, reason])
            .inc();
    }

    /// Record cleared floor entries in `dz_depth_floor_resets_total{venue, reason}` (shared by
    /// both reset variants so a future label-set change is edited once).
    fn record_floor_resets(&self, venue: &str, reason: &'static str, cleared: usize) {
        metrics()
            .depth_floor_resets
            .with_label_values(&[venue, reason])
            .inc_by(cleared as u64);
    }

    /// Fold one path's batch into that path's own accumulator for `key`, admitting the market to the
    /// tracked set (evicting the oldest when it is full).
    fn accumulate_book(&mut self, key: &MarketKey, publisher: Transport, b: &NormalizedBook) {
        if !self.book_markets.contains_key(key) {
            self.track_book_market(key);
        }
        let Some(market) = self.book_markets.get_mut(key) else {
            return;
        };
        market
            .paths
            .entry(publisher)
            .or_insert_with(|| BookAccumulator::new(b.symbol.clone()))
            .apply(b);
    }

    /// Start tracking `key`, evicting the oldest markets to stay within [`MAX_BOOK_MARKETS`].
    ///
    /// Eviction drops the market's accumulators, its replay entry **and** its authority state together
    /// (`StickyAuthority::forget_market`). That pairing is what makes eviction safe: losing
    /// `last_admitted` makes the market's next batch read as a change of serving path, so it
    /// re-baselines the consumer instead of resuming another path's delta series on top of its state.
    fn track_book_market(&mut self, key: &MarketKey) {
        while self.book_markets.len() >= MAX_BOOK_MARKETS {
            let Some(old) = self.book_order.pop_front() else {
                break;
            };
            // The same pairing every other drop path uses — `pop_front` above has already taken
            // this key out of `book_order`, which is why eviction calls the leg-dropper directly
            // rather than going through [`Self::reset_books_for_markets`]: that would add a full
            // `book_order` scan per evicted market, on the ingest hot path, to remove a key that
            // is already gone.
            self.drop_market_state(&old);
            self.vm(old.0.name_arc()).book_markets_evicted.inc();
        }
        self.book_order.push_back(key.clone());
        self.book_markets.insert(key.clone(), BookMarket::default());
    }

    /// Republish `publisher`'s whole book for `key` as a re-baseline — a `clear` plus its complete
    /// current level set — and reset the shared replay entry to that path's accumulator.
    ///
    /// `None` when the accumulator is not [`BookAccumulator::baselined`]: seeded partway through, it holds
    /// only the levels that have moved since, so publishing it as `snapshot` would tell the consumer to
    /// discard every level it is missing. The caller degrades to a bare `clear`, which is incomplete
    /// but says so — and the replay entry carries the same flag, so the WS replay skips it too.
    fn rebaseline_book(&mut self, key: &MarketKey, publisher: Transport) -> Option<NormalizedBook> {
        let acc = self
            .book_markets
            .get(key)
            .and_then(|m| m.paths.get(&publisher))
            .cloned()?;
        if let Some(replay) = &self.book_replay {
            let was = model::lock(replay).insert(key.clone(), acc.clone());
            self.note_bootstrap(key, was.map(|a| a.baselined()), Some(acc.baselined()));
        }
        // `Orders` scope: this re-baselines the live feed, so it must carry whatever granularity that
        // feed carries, or an order-level consumer is handed levels and then cancels for ids it never
        // saw. A price-aggregated market holds no orders, so the two scopes render identically for it.
        acc.baselined()
            .then(|| acc.to_book(key, ReplayScope::Orders))
    }

    /// Drop one market's raced order-event state — the **session-reset seam for order-level racing**.
    ///
    /// A session boundary restarts the venue's order-id space, so the tombstones and resting-quantity
    /// floors from the ended session would otherwise refuse the new session's legitimately-reused ids.
    /// Deliberately narrower than [`Self::reset_book_for_market`]: it leaves the replay accumulator and
    /// the authority entry alone, because a peer path that did not see the session end is still serving
    /// this market and tearing its published book down is the failure that variant exists to avoid.
    pub fn reset_book_events_for_market(&mut self, key: &MarketKey) {
        self.drop_book_events(key);
    }

    /// The **session** boundary's variant of [`Self::reset_book_events_for_market`]: the same drop,
    /// plus whatever the channel's own venue clock holds. `EndOfSession` restarts the venue's clock as
    /// well as its id space, and a new session that resumes *below* the old one's newest stamp would
    /// otherwise have every batch refused as ancient.
    ///
    /// Separate from the per-instrument seam on purpose: `InstrumentReset` restarts one instrument's
    /// sequence space, not the venue's clock, and must not touch the channel.
    pub fn reset_book_session_for_market(&mut self, key: &MarketKey) {
        self.drop_book_events(key);
        // Unset, never zeroed: a zero plus the forward bound is itself a wedge, since every stamp of
        // the new session would then be a jump the bound refuses to accept. The first batch after this
        // seeds the clock unconditionally.
        let ck = Self::channel_key(key);
        if let Some(clock) = self.channel_clocks.get_mut(&ck) {
            clock.set(None, now_mono_ns());
        }
    }

    /// Drop one market's raced order-event state, returning its tombstones to the process-wide budget.
    /// **Never `book_events.remove` directly**: the budget would leak that market's tombstones, and a
    /// leaked budget invalidates innocent markets.
    fn drop_book_events(&mut self, key: &MarketKey) {
        let Some(events) = self.book_events.remove(key) else {
            return;
        };
        self.guard.release(events.n_dead);
        if self.guard.peaks(key) {
            // Leaving the figure at zero instead would report full headroom exactly when
            // `shed_over_budget`, which disowns the largest holder, is running.
            let largest = self.largest_tombstone_holder();
            self.guard.reseat_peak(largest);
        }
    }

    /// The market holding the most tombstones, and how many — one pass over the tracked markets.
    fn largest_tombstone_holder(&self) -> Option<(MarketKey, usize)> {
        self.book_events
            .iter()
            .max_by_key(|(_, e)| e.n_dead)
            .filter(|(_, e)| e.n_dead > 0)
            .map(|(k, e)| (k.clone(), e.n_dead))
    }

    /// Note one market's tombstone population against the per-market high-water
    /// (`dz_mbo_guarded_tombstones_max`).
    ///
    /// A **shrink** of the market that holds the figure re-seats it from the markets themselves, and
    /// that is the whole reason this sits on [`Arbiter`] rather than on [`GuardBudget`]. Lowered to the
    /// shrunken market's own population instead, the gauge reports the headroom of a market whose paths
    /// just caught up while a quiet one sits on the real maximum — and the quiet holder, whose
    /// tombstones nothing will ever report, is the market this gauge exists to find. It reads zero
    /// outright when the holder retires to nothing.
    ///
    /// One pass over the tracked markets, taken on the largest holder's own batches and only when it
    /// actually fell; every other batch stays O(1).
    fn observe_market_peak(&mut self, key: &MarketKey, n_dead: usize) {
        // A **material** fall only. Under the frontier the largest holder forgets on most of its
        // batches, so re-seating on every downward step would put a pass over every tracked market on
        // the ingest hot path at that market's batch rate — the same scan `shed_over_budget` refuses
        // to make there. The gauge is a lagging high-water either way, and this only widens the lag.
        if self.guard.peaks(key) && n_dead * 2 < self.guard.peak {
            let largest = self.largest_tombstone_holder();
            self.guard.reseat_peak(largest);
            return;
        }
        self.guard.observe_market(key, n_dead);
    }

    /// Drop one market's tracked `book` state — the session-reset seam, mirroring
    /// [`Self::reset_depth_floor_for_symbol`]. The authority entry goes with it, so the market's next
    /// batch re-baselines the consumer rather than resuming on state that was just discarded.
    ///
    /// There is deliberately no venue-wide variant: the MBP processor scopes `EndOfSession` to the
    /// emitting path and channel and reports those markets unhealthy, which hands them to the peer path
    /// rather than tearing down a live path's published book.
    pub fn reset_book_for_market(&mut self, key: &MarketKey) {
        // Delegated, not re-implemented: [`Self::reset_books_for_markets`] is the single expression
        // of the drop, so the pairing cannot drift between a single-key and a batch path. The cost
        // is unchanged — this path always scanned `book_order` once (`retain`) — plus one
        // one-element `HashSet`, which is not on any hot path (this is the session-reset seam).
        self.reset_books_for_markets(std::slice::from_ref(key));
    }

    /// Record that `path` revealed `market` under its Source ID. A path serving the market again
    /// withdraws an earlier release.
    pub(crate) fn note_source_path(&mut self, market: &MarketKey, path: Transport) {
        if let Some(entry) = self.source_paths.get_mut(market) {
            entry.paths.insert(path);
            entry.released = None;
        } else if self.source_paths.len() < MAX_BOOK_MARKETS {
            self.source_paths.insert(
                market.clone(),
                SourcePaths {
                    paths: HashSet::from([path]),
                    released: None,
                },
            );
        }
    }

    /// An instrument moved off `market`'s Source ID on `releasing`: drop that ID's definition and
    /// book, and the `symbol` depth floor and replay when given, unless another path still serves it
    /// there, in which case the purge waits for the last of them to leave
    /// ([`Self::forget_source_path`]).
    /// Decided here because the arbiter sees every receiver's paths; one processor sees only its own.
    pub(crate) fn release_source_market(
        &mut self,
        market: &MarketKey,
        symbol: Option<&str>,
        releasing: Transport,
    ) {
        if let Some(entry) = self.source_paths.get_mut(market) {
            entry.paths.remove(&releasing);
            if !entry.paths.is_empty() {
                entry.released = Some(symbol.map(Arc::from));
                return;
            }
            self.source_paths.remove(market);
        }
        self.purge_source_market(market, symbol);
    }

    /// `path` no longer carries `market` at all — its receiver exited, its processor dropped the
    /// instrument, or the channel left. Purges the ID's state if a release was waiting on this path.
    pub(crate) fn forget_source_path(&mut self, market: &MarketKey, path: Transport) {
        let Some(entry) = self.source_paths.get_mut(market) else {
            return;
        };
        entry.paths.remove(&path);
        if !entry.paths.is_empty() {
            return;
        }
        let released = self.source_paths.remove(market).and_then(|e| e.released);
        if let Some(symbol) = released {
            self.purge_source_market(market, symbol.as_deref());
        }
    }

    fn purge_source_market(&mut self, market: &MarketKey, symbol: Option<&str>) {
        if let Some(catalog) = &self.instrument_catalog {
            model::lock(catalog).remove(market);
        }
        if let Some(symbol) = symbol {
            self.reset_depth_floor_for_symbol(&market.0, symbol, "source_id_changed");
        }
        self.reset_books_for_markets(std::slice::from_ref(market));
        self.forget_values(market);
    }

    /// The single expression of the **three-way drop**: the per-path accumulators (`book_markets`),
    /// the shared replay entry and `StickyAuthority`'s `last_admitted`, for a batch of keys —
    /// [`Self::reset_book_for_market`] is one key through
    /// here and [`Self::forget_channel_books`] is a channel's worth.
    ///
    /// The three legs **must** drop together: losing `last_admitted` is what forces the consumer
    /// re-baseline, so a replay entry deleted without it leaves a market that never re-baselines and
    /// stays invisible to every new client. Adding a fourth leg is an edit here (and in
    /// [`Self::drop_market_state`], which eviction shares) rather than a thing to remember in three
    /// places.
    ///
    /// `book_order`'s cleanup is one linear scan over the whole queue, not one scan per key: a
    /// per-key `retain` is O(`book_order.len()`), so a loop over N keys is O(`N *
    /// book_order.len()`), which is real money at [`MAX_BOOK_MARKETS`] scale — shedding most of a
    /// channel's markets (the common floor-narrowing case: a handful of channels admitted out of
    /// dozens) would otherwise stall the **one arbiter mutex**, and therefore all ingest, for tens
    /// of milliseconds to seconds.
    pub(crate) fn reset_books_for_markets(&mut self, keys: &[MarketKey]) {
        if keys.is_empty() {
            return;
        }
        let doomed: HashSet<&MarketKey> = keys.iter().collect();
        for key in keys {
            self.drop_market_state(key);
        }
        self.book_order.retain(|k| !doomed.contains(k));
    }

    /// Drop one market's three paired legs — accumulators, replay entry, `last_admitted` — and
    /// nothing else. Every path that discards a market's `book` state goes through here (batch
    /// reset, single reset via the batch, and eviction), which is what keeps the pairing written
    /// once.
    ///
    /// `book_order` is deliberately **not** touched: it is the eviction queue, not one of the paired
    /// legs, and its callers remove from it differently (eviction has already `pop_front`ed the key;
    /// the reset paths filter the queue once for the whole batch). A residual entry there costs one
    /// wasted `pop_front` at eviction time — [`Self::track_book_market`] tolerates a key that is
    /// already gone — never corruption.
    fn drop_market_state(&mut self, key: &MarketKey) {
        self.book_markets.remove(key);
        self.book_sync.remove(key);
        self.drop_book_events(key);
        if let Some(replay) = &self.book_replay {
            let was = model::lock(replay).remove(key);
            self.note_bootstrap(key, was.map(|a| a.baselined()), None);
        }
        self.books.forget_market(key);
    }

    /// Race one order-level `book` batch across a distributed venue's publishers: publish each venue
    /// event's first arrival and collapse every later copy, so a consumer sees each event once and
    /// always from whichever publisher was fastest for *that event*.
    ///
    /// Two decisions, in order. A `Clear`-led batch is a **re-baseline** and must not race: a publisher
    /// recovering via snapshot would wipe a consumer a healthy peer is serving correctly, so it is
    /// published only when no peer of that market is synced — decided here, in one place, because two
    /// publishers recovering together must not both conclude they are alone. Every other batch is
    /// filtered change by change: the surviving events are republished and the collapsed ones are not.
    /// Filtering rather than passing the batch whole is load-bearing — an already-delivered change
    /// carries the order's *absolute* quantity, so re-delivering it after the wire has moved on would
    /// walk a consumer's order back to a size the venue has already reduced.
    ///
    /// A change with no order identity (`order_id == 0`) is un-collapsable and always published.
    fn emit_order_level_book(&mut self, key: MarketKey, b: &NormalizedBook, publisher: Transport) {
        let now = now_mono_ns();
        if b.changes
            .first()
            .is_some_and(|c| c.action == BookAction::Clear)
        {
            // A peer protects this market only while it is *both* in sync and actually serving. Reading
            // the flag alone would let a departed publisher — or one that only ever sent reference data —
            // suppress the surviving path's re-baseline forever, and a re-baseline is this product's only
            // self-heal. It also settles the both-recovering race: whichever path publishes first records
            // a delivery, so the second sees a serving peer and drops, and neither path needs to have
            // published before for the first one to get through.
            //
            // ⚠️ This suppression is what bounds the blast radius of the `Clear`-led exemption from the
            // frontier below, so it is load-bearing for the frontier's integrity as well as for the
            // consumer's book.
            let peer_serving = self.book_sync.get(&key).is_some_and(|paths| {
                paths.iter().any(|(&p, st)| {
                    p != publisher
                        && st.synced
                        && st.last_batch_ns != 0
                        && now.saturating_sub(st.last_batch_ns) <= PEER_SERVING_NS
                })
            });
            if peer_serving {
                self.vm(&b.venue).book_dropped[pub_idx(publisher)].inc();
                return;
            }
            // **Exempt from the frontier.** A `Clear`-led batch is stamped with the book's *age*, not
            // with a delivery time: `on_snapshot_end` never writes `last_event_ts` and the session and
            // instrument resets zero it, so a snapshot install with no pending delta past its anchor is
            // stamped `0`. That is every cold start and the idle majority of a 318-instrument channel,
            // and this batch is the market's only bootstrap. For the same reason it feeds neither the
            // hatch's sample nor the forward bound: a book age is not evidence about where the venue's
            // clock is, and a pre-gap one could drag a re-seat backwards on a channel whose only
            // traffic is re-baselines.
            self.clear_led_rebaseline(&key, b, publisher, now);
            return;
        }
        if self.book_markets.get(&key).is_some_and(|m| m.rebaseline)
            && !self.serve_forced_rebaseline(&key, b, publisher, now)
        {
            return;
        }
        // The channel's venue clock, taken **before** rule 1 can refuse this batch: the hatch's sample
        // has to see a session that restarted lower, which is precisely the batch rule 1 refuses.
        let cfg = self.book_guard;
        let ck = Self::channel_key(&key);
        let wall = now_ns();
        let clock = self.clock_for(&ck);
        let bound_reason = clock.observe(b.source_ts_ns, now, wall, &cfg);
        let reseated = clock.reseat(now, &cfg);
        let frontier = clock.frontier(&cfg);
        // Every rule below judges and records this batch by the clamped stamp, never the raw one:
        // see [`ChannelClock::stamp`].
        let stamp = clock.stamp(b.source_ts_ns, wall);
        let venue = b.venue.as_ref();
        if let Some(reason) = bound_reason {
            metrics()
                .mbo_frontier_bounded
                .with_label_values(&[venue, reason])
                .inc();
        }
        if reseated {
            metrics()
                .mbo_frontier_reseats
                .with_label_values(&[venue])
                .inc();
        }
        let window = self.book_dedup_window_ns;
        let budget = &mut self.guard;
        // Rules 1 and 2 on **one** frontier value, which is the whole safety argument: an event is
        // admitted only while its entry is still present, so a stale change can never slip past an
        // entry this batch's own forgetting just dropped.
        if frontier.is_some_and(|f| stamp < f) {
            // A refused batch **creates no state**. `book_events` is evicted alongside `book_markets`,
            // which is only tracked once something is published, so minting an entry here would let a
            // flood of forged `(channel, instrument_id)` keys carrying ancient stamps grow this map
            // past the cap `book_markets` enforces.
            let mut held = None;
            if let Some(events) = self.book_events.get_mut(&key) {
                events.forget_expired(frontier, budget);
                held = Some(events.n_dead);
            }
            let stale = b.changes.iter().filter(|c| c.order_id != 0).count() as u64;
            if stale > 0 {
                metrics()
                    .mbo_events_past_frontier
                    .with_label_values(&[venue])
                    .inc_by(stale);
            }
            // Only for a market that holds a population. Reporting zero for one that holds nothing
            // would ask the high-water to re-seat — one pass over every tracked market — on a batch
            // that made no state, which is a forged feed's cheapest scan.
            if let Some(n_dead) = held {
                self.observe_market_peak(&key, n_dead);
            }
            self.vm(&b.venue).book_dropped[pub_idx(publisher)].inc();
            self.shed_over_budget(&key);
            self.assert_budget_consistent();
            return;
        }
        let events = self.book_events.entry(key.clone()).or_default();
        events.forget_expired(frontier, budget);
        let mut kept: Vec<BookChange> = Vec::new();
        let (mut deduped, mut disagreed, mut resurrected, mut stale) = (0u64, 0u64, 0u64, 0u64);
        for c in &b.changes {
            if c.order_id == 0 {
                kept.push(*c);
                continue;
            }
            let ev = OrderEvent {
                order_id: c.order_id,
                action: c.action,
                price_bits: c.price.to_bits(),
                size_bits: c.size.to_bits(),
            };
            match events.admit(ev, publisher, b.recv_ts_ns, stamp, window, budget) {
                EventVerdict::Deliver => kept.push(*c),
                EventVerdict::Disagreement => disagreed += 1,
                EventVerdict::Duplicate => deduped += 1,
                EventVerdict::Resurrection => resurrected += 1,
                EventVerdict::Stale => stale += 1,
            }
        }
        let forced = events.forced.take();
        let n_dead = events.n_dead;
        self.observe_market_peak(&key, n_dead);
        if deduped > 0 {
            metrics()
                .book_events_deduped
                .with_label_values(&[venue])
                .inc_by(deduped);
        }
        if resurrected > 0 {
            metrics()
                .book_resurrections_dropped
                .with_label_values(&[venue])
                .inc_by(resurrected);
        }
        if stale > 0 {
            metrics()
                .mbo_events_stale
                .with_label_values(&[venue])
                .inc_by(stale);
        }
        if disagreed > 0 {
            metrics()
                .mbo_path_disagreement
                .with_label_values(&[venue])
                .inc_by(disagreed);
        }
        // **A delivered removal must reach the wire, whatever raised the flag.** The re-baseline the
        // flag forces is materialized from the replay map, so an order whose delete never got there is
        // republished as live and then re-seeded as a live floor: the guard forgets it ever died and
        // nothing removes it again. Dropping the batch is only safe when it removed nothing.
        //
        // The cost of publishing is that a `Disagreement`'s dropped change leaves a logical event
        // torn, stamped `last`. That is the lesser harm: every surviving change is one order's own
        // absolute state, and the flag just set has the next batch republish the market whole,
        // whereas a stranded order is permanent. Depends on `last` being set (both processors
        // always set it): a non-final batch buffers in the accumulator, so its removal would not
        // reach a re-baseline materialized before the event terminates.
        let safe_to_drop =
            forced.is_some() && !kept.iter().any(|c| c.order_id != 0 && c.size == 0.0);
        if let Some(reason) = forced {
            self.force_rebaseline(&key, &b.venue, reason);
        }
        if safe_to_drop {
            self.vm(&b.venue).book_dropped[pub_idx(publisher)].inc();
        } else if !kept.is_empty() {
            let out = if kept.len() == b.changes.len() {
                b.clone()
            } else {
                NormalizedBook {
                    changes: kept,
                    ..b.clone()
                }
            };
            self.note_book_delivery(&key, b, publisher, now);
            self.publish_book(&key, out);
        }
        self.shed_over_budget(&key);
        self.assert_budget_consistent();
    }

    /// The channel a market rides on — the grain the venue clock is kept at.
    fn channel_key(key: &MarketKey) -> ChannelKey {
        (key.0.clone(), key.1.clone(), key.2)
    }

    /// This channel's venue clock, created on first use and bounded like every other wire-keyed map
    /// here.
    fn clock_for(&mut self, ck: &ChannelKey) -> &mut ChannelClock {
        if !self.channel_clocks.contains_key(ck) {
            while self.channel_clocks.len() >= MAX_CHANNEL_CLOCKS {
                let Some(old) = self.channel_clock_order.pop_front() else {
                    break;
                };
                self.channel_clocks.remove(&old);
            }
            self.channel_clock_order.push_back(ck.clone());
        }
        self.channel_clocks.entry(ck.clone()).or_default()
    }

    /// The newest venue stamp this market's channel has accepted, which is what a re-baseline seeds
    /// its orders at — never the re-baseline's own stamp, which is a book age. `0` on a channel whose
    /// clock is unset, where nothing can be refused for age anyway.
    fn channel_newest(&self, key: &MarketKey) -> u64 {
        self.channel_clocks
            .get(&Self::channel_key(key))
            .and_then(|c| c.newest_ts)
            .unwrap_or(0)
    }

    /// The process-wide removed-entry total against the markets actually holding them.
    ///
    /// The running total is mirrored by hand on every take and release across several drop paths, and
    /// a slip in it costs markets that did nothing. [`Self::shed_over_budget`] recounts at the ceiling
    /// so a slip degrades rather than persists; this is what says a slip happened at all.
    fn assert_budget_consistent(&self) {
        if !cfg!(debug_assertions) || self.book_events.len() > AUDIT_MARKETS {
            return;
        }
        let held: usize = self.book_events.values().map(|e| e.n_dead).sum();
        debug_assert_eq!(self.guard.held, held, "the guard budget slipped");
        debug_assert!(
            self.channel_clocks.len() <= MAX_CHANNEL_CLOCKS
                && self.channel_clock_order.len() <= MAX_CHANNEL_CLOCKS,
            "the channel clocks outgrew their cap"
        );
        if self.channel_clocks.len() > AUDIT_MARKETS {
            return;
        }
        debug_assert!(
            self.channel_clocks
                .keys()
                .all(|k| self.channel_clock_order.contains(k)),
            "a channel clock outlived its eviction queue entry"
        );
    }

    /// Hold the removed entries across every market to [`MAX_TOMBSTONES_TOTAL`] by forgetting the
    /// oldest ones **in the market being admitted**.
    ///
    /// Deliberately **advisory**: the admitting market may hold nothing to forget, so the process can
    /// sit over the ceiling. The overshoot is bounded by `reseat_after_ns x removal rate` and is the
    /// price of an O(1) hot path — charging the largest holder instead is an O(markets) scan on every
    /// batch that crosses, and the ceiling is a backstop that the retention window should keep
    /// unreachable in the first place.
    fn shed_over_budget(&mut self, key: &MarketKey) {
        if !self.guard.over() {
            self.guard.resynced_while_over = false;
            return;
        }
        // The running total is an optimization; without a recount an over-count no market can pay
        // off sheds from every market in the process, on every batch, forever.
        //
        // Gated on `resynced_at`, because the shed is deliberately advisory: it frees only what the
        // *admitting* market holds, so `over()` can stay true for `reseat_after × removal_rate` and
        // an ungated recount would pay an O(markets) scan on **every batch** for that whole window —
        // 318 markets in production and 16,384 under a forged flood, which is when it is least
        // affordable. Once per crossing is what the invariant needs; the running total carries it
        // between.
        if !self.guard.resynced_while_over {
            let held = self.book_events.values().map(|e| e.n_dead).sum();
            self.guard.resync(held);
            self.guard.resynced_while_over = true;
        }
        let budget = &mut self.guard;
        let Some(events) = self.book_events.get_mut(key) else {
            return;
        };
        let mut shed = 0u64;
        while budget.over() && events.forget_oldest_removed(budget) {
            shed += 1;
        }
        if shed > 0 {
            metrics().mbo_guard_ceiling_evictions.inc_by(shed);
        }
    }

    /// Publish a producer's own `Clear`-led re-baseline and re-point the market's race state at it.
    fn clear_led_rebaseline(
        &mut self,
        key: &MarketKey,
        b: &NormalizedBook,
        publisher: Transport,
        now: u64,
    ) {
        let seed_ts = self.channel_newest(key);
        self.book_events
            .entry(key.clone())
            .or_default()
            .rebaselined(&b.changes, seed_ts, &mut self.guard);
        if let Some(m) = self.book_markets.get_mut(key) {
            m.rebaseline = false;
            m.withheld = 0;
        }
        self.note_book_delivery(key, b, publisher, now);
        self.publish_book(key, b.clone());
    }

    /// The `batch_id` a market may publish: its own, or **absent** while it would move the
    /// consumer's committed slot backwards.
    ///
    /// A path change is the case the processor cannot see. Two mirrored publishers commit slots
    /// independently, so a handover from one at 900 to one at 897 would stamp 897 on a stream that
    /// has already published 900 — the phantom disagreement `batch_id` exists to prevent, and
    /// exactly what PROTOCOL.md promises cannot happen within an era. Absent until the new path
    /// passes it is the same answer a boundary lapse gives.
    fn monotonic_slot(&mut self, key: &MarketKey, batch_id: Option<u32>) -> Option<u32> {
        let Some(m) = self.book_markets.get_mut(key) else {
            return batch_id;
        };
        match (batch_id, m.wire_slot) {
            (Some(s), Some(published)) if s < published => None,
            (Some(s), _) => {
                m.wire_slot = Some(s);
                Some(s)
            }
            (None, _) => None,
        }
    }

    /// Mark a market unserveable until it is re-baselined, counting why. Both gates use it: the
    /// order-level racer on an unanswerable disagreement, and the single-path gate when it drops a
    /// batch from the path the consumer is following.
    ///
    /// **Counts markets, not datagrams.** Raising the flag is idempotent, and `last_admitted` does
    /// not advance on a dropped batch, so without this guard a market whose peer is quiet would
    /// score one per batch for as long as the override lasts — a unit its sibling `reason` value
    /// does not share. The child is pre-resolved per venue: this runs inside the shared arbiter
    /// mutex, where a label lookup is the cost `VenueMetrics` exists to avoid.
    fn force_rebaseline(&mut self, key: &MarketKey, venue: &Arc<str>, reason: &'static str) {
        if self.book_markets.get(key).is_some_and(|m| m.rebaseline) {
            return;
        }
        if let Some(m) = self.book_markets.get_mut(key) {
            m.rebaseline = true;
        }
        self.vm(venue).forced_rebaselines[forced_idx(reason)].inc();
    }

    /// Discharge a forced re-baseline on `publisher`'s batch, returning whether the caller should go on
    /// to publish that batch onto it.
    ///
    /// Ordinary events are withheld meanwhile: while the flag is set neither path's deltas are known to
    /// describe the book a consumer holds, so publishing them is the guess the flag exists to refuse.
    /// The wait for a completed logical event, and its bound, are the authority path's — a `to_book` of
    /// a half-applied event goes out stamped `last` as a torn book, and `last` is a promise made by an
    /// unauthenticated producer.
    ///
    /// **Republished from the shared replay map, never from a path's own accumulator.** The replay map
    /// holds what actually reached the wire; a path's accumulator holds whatever that publisher sent, and
    /// on an unauthenticated wire republishing it as `snapshot`/`last` would let one forged datagram —
    /// a size claim large enough to be a disagreement — buy the wholesale replacement of a market's
    /// book with a fabricated one. What the flag protects is the consumer, and full state it already
    /// agreed with is what does that.
    ///
    /// Rate-limited to one republish per market per [`FORCED_REBASELINE_MIN_INTERVAL_NS`]: a single
    /// datagram can raise the flag and each discharge costs a whole book, both to serialize and in time
    /// held on the shared arbiter mutex. ⚠️ A withheld batch is **lost, not delayed** — it never reaches the replay map the next
    /// re-baseline is materialized from, so the consumer's book simply skips those changes until some
    /// producer sends a `Clear`-led re-baseline of its own. Known and left: closing it means advancing
    /// the replay accumulator with changes that did not reach the wire, which is the forged-size
    /// injection the paragraph above exists to refuse.
    fn serve_forced_rebaseline(
        &mut self,
        key: &MarketKey,
        b: &NormalizedBook,
        publisher: Transport,
        now: u64,
    ) -> bool {
        if let Some(m) = self.book_markets.get_mut(key) {
            let too_soon = m.rebaselined_ns != 0
                && now.saturating_sub(m.rebaselined_ns) < FORCED_REBASELINE_MIN_INTERVAL_NS;
            if too_soon || (!b.last && m.withheld < MAX_WITHHELD_BATCHES) {
                m.withheld += 1;
                self.vm(&b.venue).book_dropped[pub_idx(publisher)].inc();
                return false;
            }
            m.rebaseline = false;
            m.withheld = 0;
            m.rebaselined_ns = now;
        }
        let seed_ts = self.channel_newest(key);
        let Some(full) = self.rebaseline_from_replay(key) else {
            // Nothing complete to republish: empty the consumer's book and let this batch rebuild onto
            // it, exactly as the single-path gate degrades.
            //
            // The clear goes through the replay accumulator rather than around it. **Never delete the
            // entry here**: `book_markets` and `StickyAuthority::last_admitted` would survive it, and
            // that pairing is the only thing that forces a re-baseline (see
            // `reset_books_for_markets`) — the order-level path never re-baselines of its own accord,
            // so the next batch would recreate the entry with `baselined() == false` and the market
            // would stay invisible to every newly-connecting client until some producer sent a
            // `Clear`. Applying the clear instead is both honest and complete: every live consumer was
            // just told to discard, so an accumulator that starts empty here and folds in what follows
            // *is* the whole book.
            let cleared = clear_only(b);
            self.apply_book_replay(key, &cleared);
            self.book_events
                .entry(key.clone())
                .or_default()
                .rebaselined(&[], seed_ts, &mut self.guard);
            self.vm(&b.venue).emit_for(b.source_id)[EMIT_BOOK].inc();
            let _ = self.tx.send(Arc::new(FeedMessage::Book(cleared)));
            return true;
        };
        self.book_events
            .entry(key.clone())
            .or_default()
            .rebaselined(&full.changes, seed_ts, &mut self.guard);
        self.vm(&b.venue).emit_for(b.source_id)[EMIT_BOOK].inc();
        let _ = self.tx.send(Arc::new(FeedMessage::Book(full)));
        true
    }

    /// The market's book as the wire has delivered it, as a `clear`-led re-baseline. `None` when no
    /// replay map is wired or its accumulator is not [`BookAccumulator::baselined`] — seeded partway through
    /// it holds only what has moved since, and publishing that as `snapshot` would tell the consumer to
    /// discard every level it is missing. Materialized under the shared lock rather than cloned out of
    /// it, for the reason `sinks/hyperliquid.rs` does the same.
    fn rebaseline_from_replay(&self, key: &MarketKey) -> Option<NormalizedBook> {
        let replay = self.book_replay.as_ref()?;
        let out = model::lock(replay)
            .get(key)
            .filter(|acc| acc.baselined())
            .map(|acc| acc.to_book(key, ReplayScope::Orders));
        out
    }

    /// Record that `publisher` reached the wire for this market, and mark the market order-level. Both
    /// are read by the next `Clear`-led batch's suppression decision, so both must be written on every
    /// published batch rather than only on a state transition.
    fn note_book_delivery(
        &mut self,
        key: &MarketKey,
        b: &NormalizedBook,
        publisher: Transport,
        now: u64,
    ) {
        if !self.book_markets.contains_key(key) {
            self.track_book_market(key);
        }
        if b.changes.iter().any(|c| c.order_id != 0) {
            if let Some(m) = self.book_markets.get_mut(key) {
                m.order_level = true;
            }
        }
        self.book_sync
            .entry(key.clone())
            .or_default()
            .entry(publisher)
            .or_default()
            .last_batch_ns = now;
    }

    /// Broadcast one order-level batch and advance the shared replay accumulator with it, so a client
    /// connecting partway through is bootstrapped from what actually reached the wire rather than from any
    /// single publisher's copy.
    fn publish_book(&mut self, key: &MarketKey, b: NormalizedBook) {
        if !self.book_markets.contains_key(key) {
            self.track_book_market(key);
        }
        self.apply_book_replay(key, &b);
        self.vm(&b.venue).emit_for(b.source_id)[EMIT_BOOK].inc();
        let _ = self.tx.send(Arc::new(FeedMessage::Book(b)));
    }

    /// Drop **every** tracked `book` market on `(venue, category, channel)` — every
    /// `instrument_id` under it — through [`Self::reset_books_for_markets`], so each one's
    /// accumulator, replay entry and `StickyAuthority::last_admitted` drop together exactly as a
    /// single-market reset does — one batch, so `book_order` is filtered once rather than once per
    /// key (see that method's doc).
    ///
    /// The channel-departure seam (`ingest::reconcile`'s ingest-floor narrowing/removal) — a
    /// different reason from `reset_book_for_market`'s "no venue-wide variant" note above, which is
    /// about *EndOfSession*, a producer-side signal scoped to one path/channel that must not tear
    /// down a live peer path's book. This is the opposite case: an operator-driven removal of a
    /// channel this process has stopped ingesting altogether, so every market on it — across every
    /// path — is meant to go.
    ///
    /// **Never hand-delete from `self.book_replay` (or any caller reaching into a `BookSnapshot`
    /// directly) instead of calling this.** `last_admitted` would be left behind: if the channel is
    /// later restored and the same path resumes, nothing forces a re-baseline, so
    /// `apply_book_replay` recreates the replay entry with `baselined() == false`, and
    /// `sinks/ws.rs`'s replay path then hides the market from every new client until the path
    /// happens to emit a `Clear` of its own accord.
    pub fn forget_channel_books(&mut self, venue: &str, category: &str, channel: u8) -> usize {
        let doomed: Vec<MarketKey> = self
            .book_markets
            .keys()
            .filter(|k| k.0.name() == venue && k.1.as_ref() == category && k.2 == channel)
            .cloned()
            .collect();
        let dropped = doomed.len();
        self.reset_books_for_markets(&doomed);
        let in_channel =
            |k: &ChannelKey| k.0.name() == venue && k.1.as_ref() == category && k.2 == channel;
        self.channel_clocks.retain(|k, _| !in_channel(k));
        self.channel_clock_order.retain(|k| !in_channel(k));
        self.source_paths
            .retain(|k, _| !(k.0.name() == venue && k.1.as_ref() == category && k.2 == channel));
        dropped
    }

    /// Drop the latest-values map's quote half (`drop_quotes`), trade half (`drop_trades`) or both
    /// for every instrument of `venue`'s `category` on `channel` — the grain
    /// [`Self::forget_channel_books`] purges on. An entry left with neither half is removed.
    /// Returns how many entries changed. A no-op when no map is wired.
    pub fn forget_channel_values(
        &mut self,
        venue: &str,
        category: &str,
        channel: u8,
        drop_quotes: bool,
        drop_trades: bool,
    ) -> usize {
        self.forget_values_where(
            |s| s.name() == venue,
            category,
            channel,
            drop_quotes,
            drop_trades,
        )
    }

    /// [`Self::forget_channel_values`] for the instruments filed under any of `sources`, the keys
    /// of the wire Source IDs a publisher revealed — which can name a source other than its row's
    /// venue. Keys, never raw IDs: past the unregistered-label cap every further ID shares one key,
    /// stored under id `0`, so a raw ID would miss it.
    pub fn forget_source_channel_values(
        &mut self,
        sources: &HashSet<SourceKey>,
        category: &str,
        channel: u8,
        drop_quotes: bool,
        drop_trades: bool,
    ) -> usize {
        self.forget_values_where(
            |s| sources.contains(s),
            category,
            channel,
            drop_quotes,
            drop_trades,
        )
    }

    fn forget_values_where(
        &mut self,
        source: impl Fn(&SourceKey) -> bool,
        category: &str,
        channel: u8,
        drop_quotes: bool,
        drop_trades: bool,
    ) -> usize {
        let Some(map) = &self.quote_map else {
            return 0;
        };
        if !drop_quotes && !drop_trades {
            return 0;
        }
        let mut changed = 0;
        model::lock(map).retain(|k, v| {
            if !(k.2 == channel && k.1.as_ref() == category && source(&k.0)) {
                return true;
            }
            let before = (v.quote.is_some(), v.trade.is_some());
            if drop_quotes {
                v.quote = None;
            }
            if drop_trades {
                v.trade = None;
            }
            if (v.quote.is_some(), v.trade.is_some()) != before {
                changed += 1;
            }
            v.quote.is_some() || v.trade.is_some()
        });
        changed
    }

    /// Drop one instrument's latest values outright: its identity is gone (a Source ID change).
    pub(crate) fn forget_values(&mut self, key: &MarketKey) {
        if let Some(map) = &self.quote_map {
            model::lock(map).remove(key);
        }
    }

    /// Advance the shared replay accumulator with an admitted batch, keeping it in step with the
    /// serving path's own. Skips markets outside the tracked set, so it inherits the same cap.
    fn apply_book_replay(&mut self, key: &MarketKey, b: &NormalizedBook) {
        let Some(replay) = &self.book_replay else {
            return;
        };
        if !self.book_markets.contains_key(key) {
            return;
        }
        let (was, now) = {
            let mut replay = model::lock(replay);
            let was = replay.get(key).map(BookAccumulator::baselined);
            let acc = replay.entry_or_insert_with(key, || BookAccumulator::new(b.symbol.clone()));
            acc.apply(b);
            (was, acc.baselined())
        };
        self.note_bootstrap(key, was, Some(now));
    }

    /// Account one write of a market's replay entry, given whether it was complete before and after
    /// (`None`: no entry). An entry that exists but is not [`BookAccumulator::baselined`] is a market
    /// `sinks::ws` withholds from every new subscriber, and nothing but these two series and
    /// `/v1/products`' `book_complete` says so — the WARN that may have caused it fires once.
    fn note_bootstrap(&mut self, key: &MarketKey, was: Option<bool>, now: Option<bool>) {
        let withheld = |c: Option<bool>| c == Some(false);
        if withheld(was) == withheld(now) {
            return;
        }
        let (channel, instrument) = (key.2.to_string(), key.3.to_string());
        let own = [key.0.name(), key.1.as_ref(), &channel, &instrument];
        let other = [key.0.name(), key.1.as_ref(), "other", "other"];
        let m = metrics();
        if !withheld(now) {
            if self.book_withheld_labelled.remove(key) {
                let _ = m.book_bootstrap_withheld.remove_label_values(&own);
            } else {
                m.book_bootstrap_withheld.with_label_values(&other).dec();
            }
            return;
        }
        let gauge = self.book_withheld_labelled.len() < MAX_LABELLED_WITHHELD_MARKETS
            && self.book_withheld_labelled.insert(key.clone());
        m.book_bootstrap_withheld
            .with_label_values(if gauge { &own } else { &other })
            .inc();
        let counter = self.book_lost_labelled.contains(key)
            || (self.book_lost_labelled.len() < MAX_LABELLED_LOST_MARKETS
                && self.book_lost_labelled.insert(key.clone()));
        m.book_bootstrap_lost
            .with_label_values(if counter { &own } else { &other })
            .inc();
    }

    /// For each of `keys`, whether `publisher` owes that market a full re-baseline at its next event
    /// close: the market's replay entry is not a complete book and `publisher` is the path the
    /// consumer is following.
    ///
    /// The MBP processor asks, because nothing else here can answer. A replay entry loses
    /// completeness when an event outgrows the accumulator's cap, when a transfer lands on a path
    /// whose own accumulator is incomplete, or when eviction or a reset drops it — and only a
    /// `Clear`-led batch *from the serving path* restores it. A `Ready` price book declines every
    /// snapshot rotation until it gaps, so a serving path that stays healthy never sends one, and the
    /// peer's install is dropped by this gate. The complete book the consumer needs sits in the
    /// serving path's `PriceBook`, which is where the processor republishes it from.
    pub fn book_rebaselines_owed(&self, publisher: Transport, keys: &[MarketKey]) -> Vec<bool> {
        let Some(replay) = &self.book_replay else {
            return vec![false; keys.len()];
        };
        let replay = model::lock(replay);
        keys.iter()
            .map(|key| {
                replay.get(key).is_some_and(|acc| !acc.baselined())
                    && self.books.last_admitted(key) == Some(publisher)
            })
            .collect()
    }

    /// Whether `key`'s replay entry exists and is not a complete book.
    fn replay_incomplete(&self, key: &MarketKey) -> bool {
        self.book_replay
            .as_ref()
            .is_some_and(|r| model::lock(r).get(key).is_some_and(|acc| !acc.baselined()))
    }

    /// Whether a trade from `publisher` is evidence about a book-serving path.
    ///
    /// Two filters, both load-bearing. **An edge path only**: the public WS backstop reaches `emit` with
    /// the same trades, decodes them from parsed JSON rather than the paths' shared fixed-point, and
    /// serves no `book` at all — matching it would poison `dz_path_lead_ns` with edge-vs-public leads
    /// and could hand a venue's books to a publisher that publishes none. **Already tracked by the
    /// authority**: `observe_matched_lead` creates a path entry for whatever it is handed, so an
    /// untracked publisher (a peer feed row of the same universe, a forged source IP address) would otherwise
    /// spend one of the universe's eight admission slots and could displace a real mirror path.
    fn race_eligible(&self, scope: &ScopeKey, publisher: Transport) -> bool {
        matches!(publisher, Transport::Edge(_)) && self.books.tracks_path(scope, publisher)
    }

    /// Whether this path currently serves a `Sticky` **universe**'s tape — one gate per
    /// `(source, category)`, never one per venue.
    ///
    /// Scope first, because it is what makes every rule below safe to state: a single Source ID can
    /// carry instrument universes that mirror nothing of one another, and this gate exists to pick
    /// one path out of a set of *mirrors*. Keyed on the venue alone it would instead pick one path
    /// across disjoint universes and drop the other's whole feed — permanently, since the silence
    /// handover needs the incumbent to stop and an incumbent streaming its own universe never does.
    /// The symptom is empty candles for that universe, indistinguishable from a market that did not
    /// trade. `Feed::category` is the registry's declaration of which rows mirror each other, and it
    /// reaches here as an [`Arbiter::emit`] parameter rather than a wire field (PROTOCOL.md is a
    /// consumer contract; this is producer-side keying).
    ///
    /// The reconciler's row ownership picks which *feed* prints; this picks which *path* within it, and
    /// the `trade_id == 0` bypass below needs both. A sticky venue's paths share no trade-id space: one
    /// may stamp the sentinel while its peer stamps a real venue id, and that pair meets neither the
    /// bypass's owner latch (keyed on the sentinel) nor [`WindowedDedup`] (keyed on the id). Gating on
    /// path identity instead of on the id collapses that case and the two-different-real-ids one alike.
    ///
    /// Four rules, each load-bearing:
    ///
    /// - **No dark start.** With no entry the first path to print leads. A top-of-book-only deployment
    ///   carries no `book` traffic, so `scope_leader` is `None` forever and electing first would drop
    ///   the venue's whole tape.
    /// - **Corroborated beats uncorroborated.** A challenger the authority tracks displaces an
    ///   incumbent it does not, immediately. The incumbent slot is filled by whoever prints first, and
    ///   the wire is unauthenticated: without this an early forged print would hold the tape and mute
    ///   the real paths for as long as it kept printing inside the silence window. (It does not close
    ///   that hole on a venue with no `book` traffic, where the authority tracks nobody — see below.)
    /// - **Defer to the book election.** A challenger the authority has *elected* takes over at once,
    ///   so the tape converges on the path serving the books. Sound because a publisher host uses one
    ///   source IP address for both of a venue's protocols, making path identity shared across its rows. Honored
    ///   once per election, not per print: re-honoring it on every print would let an elected path whose
    ///   trade feed is nearly dead reclaim the tape from the healthy peer after each straggler and
    ///   mute it for another window — the two rules would fight and the tape would sawtooth. A silence
    ///   handover marks the election it overrode as spent, which is what closes that loop.
    /// - **Silence handover.** A challenger also takes over after [`NO_ID_TAPE_HANDOVER_NS`] of
    ///   incumbent silence — otherwise an elected path whose *trade* feed is dead would mute the tape.
    ///
    /// ⚠️ Two limits, both inherited from the unauthenticated wire rather than introduced here. On a
    /// venue with **no `book` traffic** the authority tracks and elects nobody, so a forged publisher that
    /// prints first holds the tape until it goes quiet for a window — the same primitive
    /// [`StickyAuthority::admit`]'s no-dark-start already exposes for the `book` product, and not
    /// closable without an identity the wire does not carry. And the gate spans a whole category's
    /// **channel**: it assumes the paths printing one canonical channel carry mirrored tapes, so if
    /// two of them instead sharded that channel's prints the non-serving path's exclusive fills would
    /// be dropped. Sharding *by channel* is safe on a derived row — each channel has its own leader;
    /// a shared-block row keeps one leader per category, since its channel ids name mirrors.
    /// `dz_tape_path_dropped_total` is what makes either visible — deliberately its own counter, not
    /// folded into `dz_trades_dropped_total`, whose steady state here is the challenger's whole feed.
    ///
    /// The two `books` lookups below read the authority at the **same** `(source, category)` grain
    /// this gate runs at, so the deferral can only ever name a path elected on *this* universe. While
    /// [`StickyAuthority`] was venue-wide they could name a path elected on a disjoint universe — a
    /// stranger to this tape — and hand it prints it never makes.
    ///
    /// Applies to every publisher class uniformly, [`Transport::PublicWs`] included; no `Sticky` venue
    /// has a public backstop today, and adding one needs this revisited.
    fn tape_path_admits(
        &mut self,
        t: &NormalizedTrade,
        publisher: Transport,
        category: &'static str,
        per_channel: bool,
    ) -> bool {
        // Interned, so the per-print key is two refcount bumps rather than an allocation. One key for
        // the tape gate and the authority alike: they must not disagree about what a universe is.
        let scope: ScopeKey = (SourceKey::of(t), category_arc(category));
        let elected = self.books.scope_leader(&scope);
        let tracked = self.books.tracks_path(&scope, publisher);
        let books = &self.books;
        let key = (scope, per_channel.then_some(t.channel));
        let Some(lead) = self.tape_leader.get_mut(&key) else {
            self.tape_leader.insert(
                key,
                TapeLead {
                    path: publisher,
                    last_ns: t.recv_ts_ns,
                    honored_election: None,
                },
            );
            return true;
        };
        let transfer = lead.path != publisher;
        if transfer {
            let displaces_uncorroborated = tracked && !books.tracks_path(&key.0, lead.path);
            let new_election = elected == Some(publisher) && lead.honored_election != elected;
            let silent = t.recv_ts_ns.saturating_sub(lead.last_ns) > NO_ID_TAPE_HANDOVER_NS;
            if !(displaces_uncorroborated || new_election || silent) {
                return false;
            }
            // The election in force as this path took the tape. A silence handover deliberately
            // overrides the election, so marking it spent here is what stops the path it named from
            // reclaiming on its next straggler print.
            lead.honored_election = elected;
            metrics()
                .tape_path_transfers
                .with_label_values(&[t.venue.as_ref()])
                .inc();
        }
        lead.path = publisher;
        lead.last_ns = t.recv_ts_ns;
        true
    }

    /// Claim the `(source, symbol)` zero-id tape for `publisher`, returning whether a *concurrent*
    /// second emitter was detected. `Coordinated` venues only — see the `Trade` branch.
    fn claim_no_id_tape(&mut self, t: &NormalizedTrade, publisher: Transport) -> bool {
        let key = (SourceKey::of(t), t.symbol.clone());
        match self.no_id_owner.get_mut(&key) {
            // The owner printing again, or a challenger inheriting a tape that has gone quiet past
            // the handover window: either way one emitter, no conflict.
            Some((owner, last_ns)) => {
                let stale = t.recv_ts_ns.saturating_sub(*last_ns) > NO_ID_TAPE_HANDOVER_NS;
                let concurrent = *owner != publisher && !stale;
                if !concurrent {
                    *owner = publisher;
                    *last_ns = t.recv_ts_ns;
                }
                concurrent
            }
            None => {
                self.no_id_owner.insert(key, (publisher, t.recv_ts_ns));
                false
            }
        }
    }

    /// Pair this trade with the peer path's copy and hand the signed lead to the authority — the only
    /// producer of the evidence [`StickyAuthority::close_window`] elects on.
    ///
    /// `scope` is the emitting row's `(source, category)`: the election it feeds is per universe, so a
    /// lead measured between two of one universe's mirrors must not be filed against another's paths.
    fn observe_trade_race(&mut self, scope: &ScopeKey, t: &NormalizedTrade, publisher: Transport) {
        let Some(m) = self.race.on_trade(
            scope,
            &t.symbol,
            t.price,
            t.size,
            t.aggressor_side,
            publisher,
            t.recv_ts_ns,
        ) else {
            return;
        };
        let Some(leader) = self.books.scope_leader(scope) else {
            return;
        };
        let Some((challenger, lead_ns)) = m.lead_for(leader) else {
            return;
        };
        self.books.observe_matched_lead(scope, challenger, lead_ns);
        // A matched pair has a real winner either way, which is what makes `{winner="challenger"}`
        // reachable — unlike `Admit::Contest`'s structurally non-negative phase.
        self.vm(&t.venue).path_lead[usize::from(lead_ns < 0)]
            .observe(lead_ns.unsigned_abs() as f64);
    }

    /// Close every elapsed path-sampling window, then refresh the per-path gauge and drain the matcher's
    /// unmatched counts. Driven by a periodic task on `--arb-sample-interval-secs`, **never per
    /// message**: `markets_held_all` is O(markets × paths).
    ///
    /// A margin transfer moves venue authority here; each affected market re-baselines on its next
    /// admitted batch rather than in a burst of `O(markets)` clears for markets the new path may not
    /// even speak for (93 of 1,239 instruments saw any update at all in 39 s on the live sports feed).
    pub fn close_authority_windows(&mut self) {
        for ((venue, _category), _) in self.books.close_window(now_ns()) {
            metrics()
                // `yes`: a margin transfer re-baselines every market it moves, each on that
                // market's own next admitted batch (which counts no transfer of its own).
                .path_transfers
                .with_label_values(&[venue.name(), "margin", "yes"])
                .inc();
        }
        // Never `path_ordinal` on either loop: labelling must not admit. `drain_unmatched`'s keys are
        // every publisher that sent a trade for the scope, so minting here would spend that scope's
        // eight admission slots on sources that never serve a book.
        //
        // The two lookups differ because their key sets do. `markets_held_all` is summed per venue
        // (the gauge is labelled `{venue, path}`), so its label is resolved across the venue's
        // universes; the matcher is scope-keyed, so its label is the exact per-scope ordinal.
        for (venue, path, held) in self.books.markets_held_all() {
            let label = self.books.path_label_in_venue(&venue, path);
            metrics()
                .path_markets_held
                .with_label_values(&[venue.as_ref(), label])
                .set(held as i64);
        }
        for ((scope, path), n) in self.race.drain_unmatched() {
            let label = self.books.path_label(&scope, path);
            metrics()
                .path_unmatched_trades
                .with_label_values(&[scope.0.name(), label])
                .inc_by(n);
        }
    }

    /// Apply the appropriate dedup and broadcast if the message survives it. `publisher` is the
    /// transport racing for the quote floor's per-tick leadership; it is ignored for non-quote
    /// messages. The send result is ignored: a no-subscriber send desyncs no one, and a unique
    /// update dropped by a slow per-client channel is unrecoverable regardless.
    ///
    /// `category` is the emitting row's instrument **universe** (`ingest::feeds::Feed::category`,
    /// supplied by the caller because it is a property of the *row*, not of the message). Only the
    /// `Sticky` trade gate reads it, and it is deliberately a parameter rather than a field on the
    /// wire types: those serialize into the WebSocket JSON, which PROTOCOL.md fixes as a consumer
    /// contract, and a consumer has no use for a producer-side arbitration key.
    ///
    /// Metric children are pre-resolved per venue (see [`VenueMetrics`]) so this per-message path
    /// increments a cached handle rather than doing a label-map lookup for each counter.
    pub fn emit(&mut self, msg: FeedMessage, publisher: Transport, category: &'static str) {
        self.emit_scoped(msg, publisher, category, false, false)
    }

    /// [`Self::emit`] from a receiver of a row that derives a port per channel (`per_channel`):
    /// its prints are gated per `(source, category, channel)` rather than per category. The grain
    /// is the reconciler's own (`reconcile::Universe`), so ownership and the gate always agree: a
    /// derived row's receivers carry one league each and pair with a sibling row per channel,
    /// while a shared-block row's publishers each carry the whole tape — there `channel_id`
    /// identifies *mirrors*, and gating per channel would give each mirror a leader of its own.
    ///
    /// `synthesized` marks a batch no datagram delivered (`DatagramCtx::synthesized`).
    pub fn emit_scoped(
        &mut self,
        msg: FeedMessage,
        publisher: Transport,
        category: &'static str,
        per_channel: bool,
        synthesized: bool,
    ) {
        match &msg {
            FeedMessage::Quote(q) => {
                // The `Venue Update ID` regime first. An ID-less quote on a key outside the regime —
                // every quote from an encoder that predates the field — reads no clock and builds no
                // content, and takes today's path below unchanged.
                if q.venue_update_id != 0 || !self.quote_ids.is_empty() {
                    let key: QuoteIdKey = (SourceKey::of(q), q.wire.channel, q.symbol.clone());
                    if q.venue_update_id != 0 || self.quote_ids.contains_key(&key) {
                        match self.judge_update_id(q, key, publisher) {
                            IdOutcome::Legacy => {}
                            IdOutcome::Forward => {
                                self.send_admitted(msg);
                                return;
                            }
                            IdOutcome::Decided => return,
                        }
                    }
                }
                // `source_ts == 0` is the "not available" sentinel (per CLAUDE.md, never a real
                // time): forward it but never let it touch the floor — as a tick it would pin
                // `high_water` at 0 and drop every later quote as stale.
                if q.source_ts_ns == 0 {
                    let vm = self.vm(&q.venue);
                    vm.quotes_no_source_ts.inc();
                    vm.emit_for(q.source_id)[EMIT_QUOTE].inc();
                    self.send_admitted(msg);
                    return;
                }
                // Reject an implausibly-far-future `source_ts` before it can advance the floor.
                // The floor is shared by the trusted edge and the untrusted public WS; one bad/
                // hostile public timestamp years ahead would otherwise latch `high_water` and drop
                // every real edge quote as stale until restart (see `MAX_FUTURE_SKEW_NS`).
                //
                // Compare against the quote's own arrival wall clock (`recv_ts_ns`, sampled at
                // receive) rather than sampling `now_ns()` again here — one fewer clock read per
                // quote on the hot path. Fall back to a fresh sample only if it was never stamped.
                let now = if q.recv_ts_ns != 0 {
                    q.recv_ts_ns
                } else {
                    now_ns()
                };
                if q.source_ts_ns > now.saturating_add(MAX_FUTURE_SKEW_NS) {
                    self.vm(&q.venue).quotes_future_rejected.inc();
                    return;
                }
                let key = (SourceKey::of(q), q.symbol.clone());
                // `recv_ts_ns` is the cross-transport-comparable arrival clock (host wall clock,
                // sampled for both the edge receiver and the public WS input).
                let decision =
                    self.quotes
                        .admit(key, q.source_ts_ns, QuoteId::of(q), publisher, q.recv_ts_ns);
                self.race_board.on_quote(
                    q,
                    pub_idx(publisher),
                    decision == Admit::Emitted { opened_tick: true },
                );
                let vm = self.vm(&q.venue);
                match decision {
                    Admit::Emitted { opened_tick } => {
                        vm.emit_for(q.source_id)[EMIT_QUOTE].inc();
                        // Attribute the admitted quote to its winning publisher. A rise in
                        // `publisher="public"` is the direct signal of the public backstop filling
                        // an edge gap (in steady state the edge publisher leads every tick).
                        vm.quotes_admitted[pub_idx(publisher)].inc();
                        // Once per tick: the class whose copy opened this `source_ts` won the
                        // tick. Unlike the contest histogram (in-tick head-to-heads only), every
                        // tick counts exactly once — this is the published win-rate primitive.
                        if opened_tick {
                            vm.quote_ticks_won[pub_idx(publisher)].inc();
                        }
                        self.send_admitted(msg);
                    }
                    // A cross-publisher follower lost this tick: record how far the winner led, on top
                    // of the plain drop count. The losing copy is `publisher` (the non-leader at
                    // this tick) — labelling both ends keeps an edge-vs-edge mirror race out of the
                    // headline edge-vs-public margin (see `quote_lead_ns` docs).
                    Admit::Contest { winner, lead_ns } => {
                        vm.quotes_dropped.inc();
                        vm.quote_lead[pub_idx(winner) * 2 + pub_idx(publisher)]
                            .observe(lead_ns as f64);
                    }
                    Admit::Dropped => {
                        vm.quotes_dropped.inc();
                    }
                }
            }
            FeedMessage::Trade(t) => {
                // Refuse a far-future `source_ts` first, as the quote branch does: the quote map's
                // last trade is ordered by venue time, so one print stamped ahead would outrank
                // every later one and never read as stale.
                let now = if t.recv_ts_ns != 0 {
                    t.recv_ts_ns
                } else {
                    now_ns()
                };
                if t.source_ts_ns > now.saturating_add(MAX_FUTURE_SKEW_NS) {
                    self.vm(&t.venue).trades_future_rejected.inc();
                    return;
                }
                // Feed the cross-path matcher BEFORE the `trade_id == 0` bypass returns: that sentinel
                // is exactly what a FIX-sourced path prints, so a call below it would never see the path
                // the election exists to judge.
                let scope: ScopeKey = (SourceKey::of(t), category_arc(category));
                if self.race_eligible(&scope, publisher) {
                    self.observe_trade_race(&scope, t, publisher);
                }
                // Then the per-universe path gate, for the same reason the `book` branch has one: a
                // `Sticky` universe's two paths mirror one tape with no shared identity to collapse
                // them on. Scoped by `(source, category)`, not by venue — see `tape_path_admits`.
                let sticky = self.mode_for(&t.venue) == ArbitrationMode::Sticky;
                if sticky && !self.tape_path_admits(t, publisher, category, per_channel) {
                    metrics()
                        .tape_path_dropped
                        .with_label_values(&[t.venue.as_ref()])
                        .inc();
                    return;
                }
                // `trade_id == 0` is the "no venue trade id" sentinel (a FIX-sourced print has
                // none). Keying the window on it drops every later print for the key: `0` is
                // inserted once and never ages out (eviction is by insertion order), so every
                // subsequent `0` reads as a same-publisher duplicate. Forward unkeyed instead —
                // correct only while one publisher owns the venue's tape, so a *concurrent* second
                // emitter's prints (pure duplicates, nothing collapses them) are counted and logged
                // rather than silently doubling the tape, while a takeover of a tape that has gone
                // quiet is a handover. Not counted as *admitted*: nothing was, mirroring the
                // `source_ts == 0` quote bypass above.
                if t.trade_id == 0 {
                    // Skipped entirely on a `Sticky` venue: the gate above already enforced one
                    // emitter, and this latch — which knows nothing about the election — would report
                    // a gate-approved handover as a double-print on the one counter that has to stay
                    // trustworthy.
                    let conflict = !sticky && self.claim_no_id_tape(t, publisher);
                    let vm = self.vm(&t.venue);
                    vm.trades_no_id.inc();
                    vm.emit_for(t.source_id)[EMIT_TRADE].inc();
                    if conflict {
                        vm.trades_no_id_conflict.inc();
                    }
                    if conflict && !self.no_id_conflict_logged {
                        self.no_id_conflict_logged = true;
                        warn!(
                            venue = %t.venue,
                            symbol = ?t.symbol,
                            "a second publisher is emitting trades with no venue trade id: the \
                             tape is double-printing (one tape owner per venue is the sentinel \
                             bypass's precondition)"
                        );
                    }
                    self.send_admitted(msg);
                    return;
                }
                let key = (SourceKey::of(t), t.symbol.clone());
                let decision = self.trades.admit(key, t.trade_id, publisher, t.recv_ts_ns);
                self.race_board
                    .on_trade(t, pub_idx(publisher), decision.emitted());
                let vm = self.vm(&t.venue);
                match decision {
                    Admit::Emitted { .. } => {
                        vm.emit_for(t.source_id)[EMIT_TRADE].inc();
                        vm.trades_admitted[pub_idx(publisher)].inc();
                        self.send_admitted(msg);
                    }
                    Admit::Contest { winner, lead_ns } => {
                        vm.trades_dropped.inc();
                        vm.trade_lead[pub_idx(winner) * 2 + pub_idx(publisher)]
                            .observe(lead_ns as f64);
                    }
                    Admit::Dropped => {
                        vm.trades_dropped.inc();
                    }
                }
            }
            // Passthrough kinds (no dedup). Enumerated explicitly rather than via a catch-all so a
            // future `FeedMessage` variant is a compile error here, not a silent miss / runtime panic.
            FeedMessage::Instrument(i) => {
                // Mirrored publishers republish identical definitions every refdata burst: the
                // burst's first copy goes out, its mirrors collapse, and unchanged content is
                // re-announced once `INSTRUMENT_REANNOUNCE_NS` has elapsed (a rate limit, not a
                // latch — see that const). A precision change always goes out immediately.
                let id = InstrumentId {
                    price_exponent: i.price_exponent,
                    qty_exponent: i.qty_exponent,
                    tick_size: i.tick_size,
                };
                let now = now_mono_ns();
                let key = (SourceKey::of(i), i.channel, i.instrument_id);
                let forward = match self.instrument_defs.get(&key) {
                    Some((prev, last)) => {
                        *prev != id || now.saturating_sub(*last) >= INSTRUMENT_REANNOUNCE_NS
                    }
                    None => true,
                };
                if forward {
                    self.instrument_defs.insert(key, (id, now));
                }
                let vm = self.vm(&i.venue);
                if !forward {
                    vm.instruments_dropped.inc();
                    return;
                }
                vm.emit_for(i.source_id)[EMIT_INSTRUMENT].inc();
                let _ = self.tx.send(Arc::new(msg));
            }
            FeedMessage::Midpoint(mp) => {
                // ⚠️ Bare passthrough — no staleness floor, unlike quote/trade/depth, so two
                // publishers mirroring one feed both reach the wire and the slower one's older mid
                // overwrites the fresher. Which of `book_ts`/`compute_ts` a floor could latch on is
                // undecidable until this codec's offsets are validated; both are preconditions of
                // enabling a `FeedKind::Midpoint` row (CLAUDE.md's Midpoint note).
                self.vm(&mp.venue).emit_for(mp.source_id)[EMIT_MIDPOINT].inc();
                let _ = self.tx.send(Arc::new(msg));
            }
            FeedMessage::Depth(d) => {
                // Reject an implausibly-far-future `source_ts` before it can advance the floor — the
                // book event timestamp is venue/wire data and the source IP address is spoofable, so one
                // forged far-future depth would otherwise latch `high_water` ahead and wedge depth
                // for that symbol until restart (mirrors the quote branch; see `MAX_FUTURE_SKEW_NS`).
                if d.source_ts_ns > now_ns().saturating_add(MAX_FUTURE_SKEW_NS) {
                    self.vm(&d.venue).depth_future_rejected.inc();
                    return;
                }
                // DELIBERATE divergence from the quote branch: depth is routed through the floor with
                // **no `source_ts == 0` bypass**. For quotes 0 is the "not available" sentinel that
                // must always forward; for depth 0 is a real state — the initial synced-but-empty
                // book each publisher emits right after its snapshot anchor — and the two publishers'
                // identical empty depths at `source_ts == 0` MUST collapse to one (the
                // content-inclusive depth oracle would otherwise flag them as duplicates). Routing 0
                // through `admit()` makes the non-leader's empty anchor a no-op. No wedge: a real
                // later event has `source_ts > 0` and re-advances the floor; only a perpetually-empty
                // book (no market data at all — nothing to serve) leaves the non-leader dropped, and
                // depth is full-state self-healing so nothing is lost.
                let key = (SourceKey::of(d), d.symbol.clone());
                let decision =
                    self.depths
                        .admit(key, d.source_ts_ns, DepthId::of(d), publisher, d.recv_ts_ns);
                match decision {
                    Admit::Emitted { opened_tick } => {
                        let vm = self.vm(&d.venue);
                        vm.emit_for(d.source_id)[EMIT_DEPTH].inc();
                        // Attribute the admitted depth to its winning publisher — the depth mirror of
                        // `quotes_admitted`. A rise for a given transport shows which publisher currently
                        // leads the reconstructed book (and, were a public depth backstop ever added,
                        // `publisher="public"` would flag it filling an edge gap).
                        vm.depth_admitted[pub_idx(publisher)].inc();
                        // Once per tick, mirroring the quote branch's win-rate primitive.
                        if opened_tick {
                            vm.depth_ticks_won[pub_idx(publisher)].inc();
                        }
                        // Update the WS-replay snapshot with the leader's admitted book, so a client
                        // connecting partway through replays exactly what was broadcast (not a dropped
                        // non-leader's divergent copy).
                        if let Some(replay) = &self.depth_replay {
                            model::lock(replay)
                                .insert((SourceKey::of(d), d.symbol.clone()), d.clone());
                        }
                        let _ = self.tx.send(Arc::new(msg));
                    }
                    // A cross-publisher follower lost this depth tick: record how far the winner led
                    // (the depth mirror of `quote_lead_ns`), on top of the drop count attributed to
                    // the losing publisher class (which transport is *losing* the book race — the
                    // symmetric counterpart of `depth_admitted`'s winner attribution).
                    Admit::Contest { winner, lead_ns } => {
                        let vm = self.vm(&d.venue);
                        vm.depth_dropped[pub_idx(publisher)].inc();
                        vm.depth_lead[pub_idx(winner) * 2 + pub_idx(publisher)]
                            .observe(lead_ns as f64);
                    }
                    Admit::Dropped => {
                        self.vm(&d.venue).depth_dropped[pub_idx(publisher)].inc();
                    }
                }
            }
            // The single-path authority gate, in BOTH arbitration modes (no `mode_for` branch): a
            // `source_ts` tick can hold several deltas, so the quote floor's per-tick latch would
            // interleave two paths inside one logical event, and the paths' per-instrument delta series
            // are unrelated by construction — a consumer's book corrupts while every per-path sequence
            // check the producer ran still passes.
            // `OrderBook` shares this path rather than getting one of its own: it is a wire tag, and
            // the gate it needs is identical. Nothing broadcasts it today (`sinks::ws` mints it at
            // serialization), so this is reachability insurance — one that arbitrates correctly
            // instead of panicking or bypassing the gate if that ever changes.
            FeedMessage::Book(b) | FeedMessage::OrderBook(b) => {
                // The arbitration scope rides in on the key: one election per instrument universe,
                // never one per venue (see `authority`'s module doc — a venue-wide election drops a
                // disjoint universe's whole book feed).
                let scope: ScopeKey = (SourceKey::of(b), category_arc(category));
                let key: MarketKey = (scope.0.clone(), scope.1.clone(), b.channel, b.instrument_id);
                // Eligibility first, exactly as `admit` applies it: a path past the authority's
                // per-universe cap enters no map here either, so a forged publisher can neither be
                // served nor evict a real market's state.
                if self.books.path_ordinal(&scope, publisher) == OTHER_PATH {
                    self.vm(&b.venue).book_dropped[pub_idx(publisher)].inc();
                    return;
                }
                // An order-level market on a distributed venue races per venue event instead: every
                // publisher stamps the same `order_id`, so best-of-N is on offer here where a
                // price-aggregated book (whose paths share no identity at all) can only elect one path.
                // Routed on the batch's own content, with the market's memo covering the batches that
                // carry no order id of their own (a bare `clear`) — so an evicted market re-routes on its
                // next order-level batch instead of reverting to the authority for good.
                let order_level = b.changes.iter().any(|c| c.order_id != 0)
                    || self.book_markets.get(&key).is_some_and(|m| m.order_level);
                if order_level && self.mode_for(&b.venue) == ArbitrationMode::Coordinated {
                    self.emit_order_level_book(key, b, publisher);
                    return;
                }
                // Then track the market before admitting it, so the authority's own wire-keyed
                // per-market map is bounded by `MAX_BOOK_MARKETS` too — it has no cap of its own, and
                // the instrument-resolves-to-a-book precondition bounds nothing upstream today.
                if !self.book_markets.contains_key(&key) {
                    self.track_book_market(&key);
                }
                if b.changes
                    .first()
                    .is_some_and(|c| c.action == model::BookAction::Clear)
                {
                    self.books.note_rebaseline_point(&key, publisher);
                }
                let leader_before = self.books.scope_leader(&scope);
                // A hold waiting on a leader that is healthy again must not outlive an incomplete
                // replay entry: a quiet holder never closes an event, so it never republishes one.
                // Only a batch the leader delivered can take the market back; the holder's may be the
                // republish.
                if !synthesized
                    && leader_before == Some(publisher)
                    && self.books.holding_revert(&key)
                    && self.replay_incomplete(&key)
                {
                    self.books.drop_hold(&key);
                    count_revert_hold(&b.venue, "incomplete");
                }
                let prev = self.books.last_admitted(&key);
                let overridden_from = self.books.overridden_from(&key);
                let healthy_here = self.books.healthy(&key, publisher);
                let decision = if synthesized {
                    self.books.admit_synthesized(&key, publisher)
                } else {
                    self.books.admit(key.clone(), publisher, b.recv_ts_ns)
                };
                if let Some(release) = self.books.take_hold_release() {
                    count_revert_hold(&b.venue, release);
                }
                let seamless = decision.emitted()
                    && prev.is_some_and(|p| p != publisher)
                    && self.seamless_handover(&key, &b.venue, category, publisher);
                // Accumulate the path's feed whether or not it was admitted: a transfer republishes
                // the new path's current levels, which exist only if its copies were folded in all along.
                self.accumulate_book(&key, publisher, b);
                if !decision.emitted() {
                    // ⚠️ Dropping a batch from the path the consumer is *following* punches a hole in
                    // the book it holds, and nothing else here would ever repair it: the change never
                    // reaches the wire, and if the peer publishes nothing for this market while the
                    // override lasts — a quiet market, and the override is sub-second — then
                    // `last_admitted` never moves, so when this path resumes serving its batches
                    // continue as an ordinary delta series onto a book missing them. Measured: 183
                    // crossed books served over one night on two quiet Phoenix markets, bid side
                    // frozen where the dropped batch carried the bid deltas, each lasting until some
                    // later re-baseline the consumer did receive. The market's own re-baseline is
                    // dropped by this very path, since the processor emits it before it reports
                    // health. So the drop forces one, discharged from whichever path next serves the
                    // market, off that path's own accumulator (which folded the batch above).
                    // An *empty* closing batch dropped here punches no hole: it carried no change
                    // for the consumer to miss, only the `last` its own path's next batch will
                    // carry again. Forcing a whole-book republish on it would spend O(book) under
                    // this mutex for nothing.
                    if prev == Some(publisher) && !b.changes.is_empty() {
                        self.force_rebaseline(&key, &b.venue, FORCED_DROPPED_BATCH);
                    }
                    self.vm(&b.venue).book_dropped[pub_idx(publisher)].inc();
                    return;
                }
                let leader_after = self.books.scope_leader(&scope);
                if let Some(reason) = transfer_reason(
                    prev,
                    leader_before,
                    leader_after,
                    publisher,
                    overridden_from,
                    healthy_here,
                ) {
                    // Whether the handover obliges a re-baseline, not whether *this* batch carries
                    // it: one waiting for its new path's `last` is discharged by a later batch, which
                    // counts no transfer of its own.
                    let rebaselined = (prev != Some(publisher) && !seamless)
                        || self.book_markets.get(&key).is_some_and(|m| m.rebaseline);
                    metrics()
                        .path_transfers
                        .with_label_values(&[b.venue.as_ref(), reason, yes_no(rebaselined)])
                        .inc();
                    // One line per transfer, with the market it moved: the counter says how many
                    // and why, this says which. ⚠️ Rate-limited, because `health`/`health_revert`
                    // are per market and this runs inside the shared arbiter mutex — a path
                    // flapping across a 318-instrument channel would otherwise write 318 records
                    // synchronously while every receiver task of every feed waits on that lock.
                    if let Some(suppressed) = self.transfer_log.allow() {
                        info!(
                        venue = %b.venue,
                        category = %key.1,
                        symbol = ?b.symbol,
                        instrument_id = b.instrument_id,
                        reason,
                        from = ?prev,
                        to = ?publisher,
                        rebaselined,
                        suppressed,
                        "book authority transfer"
                        );
                    }
                }
                // Anything other than "the path that last reached the wire for this market" means the
                // consumer's state cannot be assumed to continue from this batch: a serving-path change,
                // a first admission, or a market whose state was evicted. All three re-baseline.
                let (mut rebaseline_now, mut abandoned) = (false, false);
                if let Some(m) = self.book_markets.get_mut(&key) {
                    m.rebaseline |= prev != Some(publisher) && !seamless;
                    if m.rebaseline {
                        // Wait for the new path to close a logical event before republishing its book: a
                        // `to_book` of a half-applied one goes out stamped `last` as a torn book.
                        // Bounded, because `last` is a promise made by an unauthenticated producer.
                        if !b.last && m.withheld < MAX_WITHHELD_BATCHES {
                            m.withheld += 1;
                            self.vm(&b.venue).book_dropped[pub_idx(publisher)].inc();
                            return;
                        }
                        abandoned = !b.last;
                        m.rebaseline = false;
                        m.withheld = 0;
                        rebaseline_now = true;
                    }
                }
                if abandoned && !self.book_withhold_logged {
                    self.book_withhold_logged = true;
                    warn!(
                        venue = %b.venue, channel = b.channel, instrument = b.instrument_id,
                        "book batches carry no `last`: re-baselining on an unterminated event"
                    );
                }
                if rebaseline_now {
                    let re = self.rebaseline_book(&key, publisher);
                    self.vm(&b.venue).emit_for(b.source_id)[EMIT_BOOK].inc();
                    match re {
                        // The path's whole book, this batch included, so it replaces it on the wire.
                        Some(mut full) => {
                            full.batch_id = self.monotonic_slot(&key, full.batch_id);
                            let _ = self.tx.send(Arc::new(FeedMessage::Book(full)));
                            return;
                        }
                        // Nothing complete to republish: empty the consumer's book and let the batch
                        // below rebuild onto it.
                        None => {
                            let mut cleared = clear_only(b);
                            cleared.batch_id = self.monotonic_slot(&key, cleared.batch_id);
                            let _ = self.tx.send(Arc::new(FeedMessage::Book(cleared)));
                        }
                    }
                } else {
                    self.apply_book_replay(&key, b);
                }
                self.vm(&b.venue).emit_for(b.source_id)[EMIT_BOOK].inc();
                // Withheld only when this path's slot is behind what the market has published —
                // a handover between publishers whose boundary streams sit slots apart. The clone
                // is that case alone; the steady state sends the message it was handed.
                let slot = self.monotonic_slot(&key, b.batch_id);
                if slot == b.batch_id {
                    let _ = self.tx.send(Arc::new(msg));
                } else {
                    let mut out = b.clone();
                    out.batch_id = slot;
                    let _ = self.tx.send(Arc::new(match msg {
                        FeedMessage::OrderBook(_) => FeedMessage::OrderBook(out),
                        _ => FeedMessage::Book(out),
                    }));
                }
            }
            // `Status` is currently never routed through `emit` — receivers send it straight via
            // `sender()` (see `emit_status`), and no other call site produces it — so `dz_emit_total
            // {kind="status"}` is unreachable in practice today. The path is kept for match
            // exhaustiveness and stays correct if a future call site ever emits status through here.
            FeedMessage::Status(s) => {
                self.vm(&s.venue).emit_for(s.source_id)[EMIT_STATUS].inc();
                let _ = self.tx.send(Arc::new(msg));
            }
        }
    }
}

/// Process-wide handle to the one [`Arbiter`]: every multicast receiver task and the WS input hold
/// a clone and lock it for the brief admit-decision-plus-send critical section.
pub type SharedArbiter = Arc<Mutex<Arbiter>>;

/// Lock the shared arbiter, recovering the guard even if a previous holder panicked while holding it.
///
/// The emit critical section ([`Arbiter::emit`]) is panic-free by construction — it only does
/// `HashMap`/`HashSet` work and an ignored `broadcast::send` — so the protected dedup state is always
/// left consistent. Recovering from poisoning (rather than `.lock().unwrap()`) therefore keeps an
/// **unrelated** panic in any one ingest task from cascading into every other input: the multicast
/// receivers' hot path stays isolated from a WS-input fault, which is the failure-isolation contract.
pub fn lock(arbiter: &SharedArbiter) -> std::sync::MutexGuard<'_, Arbiter> {
    arbiter
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The category every test that is not *about* categories emits under. Sharing one is the point:
    /// the whole suite must behave exactly as it did before the tape gate was scoped, which is what
    /// makes the two category tests below evidence of the scope change and not of a rewrite.
    const TEST_CATEGORY: &str = "testcategory";

    /// Two engines under one name count apart on `dz_emit_total`, by the message's own Source ID;
    /// one merged series would hide one engine going quiet behind the other's volume.
    #[test]
    fn emit_counts_each_source_id_under_a_name_apart() {
        let venue = "EmitPerSourceTest";
        let mut vm = VenueMetrics::new(&Arc::from(venue));
        vm.emit_for(6)[EMIT_QUOTE].inc();
        vm.emit_for(8)[EMIT_QUOTE].inc_by(2);
        let get = |id| {
            metrics()
                .emit
                .with_label_values(&[venue, id, "quote"])
                .get()
        };
        assert_eq!((get("6"), get("8")), (1, 2));
    }

    #[test]
    fn quote_first_sample_admits() {
        let mut f: StalenessFloor<&str, u8, u8> = StalenessFloor::default();
        assert!(f.admit("BTC", 1000, 0, 1, 0).emitted()); // first for this key always emits (latches leader)
    }

    #[test]
    fn quote_new_tick_admits_and_relatches_leader() {
        let mut f: StalenessFloor<&str, u8, u8> = StalenessFloor::default();
        assert!(f.admit("BTC", 1000, 0, 1, 0).emitted()); // pub 1 opens tick -> leader
        assert!(f.admit("BTC", 1001, 0, 2, 0).emitted()); // newer tick re-latches to pub 2 (even identical content)
        assert!(f.admit("BTC", 2000, 0, 1, 0).emitted()); // newer tick again, leader back to pub 1
    }

    /// Latch-to-leader within one tick: the leader (first publisher to open the tick) emits its
    /// distinct contents in order; a *second* publisher's sample at the same `source_ts` is dropped
    /// even when its content is new. This is the false-uptick fix — on a falling price, admitting a
    /// slower publisher's older, higher sample as a "fresh" change would serve a stale value as the
    /// latest. The leader's consecutive exact repeat is also dropped.
    #[test]
    fn quote_latches_to_leader_within_tick() {
        let (a, b) = (1u8, 2u8);
        let mut f: StalenessFloor<&str, u8, u8> = StalenessFloor::default();
        // Falling price within tick T; leader A observes 5, 4, 3 in its own (trustworthy) order:
        assert!(f.admit("BTC", 1000, 5, a, 0).emitted()); // opens tick -> A is leader, emit 5
        assert!(!f.admit("BTC", 1000, 5, a, 0).emitted()); // A's exact repeat dropped
        assert!(f.admit("BTC", 1000, 4, a, 0).emitted()); // A's next distinct content kept
        assert!(f.admit("BTC", 1000, 3, a, 0).emitted()); // A's next distinct content kept
                                                          // B (higher delay) samples 39 at the same tick, arriving last. DROPPED even though A never
                                                          // sent 39: its order relative to A is delay-corrupted, so emitting it risks a phantom tick.
        assert!(!f.admit("BTC", 1000, 39, b, 0).emitted());
        // A new tick re-opens the latch; whichever publisher gets there first leads it.
        assert!(f.admit("BTC", 1001, 39, b, 0).emitted()); // B opens the next tick -> B leads, emit
        assert!(!f.admit("BTC", 1001, 2, a, 0).emitted()); // A is now the non-leader at this tick -> dropped
    }

    #[test]
    fn quote_stale_tick_dropped_for_any_publisher() {
        let (a, b) = (1u8, 2u8);
        let mut f: StalenessFloor<&str, u8, u8> = StalenessFloor::default();
        assert!(f.admit("BTC", 2000, 1, a, 0).emitted());
        assert!(!f.admit("BTC", 1999, 9, a, 0).emitted()); // strictly older tick -> stale, dropped
        assert!(!f.admit("BTC", 1999, 9, b, 0).emitted()); // and from the other publisher too
    }

    #[test]
    fn quote_keys_are_independent() {
        let mut f: StalenessFloor<&str, u8, u8> = StalenessFloor::default();
        assert!(f.admit("BTC", 2000, 0, 1, 0).emitted());
        assert!(f.admit("ETH", 1000, 0, 1, 0).emitted()); // separate floor + leader per key
        assert!(!f.admit("BTC", 1500, 0, 1, 0).emitted()); // BTC's floor unaffected by ETH
    }

    /// Only the leader's consecutive repeat is dropped: A, B, A in one tick is the book returning to A.
    #[test]
    fn quote_leader_return_to_an_earlier_state_is_emitted() {
        let mut f: StalenessFloor<&str, u8, u8> = StalenessFloor::default();
        assert!(f.admit("BTC", 1000, 1, 9, 0).emitted());
        assert!(f.admit("BTC", 1000, 2, 9, 0).emitted());
        assert!(f.admit("BTC", 1000, 1, 9, 0).emitted());
        assert!(!f.admit("BTC", 1000, 1, 9, 0).emitted());
    }

    /// A non-leader's copies interleaved with the leader's A, B, A are dropped, even the A′ that
    /// differs from the leader's last content.
    #[test]
    fn quote_leader_return_survives_an_interleaved_non_leader() {
        let (a, b) = (1u8, 2u8);
        let mut f: StalenessFloor<&str, u8, u8> = StalenessFloor::default();
        assert!(f.admit("BTC", 1000, 1, a, 0).emitted());
        assert!(!f.admit("BTC", 1000, 2, b, 0).emitted());
        assert!(f.admit("BTC", 1000, 2, a, 0).emitted());
        assert!(!f.admit("BTC", 1000, 1, b, 0).emitted());
        assert!(f.admit("BTC", 1000, 1, a, 0).emitted());
    }

    /// A new tick's first cross-publisher follower is reported as a `Contest` with the lead time;
    /// later followers of the same tick drop silently (one contest sample per tick).
    #[test]
    fn quote_contest_reports_leader_and_lead_once() {
        let (a, b) = (1u8, 2u8);
        let mut f: StalenessFloor<&str, u8, u8> = StalenessFloor::default();
        assert!(f.admit("BTC", 1000, 5, a, 100).emitted()); // A opens tick at t=100
                                                            // B's first copy of this tick arrives at t=150 -> contest, A led by 50.
        assert_eq!(
            f.admit("BTC", 1000, 9, b, 150),
            Admit::Contest {
                winner: a,
                lead_ns: 50
            }
        );
        // A second B follower of the same tick is just a drop (contest already counted).
        assert_eq!(f.admit("BTC", 1000, 7, b, 170), Admit::Dropped);
    }

    #[test]
    fn trade_new_admitted_repeat_dropped() {
        let mut d: WindowedDedup<&str, u64, u8> = WindowedDedup::new(8);
        assert!(d.admit("BTC", 1, 1, 0).emitted());
        // A competing publisher's copy of the same id -> a cross-publisher contest (the loser), the
        // first publisher led by the arrival delta.
        assert_eq!(
            d.admit("BTC", 1, 2, 40),
            Admit::Contest {
                winner: 1,
                lead_ns: 40
            }
        );
        assert!(d.admit("BTC", 2, 1, 0).emitted());
    }

    #[test]
    fn trade_keys_independent_and_window_evicts() {
        let mut d: WindowedDedup<&str, u64, u8> = WindowedDedup::new(2);
        assert!(d.admit("BTC", 1, 1, 0).emitted());
        assert!(d.admit("ETH", 1, 1, 0).emitted()); // same id, different key
        assert!(d.admit("BTC", 2, 1, 0).emitted());
        assert!(d.admit("BTC", 3, 1, 0).emitted()); // window {2,3}; id 1 evicted
        assert!(d.admit("BTC", 1, 1, 0).emitted()); // 1 fell out of the window -> treated as new
    }

    use std::net::{IpAddr, Ipv4Addr};

    use crate::model::{BookReplay, NormalizedQuote, NormalizedTrade, QuoteWire, Side};

    fn quote(source_ts_ns: u64, bid: f64, ask: f64) -> NormalizedQuote {
        NormalizedQuote {
            venue: "HYPERLIQUID".into(),
            source_name: "HYPERLIQUID".into(),
            source_id: 0,
            symbol: "BTC".into(),
            bid,
            ask,
            bid_size: 1.0,
            ask_size: 2.0,
            bid_n: 0,
            ask_n: 0,
            source_ts_ns,
            recv_ts_ns: 0,
            kernel_rx_ts_ns: 0,
            ws_send_ts_ns: 0,
            channel: 0,
            instrument_id: 0,
            category: crate::model::empty_category(),
            venue_update_id: 0,
            wire: QuoteWire::default(),
        }
    }

    /// Drain every emitted quote's `(source_ts, bid)` from a receiver.
    fn drain_quotes(rx: &mut broadcast::Receiver<std::sync::Arc<FeedMessage>>) -> Vec<(u64, f64)> {
        let mut out = Vec::new();
        while let Ok(m) = rx.try_recv() {
            if let FeedMessage::Quote(q) = &*m {
                out.push((q.source_ts_ns, q.bid));
            }
        }
        out
    }

    /// `QuoteId` distinguishes distinct BBOs and equates identical ones, so the floor drops a
    /// publisher's own exact `(source_ts, content)` republish through the arbiter's emit path.
    #[test]
    fn arbiter_emit_drops_same_source_exact_repeat() {
        let edge = Transport::Edge(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)));
        let (tx, mut rx) = broadcast::channel(64);
        let mut a = Arbiter::new(tx, 8);
        a.emit(
            FeedMessage::Quote(quote(1000, 100.0, 101.0)),
            edge,
            TEST_CATEGORY,
        );
        a.emit(
            FeedMessage::Quote(quote(1000, 100.0, 101.0)),
            edge,
            TEST_CATEGORY,
        ); // exact repeat -> dropped
        a.emit(
            FeedMessage::Quote(quote(1000, 100.5, 101.0)),
            edge,
            TEST_CATEGORY,
        ); // new content same tick -> kept
        assert_eq!(drain_quotes(&mut rx), vec![(1000, 100.0), (1000, 100.5)]);
    }

    /// Two `xyz:CL` blocks recorded on a mainnet-beta host, each ending on Hyperliquid's own end state
    /// for the block: a state the leader had already sent earlier in it.
    #[test]
    fn arbiter_emits_the_leaders_return_to_an_earlier_state() {
        let edge = Transport::Edge(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)));
        // Each block's `(bid, bid size, ask, ask size)` in the leader's order.
        let blocks = [
            (
                1_795_528_107_211_000_064,
                [
                    [80.736, 1.250, 80.740, 54.970],
                    [80.736, 1.250, 80.739, 4.798],
                    [80.736, 1.250, 80.737, 212.881],
                    [80.736, 1.250, 80.739, 4.798],
                ],
            ),
            (
                1_795_528_123_616_999_936,
                [
                    [80.724, 48.826, 80.726, 214.071],
                    [80.724, 48.826, 80.726, 427.066],
                    [80.725, 1.250, 80.726, 427.066],
                    [80.724, 48.826, 80.726, 427.066],
                ],
            ),
        ];
        for (block, states) in blocks {
            let (tx, mut rx) = broadcast::channel(64);
            let mut a = Arbiter::new(tx, 8);
            for [bid, bid_size, ask, ask_size] in states {
                let mut q = quote(block, bid, ask);
                q.bid_size = bid_size;
                q.ask_size = ask_size;
                q.recv_ts_ns = block; // so the future-skew check reads no host clock
                a.emit(FeedMessage::Quote(q), edge, TEST_CATEGORY);
            }
            let mut emitted = Vec::new();
            while let Ok(m) = rx.try_recv() {
                if let FeedMessage::Quote(q) = &*m {
                    emitted.push([q.bid, q.bid_size, q.ask, q.ask_size]);
                }
            }
            assert_eq!(emitted, states, "block {block}");
        }
    }

    /// The backstop in miniature: with the edge publisher leading a tick, the public WS copy of the
    /// same `source_ts` loses the race and is dropped as a non-leader no-op — even though its content
    /// (here) differs. When the edge gaps (no edge sample opens the next tick), the public copy is
    /// the first to cross the floor and is emitted.
    #[test]
    fn arbiter_public_loses_to_edge_then_fills_gap() {
        let edge = Transport::Edge(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)));
        let (tx, mut rx) = broadcast::channel(64);
        let mut a = Arbiter::new(tx, 8);
        // Steady state: edge opens tick 1000, public's copy at the same tick is dropped.
        a.emit(
            FeedMessage::Quote(quote(1000, 100.0, 101.0)),
            edge,
            TEST_CATEGORY,
        );
        a.emit(
            FeedMessage::Quote(quote(1000, 100.0, 101.0)),
            Transport::PublicWs,
            TEST_CATEGORY,
        );
        // Edge gaps: the public feed opens the next tick and fills in.
        a.emit(
            FeedMessage::Quote(quote(1001, 100.2, 101.2)),
            Transport::PublicWs,
            TEST_CATEGORY,
        );
        assert_eq!(drain_quotes(&mut rx), vec![(1000, 100.0), (1001, 100.2)]);
    }

    /// Trades dedup by `trade_id` through the arbiter regardless of which transport delivered them, so
    /// a public copy of an edge trade is a no-op.
    #[test]
    fn arbiter_trade_dedup_across_sources() {
        use crate::model::NormalizedTrade;
        let edge = Transport::Edge(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)));
        let trade = |id: u64| {
            FeedMessage::Trade(NormalizedTrade {
                venue: "HYPERLIQUID".into(),
                source_name: "HYPERLIQUID".into(),
                source_id: 0,
                symbol: "BTC".into(),
                channel: 0,
                instrument_id: 0,
                category: "default".into(),
                price: 100.0,
                size: 1.0,
                aggressor_side: Side::Buy,
                trade_id: id,
                cumulative_volume: 0.0,
                source_ts_ns: 1,
                recv_ts_ns: 0,
                kernel_rx_ts_ns: 0,
                ws_send_ts_ns: 0,
                wire: Default::default(),
            })
        };
        let (tx, mut rx) = broadcast::channel(64);
        let mut a = Arbiter::new(tx, 8);
        a.emit(trade(7), edge, TEST_CATEGORY);
        a.emit(trade(7), Transport::PublicWs, TEST_CATEGORY); // same id from public -> dropped
        a.emit(trade(8), Transport::PublicWs, TEST_CATEGORY);
        let mut ids = Vec::new();
        while let Ok(m) = rx.try_recv() {
            if let FeedMessage::Trade(t) = &*m {
                ids.push(t.trade_id);
            }
        }
        assert_eq!(ids, vec![7, 8]);
    }

    fn trade(trade_id: u64) -> NormalizedTrade {
        NormalizedTrade {
            venue: "KALSHI".into(),
            source_name: "KALSHI".into(),
            source_id: 0,
            symbol: "KXBTCPERP".into(),
            channel: 0,
            instrument_id: 0,
            category: "default".into(),
            price: 0.62,
            size: 100.0,
            aggressor_side: Side::Buy,
            trade_id,
            cumulative_volume: 0.0,
            source_ts_ns: 1_000,
            recv_ts_ns: 2_000,
            kernel_rx_ts_ns: 0,
            ws_send_ts_ns: 0,
            wire: Default::default(),
        }
    }

    /// A FIX-sourced publisher has no venue trade id and stamps every print `trade_id == 0`.
    /// Keying the window on `0` collapses the tape to a single print forever (`0` is inserted
    /// once and never evicted), so `0` must mean "no identity" and bypass the window entirely.
    #[test]
    fn zero_trade_id_bypasses_the_window() {
        let (tx, mut rx) = broadcast::channel(64);
        let mut a = Arbiter::new(tx, TRADE_DEDUP_WINDOW);
        let p = Transport::Edge(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)));
        for _ in 0..5 {
            a.emit(FeedMessage::Trade(trade(0)), p, TEST_CATEGORY);
        }
        let mut seen = 0;
        while rx.try_recv().is_ok() {
            seen += 1;
        }
        assert_eq!(seen, 5, "every zero-id print must be emitted");
    }

    /// A bypassed `0` has no window to collapse against, so a second publisher's zero-id prints
    /// double the tape. They are still forwarded — dropping one is an authority decision, not a
    /// dedup one — but `dz_trades_no_id_conflict_total` reports it, and one publisher's own repeats
    /// never do. Venue is unique to this test; the metrics registry is process-global.
    #[test]
    fn second_publisher_zero_id_tape_is_reported_as_a_conflict() {
        let venue = "NoIdTapeConflict";
        let t = |p| {
            let mut tr = trade(0);
            tr.venue = venue.into();
            (FeedMessage::Trade(tr), p)
        };
        let a1 = Transport::Edge(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)));
        let a2 = Transport::Edge(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 2)));
        let conflicts = metrics().trades_no_id_conflict.with_label_values(&[venue]);

        let (tx, mut rx) = broadcast::channel(64);
        let mut a = Arbiter::new(tx, TRADE_DEDUP_WINDOW);
        let (m, p) = t(a1);
        a.emit(m, p, TEST_CATEGORY);
        let (m, p) = t(a1);
        a.emit(m, p, TEST_CATEGORY); // the owner's own repeat is not a conflict
        assert_eq!(conflicts.get(), 0);

        let (m, p) = t(a2);
        a.emit(m, p, TEST_CATEGORY);
        assert_eq!(
            conflicts.get(),
            1,
            "second publisher's tape must be reported"
        );

        let mut seen = 0;
        while rx.try_recv().is_ok() {
            seen += 1;
        }
        assert_eq!(
            seen, 3,
            "a conflicting print is still forwarded, not dropped"
        );
    }

    /// The arbiter's warnings log a venue-supplied symbol escaped, so a newline in it cannot
    /// start a log line of its own: the zero-id tape conflict and the update-id conflict.
    #[test]
    fn a_symbol_is_logged_escaped() {
        let forged = "X\nFORGED level=ERROR";
        let a1 = Transport::Edge(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)));
        let a2 = Transport::Edge(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 2)));
        let logs = crate::ingest::capture_logs(|| {
            let (tx, _rx) = broadcast::channel(64);
            let mut a = Arbiter::new(tx, TRADE_DEDUP_WINDOW);
            let mut tr = trade(0);
            tr.venue = "LogEscapeTape".into();
            tr.symbol = forged.into();
            a.emit(FeedMessage::Trade(tr.clone()), a1, TEST_CATEGORY);
            a.emit(FeedMessage::Trade(tr), a2, TEST_CATEGORY);

            let t = now_ns();
            for (path, bid) in [(a1, 100.0), (a2, 105.0)] {
                let mut q = id_quote("LogEscapeId", 42, 0, bid, t);
                q.symbol = forged.into();
                a.emit(FeedMessage::Quote(q), path, TEST_CATEGORY);
            }
        });
        assert!(logs.contains("double-printing"), "{logs}");
        assert!(
            logs.contains("two contents under one venue update id"),
            "{logs}"
        );
        crate::ingest::assert_symbol_escaped(&logs, "FORGED");
    }

    /// Tape ownership is not a permanent latch. A challenger taking over a tape that has gone quiet
    /// past [`NO_ID_TAPE_HANDOVER_NS`] is a failover — a dead path, an authority transfer, the
    /// reconciler moving the tape between a venue's feed rows — and reporting that as a double-print
    /// would pin the conflict counter non-zero for the life of the process, on the one signal that
    /// has to stay trustworthy. Venue is unique to this test; the metrics registry is process-global.
    #[test]
    fn a_quiet_zero_id_tape_hands_over_without_a_conflict() {
        let venue = "NoIdTapeHandover";
        let t = |p, recv_ts_ns| {
            let mut tr = trade(0);
            tr.venue = venue.into();
            tr.recv_ts_ns = recv_ts_ns;
            (FeedMessage::Trade(tr), p)
        };
        let a1 = Transport::Edge(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)));
        let a2 = Transport::Edge(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 2)));
        let conflicts = metrics().trades_no_id_conflict.with_label_values(&[venue]);

        let (tx, _rx) = broadcast::channel(64);
        let mut a = Arbiter::new(tx, TRADE_DEDUP_WINDOW);
        let (m, p) = t(a1, 1_000);
        a.emit(m, p, TEST_CATEGORY);

        // Exactly at the window: a2 is still a concurrent second emitter, and a rejected challenger
        // must not refresh the incumbent's clock (or a burst of them would hold the tape open).
        let (m, p) = t(a2, 1_000 + NO_ID_TAPE_HANDOVER_NS);
        a.emit(m, p, TEST_CATEGORY);
        assert_eq!(conflicts.get(), 1, "not yet past the window");

        // Past it: a2 inherits the tape...
        let (m, p) = t(a2, 1_001 + NO_ID_TAPE_HANDOVER_NS);
        a.emit(m, p, TEST_CATEGORY);
        assert_eq!(conflicts.get(), 1, "a quiet tape hands over");

        // ...and keeps it, so its own later prints are its own.
        let (m, p) = t(a2, 1_002 + NO_ID_TAPE_HANDOVER_NS);
        a.emit(m, p, TEST_CATEGORY);
        assert_eq!(
            conflicts.get(),
            1,
            "the new owner's prints are not a conflict"
        );

        // The previous owner returning while a2 is live is a conflict again.
        let (m, p) = t(a1, 1_003 + NO_ID_TAPE_HANDOVER_NS);
        a.emit(m, p, TEST_CATEGORY);
        assert_eq!(conflicts.get(), 2, "two live emitters still conflict");
    }

    /// The bypass must not weaken dedup for prints that DO carry an id.
    #[test]
    fn nonzero_trade_id_still_dedupes() {
        let (tx, mut rx) = broadcast::channel(64);
        let mut a = Arbiter::new(tx, TRADE_DEDUP_WINDOW);
        let p = Transport::Edge(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)));
        for _ in 0..5 {
            a.emit(FeedMessage::Trade(trade(77)), p, TEST_CATEGORY);
        }
        let mut seen = 0;
        while rx.try_recv().is_ok() {
            seen += 1;
        }
        assert_eq!(seen, 1, "a repeated id is still a duplicate");
    }

    /// Two byte-for-byte identical quote packets from the *same* multicast publisher collapse to a
    /// single emission: the second is an exact `(source_ts, content)` repeat the floor drops. This
    /// isolates the pure duplicate-packet case (no third distinct quote).
    #[test]
    fn duplicate_quote_packet_from_same_source_emitted_once() {
        let edge = Transport::Edge(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)));
        let (tx, mut rx) = broadcast::channel(64);
        let mut a = Arbiter::new(tx, 8);
        a.emit(
            FeedMessage::Quote(quote(1000, 100.0, 101.0)),
            edge,
            TEST_CATEGORY,
        );
        a.emit(
            FeedMessage::Quote(quote(1000, 100.0, 101.0)),
            edge,
            TEST_CATEGORY,
        ); // identical duplicate -> dropped
        assert_eq!(drain_quotes(&mut rx), vec![(1000, 100.0)]);
    }

    fn quote_from(source_id: u16, source_ts_ns: u64) -> NormalizedQuote {
        let mut q = quote(source_ts_ns, 100.0, 101.0);
        q.source_id = source_id;
        q.venue = "SHARED".into();
        q.source_name = "SHARED".into();
        q
    }

    /// Two IDs under one name are not mirrors: an identical quote from each is emitted twice.
    #[test]
    fn identical_quotes_from_two_ids_sharing_a_name_both_emit() {
        let pub_a = Transport::Edge(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)));
        let pub_b = Transport::Edge(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 2)));
        let (tx, mut rx) = broadcast::channel(64);
        let mut a = Arbiter::new(tx, 8);
        a.emit(
            FeedMessage::Quote(quote_from(1, 1000)),
            pub_a,
            TEST_CATEGORY,
        );
        a.emit(
            FeedMessage::Quote(quote_from(7, 1000)),
            pub_b,
            TEST_CATEGORY,
        );
        assert_eq!(drain_quotes(&mut rx).len(), 2);
    }

    /// The Binance shape: perps (6) and spot (8) are both `BINANCE`, both list `BTCUSDT`, and both
    /// are published by one host — so they arrive from the **same** source IP address, under their
    /// own categories. Neither latches the other's floor: both copies at one `source_ts` are
    /// admitted, and one engine running ahead never makes the other's later tick look stale.
    #[test]
    fn binance_engines_quoting_one_symbol_keep_separate_floors() {
        let host = Transport::Edge(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 6)));
        let (tx, mut rx) = broadcast::channel(64);
        let mut a = Arbiter::new(tx, 8);
        let btc = |source_id, ts, bid| {
            let mut q = quote(ts, bid, bid + 1.0);
            q.source_id = source_id;
            q.venue = "BINANCE".into();
            q.source_name = "BINANCE".into();
            q.symbol = "BTCUSDT".into();
            FeedMessage::Quote(q)
        };
        a.emit(btc(6, 1000, 100.0), host, "usdsm");
        a.emit(btc(8, 1000, 100.0), host, "spot");
        a.emit(btc(6, 2000, 101.0), host, "usdsm");
        a.emit(btc(8, 1500, 99.0), host, "spot");
        assert_eq!(
            drain_quotes(&mut rx),
            vec![(1000, 100.0), (1000, 100.0), (2000, 101.0), (1500, 99.0)]
        );
    }

    /// Same for trades: one ID's trade_id window does not swallow the other's.
    #[test]
    fn identical_trades_from_two_ids_sharing_a_name_both_emit() {
        let pub_a = Transport::Edge(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)));
        let pub_b = Transport::Edge(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 2)));
        let (tx, mut rx) = broadcast::channel(64);
        let mut a = Arbiter::new(tx, 8);
        for (id, publisher) in [(1u16, pub_a), (7u16, pub_b)] {
            let mut t = trade(42);
            t.source_id = id;
            t.venue = "SHARED".into();
            t.source_name = "SHARED".into();
            a.emit(FeedMessage::Trade(t), publisher, TEST_CATEGORY);
        }
        let mut n = 0;
        while let Ok(m) = rx.try_recv() {
            if matches!(&*m, FeedMessage::Trade(_)) {
                n += 1;
            }
        }
        assert_eq!(n, 2);
    }

    /// The same BBO at the same `source_ts` mirrored by two distinct multicast publishers collapses
    /// to one emission: the first publisher to open the tick leads it, and the second's identical
    /// copy is a non-leader no-op. This is the cross-publisher duplicate-packet case.
    #[test]
    fn duplicate_quote_from_two_multicast_publishers_emitted_once() {
        let pub_a = Transport::Edge(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)));
        let pub_b = Transport::Edge(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 2)));
        let (tx, mut rx) = broadcast::channel(64);
        let mut a = Arbiter::new(tx, 8);
        a.emit(
            FeedMessage::Quote(quote(1000, 100.0, 101.0)),
            pub_a,
            TEST_CATEGORY,
        ); // A opens the tick -> emit
        a.emit(
            FeedMessage::Quote(quote(1000, 100.0, 101.0)),
            pub_b,
            TEST_CATEGORY,
        ); // B's mirror -> non-leader, dropped
        assert_eq!(drain_quotes(&mut rx), vec![(1000, 100.0)]);
    }

    /// Two identical trade packets (same `trade_id`) from the same publisher collapse to one emission
    /// via the windowed dedup, regardless of any other field.
    #[test]
    fn duplicate_trade_packet_from_same_source_emitted_once() {
        use crate::model::NormalizedTrade;
        let edge = Transport::Edge(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)));
        let trade = || {
            FeedMessage::Trade(NormalizedTrade {
                venue: "HYPERLIQUID".into(),
                source_name: "HYPERLIQUID".into(),
                source_id: 0,
                symbol: "BTC".into(),
                channel: 0,
                instrument_id: 0,
                category: "default".into(),
                price: 100.0,
                size: 1.0,
                aggressor_side: Side::Buy,
                trade_id: 42,
                cumulative_volume: 0.0,
                source_ts_ns: 1,
                recv_ts_ns: 0,
                kernel_rx_ts_ns: 0,
                ws_send_ts_ns: 0,
                wire: Default::default(),
            })
        };
        let (tx, mut rx) = broadcast::channel(64);
        let mut a = Arbiter::new(tx, 8);
        a.emit(trade(), edge, TEST_CATEGORY);
        a.emit(trade(), edge, TEST_CATEGORY); // identical duplicate -> dropped
        let mut ids = Vec::new();
        while let Ok(m) = rx.try_recv() {
            if let FeedMessage::Trade(t) = &*m {
                ids.push(t.trade_id);
            }
        }
        assert_eq!(ids, vec![42]);
    }

    /// A single implausibly-far-future quote (a bad/hostile public timestamp) must NOT advance the
    /// shared floor and wedge the symbol: it is dropped, and a later real edge quote still emits.
    /// (PR review finding: one bad public `time` would otherwise latch `high_water` years ahead and
    /// drop every real edge quote as stale until restart.)
    #[test]
    fn arbiter_future_timestamp_does_not_wedge_the_floor() {
        let edge = Transport::Edge(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)));
        let (tx, mut rx) = broadcast::channel(64);
        let mut a = Arbiter::new(tx, 8);
        let now = crate::model::now_ns();
        let bogus_future = now + 3_600_000_000_000; // 1h ahead -> rejected before touching the floor
        a.emit(
            FeedMessage::Quote(quote(bogus_future, 1.0, 2.0)),
            Transport::PublicWs,
            TEST_CATEGORY,
        );
        // The real edge quote (at ~now) is not stale relative to the floor and still emits.
        a.emit(
            FeedMessage::Quote(quote(now, 100.0, 101.0)),
            edge,
            TEST_CATEGORY,
        );
        assert_eq!(drain_quotes(&mut rx), vec![(now, 100.0)]);
    }

    /// `source_ts == 0` (the "not available" sentinel) bypasses the floor: it is emitted but never
    /// latched, so it can't pin `high_water` at 0 and drop later quotes / non-leaders forever.
    #[test]
    fn arbiter_zero_source_ts_bypasses_floor() {
        let edge = Transport::Edge(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)));
        let (tx, mut rx) = broadcast::channel(64);
        let mut a = Arbiter::new(tx, 8);
        a.emit(
            FeedMessage::Quote(quote(0, 100.0, 101.0)),
            edge,
            TEST_CATEGORY,
        ); // bypass -> emitted, floor untouched
        a.emit(
            FeedMessage::Quote(quote(0, 100.5, 101.0)),
            Transport::PublicWs,
            TEST_CATEGORY,
        ); // also bypass -> emitted
        a.emit(
            FeedMessage::Quote(quote(1000, 100.0, 101.0)),
            edge,
            TEST_CATEGORY,
        ); // real tick still emits
        assert_eq!(
            drain_quotes(&mut rx),
            vec![(0, 100.0), (0, 100.5), (1000, 100.0)]
        );
    }

    /// The canonical `QuoteId` collapses two `f64` encodings of the same economic price — the edge's
    /// `raw * 10^exp` and a parsed public float, which are not bit-identical — onto one identity, so
    /// a cross-transport copy dedups. (Raw `f64` bits would treat them as distinct.)
    #[test]
    fn quote_id_canonicalizes_equivalent_float_encodings() {
        let edge_px = 6788_f64 * 10f64.powi(-1); // 678.8 via raw*10^exp
        let parsed_px = 678.8_f64; // 678.8 parsed straight from JSON
        let a = QuoteId::of(&quote(1000, edge_px, 999.0));
        let b = QuoteId::of(&quote(1000, parsed_px, 999.0));
        assert_eq!(
            a, b,
            "same economic price must share one canonical identity"
        );
        // A genuinely different price is still distinct.
        assert_ne!(a, QuoteId::of(&quote(1000, 678.9, 999.0)));
    }

    /// End-to-end through `emit`: a cross-publisher quote contest must reach the lead-time histogram
    /// (attributed to the right `winner`/`loser` child) and bump the drop counter — not just return
    /// `Admit::Contest`. Keyed on a venue unique to this test so its metric children start at 0 and
    /// no parallel test touches them, so the absolute counts are assertable without `#[serial]`.
    #[test]
    fn arbiter_emit_records_quote_contest_into_lead_histogram() {
        let venue = "ArbiterQuoteContestMetricTest";
        let edge = Transport::Edge(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)));
        let mk = |source_ts: u64, recv: u64, bid: f64| {
            let mut q = quote(source_ts, bid, 101.0);
            q.venue = venue.into();
            q.recv_ts_ns = recv;
            FeedMessage::Quote(q)
        };
        let (tx, _rx) = broadcast::channel(64);
        let mut a = Arbiter::new(tx, 8);
        // Edge opens tick 1000 arriving at t=100; the public copy at the same tick arrives at t=150
        // -> contest, edge led the public copy by 50ns.
        a.emit(mk(1000, 100, 100.0), edge, TEST_CATEGORY);
        a.emit(mk(1000, 150, 100.5), Transport::PublicWs, TEST_CATEGORY);

        let m = metrics();
        let edge_beats_public = m
            .quote_lead_ns
            .with_label_values(&[venue, "edge", "public"]);
        assert_eq!(
            edge_beats_public.get_sample_count(),
            1,
            "the contest must reach the edge-vs-public histogram"
        );
        assert_eq!(
            edge_beats_public.get_sample_sum() as u64,
            50,
            "the observed lead is the arrival delta"
        );
        assert_eq!(
            m.quotes_dropped.with_label_values(&[venue]).get(),
            1,
            "the losing copy must also count as a drop"
        );
        // M1: the mirror-race child stays empty — this contest was edge-vs-public, not edge-vs-edge.
        assert_eq!(
            m.quote_lead_ns
                .with_label_values(&[venue, "edge", "edge"])
                .get_sample_count(),
            0
        );
    }

    /// The edge-vs-edge mirror race lands in its own histogram child (`winner=edge,loser=edge`),
    /// kept out of the headline `loser="public"` margin — the M1 fix.
    #[test]
    fn arbiter_emit_separates_edge_mirror_race_from_public_margin() {
        let venue = "ArbiterMirrorRaceMetricTest";
        let mirror_a = Transport::Edge(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)));
        let mirror_b = Transport::Edge(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 2)));
        let mk = |recv: u64, bid: f64| {
            let mut q = quote(1000, bid, 101.0);
            q.venue = venue.into();
            q.recv_ts_ns = recv;
            FeedMessage::Quote(q)
        };
        let (tx, _rx) = broadcast::channel(64);
        let mut a = Arbiter::new(tx, 8);
        a.emit(mk(100, 100.0), mirror_a, TEST_CATEGORY); // A opens the tick
        a.emit(mk(120, 100.0), mirror_b, TEST_CATEGORY); // B's mirror copy loses by 20ns

        let m = metrics();
        let mirror_race = m.quote_lead_ns.with_label_values(&[venue, "edge", "edge"]);
        assert_eq!(mirror_race.get_sample_count(), 1);
        assert_eq!(mirror_race.get_sample_sum() as u64, 20);
        // The edge-vs-public child is untouched: this was a mirror race.
        assert_eq!(
            m.quote_lead_ns
                .with_label_values(&[venue, "edge", "public"])
                .get_sample_count(),
            0
        );
    }

    /// End-to-end through `emit`: a cross-publisher trade contest reaches the trade lead-time histogram
    /// and the drop counter (the trade-side mirror of the quote test above).
    #[test]
    fn arbiter_emit_records_trade_contest_into_lead_histogram() {
        use crate::model::NormalizedTrade;
        let venue = "ArbiterTradeContestMetricTest";
        let edge = Transport::Edge(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)));
        let trade = |recv: u64| {
            FeedMessage::Trade(NormalizedTrade {
                venue: venue.into(),
                source_name: venue.into(),
                source_id: 0,
                symbol: "BTC".into(),
                channel: 0,
                instrument_id: 0,
                category: "default".into(),
                price: 100.0,
                size: 1.0,
                aggressor_side: Side::Buy,
                trade_id: 7,
                cumulative_volume: 0.0,
                source_ts_ns: 1,
                recv_ts_ns: recv,
                kernel_rx_ts_ns: 0,
                ws_send_ts_ns: 0,
                wire: Default::default(),
            })
        };
        let (tx, _rx) = broadcast::channel(64);
        let mut a = Arbiter::new(tx, 8);
        a.emit(trade(100), edge, TEST_CATEGORY); // edge delivers id 7 first at t=100
        a.emit(trade(175), Transport::PublicWs, TEST_CATEGORY); // public's copy loses by 75ns

        let m = metrics();
        let edge_beats_public = m
            .trade_lead_ns
            .with_label_values(&[venue, "edge", "public"]);
        assert_eq!(edge_beats_public.get_sample_count(), 1);
        assert_eq!(edge_beats_public.get_sample_sum() as u64, 75);
        assert_eq!(m.trades_dropped.with_label_values(&[venue]).get(), 1);
    }

    use crate::model::NormalizedDepth;

    fn depth(source_ts_ns: u64, bids: Vec<[f64; 2]>, asks: Vec<[f64; 2]>) -> NormalizedDepth {
        NormalizedDepth {
            venue: "HYPERLIQUID".into(),
            source_name: "HYPERLIQUID".into(),
            source_id: 0,
            symbol: "BTC".into(),
            bids,
            asks,
            source_ts_ns,
            recv_ts_ns: 0,
            kernel_rx_ts_ns: 0,
            ws_send_ts_ns: 0,
        }
    }

    /// Drain every emitted depth's `(source_ts, top bid px)` from a receiver (0.0 if no bid).
    fn drain_depths(rx: &mut broadcast::Receiver<std::sync::Arc<FeedMessage>>) -> Vec<(u64, f64)> {
        let mut out = Vec::new();
        while let Ok(m) = rx.try_recv() {
            if let FeedMessage::Depth(d) = &*m {
                out.push((d.source_ts_ns, d.bids.first().map(|l| l[0]).unwrap_or(0.0)));
            }
        }
        out
    }

    /// The two initial synced-but-empty depths two publishers emit at `source_ts == 0` (the empty
    /// book anchor) collapse to ONE. Unlike the quote branch, `source_ts == 0` is NOT bypassed: the
    /// leader's empty anchor is emitted and the non-leader's identical empty anchor is dropped, so the
    /// content-inclusive depth oracle never sees the duplicate `(0, [], [])`.
    #[test]
    fn arbiter_depth_empty_anchor_at_zero_collapses() {
        let pub_a = Transport::Edge(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)));
        let pub_b = Transport::Edge(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 2)));
        let (tx, mut rx) = broadcast::channel(64);
        let mut a = Arbiter::new(tx, 8);
        a.emit(
            FeedMessage::Depth(depth(0, vec![], vec![])),
            pub_a,
            TEST_CATEGORY,
        ); // A opens tick 0 -> emit
        a.emit(
            FeedMessage::Depth(depth(0, vec![], vec![])),
            pub_b,
            TEST_CATEGORY,
        ); // B's identical anchor -> dropped
           // A real later event re-advances the floor (no wedge from the latched 0 tick).
        a.emit(
            FeedMessage::Depth(depth(1000, vec![[100.0, 1.0]], vec![])),
            pub_b,
            TEST_CATEGORY,
        );
        assert_eq!(drain_depths(&mut rx), vec![(0, 0.0), (1000, 100.0)]);
    }

    /// Latch-to-leader for depth: the leader (first publisher to open a tick) emits; a non-leader
    /// publisher's depth at the same `source_ts` is dropped even when its book content differs
    /// (independent reconstructions can diverge at one event ts — the leader's book is served, the
    /// divergent copy is never both-emitted). A new tick re-latches.
    #[test]
    fn arbiter_depth_latches_to_leader_within_tick() {
        let pub_a = Transport::Edge(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)));
        let pub_b = Transport::Edge(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 2)));
        let (tx, mut rx) = broadcast::channel(64);
        let mut a = Arbiter::new(tx, 8);
        a.emit(
            FeedMessage::Depth(depth(1000, vec![[100.0, 1.0]], vec![])),
            pub_a,
            TEST_CATEGORY,
        ); // A leads tick 1000
        a.emit(
            FeedMessage::Depth(depth(1000, vec![[100.0, 1.0]], vec![])),
            pub_b,
            TEST_CATEGORY,
        ); // B mirror -> dropped
        a.emit(
            FeedMessage::Depth(depth(1000, vec![[99.0, 1.0]], vec![])),
            pub_b,
            TEST_CATEGORY,
        ); // B divergent same tick -> still dropped (non-leader)
        a.emit(
            FeedMessage::Depth(depth(1000, vec![[101.0, 1.0]], vec![])),
            pub_a,
            TEST_CATEGORY,
        ); // A's own new content same tick -> kept
        a.emit(
            FeedMessage::Depth(depth(1001, vec![[102.0, 1.0]], vec![])),
            pub_b,
            TEST_CATEGORY,
        ); // B opens the next tick -> leads, kept
        assert_eq!(
            drain_depths(&mut rx),
            vec![(1000, 100.0), (1000, 101.0), (1001, 102.0)]
        );
    }

    /// The quote floor's rule holds for depth: the leader's A, B, A at one event timestamp is the book
    /// returning to A, and only a consecutive repeat is dropped.
    #[test]
    fn arbiter_depth_emits_the_leaders_return_to_an_earlier_state() {
        let edge = Transport::Edge(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)));
        let (tx, mut rx) = broadcast::channel(64);
        let mut a = Arbiter::new(tx, 8);
        for bid in [100.0, 101.0, 100.0, 100.0] {
            a.emit(
                FeedMessage::Depth(depth(1000, vec![[bid, 1.0]], vec![])),
                edge,
                TEST_CATEGORY,
            );
        }
        assert_eq!(
            drain_depths(&mut rx),
            vec![(1000, 100.0), (1000, 101.0), (1000, 100.0)]
        );
    }

    /// A strictly-older depth tick is stale and dropped for any publisher (the floor's `source_ts`
    /// never goes backwards on the wire).
    #[test]
    fn arbiter_depth_stale_tick_dropped() {
        let pub_a = Transport::Edge(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)));
        let pub_b = Transport::Edge(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 2)));
        let (tx, mut rx) = broadcast::channel(64);
        let mut a = Arbiter::new(tx, 8);
        a.emit(
            FeedMessage::Depth(depth(2000, vec![[100.0, 1.0]], vec![])),
            pub_a,
            TEST_CATEGORY,
        );
        a.emit(
            FeedMessage::Depth(depth(1999, vec![[99.0, 1.0]], vec![])),
            pub_b,
            TEST_CATEGORY,
        ); // older tick -> stale, dropped
        assert_eq!(drain_depths(&mut rx), vec![(2000, 100.0)]);
    }

    /// A single implausibly-far-future depth (a forged/hostile source_ts) must NOT advance the floor
    /// and wedge the symbol: it is rejected, and a later real depth still emits.
    #[test]
    fn arbiter_depth_future_timestamp_does_not_wedge_the_floor() {
        let edge = Transport::Edge(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)));
        let (tx, mut rx) = broadcast::channel(64);
        let mut a = Arbiter::new(tx, 8);
        let now = crate::model::now_ns();
        a.emit(
            FeedMessage::Depth(depth(now + 3_600_000_000_000, vec![[1.0, 1.0]], vec![])),
            edge,
            TEST_CATEGORY,
        ); // 1h ahead -> rejected
        a.emit(
            FeedMessage::Depth(depth(now, vec![[100.0, 1.0]], vec![])),
            edge,
            TEST_CATEGORY,
        );
        assert_eq!(drain_depths(&mut rx), vec![(now, 100.0)]);
    }

    /// End-to-end through `emit`: a cross-publisher depth contest reaches the depth lead-time
    /// histogram and the drop counter (the depth mirror of the quote/trade contest tests). Keyed on a
    /// venue unique to this test so its metric children start at 0 without `#[serial]`.
    #[test]
    fn arbiter_emit_records_depth_contest_into_lead_histogram() {
        let venue = "ArbiterDepthContestMetricTest";
        let pub_a = Transport::Edge(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)));
        let pub_b = Transport::Edge(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 2)));
        let mk = |recv: u64, bid: f64| {
            let mut d = depth(1000, vec![[bid, 1.0]], vec![]);
            d.venue = venue.into();
            d.recv_ts_ns = recv;
            FeedMessage::Depth(d)
        };
        let (tx, _rx) = broadcast::channel(64);
        let mut a = Arbiter::new(tx, 8);
        // A opens tick 1000 at t=200; B's copy of the same tick arrives at t=290 -> contest, A led 90.
        a.emit(mk(200, 100.0), pub_a, TEST_CATEGORY);
        a.emit(mk(290, 100.5), pub_b, TEST_CATEGORY);

        let m = metrics();
        let a_beats_b = m.depth_lead_ns.with_label_values(&[venue, "edge", "edge"]);
        assert_eq!(a_beats_b.get_sample_count(), 1);
        assert_eq!(a_beats_b.get_sample_sum() as u64, 90);
        // The drop is attributed to the losing publisher's class (here the losing mirror is also
        // "edge") — who is *losing* the book race, the counterpart of depth_admitted's winner.
        assert_eq!(m.depth_dropped.with_label_values(&[venue, "edge"]).get(), 1);
    }

    /// The WS-replay map records the LEADER's admitted book, never a dropped non-leader's divergent
    /// copy. Pins the review fix: the replay snapshot must match what was broadcast, so a client
    /// connecting partway through never bootstraps from a book that never crossed the floor.
    #[test]
    fn arbiter_depth_replay_records_leader_not_dropped_nonleader() {
        let pub_a = Transport::Edge(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)));
        let pub_b = Transport::Edge(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 2)));
        let (tx, _rx) = broadcast::channel(64);
        let replay: DepthSnapshot = Arc::new(Mutex::new(HashMap::new()));
        let mut a = Arbiter::new(tx, 8);
        a.set_depth_replay(replay.clone());
        a.emit(
            FeedMessage::Depth(depth(1000, vec![[100.0, 1.0]], vec![])),
            pub_a,
            TEST_CATEGORY,
        ); // A leads tick 1000 -> admitted, recorded
        a.emit(
            FeedMessage::Depth(depth(1000, vec![[99.0, 2.0]], vec![])),
            pub_b,
            TEST_CATEGORY,
        ); // B's divergent copy at same tick -> dropped, must NOT overwrite replay
        let map = model::lock(&replay);
        let entry = map
            .get(&(SourceKey::new(0, "HYPERLIQUID".into()), "BTC".into()))
            .expect("leader depth recorded in replay map");
        assert_eq!(
            entry.bids,
            vec![[100.0, 1.0]],
            "replay map must hold the leader's book, not the dropped non-leader's"
        );
    }

    /// A reset for one ID leaves a sibling under the same name alone: the sibling's repeat is still
    /// dropped after the other ID's floor is cleared.
    #[test]
    fn resetting_one_ids_depth_floor_leaves_the_sibling_intact() {
        let edge = Transport::Edge(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)));
        let (tx, mut rx) = broadcast::channel(64);
        let replay: DepthSnapshot = Arc::new(Mutex::new(HashMap::new()));
        let mut a = Arbiter::new(tx, 8);
        a.set_depth_replay(replay.clone());
        let mk = |id: u16| {
            let mut d = depth(1000, vec![[100.0, 1.0]], vec![[101.0, 1.0]]);
            d.source_id = id;
            d.venue = "SHARED".into();
            d.source_name = "SHARED".into();
            FeedMessage::Depth(d)
        };
        a.emit(mk(1), edge, TEST_CATEGORY);
        a.emit(mk(7), edge, TEST_CATEGORY);
        while rx.try_recv().is_ok() {}
        a.reset_depth_floor_for_symbol(&SourceKey::new(1, "SHARED".into()), "BTC", "test");
        {
            let map = model::lock(&replay);
            let key = |id: u16| (SourceKey::new(id, "SHARED".into()), Arc::from("BTC"));
            assert!(
                !map.contains_key(&key(1)),
                "the reset ID's replay entry is purged"
            );
            assert!(
                map.contains_key(&key(7)),
                "the sibling's replay entry survives"
            );
        }
        a.emit(mk(1), edge, TEST_CATEGORY);
        a.emit(mk(7), edge, TEST_CATEGORY);
        let mut ids = Vec::new();
        while let Ok(m) = rx.try_recv() {
            if let FeedMessage::Depth(d) = &*m {
                ids.push(d.source_id);
            }
        }
        assert_eq!(ids, vec![1]);
    }

    /// Releasing an ID purges its state only once no path still serves it; a peer whose receiver
    /// exits stops holding it.
    #[test]
    fn a_released_id_is_purged_once_no_path_serves_it() {
        let (a_path, b_path) = (
            Transport::Edge(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1))),
            Transport::Edge(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 2))),
        );
        let (tx, _rx) = broadcast::channel(64);
        let replay: DepthSnapshot = Arc::new(Mutex::new(HashMap::new()));
        let mut a = Arbiter::new(tx, 8);
        a.set_depth_replay(replay.clone());
        let mut d = depth(1000, vec![[100.0, 1.0]], vec![]);
        d.source_id = 1;
        d.venue = "SHARED".into();
        d.source_name = "SHARED".into();
        a.emit(FeedMessage::Depth(d), a_path, TEST_CATEGORY);
        let market: MarketKey = (
            SourceKey::new(1, "SHARED".into()),
            TEST_CATEGORY.into(),
            0,
            0,
        );
        let entry = (SourceKey::new(1, "SHARED".into()), Arc::<str>::from("BTC"));
        a.note_source_path(&market, a_path);
        a.note_source_path(&market, b_path);

        a.release_source_market(&market, Some("BTC"), a_path);
        assert!(
            model::lock(&replay).contains_key(&entry),
            "the peer still serves it"
        );
        a.release_source_market(&market, Some("BTC"), b_path);
        assert!(
            !model::lock(&replay).contains_key(&entry),
            "no path serves it any more"
        );
    }

    /// A release that waited on a peer is carried out when that peer's receiver exits, and takes
    /// the old ID's catalog entry with it. A peer leaving a market nobody released purges nothing.
    #[test]
    fn a_waiting_release_is_purged_when_the_last_path_exits() {
        let (a_path, b_path) = (
            Transport::Edge(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1))),
            Transport::Edge(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 2))),
        );
        let (tx, _rx) = broadcast::channel(64);
        let replay: DepthSnapshot = Arc::new(Mutex::new(HashMap::new()));
        let catalog: InstrumentSnapshot = Arc::new(Mutex::new(HashMap::new()));
        let mut a = Arbiter::new(tx, 8);
        a.set_depth_replay(replay.clone());
        a.set_instrument_catalog(catalog.clone());
        let source = SourceKey::new(1, "SHARED".into());
        let entry = (source.clone(), Arc::<str>::from("BTC"));
        let market = |iid: u32| -> MarketKey { (source.clone(), TEST_CATEGORY.into(), 0, iid) };
        for iid in [0, 1] {
            let mut d = depth(1000, vec![[100.0, 1.0]], vec![]);
            d.source_id = 1;
            d.venue = "SHARED".into();
            d.source_name = "SHARED".into();
            a.emit(FeedMessage::Depth(d), a_path, TEST_CATEGORY);
            model::lock(&catalog).insert(
                market(iid),
                crate::model::NormalizedInstrument {
                    symbol_verdict: crate::symbol::SymbolVerdict::Unchecked,
                    venue: "SHARED".into(),
                    source_name: "SHARED".into(),
                    source_id: 1,
                    symbol: "BTC".into(),
                    channel: 0,
                    instrument_id: iid,
                    category: TEST_CATEGORY.into(),
                    price_exponent: -2,
                    qty_exponent: -2,
                    tick_size: 1,
                    asset_class: 0,
                },
            );
            a.note_source_path(&market(iid), a_path);
            a.note_source_path(&market(iid), b_path);
        }

        a.release_source_market(&market(0), Some("BTC"), a_path);
        assert!(
            model::lock(&catalog).contains_key(&market(0)),
            "the peer still serves it"
        );
        a.forget_publisher_books(TEST_CATEGORY, b_path);
        assert!(
            !model::lock(&catalog).contains_key(&market(0)),
            "the released market's definition goes with the last path"
        );
        assert!(!model::lock(&replay).contains_key(&entry), "and its depth");
        assert!(
            model::lock(&catalog).contains_key(&market(1)),
            "a market nobody released is left alone"
        );
    }

    /// The floor resets purge the matching WS-replay entries: a client connecting across a
    /// session boundary must not be replayed the ended session's final book — and for an
    /// instrument the new session never re-lists, nothing else would ever remove the entry. The
    /// reset purges exactly its key.
    #[test]
    fn arbiter_depth_floor_reset_purges_replay_entries() {
        let edge = Transport::Edge(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)));
        let mk = |venue: &str, symbol: &str| {
            let mut d = depth(1000, vec![[100.0, 1.0]], vec![]);
            d.venue = venue.into();
            d.symbol = symbol.into();
            FeedMessage::Depth(d)
        };
        let key =
            |venue: &str, symbol: &str| -> (SourceKey, Arc<str>) { (venue.into(), symbol.into()) };
        let (tx, _rx) = broadcast::channel(64);
        let replay: DepthSnapshot = Arc::new(Mutex::new(HashMap::new()));
        let mut a = Arbiter::new(tx, 8);
        a.set_depth_replay(replay.clone());
        a.emit(mk("VenueA", "BTC"), edge, TEST_CATEGORY);
        a.emit(mk("VenueA", "ETH"), edge, TEST_CATEGORY);
        a.emit(mk("VenueB", "BTC"), edge, TEST_CATEGORY);
        assert_eq!(model::lock(&replay).len(), 3);

        a.reset_depth_floor_for_symbol(&SourceKey::unassigned("VenueA"), "BTC", "instrument_reset");
        {
            let map = model::lock(&replay);
            assert!(!map.contains_key(&key("VenueA", "BTC")), "reset key purged");
            assert!(
                map.contains_key(&key("VenueA", "ETH")),
                "sibling symbol kept"
            );
            assert!(map.contains_key(&key("VenueB", "BTC")), "other venue kept");
        }
    }

    /// The session-reset escape hatch: a venue that restarts its event clock below the latched
    /// high-water would have every later depth dropped as stale forever; clearing the latched floor
    /// entry (what the MBO processor does on `EndOfSession`) re-opens the tick so the lower
    /// `source_ts` is admitted. Also pins the cleared-entry count reaching
    /// `dz_depth_floor_resets_total{venue, reason}` (venue unique to this test).
    #[test]
    fn arbiter_depth_session_reset_readmits_lower_tick() {
        let venue = "ArbiterDepthSessionResetTest";
        let edge = Transport::Edge(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)));
        let mk = |ts: u64, bid: f64| {
            let mut d = depth(ts, vec![[bid, 1.0]], vec![]);
            d.venue = venue.into();
            FeedMessage::Depth(d)
        };
        let (tx, mut rx) = broadcast::channel(64);
        let mut a = Arbiter::new(tx, 8);
        a.emit(mk(5000, 100.0), edge, TEST_CATEGORY); // latches high_water at 5000
        a.emit(mk(100, 99.0), edge, TEST_CATEGORY); // post-restart lower tick -> stale, dropped (the wedge)
        a.reset_depth_floor_for_symbol(&SourceKey::unassigned(venue), "BTC", "end_of_session");
        a.emit(mk(100, 99.0), edge, TEST_CATEGORY); // floor cleared -> re-opens the tick, admitted
        let ts: Vec<u64> = {
            let mut out = Vec::new();
            while let Ok(m) = rx.try_recv() {
                if let FeedMessage::Depth(d) = &*m {
                    out.push(d.source_ts_ns);
                }
            }
            out
        };
        assert_eq!(ts, vec![5000, 100]);
        assert_eq!(
            metrics()
                .depth_floor_resets
                .with_label_values(&[venue, "end_of_session"])
                .get(),
            1,
            "one latched entry was cleared"
        );
    }

    /// A floor reset touches only its own source's entry: another source's latched floor still drops
    /// its stale ticks.
    #[test]
    fn arbiter_depth_session_reset_is_source_scoped() {
        let edge = Transport::Edge(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)));
        let mk = |venue: &str, ts: u64| {
            let mut d = depth(ts, vec![[100.0, 1.0]], vec![]);
            d.venue = venue.into();
            FeedMessage::Depth(d)
        };
        let (tx, mut rx) = broadcast::channel(64);
        let mut a = Arbiter::new(tx, 8);
        a.emit(mk("VenueA", 5000), edge, TEST_CATEGORY);
        a.emit(mk("VenueB", 5000), edge, TEST_CATEGORY);
        a.reset_depth_floor_for_symbol(&SourceKey::unassigned("VenueA"), "BTC", "end_of_session");
        a.emit(mk("VenueA", 100), edge, TEST_CATEGORY); // cleared -> admitted
        a.emit(mk("VenueB", 100), edge, TEST_CATEGORY); // untouched -> still stale, dropped
        let seen: Vec<(String, u64)> = {
            let mut out = Vec::new();
            while let Ok(m) = rx.try_recv() {
                if let FeedMessage::Depth(d) = &*m {
                    out.push((d.venue.to_string(), d.source_ts_ns));
                }
            }
            out
        };
        assert_eq!(
            seen,
            vec![
                ("VenueA".to_string(), 5000),
                ("VenueB".to_string(), 5000),
                ("VenueA".to_string(), 100),
            ]
        );
    }

    /// The per-symbol reset (what the MBO processor does on `InstrumentReset`) clears only that
    /// `(source, symbol)` entry: the resetting instrument's lower tick is re-admitted while a
    /// sibling symbol's floor stays latched.
    #[test]
    fn arbiter_depth_symbol_reset_clears_only_that_symbol() {
        let edge = Transport::Edge(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)));
        let mk = |symbol: &str, ts: u64| {
            let mut d = depth(ts, vec![[100.0, 1.0]], vec![]);
            d.symbol = symbol.into();
            FeedMessage::Depth(d)
        };
        let (tx, mut rx) = broadcast::channel(64);
        let mut a = Arbiter::new(tx, 8);
        a.emit(mk("BTC", 5000), edge, TEST_CATEGORY);
        a.emit(mk("ETH", 5000), edge, TEST_CATEGORY);
        a.reset_depth_floor_for_symbol(
            &SourceKey::unassigned("HYPERLIQUID"),
            "BTC",
            "instrument_reset",
        );
        a.emit(mk("BTC", 100), edge, TEST_CATEGORY); // cleared -> admitted
        a.emit(mk("ETH", 100), edge, TEST_CATEGORY); // untouched -> still stale, dropped
        let seen: Vec<(String, u64)> = {
            let mut out = Vec::new();
            while let Ok(m) = rx.try_recv() {
                if let FeedMessage::Depth(d) = &*m {
                    out.push((d.symbol.to_string(), d.source_ts_ns));
                }
            }
            out
        };
        assert_eq!(
            seen,
            vec![
                ("BTC".to_string(), 5000),
                ("ETH".to_string(), 5000),
                ("BTC".to_string(), 100),
            ]
        );
    }

    /// The canonical fixed-point is `i128`: with `i64`, any qty above ~9.2e10 saturated the
    /// float→int cast to `i64::MAX`, so two genuinely distinct huge quantities collapsed to one
    /// identity and the second was wrongly deduped (issue #66 item 2).
    #[test]
    fn depth_id_distinguishes_quantities_beyond_i64_saturation() {
        let a = DepthId::of(&depth(1000, vec![[100.0, 1.0e11]], vec![]));
        let b = DepthId::of(&depth(1000, vec![[100.0, 2.0e11]], vec![]));
        assert_ne!(a, b, "distinct huge quantities must not collapse");
        // And equal content still shares one identity.
        assert_eq!(a, DepthId::of(&depth(1000, vec![[100.0, 1.0e11]], vec![])));
    }

    /// Same guard for `QuoteId` (it shares the canonicalization convention).
    #[test]
    fn quote_id_distinguishes_sizes_beyond_i64_saturation() {
        let mut qa = quote(1000, 100.0, 101.0);
        qa.bid_size = 1.0e11;
        let mut qb = qa.clone();
        qb.bid_size = 2.0e11;
        assert_ne!(QuoteId::of(&qa), QuoteId::of(&qb));
    }

    /// The floor reports whether an emitted sample *opened* its `source_ts` tick — the
    /// once-per-tick first-delivery signal the tick-won counters publish. The leader's later
    /// in-tick contents emit without re-opening, and a follower's copy never opens a tick it lost.
    #[test]
    fn floor_reports_tick_open_once_per_tick() {
        let (a, b) = (1u8, 2u8);
        let mut f: StalenessFloor<&str, u8, u8> = StalenessFloor::default();
        assert_eq!(
            f.admit("BTC", 1000, 5, a, 0),
            Admit::Emitted { opened_tick: true } // first sample opens the tick
        );
        assert_eq!(
            f.admit("BTC", 1000, 4, a, 10),
            Admit::Emitted { opened_tick: false } // leader's in-tick content: same tick, no open
        );
        assert_eq!(
            f.admit("BTC", 1000, 9, b, 20),
            Admit::Contest {
                winner: a,
                lead_ns: 20
            } // follower never opens a lost tick
        );
        assert_eq!(
            f.admit("BTC", 2000, 9, b, 30),
            Admit::Emitted { opened_tick: true } // next tick: first delivery wins it
        );
    }

    /// The windowed dedup has no tick concept: every first-seen identity is its own open (each
    /// admitted trade IS that event's first delivery), pinned so the shared `Admit` shape is
    /// deliberate.
    #[test]
    fn window_first_seen_is_always_an_open() {
        let mut d: WindowedDedup<&str, u64, u8> = WindowedDedup::new(8);
        assert_eq!(
            d.admit("BTC", 1, 1, 0),
            Admit::Emitted { opened_tick: true }
        );
        assert_eq!(
            d.admit("BTC", 2, 1, 0),
            Admit::Emitted { opened_tick: true }
        );
    }

    fn quote_at(venue: &str, source_ts_ns: u64, bid: f64) -> NormalizedQuote {
        NormalizedQuote {
            venue: venue.into(),
            ..quote(source_ts_ns, bid, bid + 1.0)
        }
    }

    /// Tick-won attribution (`dz_quote_ticks_won_total`): every quote tick counts exactly once,
    /// for the publisher class whose copy arrived first. A mirror's copy and the leader's in-tick
    /// contents don't re-count; a tick the public feed never delivers is still an edge win (the
    /// walkover); a tick the public opens is a public win; the `source_ts == 0` sentinel bypasses
    /// the floor and counts nothing. Venue is unique to this test — the metrics registry is
    /// process-global (see `metrics()` docs).
    #[test]
    fn quote_tick_wins_count_once_per_tick_by_class() {
        let venue = "TickWonQuotes";
        let edge_a = Transport::Edge(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)));
        let edge_b = Transport::Edge(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 2)));
        let (tx, _rx) = broadcast::channel(64);
        let mut a = Arbiter::new(tx, 8);
        a.emit(
            FeedMessage::Quote(quote_at(venue, 1000, 100.0)),
            edge_a,
            TEST_CATEGORY,
        ); // edge opens tick 1000
        a.emit(
            FeedMessage::Quote(quote_at(venue, 1000, 100.5)),
            edge_a,
            TEST_CATEGORY,
        ); // in-tick content: no re-count
        a.emit(
            FeedMessage::Quote(quote_at(venue, 1000, 100.0)),
            edge_b,
            TEST_CATEGORY,
        ); // mirror copy: no count
        a.emit(
            FeedMessage::Quote(quote_at(venue, 1000, 100.0)),
            Transport::PublicWs,
            TEST_CATEGORY,
        ); // late public copy: no count
        a.emit(
            FeedMessage::Quote(quote_at(venue, 2000, 101.0)),
            Transport::PublicWs,
            TEST_CATEGORY,
        ); // public opens tick 2000
        a.emit(
            FeedMessage::Quote(quote_at(venue, 3000, 102.0)),
            edge_a,
            TEST_CATEGORY,
        ); // walkover tick 3000
        a.emit(
            FeedMessage::Quote(quote_at(venue, 0, 99.0)),
            edge_a,
            TEST_CATEGORY,
        ); // sentinel: bypass, no count
        let m = crate::metrics::metrics();
        assert_eq!(
            m.quote_ticks_won.with_label_values(&[venue, "edge"]).get(),
            2
        );
        assert_eq!(
            m.quote_ticks_won
                .with_label_values(&[venue, "public"])
                .get(),
            1
        );
    }

    /// `/v1/race`'s `won` is the ticks-won and trades-admitted rule restricted to a raced symbol while
    /// its subscription is live: fed the same messages, the board and the metrics agree.
    #[test]
    fn race_won_matches_the_metrics_on_a_live_raced_symbol() {
        use crate::ingest::race::{Kind, SubState, EDGE, PUBLIC};
        let venue = "RaceWon";
        let edge_a = Transport::Edge(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)));
        let edge_b = Transport::Edge(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 2)));
        let public = Transport::PublicWs;
        let (tx, _rx) = broadcast::channel(64);
        let mut a = Arbiter::new(tx, 8);
        a.race_board()
            .register(0, venue, [("BTC", Kind::Quotes), ("BTC", Kind::Trades)]);
        let q = |symbol: &str, ts: u64, recv_ts_ns: u64| {
            FeedMessage::Quote(NormalizedQuote {
                symbol: symbol.into(),
                recv_ts_ns,
                ..quote_at(venue, ts, 100.0 + recv_ts_ns as f64)
            })
        };
        let t = |trade_id: u64, recv_ts_ns: u64| {
            FeedMessage::Trade(NormalizedTrade {
                venue: venue.into(),
                symbol: "BTC".into(),
                recv_ts_ns,
                ..trade(trade_id)
            })
        };
        let m = crate::metrics::metrics();
        let metric = |vec: &prometheus::IntCounterVec| {
            [EDGE, PUBLIC].map(|side| {
                vec.with_label_values(&[venue, ["edge", "public"][side]])
                    .get()
            })
        };

        a.emit(q("BTC", 500, 50), edge_a, TEST_CATEGORY); // before the subscription is live
        for kind in Kind::ALL {
            a.race_board().set_state(0, "BTC", kind, SubState::Live);
        }
        let (ticks0, trades0) = (metric(&m.quote_ticks_won), metric(&m.trades_admitted));
        for (msg, from) in [
            (q("BTC", 1_000, 100), edge_a),   // opens 1000
            (q("BTC", 1_000, 101), edge_a),   // in-tick content
            (q("BTC", 1_000, 102), edge_b),   // mirror
            (q("BTC", 1_000, 5_100), public), // late public copy: edge led by 5,000
            (q("BTC", 2_000, 200), public),   // public opens 2000
            (q("BTC", 2_000, 300), edge_a),   // public led by 100
            (q("BTC", 3_000, 400), edge_a),   // walkover
            (t(7, 100), edge_a),
            (t(7, 250), public), // edge led by 150
            (t(8, 300), public),
        ] {
            a.emit(msg, from, TEST_CATEGORY);
        }
        let delta = |now: [u64; 2], then: [u64; 2]| [now[0] - then[0], now[1] - then[1]];
        let (ticks, trades_admitted) = (
            delta(metric(&m.quote_ticks_won), ticks0),
            delta(metric(&m.trades_admitted), trades0),
        );
        a.emit(q("ETH", 4_000, 500), edge_a, TEST_CATEGORY); // not raced

        let snap = a.race_board().snapshot();
        let quotes = snap.venues[0].total(Kind::Quotes).unwrap();
        let trades = snap.venues[0].total(Kind::Trades).unwrap();
        assert_eq!(quotes.won, [2, 1]);
        assert_eq!(quotes.won, ticks);
        assert_eq!(trades.won, [1, 1]);
        assert_eq!(trades.won, trades_admitted);
        let p50 = |f: &crate::ingest::race::Figures, side: usize| f.lead[side].quantile(0.5);
        assert!(p50(&quotes, EDGE).is_some_and(|ns| (4_500..5_500).contains(&ns)));
        assert!(p50(&quotes, PUBLIC).is_some_and(|ns| (90..110).contains(&ns)));
        assert!(p50(&trades, EDGE).is_some_and(|ns| (135..165).contains(&ns)));
    }

    /// The depth mirror (`dz_depth_ticks_won_total`): same once-per-tick attribution on the depth
    /// floor, including the `source_ts == 0` empty-anchor tick (a real tick for depth — no
    /// sentinel bypass), counted once for the class that anchored first.
    #[test]
    fn depth_tick_wins_count_once_per_tick_by_class() {
        let venue = "TickWonDepth";
        let depth_at = |source_ts_ns: u64, bids: Vec<[f64; 2]>| NormalizedDepth {
            venue: venue.into(),
            ..depth(source_ts_ns, bids, vec![])
        };
        let edge_a = Transport::Edge(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)));
        let edge_b = Transport::Edge(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 2)));
        let (tx, _rx) = broadcast::channel(64);
        let mut a = Arbiter::new(tx, 8);
        a.emit(
            FeedMessage::Depth(depth_at(0, vec![])),
            edge_a,
            TEST_CATEGORY,
        ); // A's empty anchor opens tick 0
        a.emit(
            FeedMessage::Depth(depth_at(0, vec![])),
            edge_b,
            TEST_CATEGORY,
        ); // B's identical anchor: no re-count
        a.emit(
            FeedMessage::Depth(depth_at(1000, vec![[100.0, 1.0]])),
            edge_b,
            TEST_CATEGORY,
        ); // B opens tick 1000
        a.emit(
            FeedMessage::Depth(depth_at(2000, vec![[100.0, 2.0]])),
            Transport::PublicWs,
            TEST_CATEGORY,
        ); // public opens tick 2000
        let m = crate::metrics::metrics();
        assert_eq!(
            m.depth_ticks_won.with_label_values(&[venue, "edge"]).get(),
            2
        );
        assert_eq!(
            m.depth_ticks_won
                .with_label_values(&[venue, "public"])
                .get(),
            1
        );
    }

    /// Pins the hand-computed `pub_idx(winner) * 2 + pub_idx(loser)` offset (used to index the
    /// `quote_lead`/`trade_lead` `[Histogram; 4]` arrays on the emit path) to the exact
    /// `(winner, loser)` label pair `VenueMetrics::new` builds each slot from. A wrong offset would
    /// silently mislabel a contest metric, so the two orderings must stay locked together here.
    #[test]
    fn lead_histogram_offset_maps_to_expected_label_pair() {
        // Mirrors the label order the `lead` closure in `VenueMetrics::new` constructs the array in.
        let expected = [
            ("edge", "edge"),
            ("edge", "public"),
            ("public", "edge"),
            ("public", "public"),
        ];
        let edge = Transport::Edge(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)));
        let public = Transport::PublicWs;
        let label = |p: Transport| match p {
            Transport::Edge(_) => "edge",
            Transport::PublicWs => "public",
        };
        for winner in [edge, public] {
            for loser in [edge, public] {
                let idx = pub_idx(winner) * 2 + pub_idx(loser);
                assert_eq!(
                    expected[idx],
                    (label(winner), label(loser)),
                    "offset {idx} mislabels winner={:?} loser={:?}",
                    label(winner),
                    label(loser),
                );
            }
        }
    }

    /// The dedup key is the identity triple, so an `instrument_id` per symbol is what the test
    /// venue's publisher would send — two symbols sharing an id would legitimately collapse.
    fn instrument(
        instrument_id: u32,
        symbol: &str,
        price_exponent: i8,
        qty_exponent: i8,
    ) -> FeedMessage {
        FeedMessage::Instrument(crate::model::NormalizedInstrument {
            symbol_verdict: crate::symbol::SymbolVerdict::Unchecked,
            tick_size: 0,
            asset_class: 0,
            venue: "HYPERLIQUID".into(),
            source_name: "HYPERLIQUID".into(),
            source_id: 0,
            symbol: symbol.into(),
            channel: 0,
            instrument_id,
            category: "default".into(),
            price_exponent,
            qty_exponent,
        })
    }

    fn drain_instruments(
        rx: &mut broadcast::Receiver<std::sync::Arc<FeedMessage>>,
    ) -> Vec<(String, i8, i8)> {
        let mut out = Vec::new();
        while let Ok(m) = rx.try_recv() {
            if let FeedMessage::Instrument(i) = &*m {
                out.push((i.symbol.to_string(), i.price_exponent, i.qty_exponent));
            }
        }
        out
    }

    /// Mirrored publishers republish identical definitions every refdata burst. Within one
    /// re-announce interval only the burst's first copy reaches the wire; a genuine exponent change
    /// re-emits at once.
    #[test]
    fn arbiter_collapses_duplicate_instrument_definitions() {
        let edge = Transport::Edge(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)));
        let peer = Transport::Edge(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 2)));
        let (tx, mut rx) = broadcast::channel(64);
        let mut a = Arbiter::new(tx, 8);
        a.emit(instrument(1, "BTC", -2, -4), edge, TEST_CATEGORY);
        a.emit(instrument(1, "BTC", -2, -4), edge, TEST_CATEGORY); // same publisher's next burst -> dropped
        a.emit(instrument(1, "BTC", -2, -4), peer, TEST_CATEGORY); // mirror's copy -> dropped
        a.emit(instrument(2, "ETH", -2, -4), edge, TEST_CATEGORY); // different symbol -> kept
        a.emit(instrument(1, "BTC", -3, -4), peer, TEST_CATEGORY); // real precision change -> kept
        a.emit(instrument(1, "BTC", -3, -4), edge, TEST_CATEGORY); // ...then deduped at the new content
        assert_eq!(
            drain_instruments(&mut rx),
            vec![
                ("BTC".to_string(), -2, -4),
                ("ETH".to_string(), -2, -4),
                ("BTC".to_string(), -3, -4),
            ]
        );
    }

    /// The collapse is a rate limit, not a once-per-process latch: after the re-announce interval
    /// the same unchanged content goes out again. That periodic burst is the only thing that heals
    /// an established WS client which lost an `instrument` to drop-oldest backpressure — the
    /// `InstrumentSnapshot` replay only covers clients at connect time.
    #[test]
    fn arbiter_reannounces_unchanged_instrument_after_the_interval() {
        let edge = Transport::Edge(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)));
        let (tx, mut rx) = broadcast::channel(64);
        let mut a = Arbiter::new(tx, 8);
        a.emit(instrument(1, "BTC", -2, -4), edge, TEST_CATEGORY);
        a.emit(instrument(1, "BTC", -2, -4), edge, TEST_CATEGORY); // inside the interval -> collapsed
        assert_eq!(drain_instruments(&mut rx).len(), 1);

        // Backdate the last-broadcast stamp past the interval rather than sleeping 30s.
        for (_, last) in a.instrument_defs.values_mut() {
            *last = last.saturating_sub(INSTRUMENT_REANNOUNCE_NS);
        }
        a.emit(instrument(1, "BTC", -2, -4), edge, TEST_CATEGORY);
        assert_eq!(
            drain_instruments(&mut rx),
            vec![("BTC".to_string(), -2, -4)],
            "unchanged content must be re-announced once the interval elapses"
        );
        // ...and the clock restarts, so the next mirror copy collapses again.
        a.emit(instrument(1, "BTC", -2, -4), edge, TEST_CATEGORY);
        assert!(drain_instruments(&mut rx).is_empty());
    }

    // ---- the `book` authority gate ----

    use crate::model::{BookAction, BookChange, BookSide, NormalizedBook};
    use std::collections::BTreeMap;

    const BOOK_CHANNEL: u8 = 2;
    const BOOK_INSTRUMENT: u32 = 41;

    /// The arbitration scope every book test runs in: one venue, one instrument universe.
    fn bscope(venue: &str) -> ScopeKey {
        (SourceKey::unassigned(venue), TEST_CATEGORY.into())
    }

    /// The authority's key for `(venue, TEST_CATEGORY, BOOK_CHANNEL, instrument)` — what the gate
    /// itself builds for a batch `book()` produces.
    fn mkey(venue: &str, instrument_id: u32) -> MarketKey {
        (
            SourceKey::unassigned(venue),
            TEST_CATEGORY.into(),
            BOOK_CHANNEL,
            instrument_id,
        )
    }

    fn path(n: u8) -> Transport {
        Transport::Edge(IpAddr::V4(Ipv4Addr::new(10, 0, 0, n)))
    }

    fn bid(price: f64, size: f64) -> BookChange {
        BookChange {
            action: BookAction::Update,
            side: BookSide::Bid,
            price,
            size,
            order_id: 0,
        }
    }

    fn clear_both() -> BookChange {
        BookChange {
            action: BookAction::Clear,
            side: BookSide::Both,
            price: 0.0,
            size: 0.0,
            order_id: 0,
        }
    }

    /// One batch for `(venue, BOOK_CHANNEL, instrument)`. `recv_ns` is the authority's arrival clock.
    fn book(
        venue: &str,
        instrument_id: u32,
        changes: Vec<BookChange>,
        last: bool,
        recv_ns: u64,
    ) -> FeedMessage {
        FeedMessage::Book(NormalizedBook {
            batch_id: None,
            venue: venue.into(),
            source_name: venue.into(),
            source_id: 0,
            symbol: "KXBTCPERP".into(),
            channel: BOOK_CHANNEL,
            instrument_id,
            category: TEST_CATEGORY.into(),
            order_level: changes.iter().any(|c| c.order_id != 0),
            changes,
            snapshot: false,
            last,
            source_ts_ns: 1_000,
            recv_ts_ns: recv_ns,
            kernel_rx_ts_ns: 0,
            ws_send_ts_ns: 0,
        })
    }

    /// The producer's opening re-baseline, which is what an MBP processor emits for a market once its
    /// book syncs. Until a path has sent one, the gate holds only the levels that moved since it
    /// started accumulating and can honestly republish nothing but a bare `clear`.
    fn synced(
        a: &mut Arbiter,
        venue: &str,
        instrument_id: u32,
        publisher: Transport,
        recv_ns: u64,
    ) {
        a.emit(
            book(venue, instrument_id, vec![clear_both()], true, recv_ns),
            publisher,
            TEST_CATEGORY,
        );
    }

    fn drain_books(rx: &mut broadcast::Receiver<Arc<FeedMessage>>) -> Vec<NormalizedBook> {
        let mut out = Vec::new();
        while let Ok(m) = rx.try_recv() {
            if let FeedMessage::Book(b) = &*m {
                out.push(b.clone());
            }
        }
        out
    }

    /// Short windows and a low sample floor so a margin transfer is drivable in a test; silence is
    /// disabled so only the path under test can move authority.
    fn sticky_cfg() -> AuthorityConfig {
        AuthorityConfig {
            leader_timeout_ns: u64::MAX,
            sample_interval_ns: 1_000,
            transfer_margin_ns: 1_000,
            transfer_win_rate: 0.8,
            min_window_samples: 5,
        }
    }

    /// Feed `n` matched trade pairs in which `fast` beats `slow` by 50us, through `emit` so the
    /// production call site is what supplies the election's evidence.
    fn race_trades(a: &mut Arbiter, venue: &str, fast: Transport, slow: Transport, n: u64) {
        for i in 0..n {
            let mut t = trade(i + 1);
            t.venue = venue.into();
            t.price = 0.60 + i as f64 / 1_000.0;
            t.recv_ts_ns = 10_000 + i * 1_000_000;
            let mut peer = t.clone();
            peer.recv_ts_ns = t.recv_ts_ns + 50_000;
            a.emit(FeedMessage::Trade(t), fast, TEST_CATEGORY);
            a.emit(FeedMessage::Trade(peer), slow, TEST_CATEGORY);
        }
    }

    /// Both paths synced and elected, the wire drained: the steady state every test below starts from.
    fn gated(
        venue: &str,
        cfg: AuthorityConfig,
    ) -> (Arbiter, broadcast::Receiver<Arc<FeedMessage>>) {
        let (tx, mut rx) = broadcast::channel(1024);
        let mut a = Arbiter::new(tx, TRADE_DEDUP_WINDOW);
        a.set_authority(cfg, 1_000_000_000);
        synced(&mut a, venue, BOOK_INSTRUMENT, path(1), 1_000);
        synced(&mut a, venue, BOOK_INSTRUMENT, path(2), 1_001);
        let _ = drain_books(&mut rx);
        (a, rx)
    }

    /// The corruption the gate exists to prevent: two paths' delta series for one instrument are
    /// unrelated, so only the authoritative path's batches may reach the wire.
    #[test]
    fn book_publishes_one_path_only() {
        let (mut a, mut rx) = gated("KALSHI", AuthorityConfig::default());
        for i in 0..5 {
            let px = 0.40 + i as f64 / 100.0;
            a.emit(
                book("KALSHI", BOOK_INSTRUMENT, vec![bid(px, 10.0)], true, 1_100),
                path(1),
                TEST_CATEGORY,
            );
            a.emit(
                book("KALSHI", BOOK_INSTRUMENT, vec![bid(px, 99.0)], true, 1_101),
                path(2),
                TEST_CATEGORY,
            );
        }
        let out = drain_books(&mut rx);
        assert_eq!(out.len(), 5, "one path's batches, not both interleaved");
        assert!(
            out.iter().all(|b| b.changes[0].size == 10.0),
            "every batch must come from the elected path"
        );
    }

    /// A price-aggregated book keeps the single-path gate in `Coordinated` mode too: its paths share no
    /// per-event identity to race on, and a `source_ts` tick can hold several deltas, so the quote
    /// floor's per-tick latch would interleave two paths inside one logical event. Only an order-level
    /// market, where every publisher stamps the venue's own `order_id`, races.
    #[test]
    fn book_publishes_one_path_in_coordinated_mode_too() {
        let (mut a, mut rx) = gated("HYPERLIQUID", AuthorityConfig::default());
        a.set_mode("HYPERLIQUID", ArbitrationMode::Coordinated);
        for _ in 0..3 {
            for (p, size) in [(path(1), 10.0), (path(2), 99.0)] {
                a.emit(
                    book(
                        "HYPERLIQUID",
                        BOOK_INSTRUMENT,
                        vec![bid(0.40, size)],
                        true,
                        1_100,
                    ),
                    p,
                    TEST_CATEGORY,
                );
            }
        }
        let out = drain_books(&mut rx);
        assert_eq!(out.len(), 3);
        assert!(out.iter().all(|b| b.changes[0].size == 10.0));
    }

    /// Authority spans a universe (per `StickyAuthority`), so the path that won it serves every market
    /// in that universe — including one a challenger got to first.
    #[test]
    fn book_authority_spans_the_universe_across_markets() {
        let venue = "BookVenueWide";
        let (mut a, mut rx) = gated(venue, AuthorityConfig::default());
        for id in [42, 43] {
            // The challenger speaks first for a market the leader has never sent for.
            a.emit(
                book(venue, id, vec![bid(0.40, 99.0)], true, 1_100),
                path(2),
                TEST_CATEGORY,
            );
            assert!(
                drain_books(&mut rx).is_empty(),
                "market {id}: a challenger must not take a market by getting there first"
            );
            a.emit(
                book(venue, id, vec![bid(0.40, 10.0)], true, 1_101),
                path(1),
                TEST_CATEGORY,
            );
            // A market's first admitted batch re-baselines too, and this path has sent no producer
            // re-baseline for it, so the honest re-baseline is a bare clear ahead of the batch.
            let out = drain_books(&mut rx);
            assert_eq!(out.len(), 2, "market {id}");
            assert_eq!(out[0].changes, vec![clear_both()]);
            assert_eq!(out[1].changes, vec![bid(0.40, 10.0)]);
        }
    }

    /// Two IDs under one name hold separate books: each path's market is its own replay entry.
    #[test]
    fn book_replay_keeps_two_ids_sharing_a_name_apart() {
        let venue = "BookSharedName";
        let replay: crate::model::BookSnapshot = Arc::new(Mutex::new(BookReplay::default()));
        let (tx, _rx) = broadcast::channel(64);
        let mut a = Arbiter::new(tx, TRADE_DEDUP_WINDOW);
        a.set_book_replay(replay.clone());
        for (id, p) in [(1u16, path(1)), (7u16, path(2))] {
            let FeedMessage::Book(mut b) =
                book(venue, BOOK_INSTRUMENT, vec![clear_both()], true, 1_000)
            else {
                unreachable!()
            };
            b.source_id = id;
            a.emit(FeedMessage::Book(b), p, TEST_CATEGORY);
        }
        let guard = model::lock(&replay);
        for id in [1u16, 7] {
            let key: MarketKey = (
                SourceKey::new(id, venue.into()),
                TEST_CATEGORY.into(),
                BOOK_CHANNEL,
                BOOK_INSTRUMENT,
            );
            assert!(
                guard.get(&key).is_some(),
                "ID {id} has its own replay entry"
            );
        }
    }

    /// The replay map must hold what was broadcast, so a connecting client is bootstrapped with the
    /// authoritative path's book and never a discarded path's divergent copy.
    #[test]
    fn book_replay_accumulates_the_authoritative_path() {
        let venue = "BookReplayLeader";
        let replay: crate::model::BookSnapshot = Arc::new(Mutex::new(BookReplay::default()));
        let (tx, _rx) = broadcast::channel(64);
        let mut a = Arbiter::new(tx, TRADE_DEDUP_WINDOW);
        a.set_book_replay(replay.clone());
        synced(&mut a, venue, BOOK_INSTRUMENT, path(1), 1_000);
        a.emit(
            book(venue, BOOK_INSTRUMENT, vec![bid(0.40, 10.0)], true, 1_100),
            path(1),
            TEST_CATEGORY,
        );
        a.emit(
            book(venue, BOOK_INSTRUMENT, vec![bid(0.40, 99.0)], true, 1_101),
            path(2),
            TEST_CATEGORY,
        );
        let guard = model::lock(&replay);
        let acc = guard
            .get(&mkey(venue, BOOK_INSTRUMENT))
            .expect("the admitted market is in the replay map");
        let full = acc.to_book(&mkey(venue, BOOK_INSTRUMENT), ReplayScope::Orders);
        assert_eq!(
            full.changes[1..].to_vec(),
            vec![bid(0.40, 10.0)],
            "the loser's size must not reach the replay state"
        );
    }

    /// A market whose replay entry has lost completeness is owed a republish by the path the consumer
    /// is following and by no other, and only until a `Clear`-led batch from it folds in. The two
    /// market-labelled series follow the same transitions: the counter once per loss, the gauge back
    /// to zero on recovery and on the market's state being dropped.
    #[test]
    fn a_rebaseline_is_owed_by_the_serving_path_while_the_replay_is_incomplete() {
        let venue = "BookRebaselineOwed";
        let replay: crate::model::BookSnapshot = Arc::new(Mutex::new(BookReplay::default()));
        let (tx, _rx) = broadcast::channel(1024);
        let mut a = Arbiter::new(tx, TRADE_DEDUP_WINDOW);
        a.set_book_replay(replay.clone());
        synced(&mut a, venue, BOOK_INSTRUMENT, path(1), 1_000);
        synced(&mut a, venue, BOOK_INSTRUMENT, path(2), 1_001);
        let key = mkey(venue, BOOK_INSTRUMENT);
        let owed =
            |a: &Arbiter, p: Transport| a.book_rebaselines_owed(p, std::slice::from_ref(&key))[0];
        let (channel, instrument) = (BOOK_CHANNEL.to_string(), BOOK_INSTRUMENT.to_string());
        let labels = [venue, TEST_CATEGORY, &channel, &instrument];
        let lost = || {
            metrics()
                .book_bootstrap_lost
                .with_label_values(&labels)
                .get()
        };
        let withheld = || {
            metrics()
                .book_bootstrap_withheld
                .with_label_values(&labels)
                .get()
        };
        assert!(!owed(&a, path(1)), "a complete market is owed nothing");
        assert_eq!((lost(), withheld()), (0, 0));

        let overflow = |a: &mut Arbiter| {
            let flood = (0..=crate::model::MAX_PENDING_CHANGES)
                .map(|i| bid(0.01 * (1 + i % 500) as f64, 1.0))
                .collect();
            a.emit(
                book(venue, BOOK_INSTRUMENT, flood, false, 1_100),
                path(1),
                TEST_CATEGORY,
            );
        };
        overflow(&mut a);
        assert!(owed(&a, path(1)), "the serving path owes the republish");
        assert!(
            !owed(&a, path(2)),
            "a peer's re-baseline would be dropped by the gate anyway"
        );
        assert_eq!((lost(), withheld()), (1, 1));
        // A later batch of the same event neither re-counts nor releases it.
        a.emit(
            book(venue, BOOK_INSTRUMENT, vec![bid(0.40, 1.0)], true, 1_101),
            path(1),
            TEST_CATEGORY,
        );
        assert_eq!((lost(), withheld()), (1, 1));

        synced(&mut a, venue, BOOK_INSTRUMENT, path(1), 1_200);
        assert!(
            !owed(&a, path(1)),
            "the serving path's `Clear` discharged it"
        );
        assert_eq!((lost(), withheld()), (1, 0));
        assert!(
            a.book_withheld_labelled.is_empty(),
            "a released market gives back its gauge label budget"
        );
        assert!(
            a.book_lost_labelled.contains(&key),
            "but keeps its counter series"
        );

        overflow(&mut a);
        assert_eq!((lost(), withheld()), (2, 1));
        a.reset_book_for_market(&key);
        assert_eq!(
            (lost(), withheld()),
            (2, 0),
            "a dropped market is no longer withheld"
        );
        assert!(
            !owed(&a, path(1)),
            "and there is nothing left to republish into"
        );
    }

    /// `book` is incremental, so it must never pass through a content floor: an oscillation back to a
    /// previously-seen state is a real event, not a duplicate.
    #[test]
    fn book_never_routes_through_a_content_floor() {
        let venue = "BookNoFloor";
        let (mut a, mut rx) = gated(venue, AuthorityConfig::default());
        for size in [100.0, 0.0, 100.0] {
            a.emit(
                book(venue, BOOK_INSTRUMENT, vec![bid(0.40, size)], true, 1_100),
                path(1),
                TEST_CATEGORY,
            );
        }
        assert_eq!(
            drain_books(&mut rx)
                .iter()
                .map(|b| b.changes[0].size)
                .collect::<Vec<_>>(),
            vec![100.0, 0.0, 100.0]
        );
    }

    /// **The transfer contract.** A margin transfer hands the market to a path whose delta series is
    /// unrelated to the state the consumer holds, so the next broadcast must republish that path's
    /// *whole* book — a `clear` plus every level it holds, not just the batch that triggered it. A
    /// bare clear would leave the consumer knowingly incomplete until the next snapshot rotation.
    #[test]
    fn a_transfer_republishes_the_new_paths_whole_book() {
        let venue = "BookMarginTransfer";
        let transfers = |reason: &str| {
            metrics()
                .path_transfers
                .with_label_values(&[venue, reason, "yes"])
                .get()
        };
        let (initial, margin) = (transfers("initial"), transfers("margin"));
        let (mut a, mut rx) = gated(venue, sticky_cfg());

        // path(1) serves; path(2)'s copies are dropped from the wire but still accumulated.
        a.emit(
            book(venue, BOOK_INSTRUMENT, vec![bid(0.40, 10.0)], true, 1_100),
            path(1),
            TEST_CATEGORY,
        );
        a.emit(
            book(venue, BOOK_INSTRUMENT, vec![bid(0.40, 55.0)], true, 1_101),
            path(2),
            TEST_CATEGORY,
        );
        assert_eq!(drain_books(&mut rx).len(), 1);

        race_trades(&mut a, venue, path(2), path(1), 6);
        a.close_authority_windows();

        // path(1) has lost the venue; its feed stops reaching the wire.
        a.emit(
            book(venue, BOOK_INSTRUMENT, vec![bid(0.41, 11.0)], true, 2_000),
            path(1),
            TEST_CATEGORY,
        );
        assert!(
            drain_books(&mut rx).is_empty(),
            "the displaced path is muted"
        );

        a.emit(
            book(venue, BOOK_INSTRUMENT, vec![bid(0.41, 66.0)], true, 2_100),
            path(2),
            TEST_CATEGORY,
        );
        let out = drain_books(&mut rx);
        assert_eq!(out.len(), 1, "one re-baseline, not a batch plus a clear");
        let re = &out[0];
        assert!(
            re.snapshot && re.last,
            "a re-baseline is one complete event"
        );
        assert_eq!(
            re.changes,
            vec![clear_both(), bid(0.41, 66.0), bid(0.40, 55.0)],
            "clear plus path(2)'s whole book, best bid first"
        );
        assert_eq!(transfers("initial"), initial + 1);
        assert_eq!(transfers("margin"), margin + 1);
    }

    /// A per-market health override changes the serving path without moving venue authority, and it
    /// re-baselines the consumer for the same reason a transfer does.
    #[test]
    fn a_health_override_also_rebaselines() {
        let venue = "BookHealthOverride";
        let health = metrics()
            .path_transfers
            .with_label_values(&[venue, "health", "yes"]);
        let before = health.get();
        let key: MarketKey = mkey(venue, BOOK_INSTRUMENT);
        let (mut a, mut rx) = gated(venue, AuthorityConfig::default());
        a.emit(
            book(venue, BOOK_INSTRUMENT, vec![bid(0.40, 10.0)], true, 1_100),
            path(1),
            TEST_CATEGORY,
        );
        a.emit(
            book(venue, BOOK_INSTRUMENT, vec![bid(0.40, 55.0)], true, 1_101),
            path(2),
            TEST_CATEGORY,
        );
        let _ = drain_books(&mut rx);

        a.set_book_health(&key, path(1), false);
        a.emit(
            book(venue, BOOK_INSTRUMENT, vec![bid(0.42, 66.0)], true, 1_200),
            path(2),
            TEST_CATEGORY,
        );
        let out = drain_books(&mut rx);
        assert_eq!(out.len(), 1);
        assert_eq!(
            out[0].changes,
            vec![clear_both(), bid(0.42, 66.0), bid(0.40, 55.0)]
        );
        assert_eq!(
            a.books.scope_leader(&bscope(venue)),
            Some(path(1)),
            "the venue is untouched"
        );
        assert_eq!(health.get(), before + 1);
    }

    /// ⚠️ **A handover must not walk the consumer's committed slot backwards.** The processor's
    /// high-water is per publisher, and two mirrored publishers commit slots independently, so the
    /// grain the contract is stated at — one market's stream — is only visible here.
    #[test]
    fn a_handover_to_a_path_behind_the_published_slot_withholds_it() {
        let venue = "BookSlotHandover";
        let key: MarketKey = mkey(venue, BOOK_INSTRUMENT);
        let (mut a, mut rx) = gated(venue, AuthorityConfig::default());
        let at_slot = |slot: u32, size: f64, recv: u64| {
            let FeedMessage::Book(mut b) =
                book(venue, BOOK_INSTRUMENT, vec![bid(0.40, size)], true, recv)
            else {
                unreachable!()
            };
            b.batch_id = Some(slot);
            FeedMessage::Book(b)
        };
        a.emit(at_slot(900, 10.0, 1_100), path(1), TEST_CATEGORY);
        assert_eq!(
            drain_books(&mut rx).last().unwrap().batch_id,
            Some(900),
            "precondition: the market has published slot 900"
        );

        // The override hands it to a path five slots behind.
        a.set_book_health(&key, path(1), false);
        a.emit(at_slot(895, 55.0, 1_200), path(2), TEST_CATEGORY);
        let out = drain_books(&mut rx);
        assert_eq!(out.len(), 1);
        assert_eq!(
            out[0].batch_id, None,
            "absent rather than backwards, as PROTOCOL.md promises"
        );

        // Once it passes the published slot the field returns.
        a.emit(at_slot(901, 66.0, 1_300), path(2), TEST_CATEGORY);
        assert_eq!(drain_books(&mut rx).last().unwrap().batch_id, Some(901));
    }

    /// `health_revert` must name a **revert**: the same leader taking a market back with its own
    /// book healthy. Not a market whose paths are all gapped, where `serving` falls back to the
    /// leader and nothing has recovered; and not the first batch after an election moved the leader
    /// while the market sat under an override, which is the `margin` transfer counted at the
    /// sampler tick.
    #[test]
    fn health_revert_is_not_counted_for_a_fallback_or_an_election() {
        let venue = "BookRevertMisfire";
        let revert = metrics()
            .path_transfers
            .with_label_values(&[venue, "health_revert", "yes"]);
        let before = revert.get();
        let key: MarketKey = mkey(venue, BOOK_INSTRUMENT);
        let (mut a, mut rx) = gated(venue, sticky_cfg());
        a.emit(
            book(venue, BOOK_INSTRUMENT, vec![bid(0.40, 10.0)], true, 1_100),
            path(1),
            TEST_CATEGORY,
        );
        a.set_book_health(&key, path(1), false);
        a.emit(
            book(venue, BOOK_INSTRUMENT, vec![bid(0.41, 20.0)], true, 1_200),
            path(2),
            TEST_CATEGORY,
        );
        let _ = drain_books(&mut rx);

        // Both paths gapped: the leader serves by fallback, having recovered nothing.
        a.set_book_health(&key, path(2), false);
        a.emit(
            book(venue, BOOK_INSTRUMENT, vec![bid(0.42, 30.0)], true, 1_300),
            path(1),
            TEST_CATEGORY,
        );
        let _ = drain_books(&mut rx);
        assert_eq!(revert.get(), before, "a fallback is not a recovery");

        // A margin transfer to a third path, while the market is still overridden to path(2).
        a.set_book_health(&key, path(1), true);
        a.set_book_health(&key, path(2), true);
        a.emit(
            book(venue, BOOK_INSTRUMENT, vec![bid(0.43, 40.0)], true, 1_400),
            path(2),
            TEST_CATEGORY,
        );
        let _ = drain_books(&mut rx);
        // A third path, tracked once it has delivered (its copy is dropped: path(2) serves).
        a.emit(
            book(venue, BOOK_INSTRUMENT, vec![bid(0.43, 40.0)], true, 1_450),
            path(3),
            TEST_CATEGORY,
        );
        let _ = drain_books(&mut rx);
        race_trades(&mut a, venue, path(3), path(1), 6);
        a.close_authority_windows();
        assert_eq!(
            a.books.scope_leader(&bscope(venue)),
            Some(path(3)),
            "precondition: the election moved the venue"
        );
        a.emit(
            book(venue, BOOK_INSTRUMENT, vec![bid(0.44, 50.0)], true, 2_000),
            path(3),
            TEST_CATEGORY,
        );
        let _ = drain_books(&mut rx);
        assert_eq!(
            revert.get(),
            before,
            "the new leader's first batch is the margin transfer, already counted"
        );
    }

    /// ⚠️ **The hole the overnight crossed books came out of.** While a path is marked unhealthy for
    /// one market its batches are dropped, and if the peer publishes nothing for that market in that
    /// window — a quiet market against a sub-second override — `last_admitted` never moves, so the
    /// path resuming looks like a continuation and its dropped changes are never republished. The
    /// consumer then holds a book missing them for as long as nothing else re-baselines it: measured
    /// as 183 crossed books served on two Phoenix markets in one night, the side whose deltas fell in
    /// the window frozen while the other kept moving. The drop must therefore force the re-baseline
    /// itself.
    #[test]
    fn dropping_the_followed_paths_batch_forces_a_rebaseline() {
        let venue = "BookDroppedFollowedPath";
        let forced = metrics()
            .mbo_forced_rebaselines
            .with_label_values(&[venue, "dropped_batch"]);
        let before = forced.get();
        let key: MarketKey = mkey(venue, BOOK_INSTRUMENT);
        let (mut a, mut rx) = gated(venue, AuthorityConfig::default());
        a.emit(
            book(venue, BOOK_INSTRUMENT, vec![bid(0.40, 10.0)], true, 1_100),
            path(1),
            TEST_CATEGORY,
        );
        let _ = drain_books(&mut rx);

        // Marked unhealthy here, path(1)'s own batch is dropped — and the peer sends nothing.
        a.set_book_health(&key, path(1), false);
        a.emit(
            book(venue, BOOK_INSTRUMENT, vec![bid(0.41, 20.0)], true, 1_200),
            path(1),
            TEST_CATEGORY,
        );
        assert!(
            drain_books(&mut rx).is_empty(),
            "a path the gate is not serving is muted"
        );
        assert_eq!(forced.get(), before + 1);

        // Healthy again and serving the market again: it must re-baseline rather than resume, or the
        // dropped level is missing from the consumer's book for good.
        a.set_book_health(&key, path(1), true);
        a.emit(
            book(venue, BOOK_INSTRUMENT, vec![bid(0.42, 30.0)], true, 1_300),
            path(1),
            TEST_CATEGORY,
        );
        let out = drain_books(&mut rx);
        assert_eq!(out.len(), 1, "one re-baseline, not a bare continuation");
        assert!(out[0].snapshot && out[0].last);
        assert_eq!(
            out[0].changes,
            vec![
                clear_both(),
                bid(0.42, 30.0),
                bid(0.41, 20.0),
                bid(0.40, 10.0)
            ],
            "clear plus every level the path holds, the dropped batch's included"
        );
    }

    /// The other half of a health episode, and the one that used to be invisible: the leader takes
    /// the market back once its own book recovers, at the cost of a second full re-baseline. It is
    /// attributable only because the authority remembers that the path it is taking the market from
    /// held it as an override — the state at this moment is otherwise identical to the first market
    /// to speak after a `margin` transfer, which is already counted.
    #[test]
    fn the_leader_taking_a_market_back_is_counted_as_a_health_revert() {
        let venue = "BookHealthRevert";
        let revert = metrics()
            .path_transfers
            .with_label_values(&[venue, "health_revert", "yes"]);
        let before = revert.get();
        let key: MarketKey = mkey(venue, BOOK_INSTRUMENT);
        let (mut a, mut rx) = gated(venue, AuthorityConfig::default());
        a.emit(
            book(venue, BOOK_INSTRUMENT, vec![bid(0.40, 10.0)], true, 1_100),
            path(1),
            TEST_CATEGORY,
        );
        a.emit(
            book(venue, BOOK_INSTRUMENT, vec![bid(0.40, 55.0)], true, 1_101),
            path(2),
            TEST_CATEGORY,
        );
        let _ = drain_books(&mut rx);

        a.set_book_health(&key, path(1), false);
        a.emit(
            book(venue, BOOK_INSTRUMENT, vec![bid(0.42, 66.0)], true, 1_200),
            path(2),
            TEST_CATEGORY,
        );
        assert_eq!(drain_books(&mut rx).len(), 1, "the override re-baselines");

        // The leader reinstalls and recovers; the revert waits out the hold while both stream.
        synced(&mut a, venue, BOOK_INSTRUMENT, path(1), 1_250);
        a.set_book_health(&key, path(1), true);
        let out = every_second(&mut a, &mut rx, venue, &[path(2), path(1)], 1, 17);
        assert_eq!(rebaselines(&out), 1, "and so does the revert");
        let re = out.last().unwrap();
        assert!(re.snapshot && re.last, "the leader's first batch back");
        assert_eq!(
            a.books.scope_leader(&bscope(venue)),
            Some(path(1)),
            "the venue never moved: this is the override unwinding"
        );
        assert_eq!(revert.get(), before + 1);
    }

    const SEC: u64 = 1_000_000_000;

    fn rebaselines(out: &[NormalizedBook]) -> usize {
        out.iter()
            .filter(|b| b.changes.first() == Some(&clear_both()))
            .count()
    }

    /// Three paths, the leader gapped on one market while two alternates interleave: the override
    /// used to follow whichever alternate spoke last, re-baselining the consumer on every flip.
    #[test]
    fn a_lost_leader_datagram_burst_costs_one_rebaseline_each_way() {
        let venue = "BookHoldBurst";
        let transfers = |reason: &str| {
            metrics()
                .path_transfers
                .with_label_values(&[venue, reason, "yes"])
                .get()
        };
        let (health, revert) = (transfers("health"), transfers("health_revert"));
        let key: MarketKey = mkey(venue, BOOK_INSTRUMENT);
        let (mut a, mut rx) = gated(venue, AuthorityConfig::default());
        synced(&mut a, venue, BOOK_INSTRUMENT, path(3), 1_002);
        let _ = drain_books(&mut rx);

        a.set_book_health(&key, path(1), false);
        let mut t = 1_000;
        for i in 0..20 {
            t += 1_000_000;
            let p = if i % 2 == 0 { path(2) } else { path(3) };
            a.emit(
                book(venue, BOOK_INSTRUMENT, vec![bid(0.40, i as f64)], true, t),
                p,
                TEST_CATEGORY,
            );
        }
        // The leader reinstalls, reports healthy, and streams on beside the holder.
        synced(&mut a, venue, BOOK_INSTRUMENT, path(1), t + 1);
        a.set_book_health(&key, path(1), true);
        let all = [path(1), path(2), path(3)];
        let out = every_second(&mut a, &mut rx, venue, &all, 1, 21);
        assert_eq!(transfers("health"), health + 1);
        assert_eq!(transfers("health_revert"), revert + 1);
        assert_eq!(rebaselines(&out), 2, "one out, one back");
    }

    /// Each of `paths` sends one closing batch on the test market every second over `[from, to)`.
    fn every_second(
        a: &mut Arbiter,
        rx: &mut broadcast::Receiver<Arc<FeedMessage>>,
        venue: &str,
        paths: &[Transport],
        from: u64,
        to: u64,
    ) -> Vec<NormalizedBook> {
        let mut out = Vec::new();
        for s in from..to {
            for &p in paths {
                a.emit(
                    book(
                        venue,
                        BOOK_INSTRUMENT,
                        vec![bid(0.43, s as f64)],
                        true,
                        s * SEC,
                    ),
                    p,
                    TEST_CATEGORY,
                );
            }
            out.extend(drain_books(rx));
        }
        out
    }

    /// [`gated`] with a replay map, path(3) synced, and path(1) gapped so path(2) holds the market.
    fn on_hold(
        venue: &str,
    ) -> (
        Arbiter,
        broadcast::Receiver<Arc<FeedMessage>>,
        crate::model::BookSnapshot,
    ) {
        let replay: crate::model::BookSnapshot = Arc::new(Mutex::new(BookReplay::default()));
        let (mut a, mut rx) = gated(venue, AuthorityConfig::default());
        a.set_book_replay(replay.clone());
        synced(&mut a, venue, BOOK_INSTRUMENT, path(3), 1_002);
        a.set_book_health(&mkey(venue, BOOK_INSTRUMENT), path(1), false);
        let out = every_second(&mut a, &mut rx, venue, &[path(2), path(3)], 1, 2);
        assert_eq!(rebaselines(&out), 1, "path(2) took the market");
        (a, rx, replay)
    }

    /// One event larger than the accumulator's pending cap, which leaves `p`'s copy incomplete.
    fn overflow(a: &mut Arbiter, venue: &str, p: Transport, at: u64) {
        let flood = (0..=crate::model::MAX_PENDING_CHANGES)
            .map(|i| bid(0.01 * (1 + i % 500) as f64, 1.0))
            .collect();
        a.emit(
            book(venue, BOOK_INSTRUMENT, flood, false, at),
            p,
            TEST_CATEGORY,
        );
    }

    fn revert_holds(venue: &str, release: &str) -> u64 {
        metrics()
            .book_revert_holds
            .with_label_values(&[venue, release])
            .get()
    }

    /// The leader gapping again while its revert is held costs nothing on the wire.
    #[test]
    fn a_second_loss_during_the_hold_adds_no_transfers() {
        let venue = "BookHoldSecondLoss";
        let key = mkey(venue, BOOK_INSTRUMENT);
        let transfers = |reason: &str| {
            metrics()
                .path_transfers
                .with_label_values(&[venue, reason, "yes"])
                .get()
        };
        let health = transfers("health");
        let (mut a, mut rx, _) = on_hold(venue);
        let all = [path(1), path(2), path(3)];
        synced(&mut a, venue, BOOK_INSTRUMENT, path(1), 2 * SEC);
        a.set_book_health(&key, path(1), true);
        let mut out = every_second(&mut a, &mut rx, venue, &all, 3, 8);
        a.set_book_health(&key, path(1), false);
        out.extend(every_second(&mut a, &mut rx, venue, &all, 8, 10));
        synced(&mut a, venue, BOOK_INSTRUMENT, path(1), 10 * SEC);
        a.set_book_health(&key, path(1), true);
        out.extend(every_second(&mut a, &mut rx, venue, &all, 11, 26));
        assert_eq!(
            rebaselines(&out),
            0,
            "still held 15 s after the first recovery"
        );
        out.extend(every_second(&mut a, &mut rx, venue, &all, 26, 27));
        assert_eq!(rebaselines(&out), 1, "reverted 15 s after the second");
        assert_eq!(transfers("health"), health + 1);
    }

    /// While held, the replay entry is the holder's to repair, never the held leader's.
    #[test]
    fn only_the_holder_owes_a_rebaseline() {
        let venue = "BookHoldOwed";
        let key = mkey(venue, BOOK_INSTRUMENT);
        let (mut a, _rx, _) = on_hold(venue);
        overflow(&mut a, venue, path(2), SEC + 1);
        let owed = |a: &Arbiter, p| a.book_rebaselines_owed(p, std::slice::from_ref(&key))[0];
        assert!(owed(&a, path(2)));
        assert!(!owed(&a, path(1)));
        assert!(!owed(&a, path(3)));
    }

    /// A `clear`-led batch from the holder (its own republish) is not the leader re-baselining, so
    /// only the deadline releases the hold.
    #[test]
    fn a_holders_republish_is_not_the_leaders_rebaseline_point() {
        let venue = "BookHoldHolderRepublish";
        let key = mkey(venue, BOOK_INSTRUMENT);
        let deadline = revert_holds(venue, "deadline");
        let (mut a, mut rx, _) = on_hold(venue);
        synced(&mut a, venue, BOOK_INSTRUMENT, path(2), 2 * SEC);
        a.set_book_health(&key, path(1), true);
        let out = every_second(&mut a, &mut rx, venue, &[path(1), path(2)], 3, 63);
        assert_eq!(rebaselines(&out), 1, "only the holder's own clear");
        let out = every_second(&mut a, &mut rx, venue, &[path(1), path(2)], 63, 64);
        assert_eq!(rebaselines(&out), 1, "reverted at the deadline");
        assert_eq!(revert_holds(venue, "deadline"), deadline + 1);
    }

    /// A held revert must not strand a market whose replay entry is incomplete: a holder that goes
    /// quiet on the market never closes an event, so it never republishes it.
    #[test]
    fn a_hold_never_outlives_an_incomplete_replay_entry() {
        let venue = "BookHoldIncomplete";
        let key = mkey(venue, BOOK_INSTRUMENT);
        let incomplete = revert_holds(venue, "incomplete");
        let (mut a, mut rx, replay) = on_hold(venue);
        overflow(&mut a, venue, path(2), SEC + 1);
        synced(&mut a, venue, BOOK_INSTRUMENT, path(1), 2 * SEC);
        a.set_book_health(&key, path(1), true);
        let out = every_second(&mut a, &mut rx, venue, &[path(1)], 3, 4);
        assert_eq!(rebaselines(&out), 1, "the leader took it back at once");
        assert_eq!(revert_holds(venue, "incomplete"), incomplete + 1);
        assert!(model::lock(&replay).get(&key).unwrap().baselined());
    }

    /// ...but the holder's own owed republish repairs the entry without handing the market over.
    #[test]
    fn a_holders_owed_republish_keeps_the_market() {
        let venue = "BookHoldHolderRepair";
        let key = mkey(venue, BOOK_INSTRUMENT);
        let (mut a, mut rx, replay) = on_hold(venue);
        overflow(&mut a, venue, path(2), SEC + 1);
        synced(&mut a, venue, BOOK_INSTRUMENT, path(1), 2 * SEC);
        a.set_book_health(&key, path(1), true);
        let _ = drain_books(&mut rx);
        synced(&mut a, venue, BOOK_INSTRUMENT, path(2), 3 * SEC);
        assert_eq!(
            rebaselines(&drain_books(&mut rx)),
            1,
            "the republish was published"
        );
        assert!(model::lock(&replay).get(&key).unwrap().baselined());
    }

    /// A deadline release onto a leader whose own copy is incomplete degrades to a bare `clear`,
    /// and the leader then owes the republish.
    #[test]
    fn a_deadline_release_onto_an_incomplete_leader_is_owed() {
        let venue = "BookHoldDeadlineIncomplete";
        let key = mkey(venue, BOOK_INSTRUMENT);
        let (mut a, mut rx, _) = on_hold(venue);
        a.set_book_health(&key, path(1), true);
        let _ = every_second(&mut a, &mut rx, venue, &[path(1), path(2)], 2, 61);
        overflow(&mut a, venue, path(1), 61 * SEC);
        let out = every_second(&mut a, &mut rx, venue, &[path(1), path(2)], 62, 63);
        assert_eq!(out[0].changes, vec![clear_both()], "a bare clear");
        assert!(a.book_rebaselines_owed(path(1), std::slice::from_ref(&key))[0]);
    }

    // ---- seamless handover at a shared slot ----

    fn at_slot(
        venue: &str,
        changes: Vec<BookChange>,
        last: bool,
        slot: u32,
        recv: u64,
    ) -> FeedMessage {
        let FeedMessage::Book(mut b) = book(venue, BOOK_INSTRUMENT, changes, last, recv) else {
            unreachable!()
        };
        b.batch_id = Some(slot);
        FeedMessage::Book(b)
    }

    /// path(1) serves and path(2) shadows it, both baselined at slot 10 on `path2_book`, with a
    /// replay map and, when `declared`, the scope's `shared_batch_id` set.
    fn slotted(
        venue: &'static str,
        declared: bool,
        path2_book: Vec<BookChange>,
        path2_slot: u32,
    ) -> (Arbiter, broadcast::Receiver<Arc<FeedMessage>>) {
        let (tx, mut rx) = broadcast::channel(1024);
        let mut a = Arbiter::new(tx, TRADE_DEDUP_WINDOW);
        a.set_book_replay(Arc::new(Mutex::new(BookReplay::default())));
        if declared {
            a.set_shared_batch_id(venue, TEST_CATEGORY);
        }
        let mut one = vec![clear_both(), bid(0.40, 10.0)];
        a.emit(
            at_slot(venue, one.clone(), true, 10, 1_000),
            path(1),
            TEST_CATEGORY,
        );
        one.splice(1.., path2_book);
        a.emit(
            at_slot(venue, one, true, path2_slot, 1_001),
            path(2),
            TEST_CATEGORY,
        );
        let _ = drain_books(&mut rx);
        (a, rx)
    }

    /// Fail path(1) over to path(2), whose next batch moves the book on from slot 10.
    fn fail_over(
        a: &mut Arbiter,
        rx: &mut broadcast::Receiver<Arc<FeedMessage>>,
        venue: &str,
    ) -> Vec<NormalizedBook> {
        a.set_book_health(&mkey(venue, BOOK_INSTRUMENT), path(1), false);
        a.emit(
            at_slot(venue, vec![bid(0.41, 5.0)], true, 11, 2_000),
            path(2),
            TEST_CATEGORY,
        );
        drain_books(rx)
    }

    fn divergences(venue: &str) -> u64 {
        metrics()
            .book_path_divergence
            .with_label_values(&[venue])
            .get()
    }

    #[test]
    fn a_declared_scope_switches_silently_at_an_equal_slot() {
        let venue = "BookSeamless";
        let (mut a, mut rx) = slotted(venue, true, vec![bid(0.40, 10.0)], 10);
        let out = fail_over(&mut a, &mut rx, venue);
        assert_eq!(out.len(), 1);
        assert_eq!(
            out[0].changes,
            vec![bid(0.41, 5.0)],
            "the batch goes out as itself"
        );
        assert!(!out[0].snapshot);
        assert_eq!(out[0].batch_id, Some(11));
        let key = mkey(venue, BOOK_INSTRUMENT);
        assert!(!a.book_rebaselines_owed(path(2), std::slice::from_ref(&key))[0]);
    }

    /// Undeclared, two paths' slots are unrelated counters, so agreement proves nothing.
    #[test]
    fn an_undeclared_scope_rebaselines_even_when_the_paths_agree() {
        let venue = "BookSeamlessUndeclared";
        let (mut a, mut rx) = slotted(venue, false, vec![bid(0.40, 10.0)], 10);
        let out = fail_over(&mut a, &mut rx, venue);
        assert_eq!(rebaselines(&out), 1);
    }

    #[test]
    fn a_level_mismatch_counts_divergence_and_rebaselines() {
        let venue = "BookSeamlessDiverged";
        let before = divergences(venue);
        let (mut a, mut rx) = slotted(venue, true, vec![bid(0.40, 11.0)], 10);
        let out = fail_over(&mut a, &mut rx, venue);
        assert_eq!(rebaselines(&out), 1);
        assert_eq!(divergences(venue), before + 1);
    }

    #[test]
    fn a_slot_mismatch_rebaselines() {
        let venue = "BookSeamlessSlot";
        let before = divergences(venue);
        let (mut a, mut rx) = slotted(venue, true, vec![bid(0.40, 10.0)], 9);
        let out = fail_over(&mut a, &mut rx, venue);
        assert_eq!(rebaselines(&out), 1);
        assert_eq!(
            divergences(venue),
            before,
            "a different slot is not a divergence"
        );
    }

    /// An event closed by a batch naming no slot moves the incoming book past the label it shares.
    #[test]
    fn an_incoming_close_naming_no_slot_is_not_an_equal_slot() {
        let venue = "BookSeamlessIncomingUnnamed";
        let before = divergences(venue);
        let (mut a, mut rx) = slotted(venue, true, vec![bid(0.40, 10.0)], 10);
        a.emit(
            book(venue, BOOK_INSTRUMENT, vec![bid(0.40, 9.0)], true, 1_500),
            path(2),
            TEST_CATEGORY,
        );
        let out = fail_over(&mut a, &mut rx, venue);
        assert_eq!(rebaselines(&out), 1);
        assert_eq!(divergences(venue), before);
    }

    /// The same on the consumer's side of the comparison.
    #[test]
    fn a_served_close_naming_no_slot_is_not_an_equal_slot() {
        let venue = "BookSeamlessServedUnnamed";
        let before = divergences(venue);
        let (mut a, mut rx) = slotted(venue, true, vec![bid(0.40, 10.0)], 10);
        let past = replay_acc(&[
            at_slot(venue, vec![clear_both(), bid(0.40, 10.0)], true, 10, 1),
            book(venue, BOOK_INSTRUMENT, vec![bid(0.40, 9.0)], true, 2),
        ]);
        assert_eq!(past.batch_id(), Some(10));
        replace_replay(&mut a, venue, past);
        let out = fail_over(&mut a, &mut rx, venue);
        assert_eq!(rebaselines(&out), 1);
        assert_eq!(divergences(venue), before);
    }

    /// An incoming path holding an unterminated event is not at its committed slot.
    #[test]
    fn mid_event_never_switches_silently() {
        let venue = "BookSeamlessMidEvent";
        let (mut a, mut rx) = slotted(venue, true, vec![bid(0.40, 10.0)], 10);
        a.emit(
            at_slot(venue, vec![bid(0.39, 1.0)], false, 11, 1_500),
            path(2),
            TEST_CATEGORY,
        );
        let out = fail_over(&mut a, &mut rx, venue);
        assert_eq!(rebaselines(&out), 1);
    }

    /// A path that has never re-baselined holds only what moved, so its levels prove nothing.
    #[test]
    fn an_incomplete_side_never_switches_silently() {
        let venue = "BookSeamlessIncomplete";
        let (tx, mut rx) = broadcast::channel(1024);
        let mut a = Arbiter::new(tx, TRADE_DEDUP_WINDOW);
        a.set_book_replay(Arc::new(Mutex::new(BookReplay::default())));
        a.set_shared_batch_id(venue, TEST_CATEGORY);
        a.emit(
            at_slot(venue, vec![clear_both(), bid(0.40, 10.0)], true, 10, 1_000),
            path(1),
            TEST_CATEGORY,
        );
        a.emit(
            at_slot(venue, vec![bid(0.40, 10.0)], true, 10, 1_001),
            path(2),
            TEST_CATEGORY,
        );
        let _ = drain_books(&mut rx);
        let out = fail_over(&mut a, &mut rx, venue);
        assert_eq!(out[0].changes[0], clear_both());
    }

    /// The handover is still a transfer, and says it cost nothing.
    #[test]
    fn a_silent_switch_is_rebaselined_no() {
        let venue = "BookSeamlessCounted";
        let count = |rebaselined| {
            metrics()
                .path_transfers
                .with_label_values(&[venue, "health", rebaselined])
                .get()
        };
        let (no, yes) = (count("no"), count("yes"));
        let (mut a, mut rx) = slotted(venue, true, vec![bid(0.40, 10.0)], 10);
        fail_over(&mut a, &mut rx, venue);
        assert_eq!((count("no"), count("yes")), (no + 1, yes));
    }

    /// Part A's hold never reads the declaration: an override and its revert cost the same
    /// transfers either way. Every batch carries a real slot and the paths agree, so the declared run
    /// takes the seamless predicate on both handovers.
    #[test]
    fn the_revert_hold_is_identical_whether_the_slot_is_shared() {
        let run = |venue: &'static str, declared: bool| {
            let key = mkey(venue, BOOK_INSTRUMENT);
            let (tx, mut rx) = broadcast::channel(4096);
            let mut a = Arbiter::new(tx, TRADE_DEDUP_WINDOW);
            a.set_book_replay(Arc::new(Mutex::new(BookReplay::default())));
            if declared {
                a.set_shared_batch_id(venue, TEST_CATEGORY);
            }
            let all = [path(1), path(2), path(3)];
            for (i, p) in all.iter().enumerate() {
                let baseline = vec![clear_both(), bid(0.40, 10.0)];
                a.emit(
                    at_slot(venue, baseline, true, 10, 10 * SEC + i as u64),
                    *p,
                    TEST_CATEGORY,
                );
            }
            a.set_book_health(&key, path(1), false);
            for s in 11..=40u64 {
                if s == 13 {
                    // The leader reinstalls at the slot it stands at, then reports healthy.
                    let install = vec![clear_both(), bid(0.40, 12.0)];
                    a.emit(
                        at_slot(venue, install, true, 12, s * SEC - 1),
                        path(1),
                        TEST_CATEGORY,
                    );
                    a.set_book_health(&key, path(1), true);
                }
                // The leader's lost datagram: it sends nothing the second it gaps.
                let senders = if s == 11 { &all[1..] } else { &all[..] };
                for &p in senders {
                    let slot = u32::try_from(s).unwrap();
                    let delta = vec![bid(0.40, s as f64)];
                    a.emit(at_slot(venue, delta, true, slot, s * SEC), p, TEST_CATEGORY);
                }
                let _ = drain_books(&mut rx);
            }
            let count = |reason: &str, r: &str| {
                metrics()
                    .path_transfers
                    .with_label_values(&[venue, reason, r])
                    .get()
            };
            [
                count("health", "yes") + count("health", "no"),
                count("health_revert", "yes") + count("health_revert", "no"),
                count("health", "no") + count("health_revert", "no"),
            ]
        };
        let declared = run("BookHoldDeclared", true);
        let undeclared = run("BookHoldUndeclared", false);
        assert_eq!(
            declared[..2],
            undeclared[..2],
            "the same transfers either way"
        );
        assert_eq!(declared[..2], [1, 1]);
        assert_eq!(
            declared[2], 2,
            "both handovers went through the seamless predicate"
        );
        assert_eq!(undeclared[2], 0);
    }

    /// The consumer's side of the comparison is the replay entry, and it has to be whole too.
    fn replace_replay(a: &mut Arbiter, venue: &str, acc: BookAccumulator) {
        let replay = a.book_replay.clone().unwrap();
        model::lock(&replay).insert(mkey(venue, BOOK_INSTRUMENT), acc);
    }

    fn replay_acc(batches: &[FeedMessage]) -> BookAccumulator {
        let mut acc = BookAccumulator::new("KXBTCPERP".into());
        for m in batches {
            let FeedMessage::Book(b) = m else {
                unreachable!()
            };
            acc.apply(b);
        }
        acc
    }

    /// Same levels and slot as the incoming path, but the consumer's book was never baselined.
    #[test]
    fn an_incomplete_served_side_never_switches_silently() {
        let venue = "BookSeamlessServedIncomplete";
        let (mut a, mut rx) = slotted(venue, true, vec![bid(0.40, 10.0)], 10);
        let partial = replay_acc(&[at_slot(venue, vec![bid(0.40, 10.0)], true, 10, 1)]);
        assert!(!partial.baselined() && partial.batch_id() == Some(10));
        replace_replay(&mut a, venue, partial);
        let out = fail_over(&mut a, &mut rx, venue);
        assert_eq!(out[0].changes[0], clear_both());
    }

    /// Same committed slot and levels, but the consumer is mid-event: switching now would splice the
    /// incoming path's deltas into an event the outgoing path opened.
    #[test]
    fn a_served_side_with_pending_changes_never_switches_silently() {
        let venue = "BookSeamlessServedPending";
        let (mut a, mut rx) = slotted(venue, true, vec![bid(0.40, 10.0)], 10);
        let open = replay_acc(&[
            at_slot(venue, vec![clear_both(), bid(0.40, 10.0)], true, 10, 1),
            at_slot(venue, vec![bid(0.39, 1.0)], false, 11, 2),
        ]);
        assert!(open.baselined() && !open.pending_empty() && open.batch_id() == Some(10));
        replace_replay(&mut a, venue, open);
        let out = fail_over(&mut a, &mut rx, venue);
        assert_eq!(out[0].changes[0], clear_both());
    }

    /// The market has already published a slot past the one both books stand at.
    #[test]
    fn a_slot_behind_the_published_one_never_switches_silently() {
        let venue = "BookSeamlessBehindWire";
        let (mut a, mut rx) = slotted(venue, true, vec![bid(0.40, 10.0)], 10);
        let key = mkey(venue, BOOK_INSTRUMENT);
        a.book_markets.get_mut(&key).unwrap().wire_slot = Some(12);
        let out = fail_over(&mut a, &mut rx, venue);
        assert_eq!(out[0].changes[0], clear_both());
    }

    /// `rebaselined` separates a handover that costs a consumer a whole book from one that costs
    /// nothing. Venue authority following a silent leader onto the path *already* serving this
    /// market moves the leader and republishes nothing: the consumer's state already came from
    /// there.
    #[test]
    fn a_silence_handover_onto_the_serving_path_rebaselines_nothing() {
        let venue = "BookSilenceNoRebaseline";
        let silence = metrics()
            .path_transfers
            .with_label_values(&[venue, "silence", "no"]);
        let before = silence.get();
        let key: MarketKey = mkey(venue, BOOK_INSTRUMENT);
        let (mut a, mut rx) = gated(venue, AuthorityConfig::default());
        a.emit(
            book(venue, BOOK_INSTRUMENT, vec![bid(0.40, 10.0)], true, 1_100),
            path(1),
            TEST_CATEGORY,
        );
        a.set_book_health(&key, path(1), false);
        a.emit(
            book(venue, BOOK_INSTRUMENT, vec![bid(0.42, 66.0)], true, 1_200),
            path(2),
            TEST_CATEGORY,
        );
        let _ = drain_books(&mut rx);

        // The leader has now been quiet for longer than its timeout, so path(2)'s next batch takes
        // the venue — a market it is already serving.
        let late = 1_200 + AuthorityConfig::DEFAULT.leader_timeout_ns + 1;
        a.emit(
            book(venue, BOOK_INSTRUMENT, vec![bid(0.44, 9.0)], true, late),
            path(2),
            TEST_CATEGORY,
        );
        let out = drain_books(&mut rx);
        assert_eq!(out.len(), 1);
        assert!(!out[0].snapshot, "the batch goes out as itself");
        assert_eq!(out[0].changes, vec![bid(0.44, 9.0)]);
        assert_eq!(
            a.books.scope_leader(&bscope(venue)),
            Some(path(2)),
            "the venue moved"
        );
        assert_eq!(silence.get(), before + 1);
    }

    /// A re-baseline waits for the new path to close a logical event. Materializing a half-applied one
    /// would publish a torn book stamped `last: true`, which is exactly what that field promises not
    /// to be — so the market stays on its stale (but coherent) state until the boundary.
    #[test]
    fn a_rebaseline_waits_for_the_event_boundary() {
        let venue = "BookRebaselineBoundary";
        let key: MarketKey = mkey(venue, BOOK_INSTRUMENT);
        let (mut a, mut rx) = gated(venue, AuthorityConfig::default());
        a.emit(
            book(venue, BOOK_INSTRUMENT, vec![bid(0.40, 10.0)], true, 1_100),
            path(1),
            TEST_CATEGORY,
        );
        let _ = drain_books(&mut rx);
        a.set_book_health(&key, path(1), false);

        a.emit(
            book(venue, BOOK_INSTRUMENT, vec![bid(0.41, 20.0)], false, 1_200),
            path(2),
            TEST_CATEGORY,
        );
        assert!(
            drain_books(&mut rx).is_empty(),
            "nothing goes out mid-event"
        );
        a.emit(
            book(venue, BOOK_INSTRUMENT, vec![bid(0.42, 30.0)], true, 1_201),
            path(2),
            TEST_CATEGORY,
        );
        let out = drain_books(&mut rx);
        assert_eq!(out.len(), 1);
        assert_eq!(
            out[0].changes[1..].to_vec(),
            vec![bid(0.42, 30.0), bid(0.41, 20.0)],
            "the withheld batch is not lost, it lands in the re-baseline"
        );
    }

    /// `last` is mandatory on the wire, but the wire is unauthenticated: a path that stops closing
    /// events must not withhold a market from the wire forever. The market re-baselines on the bound
    /// and keeps streaming.
    #[test]
    fn an_unterminated_event_does_not_withhold_forever() {
        let venue = "BookUnterminated";
        let key: MarketKey = mkey(venue, BOOK_INSTRUMENT);
        let (mut a, mut rx) = gated(venue, AuthorityConfig::default());
        a.emit(
            book(venue, BOOK_INSTRUMENT, vec![bid(0.40, 10.0)], true, 1_100),
            path(1),
            TEST_CATEGORY,
        );
        let _ = drain_books(&mut rx);
        a.set_book_health(&key, path(1), false);

        for i in 0..=MAX_WITHHELD_BATCHES {
            a.emit(
                book(
                    venue,
                    BOOK_INSTRUMENT,
                    vec![bid(0.41, f64::from(i))],
                    false,
                    1_200,
                ),
                path(2),
                TEST_CATEGORY,
            );
        }
        let out = drain_books(&mut rx);
        assert!(!out.is_empty(), "the market must not be withheld forever");
        assert_eq!(
            out[0].changes[0].action,
            BookAction::Clear,
            "it re-baselines rather than resuming on the old path's state"
        );
    }

    /// A path that has never sent a producer re-baseline holds only the levels that moved since it
    /// started accumulating. Publishing that as `snapshot` would tell the consumer to discard every
    /// level it is missing, so the gate degrades to a bare `clear` — incomplete, but honest.
    #[test]
    fn a_path_that_joined_partway_rebaselines_with_a_bare_clear() {
        let venue = "BookPathJoinedPartway";
        let key: MarketKey = mkey(venue, BOOK_INSTRUMENT);
        let (tx, mut rx) = broadcast::channel(64);
        let mut a = Arbiter::new(tx, TRADE_DEDUP_WINDOW);
        synced(&mut a, venue, BOOK_INSTRUMENT, path(1), 1_000);
        // path(2) joins partway through: deltas only, no re-baseline of its own.
        a.emit(
            book(venue, BOOK_INSTRUMENT, vec![bid(0.40, 55.0)], true, 1_100),
            path(2),
            TEST_CATEGORY,
        );
        let _ = drain_books(&mut rx);

        a.set_book_health(&key, path(1), false);
        a.emit(
            book(venue, BOOK_INSTRUMENT, vec![bid(0.41, 66.0)], true, 1_200),
            path(2),
            TEST_CATEGORY,
        );
        let out = drain_books(&mut rx);
        assert_eq!(
            out[0].changes,
            vec![clear_both()],
            "a bare clear, never path(2)'s partial levels dressed as a snapshot"
        );
        assert_eq!(
            out[1].changes,
            vec![bid(0.41, 66.0)],
            "the batch then rebuilds onto the emptied book"
        );
    }

    /// The public WS backstop reaches `emit` with the same trades but decodes them from parsed JSON
    /// and serves no `book` at all. Admitting it as a path would poison the lead histogram and could
    /// hand a venue's books to a publisher that publishes none.
    #[test]
    fn the_public_backstop_is_not_an_election_path() {
        let venue = "BookPublicNotAnPath";
        let (mut a, _rx) = gated(venue, sticky_cfg());
        race_trades(&mut a, venue, Transport::PublicWs, path(1), 20);
        a.close_authority_windows();
        assert!(!a.books.tracks_path(&bscope(venue), Transport::PublicWs));
        assert_eq!(a.books.scope_leader(&bscope(venue)), Some(path(1)));
    }

    /// A trade publisher the authority does not track — a peer feed row of the same venue, or a forged
    /// source IP address — must not spend one of the universe's eight admission slots through the metrics path.
    /// Once they are gone a real mirror path is ineligible and the venue can never fail over.
    #[test]
    fn an_untracked_trade_publisher_never_becomes_a_path() {
        let venue = "BookForgedTradeSource";
        let (mut a, _rx) = gated(venue, sticky_cfg());
        for n in 20..40u8 {
            let mut t = trade(u64::from(n));
            t.venue = venue.into();
            a.emit(FeedMessage::Trade(t), path(n), TEST_CATEGORY);
        }
        a.close_authority_windows();
        for n in 20..40u8 {
            assert!(
                !a.books.tracks_path(&bscope(venue), path(n)),
                "path {n} was admitted"
            );
            assert_eq!(
                a.books.path_label(&bscope(venue), path(n)),
                crate::ingest::authority::OTHER_PATH
            );
        }
        // ...and a third real path still gets a slot.
        assert_ne!(
            a.books.path_ordinal(&bscope(venue), path(3)),
            crate::ingest::authority::OTHER_PATH
        );
    }

    /// A path past the authority's per-universe cap enters no per-market map, so a forged publisher can
    /// neither be served nor evict a real market's book state through the gate.
    #[test]
    fn an_ineligible_path_creates_no_book_state() {
        let venue = "BookIneligiblePath";
        let (mut a, _rx) = gated(venue, AuthorityConfig::default());
        for n in 3..=8 {
            a.books.path_ordinal(&bscope(venue), path(n)); // fill the eight labelled slots
        }
        let before = a.book_markets.len();
        a.emit(
            book(venue, 777, vec![bid(0.40, 10.0)], true, 1_100),
            path(200),
            TEST_CATEGORY,
        );
        assert_eq!(a.book_markets.len(), before, "no market was tracked for it");
    }

    /// An `Arbiter` with `venue` declared `Sticky` and no book traffic — a top-of-book-only
    /// deployment, where the authority never elects and the tape gate is on its own.
    fn sticky_tape(venue: &'static str) -> (Arbiter, broadcast::Receiver<Arc<FeedMessage>>) {
        let (tx, rx) = broadcast::channel(1024);
        let mut a = Arbiter::new(tx, TRADE_DEDUP_WINDOW);
        a.set_mode(venue, ArbitrationMode::Sticky);
        (a, rx)
    }

    /// One print from `path` for `venue`, at `recv_ts_ns`.
    fn tape_print(a: &mut Arbiter, venue: &str, p: Transport, id: u64, recv_ts_ns: u64) {
        let mut t = trade(id);
        t.venue = venue.into();
        t.recv_ts_ns = recv_ts_ns;
        a.emit(FeedMessage::Trade(t), p, TEST_CATEGORY);
    }

    fn drain_trades(rx: &mut broadcast::Receiver<Arc<FeedMessage>>) -> usize {
        let mut n = 0;
        while let Ok(m) = rx.try_recv() {
            if matches!(&*m, FeedMessage::Trade(_)) {
                n += 1;
            }
        }
        n
    }

    /// Both paths stamp the sentinel for one fill. The zero-id latch forwards unconditionally, so
    /// without the path gate the tape doubles.
    #[test]
    fn sticky_zero_id_prints_from_two_paths_collapse() {
        let venue = "TapePathZeroId";
        let (mut a, mut rx) = sticky_tape(venue);
        tape_print(&mut a, venue, path(1), 0, 1_000);
        tape_print(&mut a, venue, path(2), 0, 1_001);
        assert_eq!(drain_trades(&mut rx), 1);
    }

    /// The case neither the sentinel latch nor the dedup window can collapse: two paths stamping
    /// *different real* ids for one fill. Gating on path identity rather than on the id is what
    /// covers it.
    #[test]
    fn sticky_distinct_ids_from_two_paths_collapse() {
        let venue = "TapePathDistinctIds";
        let (mut a, mut rx) = sticky_tape(venue);
        tape_print(&mut a, venue, path(1), 501, 1_000);
        tape_print(&mut a, venue, path(2), 902, 1_001);
        assert_eq!(drain_trades(&mut rx), 1);
    }

    /// Two IDs under one name are separate tapes: each gets its own leader, so neither mutes the other.
    #[test]
    fn sticky_tapes_of_two_ids_sharing_a_name_both_print() {
        let venue = "TapeSharedName";
        let (mut a, mut rx) = sticky_tape(venue);
        for (id, p, trade_id) in [(1u16, path(1), 501u64), (7u16, path(2), 902u64)] {
            let mut t = trade(trade_id);
            t.venue = venue.into();
            t.source_name = venue.into();
            t.source_id = id;
            t.recv_ts_ns = 1_000;
            a.emit(FeedMessage::Trade(t), p, TEST_CATEGORY);
        }
        assert_eq!(drain_trades(&mut rx), 2);
    }

    /// A universe's channels need not come off the same paths: the reconciler can hand channel 11's
    /// tape to a market-by-price receiver on one host while a top-of-book receiver on another serves
    /// channel 10. Each channel elects its own leader, so neither mutes the other — while a second
    /// path on a channel that already has one is still collapsed.
    #[test]
    fn each_channel_of_a_sticky_universe_has_its_own_tape_leader() {
        let venue = "TapePerChannel";
        let (mut a, mut rx) = sticky_tape(venue);
        let print = |a: &mut Arbiter, p, channel, id| {
            let mut t = trade(id);
            t.venue = venue.into();
            t.channel = channel;
            t.recv_ts_ns = 1_000;
            a.emit_scoped(FeedMessage::Trade(t), p, TEST_CATEGORY, true, false);
        };
        print(&mut a, path(1), 10, 1);
        print(&mut a, path(2), 11, 2);
        assert_eq!(drain_trades(&mut rx), 2, "one leader per channel");
        print(&mut a, path(2), 10, 3);
        assert_eq!(drain_trades(&mut rx), 0, "channel 10 already has a leader");
    }

    /// A shared-block row keeps **one** leader per category: there `channel_id` names a mirror,
    /// and mirrors stamping different ids with no `publisher_offset` to fold them would otherwise
    /// each lead a tape of their own and print every fill twice.
    #[test]
    fn a_shared_block_rows_mirrors_share_one_tape_leader() {
        let venue = "TapeSharedBlock";
        let (mut a, mut rx) = sticky_tape(venue);
        for (p, channel, id) in [(path(1), 0u8, 1u64), (path(2), 100, 2)] {
            let mut t = trade(id);
            t.venue = venue.into();
            t.channel = channel;
            t.recv_ts_ns = 1_000;
            a.emit(FeedMessage::Trade(t), p, TEST_CATEGORY);
        }
        assert_eq!(drain_trades(&mut rx), 1, "the second mirror is collapsed");
    }

    /// A dead leader must not mute the tape: past the handover window the challenger takes it, and the
    /// move is counted. Venue is unique to this test; the metrics registry is process-global.
    #[test]
    fn a_silent_tape_path_hands_over() {
        let venue = "TapePathSilence";
        let transfers = metrics().tape_path_transfers.with_label_values(&[venue]);
        let before = transfers.get();
        let (mut a, mut rx) = sticky_tape(venue);
        tape_print(&mut a, venue, path(1), 1, 1_000);
        // Exactly at the window the incumbent still holds it, and a rejected challenger must not
        // refresh its clock (a burst of them would otherwise hold the tape open forever).
        tape_print(&mut a, venue, path(2), 2, 1_000 + NO_ID_TAPE_HANDOVER_NS);
        assert_eq!(drain_trades(&mut rx), 1);
        assert_eq!(transfers.get() - before, 0);

        tape_print(&mut a, venue, path(2), 3, 1_001 + NO_ID_TAPE_HANDOVER_NS);
        tape_print(&mut a, venue, path(2), 4, 1_002 + NO_ID_TAPE_HANDOVER_NS);
        assert_eq!(
            drain_trades(&mut rx),
            2,
            "the challenger inherits and keeps it"
        );
        assert_eq!(transfers.get() - before, 1);
    }

    /// With books flowing, the tape follows the path the authority elected — even though the peer
    /// printed first and is well inside the silence window. Driven through the public book path, not
    /// by poking authority state.
    #[test]
    fn the_tape_follows_the_book_election() {
        let venue = "TapePathFollowsElection";
        let (mut a, mut rx) = gated(venue, sticky_cfg());
        a.set_mode(venue, ArbitrationMode::Sticky);
        a.emit(
            book(venue, BOOK_INSTRUMENT, vec![bid(0.40, 10.0)], true, 1_100),
            path(1),
            TEST_CATEGORY,
        );
        assert_eq!(a.books.scope_leader(&bscope(venue)), Some(path(1)));
        let _ = drain_books(&mut rx);
        let _ = drain_trades(&mut rx);

        tape_print(&mut a, venue, path(2), 11, 2_000); // the non-elected path opens the tape
        tape_print(&mut a, venue, path(1), 12, 2_001); // ...and the elected path takes it immediately
        tape_print(&mut a, venue, path(2), 13, 2_002); // ...so the peer is dropped from here on
        assert_eq!(drain_trades(&mut rx), 2);
    }

    /// The gate is first-come, and the wire is unauthenticated — so a path the authority tracks must
    /// displace one it does not, or an early forged print would mute the real paths for as long as it
    /// kept printing inside the silence window.
    #[test]
    fn a_tracked_path_displaces_an_untracked_incumbent() {
        let venue = "TapePathDisplacesSquatter";
        let (mut a, mut rx) = gated(venue, sticky_cfg());
        a.set_mode(venue, ArbitrationMode::Sticky);
        let squatter = path(200);
        assert!(!a.books.tracks_path(&bscope(venue), squatter));
        assert!(a.books.tracks_path(&bscope(venue), path(1)));

        tape_print(&mut a, venue, squatter, 1, 2_000);
        let _ = drain_trades(&mut rx);
        for i in 0..3 {
            tape_print(&mut a, venue, path(1), 10 + i, 2_001 + i);
            tape_print(&mut a, venue, squatter, 20 + i, 2_100 + i);
        }
        assert_eq!(drain_trades(&mut rx), 3, "the real path keeps the tape");
    }

    /// The election deferral fires once per election, not per print. Otherwise an elected path whose
    /// trade feed is nearly dead would reclaim the tape after every straggler and mute the healthy
    /// peer for another window — the two rules would fight and the tape would sawtooth.
    #[test]
    fn a_straggler_from_the_elected_path_does_not_reclaim_the_tape() {
        let venue = "TapePathStraggler";
        let (mut a, mut rx) = gated(venue, sticky_cfg());
        a.set_mode(venue, ArbitrationMode::Sticky);
        a.emit(
            book(venue, BOOK_INSTRUMENT, vec![bid(0.40, 10.0)], true, 1_100),
            path(1),
            TEST_CATEGORY,
        );
        assert_eq!(a.books.scope_leader(&bscope(venue)), Some(path(1)));
        let _ = drain_books(&mut rx);
        let _ = drain_trades(&mut rx);

        // path(1) opens the tape as the elected path, then goes quiet and path(2) inherits it.
        tape_print(&mut a, venue, path(1), 1, 2_000);
        let t0 = 2_001 + NO_ID_TAPE_HANDOVER_NS;
        tape_print(&mut a, venue, path(2), 2, t0);
        let _ = drain_trades(&mut rx);

        // One straggler from path(1) must not take it back; path(2)'s feed keeps reaching the wire.
        tape_print(&mut a, venue, path(1), 3, t0 + 1);
        for i in 0..3 {
            tape_print(&mut a, venue, path(2), 10 + i, t0 + 2 + i);
        }
        assert_eq!(drain_trades(&mut rx), 3);
    }

    /// A gate-approved handover is one emitter by construction, so the zero-id latch — which knows
    /// nothing about the election — must not report it on the counter that has to stay trustworthy.
    #[test]
    fn a_gate_approved_handover_is_not_a_zero_id_conflict() {
        let venue = "TapePathNoFalseConflict";
        let conflicts = metrics().trades_no_id_conflict.with_label_values(&[venue]);
        let before = conflicts.get();
        let (mut a, _rx) = gated(venue, sticky_cfg());
        a.set_mode(venue, ArbitrationMode::Sticky);
        a.emit(
            book(venue, BOOK_INSTRUMENT, vec![bid(0.40, 10.0)], true, 1_100),
            path(1),
            TEST_CATEGORY,
        );
        tape_print(&mut a, venue, path(2), 0, 2_000); // opens the tape
        tape_print(&mut a, venue, path(1), 0, 2_001); // the elected path takes it over
        for i in 0..5 {
            tape_print(&mut a, venue, path(1), 0, 2_002 + i);
        }
        assert_eq!(conflicts.get(), before);
    }

    /// An `Arbiter` whose one `Sticky` venue is the venue both category tests print under. No book
    /// traffic, so the authority elects nobody and the tape gate is on its own — the shape of a
    /// deployment where one Source ID carries two universes.
    fn arbiter() -> Arbiter {
        let (tx, _rx) = broadcast::channel(1024);
        let mut a = Arbiter::new(tx, TRADE_DEDUP_WINDOW);
        a.set_mode("KALSHI", ArbitrationMode::Sticky);
        a
    }

    /// One print from `p` for `(source, category)`, returning whether it reached the wire. The
    /// receiver is subscribed immediately before the emit, so it observes this print alone.
    fn tape_print_in(
        a: &mut Arbiter,
        venue: &str,
        category: &'static str,
        p: Transport,
        id: u64,
        recv_ts_ns: u64,
    ) -> bool {
        let mut rx = a.sender().subscribe();
        let mut t = trade(id);
        t.venue = venue.into();
        t.recv_ts_ns = recv_ts_ns;
        a.emit(FeedMessage::Trade(t), p, category);
        matches!(rx.try_recv(), Ok(m) if matches!(&*m, FeedMessage::Trade(_)))
    }

    /// The path gate is per `(source, category)`. Two publishers on disjoint universes are not
    /// competing for one tape, so neither may mute the other — a venue-wide gate drops the
    /// loser's prints forever, since a continuously-printing incumbent never goes silent.
    #[test]
    fn a_path_on_another_category_does_not_take_the_tape() {
        let mut a = arbiter();
        tape_print_in(&mut a, "KALSHI", "perps", path(1), 1, 1_000);
        let admitted = tape_print_in(&mut a, "KALSHI", "sports", path(2), 2, 1_001);
        assert!(
            admitted,
            "a sports print was dropped by the perps tape leader"
        );
        // ...and the perps path keeps its own tape rather than being displaced by the sports path.
        assert!(tape_print_in(&mut a, "KALSHI", "perps", path(1), 3, 1_002));
    }

    /// Within one category the sticky single-path gate is unchanged: the second path is dropped
    /// while the incumbent keeps printing.
    #[test]
    fn a_peer_path_in_the_same_category_is_still_dropped() {
        let mut a = arbiter();
        assert!(tape_print_in(&mut a, "KALSHI", "perps", path(1), 1, 1_000));
        assert!(!tape_print_in(&mut a, "KALSHI", "perps", path(2), 2, 1_001));
    }

    /// The gate is `Sticky`-only, so every `Coordinated` venue keeps the id-keyed behaviour: two paths'
    /// distinct ids both reach the wire.
    #[test]
    fn a_coordinated_venue_is_unaffected_by_the_path_gate() {
        let venue = "TapePathCoordinated";
        let (tx, mut rx) = broadcast::channel(1024);
        let mut a = Arbiter::new(tx, TRADE_DEDUP_WINDOW);
        tape_print(&mut a, venue, path(1), 501, 1_000);
        tape_print(&mut a, venue, path(2), 902, 1_001);
        assert_eq!(drain_trades(&mut rx), 2);
    }

    /// A losing path's batches are attributed to it, keeping the which-path-is-losing signal a scalar
    /// counter would flatten.
    #[test]
    fn book_dropped_is_attributed_to_the_losing_publisher() {
        let venue = "BookDroppedAttribution";
        let dropped = metrics().book_dropped.with_label_values(&[venue, "edge"]);
        let (mut a, _rx) = gated(venue, AuthorityConfig::default());
        let before = dropped.get();
        for _ in 0..3 {
            a.emit(
                book(venue, BOOK_INSTRUMENT, vec![bid(0.40, 99.0)], true, 1_100),
                path(2),
                TEST_CATEGORY,
            );
        }
        assert_eq!(dropped.get(), before + 3);
    }

    /// The tracked-market set is bounded: the key is wire-supplied, so a flood of distinct markets
    /// must cost evictions rather than memory — and the authority's own per-market map, which has no
    /// cap of its own, must be evicted with it.
    #[test]
    fn book_markets_are_bounded() {
        let venue = "BookMarketCap";
        let (tx, _rx) = broadcast::channel(1);
        let replay: crate::model::BookSnapshot = Arc::new(Mutex::new(BookReplay::default()));
        let mut a = Arbiter::new(tx, TRADE_DEDUP_WINDOW);
        a.set_book_replay(replay.clone());
        for id in 0..(MAX_BOOK_MARKETS as u32 + 64) {
            a.emit(
                book(venue, id, vec![bid(0.40, 10.0)], true, 1_000),
                path(1),
                TEST_CATEGORY,
            );
        }
        assert_eq!(a.book_markets.len(), MAX_BOOK_MARKETS);
        assert_eq!(a.book_order.len(), MAX_BOOK_MARKETS);
        assert_eq!(
            model::lock(&replay).len(),
            MAX_BOOK_MARKETS,
            "the replay map inherits the same cap"
        );
        assert_eq!(
            a.books.markets_held_all(),
            vec![(Arc::from(venue), path(1), MAX_BOOK_MARKETS)],
            "the authority's per-market map is evicted in step"
        );
    }

    /// The WS-replay map is keyed at the **same grain** as the market key, and eviction is what makes
    /// that load-bearing rather than cosmetic. Two universes under one Source ID have independent id
    /// spaces, so they can carry the same `(channel, instrument_id)`. Under a venue-grained replay key
    /// they share one entry, and evicting one universe's market deletes the **other's live** entry
    /// while its `book_markets` and `last_admitted` survive — so it never re-baselines, its rebuilt
    /// entry stays `!baselined()`, and it is invisible to every client that connects from then on.
    #[test]
    fn evicting_one_universes_market_spares_the_others_replay_entry() {
        let venue = "BookEvictionAcrossUniverses";
        let (tx, _rx) = broadcast::channel(1);
        let replay: crate::model::BookSnapshot = Arc::new(Mutex::new(BookReplay::default()));
        let mut a = Arbiter::new(tx, TRADE_DEDUP_WINDOW);
        a.set_book_replay(replay.clone());

        // The same wire identity in two universes, each with a producer re-baseline of its own so
        // both replay entries are complete.
        let doomed: MarketKey = (
            SourceKey::unassigned(venue),
            "perps".into(),
            BOOK_CHANNEL,
            BOOK_INSTRUMENT,
        );
        let kept: MarketKey = (
            SourceKey::unassigned(venue),
            "sports".into(),
            BOOK_CHANNEL,
            BOOK_INSTRUMENT,
        );
        for category in ["perps", "sports"] {
            // The producer's opening re-baseline, in this universe (`synced` is TEST_CATEGORY-bound).
            a.emit(
                book(venue, BOOK_INSTRUMENT, vec![clear_both()], true, 1_000),
                path(1),
                category,
            );
            a.emit(
                book(venue, BOOK_INSTRUMENT, vec![bid(0.40, 10.0)], true, 1_001),
                path(1),
                category,
            );
        }
        assert!(
            model::lock(&replay)
                .get(&kept)
                .is_some_and(|acc| acc.baselined()),
            "both universes start with a complete replay entry"
        );

        // Fill to the cap and one past it. `doomed` was tracked first, so it is the single eviction.
        for id in 0..(MAX_BOOK_MARKETS as u32 - 1) {
            a.emit(
                book(venue, 1_000 + id, vec![bid(0.40, 10.0)], true, 1_100),
                path(1),
                "perps",
            );
        }
        let guard = model::lock(&replay);
        assert!(
            !guard.contains_key(&doomed),
            "the oldest market was evicted, replay entry included"
        );
        assert!(
            guard.get(&kept).is_some_and(|acc| acc.baselined()),
            "the peer universe's live, complete replay entry must survive that eviction"
        );
    }

    /// An evicted market's replay entry is gone with nothing left behind: a stale entry would have
    /// `/v1/products` report a `market_by_price` book for a market that no longer exists.
    #[test]
    fn an_evicted_market_is_unreachable_by_full_key() {
        let venue = "BookEvictionIndex";
        let (tx, _rx) = broadcast::channel(1);
        let replay: crate::model::BookSnapshot = Arc::new(Mutex::new(BookReplay::default()));
        let mut a = Arbiter::new(tx, TRADE_DEDUP_WINDOW);
        a.set_book_replay(replay.clone());
        for id in 0..(MAX_BOOK_MARKETS as u32 + 1) {
            a.emit(
                book(venue, id, vec![bid(0.40, 10.0)], true, 1_000),
                path(1),
                TEST_CATEGORY,
            );
        }
        let guard = model::lock(&replay);
        assert_eq!(guard.len(), MAX_BOOK_MARKETS, "one market was evicted");
        assert!(
            guard.get(&mkey(venue, 0)).is_none(),
            "the evicted market must not still be reachable"
        );
        assert!(
            guard.get(&mkey(venue, MAX_BOOK_MARKETS as u32)).is_some(),
            "...while a live one still is"
        );
    }

    /// Eviction drops the authority's record of who served a market, and that is what keeps it safe:
    /// the market's next batch reads as a change of serving path and re-baselines the consumer instead
    /// of resuming an unrelated delta series on top of its state.
    #[test]
    fn an_evicted_market_rebaselines_rather_than_resuming() {
        let venue = "BookEvictionRebaseline";
        let key: MarketKey = mkey(venue, BOOK_INSTRUMENT);
        let (mut a, _rx) = gated(venue, AuthorityConfig::default());
        assert_eq!(a.books.last_admitted(&key), Some(path(1)));

        a.reset_book_for_market(&key);
        assert_eq!(a.books.last_admitted(&key), None);

        let mut rx = a.sender().subscribe();
        a.emit(
            book(venue, BOOK_INSTRUMENT, vec![bid(0.40, 10.0)], true, 1_100),
            path(1),
            TEST_CATEGORY,
        );
        assert_eq!(
            drain_books(&mut rx)[0].changes[0].action,
            BookAction::Clear,
            "a market with no served-path record must be re-baselined"
        );
    }

    /// N2: `forget_channel_books` must drop all **three** legs of the pairing — the accumulator
    /// (`book_markets`), the replay entry, and `StickyAuthority::last_admitted` — for every
    /// instrument on the departed `(venue, category, channel)`, and leave a peer instrument on a
    /// different category untouched in all three. Hand-deleting only the replay entry (the bug this
    /// method exists to rule out) would leave `last_admitted` behind, which is exactly what a bare
    /// `contains_key` check on the replay map alone cannot catch — so this asserts `last_admitted`
    /// directly, not just replay-map absence.
    #[test]
    fn forget_channel_books_drops_the_full_pairing_and_spares_untouched_peers() {
        let venue = "BookForgetChannel";
        let (tx, _rx) = broadcast::channel(1);
        let replay: crate::model::BookSnapshot = Arc::new(Mutex::new(BookReplay::default()));
        let mut a = Arbiter::new(tx, TRADE_DEDUP_WINDOW);
        a.set_book_replay(replay.clone());

        // A second channel, same venue/category as the doomed markets — a still-running sibling
        // channel. `book()` always stamps `BOOK_CHANNEL`, so this batch is built by hand.
        const OTHER_CHANNEL: u8 = BOOK_CHANNEL + 1;
        let book_on_channel = |channel: u8, instrument_id: u32, changes: Vec<BookChange>| {
            FeedMessage::Book(NormalizedBook {
                batch_id: None,
                venue: venue.into(),
                source_name: venue.into(),
                source_id: 0,
                symbol: "KXBTCPERP".into(),
                channel,
                instrument_id,
                category: TEST_CATEGORY.into(),
                order_level: changes.iter().any(|c| c.order_id != 0),
                changes,
                snapshot: false,
                last: true,
                source_ts_ns: 1_000,
                recv_ts_ns: 1_000,
                kernel_rx_ts_ns: 0,
                ws_send_ts_ns: 0,
            })
        };

        // Two instruments on the doomed (venue, "sports", BOOK_CHANNEL), each fully re-baselined.
        for id in [BOOK_INSTRUMENT, BOOK_INSTRUMENT + 1] {
            a.emit(
                book(venue, id, vec![clear_both()], true, 1_000),
                path(1),
                "sports",
            );
            a.emit(
                book(venue, id, vec![bid(0.40, 10.0)], true, 1_001),
                path(1),
                "sports",
            );
        }
        // Peer 1: a different **category**, same venue/channel/instrument_id as the first doomed
        // market — the exact collision this crate's docs warn about. Deleting the category term
        // from `forget_channel_books`'s filter would wrongly purge this one too.
        a.emit(
            book(venue, BOOK_INSTRUMENT, vec![clear_both()], true, 1_000),
            path(1),
            "perps",
        );
        a.emit(
            book(venue, BOOK_INSTRUMENT, vec![bid(0.50, 5.0)], true, 1_001),
            path(1),
            "perps",
        );
        // Peer 2: a different **channel**, same venue/category as the doomed markets. Deleting the
        // channel term from the filter would wrongly purge this still-running sibling channel
        // too — the failure mode a single-channel fixture cannot express.
        a.emit(
            book_on_channel(OTHER_CHANNEL, BOOK_INSTRUMENT, vec![clear_both()]),
            path(1),
            "sports",
        );
        a.emit(
            book_on_channel(OTHER_CHANNEL, BOOK_INSTRUMENT, vec![bid(0.60, 7.0)]),
            path(1),
            "sports",
        );

        let doomed_a: MarketKey = (
            SourceKey::unassigned(venue),
            "sports".into(),
            BOOK_CHANNEL,
            BOOK_INSTRUMENT,
        );
        let doomed_b: MarketKey = (
            SourceKey::unassigned(venue),
            "sports".into(),
            BOOK_CHANNEL,
            BOOK_INSTRUMENT + 1,
        );
        let peer_category: MarketKey = (
            SourceKey::unassigned(venue),
            "perps".into(),
            BOOK_CHANNEL,
            BOOK_INSTRUMENT,
        );
        let peer_channel: MarketKey = (
            SourceKey::unassigned(venue),
            "sports".into(),
            OTHER_CHANNEL,
            BOOK_INSTRUMENT,
        );

        assert_eq!(
            a.books.last_admitted(&doomed_a),
            Some(path(1)),
            "fixture sanity"
        );
        assert_eq!(
            a.books.last_admitted(&doomed_b),
            Some(path(1)),
            "fixture sanity"
        );
        assert_eq!(
            a.books.last_admitted(&peer_category),
            Some(path(1)),
            "fixture sanity"
        );
        assert_eq!(
            a.books.last_admitted(&peer_channel),
            Some(path(1)),
            "fixture sanity"
        );
        assert_eq!(
            model::lock(&replay).len(),
            4,
            "fixture sanity: four distinct markets in the replay map"
        );

        let dropped = a.forget_channel_books(venue, "sports", BOOK_CHANNEL);
        assert_eq!(
            dropped, 2,
            "exactly the two sports instruments on that channel"
        );

        // All three legs, for both doomed markets.
        assert!(!a.book_markets.contains_key(&doomed_a));
        assert!(!a.book_markets.contains_key(&doomed_b));
        assert_eq!(
            a.books.last_admitted(&doomed_a),
            None,
            "last_admitted must drop too"
        );
        assert_eq!(
            a.books.last_admitted(&doomed_b),
            None,
            "last_admitted must drop too"
        );
        {
            let guard = model::lock(&replay);
            assert!(!guard.contains_key(&doomed_a));
            assert!(!guard.contains_key(&doomed_b));
        }

        // Both peers survive in all three, checked by name so a category-blind purge and a
        // channel-blind purge each fail on their own peer rather than one masking the other.
        for (name, peer) in [
            ("peer_category", &peer_category),
            ("peer_channel", &peer_channel),
        ] {
            assert!(
                a.book_markets.contains_key(peer),
                "{name} must survive in book_markets"
            );
            assert_eq!(
                a.books.last_admitted(peer),
                Some(path(1)),
                "{name}'s authority record must survive"
            );
            assert!(
                model::lock(&replay)
                    .get(peer)
                    .is_some_and(|acc| acc.baselined()),
                "{name}'s replay entry must survive, complete"
            );
        }

        // F4: the replay map must drop exactly the two doomed markets' entries and nothing else
        // (the coverage `model::BookReplay::forget_channel`'s own test carried before this seam
        // moved to the arbiter).
        assert_eq!(
            model::lock(&replay).len(),
            2,
            "the replay map must hold exactly the two surviving markets"
        );
    }

    /// A `book` batch on an explicit `channel` (the `book()` helper always stamps `BOOK_CHANNEL`).
    fn book_ch(
        venue: &str,
        channel: u8,
        instrument_id: u32,
        changes: Vec<BookChange>,
    ) -> FeedMessage {
        FeedMessage::Book(NormalizedBook {
            batch_id: None,
            venue: venue.into(),
            source_name: venue.into(),
            source_id: 0,
            symbol: "KXBTCPERP".into(),
            channel,
            instrument_id,
            category: TEST_CATEGORY.into(),
            order_level: changes.iter().any(|c| c.order_id != 0),
            changes,
            snapshot: false,
            last: true,
            source_ts_ns: 1_000,
            recv_ts_ns: 1_000,
            kernel_rx_ts_ns: 0,
            ws_send_ts_ns: 0,
        })
    }

    /// Every leg of the book-market pairing, plus the eviction queue, in one comparable value.
    #[derive(Debug, PartialEq)]
    struct BookLegs {
        /// `book_markets` keys, sorted (the per-path accumulators).
        markets: Vec<MarketKey>,
        /// `book_order` in queue order — not one of the paired legs, but a divergence here would
        /// change which market a later eviction drops.
        order: Vec<MarketKey>,
        /// `StickyAuthority::last_admitted` per seeded key.
        admitted: Vec<(MarketKey, Option<Transport>)>,
        /// The replay entry per seeded key: present-and-`baselined`, present-and-not, or absent.
        replay: Vec<(MarketKey, Option<bool>)>,
        /// Total entries in the replay map (a leaked entry from a market that should have been
        /// dropped would show up here even if it isn't one of the tracked `keys`).
        replay_len: usize,
    }

    fn book_legs(a: &Arbiter, replay: &crate::model::BookSnapshot, keys: &[MarketKey]) -> BookLegs {
        let mut markets: Vec<MarketKey> = a.book_markets.keys().cloned().collect();
        markets.sort();
        let guard = model::lock(replay);
        BookLegs {
            markets,
            order: a.book_order.iter().cloned().collect(),
            admitted: keys
                .iter()
                .map(|k| (k.clone(), a.books.last_admitted(k)))
                .collect(),
            replay: keys
                .iter()
                .map(|k| (k.clone(), guard.get(k).map(|acc| acc.baselined())))
                .collect(),
            replay_len: guard.len(),
        }
    }

    /// Four markets under one venue, each fully re-baselined by `path(1)`: two on
    /// `(venue, "sports", BOOK_CHANNEL)`, one on a peer **category** colliding with the first on
    /// `(channel, instrument_id)`, one on a peer **channel**. Returns the arbiter, its replay map
    /// and the four keys in that order.
    fn seeded_books(venue: &str) -> (Arbiter, crate::model::BookSnapshot, Vec<MarketKey>) {
        const OTHER_CHANNEL: u8 = BOOK_CHANNEL + 1;
        let (tx, _rx) = broadcast::channel(1);
        let replay: crate::model::BookSnapshot = Arc::new(Mutex::new(BookReplay::default()));
        let mut a = Arbiter::new(tx, TRADE_DEDUP_WINDOW);
        a.set_book_replay(replay.clone());

        for (category, channel, id) in [
            ("sports", BOOK_CHANNEL, BOOK_INSTRUMENT),
            ("sports", BOOK_CHANNEL, BOOK_INSTRUMENT + 1),
            ("perps", BOOK_CHANNEL, BOOK_INSTRUMENT),
            ("sports", OTHER_CHANNEL, BOOK_INSTRUMENT),
        ] {
            a.emit(
                book_ch(venue, channel, id, vec![clear_both()]),
                path(1),
                category,
            );
            a.emit(
                book_ch(venue, channel, id, vec![bid(0.40, 10.0)]),
                path(1),
                category,
            );
        }

        let keys: Vec<MarketKey> = vec![
            (
                SourceKey::unassigned(venue),
                "sports".into(),
                BOOK_CHANNEL,
                BOOK_INSTRUMENT,
            ),
            (
                SourceKey::unassigned(venue),
                "sports".into(),
                BOOK_CHANNEL,
                BOOK_INSTRUMENT + 1,
            ),
            (
                SourceKey::unassigned(venue),
                "perps".into(),
                BOOK_CHANNEL,
                BOOK_INSTRUMENT,
            ),
            (
                SourceKey::unassigned(venue),
                "sports".into(),
                OTHER_CHANNEL,
                BOOK_INSTRUMENT,
            ),
        ];
        (a, replay, keys)
    }

    /// The three legs of the book-market drop are expressed **once**: `reset_book_for_market`
    /// delegates to `reset_books_for_markets`. This is the test that keeps them from drifting apart
    /// again — the single-key path and the batch path are run against identical seeded state and
    /// their results must match on every leg (accumulators, `last_admitted`, replay entry + its
    /// identity index) plus the eviction queue. Re-implementing either path so it drops a strict
    /// subset (the historical failure: a replay entry deleted while `last_admitted` survives, so the
    /// market never re-baselines and is invisible to new clients) fails here.
    #[test]
    fn the_single_key_and_the_batch_reset_leave_identical_state() {
        let venue = "BookResetPathAgreement";
        let (mut single, single_replay, keys) = seeded_books(venue);
        let (mut batch, batch_replay, _) = seeded_books(venue);
        let doomed = keys[0].clone();

        // Fixture sanity: the two seeds start identical, and the market about to be dropped really
        // holds all three legs (otherwise the agreement below could be two no-ops agreeing).
        assert_eq!(
            book_legs(&single, &single_replay, &keys),
            book_legs(&batch, &batch_replay, &keys),
            "the two seeds must start identical"
        );
        assert!(single.book_markets.contains_key(&doomed));
        assert_eq!(single.books.last_admitted(&doomed), Some(path(1)));
        assert!(model::lock(&single_replay).contains_key(&doomed));

        single.reset_book_for_market(&doomed);
        batch.reset_books_for_markets(std::slice::from_ref(&doomed));

        let after_single = book_legs(&single, &single_replay, &keys);
        let after_batch = book_legs(&batch, &batch_replay, &keys);
        assert_eq!(
            after_single, after_batch,
            "the single-key reset and the batch reset must leave identical state on all three legs"
        );

        // ...and the drop actually happened: the doomed market is gone from all three legs and from
        // the eviction queue, while the three untouched peers survive complete.
        assert_eq!(
            after_single.markets.len(),
            3,
            "exactly one market dropped, three survive"
        );
        assert!(!after_single.markets.contains(&doomed));
        assert!(!after_single.order.contains(&doomed));
        assert_eq!(
            after_single.admitted,
            keys.iter()
                .map(|k| (k.clone(), (k != &doomed).then(|| path(1))))
                .collect::<Vec<_>>(),
            "only the doomed market's last_admitted may drop"
        );
        assert_eq!(
            after_single.replay,
            keys.iter()
                .map(|k| (k.clone(), (k != &doomed).then_some(true)))
                .collect::<Vec<_>>(),
            "only the doomed market's replay entry may drop, and the peers stay baselined"
        );
        assert_eq!(
            after_single.replay_len, 3,
            "the replay map must drop exactly the doomed market's key"
        );
    }

    /// The health seam reaches the authority for a market that has delivered no `book` yet — the MBP
    /// processor reports a `PriceBook` transition before its first batch, and dropping that would let
    /// a path serve a book it has already declared gapped. The map it grows is bounded there, by
    /// `MAX_TRACKED_MARKETS`.
    #[test]
    fn book_health_reaches_the_authority_before_the_first_batch() {
        let venue = "BookHealthEarly";
        let (mut a, mut rx) = gated(venue, AuthorityConfig::default());
        let fresh: MarketKey = mkey(venue, 999);
        a.set_book_health(&fresh, path(1), false);
        a.emit(
            book(venue, 999, vec![bid(0.40, 10.0)], true, 1_100),
            path(1),
            TEST_CATEGORY,
        );
        assert!(
            drain_books(&mut rx).is_empty(),
            "a path known gapped here must not serve this market"
        );
    }

    /// The election has one producer: matched cross-path trade pairs. Observable as a transfer, since
    /// nothing else here can move authority (silence is disabled).
    #[test]
    fn matched_trades_feed_the_election() {
        let venue = "BookMatchedTrades";
        let (mut a, _rx) = gated(venue, sticky_cfg());
        race_trades(&mut a, venue, path(2), path(1), 6);
        a.close_authority_windows();
        assert_eq!(a.books.scope_leader(&bscope(venue)), Some(path(2)));
    }

    /// The one placement error that would make the whole election inert for the venue it was built
    /// for: a FIX-sourced path stamps every print `trade_id == 0`, and that branch returns early.
    #[test]
    fn the_zero_id_tape_still_feeds_the_matcher() {
        let venue = "BookZeroIdMatcher";
        let (mut a, _rx) = gated(venue, sticky_cfg());
        for i in 0..6u64 {
            let mut t = trade(0);
            t.venue = venue.into();
            t.price = 0.60 + i as f64 / 1_000.0;
            t.recv_ts_ns = 10_000 + i * 1_000_000;
            let mut peer = t.clone();
            peer.recv_ts_ns = t.recv_ts_ns + 50_000;
            a.emit(FeedMessage::Trade(t), path(2), TEST_CATEGORY);
            a.emit(FeedMessage::Trade(peer), path(1), TEST_CATEGORY);
        }
        a.close_authority_windows();
        assert_eq!(
            a.books.scope_leader(&bscope(venue)),
            Some(path(2)),
            "the zero-id tape must still be matched"
        );
    }

    // ---- order-level (L3) book racing ----

    /// The venue most racing tests use. The two that read `dz_mbo_path_disagreement_total` name their
    /// own instead: that counter is process-global, so sharing a label would make their before/after
    /// deltas depend on test execution order.
    const L3_VENUE: &str = "HYPERLIQUID";

    /// One order-level change: the resting state of `order_id` after some venue event.
    fn order(action: BookAction, order_id: u64, price: f64, size: f64) -> BookChange {
        BookChange {
            action,
            side: BookSide::Bid,
            price,
            size,
            order_id,
        }
    }

    /// An arbiter whose one market is order-level and racing: `Coordinated` mode, and both paths
    /// registered as synced exactly as the Market-by-Order processor reports them.
    fn racing(
        venue: &'static str,
        paths: &[Transport],
    ) -> (Arbiter, broadcast::Receiver<Arc<FeedMessage>>) {
        let (tx, rx) = broadcast::channel(1024);
        let mut a = Arbiter::new(tx, TRADE_DEDUP_WINDOW);
        a.set_mode(venue, ArbitrationMode::Coordinated);
        // Wired exactly as `main.rs` wires it: a forced re-baseline republishes from this map.
        a.set_book_replay(Arc::new(std::sync::Mutex::new(BookReplay::default())));
        let key: MarketKey = mkey(venue, BOOK_INSTRUMENT);
        for &p in paths {
            a.set_book_synced(&key, p, true);
        }
        (a, rx)
    }

    /// One order-level batch for the market under test.
    fn l3_batch(venue: &str, changes: Vec<BookChange>, recv_ns: u64) -> FeedMessage {
        let FeedMessage::Book(mut b) = book(venue, BOOK_INSTRUMENT, changes, true, recv_ns) else {
            unreachable!()
        };
        b.symbol = "BTC".into();
        FeedMessage::Book(b)
    }

    fn disagreements(venue: &str) -> u64 {
        metrics()
            .mbo_path_disagreement
            .with_label_values(&[venue])
            .get()
    }

    /// Two publishers of a distributed venue deliver the same venue events. The first copy of each is
    /// published and the rest collapse, so a consumer sees each event once and always from whichever
    /// publisher was fastest for that event.
    #[test]
    fn order_events_collapse_across_publishers_keeping_first_arrival() {
        let (mut a, mut rx) = racing(L3_VENUE, &[path(1), path(2)]);
        let ev = |oid, size| vec![order(BookAction::Update, oid, 100.0, size)];

        a.emit(
            l3_batch(L3_VENUE, ev(7, 10.0), 1_000),
            path(1),
            TEST_CATEGORY,
        );
        a.emit(
            l3_batch(L3_VENUE, ev(7, 10.0), 1_100),
            path(2),
            TEST_CATEGORY,
        ); // the slower publisher's copy
        a.emit(
            l3_batch(L3_VENUE, ev(8, 4.0), 1_200),
            path(2),
            TEST_CATEGORY,
        ); // this one path 2 won
        a.emit(
            l3_batch(L3_VENUE, ev(8, 4.0), 1_300),
            path(1),
            TEST_CATEGORY,
        );

        let books = drain_books(&mut rx);
        assert_eq!(
            books.len(),
            2,
            "each venue event reaches the wire exactly once"
        );
        assert_eq!(books[0].changes[0].order_id, 7);
        assert_eq!(books[1].changes[0].order_id, 8);
    }

    /// Successive partial fills of one order share the id, action and resting price and differ only in
    /// the quantity left. Each is its own venue event: collapsing the second as a duplicate of the
    /// first would leave every consumer holding a quantity the venue has already reduced.
    #[test]
    fn successive_partial_fills_of_one_order_all_reach_the_wire() {
        let (mut a, mut rx) = racing(L3_VENUE, &[path(1), path(2)]);
        for (i, remaining) in [10.0, 6.0, 3.0].iter().enumerate() {
            let recv = 1_000 + i as u64;
            let batch = vec![order(BookAction::Update, 7, 100.0, *remaining)];
            a.emit(
                l3_batch(L3_VENUE, batch.clone(), recv),
                path(1),
                TEST_CATEGORY,
            );
            a.emit(l3_batch(L3_VENUE, batch, recv + 1), path(2), TEST_CATEGORY);
        }
        let sizes: Vec<f64> = drain_books(&mut rx)
            .iter()
            .map(|b| b.changes[0].size)
            .collect();
        assert_eq!(sizes, vec![10.0, 6.0, 3.0]);
    }

    /// A batch whose events are part new and part already delivered is republished with only the new
    /// ones. Passing it whole would re-deliver an order's absolute quantity after the wire moved on,
    /// walking the consumer's order back to a size the venue already reduced.
    #[test]
    fn a_partly_duplicate_batch_publishes_only_its_new_events() {
        let (mut a, mut rx) = racing(L3_VENUE, &[path(1), path(2)]);
        a.emit(
            l3_batch(
                L3_VENUE,
                vec![order(BookAction::Update, 7, 100.0, 6.0)],
                1_000,
            ),
            path(1),
            TEST_CATEGORY,
        );
        a.emit(
            l3_batch(
                L3_VENUE,
                vec![order(BookAction::Update, 7, 100.0, 3.0)],
                1_001,
            ),
            path(1),
            TEST_CATEGORY,
        );
        let _ = drain_books(&mut rx);

        // The slower path's batch carries the already-published 6.0 alongside a genuinely new order.
        a.emit(
            l3_batch(
                L3_VENUE,
                vec![
                    order(BookAction::Update, 7, 100.0, 6.0),
                    order(BookAction::Update, 9, 99.0, 1.0),
                ],
                1_002,
            ),
            path(2),
            TEST_CATEGORY,
        );
        let out = drain_books(&mut rx);
        assert_eq!(out.len(), 1);
        assert_eq!(
            out[0]
                .changes
                .iter()
                .map(|c| (c.order_id, c.size))
                .collect::<Vec<_>>(),
            vec![(9, 1.0)],
            "the stale copy of order 7 must not walk the consumer back to 6.0"
        );
    }

    /// A resting order only ever shrinks, so a publisher claiming more is resting than a peer already
    /// reported has missed a fill. The disagreement is counted rather than silently absorbed; what
    /// happens to the market afterwards is
    /// [`a_size_disagreement_forces_a_rebaseline_rather_than_a_guess`].
    #[test]
    fn a_content_disagreement_is_counted() {
        const VENUE: &str = "BookDriftCounted";
        let (mut a, mut rx) = racing(VENUE, &[path(1), path(2)]);
        let before = disagreements(VENUE);
        a.emit(
            l3_batch(VENUE, vec![order(BookAction::Update, 7, 100.0, 6.0)], 1_000),
            path(1),
            TEST_CATEGORY,
        );
        // path 2 missed the fill that took this order to 6, so it thinks 8 is resting.
        a.emit(
            l3_batch(VENUE, vec![order(BookAction::Update, 7, 100.0, 8.0)], 1_001),
            path(2),
            TEST_CATEGORY,
        );
        assert_eq!(drain_books(&mut rx).len(), 1);
        assert_eq!(disagreements(VENUE), before + 1);
    }

    fn forced_rebaselines(venue: &str, reason: &str) -> u64 {
        metrics()
            .mbo_forced_rebaselines
            .with_label_values(&[venue, reason])
            .get()
    }

    /// One batch removing `n` orders no path has added, which is how a scenario builds a large removed
    /// population without emitting one batch per order.
    fn removals(venue: &str, ids: std::ops::RangeInclusive<u64>, at: u64) -> FeedMessage {
        let changes = ids
            .map(|oid| order(BookAction::Delete, oid, 100.0, 0.0))
            .collect();
        l3_batch(venue, changes, at)
    }

    /// Two publishers disagreeing about a resting order's size proves one of them has drifted, and
    /// which is unknowable here. Publishing either is a guess — the larger rewinds the consumer past a
    /// fill the venue already applied, the smaller lets a forged size mute a real order — so the market
    /// stops being served from deltas and re-baselines instead.
    #[test]
    fn a_size_disagreement_forces_a_rebaseline_rather_than_a_guess() {
        const VENUE: &str = "BookDriftRebaseline";
        let (mut a, mut rx) = racing(VENUE, &[path(1), path(2)]);
        let (before_dis, before_forced) = (
            disagreements(VENUE),
            forced_rebaselines(VENUE, FORCED_DISAGREEMENT),
        );
        // Path 1 installs its book, so the gate has a complete one to republish.
        a.emit(
            l3_batch(
                VENUE,
                vec![clear_both(), order(BookAction::Update, 7, 100.0, 6.0)],
                1_000,
            ),
            path(1),
            TEST_CATEGORY,
        );
        let _ = drain_books(&mut rx);

        // Path 2 missed the fill that took order 7 to 6, so it claims 8 is resting.
        a.emit(
            l3_batch(VENUE, vec![order(BookAction::Update, 7, 100.0, 8.0)], 1_100),
            path(2),
            TEST_CATEGORY,
        );
        assert!(
            drain_books(&mut rx).is_empty(),
            "neither publisher's claim may reach the wire"
        );
        assert_eq!(disagreements(VENUE), before_dis + 1);
        assert_eq!(
            forced_rebaselines(VENUE, FORCED_DISAGREEMENT),
            before_forced + 1
        );

        // The next completed logical event re-baselines rather than resuming the delta feed, then
        // lands on top of it — the batch is published, just not onto a book nobody vouches for.
        a.emit(
            l3_batch(VENUE, vec![order(BookAction::Update, 9, 99.0, 1.0)], 1_200),
            path(1),
            TEST_CATEGORY,
        );
        let out = drain_books(&mut rx);
        assert_eq!(out.len(), 2);
        assert_eq!(out[0].changes[0].action, BookAction::Clear);
        assert!(out[0].last, "a re-baseline must terminate its own event");
        assert_eq!(out[1].changes[0].order_id, 9);
    }

    /// **Item E.** The degraded forced re-baseline — nothing complete to republish, so the consumer's
    /// book is emptied and rebuilt from the following batches — must leave the shared replay entry
    /// *present and complete*, not deleted. Deleting it strands `book_markets` and
    /// `StickyAuthority::last_admitted`, which is the pairing that forces a re-baseline; the order-level
    /// path never re-baselines of its own accord, so the recreated entry stays un-baselined and the
    /// market is invisible to every newly-connecting client. Applying the broadcast clear is both
    /// honest and complete: every live consumer was just told to discard.
    #[test]
    fn a_degraded_forced_rebaseline_leaves_the_replay_entry_bootstrappable() {
        const VENUE: &str = "BookDegradedReplay";
        let (tx, mut rx) = broadcast::channel(1024);
        let mut a = Arbiter::new(tx, TRADE_DEDUP_WINDOW);
        a.set_mode(VENUE, ArbitrationMode::Coordinated);
        let replay: BookSnapshot = Arc::new(std::sync::Mutex::new(BookReplay::default()));
        a.set_book_replay(replay.clone());
        let key: MarketKey = mkey(VENUE, BOOK_INSTRUMENT);
        for p in [path(1), path(2)] {
            a.set_book_synced(&key, p, true);
        }

        // Seeded partway through: no producer `Clear` has ever been folded in, so the accumulator holds
        // only what has moved since and cannot honestly be republished as full state.
        a.emit(
            l3_batch(VENUE, vec![order(BookAction::Update, 7, 100.0, 6.0)], 1_000),
            path(1),
            TEST_CATEGORY,
        );
        assert!(
            !crate::model::lock(&replay)
                .get(&key)
                .expect("the market is tracked")
                .baselined(),
            "the setup must reach the degraded path, not the complete one"
        );
        // Path 2 disagrees about order 7's resting size, forcing the re-baseline.
        a.emit(
            l3_batch(VENUE, vec![order(BookAction::Update, 7, 100.0, 8.0)], 1_100),
            path(2),
            TEST_CATEGORY,
        );
        let _ = drain_books(&mut rx);
        a.emit(
            l3_batch(VENUE, vec![order(BookAction::Update, 9, 99.0, 1.0)], 1_200),
            path(1),
            TEST_CATEGORY,
        );
        let out = drain_books(&mut rx);
        assert_eq!(
            out.first().map(|b| b.changes[0].action),
            Some(BookAction::Clear),
            "the consumer must be told to discard"
        );
        let guard = crate::model::lock(&replay);
        let acc = guard
            .get(&key)
            .expect("the replay entry must survive the degraded clear");
        assert!(
            acc.baselined(),
            "after a broadcast clear the accumulator IS the whole book, so it must say so"
        );
    }

    /// A forged publisher can raise a disagreement against any real order for the price of one datagram,
    /// so the re-baseline that follows must republish what the wire agreed on and never the raising
    /// path's own book — otherwise the cheapest input on the wire buys wholesale replacement of a
    /// market's book with a fabricated one.
    #[test]
    fn a_forced_rebaseline_republishes_the_wire_not_a_paths_own_book() {
        const VENUE: &str = "BookForgedInjection";
        let (mut a, mut rx) = racing(VENUE, &[path(1), path(2)]);
        a.emit(
            l3_batch(
                VENUE,
                vec![clear_both(), order(BookAction::Update, 1, 100.0, 5.0)],
                1_000,
            ),
            path(1),
            TEST_CATEGORY,
        );
        a.emit(
            l3_batch(VENUE, vec![order(BookAction::Update, 2, 99.0, 4.0)], 1_100),
            path(1),
            TEST_CATEGORY,
        );
        // The forged path's own snapshot is suppressed while a peer serves, then it claims ten times the
        // resting quantity the wire holds for a real order.
        a.emit(
            l3_batch(
                VENUE,
                vec![clear_both(), order(BookAction::Update, 999, 1.0, 7.0)],
                1_200,
            ),
            path(2),
            TEST_CATEGORY,
        );
        a.emit(
            l3_batch(
                VENUE,
                vec![order(BookAction::Update, 1, 100.0, 50.0)],
                1_300,
            ),
            path(2),
            TEST_CATEGORY,
        );
        let _ = drain_books(&mut rx);

        // And discharges the flag it raised.
        a.emit(
            l3_batch(VENUE, vec![order(BookAction::Update, 3, 98.0, 1.0)], 1_400),
            path(2),
            TEST_CATEGORY,
        );
        let out = drain_books(&mut rx);
        let published: Vec<(u64, f64)> = out
            .iter()
            .flat_map(|b| b.changes.iter().map(|c| (c.order_id, c.size)))
            .collect();
        assert_eq!(
            published,
            vec![(0, 0.0), (1, 5.0), (2, 4.0), (3, 1.0)],
            "the wire's own book, then the triggering batch onto it"
        );
    }

    /// A book far larger than the guard's cap must stay proportional: each published change costs one
    /// input change. Re-baselining republishes the whole book, so a mechanism that re-paths itself —
    /// through its own seeding, say — turns a 44k-order market into a republish every other batch, and
    /// no test whose book fits inside the cap can see it.
    #[test]
    fn a_book_larger_than_the_guard_stays_proportional_to_its_input() {
        const VENUE: &str = "BookOverCapProportional";
        const ORDERS: u64 = MAX_SEEN_ORDER_EVENTS as u64 * 2;
        let (mut a, mut rx) = racing(VENUE, &[path(1)]);
        a.set_book_dedup_window(1_000);
        let mut install = vec![clear_both()];
        install.extend((1..=ORDERS).map(|oid| order(BookAction::Update, oid, 100.0, 1.0)));
        a.emit(l3_batch(VENUE, install, 1_000), path(1), TEST_CATEGORY);
        // Spaced well outside the window, so nothing a peer could be racing is ever evicted: every
        // force here would be the seeding of the install re-arming the guard against itself.
        for oid in 1..=ORDERS {
            a.emit(
                l3_batch(
                    VENUE,
                    vec![order(BookAction::Update, oid, 100.0, 2.0)],
                    2_000 + oid * 10_000,
                ),
                path(1),
                TEST_CATEGORY,
            );
        }
        let published: usize = drain_books(&mut rx).iter().map(|b| b.changes.len()).sum();
        let key: MarketKey = mkey(VENUE, BOOK_INSTRUMENT);
        assert!(
            !a.book_markets[&key].rebaseline,
            "a re-baseline's own seeding must not re-path the gate that discharged it"
        );
        assert!(
            published <= (ORDERS as usize + 1) * 2,
            "{published} changes published for {ORDERS} input changes"
        );
    }

    /// The order-level state a consumer holds after applying everything the arbiter published: order id
    /// to resting size, with a `Clear` emptying it exactly as PROTOCOL.md tells a consumer to.
    fn consumer_book(rx: &mut broadcast::Receiver<Arc<FeedMessage>>) -> BTreeMap<u64, f64> {
        let mut book = BTreeMap::new();
        for b in drain_books(rx) {
            for c in &b.changes {
                match c.action {
                    BookAction::Clear => book.clear(),
                    _ if c.size == 0.0 => {
                        book.remove(&c.order_id);
                    }
                    _ => {
                        book.insert(c.order_id, c.size);
                    }
                }
            }
        }
        book
    }

    /// A forced re-baseline republishes the pointwise-minimum view of every path, which belongs to no
    /// single path. Stamping the path whose batch discharged the flag as the floor's owner exempts it
    /// from the gate — so the path that raised the disagreement re-asserts the very size the
    /// re-baseline was called to correct, and the consumer ends up holding it after all.
    #[test]
    fn the_path_that_discharges_a_rebaseline_does_not_own_the_floor_it_seeds() {
        const VENUE: &str = "BookRebaselineOwner";
        let (mut a, mut rx) = racing(VENUE, &[path(1), path(2)]);
        // Path 1's book: order 1 rests at 5, then a fill takes it to 2.
        a.emit(
            l3_batch(
                VENUE,
                vec![clear_both(), order(BookAction::Update, 1, 100.0, 5.0)],
                1_000,
            ),
            path(1),
            TEST_CATEGORY,
        );
        a.emit(
            l3_batch(VENUE, vec![order(BookAction::Update, 1, 100.0, 2.0)], 1_100),
            path(1),
            TEST_CATEGORY,
        );
        // Path 2 missed the fill and still claims 5 — withheld, and the market must re-baseline.
        a.emit(
            l3_batch(VENUE, vec![order(BookAction::Update, 1, 100.0, 5.0)], 1_200),
            path(2),
            TEST_CATEGORY,
        );
        // Path 2's next batch discharges the flag, then it repeats its stale claim.
        a.emit(
            l3_batch(VENUE, vec![order(BookAction::Update, 8, 99.0, 1.0)], 1_300),
            path(2),
            TEST_CATEGORY,
        );
        a.emit(
            l3_batch(VENUE, vec![order(BookAction::Update, 1, 100.0, 5.0)], 1_400),
            path(2),
            TEST_CATEGORY,
        );
        assert_eq!(
            consumer_book(&mut rx).get(&1),
            Some(&2.0),
            "a discharged re-baseline must not hand the raising path a free pass on its own claim"
        );
    }

    /// A forced re-baseline's rate limit is its own quantity, not the dedup window's. The two shared a
    /// number until the window was widened for its dedup reach — which is right for that job and
    /// silently quadrupled how much of a real disagreement's feed is skipped, since a batch withheld
    /// here is lost rather than delayed. A window set far below the limit must not shorten it.
    #[test]
    fn the_rebaseline_rate_limit_does_not_follow_the_dedup_window() {
        const VENUE: &str = "BookRebaselineRate";
        let (mut a, mut rx) = racing(VENUE, &[path(1), path(2)]);
        // A microsecond: were the limit still this value, the second re-baseline below would go out.
        a.set_book_dedup_window(1_000);
        let key: MarketKey = mkey(VENUE, BOOK_INSTRUMENT);
        let claim = |p, size, at| {
            (
                l3_batch(VENUE, vec![order(BookAction::Update, 1, 100.0, size)], at),
                p,
            )
        };
        a.emit(
            l3_batch(
                VENUE,
                vec![clear_both(), order(BookAction::Update, 1, 100.0, 5.0)],
                1_000,
            ),
            path(1),
            TEST_CATEGORY,
        );
        let (m, p) = claim(path(1), 2.0, 1_100); // the fill path 2 misses
        a.emit(m, p, TEST_CATEGORY);
        let (m, p) = claim(path(2), 5.0, 1_200); // disagreement -> the market must re-baseline
        a.emit(m, p, TEST_CATEGORY);
        a.emit(
            l3_batch(VENUE, vec![order(BookAction::Update, 8, 99.0, 1.0)], 1_300),
            path(2),
            TEST_CATEGORY,
        );
        assert!(
            !a.book_markets[&key].rebaseline,
            "the first re-baseline is served"
        );
        // Path 2 repeats its stale claim, raising the flag a second time inside the rate limit.
        let (m, p) = claim(path(2), 5.0, 1_400);
        a.emit(m, p, TEST_CATEGORY);
        assert!(a.book_markets[&key].rebaseline, "and it is raised again");
        a.emit(
            l3_batch(VENUE, vec![order(BookAction::Update, 9, 98.0, 1.0)], 1_500),
            path(1),
            TEST_CATEGORY,
        );
        assert!(
            a.book_markets[&key].rebaseline,
            "a second re-baseline inside the limit is withheld whatever the dedup window is set to"
        );
        assert!(
            !consumer_book(&mut rx).contains_key(&9),
            "and the batch that would have discharged it is withheld with it"
        );
    }

    /// Evicting a live floor costs the guard nothing — the order's next update re-seeds it — so a book
    /// far larger than the cap streams normally instead of re-baselining on every order it adds.
    #[test]
    fn evicting_a_live_floor_does_not_force_a_rebaseline() {
        const VENUE: &str = "BookGuardAged";
        let (mut a, mut rx) = racing(VENUE, &[path(1)]);
        a.set_book_dedup_window(1_000);
        for oid in 1..=(MAX_GUARDED_ORDERS as u64 + 64) {
            a.emit(
                l3_batch(
                    VENUE,
                    vec![order(BookAction::Update, oid, 100.0, 1.0)],
                    oid * 10_000,
                ),
                path(1),
                TEST_CATEGORY,
            );
        }
        let _ = drain_books(&mut rx);
        let key: MarketKey = mkey(VENUE, BOOK_INSTRUMENT);
        assert!(!a.book_markets[&key].rebaseline);
    }

    /// The process-wide budget is a running total, so every path that adds or drops a removed entry
    /// has to mirror it. A slip leaks the budget, and a leaked budget sheds from markets that did
    /// nothing — the same class of bug `pricebook`'s `buffered_total` is pinned against.
    #[test]
    fn guarded_tombstones_are_counted_exactly() {
        const VENUE: &str = "BookGuardBudget";
        let (mut a, mut rx) = racing(VENUE, &[path(1), path(2)]);
        a.set_book_dedup_window(1_000);
        let key: MarketKey = mkey(VENUE, BOOK_INSTRUMENT);
        let truth = |a: &Arbiter| -> usize {
            a.book_events
                .values()
                .map(|e| e.resting.values().filter(|s| s.removed()).count())
                .sum()
        };
        // Every mutation path: a removal, an order re-added over its own tombstone, a re-baseline
        // seeding one back to life, a market reset, and the market being dropped outright.
        for (i, step) in [
            vec![order(BookAction::Update, 1, 100.0, 1.0)],
            vec![order(BookAction::Delete, 1, 100.0, 0.0)],
            vec![order(BookAction::Delete, 2, 100.0, 0.0)],
            vec![order(BookAction::Update, 1, 100.0, 3.0)],
            vec![clear_both(), order(BookAction::Update, 2, 100.0, 4.0)],
            vec![order(BookAction::Delete, 2, 100.0, 0.0)],
        ]
        .into_iter()
        .enumerate()
        {
            a.emit(
                l3_batch(VENUE, step, 1_000 + i as u64 * 10_000),
                path(1),
                TEST_CATEGORY,
            );
            assert_eq!(a.guard.held, truth(&a), "after step {i}");
        }
        let _ = drain_books(&mut rx);
        a.reset_book_events_for_market(&key);
        assert_eq!(a.guard.held, 0, "a market's reset returns its tombstones");
    }

    /// A re-baseline replaces the consumer's book, so prior *events* are no longer duplicates — but the
    /// record of which orders are dead must survive it, or a peer's stale `Add` resurrects one.
    #[test]
    fn a_rebaseline_keeps_the_resurrection_guard() {
        const VENUE: &str = "BookRebaselineGuard";
        let (mut a, mut rx) = racing(VENUE, &[path(1), path(2)]);
        a.set_book_dedup_window(1_000);
        let add = vec![order(BookAction::Update, 7, 100.0, 6.0)];
        a.emit(l3_batch(VENUE, add.clone(), 1_000), path(1), TEST_CATEGORY);
        a.emit(
            l3_batch(VENUE, vec![order(BookAction::Delete, 7, 100.0, 0.0)], 1_100),
            path(1),
            TEST_CATEGORY,
        );
        // Path 1 gaps and recovers; its snapshot does not contain the dead order 7.
        a.emit(
            l3_batch(
                VENUE,
                vec![clear_both(), order(BookAction::Update, 9, 99.0, 1.0)],
                1_200,
            ),
            path(1),
            TEST_CATEGORY,
        );
        let _ = drain_books(&mut rx);

        // The slow path's only copy of the add, long after both.
        a.emit(l3_batch(VENUE, add, 9_000_000), path(2), TEST_CATEGORY);
        assert!(
            drain_books(&mut rx).is_empty(),
            "a re-baseline must not reopen the resurrection path"
        );
    }

    /// A re-baseline republishes the wire's own book unfiltered, so an order it names is one the
    /// consumer now holds — even one the guard has tombstoned. Refusing to seed it leaves the guard
    /// rejecting every later change to an order every consumer can see, and the consumer holding a
    /// quantity the venue has already reduced.
    #[test]
    fn a_rebaseline_seeds_an_order_it_had_tombstoned() {
        const VENUE: &str = "BookRebaselineTombstoned";
        let (mut a, mut rx) = racing(VENUE, &[path(1)]);
        a.emit(
            l3_batch(
                VENUE,
                vec![clear_both(), order(BookAction::Update, 7, 100.0, 5.0)],
                1_000,
            ),
            path(1),
            TEST_CATEGORY,
        );
        a.emit(
            l3_batch(VENUE, vec![order(BookAction::Delete, 7, 100.0, 0.0)], 1_100),
            path(1),
            TEST_CATEGORY,
        );
        // The path gaps and recovers, and its book still holds order 7 — so the fill that follows must
        // land on the consumer's copy of it.
        a.emit(
            l3_batch(
                VENUE,
                vec![clear_both(), order(BookAction::Update, 7, 100.0, 5.0)],
                1_200,
            ),
            path(1),
            TEST_CATEGORY,
        );
        a.emit(
            l3_batch(VENUE, vec![order(BookAction::Update, 7, 100.0, 3.0)], 1_300),
            path(1),
            TEST_CATEGORY,
        );
        assert_eq!(
            consumer_book(&mut rx).get(&7),
            Some(&3.0),
            "a consumer must not be left holding a quantity the venue already reduced"
        );
    }

    /// A re-baseline's own orders seed the resting floor, so a peer claiming more than the snapshot
    /// holds is still caught as drift rather than read as an unseen order.
    #[test]
    fn a_rebaseline_seeds_the_guard_with_its_own_orders() {
        const VENUE: &str = "BookRebaselineSeed";
        let (mut a, mut rx) = racing(VENUE, &[path(1), path(2)]);
        let before = disagreements(VENUE);
        a.emit(
            l3_batch(
                VENUE,
                vec![clear_both(), order(BookAction::Update, 9, 99.0, 5.0)],
                1_000,
            ),
            path(1),
            TEST_CATEGORY,
        );
        let _ = drain_books(&mut rx);

        a.emit(
            l3_batch(VENUE, vec![order(BookAction::Update, 9, 99.0, 8.0)], 1_100),
            path(2),
            TEST_CATEGORY,
        );
        assert!(drain_books(&mut rx).is_empty());
        assert_eq!(disagreements(VENUE), before + 1);
    }

    /// A publisher that has gone away must not hold a market's re-baseline hostage. Its departure is
    /// known the moment its receiver deregisters; waiting out [`PEER_SERVING_NS`] wedges the surviving
    /// path, because a suppressed re-baseline is never retried.
    #[test]
    fn a_departed_publisher_does_not_suppress_a_peers_rebaseline() {
        const VENUE: &str = "BookDepartedPeer";
        let (mut a, mut rx) = racing(VENUE, &[path(1)]);
        a.emit(
            l3_batch(VENUE, vec![order(BookAction::Update, 1, 100.0, 1.0)], 1_000),
            path(1),
            TEST_CATEGORY,
        );
        let _ = drain_books(&mut rx);

        a.forget_publisher_books(TEST_CATEGORY, path(1));
        a.emit(
            l3_batch(
                VENUE,
                vec![clear_both(), order(BookAction::Update, 7, 100.0, 6.0)],
                1_100,
            ),
            path(2),
            TEST_CATEGORY,
        );
        assert_eq!(
            drain_books(&mut rx).len(),
            1,
            "the departed path's serving claim went with its receiver"
        );
    }

    /// A shrinking sequence across two paths is an ordinary race, not drift: whichever path delivers the
    /// smaller remainder first simply won that event.
    #[test]
    fn an_interleaved_race_is_not_a_disagreement() {
        const VENUE: &str = "BookRaceNotDrift";
        let (mut a, mut rx) = racing(VENUE, &[path(1), path(2)]);
        let before = disagreements(VENUE);
        a.emit(
            l3_batch(VENUE, vec![order(BookAction::Update, 7, 100.0, 6.0)], 1_000),
            path(1),
            TEST_CATEGORY,
        );
        a.emit(
            l3_batch(VENUE, vec![order(BookAction::Update, 7, 100.0, 3.0)], 1_001),
            path(2),
            TEST_CATEGORY,
        );
        assert_eq!(drain_books(&mut rx).len(), 2);
        assert_eq!(disagreements(VENUE), before);
    }

    /// With one live publisher the racing path is a pass-through: no stall, no waiting for a peer.
    #[test]
    fn a_single_publisher_streams_unimpeded() {
        let (mut a, mut rx) = racing(L3_VENUE, &[path(1)]);
        for oid in 1..=5u64 {
            a.emit(
                l3_batch(
                    L3_VENUE,
                    vec![order(BookAction::Update, oid, 100.0, 1.0)],
                    1_000 + oid,
                ),
                path(1),
                TEST_CATEGORY,
            );
        }
        assert_eq!(drain_books(&mut rx).len(), 5);
    }

    /// A late copy of an order the market has already published as **gone** is refused however long
    /// after the fact it arrives — the guard order-level racing rests on. The peer's own book still
    /// holds the order (it has not processed the cancel yet), so nothing upstream of the merge point can
    /// see this: only here, where the two publishers share an identity, is it visible.
    #[test]
    fn a_late_copy_cannot_resurrect_a_deleted_order() {
        const VENUE: &str = "BookResurrection";
        let (mut a, mut rx) = racing(VENUE, &[path(1), path(2)]);
        let before = metrics()
            .book_resurrections_dropped
            .with_label_values(&[VENUE])
            .get();
        a.set_book_dedup_window(1_000);
        let add = vec![order(BookAction::Update, 7, 100.0, 6.0)];
        a.emit(l3_batch(VENUE, add.clone(), 1_000), path(1), TEST_CATEGORY);
        a.emit(
            l3_batch(VENUE, vec![order(BookAction::Delete, 7, 100.0, 0.0)], 1_100),
            path(1),
            TEST_CATEGORY,
        );
        let _ = drain_books(&mut rx);

        // The lagging path's own copy of the add, far past the dedup window.
        a.emit(l3_batch(VENUE, add, 9_000_000), path(2), TEST_CATEGORY);
        assert!(
            drain_books(&mut rx).is_empty(),
            "a dead order must not be re-added"
        );
        assert_eq!(
            metrics()
                .book_resurrections_dropped
                .with_label_values(&[VENUE])
                .get(),
            before + 1
        );
    }

    /// A repeat of the removal itself is not a resurrection: it is a no-op the consumer absorbs, so it
    /// goes out rather than being silently withheld.
    #[test]
    fn a_repeated_removal_is_not_treated_as_a_resurrection() {
        const VENUE: &str = "BookRepeatDelete";
        let (mut a, mut rx) = racing(VENUE, &[path(1), path(2)]);
        a.set_book_dedup_window(1_000);
        let gone = vec![order(BookAction::Delete, 7, 100.0, 0.0)];
        a.emit(
            l3_batch(VENUE, vec![order(BookAction::Update, 7, 100.0, 6.0)], 1_000),
            path(1),
            TEST_CATEGORY,
        );
        a.emit(l3_batch(VENUE, gone.clone(), 1_100), path(1), TEST_CATEGORY);
        let _ = drain_books(&mut rx);
        a.emit(l3_batch(VENUE, gone, 9_000_000), path(2), TEST_CATEGORY);
        assert_eq!(drain_books(&mut rx).len(), 1);
    }

    /// A copy arriving past the window for a **live** order is a redundant emission at worst, which is
    /// why the window is a cost knob rather than a correctness parameter.
    #[test]
    fn a_copy_past_the_window_re_emits_rather_than_corrupting() {
        let (mut a, mut rx) = racing(L3_VENUE, &[path(1), path(2)]);
        a.set_book_dedup_window(1_000);
        let ev = vec![order(BookAction::Update, 7, 100.0, 6.0)];
        a.emit(
            l3_batch(L3_VENUE, ev.clone(), 1_000),
            path(1),
            TEST_CATEGORY,
        );
        a.emit(
            l3_batch(L3_VENUE, ev.clone(), 1_500),
            path(2),
            TEST_CATEGORY,
        ); // inside the window -> collapsed
        assert_eq!(drain_books(&mut rx).len(), 1);
        a.emit(l3_batch(L3_VENUE, ev, 9_000), path(2), TEST_CATEGORY); // past it -> re-emitted
        assert_eq!(drain_books(&mut rx).len(), 1);
    }

    /// A recovering publisher must not wipe a consumer that a healthy peer is serving, so its
    /// `Clear`-led re-baseline is dropped while a peer is both synced and actually reaching the wire.
    #[test]
    fn a_rebaseline_is_suppressed_while_a_peer_is_serving() {
        let (mut a, mut rx) = racing(L3_VENUE, &[path(1)]);
        let key: MarketKey = mkey(L3_VENUE, BOOK_INSTRUMENT);
        a.set_book_synced(&key, path(2), false);
        // Path 1 is serving: a claim from a path that has published nothing does not suppress.
        a.emit(
            l3_batch(
                L3_VENUE,
                vec![order(BookAction::Update, 1, 100.0, 1.0)],
                1_000,
            ),
            path(1),
            TEST_CATEGORY,
        );
        let _ = drain_books(&mut rx);

        a.emit(
            l3_batch(
                L3_VENUE,
                vec![clear_both(), order(BookAction::Update, 7, 100.0, 6.0)],
                1_100,
            ),
            path(2),
            TEST_CATEGORY,
        );
        assert!(
            drain_books(&mut rx).is_empty(),
            "path 1 is serving this market"
        );
    }

    /// A publisher that reports itself synced and then never reaches the wire — drained host, withdrawn
    /// group, a forged publisher that went quiet — must not suppress the surviving path's re-baseline. A
    /// re-baseline is this product's only self-heal, so a claim that never expires wedges the market for
    /// the life of the process.
    #[test]
    fn a_claim_from_a_publisher_that_never_serves_does_not_suppress() {
        let (mut a, mut rx) = racing(L3_VENUE, &[path(1)]);
        let key: MarketKey = mkey(L3_VENUE, BOOK_INSTRUMENT);
        a.set_book_synced(&key, path(2), true);
        let _ = drain_books(&mut rx);

        a.emit(
            l3_batch(
                L3_VENUE,
                vec![clear_both(), order(BookAction::Update, 7, 100.0, 6.0)],
                1_000,
            ),
            path(1),
            TEST_CATEGORY,
        );
        assert_eq!(drain_books(&mut rx).len(), 1);
    }

    /// A market evicted from the tracked set must not silently revert to the single-path authority: its
    /// next order-level batch re-establishes the routing from its own content.
    #[test]
    fn an_evicted_market_still_routes_as_order_level() {
        const VENUE: &str = "BookEvictedRouting";
        let (mut a, mut rx) = racing(VENUE, &[path(1), path(2)]);
        let key: MarketKey = mkey(VENUE, BOOK_INSTRUMENT);
        a.reset_book_for_market(&key);
        let _ = drain_books(&mut rx);

        let ev = vec![order(BookAction::Update, 7, 100.0, 6.0)];
        a.emit(l3_batch(VENUE, ev.clone(), 1_000), path(1), TEST_CATEGORY);
        a.emit(l3_batch(VENUE, ev, 1_100), path(2), TEST_CATEGORY);
        assert_eq!(
            drain_books(&mut rx).len(),
            1,
            "the peer's copy must still collapse, not be gated by path election"
        );
    }

    /// With every publisher recovering there is nothing to protect, so the re-baseline goes out — and
    /// exactly once, however many publishers recover together, because the path that publishes reports
    /// itself synced before doing so.
    #[test]
    fn simultaneous_recoveries_produce_exactly_one_rebaseline() {
        let (mut a, mut rx) = racing(L3_VENUE, &[]);
        let key: MarketKey = mkey(L3_VENUE, BOOK_INSTRUMENT);
        a.set_book_synced(&key, path(1), false);
        a.set_book_synced(&key, path(2), false);
        let _ = drain_books(&mut rx);

        let rebaseline = vec![clear_both(), order(BookAction::Update, 7, 100.0, 6.0)];
        // Each path reports itself synced as it installs its snapshot, then publishes.
        a.set_book_synced(&key, path(1), true);
        a.emit(
            l3_batch(L3_VENUE, rebaseline.clone(), 1_000),
            path(1),
            TEST_CATEGORY,
        );
        a.set_book_synced(&key, path(2), true);
        a.emit(
            l3_batch(L3_VENUE, rebaseline, 1_001),
            path(2),
            TEST_CATEGORY,
        );
        assert_eq!(drain_books(&mut rx).len(), 1);
    }

    /// The racing window is bounded by event count as well as by time, so a publisher that stalls the
    /// clock cannot grow one market's state without limit. `order_id` is wire-supplied and the wire is
    /// unauthenticated, so this is a bound on attacker-supplied keys, not a tuning figure.
    ///
    /// It covers the live half only. The **removed** half is no longer bounded by a count at all — the
    /// channel's retention window sizes it (`the_removed_population_tracks_the_window_not_the_lag`)
    /// and [`MAX_TOMBSTONES_TOTAL`] backstops it
    /// (`the_process_wide_ceiling_forgets_rather_than_growing`).
    #[test]
    fn the_racing_window_is_bounded_by_event_count() {
        let (mut a, mut rx) = racing(L3_VENUE, &[path(1)]);
        for oid in 0..(MAX_SEEN_ORDER_EVENTS as u64 + 512) {
            a.emit(
                l3_batch(
                    L3_VENUE,
                    vec![order(BookAction::Update, oid + 1, 100.0, 1.0)],
                    1_000,
                ),
                path(1),
                TEST_CATEGORY,
            );
        }
        let _ = drain_books(&mut rx);
        let key: MarketKey = mkey(L3_VENUE, BOOK_INSTRUMENT);
        let events = &a.book_events[&key];
        assert!(events.seen.len() <= MAX_SEEN_ORDER_EVENTS);
        assert!(events.resting.len() <= MAX_SEEN_ORDER_EVENTS);
    }

    /// The process-wide ceiling is a backstop the retention window should keep unreachable, but the
    /// wire decides the removal rate, so crossing it must cost entries rather than memory. It is
    /// charged to the market being admitted, which makes it **advisory** — a market holding nothing to
    /// forget leaves the process over the ceiling — so this asserts the shed happened, not that the
    /// total came under.
    #[test]
    fn the_process_wide_ceiling_forgets_rather_than_growing() {
        const VENUE: &str = "BookCeiling";
        const OVER: u64 = MAX_TOMBSTONES_TOTAL as u64 + 4_096;
        let (mut a, mut rx) = racing(VENUE, &[path(1)]);
        a.set_book_guard(BookGuardConfig::DEFAULT);
        let key: MarketKey = mkey(VENUE, BOOK_INSTRUMENT);
        // One batch, one venue stamp: nothing here is old enough for the frontier to forget, so the
        // ceiling is the only thing that can bind.
        a.emit(removals(VENUE, 1..=OVER, 1_000), path(1), TEST_CATEGORY);
        let _ = drain_books(&mut rx);
        let held = a.book_events[&key].n_dead;
        assert!(
            held <= MAX_TOMBSTONES_TOTAL,
            "{held} removed entries held against a ceiling of {MAX_TOMBSTONES_TOTAL}"
        );
        assert_eq!(a.guard.held, held);
    }

    /// The channel clocks are keyed on the wire's `(source, category, channel_id)`, so a forged feed
    /// must cost evictions rather than memory. Losing a clock degrades that channel to "frontier
    /// unset", which its next batch re-seeds.
    ///
    /// Driven across venues rather than channels: a `channel_id` is a `u8`, so the 256 that exist
    /// cannot reach a cap this far above them, while the venue is the wire Source ID's name and is
    /// bounded only by [`crate::ingest::sources::MAX_UNREGISTERED_SOURCES`].
    #[test]
    fn the_channel_clocks_are_bounded() {
        let (tx, mut rx) = broadcast::channel(1024);
        let mut a = Arbiter::new(tx, TRADE_DEDUP_WINDOW);
        for n in 0..(MAX_CHANNEL_CLOCKS + 8) {
            let venue = format!("BookClockBound{n}");
            a.emit(
                l3_batch_at(
                    &venue,
                    vec![order(BookAction::Update, 1, 100.0, 1.0)],
                    1_000,
                    1_000,
                ),
                path(1),
                TEST_CATEGORY,
            );
        }
        let _ = drain_books(&mut rx);
        // Equality, not `<=`: the loop overflows the cap, so anything short of it means the batches
        // stopped reaching the clock at all and the bound is no longer under test.
        assert_eq!(a.channel_clocks.len(), MAX_CHANNEL_CLOCKS);
        assert_eq!(a.channel_clock_order.len(), MAX_CHANNEL_CLOCKS);
    }

    /// A batch the **anchor** refused leaves the clock unset, so there is no newest stamp to hold it
    /// down to. Falling back to the raw value there hands the far-future stamp straight to the rules
    /// it was filtered out of, and every genuine later change to the order it names is then refused
    /// as stale for as long as the entry survives.
    ///
    /// Driven through a session boundary rather than a cold start: a *fresh* clock has never been
    /// written, so the re-seat hatch fires on its first batch and seeds it from the anchor's own cap.
    /// A session unset stamps both waits, which is what leaves the window this is about open.
    #[test]
    fn a_far_future_batch_on_an_unset_clock_does_not_freeze_the_orders_it_touches() {
        const VENUE: &str = "BookFrontierUnsetClock";
        let (mut a, mut rx) = racing(VENUE, &[path(1), path(2)]);
        a.set_book_guard(BookGuardConfig::DEFAULT);
        let key: MarketKey = mkey(VENUE, BOOK_INSTRUMENT);
        let base = now_ns();
        a.emit(
            l3_batch_at(
                VENUE,
                vec![order(BookAction::Update, 1, 100.0, 1.0)],
                base,
                base,
            ),
            path(1),
            TEST_CATEGORY,
        );
        a.reset_book_session_for_market(&key);
        let _ = drain_books(&mut rx);
        // The new session's first batch, stamped ten years ahead.
        a.emit(
            l3_batch_at(
                VENUE,
                vec![order(BookAction::Update, 5, 100.0, 10.0)],
                base + 315_360_000_000_000_000,
                base,
            ),
            path(2),
            TEST_CATEGORY,
        );
        // The venue then fills that order down, past the skew the anchor tolerates.
        for (i, size) in [9.0, 8.0, 7.0].into_iter().enumerate() {
            let t = base + 6_000_000_000 + i as u64 * 1_000_000_000;
            a.emit(
                l3_batch_at(VENUE, vec![order(BookAction::Update, 5, 100.0, size)], t, t),
                path(1),
                TEST_CATEGORY,
            );
        }
        assert_eq!(
            consumer_book(&mut rx).get(&5),
            Some(&7.0),
            "the venue's own fills must reach the consumer"
        );
    }

    /// A host clock running behind venue time by more than the skew anchors **every** batch on a
    /// channel. The anchor path must still feed the hatch, or `newest_ts` freezes, the frontier
    /// forgets nothing, and the population grows to the process ceiling because of an NTP step.
    #[test]
    fn a_host_clock_behind_the_venue_still_re_seats_the_frontier() {
        let cfg = BookGuardConfig {
            reseat_after_ns: 20_000_000,
            ..BookGuardConfig::DEFAULT
        };
        let wall = 1_000_000_000_000_000;
        let venue = wall + 3_600_000_000_000;
        let mut clock = ChannelClock::default();
        let mut now = 0u64;
        for i in 0..40u64 {
            assert_eq!(
                clock.observe(venue + i * 1_000_000_000, now, wall, &cfg),
                Some(BOUND_ANCHOR),
                "every stamp here is past the anchor, and must be attributed to it — \
                 widening --arb-book-ts-jump-secs cannot answer this case"
            );
            now += 1_000_000;
            if clock.reseat(now, &cfg) {
                assert_eq!(
                    clock.newest_ts,
                    Some(wall + MAX_FUTURE_SKEW_NS),
                    "re-seated onto the host clock, which is the only honest reference left"
                );
                assert!(
                    clock.frontier(&cfg).is_some(),
                    "without a frontier nothing is ever forgotten"
                );
                return;
            }
        }
        panic!("a channel whose host clock runs behind never re-seats, so it never forgets");
    }

    /// The crawl trigger, driven directly. `observe` and `reseat` take `now`, so the interleaving
    /// that starves the movement-keyed wait is exact here rather than a race against the host — which
    /// is what the emit-altitude scenario above cannot be.
    #[test]
    fn a_crawling_advance_keeps_only_the_movement_wait_fresh() {
        let cfg = BookGuardConfig {
            reseat_after_ns: 20_000_000,
            ..BookGuardConfig::DEFAULT
        };
        // Far above every stamp below, so the host-clock anchor never fires and only the two waits
        // decide anything.
        let wall = 1_000_000_000_000_000;
        let mut clock = ChannelClock::default();
        let mut now = 0u64;
        clock.observe(1_000, now, wall, &cfg);
        for i in 1..=40u64 {
            now += 1_000_000;
            // The honest path, far ahead of the crawl and inside the anchor: refused as an advance,
            // and attributed to the jump bound rather than the anchor — this is the unit-mismatch
            // shape, where the path that is *right* is the one being refused.
            assert_eq!(
                clock.observe(500_000_000_000 + i, now, wall, &cfg),
                Some(BOUND_JUMP)
            );
            // The crawler's own microsecond step, accepted — which is what keeps the movement wait
            // fresh for as long as it keeps sending.
            assert_eq!(clock.observe(1_000 + i * 1_000, now, wall, &cfg), None);
            assert!(
                now.saturating_sub(clock.moved_at) < cfg.reseat_after_ns,
                "the movement wait must stay fresh, or this measures the wrong trigger"
            );
            if clock.reseat(now, &cfg) {
                assert!(
                    now >= cfg.reseat_after_ns,
                    "re-seated before the wait elapsed"
                );
                assert!(
                    clock.newest_ts.is_some_and(|t| t >= 500_000_000_000),
                    "re-seated onto the crawl rather than onto the channel"
                );
                return;
            }
        }
        panic!("the frontier never re-seated past a crawling clock");
    }

    /// The guard's two bounds are not independent, and both ways of getting them wrong read as a
    /// channel-wide outage with no metric saying why.
    #[test]
    fn a_guard_config_whose_bounds_contradict_is_refused() {
        let ok = BookGuardConfig::DEFAULT;
        assert!(ok.validate().is_ok());
        assert!(BookGuardConfig {
            max_ts_jump_ns: ok.retention_ns,
            ..ok
        }
        .validate()
        .is_err());
        assert!(BookGuardConfig {
            retention_ns: MAX_FUTURE_SKEW_NS,
            max_ts_jump_ns: 1_000_000_000,
            ..ok
        }
        .validate()
        .is_err());
    }

    /// A batch refused for being past the frontier creates **no** per-market state. `book_events` is
    /// evicted alongside `book_markets`, which is only tracked once something is published, so a flood
    /// of forged `(channel, instrument_id)` keys carrying ancient stamps would otherwise grow that map
    /// past the cap `book_markets` enforces — one datagram per key, none of them ever published.
    #[test]
    fn a_batch_past_the_frontier_mints_no_market_state() {
        const VENUE: &str = "BookFrontierNoMint";
        let (mut a, mut rx) = racing(VENUE, &[path(1)]);
        a.set_book_guard(BookGuardConfig::DEFAULT);
        // One real market carries the channel's clock past the retention window.
        let newest = BookGuardConfig::DEFAULT.retention_ns * 2;
        a.emit(
            l3_batch_at(
                VENUE,
                vec![order(BookAction::Update, 1, 100.0, 1.0)],
                newest,
                newest,
            ),
            path(1),
            TEST_CATEGORY,
        );
        let tracked = a.book_events.len();
        for instrument_id in 1_000..1_128u32 {
            let FeedMessage::Book(mut b) = l3_batch_at(
                VENUE,
                vec![order(BookAction::Update, 7, 100.0, 1.0)],
                1_000,
                newest + u64::from(instrument_id),
            ) else {
                unreachable!()
            };
            b.instrument_id = instrument_id;
            a.emit(FeedMessage::Book(b), path(1), TEST_CATEGORY);
        }
        let _ = drain_books(&mut rx);
        assert_eq!(
            a.book_events.len(),
            tracked,
            "a refused batch must not mint race state for its key"
        );
    }

    /// A market evicted from the tracked set takes its racing state with it, or the two maps keyed by
    /// wire-supplied ids would grow past the cap `book_markets` enforces.
    #[test]
    fn eviction_drops_the_racing_state_too() {
        let (mut a, _rx) = racing(L3_VENUE, &[path(1)]);
        for id in 0..(MAX_BOOK_MARKETS as u32 + 8) {
            let key: MarketKey = mkey(L3_VENUE, id);
            a.set_book_synced(&key, path(1), true);
        }
        assert_eq!(a.book_markets.len(), MAX_BOOK_MARKETS);
        assert!(a.book_sync.len() <= MAX_BOOK_MARKETS);
        assert!(a.book_events.len() <= MAX_BOOK_MARKETS);
    }

    // -----------------------------------------------------------------------------------------
    // The venue-time frontier. Everything below reads private state — the removed population and
    // the work one batch does — which is why it is here rather than in
    // `tests/order_level_consumer_book.rs` with the rest of this design's net.
    // -----------------------------------------------------------------------------------------

    /// One order-level batch stamped with the venue's own time as well as with the arrival clock. The
    /// two are different quantities: the real publishers stamp an event they both saw identically in
    /// `source_ts_ns`, and a lagging path is late in `recv_ts_ns` alone.
    fn l3_batch_at(
        venue: &str,
        changes: Vec<BookChange>,
        source_ts: u64,
        recv_ns: u64,
    ) -> FeedMessage {
        let FeedMessage::Book(mut b) = l3_batch(venue, changes, recv_ns) else {
            unreachable!()
        };
        b.source_ts_ns = source_ts;
        FeedMessage::Book(b)
    }

    /// One order's whole life in a single batch: added and removed at the same venue stamp, which is
    /// how a scenario drives a removal rate without also driving the live-floor population.
    fn born_and_killed(venue: &str, order_id: u64, source_ts: u64, recv_ns: u64) -> FeedMessage {
        l3_batch_at(
            venue,
            vec![
                order(BookAction::Update, order_id, 100.0, 1.0),
                order(BookAction::Delete, order_id, 100.0, 0.0),
            ],
            source_ts,
            recv_ns,
        )
    }

    /// Mirrors the implementation's per-batch bound on how many removed entries one batch may forget.
    /// A wrong value here makes the assertion weaker, never wrong.
    const WORK_BOUND: u64 = 4_096;

    /// One venue event every 100 ms of venue time, so a retention window of 30 s holds 300 removals
    /// whatever the paths are doing.
    const SPACING_NS: u64 = 100_000_000;
    const REMOVALS: u64 = 900;
    const IN_WINDOW: usize = (BookGuardConfig::DEFAULT.retention_ns / SPACING_NS) as usize;

    /// Two paths recovered from different snapshot anchors: the peer is synced and never reports any of
    /// these removals, because its own anchor never held the orders. The population the guard holds
    /// must still be the removals inside the retention window rather than the market's whole history —
    /// under a consensus rule it is the history, and the market is eventually disowned for it.
    #[test]
    fn the_removed_population_tracks_the_window_not_the_anchor_difference() {
        const VENUE: &str = "BookFrontierAnchors";
        let (mut a, mut rx) = racing(VENUE, &[path(1), path(2)]);
        a.set_book_guard(BookGuardConfig::DEFAULT);
        let key: MarketKey = mkey(VENUE, BOOK_INSTRUMENT);
        for i in 0..REMOVALS {
            let t = 1_000 + i * SPACING_NS;
            a.emit(
                born_and_killed(VENUE, 100 + i, t, t),
                path(1),
                TEST_CATEGORY,
            );
        }
        let _ = drain_books(&mut rx);
        let held = a.book_events[&key].n_dead;
        assert!(
            held <= IN_WINDOW + 64,
            "{held} removed entries held for {REMOVALS} removals spanning \
             {}s of venue time, against a {}s window",
            REMOVALS * SPACING_NS / 1_000_000_000,
            BookGuardConfig::DEFAULT.retention_ns / 1_000_000_000
        );
        assert_eq!(a.guard.held, held);
    }

    /// A laggard redelivering one removal over and over must not hold that entry open. Its copies are
    /// published — idempotent against an entry that already records the order as gone — but the entry
    /// ages from the removal, not from the last copy of it, or one quiet path pins the head of the queue
    /// and every entry behind it for as long as it keeps repeating itself.
    #[test]
    fn a_repeated_removal_does_not_hold_its_entry_above_the_frontier() {
        const VENUE: &str = "BookFrontierRepeat";
        const STEP: u64 = 1_000_000_000;
        let (mut a, mut rx) = racing(VENUE, &[path(1), path(2)]);
        a.set_book_guard(BookGuardConfig::DEFAULT);
        let key: MarketKey = mkey(VENUE, BOOK_INSTRUMENT);
        a.emit(
            born_and_killed(VENUE, 7, 1_000, 1_000),
            path(1),
            TEST_CATEGORY,
        );

        // The leader carries the channel's clock forward a second at a time — inside the forward
        // bound — while the laggard keeps redelivering its own copy of that one removal, each copy
        // stamped later than the last and all of them well inside the retention window.
        for i in 1..=40u64 {
            let t = 1_000 + i * STEP;
            a.emit(
                born_and_killed(VENUE, 100 + i, t, t),
                path(1),
                TEST_CATEGORY,
            );
            if i <= 20 {
                a.emit(
                    l3_batch_at(
                        VENUE,
                        vec![order(BookAction::Delete, 7, 100.0, 0.0)],
                        t,
                        t + 1,
                    ),
                    path(2),
                    TEST_CATEGORY,
                );
            }
            if i == 20 {
                assert_eq!(
                    a.book_events[&key].resting[&7].last_ts, 1_000,
                    "a redelivered removal must not refresh the entry's age"
                );
            }
        }
        let _ = drain_books(&mut rx);
        // The frontier is now 10s past the last redelivery, so an entry ageing from its copies would
        // still be here — and, at the head of the queue, would be holding everything behind it.
        assert!(
            !a.book_events[&key].resting.contains_key(&7),
            "a redelivered removal must not keep its own entry alive"
        );
    }

    /// The population is the removals inside the retention window, whatever the paths' arrival lag is.
    /// A consensus rule makes it the removals in flight instead, so it grows with the lag without
    /// bound; the venue-time frontier is what makes the figure a constant the host can be sized for.
    #[test]
    fn the_removed_population_tracks_the_window_not_the_lag() {
        for lag_ns in [1_000_000_000u64, 10_000_000_000, 60_000_000_000] {
            let venue: &'static str =
                Box::leak(format!("BookFrontierLag{lag_ns}").into_boxed_str());
            let (mut a, mut rx) = racing(venue, &[path(1), path(2)]);
            a.set_book_guard(BookGuardConfig::DEFAULT);
            a.set_book_dedup_window(1_000_000_000);
            let key: MarketKey = mkey(venue, BOOK_INSTRUMENT);
            // (arrival, the venue's own stamp — identical on both paths' copies, path).
            let mut arrivals: Vec<(u64, u64, Transport)> = Vec::new();
            for i in 0..REMOVALS {
                let t = 1_000 + i * SPACING_NS;
                arrivals.push((t, t, path(1)));
                arrivals.push((t + lag_ns, t, path(2)));
            }
            arrivals.sort_by_key(|&(at, _, p)| (at, p != path(1)));
            // The **peak**, not the figure the run ends on: by the last arrival the trailing path has
            // caught up entirely, so a terminal reading is near zero at every lag and measures
            // nothing.
            let mut peak = 0usize;
            for (at, ts, p) in arrivals {
                let id = 100 + (ts - 1_000) / SPACING_NS;
                a.emit(born_and_killed(venue, id, ts, at), p, TEST_CATEGORY);
                peak = peak.max(a.book_events[&key].n_dead);
            }
            let _ = drain_books(&mut rx);
            assert!(
                peak <= IN_WINDOW + 64,
                "{peak} removed entries held at {}s of inter-path lag, against a window that \
                 holds {IN_WINDOW}",
                lag_ns / 1_000_000_000
            );
        }
    }

    /// The work one batch does is bounded whatever state the market is in. Every other assertion here
    /// measures the *population*, which says nothing about the scan that maintains it — and a full
    /// rescan per datagram runs under the one mutex every receiver on every feed takes to emit.
    ///
    /// The state that matters is the one where a whole population becomes eligible at once, so the
    /// stamps below step **inside** the forward bound: a jump past it is refused, the frontier never
    /// advances, and the run then measures a market with nothing to forget — which is how this test
    /// first passed while asserting nothing.
    #[test]
    fn the_work_one_batch_does_is_bounded_in_every_state() {
        const VENUE: &str = "BookFrontierWork";
        const POPULATION: u64 = 20_000;
        const STEP: u64 = 4_000_000_000;
        let (mut a, mut rx) = racing(VENUE, &[path(1), path(2)]);
        a.set_book_guard(BookGuardConfig::DEFAULT);
        let key: MarketKey = mkey(VENUE, BOOK_INSTRUMENT);
        // A population built at one venue stamp, so none of it is forgettable until the frontier
        // clears that stamp — and then all of it is, at once.
        a.emit(
            removals(VENUE, 1..=POPULATION, 1_000),
            path(1),
            TEST_CATEGORY,
        );
        let mut worst = 0u64;
        let mut before = a.book_events[&key].examined;
        for i in 1..=40u64 {
            let t = 1_000 + i * STEP;
            a.emit(
                born_and_killed(VENUE, POPULATION + i, t, t),
                path(1),
                TEST_CATEGORY,
            );
            let now = a.book_events[&key].examined;
            worst = worst.max(now - before);
            before = now;
        }
        let _ = drain_books(&mut rx);
        assert!(
            worst >= WORK_BOUND,
            "{worst} entries examined at most: the population never became forgettable, so this \
             measured nothing"
        );
        assert!(
            worst <= WORK_BOUND + 64,
            "{worst} entries examined in one batch at a population of {POPULATION}"
        );
        assert!(
            a.book_events[&key].n_dead < POPULATION as usize,
            "the population never drained"
        );
    }

    /// A stamp the forward bound refused is still served, so it can be unboundedly above the
    /// channel's newest — and recorded unclamped it pins the head of the forgetting queue, which
    /// holds every entry behind it too. The old design's out-of-queue retirement was what covered this
    /// case; the clamp is what replaces it.
    #[test]
    fn a_bounded_far_future_removal_does_not_pin_the_forgetting_queue() {
        const VENUE: &str = "BookFrontierPin";
        let (mut a, mut rx) = racing(VENUE, &[path(1)]);
        a.set_book_guard(BookGuardConfig::DEFAULT);
        let key: MarketKey = mkey(VENUE, BOOK_INSTRUMENT);
        // An hour behind the host clock, so every stamp below is inside the absolute anchor and the
        // forward bound is the only thing that can refuse one.
        let base = now_ns() - 3_600_000_000_000;
        a.emit(
            born_and_killed(VENUE, 1, base, base),
            path(1),
            TEST_CATEGORY,
        );
        // Fifty minutes ahead of the channel's newest against a five-second bound: refused as an
        // advance, still served, and it must age from the channel's newest rather than from that.
        a.emit(
            born_and_killed(VENUE, 2, base + 3_000_000_000_000, base + 1),
            path(1),
            TEST_CATEGORY,
        );
        for i in 1..=60u64 {
            let t = base + i * 1_000_000_000;
            a.emit(
                born_and_killed(VENUE, 100 + i, t, t),
                path(1),
                TEST_CATEGORY,
            );
        }
        let _ = drain_books(&mut rx);
        assert!(
            !a.book_events[&key].resting.contains_key(&2),
            "a stamp the forward bound refused must not outlive the window"
        );
        assert!(
            a.book_events[&key].n_dead <= 64,
            "{} entries held: one far-future stamp pinned the queue behind it",
            a.book_events[&key].n_dead
        );
    }

    /// A publisher whose clock **crawls** — a unit mismatch, an old-session replay, a forged publisher
    /// stepping by a microsecond — has every one of its tiny advances accepted, so the
    /// movement-keyed re-seat never elapses while every honest path on the channel is refused as too
    /// far ahead. The frontier then pins below the whole channel: nothing is refused, but nothing is
    /// forgotten either, and the population grows until the process ceiling turns the guard back into
    /// the count this design replaced.
    ///
    /// This is the **population** check; `a_crawling_advance_keeps_only_the_movement_wait_fresh`
    /// below is what isolates the trigger. ⚠️ It can false-pass on a slow host: the crawler's pacing
    /// keeps the movement-keyed wait fresh only while a round costs less than that wait, and past
    /// that the movement trigger fires by itself and this passes with the mechanism deleted. Do not
    /// read a pass here as evidence the ahead-of-its-channel trigger works.
    #[test]
    fn a_crawling_clock_does_not_starve_the_reseat() {
        const VENUE: &str = "BookFrontierCrawl";
        const ROUNDS: u64 = 40;
        const STEP: u64 = 4_000_000_000;
        let (mut a, mut rx) = racing(VENUE, &[path(1), path(2)]);
        a.set_book_guard(BookGuardConfig {
            reseat_after_ns: 20_000_000,
            ..BookGuardConfig::DEFAULT
        });
        let key: MarketKey = mkey(VENUE, BOOK_INSTRUMENT);
        let base = now_ns() - 3_600_000_000_000;
        // The crawler owns the clock: it seeds it, and every microsecond step it takes is accepted.
        a.emit(
            born_and_killed(VENUE, 1, 1_000, base),
            path(2),
            TEST_CATEGORY,
        );
        for i in 1..=ROUNDS {
            let t = base + i * STEP;
            a.emit(
                born_and_killed(VENUE, 100 + i, t, t),
                path(1),
                TEST_CATEGORY,
            );
            a.emit(
                born_and_killed(VENUE, 1_000_000 + i, 1_000 + i * 1_000, t + 1),
                path(2),
                TEST_CATEGORY,
            );
            std::thread::sleep(std::time::Duration::from_millis(2));
        }
        let _ = drain_books(&mut rx);
        let held = a.book_events[&key].n_dead;
        let span = ROUNDS * STEP / 1_000_000_000;
        assert!(
            held <= 32,
            "{held} entries held over {span}s of venue time: the crawler held the frontier below \
             the channel and nothing aged out"
        );
    }

    // --- Venue Update ID ---------------------------------------------------------------------

    /// The floor alone, on `&str` keys and `u8` paths: path `A` and path `B`.
    /// Floor-level content in these tests: one byte, always under the same scale.
    impl IdContent for u8 {
        fn same_scale(&self, _: &Self) -> bool {
            true
        }
    }

    /// Floor-level content with a scale: `(exponent, value)`.
    impl IdContent for (i8, u8) {
        fn same_scale(&self, other: &Self) -> bool {
            self.0 == other.0
        }
    }

    fn id_floor() -> UpdateIdFloor<&'static str, u8, u8> {
        UpdateIdFloor::new(QUOTE_ID_MAX_JUMP)
    }
    const A: u8 = 1;
    const B: u8 = 2;
    const C: u8 = 3;

    fn admit() -> IdVerdict {
        IdVerdict {
            decision: IdDecision::Admit,
            reset: None,
        }
    }
    fn drop_for(reason: &'static str) -> IdVerdict {
        IdVerdict {
            decision: IdDecision::Drop(reason),
            reset: None,
        }
    }

    #[test]
    fn update_id_newer_is_serial_arithmetic() {
        assert!(update_id_newer(2, 1));
        assert!(!update_id_newer(1, 2));
        assert!(!update_id_newer(7, 7));
        // Across the wrap.
        assert!(update_id_newer(1, u32::MAX));
        assert!(update_id_newer(0x8000_0000, 1));
        // Exactly 2^31 apart: newer in neither direction (RFC 1982's undefined pair).
        assert!(!update_id_newer(0x8000_0001, 1));
        assert!(!update_id_newer(1, 0x8000_0001));
    }

    /// Two paths delivering the same IDs in interleaved order: each ID goes out exactly once, and
    /// whichever copy arrives first wins — no leader latch.
    #[test]
    fn two_paths_interleaved_emit_each_id_once() {
        let mut f = id_floor();
        let arrivals = [
            (A, 1),
            (B, 1),
            (B, 2),
            (A, 2),
            (A, 3),
            (B, 3),
            (B, 4),
            (A, 4),
        ];
        let admitted: Vec<(u8, u32)> = arrivals
            .iter()
            .filter(|(p, id)| f.judge(&"BTC", *id, 0, *p, SEC).decision == IdDecision::Admit)
            .copied()
            .collect();
        assert_eq!(admitted, vec![(A, 1), (B, 2), (A, 3), (B, 4)]);
    }

    /// The same ID with other content is a conflict; with the same content, a duplicate.
    #[test]
    fn the_same_id_with_other_content_is_a_conflict() {
        let mut f = id_floor();
        assert_eq!(f.judge(&"BTC", 10, 1, A, SEC), admit());
        assert_eq!(f.judge(&"BTC", 10, 1, B, SEC), drop_for(ID_DROP_DUPLICATE));
        assert_eq!(f.judge(&"BTC", 10, 2, B, SEC), drop_for(ID_DROP_CONFLICT));
        // A conflict refuses nothing else: the next ID is admitted.
        assert_eq!(f.judge(&"BTC", 11, 3, B, SEC), admit());
    }

    /// A later path's older ID after a newer one is stale, and the same ID again is a duplicate.
    #[test]
    fn an_older_id_is_stale_and_a_repeat_is_a_duplicate() {
        let mut f = id_floor();
        assert_eq!(f.judge(&"BTC", 10, 0, A, SEC), admit());
        assert_eq!(f.judge(&"BTC", 12, 0, A, SEC), admit());
        assert_eq!(f.judge(&"BTC", 11, 0, B, SEC), drop_for(ID_DROP_STALE));
        assert_eq!(f.judge(&"BTC", 12, 0, B, SEC), drop_for(ID_DROP_DUPLICATE));
        // Keys are independent.
        assert_eq!(f.judge(&"ETH", 11, 0, B, SEC), admit());
    }

    #[test]
    fn ids_across_the_u32_wrap_admit_in_order() {
        let mut f = id_floor();
        for id in [0xFFFF_FFFE, 0xFFFF_FFFF, 1, 2] {
            assert_eq!(f.judge(&"BTC", id, 0, A, SEC), admit(), "id {id:#x}");
        }
        // And the pre-wrap ID is now older.
        assert_eq!(
            f.judge(&"BTC", 0xFFFF_FFFF, 0, B, SEC),
            drop_for(ID_DROP_STALE)
        );
    }

    /// One path forging an ID `2^31 - 1` ahead: refused as a jump, and the real counter keeps
    /// being admitted from both paths.
    #[test]
    fn a_forged_far_jump_is_refused_and_real_ids_keep_flowing() {
        let mut f = id_floor();
        assert_eq!(f.judge(&"BTC", 100, 0, A, SEC), admit());
        assert_eq!(
            f.judge(&"BTC", 100u32.wrapping_add(i32::MAX as u32), 0, C, SEC),
            drop_for(ID_DROP_JUMP)
        );
        assert_eq!(f.judge(&"BTC", 101, 0, A, SEC), admit());
        assert_eq!(f.judge(&"BTC", 101, 0, B, SEC), drop_for(ID_DROP_DUPLICATE));
        assert_eq!(f.judge(&"BTC", 102, 0, B, SEC), admit());
    }

    /// The cap is inclusive: an advance of exactly `max_jump` is admitted, one more is a jump.
    #[test]
    fn the_jump_cap_is_inclusive() {
        let mut f: UpdateIdFloor<&str, u8, u8> = UpdateIdFloor::new(10);
        assert_eq!(f.judge(&"BTC", 100, 0, A, SEC), admit());
        assert_eq!(f.judge(&"BTC", 110, 0, A, SEC), admit());
        assert_eq!(f.judge(&"BTC", 121, 0, A, SEC), drop_for(ID_DROP_JUMP));
    }

    /// A jump past the cap is accepted when a *different* path delivers an ID within the cap of it,
    /// and never on the word of the path that made it.
    #[test]
    fn a_jump_is_accepted_only_when_another_path_corroborates_it() {
        let mut f: UpdateIdFloor<&str, u8, u8> = UpdateIdFloor::new(10);
        assert_eq!(f.judge(&"BTC", 100, 0, A, SEC), admit());
        assert_eq!(f.judge(&"BTC", 5_000, 0, A, SEC), drop_for(ID_DROP_JUMP));
        // The same path again, even right next to its own candidate: still refused.
        assert_eq!(f.judge(&"BTC", 5_001, 0, A, SEC), drop_for(ID_DROP_JUMP));
        // A different path far from the candidate does not corroborate it, and its own jump
        // becomes the candidate.
        assert_eq!(f.judge(&"BTC", 9_000, 0, B, SEC), drop_for(ID_DROP_JUMP));
        // So a third path near A's old candidate is refused too, and becomes the candidate ...
        assert_eq!(f.judge(&"BTC", 5_002, 0, C, SEC), drop_for(ID_DROP_JUMP));
        // ... which a path other than C then corroborates.
        assert_eq!(
            f.judge(&"BTC", 5_003, 0, B, SEC),
            IdVerdict {
                decision: IdDecision::Admit,
                reset: Some(ID_RESET_CORROBORATED_JUMP),
            }
        );
        // The key now orders from the corroborated ID.
        assert_eq!(f.judge(&"BTC", 5_002, 0, A, SEC), drop_for(ID_DROP_STALE));
        assert_eq!(f.judge(&"BTC", 5_004, 0, A, SEC), admit());
    }

    /// Corroboration reaches across the serial wrap: a candidate just under `2^31` ahead and a
    /// corroborating ID just past it, which compares as *older* than `last`.
    #[test]
    fn corroboration_reaches_a_candidate_near_half_the_id_space() {
        let mut f: UpdateIdFloor<&str, u8, u8> = UpdateIdFloor::new(10);
        assert_eq!(f.judge(&"BTC", 0, 0, A, SEC).decision, IdDecision::Legacy);
        assert_eq!(f.judge(&"BTC", 1, 0, A, SEC), admit());
        let cand = 1u32.wrapping_add(i32::MAX as u32); // 2^31: newest that still compares newer
        assert_eq!(f.judge(&"BTC", cand, 0, A, SEC), drop_for(ID_DROP_JUMP));
        let past = cand.wrapping_add(5);
        assert!(!update_id_newer(past, 1));
        assert_eq!(
            f.judge(&"BTC", past, 0, B, SEC),
            IdVerdict {
                decision: IdDecision::Admit,
                reset: Some(ID_RESET_CORROBORATED_JUMP),
            }
        );
    }

    /// The venue restarts its counter: every new ID compares as older, nothing is admitted, and the
    /// regime timeout clears the key as a `venue_reset`, after which the new counter is admitted.
    #[test]
    fn a_venue_counter_reset_heals_on_the_regime_timeout() {
        let mut f = id_floor();
        assert_eq!(f.judge(&"BTC", 5_000_000, 0, A, SEC), admit());
        assert_eq!(f.judge(&"BTC", 1, 0, A, 2 * SEC), drop_for(ID_DROP_STALE));
        assert_eq!(f.judge(&"BTC", 2, 0, B, 3 * SEC), drop_for(ID_DROP_STALE));
        assert_eq!(
            f.judge(&"BTC", 3, 0, A, SEC + QUOTE_ID_REGIME_TIMEOUT_NS),
            IdVerdict {
                decision: IdDecision::Admit,
                reset: Some(ID_RESET_VENUE_RESET),
            }
        );
        assert_eq!(
            f.judge(&"BTC", 3, 0, B, SEC + QUOTE_ID_REGIME_TIMEOUT_NS),
            drop_for(ID_DROP_DUPLICATE)
        );
        assert_eq!(
            f.judge(&"BTC", 4, 0, B, SEC + QUOTE_ID_REGIME_TIMEOUT_NS),
            admit()
        );
    }

    /// One path alone that jumps past the cap cannot corroborate itself; the timeout admits it.
    #[test]
    fn a_single_path_jump_heals_on_the_regime_timeout() {
        let mut f: UpdateIdFloor<&str, u8, u8> = UpdateIdFloor::new(10);
        assert_eq!(f.judge(&"BTC", 100, 0, A, SEC), admit());
        assert_eq!(
            f.judge(&"BTC", 9_000, 0, A, 2 * SEC),
            drop_for(ID_DROP_JUMP)
        );
        assert_eq!(
            f.judge(&"BTC", 9_001, 0, A, 3 * SEC),
            drop_for(ID_DROP_JUMP)
        );
        assert_eq!(
            f.judge(&"BTC", 9_002, 0, A, SEC + QUOTE_ID_REGIME_TIMEOUT_NS),
            IdVerdict {
                decision: IdDecision::Admit,
                reset: Some(ID_RESET_VENUE_RESET),
            }
        );
    }

    /// A key that was only quiet reopens fresh on its next ID, without a reset count: the metric is
    /// an alert signal, not a census of idle instruments. A lone stale copy before the quiet spell
    /// does not make it a reset; an ID after it that still compares as older does.
    #[test]
    fn a_quiet_key_reopens_without_a_reset() {
        let mut f = id_floor();
        assert_eq!(f.judge(&"BTC", 10, 0, A, SEC), admit());
        assert_eq!(f.judge(&"BTC", 12, 0, A, SEC), admit());
        assert_eq!(f.judge(&"BTC", 11, 0, B, SEC), drop_for(ID_DROP_STALE));
        let later = SEC + QUOTE_ID_REGIME_TIMEOUT_NS + SEC;
        assert_eq!(f.judge(&"BTC", 13, 0, A, later), admit());
        assert_eq!(
            f.judge(&"BTC", 5, 0, A, later + QUOTE_ID_REGIME_TIMEOUT_NS),
            IdVerdict {
                decision: IdDecision::Admit,
                reset: Some(ID_RESET_VENUE_RESET),
            }
        );
    }

    /// An ID-less copy on a key in the ID regime is dropped — the zero collision and the mixed
    /// fleet alike — until the regime timeout hands the key back to the `source_ts` path.
    #[test]
    fn an_id_less_copy_is_dropped_until_the_regime_times_out() {
        let mut f = id_floor();
        assert_eq!(
            f.judge(&"BTC", 0, 0, A, SEC),
            IdVerdict {
                decision: IdDecision::Legacy,
                reset: None
            }
        );
        assert_eq!(f.judge(&"BTC", 7, 0, A, SEC), admit());
        assert_eq!(f.judge(&"BTC", 0, 0, B, 2 * SEC), drop_for(ID_DROP_REGIME));
        assert_eq!(
            f.judge(&"BTC", 0, 0, B, SEC + QUOTE_ID_REGIME_TIMEOUT_NS),
            IdVerdict {
                decision: IdDecision::Legacy,
                reset: Some(ID_RESET_REGIME_TIMEOUT),
            }
        );
        // The state is gone, not just bypassed: the floor is empty again.
        assert!(f.is_empty());
        assert_eq!(
            f.judge(&"BTC", 0, 0, B, SEC + QUOTE_ID_REGIME_TIMEOUT_NS),
            IdVerdict {
                decision: IdDecision::Legacy,
                reset: None
            }
        );
    }

    /// A quote carrying a `Venue Update ID`, venue-scoped so metric assertions see only this test.
    fn id_quote(
        venue: &str,
        id: u32,
        source_ts_ns: u64,
        bid: f64,
        recv_ts_ns: u64,
    ) -> NormalizedQuote {
        NormalizedQuote {
            venue: venue.into(),
            source_name: venue.into(),
            venue_update_id: id,
            wire: wire_of(bid, bid + 1.0, 0),
            recv_ts_ns,
            ..quote(source_ts_ns, bid, bid + 1.0)
        }
    }

    /// Raw wire values for prices `bid`/`ask` at exponent `-2`, sizes `1.00`/`2.00`, on `channel`.
    fn wire_of(bid: f64, ask: f64, channel: u8) -> QuoteWire {
        QuoteWire {
            channel,
            bid_price: (bid * 100.0).round() as i64,
            bid_qty: 100,
            ask_price: (ask * 100.0).round() as i64,
            ask_qty: 200,
            price_exponent: -2,
            qty_exponent: -2,
        }
    }

    fn id_metric(venue: &str, reason: &str) -> u64 {
        metrics()
            .quotes_update_id_dropped
            .with_label_values(&[venue, reason])
            .get()
    }

    fn reset_metric(venue: &str, reason: &str) -> u64 {
        metrics()
            .quote_floor_resets
            .with_label_values(&[venue, reason])
            .get()
    }

    fn drain_bids(rx: &mut broadcast::Receiver<std::sync::Arc<FeedMessage>>) -> Vec<f64> {
        drain_quotes(rx).into_iter().map(|(_, bid)| bid).collect()
    }

    /// The case this exists for: two edge paths of a feed whose quotes carry no `source_ts`. Today
    /// both copies bypass the floor; with the ID each book state goes out once.
    #[test]
    fn arbiter_dedupes_two_untimestamped_paths_on_the_venue_update_id() {
        let venue = "IdTwoPaths";
        let edge_a = Transport::Edge(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)));
        let edge_b = Transport::Edge(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 2)));
        let (tx, mut rx) = broadcast::channel(64);
        let mut a = Arbiter::new(tx, 8);
        let t = 1_000 * SEC;
        for (path, id, bid) in [
            (edge_a, 1, 100.0),
            (edge_b, 1, 100.0),
            (edge_b, 2, 101.0),
            (edge_a, 2, 101.0),
            (edge_a, 1, 100.0), // a late copy of an older state
        ] {
            a.emit(
                FeedMessage::Quote(id_quote(venue, id, 0, bid, t)),
                path,
                TEST_CATEGORY,
            );
        }
        assert_eq!(drain_bids(&mut rx), vec![100.0, 101.0]);
        assert_eq!(id_metric(venue, ID_DROP_DUPLICATE), 2);
        assert_eq!(id_metric(venue, ID_DROP_STALE), 1);
        let m = metrics();
        assert_eq!(
            m.quotes_update_id_admitted
                .with_label_values(&[venue])
                .get(),
            2
        );
        assert_eq!(m.quotes_dropped.with_label_values(&[venue]).get(), 3);
        // The ID path is not the `source_ts == 0` bypass.
        assert_eq!(m.quotes_no_source_ts.with_label_values(&[venue]).get(), 0);
    }

    /// Drive the arbiter's quote ID clock by hand; returns the handle to move it with.
    fn hand_clock(a: &mut Arbiter, start: u64) -> Arc<std::sync::atomic::AtomicU64> {
        let clock = Arc::new(std::sync::atomic::AtomicU64::new(start));
        let read = clock.clone();
        a.set_quote_id_clock(move || read.load(std::sync::atomic::Ordering::Relaxed));
        clock
    }

    fn set_clock(clock: &std::sync::atomic::AtomicU64, ns: u64) {
        clock.store(ns, std::sync::atomic::Ordering::Relaxed);
    }

    /// Mixed fleet: one path fills the ID, the other does not. The ID-less copies are dropped —
    /// `source_ts == 0` ones included, since that is every quote of such a feed — until the ID path
    /// goes silent for the regime timeout; then the old path is served exactly as today.
    #[test]
    fn arbiter_mixed_fleet_drops_id_less_copies_until_the_timeout() {
        let venue = "IdMixedFleet";
        let new_path = Transport::Edge(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)));
        let old_path = Transport::Edge(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 2)));
        let (tx, mut rx) = broadcast::channel(64);
        let mut a = Arbiter::new(tx, 8);
        let t = 1_000 * SEC;
        let clock = hand_clock(&mut a, t);
        let send = |a: &mut Arbiter, q: NormalizedQuote, p| {
            a.emit(FeedMessage::Quote(q), p, TEST_CATEGORY)
        };
        let wall = now_ns();
        send(&mut a, id_quote(venue, 1, 0, 100.0, wall), new_path);
        send(&mut a, id_quote(venue, 0, 0, 100.0, wall), old_path);
        send(&mut a, id_quote(venue, 2, 0, 101.0, wall), new_path);
        send(&mut a, id_quote(venue, 0, 0, 101.0, wall), old_path);
        assert_eq!(drain_bids(&mut rx), vec![100.0, 101.0]);
        assert_eq!(id_metric(venue, ID_DROP_REGIME), 2);

        // The new path goes silent. Inside the timeout the old path stays muted ...
        set_clock(&clock, t + QUOTE_ID_REGIME_TIMEOUT_NS - 1);
        send(&mut a, id_quote(venue, 0, 0, 102.0, wall), old_path);
        assert!(drain_bids(&mut rx).is_empty());
        // ... and past it the key returns to today's bypass, counted once.
        set_clock(&clock, t + QUOTE_ID_REGIME_TIMEOUT_NS);
        send(&mut a, id_quote(venue, 0, 0, 103.0, wall), old_path);
        send(&mut a, id_quote(venue, 0, 0, 104.0, wall), old_path);
        assert_eq!(drain_bids(&mut rx), vec![103.0, 104.0]);
        assert_eq!(reset_metric(venue, ID_RESET_REGIME_TIMEOUT), 1);
        assert_eq!(
            metrics()
                .quotes_no_source_ts
                .with_label_values(&[venue])
                .get(),
            2
        );
    }

    /// Past the timeout an ID-less quote that carries a `source_ts` goes to today's floor, latch
    /// and all: the non-leader's copy at the leader's tick is dropped.
    #[test]
    fn arbiter_after_the_timeout_timestamped_quotes_take_the_floor() {
        let venue = "IdBackToFloor";
        let new_path = Transport::Edge(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)));
        let old_a = Transport::Edge(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 2)));
        let old_b = Transport::Edge(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 3)));
        let (tx, mut rx) = broadcast::channel(64);
        let mut a = Arbiter::new(tx, 8);
        let clock = hand_clock(&mut a, SEC);
        let t = now_ns();
        a.emit(
            FeedMessage::Quote(id_quote(venue, 9, t, 100.0, t)),
            new_path,
            TEST_CATEGORY,
        );
        set_clock(&clock, SEC + QUOTE_ID_REGIME_TIMEOUT_NS);
        for (path, bid) in [(old_a, 101.0), (old_b, 102.0)] {
            a.emit(
                FeedMessage::Quote(id_quote(venue, 0, t + 1, bid, t + 1)),
                path,
                TEST_CATEGORY,
            );
        }
        assert_eq!(drain_bids(&mut rx), vec![100.0, 101.0]);
    }

    /// The public input carries no ID. On a key in the ID regime it fills in only after the timeout.
    #[test]
    fn arbiter_public_input_backstops_an_id_key_only_after_the_timeout() {
        let venue = "IdPublicBackstop";
        let edge = Transport::Edge(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)));
        let (tx, mut rx) = broadcast::channel(64);
        let mut a = Arbiter::new(tx, 8);
        let clock = hand_clock(&mut a, SEC);
        let t = now_ns();
        a.emit(
            FeedMessage::Quote(id_quote(venue, 5, t, 100.0, t)),
            edge,
            TEST_CATEGORY,
        );
        a.emit(
            FeedMessage::Quote(id_quote(venue, 0, t + 1, 100.5, t + 1)),
            Transport::PublicWs,
            TEST_CATEGORY,
        );
        set_clock(&clock, SEC + QUOTE_ID_REGIME_TIMEOUT_NS);
        a.emit(
            FeedMessage::Quote(id_quote(venue, 0, t + 2, 101.0, t + 2)),
            Transport::PublicWs,
            TEST_CATEGORY,
        );
        assert_eq!(drain_bids(&mut rx), vec![100.0, 101.0]);
        assert_eq!(
            metrics()
                .quotes_admitted
                .with_label_values(&[venue, "public"])
                .get(),
            1
        );
    }

    /// The regime timeout runs on the monotonic clock. A quote whose wall-clock `recv_ts_ns` says
    /// a minute has passed (an NTP step forward) does not expire the key; the monotonic clock
    /// passing the timeout does, whatever the wall clock says.
    #[test]
    fn arbiter_regime_timeout_ignores_the_wall_clock() {
        let venue = "IdMonotonic";
        let new_path = Transport::Edge(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)));
        let old_path = Transport::Edge(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 2)));
        let (tx, mut rx) = broadcast::channel(64);
        let mut a = Arbiter::new(tx, 8);
        let clock = hand_clock(&mut a, SEC);
        let wall = now_ns();
        a.emit(
            FeedMessage::Quote(id_quote(venue, 1, 0, 100.0, wall)),
            new_path,
            TEST_CATEGORY,
        );
        a.emit(
            FeedMessage::Quote(id_quote(venue, 0, 0, 101.0, wall + 60 * SEC)),
            old_path,
            TEST_CATEGORY,
        );
        assert_eq!(drain_bids(&mut rx), vec![100.0]);
        // A step *back* on the wall clock with the monotonic clock past the timeout: expires.
        set_clock(&clock, SEC + QUOTE_ID_REGIME_TIMEOUT_NS);
        a.emit(
            FeedMessage::Quote(id_quote(venue, 0, 0, 102.0, wall - 60 * SEC)),
            old_path,
            TEST_CATEGORY,
        );
        assert_eq!(drain_bids(&mut rx), vec![102.0]);
    }

    /// One ID carrying two contents is dropped as a `conflict`, not as a duplicate: the signal that
    /// a path's padding is not a venue counter.
    #[test]
    fn arbiter_same_id_with_other_content_is_a_conflict() {
        let venue = "IdConflict";
        let edge_a = Transport::Edge(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)));
        let edge_b = Transport::Edge(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 2)));
        let (tx, mut rx) = broadcast::channel(64);
        let mut a = Arbiter::new(tx, 8);
        let t = now_ns();
        for (path, bid) in [(edge_a, 100.0), (edge_b, 100.0), (edge_b, 105.0)] {
            a.emit(
                FeedMessage::Quote(id_quote(venue, 42, 0, bid, t)),
                path,
                TEST_CATEGORY,
            );
        }
        assert_eq!(drain_bids(&mut rx), vec![100.0]);
        assert_eq!(id_metric(venue, ID_DROP_DUPLICATE), 1);
        assert_eq!(id_metric(venue, ID_DROP_CONFLICT), 1);
    }

    /// A source count of `0` is "unavailable", so a path reporting `0` where its peer reports `5`
    /// for the same ID is a duplicate, not a conflict.
    #[test]
    fn arbiter_counts_do_not_make_a_conflict() {
        let venue = "IdConflictCounts";
        let edge_a = Transport::Edge(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)));
        let edge_b = Transport::Edge(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 2)));
        let (tx, mut rx) = broadcast::channel(64);
        let mut a = Arbiter::new(tx, 8);
        let t = now_ns();
        let mut counted = id_quote(venue, 42, 0, 100.0, t);
        counted.bid_n = 5;
        counted.ask_n = 3;
        a.emit(FeedMessage::Quote(counted), edge_a, TEST_CATEGORY);
        a.emit(
            FeedMessage::Quote(id_quote(venue, 42, 0, 100.0, t)),
            edge_b,
            TEST_CATEGORY,
        );
        assert_eq!(drain_bids(&mut rx), vec![100.0]);
        assert_eq!(id_metric(venue, ID_DROP_DUPLICATE), 1);
        assert_eq!(id_metric(venue, ID_DROP_CONFLICT), 0);
    }

    /// Two copies of one ID under one scale, scaled under another, and conflicting: the scale is
    /// checked first, so definition skew never reads as a conflict.
    #[test]
    fn definition_skew_is_not_a_conflict() {
        let mut f: UpdateIdFloor<&'static str, (i8, u8), u8> =
            UpdateIdFloor::new(QUOTE_ID_MAX_JUMP);
        assert_eq!(f.judge(&"BTC", 10, (-2, 1), A, SEC), admit());
        assert_eq!(f.judge(&"BTC", 10, (-3, 9), B, SEC), drop_for(ID_DROP_SKEW));
        assert_eq!(
            f.judge(&"BTC", 10, (-2, 1), B, SEC),
            drop_for(ID_DROP_DUPLICATE)
        );
        assert_eq!(
            f.judge(&"BTC", 10, (-2, 2), B, SEC),
            drop_for(ID_DROP_CONFLICT)
        );
    }

    /// Raw sizes `1` and `2` at quantity exponent `-9` round alike to `10^-8`, which `QuoteId`
    /// keeps; compared on the raw integers they are two contents under one ID, a `conflict`.
    #[test]
    fn arbiter_compares_an_id_on_raw_integers() {
        let venue = "IdRawExact";
        let edge_a = Transport::Edge(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)));
        let edge_b = Transport::Edge(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 2)));
        let (tx, mut rx) = broadcast::channel(64);
        let mut a = Arbiter::new(tx, 8);
        let t = now_ns();
        let sized = |raw: u64| {
            let mut q = id_quote(venue, 42, 0, 100.0, t);
            q.wire.qty_exponent = -9;
            q.wire.bid_qty = raw;
            q.bid_size = raw as f64 * 1e-9;
            q
        };
        assert_eq!(
            QuoteId::of(&sized(1)).without_counts(),
            QuoteId::of(&sized(2)).without_counts(),
            "the rounded identity cannot tell them apart"
        );
        a.emit(FeedMessage::Quote(sized(1)), edge_a, TEST_CATEGORY);
        a.emit(FeedMessage::Quote(sized(2)), edge_b, TEST_CATEGORY);
        assert_eq!(drain_bids(&mut rx), vec![100.0]);
        assert_eq!(id_metric(venue, ID_DROP_CONFLICT), 1);
        assert_eq!(id_metric(venue, ID_DROP_DUPLICATE), 0);
    }

    /// One path holds a new definition of the instrument before the other: the same ID arrives
    /// scaled under other exponents. It drops as `skew`, and the key stays in the regime.
    #[test]
    fn arbiter_definition_skew_drops_and_disables_nothing() {
        let venue = "IdDefinitionSkew";
        let edge_a = Transport::Edge(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)));
        let edge_b = Transport::Edge(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 2)));
        let (tx, mut rx) = broadcast::channel(64);
        let mut a = Arbiter::new(tx, 8);
        let t = now_ns();
        let mut rescaled = id_quote(venue, 42, 0, 100.0, t);
        rescaled.wire.price_exponent = -3;
        rescaled.wire.bid_price *= 10;
        rescaled.wire.ask_price *= 10;
        rescaled.bid = 100.0001; // the cached definition scales it a hair apart
        a.emit(
            FeedMessage::Quote(id_quote(venue, 42, 0, 100.0, t)),
            edge_a,
            TEST_CATEGORY,
        );
        a.emit(FeedMessage::Quote(rescaled), edge_b, TEST_CATEGORY);
        a.emit(
            FeedMessage::Quote(id_quote(venue, 43, 0, 101.0, t)),
            edge_b,
            TEST_CATEGORY,
        );
        assert_eq!(drain_bids(&mut rx), vec![100.0, 101.0]);
        assert_eq!(id_metric(venue, ID_DROP_SKEW), 1);
        assert_eq!(id_metric(venue, ID_DROP_CONFLICT), 0);
        let m = metrics();
        assert_eq!(
            m.quotes_update_id_disabled
                .with_label_values(&[venue])
                .get(),
            0
        );
        assert_eq!(
            m.quotes_update_id_admitted
                .with_label_values(&[venue])
                .get(),
            2
        );
    }

    /// A `conflict` stops the `SourceKey` using the field for [`QUOTE_ID_DISABLE_NS`]: its quotes
    /// take the `source_ts == 0` bypass meanwhile, each path's copy forwarded as today. After the
    /// cooldown it re-enters the regime fresh and dedupes again.
    #[test]
    fn arbiter_conflict_disables_the_source_until_the_cooldown() {
        let venue = "IdConflictDisable";
        let edge_a = Transport::Edge(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)));
        let edge_b = Transport::Edge(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 2)));
        let (tx, mut rx) = broadcast::channel(64);
        let mut a = Arbiter::new(tx, 8);
        let clock = hand_clock(&mut a, SEC);
        let t = now_ns();
        let send = |a: &mut Arbiter, id, bid, path| {
            a.emit(
                FeedMessage::Quote(id_quote(venue, id, 0, bid, t)),
                path,
                TEST_CATEGORY,
            )
        };
        send(&mut a, 42, 100.0, edge_a);
        send(&mut a, 42, 105.0, edge_b);
        let m = metrics();
        assert_eq!(id_metric(venue, ID_DROP_CONFLICT), 1);
        assert_eq!(
            m.quotes_update_id_disabled
                .with_label_values(&[venue])
                .get(),
            1
        );
        assert_eq!(drain_bids(&mut rx), vec![100.0]);

        // Disabled: both paths' copies of the next ID take today's bypass.
        set_clock(&clock, SEC + QUOTE_ID_DISABLE_NS - 1);
        send(&mut a, 43, 101.0, edge_a);
        send(&mut a, 43, 101.0, edge_b);
        assert_eq!(drain_bids(&mut rx), vec![101.0, 101.0]);
        assert_eq!(m.quotes_no_source_ts.with_label_values(&[venue]).get(), 2);
        assert_eq!(id_metric(venue, ID_DROP_DUPLICATE), 0);

        // The cooldown is over: the regime dedupes again.
        set_clock(&clock, SEC + QUOTE_ID_DISABLE_NS);
        send(&mut a, 44, 102.0, edge_a);
        send(&mut a, 44, 102.0, edge_b);
        assert_eq!(drain_bids(&mut rx), vec![102.0]);
        assert_eq!(id_metric(venue, ID_DROP_DUPLICATE), 1);
        assert_eq!(
            m.quotes_update_id_disabled
                .with_label_values(&[venue])
                .get(),
            1
        );
        assert_eq!(m.quotes_no_source_ts.with_label_values(&[venue]).get(), 2);
    }

    /// The key includes the canonical channel. Two paths on one channel dedupe; two channels of
    /// one Source ID with independent counters do not interfere, though one counter runs far
    /// ahead of the other.
    #[test]
    fn arbiter_update_id_keys_on_the_channel() {
        let venue = "IdChannelKey";
        let edge_a = Transport::Edge(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)));
        let edge_b = Transport::Edge(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 2)));
        let (tx, mut rx) = broadcast::channel(64);
        let mut a = Arbiter::new(tx, 8);
        let t = now_ns();
        let on = |id, bid, channel| {
            let mut q = id_quote(venue, id, 0, bid, t);
            q.wire.channel = channel;
            FeedMessage::Quote(q)
        };
        for (id, bid, channel, path) in [
            (500_000, 100.0, 5, edge_a),
            (500_000, 100.0, 5, edge_b), // the other path's copy: a duplicate
            (10, 200.0, 6, edge_a),      // channel 6's own counter, far behind
            (500_001, 101.0, 5, edge_b),
            (11, 201.0, 6, edge_b),
            (11, 201.0, 6, edge_a), // a duplicate on channel 6
        ] {
            a.emit(on(id, bid, channel), path, TEST_CATEGORY);
        }
        assert_eq!(drain_bids(&mut rx), vec![100.0, 200.0, 101.0, 201.0]);
        assert_eq!(id_metric(venue, ID_DROP_DUPLICATE), 2);
        assert_eq!(id_metric(venue, ID_DROP_STALE), 0);
        assert_eq!(id_metric(venue, ID_DROP_JUMP), 0);
    }

    /// An ID-less quote on a key outside the regime takes today's path even while another key is
    /// in it, and never touches ID state: the other key's regime does not reach it.
    #[test]
    fn arbiter_id_less_quote_off_the_regime_key_is_untouched() {
        let venue = "IdOffKey";
        let edge_a = Transport::Edge(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)));
        let (tx, mut rx) = broadcast::channel(64);
        let mut a = Arbiter::new(tx, 8);
        let t = now_ns();
        a.emit(
            FeedMessage::Quote(id_quote(venue, 7, 0, 100.0, t)),
            edge_a,
            TEST_CATEGORY,
        );
        let mut other = id_quote(venue, 0, 0, 50.0, t);
        other.symbol = "OTHER".into();
        a.emit(FeedMessage::Quote(other), edge_a, TEST_CATEGORY);
        assert_eq!(drain_bids(&mut rx), vec![100.0, 50.0]);
        assert_eq!(id_metric(venue, ID_DROP_REGIME), 0);
        assert_eq!(
            metrics()
                .quotes_no_source_ts
                .with_label_values(&[venue])
                .get(),
            1
        );
    }

    /// The future-skew guard still runs first: an ID quote stamped far ahead of the host clock is
    /// rejected and does not enter the ID regime.
    #[test]
    fn arbiter_future_skew_guard_runs_before_the_id_regime() {
        let venue = "IdFutureSkew";
        let edge = Transport::Edge(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)));
        let (tx, mut rx) = broadcast::channel(64);
        let mut a = Arbiter::new(tx, 8);
        let t = now_ns();
        a.emit(
            FeedMessage::Quote(id_quote(venue, 5, t + 10 * MAX_FUTURE_SKEW_NS, 100.0, t)),
            edge,
            TEST_CATEGORY,
        );
        assert!(drain_bids(&mut rx).is_empty());
        assert!(a.quote_ids.is_empty());
        assert_eq!(
            metrics()
                .quotes_future_rejected
                .with_label_values(&[venue])
                .get(),
            1
        );
    }

    /// Existing traffic is unchanged. Every quote from an encoder that predates the field carries
    /// ID `0`: the ID floor stays empty, the `source_ts` floor latches and drops exactly as before,
    /// and the `source_ts == 0` bypass forwards both copies — with or without another key in the ID
    /// regime at the same time.
    #[test]
    fn arbiter_id_less_traffic_behaves_as_before() {
        let edge_a = Transport::Edge(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)));
        let edge_b = Transport::Edge(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 2)));
        for other_key_in_regime in [false, true] {
            let venue = if other_key_in_regime {
                "IdLegacyBeside"
            } else {
                "IdLegacyAlone"
            };
            let (tx, mut rx) = broadcast::channel(64);
            let mut a = Arbiter::new(tx, 8);
            if other_key_in_regime {
                let mut other = id_quote(venue, 3, 0, 1.0, now_ns());
                other.symbol = "OTHER".into();
                a.emit(FeedMessage::Quote(other), edge_a, TEST_CATEGORY);
                let _ = drain_bids(&mut rx);
                assert!(!a.quote_ids.is_empty());
            }
            let t = now_ns();
            for (path, ts, bid) in [
                (edge_a, t, 100.0),
                (edge_b, t, 100.5),     // non-leader at the open tick: dropped
                (edge_a, t, 100.25),    // the leader's new content: kept
                (edge_b, t + 1, 101.0), // opens the next tick
                (edge_a, t, 99.0),      // stale tick: dropped
                (edge_a, 0, 98.0),      // sentinel: bypass
                (edge_b, 0, 98.0),      // sentinel: bypass, both copies
            ] {
                a.emit(
                    FeedMessage::Quote(id_quote(venue, 0, ts, bid, t)),
                    path,
                    TEST_CATEGORY,
                );
            }
            assert_eq!(
                drain_bids(&mut rx),
                vec![100.0, 100.25, 101.0, 98.0, 98.0],
                "other key in the ID regime: {other_key_in_regime}"
            );
            let m = metrics();
            assert_eq!(m.quotes_no_source_ts.with_label_values(&[venue]).get(), 2);
            assert_eq!(m.quotes_dropped.with_label_values(&[venue]).get(), 2);
            assert_eq!(
                m.quotes_update_id_admitted
                    .with_label_values(&[venue])
                    .get(),
                u64::from(other_key_in_regime)
            );
            for r in ID_DROP_REASONS {
                assert_eq!(id_metric(venue, r), 0, "{r}");
            }
        }
    }

    /// `set_quote_id_max_jump` reaches the floor the arbiter judges with.
    #[test]
    fn arbiter_quote_id_max_jump_is_configurable() {
        let venue = "IdJumpCap";
        let edge = Transport::Edge(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)));
        let (tx, mut rx) = broadcast::channel(64);
        let mut a = Arbiter::new(tx, 8);
        a.set_quote_id_max_jump(10);
        let t = now_ns();
        for (id, bid) in [(100, 1.0), (110, 2.0), (121, 3.0)] {
            a.emit(
                FeedMessage::Quote(id_quote(venue, id, 0, bid, t)),
                edge,
                TEST_CATEGORY,
            );
        }
        assert_eq!(drain_bids(&mut rx), vec![1.0, 2.0]);
        assert_eq!(id_metric(venue, ID_DROP_JUMP), 1);
    }

    // ---- the latest-values map (`set_quote_map`) ----

    use crate::ingest::quote_map::{quote_key, trade_key};

    /// `quote` with an instrument identity, so the map files it.
    fn ident_quote(source_ts_ns: u64, bid: f64, instrument_id: u32) -> NormalizedQuote {
        NormalizedQuote {
            channel: 1,
            instrument_id,
            category: "perps".into(),
            recv_ts_ns: source_ts_ns + 5,
            ..quote(source_ts_ns, bid, bid + 1.0)
        }
    }

    /// An arbiter with the map wired, and the map.
    fn mapped() -> (
        Arbiter,
        broadcast::Receiver<std::sync::Arc<FeedMessage>>,
        crate::model::QuoteMap,
    ) {
        let (tx, rx) = broadcast::channel(64);
        let mut a = Arbiter::new(tx, TRADE_DEDUP_WINDOW);
        let map: crate::model::QuoteMap = Arc::new(Mutex::new(HashMap::new()));
        a.set_quote_map(map.clone());
        (a, rx, map)
    }

    fn held_quote(
        map: &crate::model::QuoteMap,
        q: &NormalizedQuote,
    ) -> Option<crate::ingest::quote_map::QuoteEntry> {
        crate::model::lock(map)
            .get(&quote_key(q).unwrap())
            .and_then(|v| v.quote)
    }

    fn held_trade(
        map: &crate::model::QuoteMap,
        t: &NormalizedTrade,
    ) -> Option<crate::ingest::quote_map::TradeEntry> {
        crate::model::lock(map)
            .get(&trade_key(t).unwrap())
            .and_then(|v| v.trade)
    }

    #[test]
    fn quote_map_records_the_emitted_quote() {
        let (mut a, _rx, map) = mapped();
        let mut q = ident_quote(1_000, 100.0, 7);
        q.venue_update_id = 0;
        a.emit(FeedMessage::Quote(q.clone()), edge(1), TEST_CATEGORY);
        let e = held_quote(&map, &q).expect("written");
        assert_eq!((e.bid, e.ask), (100.0, 101.0));
        assert_eq!((e.bid_size, e.ask_size), (1.0, 2.0));
        assert_eq!(e.source_ts_ns, 1_000);
        assert_eq!(e.venue_update_id, 0);
        assert_eq!(e.as_of_ns, q.recv_ts_ns);
    }

    /// The map holds what reached the wire: a mirror's copy the floor drops must not overwrite it.
    #[test]
    fn quote_map_ignores_a_dropped_mirror_copy() {
        let (mut a, mut rx, map) = mapped();
        let first = ident_quote(1_000, 100.0, 7);
        a.emit(FeedMessage::Quote(first.clone()), edge(1), TEST_CATEGORY);
        let mut late = ident_quote(1_000, 100.5, 7);
        late.recv_ts_ns = 9_999;
        a.emit(FeedMessage::Quote(late), edge(2), TEST_CATEGORY);
        assert_eq!(
            drain_quotes(&mut rx),
            vec![(1_000, 100.0)],
            "fixture: B dropped"
        );
        let e = held_quote(&map, &first).unwrap();
        assert_eq!((e.bid, e.as_of_ns), (100.0, first.recv_ts_ns));
    }

    #[test]
    fn quote_map_records_the_update_id_forward() {
        let (mut a, _rx, map) = mapped();
        let q = NormalizedQuote {
            channel: 1,
            instrument_id: 7,
            category: "perps".into(),
            ..id_quote("QMAP_FWD", 5, 1_000, 100.0, 1_005)
        };
        a.emit(FeedMessage::Quote(q.clone()), edge(1), TEST_CATEGORY);
        let e = held_quote(&map, &q).expect("written");
        assert_eq!((e.venue_update_id, e.bid, e.as_of_ns), (5, 100.0, 1_005));
    }

    #[test]
    fn quote_map_ignores_a_decided_update_id_copy() {
        let (mut a, mut rx, map) = mapped();
        let q = |recv| NormalizedQuote {
            channel: 1,
            instrument_id: 7,
            category: "perps".into(),
            ..id_quote("QMAP_DEC", 5, 1_000, 100.0, recv)
        };
        a.emit(FeedMessage::Quote(q(1_005)), edge(1), TEST_CATEGORY);
        a.emit(FeedMessage::Quote(q(2_005)), edge(2), TEST_CATEGORY);
        assert_eq!(
            drain_quotes(&mut rx).len(),
            1,
            "fixture: the copy was decided"
        );
        assert_eq!(held_quote(&map, &q(0)).unwrap().as_of_ns, 1_005);
    }

    #[test]
    fn quote_map_records_a_quote_with_no_source_ts() {
        let (mut a, _rx, map) = mapped();
        let mut q = ident_quote(0, 100.0, 7);
        q.recv_ts_ns = 42;
        a.emit(FeedMessage::Quote(q.clone()), edge(1), TEST_CATEGORY);
        let e = held_quote(&map, &q).expect("written");
        assert_eq!((e.source_ts_ns, e.as_of_ns), (0, 42));
    }

    #[test]
    fn quote_map_records_trades_on_both_send_points() {
        let (mut a, _rx, map) = mapped();
        let mut with_id = trade(77);
        with_id.instrument_id = 1;
        let mut no_id = trade(0);
        no_id.instrument_id = 2;
        a.emit(FeedMessage::Trade(with_id.clone()), edge(1), TEST_CATEGORY);
        a.emit(FeedMessage::Trade(no_id.clone()), edge(1), TEST_CATEGORY);
        let e = held_trade(&map, &with_id).expect("windowed send written");
        assert_eq!((e.price, e.size, e.trade_id), (0.62, 100.0, 77));
        assert_eq!((e.source_ts_ns, e.as_of_ns), (1_000, 2_000));
        assert!(held_trade(&map, &no_id).is_some(), "id-less send written");

        let mut dup = with_id.clone();
        dup.recv_ts_ns = 9_000;
        a.emit(FeedMessage::Trade(dup), edge(2), TEST_CATEGORY);
        assert_eq!(held_trade(&map, &with_id).unwrap().as_of_ns, 2_000);
    }

    /// `trade` on instrument 1 with `trade_id`, venue time `source_ts_ns` and price `price`.
    fn timed_trade(trade_id: u64, source_ts_ns: u64, price: f64) -> NormalizedTrade {
        NormalizedTrade {
            instrument_id: 1,
            source_ts_ns,
            price,
            recv_ts_ns: source_ts_ns + 5,
            ..trade(trade_id)
        }
    }

    /// A print stamped far past its receive time is refused before it reaches the wire or the
    /// map: held, it would outrank every later print by venue time and never read as stale.
    #[test]
    fn a_future_stamped_trade_is_refused_and_does_not_pin_the_last_trade() {
        let venue = "TradeFutureSkew";
        let (mut a, mut rx, map) = mapped();
        let recv = now_ns();
        let mut ahead = timed_trade(7, recv + 10 * MAX_FUTURE_SKEW_NS, 999.0);
        ahead.venue = venue.into();
        ahead.recv_ts_ns = recv;
        a.emit(FeedMessage::Trade(ahead.clone()), edge(1), TEST_CATEGORY);
        assert!(
            rx.try_recv().is_err(),
            "the far-future print is not broadcast"
        );
        assert!(held_trade(&map, &ahead).is_none());
        assert_eq!(
            metrics()
                .trades_future_rejected
                .with_label_values(&[venue])
                .get(),
            1
        );

        // Within the skew bound: a later honest print is admitted and becomes the last trade.
        let mut honest = timed_trade(8, recv + MAX_FUTURE_SKEW_NS, 100.0);
        honest.venue = venue.into();
        honest.recv_ts_ns = recv;
        a.emit(FeedMessage::Trade(honest.clone()), edge(1), TEST_CATEGORY);
        assert!(rx.try_recv().is_ok());
        assert_eq!(held_trade(&map, &honest).unwrap().price, 100.0);
    }

    /// The trade dedup admits any id it has not seen, in arrival order, so a mirror's late copy
    /// of an older print is still broadcast. The map answers "what was the last trade", so that
    /// older print must not replace the newer one it already holds.
    #[test]
    fn an_older_trade_does_not_replace_a_newer_one() {
        let (mut a, mut rx, map) = mapped();
        let six = timed_trade(6, 2_000, 101.0);
        a.emit(FeedMessage::Trade(six.clone()), edge(1), TEST_CATEGORY);
        a.emit(
            FeedMessage::Trade(timed_trade(5, 1_000, 100.0)),
            edge(2),
            TEST_CATEGORY,
        );
        let mut broadcast = 0;
        while let Ok(m) = rx.try_recv() {
            broadcast += matches!(&*m, FeedMessage::Trade(_)) as usize;
        }
        assert_eq!(broadcast, 2, "both prints still reach the wire");
        let held = held_trade(&map, &six).unwrap();
        assert_eq!((held.trade_id, held.price), (6, 101.0));
    }

    /// The id-less send point (`trade_id == 0`) orders by venue time the same way.
    #[test]
    fn an_older_id_less_trade_does_not_replace_a_newer_one() {
        let (mut a, _rx, map) = mapped();
        let newer = timed_trade(0, 2_000, 101.0);
        a.emit(FeedMessage::Trade(newer.clone()), edge(1), TEST_CATEGORY);
        a.emit(
            FeedMessage::Trade(timed_trade(0, 1_000, 100.0)),
            edge(1),
            TEST_CATEGORY,
        );
        assert_eq!(held_trade(&map, &newer).unwrap().price, 101.0);
    }

    /// At equal venue times the trade id breaks the tie; a later time always replaces.
    #[test]
    fn trade_id_breaks_a_tie_in_venue_time() {
        let (mut a, _rx, map) = mapped();
        let t = timed_trade(8, 2_000, 101.0);
        a.emit(FeedMessage::Trade(t.clone()), edge(1), TEST_CATEGORY);
        a.emit(
            FeedMessage::Trade(timed_trade(7, 2_000, 100.0)),
            edge(1),
            TEST_CATEGORY,
        );
        assert_eq!(
            held_trade(&map, &t).unwrap().trade_id,
            8,
            "lower id at a tie"
        );
        a.emit(
            FeedMessage::Trade(timed_trade(9, 2_000, 102.0)),
            edge(1),
            TEST_CATEGORY,
        );
        assert_eq!(
            held_trade(&map, &t).unwrap().trade_id,
            9,
            "higher id at a tie"
        );
        a.emit(
            FeedMessage::Trade(timed_trade(3, 3_000, 103.0)),
            edge(1),
            TEST_CATEGORY,
        );
        assert_eq!(
            held_trade(&map, &t).unwrap().trade_id,
            3,
            "a later time wins"
        );
    }

    /// A venue time of `0` means unavailable, so there is no order to keep: the latest arrival
    /// replaces, as before.
    #[test]
    fn a_trade_without_venue_time_replaces_by_arrival() {
        let (mut a, _rx, map) = mapped();
        let t = timed_trade(6, 2_000, 101.0);
        a.emit(FeedMessage::Trade(t.clone()), edge(1), TEST_CATEGORY);
        a.emit(
            FeedMessage::Trade(timed_trade(5, 0, 100.0)),
            edge(1),
            TEST_CATEGORY,
        );
        assert_eq!(held_trade(&map, &t).unwrap().trade_id, 5);
    }

    /// A quote and a trade for one instrument share one entry, each half kept by its own writer.
    #[test]
    fn quote_map_keeps_quote_and_trade_halves_apart() {
        let (mut a, _rx, map) = mapped();
        let q = ident_quote(1_000, 100.0, 7);
        let mut t = trade(77);
        (t.venue, t.source_name, t.source_id) = (q.venue.clone(), q.venue.clone(), q.source_id);
        (t.category, t.channel, t.instrument_id) = (q.category.clone(), 1, 7);
        a.emit(FeedMessage::Quote(q.clone()), edge(1), TEST_CATEGORY);
        a.emit(FeedMessage::Trade(t), edge(1), TEST_CATEGORY);
        let v = crate::model::lock(&map)
            .get(&quote_key(&q).unwrap())
            .cloned()
            .unwrap();
        assert!(v.quote.is_some() && v.trade.is_some());
    }

    #[test]
    fn quote_map_skips_a_quote_without_identity() {
        let (mut a, mut rx, map) = mapped();
        a.emit(
            FeedMessage::Quote(quote(1_000, 100.0, 101.0)),
            edge(1),
            TEST_CATEGORY,
        );
        assert_eq!(drain_quotes(&mut rx).len(), 1, "still broadcast");
        assert!(crate::model::lock(&map).is_empty());
    }

    /// Two instruments whose truncated symbols collide keep their own entries.
    #[test]
    fn two_instruments_sharing_a_symbol_keep_separate_entries() {
        let (mut a, _rx, map) = mapped();
        let one = ident_quote(1_000, 100.0, 1);
        let two = ident_quote(1_001, 200.0, 2);
        assert_eq!(one.symbol, two.symbol);
        a.emit(FeedMessage::Quote(one.clone()), edge(1), TEST_CATEGORY);
        a.emit(FeedMessage::Quote(two.clone()), edge(1), TEST_CATEGORY);
        assert_eq!(crate::model::lock(&map).len(), 2);
        assert_eq!(held_quote(&map, &one).unwrap().bid, 100.0);
        assert_eq!(held_quote(&map, &two).unwrap().bid, 200.0);
    }

    /// Off is the default: nothing is set, and every send still reaches the broadcast.
    #[test]
    fn quote_map_unset_writes_nothing() {
        let (tx, mut rx) = broadcast::channel(64);
        let mut a = Arbiter::new(tx, TRADE_DEDUP_WINDOW);
        a.emit(
            FeedMessage::Quote(ident_quote(1_000, 100.0, 7)),
            edge(1),
            TEST_CATEGORY,
        );
        a.emit(FeedMessage::Trade(trade(77)), edge(1), TEST_CATEGORY);
        let mut n = 0;
        while rx.try_recv().is_ok() {
            n += 1;
        }
        assert_eq!(n, 2);
    }

    /// An instrument that moves to another Source ID takes its old identity's value with the
    /// catalog entry and book, or the old identity would keep answering with a dead quote.
    #[test]
    fn source_id_purge_drops_the_quote_map_entry() {
        let (mut a, _rx, map) = mapped();
        let q = ident_quote(1_000, 100.0, 7);
        a.emit(FeedMessage::Quote(q.clone()), edge(1), TEST_CATEGORY);
        let key = quote_key(&q).unwrap();
        assert!(crate::model::lock(&map).contains_key(&key), "fixture");
        a.release_source_market(&key, None, edge(1));
        assert!(!crate::model::lock(&map).contains_key(&key));
    }

    /// The channel purge is category- and channel-precise, and drops only the halves it is asked
    /// to: an entry left with neither half is removed rather than kept empty.
    #[test]
    fn forget_channel_values_spares_another_category_and_channel() {
        let (mut a, _rx, map) = mapped();
        let key = |category: &str, channel: u8| -> crate::model::BookKey {
            (
                SourceKey::new(1, "HYPERLIQUID".into()),
                category.into(),
                channel,
                9,
            )
        };
        let full = || crate::ingest::quote_map::LatestValues {
            quote: Some(crate::ingest::quote_map::QuoteEntry::of(&ident_quote(
                1_000, 100.0, 9,
            ))),
            trade: Some(crate::ingest::quote_map::TradeEntry::of(&trade(1))),
        };
        for k in [key("perps", 1), key("perps", 2), key("spot", 1)] {
            crate::model::lock(&map).insert(k, full());
        }
        assert_eq!(
            a.forget_channel_values("HYPERLIQUID", "perps", 1, true, false),
            1
        );
        let held = |k| {
            crate::model::lock(&map)
                .get(&k)
                .map(|v| (v.quote.is_some(), v.trade.is_some()))
        };
        assert_eq!(
            held(key("perps", 1)),
            Some((false, true)),
            "quote half only"
        );
        assert_eq!(
            a.forget_channel_values("HYPERLIQUID", "perps", 1, false, true),
            1
        );
        assert_eq!(held(key("perps", 1)), None, "an empty entry is removed");
        assert_eq!(held(key("perps", 2)), Some((true, true)));
        assert_eq!(held(key("spot", 1)), Some((true, true)));
    }

    /// Past the unregistered-label cap every further wire ID shares one `SourceKey`, stored under id
    /// `0`. The purge matches the key a quote was filed under, so an ID past the cap still reaches
    /// its entry; matching the raw wire ID (`59_999` against a stored `0`) would leave the quote
    /// standing after a reset. Built with `SourceKey::new` rather than by filling the process-wide
    /// label cap, which other tests rely on staying open.
    #[test]
    fn source_purge_reaches_an_id_past_the_unregistered_cap() {
        let capped = || SourceKey::new(59_999, crate::ingest::sources::UNREGISTERED.into());
        assert_eq!(capped().id(), 0, "fixture: the cap collapses the id");
        let (mut a, _rx, map) = mapped();
        let key: crate::model::BookKey = (capped(), "perps".into(), 1, 9);
        crate::model::lock(&map).insert(
            key.clone(),
            crate::ingest::quote_map::LatestValues {
                quote: Some(crate::ingest::quote_map::QuoteEntry::of(&ident_quote(
                    1_000, 100.0, 9,
                ))),
                trade: None,
            },
        );
        a.forget_source_channel_values(&HashSet::from([capped()]), "perps", 1, true, false);
        assert!(!crate::model::lock(&map).contains_key(&key));
    }

    /// With no map wired the purge is a no-op that reports nothing.
    #[test]
    fn forget_channel_values_without_a_map_is_a_no_op() {
        let (tx, _rx) = broadcast::channel(4);
        let mut a = Arbiter::new(tx, TRADE_DEDUP_WINDOW);
        assert_eq!(
            a.forget_channel_values("HYPERLIQUID", "perps", 1, true, true),
            0
        );
    }

    fn edge(last_octet: u8) -> Transport {
        Transport::Edge(IpAddr::V4(Ipv4Addr::new(10, 0, 0, last_octet)))
    }
}
