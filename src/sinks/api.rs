//! The read-only `/v1` query API: a JSON-over-HTTP surface that answers from the shared,
//! already-computed state every other part of the bridge maintains — the instrument catalog
//! (`InstrumentSnapshot`), the MBO depth and MBP book replay maps (`DepthSnapshot`/`BookSnapshot`),
//! the latest top-of-book quotes (`QuoteMap`, with `--quote-map`), `history::Store`'s rolling
//! one-hour candles/prints, and `ingest::health::FeedHealth`'s per-venue liveness. The API mutates
//! none of this shared state. This module owns the derived `product_catalog` cache.
//!
//! Connection handling and response writing are the shared [`crate::sinks::http`] scaffolding (no
//! HTTP framework dependency, matching every other hand-rolled sink in this crate); this module only
//! supplies the request handler and the JSON envelopes.
//!
//! Like [`crate::sinks::ws`], [`bind`] is split from [`serve`] so a caller (the subscription
//! reconciler) can treat a bind failure as non-fatal — a taken port disables this sink without
//! taking the tunnel down with it.
//!
//! ## Design rules this module holds itself to
//!
//! - **A product id may be ambiguous.** [`crate::products::resolve`] can return more than one
//!   candidate for a bare `SOURCE:SYMBOL` id (the market-by-price protocol's `symbol` is a
//!   truncated display label that can collide across genuinely different markets — see
//!   `products.rs`). This module never silently picks one; it reports every candidate and lets the
//!   caller disambiguate with the `#<channel>.<instrument_id>` suffix.
//! - **`book` never claims more completeness than [`crate::model::BookAccumulator::baselined`]
//!   backs.** An accumulator that has not folded in a producer re-baseline holds only the levels
//!   that moved since it started accumulating; serving that as `"complete": true` would tell an
//!   agent to treat a partial reconstruction as the whole book.
//! - **No field is fabricated to fill out the emulated envelope.** `price_increment` is the
//!   definition's own `Tick Size` at its price exponent — the tradable increment, not the
//!   fixed-point granularity, which they are not the same thing (see [`price_increment_string`]) —
//!   and `tick_size` is present beside it exactly when the publisher stated one, so a caller can
//!   tell which of the two it was given (see [`product_entry`]); `base_increment` is derived from
//!   the instrument's own qty exponent (`10^exponent`);
//!   `volume_24h`, `price_percentage_change_24h`, `base_currency_id`/`quote_currency_id` and
//!   `quote_increment` have no honest basis in this crate's reference data or its one-hour window,
//!   so they are omitted rather than guessed. An absent field is safe under PROTOCOL.md's
//!   forward-compat rule; a fabricated one silently corrupts an agent's reasoning.
//! - **Errors carry a remedy.** Every error body names what went wrong *and* what to do about it —
//!   see [`product_not_found`] / [`invalid_granularity`] / [`ambiguous_response`].
//!
//! No TLS (consistent with the rest of the service surface); terminate at a reverse proxy if this
//! endpoint is exposed beyond a trusted network.

use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex},
};

use anyhow::Result;
use serde_json::{json, Value};
use tokio::net::TcpListener;
use tracing::info;

use super::http::{self, Request, Response};
use crate::{
    history,
    ingest::{
        arbiter::SharedArbiter,
        channel_filter::ChannelFilter,
        feeds::{feeds, Feed, FeedKind},
        health::{SharedFeedHealth, TapeLiveness},
        processor::DEPTH_LEVELS,
        public_input::instrument_known,
        quote_map::tob_candidate,
        race::{Figures, Kind, EDGE, PUBLIC},
        sources::source_ids_of,
    },
    market_data::native::decimal as decimal_string,
    model::{
        category_arc, venue_arc, BookSnapshot, DepthSnapshot, InstrumentSnapshot,
        NormalizedInstrument, QuoteMap,
    },
    products::{self, Resolution},
};

/// Max connections handled concurrently — same bound as [`crate::sinks::metrics`].
const MAX_CONNS: usize = 32;

/// Default candles per request when `limit` is omitted.
const DEFAULT_CANDLE_LIMIT: usize = 100;

/// `limit` on `candles` caps here regardless of what the caller asks for, matching the emulated
/// API. When it binds, the `retention` block's `truncated` says so.
const MAX_CANDLE_LIMIT: usize = 350;

/// Levels served per side on `book` / `best_bid_ask`. A deliberate serving cap independent of
/// [`crate::model::BookAccumulator::baselined`]: even a fully re-baselined book is truncated here,
/// and that truncation also gates `"complete"` — see [`book`].
const MAX_LEVELS_PER_SIDE: usize = 50;

/// Recent prints returned by `ticker`.
const DEFAULT_TICKER_TRADES: usize = 50;

/// The accepted `granularity` values, in the enum order PROTOCOL.md-adjacent tooling expects, paired
/// with their length in seconds. A value outside this list is the one thing that IS an error here —
/// a coarser-than-the-window value inside it is not (see [`candles`]).
const GRANULARITIES: &[(&str, u64)] = &[
    ("ONE_MINUTE", 60),
    ("FIVE_MINUTE", 300),
    ("FIFTEEN_MINUTE", 900),
    ("THIRTY_MINUTE", 1_800),
    ("ONE_HOUR", 3_600),
    ("TWO_HOUR", 7_200),
    ("SIX_HOUR", 21_600),
    ("ONE_DAY", 86_400),
];

type CatalogRows = Arc<[(NormalizedInstrument, bool)]>;

/// Shared read-only state the query API answers from. The ingest pipeline and other owners
/// mutate the shared handles, including `history::Store` through its ingest call. The API
/// only reads through them. `product_catalog` is a derived cache owned by this module.
struct ApiState {
    instruments: InstrumentSnapshot,
    product_catalog: Mutex<Option<(u64, CatalogRows)>>,
    depth: DepthSnapshot,
    books: BookSnapshot,
    history: Arc<Mutex<history::Store>>,
    health: SharedFeedHealth,
    /// The runtime-mutable channel filter, the same shared handle the reconciler and the admin
    /// surface read/replace (`main.rs`) — never a second instance. `/v1/status`'s `channels` block
    /// reads it fresh on every request, so a filter change via `POST /admin/channels` is reflected
    /// immediately, with no reconcile tick needed to observe it (the tick is what applies it to the
    /// running receiver set, not what this surface reports).
    filter: Arc<Mutex<ChannelFilter>>,
    /// The `--feed`/`--publisher-port`-selected rows this process may run — fixed for the process's
    /// lifetime, mirroring `sinks::admin::AdminState::enabled`. What the `channels` block iterates.
    enabled: Vec<Feed>,
    /// Read for `/v1/race`'s board only.
    arbiter: SharedArbiter,
    /// `None` when `--quote-map` is off. Read only for a product no book answers.
    quote_map: Option<QuoteMap>,
}

/// Bind the listener up front so the caller can decide what a bind failure means — mirrors
/// [`crate::sinks::ws::bind`]. A taken port must not be fatal to the whole process.
pub async fn bind(addr: &str) -> Result<TcpListener> {
    let listener = TcpListener::bind(addr).await?;
    info!(bind = %addr, "query API listening");
    Ok(listener)
}

/// The accept loop, split out so tests (and a future `main`) can drive a pre-bound listener —
/// mirrors [`crate::sinks::ws::serve`].
#[allow(clippy::too_many_arguments)]
pub async fn serve(
    listener: TcpListener,
    instruments: InstrumentSnapshot,
    depth: DepthSnapshot,
    books: BookSnapshot,
    history: Arc<Mutex<history::Store>>,
    health: SharedFeedHealth,
    filter: Arc<Mutex<ChannelFilter>>,
    enabled: Vec<Feed>,
    arbiter: SharedArbiter,
    quote_map: Option<QuoteMap>,
) -> Result<()> {
    let state = Arc::new(ApiState {
        instruments,
        product_catalog: Default::default(),
        depth,
        books,
        history,
        health,
        filter,
        enabled,
        arbiter,
        quote_map,
    });
    http::serve_loop_with_policy(
        listener,
        MAX_CONNS,
        http::HostPolicy::LoopbackAndDockerHost,
        Arc::new(move |req: &Request| handle(&state, req)),
    )
    .await
}

/// Answer one parsed request. Read-only: only `GET` is meaningful.
fn handle(state: &ApiState, req: &Request) -> Response {
    if req.method != "GET" {
        return error_json(
            "405 Method Not Allowed",
            "method_not_allowed",
            "Only GET is supported.".to_string(),
            "Retry with GET.",
        );
    }

    let path = req.path.as_str();
    if path == "/v1/products" {
        return products_list(state, req);
    }
    if path == "/v1/best_bid_ask" {
        return best_bid_ask(state, req);
    }
    if path == "/v1/status" {
        return status(state);
    }
    if path == "/v1/race" {
        return race(state);
    }
    if let Some(rest) = path.strip_prefix("/v1/products/") {
        return product_scoped(state, rest, req);
    }
    unknown_endpoint(path)
}

// ---------------------------------------------------------------------------------------------
// Routing within /v1/products/{id}[/ticker|/candles|/book]
// ---------------------------------------------------------------------------------------------

fn product_scoped(state: &ApiState, rest: &str, req: &Request) -> Response {
    let mut parts = rest.splitn(2, '/');
    let raw_id = parts.next().unwrap_or("");
    let sub = parts.next();
    let id = http::percent_decode(raw_id);

    let Some(parsed) = products::parse(&id) else {
        return invalid_product_id(&id);
    };

    let resolved = match products::resolve(&state.instruments, &parsed) {
        Resolution::None => return product_not_found(&id),
        Resolution::Ambiguous(candidates) => return ambiguous_response(&id, candidates),
        Resolution::One(p) => p,
    };

    let Some(inst) = lookup_instrument(
        state,
        resolved.source_id,
        &resolved.category,
        resolved.channel,
        resolved.instrument_id,
    ) else {
        // resolve() found this identity in the same snapshot a moment ago; only a concurrent
        // eviction/removal between the two locks could get here. Report it the same as any other
        // miss rather than panicking on a benign race.
        return product_not_found(&id);
    };

    match sub {
        None | Some("") => {
            let ambiguous = is_ambiguous(state, &inst.venue, &inst.symbol);
            ok_json(json!({ "product": product_entry(state, &inst, ambiguous) }))
        }
        Some("ticker") => ticker(state, &inst),
        Some("candles") => candles(state, &inst, req),
        Some("book") => book(state, &inst),
        Some(other) => unknown_subresource(other),
    }
}

/// Re-fetch the full instrument record for an identity `resolve()` already matched.
/// `InstrumentSnapshot` is keyed exactly on this identity (`(source, category, channel,
/// instrument_id)`), so this is a direct lookup, not a scan — the source key is rebuilt from
/// `source_id` (`SourceKey::from_id`), as `ingest::processor` built it when it wrote the entry. `category` must come from the same resolved
/// `ProductId` `resolve()` returned: two disjoint universes under one Source ID can share
/// `(channel, instrument_id)`, and a lookup keyed on the wire identity alone would silently name
/// whichever universe's entry happened to occupy that slot.
fn lookup_instrument(
    state: &ApiState,
    source_id: u16,
    category: &Arc<str>,
    channel: u8,
    instrument_id: u32,
) -> Option<NormalizedInstrument> {
    let map = crate::model::lock(&state.instruments);
    map.get(&(
        crate::model::SourceKey::from_id(source_id),
        category.clone(),
        channel,
        instrument_id,
    ))
    .cloned()
}

/// Sort on exactly `InstrumentSnapshot`'s own key (`(source, category, channel, instrument_id)`),
/// the one tuple that uniquely identifies every entry, so a cursor walk neither skips nor repeats.
fn sort_catalog(instruments: &mut [NormalizedInstrument]) {
    instruments.sort_by(|a, b| {
        (
            a.venue.as_ref(),
            a.source_id,
            a.category.as_ref(),
            a.channel,
            a.instrument_id,
        )
            .cmp(&(
                b.venue.as_ref(),
                b.source_id,
                b.category.as_ref(),
                b.channel,
                b.instrument_id,
            ))
    });
}

/// Whether more than one instrument shares `(name, symbol)` — what decides whether a `product_id`
/// needs its `#<channel>.<instrument_id>` suffix to stay unique. By name, not ID: several IDs may
/// share a name, and the product id carries only the name.
fn is_ambiguous(state: &ApiState, name: &str, symbol: &Arc<str>) -> bool {
    let map = crate::model::lock(&state.instruments);
    map.values()
        .filter(|i| i.venue.as_ref() == name && i.symbol.as_ref() == symbol.as_ref())
        .count()
        > 1
}

/// Whether more than one instrument shares `(source_id, symbol)` — the grain the `depth` snapshot
/// is keyed on, so what decides whether [`best_levels`] can name whose inside market it holds. By
/// ID, unlike [`is_ambiguous`]: two IDs under one name keep separate depth entries.
fn depth_is_ambiguous(state: &ApiState, source_id: u16, symbol: &Arc<str>) -> bool {
    let map = crate::model::lock(&state.instruments);
    map.values()
        .filter(|i| i.source_id == source_id && i.symbol.as_ref() == symbol.as_ref())
        .count()
        > 1
}

// ---------------------------------------------------------------------------------------------
// GET /v1/products, GET /v1/products/{id}
// ---------------------------------------------------------------------------------------------

fn product_catalog(state: &ApiState) -> CatalogRows {
    // Serialize rebuilds without holding the ingest lock during sorting or rendering.
    let mut cached = crate::model::lock(&state.product_catalog);
    let (revision, mut instruments) = {
        let map = crate::model::lock(&state.instruments);
        let revision = map.revision();
        if let Some((cached_revision, rows)) = cached.as_ref() {
            if *cached_revision == revision {
                return Arc::clone(rows);
            }
        }
        (revision, map.values().cloned().collect::<Vec<_>>())
    };
    sort_catalog(&mut instruments);
    let mut counts = HashMap::with_capacity(instruments.len());
    for i in &instruments {
        *counts
            .entry((i.venue.as_ref(), i.symbol.as_ref()))
            .or_insert(0) += 1;
    }
    let ambiguous: Vec<_> = instruments
        .iter()
        .map(|i| counts[&(i.venue.as_ref(), i.symbol.as_ref())] > 1)
        .collect();
    let rows: CatalogRows = instruments.into_iter().zip(ambiguous).collect();
    *cached = Some((revision, Arc::clone(&rows)));
    rows
}

fn products_list(state: &ApiState, req: &Request) -> Response {
    let limit = match req.query("limit") {
        None => None,
        Some(s) => match s.parse::<usize>() {
            Ok(n) if n > 0 => Some(n),
            _ => return invalid_products_limit(s),
        },
    };
    let offset = match req.query("cursor") {
        None => 0,
        Some(s) => match s.parse::<usize>() {
            Ok(n) => n,
            Err(_) => return invalid_cursor(s),
        },
    };

    let instruments = product_catalog(state);
    let total = instruments.len();
    let page = {
        let start = offset.min(total);
        match limit {
            None => &instruments[start..],
            Some(n) => &instruments[start..(start + n).min(total)],
        }
    };
    // A `cursor` is reported only when strictly more remain past this page — an exhausted
    // catalog (or an unbounded request) carries none, so a caller can stop on its absence alone
    // rather than guessing from an empty `products` array (which a genuinely empty catalog also
    // produces).
    let next_cursor = limit.and_then(|n| {
        let next = offset + n;
        (next < total).then_some(next)
    });

    let products: Vec<Value> = page
        .iter()
        .map(|(i, ambiguous)| product_entry(state, i, *ambiguous))
        .collect();

    let mut body = json!({ "products": products });
    if let Some(cursor) = next_cursor {
        body["cursor"] = json!(cursor.to_string());
    }
    ok_json(body)
}

/// One product's identity + registry-derived fields. Carries the discrete identity fields
/// (`source_id`/`source_name`/`symbol`/`channel`/`instrument_id`) alongside the rendered `product_id`
/// string — an agent joining on identity should never have to re-parse the display id.
///
/// `tick_size` is **present only when the publisher stated one**, and that presence is the caller's
/// signal for which of two things `price_increment` is: the venue's tradable tick when it is there,
/// the fixed-point granularity when it is not (see [`price_increment_string`]). Reporting `0` for
/// "none stated" instead would hand an agent a number it can divide or round by; an absent field it
/// has to handle. Raw and in the same units as the `instrument` message's field of the same name,
/// not a decimal string like the increments: it is wire metadata, and one name must not mean two
/// things across the two surfaces.
fn product_entry(state: &ApiState, i: &NormalizedInstrument, ambiguous: bool) -> Value {
    let pid = products::ProductId::of(i);
    let mut entry = json!({
        "product_id": pid.render(ambiguous),
        "source_id": i.source_id,
        "source_name": i.source_name.as_ref(),
        // The pre-rename key, kept for one release with the identical value. Unlike a `quote`, a
        // product entry carries no `venue` to fall back on, and the CLI is packaged and installed
        // independently of the container it queries — `scripts/connect.sh` offers the CLI *after* the
        // container is healthy, so the installer's own flow produces an old CLI against a new bridge.
        // Dropping it outright makes `products list` fail there with a missing-field error.
        "source": i.source_name.as_ref(),
        "symbol": i.symbol.as_ref(),
        "channel": i.channel,
        "instrument_id": i.instrument_id,
        "price_increment": price_increment_string(i.tick_size, i.price_exponent),
        "base_increment": increment_string(i.qty_exponent),
        // The product's own engine: two Source IDs sharing one name keep separate health.
        "status": if state.health.source_up(feeds(), i.venue.as_ref(), i.source_id) { "online" } else { "offline" },
    });
    let (feed_kind, book_complete) = feed_kind_for(state, i);
    entry["feed_kind"] = json!(feed_kind);
    // Present only for a market with a book: `false` is a market every new WebSocket subscriber is
    // bootstrapped without — `status` is venue-level and reads `online` throughout.
    if let Some(complete) = book_complete {
        entry["book_complete"] = json!(complete);
    }
    if i.tick_size > 0 {
        entry["tick_size"] = json!(i.tick_size);
    }
    entry
}

/// `10^exponent` rendered as a decimal string — the fixed-point granularity, which is `base_increment`
/// and is the fallback for `price_increment`. Derivable from the instrument's own exponent, unlike
/// `quote_increment` (no honest basis; deliberately omitted — see the module docs).
fn increment_string(exponent: i8) -> String {
    decimal_string(10f64.powi(exponent as i32), exponent)
}

/// The **tradable** price increment: the definition's `Tick Size` at its own price exponent. The
/// two differ by orders of magnitude — BTC on Phoenix is exponent `-2` with a tick of `100`, so it
/// moves in dollars while `10^-2` claims cents — and `price_increment` conventionally means the
/// tradable one. A `tick_size` of `0` is the publisher stating none (every Hyperliquid definition
/// does), and there the granularity is the only honest answer left.
fn price_increment_string(tick_size: i64, price_exponent: i8) -> String {
    if tick_size <= 0 {
        return increment_string(price_exponent);
    }
    decimal_string(
        crate::ingest::codec_common::apply_exponent(tick_size, price_exponent),
        price_exponent,
    )
}

/// Best-effort feed-kind label for one instrument, derived from which snapshot actually holds data
/// for its exact identity — never fabricated. A `BookSnapshot` entry for `(venue, channel,
/// instrument_id)` means the serving row speaks Market-by-Price; failing that, a `DepthSnapshot`
/// entry for `(venue, symbol)` means Market-by-Order; failing that, fall back to the registry only
/// when it is unambiguous — filtered by `(venue, category)`, not venue alone, since one Source ID
/// can carry several disjoint universes on separate rows (see `ingest/feeds.rs`'s module docs) and
/// a venue-wide filter can never resolve a venue where one category's rows are single-kind but
/// another's are not. A category with exactly one `FEEDS` kind reports it. A category with
/// **several** rows (e.g. the perpetual-futures universe carrying both a Top-of-Book and a
/// Market-by-Price feed) has no book/depth evidence yet for *this* instrument, so which row
/// actually serves it is unknown — reporting the category's Top-of-Book row in that case would be
/// a guess (e.g. an about-to-baseline market-by-price instrument would misreport as
/// `top_of_book`), which this module's docs promise never to do.
///
/// Also returns whether the market's `book` replay entry is a complete book
/// ([`crate::model::BookAccumulator::baselined`]), `None` when it has none — read off the same lookup.
fn feed_kind_for(state: &ApiState, i: &NormalizedInstrument) -> (&'static str, Option<bool>) {
    {
        let books = crate::model::lock(&state.books);
        if let Some(acc) = books.get(&(
            crate::model::SourceKey::of(i),
            i.category.clone(),
            i.channel,
            i.instrument_id,
        )) {
            // The same accumulator serves both products. Which one it holds is the market's own
            // property, not the map's — reported as `market_by_price` regardless, every
            // Market-by-Order instrument misdescribes itself the moment it starts publishing.
            let kind = if acc.is_order_level() {
                "market_by_order"
            } else {
                "market_by_price"
            };
            return (kind, Some(acc.baselined()));
        }
    }
    {
        let depth = crate::model::lock(&state.depth);
        if depth.contains_key(&(crate::model::SourceKey::of(i), i.symbol.clone())) {
            return ("market_by_order", None);
        }
    }
    (registry_kind(feeds(), &i.venue, &i.category), None)
}

/// The registry rung of [`feed_kind_for`]: the one kind the rows of `(venue, category)` carry, or
/// `"unknown"` when they carry several (or none). Filtered by category and not by venue alone,
/// because one venue can hold universes whose rows differ: a venue-wide filter would see every
/// universe's kinds together and report `"unknown"` for a category that has exactly one. A pure
/// function of the rows so that is testable without depending on what the production document
/// happens to hold.
fn registry_kind(rows: &[Feed], venue: &str, category: &str) -> &'static str {
    let kinds: HashSet<FeedKind> = rows
        .iter()
        .filter(|f| f.venue == venue && f.category == category)
        .map(|f| f.kind)
        .collect();
    match kinds.len() {
        1 => feed_kind_label(*kinds.iter().next().expect("len() == 1")),
        _ => "unknown",
    }
}

fn feed_kind_label(kind: FeedKind) -> &'static str {
    match kind {
        FeedKind::TopOfBook => "top_of_book",
        FeedKind::Midpoint => "midpoint",
        FeedKind::MarketByOrder => "market_by_order",
        FeedKind::MarketByPrice => "market_by_price",
    }
}

// ---------------------------------------------------------------------------------------------
// GET /v1/products/{id}/candles
// ---------------------------------------------------------------------------------------------

fn candles(state: &ApiState, inst: &NormalizedInstrument, req: &Request) -> Response {
    let granularity_name = req.query("granularity").unwrap_or("ONE_MINUTE");
    let Some(granularity_secs) = granularity_secs(granularity_name) else {
        return invalid_granularity(granularity_name);
    };
    // A malformed or zero `limit` is rejected rather than silently substituting the default — the
    // same strictness `granularity` gets. `0` would otherwise return an empty array with no
    // indication anything was wrong with the request.
    let limit = match req.query("limit") {
        None => DEFAULT_CANDLE_LIMIT,
        Some(s) => match s.parse::<usize>() {
            Ok(n) if n > 0 => n.min(MAX_CANDLE_LIMIT),
            _ => return invalid_limit(s),
        },
    };

    let now_secs = crate::model::now_ns() / 1_000_000_000;
    let key = history::Key {
        source_id: inst.source_id,
        category: inst.category.clone(),
        channel: inst.channel,
        instrument_id: inst.instrument_id,
    };
    let (candles, retention) = {
        let store = crate::model::lock(&state.history);
        (
            store.candles(&key, granularity_secs, limit, now_secs),
            store.retention(&key, granularity_secs, limit, now_secs),
        )
    };

    let candles_json: Vec<Value> = candles
        .iter()
        .map(|c| {
            json!({
                "start": c.start.to_string(),
                "low": decimal_string(c.low, inst.price_exponent),
                "high": decimal_string(c.high, inst.price_exponent),
                "open": decimal_string(c.open, inst.price_exponent),
                "close": decimal_string(c.close, inst.price_exponent),
                "volume": decimal_string(c.volume, inst.qty_exponent),
            })
        })
        .collect();

    ok_json(json!({
        "candles": candles_json,
        "retention": {
            "window_seconds": retention.window_seconds,
            "oldest": retention.oldest.to_string(),
            "newest": retention.newest.to_string(),
            "truncated": retention.truncated,
            "held": retention.held,
        },
    }))
}

fn granularity_secs(name: &str) -> Option<u64> {
    GRANULARITIES
        .iter()
        .find(|(n, _)| *n == name)
        .map(|(_, secs)| *secs)
}

fn invalid_granularity(got: &str) -> Response {
    let accepted: Vec<&str> = GRANULARITIES.iter().map(|(n, _)| *n).collect();
    json_status(
        "400 Bad Request",
        json!({
            "error": "invalid_granularity",
            "message": format!("\"{got}\" is not a recognised granularity."),
            "remediation": format!("Use one of: {}", accepted.join(", ")),
            "accepted": accepted,
        }),
    )
}

// ---------------------------------------------------------------------------------------------
// GET /v1/products/{id}/ticker
// ---------------------------------------------------------------------------------------------

fn ticker(state: &ApiState, inst: &NormalizedInstrument) -> Response {
    let key = history::Key {
        source_id: inst.source_id,
        category: inst.category.clone(),
        channel: inst.channel,
        instrument_id: inst.instrument_id,
    };
    let trades = {
        let store = crate::model::lock(&state.history);
        store.recent_trades(&key, DEFAULT_TICKER_TRADES)
    };
    let trades_json: Vec<Value> = trades
        .iter()
        .map(|p| {
            json!({
                "time_ns": p.ts_ns.to_string(),
                "price": decimal_string(p.price, inst.price_exponent),
                "size": decimal_string(p.size, inst.qty_exponent),
            })
        })
        .collect();

    // One instrument, so one catalog scan — the same cost `book()` already pays per request.
    let best = book_or_quote(
        state,
        inst,
        depth_is_ambiguous(state, inst.source_id, &inst.symbol),
    );
    let (bid, ask) = best.map_or((None, None), |(bid, ask, _)| (bid, ask));
    let mut body = json!({
        "trades": trades_json,
        "best_bid": bid.map(|(p, _)| decimal_string(p, inst.price_exponent)),
        "best_ask": ask.map(|(p, _)| decimal_string(p, inst.price_exponent)),
    });
    if let Some((_, _, origin)) = best {
        tag_origin(&mut body, origin);
    }
    ok_json(body)
}

/// One side's best (price, size), or absent when nothing is derivable for it.
type Level = Option<(f64, f64)>;

#[derive(Debug, Clone, Copy, PartialEq)]
enum LevelsOrigin {
    Book,
    /// The quote map's top-of-book quote, with our receive time of it.
    Quote {
        as_of_ns: u64,
    },
}

/// [`best_levels`] when a book has a level on either side, else the quote map's entry for the same
/// identity; the two are never mixed. `None` when neither answers.
fn book_or_quote(
    state: &ApiState,
    inst: &NormalizedInstrument,
    ambiguous: bool,
) -> Option<(Level, Level, LevelsOrigin)> {
    match best_levels(state, inst, ambiguous) {
        (None, None) => {}
        (bid, ask) => return Some((bid, ask, LevelsOrigin::Book)),
    }
    let map = state.quote_map.as_ref()?;
    // Keyed by identity, unlike `depth`, so an ambiguous symbol still answers here.
    let key = (
        crate::model::SourceKey::of(inst),
        inst.category.clone(),
        inst.channel,
        inst.instrument_id,
    );
    let quote = crate::model::lock(map).get(&key).and_then(tob_candidate)?;
    Some((
        quote.bid,
        quote.ask,
        LevelsOrigin::Quote {
            as_of_ns: quote.as_of_ns,
        },
    ))
}

/// Adds `origin`, and for a quote `as_of_ns`, to a best-levels answer.
fn tag_origin(v: &mut Value, origin: LevelsOrigin) {
    match origin {
        LevelsOrigin::Book => v["origin"] = json!("book"),
        LevelsOrigin::Quote { as_of_ns } => {
            v["origin"] = json!("quote");
            v["as_of_ns"] = json!(as_of_ns.to_string());
        }
    }
}

/// The best (price, size) per side, derived from whichever full-state book snapshot this identity
/// actually has — the market-by-price accumulator's current top level if one exists (regardless of
/// `baselined()`: reporting only the touched top level as "the best available" does not claim
/// completeness the way replaying the whole book as a re-baseline would), else the market-by-order
/// depth snapshot's top level. `None` for a side with neither; [`book_or_quote`] falls back to the
/// quote map only when both are.
///
/// Reads `BookAccumulator::{best_bid, best_ask}` rather than `to_book()` — this only ever needs the
/// inside market, and materializing the market's entire level set (plus a `to_book` timestamp
/// syscall) to then discard everything past the first entry per side would be wasted work on every
/// `ticker`/`best_bid_ask` call.
///
/// An **order-level** accumulator is skipped rather than read: its levels exist only as resting
/// orders, so any answer from it is O(resting orders) — and this runs under the mutex the arbiter's
/// emit path takes on every published batch, once per instrument in the catalog on an unfiltered
/// `best_bid_ask`. The Market-by-Order `depth` snapshot below is the same book's inside market,
/// already derived, already top-N, and O(1) to read; that is what such a market answers from. (An
/// order-level market with no `depth` entry yet reports "not available", the same as any other
/// identity neither store holds.)
///
/// `ambiguous` is supplied by the caller rather than derived here: `is_ambiguous` scans the whole
/// catalog under the lock the ingest hot path's `upsert_instrument` writes on every refdata burst,
/// and the fall-through below is reached for *every* order-level and depth-only market — so deriving
/// it here would make one unfiltered `best_bid_ask` O(catalog²) with an acquisition per instrument.
/// That endpoint counts `(source_id, symbol)` once up front.
fn best_levels(state: &ApiState, inst: &NormalizedInstrument, ambiguous: bool) -> (Level, Level) {
    let from_book = {
        let books = crate::model::lock(&state.books);
        books
            .get(&(
                crate::model::SourceKey::of(inst),
                inst.category.clone(),
                inst.channel,
                inst.instrument_id,
            ))
            .filter(|acc| !acc.is_order_level())
            .map(|acc| (acc.best_bid(), acc.best_ask()))
    };
    // Falls through on an accumulator that *answered nothing*, not merely on an absent one: a market
    // holding only a bare `clear` is present and empty, and returning its `None` would shadow the
    // `depth` entry the same datagram wrote.
    if let Some(levels @ (Some(_), _) | levels @ (_, Some(_))) = from_book {
        return levels;
    }
    // ⚠️ Keyed by `(venue, symbol)`, and the wire symbol is a truncated label that two instruments
    // can share — the exact reason `BookSnapshot` is keyed on the identity instead. Where it is
    // ambiguous this cannot say whose inside market it holds, and reporting one identity's ticker
    // from another's book is worse than reporting nothing.
    if ambiguous {
        return (None, None);
    }
    let depth = crate::model::lock(&state.depth);
    if let Some(d) = depth.get(&(crate::model::SourceKey::of(inst), inst.symbol.clone())) {
        let bid = d.bids.first().map(|b| (b[0], b[1]));
        let ask = d.asks.first().map(|a| (a[0], a[1]));
        return (bid, ask);
    }
    (None, None)
}

// ---------------------------------------------------------------------------------------------
// GET /v1/products/{id}/book
// ---------------------------------------------------------------------------------------------

fn book(state: &ApiState, inst: &NormalizedInstrument) -> Response {
    let ambiguous = is_ambiguous(state, &inst.venue, &inst.symbol);
    let rendered_id = products::ProductId::of(inst).render(ambiguous);

    // Prefer the incremental market-by-price accumulator when this identity has one. Looked up by
    // the full category-carrying key (a category-blind lookup would return whichever universe's
    // market happened to collide first) since `inst.category` names exactly the universe this
    // instrument belongs to.
    //
    // Reads `top_levels` rather than `to_book` — same reasoning as `best_levels` above: `to_book`
    // materializes the market's entire level set (up to 2^18 of them) to then serve 50 per side,
    // and it would do so while still holding `state.books`. `Arbiter::apply_book_replay` takes that
    // same guard from inside `emit`, so a slow request here would stall ingest for every venue.
    //
    // An **order-level** market keeps nothing in those trees — its levels exist only as resting
    // orders — so `top_levels` would serve an empty book for an instrument the bridge holds in full.
    // Folding is O(resting orders) and cannot be avoided (the order map is unordered), so it is done
    // on a copy taken out from under the guard, the same discipline `sinks/hyperliquid.rs` follows:
    // ~617 µs held to clone the 44,598-order market against ~8.9 ms to fold it.
    let key = (
        crate::model::SourceKey::of(inst),
        inst.category.clone(),
        inst.channel,
        inst.instrument_id,
    );
    // One acquisition for both paths: an order-level market is copied out and folded after the guard
    // drops, a price-keyed one is read in place (its trees are already ordered, so there is nothing to
    // copy out for).
    enum Held {
        Fold(Box<crate::model::BookAccumulator>),
        Top(
            bool,
            u64,
            Option<u32>,
            Vec<(f64, f64)>,
            Vec<(f64, f64)>,
            usize,
            usize,
        ),
    }
    let held = {
        let books = crate::model::lock(&state.books);
        books.get(&key).map(|acc| {
            if acc.is_order_level() {
                Held::Fold(Box::new(acc.clone()))
            } else {
                let (bids, asks, bids_total, asks_total) = acc.top_levels(MAX_LEVELS_PER_SIDE);
                Held::Top(
                    acc.baselined(),
                    acc.source_ts_ns(),
                    acc.batch_id(),
                    bids,
                    asks,
                    bids_total,
                    asks_total,
                )
            }
        })
    };
    let mbp = match held {
        Some(Held::Fold(acc)) => {
            let (bids, asks) = acc.price_fold();
            let (bids_total, asks_total) = (bids.len(), asks.len());
            let level = |v: Vec<crate::model::CountedLevel>| -> Vec<(f64, f64)> {
                v.into_iter()
                    .take(MAX_LEVELS_PER_SIDE)
                    .map(|(price, size, _)| (price, size))
                    .collect()
            };
            Some((
                acc.baselined(),
                acc.source_ts_ns(),
                acc.batch_id(),
                level(bids),
                level(asks),
                bids_total,
                asks_total,
            ))
        }
        Some(Held::Top(baselined, ts, batch_id, bids, asks, bids_total, asks_total)) => {
            Some((baselined, ts, batch_id, bids, asks, bids_total, asks_total))
        }
        None => None,
    };
    if let Some((baselined, source_ts_ns, batch_id, bids, asks, bids_total, asks_total)) = mbp {
        // Our own serving cap, independent of `baselined()`: even a fully re-baselined book is
        // truncated here, and — unlike the market-by-order path below — we know the true pre-cap
        // count, so cutting real levels off is itself what makes the response incomplete.
        let cut_by_cap = bids_total > MAX_LEVELS_PER_SIDE || asks_total > MAX_LEVELS_PER_SIDE;
        // Honour `baselined()` for the completeness claim: an accumulator that has not folded in a
        // producer re-baseline holds only the levels that moved since it started accumulating (the
        // same fact `sinks/ws.rs::replay_scoped` acts on by skipping such a market on replay
        // entirely — this module reports the partial reconstruction instead of omitting it, since
        // the brief calls for a partial response with an honest `complete: false`, not a 404).
        let complete = baselined && !cut_by_cap;
        return book_response(
            &rendered_id,
            bids,
            asks,
            (source_ts_ns, batch_id),
            (inst.price_exponent, inst.qty_exponent),
            MAX_LEVELS_PER_SIDE,
            complete,
        );
    }

    // No market-by-price accumulator for this identity; fall back to the market-by-order depth
    // snapshot. PROTOCOL.md's guarantee for `depth` is that each message *self-heals* (a dropped one
    // is superseded by the next full-state message) — it says nothing about containing every level.
    // `NormalizedDepth` is always a top-`DEPTH_LEVELS` slice of a book that can hold vastly more (the
    // crate's own MBO fixture measures 44,598 real orders on one instrument), so "self-healing" must
    // not be conflated with "complete". The one case we CAN call complete: a side reporting fewer
    // than `DEPTH_LEVELS` entries proves the producer had nothing further to send for it — there is
    // nothing to truncate. At exactly `DEPTH_LEVELS`, more may exist beyond what we can see, so the
    // honest answer is "we don't know" — `complete: false`, not a guess.
    let depth_entry = {
        let d = crate::model::lock(&state.depth);
        d.get(&(crate::model::SourceKey::of(inst), inst.symbol.clone()))
            .cloned()
    };
    if let Some(d) = depth_entry {
        let complete = d.bids.len() < DEPTH_LEVELS && d.asks.len() < DEPTH_LEVELS;
        let bids: Vec<(f64, f64)> = d.bids.iter().map(|b| (b[0], b[1])).collect();
        let asks: Vec<(f64, f64)> = d.asks.iter().map(|a| (a[0], a[1])).collect();
        return book_response(
            &rendered_id,
            bids,
            asks,
            // The market-by-order path carries no committed slot — see `NormalizedBook::batch_id`.
            (d.source_ts_ns, None),
            (inst.price_exponent, inst.qty_exponent),
            DEPTH_LEVELS,
            complete,
        );
    }

    // Neither store has this identity: no book data has arrived yet. Report that honestly rather
    // than erroring — the product itself is real, it simply has no book to show right now.
    book_response(
        &rendered_id,
        Vec::new(),
        Vec::new(),
        (0, None),
        (inst.price_exponent, inst.qty_exponent),
        MAX_LEVELS_PER_SIDE,
        false,
    )
}

/// Assemble the `pricebook`/`coverage` envelope. `complete` is a claim about what this bridge has
/// **delivered**, not about what the venue holds: it follows `BookAccumulator::baselined`, which means
/// "these levels are the whole book as published", and a market re-baselined by a bare `clear` is
/// therefore complete-and-empty until the producer's next snapshot rotation refills it.
///
/// `levels_capped_at` and `complete` are the caller's
/// own honest completeness verdict for whichever path served this book (see [`book`] — the
/// market-by-price and market-by-order paths derive them differently, since one is a serving cap we
/// impose ourselves and the other is a producer-imposed slice we can only partially see past). This
/// function's own [`MAX_LEVELS_PER_SIDE`] truncation is a last-resort defensive bound (it never
/// actually binds for the market-by-order path, since `DEPTH_LEVELS` is far smaller) and does not by
/// itself downgrade `complete` — the caller has already accounted for whatever cap applies to it.
fn book_response(
    product_id: &str,
    mut bids: Vec<(f64, f64)>,
    mut asks: Vec<(f64, f64)>,
    (time_ns, batch_id): (u64, Option<u32>),
    (price_exponent, qty_exponent): (i8, i8),
    levels_capped_at: usize,
    complete: bool,
) -> Response {
    bids.truncate(MAX_LEVELS_PER_SIDE);
    asks.truncate(MAX_LEVELS_PER_SIDE);
    let levels_returned = bids.len() + asks.len();

    let render = |levels: &[(f64, f64)]| -> Vec<Value> {
        levels
            .iter()
            .map(|(p, s)| {
                json!([
                    decimal_string(*p, price_exponent),
                    decimal_string(*s, qty_exponent)
                ])
            })
            .collect()
    };

    let mut pricebook = json!({
        "product_id": product_id,
        "bids": render(&bids),
        "asks": render(&asks),
        "time": time_ns.to_string(),
    });
    // Omitted, never null, until a `BatchBoundary` has named one: the venue's committed slot, which
    // is what turns a ladder comparison against a slot-stamped venue snapshot from a time-window
    // one (measuring sampling skew) into an instantaneous one.
    if let Some(id) = batch_id {
        pricebook["batch_id"] = json!(id);
    }
    ok_json(json!({
        "pricebook": pricebook,
        "coverage": {
            "levels_returned": levels_returned,
            "levels_capped_at": levels_capped_at,
            "complete": complete,
        },
    }))
}

// ---------------------------------------------------------------------------------------------
// GET /v1/best_bid_ask
// ---------------------------------------------------------------------------------------------

/// The identity `best_bid_ask`'s `product_ids` filter matches on — `(source_id, category,
/// channel, instrument_id)`, one universe's key (see `products::resolve`'s docs for why category
/// must be part of it: two disjoint universes under one Source ID can share `(channel,
/// instrument_id)`).
type ProductKey = (u16, Arc<str>, u8, u32);

fn best_bid_ask(state: &ApiState, req: &Request) -> Response {
    // Same discipline as `products_list`: snapshot the catalog and drop the `instruments` lock
    // before looping — `book_or_quote` takes `books`/`depth`/the quote map per instrument, and
    // materializing a `NormalizedInstrument` clone up front is far cheaper than holding the catalog
    // lock across every instrument's lookups.
    let instruments: Vec<NormalizedInstrument> = {
        let map = crate::model::lock(&state.instruments);
        map.values().cloned().collect()
    };
    let mut counts: HashMap<(String, String), usize> = HashMap::new();
    let mut depth_counts: HashMap<(u16, &str), usize> = HashMap::new();
    for i in &instruments {
        *counts
            .entry((i.venue.to_string(), i.symbol.to_string()))
            .or_insert(0) += 1;
        *depth_counts.entry((i.source_id, &i.symbol)).or_insert(0) += 1;
    }

    // `product_ids==A,B` (comma-separated, matching the emulated tool's own filter) narrows the
    // response to exactly those identities. Each one is resolved exactly the way
    // `/v1/products/{id}` resolves its single id — an invalid/unrecognised/ambiguous entry gets
    // that same error rather than a fourth convention invented just for this list endpoint.
    // Filtering happens here, before serialization, so `--jq`/`--output json` see the narrowed set
    // too, not just the table renderer. No parameter (or an empty one) keeps today's behaviour:
    // every product with a derivable quote.
    let selected: Option<HashSet<ProductKey>> = match req.query("product_ids") {
        None => None,
        Some(raw) => {
            let ids: Vec<&str> = raw
                .split(',')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .collect();
            if ids.is_empty() {
                None
            } else {
                let mut keys = HashSet::new();
                for id in ids {
                    let Some(parsed) = products::parse(id) else {
                        return invalid_product_id(id);
                    };
                    match products::resolve(&state.instruments, &parsed) {
                        Resolution::None => return product_not_found(id),
                        Resolution::Ambiguous(candidates) => {
                            return ambiguous_response(id, candidates)
                        }
                        Resolution::One(p) => {
                            keys.insert((
                                p.source_id,
                                p.category.clone(),
                                p.channel,
                                p.instrument_id,
                            ));
                        }
                    }
                }
                Some(keys)
            }
        }
    };

    let mut pricebooks = Vec::new();
    for i in &instruments {
        if let Some(keys) = &selected {
            let key = (i.source_id, i.category.clone(), i.channel, i.instrument_id);
            if !keys.contains(&key) {
                continue;
            }
        }
        // Counted once up front rather than `best_levels` re-scanning the catalog per instrument,
        // which is what made this O(catalog²). By name for `product_id`, by ID for the `depth`
        // fallback, since that is the grain each is keyed on.
        let ambiguous = counts
            .get(&(i.venue.to_string(), i.symbol.to_string()))
            .copied()
            .unwrap_or(1)
            > 1;
        let depth_ambiguous = depth_counts
            .get(&(i.source_id, i.symbol.as_ref()))
            .copied()
            .unwrap_or(1)
            > 1;
        let Some((bid, ask, origin)) = book_or_quote(state, i, depth_ambiguous) else {
            // Nothing derivable for this identity; omitting it is honest, a zeroed/fabricated level
            // would not be.
            continue;
        };
        let product_id = products::ProductId::of(i).render(ambiguous);
        let mut pricebook = json!({
            "product_id": product_id,
            "bids": bid.map(|(p, s)| vec![json!([decimal_string(p, i.price_exponent), decimal_string(s, i.qty_exponent)])]).unwrap_or_default(),
            "asks": ask.map(|(p, s)| vec![json!([decimal_string(p, i.price_exponent), decimal_string(s, i.qty_exponent)])]).unwrap_or_default(),
        });
        tag_origin(&mut pricebook, origin);
        pricebooks.push(pricebook);
    }
    ok_json(json!({ "pricebooks": pricebooks }))
}

// ---------------------------------------------------------------------------------------------
// GET /v1/race
// ---------------------------------------------------------------------------------------------

/// Each public input's race against the edge (`ingest::race`), read after the arbiter's lock is
/// released. A symbol is defined only where the input's own resolver resolves it, so its status
/// follows the rule the backstop emits by; a venue is catalogued under any ID its name carries.
fn race(state: &ApiState) -> Response {
    let snap = crate::ingest::arbiter::lock(&state.arbiter)
        .race_board()
        .snapshot();
    let mut catalogued: HashMap<&str, bool> = snap
        .venues
        .iter()
        .map(|v| (v.venue.as_str(), false))
        .collect();
    for i in crate::model::lock(&state.instruments).values() {
        if let Some(any) = catalogued.get_mut(i.venue.as_ref()) {
            *any = true;
        }
    }
    let now = crate::model::now_ns();
    let venues: Vec<Value> = snap
        .venues
        .iter()
        .map(|v| {
            let venue_defined = catalogued[v.venue.as_str()];
            let symbols: Vec<Value> = v
                .symbols
                .iter()
                .map(|s| {
                    let status = s.status(
                        instrument_known(&state.instruments, v.source_id, &s.symbol),
                        venue_defined,
                        v.grace_over(now),
                    );
                    let mut out = json!({ "symbol": s.symbol, "status": status.label() });
                    for kind in Kind::ALL {
                        if let Some(f) = s.figures(kind) {
                            out[kind.label()] = race_figures(f);
                        }
                    }
                    out
                })
                .collect();
            let mut out = json!({
                "venue": v.venue,
                "public_input": { "up": v.up, "reconnects": v.reconnects },
                "symbols": symbols,
            });
            for kind in Kind::ALL {
                if let Some(f) = v.total(kind) {
                    out[kind.label()] = race_figures(&f);
                }
            }
            out
        })
        .collect();
    ok_json(json!({ "since_ns": snap.since_ns, "venues": venues }))
}

fn race_figures(f: &Figures) -> Value {
    let lead = |side: usize| json!({ "p50": f.lead[side].quantile(0.5), "p99": f.lead[side].quantile(0.99) });
    json!({
        "won": { "edge": f.won[EDGE], "public": f.won[PUBLIC] },
        "lead_ns": { "edge": lead(EDGE), "public": lead(PUBLIC) },
    })
}

// ---------------------------------------------------------------------------------------------
// GET /v1/status
// ---------------------------------------------------------------------------------------------

fn status(state: &ApiState) -> Response {
    let venues_json = venues_block(feeds(), &state.health);

    let history_json = {
        let stats = crate::model::lock(&state.history).stats();
        json!({
            // Kept for backward compatibility with a prior consumer of this field name.
            "products_tracked": stats.products,
            "products": stats.products,
            "products_at_cap": stats.products_at_cap,
            "buckets": stats.buckets,
            "bucket_budget": stats.bucket_budget,
            "est_bytes": stats.est_bytes,
            "window_seconds": stats.window_secs,
            "evicted": stats.evicted,
            "late_drops": stats.late_drops,
        })
    };

    ok_json(json!({
        "profile": crate::profile::active().as_str(),
        "venues": venues_json,
        "history": history_json,
        "channels": channels_block(state),
        "process": process_block(),
        "registry": registry_block(),
    }))
}

/// The `venues` block: one entry per status key (`health::StatusKey`). A row that declares its
/// Source ID gets its own entry carrying `source_id`, so two engines sharing a name report
/// separately; rows that declare none share the name-level entry, exactly as before.
fn venues_block(rows: &[Feed], health: &crate::ingest::health::FeedHealth) -> Vec<Value> {
    let mut keys: Vec<(&'static str, Option<u16>)> =
        rows.iter().map(|f| (f.venue, f.source_id)).collect();
    keys.sort_unstable();
    keys.dedup();
    keys.into_iter()
        .map(|key| {
            let mut entry = json!({
                "venue": key.0,
                "status": if health.status_up(key) { "online" } else { "offline" },
            });
            // Additive, and absent for a name-level entry: an older `doublezero-edge` ignores it.
            if let Some(id) = key.1 {
                entry["source_id"] = json!(id);
            }
            entry
        })
        .collect()
}

/// The `registry` block: which feed-registry document this process resolved (a URL, a bind-mounted
/// file path, or `"built-in"` — see `ingest::registry::Loaded`'s `origin`), its `version`, and how
/// many rows/receivers it carries. The bridge already logs exactly these figures once at startup
/// as "feed registry resolved"; this surfaces the same value (`ingest::feeds::registry_info`)
/// instead of recomputing it, so a fleet-wide check of which document a host is running doesn't
/// need log access. `null` only if queried before the registry resolved, which does not happen once
/// this sink is serving — registry resolution completes in `main` before any receiver or sink
/// spawns.
pub(crate) fn registry_block() -> Value {
    match crate::ingest::feeds::registry_info() {
        Some(info) => json!({
            "origin": info.origin,
            "version": info.version,
            "rows": info.rows,
            "receivers": info.receivers,
            "sha256": info.sha256,
        }),
        None => Value::Null,
    }
}

/// Max distinct symbol prefixes **sent** per channel in [`channel_symbol_prefixes`] — the true
/// count of distinct prefixes is reported regardless, as `symbol_prefixes_total`.
///
/// Small and deliberately so: this list exists to let an operator recognise a channel by eye, not
/// to dump its catalog — a handful of example tickers (`KXNFLGAME`, `KXNFLSPREAD`, ...) already
/// answers "which channel is this", and a busy channel's full prefix set would otherwise balloon
/// the response across up to 31 channels in one row.
const MAX_SYMBOL_PREFIXES: usize = 8;

/// The portion of `symbol` before its first `-`, or the whole symbol when there is none. An empty
/// symbol contributes nothing — there is no prefix to report, and a bound channel with no
/// reference data yet (a normal startup state) must not fabricate one.
fn symbol_prefix(symbol: &str) -> Option<&str> {
    if symbol.is_empty() {
        None
    } else {
        Some(symbol.split('-').next().unwrap_or(symbol))
    }
}

/// Symbol prefixes seen per `(venue, category, channel)`, ranked by how many instruments carry
/// each one — derived from the live instrument catalog in **one linear pass** — the same grain
/// `history::products_for` counts at, so two disjoint universes sharing a channel id (see
/// `ingest/feeds.rs`'s sports/perps docs) never leak prefixes into each other's list. Costs one
/// lock acquisition plus one pass over every `InstrumentSnapshot` entry — a symbol split and a
/// small per-channel `HashMap<String, usize>` counter bump per instrument, so on a catalog of
/// ~38,000 instruments this is ~38,000 cheap operations (microseconds), not per-channel work: the
/// whole `channels` block does this scan once regardless of how many channels a row lists, rather
/// than once per channel.
///
/// **Ranked by frequency, not alphabetically.** The column exists to answer "what is this
/// channel?", and the most-instrument-carrying prefix is the answer — alphabetical order instead
/// left a channel's dominant prefix unreported whenever it happened to sort past the cap while
/// incidental ones didn't. Ties break alphabetically so the output is deterministic. Sorting is
/// over each channel's own (typically small) distinct-prefix set, not a second pass over the
/// catalog, so the "one linear pass" cost above is unaffected.
///
/// Keyed exactly as `history::products_for` scopes its count (`(venue, category, channel)`) — named
/// so clippy's `type_complexity` lint doesn't flag the bare tuple type at every use site. The
/// second element of the value is the true **distinct** prefix count, not the sent (possibly
/// capped) list's length — see `symbol_prefixes_total` on [`channels_block`].
type ChannelPrefixes = HashMap<(Arc<str>, Arc<str>, u8), (Vec<String>, usize)>;

/// Per-channel prefix -> instrument-count accumulator, keyed the same way as [`ChannelPrefixes`]
/// — named for the same `type_complexity` reason.
type PrefixCounts = HashMap<(Arc<str>, Arc<str>, u8), HashMap<String, usize>>;

fn channel_symbol_prefixes(state: &ApiState) -> ChannelPrefixes {
    let mut acc: PrefixCounts = HashMap::new();
    {
        let map = crate::model::lock(&state.instruments);
        for inst in map.values() {
            let Some(prefix) = symbol_prefix(&inst.symbol) else {
                continue;
            };
            *acc.entry((inst.venue.clone(), inst.category.clone(), inst.channel))
                .or_default()
                .entry(prefix.to_string())
                .or_insert(0) += 1;
        }
    }
    acc.into_iter()
        .map(|(key, counts)| {
            let total = counts.len();
            let mut ranked: Vec<(String, usize)> = counts.into_iter().collect();
            // Most instruments first; alphabetical tiebreak for determinism when two prefixes tie
            // on count.
            ranked.sort_by(|(name_a, count_a), (name_b, count_b)| {
                count_b.cmp(count_a).then_with(|| name_a.cmp(name_b))
            });
            let prefixes = ranked
                .into_iter()
                .take(MAX_SYMBOL_PREFIXES)
                .map(|(name, _count)| name)
                .collect();
            (key, (prefixes, total))
        })
        .collect()
}

/// The `channels` block: per enabled row that carries a channel id (i.e. every row except a flat
/// one — see `ingest::channel_filter`'s docs for why a flat row has no channel concept to narrow), the
/// row's full published set of channels with whether the filter admits it, whether a receiver is
/// genuinely **bound** for it, and how many products it currently holds in `history::Store` — plus
/// a total count of channels this filter excludes.
///
/// "Bound" is read off the real receiver liveness (`SharedFeedHealth::liveness`, keyed exactly as
/// the reconciler keys its own receiver map), not off `ChannelFilter::admits` alone. Task 5's admin
/// surface shipped a field that reported the filter's admission and called it `bound_publishers`,
/// which read as "currently receiving packets" when it was not — an excluded channel never binds a
/// socket at all, so its liveness key is naturally never registered, and a channel the filter admits
/// but whose group is not (yet) subscribed reads `Unregistered`/`Down` here rather than a
/// false "bound". This is the genuine running state, not the filter's opinion of it.
///
/// Each channel also carries `label` (from the registry document, display-only — see
/// `ingest::feeds::FeedPublisher::label`) when the document supplied one, and `symbol_prefixes`
/// (derived live from reference data, see [`channel_symbol_prefixes`]) otherwise. Both are omitted
/// rather than sent empty/null: an operator's tool renders the bare channel id when neither is
/// present, which is a normal state (no label yet, no reference data yet), not an error.
fn channels_block(state: &ApiState) -> Value {
    let filter = crate::model::lock(&state.filter).clone();
    // Computed before taking `history`'s lock, not after: `channel_symbol_prefixes` locks
    // `instruments` and walks the whole catalog, and holding `history` across that walk would block
    // the history writer (which appends under the same lock) for as long as the walk takes,
    // punching a hole in the rolling window `/v1` serves.
    let prefixes = channel_symbol_prefixes(state);
    let history = crate::model::lock(&state.history);
    let mut rows = Vec::new();
    let mut excluded_by_filter = 0usize;

    for f in &state.enabled {
        // Every enabled row's venue resolves to a Source ID by construction (`feeds::init`
        // validates it) — if it somehow didn't, there is no history key to look products up under,
        // so the row is skipped rather than reported with a fabricated zero.
        let source_ids = source_ids_of(f.venue);
        if source_ids.is_empty() {
            continue;
        }
        let category = category_arc(f.category);
        let venue = venue_arc(f.venue);

        let mut channels = Vec::new();
        let mut row_excluded = 0usize;
        for p in f.publishers {
            let Some(channel) = p.channel else {
                // A flat row's publishers carry no channel id — nothing per-channel to report, and
                // `ChannelFilter::parse` refuses to narrow such a row in the first place.
                continue;
            };
            let admitted = filter.admits(f.code, channel);
            if !admitted {
                row_excluded += 1;
            }
            let key: crate::ingest::health::ReceiverKey =
                (f.venue, f.category, f.kind, p.base_port());
            let bound = matches!(state.health.liveness(&key), TapeLiveness::Up);
            let products = history.products_for(&source_ids, &category, channel);
            let mut entry = json!({
                "channel": channel,
                "allowed": admitted,
                "bound": bound,
                "products": products,
            });
            if let Some(label) = p.label {
                entry["label"] = json!(label);
            }
            if let Some((names, total)) = prefixes.get(&(venue.clone(), category.clone(), channel))
            {
                if !names.is_empty() {
                    entry["symbol_prefixes"] = json!(names);
                    entry["symbol_prefixes_total"] = json!(total);
                }
            }
            channels.push(entry);
        }
        if channels.is_empty() {
            // A flat row: nothing per-channel to report.
            continue;
        }
        excluded_by_filter += row_excluded;
        rows.push(json!({
            "venue": f.venue,
            "category": f.category,
            "code": f.code,
            "channels": channels,
            "excluded": row_excluded,
        }));
    }

    json!({ "rows": rows, "excluded_by_filter": excluded_by_filter })
}

/// The `process` block: resident memory and cumulative CPU time, read straight off the Prometheus
/// process collector's registry (`Cargo.toml`'s `prometheus` dependency already carries the
/// `process` feature) — deliberately **not** gated on `--metrics-bind`, so these figures answer
/// over `--url` against a remote host with no `--metrics-bind` enabled and no `docker stats` or
/// `/proc` access on the querying side. `None` (omitted rather than a fabricated `0`) if the
/// process collector isn't registered for this build/platform (it is Linux-only — see
/// `metrics::Metrics::new`).
/// `gather()` walks and encodes **every** family in the registry — per-venue children included —
/// so the two figures below are pulled from one pass, not one each.
pub(crate) fn process_block() -> Value {
    let mut resident = None;
    let mut cpu = None;
    for family in crate::metrics::metrics().registry().gather() {
        match family.name() {
            "process_resident_memory_bytes" => resident = sole_sample(&family),
            "process_cpu_seconds_total" => cpu = sole_sample(&family),
            _ => continue,
        }
        if resident.is_some() && cpu.is_some() {
            break;
        }
    }
    json!({
        "resident_memory_bytes": resident,
        "cpu_seconds_total": cpu,
    })
}

/// The single sample value of a metric family, or `None` if it carries none. Both process-collector
/// families this module reads are gauges/counters with exactly one (unlabelled) sample. Dispatches
/// on the family's own [`prometheus::proto::MetricType`] rather than probing each variant, since —
/// with this crate's `default-features = false` build (no `protobuf` feature) — every
/// [`prometheus::proto::Metric`] carries all five typed sub-messages unconditionally (each
/// defaulted to zero when unused, not an `Option`), so there is nothing to probe.
fn sole_sample(family: &prometheus::proto::MetricFamily) -> Option<f64> {
    use prometheus::proto::MetricType;
    let metric = family.get_metric().first()?;
    match family.get_field_type() {
        MetricType::GAUGE => Some(metric.get_gauge().get_value()),
        MetricType::COUNTER => Some(metric.get_counter().get_value()),
        _ => None,
    }
}

// ---------------------------------------------------------------------------------------------
// Error envelopes — every one names a remedy, not just the fact of failure.
// ---------------------------------------------------------------------------------------------

fn product_not_found(id: &str) -> Response {
    error_json(
        "404 Not Found",
        "product_not_found",
        format!("No product \"{id}\"."),
        "Run `doublezero-edge products list` to see available products.",
    )
}

fn invalid_product_id(id: &str) -> Response {
    error_json(
        "400 Bad Request",
        "invalid_product_id",
        format!("\"{id}\" is not a valid product id."),
        "Use SOURCE:SYMBOL (e.g. HYPERLIQUID:BTC); add #<channel>.<instrument_id> only to \
         disambiguate a symbol that collides within its source.",
    )
}

/// A well-formed, resolved product id followed by a path segment this API does not serve — e.g. a
/// typo'd `/v1/products/HYPERLIQUID:BTC/tikcer`. Distinct from [`unknown_endpoint`] (an entirely
/// unrecognised top-level path) so the remedy can name the actual valid choices for *this* product.
fn unknown_subresource(got: &str) -> Response {
    error_json(
        "404 Not Found",
        "unknown_subresource",
        format!("\"{got}\" is not a product sub-resource."),
        "Use one of: (none, for the product itself), ticker, candles, book.",
    )
}

/// A top-level path this API does not serve at all.
fn unknown_endpoint(path: &str) -> Response {
    error_json(
        "404 Not Found",
        "unknown_endpoint",
        format!("\"{path}\" is not a route this API serves."),
        "Use one of: /v1/products, /v1/products/{id}, /v1/products/{id}/ticker, \
         /v1/products/{id}/candles, /v1/products/{id}/book, /v1/best_bid_ask, /v1/status, \
         /v1/race.",
    )
}

/// `limit` present but not a positive integer (a parse failure, or `0`). Silently falling back to
/// the default (as an absent `limit` does) would hide a caller's typo the same way an unrecognised
/// `granularity` must not be hidden.
fn invalid_limit(got: &str) -> Response {
    error_json(
        "400 Bad Request",
        "invalid_limit",
        format!("\"{got}\" is not a valid limit."),
        &format!("Use a positive integer, up to {MAX_CANDLE_LIMIT}."),
    )
}

/// `products list`'s own `limit` — unlike `candles`, there is no hard cap here (an unset `limit`
/// is genuinely unbounded), so the remedy differs from [`invalid_limit`]'s.
fn invalid_products_limit(got: &str) -> Response {
    error_json(
        "400 Bad Request",
        "invalid_limit",
        format!("\"{got}\" is not a valid limit."),
        "Use a positive integer, or omit it to return every product in one response.",
    )
}

/// `cursor` present but not a value this endpoint produced (a parse failure). Silently starting
/// over from the first page would hide a caller's typo'd or stale cursor.
fn invalid_cursor(got: &str) -> Response {
    error_json(
        "400 Bad Request",
        "invalid_cursor",
        format!("\"{got}\" is not a valid cursor."),
        "Use the \"cursor\" value from a prior /v1/products response, or omit it for the first \
         page.",
    )
}

/// An ambiguous bare id is an error that names its alternatives — never a silent pick. `candidates`
/// is surfaced both in `message` (for a human/log line) and as its own array (for a caller that
/// wants to machine-parse the choices without re-deriving them).
fn ambiguous_response(id: &str, candidates: Vec<String>) -> Response {
    json_status(
        "409 Conflict",
        json!({
            "error": "ambiguous_product",
            "message": format!("\"{id}\" matches more than one market: {}.", candidates.join(", ")),
            "remediation": "Disambiguate using one of the listed candidates.",
            "candidates": candidates,
        }),
    )
}

fn error_json(status: &'static str, error: &str, message: String, remediation: &str) -> Response {
    json_status(
        status,
        json!({ "error": error, "message": message, "remediation": remediation }),
    )
}

fn ok_json(v: Value) -> Response {
    json_status("200 OK", v)
}

fn json_status(status: &'static str, v: Value) -> Response {
    (
        status,
        "application/json".to_string(),
        serde_json::to_vec(&v).unwrap_or_default(),
    )
}

#[cfg(test)]
mod tests {
    use std::{collections::HashMap, net::Ipv4Addr};

    use tokio::net::TcpListener;

    use super::*;
    use crate::{
        history::{Print, Store},
        ingest::{
            arbiter::{Arbiter, SharedArbiter, Transport},
            codec_mbp,
            feeds::{ArbitrationMode, FeedKind, FeedPorts, FeedPublisher},
            health::FeedHealth,
            processor::MbpProcessor,
            receiver::{DatagramCtx, DatagramProcessor, PortRole},
        },
        model::{
            BookAccumulator, BookAction, BookChange, BookSide, FeedMessage, NormalizedBook,
            NormalizedDepth, NormalizedQuote,
        },
    };

    fn inst(
        source_id: u16,
        venue: &str,
        symbol: &str,
        channel: u8,
        instrument_id: u32,
        price_exponent: i8,
        qty_exponent: i8,
    ) -> NormalizedInstrument {
        inst_in(
            "default",
            source_id,
            venue,
            symbol,
            channel,
            instrument_id,
            price_exponent,
            qty_exponent,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn inst_in(
        category: &str,
        source_id: u16,
        venue: &str,
        symbol: &str,
        channel: u8,
        instrument_id: u32,
        price_exponent: i8,
        qty_exponent: i8,
    ) -> NormalizedInstrument {
        NormalizedInstrument {
            symbol_verdict: crate::symbol::SymbolVerdict::Unchecked,
            tick_size: 0,
            asset_class: 0,
            venue: venue.into(),
            source_name: venue.into(),
            source_id,
            symbol: symbol.into(),
            channel,
            instrument_id,
            category: category.into(),
            price_exponent,
            qty_exponent,
        }
    }

    /// The tuple `empty_state`/`spawn` pass around — named so clippy's `type_complexity` lint
    /// doesn't flag the bare tuple type at every use site.
    type EmptyState = (
        InstrumentSnapshot,
        DepthSnapshot,
        BookSnapshot,
        Arc<Mutex<Store>>,
        SharedFeedHealth,
        Arc<Mutex<ChannelFilter>>,
        Vec<Feed>,
    );

    fn empty_state() -> EmptyState {
        (
            Default::default(),
            Arc::new(Mutex::new(HashMap::new())),
            Arc::new(Mutex::new(crate::model::BookReplay::default())),
            Arc::new(Mutex::new(Store::new())),
            Arc::new(FeedHealth::new()),
            Arc::new(Mutex::new(ChannelFilter::default())),
            Vec::new(),
        )
    }

    fn test_arbiter() -> SharedArbiter {
        let (tx, _rx) = tokio::sync::broadcast::channel(8);
        Arc::new(Mutex::new(crate::ingest::arbiter::Arbiter::new(tx, 8)))
    }

    /// Spawn `serve` over an ephemeral listener and return its base URL. The join handle is
    /// dropped intentionally (matches `sinks::metrics`'s test pattern) — the spawned task is
    /// aborted implicitly when the test process exits.
    #[allow(clippy::too_many_arguments)]
    async fn spawn(
        instruments: InstrumentSnapshot,
        depth: DepthSnapshot,
        books: BookSnapshot,
        history: Arc<Mutex<Store>>,
        health: SharedFeedHealth,
        filter: Arc<Mutex<ChannelFilter>>,
        enabled: Vec<Feed>,
    ) -> String {
        spawn_with_quote_map(
            instruments,
            depth,
            books,
            history,
            health,
            filter,
            enabled,
            None,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn spawn_with_quote_map(
        instruments: InstrumentSnapshot,
        depth: DepthSnapshot,
        books: BookSnapshot,
        history: Arc<Mutex<Store>>,
        health: SharedFeedHealth,
        filter: Arc<Mutex<ChannelFilter>>,
        enabled: Vec<Feed>,
        quote_map: Option<QuoteMap>,
    ) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = serve(
                listener,
                instruments,
                depth,
                books,
                history,
                health,
                filter,
                enabled,
                test_arbiter(),
                quote_map,
            )
            .await;
        });
        format!("http://{addr}")
    }

    #[tokio::test]
    async fn loopback_api_validates_host() {
        let (instruments, depth, books, history, health, filter, enabled) = empty_state();
        let base = spawn(instruments, depth, books, history, health, filter, enabled).await;
        let client = reqwest::Client::new();
        for (host, status) in [
            ("localhost", 200),
            ("localhost:19099", 200),
            ("127.0.0.1:19099", 200),
            ("rebound.example:9099", 403),
            ("host.docker.internal", 200),
        ] {
            let response = client
                .get(format!("{base}/v1/products"))
                .header("Host", host)
                .send()
                .await
                .unwrap();
            assert_eq!(response.status(), status, "{host}");
        }
    }

    // -----------------------------------------------------------------------------------------
    // The seven cases the brief names
    // -----------------------------------------------------------------------------------------

    #[tokio::test]
    async fn products_list_carries_discrete_identity_fields() {
        let (instruments, depth, books, history, health, filter, enabled) = empty_state();
        let mut btc = inst_in("perps", 1, "HYPERLIQUID", "BTC", 0, 41, -2, -5);
        btc.tick_size = 100; // BTC trades in dollars at a fixed point of cents
        instruments
            .lock()
            .unwrap()
            .insert(("HYPERLIQUID".into(), "perps".into(), 0u8, 41u32), btc);
        health.register(
            ("HYPERLIQUID", "perps", FeedKind::TopOfBook, 9001),
            None,
            |_| {},
        );

        let base = spawn(instruments, depth, books, history, health, filter, enabled).await;
        let resp = reqwest::get(format!("{base}/v1/products")).await.unwrap();
        assert_eq!(resp.status(), 200);
        let body: Value = resp.json().await.unwrap();
        let products = body["products"].as_array().unwrap();
        assert_eq!(products.len(), 1);
        let p = &products[0];
        assert_eq!(p["product_id"], "HYPERLIQUID:BTC");
        assert_eq!(p["source_id"], 1);
        assert_eq!(p["source_name"], "HYPERLIQUID");
        // The deprecated alias a pre-rename CLI reads, with the identical value.
        assert_eq!(p["source"], "HYPERLIQUID");
        assert_eq!(p["symbol"], "BTC");
        assert_eq!(p["channel"], 0);
        assert_eq!(p["instrument_id"], 41);
        assert_eq!(
            p["price_increment"], "1.00",
            "the venue's tradable tick (tick_size x 10^price_exponent), not 10^price_exponent"
        );
        assert_eq!(
            p["tick_size"], 100,
            "present exactly when the publisher stated a tick, which is how a caller knows \
             `price_increment` is that tick and not the fixed-point granularity"
        );
        assert_eq!(p["base_increment"], "0.00001");
        assert_eq!(p["status"], "online");
        // Hyperliquid carries two `FEEDS` kinds (Top-of-Book + Market-by-Order) and this fixture
        // has no `BookSnapshot`/`DepthSnapshot` entry for it, so which row serves it is genuinely
        // unknown — see `feed_kind_ladder_prefers_book_then_depth_then_registry_then_unknown`.
        assert_eq!(p["feed_kind"], "unknown");
    }

    /// `/v1/products` reads from a `HashMap`, whose iteration order is unspecified and shuffles
    /// between calls. This asserts the actual rendered *sequence* — not just that the same set
    /// comes back — from a fixture inserted in an order that differs from the sorted one, which is
    /// the only way a test can catch an ordering regression: a "same set" check passes whether or
    /// not the endpoint sorts.
    #[tokio::test]
    async fn products_list_is_sorted_by_channel_then_instrument_id() {
        let (instruments, depth, books, history, health, filter, enabled) = empty_state();
        // Insertion order deliberately does not match the expected sorted order below.
        let fixtures = [
            ("P1", 0u8, 99u32),
            ("P5", 2u8, 5u32),
            ("P3", 1u8, 50u32),
            ("P2", 0u8, 3u32),
            ("P4", 1u8, 10u32),
        ];
        {
            let mut map = instruments.lock().unwrap();
            for (symbol, channel, instrument_id) in fixtures {
                map.insert(
                    (
                        "HYPERLIQUID".into(),
                        "default".into(),
                        channel,
                        instrument_id,
                    ),
                    inst(1, "HYPERLIQUID", symbol, channel, instrument_id, -2, -5),
                );
            }
        }

        let base = spawn(instruments, depth, books, history, health, filter, enabled).await;
        let resp = reqwest::get(format!("{base}/v1/products")).await.unwrap();
        assert_eq!(resp.status(), 200);
        let body: Value = resp.json().await.unwrap();
        let products = body["products"].as_array().unwrap();
        let symbols: Vec<&str> = products
            .iter()
            .map(|p| p["symbol"].as_str().unwrap())
            .collect();
        // Ascending by (channel, instrument_id): (0,3) (0,99) (1,10) (1,50) (2,5).
        assert_eq!(symbols, vec!["P2", "P1", "P4", "P3", "P5"]);
    }

    /// Three products, `limit=2`: more rows than one page, so ascending vs. paginated order can
    /// actually differ. First page returns 2 products plus a `cursor`; following that cursor
    /// returns the third and no further `cursor` — and the two pages together equal the
    /// unpaginated (unlimited) response.
    #[tokio::test]
    async fn products_list_limit_and_cursor_page_through_the_catalog() {
        let (instruments, depth, books, history, health, filter, enabled) = empty_state();
        {
            let mut map = instruments.lock().unwrap();
            map.insert(
                ("HYPERLIQUID".into(), "default".into(), 0u8, 1u32),
                inst(1, "HYPERLIQUID", "AAA", 0, 1, -2, -5),
            );
            map.insert(
                ("HYPERLIQUID".into(), "default".into(), 0u8, 2u32),
                inst(1, "HYPERLIQUID", "BBB", 0, 2, -2, -5),
            );
            map.insert(
                ("HYPERLIQUID".into(), "default".into(), 0u8, 3u32),
                inst(1, "HYPERLIQUID", "CCC", 0, 3, -2, -5),
            );
        }
        let base = spawn(instruments, depth, books, history, health, filter, enabled).await;

        let unpaginated = reqwest::get(format!("{base}/v1/products"))
            .await
            .unwrap()
            .json::<Value>()
            .await
            .unwrap();
        let mut unpaginated_ids: Vec<String> = unpaginated["products"]
            .as_array()
            .unwrap()
            .iter()
            .map(|p| p["product_id"].as_str().unwrap().to_string())
            .collect();
        unpaginated_ids.sort();
        assert_eq!(unpaginated_ids.len(), 3);
        assert!(
            unpaginated["cursor"].is_null(),
            "an unbounded request must carry no cursor: {unpaginated}"
        );

        let page1 = reqwest::get(format!("{base}/v1/products?limit=2"))
            .await
            .unwrap()
            .json::<Value>()
            .await
            .unwrap();
        let page1_products = page1["products"].as_array().unwrap();
        assert_eq!(page1_products.len(), 2, "{page1}");
        let cursor = page1["cursor"]
            .as_str()
            .expect("more remain past a 2-of-3 first page")
            .to_string();

        let page2 = reqwest::get(format!("{base}/v1/products?limit=2&cursor={cursor}"))
            .await
            .unwrap()
            .json::<Value>()
            .await
            .unwrap();
        let page2_products = page2["products"].as_array().unwrap();
        assert_eq!(page2_products.len(), 1, "{page2}");
        assert!(
            page2["cursor"].is_null(),
            "the catalog is exhausted after the second page: {page2}"
        );

        let mut paginated_ids: Vec<String> = page1_products
            .iter()
            .chain(page2_products.iter())
            .map(|p| p["product_id"].as_str().unwrap().to_string())
            .collect();
        paginated_ids.sort();
        assert_eq!(
            paginated_ids, unpaginated_ids,
            "accumulating every page must equal the unpaginated response"
        );
    }

    #[test]
    fn products_list_reuses_catalog_until_ingest_changes_it() {
        use crate::{
            ingest::processor::{remove_instrument, upsert_instrument},
            model::{lock, SourceKey},
        };

        let (instruments, depth, books, history, health, filter, enabled) = empty_state();
        let state = ApiState {
            instruments,
            product_catalog: Default::default(),
            depth,
            books,
            history,
            health,
            filter,
            enabled,
            arbiter: test_arbiter(),
            quote_map: None,
        };
        let get = |params: &[(&str, &str)]| {
            let req = Request {
                method: "GET".into(),
                path: "/v1/products".into(),
                params: params.iter().map(|&(k, v)| (k.into(), v.into())).collect(),
                headers: Vec::new(),
                content_length: 0,
            };
            let (status, _, body) = handle(&state, &req);
            assert_eq!(status, "200 OK");
            serde_json::from_slice::<Value>(&body).unwrap()
        };
        let cached = || lock(&state.product_catalog).as_ref().unwrap().clone();
        let first = inst(3, "KALSHI", "AAA", 2, 41, -4, -2);
        let mut last = inst(3, "KALSHI", "AAA", 3, 99, -4, -2);
        let middle = inst(3, "KALSHI", "BBB", 2, 42, -4, -2);

        for instrument in [&last, &first, &middle] {
            upsert_instrument(&state.instruments, instrument);
        }
        let page1 = get(&[("limit", "2")]);
        let (revision, rows) = cached();
        assert_eq!(page1["products"][0]["product_id"], "KALSHI:AAA#2.41");
        assert_eq!(page1["products"][1]["product_id"], "KALSHI:BBB");
        assert_eq!(page1["cursor"], "2");

        let page2 = get(&[("limit", "2"), ("cursor", "2")]);
        assert_eq!(page2["products"][0]["product_id"], "KALSHI:AAA#3.99");
        assert_eq!(page2["products"].as_array().unwrap().len(), 1);
        assert!(page2.get("cursor").is_none());
        assert!(Arc::ptr_eq(&rows, &cached().1));
        assert_eq!(
            get(&[])["products"],
            json!([
                page1["products"][0],
                page1["products"][1],
                page2["products"][0]
            ])
        );

        upsert_instrument(&state.instruments, &last);
        assert_eq!(lock(&state.instruments).revision(), revision);
        assert_eq!(get(&[("limit", "2"), ("cursor", "2")]), page2);
        assert!(Arc::ptr_eq(&rows, &cached().1));

        let added = inst(3, "KALSHI", "CCC", 4, 100, -4, -2);
        upsert_instrument(&state.instruments, &added);
        assert_eq!(get(&[])["products"][3]["product_id"], "KALSHI:CCC");
        let (insert_revision, inserted_rows) = cached();
        assert!(insert_revision > revision);
        assert!(!Arc::ptr_eq(&rows, &inserted_rows));

        last.tick_size = 5;
        upsert_instrument(&state.instruments, &last);
        assert_eq!(get(&[])["products"][2]["tick_size"], 5);
        let (update_revision, updated_rows) = cached();
        assert!(update_revision > insert_revision);
        assert!(!Arc::ptr_eq(&inserted_rows, &updated_rows));

        let remove_last = || {
            remove_instrument(
                &state.instruments,
                &SourceKey::of(&last),
                &last.category,
                last.channel,
                last.instrument_id,
            );
        };
        remove_last();
        let remaining = get(&[]);
        assert_eq!(remaining["products"].as_array().unwrap().len(), 3);
        assert_eq!(remaining["products"][0]["product_id"], "KALSHI:AAA");
        assert_eq!(remaining["products"][2]["product_id"], "KALSHI:CCC");
        let (remove_revision, removed_rows) = cached();
        assert!(remove_revision > update_revision);
        assert!(!Arc::ptr_eq(&updated_rows, &removed_rows));

        remove_last();
        assert_eq!(lock(&state.instruments).revision(), remove_revision);
        assert_eq!(get(&[]), remaining);
        assert!(Arc::ptr_eq(&removed_rows, &cached().1));

        lock(&state.instruments).retain(|_, instrument| instrument.channel != 2);
        assert_eq!(get(&[]), json!({ "products": [&remaining["products"][2]] }));
        let (purge_revision, purged_rows) = cached();
        assert_eq!(purge_revision, remove_revision + 1);
        assert!(!Arc::ptr_eq(&removed_rows, &purged_rows));
    }

    /// Two IDs under one label at the same identity sort the same whatever order the map yields them.
    #[test]
    fn the_catalog_order_does_not_depend_on_map_order() {
        let a = inst_in("c", 4, "SHARED", "X", 0, 1, -2, -2);
        let b = inst_in("c", 10, "SHARED", "Y", 0, 1, -2, -2);
        let mut one = vec![a.clone(), b.clone()];
        let mut two = vec![b, a];
        sort_catalog(&mut one);
        sort_catalog(&mut two);
        let ids = |v: &[NormalizedInstrument]| v.iter().map(|i| i.source_id).collect::<Vec<_>>();
        assert_eq!(ids(&one), ids(&two));
    }

    /// A malformed/zero `limit` and an unparseable `cursor` are both rejected with a named remedy
    /// rather than silently substituted — the same strictness `candles`' own `limit` gets.
    #[tokio::test]
    async fn products_list_rejects_a_bad_limit_or_cursor() {
        let (instruments, depth, books, history, health, filter, enabled) = empty_state();
        let base = spawn(instruments, depth, books, history, health, filter, enabled).await;

        let resp = reqwest::get(format!("{base}/v1/products?limit=0"))
            .await
            .unwrap();
        assert_eq!(resp.status(), 400);
        let body: Value = resp.json().await.unwrap();
        assert_eq!(body["error"], "invalid_limit");

        let resp = reqwest::get(format!("{base}/v1/products?cursor=not-a-number"))
            .await
            .unwrap();
        assert_eq!(resp.status(), 400);
        let body: Value = resp.json().await.unwrap();
        assert_eq!(body["error"], "invalid_cursor");
    }

    #[tokio::test]
    async fn an_unknown_product_404s_with_a_remedy() {
        let (instruments, depth, books, history, health, filter, enabled) = empty_state();
        instruments.lock().unwrap().insert(
            ("HYPERLIQUID".into(), "default".into(), 0u8, 41u32),
            inst(1, "HYPERLIQUID", "BTC", 0, 41, -2, -5),
        );

        let base = spawn(instruments, depth, books, history, health, filter, enabled).await;
        let resp = reqwest::get(format!("{base}/v1/products/HYPERLIQUID:BTCC"))
            .await
            .unwrap();
        assert_eq!(resp.status(), 404);
        let body: Value = resp.json().await.unwrap();
        assert_eq!(body["error"], "product_not_found");
        assert!(body["message"]
            .as_str()
            .unwrap()
            .contains("HYPERLIQUID:BTCC"));
        assert!(
            body["remediation"]
                .as_str()
                .unwrap()
                .contains("products list"),
            "remediation must name the fix: {body}"
        );
    }

    /// Extract the real captured `InstrumentDefinition`s for `ids` from a Market-by-Price refdata
    /// fixture (`[u32 LE datagram length][datagram bytes]` records). Reimplemented in miniature rather
    /// than reused from `tests/common/replay.rs`, which lives in a separate test crate this unit
    /// test cannot reach. One definition per id (the capture's periodic reannounce repeats each one
    /// across several manifest bursts; first sighting wins, matching how the real subscriber state
    /// machine treats a same-`instrument_id` redefinition).
    fn real_mbp_definitions(path: &str, ids: &[u32]) -> Vec<codec_mbp::InstrumentDefinition> {
        let bytes = std::fs::read(path).unwrap_or_else(|e| panic!("read {path}: {e}"));
        let mut out: HashMap<u32, codec_mbp::InstrumentDefinition> = HashMap::new();
        let mut off = 0usize;
        while off < bytes.len() {
            let len =
                u32::from_le_bytes([bytes[off], bytes[off + 1], bytes[off + 2], bytes[off + 3]])
                    as usize;
            off += 4;
            let datagram = &bytes[off..off + len];
            off += len;
            let Ok((_h, msgs)) = codec_mbp::decode_datagram(datagram) else {
                continue;
            };
            for m in msgs {
                if let codec_mbp::Message::InstrumentDefinition(d) = m {
                    if ids.contains(&d.instrument_id) {
                        out.entry(d.instrument_id).or_insert(d);
                    }
                }
            }
        }
        ids.iter().filter_map(|id| out.remove(id)).collect()
    }

    /// Drive the real collision in `tests/fixtures/mbp.refdata.bin` through the real
    /// `MbpProcessor` — `EAVE-27JAN01-YES` genuinely names two distinct markets, instrument_ids
    /// 1165 and 1403, both on channel 120 (see `tests/fixtures/PROVENANCE.md`) — so the resulting
    /// `InstrumentSnapshot` is exactly what production ingest would produce for this fixture, not
    /// a hand-built map. Both definitions are v1 (no wire Source ID; the whole capture carries zero
    /// v3 definitions), so a bare definition never reaches `InstrumentSnapshot` on its own
    /// (`ingest::processor`'s per-instrument deferral) — and the capture's own market data covers
    /// neither id (it is filtered to a different instrument), so a minimal synthetic `Trade`
    /// reveals each one under Kalshi's registered Source ID instead.
    fn ingest_real_mbp_collision(instruments: &InstrumentSnapshot) {
        const CHANNEL: u8 = 120;
        const KALSHI_SOURCE_ID: u16 = 3;
        let defs = real_mbp_definitions("tests/fixtures/mbp.refdata.bin", &[1165, 1403]);
        assert_eq!(
            defs.len(),
            2,
            "fixture must still carry both colliding definitions"
        );
        assert!(
            defs.iter().all(|d| &*d.symbol == "EAVE-27JAN01-YES"),
            "fixture no longer carries the known collision: {:?}",
            defs.iter().map(|d| &*d.symbol).collect::<Vec<_>>()
        );

        let (tx, _rx) = tokio::sync::broadcast::channel(64);
        let arbiter: SharedArbiter = Arc::new(Mutex::new(Arbiter::new(tx, 8)));
        let publisher = std::net::IpAddr::V4(std::net::Ipv4Addr::new(10, 0, 0, 9));
        let ctx = |role: PortRole| DatagramCtx {
            venue: "TestKalshi",
            category: "testcategory",
            arbiter: &arbiter,
            instruments,
            kernel_rx_ts_ns: 0,
            recv_ts_ns: 0,
            role,
            publisher,
            mirror_offset: None,
            declared_source_id: None,
            per_channel: false,
            synthesized: false,
        };
        let mut proc = MbpProcessor::new(Arc::new(std::sync::atomic::AtomicBool::new(false)));

        let manifest = codec_mbp::tests::enc_manifest_summary(&codec_mbp::ManifestSummary {
            channel_id: CHANNEL,
            valid: true,
            manifest_seq: defs[0].manifest_seq,
            instrument_count: defs.len() as u32,
            ts: 0,
        });
        let mut refdata_msgs = vec![manifest];
        refdata_msgs.extend(defs.iter().map(codec_mbp::tests::enc_instrument_definition));
        proc.on_datagram(
            &codec_mbp::tests::datagram(CHANNEL, 0, 0, &refdata_msgs),
            &ctx(PortRole::Refdata),
        );

        // A definition alone never reaches `InstrumentSnapshot`; reveal each id under Kalshi's
        // real Source ID via a minimal `Trade` (the capture's own mktdata does not cover either).
        for (n, id) in [1165u32, 1403u32].into_iter().enumerate() {
            let reveal = codec_mbp::tests::enc_trade(&codec_mbp::Trade {
                instrument_id: id,
                source_id: KALSHI_SOURCE_ID,
                aggressor_side: 0,
                trade_flags: 0,
                source_ts: 0,
                trade_price_raw: 1,
                trade_qty_raw: 1,
                trade_id: 0,
                cumulative_volume_raw: 0,
            });
            proc.on_datagram(
                &codec_mbp::tests::datagram(CHANNEL, 0, 1 + n as u64, &[reveal]),
                &ctx(PortRole::Mktdata),
            );
        }
    }

    /// The root defect this task exists to fix (Task 4b), driven through the real ingest path
    /// rather than a hand-built map: two genuinely different markets that share the
    /// price-aggregated protocol's truncated 16-byte display symbol must both survive
    /// `InstrumentSnapshot`'s upsert — the collision happens at INSERT time, so a map keyed on the
    /// mutable display label had the second insert silently destroy the first's entry — must both
    /// list in `/v1/products`, and must resolve `Ambiguous` at the one endpoint that exists to
    /// disambiguate them. Uses the real captured collision in `tests/fixtures/mbp.refdata.bin`
    /// rather than a synthetic one (see `ingest_real_mbp_collision`).
    #[tokio::test]
    async fn an_ambiguous_product_id_lists_its_candidates() {
        let (instruments, depth, books, history, health, filter, enabled) = empty_state();
        ingest_real_mbp_collision(&instruments);

        let base = spawn(instruments, depth, books, history, health, filter, enabled).await;

        // Both markets survive real ingest and are listed.
        let list = reqwest::get(format!("{base}/v1/products")).await.unwrap();
        assert_eq!(list.status(), 200);
        let body: Value = list.json().await.unwrap();
        let collided: Vec<u64> = body["products"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|p| p["symbol"] == "EAVE-27JAN01-YES")
            .map(|p| p["instrument_id"].as_u64().unwrap())
            .collect();
        assert_eq!(
            collided.len(),
            2,
            "both colliding markets must survive real ingest, got {body}"
        );

        let resp = reqwest::get(format!("{base}/v1/products/KALSHI:EAVE-27JAN01-YES"))
            .await
            .unwrap();
        assert_eq!(resp.status(), 409);
        let body: Value = resp.json().await.unwrap();
        assert_eq!(body["error"], "ambiguous_product");
        let mut candidates: Vec<String> = body["candidates"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_str().unwrap().to_string())
            .collect();
        candidates.sort();
        assert_eq!(
            candidates,
            vec![
                "KALSHI:EAVE-27JAN01-YES#120.1165".to_string(),
                "KALSHI:EAVE-27JAN01-YES#120.1403".to_string(),
            ],
            "never a silent pick: both candidates must be listed, got {body}"
        );
    }

    /// Pins the *actual* values in `retention`, not just their shape. A prior version of this test
    /// asserted only `is_string()`/`is_boolean()` plus the fixed `window_seconds`, which a
    /// hardcoded `{"oldest":"0","newest":"0","truncated":false}` (i.e. `store.retention()` never
    /// called at all) would also satisfy — caught by a revert that produced no failure (see the
    /// report). This version ingests five known one-minute-apart prints and checks the real
    /// `oldest`/`newest` seconds, plus both directions of `truncated` (a `limit` that binds true,
    /// one that doesn't false) against the SAME pre-limit span, per `history.rs`'s own contract.
    #[tokio::test]
    async fn candles_carry_a_retention_block() {
        let (instruments, depth, books, history, health, filter, enabled) = empty_state();
        instruments.lock().unwrap().insert(
            ("HYPERLIQUID".into(), "default".into(), 0u8, 41u32),
            inst(1, "HYPERLIQUID", "BTC", 0, 41, -2, -5),
        );
        let now = crate::model::now_ns() / 1_000_000_000;
        // Five prints, exactly one minute apart, all safely closed (well inside the window, well
        // before the not-yet-closed current second) — five distinct ONE_MINUTE candles with a
        // known, deterministic span.
        let base_ts = now - 300;
        let expected_oldest = (base_ts / 60) * 60;
        let expected_newest = expected_oldest + 4 * 60;
        {
            let mut store = history.lock().unwrap();
            let key = crate::history::Key {
                source_id: 1,
                category: "default".into(),
                channel: 0,
                instrument_id: 41,
            };
            for i in 0..5u64 {
                store.ingest(
                    key.clone(),
                    Print {
                        ts_ns: (base_ts + i * 60) * 1_000_000_000,
                        price: 100.0 + i as f64,
                        size: 1.0,
                    },
                );
            }
        }

        let base = spawn(instruments, depth, books, history, health, filter, enabled).await;

        // A `limit` small enough to bind: `truncated` must be true, and `oldest`/`newest` must
        // still report the pre-limit span (all 5 candles), not the 2 actually returned.
        let resp = reqwest::get(format!(
            "{base}/v1/products/HYPERLIQUID:BTC/candles?granularity=ONE_MINUTE&limit=2"
        ))
        .await
        .unwrap();
        assert_eq!(resp.status(), 200);
        let body: Value = resp.json().await.unwrap();
        assert_eq!(body["candles"].as_array().unwrap().len(), 2);
        assert_eq!(body["retention"]["window_seconds"], 3600);
        assert_eq!(
            body["retention"]["oldest"],
            expected_oldest.to_string(),
            "{body}"
        );
        assert_eq!(
            body["retention"]["newest"],
            expected_newest.to_string(),
            "{body}"
        );
        assert_eq!(
            body["retention"]["truncated"], true,
            "limit=2 against 5 candles must bind: {body}"
        );
        for c in body["candles"].as_array().unwrap() {
            assert!(c["start"].is_string());
            assert!(c["open"].is_string());
            assert!(c["close"].is_string());
        }

        // A `limit` that does not bind: same span, `truncated` now false.
        let resp = reqwest::get(format!(
            "{base}/v1/products/HYPERLIQUID:BTC/candles?granularity=ONE_MINUTE&limit=50"
        ))
        .await
        .unwrap();
        let body: Value = resp.json().await.unwrap();
        assert_eq!(body["candles"].as_array().unwrap().len(), 5);
        assert_eq!(
            body["retention"]["oldest"],
            expected_oldest.to_string(),
            "{body}"
        );
        assert_eq!(
            body["retention"]["newest"],
            expected_newest.to_string(),
            "{body}"
        );
        assert_eq!(
            body["retention"]["truncated"], false,
            "limit=50 against 5 candles must not bind: {body}"
        );
    }

    /// Pins the *actual* bucket width `granularity_secs` maps each accepted name to — not just that
    /// coarser-than-the-window is accepted (see the next test). A prior version of this coverage
    /// only asserted `len() == 1` against a single-print fixture, a count identical whether
    /// `ONE_DAY` maps to 86,400s or to 60s; a transposed table entry (e.g. `SIX_HOUR = 3600`) would
    /// have shipped silently. Two prints two minutes apart: distinct candles at ONE_MINUTE, one
    /// candle at ONE_DAY — a count only the real bucket widths produce.
    #[tokio::test]
    async fn granularity_names_map_to_the_documented_bucket_width() {
        let (instruments, depth, books, history, health, filter, enabled) = empty_state();
        instruments.lock().unwrap().insert(
            ("HYPERLIQUID".into(), "default".into(), 0u8, 41u32),
            inst(1, "HYPERLIQUID", "BTC", 0, 41, -2, -5),
        );
        let now = crate::model::now_ns() / 1_000_000_000;
        {
            let mut store = history.lock().unwrap();
            let key = crate::history::Key {
                source_id: 1,
                category: "default".into(),
                channel: 0,
                instrument_id: 41,
            };
            store.ingest(
                key.clone(),
                Print {
                    ts_ns: (now - 300) * 1_000_000_000,
                    price: 100.0,
                    size: 1.0,
                },
            );
            store.ingest(
                key,
                Print {
                    ts_ns: (now - 180) * 1_000_000_000,
                    price: 101.0,
                    size: 1.0,
                },
            );
        }

        let base = spawn(instruments, depth, books, history, health, filter, enabled).await;

        let resp = reqwest::get(format!(
            "{base}/v1/products/HYPERLIQUID:BTC/candles?granularity=ONE_MINUTE&limit=10"
        ))
        .await
        .unwrap();
        let body: Value = resp.json().await.unwrap();
        assert_eq!(
            body["candles"].as_array().unwrap().len(),
            2,
            "two prints 120s apart must land in different 60s buckets: {body}"
        );

        let resp = reqwest::get(format!(
            "{base}/v1/products/HYPERLIQUID:BTC/candles?granularity=ONE_DAY&limit=10"
        ))
        .await
        .unwrap();
        let body: Value = resp.json().await.unwrap();
        assert_eq!(
            body["candles"].as_array().unwrap().len(),
            1,
            "both fall in the same day: {body}"
        );
    }

    #[tokio::test]
    async fn a_granularity_coarser_than_the_window_returns_a_partial_candle() {
        let (instruments, depth, books, history, health, filter, enabled) = empty_state();
        instruments.lock().unwrap().insert(
            ("HYPERLIQUID".into(), "default".into(), 0u8, 41u32),
            inst(1, "HYPERLIQUID", "BTC", 0, 41, -2, -5),
        );
        let now = crate::model::now_ns() / 1_000_000_000;
        {
            let mut store = history.lock().unwrap();
            let key = crate::history::Key {
                source_id: 1,
                category: "default".into(),
                channel: 0,
                instrument_id: 41,
            };
            store.ingest(
                key,
                Print {
                    ts_ns: (now - 10) * 1_000_000_000,
                    price: 100.0,
                    size: 1.0,
                },
            );
        }

        let base = spawn(instruments, depth, books, history, health, filter, enabled).await;
        // ONE_DAY (86,400s) is coarser than the store's whole 3,600s window — not an error.
        let resp = reqwest::get(format!(
            "{base}/v1/products/HYPERLIQUID:BTC/candles?granularity=ONE_DAY"
        ))
        .await
        .unwrap();
        assert_eq!(resp.status(), 200, "a coarse granularity is not an error");
        let body: Value = resp.json().await.unwrap();
        let candles = body["candles"].as_array().unwrap();
        assert_eq!(
            candles.len(),
            1,
            "one partial candle covering whatever the window holds"
        );
        assert_eq!(body["retention"]["window_seconds"], 3600);
    }

    #[tokio::test]
    async fn an_unrecognised_granularity_is_rejected_with_the_accepted_values() {
        let (instruments, depth, books, history, health, filter, enabled) = empty_state();
        instruments.lock().unwrap().insert(
            ("HYPERLIQUID".into(), "default".into(), 0u8, 41u32),
            inst(1, "HYPERLIQUID", "BTC", 0, 41, -2, -5),
        );

        let base = spawn(instruments, depth, books, history, health, filter, enabled).await;
        let resp = reqwest::get(format!(
            "{base}/v1/products/HYPERLIQUID:BTC/candles?granularity=FORTNIGHT"
        ))
        .await
        .unwrap();
        assert_eq!(resp.status(), 400);
        let body: Value = resp.json().await.unwrap();
        assert_eq!(body["error"], "invalid_granularity");
        let accepted: Vec<String> = body["accepted"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_str().unwrap().to_string())
            .collect();
        for g in [
            "ONE_MINUTE",
            "FIVE_MINUTE",
            "FIFTEEN_MINUTE",
            "THIRTY_MINUTE",
            "ONE_HOUR",
            "TWO_HOUR",
            "SIX_HOUR",
            "ONE_DAY",
        ] {
            assert!(
                accepted.contains(&g.to_string()),
                "accepted list missing {g}: {accepted:?}"
            );
        }
    }

    /// A malformed or zero `limit` must be rejected with a remedy, the same strictness an
    /// unrecognised `granularity` gets — not silently substitute the default (a typo'd `limit`
    /// would otherwise read as "everything is fine", and `limit=0` would read as "this product has
    /// no candles" instead of "you asked for zero of them").
    #[tokio::test]
    async fn malformed_limit_is_rejected_with_a_remedy() {
        let (instruments, depth, books, history, health, filter, enabled) = empty_state();
        instruments.lock().unwrap().insert(
            ("HYPERLIQUID".into(), "default".into(), 0u8, 41u32),
            inst(1, "HYPERLIQUID", "BTC", 0, 41, -2, -5),
        );

        let base = spawn(instruments, depth, books, history, health, filter, enabled).await;
        for bad in ["abc", "-5", "0"] {
            let resp = reqwest::get(format!(
                "{base}/v1/products/HYPERLIQUID:BTC/candles?limit={bad}"
            ))
            .await
            .unwrap();
            assert_eq!(resp.status(), 400, "limit={bad} must be rejected");
            let body: Value = resp.json().await.unwrap();
            assert_eq!(body["error"], "invalid_limit");
            assert!(
                body["remediation"]
                    .as_str()
                    .unwrap()
                    .contains("positive integer"),
                "remediation must name the fix: {body}"
            );
        }
    }

    fn order_update(side: BookSide, price: f64, size: f64, order_id: u64) -> BookChange {
        BookChange {
            action: BookAction::Update,
            side,
            price,
            size,
            order_id,
        }
    }

    fn level_update(side: BookSide, price: f64, size: f64) -> BookChange {
        BookChange {
            action: BookAction::Update,
            side,
            price,
            size,
            order_id: 0,
        }
    }

    fn book_batch(
        venue: &str,
        symbol: &str,
        channel: u8,
        instrument_id: u32,
        changes: Vec<BookChange>,
        last: bool,
    ) -> NormalizedBook {
        NormalizedBook {
            batch_id: None,
            venue: venue.into(),
            source_name: venue.into(),
            source_id: 3,
            symbol: symbol.into(),
            channel,
            instrument_id,
            order_level: changes.iter().any(|c| c.order_id != 0),
            changes,
            snapshot: false,
            last,
            source_ts_ns: 7,
            recv_ts_ns: 0,
            kernel_rx_ts_ns: 0,
            ws_send_ts_ns: 0,
            category: crate::model::empty_category(),
        }
    }

    /// `book_complete` is what finds a market every new WebSocket subscriber is bootstrapped without:
    /// `status` is venue-level and reads `online` for it. Absent for a market with no book at all.
    #[tokio::test]
    async fn products_list_reports_whether_each_book_is_complete() {
        let (instruments, depth, books, history, health, filter, enabled) = empty_state();
        {
            let mut map = instruments.lock().unwrap();
            for (id, symbol) in [(1u32, "WHOLE"), (2, "WITHHELD"), (3, "BOOKLESS")] {
                map.insert(
                    ("KALSHI".into(), "perps".into(), 9u8, id),
                    inst_in("perps", 3, "KALSHI", symbol, 9, id, -4, -2),
                );
            }
        }
        {
            let mut map = books.lock().unwrap();
            let mut whole = BookAccumulator::new("WHOLE".into());
            let clear = BookChange {
                action: BookAction::Clear,
                side: BookSide::Both,
                price: 0.0,
                size: 0.0,
                order_id: 0,
            };
            whole.apply(&book_batch("KALSHI", "WHOLE", 9, 1, vec![clear], true));
            map.insert(("KALSHI".into(), "perps".into(), 9, 1), whole);
            map.insert(
                ("KALSHI".into(), "perps".into(), 9, 2),
                BookAccumulator::new("WITHHELD".into()),
            );
        }
        let base = spawn(instruments, depth, books, history, health, filter, enabled).await;
        let body: Value = reqwest::get(format!("{base}/v1/products"))
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let products = body["products"].as_array().unwrap();
        let complete = |symbol: &str| {
            products
                .iter()
                .find(|p| p["symbol"] == symbol)
                .unwrap_or_else(|| panic!("{symbol} missing"))
                .get("book_complete")
                .cloned()
        };
        assert_eq!(complete("WHOLE"), Some(json!(true)));
        assert_eq!(complete("WITHHELD"), Some(json!(false)));
        assert_eq!(complete("BOOKLESS"), None);
    }

    #[tokio::test]
    async fn book_reports_coverage_and_respects_baselined() {
        let (instruments, depth, books, history, health, filter, enabled) = empty_state();
        {
            let mut map = instruments.lock().unwrap();
            map.insert(
                ("KALSHI".into(), "perps".into(), 2u8, 41u32),
                inst_in("perps", 3, "KALSHI", "BASELINED", 2, 41, -4, -2),
            );
            map.insert(
                ("KALSHI".into(), "perps".into(), 3u8, 7u32),
                inst_in("perps", 3, "KALSHI", "PARTWAY", 3, 7, -4, -2),
            );
        }
        {
            let mut map = books.lock().unwrap();

            // A fully re-baselined market: a producer `Clear` was folded in, so this holds the
            // market's whole book.
            let mut baselined = BookAccumulator::new("BASELINED".into());
            let mut batch = book_batch(
                "KALSHI",
                "BASELINED",
                2,
                41,
                vec![
                    BookChange {
                        action: BookAction::Clear,
                        side: BookSide::Both,
                        price: 0.0,
                        size: 0.0,
                        order_id: 0,
                    },
                    level_update(BookSide::Bid, 0.61, 100.0),
                    level_update(BookSide::Ask, 0.63, 50.0),
                ],
                true,
            );
            batch.batch_id = Some(900);
            baselined.apply(&batch);
            assert!(baselined.baselined());
            map.insert(("KALSHI".into(), "perps".into(), 2, 41), baselined);

            // A market accumulated partway through: no `Clear` has ever been folded in, so this holds
            // only the levels that moved since accumulation started.
            let mut partway = BookAccumulator::new("PARTWAY".into());
            partway.apply(&book_batch(
                "KALSHI",
                "PARTWAY",
                3,
                7,
                vec![level_update(BookSide::Bid, 0.41, 5.0)],
                true,
            ));
            assert!(!partway.baselined());
            map.insert(("KALSHI".into(), "perps".into(), 3, 7), partway);
        }

        let base = spawn(instruments, depth, books, history, health, filter, enabled).await;

        let resp = reqwest::get(format!("{base}/v1/products/KALSHI:BASELINED%232.41/book"))
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
        let body: Value = resp.json().await.unwrap();
        assert_eq!(
            body["coverage"]["complete"], true,
            "a re-baselined book is honestly complete"
        );
        assert_eq!(body["coverage"]["levels_returned"], 2);
        assert_eq!(body["pricebook"]["bids"][0][0], "0.6100");
        assert_eq!(body["pricebook"]["asks"][0][0], "0.6300");
        assert_eq!(
            body["pricebook"]["batch_id"], 900,
            "the slot these levels stand at, for a same-slot comparison against the venue"
        );

        let resp = reqwest::get(format!("{base}/v1/products/KALSHI:PARTWAY%233.7/book"))
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
        let body: Value = resp.json().await.unwrap();
        assert_eq!(
            body["coverage"]["complete"], false,
            "an accumulator seeded partway through must never claim completeness it cannot back: {body}"
        );
        assert!(
            body["pricebook"]["batch_id"].is_null(),
            "and a market whose venue has named no slot omits the field rather than sending 0"
        );
    }

    /// A fully re-baselined book — `baselined()` true — can still be dishonest about completeness
    /// if the serving cap silently truncates it: `complete` must go false when the cap actually
    /// cuts levels, not just when the accumulator itself is incomplete. Caught a revert of the
    /// `!cut_by_cap` term in `book_response` that `book_reports_coverage_and_respects_baselined`
    /// alone did not (its books are too small to ever hit the cap).
    #[tokio::test]
    async fn book_caps_levels_per_side_and_reports_the_cap_as_incomplete() {
        let (instruments, depth, books, history, health, filter, enabled) = empty_state();
        instruments.lock().unwrap().insert(
            ("KALSHI".into(), "perps".into(), 5u8, 1u32),
            inst_in("perps", 3, "KALSHI", "BIGBOOK", 5, 1, -4, -2),
        );
        {
            let mut map = books.lock().unwrap();
            let mut acc = BookAccumulator::new("BIGBOOK".into());
            let mut changes = vec![BookChange {
                action: BookAction::Clear,
                side: BookSide::Both,
                price: 0.0,
                size: 0.0,
                order_id: 0,
            }];
            // One more bid level than the per-side cap allows.
            for i in 0..(MAX_LEVELS_PER_SIDE + 1) {
                changes.push(level_update(BookSide::Bid, 1.0 - (i as f64) * 0.0001, 1.0));
            }
            acc.apply(&book_batch("KALSHI", "BIGBOOK", 5, 1, changes, true));
            assert!(
                acc.baselined(),
                "fixture sanity: this book IS fully re-baselined"
            );
            map.insert(("KALSHI".into(), "perps".into(), 5, 1), acc);
        }

        let base = spawn(instruments, depth, books, history, health, filter, enabled).await;
        let resp = reqwest::get(format!("{base}/v1/products/KALSHI:BIGBOOK/book"))
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
        let body: Value = resp.json().await.unwrap();
        assert_eq!(
            body["coverage"]["levels_returned"], MAX_LEVELS_PER_SIDE as u64,
            "truncated to the per-side cap: {body}"
        );
        assert_eq!(
            body["coverage"]["levels_capped_at"], MAX_LEVELS_PER_SIDE as u64,
            "the binding cap for the market-by-price path is our own per-side serving cap: {body}"
        );
        assert_eq!(
            body["coverage"]["complete"], false,
            "baselined but cap-truncated must not read as complete: {body}"
        );
    }

    /// `book()` must cost O(cap), not O(book size): `Arbiter::apply_book_replay` takes the very
    /// same `books` guard from inside `emit`, so a request that materializes the market's whole
    /// level set (`to_book`, up to 2^18 of them) while holding it would stall ingest for every
    /// venue for as long as the request takes. There is no second contended lock inside `book()` to
    /// force a deterministic block on (unlike `channels_block`'s `history`/`instruments` ordering,
    /// see the test below), so this is expressed as a generous wall-clock bound rather than a pure
    /// blocking assertion — `to_book`'s two full-size passes (build the `NormalizedBook`, then copy
    /// it into `bids`/`asks`) make the un-fixed cost scale with `TOTAL_LEVELS` well past this bound,
    /// while the fixed `top_levels` path costs the same regardless of book size.
    #[test]
    fn book_reads_a_huge_pricebook_in_bounded_time() {
        const TOTAL_LEVELS: usize = 5_000_000;
        const BATCH: usize = 4_000;

        let (instruments, depth, books, history, health, filter, enabled) = empty_state();
        instruments.lock().unwrap().insert(
            (
                crate::model::SourceKey::new(3, "HUGE".into()),
                "perps".into(),
                9u8,
                1u32,
            ),
            inst_in("perps", 3, "HUGE", "HUGEBOOK", 9, 1, -4, -2),
        );
        {
            let mut map = books.lock().unwrap();
            let mut acc = BookAccumulator::new("HUGEBOOK".into());
            acc.apply(&book_batch(
                "HUGE",
                "HUGEBOOK",
                9,
                1,
                vec![BookChange {
                    action: BookAction::Clear,
                    side: BookSide::Both,
                    price: 0.0,
                    size: 0.0,
                    order_id: 0,
                }],
                true,
            ));
            // Batched under `apply`'s own pending-changes cap — this is only fixture setup, not
            // the property under test.
            let mut level = 0usize;
            while level < TOTAL_LEVELS {
                let end = (level + BATCH).min(TOTAL_LEVELS);
                let changes: Vec<BookChange> = (level..end)
                    .map(|l| level_update(BookSide::Bid, 1.0 - (l as f64) * 1e-6, 1.0))
                    .collect();
                acc.apply(&book_batch("HUGE", "HUGEBOOK", 9, 1, changes, true));
                level = end;
            }
            assert!(acc.baselined(), "fixture sanity");
            map.insert(
                (
                    crate::model::SourceKey::new(3, "HUGE".into()),
                    "perps".into(),
                    9,
                    1,
                ),
                acc,
            );
        }

        let state = ApiState {
            instruments,
            product_catalog: Default::default(),
            depth,
            books,
            history,
            health,
            filter,
            enabled,
            arbiter: test_arbiter(),
            quote_map: None,
        };
        let inst = inst_in("perps", 3, "HUGE", "HUGEBOOK", 9, 1, -4, -2);

        let started = std::time::Instant::now();
        let (status, _, body) = book(&state, &inst);
        let elapsed = started.elapsed();

        assert_eq!(status, "200 OK");
        let v: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(v["coverage"]["levels_returned"], MAX_LEVELS_PER_SIDE as u64);
        assert!(
            elapsed < std::time::Duration::from_millis(200),
            "book() took {elapsed:?} for a {TOTAL_LEVELS}-level book: it must read the top \
             {MAX_LEVELS_PER_SIDE} levels directly rather than materializing the whole book while \
             holding `state.books`"
        );
    }

    /// A `BookSnapshot` entry that answers *nothing* must not shadow the `depth` entry the same datagram
    /// wrote. Returning on the accumulator's mere presence, a market re-baselined by a bare `clear` —
    /// present, baselined and empty — reports a null inside market while the top-N slice beside it
    /// holds one.
    #[test]
    fn an_empty_accumulator_does_not_shadow_the_depth_snapshot() {
        let (instruments, depth, books, history, health, filter, enabled) = empty_state();
        instruments.lock().unwrap().insert(
            ("KALSHI".into(), "perps".into(), 2u8, 41u32),
            inst_in("perps", 3, "KALSHI", "EMPTYACC", 2, 41, -4, -2),
        );
        {
            let mut acc = BookAccumulator::new("EMPTYACC".into());
            acc.apply(&book_batch(
                "KALSHI",
                "EMPTYACC",
                2,
                41,
                vec![BookChange {
                    action: BookAction::Clear,
                    side: BookSide::Both,
                    price: 0.0,
                    size: 0.0,
                    order_id: 0,
                }],
                true,
            ));
            assert!(
                acc.baselined() && acc.best_bid().is_none(),
                "fixture sanity"
            );
            books
                .lock()
                .unwrap()
                .insert(("KALSHI".into(), "perps".into(), 2, 41), acc);
        }
        depth.lock().unwrap().insert(
            ("KALSHI".into(), "EMPTYACC".into()),
            NormalizedDepth {
                venue: "KALSHI".into(),
                source_name: "KALSHI".into(),
                source_id: 3,
                symbol: "EMPTYACC".into(),
                bids: vec![[0.61, 100.0]],
                asks: vec![[0.63, 50.0]],
                source_ts_ns: 7,
                recv_ts_ns: 0,
                kernel_rx_ts_ns: 0,
                ws_send_ts_ns: 0,
            },
        );
        let state = ApiState {
            instruments,
            product_catalog: Default::default(),
            depth,
            books,
            history,
            health,
            filter,
            enabled,
            arbiter: test_arbiter(),
            quote_map: None,
        };
        let inst = inst_in("perps", 3, "KALSHI", "EMPTYACC", 2, 41, -4, -2);
        assert_eq!(
            best_levels(&state, &inst, false),
            (Some((0.61, 100.0)), Some((0.63, 50.0)))
        );
    }

    /// The `depth` fallback is keyed `(venue, symbol)`, and the wire symbol is a truncated label two
    /// instruments can share — the exact reason `BookSnapshot` is keyed on the identity instead. Where
    /// it is ambiguous the entry cannot say whose inside market it holds, and reporting one identity's
    /// ticker out of another's book is worse than reporting nothing.
    #[test]
    fn an_ambiguous_symbol_reports_no_inside_market_rather_than_a_neighbours() {
        let (instruments, depth, books, history, health, filter, enabled) = empty_state();
        {
            let mut map = instruments.lock().unwrap();
            map.insert(
                ("KALSHI".into(), "perps".into(), 2u8, 41u32),
                inst_in("perps", 3, "KALSHI", "COLLIDE", 2, 41, -4, -2),
            );
            // A second instrument the publisher's 16-byte symbol field truncated to the same label.
            map.insert(
                ("KALSHI".into(), "perps".into(), 2u8, 42u32),
                inst_in("perps", 3, "KALSHI", "COLLIDE", 2, 42, -4, -2),
            );
        }
        depth.lock().unwrap().insert(
            ("KALSHI".into(), "COLLIDE".into()),
            NormalizedDepth {
                venue: "KALSHI".into(),
                source_name: "KALSHI".into(),
                source_id: 3,
                symbol: "COLLIDE".into(),
                bids: vec![[0.61, 100.0]],
                asks: vec![[0.63, 50.0]],
                source_ts_ns: 7,
                recv_ts_ns: 0,
                kernel_rx_ts_ns: 0,
                ws_send_ts_ns: 0,
            },
        );
        let state = ApiState {
            instruments,
            product_catalog: Default::default(),
            depth,
            books,
            history,
            health,
            filter,
            enabled,
            arbiter: test_arbiter(),
            quote_map: None,
        };
        for id in [41u32, 42u32] {
            let inst = inst_in("perps", 3, "KALSHI", "COLLIDE", 2, id, -4, -2);
            // Derived from the catalog, not passed as a literal, so the two colliding entries above
            // stay load-bearing: a test handing `true` down would pass with `is_ambiguous` broken.
            let ambiguous = is_ambiguous(&state, &inst.venue, &inst.symbol);
            assert!(ambiguous, "fixture sanity: the two entries collide");
            assert_eq!(
                best_levels(&state, &inst, ambiguous),
                (None, None),
                "instrument {id} must not be handed a depth entry that may be its neighbour's"
            );
        }
    }

    /// The map is keyed by identity, so an ambiguous symbol still answers from its own quote.
    #[test]
    fn an_ambiguous_symbol_answers_from_its_own_quote_rather_than_the_depth() {
        let (instruments, depth, books, history, health, filter, enabled) = empty_state();
        let collide = |id| inst_in("perps", 3, "KALSHI", "COLLIDE", 2, id, -4, -2);
        for id in [41u32, 42] {
            instruments
                .lock()
                .unwrap()
                .insert(("KALSHI".into(), "perps".into(), 2u8, id), collide(id));
        }
        depth.lock().unwrap().insert(
            ("KALSHI".into(), "COLLIDE".into()),
            NormalizedDepth {
                venue: "KALSHI".into(),
                source_name: "KALSHI".into(),
                source_id: 3,
                symbol: "COLLIDE".into(),
                bids: vec![[0.61, 100.0]],
                asks: vec![[0.63, 50.0]],
                source_ts_ns: 7,
                recv_ts_ns: 0,
                kernel_rx_ts_ns: 0,
                ws_send_ts_ns: 0,
            },
        );
        let state = ApiState {
            instruments,
            product_catalog: Default::default(),
            depth,
            books,
            history,
            health,
            filter,
            enabled,
            arbiter: test_arbiter(),
            quote_map: Some(quote_map_of(vec![
                tob_quote(&collide(41), 0.41, 0.43, 41),
                tob_quote(&collide(42), 0.52, 0.54, 42),
            ])),
        };
        for (id, bid, ask) in [(41u32, 0.41, 0.43), (42, 0.52, 0.54)] {
            let inst = collide(id);
            let ambiguous = depth_is_ambiguous(&state, inst.source_id, &inst.symbol);
            assert!(ambiguous, "fixture sanity: the two entries collide");
            assert_eq!(
                book_or_quote(&state, &inst, ambiguous),
                Some((
                    Some((bid, 1.0)),
                    Some((ask, 2.0)),
                    LevelsOrigin::Quote {
                        as_of_ns: u64::from(id)
                    }
                )),
            );
        }
    }

    /// A symbol listed under two IDs of one name is ambiguous: its product id is `NAME:SYMBOL`
    /// either way, so only the suffix tells them apart. Its depth is keyed per ID, so each still
    /// reads its own inside market.
    #[test]
    fn a_symbol_under_two_ids_of_one_name_is_ambiguous() {
        let (instruments, depth, books, history, health, filter, enabled) = empty_state();
        let mut insts = Vec::new();
        for (id, iid, bid) in [(4u16, 1u32, 0.5), (10, 2, 0.7)] {
            let inst = inst_in("c", id, "SHARED", "B", 0, iid, -2, -2);
            instruments.lock().unwrap().insert(
                (crate::model::SourceKey::of(&inst), "c".into(), 0, iid),
                inst.clone(),
            );
            depth.lock().unwrap().insert(
                (crate::model::SourceKey::of(&inst), "B".into()),
                NormalizedDepth {
                    venue: "SHARED".into(),
                    source_name: "SHARED".into(),
                    source_id: id,
                    symbol: "B".into(),
                    bids: vec![[bid, 1.0]],
                    asks: vec![],
                    source_ts_ns: 7,
                    recv_ts_ns: 0,
                    kernel_rx_ts_ns: 0,
                    ws_send_ts_ns: 0,
                },
            );
            insts.push((inst, bid));
        }
        let state = ApiState {
            instruments,
            product_catalog: Default::default(),
            depth,
            books,
            history,
            health,
            filter,
            enabled,
            arbiter: test_arbiter(),
            quote_map: None,
        };
        assert!(is_ambiguous(&state, "SHARED", &Arc::from("B")));
        for (inst, bid) in insts {
            let ambiguous = depth_is_ambiguous(&state, inst.source_id, &inst.symbol);
            assert!(!ambiguous, "one instrument per ID");
            assert_eq!(
                best_levels(&state, &inst, ambiguous),
                (Some((bid, 1.0)), None)
            );
        }
    }

    /// `best_levels` runs under the same `books` guard `book()` does — and `best_bid_ask` fans it out
    /// over **every** instrument in the catalog, so one unauthenticated GET must not become an
    /// O(resting orders) pass per order-level market. It reads the `depth` snapshot for those instead,
    /// which is the same book's inside market, already derived and already top-N.
    #[test]
    fn the_inside_market_of_a_huge_order_book_is_read_in_bounded_time() {
        const TOTAL_ORDERS: usize = 200_000;
        const BATCH: usize = 4_000;

        let (instruments, depth, books, history, health, filter, enabled) = empty_state();
        instruments.lock().unwrap().insert(
            (
                crate::model::SourceKey::new(3, "HUGE".into()),
                "perps".into(),
                9u8,
                1u32,
            ),
            inst_in("perps", 3, "HUGE", "HUGEL3", 9, 1, -4, -2),
        );
        depth.lock().unwrap().insert(
            (
                crate::model::SourceKey::new(3, "HUGE".into()),
                "HUGEL3".into(),
            ),
            NormalizedDepth {
                venue: "HUGE".into(),
                source_name: "HUGE".into(),
                source_id: 3,
                symbol: "HUGEL3".into(),
                // Deliberately unequal to the accumulator's own best bid (1.0) and best ask (it has
                // none), so the assertion below says *which* book answered rather than only that
                // some answer came back.
                bids: vec![[0.5, 7.0]],
                asks: vec![[2.0, 1.0]],
                source_ts_ns: 7,
                recv_ts_ns: 0,
                kernel_rx_ts_ns: 0,
                ws_send_ts_ns: 0,
            },
        );
        {
            let mut acc = BookAccumulator::new("HUGEL3".into());
            acc.apply(&book_batch(
                "HUGE",
                "HUGEL3",
                9,
                1,
                vec![BookChange {
                    action: BookAction::Clear,
                    side: BookSide::Both,
                    price: 0.0,
                    size: 0.0,
                    order_id: 0,
                }],
                true,
            ));
            let mut o = 0usize;
            while o < TOTAL_ORDERS {
                let end = (o + BATCH).min(TOTAL_ORDERS);
                let changes: Vec<BookChange> = (o..end)
                    .map(|i| {
                        order_update(BookSide::Bid, 1.0 - (i as f64) * 1e-6, 1.0, i as u64 + 1)
                    })
                    .collect();
                acc.apply(&book_batch("HUGE", "HUGEL3", 9, 1, changes, true));
                o = end;
            }
            assert!(acc.baselined() && acc.is_order_level(), "fixture sanity");
            books.lock().unwrap().insert(
                (
                    crate::model::SourceKey::new(3, "HUGE".into()),
                    "perps".into(),
                    9,
                    1,
                ),
                acc,
            );
        }
        let state = ApiState {
            instruments,
            product_catalog: Default::default(),
            depth,
            books,
            history,
            health,
            filter,
            enabled,
            arbiter: test_arbiter(),
            quote_map: None,
        };
        let inst = inst_in("perps", 3, "HUGE", "HUGEL3", 9, 1, -4, -2);

        let started = std::time::Instant::now();
        let (bid, ask) = best_levels(&state, &inst, false);
        let elapsed = started.elapsed();
        assert_eq!(
            bid,
            Some((0.5, 7.0)),
            "from the depth snapshot, not the order population"
        );
        assert_eq!(ask, Some((2.0, 1.0)));
        assert!(
            elapsed < std::time::Duration::from_millis(20),
            "best_levels took {elapsed:?} for a {TOTAL_ORDERS}-order book: it must not scan the \
             order population while holding `state.books`"
        );
    }

    /// The headline regression: two disjoint universes ("perps" and "sports") under one Source ID
    /// (KALSHI) both use `channel=9, instrument_id=1` — never assume `channel_id` ranges stay
    /// disjoint across universes, see this module's docs. Each market has its own catalog entry and
    /// its own `BookAccumulator` with visibly different content. Before `InstrumentSnapshot` carried
    /// `category` and `book`/`ticker` looked the market up by the category-precise key, this
    /// identity collision meant `BookReplay::by_identity`'s first-match returned whichever universe
    /// happened to be indexed first for *both* products — one of the two book/ticker responses below
    /// would silently serve the peer universe's price levels. Asserting the exact price on both
    /// sides for both markets is what a bare "some response came back" could not catch: a
    /// first-match bug still returns 200 with plausible-looking numbers, just the wrong universe's.
    #[tokio::test]
    async fn book_and_ticker_do_not_cross_universes_sharing_a_channel_and_instrument_id() {
        let (instruments, depth, books, history, health, filter, enabled) = empty_state();
        {
            let mut map = instruments.lock().unwrap();
            map.insert(
                ("KALSHI".into(), "perps".into(), 9u8, 1u32),
                inst_in("perps", 3, "KALSHI", "PERPMKT", 9, 1, -4, -2),
            );
            map.insert(
                ("KALSHI".into(), "sports".into(), 9u8, 1u32),
                inst_in("sports", 3, "KALSHI", "SPORTSMKT", 9, 1, -4, -2),
            );
        }
        {
            let mut map = books.lock().unwrap();

            let mut perps_acc = BookAccumulator::new("PERPMKT".into());
            perps_acc.apply(&book_batch(
                "KALSHI",
                "PERPMKT",
                9,
                1,
                vec![
                    BookChange {
                        action: BookAction::Clear,
                        side: BookSide::Both,
                        price: 0.0,
                        size: 0.0,
                        order_id: 0,
                    },
                    level_update(BookSide::Bid, 0.61, 10.0),
                    level_update(BookSide::Ask, 0.63, 20.0),
                ],
                true,
            ));
            map.insert(("KALSHI".into(), "perps".into(), 9, 1), perps_acc);

            let mut sports_acc = BookAccumulator::new("SPORTSMKT".into());
            sports_acc.apply(&book_batch(
                "KALSHI",
                "SPORTSMKT",
                9,
                1,
                vec![
                    BookChange {
                        action: BookAction::Clear,
                        side: BookSide::Both,
                        price: 0.0,
                        size: 0.0,
                        order_id: 0,
                    },
                    level_update(BookSide::Bid, 0.11, 100.0),
                    level_update(BookSide::Ask, 0.13, 200.0),
                ],
                true,
            ));
            map.insert(("KALSHI".into(), "sports".into(), 9, 1), sports_acc);
        }

        let base = spawn(instruments, depth, books, history, health, filter, enabled).await;

        let perps_book = reqwest::get(format!("{base}/v1/products/KALSHI:PERPMKT/book"))
            .await
            .unwrap()
            .json::<Value>()
            .await
            .unwrap();
        assert_eq!(
            perps_book["pricebook"]["bids"][0][0], "0.6100",
            "PERPMKT's book must be its own, not SPORTSMKT's: {perps_book}"
        );
        assert_eq!(perps_book["pricebook"]["asks"][0][0], "0.6300");

        let sports_book = reqwest::get(format!("{base}/v1/products/KALSHI:SPORTSMKT/book"))
            .await
            .unwrap()
            .json::<Value>()
            .await
            .unwrap();
        assert_eq!(
            sports_book["pricebook"]["bids"][0][0], "0.1100",
            "SPORTSMKT's book must be its own, not PERPMKT's: {sports_book}"
        );
        assert_eq!(sports_book["pricebook"]["asks"][0][0], "0.1300");

        let perps_ticker = reqwest::get(format!("{base}/v1/products/KALSHI:PERPMKT/ticker"))
            .await
            .unwrap()
            .json::<Value>()
            .await
            .unwrap();
        assert_eq!(perps_ticker["best_bid"], "0.6100");
        assert_eq!(perps_ticker["best_ask"], "0.6300");

        let sports_ticker = reqwest::get(format!("{base}/v1/products/KALSHI:SPORTSMKT/ticker"))
            .await
            .unwrap()
            .json::<Value>()
            .await
            .unwrap();
        assert_eq!(sports_ticker["best_bid"], "0.1100");
        assert_eq!(sports_ticker["best_ask"], "0.1300");
    }

    /// **Item O.** An order-level market populates `BookSnapshot` like any other, but its levels exist
    /// only as resting orders — nothing is in the price trees the read paths used to read. Every `/v1`
    /// answer for such an instrument was therefore wrong in the same way: `products` reported
    /// `market_by_price`, `ticker` returned null BBOs, and `book` returned no levels, for a market the
    /// bridge holds in full.
    #[tokio::test]
    async fn an_order_level_market_is_served_as_orders_not_as_an_empty_price_book() {
        let (instruments, depth, books, history, health, filter, enabled) = empty_state();
        instruments.lock().unwrap().insert(
            ("KALSHI".into(), "perps".into(), 2u8, 41u32),
            inst_in("perps", 3, "KALSHI", "L3MKT", 2, 41, -4, -2),
        );
        // A Market-by-Order feed publishes `depth` alongside its `book`, and that top-N slice is what
        // the inside market is read from: folding the order population for it would be O(book) under
        // the mutex the arbiter's emit path takes, once per instrument on an unfiltered
        // `best_bid_ask`.
        depth.lock().unwrap().insert(
            ("KALSHI".into(), "L3MKT".into()),
            NormalizedDepth {
                venue: "KALSHI".into(),
                source_name: "KALSHI".into(),
                source_id: 3,
                symbol: "L3MKT".into(),
                bids: vec![[0.61, 140.0], [0.60, 10.0]],
                asks: vec![[0.63, 50.0]],
                source_ts_ns: 7,
                recv_ts_ns: 0,
                kernel_rx_ts_ns: 0,
                ws_send_ts_ns: 0,
            },
        );
        {
            let mut acc = BookAccumulator::new("L3MKT".into());
            acc.apply(&book_batch(
                "KALSHI",
                "L3MKT",
                2,
                41,
                vec![
                    BookChange {
                        action: BookAction::Clear,
                        side: BookSide::Both,
                        price: 0.0,
                        size: 0.0,
                        order_id: 0,
                    },
                    order_update(BookSide::Bid, 0.61, 100.0, 11),
                    // A second order at the best bid: the fold has to sum them, which is what an
                    // order-keyed book can report and a price-keyed one cannot.
                    order_update(BookSide::Bid, 0.61, 40.0, 12),
                    order_update(BookSide::Bid, 0.60, 10.0, 13),
                    order_update(BookSide::Ask, 0.63, 50.0, 14),
                ],
                true,
            ));
            assert!(acc.baselined() && acc.is_order_level());
            books
                .lock()
                .unwrap()
                .insert(("KALSHI".into(), "perps".into(), 2, 41), acc);
        }

        let base = spawn(instruments, depth, books, history, health, filter, enabled).await;
        let products: Value = reqwest::get(format!("{base}/v1/products"))
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(
            products["products"][0]["feed_kind"], "market_by_order",
            "an order-level accumulator is not a market-by-price feed: {products}"
        );

        let ticker: Value = reqwest::get(format!("{base}/v1/products/KALSHI:L3MKT/ticker"))
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(ticker["best_bid"], "0.6100", "{ticker}");
        assert_eq!(ticker["best_ask"], "0.6300", "{ticker}");

        let book: Value = reqwest::get(format!("{base}/v1/products/KALSHI:L3MKT/book"))
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(book["coverage"]["complete"], true, "{book}");
        assert_eq!(
            book["pricebook"]["bids"],
            serde_json::json!([["0.6100", "140.00"], ["0.6000", "10.00"]]),
            "two orders at the best bid fold to one level: {book}"
        );
        assert_eq!(
            book["pricebook"]["asks"],
            serde_json::json!([["0.6300", "50.00"]])
        );
    }

    /// Not one of the seven named cases, but exercises the market-by-order fallback path (no
    /// `BookSnapshot` entry, a `DepthSnapshot` one instead) with the same coverage contract.
    #[tokio::test]
    async fn book_falls_back_to_market_by_order_depth_when_no_accumulator_exists() {
        let (instruments, depth, books, history, health, filter, enabled) = empty_state();
        instruments.lock().unwrap().insert(
            ("HYPERLIQUID".into(), "default".into(), 0u8, 41u32),
            inst(1, "HYPERLIQUID", "BTC", 0, 41, -2, -5),
        );
        depth.lock().unwrap().insert(
            ("HYPERLIQUID".into(), "BTC".into()),
            NormalizedDepth {
                venue: "HYPERLIQUID".into(),
                source_name: "HYPERLIQUID".into(),
                source_id: 1,
                symbol: "BTC".into(),
                bids: vec![[100.0, 1.0]],
                asks: vec![[101.0, 2.0]],
                source_ts_ns: 5,
                recv_ts_ns: 0,
                kernel_rx_ts_ns: 0,
                ws_send_ts_ns: 0,
            },
        );

        let base = spawn(instruments, depth, books, history, health, filter, enabled).await;
        let resp = reqwest::get(format!("{base}/v1/products/HYPERLIQUID:BTC/book"))
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
        let body: Value = resp.json().await.unwrap();
        assert_eq!(body["coverage"]["complete"], true);
        assert_eq!(body["coverage"]["levels_returned"], 2);
        assert_eq!(
            body["coverage"]["levels_capped_at"], DEPTH_LEVELS as u64,
            "the binding cap for this path is the wire's own top-N slice, not our 50-per-side serving cap: {body}"
        );
    }

    /// `NormalizedDepth` is always a top-`DEPTH_LEVELS` slice of a book that can (and, per the
    /// crate's own MBO fixture, does — 44,598 real orders on one instrument) hold vastly more.
    /// PROTOCOL.md's guarantee for it is that each message self-heals, not that it contains every
    /// level — conflating the two used to report `complete: true` for a 20-level response here.
    /// Pins the fix: sitting exactly at `DEPTH_LEVELS` per side must NOT read as complete, since we
    /// cannot tell whether the true book holds more beyond what the producer chose to send.
    #[tokio::test]
    async fn book_market_by_order_depth_at_the_wire_cap_is_not_reported_complete() {
        let (instruments, depth, books, history, health, filter, enabled) = empty_state();
        instruments.lock().unwrap().insert(
            ("HYPERLIQUID".into(), "default".into(), 0u8, 41u32),
            inst(1, "HYPERLIQUID", "BTC", 0, 41, -2, -5),
        );
        let bids: Vec<[f64; 2]> = (0..DEPTH_LEVELS).map(|i| [100.0 - i as f64, 1.0]).collect();
        let asks: Vec<[f64; 2]> = (0..DEPTH_LEVELS).map(|i| [101.0 + i as f64, 1.0]).collect();
        depth.lock().unwrap().insert(
            ("HYPERLIQUID".into(), "BTC".into()),
            NormalizedDepth {
                venue: "HYPERLIQUID".into(),
                source_name: "HYPERLIQUID".into(),
                source_id: 1,
                symbol: "BTC".into(),
                bids,
                asks,
                source_ts_ns: 5,
                recv_ts_ns: 0,
                kernel_rx_ts_ns: 0,
                ws_send_ts_ns: 0,
            },
        );

        let base = spawn(instruments, depth, books, history, health, filter, enabled).await;
        let resp = reqwest::get(format!("{base}/v1/products/HYPERLIQUID:BTC/book"))
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
        let body: Value = resp.json().await.unwrap();
        assert_eq!(
            body["coverage"]["levels_returned"],
            (DEPTH_LEVELS * 2) as u64
        );
        assert_eq!(body["coverage"]["levels_capped_at"], DEPTH_LEVELS as u64);
        assert_eq!(
            body["coverage"]["complete"], false,
            "sitting exactly at the producer's own top-N cap must not read as complete: {body}"
        );
    }

    // -----------------------------------------------------------------------------------------
    // Coverage for the routes the seven named cases don't touch (I-3).
    // -----------------------------------------------------------------------------------------

    #[tokio::test]
    async fn product_detail_returns_the_full_entry() {
        let (instruments, depth, books, history, health, filter, enabled) = empty_state();
        instruments.lock().unwrap().insert(
            ("PHOENIX".into(), "perps".into(), 0u8, 7u32),
            inst_in("perps", 2, "PHOENIX", "SOL", 0, 7, -3, -4),
        );
        health.register(
            ("PHOENIX", "perps", FeedKind::TopOfBook, 9201),
            None,
            |_| {},
        );

        let base = spawn(instruments, depth, books, history, health, filter, enabled).await;
        let resp = reqwest::get(format!("{base}/v1/products/PHOENIX:SOL"))
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
        let body: Value = resp.json().await.unwrap();
        let p = &body["product"];
        assert_eq!(p["product_id"], "PHOENIX:SOL");
        assert_eq!(p["source_id"], 2);
        assert_eq!(p["channel"], 0);
        assert_eq!(p["instrument_id"], 7);
        assert_eq!(
            p["price_increment"], "0.001",
            "a publisher stating no tick falls back to the fixed-point granularity"
        );
        assert!(
            p["tick_size"].is_null(),
            "and omits the field rather than reporting a 0 an agent could round by: {p}"
        );
        assert_eq!(p["base_increment"], "0.0001");
        assert_eq!(p["status"], "online");
        // Phoenix's perps category carries two `FEEDS` kinds (Top-of-Book + Market-by-Price) and
        // this fixture holds no book/depth evidence — the ladder must not guess.
        assert_eq!(p["feed_kind"], "unknown");
    }

    #[tokio::test]
    async fn ticker_returns_recent_trades_and_best_levels() {
        let (instruments, depth, books, history, health, filter, enabled) = empty_state();
        instruments.lock().unwrap().insert(
            ("HYPERLIQUID".into(), "default".into(), 0u8, 41u32),
            inst(1, "HYPERLIQUID", "BTC", 0, 41, -2, -5),
        );
        let now = crate::model::now_ns() / 1_000_000_000;
        {
            let mut store = history.lock().unwrap();
            let key = crate::history::Key {
                source_id: 1,
                category: "default".into(),
                channel: 0,
                instrument_id: 41,
            };
            store.ingest(
                key.clone(),
                Print {
                    ts_ns: (now - 10) * 1_000_000_000,
                    price: 100.0,
                    size: 1.5,
                },
            );
            store.ingest(
                key,
                Print {
                    ts_ns: (now - 5) * 1_000_000_000,
                    price: 101.0,
                    size: 2.5,
                },
            );
        }
        depth.lock().unwrap().insert(
            ("HYPERLIQUID".into(), "BTC".into()),
            NormalizedDepth {
                venue: "HYPERLIQUID".into(),
                source_name: "HYPERLIQUID".into(),
                source_id: 1,
                symbol: "BTC".into(),
                bids: vec![[99.5, 3.0]],
                asks: vec![[100.5, 4.0]],
                source_ts_ns: 1,
                recv_ts_ns: 0,
                kernel_rx_ts_ns: 0,
                ws_send_ts_ns: 0,
            },
        );

        let base = spawn(instruments, depth, books, history, health, filter, enabled).await;
        let resp = reqwest::get(format!("{base}/v1/products/HYPERLIQUID:BTC/ticker"))
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
        let body: Value = resp.json().await.unwrap();
        let trades = body["trades"].as_array().unwrap();
        assert_eq!(trades.len(), 2, "both prints returned: {body}");
        assert_eq!(trades[0]["price"], "101.00", "newest first: {body}");
        assert_eq!(trades[1]["price"], "100.00");
        assert_eq!(body["best_bid"], "99.50");
        assert_eq!(body["best_ask"], "100.50");
    }

    /// The `ticker` half of the same guarantee `best_bid_ask` carries below: ambiguity is now the
    /// caller's to supply, so each caller needs its own coverage — derived inside `best_levels` it
    /// came free, and a caller that forgets it hands out a `depth` entry keyed `(venue, symbol)` that
    /// may be a colliding instrument's. The trades still come back: only the inside market is unsafe
    /// to answer, and `history` is keyed on the full identity.
    #[tokio::test]
    async fn ticker_reports_no_inside_market_for_a_symbol_two_instruments_share() {
        let (instruments, depth, books, history, health, filter, enabled) = empty_state();
        {
            let mut map = instruments.lock().unwrap();
            map.insert(
                ("KALSHI".into(), "perps".into(), 2u8, 41u32),
                inst_in("perps", 3, "KALSHI", "COLLIDE", 2, 41, -4, -2),
            );
            // A second instrument the publisher's 16-byte symbol field truncated to the same label.
            map.insert(
                ("KALSHI".into(), "perps".into(), 2u8, 42u32),
                inst_in("perps", 3, "KALSHI", "COLLIDE", 2, 42, -4, -2),
            );
        }
        let now = crate::model::now_ns() / 1_000_000_000;
        history.lock().unwrap().ingest(
            crate::history::Key {
                source_id: 3,
                category: "perps".into(),
                channel: 2,
                instrument_id: 41,
            },
            Print {
                ts_ns: (now - 5) * 1_000_000_000,
                price: 0.62,
                size: 3.0,
            },
        );
        depth.lock().unwrap().insert(
            ("KALSHI".into(), "COLLIDE".into()),
            NormalizedDepth {
                venue: "KALSHI".into(),
                source_name: "KALSHI".into(),
                source_id: 3,
                symbol: "COLLIDE".into(),
                bids: vec![[0.61, 100.0]],
                asks: vec![[0.63, 50.0]],
                source_ts_ns: 7,
                recv_ts_ns: 0,
                kernel_rx_ts_ns: 0,
                ws_send_ts_ns: 0,
            },
        );

        let base = spawn(instruments, depth, books, history, health, filter, enabled).await;
        let resp = reqwest::get(format!("{base}/v1/products/KALSHI:COLLIDE%232.41/ticker"))
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
        let body: Value = resp.json().await.unwrap();
        assert_eq!(
            body["trades"].as_array().unwrap().len(),
            1,
            "the print is keyed on the full identity, so it is still answerable: {body}"
        );
        assert!(
            body["best_bid"].is_null() && body["best_ask"].is_null(),
            "the depth entry may be instrument 42's: {body}"
        );
    }

    #[tokio::test]
    async fn best_bid_ask_reports_only_derivable_products() {
        let (instruments, depth, books, history, health, filter, enabled) = empty_state();
        {
            let mut map = instruments.lock().unwrap();
            map.insert(
                ("HYPERLIQUID".into(), "default".into(), 0u8, 41u32),
                inst(1, "HYPERLIQUID", "BTC", 0, 41, -2, -5),
            );
            map.insert(
                ("PHOENIX".into(), "default".into(), 0u8, 7u32),
                inst(2, "PHOENIX", "SOL", 0, 7, -3, -4),
            );
            map.insert(
                ("KALSHI".into(), "perps".into(), 9u8, 1u32),
                inst_in("perps", 3, "KALSHI", "KXBTCPERP", 9, 1, -4, -2),
            );
        }
        // Hyperliquid:BTC has a depth entry (a derivable best level); Phoenix:SOL has neither a
        // book nor a depth entry, so nothing is derivable for it — it must be omitted entirely,
        // never reported with a fabricated/zeroed level. Kalshi:KXBTCPERP has a `BookAccumulator`
        // entry instead, exercising `BookAccumulator::{best_bid, best_ask}` (not just the depth
        // fallback every other case here goes through).
        depth.lock().unwrap().insert(
            ("HYPERLIQUID".into(), "BTC".into()),
            NormalizedDepth {
                venue: "HYPERLIQUID".into(),
                source_name: "HYPERLIQUID".into(),
                source_id: 1,
                symbol: "BTC".into(),
                bids: vec![[100.0, 1.0]],
                asks: vec![[101.0, 2.0]],
                source_ts_ns: 1,
                recv_ts_ns: 0,
                kernel_rx_ts_ns: 0,
                ws_send_ts_ns: 0,
            },
        );
        books
            .lock()
            .unwrap()
            .insert(("KALSHI".into(), "perps".into(), 9, 1), {
                let mut acc = BookAccumulator::new("KXBTCPERP".into());
                acc.apply(&book_batch(
                    "KALSHI",
                    "KXBTCPERP",
                    9,
                    1,
                    vec![
                        BookChange {
                            action: BookAction::Clear,
                            side: BookSide::Both,
                            price: 0.0,
                            size: 0.0,
                            order_id: 0,
                        },
                        // Two levels per side, deliberately: with only one, "best" and "worst"
                        // would be indistinguishable and a swapped best_bid()/best_ask() (highest
                        // vs. lowest) would go uncaught.
                        level_update(BookSide::Bid, 0.61, 10.0),
                        level_update(BookSide::Bid, 0.59, 30.0),
                        level_update(BookSide::Ask, 0.63, 20.0),
                        level_update(BookSide::Ask, 0.65, 40.0),
                    ],
                    true,
                ));
                acc
            });

        let base = spawn(instruments, depth, books, history, health, filter, enabled).await;
        let resp = reqwest::get(format!("{base}/v1/best_bid_ask"))
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
        let body: Value = resp.json().await.unwrap();
        let pricebooks = body["pricebooks"].as_array().unwrap();
        assert_eq!(
            pricebooks.len(),
            2,
            "only the two derivable products appear: {body}"
        );
        let hl = pricebooks
            .iter()
            .find(|p| p["product_id"] == "HYPERLIQUID:BTC")
            .expect("Hyperliquid:BTC present");
        assert_eq!(hl["bids"][0][0], "100.00");
        assert_eq!(hl["asks"][0][0], "101.00");
        let kalshi = pricebooks
            .iter()
            .find(|p| p["product_id"] == "KALSHI:KXBTCPERP")
            .expect("Kalshi:KXBTCPERP present");
        assert_eq!(
            kalshi["bids"][0][0], "0.6100",
            "from BookAccumulator::best_bid, not depth"
        );
        assert_eq!(
            kalshi["asks"][0][0], "0.6300",
            "from BookAccumulator::best_ask, not depth"
        );
    }

    /// `best_bid_ask` derives ambiguity from the `(source_id, symbol)` counts it already builds for
    /// `product_id` rendering, rather than letting `best_levels` re-scan the catalog per instrument
    /// (which made one unfiltered GET O(catalog²)). The guarantee has to survive that move: the
    /// `depth` fallback is keyed `(venue, symbol)`, so where two instruments share a truncated label
    /// neither may be handed an entry that might be the other's. Passing a hardcoded `false` from
    /// here would report both, each with a possibly-foreign inside market, and every unit test on
    /// `best_levels` would still pass — this is the only test that fails.
    #[tokio::test]
    async fn best_bid_ask_reports_no_inside_market_for_a_symbol_two_instruments_share() {
        let (instruments, depth, books, history, health, filter, enabled) = empty_state();
        {
            let mut map = instruments.lock().unwrap();
            map.insert(
                ("KALSHI".into(), "perps".into(), 2u8, 41u32),
                inst_in("perps", 3, "KALSHI", "COLLIDE", 2, 41, -4, -2),
            );
            // A second instrument the publisher's 16-byte symbol field truncated to the same label.
            map.insert(
                ("KALSHI".into(), "perps".into(), 2u8, 42u32),
                inst_in("perps", 3, "KALSHI", "COLLIDE", 2, 42, -4, -2),
            );
            // An unambiguous third product, so an empty `pricebooks` cannot pass this by accident.
            map.insert(
                ("HYPERLIQUID".into(), "default".into(), 0u8, 41u32),
                inst(1, "HYPERLIQUID", "BTC", 0, 41, -2, -5),
            );
        }
        depth.lock().unwrap().insert(
            ("KALSHI".into(), "COLLIDE".into()),
            NormalizedDepth {
                venue: "KALSHI".into(),
                source_name: "KALSHI".into(),
                source_id: 3,
                symbol: "COLLIDE".into(),
                bids: vec![[0.61, 100.0]],
                asks: vec![[0.63, 50.0]],
                source_ts_ns: 7,
                recv_ts_ns: 0,
                kernel_rx_ts_ns: 0,
                ws_send_ts_ns: 0,
            },
        );
        depth.lock().unwrap().insert(
            ("HYPERLIQUID".into(), "BTC".into()),
            NormalizedDepth {
                venue: "HYPERLIQUID".into(),
                source_name: "HYPERLIQUID".into(),
                source_id: 1,
                symbol: "BTC".into(),
                bids: vec![[100.0, 1.0]],
                asks: vec![[101.0, 2.0]],
                source_ts_ns: 1,
                recv_ts_ns: 0,
                kernel_rx_ts_ns: 0,
                ws_send_ts_ns: 0,
            },
        );

        let base = spawn(instruments, depth, books, history, health, filter, enabled).await;
        let resp = reqwest::get(format!("{base}/v1/best_bid_ask"))
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
        let body: Value = resp.json().await.unwrap();
        let ids: Vec<&str> = body["pricebooks"]
            .as_array()
            .unwrap()
            .iter()
            .map(|p| p["product_id"].as_str().unwrap())
            .collect();
        assert_eq!(
            ids,
            ["HYPERLIQUID:BTC"],
            "neither COLLIDE identity may be handed a depth entry that might be the other's: {body}"
        );
    }

    /// Shared two-product fixture for the `product_ids` filter tests below: both derivable, so a
    /// bug that silently drops or duplicates rows shows up as a wrong *set*, not just a wrong count.
    async fn spawn_two_derivable_products() -> String {
        let (instruments, depth, books, history, health, filter, enabled) = empty_state();
        {
            let mut map = instruments.lock().unwrap();
            map.insert(
                ("HYPERLIQUID".into(), "default".into(), 0u8, 41u32),
                inst(1, "HYPERLIQUID", "BTC", 0, 41, -2, -5),
            );
            map.insert(
                ("PHOENIX".into(), "default".into(), 0u8, 7u32),
                inst(2, "PHOENIX", "SOL", 0, 7, -3, -4),
            );
        }
        depth.lock().unwrap().insert(
            ("HYPERLIQUID".into(), "BTC".into()),
            NormalizedDepth {
                venue: "HYPERLIQUID".into(),
                source_name: "HYPERLIQUID".into(),
                source_id: 1,
                symbol: "BTC".into(),
                bids: vec![[100.0, 1.0]],
                asks: vec![[101.0, 2.0]],
                source_ts_ns: 1,
                recv_ts_ns: 0,
                kernel_rx_ts_ns: 0,
                ws_send_ts_ns: 0,
            },
        );
        depth.lock().unwrap().insert(
            ("PHOENIX".into(), "SOL".into()),
            NormalizedDepth {
                venue: "PHOENIX".into(),
                source_name: "PHOENIX".into(),
                source_id: 2,
                symbol: "SOL".into(),
                bids: vec![[10.0, 1.0]],
                asks: vec![[11.0, 2.0]],
                source_ts_ns: 1,
                recv_ts_ns: 0,
                kernel_rx_ts_ns: 0,
                ws_send_ts_ns: 0,
            },
        );
        spawn(instruments, depth, books, history, health, filter, enabled).await
    }

    /// `product_ids==A,B` narrows the response to exactly the asked-for products — asserted as a
    /// set, not just a length, so a filter that happened to keep the right count of the wrong rows
    /// would still fail this.
    #[tokio::test]
    async fn best_bid_ask_product_ids_filter_returns_only_the_asked_for_products() {
        let base = spawn_two_derivable_products().await;
        let resp = reqwest::get(format!(
            "{base}/v1/best_bid_ask?product_ids=HYPERLIQUID:BTC"
        ))
        .await
        .unwrap();
        assert_eq!(resp.status(), 200);
        let body: Value = resp.json().await.unwrap();
        let pricebooks = body["pricebooks"].as_array().unwrap();
        let ids: Vec<&str> = pricebooks
            .iter()
            .map(|p| p["product_id"].as_str().unwrap())
            .collect();
        assert_eq!(
            ids,
            vec!["HYPERLIQUID:BTC"],
            "filtered request must return exactly the requested set: {body}"
        );
    }

    /// No `product_ids` at all keeps today's behaviour: every derivable product, unfiltered.
    #[tokio::test]
    async fn best_bid_ask_with_no_filter_returns_every_product() {
        let base = spawn_two_derivable_products().await;
        let resp = reqwest::get(format!("{base}/v1/best_bid_ask"))
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
        let body: Value = resp.json().await.unwrap();
        let pricebooks = body["pricebooks"].as_array().unwrap();
        let mut ids: Vec<&str> = pricebooks
            .iter()
            .map(|p| p["product_id"].as_str().unwrap())
            .collect();
        ids.sort_unstable();
        assert_eq!(
            ids,
            vec!["HYPERLIQUID:BTC", "PHOENIX:SOL"],
            "an unfiltered request must still return every product: {body}"
        );
    }

    /// An unknown id in `product_ids` behaves exactly like `/v1/products/{id}` on a miss —
    /// `product_not_found`, not a silently empty/partial list (a fourth convention this endpoint
    /// must not invent).
    #[tokio::test]
    async fn best_bid_ask_product_ids_unknown_id_404s_like_the_sibling_commands() {
        let base = spawn_two_derivable_products().await;
        let resp = reqwest::get(format!(
            "{base}/v1/best_bid_ask?product_ids=HYPERLIQUID:NOPE"
        ))
        .await
        .unwrap();
        assert_eq!(resp.status(), 404);
        let body: Value = resp.json().await.unwrap();
        assert_eq!(body["error"], "product_not_found");
        assert!(body["message"]
            .as_str()
            .unwrap()
            .contains("HYPERLIQUID:NOPE"));
    }

    /// A top-of-book quote for `inst`, carrying the identity `TobProcessor` stamps on one.
    fn tob_quote(
        inst: &NormalizedInstrument,
        bid: f64,
        ask: f64,
        recv_ts_ns: u64,
    ) -> NormalizedQuote {
        NormalizedQuote {
            venue: inst.venue.clone(),
            source_name: inst.source_name.clone(),
            source_id: inst.source_id,
            symbol: inst.symbol.clone(),
            bid,
            ask,
            bid_size: 1.0,
            ask_size: 2.0,
            bid_n: 0,
            ask_n: 0,
            source_ts_ns: 0,
            recv_ts_ns,
            kernel_rx_ts_ns: 0,
            ws_send_ts_ns: 0,
            venue_update_id: 0,
            wire: Default::default(),
            channel: inst.channel,
            instrument_id: inst.instrument_id,
            category: inst.category.clone(),
        }
    }

    /// The map the arbiter's send path writes `quotes` into, so a test reads the key it files under.
    fn quote_map_of(quotes: Vec<NormalizedQuote>) -> QuoteMap {
        let (tx, _rx) = tokio::sync::broadcast::channel(8);
        let mut arbiter = Arbiter::new(tx, 8);
        let map: QuoteMap = Arc::new(Mutex::new(HashMap::new()));
        arbiter.set_quote_map(map.clone());
        for q in quotes {
            arbiter.emit(
                FeedMessage::Quote(q),
                Transport::Edge(Ipv4Addr::LOCALHOST.into()),
                "test",
            );
        }
        map
    }

    async fn get_ok(url: String) -> Value {
        let resp = reqwest::get(&url).await.unwrap();
        assert_eq!(resp.status(), 200, "{url}");
        resp.json().await.unwrap()
    }

    /// Binance `BTCUSDT` and `ETHUSDT` (quoting no bid) on a top-of-book feed alone, and Kalshi
    /// `KXBTCPERP` (a bid-only book) and Hyperliquid `BTC` with a book and a quote at other prices.
    async fn spawn_quoted_products(quote_map: bool) -> String {
        let (instruments, depth, books, history, health, filter, enabled) = empty_state();
        let btc = inst_in("spot", 8, "BINANCE", "BTCUSDT", 0, 1, -2, -5);
        let eth = inst_in("spot", 8, "BINANCE", "ETHUSDT", 0, 2, -2, -4);
        let kalshi = inst_in("perps", 3, "KALSHI", "KXBTCPERP", 9, 1, -4, -2);
        let hl = inst(1, "HYPERLIQUID", "BTC", 0, 41, -2, -5);
        for i in [&btc, &eth, &kalshi, &hl] {
            let key = (
                crate::model::SourceKey::of(i),
                i.category.clone(),
                i.channel,
                i.instrument_id,
            );
            instruments.lock().unwrap().insert(key, i.clone());
        }
        let mut acc = BookAccumulator::new("KXBTCPERP".into());
        acc.apply(&book_batch(
            "KALSHI",
            "KXBTCPERP",
            9,
            1,
            vec![
                BookChange {
                    action: BookAction::Clear,
                    side: BookSide::Both,
                    price: 0.0,
                    size: 0.0,
                    order_id: 0,
                },
                level_update(BookSide::Bid, 0.61, 10.0),
            ],
            true,
        ));
        books
            .lock()
            .unwrap()
            .insert(("KALSHI".into(), "perps".into(), 9, 1), acc);
        depth.lock().unwrap().insert(
            ("HYPERLIQUID".into(), "BTC".into()),
            NormalizedDepth {
                venue: "HYPERLIQUID".into(),
                source_name: "HYPERLIQUID".into(),
                source_id: 1,
                symbol: "BTC".into(),
                bids: vec![[100.0, 1.0]],
                asks: vec![[101.0, 2.0]],
                source_ts_ns: 1,
                recv_ts_ns: 0,
                kernel_rx_ts_ns: 0,
                ws_send_ts_ns: 0,
            },
        );
        let map = quote_map.then(|| {
            quote_map_of(vec![
                tob_quote(&btc, 100.5, 100.6, 1_234),
                // The decoder zero-fills a side the publisher left out.
                NormalizedQuote {
                    bid_size: 0.0,
                    ..tob_quote(&eth, 0.0, 3.25, 5_678)
                },
                tob_quote(&kalshi, 0.5, 0.7, 1),
                tob_quote(&hl, 90.0, 110.0, 1),
            ])
        });
        spawn_with_quote_map(
            instruments,
            depth,
            books,
            history,
            health,
            filter,
            enabled,
            map,
        )
        .await
    }

    /// A product with a book answers from the book even with a quote held for it.
    #[tokio::test]
    async fn the_quote_map_answers_a_product_no_book_covers() {
        let base = spawn_quoted_products(true).await;

        let body = get_ok(format!("{base}/v1/products/BINANCE:BTCUSDT/ticker")).await;
        assert_eq!(body["best_bid"], "100.50", "{body}");
        assert_eq!(body["best_ask"], "100.60", "{body}");
        assert_eq!(body["origin"], "quote", "{body}");
        assert_eq!(body["as_of_ns"], "1234", "{body}");
        for (id, bid, ask) in [
            ("KALSHI:KXBTCPERP", json!("0.6100"), json!(null)),
            ("HYPERLIQUID:BTC", json!("100.00"), json!("101.00")),
        ] {
            let body = get_ok(format!("{base}/v1/products/{id}/ticker")).await;
            assert_eq!(body["best_bid"], bid, "{body}");
            assert_eq!(
                body["best_ask"], ask,
                "the quote never fills a side the book lacks: {body}"
            );
            assert_eq!(body["origin"], "book", "{body}");
            assert!(body.get("as_of_ns").is_none(), "{body}");
        }

        let body = get_ok(format!("{base}/v1/best_bid_ask")).await;
        let pricebooks = body["pricebooks"].as_array().unwrap();
        let entry = |id: &str| {
            pricebooks
                .iter()
                .find(|p| p["product_id"] == id)
                .unwrap_or_else(|| panic!("{id} missing: {body}"))
        };
        let btc = entry("BINANCE:BTCUSDT");
        assert_eq!(btc["bids"], json!([["100.50", "1.00000"]]), "{body}");
        assert_eq!(btc["asks"], json!([["100.60", "2.00000"]]), "{body}");
        assert_eq!(btc["origin"], "quote", "{body}");
        assert_eq!(btc["as_of_ns"], "1234", "{body}");
        let eth = entry("BINANCE:ETHUSDT");
        assert_eq!(
            eth["bids"],
            json!([]),
            "a zero-filled side is no level: {body}"
        );
        assert_eq!(eth["asks"], json!([["3.25", "2.0000"]]), "{body}");
        assert_eq!(eth["as_of_ns"], "5678", "{body}");
        for (id, bid) in [
            ("KALSHI:KXBTCPERP", "0.6100"),
            ("HYPERLIQUID:BTC", "100.00"),
        ] {
            assert_eq!(entry(id)["bids"][0][0], bid, "{body}");
            assert_eq!(entry(id)["origin"], "book", "{body}");
            assert!(entry(id).get("as_of_ns").is_none(), "{body}");
        }
        assert_eq!(entry("KALSHI:KXBTCPERP")["asks"], json!([]), "{body}");
    }

    /// With the map off, a book's answer gains only `origin`.
    #[tokio::test]
    async fn without_the_quote_map_a_top_of_book_only_product_has_no_bid_or_ask() {
        let base = spawn_quoted_products(false).await;

        let body = get_ok(format!("{base}/v1/products/BINANCE:BTCUSDT/ticker")).await;
        assert!(
            body["best_bid"].is_null() && body["best_ask"].is_null(),
            "{body}"
        );
        assert!(body.get("origin").is_none(), "{body}");
        assert!(body.get("as_of_ns").is_none(), "{body}");

        let body = get_ok(format!("{base}/v1/best_bid_ask")).await;
        let pricebooks = body["pricebooks"].as_array().unwrap();
        let mut ids: Vec<&str> = pricebooks
            .iter()
            .map(|p| p["product_id"].as_str().unwrap())
            .collect();
        ids.sort_unstable();
        assert_eq!(ids, ["HYPERLIQUID:BTC", "KALSHI:KXBTCPERP"], "{body}");
        for p in pricebooks {
            assert_eq!(p["origin"], "book", "{body}");
            assert!(p.get("as_of_ns").is_none(), "{body}");
        }
    }

    #[tokio::test]
    async fn best_bid_ask_product_ids_filter_covers_top_of_book_products() {
        let base = spawn_quoted_products(true).await;
        let body = get_ok(format!(
            "{base}/v1/best_bid_ask?product_ids=BINANCE:ETHUSDT,HYPERLIQUID:BTC"
        ))
        .await;
        let mut answered: Vec<(&str, &str)> = body["pricebooks"]
            .as_array()
            .unwrap()
            .iter()
            .map(|p| {
                (
                    p["product_id"].as_str().unwrap(),
                    p["origin"].as_str().unwrap(),
                )
            })
            .collect();
        answered.sort_unstable();
        assert_eq!(
            answered,
            [("BINANCE:ETHUSDT", "quote"), ("HYPERLIQUID:BTC", "book")],
            "{body}"
        );
    }

    /// Binance's two engines both list `BTCUSDT`.
    #[tokio::test]
    async fn an_ambiguous_symbol_is_refused_and_each_identity_answers_its_own_quote() {
        let (instruments, depth, books, history, health, filter, enabled) = empty_state();
        let perp = inst_in("usdsm", 6, "BINANCE", "BTCUSDT", 0, 1, -2, -3);
        let spot = inst_in("spot", 8, "BINANCE", "BTCUSDT", 0, 2, -2, -5);
        for i in [&perp, &spot] {
            let key = (
                crate::model::SourceKey::of(i),
                i.category.clone(),
                i.channel,
                i.instrument_id,
            );
            instruments.lock().unwrap().insert(key, i.clone());
        }
        let map = quote_map_of(vec![
            tob_quote(&perp, 100.1, 100.2, 6),
            tob_quote(&spot, 100.3, 100.4, 8),
        ]);
        let base = spawn_with_quote_map(
            instruments,
            depth,
            books,
            history,
            health,
            filter,
            enabled,
            Some(map),
        )
        .await;

        for path in [
            "products/BINANCE:BTCUSDT/ticker",
            "best_bid_ask?product_ids=BINANCE:BTCUSDT",
        ] {
            let resp = reqwest::get(format!("{base}/v1/{path}")).await.unwrap();
            assert_eq!(resp.status(), 409, "{path}");
            let body: Value = resp.json().await.unwrap();
            assert_eq!(body["error"], "ambiguous_product", "{path}: {body}");
        }
        for (suffix, bid, as_of_ns) in [("%230.1", "100.10", "6"), ("%230.2", "100.30", "8")] {
            let body = get_ok(format!("{base}/v1/products/BINANCE:BTCUSDT{suffix}/ticker")).await;
            assert_eq!(body["best_bid"], bid, "{body}");
            assert_eq!(body["origin"], "quote", "{body}");
            assert_eq!(body["as_of_ns"], as_of_ns, "{body}");
        }
    }

    #[tokio::test]
    async fn status_reports_venue_health_and_history_counters() {
        let (instruments, depth, books, history, health, filter, enabled) = empty_state();
        health.register(
            ("HYPERLIQUID", "perps", FeedKind::TopOfBook, 9001),
            None,
            |_| {},
        );
        {
            let mut store = history.lock().unwrap();
            let now = crate::model::now_ns() / 1_000_000_000;
            store.ingest(
                crate::history::Key {
                    source_id: 1,
                    category: "default".into(),
                    channel: 0,
                    instrument_id: 41,
                },
                Print {
                    ts_ns: (now - 1) * 1_000_000_000,
                    price: 100.0,
                    size: 1.0,
                },
            );
        }

        let base = spawn(instruments, depth, books, history, health, filter, enabled).await;
        let resp = reqwest::get(format!("{base}/v1/status")).await.unwrap();
        assert_eq!(resp.status(), 200);
        let body: Value = resp.json().await.unwrap();
        let venues = body["venues"].as_array().unwrap();
        let hl = venues
            .iter()
            .find(|v| v["venue"] == "HYPERLIQUID")
            .expect("Hyperliquid listed");
        assert_eq!(hl["status"], "online");
        let phoenix = venues
            .iter()
            .find(|v| v["venue"] == "PHOENIX")
            .expect("Phoenix listed");
        assert_eq!(phoenix["status"], "offline", "never registered up: {body}");
        assert_eq!(body["history"]["products_tracked"], 1);
        assert_eq!(body["history"]["window_seconds"], 3600);
    }

    /// `/v1/status`'s `registry` block must carry the *same* figures `ingest::feeds::registry_info`
    /// holds — not a recomputed guess — so this fetches the built-in document independently
    /// (`registry::load_built_in`) and compares against the response rather than hardcoding numbers
    /// that would silently drift alongside the fixture registry.
    #[tokio::test]
    async fn status_reports_the_resolved_feed_registry() {
        // Under this crate's test-build side door, `feeds()` installs the built-in document on
        // first read (see its docs) — call it so `registry_info()` is populated before we ask.
        let _ = feeds();
        let expected = crate::ingest::registry::load_built_in()
            .expect("the built-in feed registry document is valid")
            .info();

        let (instruments, depth, books, history, health, filter, enabled) = empty_state();
        let base = spawn(instruments, depth, books, history, health, filter, enabled).await;
        let resp = reqwest::get(format!("{base}/v1/status")).await.unwrap();
        assert_eq!(resp.status(), 200);
        let body: Value = resp.json().await.unwrap();
        let r = &body["registry"];
        assert_eq!(r["origin"], expected.origin);
        assert_eq!(r["version"], expected.version);
        assert_eq!(r["rows"], expected.rows);
        assert_eq!(r["receivers"], expected.receivers);
        let installed = crate::ingest::feeds::registry_info().expect("installed");
        assert_eq!(r["sha256"], installed.sha256);
        assert_eq!(r["sha256"], expected.sha256);
        assert_eq!(body["profile"], crate::profile::active().as_str());
    }

    /// The registry rung filters by `(venue, category)`, not by venue: on a made-up venue whose
    /// `single` category carries one kind and whose `mixed` sibling carries two, `single` resolves
    /// and `mixed` does not. A venue-wide filter would see three rows and two kinds and report
    /// `"unknown"` for both, which is exactly what this would then catch.
    #[test]
    fn registry_kind_filters_by_category_not_by_venue() {
        let row = |category, kind| Feed {
            venue: "V",
            category,
            code: "c",
            kind,
            group: std::net::Ipv4Addr::new(233, 84, 178, 99),
            publishers: &[],
            emit_trades: false,
            arbitration: crate::ingest::feeds::ArbitrationMode::Sticky,
            mirror_offset: None,
            shared_batch_id: false,
            source_id: None,
        };
        let rows = [
            row("single", FeedKind::MarketByPrice),
            row("mixed", FeedKind::TopOfBook),
            row("mixed", FeedKind::MarketByPrice),
        ];
        assert_eq!(registry_kind(&rows, "V", "single"), "market_by_price");
        assert_eq!(registry_kind(&rows, "V", "mixed"), "unknown");
        assert_eq!(registry_kind(&rows, "V", "absent"), "unknown");
        assert_eq!(registry_kind(&rows, "OTHER", "single"), "unknown");
    }

    /// Pins all four rungs of `feed_kind_for`'s derivation ladder against one snapshot: a
    /// `BookSnapshot` entry wins outright; failing that a `DepthSnapshot` entry; failing that, the
    /// registry rung filtered by `(venue, category)` — Binance's `usdsm` category carries exactly
    /// one `FEEDS` kind and resolves it; and `"unknown"` — never a guess — for Kalshi's `perps`
    /// and Phoenix's `perps` categories, which genuinely carry two (Top-of-Book +
    /// Market-by-Price) with no evidence yet for this exact identity. Whether that rung filters by
    /// `(venue, category)` rather than by venue is pinned by `registry_kind_filters_by_category_not_by_venue`
    /// instead: the production rows no longer hold a category whose kinds differ from its venue's,
    /// so no assertion here would notice a venue-wide filter.
    #[tokio::test]
    async fn feed_kind_ladder_prefers_book_then_depth_then_registry_then_unknown() {
        let (instruments, depth, books, history, health, filter, enabled) = empty_state();
        {
            let mut map = instruments.lock().unwrap();
            map.insert(
                ("KALSHI".into(), "perps".into(), 9u8, 1u32),
                inst_in("perps", 3, "KALSHI", "BOOKED", 9, 1, -4, -2),
            );
            map.insert(
                ("HYPERLIQUID".into(), "perps".into(), 0u8, 2u32),
                inst_in("perps", 1, "HYPERLIQUID", "DEPTHED", 0, 2, -2, -5),
            );
            map.insert(
                ("PHOENIX".into(), "perps".into(), 0u8, 3u32),
                inst_in("perps", 2, "PHOENIX", "PLAIN", 0, 3, -3, -4),
            );
            map.insert(
                ("KALSHI".into(), "perps".into(), 9u8, 4u32),
                inst_in("perps", 3, "KALSHI", "UNRESOLVED", 9, 4, -4, -2),
            );
            map.insert(
                ("BINANCE".into(), "usdsm".into(), 0u8, 5u32),
                inst_in("usdsm", 6, "BINANCE", "SINGLE_CATEGORY", 0, 5, -4, -2),
            );
        }
        books.lock().unwrap().insert(
            ("KALSHI".into(), "perps".into(), 9, 1),
            BookAccumulator::new("BOOKED".into()),
        );
        depth.lock().unwrap().insert(
            ("HYPERLIQUID".into(), "DEPTHED".into()),
            NormalizedDepth {
                venue: "HYPERLIQUID".into(),
                source_name: "HYPERLIQUID".into(),
                source_id: 1,
                symbol: "DEPTHED".into(),
                bids: Vec::new(),
                asks: Vec::new(),
                source_ts_ns: 0,
                recv_ts_ns: 0,
                kernel_rx_ts_ns: 0,
                ws_send_ts_ns: 0,
            },
        );

        let base = spawn(instruments, depth, books, history, health, filter, enabled).await;
        let resp = reqwest::get(format!("{base}/v1/products")).await.unwrap();
        let body: Value = resp.json().await.unwrap();
        let products = body["products"].as_array().unwrap().clone();
        let kind_of = |symbol: &str| -> String {
            products
                .iter()
                .find(|p| p["symbol"] == symbol)
                .unwrap_or_else(|| panic!("{symbol} missing from {products:?}"))["feed_kind"]
                .as_str()
                .unwrap()
                .to_string()
        };
        assert_eq!(
            kind_of("BOOKED"),
            "market_by_price",
            "a BookSnapshot entry wins outright"
        );
        assert_eq!(
            kind_of("DEPTHED"),
            "market_by_order",
            "a DepthSnapshot entry wins over the registry"
        );
        assert_eq!(
            kind_of("PLAIN"),
            "unknown",
            "Phoenix's perps category now carries two FEEDS kinds (Top-of-Book + Market-by-Price) — \
             a single-category venue is just as ambiguous as Kalshi's perps category"
        );
        assert_eq!(
            kind_of("UNRESOLVED"),
            "unknown",
            "Kalshi's perps category genuinely has two FEEDS kinds and no evidence yet for this \
             identity — never guess"
        );
        assert_eq!(
            kind_of("SINGLE_CATEGORY"),
            "top_of_book",
            "Binance's usdsm category has exactly one FEEDS kind, distinct from its spot category \
             under the same name"
        );
    }

    #[tokio::test]
    async fn unknown_endpoint_404s_with_a_remedy() {
        let (instruments, depth, books, history, health, filter, enabled) = empty_state();
        let base = spawn(instruments, depth, books, history, health, filter, enabled).await;
        let resp = reqwest::get(format!("{base}/v1/nope")).await.unwrap();
        assert_eq!(resp.status(), 404);
        let body: Value = resp.json().await.unwrap();
        assert_eq!(body["error"], "unknown_endpoint");
        assert!(
            body["remediation"]
                .as_str()
                .unwrap()
                .contains("/v1/products"),
            "{body}"
        );
    }

    #[tokio::test]
    async fn unknown_subresource_404s_with_a_remedy() {
        let (instruments, depth, books, history, health, filter, enabled) = empty_state();
        instruments.lock().unwrap().insert(
            ("HYPERLIQUID".into(), "default".into(), 0u8, 41u32),
            inst(1, "HYPERLIQUID", "BTC", 0, 41, -2, -5),
        );
        let base = spawn(instruments, depth, books, history, health, filter, enabled).await;
        let resp = reqwest::get(format!("{base}/v1/products/HYPERLIQUID:BTC/tikcer"))
            .await
            .unwrap();
        assert_eq!(resp.status(), 404);
        let body: Value = resp.json().await.unwrap();
        assert_eq!(body["error"], "unknown_subresource");
        assert!(
            body["remediation"].as_str().unwrap().contains("ticker"),
            "{body}"
        );
    }

    // -----------------------------------------------------------------------------------------
    // products::resolve pinning (Task 1 shipped it untested).
    // -----------------------------------------------------------------------------------------

    /// Two genuinely different markets sharing a truncated display symbol within one source — a
    /// direct-construction fixture for `resolve`'s matching logic in isolation from the ingest
    /// pipeline (the real-ingest counterpart, driven through the actual `MbpProcessor`, lives in
    /// `an_ambiguous_product_id_lists_its_candidates` below). `resolve` only ever reads the map's
    /// *values*, so this is a faithful fixture regardless of the identity key's structure.
    fn colliding_snapshot() -> InstrumentSnapshot {
        let mut map = crate::model::InstrumentCatalog::default();
        map.insert(
            ("KALSHI".into(), "default".into(), 2u8, 41u32),
            inst(3, "KALSHI", "KXBTCPERP", 2, 41, -4, -2),
        );
        map.insert(
            ("KALSHI".into(), "default".into(), 3u8, 99u32),
            inst(3, "KALSHI", "KXBTCPERP", 3, 99, -4, -2),
        );
        Arc::new(Mutex::new(map))
    }

    #[test]
    fn resolve_a_bare_id_returns_every_candidate_rendered_with_its_suffix() {
        let snap = colliding_snapshot();
        let parsed = products::parse("KALSHI:KXBTCPERP").unwrap();
        match products::resolve(&snap, &parsed) {
            Resolution::Ambiguous(mut candidates) => {
                candidates.sort();
                assert_eq!(
                    candidates,
                    vec![
                        "KALSHI:KXBTCPERP#2.41".to_string(),
                        "KALSHI:KXBTCPERP#3.99".to_string()
                    ]
                );
            }
            _ => panic!("a bare id matching two markets must be Ambiguous"),
        }
    }

    #[test]
    fn resolve_a_suffixed_id_narrows_to_exactly_one() {
        let snap = colliding_snapshot();
        let parsed = products::parse("KALSHI:KXBTCPERP#3.99").unwrap();
        match products::resolve(&snap, &parsed) {
            Resolution::One(p) => {
                assert_eq!(p.channel, 3);
                assert_eq!(p.instrument_id, 99);
            }
            _ => panic!("a suffixed id naming an existing market must resolve to exactly One"),
        }
    }

    /// A suffixed id naming a market that does not exist is Not Found — never a fallback to the
    /// bare-symbol match, which would silently serve the wrong market.
    #[test]
    fn resolve_a_suffixed_id_naming_a_nonexistent_market_is_not_found() {
        let snap = colliding_snapshot();
        let parsed = products::parse("KALSHI:KXBTCPERP#9.999").unwrap();
        assert!(
            matches!(products::resolve(&snap, &parsed), Resolution::None),
            "a nonexistent suffixed identity must never fall back to a bare-symbol match"
        );
    }

    // -----------------------------------------------------------------------------------------
    // /v1 is provably read-only (Task 5).
    // -----------------------------------------------------------------------------------------

    /// `/v1` never mutates: every non-GET method is refused before any routing happens. This is the
    /// guarantee that lets an agent hold a `/v1` URL safely — see `sinks::admin` for where mutation
    /// actually lives — so it is asserted directly against the real `handle`, not merely assumed
    /// from the guard's presence in `handle`'s source.
    #[test]
    fn the_query_surface_refuses_every_mutating_method() {
        let (instruments, depth, books, history, health, filter, enabled) = empty_state();
        let state = ApiState {
            instruments,
            product_catalog: Default::default(),
            depth,
            books,
            history,
            health,
            filter,
            enabled,
            arbiter: test_arbiter(),
            quote_map: None,
        };
        for method in ["POST", "PUT", "PATCH", "DELETE"] {
            let req = Request {
                method: method.to_string(),
                path: "/v1/products".to_string(),
                params: Vec::new(),
                content_length: 0,
                headers: Vec::new(),
            };
            let (status, _, _) = handle(&state, &req);
            assert_eq!(
                status, "405 Method Not Allowed",
                "{method} was not refused by /v1"
            );
        }
    }

    // -----------------------------------------------------------------------------------------
    // /v1/status: history, channels and process blocks (Task 6)
    // -----------------------------------------------------------------------------------------

    /// The real built-in row whose group `code` is `edge-kalshi-sports-mbp` — a genuinely derived,
    /// multi-channel row, matching `sinks::admin`'s and `ingest::channel_filter`'s own tests. Using
    /// the real row (rather than a hand-built one) is what lets a real `ChannelFilter::parse` spec
    /// actually narrow it. The helper is named for that code, not for the `category`, which is
    /// `events`: the code is the ledger's and does not change with the universe's name.
    fn sports_row() -> Feed {
        *feeds()
            .iter()
            .find(|f| f.code == "edge-kalshi-sports-mbp")
            .expect("the built-in registry has an events row")
    }

    /// A store below cap must report real occupancy, not a hardcoded shape: exactly one product,
    /// not at cap, no evictions, and a bucket count strictly between zero and the aggregate
    /// budget — the same assertions `history::Store::stats`'s own unit test makes, now checked
    /// through the wire envelope `status()` actually serves.
    #[tokio::test]
    async fn status_history_block_reports_real_occupancy_below_cap() {
        let (instruments, depth, books, history, health, filter, enabled) = empty_state();
        {
            let mut store = history.lock().unwrap();
            store.ingest(
                history::Key {
                    source_id: 1,
                    category: "default".into(),
                    channel: 0,
                    instrument_id: 41,
                },
                Print {
                    ts_ns: 1_000 * 1_000_000_000,
                    price: 10.0,
                    size: 1.0,
                },
            );
        }

        let base = spawn(instruments, depth, books, history, health, filter, enabled).await;
        let resp = reqwest::get(format!("{base}/v1/status")).await.unwrap();
        assert_eq!(resp.status(), 200);
        let body: Value = resp.json().await.unwrap();
        let h = &body["history"];
        assert_eq!(h["products"], 1, "{h}");
        assert_eq!(h["products_at_cap"], false, "{h}");
        assert_eq!(h["evicted"], 0, "{h}");
        assert_eq!(h["late_drops"], 0, "{h}");
        assert_eq!(h["window_seconds"], 3600, "{h}");
        let buckets = h["buckets"].as_u64().expect("buckets must be a number");
        let budget = h["bucket_budget"]
            .as_u64()
            .expect("bucket_budget must be a number");
        assert!(buckets > 0 && buckets < budget, "{h}");
        assert!(
            h["est_bytes"].as_u64().expect("est_bytes must be a number") > 0,
            "{h}"
        );
    }

    /// The signal an over-wide filter produces: products pinned at the cardinality cap with a
    /// rising eviction count — memory stays flat (the bucket budget holds it there), so this is
    /// invisible in RSS alone. `/v1/status` must surface it, not report a store that always reads
    /// comfortably below cap.
    #[tokio::test]
    async fn status_history_block_reports_products_at_cap_with_evictions() {
        let (instruments, depth, books, history, health, filter, enabled) = empty_state();
        {
            let mut store = history.lock().unwrap();
            for i in 0..(history::MAX_PRODUCTS + 50) {
                store.ingest(
                    history::Key {
                        source_id: 1,
                        category: "default".into(),
                        channel: 0,
                        instrument_id: i as u32,
                    },
                    Print {
                        ts_ns: (1_000 + i as u64) * 1_000_000_000,
                        price: 10.0,
                        size: 1.0,
                    },
                );
            }
        }

        let base = spawn(instruments, depth, books, history, health, filter, enabled).await;
        let resp = reqwest::get(format!("{base}/v1/status")).await.unwrap();
        assert_eq!(resp.status(), 200);
        let body: Value = resp.json().await.unwrap();
        let h = &body["history"];
        assert_eq!(h["products"], history::MAX_PRODUCTS as u64, "{h}");
        assert_eq!(h["products_at_cap"], true, "{h}");
        assert!(
            h["evicted"].as_u64().expect("evicted must be a number") > 0,
            "evictions were not counted: {h}"
        );
    }

    /// The `channels` block's whole point: an admitted-and-genuinely-bound channel, an
    /// admitted-but-never-registered one, and one the filter excludes outright, must read as three
    /// distinct states — not collapsed into "the filter admits it" the way Task 5's admin surface
    /// did before its `bound_publishers` field was renamed to `allowed`. "Bound" here is real
    /// receiver liveness (`SharedFeedHealth`), so an admitted channel with no registered receiver
    /// must read `bound: false`, exactly like an excluded one.
    #[tokio::test]
    async fn status_channels_block_distinguishes_admission_from_real_liveness() {
        let (instruments, depth, books, history, health, _filter, _enabled) = empty_state();
        let row = sports_row();
        // Admits channels 10 and 11 of the sports row's 31-channel published set; every other channel
        // (12 included) is excluded by the filter.
        let filter = Arc::new(Mutex::new(
            ChannelFilter::parse("edge-kalshi-sports-mbp=10,11").unwrap(),
        ));
        let enabled = vec![row];

        // Channel 10: admitted AND a receiver has genuinely registered up.
        let base_port_10 = row
            .publishers
            .iter()
            .find(|p| p.channel == Some(10))
            .expect("fixture sanity: the sports row carries channel 10")
            .base_port();
        health.register(
            (row.venue, row.category, row.kind, base_port_10),
            None,
            |_| {},
        );
        // Channel 11 is admitted but nothing ever registers for it — the "subscribed group, dead
        // or not-yet-bound receiver" case `ingest::health::TapeLiveness::Unregistered` exists for.
        // Channel 12 is excluded by the filter outright; nothing registers for it either.

        let source_id = *source_ids_of(row.venue)
            .first()
            .expect("fixture sanity: KALSHI resolves");
        let category = category_arc(row.category);
        {
            let mut store = history.lock().unwrap();
            store.ingest(
                history::Key {
                    source_id,
                    category: category.clone(),
                    channel: 10,
                    instrument_id: 1,
                },
                Print {
                    ts_ns: 1_000 * 1_000_000_000,
                    price: 1.0,
                    size: 1.0,
                },
            );
            store.ingest(
                history::Key {
                    source_id,
                    category,
                    channel: 10,
                    instrument_id: 2,
                },
                Print {
                    ts_ns: 1_000 * 1_000_000_000,
                    price: 2.0,
                    size: 1.0,
                },
            );
        }

        let base = spawn(instruments, depth, books, history, health, filter, enabled).await;
        let resp = reqwest::get(format!("{base}/v1/status")).await.unwrap();
        assert_eq!(resp.status(), 200);
        let body: Value = resp.json().await.unwrap();

        let rows = body["channels"]["rows"].as_array().unwrap();
        assert_eq!(rows.len(), 1, "one enabled row: {rows:?}");
        let row_json = &rows[0];
        assert_eq!(row_json["venue"], "KALSHI");
        assert_eq!(row_json["category"], "events");
        assert_eq!(row_json["code"], "edge-kalshi-sports-mbp");

        let channels = row_json["channels"].as_array().unwrap();
        let find = |id: u64| -> &Value {
            channels
                .iter()
                .find(|c| c["channel"] == id)
                .unwrap_or_else(|| panic!("channel {id} missing from {channels:?}"))
        };

        let c10 = find(10);
        assert_eq!(c10["allowed"], true, "{c10}");
        assert_eq!(
            c10["bound"], true,
            "a genuinely registered-up receiver must read bound: {c10}"
        );
        assert_eq!(c10["products"], 2, "{c10}");

        let c11 = find(11);
        assert_eq!(c11["allowed"], true, "{c11}");
        assert_eq!(
            c11["bound"], false,
            "admitted but never registered must not read bound: {c11}"
        );
        assert_eq!(c11["products"], 0, "{c11}");

        let c12 = find(12);
        assert_eq!(c12["allowed"], false, "{c12}");
        assert_eq!(c12["bound"], false, "{c12}");
        assert_eq!(c12["products"], 0, "{c12}");

        assert_eq!(
            row_json["excluded"], 29,
            "31-channel published set minus the 2 admitted: {row_json}"
        );
        assert_eq!(
            body["channels"]["excluded_by_filter"], 29,
            "the only enabled row, so the total equals the row's own count: {body}"
        );
    }

    /// The `process` block must read real numbers off the process collector, not omit them or
    /// fabricate a placeholder — and it must do so with no `--metrics-bind` involved at all (this
    /// test never touches `sinks::metrics`), which is the entire reason it reads the registry
    /// directly rather than scraping `/metrics`.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn status_process_block_reports_resident_memory_and_cpu() {
        let (instruments, depth, books, history, health, filter, enabled) = empty_state();
        let base = spawn(instruments, depth, books, history, health, filter, enabled).await;
        let resp = reqwest::get(format!("{base}/v1/status")).await.unwrap();
        assert_eq!(resp.status(), 200);
        let body: Value = resp.json().await.unwrap();
        let p = &body["process"];
        assert!(
            p["resident_memory_bytes"].as_f64().unwrap_or(0.0) > 0.0,
            "a running process must report positive resident memory: {p}"
        );
        // A bare `is_number()` type check passes even if `process_metric`'s `COUNTER` branch were
        // hardcoded to `Some(0.0)` — only the `GAUGE` branch above was ever revert-tested. By the time
        // this test runs the process has executed the harness plus every test ahead of it in this
        // binary, so its cumulative CPU time is a real, positive sample, not a granularity artifact.
        assert!(
            p["cpu_seconds_total"].as_f64().unwrap_or(0.0) > 0.0,
            "cpu time must be a real, nonzero sample, not omitted or hardcoded to zero: {p}"
        );
    }

    // -----------------------------------------------------------------------------------------
    // `channels` block: `label` and `symbol_prefixes`
    // -----------------------------------------------------------------------------------------

    /// One `derived`-shaped publisher for a test `Feed` row, carrying a channel id and (optionally)
    /// a display label — the server-side counterpart of what `ingest::registry::expand` produces
    /// from a document published set.
    fn channel_pub(base: u16, channel: u8, label: Option<&'static str>) -> FeedPublisher {
        FeedPublisher {
            ports: FeedPorts::ThreePort {
                mktdata: base,
                refdata: base + 10_000,
                snapshot: base + 20_000,
            },
            channel: Some(channel),
            label,
        }
    }

    /// Two engines under one name, each row declaring its Source ID: `/v1/status` lists one entry
    /// per engine, each with its own state, and a row declaring none keeps the name-level entry.
    #[test]
    fn venues_lists_engines_sharing_a_name_separately() {
        use crate::ingest::health::FeedHealth;
        const TOB: &[FeedPublisher] = &[FeedPublisher {
            ports: FeedPorts::TwoPort {
                mktdata: 30001,
                refdata: 30002,
            },
            channel: None,
            label: None,
        }];
        let engine = |category, source_id| Feed {
            venue: "BINANCE",
            category,
            code: "c",
            kind: FeedKind::TopOfBook,
            group: std::net::Ipv4Addr::new(233, 84, 178, 23),
            publishers: TOB,
            emit_trades: true,
            arbitration: crate::ingest::feeds::ArbitrationMode::Sticky,
            mirror_offset: None,
            shared_batch_id: false,
            source_id,
        };
        let rows = [
            engine("usdsm", Some(6)),
            engine("spot", Some(8)),
            Feed {
                venue: "HYPERLIQUID",
                ..engine("perps", None)
            },
        ];
        let health = FeedHealth::new();
        health.register(
            ("BINANCE", "usdsm", FeedKind::TopOfBook, 30001),
            Some(6),
            |_| {},
        );
        health.register(
            ("BINANCE", "spot", FeedKind::TopOfBook, 30001),
            Some(8),
            |_| {},
        );
        health.register(
            ("HYPERLIQUID", "perps", FeedKind::TopOfBook, 30001),
            None,
            |_| {},
        );
        health.set(
            ("BINANCE", "spot", FeedKind::TopOfBook, 30001),
            false,
            |_| {},
        );

        assert_eq!(
            venues_block(&rows, &health),
            vec![
                json!({"venue": "BINANCE", "status": "online", "source_id": 6}),
                json!({"venue": "BINANCE", "status": "offline", "source_id": 8}),
                json!({"venue": "HYPERLIQUID", "status": "online"}),
            ]
        );
    }

    /// A channel this row's publisher was given a `label` for must report it verbatim; a sibling
    /// channel with none must have the field **absent** (`get` returns `None`), not present as
    /// `null` — a client's `#[serde(default)]` only stays honest if the two states are visibly
    /// different on the wire.
    #[tokio::test]
    async fn channels_block_reports_a_label_only_when_the_registry_supplied_one() {
        let (instruments, depth, books, history, health, filter, _enabled) = empty_state();
        let publishers: Vec<FeedPublisher> = vec![
            channel_pub(39100, 10, Some("sports.nfl")),
            channel_pub(39101, 11, None),
        ];
        let row = Feed {
            venue: "KALSHI",
            category: "sports",
            code: "labeltest",
            kind: FeedKind::MarketByPrice,
            group: std::net::Ipv4Addr::new(233, 84, 178, 210),
            publishers: Box::leak(publishers.into_boxed_slice()),
            emit_trades: true,
            arbitration: ArbitrationMode::Sticky,
            mirror_offset: None,
            shared_batch_id: false,
            source_id: None,
        };
        let enabled = vec![row];

        let base = spawn(instruments, depth, books, history, health, filter, enabled).await;
        let resp = reqwest::get(format!("{base}/v1/status")).await.unwrap();
        assert_eq!(resp.status(), 200);
        let body: Value = resp.json().await.unwrap();
        let channels = body["channels"]["rows"][0]["channels"].as_array().unwrap();
        let find = |id: u64| -> &Value {
            channels
                .iter()
                .find(|c| c["channel"] == id)
                .unwrap_or_else(|| panic!("no channel {id} in {channels:?}"))
        };
        assert_eq!(find(10)["label"], "sports.nfl");
        assert!(
            find(11).get("label").is_none(),
            "an unlabelled channel must omit the field, not send null: {}",
            find(11)
        );
    }

    /// The grain `symbol_prefixes` must respect: two disjoint universes ("perps", "sports") sharing
    /// one channel id must each report only their **own** prefixes — never merged, and never the
    /// other's. Asserted by value (the exact prefix strings), not by count, since a count could not
    /// distinguish "scoped correctly" from "scoped to the wrong universe but the same size".
    #[tokio::test]
    async fn channels_block_symbol_prefixes_are_scoped_to_their_own_category() {
        let (instruments, depth, books, history, health, filter, _enabled) = empty_state();
        {
            let mut map = instruments.lock().unwrap();
            map.insert(
                ("KALSHI".into(), "perps".into(), 10u8, 1u32),
                inst_in(
                    "perps",
                    3,
                    "KALSHI",
                    "KXNFLGAME-26AUG09DETSF",
                    10,
                    1,
                    -4,
                    -2,
                ),
            );
            map.insert(
                ("KALSHI".into(), "perps".into(), 10u8, 2u32),
                inst_in(
                    "perps",
                    3,
                    "KALSHI",
                    "KXNFLSPREAD-26AUG09DETSF",
                    10,
                    2,
                    -4,
                    -2,
                ),
            );
            map.insert(
                ("KALSHI".into(), "sports".into(), 10u8, 1u32),
                inst_in("sports", 3, "KALSHI", "KXUFC-300", 10, 1, -4, -2),
            );
        }
        let perps_pub: Vec<FeedPublisher> = vec![channel_pub(39200, 10, None)];
        let sports_pub: Vec<FeedPublisher> = vec![channel_pub(39300, 10, None)];
        let perps_row = Feed {
            venue: "KALSHI",
            category: "perps",
            code: "prefixtest-perps",
            kind: FeedKind::MarketByPrice,
            group: std::net::Ipv4Addr::new(233, 84, 178, 211),
            publishers: Box::leak(perps_pub.into_boxed_slice()),
            emit_trades: true,
            arbitration: ArbitrationMode::Sticky,
            mirror_offset: None,
            shared_batch_id: false,
            source_id: None,
        };
        let sports_row = Feed {
            venue: "KALSHI",
            category: "sports",
            code: "prefixtest-sports",
            kind: FeedKind::MarketByPrice,
            group: std::net::Ipv4Addr::new(233, 84, 178, 212),
            publishers: Box::leak(sports_pub.into_boxed_slice()),
            emit_trades: true,
            arbitration: ArbitrationMode::Sticky,
            mirror_offset: None,
            shared_batch_id: false,
            source_id: None,
        };
        let enabled = vec![perps_row, sports_row];

        let base = spawn(instruments, depth, books, history, health, filter, enabled).await;
        let resp = reqwest::get(format!("{base}/v1/status")).await.unwrap();
        assert_eq!(resp.status(), 200);
        let body: Value = resp.json().await.unwrap();
        let rows = body["channels"]["rows"].as_array().unwrap();
        let channel_of = |category: &str| -> &Value {
            let row = rows
                .iter()
                .find(|r| r["category"] == category)
                .unwrap_or_else(|| panic!("no {category} row in {rows:?}"));
            row["channels"]
                .as_array()
                .unwrap()
                .iter()
                .find(|c| c["channel"] == 10)
                .unwrap_or_else(|| panic!("no channel 10 in {row}"))
        };

        let perps = channel_of("perps")["symbol_prefixes"].clone();
        assert_eq!(
            perps,
            json!(["KXNFLGAME", "KXNFLSPREAD"]),
            "perps channel 10 must list only perps prefixes: {perps}"
        );
        let sports = channel_of("sports")["symbol_prefixes"].clone();
        assert_eq!(
            sports,
            json!(["KXUFC"]),
            "sports channel 10 must list only its own prefix, never perps': {sports}"
        );
    }

    /// **The bug this replaced.** Alphabetical order and frequency order genuinely disagree here:
    /// `ZZZDOMINANT` carries by far the most instruments (50) but sorts alphabetically *last*,
    /// past the 8-slot cap, while eight incidental one-instrument prefixes (`A0`..`A7`) sort
    /// first. The old alphabetical-then-cap implementation would report `A0`..`A7` and never
    /// mention `ZZZDOMINANT` at all — exactly the live-host failure this fix exists for (a
    /// channel's dominant prefix silently unreported because it sorts past the cap). Ranked by
    /// frequency, `ZZZDOMINANT` must lead, and the ties among the eight singletons resolve
    /// alphabetically so the remaining slots are deterministic. Asserted on the exact resulting
    /// order by value — a fixture where the most common prefix also sorted first could not fail
    /// against the old implementation, which is the whole bug.
    #[tokio::test]
    async fn channels_block_symbol_prefixes_are_ranked_by_frequency_not_alphabetically() {
        let (instruments, depth, books, history, health, filter, _enabled) = empty_state();
        {
            let mut map = instruments.lock().unwrap();
            // The dominant prefix: 50 instruments, sorts alphabetically last.
            for i in 0..50u32 {
                map.insert(
                    ("KALSHI".into(), "perps".into(), 20u8, i),
                    inst_in(
                        "perps",
                        3,
                        "KALSHI",
                        &format!("ZZZDOMINANT-{i}"),
                        20,
                        i,
                        -4,
                        -2,
                    ),
                );
            }
            // Eight incidental prefixes, one instrument each, all sorting alphabetically before
            // the dominant one.
            for i in 0..8u32 {
                map.insert(
                    ("KALSHI".into(), "perps".into(), 20u8, 100 + i),
                    inst_in(
                        "perps",
                        3,
                        "KALSHI",
                        &format!("A{i}-X"),
                        20,
                        100 + i,
                        -4,
                        -2,
                    ),
                );
            }
        }
        let publishers: Vec<FeedPublisher> = vec![channel_pub(39400, 20, None)];
        let row = Feed {
            venue: "KALSHI",
            category: "perps",
            code: "freqtest",
            kind: FeedKind::MarketByPrice,
            group: std::net::Ipv4Addr::new(233, 84, 178, 213),
            publishers: Box::leak(publishers.into_boxed_slice()),
            emit_trades: true,
            arbitration: ArbitrationMode::Sticky,
            mirror_offset: None,
            shared_batch_id: false,
            source_id: None,
        };
        let enabled = vec![row];

        let base = spawn(instruments, depth, books, history, health, filter, enabled).await;
        let resp = reqwest::get(format!("{base}/v1/status")).await.unwrap();
        assert_eq!(resp.status(), 200);
        let body: Value = resp.json().await.unwrap();
        let channel = &body["channels"]["rows"][0]["channels"][0];

        let sent: Vec<String> = channel["symbol_prefixes"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_str().unwrap().to_string())
            .collect();
        assert_eq!(
            sent,
            vec!["ZZZDOMINANT", "A0", "A1", "A2", "A3", "A4", "A5", "A6"],
            "the dominant prefix must lead, and the equal-count ties must break alphabetically: \
             {channel}"
        );

        // The distinct count (9), never the instrument count (58 = 50 + 8) and never the sent
        // list's length (8) — this must exceed the sent list precisely because one prefix (A7)
        // was capped out.
        assert_eq!(
            channel["symbol_prefixes_total"], 9,
            "total must be the distinct prefix count, not instruments or the sent length: {channel}"
        );
        assert!(
            channel["symbol_prefixes_total"].as_u64().unwrap() > sent.len() as u64,
            "the total must exceed the sent list once it was capped: {channel}"
        );
    }

    /// A channel at or under the cap still reports `symbol_prefixes_total` (reported
    /// unconditionally, per the field's docs) — and here it equals the sent list's own length,
    /// since nothing was capped away.
    #[tokio::test]
    async fn channels_block_symbol_prefixes_total_matches_the_sent_list_when_not_capped() {
        let (instruments, depth, books, history, health, filter, _enabled) = empty_state();
        {
            let mut map = instruments.lock().unwrap();
            for i in 0..3u32 {
                map.insert(
                    ("KALSHI".into(), "perps".into(), 21u8, i),
                    inst_in("perps", 3, "KALSHI", &format!("Q{i}-X"), 21, i, -4, -2),
                );
            }
        }
        let publishers: Vec<FeedPublisher> = vec![channel_pub(39401, 21, None)];
        let row = Feed {
            venue: "KALSHI",
            category: "perps",
            code: "notcappedtest",
            kind: FeedKind::MarketByPrice,
            group: std::net::Ipv4Addr::new(233, 84, 178, 214),
            publishers: Box::leak(publishers.into_boxed_slice()),
            emit_trades: true,
            arbitration: ArbitrationMode::Sticky,
            mirror_offset: None,
            shared_batch_id: false,
            source_id: None,
        };
        let enabled = vec![row];

        let base = spawn(instruments, depth, books, history, health, filter, enabled).await;
        let resp = reqwest::get(format!("{base}/v1/status")).await.unwrap();
        assert_eq!(resp.status(), 200);
        let body: Value = resp.json().await.unwrap();
        let channel = &body["channels"]["rows"][0]["channels"][0];

        assert_eq!(
            channel["symbol_prefixes"].as_array().unwrap().len(),
            3,
            "{channel}"
        );
        assert_eq!(channel["symbol_prefixes_total"], 3, "{channel}");
    }

    /// `channels_block` must compute `channel_symbol_prefixes` (which locks `instruments`) *before*
    /// taking `history`'s lock. Locking `history` first and walking the catalog while still holding
    /// it (the bug) blocks the history writer — which appends under that same lock — for as long as
    /// the walk takes, punching a hole in the rolling window `/v1` serves.
    ///
    /// Proven with a forced, deterministic block rather than timing: this thread holds
    /// `instruments` for the whole test, so a worker thread running `channels_block` gets stuck
    /// trying to acquire it from inside `channel_symbol_prefixes`. If `channels_block` locked
    /// `history` *before* that call (the bug), the worker would still be holding `history` while
    /// stuck — so `history.try_lock()` from here would fail at some point in the window below.
    /// With the fix, the worker never reaches `history` at all until it has gotten past
    /// `instruments`, which never happens until this thread releases it — so `history` must stay
    /// obtainable for the entire window, not just eventually.
    #[test]
    fn channels_block_computes_prefixes_before_locking_history() {
        let (instruments, depth, books, history, health, filter, enabled) = empty_state();
        let state = Arc::new(ApiState {
            instruments: instruments.clone(),
            product_catalog: Default::default(),
            depth,
            books,
            history: history.clone(),
            health,
            filter,
            enabled,
            arbiter: test_arbiter(),
            quote_map: None,
        });

        let instruments_guard = instruments.lock().unwrap();

        let worker_state = state.clone();
        let worker = std::thread::spawn(move || {
            channels_block(&worker_state);
        });

        // A generous window: long enough that the worker is certain to have been scheduled and to
        // have made (and be stuck on) its lock calls regardless of system load, however many times
        // it takes to observe. Every single iteration must find `history` free.
        for _ in 0..2_000 {
            assert!(
                history.try_lock().is_ok(),
                "history was held while channels_block was blocked acquiring instruments — it \
                 must compute channel_symbol_prefixes first"
            );
            std::thread::sleep(std::time::Duration::from_micros(100));
        }

        drop(instruments_guard);
        worker.join().unwrap();
    }

    /// `/v1/race` per the agreed shape: venues sorted, symbols in configured order, a trades-only
    /// venue carrying no `quotes`, and a status for each symbol read off the edge catalog.
    #[test]
    fn race_reports_each_input_by_venue_then_symbol() {
        use crate::ingest::race::{Kind, SubState};
        let (instruments, depth, books, history, health, filter, enabled) = empty_state();
        instruments.lock().unwrap().insert(
            ("HYPERLIQUID".into(), "default".into(), 0u8, 41u32),
            inst(1, "HYPERLIQUID", "BTC", 0, 41, -2, -5),
        );
        instruments.lock().unwrap().insert(
            (
                crate::model::SourceKey::from_id(7),
                "default".into(),
                0u8,
                42u32,
            ),
            inst(7, "HYPERLIQUID", "xyz:CL", 0, 42, -2, -5),
        );
        for (source_id, instrument_id) in [(7, 43u32), (11, 44)] {
            instruments.lock().unwrap().insert(
                (
                    crate::model::SourceKey::new(source_id, "HYPERLIQUID".into()),
                    "default".into(),
                    0u8,
                    instrument_id,
                ),
                inst(
                    source_id,
                    "HYPERLIQUID",
                    "xyz:DUP",
                    0,
                    instrument_id,
                    -2,
                    -5,
                ),
            );
        }
        let arbiter = test_arbiter();
        {
            let mut a = crate::ingest::arbiter::lock(&arbiter);
            let board = a.race_board();
            board.register(2, "PHOENIX", [("SOL", Kind::Trades)]);
            board.register(
                1,
                "HYPERLIQUID",
                ["BTC", "ETH", "NOPE", "xyz:CL", "xyz:DUP"]
                    .into_iter()
                    .flat_map(|s| Kind::ALL.map(|k| (s, k))),
            );
            board.set_up(1, true);
            board.count_reconnect(1);
            for (symbol, state) in [
                ("BTC", SubState::Live),
                ("ETH", SubState::Acked),
                ("NOPE", SubState::Refused),
                ("xyz:CL", SubState::Live),
                ("xyz:DUP", SubState::Live),
            ] {
                for kind in Kind::ALL {
                    board.set_state(1, symbol, kind, state);
                }
            }
        }
        let state = ApiState {
            instruments,
            product_catalog: Default::default(),
            depth,
            books,
            history,
            health,
            filter,
            enabled,
            arbiter,
            quote_map: None,
        };
        let (status, _, body) = race(&state);
        assert_eq!(status, "200 OK");
        let v: Value = serde_json::from_slice(&body).unwrap();
        assert!(v["since_ns"].as_u64().is_some_and(|ns| ns > 0));
        let venues = v["venues"].as_array().unwrap();
        assert_eq!(venues[0]["venue"], "HYPERLIQUID");
        assert_eq!(
            venues[0]["public_input"],
            json!({ "up": true, "reconnects": 1 })
        );
        let statuses: Vec<(&str, &str)> = venues[0]["symbols"]
            .as_array()
            .unwrap()
            .iter()
            .map(|s| (s["symbol"].as_str().unwrap(), s["status"].as_str().unwrap()))
            .collect();
        // ETH: confirmed, while the edge defines the venue's BTC but not it. xyz:CL: defined under
        // the builder DEX's Source ID 7, which the venue's name carries too. xyz:DUP: under two other
        // IDs, which the backstop drops as ambiguous.
        assert_eq!(
            statuses,
            [
                ("BTC", "racing"),
                ("ETH", "no_edge"),
                ("NOPE", "refused"),
                ("xyz:CL", "racing"),
                ("xyz:DUP", "no_edge")
            ]
        );
        assert_eq!(
            venues[0]["quotes"],
            json!({
                "won": { "edge": 0, "public": 0 },
                "lead_ns": {
                    "edge": { "p50": null, "p99": null },
                    "public": { "p50": null, "p99": null },
                },
            })
        );
        assert_eq!(venues[0]["symbols"][0]["trades"], venues[0]["trades"]);

        assert_eq!(venues[1]["venue"], "PHOENIX");
        assert!(venues[1].get("quotes").is_none());
        assert!(venues[1]["symbols"][0].get("quotes").is_none());
        assert_eq!(venues[1]["symbols"][0]["status"], "pending");
        assert_eq!(venues[1]["public_input"]["up"], false);
    }

    /// No public input, no venues.
    #[test]
    fn race_is_empty_with_no_public_input() {
        let (instruments, depth, books, history, health, filter, enabled) = empty_state();
        let state = ApiState {
            instruments,
            product_catalog: Default::default(),
            depth,
            books,
            history,
            health,
            filter,
            enabled,
            arbiter: test_arbiter(),
            quote_map: None,
        };
        let v: Value = serde_json::from_slice(&race(&state).2).unwrap();
        assert_eq!(v["venues"], json!([]));
    }
}
