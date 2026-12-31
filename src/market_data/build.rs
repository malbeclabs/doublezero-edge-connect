//! The snapshot builder: copies the ingest stores at a bounded rate, assembles a
//! [`MarketDataSnapshot`] off every lock, and publishes it through a [`SnapshotCell`].
//!
//! **Each store's lock is taken once per build, alone, only to copy** ([`copy_stores`]). The
//! catalog, the quote map, the book replay and the `depth` replay are each locks the arbiter takes
//! on its send path, so a hold here is time a receiver can wait; holding two together would add
//! them up and order them against the ingest path's own acquisitions. Everything else, the
//! choosing, merging and indexing, runs in [`assemble`] on plain copies.
//!
//! **Only clean symbols are served.** [`assemble`] keeps a catalog entry only when its
//! `symbol_verdict` is `Clean`, before anything groups by symbol, so an entry the market-data
//! surface will not name cannot make a clean one ambiguous either.
//!
//! **Only listed instruments are served.** The catalog only inserts and its definitions are
//! unauthenticated, so an entry is served, counted toward ambiguity and judged for a
//! market-by-price channel's warmth only while a listing instance of its channel lists it (see
//! [`assemble`] and the `CLAUDE.md` note on it).
//!
//! `main` starts it when `--market-data-bind` is set. Each build records its duration, its
//! longest hold per store, its entry count, each channel's warmth, each venue's ambiguous symbols
//! and any `EndOfSession` seen since the last build.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet},
    path::PathBuf,
    sync::{Arc, Mutex, RwLock},
    thread::JoinHandle,
    time::{Duration, Instant, SystemTime},
};

use tracing::{debug, info, warn};

use crate::{
    ingest::{
        channel_filter::ChannelFilter,
        channel_state::{CellView, ChannelBoard, HostLink, InstanceKey, LinkView},
        feeds::{Feed, FeedKind, FeedPublisher},
        health::{ReceiverKey, SharedFeedHealth, TapeLiveness},
        quote_map::{
            mbo_candidate, mbp_candidate, tob_candidate, Bbo, Candidates, LatestValues, QuoteSource,
        },
    },
    market_data::{
        allowlist::{self, Allowlist, FeedStatus},
        ready::{CodeState, Readiness, ReadinessConfig},
        selfdesc,
        snapshot::{
            ChannelId, ChannelState, ColdEntry, ExpectedCode, HostState, InstrumentEntry, Lookup,
            MarketDataSnapshot, Retired, SnapshotParts, VenueParts,
        },
    },
    metrics::metrics,
    model::{
        lock, now_ns, BookKey, BookSnapshot, DepthSnapshot, InstrumentSnapshot,
        NormalizedInstrument, QuoteMap, SourceKey,
    },
};

/// Where the latest snapshot lives. Written only by the builder; a reader clones the `Arc` and
/// drops the lock at once, so a request never waits on a build.
#[derive(Debug)]
pub struct SnapshotCell(RwLock<Arc<MarketDataSnapshot>>);

impl SnapshotCell {
    pub fn new(snapshot: MarketDataSnapshot) -> Self {
        Self(RwLock::new(Arc::new(snapshot)))
    }

    pub fn load(&self) -> Arc<MarketDataSnapshot> {
        self.0.read().unwrap_or_else(|e| e.into_inner()).clone()
    }

    pub fn store(&self, snapshot: MarketDataSnapshot) {
        let next = Arc::new(snapshot);
        let previous = std::mem::replace(
            &mut *self.0.write().unwrap_or_else(|e| e.into_inner()),
            next,
        );
        // Dropped after the lock: freeing a whole catalog must not hold up readers.
        drop(previous);
    }
}

/// A handle on the latest snapshot. Cheap to clone. The builder thread stops once every reader
/// has been dropped.
#[derive(Debug, Clone)]
pub struct SnapshotReader(Arc<SnapshotCell>);

impl SnapshotReader {
    /// A reader over one snapshot that no builder updates.
    pub fn fixed(snapshot: MarketDataSnapshot) -> Self {
        Self(Arc::new(SnapshotCell::new(snapshot)))
    }

    pub fn load(&self) -> Arc<MarketDataSnapshot> {
        self.0.load()
    }
}

/// Every store the builder reads, as `main` shares them with ingest.
#[derive(Clone)]
pub struct Stores {
    /// The loaded registry rows, to map allowlisted codes to rows and publishers.
    pub registry: &'static [Feed],
    pub instruments: InstrumentSnapshot,
    /// `None` when `--quote-map` is off: top-of-book quotes then never answer.
    pub quote_map: Option<QuoteMap>,
    pub books: BookSnapshot,
    pub depth: DepthSnapshot,
    pub health: SharedFeedHealth,
    pub board: ChannelBoard,
    pub host_link: HostLink,
    /// A derived row's channels the filter excludes are never bound, so they are never waited for.
    pub channel_filter: Arc<Mutex<ChannelFilter>>,
    /// The tunnel interface (`--iface`): a name, or an IPv4 address, which always counts as up.
    pub iface: String,
}

/// A market's book, as the builder needs it.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct BookCopy {
    /// [`mbp_candidate`]: a whole price book's top.
    pub bbo: Option<Bbo>,
    pub source_ts_ns: u64,
    pub baselined: bool,
}

/// What one build copied, each store under its own lock.
#[derive(Debug, Clone)]
pub struct Copied {
    pub registry: &'static [Feed],
    /// Catalog entries of allowlisted registry `(venue, category)`s, any symbol verdict.
    pub instruments: Vec<NormalizedInstrument>,
    /// How many catalog entries, allowlisted or not, share each `(source_id, symbol)`: the grain
    /// `depth` is keyed on, so more than one means `depth` cannot say whose book it holds.
    pub depth_names: HashMap<(u16, Arc<str>), u32>,
    pub quotes: HashMap<BookKey, LatestValues>,
    pub books: HashMap<BookKey, BookCopy>,
    /// `depth`'s top per `(source, symbol)`, with its venue time.
    pub depth: HashMap<(SourceKey, Arc<str>), (Bbo, u64)>,
    pub instances: Vec<(InstanceKey, CellView)>,
    pub liveness: HashMap<ReceiverKey, TapeLiveness>,
    pub link: LinkView,
    pub filter: ChannelFilter,
    pub iface_up: bool,
    /// How long each store's lock was held.
    pub holds: Vec<(&'static str, Duration)>,
}

/// Run `f` under `m`'s lock and record how long it was held (not how long it took to get).
fn held<T, R>(
    m: &Mutex<T>,
    store: &'static str,
    holds: &mut Vec<(&'static str, Duration)>,
    f: impl FnOnce(&T) -> R,
) -> R {
    let guard = lock(m);
    let started = Instant::now();
    let out = f(&guard);
    holds.push((store, started.elapsed()));
    out
}

/// Copy what the next snapshot needs from every store, taking each lock once and alone.
pub fn copy_stores(s: &Stores, allow: &Allowlist) -> Copied {
    let mut holds = Vec::new();
    // Every entry's `(source_id, symbol)` is copied as it stands and counted after the lock drops.
    let mut all_names = Vec::new();
    let instruments: Vec<NormalizedInstrument> =
        held(&s.instruments, "instruments", &mut holds, |m| {
            all_names.reserve(m.len());
            m.values()
                .inspect(|i| all_names.push((i.source_id, i.symbol.clone())))
                .filter(|i| allow.serves(&i.venue, &i.category).is_some())
                .cloned()
                .collect()
        });
    let mut depth_names: HashMap<(u16, Arc<str>), u32> = HashMap::with_capacity(all_names.len());
    for n in all_names {
        *depth_names.entry(n).or_default() += 1;
    }
    let quotes = match &s.quote_map {
        Some(map) => held(map, "quote_map", &mut holds, |m| m.clone()),
        None => HashMap::new(),
    };
    // Every book of an allowlisted scope, by a walk of the map rather than one lookup per entry.
    let books = held(&s.books, "books", &mut holds, |m| {
        m.iter()
            .filter(|(k, _)| allow.serves(k.0.name(), &k.1).is_some())
            .map(|(k, acc)| {
                let copy = BookCopy {
                    bbo: mbp_candidate(acc),
                    source_ts_ns: acc.source_ts_ns(),
                    baselined: acc.baselined(),
                };
                (k.clone(), copy)
            })
            .collect()
    });
    let names: HashSet<(SourceKey, Arc<str>)> = instruments
        .iter()
        .map(|i| (SourceKey::of(i), i.symbol.clone()))
        .collect();
    // `depth` holds only market-by-order symbols, so walking it beats a lookup per entry.
    let depth = held(&s.depth, "depth", &mut holds, |m| {
        m.iter()
            .filter(|(n, _)| names.contains(*n))
            .filter_map(|(n, d)| Some((n.clone(), (mbo_candidate(d, false)?, d.source_ts_ns))))
            .collect()
    });
    let filter = held(
        &s.channel_filter,
        "channel_filter",
        &mut holds,
        Clone::clone,
    );

    let timed = Instant::now();
    let instances = s.board.views();
    holds.push(("board", timed.elapsed()));
    let timed = Instant::now();
    let mut liveness = HashMap::new();
    for row in s.registry.iter().filter(|r| served_code(allow, r.code)) {
        for p in row.publishers {
            let key: ReceiverKey = (row.venue, row.category, row.kind, p.base_port());
            liveness.insert(key, s.health.liveness(&key));
        }
    }
    holds.push(("health", timed.elapsed()));
    let link = s.host_link.load();

    Copied {
        registry: s.registry,
        instruments,
        depth_names,
        quotes,
        books,
        depth,
        instances,
        liveness,
        link,
        filter,
        iface_up: iface_has_ipv4(&s.iface),
        holds,
    }
}

/// Whether `iface` has an IPv4 address now. Asked every build, so it reads the interface table
/// rather than running `ip` the way the receiver's start-up wait does. An IPv4 literal is taken as
/// given, as `--iface` allows.
fn iface_has_ipv4(iface: &str) -> bool {
    if iface.parse::<std::net::Ipv4Addr>().is_ok() {
        return true;
    }
    #[cfg(unix)]
    {
        nix::ifaddrs::getifaddrs().is_ok_and(|mut addrs| {
            addrs.any(|a| {
                a.interface_name == iface
                    && a.address
                        .as_ref()
                        .and_then(|s| s.as_sockaddr_in())
                        .is_some()
            })
        })
    }
    #[cfg(not(unix))]
    {
        crate::ingest::receiver::try_resolve_interface_ip(iface).is_some()
    }
}

fn key_of(i: &NormalizedInstrument) -> BookKey {
    (
        SourceKey::of(i),
        i.category.clone(),
        i.channel,
        i.instrument_id,
    )
}

fn served_code(allow: &Allowlist, code: &str) -> bool {
    allow.by_code(code).is_some_and(|f| !f.status.is_retired())
}

/// One listing instance's completed list.
type Listed = Arc<HashSet<u32>>;

/// What the builder keeps between builds.
#[derive(Debug)]
pub struct BuildState {
    pub readiness: Readiness,
    /// When each channel's current live run began and the newest heartbeat it has seen, keyed
    /// `(code, kind, channel)`.
    live_since: HashMap<(Arc<str>, FeedKind, u8), (u64, u64)>,
    /// The newest `EndOfSession` each channel had shown, same key, so each new one counts once.
    ended_at: HashMap<(Arc<str>, FeedKind, u8), u64>,
    seq: u64,
    /// The `GET /` body, rendered when the allowlist loads.
    index: Arc<[u8]>,
}

impl BuildState {
    pub fn new(readiness: Readiness, index: Arc<[u8]>) -> Self {
        Self {
            readiness,
            live_since: HashMap::new(),
            ended_at: HashMap::new(),
            seq: 0,
            index,
        }
    }
}

/// Build the next snapshot's parts from one copy. Takes no lock.
pub fn assemble(c: Copied, allow: &Allowlist, st: &mut BuildState, now_ns: u64) -> SnapshotParts {
    let mut channels: Vec<ChannelState> = Vec::new();
    // The channels carrying each catalog `(registry venue, category, channel)`, so an entry finds
    // its own without scanning them all.
    let mut carriers: HashMap<(&str, &str, u8), Vec<ChannelId>> = HashMap::new();
    // The clean catalog entries of each `(registry venue, category, channel)`, for judging a
    // market-by-price channel's books over what it lists.
    let mut on_channel: HashMap<(&str, &str, u8), Vec<&NormalizedInstrument>> = HashMap::new();
    for i in c.instruments.iter().filter(|i| i.symbol_verdict.is_clean()) {
        on_channel
            .entry((&*i.venue, &*i.category, i.channel))
            .or_default()
            .push(i);
    }
    // What each `(registry venue, category, channel)` lists: the completed lists of its listing
    // instances, over every row carrying it. Absent until one completes.
    let mut listed_by: HashMap<(&str, &str, u8), Vec<Listed>> = HashMap::new();
    let mut codes: Vec<CodeState> = Vec::new();
    let mut venues: BTreeMap<Arc<str>, Vec<ExpectedCode>> = BTreeMap::new();
    let mut runs = HashMap::new();

    for f in allow.feeds.iter().filter(|f| !f.status.is_retired()) {
        let mut code = CodeState {
            code: f.code.clone(),
            receiver: TapeLiveness::Unregistered,
            channels: Vec::new(),
            expected: Vec::new(),
        };
        for row in c.registry.iter().filter(|r| *r.code == *f.code) {
            let canon = |ch: u8| match row.mirror_offset {
                Some(o) if ch >= o => ch - o,
                _ => ch,
            };
            let publishers = c.filter.publishers_for(row);
            let live = |p: &FeedPublisher| {
                let key = (row.venue, row.category, row.kind, p.base_port());
                c.liveness
                    .get(&key)
                    .copied()
                    .unwrap_or(TapeLiveness::Unregistered)
            };
            for p in &publishers {
                code.receiver = merge(code.receiver, live(p));
            }
            let expected: BTreeSet<u8> = publishers
                .iter()
                .filter_map(|p| p.channel.map(canon))
                .collect();
            code.expected.extend(&expected);
            let derived = row.publishers.iter().any(|p| p.channel.is_some());
            let threshold_ns = u64::from(f.threshold_ms) * 1_000_000;
            let cell_live = |v: &CellView| {
                v.live_at_ns != 0 && now_ns.saturating_sub(v.live_at_ns) <= threshold_ns
            };
            let mut seen: BTreeMap<u8, Vec<CellView>> = BTreeMap::new();
            for (k, v) in &c.instances {
                if *k.venue == *row.venue
                    && *k.category == *row.category
                    && k.kind == row.kind
                    && c.filter.admits(row.code, k.channel)
                    // A derived row publishes exactly its listed channels; any other id is
                    // traffic no publisher of the row sends.
                    && (!derived || expected.contains(&k.channel))
                {
                    seen.entry(k.channel).or_default().push(v.clone());
                }
            }
            let row_live = seen.values().flatten().any(cell_live);
            // The instances a channel serves from: the live ones; with none live, the most
            // recently live one that holds a list, so a silent channel keeps serving its last
            // values as stale. On a flat row that fallback holds only while the whole row is
            // silent: a channel that goes quiet while its siblings stream is one no publisher sends
            // any more, or one a forged datagram named once, and either way must not stand.
            let listing_of = |cells: &[CellView]| -> Vec<CellView> {
                let live: Vec<CellView> = cells.iter().filter(|v| cell_live(v)).cloned().collect();
                if !live.is_empty() || (!derived && row_live) {
                    return live;
                }
                cells
                    .iter()
                    .filter(|v| v.listed.is_some())
                    .max_by_key(|v| v.live_at_ns)
                    .or_else(|| cells.iter().max_by_key(|v| v.live_at_ns))
                    .cloned()
                    .into_iter()
                    .collect()
            };
            let listings: BTreeMap<u8, Vec<CellView>> = seen
                .iter()
                .map(|(&ch, cells)| (ch, listing_of(cells)))
                .collect();
            // An empty list completes a channel the registry says the row publishes (a Kalshi
            // league out of season announces zero instruments), or a flat row's channel while a
            // sibling lists something. A flat row declares no channel ids, so on a host that has
            // heard nothing else a zero is no evidence the row is warm.
            let row_lists = listings
                .values()
                .flatten()
                .any(|v| v.listed.as_ref().is_some_and(|l| !l.is_empty()));
            for (ch, cells) in seen {
                let listing = &listings[&ch];
                let completes = |v: &&CellView| {
                    v.listed
                        .as_ref()
                        .is_some_and(|l| derived || row_lists || !l.is_empty())
                };
                let complete: Vec<&CellView> = listing.iter().filter(completes).collect();
                // A flat row's channel that no listing instance completes, and that nothing keeps
                // live, describes nothing: left out, it holds no list open. While a sibling lists
                // something, its entries are ones no publisher lists.
                if !derived && complete.is_empty() && !cells.iter().any(cell_live) {
                    if row_lists {
                        listed_by.entry((row.venue, row.category, ch)).or_default();
                    }
                    continue;
                }
                let listed: Vec<Listed> =
                    complete.iter().filter_map(|v| v.listed.clone()).collect();
                // A derived row's channel has its own receivers; a flat row's share them all.
                let receiver_up = publishers
                    .iter()
                    .filter(|p| p.channel.is_none_or(|pc| canon(pc) == ch))
                    .any(|p| live(p) == TapeLiveness::Up);
                let mut warm = complete
                    .iter()
                    .any(|v| row.kind != FeedKind::MarketByOrder || v.books_ready);
                if row.kind == FeedKind::MarketByPrice {
                    // Judged over what the channel lists, so an entry it no longer lists (delisted,
                    // evicted, forged) cannot hold every instrument on it cold.
                    warm &= !on_channel
                        .get(&(row.venue, row.category, ch))
                        .into_iter()
                        .flatten()
                        .filter(|i| listed.iter().any(|l| l.contains(&i.instrument_id)))
                        .any(|i| !c.books.get(&key_of(i)).is_some_and(|b| b.baselined));
                }
                if !listed.is_empty() {
                    listed_by
                        .entry((row.venue, row.category, ch))
                        .or_default()
                        .extend(listed);
                }
                let mut state = ChannelState {
                    code: f.code.clone(),
                    venue: f.venue.clone(),
                    category: Arc::from(row.category),
                    kind: row.kind,
                    channel: ch,
                    live_at_ns: cells.iter().map(|v| v.live_at_ns).max().unwrap_or(0),
                    live_since_ns: 0,
                    receiver_up,
                    threshold_ms: f.threshold_ms,
                    warm,
                    list_complete: !complete.is_empty(),
                    halted: matches!(f.status, FeedStatus::Halted { .. }),
                    retry_after_s: f.retry_after_s,
                };
                if state.is_live(now_ns) {
                    let run = (f.code.clone(), row.kind, ch);
                    // A heartbeat further than the threshold past the last one this run saw is a
                    // gap that fell between two builds: the run restarts.
                    let threshold_ns = u64::from(f.threshold_ms) * 1_000_000;
                    state.live_since_ns = match st.live_since.get(&run) {
                        Some(&(since, last))
                            if state.live_at_ns.saturating_sub(last) <= threshold_ns =>
                        {
                            since
                        }
                        _ => now_ns,
                    };
                    runs.insert(run, (state.live_since_ns, state.live_at_ns));
                }
                let ended = cells.iter().map(|v| v.ended_at_ns).max().unwrap_or(0);
                let last = st
                    .ended_at
                    .entry((f.code.clone(), row.kind, ch))
                    .or_default();
                if ended > *last {
                    *last = ended;
                    metrics()
                        .market_data_end_of_session
                        .with_label_values(&[&*f.code, &ch.to_string()])
                        .inc();
                }
                code.channels.push((ch, warm));
                channels.push(state);
                if let Ok(id) = ChannelId::try_from(channels.len() - 1) {
                    carriers
                        .entry((row.venue, row.category, ch))
                        .or_default()
                        .push(id);
                }
            }
        }
        code.expected.sort_unstable();
        code.expected.dedup();
        let venue = venues.entry(f.venue.clone()).or_default();
        // A code the host does not subscribe never registers, so a venue waiting on it would
        // never complete its lists. Before the first good status read every code is waited on.
        if c.link.detected_at_ns == 0 || c.link.subscribed_codes.iter().any(|s| **s == *f.code) {
            venue.push(ExpectedCode {
                code: f.code.clone(),
                registered: code.receiver != TapeLiveness::Unregistered,
                channels: code.expected.clone(),
            });
        }
        codes.push(code);
    }
    st.live_since = runs;
    let host: HostState = st.readiness.observe(&c.link, c.iface_up, &codes, now_ns);

    // The allowlisted codes of each catalog `(registry venue, category)`. An entry on a channel
    // none of them admits is left over from before the channel filter narrowed and is not served:
    // it would make a symbol on an admitted channel ambiguous.
    let mut scope_codes: HashMap<(&str, &str), Vec<&str>> = HashMap::new();
    for f in allow.feeds.iter().filter(|f| !f.status.is_retired()) {
        for row in c.registry.iter().filter(|r| *r.code == *f.code) {
            scope_codes
                .entry((row.venue, row.category))
                .or_default()
                .push(row.code);
        }
    }
    let admitted = |i: &NormalizedInstrument| {
        scope_codes
            .get(&(&*i.venue, &*i.category))
            .is_some_and(|codes| codes.iter().any(|code| c.filter.admits(code, i.channel)))
    };

    let mut entries = Vec::new();
    let mut cold = Vec::new();
    for inst in c
        .instruments
        .iter()
        .filter(|i| i.symbol_verdict.is_clean() && admitted(i))
    {
        let Some((f, quote_currency)) = allow.feeds.iter().find_map(|f| {
            let currency = f.status.quote_currency()?;
            f.registry_scope
                .is_some_and(|(v, cat)| v == &*inst.venue && cat == &*inst.category)
                .then(|| (f, currency.clone()))
        }) else {
            continue;
        };
        let key = key_of(inst);
        let channel = (&*inst.venue, &*inst.category, inst.channel);
        let carrying = carriers.get(&channel).cloned().unwrap_or_default();
        // An entry the completed lists leave out answers `not-listed`, uncached, since a forged
        // list may have displaced it; with no completed list the channel is still warming up.
        let lists = listed_by.get(&channel);
        if !lists.is_some_and(|lists| lists.iter().any(|l| l.contains(&inst.instrument_id))) {
            let retry_after_s = lists.is_none().then(|| {
                carrying
                    .iter()
                    .map(|&i| channels[usize::from(i)].retry_after_s)
                    .min()
                    .unwrap_or(allowlist::DEFAULT_RETRY_AFTER_S)
            });
            cold.push(ColdEntry {
                venue: f.venue.clone(),
                symbol: inst.symbol.clone(),
                key,
                retry_after_s,
            });
            continue;
        }
        let values = c.quotes.get(&key);
        let book = c.books.get(&key);
        let depth_shared = c
            .depth_names
            .get(&(inst.source_id, inst.symbol.clone()))
            .is_some_and(|&n| n > 1);
        let depth = c
            .depth
            .get(&(SourceKey::of(inst), inst.symbol.clone()))
            .filter(|_| !depth_shared);
        let cand = Candidates {
            tob: values.and_then(tob_candidate),
            mbp: book.and_then(|b| b.bbo),
            mbo: depth.map(|d| d.0),
            last_trade: values.and_then(|v| v.trade),
        };
        // The quote counts only while a top-of-book channel carrying it has stayed live since it.
        let tob_live = cand.tob.is_some_and(|q| {
            carrying
                .iter()
                .map(|&i| &channels[usize::from(i)])
                .any(|ch| ch.kind == FeedKind::TopOfBook && ch.confirms(q.as_of_ns, now_ns))
        });
        // With no book to fall to, the last quote is still served; its channel says it is stale.
        let quote = cand.best(tob_live).or(cand.tob.as_ref()).copied();
        let quote_source_ts_ns = match quote.map(|q| q.source) {
            Some(QuoteSource::Tob) => values.and_then(|v| v.quote).map_or(0, |q| q.source_ts_ns),
            Some(QuoteSource::Mbp) => book.map_or(0, |b| b.source_ts_ns),
            Some(QuoteSource::Mbo) => depth.map_or(0, |d| d.1),
            None => 0,
        };
        entries.push(InstrumentEntry {
            key,
            venue: f.venue.clone(),
            symbol: inst.symbol.clone(),
            ambiguous: false,
            quote_currency,
            price_exponent: inst.price_exponent,
            qty_exponent: inst.qty_exponent,
            tick_size: inst.tick_size,
            quote,
            last_trade: cand.last_trade,
            quote_source_ts_ns,
            channels: carrying,
            retiring: match &f.status {
                FeedStatus::Retiring { date, .. } => Some(date.clone()),
                _ => None,
            },
            asset_class: f.asset_class.clone(),
        });
    }

    let retired = allow
        .feeds
        .iter()
        .filter_map(|f| match &f.status {
            FeedStatus::Retired {
                reason,
                date,
                instruments,
                source_id,
                category,
                channels,
                ..
            } => Some(Retired {
                code: f.code.clone(),
                venue: f.venue.clone(),
                reason: reason.clone(),
                date: date.clone(),
                source_id: *source_id,
                category: category.clone(),
                channels: channels.clone(),
                instruments: instruments.clone(),
            }),
            _ => None,
        })
        .collect();

    let mut reference: Vec<(Arc<str>, Arc<str>)> = Vec::new();
    for f in &allow.feeds {
        if !reference.iter().any(|(v, _)| *v == f.venue) {
            if let Some(currency) = allow.reference_currency(&f.venue) {
                reference.push((f.venue.clone(), currency.clone()));
            }
        }
    }

    st.seq += 1;
    SnapshotParts {
        seq: st.seq,
        built_at_ns: now_ns,
        host,
        index: st.index.clone(),
        entries,
        channels,
        retired,
        venues: venues
            .into_iter()
            .map(|(venue, codes)| VenueParts { venue, codes })
            .collect(),
        reference,
        cold,
    }
}

/// Several receivers of one code, as one: up if any is, down if any has registered.
fn merge(a: TapeLiveness, b: TapeLiveness) -> TapeLiveness {
    use TapeLiveness::*;
    match (a, b) {
        (Up, _) | (_, Up) => Up,
        (Down, _) | (_, Down) => Down,
        _ => Unregistered,
    }
}

/// Renders the `GET /` body from the allowlist. Called only when the allowlist loads or reloads.
pub type RenderIndex = Box<dyn Fn(&Allowlist) -> Arc<[u8]> + Send>;

/// No index page yet: an empty body.
pub fn no_index(_: &Allowlist) -> Arc<[u8]> {
    Arc::from(&[][..])
}

pub struct BuilderConfig {
    /// How often to build. Zero is refused.
    pub interval: Duration,
    /// The allowlist as validated at start-up, the file to watch for changes to it, and that
    /// file's modification time read before it was loaded ([`load_allowlist`] gives all three).
    pub allowlist: Allowlist,
    pub allowlist_path: PathBuf,
    pub allowlist_mtime: Option<SystemTime>,
    pub readiness: ReadinessConfig,
    pub render_index: RenderIndex,
}

/// The builder's loop body, separate from the thread so a test can drive it.
pub struct Builder {
    allow: Allowlist,
    path: PathBuf,
    mtime: Option<SystemTime>,
    render_index: RenderIndex,
    state: BuildState,
    /// The `(venue, example_symbol)` pairs last found not to resolve, so each is warned once.
    broken_examples: HashSet<(String, String)>,
}

fn mtime(path: &std::path::Path) -> Option<SystemTime> {
    std::fs::metadata(path).and_then(|m| m.modified()).ok()
}

/// Load the allowlist for [`BuilderConfig`], with the file's modification time read first: a
/// change landing during the load then still differs from it, so the first tick reads it again.
pub fn load_allowlist(
    path: &std::path::Path,
    registry: &[Feed],
) -> Result<(Allowlist, Option<SystemTime>), allowlist::AllowlistError> {
    let before = mtime(path);
    Ok((allowlist::load(path, registry)?, before))
}

impl Builder {
    pub fn new(cfg: BuilderConfig, now_ns: u64) -> Self {
        let index = (cfg.render_index)(&cfg.allowlist);
        Self {
            mtime: cfg.allowlist_mtime,
            path: cfg.allowlist_path,
            render_index: cfg.render_index,
            state: BuildState::new(Readiness::new(cfg.readiness, now_ns), index),
            allow: cfg.allowlist,
            broken_examples: HashSet::new(),
        }
    }

    pub fn allowlist(&self) -> &Allowlist {
        &self.allow
    }

    /// Re-read the allowlist when its modification time has changed. A file that fails validation
    /// is logged and the running allowlist kept; it is read again on its next change.
    fn reload(&mut self, registry: &'static [Feed]) {
        let now = mtime(&self.path);
        if now == self.mtime {
            return;
        }
        self.mtime = now;
        match allowlist::load(&self.path, registry) {
            Ok(allow) => {
                info!(sha256 = %hex(&allow.sha256), feeds = allow.feeds.len(),
                      "market data: allowlist reloaded");
                self.state.index = (self.render_index)(&allow);
                self.allow = allow;
            }
            Err(e) => {
                metrics().market_data_allowlist_reload_errors.inc();
                warn!(error = %e, "market data: allowlist reload refused; keeping the previous one")
            }
        }
    }

    /// One build: reload the allowlist if it changed, copy the stores, assemble and index.
    pub fn tick(&mut self, stores: &Stores, now_ns: u64) -> MarketDataSnapshot {
        self.reload(stores.registry);
        let started = Instant::now();
        let copied = copy_stores(stores, &self.allow);
        let longest = copied.holds.iter().max_by_key(|(_, d)| *d).copied();
        let holds = copied.holds.clone();
        let parts = assemble(copied, &self.allow, &mut self.state, now_ns);
        let warm: Vec<(Arc<str>, u8, bool)> = parts
            .channels
            .iter()
            .map(|c| (c.code.clone(), c.channel, c.warm))
            .collect();
        let snapshot = MarketDataSnapshot::from_parts(parts);
        let took = started.elapsed();
        record(&snapshot, &holds, &warm, took);
        self.warn_broken_examples(&snapshot);
        debug!(seq = snapshot.seq, build_us = took.as_micros() as u64,
               longest_hold = ?longest, "market data: snapshot built");
        snapshot
    }
}

impl Builder {
    fn warn_broken_examples(&mut self, snapshot: &MarketDataSnapshot) {
        let checks = check_examples(&self.allow, snapshot);
        for (venue, symbol, why) in newly_broken(&mut self.broken_examples, &checks) {
            warn!(
                venue,
                example_symbol = symbol,
                why,
                "market data: an allowlist example_symbol does not resolve, so the example \
                 quote GET / links fails; name a listed symbol"
            );
        }
    }
}

/// What a quote lookup of a venue's `example_symbol` answers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ExampleCheck {
    Resolves,
    /// The venue's lists are still filling or its channels are cold: it may yet resolve.
    Undecided,
    Broken(&'static str),
}

/// Each served venue's `example_symbol` and what looking it up answers. `GET /` links the example
/// without reading the catalog, so this is the only check that it still works.
fn check_examples<'a>(
    allow: &'a Allowlist,
    snapshot: &MarketDataSnapshot,
) -> Vec<(&'a str, &'a str, ExampleCheck)> {
    selfdesc::venue_examples(allow)
        .into_iter()
        .filter_map(|(venue, example)| {
            let symbol = example?;
            let check = match snapshot.lookup(venue, symbol) {
                Lookup::Found(_) => ExampleCheck::Resolves,
                Lookup::Unknown {
                    lists_complete: true,
                } => ExampleCheck::Broken("the venue does not list it"),
                Lookup::Ambiguous(_) => ExampleCheck::Broken("it names more than one instrument"),
                // The allowlist refuses a retired entry sharing a served venue's id, so this is
                // not expected; it fails like the others if it happens.
                Lookup::Retired(_) => ExampleCheck::Broken("it is retired"),
                Lookup::NotListed => ExampleCheck::Broken("no publisher lists it now"),
                Lookup::NotWarm { .. } | Lookup::Unknown { .. } | Lookup::UnknownVenue => {
                    ExampleCheck::Undecided
                }
            };
            Some((venue, symbol, check))
        })
        .collect()
}

/// The broken examples not already in `known`, which then holds every example last seen broken.
/// An example leaves it only once it resolves or leaves the allowlist, so a venue whose lists
/// refill after a receiver restart does not repeat the warning.
fn newly_broken<'a>(
    known: &mut HashSet<(String, String)>,
    checks: &[(&'a str, &'a str, ExampleCheck)],
) -> Vec<(&'a str, &'a str, &'static str)> {
    known.retain(|(v, s)| {
        checks
            .iter()
            .any(|(cv, cs, c)| cv == v && cs == s && *c != ExampleCheck::Resolves)
    });
    let mut new = Vec::new();
    for &(venue, symbol, check) in checks {
        if let ExampleCheck::Broken(why) = check {
            if known.insert((venue.to_owned(), symbol.to_owned())) {
                new.push((venue, symbol, why));
            }
        }
    }
    new
}

/// One build's metrics. The per-channel and per-venue series are reset first, so a channel or
/// venue taken off the allowlist stops being reported.
fn record(
    snapshot: &MarketDataSnapshot,
    holds: &[(&'static str, Duration)],
    warm: &[(Arc<str>, u8, bool)],
    took: Duration,
) {
    let m = metrics();
    m.market_data_build_seconds.set(took.as_secs_f64());
    let mut longest: HashMap<&str, Duration> = HashMap::new();
    for &(store, d) in holds {
        let l = longest.entry(store).or_default();
        *l = (*l).max(d);
    }
    for (store, d) in longest {
        m.market_data_lock_hold_seconds
            .with_label_values(&[store])
            .set(d.as_secs_f64());
    }
    m.market_data_entries.set(
        snapshot
            .venues()
            .map(|v| snapshot.venue_entries(v).len() as i64)
            .sum(),
    );
    m.market_data_channel_warm.reset();
    for (code, ch, w) in warm {
        let child = m
            .market_data_channel_warm
            .with_label_values(&[&**code, &ch.to_string()]);
        // A channel in two rows of one code is warm if either is, as a lookup counts it.
        child.set(child.get().max(i64::from(*w)));
    }
    m.market_data_ambiguous_symbols.reset();
    for venue in snapshot.venues() {
        let mut ambiguous: Vec<&str> = snapshot
            .symbols(venue)
            .iter()
            .map(|&id| snapshot.entry(id))
            .filter(|e| e.ambiguous)
            .map(|e| &*e.symbol)
            .collect();
        ambiguous.dedup();
        m.market_data_ambiguous_symbols
            .with_label_values(&[venue])
            .set(ambiguous.len() as i64);
    }
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// An empty snapshot from before the first build: stale, so not ready.
fn unbuilt(interval: Duration) -> MarketDataSnapshot {
    MarketDataSnapshot::from_parts(SnapshotParts {
        seq: 0,
        built_at_ns: 0,
        host: HostState {
            dz_connected: false,
            warmed_up: false,
            interval_ns: interval.as_nanos() as u64,
        },
        index: Arc::from(&[][..]),
        entries: Vec::new(),
        channels: Vec::new(),
        retired: Vec::new(),
        venues: Vec::new(),
        reference: Vec::new(),
        cold: Vec::new(),
    })
}

/// Start the builder on its own OS thread (`market-data-build`), building every `cfg.interval`.
/// The reader answers at once with an unbuilt, not-ready snapshot until the first build lands.
///
/// A zero interval is refused: the thread would spin on the ingest locks, and every snapshot
/// would read as stale.
pub fn spawn_builder(
    cfg: BuilderConfig,
    stores: Stores,
) -> std::io::Result<(SnapshotReader, JoinHandle<()>)> {
    let interval = cfg.interval;
    if interval.is_zero() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "the market-data snapshot interval must be greater than zero",
        ));
    }
    let cell = Arc::new(SnapshotCell::new(unbuilt(interval)));
    let reader = SnapshotReader(cell.clone());
    let handle = std::thread::Builder::new()
        .name("market-data-build".into())
        .spawn(move || {
            let mut builder = Builder::new(cfg, now_ns());
            let mut next = Instant::now();
            // Stops once every reader is gone; nothing else would read the cell.
            while Arc::strong_count(&cell) > 1 {
                cell.store(builder.tick(&stores, now_ns()));
                next += interval;
                let now = Instant::now();
                if next > now {
                    std::thread::sleep(next - now);
                } else {
                    next = now;
                }
            }
        })?;
    Ok((reader, handle))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        ingest::{
            feeds,
            health::FeedHealth,
            quote_map::{QuoteEntry, TradeEntry},
        },
        market_data::snapshot::Lookup,
        model::{
            BookAccumulator, BookAction, BookChange, BookSide, NormalizedBook, NormalizedDepth,
            Side,
        },
        symbol::SymbolVerdict,
    };
    use std::{
        net::{IpAddr, Ipv4Addr},
        sync::atomic::{AtomicUsize, Ordering},
    };

    const MS: u64 = 1_000_000;
    const S: u64 = 1_000 * MS;
    /// Every test build happens around here, so the threshold arithmetic is plain.
    const T0: u64 = 1_000 * S;

    const ALLOW: &str = r#"{ "version": 1, "feeds": [
      { "code": "edge-hyper-hl-tob", "venue": "hyperliquid", "quote_currency": "USDC",
        "threshold_ms": 5000, "status": "active", "retry_after_s": 7 },
      { "code": "edge-hyper-hl-mbo", "venue": "hyperliquid", "quote_currency": "USDC",
        "threshold_ms": 5000, "status": "active" },
      { "code": "edge-hyper-xyz-tob", "venue": "hyperliquid-xyz", "quote_currency": "USDT",
        "threshold_ms": 5000, "status": "retiring", "date": "2026-12-15", "asset_class": "perp" },
      { "code": "edge-kalshi-perps-mbp", "venue": "kalshi", "quote_currency": "USD",
        "threshold_ms": 5000, "status": "halted" },
      { "code": "edge-phoenix-tob", "venue": "phoenix", "status": "retired",
        "reason": "rights withdrawn", "date": "2026-11-30", "instruments": ["SOL"] }
    ] }"#;

    fn reg() -> &'static [Feed] {
        feeds::feeds()
    }

    fn allow(doc: &str) -> Allowlist {
        allowlist::parse(doc.as_bytes(), reg()).expect("the test allowlist parses")
    }

    fn row(code: &str) -> &'static Feed {
        reg()
            .iter()
            .find(|r| r.code == code)
            .expect("a built-in row")
    }

    fn inst(
        code: &str,
        source_id: u16,
        channel: u8,
        id: u32,
        symbol: &str,
    ) -> NormalizedInstrument {
        let r = row(code);
        NormalizedInstrument {
            venue: r.venue.into(),
            source_name: r.venue.into(),
            source_id,
            symbol: symbol.into(),
            channel,
            instrument_id: id,
            category: r.category.into(),
            price_exponent: -2,
            qty_exponent: -3,
            tick_size: 0,
            asset_class: 0,
            symbol_verdict: SymbolVerdict::Clean,
        }
    }

    fn btc() -> NormalizedInstrument {
        inst("edge-hyper-hl-tob", 1, 0, 1, "BTC")
    }

    fn publisher(n: u8) -> IpAddr {
        IpAddr::V4(Ipv4Addr::new(10, 0, 0, n))
    }

    fn instance(code: &str, channel: u8, n: u8, view: CellView) -> (InstanceKey, CellView) {
        let r = row(code);
        let key = InstanceKey {
            venue: r.venue.into(),
            category: r.category.into(),
            kind: r.kind,
            channel,
            publisher: publisher(n),
        };
        (key, view)
    }

    /// Complete, listing every id these tests use (below 1,000), with books, and live at
    /// `live_at_ns`.
    fn warm_at(live_at_ns: u64) -> CellView {
        CellView {
            live_at_ns,
            list_complete: true,
            books_ready: true,
            ended_at_ns: 0,
            listed: Some(Arc::new((0..1_000).collect())),
        }
    }

    fn receiver(code: &str) -> ReceiverKey {
        let r = row(code);
        (r.venue, r.category, r.kind, r.publishers[0].base_port())
    }

    fn tob_quote(bid: f64, as_of_ns: u64) -> LatestValues {
        LatestValues {
            quote: Some(QuoteEntry {
                bid,
                ask: bid + 1.0,
                bid_size: 1.0,
                ask_size: 1.0,
                bid_n: 0,
                ask_n: 0,
                source_ts_ns: 42,
                venue_update_id: 0,
                as_of_ns,
                wire: Default::default(),
            }),
            trade: Some(TradeEntry {
                price: bid,
                size: 1.0,
                side: Side::Buy,
                trade_id: 9,
                source_ts_ns: 43,
                as_of_ns,
                wire: Default::default(),
            }),
        }
    }

    fn bbo(bid: f64, source: QuoteSource) -> Bbo {
        Bbo {
            bid: Some((bid, 1.0)),
            ask: Some((bid + 1.0, 1.0)),
            source,
            as_of_ns: T0,
            wire: None,
        }
    }

    fn book(bid: f64, baselined: bool) -> BookCopy {
        BookCopy {
            bbo: baselined.then(|| bbo(bid, QuoteSource::Mbp)),
            source_ts_ns: 77,
            baselined,
        }
    }

    /// A healthy host with nothing ingested.
    fn copied() -> Copied {
        Copied {
            registry: reg(),
            instruments: Vec::new(),
            depth_names: HashMap::new(),
            quotes: HashMap::new(),
            books: HashMap::new(),
            depth: HashMap::new(),
            instances: Vec::new(),
            liveness: HashMap::new(),
            link: LinkView {
                detected_at_ns: T0,
                session_up: Some(true),
                subscribed_codes: [
                    "edge-hyper-hl-tob",
                    "edge-hyper-hl-mbo",
                    "edge-hyper-xyz-tob",
                    "edge-kalshi-perps-mbp",
                    "edge-kalshi-sports-mbp",
                ]
                .map(String::from)
                .to_vec(),
                detail: None,
            },
            filter: ChannelFilter::default(),
            iface_up: true,
            holds: Vec::new(),
        }
    }

    /// `c` with `instruments` listed and HL's top-of-book and book channel 0 warm, up and live.
    fn hl(instruments: Vec<NormalizedInstrument>) -> Copied {
        let mut c = copied();
        for i in &instruments {
            *c.depth_names
                .entry((i.source_id, i.symbol.clone()))
                .or_default() += 1;
        }
        c.instruments = instruments;
        for code in ["edge-hyper-hl-tob", "edge-hyper-hl-mbo"] {
            c.instances.push(instance(code, 0, 1, warm_at(T0)));
            c.liveness.insert(receiver(code), TapeLiveness::Up);
        }
        c
    }

    fn state() -> BuildState {
        let cfg = ReadinessConfig {
            interval_ns: 250 * MS,
            warm_timeout_ns: 300 * S,
            link_max_age_ns: 90 * S,
        };
        BuildState::new(Readiness::new(cfg, T0), no_index(&allow(ALLOW)))
    }

    fn build(c: Copied, st: &mut BuildState, now_ns: u64) -> MarketDataSnapshot {
        MarketDataSnapshot::from_parts(assemble(c, &allow(ALLOW), st, now_ns))
    }

    fn found<'a>(s: &'a MarketDataSnapshot, venue: &str, symbol: &str) -> &'a InstrumentEntry {
        match s.lookup(venue, symbol) {
            Lookup::Found(e) => e,
            other => panic!("{venue} {symbol}: expected found, got {other:?}"),
        }
    }

    fn source_of(s: &MarketDataSnapshot) -> Option<QuoteSource> {
        found(s, "hyperliquid", "BTC").quote.map(|q| q.source)
    }

    fn stores() -> Stores {
        Stores {
            registry: reg(),
            instruments: Default::default(),
            quote_map: Some(Default::default()),
            books: Default::default(),
            depth: Default::default(),
            health: Arc::new(FeedHealth::new()),
            board: ChannelBoard::new(),
            host_link: HostLink::new(),
            channel_filter: Default::default(),
            iface: "127.0.0.1".into(),
        }
    }

    #[test]
    fn only_allowlisted_feeds_are_kept() {
        let s = stores();
        {
            let mut m = lock(&s.instruments);
            for i in [
                btc(),
                inst("edge-phoenix-tob", 5, 0, 1, "SOL"),
                inst("edge-binance-spotp-tob", 10, 0, 1, "BTCUSDT"),
            ] {
                m.insert(key_of(&i), i);
            }
        }
        let cell = s
            .board
            .cell(instance("edge-hyper-hl-tob", 0, 1, warm_at(T0)).0);
        cell.mark_live(T0);
        cell.set_listed(Some(Arc::new([1].into())));
        let a = allow(ALLOW);
        let c = copy_stores(&s, &a);
        assert_eq!(
            c.instruments.len(),
            1,
            "only the allowlisted scope is copied"
        );
        // The catalog count behind the depth ambiguity check covers every entry.
        assert_eq!(c.depth_names.len(), 3);
        let snap = MarketDataSnapshot::from_parts(assemble(c, &a, &mut state(), T0));
        assert_eq!(
            snap.venues().collect::<Vec<_>>(),
            ["hyperliquid", "hyperliquid-xyz", "kalshi"]
        );
        assert!(matches!(snap.lookup("phoenix", "SOL"), Lookup::Retired(_)));
        assert!(matches!(
            snap.lookup("binance", "BTCUSDT"),
            Lookup::UnknownVenue
        ));
        let e = snap
            .by_key(&key_of(&btc()))
            .expect("the allowlisted instrument is in");
        assert_eq!(&*e.venue, "hyperliquid");
        assert_eq!(&*e.quote_currency, "USDC");
    }

    #[test]
    fn the_snapshot_carries_each_reference_venues_currency() {
        let snap = MarketDataSnapshot::from_parts(assemble(
            copy_stores(&stores(), &allow(ALLOW)),
            &allow(ALLOW),
            &mut state(),
            T0,
        ));
        assert_eq!(snap.reference_venues().count(), 0);
        let flagged = ALLOW
            .replace(
                r#""status": "active""#,
                r#""status": "active", "reference": true"#,
            )
            .replace(
                r#""instruments": ["SOL"]"#,
                r#""instruments": ["SOL"], "reference": true, "quote_currency": "USDC""#,
            );
        let a = allow(&flagged);
        let snap = MarketDataSnapshot::from_parts(assemble(
            copy_stores(&stores(), &a),
            &a,
            &mut state(),
            T0,
        ));
        assert_eq!(
            snap.reference_venues().collect::<Vec<_>>(),
            ["hyperliquid", "phoenix"]
        );
        assert_eq!(snap.reference_currency("hyperliquid"), Some("USDC"));
        // Retired, it keeps the currency its entry writes.
        assert_eq!(snap.reference_currency("phoenix"), Some("USDC"));
        assert_eq!(snap.reference_currency("kalshi"), None);
    }

    #[test]
    fn retiring_feed_is_served_with_its_date() {
        let xyz = inst("edge-hyper-xyz-tob", 7, 0, 3, "xyz:TSLA");
        let mut c = hl(vec![xyz]);
        c.instances
            .push(instance("edge-hyper-xyz-tob", 0, 1, warm_at(T0)));
        let s = build(c, &mut state(), T0);
        let e = found(&s, "hyperliquid-xyz", "xyz:TSLA");
        assert_eq!(e.retiring.as_deref(), Some("2026-12-15"));
        assert_eq!(e.asset_class.as_deref(), Some("perp"));
        // Passed through as written: USDT stays USDT.
        assert_eq!(&*e.quote_currency, "USDT");
    }

    #[test]
    fn halted_comes_from_the_allowlist() {
        let mut c = copied();
        c.instances
            .push(instance("edge-kalshi-perps-mbp", 0, 1, warm_at(T0)));
        let s = build(c, &mut state(), T0);
        assert!(s.channel(0).halted);
    }

    /// Two builds, so the channels' live run starts before the values: the first at `T0`, the
    /// second at `T0 + 1 s`.
    fn build_twice(mut c: Copied) -> MarketDataSnapshot {
        let mut st = state();
        build(c.clone(), &mut st, T0);
        for (_, v) in &mut c.instances {
            v.live_at_ns = T0 + S;
        }
        build(c, &mut st, T0 + S)
    }

    #[test]
    fn quote_prefers_live_tob_then_baselined_mbp_then_depth() {
        let key = key_of(&btc());
        let name = (SourceKey::of(&btc()), Arc::from("BTC"));
        let mut c = hl(vec![btc()]);
        c.quotes.insert(key.clone(), tob_quote(100.0, T0 + S / 2));
        c.books.insert(key.clone(), book(200.0, true));
        c.depth
            .insert(name.clone(), (bbo(300.0, QuoteSource::Mbo), 88));

        let s = build_twice(c.clone());
        assert_eq!(source_of(&s), Some(QuoteSource::Tob));
        let e = found(&s, "hyperliquid", "BTC");
        assert_eq!(e.quote_source_ts_ns, 42);
        assert_eq!(e.last_trade.map(|t| t.trade_id), Some(9));

        c.quotes.clear();
        let s = build_twice(c.clone());
        assert_eq!(source_of(&s), Some(QuoteSource::Mbp));
        assert_eq!(found(&s, "hyperliquid", "BTC").quote_source_ts_ns, 77);

        c.books.insert(key, book(200.0, false));
        let s = build_twice(c);
        assert_eq!(source_of(&s), Some(QuoteSource::Mbo));
        assert_eq!(found(&s, "hyperliquid", "BTC").quote_source_ts_ns, 88);
    }

    #[test]
    fn tob_not_live_falls_to_the_book() {
        let mut c = hl(vec![btc()]);
        c.quotes
            .insert(key_of(&btc()), tob_quote(100.0, T0 + S / 2));
        c.books.insert(key_of(&btc()), book(200.0, true));
        c.liveness
            .insert(receiver("edge-hyper-hl-tob"), TapeLiveness::Down);
        assert_eq!(source_of(&build_twice(c)), Some(QuoteSource::Mbp));
    }

    #[test]
    fn ambiguous_depth_is_skipped() {
        let mut c = hl(vec![btc()]);
        c.depth.insert(
            (SourceKey::of(&btc()), Arc::from("BTC")),
            (bbo(300.0, QuoteSource::Mbo), 88),
        );
        // Another catalog entry under the same `(source_id, symbol)`, allowlisted or not.
        *c.depth_names.get_mut(&(1, Arc::from("BTC"))).unwrap() += 1;
        assert_eq!(source_of(&build_twice(c)), None);
    }

    #[test]
    fn mbp_channel_warm_only_when_every_book_is_baselined() {
        let a = inst("edge-kalshi-perps-mbp", 3, 0, 1, "KXBTC");
        let b = inst("edge-kalshi-perps-mbp", 3, 0, 2, "KXETH");
        let mut c = copied();
        c.instruments = vec![a.clone(), b.clone()];
        c.instances
            .push(instance("edge-kalshi-perps-mbp", 0, 1, warm_at(T0)));
        c.books.insert(key_of(&a), book(1.0, true));
        c.books.insert(key_of(&b), book(1.0, false));
        assert!(!build(c.clone(), &mut state(), T0).channel(0).warm);
        c.books.insert(key_of(&b), book(1.0, true));
        assert!(build(c.clone(), &mut state(), T0).channel(0).warm);
        c.books.remove(&key_of(&b));
        assert!(
            !build(c, &mut state(), T0).channel(0).warm,
            "no book is not baselined"
        );
    }

    fn reset() -> CellView {
        CellView {
            live_at_ns: T0,
            ..CellView::default()
        }
    }

    #[test]
    fn a_reset_on_one_instance_keeps_the_channel_warm_through_the_other() {
        let mut c = hl(vec![btc()]);
        c.instances
            .push(instance("edge-hyper-hl-tob", 0, 2, reset()));
        let s = build(c, &mut state(), T0);
        let tob = (0..2)
            .map(|i| s.channel(i))
            .find(|ch| ch.kind == FeedKind::TopOfBook)
            .unwrap();
        assert!(tob.warm);
        found(&s, "hyperliquid", "BTC");
    }

    #[test]
    fn a_reset_on_every_instance_makes_the_channel_cold() {
        let mut c = hl(vec![btc()]);
        for (_, v) in &mut c.instances {
            *v = reset();
        }
        let s = build(c, &mut state(), T0);
        assert!(matches!(
            s.lookup("hyperliquid", "BTC"),
            Lookup::NotWarm { retry_after_s: 5 }
        ));
        // Market-by-order needs its books too.
        let mut c = hl(vec![btc()]);
        c.instances.retain(|(k, _)| k.kind != FeedKind::TopOfBook);
        c.instances[0].1.books_ready = false;
        assert!(matches!(
            build(c, &mut state(), T0).lookup("hyperliquid", "BTC"),
            Lookup::NotWarm { .. }
        ));
    }

    #[test]
    fn silent_publishers_leave_the_channel_warm_and_stale() {
        let mut c = hl(vec![btc()]);
        c.quotes.insert(key_of(&btc()), tob_quote(100.0, T0));
        c.instances.retain(|(k, _)| k.kind == FeedKind::TopOfBook);
        let now = T0 + 10 * S;
        let s = build(c, &mut state(), now);
        let e = found(&s, "hyperliquid", "BTC");
        let ch = s.channel(e.channels[0]);
        assert!(ch.warm && !ch.is_live(now));
        // With no book to fall to, the last quote is served, unconfirmed, so it reads stale.
        assert_eq!(e.quote.map(|q| q.source), Some(QuoteSource::Tob));
        assert!(!ch.confirms(e.quote.unwrap().as_of_ns, now));
    }

    #[test]
    fn a_gap_restarts_live_since() {
        let c = hl(vec![btc()]);
        let mut st = state();
        let tob = |s: &MarketDataSnapshot| s.channel(0).live_since_ns;
        assert_eq!(tob(&build(c.clone(), &mut st, T0)), T0);
        assert_eq!(tob(&build(c.clone(), &mut st, T0 + S)), T0);
        // Silent past the five-second threshold.
        assert_eq!(tob(&build(c.clone(), &mut st, T0 + 6 * S)), 0);
        let mut back = c;
        for (_, v) in &mut back.instances {
            v.live_at_ns = T0 + 7 * S;
        }
        assert_eq!(tob(&build(back, &mut st, T0 + 7 * S)), T0 + 7 * S);
    }

    /// Two builds both see the channel live, but its heartbeats are further apart than the
    /// threshold: the silence fell between them, so the run restarts.
    #[test]
    fn a_gap_between_builds_restarts_live_since() {
        let mut c = hl(vec![btc()]);
        let mut st = state();
        let tob = |s: &MarketDataSnapshot| s.channel(0).live_since_ns;
        assert_eq!(tob(&build(c.clone(), &mut st, T0)), T0);
        assert_eq!(tob(&build(c.clone(), &mut st, T0 + 4_900 * MS)), T0);
        for (_, v) in &mut c.instances {
            v.live_at_ns = T0 + 5_100 * MS;
        }
        assert_eq!(tob(&build(c, &mut st, T0 + 5_200 * MS)), T0 + 5_200 * MS);
    }

    #[test]
    fn an_unconfirmed_tob_quote_falls_to_the_book() {
        let mut c = hl(vec![btc()]);
        // Received before the live run began: it may have missed updates since.
        c.quotes.insert(key_of(&btc()), tob_quote(100.0, T0 - S));
        c.books.insert(key_of(&btc()), book(200.0, true));
        assert_eq!(source_of(&build_twice(c.clone())), Some(QuoteSource::Mbp));
        c.quotes
            .insert(key_of(&btc()), tob_quote(100.0, T0 + S / 2));
        assert_eq!(source_of(&build_twice(c)), Some(QuoteSource::Tob));
    }

    #[test]
    fn venue_lists_complete_false_while_a_code_has_seen_nothing() {
        let mut c = hl(vec![btc()]);
        c.instances.retain(|(k, _)| k.kind == FeedKind::TopOfBook);
        let s = build(c.clone(), &mut state(), T0);
        assert!(!s.venue_lists_complete("hyperliquid"));
        assert!(matches!(
            s.lookup("hyperliquid", "NOPE"),
            Lookup::Unknown {
                lists_complete: false
            }
        ));
        c.instances
            .push(instance("edge-hyper-hl-mbo", 0, 1, warm_at(T0)));
        assert!(build(c, &mut state(), T0).venue_lists_complete("hyperliquid"));
    }

    /// A code the host does not subscribe never registers; its venue's lists complete without it,
    /// so an unlisted symbol answers as known-absent rather than `lists_complete: false` forever.
    #[test]
    fn an_unsubscribed_code_does_not_hold_its_venues_lists() {
        let mut c = hl(vec![btc()]);
        c.instances.retain(|(k, _)| k.kind == FeedKind::TopOfBook);
        c.liveness.remove(&receiver("edge-hyper-hl-mbo"));
        assert!(!build(c.clone(), &mut state(), T0).venue_lists_complete("hyperliquid"));
        c.link
            .subscribed_codes
            .retain(|code| code != "edge-hyper-hl-mbo");
        let s = build(c, &mut state(), T0);
        assert!(s.venue_lists_complete("hyperliquid"));
        assert!(matches!(
            s.lookup("hyperliquid", "NOPE"),
            Lookup::Unknown {
                lists_complete: true
            }
        ));
    }

    /// A listed example resolves; one the venue's complete lists lack and an ambiguous one are
    /// broken; one whose lists are still filling is undecided.
    #[test]
    fn example_symbols_are_checked_against_the_snapshot() {
        let doc = |symbol: &str| {
            ALLOW.replacen(
                r#""retry_after_s": 7 }"#,
                &format!(r#""retry_after_s": 7, "example_symbol": "{symbol}" }}"#),
                1,
            )
        };
        let check = |symbol: &str, c: Copied| {
            let a = allow(&doc(symbol));
            let s = MarketDataSnapshot::from_parts(assemble(c, &a, &mut state(), T0));
            let checks = check_examples(&a, &s);
            assert_eq!(checks.len(), 1, "{checks:?}");
            checks[0].2
        };
        assert_eq!(check("BTC", hl(vec![btc()])), ExampleCheck::Resolves);
        assert_eq!(
            check("NOPE", hl(vec![btc()])),
            ExampleCheck::Broken("the venue does not list it")
        );
        let twins = vec![
            inst("edge-hyper-hl-tob", 1, 0, 1, "ETH"),
            inst("edge-hyper-hl-tob", 1, 0, 2, "ETH"),
        ];
        assert_eq!(
            check("ETH", hl(twins)),
            ExampleCheck::Broken("it names more than one instrument")
        );
        let mut filling = hl(vec![btc()]);
        filling
            .instances
            .retain(|(k, _)| k.kind == FeedKind::TopOfBook);
        assert_eq!(check("NOPE", filling), ExampleCheck::Undecided);
    }

    /// Each broken example is reported once, kept through an undecided build, and reported again
    /// only after it has resolved.
    #[test]
    fn a_broken_example_is_reported_once_until_it_resolves() {
        let mut known = HashSet::new();
        let broken = [("v", "X", ExampleCheck::Broken("why"))];
        assert_eq!(newly_broken(&mut known, &broken), vec![("v", "X", "why")]);
        assert!(newly_broken(&mut known, &broken).is_empty());
        assert!(newly_broken(&mut known, &[("v", "X", ExampleCheck::Undecided)]).is_empty());
        assert!(newly_broken(&mut known, &broken).is_empty());
        assert!(newly_broken(&mut known, &[("v", "X", ExampleCheck::Resolves)]).is_empty());
        assert_eq!(newly_broken(&mut known, &broken), vec![("v", "X", "why")]);
        assert!(newly_broken(&mut known, &[]).is_empty());
        assert!(known.is_empty());
    }

    const SPORTS: &str = r#"{ "version": 1, "feeds": [
      { "code": "edge-kalshi-sports-mbp", "venue": "kalshi-sports", "quote_currency": "USD",
        "threshold_ms": 5000, "status": "active" }
    ] }"#;

    /// Every receiver of the sports row up.
    fn sports_receivers(c: &mut Copied) {
        let r = row("edge-kalshi-sports-mbp");
        for p in r.publishers {
            c.liveness.insert(
                (r.venue, r.category, r.kind, p.base_port()),
                TapeLiveness::Up,
            );
        }
    }

    /// One complete league must not complete a derived row: an instrument on a league that has
    /// not listed yet would get a cacheable `404`.
    #[test]
    fn a_derived_row_completes_only_when_every_league_has_listed() {
        let r = row("edge-kalshi-sports-mbp");
        let leagues: BTreeSet<u8> = r
            .publishers
            .iter()
            .filter_map(|p| p.channel)
            .map(|ch| match r.mirror_offset {
                Some(o) if ch >= o => ch - o,
                _ => ch,
            })
            .collect();
        assert!(leagues.len() > 1);
        let mut c = copied();
        sports_receivers(&mut c);
        c.instances
            .push(instance("edge-kalshi-sports-mbp", 10, 1, warm_at(T0)));
        let a = allow(SPORTS);
        let s = MarketDataSnapshot::from_parts(assemble(c.clone(), &a, &mut state(), T0));
        assert!(!s.venue_lists_complete("kalshi-sports"));
        for &ch in leagues.iter().filter(|&&ch| ch != 10) {
            c.instances
                .push(instance("edge-kalshi-sports-mbp", ch, 1, warm_at(T0)));
        }
        let s = MarketDataSnapshot::from_parts(assemble(c, &a, &mut state(), T0));
        assert!(s.venue_lists_complete("kalshi-sports"));
    }

    /// After the channel filter narrows a derived row to one league, entries the catalog still
    /// holds for another are not served, so they cannot make a symbol ambiguous.
    #[test]
    fn entries_on_a_channel_the_filter_left_are_not_served() {
        let kept = inst("edge-kalshi-sports-mbp", 3, 10, 1, "KXGAME");
        let left = inst("edge-kalshi-sports-mbp", 3, 11, 2, "KXGAME");
        let mut c = copied();
        sports_receivers(&mut c);
        c.instruments = vec![kept.clone(), left.clone()];
        for ch in [10, 11] {
            c.instances
                .push(instance("edge-kalshi-sports-mbp", ch, 1, warm_at(T0)));
        }
        let a = allow(SPORTS);
        let s = MarketDataSnapshot::from_parts(assemble(c.clone(), &a, &mut state(), T0));
        assert!(s.by_key(&key_of(&kept)).unwrap().ambiguous);

        c.filter = ChannelFilter::parse("edge-kalshi-sports-mbp=10").unwrap();
        let s = MarketDataSnapshot::from_parts(assemble(c, &a, &mut state(), T0));
        assert!(s.by_key(&key_of(&left)).is_none());
        assert!(!s.by_key(&key_of(&kept)).unwrap().ambiguous);
    }

    #[test]
    fn readiness_reads_the_codes_the_status_showed() {
        let mut c = hl(vec![btc()]);
        c.link.subscribed_codes = vec!["edge-hyper-hl-tob".into(), "edge-hyper-hl-mbo".into()];
        let s = build(c.clone(), &mut state(), T0);
        assert!(s.is_ready(T0));
        c.liveness
            .insert(receiver("edge-hyper-hl-mbo"), TapeLiveness::Unregistered);
        assert!(!build(c, &mut state(), T0).is_ready(T0));
    }

    #[test]
    fn unclean_symbols_are_not_served() {
        let mut hidden = inst("edge-hyper-hl-tob", 1, 0, 2, "BTC\u{200B}");
        hidden.symbol_verdict = SymbolVerdict::OutsideAllowlist;
        let s = build(hl(vec![btc(), hidden.clone()]), &mut state(), T0);
        assert_eq!(found(&s, "hyperliquid", "BTC").key, key_of(&btc()));
        assert!(s.by_key(&key_of(&hidden)).is_none());
        let listed: Vec<&str> = s
            .symbols("hyperliquid")
            .iter()
            .map(|&id| &*s.entry(id).symbol)
            .collect();
        assert_eq!(listed, ["BTC"]);
    }

    #[test]
    fn ambiguity_counts_only_clean_symbols() {
        let clean = inst("edge-hyper-hl-tob", 1, 0, 1, "ETH");
        let mut unchecked = inst("edge-hyper-hl-tob", 1, 0, 2, "ETH");
        unchecked.symbol_verdict = SymbolVerdict::Unchecked;
        let s = build(hl(vec![clean.clone(), unchecked]), &mut state(), T0);
        let e = found(&s, "hyperliquid", "ETH");
        assert_eq!(e.key, key_of(&clean));
        assert!(!e.ambiguous);
    }

    // --- The builder: reload, index, thread ---------------------------------------------------

    fn temp_allowlist(name: &str, doc: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("dzec-md-{}-{name}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("allowlist.json");
        std::fs::write(&path, doc).unwrap();
        set_mtime(&path, 1);
        path
    }

    fn set_mtime(path: &std::path::Path, secs: u64) {
        let f = std::fs::File::options().write(true).open(path).unwrap();
        f.set_modified(SystemTime::UNIX_EPOCH + Duration::from_secs(1_000_000 + secs))
            .unwrap();
    }

    fn rewrite(path: &std::path::Path, doc: &str, secs: u64) {
        std::fs::write(path, doc).unwrap();
        set_mtime(path, secs);
    }

    fn builder(path: PathBuf, render_index: fn(&Allowlist) -> Arc<[u8]>) -> Builder {
        let (allowlist, allowlist_mtime) = load_allowlist(&path, reg()).unwrap();
        Builder::new(
            BuilderConfig {
                interval: Duration::from_millis(250),
                allowlist,
                allowlist_path: path,
                allowlist_mtime,
                readiness: ReadinessConfig {
                    interval_ns: 250 * MS,
                    warm_timeout_ns: 300 * S,
                    link_max_age_ns: 90 * S,
                },
                render_index: Box::new(render_index),
            },
            T0,
        )
    }

    /// `ALLOW` without the Kalshi entry.
    fn without_kalshi() -> String {
        let doc = ALLOW.replace(
            r#"{ "code": "edge-kalshi-perps-mbp", "venue": "kalshi", "quote_currency": "USD",
        "threshold_ms": 5000, "status": "halted" },"#,
            "",
        );
        assert_ne!(doc, ALLOW);
        doc
    }

    static RENDERS: AtomicUsize = AtomicUsize::new(0);

    fn counting_index(_: &Allowlist) -> Arc<[u8]> {
        RENDERS.fetch_add(1, Ordering::SeqCst);
        Arc::from(&b"index"[..])
    }

    #[test]
    fn index_is_rendered_on_load_and_reload_only() {
        let path = temp_allowlist("index", ALLOW);
        let mut b = builder(path.clone(), counting_index);
        assert_eq!(RENDERS.load(Ordering::SeqCst), 1);
        let s = stores();
        b.tick(&s, T0);
        let snap = b.tick(&s, T0 + S);
        assert_eq!(&*snap.index, b"index");
        assert_eq!(RENDERS.load(Ordering::SeqCst), 1);
        rewrite(&path, &without_kalshi(), 2);
        b.tick(&s, T0 + 2 * S);
        b.tick(&s, T0 + 3 * S);
        assert_eq!(RENDERS.load(Ordering::SeqCst), 2);
    }

    fn venues_index(a: &Allowlist) -> Arc<[u8]> {
        let ids: BTreeSet<&str> = a.feeds.iter().map(|f| &*f.venue).collect();
        Arc::from(ids.into_iter().collect::<Vec<_>>().join(",").as_bytes())
    }

    #[test]
    fn a_venue_off_the_allowlist_leaves_the_index_in_the_same_snapshot() {
        let path = temp_allowlist("off", ALLOW);
        let mut b = builder(path.clone(), venues_index);
        let s = stores();
        let snap = b.tick(&s, T0);
        assert!(snap.venues().any(|v| v == "kalshi"));
        assert!(String::from_utf8_lossy(&snap.index).contains("kalshi"));
        rewrite(&path, &without_kalshi(), 2);
        let snap = b.tick(&s, T0 + S);
        assert!(!snap.venues().any(|v| v == "kalshi"));
        assert!(!String::from_utf8_lossy(&snap.index).contains("kalshi"));
    }

    #[test]
    fn allowlist_reload_on_mtime_change() {
        let path = temp_allowlist("mtime", ALLOW);
        let mut b = builder(path.clone(), no_index);
        let s = stores();
        // New content under the same modification time is not read.
        rewrite(&path, &without_kalshi(), 1);
        b.tick(&s, T0);
        assert!(b.allowlist().by_code("edge-kalshi-perps-mbp").is_some());
        set_mtime(&path, 2);
        b.tick(&s, T0 + S);
        assert!(b.allowlist().by_code("edge-kalshi-perps-mbp").is_none());
    }

    #[test]
    fn bad_reload_keeps_the_old_allowlist() {
        let path = temp_allowlist("bad", ALLOW);
        let mut b = builder(path.clone(), no_index);
        let s = stores();
        let before = b.allowlist().sha256;
        rewrite(
            &path,
            r#"{ "version": 1, "feeds": [ { "code": "nope" } ] }"#,
            2,
        );
        let snap = b.tick(&s, T0);
        assert_eq!(b.allowlist().sha256, before);
        assert!(snap.venues().any(|v| v == "kalshi"));
        // A good file later is taken.
        rewrite(&path, &without_kalshi(), 3);
        b.tick(&s, T0 + S);
        assert_ne!(b.allowlist().sha256, before);
    }

    /// A change landing between the start-up load and the builder's first tick is read.
    #[test]
    fn a_change_during_start_up_is_read() {
        let path = temp_allowlist("startup", ALLOW);
        let (allowlist, allowlist_mtime) = load_allowlist(&path, reg()).unwrap();
        rewrite(&path, &without_kalshi(), 2);
        let mut b = Builder::new(
            BuilderConfig {
                interval: Duration::from_millis(250),
                allowlist,
                allowlist_path: path,
                allowlist_mtime,
                readiness: ReadinessConfig {
                    interval_ns: 250 * MS,
                    warm_timeout_ns: 300 * S,
                    link_max_age_ns: 90 * S,
                },
                render_index: Box::new(no_index),
            },
            T0,
        );
        b.tick(&stores(), T0);
        assert!(b.allowlist().by_code("edge-kalshi-perps-mbp").is_none());
    }

    fn spawn_cfg(interval: Duration) -> BuilderConfig {
        BuilderConfig {
            interval,
            allowlist: allow(ALLOW),
            allowlist_path: PathBuf::from("/nonexistent/allowlist.json"),
            allowlist_mtime: None,
            readiness: ReadinessConfig {
                interval_ns: interval.as_nanos() as u64,
                warm_timeout_ns: 300 * S,
                link_max_age_ns: 90 * S,
            },
            render_index: Box::new(no_index),
        }
    }

    #[test]
    fn a_zero_interval_is_refused() {
        let err = spawn_builder(spawn_cfg(Duration::ZERO), stores()).unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput);
    }

    #[test]
    fn spawned_builder_publishes_and_stops_with_its_readers() {
        let (reader, handle) =
            spawn_builder(spawn_cfg(Duration::from_millis(5)), stores()).unwrap();
        let deadline = Instant::now() + Duration::from_secs(10);
        while reader.load().seq == 0 {
            assert!(Instant::now() < deadline, "no snapshot was published");
            std::thread::sleep(Duration::from_millis(1));
        }
        assert!(reader.load().venues().any(|v| v == "kalshi"));
        drop(reader);
        handle.join().unwrap();
    }

    /// Hold one store's lock and run `copy_stores` beside it: while the copy waits on that lock,
    /// every other store must be free, so it never holds one while taking another.
    #[test]
    fn builder_never_holds_two_store_locks() {
        let s = stores();
        lock(&s.instruments).insert(key_of(&btc()), btc());
        let a = Arc::new(allow(ALLOW));
        type Probe = fn(&Stores) -> bool;
        let probes: [(&str, Probe); 5] = [
            ("instruments", |s| s.instruments.try_lock().is_ok()),
            ("quote_map", |s| {
                s.quote_map.as_ref().unwrap().try_lock().is_ok()
            }),
            ("books", |s| s.books.try_lock().is_ok()),
            ("depth", |s| s.depth.try_lock().is_ok()),
            ("channel_filter", |s| s.channel_filter.try_lock().is_ok()),
        ];
        for (held_name, _) in probes {
            let guards = (
                (held_name == "instruments").then(|| lock(&s.instruments)),
                (held_name == "quote_map").then(|| lock(s.quote_map.as_ref().unwrap())),
                (held_name == "books").then(|| lock(&s.books)),
                (held_name == "depth").then(|| lock(&s.depth)),
                (held_name == "channel_filter").then(|| lock(&s.channel_filter)),
            );
            let (s2, a2) = (s.clone(), a.clone());
            let copy = std::thread::spawn(move || copy_stores(&s2, &a2));
            std::thread::sleep(Duration::from_millis(100));
            assert!(!copy.is_finished(), "the copy waits on {held_name}");
            for (name, free) in probes {
                if name != held_name {
                    assert!(
                        free(&s),
                        "{name} is held while the copy waits on {held_name}"
                    );
                }
            }
            drop(guards);
            let c = copy.join().unwrap();
            assert_eq!(c.instruments.len(), 1);
            assert_eq!(c.holds.len(), 7, "every store is timed");
        }
    }

    /// Run by hand: `cargo test --release build_100k_timing -- --ignored --nocapture`.
    #[test]
    #[ignore]
    fn build_100k_timing() {
        let s = stores();
        {
            let mut cat = lock(&s.instruments);
            let mut quotes = lock(s.quote_map.as_ref().unwrap());
            let mut books = lock(&s.books);
            for id in 0..100_000u32 {
                let i = inst("edge-hyper-hl-tob", 1, 0, id, &format!("SYM{id}"));
                quotes.insert(key_of(&i), tob_quote(f64::from(id), T0));
                if id % 2 == 0 {
                    let mut acc = BookAccumulator::new(i.symbol.clone());
                    acc.apply(&NormalizedBook {
                        batch_id: None,
                        venue: i.venue.clone(),
                        source_name: i.venue.clone(),
                        source_id: 1,
                        symbol: i.symbol.clone(),
                        channel: 0,
                        instrument_id: id,
                        category: i.category.clone(),
                        order_level: false,
                        changes: vec![
                            BookChange {
                                action: BookAction::Clear,
                                side: BookSide::Both,
                                price: 0.0,
                                size: 0.0,
                                order_id: 0,
                            },
                            BookChange {
                                action: BookAction::Update,
                                side: BookSide::Bid,
                                price: 1.0,
                                size: 1.0,
                                order_id: 0,
                            },
                        ],
                        snapshot: true,
                        last: true,
                        source_ts_ns: 1,
                        recv_ts_ns: T0,
                        kernel_rx_ts_ns: 0,
                        ws_send_ts_ns: 0,
                    });
                    books.insert(key_of(&i), acc);
                }
                cat.insert(key_of(&i), i);
            }
        }
        lock(&s.depth).insert(
            (SourceKey::of(&btc()), Arc::from("SYM1")),
            NormalizedDepth {
                venue: "HYPERLIQUID".into(),
                source_name: "HYPERLIQUID".into(),
                source_id: 1,
                symbol: "SYM1".into(),
                bids: vec![[1.0, 1.0]],
                asks: vec![[2.0, 1.0]],
                source_ts_ns: 1,
                recv_ts_ns: T0,
                kernel_rx_ts_ns: 0,
                ws_send_ts_ns: 0,
            },
        );
        let cell = s
            .board
            .cell(instance("edge-hyper-hl-tob", 0, 1, warm_at(T0)).0);
        cell.mark_live(T0);
        cell.set_listed(Some(Arc::new((0..100_000).collect())));
        let a = allow(ALLOW);
        let mut st = state();
        for round in 0..5u64 {
            let started = Instant::now();
            let c = copy_stores(&s, &a);
            let copied_in = started.elapsed();
            let holds = c.holds.clone();
            let parts = assemble(c, &a, &mut st, T0 + round);
            let assembled_in = started.elapsed() - copied_in;
            let snap = MarketDataSnapshot::from_parts(parts);
            println!(
                "round {round}: {} entries, copy {copied_in:?}, assemble {assembled_in:?}, \
                 total {:?}, holds {holds:?}",
                snap.venue_entries("hyperliquid").len(),
                started.elapsed()
            );
        }
    }

    // ---- serving follows what the listing instances list ----

    /// Complete, live at `live_at_ns`, listing exactly `ids`.
    fn listing(live_at_ns: u64, ids: &[u32]) -> CellView {
        CellView {
            listed: Some(Arc::new(ids.iter().copied().collect())),
            ..warm_at(live_at_ns)
        }
    }

    /// HL's two rows on channel 0 with `instruments`, listed by publisher 1 as `ids`.
    fn hl_listing(instruments: Vec<NormalizedInstrument>, ids: &[u32]) -> Copied {
        let mut c = hl(instruments);
        for (_, v) in &mut c.instances {
            *v = listing(T0, ids);
        }
        c
    }

    /// A catalog entry with no book that the channel's live instances do not list (delisted,
    /// evicted, or forged) leaves a market-by-price channel warm, and so does an unclean one.
    #[test]
    fn an_unlisted_or_unclean_entry_without_a_book_leaves_an_mbp_channel_warm() {
        let a = inst("edge-kalshi-perps-mbp", 3, 0, 1, "KXBTC");
        let gone = inst("edge-kalshi-perps-mbp", 3, 0, 2, "KXOLD");
        let unclean = NormalizedInstrument {
            symbol_verdict: SymbolVerdict::Empty,
            ..inst("edge-kalshi-perps-mbp", 3, 0, 3, "")
        };
        let mut c = copied();
        c.instruments = vec![a.clone(), gone, unclean];
        c.instances.push(instance(
            "edge-kalshi-perps-mbp",
            0,
            1,
            listing(T0, &[1, 3]),
        ));
        c.books.insert(key_of(&a), book(1.0, true));
        assert!(build(c, &mut state(), T0).channel(0).warm);
    }

    /// A definition no live instance lists is neither served nor counted toward ambiguity. One a
    /// forged instance lists counts while that instance is live, and stops once it has been silent
    /// past the threshold, while the real instance stays live.
    #[test]
    fn a_forged_definition_makes_nothing_ambiguous_past_the_threshold() {
        let forged = inst("edge-hyper-hl-tob", 1, 0, 9, "BTC");
        let mut c = hl_listing(vec![btc(), forged.clone()], &[1]);
        let s = build(c.clone(), &mut state(), T0);
        assert_eq!(found(&s, "hyperliquid", "BTC").key, key_of(&btc()));
        assert!(s.by_key(&key_of(&forged)).is_none());

        c.instances
            .push(instance("edge-hyper-hl-tob", 0, 9, listing(T0, &[9])));
        let s = build(c.clone(), &mut state(), T0);
        assert!(matches!(
            s.lookup("hyperliquid", "BTC"),
            Lookup::Ambiguous(_)
        ));

        // Six seconds on: the real instances still stream, the forged one is silent.
        let later = T0 + 6 * S;
        for (k, v) in &mut c.instances {
            if k.publisher == publisher(1) {
                v.live_at_ns = later;
            }
        }
        let s = build(c, &mut state(), later);
        assert_eq!(found(&s, "hyperliquid", "BTC").key, key_of(&btc()));
    }

    /// A complete list that leaves out a catalog entry, as a delisting or a forged manifest
    /// displacing the real one would, makes that entry answer as not listed, which is uncached.
    #[test]
    fn an_entry_the_lists_leave_out_answers_not_listed() {
        let c = hl_listing(vec![btc()], &[9]);
        let s = build(c, &mut state(), T0);
        assert!(matches!(s.lookup("hyperliquid", "BTC"), Lookup::NotListed));
        assert!(matches!(
            s.lookup_key("hyperliquid", &key_of(&btc())),
            Lookup::NotListed
        ));
    }

    /// Until an instance completes a list, an instrument answers as not warm with its channel's
    /// `Retry-After`, as before, and a second definition of its symbol does not make it ambiguous.
    #[test]
    fn a_channel_with_no_complete_list_answers_not_warm() {
        let forged = inst("edge-hyper-hl-tob", 1, 0, 9, "BTC");
        let mut c = hl(vec![btc(), forged]);
        // The top-of-book row alone, whose allowlist entry sets `retry_after_s: 7`.
        c.instances.retain(|(k, _)| k.kind == FeedKind::TopOfBook);
        for (_, v) in &mut c.instances {
            *v = reset();
        }
        let s = build(c, &mut state(), T0);
        assert!(matches!(
            s.lookup("hyperliquid", "BTC"),
            Lookup::NotWarm { retry_after_s: 7 }
        ));
        assert!(matches!(
            s.lookup_key("hyperliquid", &key_of(&btc())),
            Lookup::NotWarm { retry_after_s: 7 }
        ));
    }

    /// A channel's warmth comes from its listing instances: a dead publisher's complete list does
    /// not keep warm a channel whose only live instance has not completed one.
    #[test]
    fn a_dead_publishers_flags_do_not_keep_a_channel_warm() {
        let mut c = hl_listing(vec![btc()], &[1]);
        let later = T0 + 6 * S;
        c.instances.push(instance(
            "edge-hyper-hl-tob",
            0,
            2,
            CellView {
                live_at_ns: later,
                ..CellView::default()
            },
        ));
        let s = build(c, &mut state(), later);
        let tob = (0..2)
            .map(|i| s.channel(i))
            .find(|ch| ch.kind == FeedKind::TopOfBook)
            .unwrap();
        assert!(!tob.warm);
        assert!(!tob.list_complete);
    }

    /// A silent channel keeps serving its last list: with no instance live, the most recently
    /// live one lists.
    #[test]
    fn a_silent_channel_serves_its_last_list() {
        let c = hl_listing(vec![btc()], &[1]);
        let s = build(c, &mut state(), T0 + 60 * S);
        found(&s, "hyperliquid", "BTC");
    }

    /// A zero-count manifest completes nothing on a flat row, whose channel ids are not declared,
    /// and completes a derived row's published channel, where a league out of season lists none.
    #[test]
    fn a_zero_count_list_completes_only_a_derived_rows_channel() {
        let mut c = hl(vec![]);
        for (_, v) in &mut c.instances {
            *v = listing(T0, &[]);
        }
        let s = build(c, &mut state(), T0);
        assert!(!s.venue_lists_complete("hyperliquid"));

        let mut c = copied();
        sports_receivers(&mut c);
        let r = row("edge-kalshi-sports-mbp");
        for p in r.publishers {
            let ch = p.channel.unwrap();
            if ch < 100 {
                c.instances
                    .push(instance("edge-kalshi-sports-mbp", ch, 1, listing(T0, &[])));
            }
        }
        let s = MarketDataSnapshot::from_parts(assemble(c, &allow(SPORTS), &mut state(), T0));
        assert!(s.venue_lists_complete("kalshi-sports"));
    }

    /// On a flat row a live, complete, empty list completes its channel once a sibling channel
    /// lists something: the row is evidently streaming, and that channel is genuinely empty.
    #[test]
    fn an_empty_list_completes_a_flat_channel_beside_a_listing_sibling() {
        let mut c = hl_listing(vec![btc()], &[1]);
        c.instances
            .push(instance("edge-hyper-hl-tob", 1, 2, listing(T0, &[])));
        let s = build(c, &mut state(), T0);
        assert!(s.venue_lists_complete("hyperliquid"));
        assert!(matches!(
            s.lookup("hyperliquid", "DOGE"),
            Lookup::Unknown {
                lists_complete: true
            }
        ));
        found(&s, "hyperliquid", "BTC");
    }

    /// With the whole row silent, a channel serves from the most recently live instance that holds
    /// a list, not from a later one that reset before going silent.
    #[test]
    fn a_silent_channel_serves_the_last_instance_holding_a_list() {
        let mut c = hl_listing(vec![btc()], &[1]);
        for code in ["edge-hyper-hl-tob", "edge-hyper-hl-mbo"] {
            c.instances.push(instance(
                code,
                0,
                2,
                CellView {
                    live_at_ns: T0 + S,
                    ..CellView::default()
                },
            ));
        }
        let s = build(c, &mut state(), T0 + 60 * S);
        found(&s, "hyperliquid", "BTC");
    }

    /// An entry on a flat row's channel that no publisher sends any more, while a sibling channel
    /// lists, answers as not listed rather than as warming up for good.
    #[test]
    fn an_entry_on_an_abandoned_flat_channel_answers_not_listed() {
        let gone = inst("edge-hyper-hl-tob", 1, 1, 2, "ETH");
        let mut c = hl_listing(vec![btc(), gone], &[1]);
        c.instances
            .push(instance("edge-hyper-hl-tob", 1, 2, listing(T0, &[2])));
        let later = T0 + 6 * S;
        for (k, v) in &mut c.instances {
            if k.publisher == publisher(1) {
                v.live_at_ns = later;
            }
        }
        let s = build(c, &mut state(), later);
        assert!(matches!(s.lookup("hyperliquid", "ETH"), Lookup::NotListed));
        found(&s, "hyperliquid", "BTC");
    }

    /// An instance on a channel id no publisher of the row sends holds no venue's lists open: on a
    /// derived row one outside its published channels is ignored outright, and on a flat row one
    /// that never completes a list stops counting once it falls silent.
    #[test]
    fn a_forged_manifest_on_an_unused_channel_does_not_hold_lists_open() {
        let mut c = hl_listing(vec![btc()], &[1]);
        c.instances.push(instance(
            "edge-hyper-hl-tob",
            77,
            9,
            CellView {
                live_at_ns: T0,
                ..CellView::default()
            },
        ));
        assert!(!build(c.clone(), &mut state(), T0).venue_lists_complete("hyperliquid"));
        let later = T0 + 6 * S;
        for (k, v) in &mut c.instances {
            if k.publisher == publisher(1) {
                v.live_at_ns = later;
            }
        }
        assert!(build(c, &mut state(), later).venue_lists_complete("hyperliquid"));

        let mut c = copied();
        sports_receivers(&mut c);
        for p in row("edge-kalshi-sports-mbp").publishers {
            let ch = p.channel.unwrap();
            if ch < 100 {
                c.instances
                    .push(instance("edge-kalshi-sports-mbp", ch, 1, warm_at(T0)));
            }
        }
        c.instances.push(instance(
            "edge-kalshi-sports-mbp",
            5,
            9,
            CellView {
                live_at_ns: T0,
                ..CellView::default()
            },
        ));
        let s = MarketDataSnapshot::from_parts(assemble(c, &allow(SPORTS), &mut state(), T0));
        assert!(s.venue_lists_complete("kalshi-sports"));
    }
}
