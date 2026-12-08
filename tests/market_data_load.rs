//! Load test: does ingest keep up while the market-data builder copies the stores and keep-alive
//! clients flood the market-data server?
//!
//! Runs the receivers, the arbiter, the builder and the server in this process against a synthetic
//! publisher on loopback multicast: 10,000 instruments over four channels, each carried by a
//! top-of-book row and a market-by-price row of one venue, with one quote or one level update per
//! market-data datagram.
//! At each rate (5,000, then 20,000 datagrams/s) three phases run:
//!
//! - **A0**: ingest alone.
//! - **A**: ingest and the builder.
//! - **B**: ingest, the builder, and keep-alive clients on their own threads asking the lookup
//!   route and `/readyz` for random instruments as fast as they are answered.
//!
//! The builder cannot be stopped while the server holds a reader, so every A0 runs first, then
//! every A, then every B; each comparison is between phases at one rate.
//!
//! Each phase records datagrams sent and received, the kernel's receive drops on our sockets
//! (`/proc/net/udp`; not read elsewhere), the arbiter's send delay (a broadcast message's arrival
//! at a subscriber minus its `recv_ts_ns`, stamped by the receiver), the builder's longest lock
//! hold per build, and the server's request rate. It passes when every phase sustains its rate,
//! receives every datagram sent with no kernel drops, broadcasts every quote and book update with
//! no delay sample lost, B's requests are answered `200`, A's delay p99 is within 10% of A0's, and
//! B's within 10% of A's.
//!
//! ```text
//! cargo test --release --features testing --test market_data_load -- --ignored --nocapture
//! ```
//!
//! `DZ_LOAD_PHASE_SECS` (default 60) and `DZ_LOAD_CLIENTS` (default 8) change the phase length and
//! the number of flooding connections.

#![cfg(unix)] // Multicast ingest is unsupported on Windows.

use std::{
    collections::{BTreeMap, HashMap},
    io::{Read, Write},
    net::{Ipv4Addr, SocketAddr, SocketAddrV4, TcpStream},
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc, Mutex,
    },
    thread,
    time::{Duration, Instant},
};

use doublezero_edge_connect::{
    ingest::{
        arbiter::{Arbiter, SharedArbiter, TRADE_DEDUP_WINDOW},
        channel_filter::ChannelFilter,
        channel_state::{ChannelBoard, HostLink},
        feeds,
        health::FeedHealth,
        receiver,
        registry::Origin,
    },
    market_data::{
        build::{self, BuilderConfig, SnapshotReader, Stores},
        ready::ReadinessConfig,
        server::{spawn_server, ServerConfig},
        testing,
    },
    metrics::metrics,
    model::{self, now_ns, FeedMessage},
};
use socket2::{Domain, Protocol, Socket, Type};
use tokio::sync::broadcast;

const INSTRUMENTS: u32 = 10_000;
const RATES: [u64; 2] = [5_000, 20_000];
const SOURCE_ID: u16 = 42;
const VENUE: &str = "LOADTEST";
const VENUE_ID: &str = "loadtest";
const TOB_CODE: &str = "load-tob";
const MBP_CODE: &str = "load-mbp";
const TOB_GROUP: Ipv4Addr = Ipv4Addr::new(239, 255, 42, 1);
const MBP_GROUP: Ipv4Addr = Ipv4Addr::new(239, 255, 42, 2);
/// Both rows derive a port per channel, `base + channel`, as the sharded production rows do. The
/// instruments are split across them because one market-by-price receiver keeps at most 4,096
/// books: on one channel, 10,000 instruments would evict most books before their first update.
const CHANNELS: [u8; 4] = [1, 2, 3, 4];
const PER_CHANNEL: u32 = INSTRUMENTS / CHANNELS.len() as u32;
const TOB_MKTDATA: u16 = 47100;
const TOB_REFDATA: u16 = 47110;
const MBP_MKTDATA: u16 = 47200;
const MBP_REFDATA: u16 = 47210;
const MBP_SNAPSHOT: u16 = 47220;
const BASES: [u16; 5] = [
    TOB_MKTDATA,
    TOB_REFDATA,
    MBP_MKTDATA,
    MBP_REFDATA,
    MBP_SNAPSHOT,
];
/// The least share of the target rate a phase must sustain, and of its B phase's answers that
/// must be `200`.
const MIN_SHARE: f64 = 0.99;
/// The builder's interval, as `--market-data-snapshot-ms` defaults it.
const INTERVAL: Duration = Duration::from_millis(250);
/// How long after the sender stops a phase waits for the last datagrams to be processed.
const DRAIN: Duration = Duration::from_secs(1);
/// Bid and ask, at a price exponent of -2.
const BID: i64 = 10_000;
const ASK: i64 = 10_001;

fn env_or(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

fn symbol(id: u32) -> String {
    format!("S{id:05}")
}

/// The channel carrying instrument `id` (ids run from 1).
fn channel_of(id: u32) -> u8 {
    CHANNELS[((id - 1) / PER_CHANNEL) as usize]
}

/// Every port a receiver binds.
fn ports() -> Vec<u16> {
    BASES
        .iter()
        .flat_map(|b| CHANNELS.iter().map(move |c| b + u16::from(*c)))
        .collect()
}

// ---- The wire: schema version 3 throughout. ----

const TOB_MAGIC: u16 = 0x445A;
const MBP_MAGIC: u16 = 0x4442;
const MSG_INSTRUMENT_DEFINITION: u8 = 0x02;
const MSG_QUOTE: u8 = 0x03;
const MSG_MANIFEST_SUMMARY: u8 = 0x07;
const MSG_HEARTBEAT: u8 = 0x01;
const MSG_SNAPSHOT_BEGIN: u8 = 0x20;
const MSG_SNAPSHOT_END: u8 = 0x22;
const MSG_LEVEL_UPDATE: u8 = 0x40;
const MSG_SNAPSHOT_LEVEL: u8 = 0x42;

fn msg(ty: u8, body: &[u8]) -> Vec<u8> {
    let mut m = vec![ty, (4 + body.len()) as u8, 0, 0];
    m.extend_from_slice(body);
    m
}

fn datagram(magic: u16, channel: u8, sequence: u64, messages: &[Vec<u8>]) -> Vec<u8> {
    let body: Vec<u8> = messages.concat();
    let mut d = vec![0u8; 24];
    d[0..2].copy_from_slice(&magic.to_le_bytes());
    d[2] = 3; // schema version
    d[3] = channel;
    d[4..12].copy_from_slice(&sequence.to_le_bytes());
    d[12..20].copy_from_slice(&now_ns().to_le_bytes());
    d[20] = messages.len() as u8;
    d[21] = 0; // reset count
    d[22..24].copy_from_slice(&((24 + body.len()) as u16).to_le_bytes());
    d.extend_from_slice(&body);
    d
}

fn manifest(channel: u8, count: u32) -> Vec<u8> {
    let mut b = vec![channel, 1, 0, 0]; // channel, valid, pad
    b.extend_from_slice(&1u16.to_le_bytes()); // manifest seq
    b.extend_from_slice(&[0, 0]);
    b.extend_from_slice(&count.to_le_bytes());
    b.extend_from_slice(&now_ns().to_le_bytes());
    msg(MSG_MANIFEST_SUMMARY, &b)
}

/// A v3 `InstrumentDefinition` (126-byte body), shared by both protocols.
fn definition(id: u32) -> Vec<u8> {
    let mut b = vec![0u8; 126];
    b[0..4].copy_from_slice(&id.to_le_bytes());
    b[4..6].copy_from_slice(&SOURCE_ID.to_le_bytes());
    let s = symbol(id);
    b[6..6 + s.len()].copy_from_slice(s.as_bytes());
    b[86] = 5; // perpetual future
    b[87] = (-2i8) as u8; // price exponent
    b[88] = 0; // qty exponent
    b[90..98].copy_from_slice(&1i64.to_le_bytes()); // tick size
    b[124..126].copy_from_slice(&1u16.to_le_bytes()); // manifest seq
    msg(MSG_INSTRUMENT_DEFINITION, &b)
}

fn quote(id: u32, n: u64) -> Vec<u8> {
    let mut b = Vec::with_capacity(56);
    b.extend_from_slice(&id.to_le_bytes());
    b.extend_from_slice(&SOURCE_ID.to_le_bytes());
    b.push(0b11); // both sides updated
    b.push(0);
    b.extend_from_slice(&now_ns().to_le_bytes());
    b.extend_from_slice(&BID.to_le_bytes());
    b.extend_from_slice(&(1 + n % 1_000).to_le_bytes());
    b.extend_from_slice(&ASK.to_le_bytes());
    b.extend_from_slice(&(1 + n % 997).to_le_bytes());
    b.extend_from_slice(&1u16.to_le_bytes());
    b.extend_from_slice(&1u16.to_le_bytes());
    b.extend_from_slice(&0u32.to_le_bytes()); // no venue update id
    msg(MSG_QUOTE, &b)
}

fn heartbeat() -> Vec<u8> {
    let mut b = vec![0u8; 4];
    b.extend_from_slice(&now_ns().to_le_bytes());
    msg(MSG_HEARTBEAT, &b)
}

/// A whole-book snapshot of one bid and one ask level.
fn snapshot(id: u32) -> Vec<Vec<u8>> {
    let mut begin = Vec::new();
    begin.extend_from_slice(&id.to_le_bytes());
    begin.extend_from_slice(&0u64.to_le_bytes()); // anchor seq
    begin.extend_from_slice(&2u32.to_le_bytes()); // total levels
    begin.extend_from_slice(&id.to_le_bytes()); // snapshot id
    begin.extend_from_slice(&0u32.to_le_bytes()); // last instrument seq
    begin.extend_from_slice(&now_ns().to_le_bytes());
    begin.extend_from_slice(&0u32.to_le_bytes()); // depth bound: complete
    let level = |price: i64, side: u8| {
        let mut b = Vec::new();
        b.extend_from_slice(&id.to_le_bytes());
        b.extend_from_slice(&price.to_le_bytes());
        b.extend_from_slice(&10u64.to_le_bytes());
        b.extend_from_slice(&1u16.to_le_bytes()); // order count
        b.push(side);
        b.push(0);
        b.extend_from_slice(&[0; 4]);
        msg(MSG_SNAPSHOT_LEVEL, &b)
    };
    let mut end = Vec::new();
    end.extend_from_slice(&id.to_le_bytes());
    end.extend_from_slice(&0u64.to_le_bytes());
    end.extend_from_slice(&id.to_le_bytes());
    vec![
        msg(MSG_SNAPSHOT_BEGIN, &begin),
        level(BID, 0),
        level(ASK, 1),
        msg(MSG_SNAPSHOT_END, &end),
    ]
}

/// A change to the bid level's quantity, as the instrument's `seq`th delta.
fn level_update(id: u32, seq: u32, n: u64) -> Vec<u8> {
    let mut b = Vec::with_capacity(44);
    b.extend_from_slice(&id.to_le_bytes());
    b.extend_from_slice(&SOURCE_ID.to_le_bytes());
    b.push(0); // bid
    b.push(2); // change
    b.extend_from_slice(&seq.to_le_bytes());
    b.extend_from_slice(&BID.to_le_bytes());
    b.extend_from_slice(&(1 + n % 1_000).to_le_bytes());
    b.extend_from_slice(&now_ns().to_le_bytes());
    b.extend_from_slice(&0xFFFFu16.to_le_bytes()); // order count unavailable
    b.extend_from_slice(&0xFFFFu16.to_le_bytes()); // level index unavailable
    b.push(0);
    b.push(0);
    b.extend_from_slice(&[0; 2]);
    msg(MSG_LEVEL_UPDATE, &b)
}

/// The synthetic publisher: one socket, a sequence per port.
struct Publisher {
    sock: Socket,
    seqs: HashMap<u16, u64>,
    level_seqs: Vec<u32>,
    sent: u64,
}

impl Publisher {
    fn new() -> Self {
        // As `tests/common/replay.rs`: multicast loopback on, no pinned outgoing interface.
        let sock = Socket::new(Domain::IPV4, Type::DGRAM, Some(Protocol::UDP)).unwrap();
        sock.set_multicast_loop_v4(true).unwrap();
        sock.set_multicast_ttl_v4(1).unwrap();
        sock.set_send_buffer_size(8 << 20).unwrap();
        sock.bind(&SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, 0).into())
            .unwrap();
        Self {
            sock,
            seqs: HashMap::new(),
            level_seqs: vec![0; INSTRUMENTS as usize + 1],
            sent: 0,
        }
    }

    /// Send `messages` on `channel`'s port of the block starting at `base`.
    fn send(&mut self, group: Ipv4Addr, base: u16, channel: u8, magic: u16, messages: &[Vec<u8>]) {
        let port = base + u16::from(channel);
        let seq = self.seqs.entry(port).or_insert(0);
        *seq += 1;
        let d = datagram(magic, channel, *seq, messages);
        let dst: socket2::SockAddr = SocketAddrV4::new(group, port).into();
        // A full send buffer is the sender's problem, not the receiver's: retry until it fits.
        while let Err(e) = self.sock.send_to(&d, &dst) {
            assert_eq!(e.raw_os_error(), Some(libc_enobufs()), "send: {e}");
            thread::yield_now();
        }
    }

    /// Reference data for both rows, then a snapshot of every book.
    fn prime(&mut self) {
        for ch in CHANNELS {
            let ids: Vec<u32> = (1..=INSTRUMENTS)
                .filter(|&id| channel_of(id) == ch)
                .collect();
            self.send(MBP_GROUP, MBP_MKTDATA, ch, MBP_MAGIC, &[heartbeat()]);
            for (group, base, magic) in [
                (TOB_GROUP, TOB_REFDATA, TOB_MAGIC),
                (MBP_GROUP, MBP_REFDATA, MBP_MAGIC),
            ] {
                self.send(group, base, ch, magic, &[manifest(ch, ids.len() as u32)]);
                for chunk in ids.chunks(8) {
                    let defs: Vec<Vec<u8>> = chunk.iter().map(|&id| definition(id)).collect();
                    self.send(group, base, ch, magic, &defs);
                    thread::sleep(Duration::from_micros(50));
                }
            }
        }
        thread::sleep(Duration::from_millis(500));
        for ch in CHANNELS {
            let ids: Vec<u32> = (1..=INSTRUMENTS)
                .filter(|&id| channel_of(id) == ch)
                .collect();
            for chunk in ids.chunks(8) {
                let msgs: Vec<Vec<u8>> = chunk.iter().flat_map(|&id| snapshot(id)).collect();
                self.send(MBP_GROUP, MBP_SNAPSHOT, ch, MBP_MAGIC, &msgs);
                thread::sleep(Duration::from_micros(50));
            }
        }
    }

    /// Market data at `rate` datagrams/s for `secs`, alternating a quote and a level update, each
    /// for the next instrument in turn. Returns how many it sent.
    fn run(&mut self, rate: u64, secs: u64) -> u64 {
        let start = Instant::now();
        let end = Duration::from_secs(secs);
        let mut sent = 0u64;
        loop {
            let elapsed = start.elapsed();
            if elapsed >= end {
                break;
            }
            let due = (elapsed.as_secs_f64() * rate as f64) as u64;
            while sent < due {
                let n = self.sent;
                let id = 1 + ((n / 2) % INSTRUMENTS as u64) as u32;
                let ch = channel_of(id);
                if n.is_multiple_of(2) {
                    self.send(TOB_GROUP, TOB_MKTDATA, ch, TOB_MAGIC, &[quote(id, n)]);
                } else {
                    let s = &mut self.level_seqs[id as usize];
                    *s += 1;
                    let seq = *s;
                    self.send(
                        MBP_GROUP,
                        MBP_MKTDATA,
                        ch,
                        MBP_MAGIC,
                        &[level_update(id, seq, n)],
                    );
                }
                self.sent += 1;
                sent += 1;
            }
            thread::sleep(Duration::from_micros(200));
        }
        sent
    }
}

/// `ENOBUFS`, which Linux returns from `sendto` on a full socket buffer.
fn libc_enobufs() -> i32 {
    105
}

// ---- Measurements. ----

/// Our sockets' receive drops, summed, from `/proc/net/udp`: `None` where it does not exist.
fn kernel_drops() -> Option<u64> {
    let table = std::fs::read_to_string("/proc/net/udp").ok()?;
    let mut drops = 0;
    for line in table.lines().skip(1) {
        let fields: Vec<&str> = line.split_whitespace().collect();
        let Some(port) = fields
            .get(1)
            .and_then(|a| a.rsplit(':').next())
            .and_then(|p| u16::from_str_radix(p, 16).ok())
        else {
            continue;
        };
        if ports().contains(&port) {
            drops += fields
                .last()
                .and_then(|d| d.parse::<u64>().ok())
                .unwrap_or(0);
        }
    }
    Some(drops)
}

/// Whether every one of our ports has a socket bound, from `/proc/net/udp` (`true` elsewhere).
fn ports_bound() -> bool {
    let Ok(table) = std::fs::read_to_string("/proc/net/udp") else {
        return true;
    };
    ports()
        .iter()
        .all(|p| table.contains(&format!(":{p:04X} ")))
}

/// Market-data datagrams received across our receivers, from `dz_datagrams_received_total`.
fn received_mktdata() -> u64 {
    metrics()
        .registry()
        .gather()
        .iter()
        .filter(|f| f.name() == "dz_datagrams_received_total")
        .flat_map(|f| f.get_metric().iter())
        .filter(|m| {
            m.get_label()
                .iter()
                .any(|l| l.name() == "role" && l.value() == "mktdata")
                && m.get_label()
                    .iter()
                    .any(|l| l.name() == "venue" && l.value() == VENUE)
        })
        .map(|m| m.get_counter().get_value() as u64)
        .sum()
}

/// The last build's longest lock hold across every store, and its build time.
fn last_build() -> (f64, f64) {
    let families = metrics().registry().gather();
    let gauge = |name: &str| {
        families
            .iter()
            .filter(|f| f.name() == name)
            .flat_map(|f| f.get_metric().iter())
            .map(|m| m.get_gauge().get_value())
            .fold(0.0, f64::max)
    };
    (
        gauge("dz_market_data_lock_hold_seconds"),
        gauge("dz_market_data_build_seconds"),
    )
}

fn percentile(sorted: &[u64], p: f64) -> u64 {
    if sorted.is_empty() {
        return 0;
    }
    sorted[((sorted.len() - 1) as f64 * p).round() as usize]
}

fn percentile_f(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    sorted[((sorted.len() - 1) as f64 * p).round() as usize]
}

/// One keep-alive client: lookups for random instruments, and every eighth request `/readyz`,
/// until `stop`. Counts each answer by status.
fn flood(
    addr: SocketAddr,
    seed: u64,
    stop: Arc<AtomicBool>,
    statuses: Arc<Mutex<BTreeMap<u16, u64>>>,
) {
    let mut rng = seed | 1;
    let mut local: BTreeMap<u16, u64> = BTreeMap::new();
    let mut buf = vec![0u8; 64 * 1024];
    'connect: while !stop.load(Ordering::Relaxed) {
        let Ok(mut conn) = TcpStream::connect(addr) else {
            *local.entry(0).or_default() += 1;
            thread::sleep(Duration::from_millis(10));
            continue;
        };
        conn.set_nodelay(true).unwrap();
        let mut n = 0u64;
        while !stop.load(Ordering::Relaxed) {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            let path = if n.is_multiple_of(8) {
                "/readyz".to_string()
            } else {
                let id = 1 + (rng % INSTRUMENTS as u64) as u32;
                format!(
                    "/_market_data/lookup?venue={VENUE_ID}&symbol={}",
                    symbol(id)
                )
            };
            n += 1;
            let req = format!("GET {path} HTTP/1.1\r\nHost: load\r\n\r\n");
            if conn.write_all(req.as_bytes()).is_err() {
                continue 'connect;
            }
            // Read the head, then the body by its Content-Length.
            let mut have = 0;
            let head_end = loop {
                if let Some(i) = buf[..have].windows(4).position(|w| w == b"\r\n\r\n") {
                    break i + 4;
                }
                match conn.read(&mut buf[have..]) {
                    Ok(0) | Err(_) => continue 'connect,
                    Ok(k) => have += k,
                }
            };
            let head = String::from_utf8_lossy(&buf[..head_end]).to_ascii_lowercase();
            let status: u16 = head
                .split_whitespace()
                .nth(1)
                .and_then(|s| s.parse().ok())
                .unwrap_or(0);
            let len: usize = head
                .lines()
                .find_map(|l| l.strip_prefix("content-length:"))
                .and_then(|v| v.trim().parse().ok())
                .unwrap_or(0);
            while have < head_end + len {
                match conn.read(&mut buf[have..]) {
                    Ok(0) | Err(_) => continue 'connect,
                    Ok(k) => have += k,
                }
            }
            *local.entry(status).or_default() += 1;
            if head.contains("connection: close") {
                continue 'connect;
            }
        }
    }
    let mut all = statuses.lock().unwrap();
    for (s, c) in local {
        *all.entry(s).or_default() += c;
    }
}

struct Phase {
    name: &'static str,
    rate: u64,
    sent: u64,
    /// Datagrams/s the publisher actually sustained.
    achieved: f64,
    received: u64,
    drops: Option<u64>,
    delays: usize,
    quotes: u64,
    books: u64,
    lagged: u64,
    p50_us: f64,
    p99_us: f64,
    builds: usize,
    hold_p50_ms: f64,
    hold_max_ms: f64,
    build_max_ms: f64,
    requests: u64,
    rps: f64,
    statuses: BTreeMap<u16, u64>,
}

/// What the measuring threads collect, swapped out at the end of each phase.
#[derive(Default)]
struct Collected {
    delays: Mutex<Vec<u64>>,
    quotes: AtomicU64,
    books: AtomicU64,
    lagged: AtomicU64,
    builds: Mutex<Vec<(f64, f64)>>,
}

#[test]
#[ignore = "load test: run by hand, with --release"]
fn ingest_keeps_up_under_an_http_flood() {
    let secs = env_or("DZ_LOAD_PHASE_SECS", 60);
    let clients = env_or("DZ_LOAD_CLIENTS", 8);

    let dir = std::env::temp_dir().join(format!("dz-market-data-load-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let registry_path = dir.join("registry.json");
    let allowlist_path = dir.join("allowlist.json");
    std::fs::write(&registry_path, registry_document()).unwrap();
    std::fs::write(&allowlist_path, allowlist_document()).unwrap();

    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(feeds::init(Origin::File(registry_path)))
        .expect("load the test registry");
    metrics();

    // The stores and the arbiter, as `main` wires them with `--quote-map` on.
    let (tx, _keep) = broadcast::channel::<Arc<FeedMessage>>(1 << 16);
    let instruments: model::InstrumentSnapshot = Arc::new(Mutex::new(HashMap::new()));
    let depth: model::DepthSnapshot = Arc::new(Mutex::new(HashMap::new()));
    let books: model::BookSnapshot = Arc::new(Mutex::new(model::BookReplay::default()));
    let quote_map: model::QuoteMap = Arc::new(Mutex::new(HashMap::new()));
    let arbiter: SharedArbiter = {
        let mut a = Arbiter::new(tx.clone(), TRADE_DEDUP_WINDOW);
        for f in feeds::feeds() {
            a.set_mode(f.venue, f.arbitration);
        }
        a.set_depth_replay(depth.clone());
        a.set_book_replay(books.clone());
        a.set_instrument_catalog(instruments.clone());
        a.set_quote_map(quote_map.clone());
        Arc::new(Mutex::new(a))
    };
    let health = Arc::new(FeedHealth::new());
    let board = ChannelBoard::new();
    let link = HostLink::new();

    // The arbiter's send delay, measured by a subscriber on its own thread.
    let collected = Arc::new(Collected::default());
    {
        let mut rx = tx.subscribe();
        let collected = collected.clone();
        thread::spawn(move || loop {
            match rx.blocking_recv() {
                Ok(m) => {
                    let at = now_ns();
                    let recv = match m.as_ref() {
                        FeedMessage::Quote(q) => {
                            collected.quotes.fetch_add(1, Ordering::Relaxed);
                            q.recv_ts_ns
                        }
                        FeedMessage::Book(b) => {
                            collected.books.fetch_add(1, Ordering::Relaxed);
                            b.recv_ts_ns
                        }
                        _ => continue,
                    };
                    if recv != 0 {
                        collected
                            .delays
                            .lock()
                            .unwrap()
                            .push(at.saturating_sub(recv));
                    }
                }
                Err(broadcast::error::RecvError::Lagged(n)) => {
                    collected.lagged.fetch_add(n, Ordering::Relaxed);
                }
                Err(broadcast::error::RecvError::Closed) => return,
            }
        });
    }

    for feed in feeds::feeds() {
        for publisher in feed.publishers {
            rt.spawn(receiver::run_feed(
                *feed,
                *publisher,
                "0.0.0.0".into(),
                8 << 20,
                arbiter.clone(),
                instruments.clone(),
                depth.clone(),
                health.clone(),
                Arc::new(AtomicBool::new(true)),
                Some(board.clone()),
            ));
        }
    }
    let deadline = Instant::now() + Duration::from_secs(10);
    while !ports_bound() {
        assert!(Instant::now() < deadline, "the receivers did not bind");
        thread::sleep(Duration::from_millis(50));
    }
    thread::sleep(Duration::from_millis(500));

    let mut publisher = Publisher::new();
    publisher.prime();
    // One round of market data so every book is live and every quote is in the map.
    publisher.run(RATES[0], 2 * INSTRUMENTS as u64 / RATES[0] + 1);
    thread::sleep(DRAIN);
    let catalog = instruments.lock().unwrap().len();
    assert_eq!(
        catalog, INSTRUMENTS as usize,
        "every definition is in the catalog"
    );
    let (books_held, baselined) = {
        let b = books.lock().unwrap();
        (
            b.iter().count(),
            b.iter().filter(|(_, a)| a.baselined()).count(),
        )
    };
    println!("primed: {catalog} instruments, {books_held} books ({baselined} complete)");

    let mut phases = Vec::new();
    let mut run_phase = |name: &'static str,
                         rate: u64,
                         publisher: &mut Publisher,
                         flood_to: Option<SocketAddr>| {
        let statuses = Arc::new(Mutex::new(BTreeMap::new()));
        let stop = Arc::new(AtomicBool::new(false));
        let flooders: Vec<_> = flood_to
            .map(|addr| {
                (0..clients)
                    .map(|i| {
                        let (stop, statuses) = (stop.clone(), statuses.clone());
                        thread::spawn(move || {
                            flood(addr, 0x9E37_79B9_7F4A_7C15 ^ (i + 1), stop, statuses)
                        })
                    })
                    .collect()
            })
            .unwrap_or_default();

        collected.delays.lock().unwrap().clear();
        collected.builds.lock().unwrap().clear();
        collected.lagged.store(0, Ordering::Relaxed);
        collected.quotes.store(0, Ordering::Relaxed);
        collected.books.store(0, Ordering::Relaxed);
        let drops_before = kernel_drops();
        let received_before = received_mktdata();
        let started = Instant::now();
        let sent = publisher.run(rate, secs);
        let took = started.elapsed();
        thread::sleep(DRAIN);
        stop.store(true, Ordering::Relaxed);
        for f in flooders {
            f.join().unwrap();
        }

        let received = received_mktdata() - received_before;
        let drops = kernel_drops()
            .zip(drops_before)
            .map(|(after, before)| after - before);
        let mut delays = std::mem::take(&mut *collected.delays.lock().unwrap());
        delays.sort_unstable();
        let builds = std::mem::take(&mut *collected.builds.lock().unwrap());
        let mut holds: Vec<f64> = builds.iter().map(|(h, _)| h * 1e3).collect();
        holds.sort_by(f64::total_cmp);
        let build_max_ms = builds.iter().map(|(_, b)| b * 1e3).fold(0.0, f64::max);
        let statuses = std::mem::take(&mut *statuses.lock().unwrap());
        let requests: u64 = statuses
            .iter()
            .filter(|(s, _)| **s != 0)
            .map(|(_, c)| c)
            .sum();
        let phase = Phase {
            name,
            rate,
            sent,
            achieved: sent as f64 / took.as_secs_f64(),
            received,
            drops,
            delays: delays.len(),
            quotes: collected.quotes.load(Ordering::Relaxed),
            books: collected.books.load(Ordering::Relaxed),
            lagged: collected.lagged.load(Ordering::Relaxed),
            p50_us: percentile(&delays, 0.50) as f64 / 1e3,
            p99_us: percentile(&delays, 0.99) as f64 / 1e3,
            builds: builds.len(),
            hold_p50_ms: percentile_f(&holds, 0.50),
            hold_max_ms: holds.last().copied().unwrap_or(0.0),
            build_max_ms,
            requests,
            rps: requests as f64 / took.as_secs_f64(),
            statuses,
        };
        println!(
            "{} @ {}/s: sent {} ({:.0}/s) received {} drops {:?}, {} quotes {} books, delay p50 {:.1} us p99 {:.1} us, {} builds, {:.0} req/s {:?}",
            phase.name,
            phase.rate,
            phase.sent,
            phase.achieved,
            phase.received,
            phase.drops,
            phase.quotes,
            phase.books,
            phase.p50_us,
            phase.p99_us,
            phase.builds,
            phase.rps,
            phase.statuses
        );
        phases.push(phase);
    };

    for rate in RATES {
        run_phase("A0", rate, &mut publisher, None);
    }

    // The builder, with the host marked connected so the warm-up can finish and lookups answer.
    testing::connect(&link, &[TOB_CODE, MBP_CODE]);
    let (allowlist, allowlist_mtime) =
        build::load_allowlist(&allowlist_path, feeds::feeds()).expect("load the test allowlist");
    let stores = Stores {
        registry: feeds::feeds(),
        instruments: instruments.clone(),
        quote_map: Some(quote_map.clone()),
        books: books.clone(),
        depth: depth.clone(),
        health: health.clone(),
        board: board.clone(),
        host_link: link.clone(),
        channel_filter: Arc::new(Mutex::new(ChannelFilter::parse("").unwrap())),
        iface: "0.0.0.0".into(),
    };
    let builder_cfg = BuilderConfig {
        interval: INTERVAL,
        allowlist,
        allowlist_path: allowlist_path.clone(),
        allowlist_mtime,
        readiness: ReadinessConfig {
            interval_ns: INTERVAL.as_nanos() as u64,
            warm_timeout_ns: 300_000_000_000,
            // The link is written once, above.
            link_max_age_ns: u64::MAX,
        },
        render_index: build::no_index,
    };
    let (reader, _builder) = build::spawn_builder(builder_cfg, stores).unwrap();
    watch_builds(reader.clone(), collected.clone());

    for rate in RATES {
        run_phase("A", rate, &mut publisher, None);
    }

    let (addr, _server) = spawn_server(
        ServerConfig::new(SocketAddr::from(([127, 0, 0, 1], 0))),
        reader.clone(),
    )
    .unwrap();
    let ready = reader.load();
    println!(
        "server on {addr}; snapshot {} ready {} ({:?})",
        ready.seq,
        ready.is_ready(now_ns()),
        ready.host
    );
    for rate in RATES {
        run_phase("B", rate, &mut publisher, Some(addr));
    }

    println!();
    println!("| Phase | Rate (dgram/s) | Achieved (dgram/s) | Sent | Received | Kernel drops | Quotes / books broadcast (lagged) | Arbiter delay p50 / p99 (µs) | Builds | Longest lock hold p50 / max (ms) | Build max (ms) | Requests/s | Statuses |");
    println!("|---|---|---|---|---|---|---|---|---|---|---|---|---|");
    for p in &phases {
        println!(
            "| {} | {} | {:.0} | {} | {} | {} | {} / {} ({}) | {:.1} / {:.1} | {} | {} | {} | {} | {} |",
            p.name,
            p.rate,
            p.achieved,
            p.sent,
            p.received,
            p.drops.map_or("n/a".into(), |d| d.to_string()),
            p.quotes,
            p.books,
            p.lagged,
            p.p50_us,
            p.p99_us,
            p.builds,
            if p.builds == 0 {
                "—".into()
            } else {
                format!("{:.2} / {:.2}", p.hold_p50_ms, p.hold_max_ms)
            },
            if p.builds == 0 {
                "—".into()
            } else {
                format!("{:.1}", p.build_max_ms)
            },
            if p.requests == 0 {
                "—".into()
            } else {
                format!("{:.0}", p.rps)
            },
            if p.statuses.is_empty() {
                "—".into()
            } else {
                p.statuses
                    .iter()
                    .map(|(s, c)| format!("{s}: {c}"))
                    .collect::<Vec<_>>()
                    .join(", ")
            },
        );
    }
    println!();

    let mut failures = Vec::new();
    for p in &phases {
        if p.received != p.sent {
            failures.push(format!(
                "{} @ {}: received {} of {} datagrams",
                p.name, p.rate, p.received, p.sent
            ));
        }
        if p.drops.is_some_and(|d| d > 0) {
            failures.push(format!(
                "{} @ {}: {} kernel drops",
                p.name,
                p.rate,
                p.drops.unwrap()
            ));
        }
        // A slow sender would lower the load while every datagram still arrived.
        if p.achieved < p.rate as f64 * MIN_SHARE {
            failures.push(format!(
                "{} @ {}: the publisher sustained only {:.0} datagrams/s",
                p.name, p.rate, p.achieved
            ));
        }
        // Every quote and level update must reach the broadcast, or the delays describe a
        // workload that skipped the arbiter (a book never synced, a quote gated out). Half the
        // datagrams are each.
        let half = p.sent / 2;
        for (what, n) in [("quotes", p.quotes), ("book batches", p.books)] {
            if (n as f64) < half as f64 * MIN_SHARE {
                failures.push(format!(
                    "{} @ {}: {n} {what} broadcast for {half} sent",
                    p.name, p.rate
                ));
            }
        }
        // A subscriber that fell behind measured a partial sample.
        if p.lagged > 0 || p.delays == 0 {
            failures.push(format!(
                "{} @ {}: {} delay samples, {} lost to lag",
                p.name, p.rate, p.delays, p.lagged
            ));
        }
        // B measures a flood of successful lookups, not of errors or of nothing.
        if p.name == "B" {
            let ok = p.statuses.get(&200).copied().unwrap_or(0);
            let all: u64 = p.statuses.values().sum();
            if ok == 0 || (ok as f64) < all as f64 * MIN_SHARE {
                failures.push(format!(
                    "B @ {}: {ok} of {all} requests answered 200 ({:?})",
                    p.rate, p.statuses
                ));
            }
        }
    }
    let p99 = |name: &str, rate: u64| {
        phases
            .iter()
            .find(|p| p.name == name && p.rate == rate)
            .map(|p| p.p99_us)
            .unwrap()
    };
    for rate in RATES {
        for (base, over) in [("A0", "A"), ("A", "B")] {
            let (b, o) = (p99(base, rate), p99(over, rate));
            if o > b * 1.10 {
                failures.push(format!(
                    "{over} @ {rate}: delay p99 {o:.1} us is more than 10% over {base}'s {b:.1} us"
                ));
            }
        }
    }
    let _ = std::fs::remove_dir_all(&dir);
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// Record each build's longest lock hold and build time, read from the builder's gauges as soon as
/// its snapshot lands (the next build is an interval away).
fn watch_builds(reader: SnapshotReader, collected: Arc<Collected>) {
    thread::spawn(move || {
        let mut seq = reader.load().seq;
        loop {
            thread::sleep(Duration::from_millis(2));
            let now = reader.load().seq;
            if now != seq {
                seq = now;
                collected.builds.lock().unwrap().push(last_build());
            }
        }
    });
}

fn registry_document() -> String {
    let (first, last) = (CHANNELS[0], CHANNELS[CHANNELS.len() - 1]);
    format!(
        r#"{{
  "version": 1,
  "sources": [{{ "id": {SOURCE_ID}, "name": "{VENUE}" }}],
  "feeds": [
    {{
      "venue": "{VENUE}", "category": "perps", "code": "{TOB_CODE}", "kind": "TopOfBook",
      "group": "{TOB_GROUP}", "emit_trades": true, "arbitration": "Sticky",
      "publishers": {{ "derived": {{
        "channels": [{{ "range": [{first}, {last}] }}],
        "ports": {{ "mktdata": {TOB_MKTDATA}, "refdata": {TOB_REFDATA} }}
      }} }}
    }},
    {{
      "venue": "{VENUE}", "category": "perps", "code": "{MBP_CODE}", "kind": "MarketByPrice",
      "group": "{MBP_GROUP}", "emit_trades": true, "arbitration": "Sticky",
      "publishers": {{ "derived": {{
        "channels": [{{ "range": [{first}, {last}] }}],
        "ports": {{ "mktdata": {MBP_MKTDATA}, "refdata": {MBP_REFDATA}, "snapshot": {MBP_SNAPSHOT} }}
      }} }}
    }}
  ]
}}"#
    )
}

fn allowlist_document() -> String {
    format!(
        r#"{{
  "version": 1,
  "feeds": [
    {{ "code": "{TOB_CODE}", "venue": "{VENUE_ID}", "threshold_ms": 5000, "status": "active" }},
    {{ "code": "{MBP_CODE}", "venue": "{VENUE_ID}", "threshold_ms": 5000, "status": "active" }}
  ]
}}"#
    )
}
