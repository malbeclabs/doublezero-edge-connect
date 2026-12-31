//! Test support for the market-data routes: a server over a fixed snapshot, a snapshot holding
//! one instrument in each state a route has to answer for, a way to mark the host connected, and a
//! minimal HTTP client for the server.

use std::{
    io::{Read, Write},
    net::{SocketAddr, TcpStream},
    sync::Arc,
    time::Duration,
};

use serde_json::Value;

use crate::{
    ingest::{
        channel_state::{HostLink, LinkView},
        feeds::FeedKind,
        quote_map::{Bbo, QuoteSource},
    },
    market_data::{
        build::SnapshotReader,
        native::Links,
        routes::{terms_link, RouteConfig},
        selfdesc::{Files, IndexUrls},
        server::{spawn_server, ServerConfig},
        snapshot::{
            ChannelId, ChannelState, ExpectedCode, HostState, InstrumentEntry, MarketDataSnapshot,
            Retired, SnapshotParts, VenueParts,
        },
    },
    model::{now_ns, BookKey, SourceKey},
};

/// The base URL [`route_config`] links from.
pub const BASE_URL: &str = "https://md.example";
/// The terms URL [`route_config`] links every response to.
pub const TERMS_URL: &str = "https://md.example/terms";

/// The route configuration [`spawn`] serves with: links from [`BASE_URL`], a docs page and
/// [`TERMS_URL`], and the self-describing files built from them.
pub fn route_config() -> RouteConfig {
    let urls = IndexUrls {
        links: Links {
            base: BASE_URL.into(),
            docs: Some("https://docs.example/md".into()),
            attribution: "https://doublezero.xyz".into(),
        },
        status: None,
        terms: TERMS_URL.into(),
    };
    RouteConfig {
        files: Files::new(&urls),
        links: urls.links,
        terms_link: terms_link(TERMS_URL),
    }
}

/// Start the server on `127.0.0.1:0` over `snapshot`, which never changes, with the default
/// configuration and [`route_config`]. The server runs until the process exits.
pub fn spawn(snapshot: MarketDataSnapshot) -> SocketAddr {
    let cfg = ServerConfig {
        routes: Arc::new(route_config()),
        ..ServerConfig::new(SocketAddr::from(([127, 0, 0, 1], 0)))
    };
    spawn_server(cfg, SnapshotReader::fixed(snapshot))
        .expect("start the market-data test server")
        .0
}

/// Record a `doublezero status` read just now that shows the session up and `codes` subscribed, as
/// the reconciler does on each tick. For tests that run ingest and the builder in-process, where
/// there is no CLI to read and nothing else writes the link. Its age still counts against
/// `ReadinessConfig::link_max_age_ns`.
pub fn connect(link: &HostLink, codes: &[&str]) {
    link.store(LinkView {
        detected_at_ns: now_ns(),
        session_up: Some(true),
        subscribed_codes: codes.iter().map(|c| c.to_string()).collect(),
        detail: None,
    });
}

/// The served venue whose lists are complete, holding every instrument below.
pub const VENUE: &str = "hyperliquid";
/// A served venue whose only code has not registered, so its lists are still filling: any symbol
/// is `Unknown { lists_complete: false }`.
pub const FILLING_VENUE: &str = "kalshi";
/// [`VENUE`]'s quote currency, which its reference symbols end in. [`VENUE`] alone is on the
/// reference surface.
pub const QUOTE_CURRENCY: &str = "USDC";
/// A venue whose only feed is retired: any symbol is `Retired`.
pub const RETIRED_VENUE: &str = "phoenix";

/// A quote received a second ago on a live channel that has stayed live since.
pub const FRESH: &str = "BTC";
/// On the same live channel, with no quote: a market nobody is quoting.
pub const QUIET: &str = "ETH";
/// On the same live channel, with a quote from before its current live run began.
pub const STALE: &str = "SOL";
/// On a warm channel the allowlist marks halted.
pub const HALTED: &str = "HALT";
/// On a channel that is not warm (`retry_after_s` 7), while the live channel's instruments are
/// found.
pub const NOT_WARM: &str = "COLD";
/// Two entries share it.
pub const AMBIGUOUS: &str = "DUP";
/// Listed by a retired feed of [`VENUE`].
pub const RETIRED: &str = "OLD";

/// The fixture's Source ID and category, for building keys of its entries.
pub const SOURCE_ID: u16 = 1;
pub const CATEGORY: &str = "hl-perps";

/// The key of a fixture entry on `channel`.
pub fn key(channel: u8, instrument_id: u32) -> BookKey {
    (
        SourceKey::new(SOURCE_ID, Arc::from("HYPERLIQUID")),
        Arc::from(CATEGORY),
        channel,
        instrument_id,
    )
}

const S: u64 = 1_000_000_000;
const TOB: &str = "edge-hyper-hl-tob";
const MBO: &str = "edge-hyper-hl-mbo";

fn channel(code: &str, kind: FeedKind, ch: u8, now: u64) -> ChannelState {
    ChannelState {
        code: Arc::from(code),
        venue: Arc::from(VENUE),
        category: Arc::from(CATEGORY),
        kind,
        channel: ch,
        live_at_ns: now,
        live_since_ns: now - 60 * S,
        receiver_up: true,
        threshold_ms: 5_000,
        warm: true,
        list_complete: true,
        halted: false,
        retry_after_s: 5,
    }
}

fn entry(symbol: &str, key: BookKey, channels: Vec<ChannelId>) -> InstrumentEntry {
    InstrumentEntry {
        key,
        venue: Arc::from(VENUE),
        symbol: Arc::from(symbol),
        ambiguous: false,
        quote_currency: Arc::from("USDC"),
        price_exponent: -2,
        qty_exponent: -3,
        tick_size: 1,
        quote: None,
        last_trade: None,
        quote_source_ts_ns: 0,
        channels,
        retiring: None,
        asset_class: None,
    }
}

fn quote(as_of_ns: u64) -> Option<Bbo> {
    Some(Bbo {
        bid: Some((100.25, 1.5)),
        ask: Some((100.5, 2.0)),
        source: QuoteSource::Tob,
        as_of_ns,
        wire: None,
    })
}

fn retired(code: &str, venue: &str, instruments: &[&str]) -> Retired {
    Retired {
        code: Arc::from(code),
        venue: Arc::from(venue),
        reason: Arc::from("rights withdrawn"),
        date: Arc::from("2026-11-30"),
        source_id: None,
        category: None,
        channels: Vec::new(),
        instruments: instruments.iter().map(|s| Arc::from(*s)).collect(),
    }
}

/// A ready snapshot built just now, with one instrument in each state: [`FRESH`], [`QUIET`],
/// [`STALE`], [`HALTED`], [`NOT_WARM`], [`AMBIGUOUS`] (twice) and [`RETIRED`] on [`VENUE`], plus
/// [`FILLING_VENUE`] and [`RETIRED_VENUE`]. Channels 0 to 2 are [`VENUE`]'s top-of-book channels
/// (live, live, not warm) and 3 its halted book channel. To test a host that is not ready, change
/// `host` or `built_at_ns` on the result.
pub fn fixture() -> MarketDataSnapshot {
    MarketDataSnapshot::from_parts(fixture_parts())
}

/// [`fixture`]'s parts, for a test that adds entries, channels or venues before indexing them.
pub fn fixture_parts() -> SnapshotParts {
    let now = now_ns();
    let live = channel(TOB, FeedKind::TopOfBook, 0, now);
    let cold = ChannelState {
        warm: false,
        retry_after_s: 7,
        ..channel(TOB, FeedKind::TopOfBook, 2, now)
    };
    let halted = ChannelState {
        halted: true,
        ..channel(MBO, FeedKind::MarketByOrder, 0, now)
    };
    let channels = vec![
        live.clone(),
        channel(TOB, FeedKind::TopOfBook, 1, now),
        cold,
        halted,
    ];

    let entries = vec![
        InstrumentEntry {
            quote: quote(now - S),
            quote_source_ts_ns: now - S - 1_000,
            ..entry(FRESH, key(0, 1), vec![0])
        },
        entry(QUIET, key(0, 2), vec![0]),
        InstrumentEntry {
            quote: quote(live.live_since_ns - S),
            ..entry(STALE, key(0, 3), vec![0])
        },
        entry(HALTED, key(0, 4), vec![3]),
        entry(NOT_WARM, key(2, 5), vec![2]),
        entry(AMBIGUOUS, key(0, 10), vec![0]),
        entry(AMBIGUOUS, key(1, 11), vec![1]),
    ];

    let registered = |code: &str| ExpectedCode {
        code: Arc::from(code),
        registered: true,
        channels: Vec::new(),
    };
    SnapshotParts {
        seq: 1,
        built_at_ns: now,
        host: HostState {
            dz_connected: true,
            warmed_up: true,
            interval_ns: 250_000_000,
        },
        index: Arc::from(&b"market data index\n"[..]),
        entries,
        channels,
        retired: vec![
            retired("edge-hyper-hl-old", VENUE, &[RETIRED]),
            retired("edge-phoenix-tob", RETIRED_VENUE, &["SOL"]),
        ],
        venues: vec![
            VenueParts {
                venue: Arc::from(VENUE),
                codes: vec![registered(TOB), registered(MBO)],
            },
            VenueParts {
                venue: Arc::from(FILLING_VENUE),
                codes: vec![ExpectedCode {
                    registered: false,
                    ..registered("edge-kalshi-perps-mbp")
                }],
            },
        ],
        reference: vec![(Arc::from(VENUE), Arc::from(QUOTE_CURRENCY))],
        cold: Vec::new(),
    }
}

/// A response as read off the wire by [`send`].
#[derive(Debug)]
pub struct Resp {
    pub status: u16,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}

impl Resp {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(n, _)| n.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }
    pub fn count(&self, name: &str) -> usize {
        self.headers
            .iter()
            .filter(|(n, _)| n.eq_ignore_ascii_case(name))
            .count()
    }
    pub fn json(&self) -> Value {
        serde_json::from_slice(&self.body).expect("a JSON body")
    }
    pub fn cache(&self) -> &str {
        self.header("cache-control").expect("a Cache-Control")
    }
}

/// Write `raw` to the server at `addr` and read the response until it closes the connection.
pub fn send(addr: SocketAddr, raw: &str) -> Resp {
    let mut s = TcpStream::connect(addr).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    s.write_all(raw.as_bytes()).unwrap();
    let mut out = Vec::new();
    let _ = s.read_to_end(&mut out);
    let end = out
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .expect("a head")
        + 4;
    let head = std::str::from_utf8(&out[..end]).unwrap();
    let mut lines = head.trim_end().split("\r\n");
    let status = lines
        .next()
        .unwrap()
        .split(' ')
        .nth(1)
        .unwrap()
        .parse()
        .unwrap();
    let headers = lines
        .map(|l| {
            let (n, v) = l.split_once(": ").unwrap();
            (n.to_string(), v.to_string())
        })
        .collect();
    Resp {
        status,
        headers,
        body: out[end..].to_vec(),
    }
}

/// `method target` over HTTP/1.1, closing the connection after the response.
pub fn request(addr: SocketAddr, method: &str, target: &str) -> Resp {
    send(
        addr,
        &format!("{method} {target} HTTP/1.1\r\nHost: md.example\r\nConnection: close\r\n\r\n"),
    )
}
