//! When the WebSocket sink's shared serializer falls behind the backbone, the book batches it drops
//! reach no client, and no client's own queue reports it. Each must still end on the book the
//! arbiter folded, through a `clear`-led re-baseline rather than deltas applied to a stale book.
//!
//! Drives `Arbiter` and `sinks::ws::serve` as both the Linux bridge and the forwarder's
//! `dz-feed-bridge` wire them, for a price-level `book` and an order-level `order_book` market.

use std::{
    net::{IpAddr, Ipv4Addr, SocketAddr},
    sync::{Arc, Mutex},
    time::Duration,
};

use doublezero_edge_connect::{
    ingest::{
        arbiter::{Arbiter, Transport, TRADE_DEDUP_WINDOW},
        feeds::ArbitrationMode,
    },
    metrics::metrics,
    model::{
        lock, BookAccumulator, BookAction, BookChange, BookKey, BookReplay, BookSide, BookSnapshot,
        FeedMessage, NormalizedBook, SourceKey,
    },
    sinks::ws::{self, WsConfig},
};
use futures_util::{SinkExt, StreamExt};
use serial_test::serial;
use tokio::{net::TcpStream, sync::broadcast};
use tokio_tungstenite::{tungstenite::Message, MaybeTlsStream, WebSocketStream};

type Client = WebSocketStream<MaybeTlsStream<TcpStream>>;

const VENUE: &str = "KALSHI";
const SYMBOL: &str = "KXBTCPERP";
const CATEGORY: &str = "perps";
const CHANNEL: u8 = 2;
const INSTRUMENT: u32 = 41;
/// The backbone's capacity. A burst longer than this, emitted with no await between batches,
/// overflows the serializer while every client's prepared ring stays roomy.
const BACKBONE: usize = 8;
const BURST: u64 = BACKBONE as u64 * 3;

#[derive(Clone, Copy)]
enum Kind {
    Levels,
    Orders,
}

fn market() -> BookKey {
    (
        SourceKey::new(0, VENUE.into()),
        CATEGORY.into(),
        CHANNEL,
        INSTRUMENT,
    )
}

fn publisher() -> Transport {
    Transport::Edge(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)))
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

struct Bridge {
    kind: Kind,
    arbiter: Arbiter,
    tx: broadcast::Sender<Arc<FeedMessage>>,
    books: BookSnapshot,
    addr: SocketAddr,
    srv: tokio::task::JoinHandle<anyhow::Result<()>>,
    ts: u64,
}

impl Bridge {
    /// The arbiter and sink over one backbone, with the market baselined.
    async fn start(kind: Kind) -> Self {
        let (tx, _) = broadcast::channel(BACKBONE);
        let books: BookSnapshot = Arc::new(Mutex::new(BookReplay::default()));
        let mut arbiter = Arbiter::new(tx.clone(), TRADE_DEDUP_WINDOW);
        arbiter.set_book_replay(books.clone());
        if let Kind::Orders = kind {
            arbiter.set_mode(VENUE, ArbitrationMode::Coordinated);
            arbiter.set_book_synced(&market(), publisher(), true);
        }
        let listener = ws::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        let cfg = WsConfig {
            heartbeat: Duration::from_secs(30),
            idle_timeout: Duration::from_secs(60),
            max_clients: 8,
            max_subs: 8,
            max_inbound_per_min: 600,
            broadcast_capacity: 1024,
            lag_repair_min_interval: ws::LAG_REPAIR_MIN_INTERVAL,
            bootstrap_release_deadline: ws::BOOTSTRAP_RELEASE_DEADLINE,
        };
        let srv = tokio::spawn(ws::serve(
            listener,
            tx.clone(),
            Arc::new(Mutex::new(Default::default())),
            Arc::new(Mutex::new(Default::default())),
            books.clone(),
            cfg,
        ));
        let mut bridge = Self {
            kind,
            arbiter,
            tx,
            books,
            addr,
            srv,
            ts: 1_000,
        };
        let seed = bridge.change(0);
        bridge.emit(vec![clear_both(), seed], true);
        bridge
    }

    /// The `i`th distinct change: a new level, or a new resting order.
    fn change(&self, i: u64) -> BookChange {
        let (price, order_id) = match self.kind {
            Kind::Levels => ((400 + i) as f64 / 1_000.0, 0),
            Kind::Orders => ((40 + i % 5) as f64 / 100.0, i + 1),
        };
        BookChange {
            action: BookAction::Update,
            side: BookSide::Bid,
            price,
            size: (i + 1) as f64,
            order_id,
        }
    }

    fn emit(&mut self, changes: Vec<BookChange>, last: bool) {
        self.ts += 1;
        let book = NormalizedBook {
            batch_id: None,
            venue: VENUE.into(),
            source_name: VENUE.into(),
            source_id: 0,
            symbol: SYMBOL.into(),
            channel: CHANNEL,
            instrument_id: INSTRUMENT,
            category: CATEGORY.into(),
            order_level: matches!(self.kind, Kind::Orders),
            changes,
            snapshot: false,
            last,
            source_ts_ns: self.ts,
            recv_ts_ns: self.ts,
            kernel_rx_ts_ns: 0,
            ws_send_ts_ns: 0,
        };
        self.arbiter
            .emit(FeedMessage::Book(book), publisher(), CATEGORY);
    }

    /// More batches than the backbone holds, with no await: the serializer cannot run until it
    /// has already lost some, and the folded book holds them all.
    fn burst(&mut self) {
        for i in 1..=BURST {
            let c = self.change(i);
            self.emit(vec![c], i == BURST);
        }
    }

    fn matches(&self, client: &BookAccumulator) -> bool {
        lock(&self.books)
            .get(&market())
            .is_some_and(|c| c.same_state(client))
    }

    async fn connect(&self) -> Client {
        tokio_tungstenite::connect_async(format!("ws://{}", self.addr))
            .await
            .expect("connect")
            .0
    }
}

/// Every text frame until the client has been quiet for 300ms, book frames applied to `book` the
/// way a consumer applies them.
async fn drain(ws: &mut Client, book: &mut BookAccumulator) -> (Vec<NormalizedBook>, Vec<String>) {
    let (mut books, mut other) = (Vec::new(), Vec::new());
    while let Ok(Some(msg)) = tokio::time::timeout(Duration::from_millis(300), ws.next()).await {
        let Ok(Message::Text(text)) = msg else {
            continue;
        };
        match serde_json::from_str::<FeedMessage>(&text) {
            Ok(FeedMessage::Book(b) | FeedMessage::OrderBook(b)) => {
                book.apply(&b);
                books.push(b);
            }
            _ => other.push(text.to_string()),
        }
    }
    (books, other)
}

fn clear_led(b: &NormalizedBook) -> bool {
    b.changes.first().map(|c| c.action) == Some(BookAction::Clear)
}

async fn converges_after_a_serializer_loss(kind: Kind) {
    let mut bridge = Bridge::start(kind).await;
    let mut ws = bridge.connect().await;
    let mut client = BookAccumulator::new(SYMBOL.into());
    let (boot, _) = drain(&mut ws, &mut client).await;
    assert_eq!(boot.len(), 1, "the connect bootstrap");

    let m = metrics();
    let (serializer, client_lags) = (m.ws_serializer_lagged.get(), m.ws_client_lagged.get());
    bridge.burst();
    // Nothing else for this market after the loss: the client is woken by the loss alone.
    let (after, _) = drain(&mut ws, &mut client).await;
    assert!(
        m.ws_serializer_lagged.get() > serializer,
        "the burst overflowed the serializer"
    );
    assert_eq!(
        m.ws_client_lagged.get(),
        client_lags,
        "the client's ring did not overflow"
    );
    assert!(
        after.first().is_some_and(clear_led),
        "no delta may reach the client before its re-baseline: {after:?}"
    );
    assert!(bridge.matches(&client), "converged on the canonical book");

    let c = bridge.change(1_000);
    bridge.emit(vec![c], true);
    let (live, _) = drain(&mut ws, &mut client).await;
    assert_eq!(
        live.len(),
        1,
        "a post-loss delta, applied on the repaired book"
    );
    assert!(!clear_led(&live[0]));
    assert!(bridge.matches(&client));

    bridge.srv.abort();
}

#[tokio::test]
#[serial]
async fn a_book_client_converges_after_a_serializer_loss() {
    converges_after_a_serializer_loss(Kind::Levels).await;
}

#[tokio::test]
#[serial]
async fn an_order_book_client_converges_after_a_serializer_loss() {
    converges_after_a_serializer_loss(Kind::Orders).await;
}

/// The loss lands inside a logical event the client has started buffering. Nothing of that event
/// may reach it before the re-baseline, which replaces the half it holds.
#[tokio::test]
#[serial]
async fn a_loss_inside_a_multipart_event_is_rebaselined_whole() {
    let mut bridge = Bridge::start(Kind::Levels).await;
    let mut ws = bridge.connect().await;
    let mut client = BookAccumulator::new(SYMBOL.into());
    drain(&mut ws, &mut client).await;

    let open = bridge.change(500);
    bridge.emit(vec![open], false);
    let (opened, _) = drain(&mut ws, &mut client).await;
    assert!(
        opened.len() == 1 && !opened[0].last,
        "the event's first batch"
    );

    bridge.burst();
    let (after, _) = drain(&mut ws, &mut client).await;
    assert!(
        after.first().is_some_and(clear_led),
        "no batch of the event may precede the re-baseline: {after:?}"
    );
    assert!(client.pending_empty());
    assert!(bridge.matches(&client));

    bridge.srv.abort();
}

/// One loss, two clients: overlapping filters re-baseline each market once, and a quote-only client
/// is owed no repair and sees no book.
#[tokio::test]
#[serial]
async fn overlapping_filters_rebaseline_once_and_a_quote_client_not_at_all() {
    let mut bridge = Bridge::start(Kind::Levels).await;
    let mut books_ws = bridge.connect().await;
    let mut quotes_ws = bridge.connect().await;
    let mut client = BookAccumulator::new(SYMBOL.into());
    let mut ignored = BookAccumulator::new(SYMBOL.into());
    drain(&mut books_ws, &mut client).await;
    drain(&mut quotes_ws, &mut ignored).await;
    for sub in [r#"{"venue":"KALSHI"}"#, r#"{"type":"book"}"#] {
        let msg = format!(r#"{{"method":"subscribe","subscription":{sub}}}"#);
        books_ws
            .send(Message::Text(msg.into()))
            .await
            .expect("send");
    }
    let quote_sub = r#"{"method":"subscribe","subscription":{"type":"quote"}}"#;
    quotes_ws
        .send(Message::Text(quote_sub.into()))
        .await
        .expect("send");
    drain(&mut books_ws, &mut client).await;
    drain(&mut quotes_ws, &mut ignored).await;

    let repairs = metrics().ws_lag_repairs.get();
    bridge.burst();
    let quote = r#"{"type":"quote","venue":"KALSHI","symbol":"KXBTCPERP","bid":0.5,"ask":0.6,
        "bid_size":1.0,"ask_size":1.0,"source_ts_ns":1,"recv_ts_ns":1}"#;
    let quote: FeedMessage = serde_json::from_str(quote).expect("quote");
    bridge
        .tx
        .send(Arc::new(quote))
        .expect("the serializer is subscribed");

    let (after, _) = drain(&mut books_ws, &mut client).await;
    assert!(after.first().is_some_and(clear_led), "{after:?}");
    assert_eq!(
        after.iter().filter(|b| clear_led(b)).count(),
        1,
        "one re-baseline, however many filters match"
    );
    assert!(bridge.matches(&client));

    let (books, other) = drain(&mut quotes_ws, &mut ignored).await;
    assert!(books.is_empty(), "a quote-only client is sent no book");
    assert!(
        other.iter().any(|t| t.contains(r#""type":"quote""#)),
        "{other:?}"
    );
    assert_eq!(
        metrics().ws_lag_repairs.get(),
        repairs + 1,
        "the book client's pass alone"
    );

    bridge.srv.abort();
}

/// A loss while no client is attached is behind the first client to attach: its bootstrap already
/// holds the lost batches, so it gets that one baseline and no repair.
#[tokio::test]
#[serial]
async fn a_first_client_after_an_unwatched_loss_is_bootstrapped_once() {
    let mut bridge = Bridge::start(Kind::Levels).await;
    tokio::time::timeout(Duration::from_secs(2), async {
        while bridge.tx.receiver_count() == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the serializer subscribes");
    let serializer = metrics().ws_serializer_lagged.get();
    bridge.burst();
    tokio::time::timeout(Duration::from_secs(2), async {
        while metrics().ws_serializer_lagged.get() == serializer {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the serializer lost the burst");

    let repairs = metrics().ws_lag_repairs.get();
    let mut ws = bridge.connect().await;
    let mut client = BookAccumulator::new(SYMBOL.into());
    let (boot, _) = drain(&mut ws, &mut client).await;
    assert_eq!(boot.len(), 1, "one baseline, no second replay: {boot:?}");
    assert!(bridge.matches(&client));
    assert_eq!(metrics().ws_lag_repairs.get(), repairs);

    bridge.srv.abort();
}
