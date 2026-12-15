# Output sinks

The decoded feed is fanned out to one or more **output sinks** (under
[`../src/sinks/`](../src/sinks/)), each an independent consumer of the internal broadcast
running off the ingest hot path, so enabling one never affects the others and a slow/failed
sink can't stall ingest. Every flag also reads from the env var shown.

| Sink | Default | Enable / disable | Config flags (env) |
|------|---------|------------------|--------------------|
| **WebSocket** (`sinks::ws`) | **on when subscribed** | configured unless `--ws-bind` is empty (`--ws-bind ""` disables it); *activated* only when ≥1 market-data feed is subscribed | `--ws-bind` (`WS_BIND`, default `127.0.0.1:8081`) + the `--ws-*` limits |
| **Query API** (`sinks::api`) | **on when subscribed** | configured unless `--api-bind` is empty (`--api-bind ""` disables it); *activated* only when ≥1 market-data feed is subscribed — same condition as the WebSocket sink | `--api-bind` (`DZ_API_BIND`, default `127.0.0.1:9099`) |
| **Hyperliquid-compatible** (`sinks::hyperliquid`) | **on, at loopback** | on unless `--hl-ws-bind` is empty; **not** subscription-gated | `--hl-ws-bind` (`HL_WS_BIND`, default `127.0.0.1:8082`) |
| **Binance-compatible** (`sinks::binance`) | **on, at loopback** | on unless `--binance-ws-bind` is empty; **not** subscription-gated | `--binance-ws-bind` (`BINANCE_WS_BIND`, default `127.0.0.1:8083`) |
| **Kalshi-compatible** (`sinks::kalshi`) | **on, at loopback** | on unless `--kalshi-ws-bind` is empty; **not** subscription-gated | `--kalshi-ws-bind` (`KALSHI_WS_BIND`, default `127.0.0.1:8084`) |
| **Metrics** (`sinks::metrics`) | **off** | on when `--metrics-bind` is non-empty | `--metrics-bind` (`METRICS_BIND`, default empty) |

All four WebSocket sinks accept clients that omit `Origin`, and HTTP or HTTPS origins on
`localhost`, `127.0.0.1`, `[::1]`, or `host.docker.internal` at any port. On a non-loopback bind, the origin may
also match the request's `Host` (case-insensitive, with default ports normalized).
For other browser origins, set `--ws-allowed-origins` to a comma-separated list such as
`https://dashboard.example,https://tools.example:8443`. All three installers pass through
`DZ_WS_ALLOWED_ORIGINS`. The default list is empty. Supply only the scheme and authority.
A path, query, fragment, userinfo, duplicate `Origin` or `Origin: null` receives HTTP 403.

The metrics endpoint is active when its key config value is non-empty. The WebSocket sink and the
query API both ship a non-empty default bind (so each is *configured* unless you clear it), but the
**subscription reconciler** only *activates* either one once this host is actually subscribed to a
market-data feed — so a shreds-only host serves neither and can't collide with an existing `:8081`
or `:9099` service, with no manual config. Both listeners are bound non-fatally: a taken port
disables the sink for that cycle (retried on the next reconcile) but never crash-loops the process
or the DoubleZero tunnel. Running from source without the `doublezero` CLI, gating falls open and
both sinks are active whenever configured. See the main README for the reconciler flags
(`--subscription-refresh-secs`, `--subscription-gating-disable`).

The Hyperliquid-, Binance- and Kalshi-compatible sinks also ship a non-empty default bind, at loopback, but are not gated: each binds once at startup, so a shreds-only host listens on `8082`-`8084` too, and a taken port leaves that sink off, with a warning, until the next restart. None of them renders a frame while no client is connected.

## Hyperliquid-compatible sink

Serves the same market data in **Hyperliquid's own WebSocket schema** instead of
[PROTOCOL.md](../PROTOCOL.md)'s, so an existing Hyperliquid client consumes edge-connect by changing
one URL. It is **on by default at loopback** (`ws://127.0.0.1:8082`), so it needs no flag:

```bash
./target/release/doublezero-edge-connect --iface doublezero1
```

It has no TLS or authentication, so a wildcard bind serves your feeds to anyone who can reach the port. For a client on another host, set `--hl-ws-bind 0.0.0.0:8082` (`HL_WS_BIND`) and firewall the port. An empty value turns the sink off.

It is a **rendering, not a second protocol**: it holds no book of its own, adds no deduplication and
influences no arbitration, reading the same internal broadcast the normalized sink reads. Nothing
about it belongs in PROTOCOL.md, which is the contract for our own protocol. Scoped to the
Hyperliquid venue, its builder-DEX markets such as `xyz:CL` included — `coin` is our `symbol`, and no other venue is rendered. Not subscription-gated
(it has no multicast group of its own to be subscribed to); like the normalized sink, a bind failure
disables it with a warning rather than taking the process down.

Four channels, subscribed with Hyperliquid's own control frame
(`{"method":"subscribe","subscription":{"type":…,"coin":…}}`), acknowledged with a
`subscriptionResponse` echo, and `{"method":"ping"}` answered with `{"channel":"pong"}`:

| Channel | Contract |
|---|---|
| `l2Book` | Snapshot-per-update: every frame carries the whole top-N of both sides, `px`/`sz` as strings and `n` as the resting-order count at that price. Honours `nSigFigs` (2–5), `mantissa` (1, 2 or 5, only at `nSigFigs` 5) and `nLevels` (default 20, clamped to 100). Bids bucket down and asks bucket up, so aggregation never invents a price better than the book holds. |
| `l4Book` | The whole resting book order by order, then order diffs — each carrying the **venue's own order id**. Externally tagged `{"Snapshot":{…}}` / `{"Updates":{…}}`, matching the contract DoubleZero's own Hyperliquid publisher defines. A producer re-baseline arrives as another `Snapshot`, since the channel has no clear. |
| `trades` | Our `trade`, in Hyperliquid's envelope: string price and size, the aggressor side spelled `B`/`A`, and the venue's own `tid`. |
| `bbo` | Our `quote`, in Hyperliquid's envelope: `[bid, ask]`, each `{px, sz, n}` from the quote's price, size and `bid_n`/`ask_n`, with `px`/`sz` as strings, or `null` for an empty side. Sent on each quote and nothing on subscribe; every frame is the whole top of book. |

`bbo` comes from the top-of-book feed only; the MBO book's top never produces it. Each frame replaces the consumer's quote, so two separately arbitrated views of one market would alternate on it. A client receiving both feeds gets `bbo` and `trades` from top-of-book and `l2Book` from MBO, so its quote can briefly disagree with its book's top. With only the MBO feed there is no `bbo`.

**What a stock NautilusTrader client actually gets, and what it does not.** Set
`HyperliquidDataClientConfig.base_url_ws` to this sink and a v1.227.0 Hyperliquid trader receives quotes and trades from the top-of-book feed, and genuine full-depth L2 from the MBO feed, with no adapter change. Nautilus logs and skips a `bbo` with an empty side, as it does against Hyperliquid itself. It **cannot** receive L3: its Rust WebSocket client has
no `l4Book` subscription, so nothing in Nautilus will ever ask for one, and its book path hardcodes
order id `0`. Order-level is available to a client that asks for `l4Book` — our own adapter, or
Nautilus once someone extends it. "Hyperliquid-compatible" does not mean "Nautilus gets L3".

**Pointing hyperliquid-python-sdk at it.** `Info` derives its WebSocket URL from its REST `base_url`, and loads Hyperliquid's metadata over REST when it starts, so it cannot be pointed here whole. Keep it on Hyperliquid's API with `skip_ws=True`, and give it a `WebsocketManager` of its own, which connects to `ws://<host>:8082/ws`:

```python
from hyperliquid.info import Info
from hyperliquid.utils import constants
from hyperliquid.websocket_manager import WebsocketManager

info = Info(constants.MAINNET_API_URL, skip_ws=True)
info.ws_manager = WebsocketManager("http://<host>:8082")
info.ws_manager.start()
info.subscribe({"type": "bbo", "coin": "BTC"}, print)
```

`info.subscribe` still maps names to coins from the metadata `Info` loaded. `bbo`, `trades` and `l2Book` work; the SDK has no `l4Book` subscription.

**Hummingbot: use the adapter, not this sink.** Hummingbot's connector URLs are hard-coded, and its perpetual connector takes funding and mark price from `activeAssetCtx`, which this sink does not serve; Hummingbot ignores the refusal, so both stay at their startup values. It also reads a trade's `hash`, zero here, as the trade ID. [`integrations/hummingbot`](../integrations/hummingbot/) instead swaps the connector's order-book data source for one that reads the normalized WebSocket, and leaves funding, orders and account streams on Hyperliquid.

**What the wire cannot supply.** Hyperliquid's schema describes a venue that also owns the account
model; our input is an order book. A trade's `users` and `hash`, an order's `user`, `timestamp` and
its `triggerCondition`/`orderType`/`tif`/`cloid` block, and `l4Book`'s `height` are emitted as null or
zero so a client written against the publisher still parses the frames — a consumer must not read
meaning into them. In particular `timestamp` is **0, not the book's event time**: stamping the event
time would give every order in a snapshot the same plausible placement time, which a consumer ranking
queue priority or ageing orders would read as real. `l4Book`'s `order_statuses` is always empty for
the same reason. Its order diffs use all three of the publisher's variants: `new` asserts that an
order the recipient does not have is now resting and `update` that one it does have changed size, so a
partial fill is the second and only a genuinely new order is the first. `origSz` is what **this channel
last published** for the order, which is the only prior size the sink can honestly claim: the arbiter
can refuse a change that never reached the wire, so a producer-side prior would describe a book no
consumer here holds. The publisher's own book builder — which inserts a `New` only against a matching
opening order status — is the closest statement of the variants' meaning that exists, but it consumes
the node's raw book diffs rather than this channel, and **there is no reference `l4Book` consumer** in
either source this sink is written against. On `trades`, a print whose aggressor side the venue did not report is **dropped** rather
than guessed: `side` is the one field on that channel a consumer acts on directionally and
Hyperliquid's schema has no "unknown", so the compat tape can be shorter than the normalized one.

`l2Book` publishes a market only once the bridge holds its **complete** book: it replaces a
consumer's book wholesale on every frame, so a market accumulated partway through — before a producer
re-baseline — is withheld rather than published as if it were whole. An `l4Book` **re-baseline is
rendered from the batch itself**, which is the complete book by construction, and never from the
shared accumulator: the arbiter advances that accumulator *before* broadcasting, so a client with a
queue would get a snapshot containing batches it had not applied yet and then apply the older diffs
on top. The one case with no content is the arbiter's degraded re-baseline, a bare `clear`; it still
becomes a `Snapshot`, an empty one, because this channel has no clear of its own and the consumer
must be told to discard.

**A `coin` is not an identity.** The wire symbol is a truncated label and two markets can share one, so
a **book** subscription that resolves to more than one is refused, and each one that is served is
pinned to the market it was bootstrapped from. `trades` and `bbo` are not covered: neither carries a
book to pin against, so two markets sharing a coin still merge under one name. That includes one market published under two Hyperliquid Source IDs at once, which reaches both channels twice. A served book stays pinned if its market moves to another Source ID, and stops updating until the client resubscribes.

Client limits are fixed rather than configurable (64 clients, 256 subscriptions each, 600 inbound
control frames per minute, a 20s heartbeat with a 60s idle reap). Both a text control frame and a
WebSocket `Ping` are charged against the rate limit — it is the sink's load-bearing client bound, and
a channel that bypassed it would let a peer drive an unbounded `Pong` stream. The limit is the one
that matters: a subscribe frame is tens of bytes and can cost a whole book to answer.

**Everything shared across clients is paid once per batch, not once per client.** A single prepare
stage reads the backbone, takes the shared book map's mutex — the one the ingest emit path takes on
every published batch — clones the market's accumulator, folds it, renders the `l4Book` frame, and
fans all of that out; only the per-view `l2Book` rendering stays per client. On the 44,598-order
fixture the clone is ~617 µs held against ~8.9 ms to fold and ~5.2 ms to materialize the order set,
both of which run after the guard drops, so 64 clients cost one clone rather than 64 (~39 ms of
arbiter stall per batch before). It is still O(book) inside a process-wide mutex once per batch, so
enabling this sink on a very large book is a measurable cost to *every* feed's ingest; a
copy-on-write accumulator would remove it and has not been built. A client that lags is
re-bootstrapped on `l4Book` only, at most once every 5s — the re-bootstrap is the most expensive
frame the sink produces, so ungated it is what makes a struggling client lag again — and a second gap
inside that window ends the connection instead.

Observability is `dz_hl_sink_clients`, `dz_hl_sink_messages_total{channel}`,
`dz_hl_sink_dropped_total{reason}` and `dz_hl_sink_folds_total`. There is **no TLS**, as with the
rest of the service surface.

## Binance-compatible sink

Serves the Binance feeds' quotes and trades in **Binance's own market-stream schema**, so a Binance client, such as NautilusTrader's stock Binance data clients, consumes edge-connect by changing its WebSocket base URL. It is **on by default at loopback** (`ws://127.0.0.1:8083`), so it needs no flag:

```bash
./target/release/doublezero-edge-connect --iface doublezero1
```

It has no TLS or authentication, so a wildcard bind serves your feeds to anyone who can reach the port. For a client on another host, set `--binance-ws-bind 0.0.0.0:8083` (`BINANCE_WS_BIND`) and firewall the port. An empty value turns the sink off.

Like the Hyperliquid sink, it is a rendering, not a second protocol. Nothing about it is in PROTOCOL.md, it is not subscription-gated, and a bind failure disables it with a warning.

**The path picks the matching engine.** Both engines list symbols such as `BTCUSDT`, so there is no default path. Below the engine, the paths are Binance's own, and any other path gets a 404, as it would from Binance.

| Path | Engine | Framing |
|---|---|---|
| `/usdsm` or `/usdsm/ws` | USD-margined perpetuals (Source ID 6, `edge-binance-usdsm-tob`) | Bare events, like Binance's `/ws` |
| `/usdsm/stream` | The same | `{"stream":…,"data":…}`, like Binance's `/stream` |
| `/usdsm/public/ws` or `/usdsm/public/stream` | The same, `bookTicker` and `trade` only | As above |
| `/usdsm/market/ws` or `/usdsm/market/stream` | The same, `aggTrade` only | As above |
| `/usdsm/private/ws` or `/usdsm/private/stream` | No stream: Binance serves account data there | As above |
| `/spot`, `/spot/ws` or `/spot/stream` | Spot, read through Binance's JSON interface (Source ID 10, `edge-binance-spotp-tob`) | As above |

`/public`, `/market` and `/private` split USD-M's streams as Binance does. A stream subscribed on the wrong one is refused here, where Binance would acknowledge it and send nothing. Spot has no such split.

Name streams in a `SUBSCRIBE` (`{"method":"SUBSCRIBE","params":["btcusdt@bookTicker"],"id":1}`, acknowledged with `{"result":null,"id":1}`), after `/ws` in the path (`/spot/ws/btcusdt@bookTicker/btcusdt@trade`), or in the query (`/spot/stream?streams=btcusdt@bookTicker/btcusdt@trade`). A numeric segment after `/ws`, which CCXT adds as a connection index, names no stream and is ignored, as Binance ignores it. Each engine serves three streams, at most 1,024 per connection:

| Stream | Frame |
|---|---|
| `<symbol>@bookTicker` | Our `quote`. USD-M sends `e`, `u`, `E`, `T`, `s`, `b`, `B`, `a` and `A`. Spot leaves out `e` and `E`, as Binance's spot frame does, and adds `T`. |
| `<symbol>@aggTrade` | Our `trade`, one execution per frame. |
| `<symbol>@trade` | Our `trade`. |

A `SUBSCRIBE` naming any other stream (`@depth`, `@markPrice`, `@kline_…`, tickers, the all-market streams), or any other method, is refused with `{"code":2,"msg":…}` naming it; an `UNSUBSCRIBE` naming one is simply acknowledged. The refusal carries **no `id`**: NautilusTrader's futures client reads any frame with an `id` as an acknowledgement, and would mark the refused stream subscribed. Nautilus's Rust clients log the refusal as a WebSocket error. Its Python client skips any frame without a `stream`, so there the refusal is silent.

**Subscribe to quotes and trades, not order books.** This sink serves no depth. A Rust node's book stays empty, but a Python node's is worse: it takes Binance's REST snapshot and never receives an update, so it sits frozen beside live quotes from this feed.

**What the feed cannot supply.** These fields are placeholders, and a consumer must not read meaning into them:

- `u`, Binance's book update id, is `0`. The feed carries only its low 32 bits, and Nautilus reads a sequence of `0` as none.
- Each `aggTrade` frame is a single execution: `a`, `f` and `l` all carry Binance's raw trade id, which is also `trade`'s `t`. A consumer therefore sees more prints than Binance's own aggregated stream sends.
- `E` and `T` both carry the venue time in milliseconds, or, when the venue gave none, the time the bridge received the message. Spot quotes never carry one, so spot's `T` is always the receive time.

A print whose aggressor side is unknown is dropped, since `m` has no "unknown", and counted as `dz_binance_sink_dropped_total{reason="unknown_aggressor"}`. An empty side of the book renders as a zero price and size, and Nautilus's Rust spot client logs and skips such a quote. Prices and quantities carry the instrument's declared precision, trailing zeros included, as Binance formats them. Nautilus's Python client takes a value's precision from its string, so `101` beside `100.5` would fail the quote.

**Pointing NautilusTrader v1.231.0 at it.** Instruments still load from Binance's REST API, so leave `base_url_http` at its default; only the WebSocket moves. Leave `api_key` unset on the Rust futures data client: it sends the key to the WebSocket as a header, in clear text over `ws://`.

A Python `TradingNode`:

```python
BinanceDataClientConfig(account_type=BinanceAccountType.USDT_FUTURES, base_url_ws="ws://<host>:8083/usdsm")
BinanceDataClientConfig(account_type=BinanceAccountType.SPOT, base_url_ws="ws://<host>:8083/spot")
```

A Rust node, where spot must run in JSON mode: the default, SBE, is Binance's binary protocol, which this sink does not speak.

```rust
BinanceDataClientConfig { product_type: BinanceProductType::UsdM, base_url_ws: Some("ws://<host>:8083/usdsm".into()), ..Default::default() }
BinanceDataClientConfig { product_type: BinanceProductType::Spot, spot_market_data_mode: BinanceSpotMarketDataMode::Json, base_url_ws: Some("ws://<host>:8083/spot".into()), ..Default::default() }
```

Give each client its engine's base path, nothing more: the Rust futures client reads bare events and silently drops wrapped ones from `/usdsm/stream`, and the Python client appends `/stream` itself.

**Tested with NautilusTrader v1.231.0.** CI runs a Python `TradingNode` configured as above, except that instruments load from a fixture, against `/usdsm` and `/spot`, and checks that quote and trade ticks arrive from the matching engine ([`integrations/nautilus`](../integrations/nautilus/README.md)). The Rust clients are checked only against the frame shapes they parse. What a stock client does not get is depth: DoubleZero carries only Binance's top of book, so order-book subscriptions stay empty or frozen, as above.

**Pointing CCXT at it.** CCXT takes its WebSocket URLs from `urls`. Override them on an instance kept for market data: the same URL also carries the account's user-data stream, which this sink cannot serve, and its listen key would cross the network in clear text. Markets still load from Binance's REST API.

```python
import ccxt.pro as ccxtpro

usdm = ccxtpro.binanceusdm({"urls": {"api": {"ws": {"linear": "ws://<host>:8083/usdsm/ws"}}}})
spot = ccxtpro.binance({"urls": {"api": {"ws": {"spot": "ws://<host>:8083/spot/ws"}}}})
```

Keep the `/ws`: CCXT rewrites it to `/public/ws` or `/market/ws` for each stream. `watchTrades` (`@trade`, or `@aggTrade` with `params={"name": "aggTrade"}`) and `watchBidsAsks` given its symbols (`@bookTicker`) work. `watchTicker` and `watchTickers` read the 24-hour `@ticker` and `@miniTicker`, `watchOrderBook` needs depth and `watchOHLCV` klines, so none of them works: CCXT ignores the sink's refusal and waits without data.

**Pointing python-binance at it.** `BinanceSocketManager` builds every URL from two attributes. Set them on a manager kept for market data, since its `user_socket` and `futures_user_socket` read them too, and leave the client's `time_unit` unset, which the sink refuses:

```python
bm = BinanceSocketManager(client)
bm.STREAM_URL = "ws://<host>:8083/spot/"
bm.FSTREAM_URL = "ws://<host>:8083/usdsm/"
```

Spot's `trade_socket`, `aggtrade_socket`, `symbol_book_ticker_socket` and `multiplex_socket` work, as do USD-M's `aggtrade_futures_socket`, `symbol_ticker_futures_socket` (which is `@bookTicker`) and `futures_multiplex_socket`. That last one defaults to `/market`, so pass `category="public"` for `@bookTicker` or `@trade`.

**Binance's own SDKs** take `ConfigurationWebSocketStreams(stream_url="ws://<host>:8083/usdsm")`, or `/spot`. The USD-M client opens `/public/stream`, `/market/stream` and `/private/stream` at connect and gives up if any of them fails, which is why `/private` is accepted. `binance-sdk-spot` 13.7.0 subscribes to nothing, against Binance itself too: its stream calls look for a connection it never opened.

Client limits are the Hyperliquid sink's: 64 clients, 600 inbound frames per minute, and a 20s heartbeat with a 60s idle reap. Every inbound frame counts against that limit, whatever its kind. A client that falls behind misses messages and is counted rather than disconnected, since every frame is a whole quote or one print; one that stops reading for 60s is disconnected. Observability is `dz_binance_sink_clients`, `dz_binance_sink_messages_total{stream}` and `dz_binance_sink_dropped_total{reason}`. There is **no TLS**.

## Kalshi-compatible sink

Serves Kalshi's event contracts in **Kalshi's own trade-API WebSocket protocol**, so a Kalshi client, such as NautilusTrader 2.0's Kalshi data client, reads edge-connect by changing its WebSocket URL. It is **on by default at loopback** (`ws://127.0.0.1:8084`), so it needs no flag:

```bash
./target/release/doublezero-edge-connect --iface doublezero1
```

It has no TLS or authentication, so a wildcard bind serves your feeds to anyone who can reach the port. For a client on another host, set `--kalshi-ws-bind 0.0.0.0:8084` (`KALSHI_WS_BIND`) and firewall the port. An empty value turns the sink off.

Like the Hyperliquid sink, it is a rendering, not a second protocol. Nothing about it is in PROTOCOL.md, it is not subscription-gated, and a bind failure disables it with a warning. Connect to `ws://<host>:8084/trade-api/ws/v2`, Kalshi's own path; any other path gets a 404. The handshake's signed `KALSHI-ACCESS-*` headers are accepted, never checked and never logged.

**Only event contracts are served**: markets whose definition declares Prediction Binary at the publisher's fixed point, which is the sports, elections and up/down feeds. Kalshi's perpetuals share its Source ID, but Kalshi serves them on a separate margin socket at a per-contract scale. So `/trade-api/ws/v2/margin` gets a 404, and a command naming a perpetual's ticker is refused.

| Channel | Contract |
|---|---|
| `orderbook_delta` | An `orderbook_snapshot` on subscribe and on `get_snapshot`, then `orderbook_delta`, from the market-by-price book (`edge-kalshi-*-mbp`). Requires `market_tickers`. |
| `ticker` | Our top-of-book `quote` (`edge-kalshi-*-tob`), sent on each quote. `send_initial_snapshot` replays each subscribed market's last one, or every market's without `market_tickers`. |
| `trade` | Our `trade`. |
| `market_lifecycle_v2` | Acknowledged, and nothing is ever sent on it. |

**The book.** Kalshi's book lists YES bids and NO bids. Our bid at `p` is a YES bid at `p`. Our ask at `a` is a NO bid at `1 − a`, reported at `a` itself when the subscription sets `use_yes_price`, as NautilusTrader's does. Prices are `price_dollars` strings to four decimals and sizes are `_fp` strings to two, which is Kalshi's fixed point and the feed's, so nothing is rounded.

**A replaced book is sent as deltas, not as a snapshot.** Kalshi sends `orderbook_snapshot` only when a market is subscribed and in answer to `get_snapshot`, and its clients apply no other. So when the bridge re-baselines a book, the sink sends the difference, removals first so that no book in between is crossed or locked: NautilusTrader rejects one that is. Each logical book event takes one `clock`, with one `orderbook_delta` per changed level. A market with no complete book yet gets an empty snapshot, as Kalshi answers a ticker it has no book for, and its levels follow as deltas. The bridge's degraded re-baseline, which carries no levels, empties the book until a whole one arrives.

Two publisher hosts carry each event market, each under its own instrument id. The sink follows one host's book per ticker and switches to the other's when the one it follows stops being whole, or falls silent for 2s while the other publishes; the switch, too, is sent as deltas.

**`seq`** counts every frame on a subscription, `ok` and `unsubscribed` included. A client that falls behind is not disconnected, since NautilusTrader does not reconnect on its own. Its book and trade subscriptions skip one `seq` instead, the gap Kalshi tells clients to answer with `get_snapshot`.

**Refusals use Kalshi's error codes.** The account channels (`fill`, `market_positions`, `user_orders`, `order_group_updates`, `communications`) get code 9, since this feed carries no account. Any other channel gets 8. A perpetual's ticker gets 11. A command over the rate limit gets 27, and the connection stays up.

**What the feed cannot supply.** These fields are placeholders, and a consumer must not read meaning into them:

- `market_id` is the nil UUID.
- `volume_fp`, `open_interest_fp`, `dollar_volume` and `dollar_open_interest` are zero, and `is_block_trade` is false.
- `trade_id` is the bridge's 64-bit trade id written as a UUID, not Kalshi's own.
- `clock` is the sink's own counter, not Kalshi's exchange clock, so it cannot be matched across connections.
- An empty side of a `ticker` is a zero size, at `0.0000` for the bid and `1.0000` for the ask. NautilusTrader reads it as no quote.

A print whose aggressor is unknown is dropped. `update_interval_ms` is ignored, and updates are real-time.

**Pointing NautilusTrader 2.0.0rc9 at it.** Instruments still load from Kalshi's REST API, so leave `base_url_http` and `environment` at their defaults; only the WebSocket moves. The data client will not connect without a key, and it signs only the WebSocket handshake. Over `ws://`, a real key's signed headers could be replayed against Kalshi while their timestamp is accepted. Give it a throwaway Ed25519 key instead (`openssl genpkey -algorithm ed25519`), with any key id, since the sink verifies nothing:

```rust
KalshiDataClientConfig { api_key_id: Some("throwaway".into()), private_key: Some(pem.into()), base_url_ws: Some("ws://<host>:8084/trade-api/ws/v2".into()), instrument_ids, ..Default::default() }
```

Client limits: 64 clients, 600 inbound frames per minute, 4,096 markets per subscription, and a `heartbeat` Ping every 10s with a 60s idle reap. `get_snapshot` is not counted as a frame but per market named, up to 4,096 a minute, so a client can recover every book it holds after a gap. Observability is `dz_kalshi_sink_clients`, `dz_kalshi_sink_messages_total{type}` and `dz_kalshi_sink_dropped_total{reason}`. There is **no TLS**.

## Metrics (Prometheus)

The metrics endpoint exposes the bridge's internal counters and gauges in the Prometheus text
format at `GET /metrics` (with a `GET /` / `GET /healthz` liveness probe). It is **off by default**;
give it a bind address to turn it on:

```bash
./target/release/doublezero-edge-connect --iface doublezero1 --metrics-bind 127.0.0.1:9090
# then: curl -s localhost:9090/metrics | grep '^dz_'
```

It is the one "sink" that does **not** consume the broadcast — it serves the metric registry on
demand, fully off the ingest hot path. Metrics are recorded regardless of whether the endpoint is
enabled; the flag only controls whether they can be scraped. There is **no TLS** (as with the rest
of the service surface) — terminate at a reverse proxy if you expose it beyond a trusted network.

Exported series (all prefixed `dz_` / `dz_ws_` / `dz_shred_`, plus the standard Linux `process_*`):
ingest reception per feed (datagrams, bytes, socket errors, idle rejoins, feed up/stale,
datagram-sequence events); the arbiter emit stage (messages broadcast, quotes/trades dropped by dedup,
future/zero-timestamp quotes); the WebSocket sink (connected clients, connections accepted/rejected,
messages sent, slow-client lags, inbound control messages, rate-limit/idle disconnects); and the
shred forwarder (received/dropped per group, processed/parsed/forwarded/dropped, sigverify outcomes,
dedup tracked slots, per-destination sends). Labels are deliberately low-cardinality (`venue`,
`group`, `dest`, and small fixed enums — **never per-symbol**).

The WebSocket sink implements the [PROTOCOL.md](../PROTOCOL.md) v1 surface: on connect it
replays the instrument snapshot (precision first) then the latest depth per symbol, then streams
quotes/trades/midpoints/depth, with optional per-client subscribe/unsubscribe filtering (by `venue`,
`symbol`, `channel` and message `type`, with a replay scoped to each new subscription) and
heartbeat/limit enforcement.

It binds loopback (`127.0.0.1:8081`) by default. It has no TLS or authentication, and the container runs host networking, so a wildcard bind is reachable off the host and serves your feeds to anyone who connects. For an engine on another host, set `--ws-bind 0.0.0.0:8081` (`WS_BIND`) and firewall the port.

> **Note:** when running via the installer one-liner, set these as env vars before the pipe (or
> with `docker run -e`). `WS_BIND=""` (disable the sink) **does** go through the installer —
> `WS_BIND` is forwarded whenever it is set, including set-but-empty — and the installer runs a
> host-side port preflight that flags a taken WS port before starting the container. A taken port
> is non-fatal regardless: the bridge logs the bind failure and runs without the sink. See
> [Configure](../README.md#configure-override-the-one-liner).

## Query API (`/v1`)

A read-only, JSON-over-HTTP query API (`sinks::api`) sits beside the WebSocket and metrics sinks. It
answers from state the bridge already maintains — the instrument catalog, a rolling one-hour history
of OHLCV candles and recent prints, the MBO/MBP book replay state, and per-venue feed health — and
never mutates anything: every route is a `GET`.

```bash
./target/release/doublezero-edge-connect --iface doublezero1 --api-bind 127.0.0.1:9099
curl -s localhost:9099/v1/products | jq .
```

Routes: `GET /v1/products` (catalog; optional `limit`/`cursor` paging — unset `limit` returns every
product in one response, no page size imposed unless asked), `GET /v1/products/{id}` (one product's identity/registry
fields), `GET /v1/products/{id}/ticker` (recent trades + best bid/ask), `GET
/v1/products/{id}/candles` (OHLCV, `granularity`/`limit` query params), `GET /v1/products/{id}/book`
(order book), `GET /v1/best_bid_ask` (best bid/ask, optionally narrowed with a comma-separated
`product_ids` query param), `GET /v1/status`
(per-venue feed health plus history-store stats), and [`GET /v1/race`](#get-v1race). `{id}` is `SOURCE:SYMBOL` (e.g. `HYPERLIQUID:BTC`),
with an `#<channel>.<instrument_id>` suffix needed only where a bare symbol collides across markets.
The [`doublezero-edge`](../README.md#query-market-data-the-doublezero-edge-cli) CLI is a thin client
over this surface.

**Best bid and ask come from a book first, then the latest top-of-book quote.** `ticker` and `best_bid_ask` answer from the product's market-by-price book, else its market-by-order `depth`, and for a product with neither, from its latest top-of-book quote. The bridge keeps that quote only with `--quote-map` (`DZ_QUOTE_MAP`) on. Without it, a product carried only on a top-of-book feed, such as every Binance product, or Hyperliquid on a host not subscribed to its market-by-order feed, has no bid or ask: `ticker` reports both as `null` and `best_bid_ask` leaves the product out. Each answer names its `origin`, `book` or `quote`. Only a quote answer carries an age, `as_of_ns`, when the bridge received it, in nanoseconds as a string; a book answer carries none. A book answers first even when its feed has gone silent or it is not yet re-baselined, so a fresh quote can go unused while a stale book answers. A quote can be stale too: it is kept until its channel resets, ends its session or leaves the channel filter, so a top-of-book feed that goes silent or is unsubscribed keeps answering with its last quote. A product's `status` on `/v1/products` says whether its engine is online.

**Candles cover a rolling one hour, in memory, and do not survive a restart.** The history buffer
(`src/history.rs`) is a bounded per-product set of 1-second OHLCV buckets plus a ring of recent
prints, fed from the post-arbiter broadcast — so every print arriving here is already deduplicated on
`trade_id` and gated by the tape leader, one copy per print — with **no persistence of any kind**: the
window is gone the moment the process restarts. Every `candles` response carries its own `retention`
block (`window_seconds`, `oldest`/`newest`, `truncated`, `held`), so a caller can tell a full window
from a `limit`-truncated one without guessing — and, via `held`, a product the store still tracks
(genuinely no trades in the window) from one it no longer tracks at all (evicted for capacity, or
never seen), which otherwise look like the same empty response. Every `book`/depth response carries
a `coverage` block with the same honesty (`complete: false` rather than a guess whenever the served
levels might not be all of them).

`book_complete` on a product is the WebSocket bootstrap's view of that market. Present only for a
market with a `book`; `false` means a subscriber connecting now receives no `book`/`order_book`
bootstrap for it and none of its book frames until it completes, while quotes and trades keep flowing.
`status` is venue-level and reads `online` throughout, so this is the field to check. `true` can lead the bootstrap by one open event: a subscriber joining mid-event waits for that event to close. It should read
`false` for at most about one slot; one stuck at `false` is worth reporting, together with
`dz_book_bootstrap_withheld` if the metrics endpoint is on.

```bash
curl -s localhost:9099/v1/products | jq '.products[] | select(.book_complete == false) | .product_id'
```

**The catalog is not necessarily every instrument the feed defines.** A product is listed in
`/v1/products` once its Source ID is known: immediately, for a publisher whose reference data carries
its own Source ID; only after its first price, for a publisher whose reference data carries no Source
ID of its own (see PROTOCOL.md's [*A symbol appears only once its Source ID is
known*](../PROTOCOL.md#a-symbol-appears-only-once-its-source-id-is-known)). Both publisher generations
can be live on the same host at once, so a defined-but-never-traded instrument on the latter kind of
publisher is legitimately absent from the catalog while every instrument from the former kind appears
up front.

**Loopback (`127.0.0.1:9099`) by default, and that default is load-bearing.** The container runs host
networking, so a wildcard bind here would be genuinely reachable off the host — and this surface has
**no authentication and no TLS**, same as the rest of the service surface. Terminate at a reverse
proxy if it must be exposed beyond a trusted network. Configure the proxy to send a loopback
`Host` header to this listener.

Activation mirrors the WebSocket sink exactly: *configured* by a non-empty `--api-bind`
(`--api-bind ""` disables it outright), *activated* by the subscription reconciler only once this
host is subscribed to ≥1 market-data feed, and bound non-fatally — a taken port disables the API for
that reconcile cycle rather than crash-looping the tunnel.

### `GET /v1/race`

How often DoubleZero delivered first against each [public input](input-sources.md), and by how much, per raced symbol and per venue. Everything is cumulative from `since_ns`, which is process start. `venues` is empty when no public input is on.

```json
{
  "since_ns": 1795132800000000000,
  "venues": [{
    "venue": "HYPERLIQUID",
    "public_input": { "up": true, "reconnects": 0 },
    "quotes": RACE,
    "trades": RACE,
    "symbols": [{ "symbol": "BTC", "status": "racing", "quotes": RACE, "trades": RACE }]
  }]
}
RACE = { "won": { "edge": 0, "public": 0 },
         "lead_ns": { "edge": { "p50": null, "p99": null }, "public": { "p50": null, "p99": null } } }
```

- `quotes.won` counts quote ticks by which input delivered the tick first, the rule of `dz_quote_ticks_won_total`: a tick the public input never delivers is an edge win. `trades.won` counts trade ids by whose copy was admitted first. A quote judged on its `Venue Update ID` is not counted, as on that metric, so a venue whose edge quotes carry one reads `0` for both.
- `lead_ns` is how far ahead the winner was when the other input's first copy arrived, keyed by the winner: p50 and p99, within about 9%, and `null` with no samples.
- A symbol counts only while its public subscription is confirmed and past the venue's replay of earlier state, so only while its input is connected. A venue's figures are its symbols' merged.
- Venues are sorted by name, and symbols keep their configured order. Phoenix races trades only, so it has no `quotes`.

| `status` | Meaning |
|---|---|
| `pending` | The public subscription is not confirmed yet, or the edge has defined none of the venue's instruments yet. That is startup. |
| `racing` | The subscription is live and the edge defines the symbol. Counts accrue only in this state. |
| `no_edge` | The subscription is live, but the edge does not deliver this symbol to this host: the venue's catalog has instruments but the input resolves this symbol to none of them, or it has none 30 s after the input first connected. It moves to `racing` if the edge later defines the symbol. |
| `refused` | The venue rejected the name, so it is not subscribed again until restart. See [Inputs](input-sources.md). |

## Admin surface (`/admin`)

The one **mutating** surface in this crate (`sinks::admin`), deliberately kept off `/v1` so that
stays provably read-only. It is **on by default at loopback** (`--admin-bind` / `DZ_ADMIN_BIND`,
`127.0.0.1:9098`; set empty to disable it outright) and — unlike the WebSocket sink and the query
API — is **not subscription-gated**, which is the property the whole surface hangs on: an operator
must be able to inspect a channel filter before anything is subscribed, and to diagnose a host that
is subscribed to nothing at all.

| Route | |
|---|---|
| `GET /admin/channels` | The channel filter in force, and which publishers/channels it **admits** (not which receivers are running — `GET /v1/status`'s `channels` block reports real liveness) |
| `POST /admin/channels?channels=<spec>` | Replace the channel filter, validated by the same parser `--channels` uses at startup. Applies on the reconciler's next tick |
| `GET /admin/diagnostics` | Tunnel/subscription/activation state plus one verdict — below |

### `GET /admin/diagnostics`

Answers "why is nothing being served?" on the one host where nothing else can: `/v1` activates only
once a market-data feed is subscribed, so on a host whose tunnel never came up it is not listening
and every query fails with a transport error while `docker ps` shows a healthy container.

The response is cached state plus a pure function — no shell-out on the read path. The reconciler
already runs `doublezero status --json` every `--subscription-refresh-secs` for activation; this
reports the session fields it was previously discarding (`session_status`, `tunnel_name`,
`user_type`, `current_device`, `lowest_latency_device`, `metro`, `network`), the subscribed group
codes split into market-data / shred / other, the running receivers with their real liveness, which
sinks are up, the resolved feed-registry document, and the process block. Reading them **cannot**
move activation: every field is optional and additive, and `multicast_groups` remains the sole
input to what runs.

`diagnosis` is an ordered ladder over that state, each rung reached only once the one above it is
ruled out — so a host with no `doublezero` CLI is never reported as a broken tunnel:

| `code` | |
|---|---|
| `pending` | No poll has completed yet |
| `dz_cli_missing` | No `doublezero` CLI (running from source); gating falls open |
| `daemon_unreachable` | `doublezero status` failed — quotes what it printed, usually `Please start the doublezerod service.` |
| `tunnel_down` | A session reports a status, and none of them is `BGP Session Up` |
| `tunnel_state_unknown` | The document parsed but carried no session status this build recognizes — "not up" is a claim the snapshot cannot support |
| `no_market_data_subscriptions` | Tunnel up, but no subscribed group matches a feed this build serves |
| `subscribed_no_traffic` | Receivers running, none delivering — usually a default-deny host firewall on `doublezero1` |
| `no_receivers_running` | Feeds were expected to run but none does: `--feed`/`--publisher-port`/the channel filter excluded every publisher of a subscribed row |
| `gating_disabled` / `ok` | Nothing to fix |

A receiver actually delivering packets is proof the tunnel is up, so the two tunnel rungs are
skipped outright in that case: one upstream rename of `session_status` must not report
`tunnel_down` fleet-wide and send every healthy host to reconnect a tunnel that was never down. A
transient `doublezero status` failure keeps the last good session and code data rather than blanking
it — `last_ok_at_unix` reports how stale it is, and only a successful poll stamps it (`cli_missing`
and `gating_disabled` run no status call, so they leave it unset rather than dating an empty
document to now).

A `doublezero latency --json` read is reported under `latency` (device code/IP, reachability,
min/avg/max ns) with its own `latency_at_unix`. Bounded at 20s and killed on overrun — it runs
inline in the reconciler's tick, so a stall would otherwise stop receivers being respawned as well
as freezing the diagnostic. Probed every 5 minutes rather than every tick — it
is active measurement against every device, while what it reports (a device nearer than the one
this host is on) moves with topology — and the last result is carried across the ticks that skip
it. `null` means never probed; `[]` means probed and nothing answered.

`doublezero-edge diagnose` renders this. It only reports: the retry the `tunnel_down` rung names is
`doublezero connect multicast` inside the container.

### Guards on the mutating route

`POST /admin/channels` requires an `X-DZ-Admin-Request` header (any value) and refuses a request
body. The header is not authentication — this surface has none — it rules out a request a browser
page on the same host could have caused by accident, which a `<form>` cannot produce. `GET` routes
are exempt: requiring it on the diagnostics read would make the one command a stuck operator most
needs harder to run than `curl`.

`GET /admin/diagnostics` is read-only but is the most informative route here (device/metro names,
subscribed group codes and their multicast IPs, the probed devices' codes and IPs, every
configured bind, the feed-registry URL). A non-loopback bind exposes it to anyone who can reach the port.

On loopback binds, admin and the query API require `Host` to name `127.0.0.1`, `[::1]`, or
`localhost`. The query API also accepts `host.docker.internal` for Docker Desktop.
The port is optional and may differ from the listener port, as with SSH local forwarding.
Caddy forwards the client's `Host` by default. In front of a loopback `/v1` or `/admin`,
set `header_up Host localhost` in the `reverse_proxy` block so the upstream receives
`Host: localhost`. A forwarded public hostname receives `403 Forbidden`. Metrics accepts service hostnames on every bind.
