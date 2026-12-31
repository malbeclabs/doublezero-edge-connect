# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this is

`doublezero-edge-connect` ingests one or more DoubleZero (DZ) Edge **binary multicast** feeds,
decodes them, runs the reference-data subscriber state machine, and re-serves normalized market
data over a **WebSocket** in an engine-agnostic JSON protocol. It speaks four edge-feed-spec
feeds, each selected per feed by `FeedKind` in `src/ingest/feeds.rs`:
**Top-of-Book & Trades** (magic `0x445A` -> `quote`/`trade`), **Midpoint** (magic `0x4D44` ->
`midpoint`), **Market-by-Order** (magic `0x4444`; the bridge reconstructs the L3 book and
re-serves it both as full-state `depth` and as the order-level incremental **`order_book`**, carrying
the venue's own `order_id`), and **Market-by-Price** (magic `0x4442`; the bridge
reconstructs the price-aggregated book and re-serves it as the incremental `book`; the
`edge-kalshi-perps-mbp` and `edge-phoenix-mbp` rows select it, both on live groups). Each feed maps to one venue. The
input (multicast/binary) is an implementation detail; the *only* external contract is the
WebSocket output, fully specified in
**PROTOCOL.md** (v1). Any engine that speaks WebSocket + JSON consumes it via a thin adapter; the
consumer is not part of the protocol.

## Commits & authorship

- **Never attribute commits or code to Claude/Anthropic (or any AI).** No
  `Co-Authored-By: Claude`, no "Generated with Claude Code" trailers in commit messages or
  PR bodies, and no AI-attribution comments in source. Commits and code read as the human
  author's own work.

## Commands

```bash
cargo build --release
cargo test                 # codec round-trip + refdata subscriber state machine
cargo test quote_round_trip # run a single test by name
cargo clippy --all-targets

# Run against the built-in DZ Edge feeds (all of them by default):
sudo sysctl -w net.core.rmem_max=268435456   # allow a large SO_RCVBUF (recommended)
./target/release/doublezero-edge-connect --iface doublezero1
./target/release/doublezero-edge-connect --feed Hyperliquid   # only specific venues
```

All CLI flags also read from env vars (`DZ_FEEDS`, `DZ_IFACE`, `WS_BIND`, etc. — see the
`Args` struct in `src/main.rs`). Logging is via `tracing` with `RUST_LOG` env-filter; unset it
defaults to `warn,doublezero_edge_connect=info` (our crate at `info`, deps quiet at `warn`).

## Architecture

A WS-server task plus **one receiver task per publisher of each active feed** share a single
`tokio::sync::broadcast` channel of `Arc<FeedMessage>` (the fan-out backbone — `Arc`-wrapped so a
per-subscriber delivery is a refcount bump, not a deep clone of the message) and a mutex-protected
`InstrumentCatalog`. `main.rs` selects the *candidate* feeds (`--feed`, or all of
`ingest::feeds::FEEDS` by default), builds the shared `Arbiter` around the broadcast `Sender`, and
hands everything to the **subscription reconciler** (`ingest::reconcile`), which is the single
activation authority: it decides *which* of those feeds (plus the WS sink and the shred forwarder)
actually run, based on what the host is subscribed to. `main.rs`'s top-level `select!` then awaits
the reconciler plus the independently-spawned public WS inputs and metrics endpoint; the
process exits only if one of those tasks panics. A venue-compatible sink whose task ends is logged,
counted (`dz_venue_sink_exits_total`) and left off.

**Activation is subscription-driven and dynamic** (`ingest::reconcile` + `ingest::subscriptions`):
the reconciler polls the host's multicast subscriptions from `doublezero status --json` every
`--subscription-refresh-secs` and reconciles the running task set — spawning receivers for
newly-subscribed feeds, aborting ones that go away, bringing the **WS sink up only when ≥1
market-data feed is subscribed** (bound non-fatally: a taken port disables the sink but never
crash-loops the tunnel), and restarting the shred forwarder when its subscribed source set changes.
It is **default-on with fail-open**: no `doublezero` CLI (running from source) → the static
always-on set; a transient CLI error → keep current activations. `--subscription-gating-disable`
forces the static model. A single feed dying no longer exits the process — the reconciler respawns
it on the next tick.

Ingest has **two inputs** that converge on one shared `arbiter` before the broadcast:
the always-on DZ Edge **multicast** receivers, and optional **public WebSocket** inputs (off by
default) that backstop the edge feed — Hyperliquid (`ingest::ws_input`, quotes + trades) and
Phoenix (`ingest::phoenix_input`, trades only). Both inputs emit the same `FeedMessage`s and
race in the arbiter's one per-`(venue, symbol)` floor (see `ingest/arbiter.rs` below), so
cross-transport duplicates collapse and the public copy fills in only when the edge gaps.

Modules are grouped by role under `src/`:
- **`ingest/`** — the input→`FeedMessage` pipeline: `feeds`, `receiver`, `processor`, `book`,
  `pricebook` (the price-keyed sibling of `book`), `authority`,
  `health` (per-receiver liveness aggregated to the venue-level `status`/`dz_feed_up`),
  `subscriber`, `arbiter`, `authority` + `path_race` (the single-path `book` gate and the cross-path trade
  matcher its re-election runs on), the **`subscriptions`** detector + **`reconcile`** activation loop (which
  decide what runs — see Architecture above), the optional public inputs (`public_input`
  scaffolding + `ws_input`/`phoenix_input` venues), and the codecs (`codec`, `codec_common`,
  `codec_midpoint`, `codec_mbo`, `codec_mbp`). Intra-pipeline references use `crate::ingest::*`; this half knows
  nothing about how the data is re-served.
- **`sinks/`** — the output features, each off the hot path so one never affects another: `ws`
  (WebSocket, on by default at loopback), `api` (read-only `/v1` query API), `metrics` (Prometheus `/metrics`,
  off by default), `admin` (the one mutation path in this crate — see below), `hyperliquid` (the
  same data in Hyperliquid's own schema, on by default at loopback), `binance` (Binance's quotes and trades in
  Binance's own schema, on by default at loopback) and `kalshi` (Kalshi's event contracts in Kalshi's own
  schema, on by default at loopback). A new feature is a sibling module here + a spawn in `main.rs`.
- **`shred/`** — the Solana **shred forwarder** (peer of `ingest/`/`sinks/`, separate from the
  market-data pipeline — no `FeedMessage`, no WebSocket, no market-data decode). Joins the DoubleZero
  `edge-solana-*` shred multicast groups, combines them, and fans each raw datagram out to local
  UDP destinations. Pipeline: N receiver tasks → bounded `mpsc<ShredPacket>` → 1 forwarder task →
  fan-out `send_to` → M destinations. The single forwarder is the deliberate seam where the
  dedup/sigverify state lives (no cross-task sharing); receivers stay dumb (recv → push bytes). It
  reuses `ingest::receiver::{bind_multicast, wait_for_interface_ip}` (now `pub`) rather than
  duplicating socket plumbing. `shred/discovery.rs` shells out to `doublezero multicast group list`
  and prefix-selects the source groups. Activate-on-discovery; off when no source group is found.
  **Sigverify + dedup (`--shred-rpc-url`):** with an RPC URL the forwarder forwards exactly one
  valid copy of each shred; without one it forwards everything (the bare behaviour). The forwarder
  threads each datagram through `parse` → leader lookup → `dedup`:
  - **`shred/parse.rs`** — pure decoder pulling signature/variant/`slot`/`index` and the signed
    message (legacy payload, or recomputed merkle root) from a raw datagram. ⚠️ **Offsets +
    merkle layout are transcribed from the agave shred format and NOT validated against a live
    `edge-solana-*` hexdump** — same draft status `codec_midpoint` had (`codec_mbo` is now
    validated, #4). Round-trip tests pin self-consistency only. Validate against a captured datagram
    before trusting sigverify.
  - **`shred/verify.rs`** — ed25519 (`ed25519-dalek`) of the signature over the signed message;
    any malformed input fails verification rather than panicking.
  - **`shred/leader.rs`** — slot→leader from a Solana RPC (`getLeaderSchedule`/`getEpochInfo`),
    cached per epoch, refreshed by an off-hot-path task. `leader(slot)` returns `None` when the
    schedule isn't loaded / slot is out of epoch, which makes the forwarder **fail open**.
  - **`shred/dedup.rs`** — `DedupWindow`: bounded, prefer-valid window keyed by `(slot, index,
    type)`. `decide()` is the unit-tested gate: duplicate of a winner → drop with no sig check;
    no leader → forward (fail open, no record); else verify → valid forwards + records, invalid
    drops but leaves the key open. Eviction is a cheap slot range-drop trailing the tip by
    `--shred-dedup-window-slots`.
- **`market_data/`** — response semantics for the public quote server, as **pure functions**
  that `native_routes` (`GET /v1/quote`, `GET /v1/markets`, over `params`' strict parsing) renders
  through. Top-level rather than under `sinks/` because the quote server and `sinks::api`
  will both render through it. `response`: quote `Freshness`, the `Cache-Control` per `CachePolicy` (`max-age=0`
  on every public policy, since `s-maxage` binds only the CDN and a browser would otherwise reuse a
  lookup's `404`), the RFC 9457 `ProblemKind` catalog and the fixed origin headers. Only lookup
  answers are cached, never a `400`, which can come from a request part outside the CDN key; every
  header value is a `&'static str`, so no feed or request text reaches a header — with one
  exception, a `308`'s `Location`, which `native_routes` sends for a valid request whose values
  arrived percent-encoded: it is the configured base plus the decoded values, and `params` refuses
  (never redirects) a value holding any byte `params::link_safe` rejects, which is also the set the
  links leave unencoded, so no location can loop or carry a line break — at the origin; a cached
  `308` stays loop-free only while the CDN and the proxy key on the query as sent, never on a
  percent-decoded one. `routes::finish` is the
  only place the common headers and the terms `Link` are added. `near_match`:
  "did you mean" hints at a bounded cost per request, because the `404` that carries them is public
  — the edit distance is banded to `|i - j| <= 2` (a query sharing a long prefix with every symbol
  never trips the early exit) and the scan stops at `MAX_CELLS`; unbudgeted, the worst case was
  8.5 ms per request.
  `native`: the native response bodies, built on `response`'s types — the one problem catalog;
  extend it there rather than adding a second type. The
  `<source_id>:<category>:<channel>:<instrument_id>` id is accepted in its one canonical spelling
  only; `FreshnessReport`; decimal and RFC 3339 formatting; the quote, markets and ambiguous-instrument
  bodies and their links. Links come only from configured URLs, never from a request, so a body
  depends on nothing outside the cache key; `detail` never carries feed text. `sinks::api` renders
  its decimals through `native::decimal`, so the two surfaces format alike.
  `selfdesc` serves `GET /`, `/openapi.json`, `/llms.txt` and `/robots.txt`: the three files are
  reviewed text compiled in, with only the base URL (the OpenAPI `servers` and the prefix of
  every `llms.txt` link, so neither depends on where it was fetched from), the terms URL and the
  docs/status/terms links inserted at start-up, and the index is rendered by the builder on each
  allowlist load, never from the catalog.
  ⚠️ `openapi.json` must describe `routes::ROUTES` exactly — paths, each route's parameters (the
  table's third column, plus `client`) and every `ProblemKind` slug — and `selfdesc`'s tests fail
  on any drift, so a route or parameter change edits the document in the same PR. Those tests
  also validate the document against the OpenAPI 3.1 meta-schema (vendored in
  `tests/fixtures/openapi-3.1/`), every response the routes give against the document (status,
  content type, required headers, body, and the parameters of a `200`/`308`), and run each
  **named example** against a test server, which must answer `200`. Parameter examples that share
  a name form one request, so a required parameter must carry every example name its operation
  uses. The validator is `boon`, not `jsonschema`: from 0.48 `jsonschema` turns on `serde_json`'s
  `float_roundtrip`, so every test build would parse floats unlike the release.
  ⚠️ **The builder (`build::assemble`) serves only what a channel's *listing instances* list.**
  Each `channel_state::InstanceCell` carries the ids of its completed manifest (`listed`, frozen at
  completion, cleared by a reset or a newer manifest). A channel's listing instances are its live
  ones, or, with none live, the most recently live one that holds a list (on a flat row only while the whole row is
  silent: a channel that goes quiet while its siblings stream is no longer sent, or was named once
  by a forged datagram). Warmth, `list_complete`, the market-by-price baselined check, which
  catalog entries are served and so which count toward a `409`, all come from those alone, because
  the catalog only inserts and every definition is unauthenticated: judged over the whole catalog,
  one stale or forged entry held a channel cold or a real symbol ambiguous until restart. A forged
  instance still counts while it is live, which the unauthenticated wire cannot rule out; that
  includes one heartbeating on an unused channel id of a flat row, which keeps the row live and so
  keeps its silent channels from serving their last lists. A channel no instance has completed is
  warming up: its entries are not served but answer `not-warm` with the channel's `Retry-After`
  (`snapshot::ColdEntry`). ⚠️ An entry the completed lists leave out answers `not-listed`, a `404`
  that is **never cached** (`CachePolicy::NoStore`): usually a delisting, but a forged complete list
  can displace the real one, and a cached `404` would outlive it. The published list also
  grows when a definition under its manifest arrives after the count was reached, or one stray
  definition completing it early would hide the real id that follows. A zero-count manifest
  completes a **derived** row's published channel: Kalshi announces zero for a league out of
  season (and the processors force `Valid=1`). On a flat row, which declares no channel ids, it
  completes a channel only while a sibling channel of the row lists something: alone, a zero proves
  nothing and would let a cold host answer a cacheable `404`. A derived row ignores
  instances outside its published channels; a flat row ignores a channel none of whose listing
  instances completed once nothing on it is live.
  `reference` + `reference_routes` are the **reference surface**, `/{venue}/api/v3/{route}`: the
  same snapshot under the structure of Binance's spot REST API, a translation that adds no state.
  `routes::route` tries `ROUTES` first and sends only a path of that shape there, so the reference
  paths stay out of `ROUTES` and `/openapi.json`, which describe the native API. ⚠️ **Every answer
  on such a path carries a `{"code", "msg"}` body with one of that API's own codes**, the server's
  own `404`/`405`/`429`/`500` included (`server_problem` and `shed_response` choose by the request's
  path), because its clients branch on `code` and an unknown code or a problem body breaks them; a
  head that does not parse has no path and keeps the problem. A path that is no route is never
  cached, and an unknown venue only when spelled as a venue id can be, so a path a CDN normalizes
  cannot store a `404` under a live key. A venue is on the surface only when every allowlist entry
  of its id sets `reference`, and the loader then requires **one** quote currency across them
  (`MarketDataSnapshot::reference_currency`): a reference symbol is the venue symbol plus that
  currency verbatim (`kPEPEUSDC`), and only a venue symbol of `[A-Za-z0-9]+` takes part, so one of
  several currencies could not be stripped. Public text about this surface never claims
  compatibility with that API or its clients.
- **root** — `model` (shared wire types/clocks/snapshots) and `main`.
- **`integrations/hummingbot/`** — a Python adapter outside the crate, a consumer of PROTOCOL.md like any other. `use_doublezero` replaces a Hummingbot connector class's private `_create_order_book_data_source` when a V2 script is imported, which Hummingbot does before it builds connectors, so that connector's books and trades come from the normalized WebSocket. ⚠️ Only a pair's first book may reach Hummingbot as a `SNAPSHOT`: its tracker replays its last 32 diffs over every later snapshot whatever their update ids (`OrderBookMessage.__lt__` makes the `bisect` return 0), so re-baselines go out as diffs and the hourly REST snapshot is never requested. Because it depends on a private method, `.github/workflows/hummingbot.yml` runs its tests and an end-to-end script in each supported Hummingbot release's image.
- **`integrations/nautilus/`** — no adapter, only an end-to-end test: `.github/workflows/nautilus.yml` runs each supported NautilusTrader release's stock Python Binance data client against the built bridge's `sinks::binance`, fed by a stub publisher, so a change anywhere on that path is checked against a real consumer.

- **`ingest/registry.rs` + `ingest/registry.json`** — the feed registry as **data**. The rows are a
  JSON document resolved once at startup from one of three sources in precedence order —
  `--feed-registry-url` (the precursor to reading the DoubleZero ledger, which drops in as a fourth
  `Origin`), `--feed-registry <path>` (a bind-mounted file), else the `include_str!`-ed built-in copy
  — parsed, validated, expanded and **leaked into `'static`**, which is what keeps `FeedKey`, the
  metric labels and every `&'static str` field unchanged downstream. ⚠️ **Never add a published set of
  channels, port base or group `code` as a Rust constant.** Those numbers live in a publisher
  inventory that changes without our involvement (the same allocation was decided four times upstream in dated
  specs, each reversing the last), and compiling them in makes every upstream change a rebuild while
  making a stale copy invisible — a wrong port binds a socket that stays silent. **A rejected document
  degrades or refuses depending on where it came from, and the asymmetry is the point:** a `Url`
  failure of *any* kind (unreachable, malformed, a `version` this build predates, a validation error)
  warns and falls back to the built-in copy, because a remote registry is infrastructure that moves
  underneath a running fleet and — since resolution is startup-only — refusing would not kill the
  fleet when the document changed but each process at its next reschedule, far from the cause; a host
  that is *up* serving one new field must never be worse than one that is down. A `File` (an
  operator's explicit instruction about this one container) or the built-in copy is **fatal**.
  The binary's own `clap` default for `--feed-registry-url` is empty (running from source reaches
  no network); the **image** bakes in the hosted URL as a `Dockerfile` `ENV` instead, so it stays
  inspectable via `docker inspect` and overridable with `-e` without a rebuild either way — a `File`
  origin wins only when the URL is empty, so an operator combining a bind-mounted file with the
  image must clear `DZ_FEED_REGISTRY_URL` too (`scripts/connect.sh` does this automatically when
  `DZ_FEED_REGISTRY` is set and the operator hasn't set a URL of their own). `Loaded::log_resolved`
  is the one place that announces which document actually won (`"feed registry resolved"`,
  `origin`/`version`/`rows`/`receivers`); `connect.sh` greps it after startup and echoes it, since
  the URL-failure fallback above is silent by design and that log line is the only signal.
  **The document that URL serves is not this file.** It is assembled by `malbeclabs/infra`'s
  `scripts/feed-registry` from the venue fragments its `feeds/manifest.toml` lists, and republished
  every 30 minutes; that aggregator is its only publisher. This repo published `registry.json` to
  the same key for one merge (#161, removed again): the two pipelines overwrote each other, and the
  copy here was the older one — `tiredsolid` where the ledger now says `edge-hyper-hl-*`, no
  `xyz-perps` — so a host restarting in between got stale codes. `registry.json` is therefore the
  **compiled-in last-known-good** only: keep its rows in step with the hosted document by hand, and
  add a venue to the hosted document through a publisher fragment and the manifest, never here.
  ⚠️ **Any** document change an already-deployed binary rejects at parse or validation must be
  released, and the fleet upgraded, *before* it reaches a fragment or the manifest: that is the
  republish.
  A `sources` assignment a deployed binary cannot resolve is one instance of that class, not the
  class — the `version` check is an equality test rather than a floor, and `kind`/`arbitration` are
  closed enums whose unknown variant fails the parse of the whole document — and every one of them
  degrades that host to its built-in copy, losing the rest of the republish with it. The
  aggregator's validation cannot catch the class either: it checks the rules it knows, not every
  deployed binary. `docs/self-hosting.md` states the rule.
  There is deliberately **no `deny_unknown_fields`** anywhere in the module — same rule as
  `doublezero-edge/src/types.rs` — so an additive upstream change is ignored and reported by path at
  `warn`, never rejected; a *missing required* field stays fatal, so a typo cannot quietly default.
  Validation covers the structural per-row rules (a non-empty `code`, a `category` of `[a-z0-9-]+`,
  which the market-data instrument id carries, a `venue` that `sources::source_ids_of` resolves, base ports unique within a row, a non-empty published set, no port
  overflow, and a **port shape matching the protocol** — `MarketByPrice`/`MarketByOrder` bind three
  port roles, `TopOfBook`/`Midpoint` two, which is what turns a misspelled optional `snapshot` key
  from a
  silently two-port block whose book never syncs into a startup error) **and the six cross-row
  invariants** — `(venue, category, kind)` uniqueness,
  one arbitration mode per **venue** (the granularity `Arbiter::set_mode` keys on, so disagreement
  cannot resolve last-write-wins by document order), `emit_trades` agreeing with
  `reconcile::tape_rank_is_some`, global `(group, port)` uniqueness, and **one venue per
  `MarketByOrder` category** (a departing receiver releases its publishers' book standing by
  category — the one scope it and the `MarketKey` provably share, see
  `Arbiter::forget_publisher_books` — so two venues carrying that kind under one category would have
  each exit release the other's live paths), plus **one declared `source_id` per `(venue,
  category)`** (tape ownership and the book authority key on that pair, never on the Source ID, so
  two engines declared in one universe would let one row mute the other's trades). The first four used to be
  `#[cfg(test)]` assertions over the built-in document, which stopped being sufficient the moment a
  document could be supplied at runtime. The rest is upstream policy this process cannot verify.
  `publishers` is a tagged union: `explicit` lists port blocks verbatim, `derived` carries a published
  set of channels plus per-role bases and expands to `base + channel_id` on every port role (one
  channel is an
  independent state machine — its own `Reset Count`, sequence series, manifest seq and snapshot cycle
  — so one channel is one `FeedPublisher` and one receiver task); a published set that repeats an id
  collapses it and says so. There is **no hot reload**: books and reference data are keyed to the
  topology in effect when they were built.
- **`ingest/feeds.rs`** — the registry **types** plus the one accessor. `feeds()` returns the rows
  installed by `feeds::init` (called once from `main` before any receiver spawns); the backing
  `OnceLock` is deliberately **not** `pub`, so a consumer reading it directly is a compile error
  rather than a silently-missing row. Each `Feed` is one multicast group mapped to one
  venue, with a group `code` (`edge-hyper-hl-tob`/`edge-phoenix-tob` — the identifier `doublezero status` reports,
  matched by the reconciler), a `FeedKind` (which protocol) and **N `FeedPublisher` rows**, one per
  publisher mirroring the feed, each with its own `FeedPorts` block (`TwoPort` for TOB/Midpoint, or
  `ThreePort` adding a snapshot port for MBO). One receiver task runs per publisher. A publisher's
  identity is its **base port** (`FeedPublisher::base_port()`, the block's mktdata port) — the
  `publisher` metric label, the log field and the reconciler/health task-key component; there are
  deliberately no host names in the registry. Add a row to the **document** to ingest another venue
  (rows for the other feeds are added once their live endpoints are known). `--feed
  <venue>` selects a subset of venues and `--publisher-port <port>` narrows the publishers within
  each (base ports are unique per feed, **not** across feeds); consumers then filter by venue over
  the WS. `emit_trades` is a static **capability** claim only — which claiming row actually serves a
  venue's tape is the reconciler's runtime decision (see `reconcile.rs`), because a venue's rows can
  ride separate groups with separate codes. The two **Kalshi** perps rows (`edge-kalshi-perps-tob` TOB
  `233.84.178.3:31000/41000`, `edge-kalshi-perps-mbp` MBP `233.84.178.4:32000/42000/52000` — **all three rows'
  ports confirmed against live captures on 2026-08-09**, after all three were found misprovisioned
  (see the port-provenance note in `registry.json`) — both `Sticky`, both
  claiming the tape) are exactly that case. Both groups are **live and activated** (testnet and
  mainnet, confirmed 2026-08-07), so a host subscribed to either code activates the row. ⚠️ A `code`
  that does not match its live group fails **silently** — no warning, no failed bind, just a
  permanently-zero `dz_receiver_up`. ⚠️ **No test can catch that**, and one used to claim it did:
  `feeds::tests::the_kalshi_rows_expand_consistently_with_the_document` (formerly named
  `..._match_the_deployment`) asserts the document against literals written beside it — the code
  agreeing with itself. It catches a later edit that moves a value, never a value that was wrong when
  written. On 2026-08-09 **all three rows** were found on ports no publisher sends to, each carrying a
  sibling row's block, with the build green throughout. **The external check is a packet capture** —
  run it whenever a row is added or a port moves. **PORT PROVENANCE**, the rule that check exists to
  serve: a port in that document is a claim about a machine outside this process, so it is verified
  from *outside* — by capture, or by the publishers' own deployment inventory — or the row is marked
  unverified in its `notes`. Never from prose that describes an allocation; read the values the
  publisher actually renders. And the authoritative fleet list is the **feed-capture recorder**
  inventory in the private infra repo, **not** the publisher deployment inventory: the latter covers
  only a subset of the hosts on a group, and sourcing the table from it alone is what left five
  blocks unbound and the bridge ingesting about a third of the group's datagrams. (The rule used to
  live in the document's own notes; it moved here when those notes were rewritten for the operators
  who read them — `registry.json` states what a subscriber needs, this states how we verify it.)
  Hyperliquid is two universes on four groups — `hl-perps` (`edge-hyper-hl-tob`/`-mbo`, the native
  perps) and `xyz-perps` (`edge-hyper-xyz-*`, the XYZ builder DEX) — each row one port block shared
  by three publishers; it replaced the one `tiredsolid` group of eleven blocks. Neither row declares
  a `source_id`, although the wire now separates them: on 2026-11-24 a mainnet-beta host's
  `/v1/products` listed all 76 `xyz:` markets under ID 7 and all 121 native ones under ID 1, with no
  symbol under both. A third **Kalshi** row
  (`edge-kalshi-sports-mbp`, group `233.84.178.20`, MBP, `Sticky`, claiming the tape) carries a *disjoint* universe
  under the same Source ID — hence its own `category` (`events`: sport is one kind of event
  market and the row carries more than sport, while the group `code` stays the ledger's
  `edge-kalshi-sports-mbp`) — and is the one `derived` row: 31 channels
  (ids 10-29, 39-48, 49) expanded to `34000`/`44000`/`54000 + id`, confirmed against the publishers'
  own deployment inventory on 2026-08-09. `33000`/`43000` is the **top-of-book sibling's** base, and a
  market-by-price row built on it joins the right group and receives nothing, which reads as a dead
  publisher rather than as a misconfiguration — this row carried those bases until that check. A
  second publisher takes the same published set with every id offset by **+100** and the ports untouched: the
  port names the league, so a subscriber binds one socket per league and hears both publishers on it,
  while `channel_id` names the league *and* the publisher so the two are sequenced separately. Never argue that the
  universes are separate because their `channel_id` ranges do not overlap — the allocation is
  mid-migration, the numbering is owned upstream and nothing here enforces it; the `category` is the
  only thing that separates them. Each expanded `FeedPublisher` records the `channel` it came from
  (`None` on an explicit block) — the fact the channel filter below is built on. The two **Binance**
  rows are the first venue where **several Source IDs share one name**: USD-margined perps
  (`edge-binance-usdsm-tob`, group `233.84.178.23`, Source ID 6, category `usdsm`) and spot read
  through its JSON interface (`edge-binance-spotp-tob`, `233.84.178.35`, Source ID 10, category
  `spotp`; Source ID 8, spot over SBE, has been shut down since 2026-10-20), both `BINANCE`, both
  Top-of-Book on the **same** `30001`/`30002` block, both `Sticky` and claiming the tape.
  ⚠️ spotp's quotes carry **no Source Timestamp**, only a `Venue Update ID`, so the arbiter dedupes
  them in the ID regime and `sinks::binance` renders `T` from `recv_ts_ns`. Nothing in the name, kind or
  port tells them apart, so each row declares its **`source_id`** (see `ingest/health.rs`) and the
  per-receiver metrics carry `category`; the two engines list overlapping symbols (`BTCUSDT`), which
  is what the WS `source_id` subscription filter exists for, and the `#channel.instrument` product-id
  suffix separates them only if
  their `(channel, instrument_id)` pairs differ, which no capture has confirmed; where they collide,
  `products::render_ambiguous` names the category instead. ⚠️ The USD-margined row's ports come from the publisher's deployment inventory and are **not yet
  confirmed by capture** — its `notes` say so until PORT PROVENANCE's check passes; spotp's were
  confirmed by a 2026-10-30 capture beside a subscribing bridge. Only the
  compiled-in rows carry `source_id` today: the hosted rows are copied from the publisher's fragments,
  which gain it separately, and until then they report at the name-level `(BINANCE, None)` key.
- **`ingest/channel_filter.rs`** — the **channel filter**: which channels of an activated feed this
  process decodes (`--channels`/`DZ_CHANNELS`, e.g. `edge-kalshi-sports-mbp=10,11`). It is an **allowlist**, not a
  threshold — the old name, "floor", implied a minimum, which is backwards: it restricts a set, and
  every unmentioned feed keeps admitting everything. Sits between the two filters either side of it
  — `reconcile` picks which *feeds* run, `sinks::ws`'s `SubFilter` picks what one *client* receives —
  and is process-global and ops-owned, since it scopes books, history and CPU for everyone. It acts
  **only** where the publisher derives a port per channel: an excluded channel is never bound and the
  kernel discards its traffic before userspace, which is why it costs nothing and is the reason that
  derivation exists upstream. Narrowing a row whose publishers bind one base port **flat** is
  **refused at startup**, not implemented as a datagram-header test: there `channel_id` identifies
  mirrors, so every publisher carries the complete universe and narrowing would give up redundancy
  without reducing a single decoded message. Keyed **by group code, never globally** (one global flag
  would filter to a league and silently half-blind an unrelated mirrored feed), and takes **numeric
  ids only** — channel *names* live in the publisher's inventory by design and a copy here would
  drift exactly as four superseded port allocations did. Every id is validated against the **loaded
  document's** published set and an unknown id or code is fatal at startup, because a channel filter that
  silently filters nothing is worse than one that refuses to start. Parsed once in `main`; the
  reconciler consumes it as an *input* to the desired receiver set (`feed_keys`), so `reconcile`
  remains the single activation authority and its spawn/abort diff is unchanged. **Two mechanisms,
  one validator:** `--channels`/`DZ_CHANNELS` only sets the *initial* value of a shared
  `Arc<Mutex<ChannelFilter>>`; `sinks::admin`'s `POST /admin/channels` can replace it at runtime
  through the identical `ChannelFilter::parse`, so nothing reachable after startup can admit a row
  startup itself would have refused.
- **`ingest/sources.rs`** — the **registry mirror** for the upstream **Source ID registry**
  (`edge-feed-spec/sources/spec.md`), which is the sole authority for what names a venue: the wire
  Source ID is authoritative and a publisher stamping the wrong one is a publisher defect fixed
  upstream, never remapped here. The mapping is **data, delivered with the feed registry document**
  (`registry.json`'s optional `sources` block, installed by `feeds::init` alongside the rows), so
  assigning a venue is a document republish rather than a code change and a release — ⚠️ but only
  once every deployed binary reads the block, because one that predates it ignores `$.sources`,
  validates the row against its own compiled-in table, fails `UnknownVenue`, and under a `Url` origin
  degrades the **whole** document to the built-in copy, losing every other change in that republish
  (`docs/self-hosting.md` states the ordering). `BUILT_IN` is
  the compiled-in fallback for a document that carries no block, which is not hypothetical — adding
  the block bumps no `SUPPORTED_VERSION`, so an older document is legal, and a `Url` failure degrades
  to it like any other. `registry.rs`'s per-row `venue` check inverts with the mapping: it validates
  against **that document's own** block when one is present, so a row and the block naming its venue
  always travel together. Names are **uppercase** because that is the form that reaches consumers —
  `venue`/`source_name` on the WebSocket, every `venue=` metric label value, and the `SOURCE:SYMBOL`
  product identifier a consumer composes from them — and the loader refuses a lowercase name and a
  duplicate id. Several IDs may share a name (one venue running several matching engines); state
  stays per ID. `source_name` is the one emitted name per ID and `source_ids_of` returns every ID
  for a name. ID 3's pre-launch codename used to be accepted on input as
  well; it was dropped once the ledger re-registered the Kalshi groups under their `edge-kalshi-*`
  codes and nothing fed the old name in. A `venue` in the document **must** be a name that resolves,
  or `receiver::record_revealed` silently drops it and the row's `status` feed goes unrecorded. An
  unassigned ID is **not** an error: it gets a stable synthesized `SOURCE_<id>` (distinct per ID,
  so consumers can tell them apart), bounded by `MAX_UNREGISTERED_SOURCES`; past it every ID shares
  `UNREGISTERED` and one `SourceKey`.
- **`ingest/subscriptions.rs`** — the single **detection** place. `detect()` shells out to
  `doublezero status --json` and returns the host's subscribed group **codes** (the `S:<code>`
  entries of `multicast_groups` — the authoritative per-host view), plus a code→IP map from
  `multicast group list` (`shred::discovery::parse_group_code_ips`) for the shred groups (market-data
  IPs come from `FEEDS`). Classifies into `market_data_feeds()` (subscribed enabled feeds) and
  `shred_sources()` (subscribed `edge-solana-*` → `ip:port`). Sync `Command` soft-fail; the
  `Detected` enum distinguishes `CliMissing` (fail open) from `Unavailable` (transient, keep current;
  it carries the CLI's stderr tail, since `Please start the doublezerod service.` *is* the answer on
  a host whose daemon is down). `parse_status_sessions` is a **second, separate pass** over the same
  document for the session fields (`session_status`, `tunnel_name`, `current_device`,
  `lowest_latency_device`, `metro`, …) that `ingest::diagnostics` reports. Deliberately not folded
  into `parse_status_codes`: that function's `Option<Vec<String>>` contract gates activation
  fleet-wide, and a diagnosis must not be able to move it. Every session field is optional and the
  `subscriptions` array is **reported but never read for activation**, which stays keyed on
  `multicast_groups` alone. `detect` also runs **`doublezero latency --json`** when the caller asks
  (`probe_latency`) — the #133 read. It is **not** gated on session state: connected, it is what
  shows a *nearer* device has appeared since this host chose the one it is on. It is paced instead,
  by `reconcile::LATENCY_PROBE_INTERVAL` (5 min, a constant rather than a flag), because it is
  active measurement against every device while what it reports moves with network topology, not
  with a 30s tick. The `market-data` profile turns it off (`ReconcilerConfig::latency_probe`): it
  reaches the DoubleZero Ledger, which those hosts cannot, so `diagnostics.latency` stays `null`
  there. It is the one CLI call here with a **deadline** (`LATENCY_PROBE_TIMEOUT`, 20s,
  via `run_cli_bounded`/`wait_bounded`): every shell-out runs inline in the reconciler's tick, and
  `status`/`group list` are cheap local reads while this one measures the network, so an unbounded
  stall would stop receivers respawning and freeze `checked_at_unix` on exactly the broken host the
  read exists for. A timeout degrades to "not probed", never to an `Unavailable` tick.
  `publish_tick` `publish_tick` carries the last probe across the ticks that skip it and dates it
  `latency_at_unix`, so the figures never read as just-measured. `parse_latency` **locates** the
  JSON rather than assuming byte 0 — the client's "a new version is available" notice goes to
  stderr today (`client/doublezero/src/main.rs` hands `check_version` a locked stderr) but
  historically landed on stdout and malformed exactly this document, a hazard its own source still
  carries a note about — and soft-fails to "not probed"; `None` (never probed) and `Some([])`
  (probed, nothing answered) stay distinct all the way to the wire.
- **`ingest/diagnostics.rs`** — why this process is (or is not) serving data. Exists because `/v1` is
  subscription-gated: on a host whose tunnel never came up it is not listening, so every
  `doublezero-edge` command fails with a transport error and "not running" is indistinguishable from
  "running, correctly serving nothing" (#133). The **admin surface is the one surface that is not
  subscription-gated**, which is what makes it the place to answer, and this module the state it
  answers from. `DiagnosticsSnapshot` is plain cached state with exactly **one writer**,
  `reconcile::tick` via `publish_tick`; every HTTP path over it is read-only. **Nothing here polls
  and nothing shells out on the read path**: a
  diagnostics request is a lock, a clone and the pure `diagnose()` ladder. The ladder is server-side
  so `--jq '.diagnosis.code'` and the table view give the same answer and it is unit-testable
  against a captured `doublezero status` document; its rungs are ordered so each is reached only once
  the one above it is ruled out — which is what stops a `CliMissing` host (running from source) being
  reported as a broken tunnel, and a not-yet-polled process as an empty subscription set. Two rules
  keep it from over-claiming: a receiver actually **delivering** skips the tunnel rungs entirely
  (packets are proof, so one upstream rename of `session_status` cannot report `tunnel_down`
  fleet-wide and send every healthy host to reconnect a tunnel that was never down — activation is
  armored against exactly that rename, and the verdict has to be too), and a document carrying **no**
  recognized session status reports `tunnel_state_unknown` rather than "down". An `Unavailable` tick
  likewise keeps the last good sessions/codes, so a `doublezero status` blip on a streaming host
  reports stale data rather than "zero subscriptions, freshly checked" beside live receivers; only a
  successful poll stamps `last_ok_at_unix`, which is what dates that kept data (`CliMissing` and
  `GatingDisabled` ran no status call, so they leave it unset rather than dating an empty document to
  now). **Zero receivers is never `ok`**: reaching the traffic rung means feeds were expected to run,
  so an empty set is `no_receivers_running` — a selection (`--feed`, `--publisher-port`, the channel
  filter) that excluded every publisher of a subscribed row, whose remedy is the opposite of the
  no-traffic rung's firewall advice since nothing ever bound a socket.
- **`ingest/reconcile.rs`** — the **activation authority**. `Reconciler::run()` polls `detect()`
  every `--subscription-refresh-secs`, computes the desired set (market-data receivers, WS on iff a
  market-data feed is subscribed, shred sources), and applies the diff via a pure `plan()`
  (spawn/abort). Each tick also publishes the shared `ingest::diagnostics` snapshot from what that
  one `detect()` already fetched — **no second shell-out on the polling path** — and publishes it on
  *every* tick, an inconclusive one included, reading activation back off its own task maps rather
  than off a `Desired` that was never applied. The desired receiver set is the subscribed rows' publishers **narrowed by the
  channel filter** (`ingest::channel_filter`) — an input to the set, not a second authority. Owns all `JoinHandle`s; teardown is `abort()` (clean — sockets close on drop). Reaps
  finished handles so a died feed respawns. Fail-open / `--subscription-gating-disable` route through
  one `static_desired()`. Also the **trade-tape row owner**: `tape_owners_by_channel` ranks the running
  receivers per `Universe` = `(venue, category, channel)` — one owner per *universe*, since rows
  sharing a Source ID can carry instrument sets that mirror nothing and a venue-wide rank mutes the
  loser's tape outright. The channel is the publisher's derived one, `None` for a shared port block:
  a derived row's receivers carry one league each and pair with a sibling row's **per channel**, so
  ranked per category a top-of-book row running some channels would mute every market-by-price
  receiver, including those of channels it does not run (`derived_rows_elect_a_tape_owner_per_channel`);
  a shared-block row's publishers each carry the whole tape and keep category-level ownership, and
  the registry refuses a category mixing the two shapes (`MixedChannelShape`) —
  (`TopOfBook` over `MarketByPrice`, base port breaking ties; MBO/Midpoint never rank) and
  `apply_feeds` publishes the result onto a `TapeOwner` (`Arc<AtomicBool>`) each processor reads per
  print, so ownership moves **without a respawn** — a respawn would drop a healthy publisher's books
  and reference data whenever a *peer* feed's subscription changed. The flag is stored **with** the
  `JoinHandle` in one `active` map so it cannot outlive its receiver on either the abort or the reap
  path, and ownership is ordered **liveness before rank** (`FeedHealth::liveness` → `TapeLiveness`,
  three states: a subscribed-but-dead row must not hold the tape while its peer decodes prints and
  drops them, and a row that never *registers* must not either — registration follows the socket
  bind, so a row that can never bind respawns every tick and, ranked as live, would hold rank 0
  forever and mute the venue. `Unregistered` therefore sits **between** `Up` and `Down`: below a live
  row, so an incumbent keeps the tape until the newcomer really registers rather than bouncing on
  activation; above a dead one, so a cold start where nothing has bound falls back to rank instead of
  leaving the venue ownerless). Changes are counted by `dz_tape_owner_changes_total{venue}`.
  `forget_departing_channel` is the other half of a channel-filter narrowing (static at startup, or via
  `sinks::admin`'s `POST /admin/channels` at runtime): once a channel's receiver key actually leaves
  `plan()`'s desired set — never before, per the `N1` `debug_assert!` guarding reordering — it purges
  that departing row's own `(venue, category, channel)` slice from all three: the catalog
  (`InstrumentSnapshot`, a `retain`), the book (routed through `Arbiter::forget_channel_books`, never
  a direct replay-map delete, so the accumulator/replay/`StickyAuthority` triple drops together), and
  `history::Store::forget_channel` — **except what a sibling row the filter still admits on that
  channel supplies**: two derived rows of one category share that key and the filter narrows each
  alone, so any admitted sibling keeps the catalog and history, and a book-building one keeps the
  book too (`a_channel_a_sibling_row_still_admits_is_not_purged`). Admission, not "running": the
  purge is the filter's decision, and an unsubscribed sibling keeps its state just as a lone row's
  subscription loss does. A purge also never runs while any receiver on that channel is still
  draining — it sets that entry's `purge` and reruns when the receiver is reaped, so a final write
  cannot restore what it removed (`a_purge_waits_for_a_draining_sibling_on_its_channel`). Category-precise throughout so a departing channel can never
  over-drop a live peer universe sharing the same numeric id — see `ingest/feeds.rs`'s
  mid-migration warning on `channel_id`.
- **`ingest/receiver.rs`** — the ingest hot path. All socket plumbing is **protocol-agnostic and shared**:
  `bind_multicast`, `recv_with_ts` (kernel timestamps), `wait_for_interface_ip`, the `IDLE_REJOIN`
  watchdog, `emit_status`, and `SeqTracker`. `drive()` is a generic receive loop over **N ports**
  (1/2/3) that hands each datagram to a `DatagramProcessor` via a `DatagramCtx`; `run_feed()` picks the
  processor + port roles from the feed's `FeedKind`. One `drive()` task serves **one publisher** —
  its own port block, its own processor state (and so its own MBO books) — and reports liveness under
  its base port via `ReceiverRegistration`, which registers only after the sockets bind (a
  never-binding receiver would otherwise flap `status` on every reconciler respawn) and deregisters
  on every exit path via `Drop`. The watchdog tracks the **mktdata** port only (refdata/snapshot keep
  ticking when market data is wedged). `DatagramCtx` carries the shared `arbiter` (not a raw `tx`);
  `ctx.emit(msg)` routes through it tagged `Transport::Edge(src_ip)`. A receive waits at most
  `TICK_INTERVAL` (the MBP `BOUNDARY_TIMEOUT_NS`); a timeout calls `DatagramProcessor::on_tick` (no-op
  by default) and leaves the rejoin decision to the watchdog, so `MbpProcessor` closes the events a
  **silent** block left open — without it a dead single-publisher channel held every consumer's
  open event for good. The tick fires only when the whole port block is silent. Its batches carry `DatagramCtx::synthesized`, so the book authority serves them only on the path the consumer follows and never counts them as that path being alive (`StickyAuthority::admit_synthesized`): counted as an arrival, a dead leader's close would hold off its peer's silence takeover for another `leader_timeout`.
- **`ingest/health.rs`** — `FeedHealth`: every receiver's liveness keyed `(venue, category, kind, base port)`
  (the same tuple as `reconcile::FeedKey`; `(venue, kind)` is not an identity once a venue carries two
  universes),
  aggregated to the **venue**-level `status`/`dz_feed_up` PROTOCOL.md promises, so one wedged
  publisher never takes a venue down while a peer streams. "Venue" is a `StatusKey`
  `(venue, source_id)`: a row that declares its optional `source_id` (validated against the
  resolving `sources` table under its own `venue`) aggregates, emits its wire `status`, lists in
  `/v1/status` and labels `dz_feed_up` under that ID alone, so two engines sharing a name (Binance's
  6 and 8) never mask each other's outage; an undeclared row keeps `(venue, None)`. `ReceiverKey`
  stays the reconciler's `FeedKey` — the status key is recorded once, at `register`. Only quote-bearing kinds count
  (`carries_venue_status`; MBO is depth-only and must neither declare an outage nor mask one), with a
  fallback to any registered receiver for a venue this process runs **no** quote-bearing receiver for
  — gated on a sticky per-venue carrier set, since a carrier that *stopped* leaves the liveness map
  and must not hand the aggregate to a depth-only peer. The venue edge is computed and published
  inside the lock (`with_edge`), so two receivers crossing opposite edges can't publish out of order.
- **`ingest/arbiter.rs`** — the shared **pre-broadcast emit stage** every ingest input funnels
  through. `Arbiter` owns the broadcast `Sender` plus the dedup state — the per-`(venue, symbol)`
  latch-to-leader `StalenessFloor` for quotes (keyed on `QuoteId`, the canonical BBO fixed-point, with
  the `Transport` enum as the per-tick leader identity), a **second `StalenessFloor` for MBO `depth`**
  (keyed on `DepthId`, the top-N book content at canonical `10^-8` fixed-point; both ids use `i128`
  so an `f64→int` saturation can't collapse distinct huge values, #66), and the
  `WindowedDedup` on `trade_id` for trades — and exposes one `emit(msg, publisher, category)` (quotes → quote
  floor, depth → depth floor, trades → the per-`(venue, category)` **tape leader** then the window, `book` → the
  single-path authority gate below, `Instrument` → a rate limit on the precision and tick per
  `(venue, symbol)` so mirrored publishers' identical refdata bursts collapse but unchanged content
  is still re-announced every `INSTRUMENT_REANNOUNCE_NS` (`dz_instruments_dropped_total`);
  `Midpoint`/`Status` are the only passthroughs); a surviving message is
  broadcast as `Arc<FeedMessage>` (a per-subscriber delivery is a refcount bump, not a deep clone).
  Every path returns an
  `Admit<Transport>`: `Emitted{opened_tick}` broadcasts and bumps the admitted/winner counter —
  plus, when the sample *opened* its `source_ts` tick, the once-per-tick
  `dz_quote_ticks_won_total`/`dz_depth_ticks_won_total` (the published win-rate primitive:
  `edge/sum`; every tick scores exactly once, walkovers included — see docs/metrics.md) —
  `Contest{winner, lead_ns}` drops the losing cross-publisher copy and records the head-to-head
  lead-time histogram (`dz_quote_lead_ns`/`dz_trade_lead_ns`/`dz_depth_lead_ns`, #60 — a *margin*
  diagnostic, not a win rate: one contest slot per tick, in-tick losers only), `Dropped` is a
  plain collapse. Within a tick both floors drop only the leader's repeat of its **last** content, never an earlier one: a book returning to an earlier state inside one `source_ts` (A, B, A) is the current state, and remembering every content the tick had seen left every consumer on B. That is also why `TobProcessor` drops a redelivered datagram (`SeqCheck::Duplicate`) itself: the floor would emit its quotes again. The **tape leader** (`tape_leader`, keyed `(venue, category)`, `Sticky` venues only —
  the `category` `emit` parameter is the feed row's, never a wire field: PROTOCOL.md is a consumer
  contract and this is producer-side keying) is the path-level twin of
  the reconciler's row ownership, and both are needed before the `trade_id == 0` bypass is sound: a
  sticky venue's paths share no trade-id space (one may stamp the sentinel while its peer stamps a real
  venue id — a pair neither the sentinel latch nor `WindowedDedup` collapses), so the gate is
  **id-independent**. Four rules: first path to print leads (a TOB-only deployment carries no `book`
  traffic, so `scope_leader()` is `None` forever and electing first would mute the tape); a path the
  authority *tracks* displaces one it does not (the slot is first-come on an unauthenticated wire);
  the book-*elected* path takes over, **once per election** rather than per print (path identity is
  shared across a venue's rows — one source IP address per publisher host, both protocols — and re-honouring
  per print would let a nearly-dead elected path sawtooth the tape away from the healthy peer); and a
  silent incumbent yields after `NO_ID_TAPE_HANDOVER_NS`, marking the election it overrode as spent.
  The peer's prints are dropped on their own `dz_tape_path_dropped_total` (not folded into
  `dz_trades_dropped_total`, whose steady state here is the challenger's whole feed); transfers are
  `dz_tape_path_transfers_total`. ⚠️ Two residual limits, both inherited from the unauthenticated
  wire: on a venue with no `book` traffic the authority tracks nobody, so a forged publisher printing first
  holds the tape until it goes quiet for a window — the same primitive `StickyAuthority::admit`'s
  no-dark-start already exposes for `book` — and the gate runs at the **reconciler's grain**:
  `tape_leader` is keyed `(source, category, Option<channel>)`, `Some` only for a derived row's
  receiver (`DatagramCtx::per_channel` → `Arbiter::emit_scoped`), so a channel served from another
  host is never muted by a leader streaming a different one, while a shared-block row — whose
  `channel_id` names mirrors — keeps one leader per category. Paths that *sharded* one gated
  scope's prints rather than mirroring them would still lose the non-serving path's fills. The two `books` lookups inside it read the authority at
  the same `(venue, category)` grain, so the deferral can only ever name a path elected on *this*
  universe. `no_id_owner` is skipped entirely
  for `Sticky` venues: it is the `Coordinated` guard, and it cannot see a gate-approved handover.
  `emit` increments **pre-resolved per-venue metric children** (cached in the
  `Arbiter`, mirroring the receiver's `SeqEvents`) instead of a per-message `with_label_values`
  label lookup.
  Wrapped `Arc<Mutex<Arbiter>>` (`SharedArbiter`) so the multicast receivers and the WS input share
  **one** floor per `(venue, symbol)` and race on it. The wire `venue`/`symbol` are `Arc<str>`
  (venues interned via `model::venue_arc`), so building the dedup key allocates nothing in steady
  state. The quote floor lived inside `TobProcessor` under
  PR #29; it was lifted here so the WS input can race in the same floor.
  **A quote carrying a nonzero `Venue Update ID`** (TOB `3.2.0`, read on Schema Version `3` only, the low 32 bits of a venue-assigned
  per-instrument book update counter) puts its `(source, canonical channel, symbol)` key in the **ID regime**
  (`UpdateIdFloor`, `docs/design/quote-update-id-dedupe.md`): the first copy of each ID wins in serial
  order with no leader latch, ID-less copies on that key are dropped (`source_ts == 0` ones included),
  a forward jump past `--arb-quote-id-max-jump` waits for a different `Transport` to corroborate it,
  and a key that admits no ID for `QUOTE_ID_REGIME_TIMEOUT_NS` (5 s) drops its state on its next
  quote. Copies of one ID are compared on raw wire integers: other exponents drop as `skew`, other
  content under one scale as `conflict`, which disables the field for that source for
  `QUOTE_ID_DISABLE_NS` (60 s). Exempt from every session reset, like the quote floor. An ID-`0` quote
  on a key outside the regime reads no clock and builds no content, so today's traffic takes the
  unchanged path.
  **Depth diverges from quotes in one deliberate way: it has NO `source_ts == 0` bypass** (#28). For
  quotes 0 is the "not available" sentinel and is forwarded unlatched; for depth 0 is a *real* state —
  the initial synced-but-empty book each publisher emits right after its snapshot anchor — and the two
  publishers' identical empty anchors at `source_ts == 0` are routed through the floor so the
  non-leader's collapses (the content-inclusive depth oracle would otherwise flag the pair as
  duplicates). No wedge: a real later event has `source_ts > 0` and re-advances the floor. The depth
  floor assumes `source_ts` monotonicity only **within** a session: the MBO processor clears it on
  `EndOfSession` (whole venue) / `InstrumentReset` (that symbol) via `reset_depth_floor_for_*` — the
  session-reset escape hatch (#66, counted in `dz_depth_floor_resets_total{venue,reason}`) — so a
  venue that restarts its clock below the latched high-water doesn't wedge depth forever.
  `EndOfSession` also drops the **receiving publisher's** books to `Recovering`
  (`book.rs::on_end_of_session` — sequences, buffered deltas and event clock discarded). ⚠️ That
  reset is per-publisher while the floor it clears is venue-wide: one processor per receiver task
  means a mirror that loses its own `EndOfSession` datagram keeps a `Synced` book and can re-latch
  the cleared floor at the old high-water, wedging the venue's depth until it resets on its own.
  Closing that needs a per-venue session era shared across the tasks (not built).
  `on_instrument_reset` likewise drops
  `last_event_ts`, scopes its clear by the symbol the depth was emitted under (the processor's
  `emitted_symbol` memo — immune to an id→symbol remap), and falls back to a venue-wide clear when
  nothing resolves. Both resets also purge the matching WS-replay `depth` entries (no ended-session
  book replayed to a new client). The *quote* floor is
  deliberately exempt (TOB `source_ts` is block time in the Unix epoch, monotonic across sessions). `Status`
  routes straight to `sender()` (no business identity to dedup).
  The `Book` branch has **two** gates, chosen by what the wire supplies rather than by venue name. A batch
  carrying a non-zero `order_id` (or for a market whose `BookMarket::order_level` memo says an earlier one
  did — that covers a bare `clear`) on a `Coordinated` venue is **raced per venue event**; everything else
  takes the single-path authority below. Routing on *content* rather than on a report is deliberate: an
  evicted market re-routes on its next order-level batch instead of reverting to the authority for good,
  and a forged sync report cannot divert a price-aggregated market off that gate. Racing keys on
  `OrderEvent` = `(order_id, action, price bits, size bits)` per market — never `per_instrument_seq`,
  which is per publisher (measured: three unrelated bases for one execution). **`size_bits` is part of
  the identity, not content compared afterwards**: successive partial fills of one order share id, action
  and resting price and differ only there, so omitting it would collapse the second fill as a duplicate
  and leave every consumer holding a quantity the venue already reduced. A partly-duplicate batch is
  republished **filtered** to its surviving changes, because a change carries an order's absolute quantity
  and re-delivering a stale one walks the consumer back.
  **`MarketEvents::resting` is the resurrection guard, and this is the only scope that can hold it**
  (`dz_book_resurrections_dropped_total`): a `size == 0` event records the order as removed and any later
  non-zero change for it is refused, because a lagging peer's *first and only* copy of an `Add` for an order
  another publisher already killed passes every check `book.rs` makes — that book legitimately still holds
  the order. **What retires an entry is venue time, not the paths and not a count.** Per channel
  (`ChannelClock`, keyed `(venue, category, channel)` — a market's own stamps say nothing about how far the
  venue has moved, so a per-market clock would forget nothing on a quiet market and everything at once when
  it woke) the arbiter tracks the newest `source_ts_ns` accepted, and the **frontier** is
  `newest - --arb-book-retention-secs`. Four rules: an event older than the frontier is refused, a removed
  entry older than the frontier is forgotten, an event older than that order's own `last_ts` is refused, and
  a non-zero size for an order already published as gone is refused whatever its stamp. Rules 1 and 2 read
  **one** frontier value per batch, and that sharing is the whole safety argument: an event is admitted only
  while its entry is still present, so a stale change can never slip past an entry already dropped — which
  is what closes the case the design is for, a link returning with a *contiguous* buffered backlog that
  carries no sequence gap, so `book.rs` never demands a snapshot and minutes-old events arrive looking
  legitimate. Rule 3 runs **before** the size comparison: a stale copy of an add for an order the venue has
  since partially filled claims more than the peer reported, and testing size first reads that as drift and
  forces a re-baseline — the false disagreement rule 3 exists to subsume, and what used to cap the tolerable
  inter-path lag at the dedup window's 1,024-event count (~1.15 s on the flagship market). Rule 4's carve-out
  is scoped to rule 3 alone: a **removal** is never refused for being older than the order it removes, which
  would strand that order live in every consumer's book. ⚠️ A removed entry's `last_ts` is **frozen at the
  removal** — later copies are published, idempotently, but do not refresh it, or one laggard repeating
  itself holds that entry and everything queued behind it above the frontier indefinitely. Freezing is safe
  **only** because the batch stamp is that instrument's own `book.last_event_ts()` under a contiguous
  per-instrument sequence; a change to where the stamp comes from breaks it silently, which is why the
  comment sits on the field.
  The frontier is wire-supplied, so four mechanisms keep it honest, and every write of `newest_ts` goes
  through one `ChannelClock::set` (they diverged in an earlier revision *because* they were separate). An
  **absolute anchor** refuses a stamp more than `MAX_FUTURE_SKEW_NS` past the *host* clock before it can
  sample or advance anything — the same check the quote and depth floors already apply to this field, and
  the one the per-step bound below cannot stand in for: the bound caps one advance while a **stream** of
  in-bound ones ratchets the frontier arbitrarily far ahead, refusing every honest publisher on the channel
  and leaving the forger's own stamps the only ones inside the window. The anchor is also the frontier's fallback where it has no venue reference of its own — a batch it refused while `newest_ts` is unset, and a host clock running *behind* venue time by more than the skew, which anchors every batch on the channel. In the second case the hatch re-seats onto the host clock and retention degrades to being measured in host time, which is the point: the alternative is a frozen frontier that forgets nothing until the process ceiling. A **forward bound**
  (`--arb-book-ts-jump-secs`) refuses an advance more than that far ahead of `newest_ts` — but the batch is
  **still processed**, because `newest_ts` only advances from what it accepts, so refusing it means that
  after one legitimate jump every later batch is further ahead than the last and the channel wedges
  permanently; the bound cannot tell "the publisher jumped" from "we were away", and a whole-channel gap is
  ordinary. Every batch is then judged and recorded by `ChannelClock::stamp` — its own stamp held down to
  `newest_ts` — never the raw one: a bounded batch's stamp is unbounded above the frontier, and recorded
  unclamped it pins the head of the forgetting queue (nothing behind it ages out either) and refuses every
  genuine later change to a live order it touched. A **re-seat hatch** (`--arb-book-reseat-secs`) re-seats
  `newest_ts` from the highest stamp among the batches actually arriving, once it has failed to **move**
  for that long **or** the forward bound has been refusing continuously for that long. The second trigger
  is not redundant: a publisher whose clock *crawls* — a unit mismatch, an old-session replay — has every
  one of its tiny advances accepted, which keeps the movement timer fresh forever while every honest path is
  refused, and the frontier then pins below the whole channel for the life of the process. The sample is
  taken *before* rule 1 can refuse a batch (a session restarting lower is exactly the batch rule 1 refuses)
  and, with that timer, is cleared only by a write that **consumed** it — a write landing below the highest
  stamp on the channel is that crawl, and clearing either there starves the hatch of its own evidence. It
  may move the frontier in either direction and is by construction a bypass of the forward bound, though
  not of the anchor, which filtered the sample on the way in. `EndOfSession` **unsets** `newest_ts`
  (`reset_book_session_for_market`, the session-scoped sibling of `reset_book_events_for_market`) rather
  than zeroing it — zero plus the forward bound is itself a wedge — and the first batch after seeds it
  unconditionally; `InstrumentReset` must not touch it, since that restarts one instrument's sequence space
  and not the venue's clock.
  A **`Clear`-led re-baseline is exempt from rule 1 and feeds neither the sample nor the forward bound**:
  its `source_ts_ns` is the book's *age*, not a delivery time — `on_snapshot_end` never writes
  `last_event_ts` and the resets zero it, so a snapshot install with no pending delta past its anchor is
  stamped `0`, which is every cold start and the idle majority of a 318-instrument channel — and it is a
  market's only bootstrap. Its seeded entries take `last_ts = newest_ts`, never the batch's own stamp, at
  all three `rebaselined` call sites. What bounds the exemption's blast radius is the existing
  **`peer_serving` suppression**, which is therefore load-bearing for the frontier's integrity as well as
  for the consumer's book.
  The two populations are queued and bounded **apart** — a **live floor** re-seeds itself on that order's
  next update, so its eviction is silent (which is what lets a recovery snapshot larger than the cap, the
  flagship market being 44,598 orders, seed itself without discarding the guard) and it keeps its per-market
  count cap (`MAX_GUARDED_ORDERS`), while a **removed entry** is re-seeded by nothing and has **no count cap
  at all**: what sizes it is the retention window, and a count standing in for a time tolerance is
  simultaneously far too much for a quiet market and far too little for a busy one. At the shipped 30 s
  against a measured p99.99 inter-path separation of 2.77 s and 3,958 removals/s per publisher per channel,
  that is ~119k entries on the flagship channel, 11% of the process-wide `MAX_TOMBSTONES_TOTAL` (1 Mi).
  Forgetting is **head-of-queue, bounded per batch** (`MAX_FORGOTTEN_PER_BATCH`): `dead` is in removal order,
  which is only *approximately* ordered by `last_ts` since two paths' stamps interleave, so the head-only
  walk leaves bounded slack (under 10%) — do not add a `debug_assert` that the queue is sorted, it fires on
  production-shaped input — and the per-batch bound is for the other end, an upward re-seat after a long gap
  making the whole population eligible at once, where taking 119k entries inline would stall every receiver
  on every feed on the one arbiter mutex. The process-wide ceiling is a backstop that should be unreachable;
  crossing it forgets the oldest entries **in the market being admitted** (`dz_mbo_guard_ceiling_evictions_total`),
  which makes it deliberately **advisory** — that market may hold nothing to forget, so the process can sit
  over the ceiling, bounded by `reseat_after_ns x removal rate`. That is intended: charging the largest
  holder is an O(markets) scan on the ingest hot path. ⚠️ **There is no market-disowning path any more.** A
  market is never taken dark by the guard, because the failure that produced it — one publisher whose
  snapshot anchor never held the removed orders, holding a consensus quorum open until a cap gave way — is
  exactly what this design removes. `dz_mbo_market_invalidations_total` is gone with it; the headroom to
  alert on is `dz_mbo_guarded_tombstones_max`, and the refusals are
  `dz_mbo_events_past_frontier_total`/`dz_mbo_events_stale_total` against
  `dz_mbo_frontier_bounded_total`/`dz_mbo_frontier_reseats_total`.
  A forced re-baseline's seeded floors are owned by **no path**:
  what is republished is the pointwise-minimum view of every path, so stamping the path whose batch
  discharged the flag would exempt it from the gate and let it re-assert the stale size the
  re-baseline was called to correct. `dz_mbo_path_disagreement_total` is the
  drift observable and is a *monotonic* check — a resting order only shrinks, so a publisher claiming
  **more** than a peer already reported has missed a fill; an interleaved race, where a path delivers the
  smaller remainder first, is not counted. Both copies are still published rather than preferring the
  smaller: the peer could be the drifted one, and dropping the larger would let a forged small size mute a
  real publisher's order. A `Clear`-led batch never races — it is published only when no peer is **both**
  synced and recently on the wire (`PEER_SERVING_NS`). The flag alone would let a departed publisher
  suppress this product's only self-heal forever; requiring a delivery also settles the both-recovering
  race, since whichever path publishes first records one. A session boundary restarts the venue's id space,
  so `reset_book_session_for_market` clears the removed entries **and** the channel's clock — narrower than
  `reset_book_for_market` on purpose, since a peer that missed the session end is still serving that market.
- **`ingest/authority.rs` + `ingest/path_race.rs`** — the **single-path gate the arbiter's `Book` branch runs**
  for a price-aggregated market, in *both* arbitration modes with no `mode_for` branch (#105): one
  `source_ts` tick can hold several
  deltas, so the quote floor's per-tick latch would interleave two paths inside one logical event, and the
  paths' per-instrument delta sequences are unrelated by construction — a consumer's book corrupts while
  every sequence check the producer ran still passes. One path serves a market and the peer is ingested and
  dropped (`dz_book_dropped_total`). The gate is keyed on `(venue, category)` — `authority::ScopeKey`,
  which also prefixes `MarketKey` — never on the venue alone: one Source ID can carry universes that
  mirror nothing, and a venue-wide election drops the losing universe's whole book feed permanently
  (the only escape is leader silence, and a leader streaming its own universe is never silent).
  **Speed and silence are per path, across that path's universe; health is per market**. The path-ordinal
  cap (`MAX_LABELLED_PATHS`, 8) is likewise **per scope**, so a venue carrying N universes admits up to
  `8 x N` paths — the forged-flood bound still holds per universe, which is the grain that decides
  anything, and the metric label set stays `{venue, path}` (`dz_path_markets_held` sums a venue's
  universes; two universes' `path0` are different publishers)
  (`Arbiter::set_book_health`, the seam the MBP processor calls on a `PriceBook` health transition) and
  overrides the elected path for that market alone. ⚠️ **Health is `PriceBook::serves_a_book()`,
  never `status() == Ready`** (#163): a rotation accepted while the book is `Ready` assembles into a
  shadow with the live levels standing, so the path still holds the market, and calling that
  unhealthy hands it to the peer and takes it straight back at two re-baselines a rotation. A group
  assembling over a book that was *not* being served stays unhealthy — that one is empty. Both
  directions are counted, `reason="health"` and `reason="health_revert"`, with a `rebaselined` label.
  ⚠️ **The override is stored, not computed** (`RevertHold`): the first healthy alternate to serve a
  market holds it until the leader has been healthy for `REVERT_HOLD_NS` (15 s) **and** has sent that
  market a `clear`-led batch since it went unhealthy (the install precedes the health report, so
  "since healthy" would never match), or has been healthy for `REVERT_DEADLINE_NS` (60 s) without one. Recomputed per admission,
  two alternates traded a market on every message, each trade a re-baseline. A hold is discarded when
  an election moves the leader, the holder goes unhealthy or silent, or the leader sends a batch while the replay entry is incomplete
  (a quiet holder would never republish it; the holder's own batch may be that republish); `dz_book_revert_holds_total{release}` counts the endings.
  ⚠️ **A handover skips the re-baseline only where the registry declares `shared_batch_id`** (one value
  per `(venue, category)` over the book rows, refused at load on a row with no book, installed
  beside the arbitration mode; true on
  `edge-phoenix-mbp` alone, whose publishers stamp the venue slot): `Arbiter::seamless_handover` then
  compares the **replay entry** (what reached the wire; a withheld batch can make the outgoing path's
  own accumulator differ from the consumer's book) against the incoming path's accumulator, before
  that path's batch is folded, and requires both complete, between events, standing exactly at one
  equal slot no lower than `wire_slot` (`BookAccumulator::exact_batch_id`: an event closed by a batch
  naming no slot folds in under the old label, and comparing that would count a boundary lapse as a
  divergence), and `BookAccumulator::same_state`. Undeclared, it always re-baselines: two paths'
  slots are otherwise unrelated counters, and a false "equal" corrupts a book silently. A mismatch at
  an equal slot counts `dz_book_path_divergence_total` and re-baselines.
  Tunables are the `--arb-*` flags (see docs/metrics.md).
  **Anything but "the path that last reached the wire for this market" re-baselines the consumer**: a
  serving-path change (margin, silence, or that health override), a market's first admission, a market
  whose state was evicted, or ⚠️ **a batch dropped from the path the consumer was following**
  (`force_rebaseline`, `reason="dropped_batch"`, #163) — the override mutes that path's batches, and
  with the peer silent for that market `last_admitted` never moves, so the path resuming reads as a
  continuation onto a book missing them, silently and until some later re-baseline. The market's own
  re-baseline is no escape: the processor emits a snapshot install's before it reports health, so the
  gate drops that too. The re-baseline is a `clear` plus the new path's complete current level set,
  `snapshot`/`last` true — so the gate accumulates **every eligible path's** book (`BookMarket::paths`), not
  only the serving one. Three constraints shape it: it is emitted lazily on that path's next *completed*
  logical event, never as a venue-wide burst of clears (most markets are idle, and `to_book` of a
  half-applied event goes out stamped `last` as a torn book); the wait is **bounded**
  (`MAX_WITHHELD_BATCHES`) because `last` is a promise made by an unauthenticated producer; and it
  degrades to a **bare `clear`** unless `BookAccumulator::baselined` holds — a path that has sent no
  producer re-baseline holds only the levels that moved since it started accumulating, and publishing
  that as `snapshot` would tell the consumer to discard the rest. The replay map mirrors the serving
  path's accumulator, that flag included, so `sinks/ws.rs` skips exactly the markets this cannot
  re-baseline.
  Per-market state is capped by `MAX_BOOK_MARKETS` (`dz_book_markets_evicted_total`) and eviction drops
  the accumulators, the replay entry **and** `StickyAuthority`'s own per-market entry together — that
  pairing is what makes eviction safe rather than a corruption primitive, since losing `last_admitted` is
  what forces the re-baseline. All three are keyed at the **same grain** (`MarketKey`, scope included);
  a narrower replay key would break exactly that pairing, because two universes with independent id
  spaces can share a `(channel, instrument_id)` — evicting one would delete the other's *live* entry
  while its `last_admitted` survived, so it would never re-baseline and would stay invisible to new
  clients (`arbiter::tests::evicting_one_universes_market_spares_the_others_replay_entry`).
  `sinks/ws.rs` and `sinks/api.rs` skip the scope element: it is a producer-side key that never
  reaches the wire. `reset_book_for_market` is the session-reset seam (no venue-wide variant: the MBP
  processor scopes `EndOfSession` per path and channel, handing those markets to the peer). `path_race` is the **only** producer of the matched-lead
  samples the speed re-election consumes: it pairs the two paths' copies of the same **trade** by content
  (`((venue, category), symbol, price bits, size bits, aggressor)`, FIFO per signature so identical
  repeats pair in order) and measures the gap on our own `recv_ts_ns`, never a publisher-stamped time.
  Pairs form **within one scope**: it is the sole producer of the election's evidence and that election
  is per universe, so a cross-universe pair would mint a foreign publisher into a scope's admission
  slots and could elect a path serving no `book` there. Trades only — a
  level update's cross-path-common fields recur on a coarse price grid and would mis-pair constantly — and
  **edge paths the authority already tracks only** (`Arbiter::race_eligible`): the public backstop decodes
  from parsed JSON and serves no `book`, and an untracked publisher would spend one of the scope's eight
  admission slots. `dz_path_lead_ns` is fed exclusively from those pairs, never from a dropped copy's
  `Admit::Contest` lead (that is inter-path phase against an unrelated earlier message, and structurally
  non-negative). The `FEEDS` rows of that kind are `edge-kalshi-perps-mbp` and `edge-phoenix-mbp`, both live; on a
  host subscribed to neither the matcher never engages at all. Where it does, **pairing is two-way while
  Phoenix carries three paths**: a print pairs its first two copies and the third expires unpaired onto
  `dz_path_unmatched_trades_total{venue="PHOENIX"}` — permanently, at the venue's whole trade rate — and a
  lead reaches the election only when the leader is one of the pair, so a print the leader delivered last is
  no evidence either way. That series' alarm reading, "the paths are barely pairing," applies only to a
  two-path row (Kalshi's); docs/metrics.md carries the same caveat, since a dashboard alerting on the ratio
  would otherwise show a standing false positive.
- **`ingest/public_input.rs`** — venue-generic **public WS input** scaffolding shared by all
  public backstops: the `PublicVenue` trait (`venue`/`source_id`/`url`/`subscriptions`/`handle_text`,
  plus `REFUSES_BY_DISCONNECT`/`REPLAYS_ON_SUBSCRIBE`), one
  reconnecting `run` loop (backoff: min 500ms, max 30s, stable-session 30s; metrics labelled by
  `venue`; no-op when `subscriptions()` is empty; never propagates an error), the frame pump, and the
  decode helpers (`instrument_known`, `parse_decimal`, `finite_non_negative`). Each venue implements
  only its URL + subscribe frames + wire decode.
  The `Sequencer` sends **one subscription at a time**, each after the previous one's answer or `ACK_TIMEOUT`, because Hyperliquid answers an unknown coin (`btc` included) by dropping the connection with no frame: only with one subscription in flight is the drop attributable. The subscription in flight when the connection drops takes a strike, and two refuse its name for the life of the process — one would let a network drop refuse a valid coin. A session in which a subscription timed out strikes nothing: a venue that has stopped answering names nothing by dropping. Phoenix refuses with a `400` and takes no strikes. An empty batch names no symbol, so it is taken as the replay of the subscription acked last; that holds only because each replay follows its ack before the next subscription is even sent. Each subscription's standing is pushed onto `ingest::race`'s board, which gates counting on it.
- **`ingest/race.rs`** — the board behind `GET /v1/race`: per raced symbol, who delivered each quote tick and trade first, and by how much. It lives inside the `Arbiter`, so counting takes no second lock, and `sinks::api` renders a `snapshot` after the lock drops. `won` reuses the arbiter's own decisions, so it is `dz_quote_ticks_won_total`'s rule on raced symbols; `lead_ns` cannot (the floor's one contest per tick usually goes to an edge mirror), so the board pairs each input's first copy of a `source_ts` tick or `trade_id`, stale copies included. A key it has forgotten, to the 1,024-key window or to the input going down, must never pair again (a late public copy and a slower edge mirror would score a public lead), so every unknown key at or before the newest venue time forgotten is skipped — venue time rather than the key, since Hyperliquid's trade ids follow no order. ⚠️ A symbol counts only while its subscription is `Live` — acked, and on Hyperliquid past the replay frame the venue sends on subscribe. Counted otherwise, every tick the public input does not deliver is an edge walkover and the replay pairs with old edge copies; leaving `Live` forgets unpaired copies for the same reason. `status` is derived per request from the board and the edge catalog, never stored.
- **`ingest/ws_input.rs`** — the Hyperliquid `PublicVenue` (off by default), the first public backstop.
  Connects `wss://api.hyperliquid.xyz/ws` over TLS, subscribes `bbo` + `trades` per coin on one
  connection, decodes the HL JSON → `FeedMessage`, scales the public block time (ms) to ns so it
  shares the **same canonical `source_ts`** as the edge copy, and emits through the shared arbiter as
  `Transport::PublicWs`. Gates each emission on the `(venue, symbol)` instrument being known in the
  shared snapshot (precision before price, supplied by edge refdata). ⚠️ A `dex:`-prefixed coin also matches the other Source IDs carrying the input's venue **name**, since the socket serves Hyperliquid's builder DEXes too, and each copy takes the matched entry's ID: an `xyz:` copy stamped 1 misses its edge copy's floor (ID 7) and goes out beside it as a duplicate. Such a coin takes the one other ID carrying it (an own-ID entry left from before the split must not outrank it), else the input's own, never several or hash order's pick; an unprefixed coin stays on the input's own ID, so another engine under the name (a spot ID listing `HYPE`) can never claim a perp's coin. `ingest::race` finds an input by name and counts one floor at a time (the input's own until a public copy names another), and `/v1/race` judges a symbol defined by the same resolver. Backstop behavior falls out of
  the floor: edge leads each tick in steady state (public copy dropped as a no-op), public fills in on
  an edge gap — no health check.
- **`ingest/phoenix_input.rs`** — the Phoenix `PublicVenue` (off by default), **trades only** (the
  edge Quote is a spline-blended BBO; the public book is resting-only, a different quantity, so no
  quote backstop). Subscribes Phoenix's public `trades` channel per market; Phoenix names each market
  with the **same bare ticker on the edge and public feeds** (edge `instrument_id == public assetId`),
  so the wire symbol is used verbatim — no mapping. Derives the trade price as `quoteAmount /
  baseAmount` and emits `NormalizedTrade`s as `Transport::PublicWs` keyed on `trade_id` = the public
  `tradeSequenceNumber` (the arbiter's windowed trade dedup races them). Validated against a live
  edge+public capture (2026-06-30): `trade_id == tradeSequenceNumber` on 257/257 shared fills and
  `side` maps `bid->buy`/`ask->sell`. No `FEEDS` row depends on it (off until enabled).
- **`ingest/processor.rs`** — the per-protocol `DatagramProcessor` impls (own each protocol's state and
  emit `FeedMessage`s via `ctx.emit`): `TobProcessor` (quotes + trades), `MidpointProcessor` (mids),
  `MboProcessor` (feeds order deltas + the snapshot feed into `book.rs` and emits full-state `depth`,
  the order-level `book` and trades — `emit_book` mirrors `emit_depth`'s gates exactly, and each book's
  sync state is reported to the arbiter *before* the datagram's emissions so the re-baseline suppression has
  a truthful view; a gapped book must report `false` or a recovering peer sees a phantom healthy path and
  suppresses the only re-baseline on offer), `MbpProcessor` (feeds level deltas + the snapshot feed into `pricebook.rs` and emits the
  incremental `book` + trades). ⚠️ **A datagram is not a logical event where the venue publishes
  `BatchBoundary`.** One event's level changes span datagrams, so on a channel that has shown a
  boundary the per-datagram batches carry `last: false` and the boundary emits the closing batch
  (`ChannelBatching`, which is why `open` has to outlive the datagram); publishing each datagram as
  finished is what exposed locked and crossed intermediate books to every consumer honouring `last`.
  A channel that has shown none keeps the datagram as the event, and a channel that shows one and
  then stops reverts to that after `BOUNDARY_TIMEOUT_NS` — the wedge PROTOCOL.md warns about under
  `last` is a buffering consumer held forever, so the fallback is not optional. ⚠️ **That bound is
  wall clock and must stay so.** The publishers run a mean ~210 mktdata datagrams/s per host against
  a two-minute-average peak near 1,250/s, so one 400 ms slot carries ~500 datagrams: any datagram
  count small enough to bound the wedge sits inside a single busy slot, fires mid-event and
  re-exposes the very books this closes. `MAX_DATAGRAMS_WITHOUT_BOUNDARY` survives only as the
  backstop for a datagram whose `recv_ts_ns` is the `0` sentinel. The fallback closes whatever
  `open` still holds — and drops `last_batch` with it, since the last boundary seen names a slot the
  venue has moved past (PROTOCOL.md already promises `batch_id` absent rather than stale); the paths
  that instead *drop* that map (channel reset, `EndOfSession`,
  publisher eviction) emit nothing on purpose — the books are already gone and the recovery is a
  `Clear`-led re-baseline, which discards the consumer's buffer rather than committing it. All gate emission **per instrument** on a known definition (precision before price). The
  quote/trade/depth cross-transport dedup is **not** here anymore — it moved to `arbiter.rs`.
  All three hold their `RefDataState` in a shared `PerPublisher<D>` map keyed on the datagram source
  IP address and bounded by `MAX_PUBLISHERS` (#97): `reset_count` is per `(source_ip, group, port)`, so under
  a shared port block one publisher's restart would otherwise clear every publisher's definitions and
  blank the venue. Reads take the **non-inserting** `PerPublisher::def`; only the refdata handlers use
  the inserting `get`, so a forged-publisher market-data flood cannot evict a real publisher's definitions.
  `MboProcessor` reconstructs an **independent book per `(publisher, instrument)`** (keyed on the
  datagram source IP address): two publishers mirror one feed but their instance-scoped per-instrument delta
  sequences collide, so the books can't be merged. `SnapshotOrder` carries only a `snapshot_id` (no
  instrument id) and routes **only to the originating publisher's** building book. `emit_depth` stamps
  `source_ts_ns = book.last_event_ts()` (a per-*event* time) while coalescing per *datagram*, so two
  datagrams in one tick can emit two depths with the same `source_ts`; this is **benign** under the
  content-inclusive depth floor (same tick + same leader + content unlike its last → both admitted, distinct
  content → distinct oracle key) — we deliberately do **not** mutate `source_ts` with a synthetic
  tiebreak (it's a latency stamp; PROTOCOL.md promises only full-state/self-heal, not a unique
  `source_ts` per depth).
  `MbpProcessor` keys its books on **`(publisher, channel, instrument)`** — two paths mirror one feed
  with unrelated per-instrument delta series, and one group is sharded across channels whose state
  machines are independent — and carries the design's cross-instrument/cross-publisher conformance
  items: `SnapshotLevel` routes by the **open group** per `(publisher, channel)` (never by
  `snapshot_id`, which is monotonic per `(channel, instrument)` and so collides across instruments
  within a rotation), a **cross-instrument** buffer budget (`MAX_BUFFERED_DELTAS_ACROSS_BOOKS`, 2^20;
  overflow drops the largest instrument's buffer and marks it `Gap` rather than taking the channel
  down — `pricebook`'s per-book cap is a quarter of it, so the budget only binds with several heavy
  books), `EndOfSession` scoped to the emitting `(publisher, channel)` (the order-keyed handler's
  venue-wide clear would tear down a live peer path's published book), and a channel reset on any
  **change** of the datagram header's `Reset Count` (`!=`, never `>`, so the `255 -> 0` wrap counts) —
  read from the **market-data role only** and only for a publisher whose reference data we already
  hold: the three ports carry one era on three sockets, so a memo shared across them would re-reset
  the channel on every interleaving of a restart's backlog, and minting reference-data state from the
  market-data path is what would let a forged-publisher flood evict the real publishers' definitions. A
  snapshot group whose era disagrees with the market data's is refused for the same reason — it
  belongs to the publisher's previous run, and installing it would republish a dead session's book.
  `buffered_total` is a running total maintained by the single `with_book` seam so the budget check is
  O(1); a test recomputes the true sum after every mutation path. Per-market health transitions are
  reported to the arbiter's `StickyAuthority` (`set_book_health`) off `serves_a_book()`, never
  `status()`, which is what fails a gapped path over to its peer without failing over a healthy one
  mid-rotation. ⚠️ That report's transition memo records what was **filed**, never what was
  computed (#163): an `InstrumentReset` purges `revealed` in the same message that reports unhealth,
  so the install that readmits the instrument has no venue to file under, and marking that report
  done would leave the path unhealthy at the gate with a `Ready` book — the market then sits on a
  stale peer while a live path is on the wire. The memo also stores the Source ID it filed under: a
  report under a different one after a filed `false` first withdraws that unhealth, since an
  `InstrumentReset` purges `revealed` and nothing would ever report on the old market again. `send_book`'s own `Ready` gate is unchanged, so a path mid-rotation keeps the market
  and publishes nothing until the install's re-baseline. ⚠️ **At every event close it asks the arbiter
  whether the replay entry is owed a republish** (`Arbiter::book_rebaselines_owed`: the entry is not
  `baselined()` and this path is `last_admitted`) and, if so, closes with `emit_rebaseline` instead of
  the plain closing batch. Nothing else can restore that entry for a price-aggregated market: only a
  `Clear`-led batch from the serving path does, a book that stays `Ready` never re-installs, and the peer's
  install is dropped by the gate — so on the live Oregon bridge one event past the replay cap took UNI
  off every new subscriber for 2 h 12 min while the bridge held a correct book (2026-09-24). Before
  this, only two things released such a market mid-era, both incidental: an entire-side `BookClear` of
  both sides in one event from the serving path, or that path's book gapping and re-installing while
  no healthy peer exists (so no transfer happens). The four routes
  (the cap, a transfer onto an incomplete accumulator, eviction, a reset) all recover here at the
  serving path's next close while its book is `Ready`; one that is not `Ready` hands the market to a
  healthy peer or re-installs at its next rotation. Asked **only at a close**, never at a mid-event
  datagram end, or the republish would go out `last: true` holding an intermediate book. It also runs
  the shared `SeqTracker` per
  publisher — **bounded** here alone (`SeqTracker::bounded`: an advance past `MAX_SEQ_ADVANCE`, 1,024,
  is processed without moving the anchor, and `SEQ_RESEAT_NS`, 5 s, of such advances, each within the bound of the one before and none in
  bound of the anchor, re-seats to the latest, so an outlier restarts the run rather than becoming the anchor), so one far-ahead sequence cannot make every real boundary read
  stale (⚠️ a channel quiet for 5 s is not covered: two consistent far-ahead datagrams that far apart re-seat it); top-of-book stays unbounded because its channel-0 sequence is global across groups and jumps
  routinely — on the **market-data role only** and drops a `SeqCheck::Stale` datagram whole, as
  `TobProcessor` does: a stale datagram's deltas are refused as duplicates anyway, but a
  `BatchBoundary` carries no sequence of its own, so an old one moves `last_batch` backwards and
  closes every open event at a slot the venue has left — committing each consumer's buffer mid-event.
  ⚠️ Independently of that check, a boundary naming a slot the channel has **already committed** does
  not move `last_batch`: the high-water stands and `batch_id` goes absent until the publisher passes
  it (`dz_mbp_slot_regressions_total`, `ChannelBatching::slot_regressed`), because PROTOCOL.md
  promises a consumer's committed slot never moves backwards within an era and carrying the
  high-water forward instead would claim a slot the batch's content is older than. A price-bounded `BookClear` publishes the **exact levels it removed** (reported by
  `PriceBook::on_delta` through a reused buffer): the wire `Clear` carries no price bound, so a
  whole-side clear would tell the consumer to drop levels this book still holds. Its
  `ManifestSummary`/`InstrumentDefinition` branches are `handle_refdata`-gated exactly like the three
  siblings' — decode does not care which physical port a type arrives on, so without it one forged
  datagram on the market-data or snapshot port clears a publisher's definitions and every emission
  path (which all gate on a resolved definition) goes dark for the venue — and it drains
  `PerPublisher::take_evicted` into `forget_publisher`, which drops the evicted publisher's books,
  `revealed`/`announced_symbol` entries and per-channel snapshot/reset memos together.
- **`ingest/codec.rs` / `codec_midpoint.rs` / `codec_mbo.rs` / `codec_mbp.rs`** — pure decoders for each protocol's
  little-endian fixed-size datagrams, all built on `ingest/codec_common.rs` (shared 24B datagram header, 4B
  message header, LE readers, `cstr`, and the generic `decode_datagram_with(magic, ...)` walker).
  **`codec.rs` (TOB) offsets are validated byte-for-byte** against the authoritative Go decoder in
  `edge-multicast-ref` — **do not change them without re-validating**. **`codec_mbo.rs` is now
  field-by-field validated too (#4):** shared-with-TOB types reuse the byte-validated TOB layout,
  and the MBO-specific types are pinned by offset-independent unit tests plus a real-datagram decode
  test over the byte-validated committed golden fixtures (`tests/codec_mbo_fixtures.rs`). ⚠️
  **`codec_midpoint.rs` offsets still come from the edge-feed-spec draft and are NOT
  reference-validated**; its round-trip tests only pin self-consistency, so validate against a live
  datagram hexdump before trusting its output (see "Conventions" below). **`codec_mbp.rs`
  (Market-by-Price, magic `0x4442`, #95)** is validated field-for-field against the Go decoder **and
  against two committed real captures** (`tests/fixtures/mbp*.bin` — a sharded multi-channel set and
  a dense single-channel set, `tests/codec_mbp_fixtures.rs`); four types absent from both captures
  stay offset-test-only — and the `edge-kalshi-perps-mbp` group is live, so those four now decode against real
  traffic for the first time. It is the one codec that enforces **exact** body-length
  equality per type rather than bounds-checked reads (`SnapshotBegin` is a prefix-superset of MBO's,
  so a lenient decode would
  read `depth_bound` — whose `0` claims a *complete* book — from whatever follows the body), and
  therefore also the one that rejects an unimplemented `SCHEMA_VERSION` itself rather than leaving
  it to the shared walker: without that gate the length rule would silently reject a v2 datagram whose
  bodies legally grew, and the whole feed would decode to `Other`.
- **`ingest/book.rs`** — `BookState`: per-instrument L3 order book + the MBO snapshot+delta recovery state
  machine (`Synced`/`Recovering`), using the per-instrument delta sequence and snapshot anchor.
  Codec-agnostic (`DeltaOp`/raw ints) so it's unit-tested in isolation; derives top-N `depth` **and**
  the order-level changes the `book` product is built from — `on_delta_reporting` appends one
  `OrderChange` (raw ints, absolute resulting quantity) per applied event and nothing for one it
  rejects, and `order_set` materializes the whole book, deterministically ordered so two publishers'
  copies compare byte-for-byte. The removed-order set (`MAX_REMOVED_ORDERS`,
  `dz_mbo_removed_evicted_total`) is **defence in depth, not the cross-publisher guard**: one book sees
  one publisher's feed, where the sequence check already rejects a repeat, so what it catches is a
  forged `Add` re-using a dead id at a contiguous sequence. The racing guard is at the merge point
  (`arbiter.rs`), the only scope with the shared identity to see a *peer's* delete. A refused `Add`
  still consumes its sequence number, or the next contiguous delta would read as a gap. Session and
  instrument resets, and a snapshot install, all clear the set: each is a fresh id space.
- **`ingest/pricebook.rs`** — `PriceBook`: per-instrument **price-keyed** book + the market-by-price
  snapshot+delta recovery machine (`AwaitingSnapshot`/`BuildingSnapshot`/`Ready`/`Gap`). A **sibling**
  of `book.rs`, not a reuse: the wire is already price-aggregated and each level carries its absolute
  resulting quantity, so `Action` never gates the apply (quantity alone decides) and the
  `Add`/`Cancel`/`Execute` vocabulary does not apply. Reports the levels a `BookClear` removed through
  a caller-supplied buffer, since the wire `Clear` has no price bound.
  ⚠️ **Once `Ready`, a book declines every rotation for the rest of the publisher era** — each one is
  captured behind the deltas it has applied — so the group that *installed* is the book, permanently.
  That is fine until a publisher restart, whose new era's first rotation is served from a book the
  publisher is still refilling: the short install then pins, and is republished to every consumer and
  into the WS bootstrap as a **complete** `Clear`-led re-baseline. `on_snapshot_begin` therefore
  re-anchors (`force_resync`, `BeginOutcome::Resynced`, `dz_mbp_reanchor_total{reason="short_book"}`)
  when **two** declined rotations claim completeness (`depth_bound == 0`) and declare materially
  more levels than the book holds. ⚠️ **One rotation is not evidence**: a book that legitimately
  *shrank* since a rotation was captured — a whole-side `BookClear`, or enough deletes past that
  rotation's `last_instrument_seq` — is indistinguishable from a short install by shortfall alone,
  and the rotation *after* such a clear is captured post-clear and declares the true smaller total,
  which clears the strike. The two strikes are keyed on `snapshot_id`, because a multicast wire
  redelivers datagrams routinely and one rotation must never be its own confirmation. ⚠️ **"Two"
  means two complete rotations with no agreeing one in between, not two in a row on the wall
  clock** — a bounded rotation returns before the strike is read, so nothing expires it by elapsed
  time and a strike armed an hour ago can still be confirmed. Deliberate: the evidence does not
  rot, and acting on stale evidence costs the same single bounded failover as acting on fresh
  evidence. ⚠️ **The triggering rotation cannot install itself**: `on_snapshot_end`
  takes `last_applied_instrument_seq` from the group, which is behind what a `Ready` book applied, and
  the deltas in between were *applied* rather than buffered — so `replay` would gap and drop the book.
  Bridging that needs a rolling per-book buffer of applied deltas; instead the repair is deferred one
  rotation (~18.5 s measured on Phoenix), with `serves_a_book()` false meanwhile so the existing health
  override hands the market to the peer. **"Materially" is a jitter bound, not an acceptance of a short
  book**: the shortfall must exceed both 8 levels and 10% of the declared total, against the 1–3% a
  rotation captured a few hundred ms early shows on a ~550-level book — every shortfall under it is
  still recorded on `dz_mbp_declined_rotation_shortfall_levels`, because completeness is the
  publisher's own claim and a short complete-flagged group is a publisher defect, not something to
  tolerate silently. `total_levels` is wire-supplied and unauthenticated and can now take a market out
  of `Ready`, so three things bound it and their **order inside `on_snapshot_begin` is load-bearing**:
  `MAX_LEVELS_PER_BOOK` and the `required_anchor_seq` check run first, a bounded group never triggers
  it at all, and `REANCHOR_MIN_INTERVAL_NS` (60 s, longer than one rotation) allows one per book.
  `on_snapshot_end`'s success path is the **only** place `Ready` is entered and so the only place
  the strike has to be cleared.
- **`ingest/subscriber.rs`** — `RefDataState<D>`, the reference-data state machine, **generic over** any
  instrument-definition type implementing `InstrumentDef` (its id + manifest seq), so all three
  protocols reuse it. Collects definitions tagged with the latest `ManifestSummary` seq; `ready()`
  (true once `defs.len() == expected_count`) reports when the *whole* set is known. **Emission gates
  per instrument, not on `ready()`**: a processor emits as soon as `definition(id)` resolves, so
  consumers never see a price before its precision, but a single symbol flows without waiting for
  the full set (an all-or-nothing gate could wedge the feed on a startup/reset race). Uses
  wraparound-safe u16 sequence comparison (`is_later`). One instance tracks **one publisher** — the
  per-publisher map lives in `processor.rs` (`PerPublisher`), keeping this state machine
  single-publisher and unit-testable.
- **`sinks/handshake.rs`** — shared WebSocket handshake and `Origin` policy: all WebSocket sinks
  admit a missing `Origin` or an HTTP(S) origin on `localhost`, `127.0.0.1`, `[::1]`, or
  `host.docker.internal` at any port. Non-loopback binds also admit a matching `Host` authority
  after default-port normalization. `--ws-allowed-origins` adds comma-separated origins, and all
  three installers relay `DZ_WS_ALLOWED_ORIGINS`.
- **`sinks/ws.rs`** — fans the broadcast out to clients (on by default at `127.0.0.1:8081`, loopback
  because it has no authentication; disable with an empty `--ws-bind`). **Serializes each message once, not per client:** a single serializer task reads the
  `Arc<FeedMessage>` backbone, stamps one shared `ws_send_ts_ns`, renders the JSON once, and
  re-broadcasts a ready-to-write `Arc<PreparedFrame>`; each client task only filters and writes a cheap
  `Utf8Bytes` clone (so N clients cost one serialization, and `ws_send_ts_ns` is one instant shared by
  all consumers of a message — see PROTOCOL.md). With no clients connected the serializer skips the
  work. On connect it replays the instrument snapshot (precision first) **then the latest
  `depth` per symbol and each market's accumulated `book` re-baseline** (both full state, the `book` one
  materialized from the serving path's `BookAccumulator` and scoped by the `channel` filter dimension like
  every other dimension), then streams quotes/trades/midpoints/depth/book. ⚠️ **A market the
  bootstrap skips is withheld from that client until its accumulator is whole again**
  (`WithheldMarkets`): one accumulated partway holds only what moved since, and one **mid-event**
  has batches buffered behind their `last` that are in no bootstrap and — if they were broadcast
  before this client's `rx` subscribed — in no queue either, so applying what does arrive leaves the
  untouched levels at invented values. ⚠️ **What releases it is the market's next *completed event*,
  never its next producer re-baseline.** `withheld_bootstrap` re-reads the accumulator on every
  frame for that market and on a 1 Hz sweep (a market that goes quiet mid-event produces no frame to
  carry the check, and is the one whose bootstrap the client cannot get any other way), and sends
  the bootstrap the join owed the moment `baselined() && pending_empty()` holds — under a second,
  where a re-baseline is one or two an hour. Releasing on the re-baseline was #163's own rule and it
  left a fresh subscriber with no book at all for a live market on 5 of 8 joins against the Oregon
  bridge, quotes and trades flowing throughout. The wait is bounded by
  `BOOTSTRAP_RELEASE_DEADLINE` (5 s, a `WsConfig` field so a test can collapse it): past it the
  client is bootstrapped from the last complete state anyway and the open event's earlier batches
  are lost to it (`dz_ws_bootstrap_withheld_total{release="deadline"}`). ⚠️ **A market with no
  complete book anywhere in this process is never released, deadline included** — there is nothing
  honest to send, and dark beats a book that claims to be whole. ⚠️ **Out of scope is not
  withheld** (`Withheld::OutOfScope`): a market the unfiltered connect replay withheld and a later
  `subscribe` narrowed away is owed nothing, so it leaves the list — conflating the two kept it
  there for the life of the connection, charging every frame to
  `dz_ws_frames_dropped_total{reason="awaiting"}` and holding the 1 Hz sweep on the shared
  `BookSnapshot` mutex for it. The pairing that makes dropping it safe is that **`unsubscribe` runs
  the `Replay::Books` bootstrap for what comes back into scope**, exactly as `subscribe` does for
  what enters it: a widening onto a market with neither a bootstrap nor a withhold is the
  invented-levels corruption again. ⚠️ **A replayed market
  records a per-client watermark and every `replay_scoped()` call takes one**, because `rx` is
  subscribed in the accept loop and the caches are read after the handshake, so the frames in
  between are queued *behind* a bootstrap that already holds them — harmless on full-state
  `quote`/`depth`, permanent corruption on the incremental `book`/`order_book`, which is the
  backwards-walking book Ellipsis measured against Phoenix. The watermark is
  `BookAccumulator::wire_ts_ns`, the newest `recv_ts_ns` the accumulator has **folded**: a batch
  still awaiting its `last` is not in what `to_book` materializes, so counting it would drop the
  batches the bootstrap is missing. ⚠️ **The gate is strictly `<` and a tie must be forwarded** —
  one datagram straddling a `BatchBoundary` emits two batches for a market at that datagram's one
  stamp, and only the first folds, so `<=` would drop the second and the next boundary would
  deliver its `last` over a buffer missing those changes. Re-delivering a tie is free: a change
  carries an absolute size and the bootstrap ends at the last folded batch of the tie set. Moving
  the subscribe after the snapshot instead trades the overlap for a gap and is the worse bug.
  ⚠️ **The only thing a watermark may drop is the queued prefix that predates the bootstrap**, so it
  is *spent* by the first frame that passes it — broadcast order is wire order, so everything after
  that frame is newer than the bootstrap whatever its stamp says — and expires at
  `BOOTSTRAP_RELEASE_DEADLINE` regardless. Both rules exist because the stamp is a wall clock:
  every book frame carries `now_ns()` (the datagram's, or the materializing read for the arbiter's
  synthesized re-baselines), so a backwards host-clock step is all it takes for a watermark to sit
  above the whole live feed and take that market off a client for the life of the connection. The
  drops are `dz_ws_frames_dropped_total{reason="watermark"}`, the withheld ones `reason="awaiting"`. Replay is one
  `replay_scoped()` used three times, and `Replay::{Full,Books}` is what says how much of it goes out:
  **`Full`** on connect (unfiltered — no subscriptions yet) and per `subscribe` (scoped to the filter
  just added, so a client that narrows after connecting is bootstrapped without replaying every
  market), **`Books`** to repair a lagging client. That split is the #149 fix and it is a
  self-healing argument, not a cost saving: `quote`/`depth` are full state and correct themselves on
  the next message, and an `instrument` lost under backpressure is re-announced on the next refdata
  burst — which is the whole reason `INSTRUMENT_REANNOUNCE_NS` is a rate limit and not a latch — so
  the only product a drop can permanently corrupt is the incremental `book`/`order_book`. Replaying
  the catalog instead wrote O(catalog) into a client that was *already* behind, blocking the very
  recv loop whose stall caused the lag, so the repair re-armed the lag that asked for it and the
  connection converged on replaying: measured at 144k frames/s of which 99.86% were `instrument`, with
  every surviving book message a re-baseline whose following levels never arrived, and `/v1/status`
  timing out behind the catalog clone that replay takes under the shared instrument mutex. The repair
  is also **paced** per client (`WsConfig::lag_repair_min_interval`, defaulted from
  `LAG_REPAIR_MIN_INTERVAL` — the same trade `sinks::hyperliquid`'s `REBOOTSTRAP_MIN_INTERVAL`
  prices; a field rather than a bare constant so a test can collapse the window and prove a
  *coalesced* lag is still discharged, which is the half a predicate test cannot reach), measured
  from the **end** of the previous repair so the pace bounds the duty cycle and not merely the count and a lag inside the window is *owed*, not
  dropped — `lag_repair_ready` holds it and the top of the client loop discharges it once the window
  passes, so a client lagging faster than it can be repaired still ends up with a correct book without
  ever driving a replay loop. A repair is only owed to a client that can actually receive a book
  (`lag_repair_reaches`): `type` is the one filter dimension that rules the product out wholesale —
  `venue`/`symbol`/`channel` narrow *which* markets are repaired, possibly to none — and what that
  spares a `{"type":"quote"}` subscriber is the market scan itself, taken under the mutex the ingest
  emit path shares, not the frames (its filter would have excluded every one).
  `dz_ws_lag_repairs_total` against `dz_ws_client_lagged_total` is what shows the pace working — it
  counts the repair **pass**, never the re-baselines the pass wrote, because a pass whose filters
  match no baselined market (every pass, where no feed carries books) sends nothing and the pace is
  still the thing being read. ⚠️ **A serializer `Lagged` owes every book client the same repair**, and no client's `rx` reports it: the serializer bumps a loss generation, published on a `watch` (so a client with nothing queued still wakes) before the next frame is stamped with it. A client reads it before each covering replay (connect, repair), and a book frame stamped below it is already in that replay and is dropped — the `recv_ts_ns` watermark cannot exclude it, since a pre-loss tie passes and reverts levels the lost batches moved. While a repair is owed, pace included, book frames are suppressed, and the pace's deadline has its own `select!` arm. ⚠️ Not exact: a frame stamped at `covered` can tie the repair's watermark with a batch a *later* loss took and revert it; that loss's own repair corrects it within the pace. Closing it needs a fold sequence the arbiter stamps. Implements the
  PROTOCOL.md v1 surface: optional per-client subscribe/unsubscribe filtering (empty filter list =
  firehose) over five dimensions — `venue` (case-insensitive), `source_id` (the one that separates
  several Source IDs sharing a name, e.g. Binance's 6 and 8; `status` carries one too, so it gets
  no carve-out; a book frame matches on its replay key's id, since that is what its bootstrap is
  matched on), `symbol`, `channel` and message `type` — through **one** `SubFilter::matches` that
  both the symbol-bearing and the venue-level (`status`) paths call, so a new dimension can't silently exempt half the feed; a channelless
  message is excluded by an explicit `channel` filter, with `status` (venue-level) the one carve-out —
  `instrument` carries its own channel and is filtered like `book`, including on the replay path. Plus app ping/pong + server WS-ping heartbeat with idle-timeout reaping, and the limits
  (max clients/subs/inbound-rate, broadcast backpressure where a slow client drops oldest). The
  listener is bound via `ws::bind()` (separate from `ws::serve()`) so the reconciler can treat a bind
  failure as non-fatal — a taken port disables the sink but leaves the tunnel running — and activate
  the sink only once a market-data feed is subscribed.
- **`sinks/hyperliquid.rs`** — the **Hyperliquid-compatible** sink (`--hl-ws-bind`, on by default at `127.0.0.1:8082`,
  **not** subscription-gated): the same broadcast re-served in *Hyperliquid's* schema so an existing
  Hyperliquid client needs only a URL change. A **rendering, not a second pipeline** — no ingest state,
  no dedup identity, no arbitration input — so it is documented in `docs/output-sinks.md` and **never**
  in PROTOCOL.md, which is the contract for our own protocol only. Scoped to every Source ID named
  like ID 1 (`renders`), so the XYZ builder DEX's 7 too, as Hyperliquid serves it on one socket
  (`coin` is our `symbol`; a builder DEX's carry its `dex:` prefix), with `bind()` split from
  `serve()` like `ws`'s. Three channels off the
  order-keyed `BookAccumulator` in the shared `BookSnapshot`: `l2Book` (snapshot-per-update from
  `price_fold()` — whose per-level order count is the whole reason the accumulator is order-keyed;
  honours `nSigFigs`/`mantissa`/`nLevels`), `l4Book` (the publisher's
  externally-tagged `{"Snapshot":…}`, then `{"Updates":…}` order diffs) and `trades`.
  `bbo` renders our top-of-book `quote` only, never the MBO book's top: each frame replaces the consumer's quote, so a second arbitrated view of the market would alternate with it. A side with no size is `null`, because the decoder encodes an absent side as zeros. Nothing is sent on subscribe, as Hyperliquid sends `bbo` only on change. Two references
  define the wire and one rule settles them: **NautilusTrader v1.227.0 wins for anything it parses**
  (`l2Book`/`trades`/`bbo` field names and types, `n` as a number, the `B`/`A` side spelling, `{"channel":"pong"}` for its
  30s `{"method":"ping"}`), and the **DZ Hyperliquid publisher** (`malbeclabs/hyperliquid`,
  `app/publisher/server/src`) is the only authority for `l4Book`, the significant-figure arithmetic and
  the `nLevels` extension. ⚠️ **No rendering happens under the shared `BookSnapshot` lock** — that is
  the mutex the arbiter's `apply_book_replay` takes on every published batch, so a book render held
  across it stalls every receiver on every feed; `take_market`/`take_markets` clone the accumulator out
  (itself O(book), and the cheapest snapshot on offer — measured ~617 µs against ~8.9 ms to fold and
  ~5.2 ms to materialize the order set under the guard) and every rendering step runs after the guard drops. **Everything shared across
  clients is paid once per batch, in `prepare_loop`/`prepare_one`**, a second broadcast hop modelled on
  `ws`'s serialize-once stage: it takes that mutex once, clones once, folds once (`price_fold` is
  view-independent) and renders the `l4Book` frame once, then fans out `Arc<Prepared>`; only the
  per-view `l2Book` rendering stays per client. Paid per client instead, 64 clients meant ~39 ms of
  arbiter stall a batch. `Wants` refcounts what any client actually reads, so a market nobody is
  subscribed to is never folded; `dz_hl_sink_folds_total` is the check. The stage's own `Lagged` becomes
  a `Prepared::Resync` — clients see their own lag but not the stage's, and `l4Book` cannot self-heal
  without being told. `l2Book` is gated on `baselined() && is_order_level()`: it *replaces* a Nautilus
  consumer's book wholesale, so a market accumulated partway through must be withheld, not published as if
  whole — and a price-aggregated market, whose orders this sink cannot read, would render as an empty
  book. An `l4Book` **re-baseline renders from the batch**, which is complete by construction, never
  from the accumulator (advanced *before* the broadcast, so a queued client would get a snapshot
  containing batches it has not applied and then apply the older diffs on top); a *bare* clear — the
  arbiter's degraded re-baseline — still becomes an empty `Snapshot`, since this channel has no clear.
  ⚠️ **A `coin` is a truncated display label, not an identity**: a subscription resolving to more than
  one market is refused, and one that is served is pinned to the market it bootstrapped from. An
  out-of-range `nSigFigs`/`mantissa` is **rejected** rather than coerced (a substituted bucket yields
  prices that look like the venue's and are not); `nLevels` only truncates, so it clamps. The schema's
  account-model fields (`users`/`hash`, an order's `user`/`timestamp`/`orderType`/`tif`/`cloid`,
  `height`, `order_statuses`) have no counterpart on the MBO wire and are null/zero/empty — parseable,
  never meaningful. `timestamp` is deliberately `0` rather than the book's event time: that stamp is one
  instant shared by every order in a snapshot, which a consumer ageing orders reads as real. Order diffs use all three
  of the publisher's variants, and the choice is load-bearing: `new` asserts that an order the recipient
  does not have is now resting and `update` that one it does have changed size, so a partial fill is the
  second. A change to an order this channel has already published is `update{origSz,newSz}`, where
  `origSz` is what **this channel last published** (`MarketOrders`, bounded per market and per order) —
  the arbiter can refuse a change that never reached the wire, so a producer-side prior would describe a
  book no consumer here holds. ⚠️ The publisher's own book builder (`listeners/order_book/state.rs`,
  which inserts a `New` only against a matching opening order status) is the closest statement of the
  variants' meaning that exists, but it consumes the node's raw book diffs rather than this channel:
  **there is no reference `l4Book` consumer in either source**, so nothing here should be written as
  though a particular client's behaviour were known.
  The accept loop never propagates an error (an ended task leaves this sink off until
  restart: unlike `ws`'s, no reconciler respawns it), and the client limits are constants, of which
  the inbound rate cap is the load-bearing one — a subscribe frame is tens of bytes and costs a whole
  book to answer, and the `subs.contains` guard cannot see an unsubscribe-then-resubscribe loop. A
  WebSocket `Ping` is charged against that cap too (it costs an outbound `Pong`), and crossing it sends
  a `Close` before the socket goes, or the error frame that says why races the peer's undrained queue.
  A lagging client is re-bootstrapped on `l4Book` at most once per `REBOOTSTRAP_MIN_INTERVAL`, since
  that frame is the most expensive the sink produces and is what makes a struggling client lag again;
  a second gap inside the window ends the connection.
- **`sinks/binance.rs`** — the **Binance-compatible** sink (`--binance-ws-bind`, on by default at `127.0.0.1:8083`, **not**
  subscription-gated): Binance's `quote`/`trade` re-served as Binance's `bookTicker`, `aggTrade` and
  `trade`, so a Binance client needs only a new WebSocket base URL. A rendering like `hyperliquid`'s,
  documented in `docs/output-sinks.md` and never in PROTOCOL.md, and it reuses that sink's limits and
  helpers. The compatibility target is **NautilusTrader v1.231.0**: its Rust futures and spot-JSON
  clients and the Python client a Python `TradingNode` runs. The **path picks the engine**, `/usdsm`
  Source ID 6 and `/spot` 10, with no default because both list `BTCUSDT`; `/ws` or the bare path sends
  bare events (Nautilus's futures client uses its base URL verbatim) and `/stream` wraps them (its spot
  and Python clients append `/stream`). Below the engine the paths are Binance's own, for CCXT, python-binance and Binance's SDKs: streams named after `/ws`, and USD-M's `/public`, `/market` and `/private`, which split the three streams as Binance does (`Category`). Four traps, each checked against that source:
  ⚠️ **prices and quantities render at the instrument's declared precision, trailing zeros kept** —
  from the wire integers (`QuoteWire`, and `TradeWire` on a trade), never the scaled `f64`s, which
  round past ~15 significant digits, nor the instrument catalog, which can already hold a later
  definition than the one a queued print was scaled with — because the Python client
  takes a value's precision from its string, `QuoteTick` refuses a bid and ask of different precision,
  and the risk engine refuses an order more precise than the instrument; `hyperliquid`'s trimmed
  `num()` breaks the first, a fixed padding the last. ⚠️ **A refusal carries no `id`**: the futures
  handler reads any frame with one as that request's acknowledgement, and a missing `result` as
  success. ⚠️ **A stream is never refused at the handshake**, only in-band: the Python client names its
  first stream in the URL (`/stream?streams=`), and a failed connect leaves its `_is_connecting` flag
  set, so every later subscribe on that client waits forever. Only an unknown path or query parameter
  fails the handshake. ⚠️ **Placeholders**: `u` is `0` (the feed carries only its low 32 bits, and
  Nautilus's book reads a sequence of `0` as none), and each `aggTrade` is one execution with `a`, `f`
  and `l` all the raw trade id — the publishers decode Binance's per-execution `@trade` topic. A
  `SUBSCRIBE` naming a refused stream beside served ones is still acknowledged: after a reconnect
  Nautilus re-sends every topic, never-acknowledged ones included, in one request, so an
  all-or-nothing ack would leave the client with no stream at all. Beyond `hyperliquid`'s limits,
  **every** inbound frame is charged against the cap (binary and pong included), every write is
  bounded by `IDLE_TIMEOUT` (a pending send also stalls the heartbeat and idle reap, so a peer that
  stops reading would otherwise hold its slot for good), and the client is subscribed only after
  the handshake. Clients read a shared stage (`prepare_loop`) that forwards only Binance's quotes and
  prints, so other feeds' traffic wakes none of them, and each `(kind, framing)` of a message is
  rendered at most once, by the first client that sends it (`Prepared`): N clients cost one render
  and an unsubscribed stream none.
- **`sinks/kalshi.rs`** — the **Kalshi-compatible** sink (`--kalshi-ws-bind`, on by default at `127.0.0.1:8084`, **not**
  subscription-gated): Source ID 3's event contracts in Kalshi's trade-API WebSocket protocol at
  `/trade-api/ws/v2`. A rendering like `hyperliquid`'s, documented in `docs/output-sinks.md`, never
  PROTOCOL.md; Kalshi's docs are the authority and NautilusTrader 2.0.0rc9's data client the
  acceptance test. ⚠️ **Gated on the definition's `Asset Class` (2, Prediction Binary) at −4/−2**,
  never on `category`: perps share the Source ID and a renamed category would render them as YES/NO
  books. ⚠️ **`orderbook_delta` is relative**, so the shared stage (`prepare_loop`) is the single
  writer of what every client holds: it folds each logical event at its `last` and publishes the net
  per-level change under one `clock`. A snapshot is copied from the stage under the sink's own mutex,
  stamped with the stage's `clock` rather than its market's (an eviction leaves removals queued),
  and a client skips a queued change at or below it; committing before broadcasting is what makes
  that exact. ⚠️ **A replaced book goes out as deltas, removals first**:
  Kalshi clients apply a snapshot only on subscribe and `get_snapshot`, and Nautilus rejects a crossed
  or locked book after *each* delta, so any other order fails a re-baseline that moves the spread.
  ⚠️ **A both-sides clear is whole only if the replay entry is** — the arbiter's degraded re-baseline
  is a bare clear. ⚠️ **A re-read of the replay entry is ahead of the broadcast**, so from one until
  the stage has drained what was queued when it counted (`catching_up`), every close re-reads rather
  than folds: folding those batches again walks levels back. The count is taken **after** the read:
  the arbiter writes before it broadcasts, so a count taken first misses a commit landing in
  between. ⚠️ **Each event market has two keys**: both
  hosts publish it and each numbers instruments itself, so the edge-connect channel fold cannot merge
  them. The stage follows one key per ticker and fails over to the other (`FAILOVER_NS`, or a book
  that is not whole); a second key is never an ambiguity to refuse. ⚠️ **Nothing a client does closes its
  connection but the idle reap**: Nautilus does not reconnect, so a lagging client gets one skipped
  `seq` on its book and trade subscriptions and an over-rate command gets code 27. ⚠️ **Every `error`
  makes Nautilus gap all its books**, and an error on a subscribe fails its `connect()`, which is
  why `market_lifecycle_v2`, subscribed on every connect, is acknowledged and silent. ⚠️ **With no
  client connected the stage still folds** books, the `clock`, `tops` and the gate, since a late
  client's snapshot and ticker replay are read from them; it renders nothing. Whether a client is
  connected is read under the stage's lock, so one connecting after an idle fold snapshots a state
  that holds it. The signed
  `KALSHI-ACCESS-*` headers are never read, so never logged (`tests/kalshi_sink_logging.rs`).
- **`sinks/api.rs`**'s `/v1/products` rows carry `book_complete` (the replay entry's `baselined()`,
  absent for a market with no book), read off the same `BookSnapshot` lookup `feed_kind` already makes.
  It is the one place a market withheld from every new WebSocket subscriber shows without the
  metrics endpoint, which is off by default: `status` is venue-level and reads `online` throughout.
- **`sinks/api.rs`**'s `GET /v1/status` carries four accounting blocks beyond per-venue
  `online`/`offline`: `registry` (which feed-registry document this process resolved — a URL, a
  bind-mounted file path, or `"built-in"` — its `version`, and its row/receiver counts; the identical
  figures `main` logs once at startup as "feed registry resolved," read from
  `ingest::feeds::registry_info()` rather than recomputed, so a fleet-wide check of which document a
  host is running doesn't need log access), `history` (`history::Store::stats()` verbatim — products tracked/at cap,
  buckets, bucket budget, estimated bytes, window, evictions, late drops), `channels` (per enabled
  row that carries a channel id — every row but a flat one, see `ingest/channel_filter.rs` — its full
  published set with `allowed` from the channel filter alone, `bound` from **real** receiver liveness
  (`SharedFeedHealth::liveness`, keyed exactly as the reconciler's own receiver map — an
  admitted-but-unsubscribed channel reads `Unregistered`/`Down` here rather than a false "bound",
  the exact field the admin surface's own `GET` had to caveat instead of fix, since it has no
  liveness handle at all), `products` from `history::products_for` at the same `(venue, category,
  channel)` grain, plus `label` (registry-supplied, display-only) or, failing that, live-derived
  `symbol_prefixes` — one linear pass over the whole instrument catalog per request (not per
  channel), ranked by how many instruments carry each prefix (alphabetical tiebreak) and capped at
  8 sent, with `symbol_prefixes_total` reporting the true distinct count regardless of the cap so a
  client can render an exact remainder; both fields omitted rather than sent empty/null so a bare
  channel id reads as "no signal yet," never an error), and `process`
  (resident memory + cumulative CPU time read straight off the Prometheus **process collector**,
  deliberately independent of `--metrics-bind` so it still answers over `--url` against a remote
  host with neither the metrics endpoint nor `/proc` access enabled; `None`, never a fabricated `0`,
  when the collector isn't registered — it's Linux-only, see `metrics::Metrics::new`).
- **`sinks/admin.rs`** — the **one mutation path** in this crate, entirely separate from `/v1`
  (which must stay provably read-only) and **on by default, at loopback**
  (`--admin-bind`/`DZ_ADMIN_BIND` defaults to `127.0.0.1:9098`; set empty to disable it outright) —
  the exposure is accepted on the condition that the default never reaches past loopback. **No
  authentication**, and under host networking a wildcard bind is genuinely network-reachable, so an
  override must stay on loopback, never a bare wildcard. Three routes. `GET /admin/diagnostics`
  (read-only, and **needs no `X-DZ-Admin-Request` header** — that header guards mutations, and
  requiring it on the one command a stuck operator most needs would make it harder to run than
  `curl`) serves `ingest::diagnostics`' snapshot plus its verdict, reusing `api::process_block` /
  `api::registry_block` rather than a second copy, and adds a `binds` block (which surfaces were
  *configured*, the half `activation` cannot answer). It only ever *reports* — retrying a down tunnel
  stays `doublezero connect multicast` inside the container, so nothing on this surface spends the
  container's onchain identity. ⚠️ That route is **unauthenticated like the rest of this surface and
  the most informative one on it**: device/metro names, the tunnel name, every subscribed group code,
  the subscription rows' multicast IPs, the probed devices' codes and IPs, all four binds and the
  feed-registry URL. On the loopback default that is the same audience that could already run
  `doublezero status`; a non-loopback bind
  hands it to anyone who can reach the port. Loopback binds require a loopback `Host` with an optional port
  that may differ from the bound port. The query API also admits `host.docker.internal`. The other two
  routes are `/admin/channels`: `GET` reports the channel filter in force plus,
  per enabled row, which publishers/channels it **admits** — explicitly *not* the running receiver
  set (this surface has no handle on the reconciler's `active` map or `SharedFeedHealth`, so a `note`
  field says so rather than the response naming the field "bound" and inviting the exact mistake
  `sinks/api.rs`'s own `channels` block above had to fix); `POST ?channels=<spec>` replaces the
  shared `Arc<Mutex<ChannelFilter>>` through the identical `ChannelFilter::parse` the startup path
  uses — so nothing here can admit a row startup would have refused — taking effect on the
  reconciler's *next* tick via the existing spawn/abort diff, which is also what purges a departing
  channel's catalog/book/history state (`reconcile::forget_departing_channel`, above), not the
  instant the handler returns. The spec travels as a **query parameter, not a body**: this crate's
  hand-rolled `sinks::http` scaffolding never reads one, so `POST` refuses two distinct caller
  mistakes rather than silently misfiring on the natural instinct to `POST` a body — a **missing**
  `channels` parameter (400, distinct from present-and-empty, which is how an operator explicitly
  clears the channel filter) and a **non-empty request body** (400, detected via `Content-Length` —
  otherwise silently ignored, which is how `curl -d` or a library's default `post(url, data=...)`
  would quietly widen the channel filter to admit-everything while looking, to the caller, like it
  worked). Bind/serve split exactly as `ws`/`api` (a taken port disables this surface without taking
  the tunnel down) but deliberately **not** subscription-gated — an operator must be able to inspect
  or narrow the channel filter, and to diagnose and retry a tunnel, before anything is subscribed at
  all. That last property is what `GET /admin/diagnostics` rests on.
- **`model.rs`** — wire types (`NormalizedQuote`/`NormalizedTrade`/`NormalizedMidpoint`/
  `NormalizedDepth`/`NormalizedBook`/`NormalizedInstrument`, the `FeedMessage` tagged enum) and the
  `now_ns()` / `now_mono_ns()` clocks. Per-source state is keyed by `SourceKey` (Source ID plus its
  label; IDs past the unregistered cap share one key), never the name alone. `InstrumentSnapshot`
  and `BookSnapshot` are keyed **`(SourceKey, category, channel, instrument_id)`** — exactly
  `authority::MarketKey` — a
  market-by-price `symbol` is a truncated display label
  that collides across markets (confirmed against a real capture — two distinct instrument_ids
  sharing one truncated symbol, see `tests/fixtures/PROVENANCE.md`), so it is not an identity; a
  `(source, symbol)`-keyed map would have the second market's insert silently destroy the first's
  entry. `DepthSnapshot` (Market-by-Order only) is still keyed **`(SourceKey, symbol)`** — unconfirmed
  whether that feed's own truncated symbols can collide the same way; not addressed here.
  `NormalizedBook` is the **incremental** counterpart of `depth`: a batch of `BookChange`s with
  absolute per-level sizes, where a re-baseline is structurally `changes[0].action == Clear` (the
  reference consumer's book dispatcher branches on the action and never reads the advisory `snapshot`
  flag) and `last` is mandatory on the final batch or a buffering consumer wedges. `BookChange` carries
  `order_id` (`0` = price-aggregated), and `BookAccumulator` keys order-level changes by it while keeping
  the price maps for the aggregated kind; `price_fold` folds the orders into levels **with a count per
  level**, which a price-keyed accumulator structurally cannot produce, and `to_book(ReplayScope)`
  materializes either rendering, and `is_order_level` is what the book bootstrap follows so a client's
  bootstrap always matches the granularity the market streams (a subscription cannot ask for the other).
  It is also what picks the **wire type**: `NormalizedBook::order_level` (`#[serde(skip)]`, the same
  internal-only treatment `category` gets) selects `order_book` over `book` at the two points that
  render JSON — `sinks::ws::prepare` and `replay_scoped`. `FeedMessage::OrderBook` exists *only* to
  carry that tag: internally there is one book product (one accumulator, one authority gate, one
  replay entry) so the whole pipeline carries `FeedMessage::Book`, and nothing broadcasts the other.
  ⚠️ Do **not** derive the type from a batch's `changes`: an order-level re-baseline leads with a
  `Clear` carrying `order_id: 0`, and a lone clear is a complete message, so content cannot tell the
  two apart. The separation is a **compatibility requirement**, not cosmetic — see PROTOCOL.md
  *They are separate types*: a new `order_id` field on `book` would have corrupted every consumer
  that correctly ignored it. A `Clear` names a *side*, so it always carries
  `order_id == 0` and clears that side of **both** populations — routing it by id would leave every order
  of a re-baselined-away book resting in the replay map forever. Its pending-change cap now bounds only an event still awaiting its
  `last` — a terminated batch folds whatever its size, or a 44k-order snapshot install could never
  baseline. ⚠️ The cap is **reachable by real markets** (it counts changes, not levels: Phoenix UNI
  carried 8,204 in one slot over ~2,800 levels), and overflowing it un-baselines the entry, which the
  serving MBP path then republishes at its next close (see `MbpProcessor` above). Every write of a
  replay entry reports its completeness transition to `Arbiter::note_bootstrap`, which drives the only
  market-labelled series, `dz_book_bootstrap_lost_total`/`dz_book_bootstrap_withheld` — label sets
  capped, since a forged path's first batch for an invented market is enough to withhold it: the
  gauge by markets withheld **at once** (`MAX_LABELLED_WITHHELD_MARKETS`, pruned and its series
  removed on release), the counter by distinct markets **ever** (`MAX_LABELLED_LOST_MARKETS`, never
  pruned, since removing a counter's series resets it and breaks `rate()`). `BookSnapshot`
  holds a `BookAccumulator` per market rather than the last message, because an incremental product's
  last batch bootstraps nothing — it accumulates what a consumer would and materializes a clear plus
  the full level set on demand. It commits per *logical event* (buffering until `last`), since
  `to_book` stamps `last: true` and a half-applied rebuild would replay as a complete torn book, and
  it is honest about completeness only while `baselined` holds. The arbiter's `Book` branch is the
  single-path
  authority gate (`ingest/authority.rs`), which owns both this replay map and its own per-path
  accumulators; `MbpProcessor` emits `book`, selected by the `edge-kalshi-perps-mbp` and `edge-phoenix-mbp` rows on live groups.
  `NormalizedInstrument` carries the same `(channel, instrument_id)` identity pair as `NormalizedBook`,
  so a consumer joins a book to its precision on the identity rather than the colliding `symbol`; the
  arbiter's definition rate limit keys on that triple for the same reason.

## Conventions and gotchas

- **PROTOCOL.md is the contract.** Any change to the WebSocket JSON (field names, message types,
  control frames) must keep the forward-compat rule (consumers ignore unknown types/fields) and
  be reflected in PROTOCOL.md. There is no `v` field on the wire.
- **Midpoint offsets are still unvalidated.** The `codec_midpoint.rs` byte layout came from the
  edge-feed-spec *draft*, not a reference codec; its round-trip tests only pin self-consistency.
  Before enabling a live Midpoint feed, run the bridge with `RUST_LOG=debug` against the real
  group/ports and confirm decoded fields against a datagram hexdump — **and give `Midpoint` a
  `(venue, symbol)` staleness floor in the arbiter**, where it is a bare passthrough today, or two
  mirrored publishers both reach the wire and the slower one's older mid overwrites the fresher.
  Which of `book_ts`/`compute_ts` that floor latches on is what the hexdump has to settle first. **`codec_mbo.rs` is validated
  (#4):** shared-with-TOB types (datagram/message headers, `InstrumentDefinition`, `Trade`,
  `ManifestSummary`, type tags) reuse the byte-validated TOB layout, and the MBO-specific types are
  pinned by offset-independent unit tests + a real-datagram decode test over the committed fixtures
  (`tests/codec_mbo_fixtures.rs`). Oracle strength varies by type:
  `Order{Add,Cancel,Execute}`/`BatchBoundary`/`Snapshot{Begin,Order,End}` have **real-capture**
  backing from the two-sided TYO recorder fixture (#36 — the snapshot is BTC's full 44,598-order
  book, so `SnapshotOrder` is well-covered); `Trade` has no MBO fixture but shares the
  byte-validated TOB layout (pinned by a cross-codec equality test); and
  `InstrumentReset`/`Heartbeat`/`EndOfSession` have **no fixture** (offset-test-only — confirm
  against a live datagram before a live MBO feed). No `FEEDS` row uses these kinds until their
  endpoints are confirmed.
- **MBO is re-served as two derived products, never raw deltas.** The bridge reconstructs the L3 book
  and runs snapshot+delta recovery internally (`book.rs`), then derives full-state `depth` (top-N) and
  the order-level incremental `order_book` from it. An `order_book` change is one order's **absolute
  resulting state**, not the wire's add/cancel/execute event, and a recovery still surfaces only as a
  `Clear`-led re-baseline — do not expose the raw order events. `depth` is additive and unchanged:
  there are testers on it, and deleting it is its own change (PROTOCOL.md v2).
  **`docs/order-level-test-inventory.md` says which of this product's tests pin the consumer contract
  and which pin the cross-publisher guard's internals** — read it before changing that guard, because
  the reassuring test count is mostly the second kind, and the overlap between them (market disowning,
  the forced re-baseline) is where a "no behaviour change" claim goes wrong.
- **Four latency timestamps** ride every quote: `source_ts_ns` (venue), `kernel_rx_ts_ns`
  (`SO_TIMESTAMPNS`, captured in the driver softirq — best-effort, falls back to 0), `recv_ts_ns`
  (user-space post-decode), `ws_send_ts_ns` (stamped in `sinks/ws.rs` just before send). `0` is
  the sentinel for "not available" — never treat it as a real time.
- **Manifest `Valid=0` workaround** in `ingest/processor.rs`: the live DZ Edge HL publisher
  currently emits `ManifestSummary` with `Valid=0`, which would block all quotes. It is forced to
  `valid=true` (logged once). Marked `REVISIT` — drop the override and pass `m.valid` once the
  publisher is fixed.
- `--iface` accepts an interface name (resolved to its IPv4 via `ip -4 -o addr show`) or an IPv4
  literal directly.
- **Input/sink activation is uniform**: an input or sink runs when its key config value is
  non-empty/present, **and** (for the subscription-gated ones — market-data receivers, the WS sink,
  the shred forwarder) when the reconciler sees the host subscribed to the relevant group. ws
  (output) is *configured* by a non-empty `--ws-bind` (`--ws-bind ""` disables it outright) but only
  *activated* when a market-data feed is subscribed; the public WS input is **off** by
  default (on when `--ws-input-coins` is non-empty) and is **not** subscription-gated, and neither are
  the Hyperliquid-, Binance- and Kalshi-compatible sinks (**on at loopback**, off when
  `--hl-ws-bind`/`--binance-ws-bind`/`--kalshi-ws-bind` is
  empty) — each renders whatever the broadcast carries, so it has no group of its own to be
  subscribed to. README has the
  full activation tables.
- No TLS on the **service surface** — the WebSocket output and multicast input target a trusted/local
  network; terminate TLS at a reverse proxy if exposed. The **one** exception is the outbound
  `wss://` client in `ingest/ws_input.rs` (public HL feed), which uses rustls + bundled webpki roots.
- **The crate builds on Windows**, because a downstream bridge links this library there, and `rust-test-windows` runs the workspace tests to keep it so: a Unix-only API (`nix`, `std::os::fd`, `tokio::io::unix`) stays behind `cfg` with a portable fallback, and `nix` is a `cfg(unix)` dependency. The kernel-timestamp read (`receiver::recv_with_ts`) is Linux/Android only; elsewhere it is `recv_from` and `kernel_rx_ts_ns` is `0`. `now_mono_ns` reads `QueryPerformanceCounter` on Windows rather than a process-relative `Instant`, because the arbiter reads a never-written `0` as "long ago" and a clock starting near `0` would break that on every cold start. Multicast ingest and shred forwarding are unsupported there, so the multicast loopback tests are `cfg(unix)`.

## Packaging and release (the `doublezero-edge` CLI)

The bridge stays a container; only `doublezero-edge` (the read-only `/v1`/`/admin` CLI, a separate
workspace member — see `doublezero-edge/`) ships as a **signed deb/rpm**, modeled end-to-end on the
DoubleZero client's own CLI packaging (`release/.goreleaser.base.client.yaml` in the `doublezero`
repo) so it reuses that signing and distribution rather than inventing a second path:

- **`release/.goreleaser.base.edge-cli.yaml`** (+ `testnet`/`mainnet-beta` overlays that each add
  only a `cloudsmiths:` block) — `builder: rust`, `--package=doublezero-edge`, target
  `x86_64-unknown-linux-musl` with `CC_x86_64_unknown_linux_musl=musl-gcc`. **Static by design**: a
  glibc build on the CI image would fail on an older host we don't control. `before.hooks` generate
  the three shell-completion files from `doublezero-edge completion <bash|zsh|fish>` (a plain
  `clap_complete` subcommand in `doublezero-edge/src/main.rs` that runs with no config file, no
  server, no network — packaging depends on that). `nfpms:` bundles the binary at `/usr/bin` plus
  those three completions and **nothing else**: no `dependencies:`, no `scripts:`, no unit files.
  That inertness — pinned from the built artifact, not the config, by `tests/packaging.bats`
  (`dpkg -c`/`rpm -qlp` list exactly those four paths; `ldd` reports the binary as not dynamically
  linked) — is what makes the package safe to install unattended from a shell prompt; a future
  maintainer script is a design decision to revisit, not a detail to slip in.
- **`.github/workflows/release.edge-cli.yml`** — tag-triggered on `doublezero-edge/v*` (the
  `monorepo.tag_prefix`, namespaced so it never collides with this repo's `shred-proxy-v*` tags),
  mirrors `release.client.yml`: installs `rpm` + `musl-tools`, runs goreleaser-pro twice (once per
  overlay) with `GORELEASER_KEY` + `CLOUDSMITH_TOKEN`.
- **Cloudsmith, existing repos.** Publishes into `doublezero-testnet` / `doublezero-mainnet-beta`
  (org `malbeclabs`) — the same repos the DoubleZero client already publishes into — not a new one,
  so a host that already trusts that source installs `doublezero-edge` with no second key or source
  file. **One artifact serves both environments**: the CLI is a plain HTTP client with no ledger
  coupling, so unlike the client it needs no env-specific build variant.
- **`scripts/connect.sh`** offers the package only *after* the bridge container is confirmed
  healthy, and only ever warns on decline or failure — the container is the product, the CLI a
  convenience (see `tests/scripts/install_cli.bats`). It names the repo and package before touching
  anything; `DZ_INSTALL_CLI=1|0` and `DZ_ASSUME_YES=1` answer non-interactively. It also clears the
  image's default `DZ_FEED_REGISTRY_URL` when an operator sets `DZ_FEED_REGISTRY` without a URL of
  their own — see the `ingest/registry.rs` entry above (`tests/scripts/feed_registry.bats`).

Adding a fourth environment or changing the completion paths means editing the base file once; the
overlays exist only to hold each environment's `cloudsmiths:` block.
