# Changelog

All notable changes to this project are documented here.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Notes
- **Open glossary item, deliberately recorded here rather than as an issue: `venue` names a matching
  engine, not a venue.** The glossary is explicit that a Source ID identifies one matching engine and
  that a venue may hold several IDs. Retiring `venue` — rather than merely deprecating it, which this
  release does — is a v2 change, and upstream's own `sources/spec.md` still describes the field the
  old way. PROTOCOL.md records the same note beside the deprecation.

### Security
- **WebSocket sinks validate origins and loopback HTTP listeners validate the host.**
  On upgrade, set `--ws-allowed-origins` or `DZ_WS_ALLOWED_ORIGINS` for external origins
  unless they match the host on a non-loopback bind. Configure reverse proxies in front of loopback
  `/v1` or `/admin` to send a loopback host such as `Host: localhost`. WebSocket sinks also bound
  handshake time and inbound message size. Hummingbot logs redact WebSocket URLs to scheme, host,
  and port while keeping error diagnostics.
- **The image workflows build without a write token.** The Dockerfile ran in the job that pushed
  to GHCR with `packages: write`. A read-only job now builds each variant, and a separate job
  pushes it after checking the commit is on `main`. That change kept image names and tags, and only a
  commit still at `main`'s head moves the moving tags. mainnet-beta publishing is paused for now
  (`:mainnet-beta`, `:latest` and `:mainnet-beta-X.Y.Z` stay where they are).
- **The installer publish masks its OIDC token and runs only from `main`.** `release.install-script.yml`
  masks the token it fetches for AWS, names the role session `edge-connect-<run id>` so CloudTrail ties
  each write to its run, and stops after 10 minutes. A dispatch from another branch or a tag is skipped
  instead of failing at the first upload, since the role trusts only `main`.
- **`pin-project-lite 0.2.17 -> 0.2.19`: 0.2.17 was yanked.** Lockfile only. `cargo-deny` is a required check and refuses a yanked crate.
- **Seven RustSec advisories against the lockfile cleared, each at its minimum patched version.**
  `rustls 0.23.45 -> 0.23.46` (RUSTSEC-2026-0346/0347/0348/0349), `rustls-webpki 0.103.15 ->
  0.103.16` (0382), `webpki-roots 1.0.8 -> 1.0.10` (0381, distrusted emSign roots) and `tokio
  1.53.1 -> 1.53.3` (0386, `AsyncFd::new` unsound). `cargo-deny` is a required check, and it would
  otherwise be red on the first CI run after Actions is re-enabled.
- **`rustls` pinned forward past RUSTSEC-2026-0285, where TLS 1.3 handshake messages were accepted
  at the wrong encryption level.** `0.23.40` accepted a handshake message that followed a
  key-changing message inside the same record — a plaintext `EncryptedExtensions` packed in behind
  the `ServerHello`, for instance — where RFC 8446 §5.1 requires the connection be terminated with
  an `unexpected_message` alert (GHSA-2mjx-qc3c-rqvc; the same bug as Go's CVE-2025-61730). The
  transcript stays authenticated, so this is not a path to altering or completing a handshake; what
  it allows is a peer sending messages in plaintext that should have been encrypted without rustls
  refusing the connection.

  Lockfile only — `cargo update -p rustls`, to `0.23.45` with `rustls-webpki 0.103.13 -> 0.103.15`
  alongside it. Nothing here chose the version: rustls arrives through `reqwest 0.12` and
  `tokio-tungstenite 0.30`, which is also where the exposure is — this crate uses rustls for
  *outbound* client TLS only, the `wss://` public inputs (Hyperliquid, Phoenix) and the JSON-RPC and
  feed-registry fetches. It terminates no TLS of its own. The audit is a required status, so the
  advisory also sat red on every open pull request until this landed.
- **`cargo deny check advisories` failed on `main`: the dependency tree carried a yanked
  `chacha20 0.10.1`.** It arrives through `tokio-tungstenite 0.30 -> tungstenite -> rand 0.10.2`,
  which depends on it directly, so nothing in this crate chose the version and no `Cargo.toml`
  change can avoid it — the lockfile is pinned forward to the republished `0.10.2` instead
  (`cargo update -p chacha20`, lockfile only; the same update drops the `digest`/`generic-array`
  chain `0.10.1` pulled in). A yanked crate is not itself a disclosed vulnerability, but the audit
  denies it because a version its own author withdrew has no upgrade path and no advisory coverage,
  and this one sits under the WebSocket stack's RNG. The check is a required status, so it also
  blocked every unrelated pull request until now.

### Fixed
- **WebSocket sinks send every message at once (TCP_NODELAY).** The four WebSocket sinks
  (`--ws-bind`, `--hl-ws-bind`, `--binance-ws-bind`, `--kalshi-ws-bind`) did not set TCP_NODELAY, so
  Linux could hold a message for up to ~40 ms while the reader delayed its ACK, and readers got
  burst messages late. The shared handshake now sets it on every accepted connection, as the
  market-data server already did. Closes #202.
- **Paging `/v1/products` no longer stalls WebSocket delivery.** Each page copied and sorted the full instrument catalog and allocated strings to count ambiguous symbols, blocking subscribers on large catalogs. The API now reuses a revision-keyed sorted snapshot until instrument definitions change (#272).
- **The market-data API judges each channel by what its publishers currently list.** It judged every definition it had ever received, so a stale or forged entry could hold a market-by-price channel cold or make a real symbol answer `409` until restart, and a channel could read warm on a dead publisher's state or a zero-instrument manifest. Now only a channel's live publishers count, or the most recently live one when none is, and a zero-instrument manifest completes a channel only where the registry lists it for a per-channel row or a sibling channel lists something. An instrument not yet listed answers `not-warm`; one the current lists leave out answers a new uncached `404`, `not-listed`.
- **Log lines escape venue-supplied symbols.** A symbol holding a line break or control character could split or garble a warning.
- **The image builds again.** Since the `market_data_load` test target was declared in
  `Cargo.toml`, `cargo` refused the manifest inside the Docker build, which does not copy `tests/`.
- **The Binance-compatible sink's `/spot` served nothing.** It served Source ID 8, the spot feed over SBE, which has been shut down since 2026-10-20. It now serves Source ID 10, spot read through Binance's JSON interface (`edge-binance-spotp-tob`), which also replaces the retired row in the built-in feed registry. spotp's quotes carry no venue timestamp, so the sink's `E`/`T` fall back to the time the bridge received a message rather than the time it was rendered (malbeclabs/infra#4075).
- **A book batch the WebSocket sink's shared serializer dropped left every client's `book` and `order_book` wrong until the producer next re-baselined the market.** The serializer only counted the loss, and no client's own queue reported it, so clients kept applying deltas to a stale book. Each loss now gets every book client the paced `clear`-led repair its own lag would, with book batches withheld until it goes out, and a repair the pace holds is sent when the pace lapses instead of on the client's next frame or heartbeat (malbeclabs/infra#4092).
- **Native quote bodies could print a wrong last digit for prices or sizes past ~15 significant digits**, because they rendered from `f64`. They now render from the wire integers, except book-sourced quotes.
- **The feed registry accepted a `category` outside `[a-z0-9-]+`**, which yields market-data instrument ids that never resolve. The loader now refuses it like its other validation errors, naming the row's `code` and the characters a category may use.
- **After a reboot or `docker stop`/`start`, the container had no tunnel.** The stop disconnects the session and nothing reconnected it. The entrypoint now reconnects on the next start when it was the one that disconnected.
- **A quote returning to an earlier state within one `source_ts` was dropped, so quote consumers could end a block on a state the book had already left.** The arbiter's quote floor dropped any leader quote it had already emitted at that timestamp, which also caught a book going A, B, A: every consumer (the WebSocket, the Hyperliquid-, Binance- and Kalshi-compatible sinks, `/v1`) then held B until the next quote. On a mainnet-beta test host, 1.0% and 2.3% of `edge-hyper-xyz-tob` blocks ended on a different quote than Hyperliquid's own end-of-block state. The floor now drops only a repeat of the leader's last quote, and the `depth` floor follows the same rule. A redelivered top-of-book datagram, whose sequence equals the last one's, is now dropped at the sequence check instead and logged at `warn` (rate-limited), since a publisher reusing a number would lose that datagram's trades too; it counts as `dz_seq_events_total{kind="duplicate"}`, which market-by-price and midpoint also report where they used to report `ok`.
- **The Hyperliquid public backstop dropped every XYZ builder DEX coin.** `--ws-input-coins xyz:CL` resolved against Source ID 1 alone, and the edge files `xyz:` markets under 7, so the builder DEX had no public backstop and `/v1/race` reported its coins `no_edge`. A `dex:`-prefixed coin now also resolves under the other Source IDs carrying its venue's name, and its public copy takes the ID of the edge market it resolves to, so it races that copy rather than going out beside it. An unprefixed coin still resolves under the input's own ID alone.
- **The Hyperliquid-compatible sink served none of the XYZ builder DEX's markets.** Their `xyz:` coins arrive as Source ID 7 and the sink rendered ID 1 alone, so a subscription to `xyz:CL` received nothing. It now renders every Source ID sharing ID 1's registry name, as Hyperliquid itself serves its builder DEXes beside its perps on one socket, so another Hyperliquid engine needs no release. This sink alone drops #169's one-ID rule.
- **A restarted container could crash-loop on the previous run's daemon socket.** The socket file outlived the run, so on restart both readiness waits took it for a ready daemon while the new `doublezerod` failed to bind over it; the bridge then exited with the daemon, and the restart policy repeated the cycle. The entrypoint now removes the file before starting the daemon.
- **A venue-compatible sink that exits no longer stops the process.** A panic or error in the Hyperliquid-, Binance- or Kalshi-compatible sink's task ended `main`, taking the DoubleZero tunnel down with it. It now logs one error naming the sink, counts it on `dz_venue_sink_exits_total{sink}`, and leaves that sink off until restart, as a failed bind already does.
- **The `:testnet` image goes stale whenever its base does.** The `doublezero:testnet` base is republished only by hand, since its workflow in `malbeclabs/doublezero` is disabled, so when testnet raised its minimum client to 0.45.0 the image kept 0.44.0 and its daemon exited on start. The testnet variant now installs the client from the `doublezero-testnet` Cloudsmith repo, pinned at build time (`DZ_CLIENT_REPO`/`DZ_CLIENT_VERSION`, recorded as `io.doublezero.client.version`), and the poll rebuilds it when that repo moves. mainnet-beta and devnet are unchanged.
- The installers bracket an IPv6 host address in the WebSocket URLs they print, which a client could not otherwise parse.
- **One unknown Hyperliquid coin kept the public input reconnecting for good.** Hyperliquid answers an unknown name, or one in the wrong case, by dropping the connection, so every session ended there and the backoff kept the input down most of the time. Subscriptions now go out one at a time, and a coin whose subscription is in flight when the connection drops, twice, is refused and not sent again. Phoenix's explicit `400` refuses a market at once. A name configured twice is sent once.
- **The crate did not build on Windows** (malbeclabs/infra#3871): its receive path and monotonic clock used Unix-only APIs. The read that carries the kernel timestamp now runs only on Linux and Android, other platforms read with `recv_from`, and Windows takes the monotonic clock from `QueryPerformanceCounter`. Linux keeps its kernel timestamps. Windows gets the build and the non-multicast tests only: multicast ingest and shred forwarding are unsupported there, and `kernel_rx_ts_ns` is always `0`. A `windows-latest` CI job runs the workspace tests.
- **The installers silently dropped bridge env vars missing from their allowlist, `HL_WS_BIND` among them**, so the Hyperliquid-compatible sink could not be turned on from the one-liner (malbeclabs/infra#3751). All three now relay every bridge env var, and testnet/devnet gained `connect.sh`'s feed-registry bind-mount and admin-bind warning. A test fails when a new `Args` env var is not relayed, and the closing output prints the Hyperliquid sink's URL, or the bridge's reason when its bind failed.
- **The crate did not build on macOS.** `src/ingest/receiver.rs` used `SO_TIMESTAMPNS`, which exists only on Linux and Android, unconditionally; it is now requested only there, and elsewhere `kernel_rx_ts_ns` is `0`, its documented "unavailable". Linux behavior is unchanged. Only the build works on macOS, not multicast ingest: the default `--recv-buf` exceeds the stock macOS socket-buffer ceiling, so every receiver fails to bind, and `--iface` is resolved with `ip(8)`, which macOS does not ship. A `macos-latest` CI job now checks that the workspace compiles.
- A market whose elected book path gapped no longer ping-pongs between the other paths. The health override now holds the market on the first healthy alternate and returns it to the leader only after 15 s of continuous leader health and the leader's own re-baseline of that market, or after 60 s of that health alone. One lost leader datagram on a three-path venue cost a consumer up to 15 re-baselines in 6 s; it now costs one each way. New counter `dz_book_revert_holds_total{venue,release}`.
- A market-by-price channel whose publisher goes silent mid-event now closes the open event after the boundary timeout. The close used to run only when another datagram arrived, so a dead single-publisher channel left every consumer buffering. The receive loop now ticks its processor when the whole port block is silent.
- One market-by-price datagram with a sequence far ahead of its channel's no longer makes the channel's real datagrams read as stale: an advance past 1,024 no longer moves the anchor. After a real outage the anchor re-seats once such advances have run for 5 s, each within 1,024 of the one before, so an outlier inside that run restarts it rather than becoming the anchor (`dz_seq_events_total{kind="bounded"|"reseat"}`).
- A market-by-price instrument readmitted under a new Source ID withdraws the unhealth its path filed under the old one.
- **`:latest` was months older than `:mainnet-beta`, though documented as the same image.** The
  mainnet-beta build added `:latest` only on a `vX.Y.Z` tag, and none had been cut since June, so a
  container pinned to `:latest` predated #169 and rejected the hosted feed registry (which repeats a
  name) for its June built-in copy (#186). It now moves with `:mainnet-beta` on every build: `main`
  pushes and the dispatch and poll rebuilds included.
- **The Hyperliquid sink could drop the frame that says why it disconnected a client.** Ending a
  connection (inbound rate limit, or a client lagging twice) sent the error and a `Close` and dropped
  the socket at once; with any of the peer's bytes still unread, TCP resets the connection, and the
  peer discards the frames it had not yet read — the error included. It now waits, up to 2 s, for the
  peer's `Close` before dropping (`finish_close`). This was also the intermittent failure of the
  two rate-limit tests (#188): 0 of 12 full runs fail now, against about 1 in 3 before.
- **Two derived rows of one category lost trades and state under an uneven channel filter.** A
  top-of-book and a market-by-price row over the same channels (the Kalshi elections pair today,
  and the events pair once the hosted rows land) share a universe, and two things were keyed on
  `(venue, category)` that are really per channel:
  - **Tape ownership.** The top-of-book row owned every channel's tape while running only the
    channels its filter admitted, or only the ones still alive, so each market-by-price receiver of
    the rest decoded its prints and dropped them. Ownership is now elected per `(venue, category,
    channel)` for a derived row (`reconcile::Universe`), and the arbiter's `Sticky` tape gate is
    keyed at the same grain, so a channel served from another host is not muted by a leader
    streaming a different one. Shared-block rows keep category-level ownership and a
    category-level gate (their channel ids name mirrors, which must share a leader), and the registry
    refuses a category whose tape-claiming rows mix the two shapes (`MixedChannelShape`).
  - **The channel-filter purge.** Narrowing one row off a channel erased that channel's catalog,
    book and history while the sibling row's receiver for it kept running — history lost, and idle
    books gone from new clients' bootstrap. A sibling the filter still admits on that channel now
    keeps the catalog and history, and a book-building one keeps the book — judged on admission
    rather than on which receivers run, so an unsubscribed sibling keeps its state exactly as a lone
    row's subscription loss does. And a purge no longer runs while any receiver for that channel is
    still draining: it is handed to that entry and reruns once the receiver has stopped, so its
    final write cannot restore what was removed.
    A deferred purge reruns under the draining sibling's key, and that sibling, if still admitted,
    counts as its own sibling — so narrowing one row never purges a sibling that only lost its
    subscription, including when that subscription returns before the drain completes.
- **The Hyperliquid public backstop emitted under a category no row carries.** `ws_input`'s
  `HL_CATEGORY` was still `perps` after the hosted feed registry renamed Hyperliquid's native
  universe to `hl-perps`, so with `--ws-input-coins` set the backstop's quotes and trades were keyed
  as a universe of their own — harmless while Hyperliquid arbitrates `Coordinated`, and a duplicate
  tape the day it turns `Sticky`. The category is now read off the catalog entry the coin resolves
  to rather than a constant, since the native perps and the `xyz:` builder DEX (`xyz-perps`) share the one
  public socket: an `xyz:` coin in `--ws-input-coins` had its trades filed under the native universe,
  where history dropped them as unattributable or credited them to a market sharing the identity.
- **This repo no longer publishes the hosted feed registry.** #161 published `src/ingest/registry.json`
  to `feeds/doublezero-edge-feeds-latest.json` on every change to it on `main` — the same key
  `malbeclabs/infra`'s feed-registry aggregator republishes every 30 minutes from the venues' own
  fragments. The two overwrote each other, and the copy here was the older one (`tiredsolid` where the
  ledger now carries `edge-hyper-hl-*`, no `xyz-perps`): merging the Binance rows replaced the live
  document with it at 20:35 UTC on 2026-10-01, until the aggregator was run by hand at 20:39.
  `release.feed-registry.yml` is removed (and #161's own entry with it, never released) and the docs
  name the aggregator as the only publisher; `registry.json` stays the copy compiled into the image
  as a fallback.
- `MidpointProcessor` held one `SeqTracker` for every publisher, where `TobProcessor` and
  `MbpProcessor` key theirs per publisher. Datagram sequence is scoped to `(source_ip, group, port)`,
  so under a shared port block two mirrored publishers' independent sequence spaces interleaved onto
  one anchor and whichever ran lower read as stale on every datagram: its mids were dropped outright
  while `dz_seq_events_total{kind="stale"}` climbed on a perfectly healthy feed. It now uses the same
  bounded `PublisherSeq`. Latent — no feed row selects `FeedKind::Midpoint`. **Enabling one now
  also requires giving `Midpoint` a `(venue, symbol)` staleness floor in the arbiter**, where it is
  a bare passthrough: with both mirrors unblocked, a slower one's older mid overwrites the fresher.
  Which clock that floor latches on is undecidable until this codec's offsets are validated against
  a live datagram, so it is recorded alongside that precondition rather than guessed at. (#109)
- A price-book market no longer goes dark to new subscribers after one very large event. An
  event carrying more than 8,192 changes before its `last` un-baselines the WebSocket replay entry,
  and only a `Clear`-led batch from the serving path could restore it: a book that stays `Ready` sends
  none, and the peer path's snapshot install is dropped by the single-path gate. On 2026-09-24 Phoenix
  UNI hit it and was bootstrapped for no new subscriber for 2 h 12 min, though the bridge held a
  correct book, until something incidental released it. The serving path now republishes its whole book at the market's next
  event close, so recovery takes about one slot. Connected consumers see one extra `Clear`-led
  re-baseline per overflow.
- **A market-by-price re-anchor now needs two short rotations, not one.** A book that
  legitimately *shrank* since a rotation was captured — a whole-side `BookClear`, or enough deletes
  applied past that rotation's `last_instrument_seq` — is indistinguishable from the short install
  the re-anchor exists for, and would take the market off its path for a rotation. The rotation
  after such a clear is captured post-clear and declares the true smaller total, so requiring two
  costs one extra rotation on a genuinely short book and removes the false-positive class. The two
  strikes are keyed on `snapshot_id`: a multicast wire redelivers datagrams, and one rotation must
  never be its own confirmation. "Two" means two complete rotations with no agreeing one in
  between — nothing expires a first strike by elapsed time, since the cost of acting on stale
  evidence is the same single bounded failover as acting on fresh evidence.
- ⚠️ **A publisher restart could truncate a market-by-price book for the life of the publisher era,
  and every later subscriber inherited it.** A restart is a `Reset Count` change, which discards
  that publisher's books; the new era's first snapshot rotation is served from a book the publisher
  is still refilling, and it installs. From then on the book is `Ready` and every later rotation is
  declined for having been captured behind us, so nothing ever replaces the short install — and it
  is republished to consumers, and into the WebSocket bootstrap, as a *complete* `Clear`-led
  re-baseline. Measured on the Oregon bridge 2026-09-23: Phoenix BTC lost about 100 bid and 7–11 ask
  levels at the ams publisher's restart and never recovered, with the far tail (lowest bid 82000
  where the venue goes to 100) missing at every later sample, while both wire sources carried the
  full book throughout.

  A declined rotation that claims a **complete** book (`depth_bound == 0`) and declares materially
  more levels than we hold now takes the book out of `Ready` instead of simply declining. The
  triggering rotation cannot install itself — its sequence is behind what the live book applied, so
  the deltas in between were applied rather than buffered and a replay would gap — so the repair is
  deferred one rotation (~18.5 s on the flagship Phoenix markets) while the peer path holds the
  market through the existing health override. "Materially" is a jitter bound and nothing more: the
  shortfall must exceed both 8 levels and 10% of the declared total, against the 1–3% a rotation
  captured a few hundred milliseconds early shows on a ~550-level book. One re-anchor per market per
  60 s; a bounded group never triggers one, and an oversized `total_levels` is still refused first,
  so a wire-supplied figure cannot take a market out of `Ready` on its own.
- New market-by-price series: `dz_mbp_reanchor_total{venue,reason}` (the re-anchor above),
  `dz_mbp_declined_rotation_shortfall_levels{venue}` (every declined complete rotation's shortfall,
  so a publisher shipping short complete-flagged groups is visible before one crosses the bound),
  `dz_mbp_snapshot_installs_total{venue,completeness}`, `dz_mbp_install_shrank_book_total{venue}` and
  `dz_mbp_book_clears_total{venue,scope}`.
- ⚠️ **A fresh WebSocket subscriber could receive no book at all for a live market, for tens of minutes**, while quotes and trades for that same market kept flowing. A market that was mid-event at the instant of the join was withheld — correctly, since the batches buffered behind their `last` are in no bootstrap — but released only by the market's next producer re-baseline, which is one or two an hour. Reproduced on 5 of 8 joins against the Oregon bridge; it is also what an external reviewer read as a maker's ladder missing from our feed, when our wire carried it. A withheld market is now released at its next *completed event*, under a second, bounded by `BOOTSTRAP_RELEASE_DEADLINE` (5s) for a channel whose events stop closing at all. Before: a subscriber saw an empty book for that market and no way to tell it from a market that was not trading. After: it is bootstrapped at the venue's next slot boundary and streams from there. A market with no complete book anywhere in the process is still withheld rather than bootstrapped with a partial one.
- **The same withhold could take a market off a client that had already been bootstrapped**, since the lag repair re-runs the same replay pass and re-armed the withhold for whatever was mid-event at that moment. That is the "bootstrap then silence" half of the report above, and the same release rule closes it.
- **A join watermark can no longer silence a market for the life of a connection.** It exists to drop the batches queued behind a bootstrap that already contains them, and it is now spent by the first frame that passes it (broadcast order is wire order, so everything after that frame is newer than the bootstrap) and expires at the same 5s bound regardless — so a `recv_ts_ns` that lands above the live feed, which a backwards host-clock step is enough to produce, costs a bounded prefix instead of the market.
- **A market a client narrowed away from no longer counts as one it is dark on.** A market the unfiltered connect replay withheld and a later `subscribe` put out of scope stayed on the withhold list for the life of the connection: no consumer-visible corruption, since the client's own filter excluded those frames, but every one of them was reported as a withheld book and the per-client sweep held the shared book mutex once a second for it. `unsubscribe` now runs the same book bootstrap `subscribe` does, for the markets coming back into scope.
- Both shapes are now on the dashboard: `dz_ws_bootstrap_withheld_total{venue,release}` (`complete`/`deadline`) and `dz_ws_frames_dropped_total{venue,reason}` (`watermark`/`awaiting`).
- ⚠️ **A publisher's own snapshot rotation was reported to the book gate as an unhealthy path**,
  so every rotation moved the market to the mirror and straight back, at two full book re-sends per
  rotation per market. Book health is now `PriceBook::serves_a_book()` — `Ready`, or a group
  assembling over levels that are still complete — while a group over a book that was *not* being
  served stays unhealthy. A subscriber now gets one publisher-driven re-baseline per rotation instead
  of two more, and a book that stands still for the length of an assembly. An assembly that loses
  buffered deltas to the per-book cap leaves that served state again — the levels it would be
  claiming are provably incomplete, so the market fails over rather than freezing on a path that
  cannot complete it (`dz_mbp_book_buffer_overflows_total`).
- ⚠️ **A batch dropped from the path a consumer was following left its book with a permanent
  hole**, and served a crossed book for minutes: with the peer silent for that market the gate's
  `last_admitted` never moved, so the path resuming read as a continuation and the dropped changes
  were never republished. Such a drop now forces a re-baseline of that market, discharged off the
  serving path's own accumulator and counted as
  `dz_mbo_forced_rebaselines_total{reason="dropped_batch"}`.
- ⚠️ **A `BatchBoundary` naming a slot at or below the one its channel had already committed closed
  every open market's event and stamped it backwards.** Seen live after a 1.5 s stall: 30 markets
  took an empty closing batch five slots behind their own previous one, the observed cause being
  the publisher relaying the slot of a block executed late on an abandoned fork. Such a boundary is
  now ignored, no event closes on it, and a failover to a path whose own boundary stream is behind
  withholds `batch_id` until it passes — a committed slot never moves backwards, whatever produced
  it (`dz_mbp_slot_regressions_total`).
- ⚠️ **A closing batch the publish gate refused was forgotten, leaving every consumer buffering that
  event for good** — routine now that a path keeps a market through its own snapshot rotation. The
  instrument stays owed its close and is retried (`dz_mbp_closes_refused_total`), a rebuild records
  the close it performs, and a rotation that never installs gives the market up after 3 s rather
  than holding it unpublished — the bound trades a stall of at most that long against the pair of
  re-baselines a failover and its return cost. A client is no longer bootstrapped mid-event either:
  a market whose event is still open is withheld until it re-baselines instead of handed a book it
  cannot complete.
- ⚠️ **A market both publishers reset stayed on whichever path readmitted it last.** The reset
  purges the instrument's wire Source ID in the same message that reports its book unhealthy, so the
  readmitting snapshot's healthy report had no venue to file the report under — and the
  transition memo recorded it as filed regardless, leaving the path unhealthy at the gate while its
  book was `Ready`. The memo now records only a report that was actually filed, so a subscriber's
  book unfreezes when the *first* publisher readmits rather than when the last one does.
- ⚠️ **A reordered or duplicated market-data datagram closed every open book event on its
  channel**, at a slot the venue had already left: Market-by-Price ran no stale-datagram check and a
  `BatchBoundary` carries no sequence of its own. It now runs the shared `SeqTracker` per publisher
  on the market-data role and drops a stale datagram whole, reporting `dz_seq_events_total` for the
  first time, so a consumer's buffered event is no longer committed mid-flight. The boundary-timeout
  fallback drops the channel's committed slot too, leaving `batch_id` absent rather than stale.
- ⚠️ **Every per-datagram `book` batch was published as a finished logical event, exposing locked
  and crossed intermediate books to every consumer that honours `last`.** A venue event's level
  changes routinely span two datagrams — the bid lifts in one, the ask moves away in the next — so
  closing each datagram published the state in between as if the venue stood there. Ellipsis
  measured 2,546 such states in 30 minutes across BTC, ETH and SOL on the Phoenix feed, one of them
  SOL at bid 118.63 = ask 118.63 for 4.4 microseconds.

  The Market-by-Price processor already parsed the venue's `BatchBoundary` for `batch_id`; it is now
  the consistency point it is on the wire. On a channel where one has been observed, per-datagram
  batches carry `last: false` and the boundary emits a closing batch, possibly with no changes, per
  instrument touched since the previous one. A channel whose venue publishes no boundary keeps a
  datagram as the event. Re-baselines are complete state and stay `last: true`. PROTOCOL.md documents
  the contract under `last`; nothing changes for a consumer already honouring it.

  Guarded against the wedge that field warns about: a channel that emitted boundaries and then
  stopped reverts to closing each datagram 2 s — five slots — after the last one, and whatever that
  channel left open is closed with it. The bound is wall clock rather than a datagram count because
  the publishers run a mean ~210 market-data datagrams/s per host against a two-minute-average peak
  near 1,250/s, so a single 400 ms slot carries ~500 datagrams: any count tight enough to bound the
  wedge would fire inside one busy slot and re-expose the intermediate books. A datagram cap
  survives only for a datagram whose `recv_ts_ns` is the not-available sentinel.
- ⚠️ **A client joining mid-stream was sent a `book` bootstrap and then the batches it already
  contained, walking its book backwards.** A client's broadcast receiver is subscribed in the accept
  loop, before `serve_client` finishes the WebSocket handshake and reads the replay caches, so every
  batch published in that window is queued *behind* a snapshot that already carries it. Applying
  them in arrival order corrupts the consumer: measured against the Phoenix venue's own API, SOL
  showed a bid and an ask both at 118.06 after a snapshot at slot 449077018 was followed by deltas
  labelled 449077013. `quote` and `depth` race the same way and are unaffected — both are full state
  and correct themselves on the next message — so only the incremental `book`/`order_book` pair
  could be left permanently wrong.

  The bootstrap now carries a per-market watermark, the `recv_ts_ns` of the newest batch the
  replayed accumulator has **folded** in, and a queued batch strictly older than it is discarded.
  Folded, not merely applied, is the load-bearing half: an event still waiting for its `last` is not
  in the materialized state, so counting its batches would drop exactly the ones the bootstrap is
  missing. Strictly older for the same reason: one datagram straddling a venue batch boundary emits
  two batches for a market at one stamp, only the first of them folded, so a tie is re-delivered —
  which costs nothing, since a change carries an absolute size and re-applying lands on the same
  state.
  The lag-triggered repair replays through the same path and takes the same watermark. Moving the
  subscribe after the snapshot would close the overlap by opening a gap, where a batch published in
  the window reaches nobody, and was rejected for that reason.
- ⚠️ **A lagging WebSocket client was answered with a full state replay, which re-armed the lag that
  asked for it** (#149). The `book`/`order_book` products are incremental, so a client the broadcast
  had to drop messages for does need a re-baseline — but the repair replayed the *whole* instrument
  catalog and every `depth` alongside it, into a client that was by definition already behind, and
  writing it blocked the same recv loop whose stall caused the lag. On a venue like Kalshi, where the
  definitions outnumber the markets by orders of magnitude, the connection converged on replaying
  instead of streaming: 144k frames/s of which 99.86% were `instrument`, every book message that
  survived was a re-baseline whose following levels never arrived, no `trade` survived at all, and
  `/v1/status` timed out behind the catalog clone the replay takes under the shared instrument mutex.
  It presented as a producer-side re-emission because the rate tracked how many channels were
  enabled rather than how much data there was — narrowing `DZ_CHANNELS` freed the CPU the replay loop
  was competing for and the same channel's rate went *up* 4.6x. It is not: every `instrument` that
  reaches the broadcast passes the arbiter's per-`(venue, channel, instrument_id)` re-announce
  interval, which caps production at one per definition per 15s, so a six-figure rate cannot come from
  the producer at all. The loop was per connection, and on a catalog that large the connect bootstrap
  was itself the first lag — 4096 broadcast frames accumulate in a fraction of a second on this feed —
  so it started at connect and never ended.

  A lag now replays the incremental products only. Nothing else needs it: `quote`/`depth` are full
  state and correct themselves on the next message, and an `instrument` lost under backpressure comes
  back on the next publisher refdata burst — which is what the arbiter's re-announce interval being a
  rate limit rather than a latch already exists for. The repair is additionally **paced** per client
  (5s) and a lag inside that window is coalesced into the next repair rather than dropped, so a
  consumer that keeps falling behind still converges on a correct book but can never drive an
  unbounded replay loop. The window is measured from the **end** of the previous repair, not its
  start: the client being repaired is by definition slow, so a repair can itself outlast the window,
  and a start-to-start pace would make the next one eligible the instant the last drained — bounding
  the number of repairs while leaving the connection with no streaming in between, which is #149's
  shape again at O(markets). End-to-start guarantees a whole window of live frames between two
  repairs however long a repair takes. The connect and `subscribe` bootstraps are unchanged — a client that holds
  no state still gets everything, and a client whose `type` filter excludes both book types is owed
  no repair at all — sparing it the market scan, which is taken under the mutex the ingest emit path
  shares. New: `dz_ws_lag_repairs_total`, which against `dz_ws_client_lagged_total` shows the pace
  working. It counts the repair **pass**, not the re-baselines the pass wrote — a pass whose filters
  match no baselined market sends nothing, which is every pass on a deployment carrying no
  book-bearing feed, and counting frames would leave the series silent exactly where a lag is worth
  reading about while making that ratio mean two things at once.
- **`tob_source_id_change_reannounces_and_is_counted` was flaky**, and the flake was the test's, not
  the code's: it asserts an exact count on the process-global
  `dz_source_id_changed_total{venue="PHOENIX"}` child, and three sibling tests reveal that same
  Source ID without asserting anything about it. Only one of the three was `#[serial]`, so the other
  two could bump the child between this test's `before` read and its assertion. All four now share
  the serial group, and each of the three carries the reason in its own doc comment — the writer is
  the one that has to know, since the reader cannot enumerate them.
- **Two pushes to `main` close together could leave a moving image tag on the older commit.** Every
  path that publishes a variant — the push/dispatch matrix, the `doublezero-base-published`
  dispatch and the daily base poll — writes the same moving tag (`:testnet`, `:mainnet-beta`,
  devnet `:latest`), so the tag ends up wherever the *last* push landed rather than at the newest
  commit. On 2026-09-11 two pushes three minutes apart inverted exactly that way: the older commit's
  testnet build finished ten minutes after the newer one and left `:testnet` on the older image,
  which the image's own `org.opencontainers.image.revision` label then reported. The serialization
  lane now lives in the reusable builder's `build` job — the one job that pushes — so all
  four callers share one lane per variant. The dispatch workflow's own group is gone with it: it
  only ever serialized dispatches against each other, and a workflow-level group of the same name
  would have queued that run's own build job behind the run holding it.

  A versioned release shares that lane rather than getting one of its own, and `queue: max` is what
  makes that safe. By default a concurrency group holds one run in progress and *one* pending, and
  a newly queued run cancels the pending one whatever `cancel-in-progress` says — so a release
  publish waiting behind a build could be evicted by a later push to `main` and silently never
  publish its pinned `:<env>-X.Y.Z` and `:latest` tags. That is the whole reason a release lane
  looked attractive, and it was the wrong trade: a release build writes the moving tag beside its
  pinned one, so a lane it did not share put it back in the race this entry is about. With
  `queue: max` up to 100 runs wait in the lane, first-in-first-out by when each reached it, so
  nothing is dropped and the moving tag ends where the last arrival points. Only a build that
  pushes nothing — the pull-request smoke test — still takes a per-run lane, so it neither waits
  behind a publish nor sits in a publisher's queue.

  `queue` is newer (May 2026) than the newest actionlint release (v1.7.12, March 2026), so
  `.github/actionlint.yaml` ignores exactly that one syntax-check message — every other unexpected
  key under `concurrency` still fails the lint.
- **A mirror publisher's `publisher_offset` was applied only by the market-by-price processor**, so
  top-of-book, midpoint and market-by-order stamped the raw wire `channel_id` into consumer-facing
  identity. `edge-kalshi-perps-tob` is a top-of-book row with an offset of 100, and un-darking it
  (above) is what made that reachable: the catalog would have held every perps market twice, at
  channel `N` and `N + 100`, so a bare `KALSHI:KXBTCPERP` resolved as ambiguous on `/v1/ticker`,
  `/v1/candles` and `/v1/book`, and the history store split each tape into two series. All three
  processors now canonicalize where `MbpProcessor` already did. Producer-side state — books, sequence
  tracking, reset counts, snapshot cycles — still keys on the raw wire channel, which is what keeps
  the two paths separately sequenced.
- ⚠️ **The three Kalshi group codes were stale, and the failure was silent.** The DoubleZero ledger
  re-registered those groups as `edge-kalshi-perps-tob`, `edge-kalshi-perps-mbp` and
  `edge-kalshi-sports-mbp`; the feed registry still carried the pre-launch `lashay-1`, `lashay-2` and
  `lashay-4`. The reconciler matches subscriptions by `code`, so all three rows were dark on a
  subscribed host — no warning, no failed bind, just a permanently-zero `dz_receiver_up`. No ports
  moved. Each row's new code was matched on two independent fields, the multicast IP and the protocol
  suffix in the ledger's own code, never on list position.

  Two things an operator has to do:

  - **`DZ_CHANNELS` keys on the code**, so `lashay-4=10,11` becomes `edge-kalshi-sports-mbp=10,11`.
    An unknown code is fatal at startup and names itself, so a stale spec stops the process rather
    than silently filtering nothing — but a process that will not start is still an outage. The
    mapping is `lashay-1` → `edge-kalshi-perps-tob`, `lashay-2` → `edge-kalshi-perps-mbp`,
    `lashay-4` → `edge-kalshi-sports-mbp`.
  - **The hosted feed-registry document must carry the same three codes.** The image bakes
    `DZ_FEED_REGISTRY_URL` in and a URL origin wins over the compiled-in copy, so a container running
    the published image stays blind to Kalshi until that document is republished. To un-break one host
    ahead of that, clear `DZ_FEED_REGISTRY_URL` so the fixed built-in document wins (`scripts/connect.sh`
    already does this when `DZ_FEED_REGISTRY` is set without a URL). `Loaded::log_resolved`'s
    `"feed registry resolved"` line is the only signal of which document actually won.

  The retired codename is no longer accepted as a `venue` on input anywhere: `sources::source_id_of`
  resolves the registry name alone, since the ledger strings that needed the alias have moved.
  `--shred-code-prefix` still defaults to `edge-solana-`, so the new codes cannot be mistaken for
  shred sources; an operator who had narrowed it to `edge-` would now pick up market-data groups.

- **A market-by-price `InstrumentReset` discarded its own recovery snapshot group.** A publisher withholding and then re-admitting a market emits two resets, and the re-admission's recovery `SnapshotBegin` follows its own reset by ~0.1 ms on a different port — resets ride mktdata, snapshot groups the snapshot port, on independent sequence series — so which is processed first is a coin flip. When the begin won, both the book's assembly and the processor's level route were torn out, the market waited a full snapshot rotation to heal, and the group's levels were counted on `dz_mbp_snapshot_levels_dropped_total{reason="reset"}`. A group anchored at or after the reset's `New Anchor Seq` is now kept — the same test a `SnapshotBegin` is already judged by — and only one that predates the reset is dropped and tombstoned. Observed on a live Phoenix feed at roughly two flaps per hour per market; expect that `reason="reset"` series to fall substantially.

### Changed
- **The `connect-testnet` installer runs `ghcr.io/malbeclabs/doublezero-edge-connect-testnet:latest`.** It ran `:testnet` on `ghcr.io/malbeclabs/doublezero-edge-connect`, which stopped moving when testnet publishing moved to its own package, so a testnet install got the 2026-11-24 image and the 0.50.0 client. Rerunning the installer moves an existing host. `docs/self-hosting.md` lists the new package and says the old tag no longer moves.
- **`/openapi.json` and `/llms.txt` now link absolutely, from `--market-data-base-url`.** They were root-relative, so an agent given `llms.txt` as text, or a saved document fed to a code generator, lost the host. `llms.txt` also no longer claims per-IP rate limits: the server has none, and its `429` means it is at its connection limit.
- **The market-data builder warns when an allowlist `example_symbol` stops resolving.** `GET /` links that symbol's quote without reading the catalog, so a delisted or newly ambiguous example left the index advertising a failing URL with nothing to say so.
- **A market-data allowlist `quote_currency` must be 1 to 16 capitals or digits (`[A-Z0-9]{1,16}`).** An empty or free-form value was accepted and served verbatim. An allowlist that carries one is now refused at startup, and on reload the previous allowlist is kept.
- **Under the `market-data` profile the bridge no longer runs `doublezero latency`.** That probe reaches the DoubleZero Ledger, which those hosts cannot, so each try every five minutes only logged a refused connection. The `doublezero status` read that readiness uses is unchanged, and other profiles keep the probe.
- **The image workflows publish testnet to its own package, `ghcr.io/malbeclabs/doublezero-edge-connect-testnet`**, tagged like devnet's: `:latest`, a pinned `:X.Y.Z` per release and `:sha-<commit>`. They no longer publish to `ghcr.io/malbeclabs/doublezero-edge-connect`, and the push job refuses any tag outside the variant's own package. `:testnet` on the original package stops moving. The `connect-testnet` installer, the docs and the Market Data API testnet hosts (which deploy by digest from the original package path) keep the current image until the new package is public and they are switched. The push job's check stops only this workflow: until a package admin removes this repository's Actions write access from the original package, any workflow here can still push to it. mainnet-beta is unchanged.
- **`--market-data-base-url` must now be the host root: a path other than `/`, such as `https://host/api`, is refused at startup.** The API is served from `/`, and the OpenAPI `servers` entry and the `/llms.txt` links resolve from there, so a client given a base under a path would call the wrong URLs.
- **A feed registry with a group address that is not multicast is now refused.** Such a group can never be joined: before, the process started and the receiver for that group failed to join on every reconcile tick. A registry from a file (`DZ_FEED_REGISTRY`) with such a row now refuses to start, naming the row and the address. A registry from a URL (`DZ_FEED_REGISTRY_URL`) falls back to the built-in registry with a warning, as it already does for any fetched registry it rejects. This applies to every install.
- **Breaking: the WebSocket sink defaults to `127.0.0.1:8081`, not `0.0.0.0:8081`.** It has no TLS or authentication, and under the container's host networking the wildcard default served an operator's paid feeds to anyone who could reach the port. A trading engine on another host, or a container run that publishes the port with `-p` instead of using host networking, can no longer connect until the operator opts back in with `WS_BIND=0.0.0.0:8081` (`--ws-bind 0.0.0.0:8081`). With `WS_BIND` unset, the installers print `ws://127.0.0.1:8081` and a line saying that `WS_BIND=0.0.0.0:8081` serves other hosts, and a port picked at their port-collision prompt keeps the operator's `WS_BIND` address rather than switching to `0.0.0.0`.
- **The Hyperliquid-, Binance- and Kalshi-compatible sinks are on by default, at `127.0.0.1:8082`, `8083` and `8084`**, where DoubleZero's Mac app serves them, so a bot moved from a Mac to a server keeps its configuration. An empty `HL_WS_BIND`, `BINANCE_WS_BIND` or `KALSHI_WS_BIND` turns that sink off, a wildcard bind serves another host, and a taken port still leaves the sink off with a warning. With a variable unset, the installers print that sink's loopback URL; set empty, they relay it and say the sink is disabled. The Kalshi sink no longer renders frames while no client is connected. It still folds every book, so a client connecting later is sent exactly what one connected throughout would be, and its idle cost fell from about 360 ns to 120 ns a message on a synthetic mix of book events, quotes and prints. Not breaking for edge-connect, but these sinks are not subscription-gated, so a shreds-only host now listens on those three loopback ports too, and a service of its own that binds one of them after the bridge starts will fail.
- **`--arb-quote-id-max-jump` defaults to 65,536, down from 1,000,000** in the `:mainnet-beta` image
  of 2026-10-22 (`8c8c973`). Measured over nine hours of one public feed from two paths, 222 M
  quotes: the largest advance of a key's `Venue Update ID` within the 5 s regime timeout was 2,335,
  and a replay through the arbiter dropped no quote as `jump` at any cap down to 16,384. A tighter
  cap narrows the advance one bad datagram can make without corroboration. A feed with a faster
  counter sets the flag.
- **CI uses only org-allowlisted actions, so it can run once GitHub Actions is re-enabled for this
  repo.** `cargo-deny`, GoReleaser and yq are installed as pinned release binaries checked against
  their SHA-256; `cargo-deny` runs the same checks as before. `actionlint.yml` is replaced by
  `actions-lint.yml` (actionlint plus zizmor), every kept checkout drops its token, and
  `.github/CODEOWNERS` now owns the CI configuration and `deny.toml` (malbeclabs/infra#3339).
- **A versioned image is released by dispatching `release.docker.edge-connect` on `main` with a `version`, not by pushing a `v*` tag, which now publishes nothing.** The pinned `:<env>-X.Y.Z` tags are unchanged, and a version already published from another commit is refused. Only `main` publishes, and a pushed image no longer restores layers from the Actions cache. The four image workflows now pass actions-lint, a step toward re-enabling them (malbeclabs/infra#3348).
- **A feed-registry row that shares its venue name with other Source IDs but declares no `source_id`
  is reported at load** (`info`, once per `(venue, category)`): its engines' health and status are
  reported together under the name. The hosted Hyperliquid rows are such rows today. Refusing them is
  the follow-up in #187, once the publishers stamp one id per engine.
- **The compiled-in feed registry is brought into line with the hosted document.** It had fallen
  behind what `malbeclabs/infra`'s aggregator publishes, and a host whose fetch fails runs it:
  Hyperliquid was one `tiredsolid` group of eleven port blocks where the ledger now carries two
  universes on four groups (`edge-hyper-hl-tob`/`-mbo` as `hl-perps`, `edge-hyper-xyz-tob`/`-mbo`
  as `xyz-perps`, one shared block of three publishers each), and Kalshi's `events` universe had no
  top-of-book row (`edge-kalshi-sports-tob`). The non-Binance rows are now copied from the hosted
  document verbatim, notes included; the Binance rows and the full `sources` table stay, since they
  reach the hosted document separately. The end-to-end tests now run the binary against their own
  `tests/fixtures/e2e-registry.json`, so they no longer move when the production document does.
- **Health, `status` and metrics are kept per Source ID where several IDs share one name.** Two
  engines under one registry name — Binance's USD-margined perps (ID 6) and spot (ID 8), both
  `BINANCE` — collapsed everywhere the bridge keyed on the name: one live engine masked the other's
  outage in `status`, `dz_feed_up` and `/v1/status`, and the two receivers (same venue, kind and
  base port) overwrote each other's per-receiver series. A feed-registry row may now declare its
  `source_id` (optional; validated against the resolving `sources` table under the row's own
  `venue`, so a mismatch refuses the document). A row that declares one aggregates its health under
  `(venue, source_id)`, emits the wire `status` for that ID alone, and gets its own `/v1/status`
  entry carrying `source_id`, which `doublezero-edge status`/`diagnose` render as `VENUE (source N)`;
  a product's `status` reads its own engine — offline while that engine's declaring row is not
  running, never borrowed from an undeclared row sharing the name. Rows sharing a
  `(venue, category)` must declare the same `source_id` (`SourceIdDisagreement`): that pair is one
  universe to tape ownership, so two engines there would let one row mute the other's trades.
  A row whose traffic stamps a Source ID other than the one it declares is counted on
  `dz_source_id_mismatch_total{venue,category}` and warned about once per wire ID, since nothing
  else would notice: its health and status would silently be filed under the wrong engine. A row that declares none behaves
  exactly as before, except that it no longer emits `status` for an ID another row declares.
  Metric labels: `category` on `dz_datagrams_received_total`, `dz_datagram_bytes_total`,
  `dz_socket_errors_total`, `dz_idle_rejoin_total`, `dz_receiver_up` and `dz_seq_events_total`;
  `source_id` on `dz_emit_total`, `dz_feed_up` and `dz_feed_stale_ms` (see `docs/metrics.md`).
  Declaring `source_id` is not yet required for a shared name: the hosted document's rows are
  copied from publisher fragments that do not carry it yet (malbeclabs/infra#2841,
  malbeclabs/infra#2846), and requiring it is the follow-up once they do.
- A `sources` block may give several Source IDs one name. Each ID keeps its own state and
  `status`; product ids use the shared name. A `status` carries its feed's health, so IDs on one
  feed go down together. Consumers must key on `source_id`, not the name (see PROTOCOL.md).
- Internal per-source state is keyed by Source ID and name, not name alone. No behavior change
  while names are unique.
- **`dz_path_authority_transfers_total` gains a `rebaselined` label (`yes`/`no`) and a
  `reason="health_revert"` value, and every transfer now logs one line naming the market and both
  paths.** ⚠️ The new label changes series identity: aggregating queries keep working, but an
  instant selector pinning `{venue,reason}` now returns two series. Existing `reason` values are
  unchanged.
- **`edge-kalshi-sports-mbp`'s `category` is now `events`, and its group `code` is unchanged.** The
  universe that row carries is event markets, of which sport is one kind, so `sports` named it too
  narrowly; the group name is the ledger's and a subscriber matches `doublezero status` on it, so
  renaming that here would have darkened the row silently. Nothing an operator passes changes:
  `--channels`/`DZ_CHANNELS` key on the `code`, not the category. What does change is the
  producer-side identity every universe-scoped key is built from — the arbitration scope
  (`(venue, category)`), the tape-owner rank, the catalog, book and history keys — plus the two
  read-only surfaces that report it: `category` in `/v1/status`'s `channels.rows[]` and in
  `/admin/channels`, and the `(category: …)` suffix `/v1/products` appends when a symbol resolves in
  more than one universe under one Source ID. `category` is producer-side only and is not
  serialized onto the WebSocket, so PROTOCOL.md is untouched. The operator-facing prose follows the
  value: the registry rows' own `notes` and `docs/input-sources.md` name the universe `events`, and
  `sport` survives only where it names a channel or a kind of market — a sentence that still called
  it the `sports` category sent a reader looking for one that no longer resolves.

  ⚠️ **The hosted feed-registry document has to be republished for any of that to take effect.**
  The image bakes `DZ_FEED_REGISTRY_URL` in and a URL origin wins over the compiled-in copy, so on a
  default container `src/ingest/registry.json` is the fallback, not the authority — until the
  document served at that URL carries `"category": "events"`, every surface above keeps reporting
  `sports` and the rename is invisible to an operator. Same shape as the stale `lashay-*` group
  codes below, and the document is behind in the same way today: fetched on 2026-09-18 it carries
  three rows, all Kalshi (`edge-kalshi-perps-tob`, `edge-kalshi-perps-mbp` and
  `edge-kalshi-sports-mbp`) — neither the `elections` rows, nor the Phoenix row, nor either
  Hyperliquid row, so a default container ingests only that venue. Clearing `DZ_FEED_REGISTRY_URL`
  on one host makes the built-in document win, which is the workaround until it is republished.
- **The feed registry's `notes` are written for whoever runs the bridge now, not for whoever wrote
  the row.** Every row carried a different mixture of what a subscriber needs and how we came to
  know it — dated captures, port allocations that were once wrong and have since been corrected,
  which inventory a value was transcribed from, what a test used to claim. Each row now states the
  same things in the same order: what it carries and where its sibling is, then `CHANNELS`, `PORTS`,
  `PUBLISHERS`, `TAPE` (which row prints trades when two claim them) and `STATUS` (what a silent
  receiver means here, and whether the row has been confirmed from a subscriber). A publisher block
  carries a note only where it behaves unlike the rest — one Hyperliquid block has never been seen
  on the wire on either row, and one has only had its refdata port observed — so a block with no
  note is one with nothing to say about it. The document's own preamble is now a field guide: how a
  document is supplied and which one wins, how to read a row, and the four ways a wrong value fails
  **silently**, which is the thing that costs an operator a day. No feed data changed — every group,
  port, channel and offset is byte-for-byte what it was. The verification rule the notes used to
  carry (a port is a claim about a machine outside this process, so it is verified from outside or
  marked unverified) is engineering guidance rather than operator guidance, and moved to `CLAUDE.md`.
- ⚠️ **The Phoenix group code moved: `scottsdale` → `edge-phoenix-tob`, group `233.84.178.18` → `233.84.178.24`** (ports unchanged), matching the publisher's move to its ledger-registered location — the old group is dead, so the previous row activated nothing on a subscribed host, silently. A new `edge-phoenix-mbp` row (group `233.84.178.25`, mktdata 9211 / refdata 9212 / snapshot 9213) selects Market-by-Price for Phoenix, live and activated. Both rows confirmed against the live wire on 2026-09-01: two 30-minute captures matched 3,518 + 3,188 top-of-book fills 1:1 against the venue's public API, and the MBP books synced with prices validated against the top-of-book quotes. Anyone running a bind-mounted registry override should pick up these rows. `DZ_CHANNELS` cannot name either row — both bind flat explicit port blocks, and narrowing a flat row is fatal at startup by design. One observable `/v1` change: Phoenix's category now carries two `FEEDS` kinds, so on a host subscribed to `edge-phoenix-tob` alone, `/v1/products[].feed_kind` reports `"unknown"` for Phoenix (the ladder resolves from the registry only when the category has exactly one kind, and top-of-book emits neither of the book/depth evidence rungs). One observable metrics change: the new row makes the cross-path trade matcher engage for Phoenix, and with a single publisher no pair can ever form, so `dz_path_unmatched_trades_total{venue="PHOENIX"}` runs at 100% of the venue's trade rate from this release on — normal for a single-publisher row, not the barely-pairing paths the series otherwise means (`docs/metrics.md`). Any dashboard alerting on that ratio needs to exclude mirrorless venues.
- **`dz_mbp_orphan_snapshot_levels_total` now counts only genuinely unattributable levels**, and the four snapshot groups the market-by-price processor deliberately declines to route — one whose anchor an `InstrumentReset` just killed, one carrying the publisher's previous `Reset Count`, one whose instrument definition has not resolved yet, and one whose session ended — are counted on the new `dz_mbp_snapshot_levels_dropped_total{venue,reason}` instead. All four are correct behaviour with a permanent noise floor on a live host, which left the orphan counter unalertable. Accounting only: no level's fate and no book state changed.
- ⚠️ **Wire: the message field `source` is now `source_name`, and `/v1/status`'s `registry.source` is now `registry.origin`.** A real break, not an additive change: the forward-compatibility rule (consumers ignore unknown fields) covers the *arrival* of `source_name`, not the *departure* of `source`. The glossary bans bare `source` — it always takes a qualifier — and the two uses are unrelated (a message's source, and where the feed-registry document came from). `venue` is untouched: it is still emitted, still deprecated, and still carries the identical string, so the migration is either read `venue` (zero work) or read `source_name`. Two input surfaces keep the old spelling, deserialize-side only, because dropping it there would break a client rather than merely rename a field: the `subscribe` filter accepts `source` as a third spelling of `source_name` (an unknown filter key is *ignored*, so dropping it would have widened a client that narrowed on `source` alone to the firehose), and the `doublezero-edge` CLI accepts either. `/v1/products` entries also still carry a deprecated `source` alongside `source_name`, with the identical value, for one release: a product entry has no `venue` to fall back on, and the CLI is packaged independently of the container — `scripts/connect.sh` offers it *after* the container is healthy, so the installer's own flow produces an old CLI against a new bridge. On both surfaces the two spellings get **two fields**, not a `#[serde(alias)]`: an alias shares one field slot, so a payload or a `subscribe` carrying both keys — which is exactly what this release's bridge emits, and the natural way for a client to straddle a rename — would be rejected as a duplicate field and fail outright. Every spelling composes: on `subscribe`, `venue`/`source_name`/`source` are ANDed, so two that disagree match nothing and two that agree are fine. The startup log field is now `origin =`.
- The wire `channel` is a `u8` throughout, matching every codec's decode and the edge-feed-spec glossary. Emitted JSON is unchanged; a `subscribe` filter carrying a `channel` above 255 is now answered with the sink's error frame instead of being accepted as a filter that matches nothing.
- ⚠️ **Metrics: twelve series renamed, one label renamed, seven series moved to a new label.** Cutover,
  no dual-publishing — a renamed series reads as a feed that went quiet, so retire or repoint any
  dashboard and alert on the old names. The repo now uses the
  [edge-feed-spec glossary](https://github.com/malbeclabs/edge-feed-spec/blob/main/GLOSSARY.md)'s
  vocabulary, which bans `arm` in every sense (a redundant publisher is a `path`), bans `feeder`
  (an ingest input is an `input`) and bans bare `source`.

  | Before | After |
  |---|---|
  | `dz_arm_lead_ns` | `dz_path_lead_ns` |
  | `dz_arm_authority_transfers_total` | `dz_path_authority_transfers_total` |
  | `dz_arm_markets_held` | `dz_path_markets_held` |
  | `dz_arm_unmatched_trades_total` | `dz_path_unmatched_trades_total` |
  | `dz_tape_arm_transfers_total` | `dz_tape_path_transfers_total` |
  | `dz_tape_arm_dropped_total` | `dz_tape_path_dropped_total` |
  | `dz_unregistered_sources_total` | `dz_unregistered_source_ids_total` |
  | `dz_unregistered_source_labels_capped_total` | `dz_unregistered_source_id_labels_capped_total` |
  | `dz_ws_feeder_up` | `dz_ws_input_up` |
  | `dz_ws_feeder_reconnects_total` | `dz_ws_input_reconnects_total` |
  | `dz_ws_feeder_decode_errors_total` | `dz_ws_input_decode_errors_total` |
  | `dz_ws_feeder_messages_total` | `dz_ws_input_messages_total` |

  The `arm` label becomes `path`, and its values `arm0`..`arm7` become `path0`..`path7`.

  The `publisher` label carried two unrelated cardinalities and is split. The five receiver-side
  series (`dz_datagrams_received_total`, `dz_datagram_bytes_total`, `dz_socket_errors_total`,
  `dz_idle_rejoin_total`, `dz_receiver_up`) keep `publisher`, whose value is a base port. The seven
  arbiter-side series (`dz_quotes_admitted_total`, `dz_quote_ticks_won_total`,
  `dz_trades_admitted_total`, `dz_depth_admitted_total`, `dz_depth_ticks_won_total`,
  `dz_depth_dropped_total`, `dz_book_dropped_total`) take **`transport`**, whose value is
  `edge`/`public`. So `dz_quote_ticks_won_total{publisher="edge"}` becomes
  `dz_quote_ticks_won_total{transport="edge"}`. `dz_source_id_changed_total` and
  `dz_quotes_no_source_ts_total` were already qualified and are unchanged; the `winner`/`loser`
  labels on the three lead histograms keep their names and now carry transport classes.
- The Market-by-Order resurrection guard forgets a removed order on **venue time** rather than by
  agreement between the publishers. It used to hold a per-path reporter mask per removed order and retire
  it only once every path still reaching the market had independently reported that removal; a path whose
  own snapshot anchor never held the order could never report it, so the population grew with the market's
  whole history until a cap gave way and the market was **disowned** — dark for every consumer until some
  producer re-baselined it, which for a healthy publisher is its next recovery rather than its next
  snapshot rotation. One publisher's anchor could black out a market every consumer was watching. Per
  channel the arbiter now tracks the newest venue stamp accepted and refuses anything older than
  `newest - --arb-book-retention-secs`, forgetting removed entries on the same frontier; an event older
  than its own order's last published change is refused before any size comparison, which also removes the
  false size disagreements that capped the tolerable inter-path lag at about a second.
- ⚠️ **`dz_mbo_market_invalidations_total` is removed.** It never shipped in a release, but a host
  running a build from this cycle exports it, so retire any alert or dashboard on it. The refusals to
  watch instead are `dz_mbo_events_past_frontier_total` (a link returning with a backlog) and
  `dz_mbo_guard_ceiling_evictions_total` (the process-wide ceiling forgetting entries the retention
  window would still have held); headroom stays on `dz_mbo_guarded_tombstones_max`, which keeps its
  name and its 1,048,576-entry ceiling but is now sized by the retention window and the venue's
  removal rate rather than by how far the publishers lag.

- **`rust` CI now builds, lints and tests with `--locked`.** The Dockerfile's
  `cargo build --release --locked` was the only place the lock was enforced, so a `Cargo.lock` Cargo
  would have to rewrite passed every check and first surfaced days later as a failed GHCR publish.
  That is how two independently-resolved Dependabot lockfiles merged cleanly into an unusable one
  and stalled the image publishes for three days, leaving `:mainnet-beta` on the 0.38.0 client base
  across a doublezero release (#155). A stale or internally inconsistent lock now fails the PR that
  introduces it.

### Added
- **Market-by-order feeds: `OrderReduce` (0x15, edge-feed-spec 3.6.0) is decoded and applied.** A
  resting order's quantity drops to the message's `New Quantity` with no trade print, and `order_book`
  publishes it as an `update`. A reduce for an unknown order, or one that does not decrease it, is
  dropped as the spec says, and still uses its sequence number. Before this, the decoder skipped the
  type, so the next delta read as a sequence gap and the instrument's book waited for a snapshot. A
  publisher declares `OrderReduce` per channel and Source ID only once its subscribers decode it, so
  this release comes first.
- **The market-data OpenAPI document is now checked by a JSON Schema validator in tests**, so drift between `/openapi.json` and what the server answers fails the build: the document against the OpenAPI 3.1 meta-schema, every route response against the document, and each named example against a test server. `symbol` gains `native` (`BTC`) and `builder_dex` (`xyz:TSLA`) examples.
- **The market-data server describes itself: `GET /`, `/openapi.json`, `/llms.txt` and `/robots.txt`.** An agent or client given only the hostname can find the contract, the venues and a working example from there. `GET /` is a JSON index of the API's documents, the docs, status and terms links, and each served venue with its markets list and, where the allowlist entry has an `example_symbol`, an example quote URL. It follows an allowlist reload without a restart, and answers `503` `not-ready` until the first snapshot. An allowlist whose `example_symbol` a quote URL cannot carry as it is (1 to 128 letters, digits and `._~:/-`) is refused. `/openapi.json` is an OpenAPI 3.1 document of every route, parameter, status, header and problem `code`. `/llms.txt` summarizes the API for agents and lists every problem code. `/robots.txt` allows every path. The three files are reviewed text built into the binary, and they carry no hostname. The new `--market-data-status-url` (`DZ_MARKET_DATA_STATUS_URL`, relayed by the installers) sets the status link. An unset docs or status URL leaves its link out. These routes take no parameter but `client`, like the data routes. `GET /` is cached for 60 s and the files for 300 s. Only a `200` from `/`, `/openapi.json` or `/llms.txt` is indexable. Every market-data URL setting now also refuses `'`, `(` and `)`, since a URL is also a Markdown link target. An unknown-parameter problem now always carries `allowed`, even when empty. Nothing changes while the server is off.
- **An end-to-end test of NautilusTrader's stock Binance data client against the Binance-compatible sink**, in [`integrations/nautilus`](integrations/nautilus/): CI runs a NautilusTrader v1.231.0 `TradingNode` on `/usdsm` and `/spot` against a stub publisher and checks that each engine's quotes and trades arrive. The sink needed no change. [docs/output-sinks.md](docs/output-sinks.md) now names the tested release and says what a stock client does not get: depth, since DoubleZero carries only Binance's top of book (part of malbeclabs/infra#4075).
- **`ingest::receiver::emit_status` is public**, so an ingest driver outside this crate's receive loop (the forwarder's `dz-feed-bridge`) can publish PROTOCOL.md `status` from its own `FeedHealth` edges with the same venue naming and gauges. Behavior is unchanged (malbeclabs/infra#4029).
- **The market-data server redirects a percent-encoded value and says why it refused a parameter.** A request valid once decoded (as Python's `urlencode` and JavaScript's `URLSearchParams` send `:`) gets a cacheable `308` to the canonical URL, named in its body as well as `Location`, so each answer has one cache entry. `invalid-parameter` names the cause and gives the id shape, parameter problems list the route's keys in `allowed`, and `unknown-instrument` links the venue's markets list with up to five bounded-cost `hints`.
- **The market-data server sets its cache policy and origin headers on every response, and refuses to start without `--market-data-terms-url` (`DZ_MARKET_DATA_TERMS_URL`).** Each response is cached by what it answers (a quote by its freshness; every `400`, `429`, `503` and server error not at all) and carries `nosniff`, `Vary`, CORS (exposing `Link` and `Retry-After` to scripts), `noindex` and a `rel="terms-of-service"` `Link`. The server's own errors are RFC 9457 problems. A markets `cursor` must name a listed instrument (the refusal links the markets list) and an empty query segment is refused, so a caller cannot mint cache entries. The installers relay the new variable. Nothing changes while the server is off.
- **Each catalogued instrument symbol now carries a verdict on whether it may be served under its own name to market-data clients.** A symbol passes only if it is 1-64 bytes of ASCII letters, digits and `._:/-`; one with a control or invisible character, a look-alike of another symbol (a Kelvin sign, fullwidth letters) or other text is never rewritten, only marked. Nothing serves the verdict yet, and the WebSocket, `/v1` and PROTOCOL.md still carry the symbol exactly as received. Symbols that fail are counted on `dz_symbols_unservable_total{venue,reason}` and logged once per venue, category and reason at `warn`.
- **`--profile market-data` (`DZ_PROFILE`), for a host that serves only market data.** It turns nothing on: it refuses to start, before the feed registry loads or anything binds, unless the WebSocket sink, the Hyperliquid-, Binance- and Kalshi-compatible sinks, both public inputs, the shred forwarder (`DZ_SHRED_DISABLE=true`, no `DZ_SHRED_SOURCES`) and the admin surface are off, metrics are on at a literal loopback address, `/v1` is off or on one, and the registry comes from `DZ_FEED_REGISTRY` with no URL. One error lists every setting to change. The default, `standard`, checks nothing. The profile is reported as `profile` in `/v1/status` and as `dz_profile_info{profile}`; `doublezero-edge status` shows it, and shows `sha256=` on its `registry:` line when the server reports it. Under `market-data`, the installers also relay `DZ_ADMIN_BIND` and `DZ_API_BIND` when set to empty, as they already did for the sink binds, instead of dropping them.
- **The market-data server answers `GET /v1/quote?venue=&symbol=` (or `&id=`) and `GET /v1/markets?venue=[&cursor=]`, replacing its test lookup route.** A quote gives one instrument's bid and ask, last trade, freshness and attribution; a markets page lists up to 500 instruments, each linked to its quote. Parameters are strict so that one URL has one answer: an unknown, repeated or non-canonical parameter is refused with an RFC 9457 problem, and a symbol two instruments share answers `409`. New flags `--market-data-base-url` (required with `--market-data-bind` under the profile), `--market-data-docs-url` and `--market-data-attribution-url` set the links, must be absolute `https` URLs, and are relayed by the installers. An allowlist with a served entry that names no `quote_currency`, or whose served entries on one scope disagree on it, is refused: at startup the bridge does not start, and on reload the running allowlist is kept. Off unless the market-data server is on.
- **`--market-data-bind` (`DZ_MARKET_DATA_BIND`): the bridge can serve a read-only HTTP surface from a snapshot rebuilt every `--market-data-snapshot-ms` (250 by default), off by default.** Empty, the default, creates nothing: no channel state, builder, snapshot or server, and the processors write nothing. Set, it needs `--profile market-data`, `--quote-map` and `--market-data-allowlist`, refuses `--subscription-gating-disable` (readiness needs the `doublezero status` reads it turns off), and under that profile must be a literal loopback address. It serves `GET /readyz` (`200`, or `503` with a fixed reason, never cached), `GET /` and a lookup route for testing, on its own threads (`--market-data-threads`, `--market-data-max-conns`, `--market-data-warm-timeout`), with the `dz_market_data_*` metrics. The WebSocket, `/v1`, the venue sinks and PROTOCOL.md are unchanged. The installers relay the six `DZ_MARKET_DATA_*` variables and bind-mount the allowlist's directory read-only at the same path, refusing a relative, missing or symlinked path, or an allowlist that is not the only file in its directory (a symlinked directory is checked at its target) (under SELinux the mount relabels the directory).
- **`market_data::server`, a keep-alive HTTP/1.1 server for the market-data routes, on its own tokio runtime and threads.** It answers from the published snapshot alone and never takes an ingest lock. Framing is strict because connections are kept alive: an unterminated head, a bare CR or LF, a malformed request line or header, any `Transfer-Encoding`, any `Content-Length` but a single `0`, or bytes waiting behind a head get one answer and the connection closed. Connections over the cap get `429` with `Connection: close`, and past twice the cap are closed unread. `market_data::routes` holds the route table, empty for now, so every path answers `404`; every response, the server's own `400`, `405`, `408` and `429` included, passes through one `finish` hook. A `testing` feature exposes `market_data::testing::spawn`, which serves a fixed snapshot. Nothing starts the server yet, so behavior is unchanged.
- **`market_data::build` and `market_data::ready`, the builder that publishes that snapshot and works out the host's readiness.** A builder thread copies each ingest store under its own lock, one at a time, assembles the snapshot off every lock, serves only allowlisted feeds and only `Clean` symbols (ambiguity is counted over those alone), and re-reads the allowlist when its modification time changes, keeping the running one if the new file is refused. Readiness waits for the first good `doublezero status` and for every allowlisted code it showed subscribed to be warm or down, then latches; a failed status read keeps the last good one's verdict for three reconciler ticks. `HostLink` now also records the subscribed codes that read showed. Nothing starts the builder yet, so behavior is unchanged (malbeclabs/infra#3759).
- **`market_data::snapshot`, the immutable copy the market-data routes will answer from**, with its symbol and key indexes and per-request liveness and readiness. Nothing builds one yet, so behavior is unchanged (malbeclabs/infra#3759).
- **Per-channel liveness, list completeness and book readiness**, tracked per publisher of each channel by the four processors (`ingest::channel_state`), and each reconciler tick's `doublezero status` verdict (`HostLink`). Groundwork for the market-data server: nothing creates the board yet, so the processors write nothing and behavior is unchanged (malbeclabs/infra#3759).
- **The SHA-256 of the installed feed-registry document** is reported as `registry.sha256` in `/v1/status`, on the `feed registry resolved` startup line, and as the label of `dz_feed_registry_info{sha256}`. After a URL fallback it is the built-in document's hash, so two hosts with the same value run the same document.
- **A Hummingbot adapter**, in [`integrations/hummingbot`](integrations/hummingbot/): `use_doublezero(["hyperliquid_perpetual"])` at the top of a V2 script makes Hummingbot's Hyperliquid connector read its order books and trades from the normalized WebSocket, native perps and HIP-3 markets alike, while orders, account streams and funding stay on Hyperliquid. Hummingbot hard-codes its connectors' URLs, and pointing the stock connector at the Hyperliquid-compatible sink froze funding and gave every trade the same ID. CI runs it in Hummingbot v2.18.0's image against a stub edge-connect (malbeclabs/infra#3981).
- **A Hummingbot adapter**, in [`integrations/hummingbot`](integrations/hummingbot/): `use_doublezero(["hyperliquid_perpetual"])` at the top of a V2 script makes Hummingbot's Hyperliquid connector read its order books and trades from the normalized WebSocket, native perps and HIP-3 markets alike, while orders, account streams and funding stay on Hyperliquid. Hummingbot hard-codes its connectors' URLs, and pointing the stock connector at the Hyperliquid-compatible sink froze funding and gave every trade the same ID. While edge-connect is unreachable or reports the venue down, a pair's book is emptied, so a strategy stops quoting rather than quote against a stale book. CI runs it in Hummingbot v2.18.0's image against a stub edge-connect (malbeclabs/infra#3981).
- **`/v1/products/{id}/ticker` and `/v1/best_bid_ask` answer a product with no book from its latest top-of-book quote**, so a product carried only on a top-of-book feed, every Binance product among them, has a best bid and ask once `--quote-map` is on. A book still answers first. Each answer carries `origin` (`book` or `quote`), and a quote its `as_of_ns`, our receive time of it: a quote outlives a top-of-book feed that goes silent or is unsubscribed, so check its age. With the map off, the only change is `origin: "book"` where a book answers. `sinks::api::serve` now takes the `Option<QuoteMap>`. See [Output sinks](docs/output-sinks.md#query-api-v1).
- **The Binance-compatible sink accepts the paths stock Binance clients build**, so CCXT, python-binance and Binance's own SDKs connect as NautilusTrader does: streams named after `/ws`, a numeric segment there that CCXT adds as a connection index and Binance ignores, and USD-M's `/public`, `/market` and `/private`, which split the three streams as Binance does. Spot has no such split, and any other path is still a 404. See [Output sinks](docs/output-sinks.md#binance-compatible-sink).
- **Response helpers for an upcoming public quote server** (`src/market_data/`): quote freshness, the `Cache-Control` policy for each response, the RFC 9457 problem catalog, fixed origin headers and "did you mean" hints for an unknown instrument. Nothing calls them yet, so output is unchanged.
- **The native market-data response bodies** (quote, markets and the ambiguous-instrument problem) for the same upcoming server, built on its problem catalog; no route serves them yet. `/v1` now formats decimals through the same code, so both surfaces format numbers alike.
- **The allowlist file for the same upcoming server** (`src/market_data/allowlist.rs`): parses and validates the operator's list of which feeds it serves, the venue id callers use for each, and each feed's status (active, retiring, halted or retired), checked against the loaded feed registry. Nothing reads it yet, so behaviour is unchanged.
- **A Kalshi-compatible output sink** (`--kalshi-ws-bind` / `KALSHI_WS_BIND`, off by default): Kalshi's event contracts in Kalshi's own trade-API WebSocket protocol at `/trade-api/ws/v2`, so a Kalshi client, NautilusTrader 2.0's data client among them, consumes edge-connect by changing its WebSocket URL. It serves `orderbook_delta` from the market-by-price book, `ticker` from top-of-book quotes and `trade` from prints, and acknowledges `market_lifecycle_v2` without sending on it. A replaced book is sent as deltas, since Kalshi clients apply a snapshot only on subscribe and `get_snapshot`. Perpetuals are not served: Kalshi trades them on another socket at another scale. The installers relay the variable and print the URL. See [Output sinks](docs/output-sinks.md#kalshi-compatible-sink).
- **A Binance-compatible output sink** (`--binance-ws-bind` / `BINANCE_WS_BIND`, off by default): the Binance feeds' quotes and trades in Binance's own market-stream schema (`bookTicker`, `aggTrade`, `trade`), so NautilusTrader's stock Binance data clients consume edge-connect by changing `base_url_ws`. That covers the Rust clients, with spot in JSON mode, and the Python `TradingNode`'s. The path picks the engine: `/usdsm` serves USD-M perpetuals (Source ID 6) and `/spot` serves spot (Source ID 8). Other streams, such as depth, are refused by name. The update id is a `0` placeholder, and each `aggTrade` is one execution. The installers relay the variable and print both URLs. See [Output sinks](docs/output-sinks.md#binance-compatible-sink).
- **`GET /v1/race`: how often DoubleZero delivered first against each public input, and by how much.** Per raced symbol and per venue: quote ticks and trades won by each input, and the winner's lead at p50 and p99, cumulative from process start. A symbol counts only while its public subscription is live, because the venue-wide `dz_quote_ticks_won_total` scores every tick the public input never delivers as an edge win. Each symbol carries a `status`: `pending`, `racing`, `no_edge` (the edge does not deliver it to this host) or `refused`. `sinks::api::serve` now takes the `SharedArbiter`. See [Output sinks](docs/output-sinks.md#get-v1race).
- **The Hyperliquid-compatible sink serves `bbo`**, rendered from our top-of-book `quote`, so a stock NautilusTrader Hyperliquid data client pointed at it receives quotes as well as trades and L2. An empty side is `null`, as Hyperliquid sends it, and the MBO book's top never produces `bbo`. See [Output sinks](docs/output-sinks.md#hyperliquid-compatible-sink).
- **The bridge can keep the latest top-of-book quote and last trade per instrument**, behind
  `--quote-map` / `DZ_QUOTE_MAP`, off by default. Entries are keyed by the instrument's full
  identity, never its symbol.
- **Kalshi's crypto up/down pair in the compiled-in registry.** `edge-kalshi-updown-tob` (group
  `233.84.178.26`, Top-of-Book, `37000`/`47000`) and `edge-kalshi-updown-mbp` (`233.84.178.34`,
  Market-by-Price, `38000`/`48000`/`58000`), category `updown`, each one explicit block shared by two
  publishers with the second's channel ids raised by `100`, `Sticky` and claiming the tape. Copied
  verbatim from the publisher's fragment, as the other Kalshi rows are, so the built-in copy matches
  the hosted aggregate once it is republished with them. The published set rolls every 15 minutes.
  A contract's strike is a `StrikeInterval`, which the datagram walk does not decode yet and skips
  as an unknown message, so these instruments arrive without a strike.
- **Quotes dedupe on the `Venue Update ID`** (edge-feed-spec top-of-book `3.2.0`, `Quote` offset 56:
  the low 32 bits of a venue-assigned per-instrument book update counter, `0` = unavailable). A feed
  whose quotes carry no `source_ts` used to bypass the quote floor, so two hot publishers of it
  delivered every quote twice. A key that sees a nonzero ID now admits each ID once, in serial order,
  from whichever path delivers it first, and drops ID-less copies until it has admitted no ID for 5 s.
  A forward jump past `--arb-quote-id-max-jump` (default 65,536) waits for a second path to
  corroborate it. The key includes the canonical channel, and copies of one ID are
  compared on their raw wire integers: under other exponents they are definition skew (`skew`), and
  under one scale with other content a `conflict`, which stops that source using the field for 60 s.
  New metrics: `dz_quotes_update_id_admitted_total`, `dz_quotes_update_id_dropped_total{reason}`,
  `dz_quotes_update_id_disabled_total` and `dz_quote_floor_resets_total{reason}`. Every
  publisher whose encoder zero-fills those bytes decodes to ID `0` and dedupes exactly as before, and
  so does every Schema Version `1` publisher, where the bytes are padding whatever they hold. The
  field is not on the WebSocket JSON. Design: `docs/design/quote-update-id-dedupe.md`.
- Registry rows may declare `shared_batch_id` (default false, one value per venue and category, refused on a row with no book), set on `edge-phoenix-mbp` in the built-in document only: the hosted document does not declare it yet, so a host loading that one still re-baselines every handover. In a declared scope, a book failover between paths at the same committed slot holding identical levels goes out as an ordinary delta rather than a re-baseline; a mismatch counts `dz_book_path_divergence_total{venue}` and re-baselines as before.
- **Binance feeds: USD-margined perpetuals and spot, Top-of-Book.** Two rows in the compiled-in
  feed registry, `edge-binance-usdsm-tob` (group `233.84.178.23`, Source ID 6) and
  `edge-binance-spot-tob` (`233.84.178.31`, Source ID 8), both `BINANCE`, both on ports
  `30001`/`30002`, both `Sticky` and claiming the tape; each declares its `source_id`, so the two
  engines keep separate health, `status` and `/v1/status` entries — under the built-in document only:
  the hosted document's rows do not declare it yet, and report both engines under one name-level
  `BINANCE` key. A consumer follows one engine with the `source_id` subscription filter (#175).
  Source IDs 6 and 8 join both the
  document's `sources` block and the compiled-in fallback table, which a failed `Url` fetch degrades
  to. Both now carry every ID `edge-feed-spec/sources/spec.md` assigns, adding the three they were
  missing: 4 (`SETAI_FINANCIALS`), 5 (`SETAI_COMMODITIES`) and 7 (`HYPERLIQUID`, the XYZ builder
  DEX). Without them a document with no `sources` block refused a valid row declaring one, and ID
  7's traffic was labelled `SOURCE_7` instead of `HYPERLIQUID`. A host activates a row only while subscribed to its code, so nothing changes on a host
  subscribed to neither. Quotes only until the publisher sends `Trade`. The ports come from the
  publisher's deployment inventory and the rows say they are unconfirmed until a capture checks them.
- **`source_id` subscription filter dimension.** Several Source IDs may share one name — Binance's
  USD-margined perpetuals (6) and spot (8) are both `BINANCE` and both list `BTCUSDT` — and a
  `{"venue":"BINANCE","symbol":"BTCUSDT"}` subscriber receives both engines interleaved. A
  subscription may now carry `"source_id": N` to follow one engine. It runs through the same single
  `SubFilter::matches` on the live and replay paths, applies to every kind including `status`
  (which carries its own `source_id`), and is additive: no protocol version change. PROTOCOL.md
  documents it, with Binance as the worked example. A `book`/`order_book` frame is matched on its
  replay key's id, the one its bootstrap is matched on, so an ID past the unregistered-source cap
  (collapsed to `0` there) can never receive incremental batches for a book it was not bootstrapped
  with. `status` is stamped per ID; its liveness is per engine only where the feed registry
  declares each engine's Source ID on its row, and per name otherwise.
- A market withheld from the WebSocket bootstrap is now visible. `/v1/products` rows carry
  `book_complete` (`false`: no new subscriber gets this market's book), and
  `dz_book_bootstrap_lost_total` / `dz_book_bootstrap_withheld` are labelled by `venue`, `category`,
  `channel` and `instrument_id`. The cap's WARN line now names the symbol.
- ⚠️ **Kalshi elections, a pair of rows the registry did not have.** The political event markets are
  activated on the ledger and running on their own two groups, separate from perps and events:
  top-of-book on `233.84.178.21` and market-by-price on `233.84.178.22`, six channels each (`50`-`55`,
  one per family — us, house, intl, primaries, offices, other) and two publishers each, the mirror
  offset by `+100` exactly as the events feeds are. Ports are the base plus the channel id, so a
  subscriber binds one socket per family and hears both publishers on it. Only the market-by-price
  row carries a snapshot plane; giving the top-of-book row one would bind a socket nothing ever sends
  to, and an idle socket reads as a silent source rather than as a misconfiguration, so the row states
  the absence instead. The codes are the post-rename ones — the ledger renamed `edge-kalshi-elections-*`
  to `edge-kalshi-elections-pol-*` on 2026-09-01, and a row carrying the old code activates nothing,
  silently, which is the same failure mode as the three stale Kalshi codes below.
  **The top-of-book row is confirmed on the wire from a subscriber**, as of 2026-09-04, at two
  DoubleZero sites holding a subscribe grant on `233.84.178.21`: all six families carry traffic on
  both port roles at base + channel id, and both publishers are present — channels `50`-`55`
  alongside the mirror's `150`-`155` — with every datagram from a declared publisher address and from
  the joined group, no undeclared address and no foreign group at either site.
  ⚠️ **The market-by-price row is not.** Nothing subscribes to `233.84.178.22` from a site that could
  report on it, so that row's group, ports and snapshot plane still rest on the ledger and on what
  `aws-cmh-kl-elections1/2` are configured with. It carries that caveat in its notes, and the first
  converge is its confirmation: check that the startup line names `KALSHI/elections` among
  `ingesting feeds` and that the row's receivers report liveness up on all three port roles before
  trusting an instrument count or a book out of it.
- **`tick_size` on the `instrument` message, and `/v1/products[].price_increment` now reports the venue's tradable tick** rather than `10^price_exponent`, which is only the fixed-point granularity: BTC on Phoenix is exponent `-2` with a tick of `100`, so the API reported `0.01` for a market that moves in dollars. The wire has carried `Tick Size` all along and the `InstrumentDefinition` decoder stopped short of it; it is now decoded at both schema generations, validated against the reference decoder and against the committed v1 and v3 captures. A publisher stating no tick (`0` — every Hyperliquid definition today) still reports the granularity, since omitting `price_increment` would break the packaged CLI's product parser — so `/v1/products` entries carry `tick_size` beside it, present exactly when the venue stated one, which is how a caller tells the two apart. `doublezero-edge products describe` renders that row when it is there. ⚠️ **PROTOCOL.md's `price_exponent` row previously called `10^price_exponent` the tick size; that was wrong** and is corrected — a consumer that rounded orders to it was wrong by the tick's own magnitude.
- **`batch_id` on the `book` message and on `/v1/products/{id}/book`** — the venue's committed slot, decoded from the market-by-price feed's `BatchBoundary` and previously discarded. A slot on both sides turns a comparison against a venue's slot-stamped REST orderbook from a time-window one, which measures sampling skew (observed as 1-9 tick phantom disagreements on BTC), into an instantaneous one. Optional and absent — never `0` — until a boundary has been seen for the market, and absent again after a publisher restart or session end, since `Batch ID` is monotonic only within one `Reset Count` era; the market-by-order path (`order_book`, `depth`) carries no slot and is unchanged. See [PROTOCOL.md](PROTOCOL.md) for the exact scope of the claim, including what a batch straddling a boundary reports.
- The feed registry document carries a **`sources` block** — the Source ID → registry-name allocation,
  generated from `edge-feed-spec/sources/spec.md`, which stays the authority for it. Assigning a venue
  is now a republish of that document rather than a code change and a release. It rides the existing
  URL → bind-mounted file → compiled-in precedence with no new machinery, and it is **optional**:
  adding it bumps no schema version, so a document written before it existed still loads and resolves
  against the table compiled into the binary — which is what the hosted document does until it is
  republished. A Source ID the block does not assign is not an error; the wire value is authoritative
  and still gets a distinct synthesized `SOURCE_<id>` label. The loader refuses a lowercase name, a
  duplicate id and a duplicate name, since a name is emitted verbatim as `venue`/`source_name` and as
  every `venue=` metric label value, and two sources sharing either would collapse to one dedup
  identity. See [Self-hosting](docs/self-hosting.md#feed-registry).
- The frontier is anchored against the **host** clock as well as against its own newest stamp: a venue
  stamp implausibly ahead of the host neither samples nor advances anything, the same check the quote and
  depth floors already apply to this field. The per-step jump bound caps one advance; a stream of in-bound
  ones would otherwise ratchet the frontier arbitrarily far ahead and refuse every honest publisher on the
  channel. Every batch is judged and recorded at the channel's newest stamp rather than its own, so a
  refused advance cannot pin the forgetting queue behind it either, and the re-seat hatch now also fires
  when the forward bound has been refusing continuously — a publisher whose clock crawls has all of its
  tiny advances accepted, which would keep the movement-keyed hatch from ever firing.
- `--arb-book-retention-secs` (30), `--arb-book-ts-jump-secs` (5) and `--arb-book-reseat-secs` (10) tune
  the guard above. The retention default is sized against a measured p99.99 inter-path separation of 2.77 s
  and 3,958 removals/s per publisher per channel: ~119k entries, 11% of the process-wide ceiling. A jump
  bound at or above the retention window is refused at startup: one accepted jump would put a whole channel
  outside that window.
- `dz_mbo_events_stale_total`, `dz_mbo_frontier_bounded_total` and `dz_mbo_frontier_reseats_total` report
  the guard's three venue-time refusals and its self-corrections. A sustained `dz_mbo_frontier_bounded_total`
  means the forward bound is catching ordinary jitter rather than a bad stamp.

### Security
- `--admin-bind`/`DZ_ADMIN_BIND` now defaults to `127.0.0.1:9098` instead of empty, so
  `doublezero-edge channels list`/`channels set` work out of the box. The exposure is accepted on
  the condition that the default binds loopback only — a wildcard bind still requires an explicit,
  documented override, and the non-loopback warning in `scripts/connect.sh` is unchanged.
### Fixed
- Six order-level paths silently dropped or corrupted consumer state. An `InstrumentReset` resolved
  its market through the `revealed` entry it had already removed, so the raced-state drop was dead
  code and every re-used order id was refused as a resurrection. A departing Market-by-Order
  receiver released its path's serving claim filtered by the registry row's venue while every market
  is filed under the *wire* venue, so for a superset row nothing matched and a departed path's
  phantom `synced` kept suppressing the survivor's only re-baseline. The arbiter's degraded forced
  re-baseline hand-deleted the replay entry while its paired state survived, leaving a market
  invisible to every newly-connecting client. `EndOfSession` dropped every publisher's book but
  reported only the sending one. A reveal the rate limit refused to republish still streamed
  incrementals under the new market key; it sends a bare `clear` now. And a publisher evicted from
  the reference-data map left an uncorrectable `synced = true` behind.
- **`/v1` now understands an order-level book.** Its levels exist only as resting orders, so
  `products` reported `market_by_price`, `ticker` returned null bid/ask and `book` returned no
  levels for a market the bridge holds in full.
- The Hyperliquid-compatible sink's `l4Book` order diffs regain the publisher's
  `update{origSz,newSz}` variant. `new` asserts that an order the recipient does not have is now
  resting, which a partial fill is not — and the publisher's own book builder refuses one outright
  unless a matching opening order status came with it. Its
  re-baseline snapshot is rendered from the batch rather than from the shared accumulator, which the
  arbiter advances *before* broadcasting — a client with a queue was handed a snapshot containing
  batches it had not applied and then applied the older diffs on top. A bare `clear` now becomes an
  empty `Snapshot` rather than no frame at all. A `coin` that resolves to two markets is refused
  rather than served both under one name. A `Ping` is charged against the inbound rate limit it used
  to bypass, crossing that limit sends a `Close` before the socket goes, and a lagging client's
  `l4Book` re-bootstrap — the most expensive frame the sink produces — is rate-limited instead of
  feeding the loop that caused the lag.
- The Hyperliquid sink pays its per-batch work **once**, not once per client. The accumulator clone
  (617 µs held on the 44,598-order market) and the price fold (8.9 ms) ran per client on the mutex
  the ingest emit path takes on every published batch: 64 clients meant roughly 39 ms of stall per
  batch, for every feed. `dz_hl_sink_folds_total`, `dz_hl_sink_dropped_total{reason}`.
- The resurrection guard's out-of-queue retirement is scheduled rather than triggered on every batch. The
  threshold was clamped to half the per-market tombstone cap, so above that population it sat *below*
  the population itself and the comparison was true forever: a full scan of the market's tombstone map
  per datagram, held under the one arbiter mutex every receiver on every feed takes to emit. Measured
  synthetically at 141 µs a batch with 36,768 tombstones held, against 6.9 µs on a market in step —
  and one datagram from a publisher the market has never seen is enough to start the population climbing.
  The clamp's other, undocumented job was keeping retirement ahead of the eviction that disowns a market,
  which is now explicit at that eviction and holds for a batch large enough to cross the cap on its
  own. After: 3.7 µs at 36,768 and 5.5 µs at the cap.
- `dz_mbo_guarded_tombstones_max` no longer reads zero while a market holds the real maximum. It
  followed the market holding it back down, so when that market's paths caught up and it retired, the
  gauge reported the shrunken figure — full headroom — while a market that had gone quiet still held
  its whole population, which is the market the gauge exists to find. It now re-seats on the largest
  survivor, as it already did when the holding market was dropped.
- A forced re-baseline's rate limit no longer follows `--arb-book-dedup-window-ms`. The two shared a
  value, so widening the window for its dedup reach (250 ms → 1 s, above) quadrupled how much of a
  real disagreement's feed a market skips — batches withheld there are lost, not delayed. It is a
  fixed 250 ms now. On the real capture the wider window drops **one** batch against 24–217 at 250 ms,
  because the false disagreements stop happening at all; this is about the worst case per
  disagreement, not the observed total.
- The resurrection guard's retirement no longer stalls on a removal one path never reports. It ran
  head-of-queue over the removal order, so a path whose snapshot anchor post-dates a removal — it
  never held that order, so it never reports it — blocked every tombstone behind it for the life of
  the market, and the population reverted from the paths' lag spread to the market's whole history,
  exiting only at the per-market cap where the market is disowned. Retirement now also runs out of
  queue order, on a threshold that doubles after each pass so it costs O(1) amortized per tombstone
  and nothing at all while the paths keep up. **What counts as evidence is unchanged** — every path
  still reaching the market must have reported the removal — so a forged datagram buys exactly what
  it bought before: one path's bit on the one order it names.
- A market disowned by the process-wide tombstone ceiling is announced when it happens rather than on
  its next batch. That market is not the one being admitted and need never send another — a market
  whose paths drifted apart and then both went quiet is exactly how one comes to hold the most
  tombstones — so its consumers kept a book that silently stopped updating while a client connecting a
  second later got none at all.
- A disowning survives `MAX_BOOK_MARKETS` eviction. The record lived on the per-market state eviction
  drops, and the order-level memo is re-derived from batch content, so an evicted market came back
  reading as ordinary and resumed serving deltas onto a book nothing vouches for.
- The Market-by-Order resurrection guard no longer corrupts a consumer's book when the two
  publishers drift far apart. It was bounded by a per-market count of 512 removed orders, which is a
  count standing in for a *time* tolerance, and past it — 150 ms of inter-path lag on a busy market,
  against 186 ms measured between the real publishers — it evicted a tombstone a lagging path could
  still race and then re-baselined the market from our own accumulated view, which is the view the
  guard had just failed to protect: the resurrected orders were republished as a complete book and
  re-seeded as live, and nothing removed them again. Now a tombstone is retired as soon as every path
  still reaching the market has reported the removal, so the population sizes itself to the paths' lag;
  it is bounded process-wide instead of per market (the same aggregate memory, spent where the guard
  needs it), with the ceiling charged to the market holding the tombstones rather than to whichever
  market records the next removal; and a guard that genuinely cannot answer **disowns** the market —
  state and replay entry dropped, consumers told to drop the book, nothing published until a producer
  re-baselines it — rather than republishing our own view. Replaying the two real captured publishers,
  a consumer that ended 994 orders wrong at 300 ms of inter-path lag, permanently, now holds the venue's
  book exactly, and the guard's eviction never fires at any lag tested. With the wider dedup window
  below, first divergence on that capture moves from **153 ms to 2 s** — exact at every step through
  1 s. The synthetic lag ladder in `tests/order_level_consumer_book.rs` now partially fills every order, so
  it can produce the size disagreement the real capture shows, and it runs at the flagship's measured
  ~890 changes/s rather than a stress rate, so its figure is comparable to the capture's. It holds to
  1 s and is 223 orders wrong at 1.2 s — the ceiling being `seen`'s 1024-event cap (1.15 s at that
  rate), not the dedup window. A separate replay, of orders cancelled without ever trading, pins that
  holding more than the old 512 tombstones costs the market nothing.

### Changed
- `--arb-book-dedup-window-ms` now defaults to 1000 (was 250). The window stopped being the guard's
  reach, so what it governs now is whether a lagging path's copy is recognized as a duplicate at all:
  below the paths' real separation, a stale copy of an add for an order the leader has since partially
  filled reads as a size *disagreement* between two healthy publishers, forcing a re-baseline whose
  withheld batches are lost. On the real two-publisher capture this is worth 500 ms → 2 s of tolerated
  inter-path lag, and it takes the disagreements those healthy paths manufactured to zero. Costs no
  memory — `seen` is capped at 1024 events per market independently of the window, which is also why a
  value much above a second is inert on a busy market: 1 s and 10 s measure identically. It did cost
  something else, now fixed below: the same value was the forced re-baseline's rate limit, whose
  withheld batches are lost rather than delayed, so a real disagreement skipped up to 1 s of a
  market's feed instead of 250 ms.

### Added
- `dz_mbo_guarded_tombstones` reports the removed orders the guard holds against the process-wide
  ceiling, and `dz_mbo_guarded_tombstones_max` the largest single market's population against that
  same ceiling — **the one to alert on**, since one market walking away from the rest is flat headroom
  on the sum. `dz_mbo_forced_rebaselines_total` loses its `reason="guard_evicted"` label, which no
  longer has a behaviour behind it.
- `doublezero-edge diagnose` reports why the container is (or is not) serving data — tunnel,
  subscriptions, activations — ending in one verdict an agent reads as `.diagnostics.diagnosis.code`.
  It reads the admin surface, which is not subscription-gated, so it answers on exactly the host
  where every `/v1` command fails. Exits 0 whatever the verdict; 3 only if the admin surface itself
  does not answer. It only ever *reports*: retrying a down tunnel stays where it already is,
  `doublezero connect multicast` inside the container, so nothing here can spend the container's
  onchain identity. `GET /admin/diagnostics` is unauthenticated like the rest of the admin surface
  and discloses this host's device/metro names, subscribed group codes and their multicast IPs, the
  configured binds and the feed-registry URL — on the loopback default, to the same audience that
  could already run `doublezero status`. The container also reads `doublezero latency` and reports
  each device's reachability and min/avg/max round trip, nearest first — on a down host, whether
  anything is reachable; on a connected one, whether a nearer device has appeared since it chose
  the one it is on. Probed every 5 minutes rather than every poll and bounded at 20s, so a stalled
  probe cannot wedge the reconciler's tick; the block carries its own `latency_at_unix`, and `null`
  (never probed) stays distinct from `[]` (probed, nothing answered).
  `--admin-url` is now a global flag rather than one on the two `channels` subcommands.
- `GET /v1/products` accepts `limit`/`cursor` query parameters and reports a `cursor` when more
  products remain; `doublezero-edge products list --paginate` follows it until the catalog is
  exhausted, accumulating every page into one response. Default stays unlimited: omitting `limit`
  returns every product in one response exactly as before.
- `GET /v1/best_bid_ask` accepts a comma-separated `product_ids` query parameter, filtering the
  response before serialization; `doublezero-edge products best_bid_ask` accepts a bare product id
  or `product_ids==A,B`, matching the sibling subcommands' positional-id convention. An unknown id
  404s exactly like `/v1/products/{id}` does, rather than a new convention. No parameter keeps
  today's behaviour: every product.

### Changed
- `doublezero-edge products book --output table` now renders as a ladder — asks descending
  above, bids descending below — instead of every bid then every ask, so the touch sits one row
  apart at the seam instead of split across a screenful. `--output json`/`--jq` are unchanged.

### Fixed
- The Market-by-Order cross-publisher resurrection guard no longer loses to its own bound. Three
  ways it did: a forced re-baseline stamped the path that discharged it as owning the floors it
  seeded, so that path — the one whose stale, larger size raised the flag — could re-assert it
  unchallenged; the eviction that decides whether losing an entry costs anything was scoped by the
  dedup window, which is the wrong horizon (the guard exists for copies arriving after it) read off
  the wrong clock (a delete mutated the entry in place, so a tombstone carried its add's timestamp);
  and a recovery snapshot larger than the guard's cap seeded itself over the tombstones, which is
  the normal state of a 44,598-order market. Eviction is now scoped by what is evicted — a live
  floor re-seeds itself and goes silently, a tombstone re-baselines the market and is counted on the
  existing `dz_mbo_forced_rebaselines_total{reason="guard_evicted"}` — with the two populations
  bounded apart so neither starves the other, and a tombstone every serving path has reported treated
  as spent so a busy market's dead orders cannot fill the guard and re-baseline it forever.
- A forced re-baseline no longer discards a batch that removed an order. Only a tombstone-creating
  removal can cross the guard's dead-order bound, so the batch a `guard_evicted` force discarded always
  carried the delete for the order the eviction was about — and the same is reachable from a
  `disagreement` on a batch that both cancels one order and claims a drifted size for another. Either
  way the order stayed live in the republished book and the seed marked it live in the guard too, so
  nothing removed it again. A batch that removed nothing is still dropped, which keeps a disagreement's
  torn logical event off the wire wherever the removal does not make dropping it worse.
- The serving-path set the guard reads to decide whether a tombstone is spent is now refreshed on the
  batch that creates a market's race state, not from the one after it. A session reset drops that
  state while the paths keep serving, so the batch re-creating it treated every tombstone it made as
  spent and evicted one without re-baselining.
- The Hyperliquid-compatible sink holds the shared book map's mutex — the one the ingest emit path
  takes on every published batch — for a clone and nothing else; every rendering step runs after the
  guard drops. The clone is the cheapest snapshot available rather than a fallback:
  measured on the 44,598-order fixture it is ~0.45 ms against ~9.1 ms to fold under the guard.
- A Hyperliquid-sink market that empties no longer stops being treated as order-level, which silently
  stopped both book channels — permanently for `l4Book`, whose snapshot is only sent once that gate
  passes. Order-level is now a property of the market rather than of what it currently holds.
- `mantissa: 1` is accepted on an `l2Book` subscription (the venue allows 1, 2 and 5 at `nSigFigs` 5);
  anything else is still refused rather than coerced.
- Two Market-by-Order publishers disagreeing about one order's resting quantity no longer publish
  the larger of the two. A resting order only shrinks, so a larger claim means one of the books has
  drifted — and which one is unknowable at the merge point: the larger rewinds a consumer past a
  fill the venue already applied, and preferring the smaller lets a forged size mute a real order.
  The market stops being served from either path's deltas and is republished whole instead. The same
  happens when the cross-publisher resurrection guard is asked to age out an order a peer's copy could
  still be racing, which would otherwise silently reopen the path that guard exists to close (an
  eviction past that horizon costs the guard nothing and is left alone, so a book far larger than the
  per-market cap still streams normally). Both are counted by the
  new `dz_mbo_forced_rebaselines_total{venue,reason}` (`disagreement` / `guard_evicted`); each costs
  a full republish of the market's book — rate-limited to one per market per
  `--arb-book-dedup-window-ms` — so a sustained rate is the signal that the per-publisher book model
  is too expensive to keep. The republish is the book the wire agreed on, never one publisher's own.
- A re-baseline no longer wipes the cross-publisher resurrection guard. Only the dedup window is
  stale after one — a venue still never reuses an order id, so a lagging publisher's first and only
  copy of an `Add` for an order a peer already killed must still be refused. The re-baseline's own
  orders now seed the guard, so a peer claiming more than the snapshot holds is still caught as
  drift. Session and instrument boundaries keep dropping it outright: a new id space is the one case
  where that is correct.
- A departed Market-by-Order publisher no longer suppresses a surviving path's re-baseline for 30s.
  Its receiver's exit is the authoritative departure signal and now releases its book standing;
  `PEER_SERVING_NS` stays only as the backstop for a publisher that goes quiet without
  deregistering. A gap-and-recover cycle is sub-second, so the timer never bound on it — and a
  suppressed re-baseline is never retried, which wedged the market for the life of the process.
- The installers (`scripts/connect*.sh`) could finish with `Done. Connected.` over a tunnel that
  never came up (#132): a single `doublezero connect multicast` attempt after a fixed 30s sleep
  loses the race against a cold daemon's device probing, its failure is non-fatal, and the closing
  banner never consulted the outcome. `connect` is now retried (4 attempts, 15/30/45s apart) and
  every closing message is gated on the daemon's own reported session — a failed or still-
  provisioning tunnel is named as such, with the by-hand retry and status commands, and restated
  as the last line rather than buried above the CLI offer. Exit status is unchanged (0): the
  container and CLI are installed either way.
- `docker-entrypoint.sh` matched `session_status` against the literal `"up"`, which matches none of
  the daemon's live values (`BGP Session Up`, `PIM Adjacency Up`) — so the graceful `doublezero
  disconnect` on `docker stop` never ran and every restart left the onchain session to expire on
  its own. It now matches the values' `Up` suffix, as the installers' new probe does.
- `GET /v1/products`'s `feed_kind` fell back to `unknown` for every market on a venue whose rows
  span more than one category, even when its own category resolves unambiguously (e.g. Kalshi's
  single-kind `events` category, sharing a venue with the two-kind `perps` category). The registry
  fallback now filters by `(venue, category)` instead of venue alone.
- `doublezero-edge`'s admin-surface connection failure still said the surface is "off unless
  DZ_ADMIN_BIND is set", which stopped being true when that bind defaulted to `127.0.0.1:9098`.
- `doublezero-edge` panicked with a broken-pipe error whenever its stdout output was piped into a
  consumer that stops reading early (`| head`, `| less -q`, a short-circuiting `grep -q`) —
  completely ordinary usage for a JSON/table-printing CLI. Every stdout write now goes through a
  handle that exits cleanly (code 0) on `EPIPE` instead of panicking.
- `scripts/connect.sh` configured a package repository nothing publishes to, so the CLI offer
  failed and skipped on every run — it now points at `malbeclabs/doublezero`, the repository a
  host running the DoubleZero client already trusts. The offer's wording and the closing output
  were also broken up; the package `maintainer` address is set.
- A mirror publisher's `publisher_offset` (the entry directly below) only ever resolved on a
  `derived` row; an `explicit` row could not declare one at all, so a live feed mirrored by a
  second publisher sharing one port block and separated only by `channel_id` had every market
  enter the catalog twice, one of the pair never getting a book. `publisher_offset` is now a
  row-level registry field so either shape can declare it.
- `GET /v1/products` returned the catalog in `HashMap` iteration order, which shuffles between
  calls. It is now sorted server-side by `(channel, instrument_id)` ascending, so every client
  benefits rather than just a table renderer that happened to sort client-side.
- The channel-departure purge fired on any shrink of the desired feed set, including a plain
  subscription loss (a group unsubscribed, or a `doublezero status` blip that parses fine and
  momentarily stops listing a code) — destroying a channel's catalog/book/history on a one-tick
  blip that used to be harmless (an unsubscribe only ever stopped receiver tasks before this
  reconciler purged anything). The purge is now driven solely by an explicit channel-filter
  narrowing (`--channels` at startup, or `POST /admin/channels`); a subscription loss still stops
  the receivers, but leaves their data alone to resync onto once the subscription returns.
- A mirror publisher that raises every channel id by a fixed offset on the same ports (registry
  `derived.publisher_offset`) minted a second catalog/history/book entry under the raised id, half
  of which a departure purge could never reach (it purges by the registry's published set id alone),
  leaving them served forever. Ingest now canonicalises the wire channel to the base id for every
  consumer-facing identity — catalog, history, book, product id — while producer-side state (books,
  sequence tracking, reset counts) stays keyed on the raw wire channel, since the two paths are
  independently sequenced.
- `doublezero-edge`'s `client::get`/`classify` treated a `2xx` response with an undecodable body
  as success, printing the synthesized `invalid_response` envelope to stdout with exit code 0 —
  pointing `--url` at the wrong port (e.g. the WebSocket) made `products list` "succeed" with
  garbage. A decode failure is now a distinct `Outcome::Invalid`, refused regardless of status,
  same as an unreachable server.
- `channels list`/`channels set` indexed the `/v1/status` `channels` block directly, so a body
  missing that key (a server predating it) failed to deserialize instead of defaulting — losing
  the drop preview and, without `--force`, refusing `channels set` outright, on exactly the server
  skew `#[serde(default)]` exists to tolerate. Both now default a missing key to an empty object.
- `--publisher-port` combined with `--channels` could narrow an enabled feed to zero publishers
  with no warning (a channel-filter clause can be individually valid against the whole registry
  while naming a channel `--publisher-port` already excluded), silently taking the WS sink, query
  API and history writer down. Startup now refuses that combination.
- The same combination via `POST /admin/channels` returned `200` and emptied the feed on the
  reconciler's next tick. It now returns `400` and leaves the prior channel filter in force.
- `POST /admin/channels` accepted a bodyless request with a query string, which a plain HTML
  `<form>` post can produce with no attacker involvement beyond an open web page on the admin-bound
  host — loopback does not stop a request that originates on the host itself. `POST` now also
  requires an `X-DZ-Admin-Request` header (any value); `doublezero-edge channels set` sends it
  automatically.
- `candles`/`retention` answered an evicted product exactly like one genuinely holding no trades
  (both an empty candle list and `oldest == newest == now, truncated == false`), so a busy market
  bumped from the history store by the `MAX_PRODUCTS` cap read as quiet. `retention` now carries a
  `held` field distinguishing "the store no longer tracks this product" from "no trades in this
  window," and `MAX_PRODUCTS` is raised 1,024 -> 8,192 (see `history.rs`'s docs for the memory
  arithmetic).
- `products::resolve`'s ambiguity error rendered two candidates identically when two universes
  under one Source ID happened to share both symbol and `(channel, instrument_id)` — the one case
  the disambiguating suffix cannot break — naming no market a caller could actually ask for.
  `resolve` is now category-aware internally and the error appends the category when (and only
  when) two candidates would otherwise render identically. The product id format is unchanged.

### Added
- `scripts/connect.sh` now checks UDP `44880` (the liveness port the container's own doublezerod
  binds) before starting the container: a host daemon already bound there previously produced a
  "successful" install followed by a container that died seconds later. It offers to stop (and
  disable) the host daemon — only when systemd shows it active, never a service unrelated to the
  conflict — states that this disconnects any tunnel the host daemon owns, and refuses to start the
  container on a decline or an unanswered non-interactive run. `DZ_STOP_HOST_DAEMON=1|0` answers
  non-interactively.
- `GET /v1/status` carries a new `registry` block: which feed-registry document this process
  resolved (a URL, a bind-mounted file path, or `"built-in"`), its `version`, and its row/receiver
  counts — the same figures the bridge already logs once at startup as "feed registry resolved,"
  now checkable across a fleet without log access. `doublezero-edge status` renders it as one
  orientation line. `scripts/connect.sh`'s printed feed-registry line no longer leaks raw ANSI
  escapes from the container's coloured log output.
- `doublezero-edge` is now packaged as a signed deb and rpm, built as a static musl binary and
  published to the same repositories as the DoubleZero client — so installing it needs no new key
  and no new trust decision. The package carries the binary and shell completions and nothing else:
  no dependencies, no maintainer scripts, no unit files, which is what makes it safe for
  `scripts/connect.sh` to offer from a prompt. A `completion` subcommand generates the bundled
  scripts at build time.
- `scripts/connect.sh` offers to install that package once the bridge is up. The prompt states what
  it will do — run the vendor's repository setup script as root, then install one package — before
  doing any of it. `DZ_INSTALL_CLI=1|0` answers non-interactively. Declining, a package-manager
  failure, or a run with no terminal all leave the bridge running and the installer exiting success:
  the bridge is the product and the CLI is a convenience.
- The image now defaults `DZ_FEED_REGISTRY_URL` to the hosted feed registry, overridable with `-e`
  or by bind-mounting a document. A host that cannot reach it falls back to the built-in copy
  silently by design, so `connect.sh` prints which document actually resolved.
- A rolling one-hour, in-memory market-data history (`src/history.rs`): 1-second OHLCV buckets plus
  a bounded ring of recent prints, per product, fed from the post-arbiter broadcast — so every print
  arriving here is already deduplicated on `trade_id` and gated by the tape leader, one copy per
  print. Pre-aggregating into fixed one-second buckets keeps the footprint independent of trade rate
  (a product costs the same whether it prints once a second or five hundred times). **The window
  lives in memory only and is gone the moment the process restarts** — there is no persistence of
  any kind, and no retention beyond the hour. Bounded two ways, since a per-product cap alone
  doesn't bound total memory: `MAX_PRODUCTS` (1,024, a pure cardinality guard on the tracked-product
  map) and an aggregate `MAX_BUCKETS_ACROSS_PRODUCTS` (2^20) bucket budget across every product —
  the bound that actually holds, at ~121 MiB worst case together with the print-ring bound — both
  evicting the least-recently-traded product first.
- A read-only `/v1` HTTP query API (`src/sinks/api.rs`), a sibling output sink to the WebSocket and
  Prometheus endpoints: the instrument catalog (`GET /v1/products`, `/v1/products/{id}`), OHLCV
  candles (`/v1/products/{id}/candles`), recent trades + best bid/ask (`/v1/products/{id}/ticker`),
  an order book (`/v1/products/{id}/book`), best bid/ask across products (`/v1/best_bid_ask`), and
  feed/history status (`/v1/status`). Binds `127.0.0.1:9099` by default (`--api-bind` /
  `DZ_API_BIND`; empty disables it outright); the subscription reconciler activates it under the
  **same condition as the WebSocket sink** (≥1 market-data feed subscribed) and binds it
  non-fatally, so a taken port disables the API without crash-looping the tunnel. **No
  authentication and no TLS**, matching every other service surface here — the loopback default is
  load-bearing, since the container runs host networking and a wildcard bind would be genuinely
  network-reachable; terminate at a reverse proxy if this must be exposed. The catalog is not
  necessarily every instrument the feed defines: a product appears once its Source ID is known, which
  for a publisher whose reference data carries its own Source ID is at definition time, but for one
  whose reference data carries no Source ID of its own is only after its first price — so a
  defined-but-never-traded instrument on the latter kind of publisher is absent from `/v1/products`
  until it prints, and both publisher generations can be live at once. Every response that could be
  mistaken for complete carries an honest coverage/retention block rather than a guess (an
  unbaselined `book`, a depth slice truncated at the wire's own cap, a `candles` page cut short by
  `limit`).
- **`doublezero-edge`**, a new read-only host-side CLI (its own workspace member) that queries that
  API: `products list`, `products get`, `products ticker`, `products candles`, `products book`,
  `products best_bid_ask`, and `status` — seven commands, modelled on the Coinbase Advanced Trade
  CLI's `key==value`/`--jq`/`--template`/`--output table` surface. `--url` (`DOUBLEZERO_EDGE_URL`,
  default `http://127.0.0.1:9099`) points it at a remote container. There is no order-placement or
  mutation path anywhere in edge-connect for it to reach, so unlike the tool it emulates, no command
  here ever needs a confirmation prompt. It builds on macOS as well as Linux; the bridge itself does
  not, since it uses `SO_TIMESTAMPNS` via `nix` with no `cfg` gate — the reason this is a separate
  workspace member rather than a bin in the bridge crate.

### Fixed
- The query API's history writer resolved a `trade`'s product by matching `(venue, symbol)` against
  the instrument catalog, dropping any trade whose symbol matched more than one market. On a
  price-aggregated venue whose redundant publisher paths carry an identical instrument set under
  distinct channel ids, *every* symbol matches twice, so every trade was silently dropped: zero
  candles and zero ticker history for that venue's whole product set, indistinguishable from a
  market that simply had not traded. `trade` now carries its own `channel`/`instrument_id` (see
  Added, below), so the writer keys straight off the message instead of guessing from a
  possibly-ambiguous symbol; the lookup this replaces is removed entirely.
- A trade's venue-supplied `source_ts_ns` more than a few seconds ahead of its own receive time, or
  older than the history window, is no longer trusted into the query API's rolling store. The store's
  late-print rejection compares only against a product's own high-water mark, which it never resets:
  one implausible print latched it permanently, late-dropping every subsequent, correctly-timed print
  for that product before it ever reached the print ring — so both `/candles` and `/ticker` emptied
  out for it with no recovery. An implausible timestamp now falls back to the trade's own receive
  time, the same fallback already used for the `source_ts_ns == 0` sentinel.
- The feed registry validated a document's `venue` for resolvability only, which admits a legacy
  alias for one Source ID even though only its canonical name ever reaches the wire. A document
  naming the alias validated cleanly and then silently split every downstream lookup keyed on the
  venue string (the arbitration mode, the channel-filter purge, `--feed <venue>` selection). The
  venue must now round-trip through its canonical name.
- A `--feed-registry` file that could not be read degraded to the built-in document with only a
  warning, so an unmounted volume or a typo'd path started the container healthy on a stale
  topology instead of refusing. That read failure is now fatal, matching the parse errors beside it
  and the file origin's documented contract.
- An `explicit` publisher list left empty in the document installed a row with zero publishers —
  no error, no receivers, and a healthy-looking `rows=1 receivers=0` log line. It is now rejected
  the same way an empty `derived` published set already was.
- The feed registry fetch had no bound on response size, so a hostile or compromised endpoint could
  OOM the process instead of ever reaching the built-in fallback, and then crash-loop re-fetching on
  restart. The fetch is now capped, checking both a declared `Content-Length` and the accumulated
  body as it streams in, so a chunked response with no declared length is covered too.
- A departed channel's catalog/book/history purge ran right after its receiver's `abort()` call,
  but `abort()` only cancels a task at its next `.await`; a receiver already past
  `recv_any().await` can still run the rest of its synchronous body and re-insert the very state
  the purge just removed — permanently, since a channel is never diffed as departing twice. The
  purge now waits for the receiver's `JoinHandle` to report finished before running, with a bounded
  fallback so one that never does (e.g. wedged in a blocking call) can't leak its state forever.

### Added
- `trade` carries `channel`/`instrument_id`, the same identity pair `instrument`/`book` already carry.
  Purely additive — existing fields are unchanged, and the fields are ignored harmlessly by any
  consumer that doesn't read them yet. `0` on an upstream source with no channel concept of its own (the public
  WS backstops resolve the real value from the edge catalog where one exists).
- `dz_history_unattributable_trades_total{venue}` counts a trade the query API's history store
  dropped because its declared `(venue, channel, instrument_id)` names no known instrument — a
  definition race, belt-and-braces alongside the fix above. Should stay flat at zero.
- `dz_history_feed_lagged_total` counts the query API's history writer falling behind the broadcast
  and dropping messages (`Lagged`) — a hole in the rolling window, not a crash.

### Changed
- An instrument whose reference data carries its own Source ID (the newer feed-spec generation) is
  now named the moment its definition is decoded, instead of waiting on a price. `instrument`
  reaches the wire immediately — even for a symbol that never trades — and the connect-time replay
  includes it. This applies to `TobProcessor`, `MboProcessor` and `MbpProcessor`; a publisher whose
  reference data carries no Source ID of its own (the original generation) is unaffected and keeps
  deferring exactly as before, as does Midpoint permanently (its own, narrower reference-data
  message has no Source ID field at all, on any generation).
- **Breaking:** the wire `Source ID` is now authoritative for naming an upstream source. `source_id` carries it
  verbatim and `source`/`venue` are its registry name. The bridge no longer substitutes its own
  configured label for an unrecognised ID, so `venue` can hold a different string than before for a
  publisher that stamps an incorrect Source ID. Re-check any consumer that filters or keys on `venue`.
- **Breaking:** registry source names are now **uppercase** (`HYPERLIQUID`, `PHOENIX`, …), which is
  the form `venue` and `source` carry on the WebSocket and every `venue=` metric label value holds —
  so a consumer composing a `SOURCE:SYMBOL` product identifier never has to case-fold what the wire
  gave it. The `--feed` argument and the `venue`/`source` subscription filters already compared
  case-insensitively and are unaffected; **dashboards and alerts matching a `venue` label value
  exactly must be updated.** Source ID 3 additionally answers to a legacy name through
  `sources::source_id_of`, so operator- and ledger-facing strings predating the current registry
  name keep resolving to the same ID; only the registry name is ever emitted.
- Reference-data messages arriving on a Market-by-Price **market-data or snapshot** port are now
  dropped instead of applied, matching the three sibling processors' `handle_refdata` gate. Decode
  does not care which physical port a message type arrives on, so a single forged datagram spoofing
  a publisher's source IP address with a `ManifestSummary` one sequence ahead cleared that publisher's
  instrument definitions — and since every emission path gates on a resolved definition, the venue's
  `book` and trade tape went dark until the next reference-data burst. `MbpProcessor` also drains
  `PerPublisher`'s eviction now, so an evicted publisher's books, revealed Source IDs, announced
  symbols and per-channel snapshot state go with it rather than outliving the reference data they
  depend on.
- A `BookClear` whose `Clear Side` is *both* is now refused for **every** scope byte except the
  recognized whole-side one, at the codec and in `PriceBook` alike. The guard tested `scope == 1`
  while the apply path derives its behaviour from the complement, so an unassigned `2..=255` was
  treated as price-bounded and `{ clear_side: 2, scope: 2 }` removed bids at/below and asks at/above
  a single bound — the whole book — republished to every consumer as `Delete`s.
- A duplicated `SnapshotBegin` datagram is now a no-op instead of restarting assembly. Mid-rotation
  the status is `BuildingSnapshot`, which no decline rule covered, so an identical re-begin zeroed
  the open group; `on_snapshot_end` then failed its level count and took the incomplete-group path,
  which clears the book — destroying the **live** book on the `Ready`-rebuild path and dropping the
  market to `AwaitingSnapshot` until the next rotation. A begin differing in any identifying field is
  still a new rotation and still replaces the group under assembly.
- Trade-tape ownership now ranks over the **registered** receiver set rather than the desired one.
  Registration follows a successful socket bind, so a row that can never bind returned `Err`, was
  reaped and respawned every tick without ever registering — and, ranked as if live, held rank 0
  indefinitely while `publish_tape_owners` cleared the streaming peer's flag each tick, so no `trade`
  reached the wire for the venue at all while `status` and `dz_feed_up` still read healthy. Liveness
  is now three-state: "not registered yet" ranks below a live row (an incumbent keeps the tape until
  the newcomer really registers) but above a registered-and-dead one, so a cold start where nothing
  has bound still falls back to feed-kind rank.
- **Breaking:** a message is emitted for an instrument only once its Source ID has been observed. A
  publisher whose reference data carries no Source ID of its own can only reveal it through a price
  message, so an instrument that has received a definition but no price produces nothing at all, and
  the connect-time replay covers only symbols priced at least once. (A newer publisher generation
  changes this — see above.)

### Added
- **A Hyperliquid-compatible output sink** (`--hl-ws-bind` / `HL_WS_BIND`, off by default): the same
  market data in Hyperliquid's own WebSocket schema — `l2Book` (full depth with the per-level order
  count), `l4Book` (order-level snapshot then diffs, carrying the venue's order ids) and `trades` —
  so an existing Hyperliquid client consumes edge-connect by changing one URL. A rendering, not a
  second protocol: PROTOCOL.md is unaffected. See
  [Output sinks](docs/output-sinks.md#hyperliquid-compatible-sink), including what a stock
  NautilusTrader client can and cannot receive.
- **Market-by-Order now serves an order-level book alongside its existing `depth`.** The bridge no
  longer throws the order identity away: every change carries the venue's own `order_id`, a snapshot
  install re-baselines as a `clear` plus the full order set, and `depth` keeps working unchanged for
  the consumers on it. It arrives as its **own message type, `order_book`** — same envelope and
  fields as `book`, with each change one *order's* resulting state — so PROTOCOL.md stays **v1** and
  the addition is genuinely additive. A new `order_id` field on `book` would not have been: `book`
  previously came only from Market-by-Price feeds, and a consumer written before that field existed,
  correctly ignoring it as the forward-compatibility rule instructs, would have keyed order-level
  changes by price and silently corrupted its own book — two orders resting at one price collapsing
  to the last one's size. A type is what that rule can actually protect. Subscriptions follow:
  `{"type":"book"}` still selects exactly the price-aggregated markets it always did, bootstrap
  included.
- `order_id` on a book change: the venue's order id on an `order_book` change, `0` on a `book` one
  (price-aggregated, no order identity).
- The `book` bootstrap **follows the market**: an order-level market is bootstrapped as orders and a
  price-aggregated one as levels. A bootstrap and a feed of different granularity cannot be
  reconciled — an order-level change carries one *order's* absolute size, and applying it as a level's
  size corrupts the book. A `book_scope` subscription field briefly offered the choice within this
  cycle; it is withdrawn, having never shipped in a release. It folded the bootstrap only, leaving the
  live feed order-level, so the one consumer it was meant to serve — one folding the feed itself —
  was handed a bootstrap with no order state to fold against.
- Order-level `book` events are **raced across publishers on venue event identity** rather than served
  by one elected path: each event is published once, from whichever publisher delivered it first. What
  carries correctness is a per-order guard at the merge point, not the dedup window — a change for an
  order the producer has already published as gone is refused, so an arbitrarily late copy costs a
  redundant emission and cannot resurrect a dead order. A publisher recovering by snapshot republishes
  its whole book only when no peer is both synced and actually serving the market, so a recovery cannot
  wipe a live book and a departed publisher cannot block one either.
  `--arb-book-dedup-window-ms` (default 250) tunes how long a delivered event is remembered.
- `dz_book_events_deduped_total{venue}`, `dz_book_resurrections_dropped_total{venue}`,
  `dz_mbo_path_disagreement_total{venue}` and `dz_mbo_removed_evicted_total`. The disagreement counter
  is the one to alert on: it fires when a publisher claims more resting quantity for an order than a
  peer already reported, which is a book that has silently drifted. See `docs/metrics.md`.
- Every message now carries `source` and `source_id` alongside `venue`. The subscription filter
  accepts `source` as an alias for `venue`; supplying both ANDs them.
- `dz_source_id_changed_total{venue}` counts a publisher changing an instrument's Source ID
  partway through, which triggers a fresh `instrument` announcement under the new name.

### Deprecated
- The `venue` field and the `venue` subscription filter key. Both still work and hold the same value
  as `source`; read `source` instead. Removal will be announced separately.

### Fixed
- `dz_mbp_orphan_snapshot_levels_total` counted every level of a snapshot rotation the book
  **deliberately declined**, not just genuinely unroutable ones. A book that is `Ready` and already
  past a rotation's `Last Instrument Seq` refuses it by design, but refusing opened no route, so its
  levels fell through the same branch as a lost `SnapshotBegin`. Publishers rotate snapshots
  continuously, so once the books sync this is the steady state: measured against the live Kalshi
  perps groups, it was ~415 levels/s — 100% of the feed's snapshot-level rate — which buried the
  anomaly the counter exists to surface. A declined rotation now holds the route with an `accepted:
  false` marker (so its levels stay attributable and out of a neighbouring instrument's book) and is
  counted by the new `dz_mbp_declined_rotation_levels_total`, leaving the orphan counter to mean what
  its name says. With the noise removed, the live feed shows a genuine residual of ~2.6% of snapshot
  levels arriving with no `SnapshotBegin` — independently reproduced by `marketbyprice-parser` on the
  same groups, with zero host-side UDP or socket errors, so it is upstream loss or reordering rather
  than a receive-side defect.
- Five Hyperliquid publishers that had been live on `tiredsolid` since mid-June were missing from
  the feed registry, so the bridge bound 6 of 11 port blocks and ingested roughly a third of the
  group's datagrams — including none of the three highest-volume Top-of-Book blocks or the
  highest-volume Market-by-Order one. The registry had been sourced from the publisher deployment
  inventory, which covers only a subset of the hosts on the group; the authoritative list is the
  feed-capture recorder inventory. Adds TOB 9011/9501/9701/9801/9901 and their Market-by-Order
  peers, and pins the exact base-port set in a test so a future omission fails the build. **This
  roughly doubles ingest cost: 23 receivers over 57 sockets, ~456 MiB of requested `SO_RCVBUF` at
  the default `--recv-buf` — see the sizing note in `docs/input-sources.md`.** (#93)
- The idle-rejoin interval now escalates (30s doubling to a 5-minute cap) when a rejoin produces no
  market data, instead of rebinding the whole port block and logging a warn+info pair every 30s
  forever. A permanently-silent block — a retired publisher, or a registry row whose endpoint never
  went live — settles at ~12 rejoins/hour. Detection is unchanged: the socket stays bound, so a
  returning publisher is picked up on its first datagram, and the first `status: down` still fires
  at 30s. The interval resets only on market data arriving, never on a successful bind. (#93)

### Changed
- Trade-tape ownership is now a **runtime** decision instead of the static `Feed.emit_trades` flag. A venue's feeds can ride separate multicast groups with separate subscription codes, so a host may hold one and not the other and still needs a tape on the wire; both rows now claim trades and the reconciler ranks the running receivers (top of book over market-by-price) and flips an `AtomicBool` each processor reads per print. Ownership therefore moves **without respawning** the receiver that keeps it — a respawn would drop a healthy publisher's books and reference data every time a peer feed's subscription changed. `emit_trades` survives as the static capability claim, pinned against the ranking by a new agreement test in place of `at_most_one_trade_emitting_row_per_venue`. Within the owning row, a **per-venue tape leader** gates `Sticky` venues one level down: those paths share no trade-id space (one may stamp the `trade_id == 0` sentinel while its peer stamps a real venue id, a pair neither the sentinel latch nor the dedup window collapses), so the gate is id-independent: first path to print leads, a path the authority tracks displaces one it does not, the book-elected path takes over once per election, and a silent incumbent yields after 5s so a dead trade feed never mutes the tape. Row ownership is likewise ordered liveness before rank, so a subscribed-but-dead row cannot hold the tape while its peer decodes prints and drops them. Together they preserve the invariant the sentinel bypass rests on: **at most one tape emitter per venue at any moment.** `dz_tape_owner_changes_total`, `dz_tape_path_transfers_total` and `dz_tape_path_dropped_total` report the moves and the drops. Every venue live today is `Coordinated`, so the path gate changes nothing currently running. (#106)

### Added
- The two Kalshi perps feed rows: `edge-kalshi-perps-tob` top of book on `233.84.178.3:7576/7577` and `edge-kalshi-perps-mbp` market-by-price on `233.84.178.4:31000/41000/51000`, both claiming the tape and both `ArbitrationMode::Sticky`, one publisher block each (the two paths share a block and are told apart by source IP address). Both groups are live and activated, so a host subscribed to either code begins ingesting on upgrade. A `code` that does not match its live group fails silently — no warning, no failed bind, just a permanently-zero `dz_receiver_up` — so both rows are pinned against the deployment by a test. The group codes are transcribed verbatim from what the DoubleZero ledger registers today; they are scheduled to be re-registered under new names, and the rows must be updated in the same change that lands the ledger rename, never before it. (#106)
- The incremental `book` product is arbitrated by the single-path authority gate instead of passing through the arbiter undeduped: two paths' per-instrument delta series are unrelated by construction, so publishing both on one feed corrupts a consumer's book while every sequence check the producer ran still passes. It is gated in **both** arbitration modes on purpose — a `source_ts` tick can hold several deltas, so the quote floor's per-tick latch would interleave paths inside one logical event — and there is no mode branch. A change of serving path (margin, silence, or the per-market health override) makes that market's next broadcast a re-baseline, a `clear` plus the new path's complete current level set, emitted lazily on that path's next *completed* logical event rather than as a venue-wide burst of clears; that is why the gate accumulates every eligible path's book and not just the serving one. A re-baseline the gate cannot honestly complete — a path that joined partway through holds only the levels that have moved since — degrades to a bare `clear` rather than claiming completeness, and the WS replay skips those markets for the same reason. Also wires the cross-path trade matcher, the only producer of the matched-lead samples the speed re-election consumes (`--arb-match-window-secs`, `dz_path_unmatched_trades_total`); it races **edge paths the authority already tracks** and nothing else, so the public backstop cannot win authority over a product it never publishes. Open question the matcher inherits: its key is the normalized `(venue, symbol, price, size, aggressor)`, and a wire `symbol` is a truncated 16-byte field, so on a sharded feed two colliding-symbol instruments can mis-pair systematically rather than merely losing a sample — `NormalizedTrade` carries no `instrument_id` to key on instead. Replays each market's accumulated book to a connecting WS client, and re-baselines a client that fell behind (an incremental product does not self-heal on the next message the way `quote`/`depth` do). Nothing exercises it in a running process yet: `MbpProcessor` emits `book` but no `FEEDS` row selects that kind, so behaviour is unchanged. (#105)
- `MbpProcessor` and the `FeedKind::MarketByPrice` receiver path (mktdata + refdata + snapshot ports), turning decoded market-by-price datagrams into `PriceBook` state and the incremental `book` product. One book per `(publisher, channel, instrument)` — two paths mirror one feed on unrelated per-instrument delta sequences and one group can be sharded across channels, so nothing coarser identifies a book. Snapshot levels route by the open group per channel rather than by `snapshot_id` (monotonic per instrument, so two instruments routinely share a value), `EndOfSession` and a `Reset Count` change are scoped to the emitting path and channel, and a cross-instrument delta-buffer budget drops the largest instrument's buffer rather than the process when a cold start floods it. Seven `dz_mbp_*` counters cover resets, buffer and level overflows, orphaned snapshot levels, duplicate deltas, crossed books and publisher action-vs-quantity divergence — see `docs/metrics.md`, and `docs/input-sources.md` for the per-receiver-task memory caps. No `FEEDS` row selects the kind, so no running process behaves differently. (#104)
- Single-path arbitration for venues whose two redundant publishers stamp no comparable clock (`ingest::authority`, `ingest::path_race`). Exactly one path is authoritative and its feed is published verbatim. **Speed and silence are judged per path, venue-wide** — latency is a property of a path, so every sample from a source IP address counts toward it whatever market carried it — while **health is the one per-market rule**, overriding the elected path for a single market whose book is gapped and reverting when it recovers. Which path is faster comes from `path_race`, a cross-path trade matcher keyed on content with a FIFO per signature (so identical repeats pair in order) that measures the two copies' arrival gap on our own receive clock; the venue's own timestamps are deliberately unused, because a publisher substitutes its own clock when the venue supplies none and a path with no venue timestamp would look fastest by construction. Transfers need a median margin, a win rate and a sample floor to all hold (`--arb-*`). Nothing emits or consumes it yet — no processor wires a caller — so no running process behaves differently. (#98)
- The incremental `book` message (PROTOCOL.md, still v1 — `book` is additive and `depth` is now marked deprecated-and-removed-in-v2): a batch of absolute price-level changes for one instrument, keyed on `(venue, channel, instrument_id)`. A re-baseline is structurally a batch led by a `clear` action rather than a separate type or a boolean, because the reference consumer's book dispatcher branches on the action alone and would silently ignore a snapshot flag; `last` is mandatory on the final batch, including a lone clear, or a buffering consumer wedges. Ships with `BookAccumulator`, the replay state a connecting client is bootstrapped from — an incremental product's last batch means nothing to a client holding no book, so the bridge accumulates and materializes a clear plus the full level set on demand. Nothing emits `book` yet: no processor and no feed row, so no running process behaves differently. (#99)
- WebSocket subscription filters gain a `channel` dimension (the publisher's channel id) and a message-`type` dimension, so a consumer can take `book` without `quote`, or one channel's books without the rest. A message that carries no channel is excluded by an explicit `channel` filter — except `instrument`, since a client that cannot see a definition cannot scale the book it subscribed to. Both match paths (symbol-bearing and venue-level `status`) now route through the one `SubFilter::matches`, so a future dimension cannot silently exempt half the feed. Replay is also scoped: state is replayed on connect as before, and again on each `subscribe` for the filter just added, instead of only ever replaying every market at connect time. (#99)
- Each `Feed` now declares an `ArbitrationMode` (`Coordinated`/`Sticky`), carried into the arbiter as a per-venue map. Behaviour-neutral: every existing venue is `Coordinated` — today's latch-to-leader staleness floor — and an unregistered venue defaults to it. The seam exists for venues whose redundant publishers stamp no comparable venue clock, which cannot be arbitrated by a per-tick floor. (#94)
- `ingest::codec_mbp` — pure decoder for the Market-by-Price feed (datagram magic `0x4442`): the datagram
  walk, the five message types inherited from the byte-validated Top-of-Book layout, the three
  price-keyed payloads this feed defines (`LevelUpdate`, `BookClear`, `SnapshotLevel`), and the four
  it shares byte-for-byte with Market-by-Order (`Snapshot{Begin,End}`, `BatchBoundary`,
  `InstrumentReset`). Nothing ingests it yet — no `FEEDS` row, no processor. Two rules make it
  stricter than the sibling codecs, and they depend on each other: a datagram declaring an
  unimplemented schema version is rejected whole, and within v1 a body length must equal the type's
  declared size exactly. `SnapshotBegin` is a prefix-superset of Market-by-Order's, so a lenient
  decode would read `depth_bound` from whatever follows the body — and the version gate is what
  keeps the length rule from silently rejecting a v2 datagram whose bodies legally grew. Offsets are
  validated field-for-field against the Go reference decoder and against two committed real captures
  of the live publisher — a sharded multi-channel set and a dense single-channel set. Four message
  types appear in neither capture and stay offset-test-only; `tests/fixtures/PROVENANCE.md` records
  that and the publisher deviations the captures contain. (#95)
- `pcap2datagrams --protocol mbp`, so a Market-by-Price capture converts to fixtures the moment a host
  with tunnel access can take one. `--combined-with` is not implemented for it. (#95)
- `PriceBook` (`src/ingest/pricebook.rs`): the price-keyed L2 book and its snapshot+delta recovery
  state machine for the market-by-price feed — a sibling of the order-keyed `book.rs`, since the
  wire already carries absolute per-level quantities and has nothing to aggregate. Deltas apply only
  in unbroken per-instrument sequence, a gap buffers until a snapshot re-anchors, and buffered
  deltas past the snapshot's `anchor_seq` replay afterwards. Both the buffer and the level map are
  capped, so an unauthenticated forged feed cannot grow them without limit. Internal only — no
  codec, feed row or wire change yet, so no observable behaviour differs. (#96)
- Multi-publisher feeds: a `Feed` now lists N `FeedPublisher` port blocks and the reconciler runs
  one receiver per `(venue, protocol, publisher)`. All eleven live Hyperliquid publishers are
  ingested (previously only the 9201 block), so the arbiter's cross-publisher race, lead-time
  histograms and win-rate counters finally have a field of more than one. Publishers that share a
  single port block still work unchanged. (#88, #93)
- `--publisher-port <port>` (`DZ_PUBLISHER_PORTS`) narrows the publisher set per feed by **base
  port** (the market-data port of a publisher's block) — each publisher is a full receiver, and for
  Market-by-Order a full independent book, so an eleven-publisher venue is ~11x the ingest cost of
  one. Base ports are unique within a feed but not across feeds; pair with `--feed` to scope to one
  venue. (#88)
- `dz_receiver_up{venue,kind,publisher}` — per-publisher receiver health, where the `publisher`
  label value is the base port. (#88)

### Changed
- The wire `instrument` message carries the `(channel, instrument_id)` identity pair, so a consumer joins a `book` to its definition on the identity rather than on the colliding `symbol`. It is therefore now **channel-filterable** like every other channel-bearing message: the carve-out that sent every definition to a `{"channel":N}` client existed only because the message had no channel, and replay passes each definition's own channel so a channel-scoped client's bootstrap keeps its definitions. `status` remains the one venue-level carve-out. (#104)
- `dz_datagrams_received_total`, `dz_datagram_bytes_total`, `dz_socket_errors_total` and
  `dz_idle_rejoin_total` gained `kind` and `publisher` labels. Aggregating queries are unaffected;
  exact-match selectors on the old label set now match one series per publisher. (#88)
- `dz_feed_up` / `dz_feed_stale_ms` and the wire `status` message are venue-level **aggregates**: a
  venue reads down only when every one of its quote-bearing publishers has gone silent. Previously
  any single receiver could declare its whole venue down — including a depth-only Market-by-Order
  receiver, which no longer participates in the venue's quote health at all. A quote receiver that
  *stops* keeps the venue honest rather than letting a depth-only peer satisfy the aggregate. (#88)
- Multicast decode-error warnings are rate-limited to one line per 30s per receiver, carrying the
  suppressed count. Several port blocks are inferred rather than confirmed on-wire, and one that
  turns out to carry another protocol's traffic would otherwise log per datagram. (#88)
- Duplicate instrument definitions from mirrored publishers are collapsed before broadcast
  (`dz_instruments_dropped_total`), so reference-data traffic no longer scales with publisher count.
  The collapse is a rate limit, not a latch: unchanged content is re-announced every 15s, so a
  client that lost an `instrument` to backpressure still recovers it. (#88)
- Ingesting N mirrors re-baselines two existing series without renaming them:
  `dz_quotes_dropped_total`/`dz_depth_dropped_total` rise to ≈`(N-1)/N` of all samples (the
  cross-publisher collapse, not loss), and `dz_quote_lead_ns{winner="edge",loser="edge"}` becomes
  the dominant series and measures inter-mirror skew. See `docs/metrics.md`. (#88)
- **HFT hot-path optimization** — the ingest→broadcast→WebSocket path now does far less per-message
  work, with no change to the wire JSON field names or values:
  - **Broadcast backbone carries `Arc<FeedMessage>`** (`src/ingest/arbiter.rs`, `src/main.rs`): a
    per-subscriber delivery is now a reference-count bump instead of a deep clone of the message's
    owned `String`/`Vec` fields.
  - **WebSocket output serializes each message once**, not once per client
    (`src/sinks/ws.rs`): a single serializer task renders the JSON and re-broadcasts a shared,
    ready-to-write frame (`Arc<PreparedFrame>`); each client task only filters and writes a cheap
    `Utf8Bytes` clone. With no clients connected the serializer skips the work entirely. As a
    consequence, **`ws_send_ts_ns` is now a single serialization instant shared by all consumers of a
    message** (documented in PROTOCOL.md) rather than a per-connection send time — the accepted
    trade-off that enables serializing once.
  - **Allocation-free steady-state quote/trade path** (`src/model.rs`, `src/ingest/processor.rs`,
    `src/ingest/codec*.rs`, `src/ingest/arbiter.rs`): the wire `venue`/`symbol` are now `Arc<str>`
    (venues interned via `model::venue_arc`, symbols carried as `Arc<str>` on instrument definitions),
    and `NormalizedTrade.aggressor_side` is now the `Side` enum instead of an owned `String`, so
    building and dedup-keying a quote/trade no longer allocates.
  - **Pre-resolved arbiter metrics** (`src/ingest/arbiter.rs`): the emit path increments cached
    per-venue Prometheus counter/histogram handles instead of doing a label-map lookup per message,
    and the quote future-skew guard reuses the quote's own arrival timestamp instead of sampling the
    wall clock again.
  - **Zero-allocation receive loop** (`src/ingest/receiver.rs`): `recv_any` races a feed's 1–3
    sockets with a biased `select!` over the fixed port set instead of allocating a
    `Vec<Box<dyn Future>>` per datagram.
  - **Trimmed dependencies** (`Cargo.toml`): narrowed `tokio` from `features = ["full"]` to the used
    set; `serde` gains the `rc` feature for `Arc<str>` (de)serialization.
  - **Review follow-ups**: `venue_arc` (`src/model.rs`) is now backed by an `RwLock` so the
    steady-state hot path takes only a shared read lock (the write lock fires once per venue at
    warmup, not per message); the serializer task's broadcast-lag now increments a distinct
    `dz_ws_serializer_lagged_total` metric (`src/metrics.rs`) instead of sharing the per-client
    `dz_ws_client_lagged_total`, so a global serializer stall is no longer hidden behind a
    single-slow-client signal; and the arbiter's `(winner, loser)` lead-histogram index formula is
    now pinned by a unit test.

### Fixed
- Reference-data state is now tracked per publisher (source IP address) rather than once per receiver,
  matching how sequence state is already keyed. `reset_count` is scoped to `(source_ip, group,
  port)`, so under a shared port block one publisher's restart previously cleared every publisher's
  instrument definitions — blanking the whole feed until the next reference-data burst, since all
  emission gates on a known definition. (#97)

### Added
- **Standalone `shred-proxy` binary** (new workspace member `shred-proxy/`): a lightweight service
  that joins the DoubleZero `edge-solana-*` shred multicast feeds, deduplicates, and forwards a
  single copy of each shred to a local UDP port — meant to run next to a validator without the full
  bridge. It reuses the bridge library's shred forwarder directly (`doublezero_edge_connect::shred`:
  receiver, dedup/sigverify, parser, multicast plumbing); the only new code is active-group
  detection via the kernel routing table (`ip route get`, instead of the `doublezero` CLI), the
  reconciler, and the CLI. Installs via a one-liner —
  `curl -fsSL https://get.doublezero.xyz/shred-proxy | bash` — which downloads a prebuilt static
  binary published by the new `release.shred-proxy.yml` workflow (tag `shred-proxy-v*`) and installs
  it as a systemd service. The repo is now a Cargo workspace; the bridge's Docker build is scoped to
  `-p doublezero-edge-connect` so the image is unchanged.
  - Review hardening: PR CI (`rust.yml`) now builds/lints/tests the whole workspace (`--workspace`),
    not just the root crate, so the member is actually compiled and tested on every PR. The
    installer self-elevates with `sudo` (so a plain `curl … | bash` works for a non-root user) and
    a re-run now `restart`s the running service onto the upgraded binary; `DZ_*` config is documented
    to be set after the pipe (on the `bash` invocation), and the unit/env/sysctl files are fetched
    from the resolved release tag rather than a moving `main`. The reconciler is fail-open: a
    transient `ip route get` failure keeps the current activation instead of tearing forwarding down
    (was fail-empty), and one long-lived signal listener avoids dropping a SIGTERM between polls. The
    release workflow now runs the tests before publishing, asserts the artifact is statically linked,
    and validates the (dispatch) tag is namespaced. The shipped `RUST_LOG` example no longer silences
    the forwarder's `doublezero_edge_connect` info logs. Additional hardening: the installer now
    errors (rather than silently skipping) when `SHA256SUMS` is missing unless
    `SHRED_PROXY_SKIP_CHECKSUM=1`; the systemd unit disables the start-rate limiter
    (`StartLimitIntervalSec=0`, `RestartSec=5`) so an unattended service never latches `failed`; and
    the binary bails at startup when `--iface` is an IP in detection mode (which would never match a
    routing-table interface name). Detection distinguishes a candidate the kernel has no route to (a
    clean `ip route get` non-zero exit → treated as inactive) from a genuine probe failure
    (spawn/decode error → keep current), so a routeless unsubscribed candidate on a host with no
    default route can't stall activation. Release publishes pin a dispatch-created tag to the built
    commit (`--target`), and the shipped env example documents `sigverify`/`DZ_RPC_URL`. The
    static-linkage assertion now also accepts `file`'s `static-pie linked` wording (a musl release
    build links as a PIE by default), so a genuinely static binary is no longer rejected at publish.
- **Per-tick win counters** `dz_quote_ticks_won_total{venue, publisher}` /
  `dz_depth_ticks_won_total{venue, publisher}` — the published win-rate primitive. Every
  `source_ts` tick counts exactly once, for the publisher class whose copy arrived first: a
  mirror's copy or the leader's later in-tick contents never re-count it, and a tick the public
  feed never delivers still counts for the edge (the walkover). `edge / sum` is the DZ win rate.
  The `dz_*_lead_ns` contest histograms are deliberately NOT a win rate — they sample only
  in-tick head-to-heads (at most one contest per tick, consumed by whichever follower arrives
  first, usually a mirror's sub-ms copy) and never count a loser that arrives after the floor
  advanced, so ratios built on them systematically understate the edge (docs/metrics.md
  "Published win rate" has the intended query). Quote `source_ts == 0` sentinels bypass the
  floor and count nothing; depth's `0` empty-anchor tick is real and counts.
- **Live install-and-connect QA for the published one-liner**: new
  `tests/qa/connect_e2e.sh` runs the CDN-published `curl | bash` installer exactly as a user would
  and asserts the client actually **installs** (bridge container up, `doublezerod ready`, no early
  exit) and **connects** (`doublezero status --json` reports the tunnel session `BGP Session Up`)
  on **testnet** and **mainnet**, then runs tiered **integrity** checks on the installed client:
  Tier 1 (deterministic — no panics in logs, container not crash-looping, `doublezero1` up,
  `status` fields populated, `doublezero latency` proves the tunnel carries traffic, the
  `/healthz`+`/metrics` endpoint serves via a relayed `METRICS_BIND`, the image matches the env, a
  token key is not on host disk); Tier 2 (opt-in `DZ_QA_EXPECT_FEED=1`, host must be subscribed to a
  feed — the reconciler activated the WS sink, **inner multicast is flowing**
  `dz_datagrams_received_total>0`/`dz_feed_up=1` which catches the silent decapsulated-multicast
  firewall drop the installer can only *warn* about, data admitted, and a stdlib WS client
  `tests/qa/ws_probe.py` reads a valid `instrument`+market-data frame off `ws://…:18081`); Tier 3
  (error-counter ceilings; opt-in shred forwarding); and Tier 0 harness self-integrity — every
  successful run verifies the host is left clean (no `dz-qa-*` container, no leaked `doublezero1`),
  and an opt-in negative self-test (`DZ_QA_NEGATIVE=1` with an unprovisioned secret) asserts the
  tunnel does **not** come up, proving A2 can tell a broken connection from a good one (no
  false-green). This closes the gap left by the hermetic bats suite
  (`tests/scripts/`, which stubs docker/network and only checks installer *logic*) and mirrors the
  `../doublezero` client QA pattern (`qa.devnet.yml`). Driven by a new
  `.github/workflows/qa.connect.yml` — `workflow_dispatch` (pick `both`/`testnet`/`mainnet-beta`) +
  an (opt-in, commented) schedule — on a **dedicated** self-hosted runner (`edge-connect-qa`
  label, declared in `.github/actionlint.yaml`); never a PR check. Because edge-connect runs
  `--network host`, its in-container `doublezerod` shares the host's `doublezero1`/access-pass with
  the `../doublezero` client QA, so the harness guards isolation: a host-level `flock`
  (`/var/lock/dz-qa.lock`, the only cross-repo mutex), a `concurrency` group, and a preflight that
  **skips cleanly** (no clobber) if a `doublezero-qaagent` is running, but otherwise **reclaims** the
  host — `doublezero disconnect`-ing any leftover connection (leftover `dz-qa-*` container or a
  host-installed CLI; orphaned interface deleted as a last resort) so the install starts clean.
  Always tears down on exit — `doublezero disconnect`, then removes the container **and the pulled
  image** (`DZ_QA_REMOVE_IMAGE=0` to keep it) — leaving the server ready for the next run; uses a
  QA-only container name (`dz-qa-<env>`) and ports (`:18081`/`:19090`). WS-serving-quotes is intentionally out of scope
  (subscription-gated, non-deterministic on a fresh host). See `tests/qa/README.md`.
- **Event-driven image rebuilds on doublezero base publish**: new
  `.github/workflows/release.docker.edge-connect.dispatch.yml` listens for a
  `repository_dispatch` (`doublezero-base-published`) from the upstream `malbeclabs/doublezero`
  repo and rebuilds the affected variant (moving + `:sha-` tags) within a minute, instead of
  waiting for the daily digest poll. Previously edge-connect only reacted to a new base image via
  `release.docker.edge-connect.poll.yml` (cron `23 5 * * *`), so a released base could lag up to
  24h — and only if the upstream base moving tag had actually moved. The poll is kept unchanged as
  a safety net. (Requires the upstream repo to fire the dispatch after publishing the base; see
  its `release.docker.client.yml`.) The dispatch's `client_payload` is passed through `env:` vars
  rather than inline `${{ }}` interpolation in the validate step, so a crafted payload can't break
  out of the shell quoting (defense-in-depth; the dispatch is already authenticated). A
  `concurrency` group (`edge-connect-publish-<env>`, `cancel-in-progress: false`) serializes
  rebuilds of the same variant so two dispatches can't push the same moving tag concurrently and
  invert ordering; the `::warning::` on an unrecognized env is kept static with the raw payload
  value logged on a separate plain line (so an embedded newline can't spoof a workflow command).
- **Depth-floor session-reset escape hatch** (#66): the MBO processor now clears the arbiter's
  latched depth floor on `EndOfSession` (whole venue) and `InstrumentReset` (that symbol), so a
  venue that restarts its event clock below the latched high-water no longer wedges depth
  permanently. `EndOfSession` is treated as a feed-level boundary: **every** publisher's book is
  dropped to `Recovering` (sequences, buffered deltas and the event clock all discarded), so a
  mirror publisher's old-session tail — or a boundary-loss resync stamping pre-session time —
  can't re-latch the floor at the old high-water and undo the clear. `InstrumentReset` likewise
  drops the resetting book's event clock, scopes its clear by the symbol the depth was actually
  emitted under (immune to an id→symbol remap across manifest eras), and falls back to a
  venue-wide floor clear when neither that nor a current definition resolves. Both resets also
  purge the matching WS-replay `depth` entries, so a client connecting across the boundary is
  never replayed the ended session's final book — including a delisted instrument's phantom book,
  which nothing else would ever remove. Cleared entries are counted in
  `dz_depth_floor_resets_total{venue, reason}`. Note for consumers: the first `depth`
  after a reset/resync may carry the `source_ts_ns = 0` sentinel (per PROTOCOL.md, fall back to
  `kernel_rx_ts_ns`).
- **Subscription-driven feed activation** — the bridge now activates only the feeds this host is
  actually subscribed to, and adds/removes them at runtime as subscriptions change:
  - A single detector (`src/ingest/subscriptions.rs`) reads the host's subscriptions from
    `doublezero status --json` (`multicast_groups`, the `S:<code>` entries — the authoritative
    per-host view, unlike the network-wide `multicast group list`), resolving shred-group IPs via
    `multicast group list` (`src/shred/discovery.rs::parse_group_code_ips`). Each market-data feed
    now carries its group `code` (`src/ingest/feeds.rs`: `tiredsolid` = Hyperliquid, `scottsdale` =
    Phoenix).
  - A periodic reconciler (`src/ingest/reconcile.rs`) polls every `--subscription-refresh-secs`
    (`DZ_SUBSCRIPTION_REFRESH_SECS`, default 30) and diffs desired-vs-running, spawning/aborting
    market-data receivers, the WebSocket sink, and the shred forwarder. The **WebSocket sink comes
    up only when ≥1 market-data feed is subscribed** (so a shreds-only host serves no WS and can't
    collide with an existing `:8081` service); shred sources come from the subscribed
    `edge-solana-*` groups.
  - **Default-on with fail-open**: with no `doublezero` CLI (running from source) gating falls open
    to the static always-on set; a transient CLI failure keeps the current activations rather than
    flapping. `--subscription-gating-disable` (`DZ_SUBSCRIPTION_GATING_DISABLE`) forces the static
    model. A single feed dying no longer exits the process — the reconciler respawns it.
- Cross-transport de-duplication **win metrics**, surfacing how the edge feed beats the
  original/public sources in both quantity and latency at each de-dup contest:
  - Quotes/trades (`src/ingest/arbiter.rs`): the staleness floor and windowed dedup now report
    the first cross-publisher follower of a `source_ts` tick / `trade_id` as a contest, recording
    `dz_quote_lead_ns` and `dz_trade_lead_ns` histograms (labelled by `winner` **and** `loser`,
    each `edge`/`public`; `_count` is the head-to-head win count, the buckets are the lead margin)
    plus `dz_trades_admitted_total` (the trade-side mirror of `dz_quotes_admitted_total`). The
    `loser` label keeps an edge-vs-edge mirror race (`{winner="edge",loser="edge"}`) out of the
    headline edge-vs-public margin (`{winner="edge",loser="public"}`) in multi-mirror deployments.
  - Shreds (`src/shred/`): each datagram now carries its source multicast group and a monotonic
    arrival timestamp, and the dedup window records the winning group, so a duplicate from a
    *different* group emits `dz_shred_wins_total{winner}` and `dz_shred_lead_ns{winner}` (how far
    the group that delivered first led by). A same-group retransmit stays a plain drop.
  - Recording is always on (only the `/metrics` exposer stays gated by `--metrics-bind`); lead
    times are clamped non-negative.
- Phoenix public-API trade input (`ingest::phoenix_input`), an off-by-default backstop for the edge
  Phoenix multicast TRADE feed (#53). It subscribes Phoenix's public `trades` channel per market,
  emits `NormalizedTrade`s through the shared arbiter as `Transport::PublicWs` (deduped on
  `trade_id` = the public `tradeSequenceNumber`), and is enabled with `--phoenix-ws-input-markets`
  (`PHOENIX_WS_INPUT_MARKETS`, bare tickers e.g. `SOL,BTC`) / `--phoenix-ws-input-url`. Trades only —
  no quote backstop (the edge BBO is spline-blended; Phoenix's public book is resting-only). Validated
  against a live edge+public capture (2026-06-30): Phoenix uses the same bare symbol on both feeds
  (edge `instrument_id == public assetId`) and `trade_id == tradeSequenceNumber` on shared fills. No
  `FEEDS` row depends on it.
- Behavioral regression tests for the `scripts/connect*.sh` installers (`tests/scripts/`, bats-core),
  run in CI by a new `shell-tests` workflow. The suite drives the **byte-identical shipped scripts**
  end-to-end through a stub-first `PATH` (fake `docker`/`sudo`/`ss`/`curl`/...) and asserts on what
  each installer tried to do — no source guard or refactor added to the files served over the CDN. It
  iterates all three installers (so per-script drift is caught) and pins the #70 fix: with the WS port
  free the installer must survive preflight and reach `docker run` (the pre-#70 code aborted here under
  `set -e`); with the port busy, preflight must actually detect the conflict (warn) and, non-interactively,
  continue to `docker run` anyway.
- **Multi-publisher dedup for Market-by-Order `depth`** (#28, the MBO half of #3 — TOB shipped
  earlier). `MboProcessor` now reconstructs an **independent L3 book per `(publisher, instrument)`**
  (keyed on the datagram source IP address), since two publishers' instance-scoped per-instrument delta
  sequences collide and cannot be merged into one book; `SnapshotOrder` (which carries only a
  `snapshot_id`, no instrument id) routes only to the originating publisher's building book. The
  resulting redundant `depth` is collapsed at the shared `Arbiter` by a **latch-to-leader staleness
  floor** keyed on `(venue, symbol)` with a content-inclusive `DepthId` (top-N levels at canonical
  `10^-8` fixed-point) — the same primitive as the quote floor, **but with no `source_ts == 0`
  bypass**: the two identical synced-but-empty book anchors two publishers emit at `source_ts == 0`
  deliberately collapse to one. The WS-replay depth map is written by the arbiter on the admit
  decision (the leader's broadcast book), not pre-floor. New metrics
  `dz_depth_admitted_total{venue,publisher}` (who is winning the book race), `dz_depth_dropped_total`,
  `dz_depth_future_rejected_total`, plus — mirroring the cross-transport win metrics (#60) — the
  head-to-head lead-time histogram `dz_depth_lead_ns{venue,winner,loser}` (how far the leading
  publisher's book beat the follower's at a contested `source_ts` tick). Fixture-backed two-publisher MBO depth test over
  `mbo_btc_dual.combined.bin` (falsifiable: bypassing the floor re-emits the duplicate empty anchor).
- Installer one-liner (`scripts/connect*.sh`) now runs a **pre-flight access-pass check before
  installing anything**. Right after reading the access secret — and before installing Docker,
  pulling the image, or touching the host network — it verifies onchain that the configured identity
  has an access pass bound to this host's public IP **or** to `0.0.0.0` (the any-IP wildcard), and
  aborts with a clear, non-technical message — directing the operator to contact DoubleZero to
  arrange access, and printing the identity + public IP to share with support — if not. The check
  is pure host-side (no Docker, no CLI): it derives the identity from the
  DZ_-token/keypair, computes the access-pass PDA, and reads it over the DoubleZero ledger's public
  JSON-RPC via an embedded `python3` helper. It **degrades to a warning** (and continues, letting
  `doublezero connect` be the fallback) when the host's public IP can't be determined, the ledger
  RPC is unreachable, or `python3` is absent. New installer env vars: `DZ_CLIENT_IP` (override the
  detected public IP) and `DZ_LEDGER_RPC_URL` (override the ledger RPC).
- Shred forwarder opt-out kill switch, `--shred-forward-disable` (`DZ_SHRED_DISABLE`), **default
  off** so existing behaviour is unchanged. The forwarder is otherwise activate-on-discovery — it
  runs whenever `doublezero multicast group list` reports an `edge-solana-*` group, which a mainnet
  access pass always makes discoverable, and there was previously no way to turn it off short of
  abusing `--shred-code-prefix` to match nothing. A deployment with no consumer on the forward
  target (`127.0.0.1:20000` by default) thus silently burned CPU forwarding the full shred firehose
  into a dead port. When set, the flag forces the forwarder off regardless of discovery and skips
  the discovery shell-out to the `doublezero` CLI entirely. The activation decision is now a single
  unit-tested contract, `shred::decide_activation(disabled, source_count) -> ShredActivation`
  (`Disabled`/`NoSources`/`Run`), that `main` matches on to drive both the spawn and its
  operator-facing log line. Dockerfile one-liner examples document the opt-out.
- **Prometheus metrics endpoint** (`--metrics-bind` / `METRICS_BIND`, **off by default**). When a
  bind address is given (e.g. `127.0.0.1:9090`) the bridge serves the Prometheus text format at
  `GET /metrics` (plus a `GET /` / `GET /healthz` liveness probe) over a hand-rolled minimal HTTP
  handler — no HTTP framework, no TLS (terminate at a reverse proxy if exposed). Metrics are
  recorded regardless of whether the endpoint is enabled. Coverage spans the whole pipeline:
  ingest reception (`dz_datagrams_received_total`, `dz_datagram_bytes_total`,
  `dz_socket_errors_total`, `dz_idle_rejoin_total`, `dz_feed_up`, `dz_feed_stale_ms`,
  `dz_seq_events_total`), the arbiter emit stage (`dz_emit_total`, `dz_quotes_dropped_total`,
  `dz_trades_dropped_total`, `dz_quotes_future_rejected_total`, `dz_quotes_no_source_ts_total`),
  `dz_quotes_admitted_total` (attributing each admitted quote to its winning `publisher`,
  `edge`/`public` — the direct signal of the public backstop filling an edge gap)), the WebSocket
  sink (`dz_ws_clients`, `dz_ws_connections_total`, `dz_ws_messages_sent_total`,
  `dz_ws_bytes_sent_total`, `dz_ws_client_lagged_total`, `dz_ws_inbound_total`,
  `dz_ws_rate_limited_total`, `dz_ws_idle_timeout_total`), the public WS input
  (`dz_ws_input_up`, `dz_ws_input_reconnects_total`, `dz_ws_input_decode_errors_total`,
  `dz_ws_input_messages_total`), and the shred forwarder (`dz_shred_*` —
  datagrams and bytes received per group, processed/parsed/unparsed/forwarded/dropped, verify-ok,
  no-leader, dedup tracked slots, per-destination sends and bytes sent), plus the standard Linux
  process metrics. Both the ingest and client-output paths expose message **and** byte counters
  (UDP and WebSocket). The feed-health gauges (`dz_feed_up`/`dz_feed_stale_ms`) are initialized to
  their healthy state at startup, so a feed that never goes down still exposes a `dz_feed_up{venue}`
  series for `dz_feed_up == 0` alerting. The `/metrics` HTTP server is GET-only with per-connection
  read/write timeouts and a concurrency cap. Labels are bounded (`venue`/`group`/`dest`/`publisher`
  and small fixed enums; no per-symbol labels).
- Two-publisher **Market-by-Order** depth-dedup golden `tests/fixtures/mbo_btc_dual.combined.bin` plus
  the tooling to mint it. `examples/pcap2datagrams.rs` `--combined-with` now supports `--protocol mbo`
  (three port roles — refdata/snapshot/mktdata — vs TOB's two, with per-publisher `SnapshotOrder`
  routing); it keeps refdata across the whole scan while windowing snapshot+deltas to `[--from,--to]`
  (so the slow-round-robin instrument definition still resolves precision), reports a window-coherence
  summary, and adds `--empty-anchor`, which synthesizes a per-publisher empty-book snapshot anchor
  (real per-instrument snapshots ride a ~30 s, per-publisher-phased round-robin and can't be captured
  coherently in a small window — see `tests/fixtures/PROVENANCE.md`).
- Shred forwarder deduplication is now selected by a single mode flag, `--shred-dedup-mode`
  (`DZ_SHRED_DEDUP_MODE`), and **defaults to dedup-only** — the forwarder now forwards exactly one
  copy of each shred out of the box, collapsing the multicast-overlap duplicates DoubleZero delivers
  across its several `edge-solana-*` groups (previously the default forwarded every copy). The three
  modes are `dedup` (default; `(slot, index, type)` dedup, **no** signature verification or RPC),
  `sigverify` (dedup + ed25519 leader-signature check, requires `--shred-rpc-url`), and `none`
  (forward every datagram). The mode is the only method selector: an RPC URL set in a non-sigverify
  mode is ignored (logged), never auto-promoting to sigverify. Replaces the boolean `--shred-dedup`
  (`DZ_SHRED_DEDUP`) flag added earlier in this unreleased cycle. `dedup`/`sigverify` share the same
  bounded `DedupWindow` (`--shred-dedup-window-slots`). ⚠️ Dedup still depends on the unvalidated
  agave shred offsets, so a misparse could over- or under-deduplicate — confirm against a captured
  datagram before relying on it. The `curl … | bash` installer scripts (`scripts/connect*.sh`) now
  relay the `DZ_SHRED_*` env vars into the container, so the shred forwarder can be tuned from the
  one-liner (e.g. `DZ_SHRED_DEDUP_MODE=sigverify DZ_SHRED_RPC_URL=… curl … | bash`).
- Explicit duplicate-packet de-duplication tests across all three dedup paths. Decoded-message unit
  tests in `arbiter.rs` (an identical quote from the same publisher, the same BBO mirrored by two
  multicast publishers, and an identical trade all collapse to one emission); raw-packet replay
  tests in `tests/dedup.rs` that deliver every mktdata datagram twice — byte-for-byte and from a
  second publisher IP — and assert the emitted quote/trade set is unchanged; and a shred-level
  `same_datagram_twice_forwards_once` proving the second copy is dropped without re-verifying.
- Real two-sided Market-by-Order E2E fixture (#5): `mbo_{refdata,snapshot,mktdata}.bin` are now a
  live TYO recorder capture (publisher 148.51.123.3, BTC) of a complete 44,598-order snapshot
  (28,345 bids + 16,253 asks) plus contiguous post-anchor deltas, replacing the hand-crafted
  empty-anchor anchor from PR #2. `mbo_single_publisher_depth_contract` now asserts an active,
  unconditional two-sided crossed-book check (`best_bid < best_ask`). The `pcap2datagrams` example
  gained `--mbo-minimal` (with `--mbo-max-deltas`) to extract this minimal fixture in one command:
  the first complete snapshot group + capped post-anchor deltas + a minimal refdata. See
  `tests/fixtures/PROVENANCE.md`.
- Shred forwarder sigverify + dedup (#25): when `--shred-rpc-url` (`DZ_SHRED_RPC_URL`) is
  set, the forwarder forwards exactly **one valid copy** of each shred. A bounded,
  prefer-valid dedup window keyed by `(slot, index, type)` (`--shred-dedup-window-slots`,
  default `512`) drops duplicates of an already-forwarded copy without a signature check;
  the first copy of a key is ed25519-verified against its slot leader (fetched per epoch
  via `getLeaderSchedule`/`getEpochInfo`) over the legacy payload or recomputed merkle
  root; an invalid copy is dropped but leaves the key open so a later valid copy can still
  win. A slot whose leader isn't known yet fails open (forwarded, not deduped). Without
  `--shred-rpc-url`, behaviour is unchanged (forward every datagram). New deps:
  `ed25519-dalek`, `sha2`, `bs58`, `reqwest` (rustls). ⚠️ The shred/merkle byte offsets are
  transcribed from the agave layout and are **not** validated against a live `edge-solana-*`
  hexdump (same status as the repo's unvalidated sibling codecs); the forwarder logs a
  one-time warning and a periodic verify tally so a misparse is visible.
- Shred forwarder (`src/shred/`): joins the DoubleZero `edge-solana-*` shred multicast
  feeds, combines them, and fans each datagram out to one or more local UDP destinations
  (no dedup / no signature verification yet). Sources are discovered via `doublezero
  multicast group list` (prefix-matched, default `edge-solana-`) or overridden with
  repeatable `--shred-source GROUP:PORT`. Activates on discovery; configured with
  `--shred-code-prefix`, `--shred-port` (default `7733`), `--shred-forward` (default
  `127.0.0.1:20000`), reusing `--iface`/`--recv-buf`. Reuses the `ingest::receiver` socket
  plumbing (`bind_multicast`, `wait_for_interface_ip`) — now `pub` (#24).
  Discovery deserializes `doublezero multicast group list --json-compact` (the machine-readable
  contract) instead of scraping the human table, and filters on `status == activated`. The
  forwarder uses one `connect`ed send socket per destination so a down destination's async ICMP
  error can't drop a datagram bound for a healthy one. A shred-side failure is logged and
  isolated — it never takes the market-data bridge down. Datagrams that fill the recv buffer
  (likely truncated, no `MSG_TRUNC`) are dropped rather than forwarded corrupt (#24).
- Hyperliquid **public** WebSocket input (`src/ingest/ws_input.rs`), a second ingest transport
  that backstops the DZ Edge multicast feed (#8). It connects to `wss://api.hyperliquid.xyz/ws` over
  TLS, subscribes `bbo` + `trades` per configured coin on one connection, decodes the HL JSON into the
  same `FeedMessage`s the multicast pipeline produces, and emits them through the shared arbiter as a
  distinct `Transport::PublicWs`. Because it shares the per-`(venue, symbol)` latch-to-leader floor with
  the edge feed, the backstop falls out with **no health check**: the edge wins every tick in steady
  state (the public copy loses the race and is dropped as a no-op), and when the edge gaps the public
  copy is the first to cross the floor and fills in. The public block time (ms) is scaled to ns so both
  sources share the same canonical `source_ts`; trades dedup on `tid` (the edge feed's `trade_id`).
  **Off by default**, enabled with a non-empty `--ws-input-coins` (env `WS_INPUT_COINS`);
  `--ws-input-url` (env `WS_INPUT_URL`) overrides the endpoint. Failure-isolated (its own task with
  reconnect + exponential backoff; decode/socket errors are logged and swallowed), and each public
  quote/trade is gated on its `(venue, symbol)` instrument being known (precision before price). A mock
  HL WS input harness drives two new E2E cases (edge-leads-in-steady-state, edge-gap→public-fills-in).
  The input adds no new WebSocket output fields of its own; it populates the same `bid_n`/`ask_n`
  (from the public `bbo` level's `n`) the edge feed serves.
  - Reconnect backoff resets to the floor only after a session stays up past a minimum duration, so a
    connect-then-immediate-drop loop keeps escalating instead of hammering the public endpoint.
  - Shared mutexes (`InstrumentSnapshot`/`DepthSnapshot`/arbiter) lock via a poison-recovering helper
    (`model::lock`), so an unrelated panic in one ingest task can't cascade into the others.
- Cross-transport quote identity is the canonical `bbo_hash` (`StableBBOHash`): bid/ask price + size at
  the `10^-8` scale plus `bid_n`/`ask_n`. Computing it at a fixed scale (not raw `f64` bits) collapses
  the edge's `raw * 10^exp` and the public feed's parsed float for the same economic price onto one
  identity, so a cross-transport copy dedups. The arbiter also drops a quote whose `source_ts` is
  implausibly far in the future before it can advance the shared floor — one bad/hostile public
  timestamp would otherwise latch the floor ahead and drop every real edge quote as stale until restart.
- Real Hyperliquid Market-by-Order (MBO) feed ingestion: a confirmed `FEEDS` row
  (`233.84.178.15`, ports `10201`/`10202`/`10203`, depth-only) re-served as full-state
  `depth`. `--feed <venue>` now selects every protocol feed for that venue.
- Per-feed `emit_trades` flag so a venue carried by both Top-of-Book and Market-by-Order
  does not double-emit `trade` messages (Top-of-Book owns trades; MBO is depth-only).
- End-to-end test suite that drives the release binary over loopback multicast and asserts
  the WebSocket output contract, with deduplication-oracle assertions for future work.
- `examples/pcap2datagrams.rs` dev tool: converts a multicast pcap into the test harness's
  datagram-log fixtures, demultiplexing one publisher by source IP address and filtering by protocol
  (Top-of-Book/Market-by-Order) and symbol. Decoding each datagram through the real codecs
  doubles as live-feed validation of the codec byte offsets.
- Live two-publisher Top-of-Book BTC fixtures (`tests/fixtures/tob_btc_pub{A,B}.*`) for the
  upcoming multi-publisher deduplication work; provenance and regeneration in
  `tests/fixtures/PROVENANCE.md`.
- `pcap2datagrams --combined-with <ip>`: emits one capture-ordered, publisher-and-role-tagged feed
  of two publishers (`tob_btc_dual.combined.bin`), preserving the real interleaving the
  multi-publisher dedup must collapse.
- `pcap2datagrams --symbol` is now repeatable (and the combined report tallies kept quote messages
  per `(symbol, publisher)`), enabling a multi-symbol two-publisher fixture
  (`tob_multi_dual.combined.bin`: BTC busy / SOL medium / DOGE quiet) that exercises the dedup's
  per-`(venue, symbol)` independent windows.
- Multi-publisher Top-of-Book deduplication: when several independent publishers mirror one feed
  onto a multicast group, the bridge merges them into one clean feed. Datagrams are demultiplexed
  by source IP address (`DatagramCtx.publisher`); the datagram-sequence tracker is per-publisher so a slower
  publisher's datagrams aren't dropped before dedup. Quotes dedup on a per-`(venue, instrument)`
  `source_ts` latch-to-leader floor keyed on the **canonical BBO identity** (the components of the
  spec's `bbo_hash`: bid/ask price + size + the `bid_n`/`ask_n` source counts): within one `source_ts`
  tick (the venue stamps coarsely, so a tick holds a whole sub-sequence of real top-of-book changes)
  it emits only the *leader* — the first publisher to open the tick — and drops other publishers'
  samples at that `source_ts`. This is because arrival order across publishers is corrupted by
  per-publisher network delay (the `hl-bbo-feed-race` board shows inter-feed skew over 100 ms), so
  interleaving two transports inside one tick can serve a stale sample as the freshest — on a falling
  price, a slower publisher's older, higher sample landing last would read as a phantom uptick. The
  leader is re-selected each new tick, so the lowest-delay publisher for a given moment naturally wins.
  A strictly-older BBO (stale laggard) and the leader's exact `(source_ts, content)` repeats are
  dropped too, so the emitted `source_ts` is non-decreasing (not strictly increasing) per instrument
  and within a tick the series is one publisher's coherent, in-order subsequence. `source_ts == 0`
  (the "not available" sentinel) bypasses the floor (always forwarded, never latched) so a feed that
  stops stamping time can't wedge non-leaders, and the per-tick content set is capacity-bounded so a
  stalled `source_ts` can't grow it without limit. The dedup key is allocation-free on the hot path
  (`(&'static venue, instrument_id)`). Trades, being point-in-time events, dedup on a windowed
  `(venue, instrument, trade_id)` identity so every distinct print is kept. (Market-by-Order depth
  dedup is tracked separately.)
- Top-of-Book `quote` messages now carry `bid_n`/`ask_n` (the edge-feed-spec "Bid/Ask Source Count":
  orders/sources at the best bid/ask, `0` if unavailable). They were decoded-and-discarded before;
  now decoded, re-served on the WebSocket (additive, forward-compatible — see PROTOCOL.md), and part
  of the canonical BBO identity, so a count-only change at an unchanged price/size is a distinct quote.

### Changed
- Installer (`scripts/connect*.sh`) now detects an **existing edge-connect instance** before
  installing: if a container named `$DZ_NAME` (default `doublezero-edge-connect`) already exists on
  the host, the installer warns (naming the instance's env/image, since all three installers share
  `$DZ_NAME` — so e.g. the testnet installer flags a live *mainnet* container) and prompts to
  **reinstall or cancel** instead of silently colliding with the live tunnel/ports. On reinstall it
  prints "Uninstalling existing instance..." and, for a running instance, tears it down **gracefully
  via `docker stop`** — the container entrypoint's SIGTERM trap runs a bounded `doublezero
  disconnect` (releasing the GRE tunnel/routes/on-chain session) before doublezerod is killed —
  rather than a raw, unbounded `docker exec … disconnect`; the stop is `timeout`-guarded so a wedged
  or restarting container can't hang the installer. After removal it verifies the `doublezero1`
  tunnel interface is actually gone from the host netns and warns loudly if it lingers (orphaned
  session). Interactively, declining aborts and leaves the instance untouched; non-interactively
  (`DZ_ASSUME_YES=1`, or no usable TTY) it reinstalls, preserving the previous silent-reinstall
  behaviour for automation. TTY detection probes an actual `/dev/tty` open rather than trusting
  `-r`, so a headless run with no controlling terminal is classified correctly. The env/image
  labelling is best-effort — a `docker inspect` that fails mid-teardown (container removed between
  detection and inspect, or a daemon blip) no longer aborts the installer under `set -o pipefail`.
  Applied identically to all three installers; covered by `tests/scripts/reinstall_existing.bats`.
- `dz_depth_dropped_total` now carries a `publisher` label (the dropped copy's transport class),
  symmetric with `dz_depth_admitted_total`, so a lagging publisher losing the book race is
  directly visible (#66). This changes the label set of an existing series — exact-label matchers
  and recording rules on this metric need updating (`sum by (venue)` aggregations are unaffected).
- `QuoteId`/`DepthId` canonical fixed-point widened `i64` → `i128`: an `f64→i64` cast saturates at
  ~9.2e10 (at the `10^-8` scale), which could collapse two distinct huge quantities into one
  identity and wrongly dedup the second (#66).
- Installer (`scripts/connect*.sh`) usability fixes after review:
  - **WebSocket port preflight**: before starting the container the installer checks whether the WS
    port is already bound on the host and, interactively, offers to pick another port, disable the
    sink, or continue (non-interactively it warns and continues — the bridge then runs without the
    sink, tunnel unaffected). The interactive prompt now explains what the WS sink is (an *optional*
    local WebSocket a shred → jito-shredstream setup does not use), spells out each option's
    consequence, and **defaults to disable** rather than continue — the port is already known taken,
    so continuing was the one choice guaranteed to fail to bind.
  - **`WS_BIND=""` now works through the one-liner**: `WS_BIND` is forwarded whenever it is *set*,
    including set-but-empty, so the WS sink can be disabled straight from the pipe (previously only
    non-empty values were relayed, forcing a hand-written `docker run`).
  - **Firewall guidance for default-deny-incoming hosts**: the ufw/firewalld hints now note that
    allowing GRE + UDP 44880 admits only the *outer* encapsulated packets — the decapsulated inner
    multicast re-traverses `INPUT` on the tunnel interface (`doublezero1`) and must be allowed too
    (`sudo ufw allow in on doublezero1`). Mirrored in `README.md` / `scripts/README.md`.
- Public-input transport scaffolding extracted into a venue-generic `ingest::public_input`
  (a `PublicVenue` trait + one reconnecting run loop + shared decode helpers); Hyperliquid
  (`ingest::ws_input`) is the first implementor (#53). The four `dz_ws_input_*` metrics are now
  labelled by `venue` so a second venue's series don't collide.
- Container logs can no longer fill the host disk, and the default is quieter:
  - The installer's `docker run` (`scripts/connect.sh`) now pins the `json-file` log driver with
    `max-size=20m` + `max-file=3`, capping the long-lived container's on-disk log at ~60 MB
    (previously unbounded — the default driver rotated nothing). Documented for by-hand runs in
    `docs/self-hosting.md`.
  - The default log filter (when `RUST_LOG` is unset) is now `warn,doublezero_edge_connect=info`
    instead of a blanket `info`: the bridge's own startup/operational breadcrumbs stay at `info`
    while noisy dependency chatter is held to `warn`. Set `RUST_LOG=debug` for verbose output.
    Applied in both `src/main.rs` and the image `ENV`.
- `codec_mbo` field offsets validated and the blanket "draft" caveat lifted (#4, follow-up to #2),
  with the per-type oracle strength documented honestly rather than claimed uniform:
  - **Shared-with-TOB** layouts (datagram/message headers, `InstrumentDefinition`, `Trade`,
    `ManifestSummary`, type tags) reuse the byte-validated TOB `codec.rs`; a new cross-codec test
    (`tob_shared_layouts_decode_identically`) decodes the same bytes through both codecs and asserts
    equal fields, so the sharing is self-enforcing.
  - **Real publisher capture** backs `Order{Add,Cancel,Execute}`, `BatchBoundary`, the full
    `Snapshot{Begin,Order,End}` group, and the shared `InstrumentDefinition`/`ManifestSummary` via a
    new real-datagram decode test (`tests/codec_mbo_fixtures.rs`) over the two-sided TYO recorder
    fixtures (#36). The snapshot is BTC's complete 44,598-order book, so `SnapshotOrder` is
    well-covered, and the test asserts `total_orders == decoded order count` as a cross-field check.
  - **Offset-test-only** (no committed fixture; pinned by the offset-independent unit tests, confirm
    against a live datagram before a live MBO feed): `InstrumentReset`, `Heartbeat`, `EndOfSession`.
  No offset discrepancies found — the side-mapping bug fixed in #2 was the only one. The "size 20 vs
  fields-to-24" `ManifestSummary` suspicion was a non-issue: the body is 20 bytes (on-wire 24),
  identical to TOB, and no size-20 constant exists in code.
- README refocused on the **operator**: it now leads with what the bridge does, the install
  one-liner (`curl -fsSL https://get.doublezero.xyz/connect | bash`, plus the testnet/devnet
  variants), and how to configure/override it via environment variables before the pipe. The
  detailed per-feature reference (self-hosting/from-source + Docker, output sinks, inputs,
  Solana shred forwarding) moved into a new `docs/` directory the README links out to. Removed the
  misleading `https://doublezero.xyz/install` command that contradicted the canonical
  `get.doublezero.xyz/connect` one-liner.
- Shred sigverify mode (`--shred-dedup-mode sigverify`) now **prefetches the next epoch's leader
  schedule** and **fails closed** on an unknown leader. The leader cache holds two epochs (current + next), fetched
  by explicit slot so the result is independent of rollover timing, eliminating the routine
  ~30s-per-epoch gap where new-epoch slots had no schedule. With prefetch in place, a slot whose
  leader is unknown is now **dropped** rather than forwarded unverified — sigverify forwards only
  what it can verify. Because the full current epoch is always cached, a transient RPC glitch never
  blacks out the feed; an unknown leader now means cold start, an RPC outage past the ~epoch
  prefetch lead, or a garbled schedule, and is surfaced as a `no_leader` counter in the periodic
  tally. (Forward-when-unverified is exactly dedup-only mode; sigverify no longer degrades into it.)
  Removes the now-unused `leader_known` fail-open path from `DedupWindow::decide`.
- Shred dedup-only mode (`--shred-dedup-mode dedup`) now keys its dedup window on `(slot, index, type,
  content-fingerprint)` instead of `(slot, index, type)`, so it collapses copies that match over the
  signed content. A shred sharing `(slot, index, type)` but carrying different signed content
  (equivocation, corruption, a forged first-arriver) now still forwards rather than being silently
  dropped onto the first copy — loss-averse, since without sigverify the forwarder can't tell which
  copy is valid. The fingerprint excludes the trailing 64-byte **retransmitter signature** of
  resigned merkle shreds (variants `0x70`/`0xb0`), which is rewritten per turbine path: cross-group
  copies of the same shred differ *only* there, so hashing the whole datagram would give each its own
  key and dedup none of them. Excluding that tail needs only the already-decoded `resigned` flag and
  the datagram length, not the unvalidated merkle offsets. The fingerprint is a deterministic hash
  computed only in dedup-only mode; sigverify mode is unchanged (keyed content-agnostically, since
  the signature picks the valid winner). Adds `examples/bench_dedup_vs_sigverify.rs`, which measures
  the fingerprint's marginal cost at ~135× cheaper than an ed25519 verify.
- The quote latch-to-leader floor and the windowed trade dedup moved out of `TobProcessor` into a
  shared pre-broadcast `Arbiter` (`src/ingest/arbiter.rs`) that owns the broadcast `Sender` and
  exposes one `emit(msg, publisher)` entry point (#8). Every ingest input — each multicast receiver
  and the new public WS input — funnels through one `Arc<Mutex<Arbiter>>`, so they all race on the
  same per-`(venue, symbol)` floor instead of each owning a private one. A `Transport { Edge(IpAddr),
  PublicWs }` enum is the floor's leader identity. Behavior-preserving for the edge path (the
  two-publisher and single-publisher counts are unchanged); the refactor itself adds no output fields.
- Feed registry is keyed by `(venue, kind)` instead of `venue`, so one venue can carry
  multiple protocol feeds.
- Bumped dependencies from the open Dependabot PRs: `tokio-tungstenite`
  0.23 → 0.29, `socket2` 0.5 → 0.6, `nix` 0.29 → 0.31, and the GitHub Actions
  `actions/checkout` (v6.0.3), `docker/login-action` (v4.2.0),
  `docker/setup-buildx-action` (v4.1.0), `docker/build-push-action` (v7.2.0),
  and `aws-actions/configure-aws-credentials` (v6.2.0). The `tokio-tungstenite`
  0.29 upgrade switched `Message::Text`/`Ping`/`Pong` payloads to
  `Utf8Bytes`/`Bytes`, updated in `src/sinks/ws.rs`.
- Graceful container shutdown runs `doublezero disconnect` to free the access-pass session,
  but only on an operator `docker stop` (TERM/INT) and only when a tunnel is actually up —
  so a bridge crash under `--restart unless-stopped` no longer releases the session. The
  disconnect is wrapped in a `timeout` so a wedged daemon can't consume the whole stop budget.
- Exposed the ingest pipeline, wire model, and sinks as a library (`src/lib.rs`); the binary
  (`src/main.rs`) is now a thin wrapper, so dev tooling and tests can reuse the codecs.

### Fixed
- Trades stamped `trade_id == 0` (the "no venue trade id" sentinel, emitted by FIX-sourced publishers) now bypass the cross-transport dedup window instead of being keyed on it. Previously the second and every later such print was discarded as a same-publisher duplicate and `0` never aged out of the window, collapsing the tape to a single print per `(venue, symbol)` for the process's lifetime. A bypassed sentinel has no window to collapse against, so the bypass holds only while one publisher owns a venue's tape: `dz_trades_no_id_total{venue}` counts the sentinel prints and `dz_trades_no_id_conflict_total{venue}` reports a second *concurrent* publisher emitting one (a double-printed tape), which no feed does today. Inheriting a tape that has gone quiet for 5s is a failover, not a conflict, so the counter does not latch on across a legitimate ownership change. (#94)
- Installer daemon head start bumped from 15s to 30s before `doublezero connect multicast`, so a
  cold daemon finishes device probing and no longer races the connect on slower hosts
  (`scripts/connect*.sh`).
- `select_feeds` now dedups repeated `--feed` names on `(venue, kind)`, so `--feed Hyperliquid
  --feed Hyperliquid` spawns the same receivers as `--feed Hyperliquid` (previously each match was
  spawned twice, contending for the same multicast group/port) (`src/main.rs`, #9).
- A taken WebSocket-sink port no longer takes the whole bridge down. A bind failure on `--ws-bind`
  (e.g. the default `0.0.0.0:8081` colliding with a pre-existing `127.0.0.1:8081` listener) was
  fatal: the process exited, the container's `--restart unless-stopped` restarted it, doublezerod
  and the DoubleZero tunnel came down with it, and — since `doublezero connect multicast` runs only
  once from the installer — the tunnel never re-established (status stuck `disconnected`, the real
  cause buried in the restart loop). The listener is now bound eagerly (`sinks::ws::bind`, split
  from `serve`) and a bind failure is logged and skipped: the bridge runs without the sink while
  the tunnel and shred forwarding keep going (`src/main.rs`, `src/sinks/ws.rs`).
- Installer pre-flight access-pass check (`scripts/connect*.sh`) hardened after review:
  - A confirmed miss (an identity with no pass for the host IP or `0.0.0.0`) now only hard-aborts
    when the public IP was **explicitly supplied** via `DZ_CLIENT_IP`; when the IP was only
    **auto-detected** (best-effort egress lookup, which can differ from the bound IP behind
    NAT/CGNAT/multi-homed hosts) it now **warns and continues** instead of aborting a
    legitimately-provisioned operator, leaving `doublezero connect` as the real check.
  - Reading the keypair file for the check no longer runs under `set -e`, so a root-owned `0600`
    key (readable by the root Docker mount but not by the invoking user) degrades to a warning
    instead of silently aborting the whole installer.
  - The detected/supplied public IP is now strictly validated as a dotted quad (round-tripped
    through `inet_ntoa(inet_aton(ip))`), rejecting lenient `inet_aton` forms (`1.2.3`, trailing
    junk) that could yield a confident-but-wrong verdict; a malformed IP is treated as unknown.
  - An unreadable/invalid keypair (not a 64-int JSON array) now produces a distinct "could not
    read or parse the keypair" warning instead of misattributing the failure to the ledger RPC.
  - The ledger RPC URL is asserted to be `http(s)://` before use, so a `DZ_LEDGER_RPC_URL` with a
    `file://` (or other) scheme can't be dereferenced.
- Installer no longer advertises a WebSocket URL the bridge won't serve (`scripts/connect*.sh`). The
  final status print gated only on `WS_BIND=""`, so a shreds-only (or not-yet-subscribed) host was
  still told `ws://<host>:8081` even though the subscription reconciler activates the WS sink only
  when ≥1 market-data feed is subscribed — nothing was listening there. The installer now observes
  the bridge's own decisions (its `activating WebSocket sink` / `activating shred forwarder` logs,
  emitted at the default `warn,doublezero_edge_connect=info` level, plus a direct WS-port probe),
  waiting up to one reconcile interval (`DZ_SUBSCRIPTION_REFRESH_SECS`, default 30s) and exiting as
  soon as either activates, then reports serving-quotes / forwarding-shreds / nothing-subscribed-yet
  accordingly rather than asserting an unbound socket.
- **MBO depth was silently broken on the live feed.** The live HL publisher emits MBO
  `ManifestSummary` with `Valid=0` (the same quirk `TobProcessor` already overrides); `MboProcessor`
  honored it, which clears all instrument definitions, so precision never resolved and the feed emitted
  zero `depth`. `MboProcessor` now overrides `Valid=0`→true like TOB (logged once, `REVISIT`).
  Regression test: `mbo_manifest_valid_zero_is_overridden_so_depth_flows`. The e2e MBO test missed this
  because its vendored golden carries `Valid=1`; the bug surfaced minting a real-capture MBO fixture.
- Docker release workflow could not push to GHCR: the reusable
  `release.docker.edge-connect.build` workflow declared a top-level `permissions:
  contents: read` block, which intersects with (and so can only narrow) the caller's
  grant — silently dropping the `packages: write` that the publish/rebuild jobs grant, so
  the push was denied. Removed the block entirely so the `workflow_call`-only workflow
  inherits each caller's permissions (publish/rebuild → write, smoke → read), which is the
  only form that both authorizes the push and keeps smoke (PR) builds push-gated.
- Corrected inverted Market-by-Order order-book side constants (`0 = Bid`, `1 = Ask` per
  the edge-feed-spec); bids and asks in `depth` were previously swapped.
- Market-by-Order manifest `Valid=0` workaround (#5): the live HL MBO publisher emits
  `ManifestSummary` with `Valid=0`, same as the Top-of-Book publisher. `MboProcessor` passed
  `m.valid` straight through, so the manifest was rejected, no instrument definition ever
  resolved, and `depth` was silently never emitted. It now overrides to valid (logged once),
  mirroring `TobProcessor`. Surfaced by the real two-sided MBO fixture below.
- `MboProcessor` no longer re-broadcasts a duplicate full-state `depth` when a book change
  leaves the published top-N unchanged (deep-book churn): it now emits only when the top-N
  actually changes, matching the documented contract and avoiding redundant WS traffic.
- Warn instead of silently clobbering when two feeds for the same `(venue, symbol)` publish
  instrument definitions with different price/quantity exponents.

### Security
- Hardened the codec datagram walker against out-of-bounds reads: the per-message body decoders
  now read every field through bounds-checked little-endian readers, so a truncated or
  malformed datagram (a runt message that under-declares its length) decodes to
  `Message::Other` instead of panicking the receiver task — which previously propagated out
  of `run_feed` and exited the whole process (a single crafted datagram could take the bridge
  down for every venue and WS consumer). Applies to all three sibling codecs (TOB / Midpoint /
  Market-by-Order).
- Bounded the per-publisher datagram-sequence map (`TobProcessor`) to `MAX_PUBLISHERS` (256) with
  least-recently-inserted eviction. The map is keyed on the datagram source IP address, which is
  unauthenticated and spoofable, so without a cap a forged-publisher flood could grow it without
  limit (memory-exhaustion DoS); an evicted legitimate publisher simply re-anchors its sequence
  on its next datagram.
- Gated and bounded the Market-by-Order book map (`MboProcessor`). The live Hyperliquid MBO
  `FEEDS` row processes order deltas/snapshots keyed by an unauthenticated, spoofable wire
  `instrument_id`, and previously minted an unbounded `BookState` per id with no definition gate
  (unlike the Top-of-Book/Midpoint quote paths) — a strictly larger memory-exhaustion surface
  than the sequence map above, and live (not gated behind an absent feed). A forged MBO feed
  could grow memory two ways: distinct `instrument_id`s, or a flood of never-cancelled `OrderAdd`s
  for one instrument. Now a book is created only once its instrument definition is known (an
  undefined instrument can never emit `depth`); the book map is capped at `MAX_BOOKS` (4096) with
  least-recently-inserted eviction; and each book bounds its resting-order population, in-flight
  snapshot, and `Recovering` delta buffer (`MAX_ORDERS_PER_BOOK`/`MAX_PENDING_DELTAS`), dropping to
  snapshot recovery rather than growing without limit. Real feeds stay far below every cap.

## [0.1.0]

### Added
- Initial release of `doublezero-edge-connect`: ingests DoubleZero Edge binary
  multicast feeds (Top-of-Book & Trades, Midpoint, Market-by-Order), runs the
  reference-data subscriber state machine, and re-serves normalized market data over a
  WebSocket in the engine-agnostic JSON protocol specified in `PROTOCOL.md` (v1).

[Unreleased]: https://github.com/malbeclabs/doublezero-edge-connect/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/malbeclabs/doublezero-edge-connect/releases/tag/v0.1.0
