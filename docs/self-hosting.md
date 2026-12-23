# Self-hosting (build & run without the one-liner)

> Most operators don't need this. The [one-liner](../README.md#install) prepares the host and
> runs the bridge container for you. This page is for building from source or running the image
> by hand.

Feeds are defined in [`../src/ingest/feeds.rs`](../src/ingest/feeds.rs); add a `Feed` row to
ingest another venue. The full flag/env reference is the `Args` struct in
[`../src/main.rs`](../src/main.rs).

## From source

```bash
cargo build --release
cargo test                 # codec round-trip + refdata subscriber state machine
cargo clippy --all-targets

./target/release/doublezero-edge-connect --iface doublezero1
# narrow to specific venues with --feed (repeatable):
./target/release/doublezero-edge-connect --feed Hyperliquid --iface doublezero1
```

The WebSocket binds `127.0.0.1:8081` by default, since it has no TLS or authentication. `--ws-bind 0.0.0.0:8081` serves engines on other hosts.

A larger kernel receive buffer is recommended for bursty feeds:
`sudo sysctl -w net.core.rmem_max=268435456`.

## In Docker

The image bundles the `doublezerod` daemon: the entrypoint brings the daemon up first, then
starts the bridge. Host networking is required to see the multicast group, plus `NET_ADMIN` and
the tun device for the daemon's GRE tunnel:

```bash
docker run --rm --network host --cap-add NET_ADMIN --device /dev/net/tun \
  doublezero-edge-connect
```

The daemon's socket, `/run/doublezerod/doublezerod.sock`, belongs to the container: the entrypoint removes whatever is at that path when it starts, so never bind-mount a host daemon's socket, or the directory holding it, there.

Any of the bridge's env vars (see [Configure](../README.md#configure-override-the-one-liner))
can be passed with `-e`. The WebSocket listens on the host's loopback, `127.0.0.1:8081`, by default; `-e WS_BIND=0.0.0.0:8081` serves engines on other hosts.

For a long-lived, detached deployment, cap the container log on disk so it can't fill the host, and
raise the stop timeout so `docker stop` doesn't `SIGKILL` the entrypoint mid-`doublezero disconnect`
(docker's default is 10s; releasing the tunnel and its onchain session can take longer). The
installer's `docker run` does both for you, but a by-hand run should add them too. A stop that
disconnected a live session is reconnected when the same container starts again, a host reboot
included; a removed container is not:

```bash
docker run -d --restart unless-stopped --network host --cap-add NET_ADMIN --device /dev/net/tun \
  --stop-timeout 60 \
  --log-driver json-file --log-opt max-size=20m --log-opt max-file=3 \
  doublezero-edge-connect      # ~60 MB log ceiling (20m x 3 rotated files)
```

Prebuilt images are published to GHCR, one per DoubleZero environment, each layered on the
matching `doublezero` base image:

| Environment | Image | Moving tag |
|---|---|---|
| mainnet-beta | `ghcr.io/malbeclabs/doublezero-edge-connect` | `:mainnet-beta` (= `:latest`), published by hand |
| testnet | `ghcr.io/malbeclabs/doublezero-edge-connect-testnet` | `:latest` |
| devnet (private) | `ghcr.io/malbeclabs/doublezero-edge-connect-devnet` | `:latest` |

Versioned releases additionally publish a pinned `:X.Y.Z` tag on the testnet and devnet packages
(`:mainnet-beta-X.Y.Z` on the mainnet-beta one); every build also gets a `:sha-<commit>` tag for
precise pinning.

The testnet image moved to its own package on 2026-12-10. `:testnet` on
`ghcr.io/malbeclabs/doublezero-edge-connect` stays on the 2026-11-24 image and no longer moves: a
host that pulls it, or pins a digest from it, should switch to
`ghcr.io/malbeclabs/doublezero-edge-connect-testnet:latest`. Rerunning the `connect-testnet`
installer does that.

The image workflows do not publish mainnet-beta: until image pushes use a main-only credential and
the release model is settled, `:mainnet-beta` and `:latest` move only when someone pushes them by
hand. The `connect` installer does not follow them. It pulls and runs the digest committed in
`scripts/connect.sh` (`DZ_IMAGE_PINNED`), so a mainnet-beta release is a reviewed change to that
line, which the installer CDN picks up from `main`. Moving the tag alone changes nothing a new
install runs. Hosts that pull the tag themselves get none of this, so pin those by digest too.

If an image publish fails, re-run all jobs: the push job refuses an archive from an earlier attempt.

The testnet image replaces the base's `doublezero` client with the latest one in the
`doublezero-testnet` Cloudsmith repo at build time, because the `doublezero:testnet` base is not
republished with every client release. A local build does the same with
`--build-arg DZ_CLIENT_REPO=doublezero-testnet` (add `--build-arg DZ_CLIENT_VERSION=<deb version>` to
pin it), and needs the `doublezero:testnet` base, which carries that repo's apt list; without that
argument a build keeps the base image's client.

> **No TLS.** edge-connect targets a trusted/local network (the same stance as the DoubleZero
> overlay). Terminate TLS at a reverse proxy if you must expose it.

## Feed registry

The image sets `DZ_FEED_REGISTRY_URL` to the hosted document
(`https://get.doublezero.xyz/feeds/doublezero-edge-feeds-latest.json`); building/running from
source instead gets the `clap` default, which is empty — no network call unless you pass
`--feed-registry-url`/`DZ_FEED_REGISTRY_URL` yourself.

The hosted document is assembled by `malbeclabs/infra`'s `scripts/feed-registry` from each
venue's published fragment (listed in its `feeds/manifest.toml`) and republished every 30 minutes,
with an immutable timestamped copy alongside under `…/feeds/` to pin or roll back to. It is
validated before it is published, because a document the fleet cannot use is not rejected by the
fleet: each host warns once and degrades to its own built-in copy, silently, one at a time as
containers restart. This repo's `src/ingest/registry.json` is that built-in copy, not the source of
the hosted one. Override with a different URL, or with
`--feed-registry <path>`/`DZ_FEED_REGISTRY <path>` (a bind-mounted file, in Docker) — note the
bridge tries the URL first when it's non-empty, so pass an empty `--feed-registry-url ""` alongside
the file if you've also set a URL. A URL that can't be reached or fails validation falls back to
the built-in document silently by design; check `sudo docker logs <container> | grep 'feed
registry resolved'` (or the equivalent for a bare process) to see which document actually loaded.

The document also carries the **`sources` block** — the Source ID → registry-name allocation,
generated from `edge-feed-spec/sources/spec.md`, which stays the authority for it:

```json
"sources": [
  { "id": 1, "name": "HYPERLIQUID" },
  { "id": 2, "name": "PHOENIX" },
  { "id": 3, "name": "KALSHI" },
  { "id": 4, "name": "SETAI_FINANCIALS" },
  { "id": 5, "name": "SETAI_COMMODITIES" },
  { "id": 6, "name": "BINANCE" },
  { "id": 7, "name": "HYPERLIQUID" },
  { "id": 8, "name": "BINANCE" },
  { "id": 9, "name": "BINANCE" },
  { "id": 10, "name": "BINANCE" }
]
```

A name is emitted verbatim as `venue`/`source_name` on the WebSocket and as every `venue=` metric
label value, so it must be uppercase. An id may appear only once; several ids may share a name. The
block is **optional**: adding it bumps no schema version, so a document written before it existed
still loads and resolves against the copy compiled into the binary. A Source ID the block does not
assign is not an error — the wire value is authoritative and gets a distinct synthesized
`SOURCE_<id>` label. Assigning a venue is therefore a republish of this document rather than a new
release.

Where several ids share a name, a feed row may say which one it carries with an optional
**`source_id`** — Binance's USD-margined row declares `"source_id": 6` and its spot row `10`. It
never relabels data — the wire value stays authoritative — it only keeps each engine's health, `status`,
`/v1/status` entry and `dz_feed_up` series apart, so one live engine cannot mask the other's
outage. It must be an id this document's `sources` block (or, with no block, the compiled-in table)
assigns to that row's own `venue`; anything else refuses the document. A row without it reports at
the name level, as every row did before the field existed, and a binary that predates it ignores it.

⚠️ **With one ordering constraint** — and it is not specific to `sources`. A binary that predates
the block has no `sources` field, so it warns about `$.sources` and ignores it — and then validates
the rows against its own compiled-in table, where the new venue does not resolve. Under a URL origin
that rejection degrades the **whole** document to the built-in copy, so that host loses every other
feed-row change in the same republish, not just the new source.

### Ordering: any change an older deployed binary rejects

A new `sources` assignment is one instance of a wider class, and the class is what the rule is
about: **a document change that an already-deployed binary rejects at parse or validation degrades
that host to its built-in copy, whatever the field.** The others the schema allows today:

- a **`version` bump** — the loader's check is an equality test, not a floor, so a binary that
  understands `1` rejects `2` outright rather than reading what it recognizes;
- a new **`kind`** or **`arbitration`** value — both are closed enums, so an unknown variant fails
  the parse of the *whole document*, not of the row that carries it;
- a **`category`** outside `[a-z0-9-]+` (`hl_perps`, `HL-perps`), which a market-data instrument
  id cannot carry. Here the direction is reversed: a binary that predates the check accepts it,
  while an upgraded one refuses the whole document and drops to its built-in copy. No release
  ordering helps; correct the fragment;
- **`shared_batch_id`** on a row with no book, or disagreeing between the book rows of one `(venue, category)`. A binary that predates the field ignores it, so declaring it correctly needs no release first; a misplaced one is refused by every binary that reads the field.

So until the fleet is upgraded, a document may only use values every deployed binary already
accepts; introducing one is a release *and* a republish, in that order.

Since the aggregator republishes on its own schedule, "in that order" means the release has to be out
and the fleet upgraded **before the change reaches a fragment or the manifest** — that is the
republish, and there is no later step at which to hold it back.

⚠️ **The aggregator's validation does not cover this class**, and cannot: it checks the document
against the rules it knows today, not against every binary already deployed. A document that passes
can still be one the *running* fleet rejects; the ordering above is what makes it load in the builds
already out there.
