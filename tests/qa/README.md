# Live install-and-connect QA (`tests/qa/`)

An **end-to-end** QA that runs the published `curl | bash` one-liner exactly as a
user would and asserts the edge-connect client **installs and connects** on
**testnet** and **mainnet**.

This is deliberately separate from the hermetic bats suite in
[`../scripts/`](../scripts/):

| | `tests/scripts/*.bats` | `tests/qa/connect_e2e.sh` (this) |
|---|---|---|
| Network / Docker | stubbed (offline) | **real** — pulls the image, runs the container, joins DoubleZero |
| What it proves | installer *logic* (argv it hands `docker`) | the client actually **installs + connects** |
| Where it runs | any CI runner (`bats tests/scripts/`) | a provisioned Linux/amd64 host (self-hosted) |
| Cost / determinism | fast, hermetic | slow, needs onchain access pass |

It lives under `tests/qa/` (not `tests/scripts/`) so the hermetic
`bats tests/scripts/` CI job never picks it up.

## What it asserts

For each environment (run once per env), in tiers:

**A1 — install:** the bridge container is running, logged `doublezerod ready`, and
did not exit early.

**A2 — connect:** `doublezero status --json` reports the tunnel session **up**
(`session_status` exactly `"BGP Session Up"` or, for a multicast session,
`"PIM Adjacency Up"`; legacy `"up"`) within a timeout. The schema mirrors the
doublezero qaagent (`e2e/internal/rpc/agent.go`, `IsStatusUp`) and the values are the
ones the installer and entrypoint accept. Without `jq` the same exact values are
matched in the JSON, never a substring of the human table.

**Tier 1 — deterministic integrity** (always; no feed subscription needed):

- **T1.1** no `panic`/fatal in the bridge logs.
- **T1.2** the container is stable (`Running`, `RestartCount == 0`) after a settle
  window — not crash-looping.
- **T1.3** the `doublezero1` tunnel interface exists and is **UP** on the host.
- **T1.4** `status --json` fields are populated (`doublezero_ip`, `current_device`,
  `tunnel_dst`) — an "up" session with no device/IP is suspect.
- **T1.5** `doublezero latency --json` reports a device that is `reachable` **and**
  has an `avg_latency_ns` > 0 (the CLI reports an average for unreachable devices
  too, so the average alone proves nothing) — proof the
  tunnel actually carries traffic (data-plane analog of the doublezero QA's
  ping-through-tunnel). Skip with `DZ_QA_SKIP_LATENCY=1`.
- **T1.6** the Prometheus metrics endpoint (relayed on via `METRICS_BIND`) serves
  `GET /healthz` (200) and `dz_` series at `/metrics` — proves the **bridge**
  process (not just the daemon) is alive.
- **T1.7** the running image matches the environment (`:testnet` / `:mainnet-beta`)
  — catches a mislabeled/stale pull (skipped if `DZ_IMAGE` is overridden).
- **T1.8** a **token**-derived key is not written to host disk (the installer's
  promise; skipped when `DZ_SECRET` is a file path, which is bind-mounted by design).
  `/root/.config/doublezero/id.json` is fingerprinted before the install and the run
  **fails** if the install created or changed it; an operator's pre-existing,
  unchanged key passes.

**Tier 2 — the market-data product path** (opt-in via `DZ_QA_EXPECT_FEED=1`; the
host must be **subscribed to a market-data group**, else these are non-deterministic
and skipped):

- **T2.1** the reconciler logged `activating WebSocket sink`.
- **T2.2** ⭐ inner multicast is actually flowing (`dz_datagrams_received_total > 0`,
  `dz_feed_up == 1`) — this catches the exact **silent** failure the installer can
  only *warn* about (a default-deny host firewall dropping the decapsulated inner
  multicast on `doublezero1`) and that A2 cannot see.
- **T2.3** normalized data is produced (`dz_quotes_admitted_total` +
  `dz_trades_admitted_total` + `dz_depth_admitted_total` > 0 — depth counts on its
  own, since a host subscribed only to a market-by-order group carries no tape).
- **T2.4** the WS serves valid PROTOCOL.md frames end-to-end: a stdlib-only client
  (`ws_probe.py`) connects to `ws://127.0.0.1:<WS_QA_PORT>` and sees an `instrument`
  definition **and** a market-data message (`quote`/`trade`/`midpoint`/`depth`/`book`/
  `order_book`), each checked for the fields and types PROTOCOL.md requires; any
  malformed frame of those types fails the check. It answers server pings, so a read
  window longer than the sink's idle timeout does not get it reaped.

**Tier 3 — robustness:**

- **T3.1** error-counter ceilings (`dz_socket_errors_total` ≤ `MAX_SOCKET_ERRORS`,
  default 0) — a soft warning unless `DZ_QA_STRICT=1`.
- **T3.2** shred forwarding (opt-in via `DZ_QA_EXPECT_SHREDS=1`; needs an
  `edge-solana-*` subscription): `activating shred forwarder` +
  `dz_shred_forwarded_total > 0`.

**Tier 0 — harness self-integrity:**

- **Teardown verification** (every successful run): after disconnect + remove, the
  host is asserted clean — no `dz-qa-*` container and **no `doublezero1`** — so a
  leaked tunnel can't poison the next env/run.
- **Negative self-test** (opt-in via `DZ_QA_NEGATIVE=1`, run with a secret whose IP
  has **no access pass**): the tunnel must **not** come up, or the installer must
  refuse with its explicit access-pass rejection (`… is not authorized to connect to
  DoubleZero …`, printed when `DZ_QA_CLIENT_IP` is set). Any other installer failure
  is reported as **inconclusive** (non-zero), since it exercised no denial. If the
  tunnel *does* connect, the harness fails loudly — this is what proves A2 can tell
  a broken connection from a good one (no false green). Skips Tiers 1–3.

  ```bash
  DZ_SECRET=DZ_<unprovisioned> DZ_QA_NEGATIVE=1 bash tests/qa/connect_e2e.sh --env testnet
  ```

Without `DZ_QA_EXPECT_FEED`, the run stays fully deterministic (A1/A2 + Tier 1 +
Tier 3.1) — WS serving is not asserted because it is subscription-gated.

## Run it manually

```bash
# testnet
DZ_SECRET=DZ_…  bash tests/qa/connect_e2e.sh --env testnet
# mainnet
DZ_SECRET=DZ_…  bash tests/qa/connect_e2e.sh --env mainnet-beta
```

Before installing, the harness **reclaims what it owns**: a leftover `dz-qa-*`
container from an earlier run is `doublezero disconnect`-ed and removed. Any other
`doublezero1` on the host — a host-installed client or a non-QA container — may be a
real user's live connection, so the run never touches it: it **fails** ("host not
clean") on the intended dedicated runner, where such a tunnel can only be a leak
that an operator must clear — a skip would exit 0 on every later run and stay green
while testing nothing — and **skips** only with `DZ_QA_SHARED_HOST=1`. The installer
runs with `DZ_STOP_HOST_DAEMON=0 DZ_INSTALL_CLI=0`, so it never stops or disables a
host `doublezerod` or installs the `doublezero-edge` package, neither of which
teardown could undo; a host daemon holding the liveness port makes the install
refuse instead. On exit it always tears down — `doublezero disconnect`, then removes the
container **and the pulled image** (`DZ_QA_REMOVE_IMAGE=0` to keep it) — so the
server is left ready for the next QA run.

### Inputs (env vars)

| Var | Default | Purpose |
|-----|---------|---------|
| `DZ_SECRET` | *(required)* | `DZ_`-prefixed token or a keypair file path, whose identity has an access pass onchain for the host's public IP in the chosen env. |
| `--env` | *(required)* | `testnet` or `mainnet-beta`. |
| `DZ_INSTALL_BASE_URL` | `https://get.doublezero.xyz` | Origin of the one-liner. Override to smoke-test a preview origin — **manual runs only**; the workflow offers no input for it, since it is code that runs as root. |
| `DZ_QA_SHARED_HOST` | `0` | `1` on a deliberately shared host: a `doublezero1` the run cannot attribute to a `dz-qa-*` container skips the run instead of failing it. |
| `DZ_QA_CLIENT_IP` | *(unset)* | If set, passed as `DZ_CLIENT_IP` so the installer's access-pass pre-check is **strict** (a confirmed miss aborts instead of warn-and-continue). |
| `DZ_QA_EXPECT_FEED` | `0` | `1` enables Tier 2 (host must be subscribed to a market-data group). |
| `DZ_QA_EXPECT_SHREDS` | `0` | `1` enables T3.2 (host must be subscribed to an `edge-solana-*` group). |
| `DZ_QA_NEGATIVE` | `0` | `1` runs the Tier 0 negative self-test (unprovisioned secret must NOT connect); skips Tiers 1–3. |
| `NEG_TUNNEL_TIMEOUT` | `90` | How long the negative test waits to confirm the tunnel stays down (s). |
| `DZ_QA_STRICT` | `0` | `1` turns Tier 3 ceilings from warnings into failures. |
| `DZ_QA_SKIP_LATENCY` | `0` | `1` skips T1.5. |
| `DZ_QA_REMOVE_IMAGE` | `1` | `0` keeps the pulled image on teardown (faster iteration); default removes it to leave the server clean. |
| `WS_QA_PORT` / `METRICS_QA_PORT` | `18081` / `19090` | QA-only ports (avoid clobbering a real edge-connect on `:8081`/`:9090`). |
| `INSTALL_READY_TIMEOUT` / `TUNNEL_UP_TIMEOUT` / `LATENCY_TIMEOUT` / `FEED_TIMEOUT` | `90` / `120` / `45` / `90` | Per-phase timeouts (seconds). |
| `DZ_QA_LOCKFILE` | `/var/lock/dz-qa.lock` | Host-level mutex (see Isolation). |

## Host prerequisites

- **Linux / amd64** with Docker, `/dev/net/tun`, `flock`, `curl`, `jq`
  (assertions fall back to text matching without it), `python3` (Tier 2 WS probe),
  and GRE (IP proto 47) allowed.
- The host's **public IP** provisioned with an **access pass onchain** for
  testnet **and** mainnet (or the `0.0.0.0` wildcard):
  ```bash
  doublezero access-pass set --accesspass-type prepaid \
    --user-payer <IDENTITY> --client-ip <IP|0.0.0.0>
  ```
  Without it, `doublezero connect` won't bring the tunnel up and **A2 fails** —
  which is exactly the failure this QA is meant to catch.
- Cloud hosts: allow GRE at the provider level (and on AWS disable the ENI
  source/dest check), as the installer itself warns.

## Isolation vs the doublezero client QA (important)

The `doublezero` repo runs its own QA (`qa.devnet.yml`) that drives
`doublezero connect`/`disconnect` against the **host daemon** via a `qaagent`.
Because edge-connect runs `--network host`, the `doublezerod` **inside** our
container creates the same `doublezero1` on the host and uses the **same public
IP's** access pass. If the two QAs overlap on one server, **both corrupt each
other**.

The harness guards against this:

1. **Prefer a dedicated host** — one not in the doublezero QA host list and
   without its `qaagent`. This is the intended setup.
2. If a host must be shared, the harness:
   - re-runs itself under `flock -n /var/lock/dz-qa.lock` — the only cross-repo
     mutex on a shared box (GitHub Actions `concurrency` is intra-repo). If the
     lock is held, it **skips cleanly** (exit 0, loud SKIP) rather than clobber an
     in-flight run;
   - **skips** if a `doublezero-qaagent` is running — that signals the doublezero
     *client* QA infra is active, and we won't tear its connection out from under
     it (coordinate via the flock / a dedicated runner instead);
   - otherwise reclaims only its own leftovers (`dz-qa-*` containers), and — with
     `DZ_QA_SHARED_HOST=1` — **skips** if a `doublezero1` remains after that: holding the lock and seeing no
     qaagent does not make a tunnel ours, so the harness never disconnects a
     host-installed client or deletes an interface it cannot attribute to a QA run.

   For full safety on a shared host, have the doublezero QA take the same
   `/var/lock/dz-qa.lock`, and schedule this workflow in a different window than
   the doublezero QA cron (`0 14 * * 1-5`).

## CI

`.github/workflows/qa.connect.yml` runs this on a self-hosted runner, on
`workflow_dispatch` (pick `both` / `testnet` / `mainnet-beta`) and a schedule. It
is **not** a PR check.

### Setup and security

The job runs as root on a host that holds a **mainnet** signing key for the length
of a run, in a public repository. What it runs must therefore be reviewed code, and
nothing else may reach that host or those secrets. All of the following is required
before the first run, and none of it is enforced by the workflow file: a run
dispatched from a branch executes that branch's copy of the file, which can drop any
check written in it.

- **The secrets are environment secrets, never repository secrets.** Create the
  `edge-connect-qa` environment with **required reviewers** and a deployment-branch
  policy of **`main` only**, and store `DZ_QA_TESTNET_SECRET`, `DZ_QA_MAINNET_SECRET`,
  `DZ_QA_CLIENT_IP`, `DZ_QA_NOACCESS_SECRET` and `SLACK_WEBHOOK` there. A run from any
  other branch then cannot read them, and every run waits for an approval. This is
  the **only** control protecting the secrets, and it has to exist **before** the
  workflow reaches `main`: GitHub creates an environment a job names on first use,
  with no protection, so a missing environment fails open.
- The job's `if: github.ref == 'refs/heads/main'` is **not** one of these controls. It
  only skips a run dispatched from another ref, which the branch policy refuses
  anyway.
- **No free-text input.** The one-liner origin is fixed to production in CI, since
  a dispatch input that picks a URL picks the script run as root beside the key.
- **The runner sits in a runner group restricted to this repository and to this
  workflow** (`selected workflows: .github/workflows/qa.connect.yml@refs/heads/main`),
  so no other workflow — including one a fork's pull request adds — can schedule
  onto the `edge-connect-qa` label.
- **Register the runner `--ephemeral`**, so each job gets a freshly registered
  runner and nothing one job leaves in the runner's work directory survives into
  the next.
