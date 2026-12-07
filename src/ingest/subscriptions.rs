//! Host multicast-subscription detection — the single place all feed activation is derived from.
//!
//! `doublezero status --json` reports exactly the multicast groups **this host** is subscribed to,
//! in its `multicast_groups` field: a comma-separated list of `ROLE:code` entries where `S:` is a
//! subscriber and `P:` a publisher, e.g.
//! `"S:edge-solana-root,S:edge-solana-shreds,S:tiredsolid,S:edge-phoenix-tob"`. That is the authority
//! the reconciler (`crate::ingest::reconcile`) uses to decide which market-data receivers,
//! shred sources, and the WebSocket sink to run.
//!
//! The network-wide `doublezero multicast group list` (what the shred forwarder discovered from
//! before) does **not** reflect per-host subscription, so it can't gate activation — here it's used
//! only to map subscribed group *codes* to their multicast *IPs*, and only for the shred groups
//! (the market-data groups already carry their IP in the `FEEDS` registry).
//!
//! Detection is a sync `std::process::Command` shell-out (soft-fail, mirroring
//! `crate::shred::discovery`); the async reconciler invokes it via `spawn_blocking`.

use std::{
    collections::{HashMap, HashSet},
    net::{Ipv4Addr, SocketAddrV4},
    time::{Duration, Instant},
};

use serde::Deserialize;
use tracing::warn;

use crate::{ingest::feeds::Feed, shred::discovery::parse_group_code_ips};

/// Outcome of one detection attempt. The reconciler treats the three cases differently: `Ok` is
/// authoritative (reconcile to it, even when empty), `CliMissing` means **fail open** (no DZ CLI on
/// this host — run the static always-on set), and `Unavailable` is a transient hiccup (skip the
/// tick, keep the current activations rather than flapping everything off).
#[derive(Debug)]
pub enum Detected {
    Ok(HostSubs),
    /// The `doublezero` binary isn't installed/spawnable — e.g. running the bridge from source.
    CliMissing,
    /// The CLI is present but the query failed (non-zero exit, unparseable output). Carries the
    /// tail of what the CLI printed on stderr where there was one: every daemon verb runs
    /// `requirements::check_daemon` first, so "Please start the doublezerod service." is the actual
    /// answer on a host whose daemon is down — a line that today only reaches the container log.
    Unavailable {
        detail: Option<String>,
    },
}

/// The host's current multicast subscriptions plus the code→IP map for groups outside the
/// market-data `FEEDS` registry (the shred groups).
#[derive(Debug, Default, Clone)]
pub struct HostSubs {
    /// Group codes this host subscribes to (the `S:` entries of `doublezero status`).
    pub subscribed_codes: HashSet<String>,
    /// code → multicast IP, from `doublezero multicast group list` (activated rows only).
    pub code_ip: HashMap<String, Ipv4Addr>,
    /// The sessions `doublezero status --json` reported, verbatim enough to diagnose a host whose
    /// tunnel never came up. **Reported only, never an activation input** — activation keys on
    /// `subscribed_codes` alone (see [`Session`]).
    pub sessions: Vec<Session>,
    /// `doublezero latency --json`, probed on the caller's cadence (see [`detect`]). `None` means
    /// **not probed this tick**, which is a different answer from `Some(vec![])` ("probed, no
    /// device answered") and must stay distinguishable — the snapshot carries the last probe
    /// forward across the ticks that skip it.
    pub latency: Option<Vec<DeviceLatency>>,
}

/// One device's probe result from `doublezero latency --json` — the second read #133 asks for,
/// alongside `status`. Purely diagnostic, exactly like [`Session`]: nothing here gates a receiver,
/// a sink or the shred forwarder.
///
/// `device_pk` is deliberately not carried: `device_code` is what an operator reads and the
/// pubkey only lengthens a response served on an unauthenticated surface.
#[derive(Debug, Default, Clone, PartialEq, Eq, Deserialize)]
pub struct DeviceLatency {
    #[serde(default)]
    pub device_code: Option<String>,
    #[serde(default)]
    pub device_ip: Option<String>,
    #[serde(default)]
    pub min_latency_ns: Option<u64>,
    #[serde(default)]
    pub max_latency_ns: Option<u64>,
    #[serde(default)]
    pub avg_latency_ns: Option<u64>,
    #[serde(default)]
    pub reachable: bool,
}

/// Parse `doublezero latency --json`. Soft-fail to an empty vec: this is garnish on a diagnosis,
/// and it must never be able to move what [`parse_status_codes`] decided.
///
/// The document is **located, not assumed to start at byte 0**. The client prints an "a new version
/// is available" notice when it is behind; today that goes to stderr (`client/doublezero/src/main.rs`
/// hands `check_version` a locked stderr) so stdout is clean, but it used to land on stdout and
/// malform exactly this JSON — its own source still carries the note about that. Strict parse
/// first, so the scan only ever runs on output that already failed.
pub fn parse_latency(stdout: &[u8]) -> Vec<DeviceLatency> {
    if let Ok(rows) = serde_json::from_slice(stdout) {
        return rows;
    }
    let Some(start) = stdout.iter().position(|b| *b == b'[') else {
        warn!("could not parse `doublezero latency --json`; reporting no latency data");
        return Vec::new();
    };
    serde_json::from_slice(&stdout[start..]).unwrap_or_else(|e| {
        warn!(%e, "could not parse `doublezero latency --json`; reporting no latency data");
        Vec::new()
    })
}

/// One session from `doublezero status --json`, flattened to the fields an operator reads when a
/// host serves no data: tunnel state, which device it landed on, and the per-group subscription
/// rows. Purely diagnostic — nothing here gates a receiver, a sink or the shred forwarder, so an
/// upstream shape change degrades a diagnosis rather than tearing activations down.
///
/// Every field is optional for that reason: the CLI synthesizes a whole entry when the daemon
/// reports no services (`session_status: "disconnected"`, `tunnel_name: null`, `current_device:
/// "N/A"`, empty `multicast_groups`), and a future version may carry a different subset again.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Session {
    pub session_status: Option<String>,
    pub tunnel_name: Option<String>,
    pub user_type: Option<String>,
    pub current_device: Option<String>,
    pub lowest_latency_device: Option<String>,
    pub metro: Option<String>,
    pub network: Option<String>,
    pub reconciler_enabled: Option<bool>,
    pub multicast_groups: Option<String>,
    pub subscriptions: Vec<SessionSubscription>,
}

/// One row of a session's `subscriptions` array — the per-group view the daemon reports beside the
/// flattened `multicast_groups` string. Reported for diagnosis only; `parse_status_codes` remains
/// the single activation input.
#[derive(Debug, Default, Clone, PartialEq, Eq, Deserialize)]
pub struct SessionSubscription {
    #[serde(default)]
    pub code: String,
    #[serde(default)]
    pub multicast_ip: String,
    #[serde(default)]
    pub publisher: bool,
    #[serde(default)]
    pub subscriber: bool,
}

/// The `session_status` a healthy tunnel reports. The daemon CLI compares against this exact
/// literal itself, and its own synthesized no-services entry reports `"disconnected"` instead —
/// but the diagnosis reports whatever string actually arrived, so an upstream rename degrades to
/// "not the healthy value, here it is" rather than to a wrong verdict.
pub const HEALTHY_SESSION_STATUS: &str = "BGP Session Up";

/// One entry of `doublezero status --json`. `multicast_groups` is the **only** activation input
/// (see [`parse_status_codes`]); every other field here is read by [`parse_status_sessions`] for
/// diagnosis and can never affect what runs.
///
/// Modeled as `Option<Option<String>>` so the **key being absent entirely** (the outer
/// `Option::None`, supplied by `#[serde(default)]`) can never collapse into the **same value** as
/// the key being present with an explicit JSON `null` (`Some(None)`). That distinction is
/// load-bearing: the key present but empty (`null` or `""`) is a real zero-subscription signal,
/// while a document in which **no** entry carries the key at all is a shape this process does not
/// recognize (an upstream rename/removal of the field) and must not be read as "zero
/// subscriptions" (see `parse_status_codes`'s F1 note for why the rule is per-document, not
/// per-entry).
///
/// ⚠️ Naive `Option<Option<T>>` with a bare `#[serde(default)]` does **not** achieve this: serde's
/// `Option<T>` deserializer intercepts a JSON `null` at the *outer* layer and short-circuits
/// straight to the outer `None` (`visit_none`) without ever consulting the inner `Option<String>`
/// — so `null` and "key absent" collapse to the identical outer `None` regardless of nesting depth
/// (a well-known serde gotcha, see serde-rs/serde#984). `deserialize_with = "present_and_null_ok"`
/// is what actually separates them: it only runs at all when the key is present (`#[serde(default)]`
/// supplies the outer `None` before the deserializer is ever invoked otherwise), and it explicitly
/// wraps whatever `Option<String>` the value deserializes to (`null` → `None`, a string → `Some`) in
/// an outer `Some(..)` — so "present" is encoded by the act of the deserializer having run, not by
/// what the value happened to be.
#[derive(Debug, Deserialize)]
struct StatusEntry {
    #[serde(default, deserialize_with = "present_and_null_ok")]
    multicast_groups: Option<Option<String>>,
    #[serde(default)]
    response: Option<StatusResponse>,
    #[serde(default)]
    current_device: Option<String>,
    #[serde(default)]
    lowest_latency_device: Option<String>,
    #[serde(default)]
    metro: Option<String>,
    #[serde(default)]
    network: Option<String>,
    #[serde(default)]
    reconciler_enabled: Option<bool>,
    #[serde(default)]
    subscriptions: Vec<SessionSubscription>,
}

/// The nested `response` block of a status entry, holding the tunnel's own state.
#[derive(Debug, Default, Deserialize)]
struct StatusResponse {
    #[serde(default)]
    doublezero_status: Option<DoubleZeroStatus>,
    #[serde(default)]
    tunnel_name: Option<String>,
    #[serde(default)]
    user_type: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
struct DoubleZeroStatus {
    #[serde(default)]
    session_status: Option<String>,
}

/// Deserialize a present field's value as `T` and wrap it in `Some` unconditionally — the seam that
/// makes "the key was present at all" a fact recorded independently of the value itself (`null`
/// included). Only ever invoked when the key exists, via `#[serde(default, deserialize_with = ...)]`
/// on [`StatusEntry::multicast_groups`] above.
fn present_and_null_ok<'de, D>(deserializer: D) -> Result<Option<Option<String>>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Option::<String>::deserialize(deserializer).map(Some)
}

/// Parse the subscribed group **codes** from `doublezero status --json`. Each `multicast_groups`
/// token is `ROLE:code`; we keep subscriber (`S:`) entries (the bridge only ever receives), strip
/// the role prefix, and tolerate a bare `code` with no prefix.
///
/// Returns `None` when the top-level JSON does not even parse as the expected array-of-entries
/// shape — an upstream CLI output-format change, not a legitimate host state. That distinction
/// matters to the caller (`detect`): a format change must read as `Detected::Unavailable` (fail
/// open, keep the current activations — the same promise fail-open already makes everywhere else),
/// never as "this host is subscribed to nothing," which would tear down every market-data receiver
/// plus (since the channel-departure purge landed) the catalog, book and trade history for every
/// channel this process runs.
///
/// `Some(codes)` — `codes` possibly empty — is the honest, structurally-parsed answer: an IBRL
/// session, or any host truly holding no multicast subscriptions, is a *real* zero-subscription
/// state and must proceed as such, not be conflated with a parse failure.
///
/// **F1:** the likeliest real-world way this parse "fails" is not malformed JSON at all — it is an
/// upstream rename of `multicast_groups` itself, which `serde_json::from_slice` shrugs off
/// entirely (the field is optional) and would, with a plain `Option<String>`, quietly land on
/// `None` → `Some(vec![])` here: a field rename reading as "this host subscribes to nothing,"
/// fleet-wide, the instant the CLI ships it — silently discarding every channel's catalog, books
/// and history via the reconciler's departure purge. A document with **at least one entry** in
/// which **no** entry carries the key is therefore treated exactly like a top-level parse failure:
/// `None`, not an empty list. (A zero-entry document — `[]` — is a real "this host has no
/// sessions" answer and stays `Some(vec![])`.)
///
/// The rule is deliberately per-**document**, not per-entry. ⚠️ **Unverified:** we do not know
/// whether the CLI emits `multicast_groups` for a session that has none (an IBRL session, say);
/// there is no capture of one in this repo, and the shape is an *array*, so a host can report a
/// Multicast session beside an IBRL one. Aborting the whole read on the first entry lacking the
/// key would, if that guess is wrong, return `Unavailable` on **every** tick of such a host — a
/// freshly-started process would then never activate a receiver, never bring up the WS sink and
/// never serve the query API, forever. Skipping the entry instead is safe whichever way the guess
/// falls: an entry that legitimately has no groups contributes no codes either way, and the
/// fleet-wide rename this guards against removes the key from *every* entry at once, which the
/// per-document rule still catches. The one residual case — a host whose *only* entry omits the
/// key legitimately — reports `Unavailable`, i.e. keeps current activations; on such a host there
/// are no market-data subscriptions to activate anyway.
pub fn parse_status_codes(stdout: &[u8]) -> Option<Vec<String>> {
    let entries: Vec<StatusEntry> = match serde_json::from_slice(stdout) {
        Ok(e) => e,
        Err(e) => {
            warn!(%e, "could not parse `doublezero status --json`; reporting Unavailable (not zero subscriptions)");
            return None;
        }
    };
    let entry_count = entries.len();
    let mut key_seen = 0usize;
    let mut out = Vec::new();
    for entry in entries {
        // The outer `None` is the key-absent case (F1). Skip this entry; whether the *document*
        // is unrecognizable is decided after the loop, once it is known that no entry had the key.
        let Some(groups_present) = entry.multicast_groups else {
            continue;
        };
        key_seen += 1;
        // The inner `None` is the key present as explicit JSON `null` — a genuine "no groups"
        // signal once the key exists at all.
        let Some(groups) = groups_present else {
            continue;
        };
        for tok in groups.split(',') {
            let tok = tok.trim();
            if tok.is_empty() {
                continue;
            }
            let code = match tok.split_once(':') {
                // subscriber entry -> the code after the role prefix
                Some((role, code)) if role.eq_ignore_ascii_case("s") => code,
                // publisher (or any other role) -> not a receive subscription; skip
                Some(_) => continue,
                // no role prefix (older CLI) -> treat the whole token as a subscribed code
                None => tok,
            };
            if !code.is_empty() {
                out.push(code.to_string());
            }
        }
    }
    if entry_count > 0 && key_seen == 0 {
        warn!(
            entries = entry_count,
            "no `doublezero status --json` entry carries a multicast_groups key; reporting \
             Unavailable (not zero subscriptions) — a renamed/removed field, not a legitimate \
             empty session"
        );
        return None;
    }
    Some(out)
}

/// The diagnostic half of the same document [`parse_status_codes`] reads: every session's tunnel
/// state, flattened. Deliberately a **second, separate pass** rather than a wider return type on
/// `parse_status_codes` — that function's `Option<Vec<String>>` contract is what gates activation
/// fleet-wide, and a diagnosis must not be able to move it. An unparseable document yields no
/// sessions here (and, independently, `None` there).
pub fn parse_status_sessions(stdout: &[u8]) -> Vec<Session> {
    let entries: Vec<StatusEntry> = match serde_json::from_slice(stdout) {
        Ok(e) => e,
        Err(_) => return Vec::new(),
    };
    entries
        .into_iter()
        .map(|e| {
            let response = e.response.unwrap_or_default();
            Session {
                session_status: response
                    .doublezero_status
                    .unwrap_or_default()
                    .session_status,
                tunnel_name: response.tunnel_name,
                user_type: response.user_type,
                current_device: e.current_device,
                lowest_latency_device: e.lowest_latency_device,
                metro: e.metro,
                network: e.network,
                reconciler_enabled: e.reconciler_enabled,
                multicast_groups: e.multicast_groups.flatten(),
                subscriptions: e.subscriptions,
            }
        })
        .collect()
}

/// Run `doublezero status --json` (always), `doublezero multicast group list --json-compact` (only
/// when `need_group_ips`, i.e. shred sources aren't explicitly overridden), and `doublezero latency
/// --json` (only when `probe_latency` — the caller's cadence decision, see
/// [`crate::ingest::reconcile`]). See [`Detected`] for how the three outcomes are classified.
pub fn detect(need_group_ips: bool, probe_latency: bool) -> Detected {
    let status = match run_cli(&["status", "--json"]) {
        CliOut::Ok(bytes) => bytes,
        CliOut::Missing => return Detected::CliMissing,
        CliOut::Err { detail } => return Detected::Unavailable { detail },
    };
    // `None` here means the JSON didn't even parse as the expected shape (a format change), which
    // is transient/`Unavailable` by the same fail-open rule as every other soft-fail in this
    // module — never read as "this host subscribes to nothing" (see `parse_status_codes`'s doc).
    let Some(codes) = parse_status_codes(&status) else {
        return Detected::Unavailable {
            detail: Some(
                "`doublezero status --json` output did not match the expected shape".to_string(),
            ),
        };
    };
    let sessions = parse_status_sessions(&status);
    let subscribed_codes: HashSet<String> = codes.into_iter().collect();

    // The `latency` read #133 asks for. Useful connected as well as disconnected — connected, it is
    // what shows a *closer* device has appeared since this host chose one — so it is not gated on
    // session state. It is gated on cadence instead (`probe_latency`), because it is active
    // measurement against every device and the thing it reports moves with network topology, not
    // with a 30s poll. A failure degrades to "not probed", never to an `Unavailable` tick: this
    // cannot be allowed to move activation, and it runs only after the codes are already decided.
    let latency = match probe_latency {
        false => None,
        true => match run_cli_bounded(&["latency", "--json"], LATENCY_PROBE_TIMEOUT) {
            CliOut::Ok(bytes) => Some(parse_latency(&bytes)),
            _ => None,
        },
    };

    // The group list is only needed to resolve shred-group IPs (market-data IPs come from FEEDS).
    // A failure here doesn't invalidate the status-based market-data/WS gating, so it degrades to an
    // empty map (shred sources just won't resolve this tick) rather than an `Unavailable`.
    let code_ip = if need_group_ips {
        match run_cli(&["multicast", "group", "list", "--json-compact"]) {
            CliOut::Ok(bytes) => parse_group_code_ips(&bytes).into_iter().collect(),
            _ => HashMap::new(),
        }
    } else {
        HashMap::new()
    };

    Detected::Ok(HostSubs {
        subscribed_codes,
        code_ip,
        sessions,
        latency,
    })
}

impl HostSubs {
    /// The subset of `enabled` feeds whose group `code` this host is subscribed to.
    pub fn market_data_feeds<'a>(&self, enabled: &'a [Feed]) -> Vec<&'a Feed> {
        enabled
            .iter()
            .filter(|f| self.subscribed_codes.contains(f.code))
            .collect()
    }

    /// Subscribed group codes matching `prefix` (the shred groups, `edge-solana-`), resolved to
    /// `ip:port` via the group-list map. Sorted for deterministic diffing. A subscribed group with
    /// no known IP is warned about and skipped.
    pub fn shred_sources(&self, prefix: &str, port: u16) -> Vec<SocketAddrV4> {
        let mut out: Vec<SocketAddrV4> = self
            .subscribed_codes
            .iter()
            .filter(|c| c.starts_with(prefix))
            .filter_map(|code| match self.code_ip.get(code) {
                Some(ip) => Some(SocketAddrV4::new(*ip, port)),
                None => {
                    warn!(%code, "subscribed shred group has no multicast IP in `multicast group list`; skipping");
                    None
                }
            })
            .collect();
        out.sort();
        out
    }
}

/// Result of a single `doublezero` shell-out, distinguishing "binary absent" (fail open) from a
/// runtime error (transient) so [`detect`] can classify the outcome.
enum CliOut {
    Ok(Vec<u8>),
    /// `detail` is the tail of what the CLI printed (stderr first), so a caller can report *why*
    /// rather than only that something failed — "Please start the doublezerod service." is the
    /// whole answer on a host whose daemon is down.
    Err {
        detail: Option<String>,
    },
    Missing,
}

/// How much of a failing `doublezero` invocation's output is kept for reporting. Enough for the
/// one-line bail messages the daemon CLI actually emits, bounded so a runaway backtrace can't grow
/// the diagnostics response without limit.
const MAX_CLI_DETAIL: usize = 2048;

/// The tail of `bytes` as lossy UTF-8, trimmed, capped at [`MAX_CLI_DETAIL`]; `None` if empty.
fn output_tail(bytes: &[u8]) -> Option<String> {
    let text = String::from_utf8_lossy(bytes);
    let text = text.trim();
    if text.is_empty() {
        return None;
    }
    // Byte-count the tail, then snap forward to a char boundary so a multi-byte sequence is never
    // split (`String::from_utf8_lossy` already replaced invalid input, so the boundary exists).
    let start = text.len().saturating_sub(MAX_CLI_DETAIL);
    let start = (start..text.len())
        .find(|i| text.is_char_boundary(*i))
        .unwrap_or(text.len());
    Some(text[start..].to_string())
}

/// A `doublezero latency` probe is killed after this long.
///
/// `status` and `multicast group list` are cheap local reads of the daemon; this one is **active
/// measurement against every device**, and every one of them runs inline in the reconciler's tick
/// (`tick().await` then `sleep(refresh)`). An unbounded stall there is not just a missing
/// diagnostic: no died receiver is respawned, tape ownership never moves, the WS sink and shred
/// forwarder never reconcile, and `checked_at_unix` freezes — degrading the process on exactly the
/// broken host this read exists for. Generous next to a probe that normally answers in about a
/// second; it exists so a stall has an end, not to pace anything.
pub const LATENCY_PROBE_TIMEOUT: Duration = Duration::from_secs(20);

/// How often [`wait_bounded`] re-checks a running child. Short enough not to add meaningfully to a
/// fast probe, long enough not to spin.
const WAIT_POLL_INTERVAL: Duration = Duration::from_millis(50);

/// [`run_cli`] with a deadline — see [`LATENCY_PROBE_TIMEOUT`] for why only this caller needs one.
///
/// stdin is `/dev/null` so a verb that ever prompted could not block on a descriptor inherited from
/// the bridge. A child that fills its pipe buffer blocks instead of exiting and is therefore killed
/// at the deadline rather than read; `latency` emits a few hundred bytes per device, far inside the
/// buffer, and the degradation is a bounded kill either way.
fn run_cli_bounded(args: &[&str], timeout: Duration) -> CliOut {
    use std::process::Stdio;

    let mut child = match std::process::Command::new("doublezero")
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
    {
        Ok(c) => c,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return CliOut::Missing,
        Err(e) => {
            warn!(?args, %e, "could not run `doublezero`");
            return CliOut::Err {
                detail: Some(e.to_string()),
            };
        }
    };
    if let Err(detail) = wait_bounded(&mut child, timeout) {
        warn!(?args, %detail, "`doublezero` did not finish before its deadline");
        return CliOut::Err {
            detail: Some(detail),
        };
    }
    // The child has already exited, so reading its pipes cannot block on a live writer.
    match child.wait_with_output() {
        Ok(o) if o.status.success() => CliOut::Ok(o.stdout),
        Ok(o) => {
            warn!(?args, status = %o.status, "`doublezero` exited non-zero");
            CliOut::Err {
                detail: output_tail(&o.stderr).or_else(|| output_tail(&o.stdout)),
            }
        }
        Err(e) => CliOut::Err {
            detail: Some(e.to_string()),
        },
    }
}

/// Wait for `child` up to `timeout`, killing it and reporting why if it overruns. Split out of
/// [`run_cli_bounded`] so a test can drive it with a short deadline against a real never-exiting
/// process — the behaviour that matters is the kill, not the policy number.
fn wait_bounded(child: &mut std::process::Child, timeout: Duration) -> Result<(), String> {
    let deadline = Instant::now() + timeout;
    loop {
        match child.try_wait() {
            Ok(Some(_)) => return Ok(()),
            // The child's status is unknowable; reap what we can rather than spin on the same
            // error until the deadline.
            Err(e) => {
                let _ = child.kill();
                let _ = child.wait();
                return Err(format!("could not wait on the child process: {e}"));
            }
            Ok(None) if Instant::now() >= deadline => {
                let _ = child.kill();
                let _ = child.wait();
                return Err(format!(
                    "killed after {}s without exiting",
                    timeout.as_secs()
                ));
            }
            Ok(None) => std::thread::sleep(WAIT_POLL_INTERVAL),
        }
    }
}

fn run_cli(args: &[&str]) -> CliOut {
    match std::process::Command::new("doublezero").args(args).output() {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => CliOut::Missing,
        Err(e) => {
            warn!(?args, %e, "could not run `doublezero`");
            CliOut::Err {
                detail: Some(e.to_string()),
            }
        }
        Ok(o) if !o.status.success() => {
            warn!(
                ?args,
                status = %o.status,
                stderr = %String::from_utf8_lossy(&o.stderr).trim(),
                "`doublezero` exited non-zero"
            );
            CliOut::Err {
                // stderr is where every `eyre::bail!` lands; fall back to stdout for a CLI that
                // reports its refusal there instead.
                detail: output_tail(&o.stderr).or_else(|| output_tail(&o.stdout)),
            }
        }
        Ok(o) => CliOut::Ok(o.stdout),
    }
}

#[cfg(test)]
// A real `doublezero status --json` capture from a host subscribed to both shred and
// market-data groups (the field that matters is `multicast_groups`).
pub(crate) const STATUS_JSON: &str = r#"[
  {
    "response": {
      "doublezero_status": {"session_status": "BGP Session Up", "last_session_update": 1782920453},
      "tunnel_name": "doublezero1",
      "user_type": "Multicast"
    },
    "reconciler_enabled": true,
    "current_device": "tyo002-dz002",
    "network": "mainnet-beta",
    "multicast_groups": "S:edge-solana-root,S:edge-solana-retrans-apac,S:edge-solana-shreds,S:tiredsolid,S:scottsdale"
  }
]"#;

#[cfg(test)]
/// The shape `doublezero status --json` reports on the host of #133: the container is up but
/// the tunnel never came up, so the daemon reports no services and the CLI synthesizes this
/// whole entry (`status.rs`'s no-services branch — `session_status: "disconnected"`,
/// `tunnel_name: null`, the three `"N/A"` placeholders, an empty `multicast_groups`).
pub(crate) const DISCONNECTED_STATUS_JSON: &str = r#"[
  {
    "response": {
      "doublezero_status": {"session_status": "disconnected", "last_session_update": null},
      "tunnel_name": null,
      "tunnel_src": null,
      "tunnel_dst": null,
      "doublezero_ip": null,
      "user_type": null
    },
    "reconciler_enabled": true,
    "tenant": "",
    "current_device": "N/A",
    "lowest_latency_device": "N/A",
    "metro": "N/A",
    "network": "mainnet-beta",
    "multicast_groups": "",
    "subscriptions": []
  }
]"#;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ingest::feeds::feeds;

    fn codes(json: &str) -> HashSet<String> {
        parse_status_codes(json.as_bytes())
            .expect("must parse for this fixture")
            .into_iter()
            .collect()
    }

    #[test]
    fn parses_subscribed_codes_from_real_status() {
        let got = codes(STATUS_JSON);
        assert_eq!(
            got,
            [
                "edge-solana-root",
                "edge-solana-retrans-apac",
                "edge-solana-shreds",
                "tiredsolid",
                "scottsdale",
            ]
            .iter()
            .map(|s| s.to_string())
            .collect::<HashSet<_>>()
        );
    }

    #[test]
    fn keeps_subscriber_skips_publisher() {
        let json = r#"[{"multicast_groups":"S:tiredsolid,P:mine,s:scottsdale"}]"#;
        // Both S: (case-insensitive) kept, P: dropped.
        assert_eq!(
            codes(json),
            codes(r#"[{"multicast_groups":"S:tiredsolid,S:scottsdale"}]"#)
        );
    }

    #[test]
    fn tolerates_bare_codes_and_whitespace() {
        let json = r#"[{"multicast_groups":" tiredsolid , S:scottsdale ,"}]"#;
        assert_eq!(
            codes(json),
            codes(r#"[{"multicast_groups":"S:tiredsolid,S:scottsdale"}]"#)
        );
    }

    /// A well-formed response reporting no multicast groups at all — the key **present** as an
    /// explicit `null` or empty string — is a **real** zero-subscription state: `Some(vec![])`,
    /// never `None`. Distinct from both
    /// `no_entry_carrying_a_multicast_groups_key_reports_none_not_zero_subscriptions` (the key
    /// present vs. absent — F1) and `unparseable_json_reports_none_not_an_empty_list` (malformed
    /// JSON) below on purpose — a test covering only one of these cannot tell a
    /// `None`-vs-`Some(empty)` regression apart, which is exactly the bug this group of tests
    /// exists to catch.
    #[test]
    fn a_well_formed_response_with_no_groups_reports_some_empty_not_none() {
        assert_eq!(
            parse_status_codes(br#"[{"response":{"user_type":"IBRL"},"multicast_groups":null}]"#),
            Some(Vec::new()),
            "the key present as null is a legitimate empty session"
        );
        assert_eq!(
            parse_status_codes(br#"[{"multicast_groups":""}]"#),
            Some(Vec::new())
        );
        assert_eq!(
            parse_status_codes(br#"[{"multicast_groups":null}]"#),
            Some(Vec::new())
        );
        assert_eq!(
            parse_status_codes(b"[]"),
            Some(Vec::new()),
            "an empty array of entries is also a legitimate zero-subscription response"
        );
        // The key present as `null` is what makes the document recognized, even when a sibling
        // entry has no key at all: "present" is the key existing, not the value being non-empty.
        assert_eq!(
            parse_status_codes(br#"[{"response":{"user_type":"IBRL"}},{"multicast_groups":null}]"#),
            Some(Vec::new()),
            "one entry carrying the key as null is enough for the document to be recognized"
        );
    }

    /// The other branch: the JSON does not even parse as the expected array-of-entries shape — an
    /// upstream CLI output-format change, not a legitimate host state. Must report `None` so
    /// `detect` returns `Detected::Unavailable` (fail open, keep current activations) rather than
    /// reading the format change as "this host subscribes to nothing" and, since the
    /// channel-departure purge landed, tearing down the catalog/book/history for every channel this
    /// process runs.
    #[test]
    fn unparseable_json_reports_none_not_an_empty_list() {
        assert_eq!(parse_status_codes(b""), None);
        assert_eq!(parse_status_codes(b"not json"), None);
        // A JSON object, not an array — the same "wrong shape" case, just a different flavor of it.
        assert_eq!(parse_status_codes(b"{\"multicast_groups\":\"S:x\"}"), None);
    }

    /// F1, the finding this round exists for: a document whose entries *parse fine* but in which
    /// **no entry carries the `multicast_groups` key** — modeling an upstream field rename or
    /// removal, which hits every entry at once — must report `None`, exactly like
    /// `unparseable_json_reports_none_not_an_empty_list` above, and must NOT be conflated with
    /// `a_well_formed_response_with_no_groups_reports_some_empty_not_none`, whose fixtures all
    /// carry the key (as `null` or `""`). A fixture that only ever omits the key entirely could not
    /// tell "the field was renamed" apart from "the field legitimately holds nothing" — these two
    /// tests, one per case, are what make that distinction real.
    ///
    /// The multi-entry fixture is the one that pins the rule as **per document**: it is the shape
    /// that separates this from
    /// `a_mixed_document_parses_and_returns_the_carrying_entrys_codes` below, where an entry
    /// without the key sits beside one that has it.
    #[test]
    fn no_entry_carrying_a_multicast_groups_key_reports_none_not_zero_subscriptions() {
        // Well-formed JSON, valid entry object, but the key itself is not present at all.
        assert_eq!(
            parse_status_codes(br#"[{"response":{"user_type":"IBRL"}}]"#),
            None,
            "a document whose only entry has no multicast_groups key must not silently read as \
             zero subscriptions"
        );
        // Two entries, neither carrying the key — the fleet-wide rename shape, where *every*
        // session's entry loses the field at once.
        assert_eq!(
            parse_status_codes(
                br#"[{"current_device":"tyo002-dz002"},{"response":{"user_type":"IBRL"}}]"#
            ),
            None,
            "no entry carrying the key is an unrecognized document, however many entries it has"
        );
        // The specific real-world shape this guards against: the field renamed rather than absent
        // outright — its replacement present under a different name changes nothing, since the
        // *old* name is still the one this process reads.
        assert_eq!(
            parse_status_codes(br#"[{"multicastGroups":"S:tiredsolid"}]"#),
            None,
            "a renamed multicast_groups field must not silently parse as zero subscriptions"
        );
    }

    /// The narrowing that keeps the rule above from hard-downing a host: `doublezero status --json`
    /// reports an **array** of sessions, and it is unverified whether a session with no multicast
    /// groups emits the key at all. So one entry lacking the key must not abort the read — the
    /// entry is skipped and the carrying entry's codes are returned. Aborting on the first
    /// key-less entry instead makes such a host report `Unavailable` on every tick, so a freshly
    /// started process never activates a receiver, the WS sink or the query API.
    ///
    /// Asserts the **codes**, not merely that no error came back: reading the carrying entry but
    /// dropping its groups would be just as wrong, and both orderings are covered so an
    /// implementation that only inspects the first entry fails too.
    #[test]
    fn a_mixed_document_parses_and_returns_the_carrying_entrys_codes() {
        let expect: HashSet<String> = ["tiredsolid", "scottsdale"]
            .iter()
            .map(|s| s.to_string())
            .collect();
        // Key-less entry first — the ordering the abort-on-first-entry rule got wrong.
        assert_eq!(
            parse_status_codes(
                br#"[{"response":{"user_type":"IBRL"}},{"response":{"user_type":"Multicast"},"multicast_groups":"S:tiredsolid,S:scottsdale"}]"#
            )
            .expect("a key-less entry beside a carrying one must not abort the read")
            .into_iter()
            .collect::<HashSet<_>>(),
            expect,
            "the carrying entry's codes must survive an entry that has no key"
        );
        // ...and the other way round, so an implementation that only consults the first entry
        // fails here too.
        assert_eq!(
            parse_status_codes(
                br#"[{"multicast_groups":"S:tiredsolid,S:scottsdale"},{"current_device":"tyo002-dz002"}]"#
            )
            .expect("a key-less entry beside a carrying one must not abort the read")
            .into_iter()
            .collect::<HashSet<_>>(),
            expect
        );
    }

    fn subs(codes: &[&str], code_ip: &[(&str, Ipv4Addr)]) -> HostSubs {
        HostSubs {
            subscribed_codes: codes.iter().map(|s| s.to_string()).collect(),
            code_ip: code_ip.iter().map(|(c, ip)| (c.to_string(), *ip)).collect(),
            sessions: Vec::new(),
            latency: None,
        }
    }

    #[test]
    fn market_data_feeds_match_by_code() {
        let enabled: &[Feed] = feeds();

        // Subscribed to Hyperliquid's native top-of-book group only -> that one row: its
        // market-by-order sibling rides a group of its own now, and the XYZ rows are another
        // universe. Not Phoenix.
        let hl = subs(&["edge-hyper-hl-tob", "edge-solana-shreds"], &[]);
        let got = hl.market_data_feeds(enabled);
        assert_eq!(got.len(), 1);
        assert_eq!((got[0].venue, got[0].category), ("HYPERLIQUID", "hl-perps"));

        // Subscribed to Phoenix's top-of-book group only -> that row, not the MBP sibling.
        let px = subs(&["edge-phoenix-tob"], &[]);
        let got = px.market_data_feeds(enabled);
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].venue, "PHOENIX");

        // Shreds-only host -> no market-data feeds.
        let shreds_only = subs(&["edge-solana-shreds", "edge-solana-root"], &[]);
        assert!(shreds_only.market_data_feeds(enabled).is_empty());
    }

    #[test]
    fn shred_sources_resolve_subscribed_prefix_to_ips() {
        let s = subs(
            &["edge-solana-shreds", "edge-solana-root", "tiredsolid"],
            &[
                ("edge-solana-shreds", Ipv4Addr::new(233, 84, 178, 1)),
                ("edge-solana-root", Ipv4Addr::new(233, 84, 178, 5)),
                ("tiredsolid", Ipv4Addr::new(233, 84, 178, 15)),
            ],
        );
        let got = s.shred_sources("edge-solana-", 7733);
        assert_eq!(
            got,
            vec![
                SocketAddrV4::new(Ipv4Addr::new(233, 84, 178, 1), 7733),
                SocketAddrV4::new(Ipv4Addr::new(233, 84, 178, 5), 7733),
            ]
        );
    }

    #[test]
    fn shred_source_without_ip_is_skipped() {
        // Subscribed to a shred group whose IP the group list didn't provide -> skipped, not panicked.
        let s = subs(&["edge-solana-shreds"], &[]);
        assert!(s.shred_sources("edge-solana-", 7733).is_empty());
    }

    // ---------------------------------------------------------------------------------------------
    // The diagnostic pass. The rule these pin: it is strictly *additive* — reading the session
    // fields must not move `parse_status_codes`, which is the only thing that decides what runs.
    // ---------------------------------------------------------------------------------------------

    /// The #133 capture parses as a real zero-subscription answer (`Some(vec![])`, so the
    /// reconciler correctly runs nothing) **and** yields the tunnel state that explains why. Both
    /// halves in one test on purpose: the whole point is that a disconnected host is not an
    /// `Unavailable` host, and reading the second must not have changed the first.
    #[test]
    fn the_disconnected_capture_parses_as_zero_subscriptions_and_reports_why() {
        assert_eq!(
            parse_status_codes(DISCONNECTED_STATUS_JSON.as_bytes()),
            Some(Vec::new()),
            "an empty multicast_groups is a real zero-subscription state, not a parse failure"
        );
        let sessions = parse_status_sessions(DISCONNECTED_STATUS_JSON.as_bytes());
        assert_eq!(sessions.len(), 1);
        assert_eq!(sessions[0].session_status.as_deref(), Some("disconnected"));
        assert_ne!(
            sessions[0].session_status.as_deref(),
            Some(HEALTHY_SESSION_STATUS)
        );
        assert_eq!(sessions[0].tunnel_name, None);
        assert_eq!(sessions[0].current_device.as_deref(), Some("N/A"));
        assert_eq!(sessions[0].network.as_deref(), Some("mainnet-beta"));
    }

    /// The connected capture's nested `response.doublezero_status.session_status` reaches the
    /// flattened `Session`, alongside the top-level device/network fields.
    #[test]
    fn the_connected_capture_reports_a_healthy_session() {
        let sessions = parse_status_sessions(STATUS_JSON.as_bytes());
        assert_eq!(sessions.len(), 1);
        assert_eq!(
            sessions[0].session_status.as_deref(),
            Some(HEALTHY_SESSION_STATUS)
        );
        assert_eq!(sessions[0].tunnel_name.as_deref(), Some("doublezero1"));
        assert_eq!(sessions[0].user_type.as_deref(), Some("Multicast"));
        assert_eq!(sessions[0].current_device.as_deref(), Some("tyo002-dz002"));
        assert_eq!(sessions[0].reconciler_enabled, Some(true));
    }

    /// A document carrying none of the new fields still parses to a session (all-`None`) rather
    /// than being dropped — and, critically, still returns the same codes. Version skew in either
    /// direction degrades the diagnosis, never the activation.
    #[test]
    fn a_document_missing_every_session_field_still_parses_and_still_returns_its_codes() {
        let json = br#"[{"multicast_groups":"S:tiredsolid"}]"#;
        assert_eq!(
            parse_status_codes(json),
            Some(vec!["tiredsolid".to_string()])
        );
        let sessions = parse_status_sessions(json);
        assert_eq!(sessions.len(), 1);
        assert_eq!(
            sessions[0],
            Session {
                multicast_groups: Some("S:tiredsolid".to_string()),
                ..Session::default()
            }
        );
    }

    /// The diagnostic pass never reports a session it could not parse — an unparseable document is
    /// an empty list here, and independently `None` (`Unavailable`) there.
    #[test]
    fn an_unparseable_document_yields_no_sessions() {
        assert!(parse_status_sessions(b"not json").is_empty());
        assert!(parse_status_sessions(b"").is_empty());
    }

    /// The `subscriptions` array rides through for reporting. It is deliberately **not** an
    /// activation input — `parse_status_codes` reads `multicast_groups` and nothing else — so this
    /// asserts both: the rows are reported, and a document whose `subscriptions` disagree with
    /// `multicast_groups` still activates on `multicast_groups` alone.
    #[test]
    fn subscription_rows_are_reported_but_never_gate_activation() {
        let json = br#"[{"multicast_groups":"S:tiredsolid",
            "subscriptions":[{"code":"scottsdale","multicast_ip":"233.84.178.15","subscriber":true,"publisher":false}]}]"#;
        assert_eq!(
            parse_status_codes(json),
            Some(vec!["tiredsolid".to_string()]),
            "activation must key on multicast_groups alone, never the subscriptions array"
        );
        let sessions = parse_status_sessions(json);
        assert_eq!(sessions[0].subscriptions.len(), 1);
        assert_eq!(sessions[0].subscriptions[0].code, "scottsdale");
        assert!(sessions[0].subscriptions[0].subscriber);
    }

    /// A real `doublezero latency --json` capture, **including the two-line version notice the
    /// client prints above the JSON when it is behind**. That preamble is exactly why
    /// `parse_latency` locates the document instead of assuming it starts at byte 0.
    const LATENCY_JSON_WITH_NOTICE: &str = r#"A new version of the client is available: 0.33.0 -> 0.35.0
We recommend updating to the latest version for the best experience.
[
  {
    "device_pk": "ETdwWpdQ7fXDHH5ea8feMmWxnZZvSKi4xDvuEGcpEvq3",
    "device_code": "dz-ny5-sw01",
    "device_ip": "137.239.213.170",
    "min_latency_ns": 18379306,
    "max_latency_ns": 26375145,
    "avg_latency_ns": 21267917,
    "reachable": true
  },
  {
    "device_pk": "2hPMFJHh5BPX42ygBvuYYJfCv9q7g3rRR3ZRsUgtaqUi",
    "device_code": "dz-ny7-sw01",
    "device_ip": "137.239.213.192",
    "min_latency_ns": 18656333,
    "max_latency_ns": 21151629,
    "avg_latency_ns": 19979918,
    "reachable": false
  }
]"#;

    /// The capture parses whole, and the unknown `device_pk` is ignored rather than rejected —
    /// same additive-change rule the rest of this module follows.
    #[test]
    fn the_latency_capture_parses_past_the_version_notice() {
        let rows = parse_latency(LATENCY_JSON_WITH_NOTICE.as_bytes());
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].device_code.as_deref(), Some("dz-ny5-sw01"));
        assert_eq!(rows[0].device_ip.as_deref(), Some("137.239.213.170"));
        assert_eq!(rows[0].avg_latency_ns, Some(21_267_917));
        assert!(rows[0].reachable);
        assert!(!rows[1].reachable, "reachable must not default to true");
    }

    /// The same document with no preamble takes the strict path and gives the identical result —
    /// the scan is a fallback, not the normal route.
    #[test]
    fn a_latency_document_with_no_preamble_parses_identically() {
        let bare = &LATENCY_JSON_WITH_NOTICE[LATENCY_JSON_WITH_NOTICE.find('[').unwrap()..];
        assert_eq!(
            parse_latency(bare.as_bytes()),
            parse_latency(LATENCY_JSON_WITH_NOTICE.as_bytes())
        );
    }

    /// Garbage is no latency data, never a panic and never an error that could reach the tick's
    /// activation decision.
    #[test]
    fn unparseable_latency_output_degrades_to_nothing() {
        assert!(parse_latency(b"Please start the doublezerod service.").is_empty());
        assert!(parse_latency(b"").is_empty());
        assert!(parse_latency(b"[{\"device_code\": ").is_empty());
    }

    /// The bound that stops a stalled probe wedging the reconciler's tick. Driven against a real
    /// `sleep` with the deadline swapped for a short one — the 20s constant is a policy number, and
    /// the behaviour under test is the kill.
    ///
    /// Skipped where `/bin/sh` isn't spawnable; the fixture needs a real process that ignores EOF
    /// on stdin, which no stub can stand in for.
    #[test]
    fn a_child_that_never_exits_is_killed_and_the_wait_returns() {
        let mut child = match std::process::Command::new("/bin/sh")
            .args(["-c", "sleep 60"])
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .spawn()
        {
            Ok(c) => c,
            Err(_) => return,
        };
        let start = Instant::now();
        let outcome = wait_bounded(&mut child, Duration::from_millis(300));
        let detail = outcome.expect_err("an overrunning child must not report success");
        assert!(detail.contains("killed after"), "{detail}");
        assert!(
            start.elapsed() < Duration::from_secs(10),
            "the wait must be bounded, not the child's own 60s"
        );
    }

    /// The ordinary path still returns promptly and reports success.
    #[test]
    fn a_child_that_exits_is_waited_for_normally() {
        let mut child = match std::process::Command::new("/bin/sh")
            .args(["-c", "exit 0"])
            .stdin(std::process::Stdio::null())
            .spawn()
        {
            Ok(c) => c,
            Err(_) => return,
        };
        assert!(wait_bounded(&mut child, Duration::from_secs(10)).is_ok());
    }

    /// The tail helper keeps the end of a long message (that is where a bail line lands), bounds
    /// it, and never splits a multi-byte character.
    #[test]
    fn the_output_tail_is_bounded_and_char_safe() {
        assert_eq!(output_tail(b"  \n "), None);
        assert_eq!(
            output_tail(b"Please start the doublezerod service.\n").as_deref(),
            Some("Please start the doublezerod service.")
        );
        // A 3-byte char is what actually exercises the boundary snap: the cut sits at
        // `len - MAX_CLI_DETAIL`, and with an even-byte char both are even, so it lands on a
        // boundary and the snap is dead code the test can't tell is missing. `€` puts the cut one
        // byte inside a sequence, so deleting the snap panics here instead of passing.
        let long = "€".repeat(MAX_CLI_DETAIL);
        assert!(
            !long.is_char_boundary(long.len() - MAX_CLI_DETAIL),
            "the fixture must cut mid-character or it proves nothing"
        );
        let tail = output_tail(long.as_bytes()).expect("non-empty");
        assert!(tail.len() <= MAX_CLI_DETAIL);
        assert!(tail.chars().all(|c| c == '€'));
    }
}
