#!/usr/bin/env bash
#
# DoubleZero Edge Connect installer
# ---------------------------------
# Served from https://get.doublezero.xyz/connect and run as:
#
#     curl -fsSL https://get.doublezero.xyz/connect | bash
#
# It checks for Docker (offering to install it), preps the host for GRE, loads the
# access secret, runs the edge-connect bridge container
# (ghcr.io/malbeclabs/doublezero-edge-connect, pinned by digest), runs
# `doublezero connect multicast`, and then serves normalized DZ Edge quotes over a
# WebSocket (127.0.0.1:8081). The image bundles doublezerod + the doublezero CLI (it is built
# on the thin client image), so this one container both joins the network and runs
# the bridge.
#
# Attendantless: the only input is the access secret. Provide it via DZ_SECRET to
# run with no prompts at all; otherwise you're prompted once. Everything else has
# a default.
#
# Env vars:
#   DZ_SECRET=<DZ_token|path> base64 keypair token (always prefixed with 'DZ_')
#                             OR a path to a keypair file. If set, runs non-interactively.
#   DZ_ENV=testnet|devnet|mainnet-beta   default: mainnet-beta
#   DZ_IMAGE=<image ref>                 default: the mainnet-beta image, pinned by digest below.
#                                        A tag here runs whatever it points at, unchecked.
#   DZ_NAME=doublezero-edge-connect      container name
#   DZ_FEEDS=<venue,venue>               optional: narrow ingested venues (default: all)
#   DZ_ASSUME_YES=1                      skip confirmation prompts (e.g. Docker install) -- also
#                                        implies "yes" to the doublezero-edge CLI offer below
#   DZ_INSTALL_CLI=1|0                   answer the doublezero-edge CLI install prompt
#                                        non-interactively (1=install, 0=skip)
#   DZ_STOP_HOST_DAEMON=1|0              answer the "stop the host doublezerod" prompt
#                                        non-interactively (1=stop it, 0=leave it and abort)
#   DZ_CLIENT_IP=<ipv4>                  override the public IP used by the access-pass pre-check
#   DZ_LEDGER_RPC_URL=<url>              override the DoubleZero ledger RPC used by the pre-check
#
# Any other bridge env var set in the environment is relayed straight to the container
# (WS_*, HL_WS_BIND, BINANCE_WS_BIND, KALSHI_WS_BIND, DZ_IFACE, DZ_SHRED_*, METRICS_BIND, DZ_CHANNELS, DZ_ADMIN_BIND, DZ_FEED_REGISTRY[_URL],
# RUST_LOG, ...), so every binary feature can be tuned from the one-liner, e.g.:
#   WS_BIND=0.0.0.0:8081 curl -fsSL https://get.doublezero.xyz/connect | bash   # serve engines on other hosts
#
# Two of those need a second look before you set them:
#   DZ_FEED_REGISTRY=<path>  is read INSIDE the container. This script requires an absolute path
#                            that also exists on THIS host, and bind-mounts it read-only at that
#                            identical container-side path -- an unreadable path aborts before any
#                            container starts, rather than being passed through to silently resolve
#                            to nothing.
#   DZ_ADMIN_BIND=<host:port> the bridge binds GET/POST /admin/channels -- the one runtime-MUTATION
#                            path in the bridge (lets DZ_CHANNELS be replaced without a restart) --
#                            at 127.0.0.1:9098 by default; set this only to override that address.
#                            It has NO authentication, and under this
#                            container's --network host a wildcard bind is genuinely reachable from
#                            the network, so if you override the default, stay on loopback, e.g.
#                            DZ_ADMIN_BIND=127.0.0.1:9099; a non-loopback value is only warned about,
#                            never blocked.
#
# A DZ_-token-derived keypair is injected straight into the container and is never
# written to the host disk; a keypair supplied as a file path is bind-mounted
# read-only. Either way the plaintext key is not printed.
#
# NOTE: connecting requires the host's public IP to have an access pass / allowlisted
# user onchain for the chosen environment. That provisioning is a separate step; if
# `connect` reports an access-pass error, the rest of the setup is still in place.

set -euo pipefail

# ----------------------------------------------------------------------------
# config / defaults
# ----------------------------------------------------------------------------
# The image is pinned by digest, which names exact bytes, so whoever can move the :mainnet-beta tag
# cannot change what a new install runs. Only a change to this line can, and this script reaches
# get.doublezero.xyz only from main. A mainnet-beta release updates it.
# :mainnet-beta on 2026-12-20: revision de0ad6e, doublezero client 0.53.0-1, linux/amd64.
DZ_IMAGE_PINNED="ghcr.io/malbeclabs/doublezero-edge-connect@sha256:72097355df8ca8a5fa3f346d5d0ddcd59b05ee7f3723c1b39270ce9555562ead"
DZ_IMAGE="${DZ_IMAGE:-$DZ_IMAGE_PINNED}"
DZ_NAME="${DZ_NAME:-doublezero-edge-connect}"
DZ_ENV="${DZ_ENV:-mainnet-beta}"
DZ_SECRET="${DZ_SECRET:-}"
DZ_FEEDS="${DZ_FEEDS:-}"
DZ_ASSUME_YES="${DZ_ASSUME_YES:-0}"
DZ_INSTALL_CLI="${DZ_INSTALL_CLI:-}"
DZ_STOP_HOST_DAEMON="${DZ_STOP_HOST_DAEMON:-}"
KEYPAIR_DEST="/root/.config/doublezero/id.json"   # client's default keypair path (container runs as root)
LIVENESS_UDP_PORT=44880
WS_PORT=8081                                       # bridge WebSocket (PROTOCOL.md)
RECV_BUF_MAX=268435456                             # recommended net.core.rmem_max for bursty feeds
CONNECT_BACKOFF=(15 30 45)                         # seconds between `doublezero connect` tries
CONNECT_ATTEMPTS=$(( ${#CONNECT_BACKOFF[@]} + 1 )) # one more try than gaps (a cold daemon loses the first)
SESSION_POLL_TRIES=20                              # ~1s-apart probes; a session can come up seconds after connect returns

# ----------------------------------------------------------------------------
# pretty output + prompts (read from the terminal, not the curl pipe)
# ----------------------------------------------------------------------------
if [ -t 1 ]; then BOLD=$'\033[1m'; RED=$'\033[31m'; YEL=$'\033[33m'; GRN=$'\033[32m'; RST=$'\033[0m'
else BOLD=; RED=; YEL=; GRN=; RST=; fi
info() { printf '%s==>%s %s\n' "$GRN" "$RST" "$*"; }
warn() { printf '%s!! %s%s\n' "$YEL" "$*" "$RST" >&2; }
die()  { printf '%sxx %s%s\n' "$RED" "$*" "$RST" >&2; exit 1; }

# Visual countdown so a freshly-started daemon can finish probing devices before
# we connect. A cold daemon pulls a device list to ping, and `doublezero connect
# multicast` otherwise races that probe and times out. REVISIT: drop this once
# `connect` waits for the daemon itself. Animates on a TTY; under `curl | bash`
# with no terminal it just sleeps.
spin_sleep() {
  secs="$1"; msg="$2"
  if [ -t 1 ]; then
    frames='|/-\'
    for n in $(seq "$secs" -1 1); do
      for k in 1 2 3 4 5; do
        f=$(printf '%s' "$frames" | cut -c "$(( (k - 1) % 4 + 1 ))")
        printf '\r%s==>%s %s %s (%2ss) ' "$GRN" "$RST" "$msg" "$f" "$n"
        sleep 0.2
      done
    done
    printf '\r%s==>%s %s done       \n' "$GRN" "$RST" "$msg"
  else
    info "$msg (waiting ${secs}s)"
    sleep "$secs"
  fi
}

# /dev/tty so prompts work under `curl | bash` (where stdin is the script)
TTY=/dev/tty
ask() {  # ask "Question" "default" -> echoes answer
  local q="$1" def="${2:-}" ans=""
  if [ ! -r "$TTY" ]; then echo "$def"; return; fi
  if [ -n "$def" ]; then printf '%s%s%s [%s]: ' "$BOLD" "$q" "$RST" "$def" >"$TTY"
  else printf '%s%s%s: ' "$BOLD" "$q" "$RST" >"$TTY"; fi
  read -r ans <"$TTY" || true
  echo "${ans:-$def}"
}
confirm() {  # confirm "Question" -> returns 0 if yes
  [ "$DZ_ASSUME_YES" = 1 ] && return 0
  [ -r "$TTY" ] || return 1
  local ans; printf '%s%s%s [y/N]: ' "$BOLD" "$1" "$RST" >"$TTY"
  read -r ans <"$TTY" || true
  case "$ans" in y|Y|yes|YES) return 0;; *) return 1;; esac
}

# ----------------------------------------------------------------------------
# 1. preconditions
# ----------------------------------------------------------------------------
[ "$(uname -s)" = Linux ] || die "This installer supports Linux hosts only (got $(uname -s)). The bridge needs host networking + kernel tunnels."

case "$(uname -m)" in
  x86_64|amd64) : ;;
  *) die "The edge-connect image is published for amd64 only; this host is $(uname -m). Run on an x86_64 Linux box." ;;
esac

# root / sudo: run as a normal user and self-elevate only the privileged steps.
SUDO=""
if [ "$(id -u)" -ne 0 ]; then
  command -v sudo >/dev/null 2>&1 || die "Need root (for Docker + network capabilities) but sudo is not installed. Re-run as root."
  SUDO="sudo"
fi

# Resolve the *human* user's home so the keypair default points at their files
# whether this is invoked as `... | bash` (self-sudo) or `... | sudo bash` (all root).
if [ "$(id -u)" -eq 0 ] && [ -n "${SUDO_USER:-}" ] && [ "$SUDO_USER" != root ]; then
  REAL_HOME="$(getent passwd "$SUDO_USER" 2>/dev/null | cut -d: -f6)"
fi
REAL_HOME="${REAL_HOME:-$HOME}"

# Prime sudo once up front so later privileged commands don't re-prompt mid-run,
# but only ask for a password if one is actually required ('sudo -n true' succeeds
# silently for NOPASSWD or an already-cached timestamp).
if [ -n "$SUDO" ] && ! $SUDO -n true 2>/dev/null; then
  info "Some steps need root; you may be prompted for your password once."
  $SUDO -v || die "Could not obtain sudo. Re-run as root, or configure passwordless sudo."
fi

# ----------------------------------------------------------------------------
# 2. the access secret + onchain access-pass pre-check (before any install)
# ----------------------------------------------------------------------------
# Environment: default mainnet-beta, override via DZ_ENV; never prompted.
case "$DZ_ENV" in testnet|devnet|mainnet-beta) : ;; *) die "Invalid DZ_ENV '$DZ_ENV' (testnet|devnet|mainnet-beta)";; esac

# The secret is either a base64 keypair token (always prefixed with 'DZ_') or a
# path to an existing keypair file. Provide via DZ_SECRET (no prompt) or once at
# the prompt.
SECRET="$DZ_SECRET"
if [ -z "$SECRET" ]; then
  SECRET="$(ask 'Access secret (DZ_-prefixed token, or path to a keypair file)' '')"
fi
[ -n "$SECRET" ] || die "No secret provided. Set DZ_SECRET or supply one when prompted."

case "$SECRET" in
  DZ_*)
    # 'DZ_' + base64url(raw 64 keypair bytes). Restore the base64 alphabet and
    # padding, decode to raw bytes, and build the Solana keypair JSON array in
    # memory. It is injected into the container after start and is NEVER written
    # to the host disk.
    b64="$(printf '%s' "${SECRET#DZ_}" | tr '_-' '/+')"
    case $(( ${#b64} % 4 )) in
      2) b64="${b64}==" ;;
      3) b64="${b64}=" ;;
      1) die "Invalid DZ_ token (bad base64url length)." ;;
    esac
    # raw bytes -> single-line "[b1,b2,...]" (collapse od's multi-line output)
    KEY_JSON="[$(printf '%s' "$b64" | base64 -d 2>/dev/null | od -An -v -t u1 | tr -s ' \n' ' ' | sed 's/^ //; s/ $//; s/ /,/g')]"
    n=$(printf '%s' "$KEY_JSON" | tr ',' '\n' | grep -c '[0-9]')
    [ "$n" -eq 64 ] || die "DZ_ token did not decode to a 64-byte keypair (got $n)."
    KEY_SRC=token
    info "Decoded token to a $n-byte keypair (held in memory; not written to host disk)."
    ;;
  *)
    # otherwise it's a path to an existing keypair file (bind-mounted read-only)
    case "$SECRET" in "~"*) SECRET_PATH="${REAL_HOME}${SECRET#\~}";; *) SECRET_PATH="$SECRET";; esac
    [ -f "$SECRET_PATH" ] || die "Secret is not a DZ_-prefixed token, and no keypair file exists at: $SECRET"
    KEYFILE="$(realpath -m "$SECRET_PATH")"
    KEY_SRC=file
    info "Using keypair file: $KEYFILE"
    ;;
esac

# SELinux relabel for the bind mount
MNT_OPT=ro
if command -v getenforce >/dev/null 2>&1 && [ "$(getenforce 2>/dev/null)" = Enforcing ]; then MNT_OPT=ro,Z; fi

# Pre-flight: confirm the identity has an access pass onchain for this host's
# public IP (or 0.0.0.0, the any-IP wildcard) BEFORE we install Docker, pull the
# image, or touch the host network -- so a missing pass fails fast and clearly
# instead of surfacing as a cryptic `doublezero connect` error much later. This
# is pure host-side: derive the identity, compute the access-pass PDA, and read
# it over the ledger's public JSON-RPC. Resolve env -> ledger RPC + serviceability
# program id (DZ_LEDGER_RPC_URL overrides the RPC).
case "$DZ_ENV" in
  mainnet-beta) DZ_RPC_DEF="https://doublezero-mainnet-beta.rpcpool.com/db336024-e7a8-46b1-80e5-352dd77060ab"; DZ_PROG="ser2VaTMAcYTaauMrTSfSrxBaUDq7BLNs2xfUugTAGv";;
  testnet)      DZ_RPC_DEF="https://doublezerolocalnet.rpcpool.com/8a4fd3f4-0977-449f-88c7-63d4b0f10f16"; DZ_PROG="DZtnuQ839pSaDMFG5q1ad2V95G82S5EC4RrB3Ndw2Heb";;
  devnet)       DZ_RPC_DEF="https://doublezerolocalnet.rpcpool.com/8a4fd3f4-0977-449f-88c7-63d4b0f10f16"; DZ_PROG="GYhQDKuESrasNZGyhMJhGYFtbzNijYhcrN9poSqCQVah";;
esac
DZ_RPC="${DZ_LEDGER_RPC_URL:-$DZ_RPC_DEF}"

# Best-effort public IP (DZ_CLIENT_IP overrides; empty if undetectable -> we degrade to a warning).
detect_public_ip() {
  [ -n "${DZ_CLIENT_IP:-}" ] && { printf '%s' "$DZ_CLIENT_IP"; return; }
  local ip
  for url in https://checkip.amazonaws.com https://api.ipify.org https://ifconfig.me/ip; do
    ip="$(curl -fsS -m 3 "$url" 2>/dev/null | tr -d '[:space:]')"
    case "$ip" in *.*.*.*) printf '%s' "$ip"; return;; esac
  done
}

if ! command -v python3 >/dev/null 2>&1; then
  warn "python3 not found; skipping the onchain access-pass pre-check (\`doublezero connect\` will be the fallback)."
else
  info "Verifying the access pass onchain (env=$DZ_ENV)..."
  AP_PUB_IP="$(detect_public_ip)"
  # Whether the public IP was asserted by the operator (explicit) or merely guessed
  # (auto): a confirmed miss only hard-aborts when the operator asserted the IP.
  if [ -n "${DZ_CLIENT_IP:-}" ]; then AP_IP_SRC=explicit; else AP_IP_SRC=auto; fi
  # Feed the 64-byte keypair to python on stdin only (never argv/env), preserving the
  # "plaintext key is never printed or written to host disk" rule; only the public key is shown.
  # The python program is delivered via a /dev/fd process substitution so stdin stays free for the key.
  set +e
  # Read the keyfile under `set +e`: a root-owned 0600 key is readable by the docker
  # mount (root) but maybe not by this user -- degrade to a warning, never abort the install.
  if [ "$KEY_SRC" = token ]; then AP_FEED="$KEY_JSON"; else AP_FEED="$(cat "$KEYFILE" 2>/dev/null)"; fi
  AP_OUT="$(printf '%s' "$AP_FEED" | DZ_RPC="$DZ_RPC" DZ_PROG="$DZ_PROG" PUB_IP="$AP_PUB_IP" DZ_ENV="$DZ_ENV" python3 <(cat <<'PY'
# Host-side access-pass check. stdin: JSON array of the 64 keypair bytes (identity = last 32).
# env: DZ_RPC (ledger JSON-RPC), DZ_PROG (serviceability program id, base58), PUB_IP (this host's
# public IP, "" if unknown). Prints "IDENTITY <b58>" then a verdict line. Exit codes:
#   0 pass found   2 confirmed miss (PUB_IP known; neither it nor 0.0.0.0 has a pass)
#   3 inconclusive (PUB_IP unknown and no 0.0.0.0 pass)   4 inconclusive (RPC/decode error)
#   5 keypair could not be read/parsed (not a 64-int JSON array)
# An access pass is the PDA find_program_address([b"doublezero", b"accesspass", client_ip(4),
# identity(32)], program_id); existence (account data[0]==11 == AccountType::AccessPass) == it exists.
import os, sys, json, socket, hashlib, base64, urllib.request
_AB = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
def b58decode(s):
    n = 0
    for c in s:
        n = n * 58 + _AB.index(c)
    full = n.to_bytes((n.bit_length() + 7) // 8, "big") if n else b""
    return b"\x00" * (len(s) - len(s.lstrip("1"))) + full
def b58encode(b):
    n = int.from_bytes(b, "big")
    out = ""
    while n:
        n, r = divmod(n, 58)
        out = _AB[r] + out
    return "1" * (len(b) - len(b.lstrip(b"\x00"))) + out
_P = 2**255 - 19
_D = (-121665 * pow(121666, _P - 2, _P)) % _P
def _on_curve(b):
    if len(b) != 32:
        return False
    y = int.from_bytes(b, "little"); sign = (y >> 255) & 1; y &= (1 << 255) - 1
    if y >= _P:
        return False
    y2 = (y * y) % _P; u = (y2 - 1) % _P; v = (_D * y2 + 1) % _P
    x = (u * pow(v, 3, _P) * pow((u * pow(v, 7, _P)) % _P, (_P - 5) // 8, _P)) % _P
    vx2 = (v * x * x) % _P
    if vx2 == (u % _P):
        pass
    elif vx2 == ((-u) % _P):
        x = (x * pow(2, (_P - 1) // 4, _P)) % _P
    else:
        return False
    return not (x == 0 and sign)
def _find_pda(seeds, program_id):
    for bump in range(255, -1, -1):
        h = hashlib.sha256()
        for s in seeds:
            h.update(s)
        h.update(bytes([bump])); h.update(program_id); h.update(b"ProgramDerivedAddress")
        d = h.digest()
        if not _on_curve(d):
            return d
    raise ValueError("no off-curve bump")
def _pda(client_ip, identity, program_id):
    return b58encode(_find_pda([b"doublezero", b"accesspass", socket.inet_aton(client_ip), identity], program_id))
def _exists(rpc, addr):
    body = json.dumps({"jsonrpc": "2.0", "id": 1, "method": "getAccountInfo", "params": [addr, {"encoding": "base64"}]}).encode()
    req = urllib.request.Request(rpc, data=body, headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=10) as r:
        resp = json.load(r)
    if "error" in resp:
        raise RuntimeError(resp["error"])
    val = resp.get("result", {}).get("value")
    if not val:
        return False
    data = val.get("data"); data = data[0] if isinstance(data, list) else data
    raw = base64.b64decode(data) if data else b""
    return len(raw) >= 1 and raw[0] == 11
def _norm_ip(ip):
    # Strict dotted-quad check: inet_aton alone accepts 3-part ("1.2.3") and some
    # trailing-junk forms, so round-trip through inet_ntoa and require an exact match.
    try:
        return ip if socket.inet_ntoa(socket.inet_aton(ip)) == ip else None
    except OSError:
        return None
def main():
    rpc = os.environ["DZ_RPC"]; program_id = b58decode(os.environ["DZ_PROG"]); pub_ip = os.environ.get("PUB_IP", "").strip()
    if not rpc.startswith(("http://", "https://")):
        print("ledger RPC URL must be http(s)", file=sys.stderr); return 4
    try:
        kp = json.loads(sys.stdin.read())
        if not (isinstance(kp, list) and len(kp) == 64 and all(isinstance(b, int) and 0 <= b <= 255 for b in kp)):
            raise ValueError
    except Exception:
        print("keypair is not a 64-int JSON array", file=sys.stderr); return 5
    if pub_ip and _norm_ip(pub_ip) is None:
        print("ignoring malformed public IP " + repr(pub_ip), file=sys.stderr); pub_ip = ""
    identity = bytes(kp[32:64]); print("IDENTITY " + b58encode(identity))
    try:
        for ip in ([pub_ip] if pub_ip else []) + ["0.0.0.0"]:
            if _exists(rpc, _pda(ip, identity, program_id)):
                print("found access pass bound to " + ip); return 0
    except Exception as e:
        print("RPC error: " + str(e), file=sys.stderr); return 4
    if pub_ip:
        print("no access pass for %s or 0.0.0.0" % pub_ip); return 2
    print("no 0.0.0.0 access pass and host public IP unknown"); return 3
sys.exit(main())
PY
))"
  AP_RC=$?
  set -e
  AP_ID="$(printf '%s\n' "$AP_OUT" | sed -n 's/^IDENTITY //p')"
  case "$AP_RC" in
    0) info "Access pass OK${AP_ID:+ (identity $AP_ID)} -- $(printf '%s\n' "$AP_OUT" | tail -1)";;
    2) if [ "$AP_IP_SRC" = explicit ]; then
         die "Your keypair is not authorized to connect to DoubleZero ($DZ_ENV) from $AP_PUB_IP. Please contact DoubleZero to arrange access (a service contract) for this identity.
   Details for DoubleZero support: identity ${AP_ID:-unknown}, public IP ${AP_PUB_IP:-unknown}."
       else
         warn "No access pass for this host's auto-detected public IP (${AP_PUB_IP:-unknown}) or 0.0.0.0; the pass may be bound to a different IP. If you know your public IP, re-run with DZ_CLIENT_IP=<your public IP>, or contact DoubleZero to arrange access (identity ${AP_ID:-unknown}). Continuing."
       fi;;
    3) warn "Could not determine this host's public IP and identity ${AP_ID:-?} has no 0.0.0.0 access pass; cannot confirm access. Set DZ_CLIENT_IP=<ip> to verify. Continuing.";;
    5) warn "Could not read or parse the keypair to verify the access pass (expected a 64-int JSON array); continuing (\`doublezero connect\` will be the fallback).";;
    *) warn "Could not query the DoubleZero ledger ($DZ_RPC) to verify the access pass; continuing (\`doublezero connect\` will be the fallback).";;
  esac
fi

# ----------------------------------------------------------------------------
# 3. docker present? offer install
# ----------------------------------------------------------------------------
if ! command -v docker >/dev/null 2>&1; then
  warn "Docker is not installed."
  if confirm "Install Docker now via get.docker.com?"; then
    info "Installing Docker..."
    curl -fsSL https://get.docker.com | $SUDO sh
    $SUDO systemctl enable --now docker 2>/dev/null || true
  else
    die "Docker is required. Install it and re-run."
  fi
fi
$SUDO docker info >/dev/null 2>&1 || die "Docker is installed but the daemon isn't reachable. Start it (e.g. 'sudo systemctl start docker') and re-run."

# ----------------------------------------------------------------------------
# 3b. existing instance? reinstall (graceful teardown) or cancel
# ----------------------------------------------------------------------------
# A prior run leaves a long-lived container (--restart unless-stopped) that holds
# the DoubleZero tunnel and the WS sink. Re-running the installer over a live
# instance would collide (same container name, same tunnel, same host ports), so
# detect one up front and tear it down cleanly first.
reinstall_existing_instance() {
  $SUDO docker ps -a -q --filter "name=^${DZ_NAME}$" 2>/dev/null | grep -q . || return 0

  local running="" existing_env="" existing_img=""
  $SUDO docker ps -q --filter "name=^${DZ_NAME}$" 2>/dev/null | grep -q . && running=1
  # Label the victim: all three installers share DZ_NAME, so e.g. the testnet
  # installer can find a live *mainnet* container -- name the network/image so the
  # operator isn't asked to destroy an unidentified instance.
  existing_env="$($SUDO docker inspect -f '{{range .Config.Env}}{{println .}}{{end}}' "$DZ_NAME" 2>/dev/null | sed -n 's/^DZ_ENV=//p' | head -1 || true)"
  existing_img="$($SUDO docker inspect -f '{{.Config.Image}}' "$DZ_NAME" 2>/dev/null || true)"
  warn "An edge-connect instance ('$DZ_NAME'${existing_env:+, env=$existing_env}${existing_img:+, image=$existing_img}) already exists on this host${running:+ and is running}."

  # Decide whether to reinstall, keeping the three cases distinct so we neither
  # break headless automation nor mislabel a genuine decline:
  #   DZ_ASSUME_YES=1     -> reinstall (skip the prompt)
  #   interactive decline -> abort (the operator said no)
  #   no usable TTY, !yes -> reinstall, but say so (pre-3b behaviour was a silent
  #                          reinstall; keep automation working rather than abort)
  # A readable /dev/tty inode (-r) can still fail to OPEN with no controlling
  # terminal (cron/systemd/`curl|bash` without a tty), so probe an actual open
  # rather than trusting -r (and skip confirm()'s own tty read in that case).
  if [ "$DZ_ASSUME_YES" = 1 ]; then
    :
  elif { : <"$TTY"; } 2>/dev/null; then
    confirm "Reinstall? This disconnects and removes the existing instance" \
      || die "Cancelled: leaving the existing instance in place (manage it with 'sudo docker logs $DZ_NAME')."
  else
    warn "No terminal to prompt on and DZ_ASSUME_YES is unset; reinstalling to preserve non-interactive behaviour (set DZ_ASSUME_YES=1 to silence this, or run interactively to be asked first)."
  fi

  info "Uninstalling existing instance..."
  if [ -n "$running" ]; then
    # Graceful: `docker stop` sends SIGTERM, which the container entrypoint traps to
    # run a bounded `doublezero disconnect` (only if a tunnel is up) before tearing
    # doublezerod down -- releasing the GRE tunnel/routes/on-chain session cleanly.
    # The container's --stop-timeout (60s) bounds the stop; the outer `timeout`
    # guards a wedged docker CLI / restarting container so we can never hang forever.
    info "Stopping it gracefully (disconnecting the DoubleZero tunnel)..."
    local stop_ok=1
    if command -v timeout >/dev/null 2>&1; then
      $SUDO timeout 90 docker stop "$DZ_NAME" >/dev/null 2>&1 || stop_ok=0
    else
      $SUDO docker stop "$DZ_NAME" >/dev/null 2>&1 || stop_ok=0
    fi
    [ "$stop_ok" = 1 ] || warn "Could not stop the existing container cleanly (timed out or errored); forcing removal. Its GRE tunnel/routes may be orphaned in the host network namespace -- check 'doublezero status' / 'ip link' and disconnect manually if connectivity is off."
  fi
  $SUDO docker rm -f "$DZ_NAME" >/dev/null 2>&1 || true

  # Version-independent confirmation that the tunnel actually came down: the
  # container ran with --network host, so a failed disconnect leaves the doublezero1
  # interface (and its routes/on-chain session) orphaned in the host netns. Warn
  # loudly if it lingers -- the fresh connect below usually recreates it, but a
  # leftover old tunnel means the previous session wasn't released.
  if command -v ip >/dev/null 2>&1 && $SUDO ip link show doublezero1 >/dev/null 2>&1; then
    warn "The DoubleZero tunnel interface (doublezero1) is still present after teardown; the previous instance may not have disconnected cleanly. Its on-chain session/routes could be orphaned -- verify with 'doublezero status'."
  fi
}
reinstall_existing_instance

# ----------------------------------------------------------------------------
# 4. host kernel / network prep (host-side; safe to attempt)
# ----------------------------------------------------------------------------
info "Preparing host for DoubleZero Edge Connect"
$SUDO modprobe tun 2>/dev/null    || warn "Could not load 'tun' module (may be built-in)."
$SUDO modprobe ip_gre 2>/dev/null || warn "Could not load 'ip_gre' module (will auto-load on tunnel create)."
[ -e /dev/net/tun ] || warn "/dev/net/tun is missing; tunnel creation may fail."

# The bridge wants a large SO_RCVBUF for bursty multicast; raise the host ceiling
# best-effort so the in-container setsockopt isn't silently clamped. Never fatal.
if [ "$($SUDO sysctl -n net.core.rmem_max 2>/dev/null || echo 0)" -lt "$RECV_BUF_MAX" ]; then
  $SUDO sysctl -w net.core.rmem_max="$RECV_BUF_MAX" >/dev/null 2>&1 \
    || warn "Could not raise net.core.rmem_max to $RECV_BUF_MAX (the bridge will use the host's current ceiling)."
fi

# best-effort firewall hints (don't auto-edit the user's firewall). Beyond GRE + the liveness
# port, a *default-deny-incoming* host also has to admit the decapsulated inner traffic: the GRE
# rule lets the outer encapsulated packets in, but once the kernel decapsulates them the inner
# multicast UDP re-traverses the INPUT chain on the tunnel interface (doublezero1) and is dropped
# unless that interface is allowed. The interface only exists once the tunnel is up, but the rule
# can be added ahead of time.
if command -v ufw >/dev/null 2>&1 && $SUDO ufw status 2>/dev/null | grep -qi "Status: active"; then
  warn "ufw is active: allow GRE (IP protocol 47) and UDP $LIVENESS_UDP_PORT, e.g.
       sudo ufw allow proto gre from any to any
       sudo ufw allow $LIVENESS_UDP_PORT/udp
     If your policy is default-deny-incoming, also admit the decapsulated inner multicast on the tunnel:
       sudo ufw allow in on doublezero1"
fi
if command -v firewall-cmd >/dev/null 2>&1 && $SUDO firewall-cmd --state 2>/dev/null | grep -qi running; then
  warn "firewalld is running: allow GRE (protocol 47) and UDP $LIVENESS_UDP_PORT. If your default zone denies incoming, also place the tunnel interface in a trusted zone once it exists:
       sudo firewall-cmd --zone=trusted --change-interface=doublezero1"
fi

# ----------------------------------------------------------------------------
# 4b. WebSocket sink port preflight (host-side)
# ----------------------------------------------------------------------------
# A taken WS port would make the bridge fail to bind that listener. The bridge now degrades
# gracefully (it logs a warning and runs without the sink — the DoubleZero tunnel is unaffected),
# but catch the conflict here too so the operator can pick another port or disable the sink up
# front instead of silently losing the WS output. Also defines ws_disabled/ws_port/ws_addr, reused by the
# env passthrough and the final status print.

# The WS sink is disabled when WS_BIND is set-but-empty (WS_BIND="").
ws_disabled() { [ "${WS_BIND+set}" = set ] && [ -z "${WS_BIND}" ]; }
# The WS port: WS_BIND's trailing :port when set non-empty, else the default WS_PORT.
ws_port() { if [ -n "${WS_BIND:-}" ]; then printf '%s' "${WS_BIND##*:}"; else printf '%s' "$WS_PORT"; fi; }
# The WS address: WS_BIND's host when it names one, else the bridge's loopback default.
ws_addr() { case "${WS_BIND:-}" in *:*) printf '%s' "${WS_BIND%:*}" ;; *) printf '127.0.0.1' ;; esac; }

# Is a TCP port already bound on this host? Prefer ss, fall back to netstat; if neither exists we
# can't tell (rc 2 -> skip). A ':'/'.' immediately before the port anchors the match so e.g. 8081
# doesn't match 18081.
port_in_use() {
  local p="$1"
  if command -v ss >/dev/null 2>&1; then
    $SUDO ss -H -ltn 2>/dev/null | awk '{print $4}' | grep -qE "[:.]${p}\$"
  elif command -v netstat >/dev/null 2>&1; then
    $SUDO netstat -ltn 2>/dev/null | awk '{print $4}' | grep -qE "[:.]${p}\$"
  else
    return 2
  fi
}

preflight_ws_port() {
  ws_disabled && return 0                       # sink off -> nothing to bind
  local p; p="$(ws_port)"
  case "$p" in *[!0-9]*|'') return 0;; esac      # not a plain numeric port -> let the bridge validate WS_BIND
  local rc=0; port_in_use "$p" || rc=$?
  if [ "$rc" -eq 2 ]; then
    warn "Can't check whether TCP port $p is free (no ss/netstat installed); if it's in use the WS sink won't bind (the tunnel is unaffected)."
    return 0
  fi
  [ "$rc" -ne 0 ] && return 0                    # free
  # In use — name the holder when ss can show it.
  local who=""
  command -v ss >/dev/null 2>&1 && who="$($SUDO ss -Hltnp 2>/dev/null | awk -v p=":${p}\$" '$4 ~ p {print $NF; exit}')"
  warn "TCP port $p is already in use${who:+ ($who)}; the WS market-data sink can't bind there."
  info "The WS market-data sink is an OPTIONAL local WebSocket that re-serves ingested feed data to consumers on this host."
  info "A shred -> jito-shredstream setup does NOT use it; if nothing on this host consumes it, disabling is safe (it does not affect shred forwarding or the DoubleZero tunnel)."
  if [ -r "$TTY" ] && [ "$DZ_ASSUME_YES" != 1 ]; then
    local choice; choice="$(ask 'WS port in use — [p] pick another port, [d] disable the sink (clean: no sink, no bind error), [c] continue anyway (bridge starts but the sink fails to bind; fine only if you do not use it)' 'd')"
    case "$choice" in
      p|P) local np; np="$(ask 'New WS port' '8181')"; WS_BIND="$(ws_addr):${np}"; WS_PORT="$np"
           info "WS sink will use ${WS_BIND}."; preflight_ws_port ;;   # re-check the new choice
      d|D) WS_BIND=""; info "WS sink disabled (WS_BIND=\"\")." ;;
      *)   warn "Continuing; the bridge starts without the WS sink (the tunnel is unaffected)." ;;
    esac
  else
    warn "Continuing non-interactively; the bridge starts without the WS sink (the tunnel is unaffected). Re-run with WS_BIND=<host>:<free-port> to serve it, or WS_BIND=\"\" to disable it explicitly."
  fi
}
preflight_ws_port

# ----------------------------------------------------------------------------
# 4c. feed registry bind-mount (host-side)
# ----------------------------------------------------------------------------
# DZ_FEED_REGISTRY names a path the BRIDGE reads *inside the container* (--feed-registry). Passing
# the env var through with no matching mount would have the bridge look for a file that was never
# copied in -- it resolves to nothing, and the bridge treats a missing/unreadable File origin as
# FATAL (an operator's explicit instruction about this one container), so the container would just
# crash-loop. Wire the mount here instead: require an absolute path (the only kind `docker -v` can
# bind at an identical container-side path) and bind-mount it read-only at that exact path, so the
# value the bridge sees is always backed by a real file. Fail fast, before any Docker pull.
REGISTRY_MOUNT=()
if [ -n "${DZ_FEED_REGISTRY:-}" ]; then
  case "$DZ_FEED_REGISTRY" in
    /*) : ;;
    *) die "DZ_FEED_REGISTRY must be an absolute path (it is read INSIDE the container at this exact path, bind-mounted from the same path on this host). Got: $DZ_FEED_REGISTRY" ;;
  esac
  [ -f "$DZ_FEED_REGISTRY" ] || die "DZ_FEED_REGISTRY=$DZ_FEED_REGISTRY does not exist on this host. It names a path read *inside* the container; without a matching file here to bind-mount, the bridge would start looking for a file that was never copied in and refuse to start (a File registry origin is fatal on failure). Fix the path, or unset DZ_FEED_REGISTRY to use the built-in registry."
  REGISTRY_MOUNT=(-v "$DZ_FEED_REGISTRY":"$DZ_FEED_REGISTRY":"$MNT_OPT")
  info "Bind-mounting feed registry: $DZ_FEED_REGISTRY (read-only)"
fi

# DZ_MARKET_DATA_ALLOWLIST is read inside the container too, and a missing allowlist stops the bridge
# at start, so the same restart loop applies. Mount the file's *directory*, not the file: the bridge
# re-reads the allowlist when it changes, and a single-file bind mount keeps showing the old file
# once an editor or deploy replaces it by renaming a new one over it. The allowlist must be the only
# entry in that directory: under SELinux the mount relabels the directory and everything in it, so a
# shared one (a home directory, /var/lib) would relabel files other services read, such as
# ~/.ssh/authorized_keys. Docker mounts the directory a symlink points to, so the check lists that
# one (find -H), and a symlinked allowlist is refused: its target would be outside the mount.
ALLOWLIST_MOUNT=()
if [ -n "${DZ_MARKET_DATA_ALLOWLIST:-}" ]; then
  case "$DZ_MARKET_DATA_ALLOWLIST" in
    /*) : ;;
    *) die "DZ_MARKET_DATA_ALLOWLIST must be an absolute path, e.g. /etc/doublezero-edge/market-data/allowlist.json: its directory is bind-mounted read-only at the same path in the container. Got: $DZ_MARKET_DATA_ALLOWLIST" ;;
  esac
  [ -f "$DZ_MARKET_DATA_ALLOWLIST" ] || die "DZ_MARKET_DATA_ALLOWLIST=$DZ_MARKET_DATA_ALLOWLIST does not exist on this host. The bridge reads it inside the container and refuses to start without it. Fix the path, or unset DZ_MARKET_DATA_ALLOWLIST and DZ_MARKET_DATA_BIND."
  [ ! -L "$DZ_MARKET_DATA_ALLOWLIST" ] || die "DZ_MARKET_DATA_ALLOWLIST=$DZ_MARKET_DATA_ALLOWLIST is a symlink. Only its directory is mounted into the container, so the file it points to would be missing there and the bridge would refuse to start. Point DZ_MARKET_DATA_ALLOWLIST at the file itself."
  ALLOWLIST_DIR="$(dirname "$DZ_MARKET_DATA_ALLOWLIST")"
  ALLOWLIST_OTHER="$(find -H "$ALLOWLIST_DIR" -mindepth 1 -maxdepth 1 ! -path "$DZ_MARKET_DATA_ALLOWLIST" -print -quit)"
  [ -z "$ALLOWLIST_OTHER" ] || die "DZ_MARKET_DATA_ALLOWLIST=$DZ_MARKET_DATA_ALLOWLIST must be the only file in its directory, which is bind-mounted into the container (and relabelled under SELinux), but $ALLOWLIST_DIR also holds $ALLOWLIST_OTHER. Move the allowlist into a directory of its own, e.g. /etc/doublezero-edge/market-data/allowlist.json."
  ALLOWLIST_MOUNT=(-v "$ALLOWLIST_DIR":"$ALLOWLIST_DIR":"$MNT_OPT")
  info "Bind-mounting the market-data allowlist's directory: $ALLOWLIST_DIR (read-only)"
fi

# The image bakes in a default DZ_FEED_REGISTRY_URL (the hosted document — see the Dockerfile),
# and the bridge tries that URL before ever looking at DZ_FEED_REGISTRY (ingest/registry.rs:
# Origin::from_flags takes the URL whenever it is non-empty). An operator who set DZ_FEED_REGISTRY
# almost certainly wants the file to win — that's the whole point of the air-gapped/locked-down
# path — so if they didn't also set DZ_FEED_REGISTRY_URL themselves, clear it explicitly on the
# container; otherwise the bind-mounted file would be silently ignored in favor of the image's
# baked-in URL.
CLEAR_REGISTRY_URL=0
if [ -n "${DZ_FEED_REGISTRY:-}" ] && [ -z "${DZ_FEED_REGISTRY_URL:-}" ]; then
  CLEAR_REGISTRY_URL=1
  info "DZ_FEED_REGISTRY is set; clearing the image's default DZ_FEED_REGISTRY_URL so the bind-mounted file is what actually loads."
fi

# ----------------------------------------------------------------------------
# 4d. admin surface warning (host-side)
# ----------------------------------------------------------------------------
# GET/POST /admin/channels (DZ_ADMIN_BIND) is the one runtime-MUTATION path in the bridge, and it
# carries NO authentication. The bridge itself defaults this to 127.0.0.1:9098 (loopback), so this
# check only fires when DZ_ADMIN_BIND is explicitly overridden on the host -- under this container's
# --network host, a wildcard bind is genuinely reachable from the network -- warn loudly (the script
# can't enforce a bind choice, only flag one).
if [ -n "${DZ_ADMIN_BIND:-}" ]; then
  case "$DZ_ADMIN_BIND" in
    127.*|localhost:*) : ;;
    *) warn "DZ_ADMIN_BIND=$DZ_ADMIN_BIND is not a loopback address. The admin surface has NO authentication -- under --network host this bind is reachable from the network. POST /admin/channels can change what this process ingests, and GET /admin/diagnostics reports this host's device/metro, subscribed group codes and their multicast IPs, every configured bind and the feed-registry URL. Recommended: DZ_ADMIN_BIND=127.0.0.1:9098 (or another loopback port), unless you have your own network-level access control in front of it." ;;
  esac
fi

# ----------------------------------------------------------------------------
# 4e. host doublezerod / liveness-port precondition (host-side)
# ----------------------------------------------------------------------------
# The container runs its OWN doublezerod under --network host, whose liveness manager binds
# UDP $LIVENESS_UDP_PORT. If the host already has something bound there, the container's daemon
# fails that bind and the container exits within seconds -- a "successful" install followed by a
# dead container. The bound port is the actual conflict (whatever put it there breaks the
# container), so detection checks the port itself; `systemctl is-active` only decides what
# remediation to OFFER, never whether a conflict exists.
udp_port_in_use() {
  local p="$1"
  if command -v ss >/dev/null 2>&1; then
    $SUDO ss -H -lun 2>/dev/null | awk '{print $4}' | grep -qE "[:.]${p}\$"
  elif command -v netstat >/dev/null 2>&1; then
    $SUDO netstat -lun 2>/dev/null | awk '{print $4}' | grep -qE "[:.]${p}\$"
  else
    return 2
  fi
}

check_host_daemon_port() {
  local rc=0
  udp_port_in_use "$LIVENESS_UDP_PORT" || rc=$?
  if [ "$rc" -eq 2 ]; then
    warn "Can't check whether UDP port $LIVENESS_UDP_PORT is free (no ss/netstat installed); if a host daemon already holds it, the container's own doublezerod will fail to bind it and exit right after starting."
    return 0
  fi
  [ "$rc" -ne 0 ] && return 0   # free

  local svc_active=0
  if command -v systemctl >/dev/null 2>&1 && $SUDO systemctl is-active --quiet doublezerod 2>/dev/null; then
    svc_active=1
  fi

  # Not (visibly) the doublezerod service -- there's no safe remediation to offer, so stop here
  # rather than tell the operator to stop a service that has nothing to do with the conflict.
  if [ "$svc_active" -ne 1 ]; then
    die "UDP port $LIVENESS_UDP_PORT is already in use, but systemctl doesn't show doublezerod active, so stopping it would not free the port. Find what's bound there and stop that instead (e.g. sudo ss -lunp | grep ':$LIVENESS_UDP_PORT'), then re-run."
  fi

  warn "UDP port $LIVENESS_UDP_PORT is already bound (the host's doublezerod is active)."
  info "The container runs its own doublezerod, and the two can't share that port -- it will exit right after starting."
  warn "Stopping the host doublezerod disconnects any DoubleZero tunnel it currently holds."

  local accept=0
  case "$DZ_STOP_HOST_DAEMON" in
    1) accept=1 ;;
    0) accept=0 ;;
    *)
      if [ "$DZ_ASSUME_YES" = 1 ]; then
        accept=1
      # confirm()'s own '[ -r "$TTY" ]' check isn't enough (see the reinstall_existing_instance
      # note above): a readable /dev/tty inode can still fail to OPEN with no controlling terminal,
      # and confirm() would then read into an unset 'ans' and abort under 'set -u'. Probe an
      # actual open first; no controlling terminal means no answer, so this defaults to
      # declining rather than crashing.
      elif { : <"$TTY"; } 2>/dev/null; then
        confirm "Stop and disable the host doublezerod so the container can bind UDP $LIVENESS_UDP_PORT?" && accept=1
      fi
      ;;
  esac

  # Decline, or no way to ask (non-interactive with no explicit answer): refuse rather than start
  # a container that will just die. Disabling is bundled into the one "stop it" decision below
  # (not a separate prompt) -- a stop-but-still-enabled daemon would resurrect the same conflict
  # on the next reboot, which defeats the point of stopping it now.
  [ "$accept" -eq 1 ] || die "Not stopping the host doublezerod: the container's own doublezerod would still fail to bind UDP $LIVENESS_UDP_PORT and exit right after starting. Stop it yourself, then re-run:
   sudo systemctl stop doublezerod
   sudo systemctl disable doublezerod"

  info "Stopping the host doublezerod (disabling it too, so a reboot doesn't resurrect the conflict)..."
  $SUDO systemctl stop doublezerod    || die "Could not stop the host doublezerod; free UDP $LIVENESS_UDP_PORT manually and re-run."
  $SUDO systemctl disable doublezerod || warn "Stopped the host doublezerod but could not disable it; it may restart on reboot and re-conflict."
}
check_host_daemon_port

# ----------------------------------------------------------------------------
# 5. cloud detection -> warn about provider-level firewall (script can't fix)
# ----------------------------------------------------------------------------
detect_cloud() {
  local md="http://169.254.169.254"
  # AWS IMDSv2
  local tok
  tok=$(curl -fsS -m 1 -X PUT "$md/latest/api/token" -H 'X-aws-ec2-metadata-token-ttl-seconds: 60' 2>/dev/null || true)
  if [ -n "$tok" ] && curl -fsS -m 1 -H "X-aws-ec2-metadata-token: $tok" "$md/latest/meta-data/instance-id" >/dev/null 2>&1; then echo aws; return; fi
  if curl -fsS -m 1 -H 'Metadata-Flavor: Google' "$md/computeMetadata/v1/instance/id" >/dev/null 2>&1; then echo gcp; return; fi
  if curl -fsS -m 1 -H 'Metadata: true' "$md/metadata/instance?api-version=2021-02-01" >/dev/null 2>&1; then echo azure; return; fi
  echo none
}
CLOUD="$(detect_cloud)"
case "$CLOUD" in
  aws)   warn "AWS detected. GRE will not work until you (in AWS, NOT on this host): 1) allow inbound IP protocol 47 in the Security Group; 2) DISABLE the ENI source/dest check.";;
  gcp)   warn "GCP detected. Add a firewall rule allowing IP protocol 47 (gre) to this instance.";;
  azure) warn "Azure detected. Add an NSG rule allowing IP protocol 47 to this VM.";;
esac

# ----------------------------------------------------------------------------
# 6. run the container (detached, long-lived: daemon + bridge)
# ----------------------------------------------------------------------------
# pull_pinned <ref>: pull <ref> and set RUN_IMAGE to the reference to run it by: <ref> itself if
# it names a digest, else its repository at the manifest digest this pull reported. Docker resolves
# that digest itself, so it cannot be one left by an earlier pull. RUN_IMAGE stays empty when the
# pull reports none. Returns the pull's status.
pull_pinned() {
  local out digest repo="$1"
  RUN_IMAGE=
  out="$($SUDO docker pull "$1")" || return
  case "$1" in *@sha256:*) RUN_IMAGE="$1"; return 0 ;; esac
  digest="$(printf '%s\n' "$out" | sed -n 's/^Digest: \(sha256:[0-9a-f]\{64\}\)$/\1/p' | tail -n 1)"
  [ -n "$digest" ] || return 0
  case "${1##*/}" in *:*) repo="${1%:*}" ;; esac
  RUN_IMAGE="$repo@$digest"
}

if [ "$DZ_IMAGE" != "$DZ_IMAGE_PINNED" ]; then
  case "$DZ_IMAGE" in
    *@sha256:*) warn "DZ_IMAGE overrides this installer's image: running $DZ_IMAGE." ;;
    *) warn "DZ_IMAGE=$DZ_IMAGE is a tag, not a digest: this runs whatever it points at now, unchecked." ;;
  esac
fi
info "Pulling $DZ_IMAGE ..."
# A locally built image — testing a branch before it is published — has no registry to pull from,
# so a failed pull is only fatal when there is also nothing local to run. A digest pull is checked
# against the digest by Docker, and a local image found by digest holds exactly those bytes.
# Run by digest, so the container names the exact image it runs (docker inspect shows it) and a
# later move of the tag cannot change it.
if pull_pinned "$DZ_IMAGE" 2>/dev/null; then
  if [ -z "$RUN_IMAGE" ]; then
    RUN_IMAGE="$DZ_IMAGE"
    warn "The pull of $DZ_IMAGE reported no digest; running it by name."
  elif [ "$RUN_IMAGE" != "$DZ_IMAGE" ]; then
    info "$DZ_IMAGE is $RUN_IMAGE"
  fi
else
  $SUDO docker image inspect "$DZ_IMAGE" >/dev/null 2>&1 \
    || die "Could not pull $DZ_IMAGE, and no local image by that name. To run a local build, tag it and set DZ_IMAGE to the tag: docker build -t edge-connect:dev . && DZ_IMAGE=edge-connect:dev"
  warn "Could not pull $DZ_IMAGE; using the local image of that name already present."
  RUN_IMAGE="$DZ_IMAGE"
fi

info "Starting edge-connect bridge (env=$DZ_ENV)..."
$SUDO docker rm -f "$DZ_NAME" >/dev/null 2>&1 || true
# Bind-mount the keypair only when the secret was a file; a token-derived key is
# injected into the container after it starts (so it never touches the host disk).
# The json-file log driver is set explicitly with a size/count cap so this long-lived
# container can't fill the host disk (max-size=20m x max-file=3 ~= 60 MB ceiling),
# independent of the host daemon's default driver — and `docker logs` still works.
mount_args=()
[ "$KEY_SRC" = file ] && mount_args=(-v "$KEYFILE":"$KEYPAIR_DEST":"$MNT_OPT")
# Feed registry, if DZ_FEED_REGISTRY was set (see 4c above): bind-mounted read-only at the
# identical container-side path the bridge was told to read.
mount_args+=("${REGISTRY_MOUNT[@]}")
# The market-data allowlist's directory, if DZ_MARKET_DATA_ALLOWLIST was set (see 4c above).
mount_args+=("${ALLOWLIST_MOUNT[@]}")
# Relay bridge env vars to the container. The bridge reads every flag from an env var, so this is
# the only wiring needed to tune the WS sink, narrow feeds, or raise log level — no per-feature
# logic here. Only non-empty values are forwarded, except the sink binds below.
# This is an allowlist, not a wildcard: a bridge env var absent from it is silently NOT relayed,
# and the bridge falls back to its compiled default. Add new ones here.
PASSTHROUGH=(
  DZ_FEEDS DZ_PUBLISHER_PORTS DZ_IFACE DZ_RECV_BUF
  DZ_SUBSCRIPTION_REFRESH_SECS DZ_SUBSCRIPTION_GATING_DISABLE DZ_QUOTE_MAP
  DZ_MARKET_DATA_BIND DZ_MARKET_DATA_ALLOWLIST DZ_MARKET_DATA_SNAPSHOT_MS
  DZ_MARKET_DATA_THREADS DZ_MARKET_DATA_MAX_CONNS DZ_MARKET_DATA_WARM_TIMEOUT
  DZ_MARKET_DATA_BASE_URL DZ_MARKET_DATA_DOCS_URL DZ_MARKET_DATA_ATTRIBUTION_URL
  DZ_MARKET_DATA_TERMS_URL DZ_MARKET_DATA_STATUS_URL
  DZ_WS_ALLOWED_ORIGINS WS_HEARTBEAT_SECS WS_IDLE_TIMEOUT_SECS WS_MAX_CLIENTS
  WS_MAX_SUBS WS_MAX_INBOUND_PER_MIN WS_BROADCAST_CAPACITY
  DZ_API_BIND METRICS_BIND
  DZ_CHANNELS DZ_ADMIN_BIND DZ_FEED_REGISTRY DZ_FEED_REGISTRY_URL
  WS_INPUT_URL WS_INPUT_COINS PHOENIX_WS_INPUT_URL PHOENIX_WS_INPUT_MARKETS
  DZ_ARB_LEADER_TIMEOUT_SECS DZ_ARB_TRANSFER_MARGIN_US DZ_ARB_TRANSFER_WIN_RATE
  DZ_ARB_MATCH_WINDOW_SECS DZ_ARB_SAMPLE_INTERVAL_SECS DZ_ARB_MIN_WINDOW_SAMPLES
  DZ_ARB_BOOK_DEDUP_WINDOW_MS DZ_ARB_BOOK_RETENTION_SECS DZ_ARB_BOOK_TS_JUMP_SECS
  DZ_ARB_BOOK_RESEAT_SECS DZ_ARB_QUOTE_ID_MAX_JUMP
  DZ_SHRED_DISABLE DZ_SHRED_DEDUP_MODE DZ_SHRED_RPC_URL DZ_SHRED_FORWARD DZ_SHRED_SOURCES
  DZ_SHRED_CODE_PREFIX DZ_SHRED_PORT DZ_SHRED_DEDUP_WINDOW_SLOTS
  DZ_PROFILE RUST_LOG
)
env_args=()
for v in "${PASSTHROUGH[@]}"; do
  [ -n "${!v:-}" ] && env_args+=(-e "$v=${!v}")
done
# See 4c above: force DZ_FEED_REGISTRY_URL empty on the container so the bind-mounted file wins
# over the image's baked-in default, rather than being silently shadowed by it.
[ "$CLEAR_REGISTRY_URL" = 1 ] && env_args+=(-e "DZ_FEED_REGISTRY_URL=")
# The sink binds are forwarded whenever they are *set* — including set-but-empty (WS_BIND="") —
# so a sink can be disabled straight from the one-liner (an empty bind turns it off in the
# bridge). The preflight above may also have set/cleared WS_BIND in response to a conflict.
for v in WS_BIND HL_WS_BIND BINANCE_WS_BIND KALSHI_WS_BIND; do
  [ "${!v+set}" = set ] && env_args+=(-e "$v=${!v}")
done
# A market-data host turns the admin surface and /v1 off by setting them empty, and the bridge
# refuses to start if the admin surface arrives at its default instead, so under that profile an
# empty value of these two is relayed too. Only these: the script itself exports other variables
# empty (DZ_FEEDS), which the bridge would read as a value.
if [ "${DZ_PROFILE:-}" = market-data ]; then
  for v in DZ_ADMIN_BIND DZ_API_BIND; do
    if [ "${!v+set}" = set ] && [ -z "${!v}" ]; then env_args+=(-e "$v="); fi
  done
fi
$SUDO docker run -d --name "$DZ_NAME" \
  --restart unless-stopped \
  --stop-timeout 60 \
  --log-driver json-file \
  --log-opt max-size=20m \
  --log-opt max-file=3 \
  --network host \
  --cap-add NET_ADMIN --cap-add NET_RAW \
  --device /dev/net/tun \
  -e DZ_ENV="$DZ_ENV" \
  "${env_args[@]}" \
  "${mount_args[@]}" \
  "$RUN_IMAGE" >/dev/null

# wait for the daemon socket (the entrypoint logs "doublezerod ready" before the bridge starts)
info "Waiting for the daemon..."
for _ in $(seq 1 30); do
  $SUDO docker logs "$DZ_NAME" 2>&1 | grep -q "doublezerod ready" && break
  $SUDO docker ps -q --filter "name=^${DZ_NAME}$" | grep -q . || die "Container exited early. Logs: sudo docker logs $DZ_NAME"
  sleep 1
done

# Deliver a token-derived key by piping it straight into the container's
# filesystem, so the plaintext keypair lives only in the container (and is gone
# when the container is removed). A file secret is already bind-mounted above.
if [ "$KEY_SRC" = token ]; then
  printf '%s' "$KEY_JSON" | $SUDO docker exec -i "$DZ_NAME" \
    sh -c 'umask 077; mkdir -p /root/.config/doublezero && cat > /root/.config/doublezero/id.json'
  info "Installed keypair into the container (not stored on the host)."
fi

# ----------------------------------------------------------------------------
# 7. connect (`doublezero connect multicast`, retried until the tunnel is up)
# ----------------------------------------------------------------------------
# True iff the daemon reports a live session. `doublezero status --json` carries
# response.doublezero_status.session_status, whose live values END in "Up" ("BGP
# Session Up", "PIM Adjacency Up") while every failure value ("BGP Session Down",
# "Network Unreachable", the CLI's synthesized "disconnected") does not -- so match
# the suffix, never one literal. Grepping the JSON key rather than the human table
# avoids depending on column layout, and on jq, which the image doesn't ship.
# `timeout`, when present, bounds each probe against a wedged daemon -- the same 5s the
# container's own probe uses (docker-entrypoint.sh), since this path adds `docker exec`
# overhead on top and a probe that gives up early would report a live tunnel as absent.
DZ_PROBE=()
if command -v timeout >/dev/null 2>&1; then DZ_PROBE=(timeout 5); fi
dz_connected() {
  # Capture, then match in-shell: piping into `grep -q` under `set -o pipefail` can
  # report the probe as failed when grep's early exit SIGPIPEs the writer (cf. #70).
  local json
  json="$($SUDO "${DZ_PROBE[@]}" docker exec "$DZ_NAME" doublezero status --json 2>/dev/null || true)"
  [[ "$json" =~ \"session_status\"[[:space:]]*:[[:space:]]*\"[^\"]*[Uu]p\" ]]
}

# The session comes up some seconds AFTER `connect` returns, so poll rather than guess.
wait_for_session() {
  local n
  info "Waiting for the daemon to report a live session..."
  for n in $(seq 1 "$1"); do
    dz_connected && return 0
    sleep 1
  done
  return 1
}

# Give a cold daemon a head start on device probing before the first attempt (see
# spin_sleep). The head start is not itself the fix: the CLI already waits up to 60s
# for daemon readiness internally and can still lose the race, so a failed attempt is
# retried and the closing message reports what actually happened (#132).
spin_sleep 30 "Letting the daemon finish bootstrapping"
# Allocate a pseudo-TTY when our stdout is a terminal so the CLI streams its
# normal output to the screen (without -t, docker exec gives it no TTY and the
# command's output is suppressed).
EXEC_TTY=""; [ -t 1 ] && EXEC_TTY="-t"
# NOTE: connect requires the host's public IP to have an access pass / allowlisted
# user onchain for $DZ_ENV. If this errors with an access-pass message, that
# provisioning step still needs to happen. Once the tunnel is up, the bridge
# self-heals onto the doublezero1 interface within ~30s and quotes begin flowing.
# Re-attempting is safe: `connect multicast` re-activates an existing user account
# rather than rejecting it (only `--device`, which we never pass, can clash).
CONNECT_STATE=failed
attempt=1
while :; do
  # From the second attempt on the tunnel may already be up: a client-side timeout
  # can outlive a connect the daemon went on to complete.
  if [ "$attempt" -gt 1 ] && dz_connected; then CONNECT_STATE=connected; break; fi
  info "Connecting: doublezero connect multicast (attempt $attempt/$CONNECT_ATTEMPTS)"
  if $SUDO docker exec $EXEC_TTY "$DZ_NAME" doublezero connect multicast; then
    # Exit 0 is not a live tunnel: the CLI also returns 0 after printing "Tunnel
    # provisioning in progress" when its own provisioning poll times out.
    if wait_for_session "$SESSION_POLL_TRIES"; then CONNECT_STATE=connected; else CONNECT_STATE=pending; fi
    break
  fi
  warn "connect attempt $attempt/$CONNECT_ATTEMPTS failed (on a cold daemon it is still probing devices; also common: no access pass for this IP; provider firewall/NAT; or a default-deny host firewall dropping the decapsulated inner multicast on doublezero1). See the firewall notes above."
  if [ "$attempt" -ge "$CONNECT_ATTEMPTS" ]; then break; fi
  spin_sleep "${CONNECT_BACKOFF[$((attempt - 1))]}" "Waiting before connect attempt $((attempt + 1))/$CONNECT_ATTEMPTS"
  attempt=$((attempt + 1))
done
# The last attempt's error can likewise outlive a connect that landed, so ask the
# daemon before declaring a failure.
if [ "$CONNECT_STATE" = failed ] && wait_for_session "$SESSION_POLL_TRIES"; then
  CONNECT_STATE=connected
fi

# ----------------------------------------------------------------------------
# 8. status + management hints
# ----------------------------------------------------------------------------
HOST_IPS="$(hostname -I 2>/dev/null || true)"
# A wildcard bind prints as this host's first address of the same family: an IPv4-only listener
# is unreachable at an IPv6 address, and the reverse.
url_host() {
  local ip
  case "$1" in
    ''|0.0.0.0)
      for ip in $HOST_IPS; do case "$ip" in *:*) ;; *) printf '%s' "$ip"; return ;; esac; done
      printf '127.0.0.1' ;;
    '[::]')
      for ip in $HOST_IPS; do case "$ip" in *:*) printf '[%s]' "$ip"; return ;; esac; done
      printf '[::1]' ;;
    *) printf '%s' "$1" ;;
  esac
}
# Reflect any WS_BIND override in the printed URL (take the port after the last colon).
[ -n "${WS_BIND:-}" ]  && WS_PORT="${WS_BIND##*:}"
ws_host="$(url_host "$(ws_addr)")"
echo
# Brief pause so the freshly-connected tunnel settles before we read status.
spin_sleep 5 "Waiting for the tunnel to settle"
$SUDO docker exec "$DZ_NAME" doublezero status || true
echo

# The image bakes in DZ_FEED_REGISTRY_URL (the hosted feeds document); a host that can't reach
# it falls back to the built-in copy SILENTLY BY DESIGN (see ingest/registry.rs), so the bridge's
# own "feed registry resolved" startup log line is the only signal of which one actually loaded.
# Surface it here rather than leaving the operator to go find it. The resolve happens at process
# start (well before this point in the script), so one look back over the log is enough; retry
# briefly only to cover a slow container start.
registry_line=""
for _ in $(seq 1 10); do
  # `tracing`'s formatter colours this line, and `docker logs` passes those ANSI escapes straight
  # through -- strip them (a bare CSI-sequence match) so the operator sees plain text, not
  # "^[[3morigin^[[0m^[[2m=^[[0m...".
  registry_line="$($SUDO docker logs "$DZ_NAME" 2>&1 | grep "feed registry resolved" | tail -1 | sed -E 's/\x1b\[[0-9;]*[A-Za-z]//g' || true)"
  [ -n "$registry_line" ] && break
  sleep 1
done
if [ -n "$registry_line" ]; then
  info "Feed registry: ${registry_line#*feed registry resolved }"
else
  warn "Could not find the 'feed registry resolved' startup log line yet. Check: sudo docker logs $DZ_NAME | grep 'feed registry'"
fi
# Never claim a connection the daemon doesn't report (#132): this banner is the last
# thing a new user reads, and a container with no tunnel ingests nothing. The reverse
# matters as much -- everything between the verdict and here (the settle, the status
# print, the log poll) is time a mid-provisioning tunnel can come up in -- so re-probe
# rather than print a stale verdict over a session the table above just showed as live.
if [ "$CONNECT_STATE" != connected ] && dz_connected; then CONNECT_STATE=connected; fi

report_no_tunnel() {
  # A container that died after the readiness wait (a port bind, a crash loop) fails
  # every probe too; pointing that operator at access passes and firewalls sends them
  # after the wrong fault, so name what is actually down.
  local container_up=""
  $SUDO docker ps -q --filter "name=^${DZ_NAME}$" 2>/dev/null | grep -q . && container_up=1
  if [ -z "$container_up" ]; then
    warn "NOT CONNECTED, and the bridge container is no longer running -- the tunnel never came up because the container itself is down (it may be restarting or exiting on start)."
    echo
    echo "  Find out why:"
    echo "    sudo docker logs $DZ_NAME"
    echo "    sudo docker ps -a --filter name=$DZ_NAME"
    return 0
  fi
  if [ "$CONNECT_STATE" = pending ]; then
    warn "Not connected yet: connect was accepted but the daemon still reports no live session -- the tunnel may be mid-provisioning."
    echo
    echo "  Give it a minute, then check -- it may come up on its own:"
    echo "    sudo docker exec -it $DZ_NAME doublezero status"
    echo "  Only if it stays down, connect again:"
    echo "    sudo docker exec -it $DZ_NAME doublezero connect multicast"
    echo "  Logs:"
    echo "    sudo docker logs $DZ_NAME"
    return 0
  fi
  warn "NOT CONNECTED: all $CONNECT_ATTEMPTS connect attempts failed and the daemon reports no session. The bridge container is running, but with no tunnel it ingests no market data -- the WebSocket sink and shred forwarder stay idle."
  echo
  echo "  Try again by hand (a warm daemon usually connects immediately):"
  echo "    sudo docker exec -it $DZ_NAME doublezero connect multicast"
  echo "  Check the tunnel:"
  echo "    sudo docker exec -it $DZ_NAME doublezero status"
  echo "  Logs:"
  echo "    sudo docker logs $DZ_NAME"
  echo "  If it keeps failing: confirm an access pass covers this host's public IP, and that GRE (IP protocol 47) is permitted by the provider and the host firewall."
}

if [ "$CONNECT_STATE" != connected ]; then
  report_no_tunnel
elif ws_disabled; then
  info "Done. The WebSocket sink is disabled (WS_BIND=\"\"); the bridge ingests DZ Edge and (if configured) forwards shreds, but serves no WebSocket."
else
  # The WS sink and the shred forwarder are activated independently by the subscription reconciler
  # (docs/output-sinks.md), each only once this host is actually subscribed -- so a shreds-only host
  # serves no WebSocket, and a just-connected host may have neither yet. Rather than re-derive that
  # dynamic, per-feature state (it also depends on DZ_SHRED_SOURCES / DZ_SHRED_DISABLE), observe the
  # bridge's own decisions from its log (default warn,doublezero_edge_connect=info level):
  #   "activating WebSocket sink"                      -> quotes are being served
  #   "activating shred forwarder (subscribed groups)" -> shreds are being forwarded
  # A direct WS-port probe backstops the log line if RUST_LOG was lowered. The reconciler runs its
  # first post-connect pass within one refresh interval (DZ_SUBSCRIPTION_REFRESH_SECS, default 30s),
  # so wait up to that (capped) and stop as soon as either activates. The matching "inactive" log
  # lines aren't emitted for a feature that was never up, so inactivity is inferred from a full wait.
  refresh="${DZ_SUBSCRIPTION_REFRESH_SECS:-30}"; case "$refresh" in *[!0-9]*|'') refresh=30;; esac
  max_wait=$((refresh + 5)); if [ "$max_wait" -gt 35 ]; then max_wait=35; fi
  ws_up=""; shreds_up=""
  for _ in $(seq 1 "$max_wait"); do
    logs="$($SUDO docker logs "$DZ_NAME" 2>&1 || true)"
    if printf '%s' "$logs" | grep -q "activating WebSocket sink" || port_in_use "$WS_PORT"; then ws_up=1; fi
    if printf '%s' "$logs" | grep -q "activating shred forwarder"; then shreds_up=1; fi
    if [ -n "$ws_up" ] || [ -n "$shreds_up" ]; then break; fi
    sleep 1
  done
  if [ -n "$ws_up" ]; then
    info "Done. The bridge is serving normalized quotes:"
    echo "  WebSocket : ws://${ws_host}:${WS_PORT}            # normalized quotes (see PROTOCOL.md)"
  elif [ -n "$shreds_up" ]; then
    info "Done. Forwarding shreds. The WebSocket quote sink is idle -- it activates once this host is subscribed to a market-data feed."
    echo "  WebSocket : ws://${ws_host}:${WS_PORT}            # activates once >=1 market-data feed is subscribed"
  else
    info "Done. Connected."
    echo
    echo "  The WebSocket sink and shred forwarder activate once this host is subscribed to a"
    echo "  group -- a market-data feed for WS, an edge-solana-* group for shreds. Allow up to"
    echo "  one refresh interval (DZ_SUBSCRIPTION_REFRESH_SECS, default 30s)."
    echo
    echo "  WebSocket : ws://${ws_host}:${WS_PORT}            # once >=1 market-data feed is subscribed"
    echo "  Logs      : sudo docker logs $DZ_NAME"
  fi
fi
# Unset, a venue sink binds the bridge's loopback default; set empty, it is off.
: "${HL_WS_BIND=127.0.0.1:8082}" "${BINANCE_WS_BIND=127.0.0.1:8083}" "${KALSHI_WS_BIND=127.0.0.1:8084}"
# The Hyperliquid-compatible sink is not subscription-gated: it binds at bridge start, and a failed
# bind only warns. Its log line decides, since a port probe also passes when another process holds
# the port; the probe stands in only when RUST_LOG hides the info-level "listening" line.
if [ "$CONNECT_STATE" = connected ] && [ -z "$HL_WS_BIND" ]; then
  info "The Hyperliquid-compatible sink is disabled (HL_WS_BIND=\"\")."
elif [ "$CONNECT_STATE" = connected ]; then
  hl_log="$($SUDO docker logs "$DZ_NAME" 2>&1 | grep -E "Hyperliquid-compatible (WebSocket sink listening|sink disabled)" | tail -1 | sed -E 's/\x1b\[[0-9;]*[A-Za-z]//g' || true)"
  [ -z "$hl_log" ] && port_in_use "${HL_WS_BIND##*:}" && hl_log="sink listening"
  hl_host="$(url_host "${HL_WS_BIND%:*}")"
  case "$hl_log" in
    *"sink listening"*) echo "  Hyperliquid : ws://${hl_host}:${HL_WS_BIND##*:}            # Hyperliquid's own schema (docs/output-sinks.md)" ;;
    *"sink disabled"*) warn "The Hyperliquid-compatible sink is NOT serving (HL_WS_BIND=$HL_WS_BIND): ${hl_log#*sink disabled: }" ;;
    *) warn "Could not confirm the Hyperliquid-compatible sink on $HL_WS_BIND: neither its bind nor a bind failure is in the bridge log (RUST_LOG may hide them). Check: sudo docker logs $DZ_NAME | grep Hyperliquid" ;;
  esac
fi
# The Binance-compatible sink is advertised the same way. It serves one matching engine per path.
if [ "$CONNECT_STATE" = connected ] && [ -z "$BINANCE_WS_BIND" ]; then
  info "The Binance-compatible sink is disabled (BINANCE_WS_BIND=\"\")."
elif [ "$CONNECT_STATE" = connected ]; then
  bn_log="$($SUDO docker logs "$DZ_NAME" 2>&1 | grep -E "Binance-compatible (WebSocket sink listening|sink disabled)" | tail -1 | sed -E 's/\x1b\[[0-9;]*[A-Za-z]//g' || true)"
  [ -z "$bn_log" ] && port_in_use "${BINANCE_WS_BIND##*:}" && bn_log="sink listening"
  bn_host="$(url_host "${BINANCE_WS_BIND%:*}")"
  case "$bn_log" in
    *"sink listening"*)
      echo "  Binance USD-M : ws://${bn_host}:${BINANCE_WS_BIND##*:}/usdsm      # Binance's own schema (docs/output-sinks.md)"
      echo "  Binance spot  : ws://${bn_host}:${BINANCE_WS_BIND##*:}/spot" ;;
    *"sink disabled"*) warn "The Binance-compatible sink is NOT serving (BINANCE_WS_BIND=$BINANCE_WS_BIND): ${bn_log#*sink disabled: }" ;;
    *) warn "Could not confirm the Binance-compatible sink on $BINANCE_WS_BIND: neither its bind nor a bind failure is in the bridge log (RUST_LOG may hide them). Check: sudo docker logs $DZ_NAME | grep Binance" ;;
  esac
fi
# The Kalshi-compatible sink is advertised the same way, at the trade API's WebSocket path.
if [ "$CONNECT_STATE" = connected ] && [ -z "$KALSHI_WS_BIND" ]; then
  info "The Kalshi-compatible sink is disabled (KALSHI_WS_BIND=\"\")."
elif [ "$CONNECT_STATE" = connected ]; then
  kalshi_log="$($SUDO docker logs "$DZ_NAME" 2>&1 | grep -E "Kalshi-compatible (WebSocket sink listening|sink disabled)" | tail -1 | sed -E 's/\x1b\[[0-9;]*[A-Za-z]//g' || true)"
  [ -z "$kalshi_log" ] && port_in_use "${KALSHI_WS_BIND##*:}" && kalshi_log="sink listening"
  kalshi_host="$(url_host "${KALSHI_WS_BIND%:*}")"
  case "$kalshi_log" in
    *"sink listening"*) echo "  Kalshi      : ws://${kalshi_host}:${KALSHI_WS_BIND##*:}/trade-api/ws/v2   # Kalshi's own schema (docs/output-sinks.md)" ;;
    *"sink disabled"*) warn "The Kalshi-compatible sink is NOT serving (KALSHI_WS_BIND=$KALSHI_WS_BIND): ${kalshi_log#*sink disabled: }" ;;
    *) warn "Could not confirm the Kalshi-compatible sink on $KALSHI_WS_BIND: neither its bind nor a bind failure is in the bridge log (RUST_LOG may hide them). Check: sudo docker logs $DZ_NAME | grep Kalshi" ;;
  esac
fi
# A re-run without WS_BIND leaves an engine on another host without data; say why.
if [ "$CONNECT_STATE" = connected ] && [ -z "${WS_BIND+set}" ]; then
  info "The WebSocket is loopback-only; rerun with WS_BIND=0.0.0.0:8081 to serve engines on other hosts (no TLS or authentication: firewall the port)."
fi
echo
info "Manage with:"
echo "  sudo docker logs -f $DZ_NAME                            # bridge + daemon logs"
echo "  sudo docker exec -it $DZ_NAME doublezero status         # tunnel status"
echo "  sudo docker exec -it $DZ_NAME doublezero latency        # device latencies"
echo "  sudo docker stop $DZ_NAME && sudo docker rm $DZ_NAME    # disconnect, stop & remove"

# ----------------------------------------------------------------------------
# 9. offer the doublezero-edge CLI (host-side; a convenience, never load-bearing)
# ----------------------------------------------------------------------------
# doublezero-edge is a small agent-facing CLI over this container's /v1 (and, if enabled,
# /admin) HTTP API, packaged as a signed, dependency-free deb/rpm with no maintainer scripts (see
# release/.goreleaser.*.edge-cli.yaml). The bridge above is already up; nothing here can affect
# it -- declining, or any package-manager failure, only warns and moves on. Never `die`.
echo
offer_cli_package() {
  if command -v doublezero-edge >/dev/null 2>&1; then
    info "doublezero-edge CLI already installed ($(doublezero-edge --version 2>/dev/null || echo 'version unknown'))."
    return 0
  fi

  local pm=""
  if command -v apt-get >/dev/null 2>&1; then pm=apt
  elif command -v dnf >/dev/null 2>&1; then pm=dnf
  elif command -v yum >/dev/null 2>&1; then pm=yum
  fi

  # One repo for every environment: the CLI has no ledger coupling, so both overlays publish here,
  # and it is the repo a host running the DoubleZero client already trusts — no second key, no
  # second source file. Per-environment names were tried first and nothing subscribes to them.
  local cs_repo="doublezero"

  if [ -z "$pm" ]; then
    warn "No supported package manager (apt/dnf/yum) found; skipping the doublezero-edge CLI. Install it later: https://dl.cloudsmith.io/public/malbeclabs/$cs_repo/setup.<deb|rpm>.sh"
    return 0
  fi

  local manual="curl -1sLf https://dl.cloudsmith.io/public/malbeclabs/$cs_repo/setup.deb.sh | sudo -E bash && sudo apt install doublezero-edge"
  [ "$pm" = apt ] || manual="curl -1sLf https://dl.cloudsmith.io/public/malbeclabs/$cs_repo/setup.rpm.sh | sudo -E bash && sudo $pm install doublezero-edge"

  case "$DZ_INSTALL_CLI" in
    0) info "Skipping the doublezero-edge CLI (DZ_INSTALL_CLI=0). Install it later: $manual"; return 0 ;;
    1) : ;;
    *)
      # confirm()'s own '[ -r "$TTY" ]' check isn't enough: a readable /dev/tty inode can still
      # fail to OPEN with no controlling terminal (the same headless curl|bash / container case
      # section 3b already works around), and confirm() would then read into an unset 'ans' and
      # abort the whole script under 'set -u'. Probe an actual open first; no controlling
      # terminal means no answer, so this is attendantless: skip rather than crash.
      local want_cli=1
      if [ "$DZ_ASSUME_YES" != 1 ]; then
        if { : <"$TTY"; } 2>/dev/null; then
          # Break the offer across lines: it follows the bridge's own multi-line "Done" block, and
          # a single long sentence there reads as a wall of text rather than a question.
          printf '\n' >"$TTY"
          info "The doublezero-edge CLI is a read-only client for the Edge container."
          info "It provides an interface to view feed status, the product catalog,"
          info "candles and order books."
          printf '\n' >"$TTY"
          confirm "Also install it? Adds the malbeclabs/$cs_repo package repository if it isn't already configured." || want_cli=0
        else
          want_cli=0
        fi
      fi
      if [ "$want_cli" != 1 ]; then
        info "Skipping the doublezero-edge CLI. Install it later: $manual"
        return 0
      fi
      ;;
  esac

  local repo_configured=0
  case "$pm" in
    apt) apt-cache policy doublezero-edge 2>/dev/null | grep -q "Candidate:" \
           && ! apt-cache policy doublezero-edge 2>/dev/null | grep -q "Candidate: (none)" \
           && repo_configured=1 ;;
    dnf) dnf list --available doublezero-edge >/dev/null 2>&1 && repo_configured=1 ;;
    yum) yum list available doublezero-edge >/dev/null 2>&1 && repo_configured=1 ;;
  esac

  if [ "$repo_configured" = 1 ]; then
    info "The malbeclabs/$cs_repo repository is already configured; installing doublezero-edge directly."
  else
    info "Configuring the malbeclabs/$cs_repo Cloudsmith repository..."
    case "$pm" in
      apt)     local setup_url="https://dl.cloudsmith.io/public/malbeclabs/$cs_repo/setup.deb.sh" ;;
      dnf|yum) local setup_url="https://dl.cloudsmith.io/public/malbeclabs/$cs_repo/setup.rpm.sh" ;;
    esac
    # "$SUDO -E bash" only makes sense when $SUDO is non-empty; when we're already root (the
    # common container case) $SUDO is "" and a bare "-E" would be run as a command.
    local setup_runner=(bash)
    [ -n "$SUDO" ] && setup_runner=("$SUDO" -E bash)
    if ! curl -1sLf "$setup_url" | "${setup_runner[@]}"; then
      warn "Could not configure the malbeclabs/$cs_repo repository; skipping the doublezero-edge CLI. Install it later: $manual"
      return 0
    fi
  fi

  info "Installing doublezero-edge..."
  case "$pm" in
    apt)     $SUDO apt-get install -y doublezero-edge ;;
    dnf|yum) $SUDO "$pm" install -y doublezero-edge ;;
  esac || {
    warn "Installing doublezero-edge failed; continuing without it. Retry later: sudo $([ "$pm" = apt ] && echo "apt install" || echo "$pm install") doublezero-edge"
    return 0
  }
  info "Installed doublezero-edge CLI ($(doublezero-edge --version 2>/dev/null || echo 'version unknown'))."
}
offer_cli_package

# The CLI offer owns the last screenful, and the tunnel's state is what the operator
# has to act on -- restate it rather than let "Installed doublezero-edge CLI" close a
# run that never connected.
if [ "$CONNECT_STATE" != connected ]; then
  echo
  warn "Reminder: this host is NOT connected to DoubleZero (see above) -- no market data flows until 'sudo docker exec -it $DZ_NAME doublezero connect multicast' succeeds."
fi
