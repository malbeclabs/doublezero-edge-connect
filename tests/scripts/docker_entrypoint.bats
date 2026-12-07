#!/usr/bin/env bats
#
# docker-entrypoint.sh, run end to end against stubs of the base image's entrypoint and the bridge.

load _helpers

setup() {
  STUB_BIN="$BATS_TEST_TMPDIR/bin"
  mkdir -p "$STUB_BIN"
  export DZ_SOCK="$BATS_TEST_TMPDIR/doublezerod.sock"
  export BASE_ENTRYPOINT="$STUB_BIN/base-entrypoint"
  export BRIDGE_RAN="$BATS_TEST_TMPDIR/bridge-ran"

  # The daemon: like doublezerod, it cannot bind over an existing socket file.
  cat >"$BASE_ENTRYPOINT" <<'EOF'
#!/usr/bin/env bash
exec python3 -c 'import socket, sys, time
s = socket.socket(socket.AF_UNIX)
s.bind(sys.argv[1])
s.listen()
time.sleep(30)' "$DZ_SOCK"
EOF

  # The bridge: runs only once a daemon is listening behind the socket.
  cat >"$STUB_BIN/doublezero-edge-connect" <<'EOF'
#!/usr/bin/env bash
for _ in $(seq 1 50); do
  python3 -c 'import socket, sys; socket.socket(socket.AF_UNIX).connect(sys.argv[1])' "$DZ_SOCK" 2>/dev/null \
    && { touch "$BRIDGE_RAN"; exit 0; }
  sleep 0.1
done
exit 1
EOF
  chmod +x "$STUB_BIN"/*
}

@test "a socket left by the previous run: the daemon still starts and the bridge reaches it" {
  python3 -c 'import socket, sys; socket.socket(socket.AF_UNIX).bind(sys.argv[1])' "$DZ_SOCK"
  [ -S "$DZ_SOCK" ] || { echo "# could not plant the stale socket"; false; }
  local out="$BATS_TEST_TMPDIR/out" rc=0
  PATH="$STUB_BIN:$PATH" timeout 30 bash "$REPO_ROOT/docker-entrypoint.sh" >"$out" 2>&1 3>&- || rc=$?
  [ -e "$BRIDGE_RAN" ] || { echo "# the bridge never reached a live daemon (exit $rc):"; sed 's/^/#   /' "$out"; false; }
  grep -q "removing existing $DZ_SOCK" "$out" || { echo "# the removal was not logged:"; sed 's/^/#   /' "$out"; false; }
}

@test "a dangling symlink at the socket path is removed too" {
  ln -s "$BATS_TEST_TMPDIR/gone" "$DZ_SOCK"
  local out="$BATS_TEST_TMPDIR/out" rc=0
  PATH="$STUB_BIN:$PATH" timeout 30 bash "$REPO_ROOT/docker-entrypoint.sh" >"$out" 2>&1 3>&- || rc=$?
  [ -e "$BRIDGE_RAN" ] || { echo "# the bridge never reached a live daemon (exit $rc):"; sed 's/^/#   /' "$out"; false; }
}

stub_dz_cli() {
  export DZ_CALLS="$BATS_TEST_TMPDIR/dz-calls" DZ_SESSION="$BATS_TEST_TMPDIR/dz-session"
  cat >"$STUB_BIN/doublezero" <<'STUB'
#!/usr/bin/env bash
echo "$*" >>"$DZ_CALLS"
case "$*" in
  "status --json")
    if [ -e "$DZ_SESSION" ]; then
      echo '[{"response":{"doublezero_status":{"session_status":"BGP Session Up"}}}]'
    else
      echo '[{"response":{"doublezero_status":{"session_status":"disconnected"}}}]'
    fi ;;
  "connect multicast") [ -n "${DZ_CONNECT_FAILS:-}" ] || touch "$DZ_SESSION" ;;
  disconnect) sleep "${DZ_DISCONNECT_SECS:-0}"; rm -f "$DZ_SESSION" ;;
esac
STUB
  chmod +x "$STUB_BIN/doublezero"
  export DZ_RECONNECT_MARKER="$BATS_TEST_TMPDIR/state/reconnect" DZ_RECONNECT_DELAY=0
}

stub_long_bridge() {
  cat >"$STUB_BIN/doublezero-edge-connect" <<'STUB'
#!/usr/bin/env bash
touch "$BRIDGE_RAN"
exec sleep 30
STUB
  chmod +x "$STUB_BIN/doublezero-edge-connect"
}

wait_for() {
  local limit=$(( $1 * 10 )); shift
  for _ in $(seq 1 "$limit"); do "$@" && return 0; sleep 0.1; done
  return 1
}

@test "a stop that disconnected a live session is reconnected on the next start" {
  stub_dz_cli; stub_long_bridge
  mkdir -p "$(dirname "$DZ_RECONNECT_MARKER")"; touch "$DZ_RECONNECT_MARKER"
  local out="$BATS_TEST_TMPDIR/out"
  PATH="$STUB_BIN:$PATH" bash "$REPO_ROOT/docker-entrypoint.sh" >"$out" 2>&1 3>&- &
  local pid=$!
  wait_for 20 test ! -e "$DZ_RECONNECT_MARKER" \
    || { kill $pid; echo "# the marker was never cleared:"; sed 's/^/#   /' "$out"; false; }
  grep -qx "connect multicast" "$DZ_CALLS"
  [ -e "$DZ_SESSION" ]
  kill -0 $pid || { echo "# the reconnect job ending took the container down:"; sed 's/^/#   /' "$out"; false; }
  kill -TERM $pid; wait $pid || true
}

@test "a start with no marker never connects" {
  stub_dz_cli; stub_long_bridge
  local out="$BATS_TEST_TMPDIR/out"
  PATH="$STUB_BIN:$PATH" bash "$REPO_ROOT/docker-entrypoint.sh" >"$out" 2>&1 3>&- &
  local pid=$!
  wait_for 20 test -e "$BRIDGE_RAN" || { kill $pid; sed 's/^/#   /' "$out"; false; }
  sleep 1
  kill -TERM $pid; wait $pid || true
  ! grep -q "^connect" "$DZ_CALLS" 2>/dev/null
}

@test "SIGTERM with a live session writes the marker, then disconnects" {
  stub_dz_cli; stub_long_bridge
  touch "$DZ_SESSION"
  local out="$BATS_TEST_TMPDIR/out"
  PATH="$STUB_BIN:$PATH" bash "$REPO_ROOT/docker-entrypoint.sh" >"$out" 2>&1 3>&- &
  local pid=$!
  wait_for 20 test -e "$BRIDGE_RAN" || { kill $pid; sed 's/^/#   /' "$out"; false; }
  kill -TERM $pid; wait $pid || true
  [ -e "$DZ_RECONNECT_MARKER" ] || { echo "# no marker:"; sed 's/^/#   /' "$out"; false; }
  grep -qx "disconnect" "$DZ_CALLS"
  [ ! -e "$DZ_SESSION" ]
}

@test "SIGTERM with no live session leaves no marker" {
  stub_dz_cli; stub_long_bridge
  local out="$BATS_TEST_TMPDIR/out"
  PATH="$STUB_BIN:$PATH" bash "$REPO_ROOT/docker-entrypoint.sh" >"$out" 2>&1 3>&- &
  local pid=$!
  wait_for 20 test -e "$BRIDGE_RAN" || { kill $pid; sed 's/^/#   /' "$out"; false; }
  kill -TERM $pid; wait $pid || true
  [ ! -e "$DZ_RECONNECT_MARKER" ]
  ! grep -qx "disconnect" "$DZ_CALLS" 2>/dev/null
}

@test "a stop during the reconnect job keeps the marker it writes" {
  stub_dz_cli; stub_long_bridge
  mkdir -p "$(dirname "$DZ_RECONNECT_MARKER")"; touch "$DZ_RECONNECT_MARKER" "$DZ_SESSION"
  export DZ_RECONNECT_DELAY=2 DZ_DISCONNECT_SECS=4
  local out="$BATS_TEST_TMPDIR/out"
  PATH="$STUB_BIN:$PATH" bash "$REPO_ROOT/docker-entrypoint.sh" >"$out" 2>&1 3>&- &
  local pid=$!
  wait_for 20 test -e "$BRIDGE_RAN" || { kill $pid; sed 's/^/#   /' "$out"; false; }
  kill -TERM $pid; wait $pid || true
  [ -e "$DZ_RECONNECT_MARKER" ] || { echo "# the marker was removed during the stop:"; sed 's/^/#   /' "$out"; false; }
  ! grep -q "reconnected to DoubleZero" "$out"
}

@test "a reconnect that never comes up keeps the marker and the container" {
  stub_dz_cli; stub_long_bridge
  mkdir -p "$(dirname "$DZ_RECONNECT_MARKER")"; touch "$DZ_RECONNECT_MARKER"
  export DZ_CONNECT_FAILS=1 DZ_RECONNECT_POLL_SECS=0
  local out="$BATS_TEST_TMPDIR/out"
  PATH="$STUB_BIN:$PATH" bash "$REPO_ROOT/docker-entrypoint.sh" >"$out" 2>&1 3>&- &
  local pid=$!
  wait_for 20 grep -q "could not reconnect" "$out" || { kill $pid; sed 's/^/#   /' "$out"; false; }
  [ "$(grep -cx "connect multicast" "$DZ_CALLS")" = 4 ]
  [ -e "$DZ_RECONNECT_MARKER" ]
  kill -0 $pid
  kill -TERM $pid; wait $pid || true
}
