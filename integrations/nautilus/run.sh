#!/usr/bin/env bash
# Runs the E2E against a built bridge, with NautilusTrader installed in `python3`:
#   integrations/nautilus/run.sh target/debug/doublezero-edge-connect
# Where the default route drops multicast, as in some containers, DZ_E2E_IFACE=127.0.0.1 pins both ends.
set -euo pipefail

bin="$(realpath "$1")"
here="$(cd "$(dirname "$0")" && pwd)"
logs="$(mktemp -d)"
sink=127.0.0.1:18083
rest=127.0.0.1:18180
iface="${DZ_E2E_IFACE:-}"
pids=()

finish() {
  status=$?
  if [ "$status" -ne 0 ]; then
    for log in "$logs"/*.log; do
      echo "--- $(basename "$log")"
      tail -n 60 "$log"
    done
  fi
  kill "${pids[@]}" 2>/dev/null || true
}
trap finish EXIT

RUST_LOG=info "$bin" --feed-registry "$here/registry.json" --feed-registry-url "" --iface "${iface:-0.0.0.0}" \
  --subscription-gating-disable --binance-ws-bind "$sink" \
  --ws-bind "" --hl-ws-bind "" --kalshi-ws-bind "" --api-bind "" --admin-bind "" \
  > "$logs/bridge.log" 2>&1 &
pids+=($!)
python3 "$here/stub.py" --http-port "${rest##*:}" ${iface:+--iface "$iface"} > "$logs/stub.log" 2>&1 &
pids+=($!)

deadline=$((SECONDS + 30))
until [ "$(grep -c "DZ Edge multicast receiver bound" "$logs/bridge.log")" -ge 2 ]; do
  if [ "$SECONDS" -gt "$deadline" ]; then
    echo "the bridge did not bind both Binance receivers"
    exit 1
  fi
  sleep 1
done

for engine in usdsm spot; do
  timeout -k 10 120 python3 "$here/node.py" "$engine" --sink "ws://$sink" --rest "http://$rest" > "$logs/node-$engine.log" 2>&1
  tail -n 1 "$logs/node-$engine.log"
done
