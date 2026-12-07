# NautilusTrader end-to-end test

Proves that NautilusTrader's stock Binance data client reads quotes and trades from edge-connect's [Binance-compatible sink](../../docs/output-sinks.md#binance-compatible-sink), on both USD-M (`/usdsm`) and spot (`/spot`). There is no adapter: a Nautilus node needs only the sink's URL, as that section describes.

`run.sh` starts a built bridge on `registry.json` and `stub.py`, which multicasts Binance top-of-book datagrams for each engine and serves `fixtures/` as Binance's `exchangeInfo`, since Binance's REST API is unreachable from many CI regions. It then runs `node.py` once per engine: a `TradingNode` whose Binance data client subscribes to BTCUSDT quotes and trades. A node passes once 20 of each arrive with the stub's aggressor sides and the feed's precision, priced in its own engine's band. The stub prices the two engines' BTCUSDT far apart, so a tick from the wrong engine fails.

```bash
cargo build --locked --bin doublezero-edge-connect
python3 -m venv /tmp/nautilus && /tmp/nautilus/bin/pip install nautilus_trader==1.231.0
PATH="/tmp/nautilus/bin:$PATH" integrations/nautilus/run.sh target/debug/doublezero-edge-connect
```

Where the default route drops multicast, as in some containers, set `DZ_E2E_IFACE=127.0.0.1`.

## Tested NautilusTrader versions

CI runs this for each release in the `nautilus` matrix of [`.github/workflows/nautilus.yml`](../../.github/workflows/nautilus.yml), today v1.231.0. It runs the Python client a Python `TradingNode` uses; Nautilus's Rust clients are checked only against the frame shapes in [`tests/binance_sink_shapes.rs`](../../tests/binance_sink_shapes.rs).
