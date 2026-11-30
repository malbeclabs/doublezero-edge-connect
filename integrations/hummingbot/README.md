# Hummingbot adapter

Feeds Hummingbot's own connectors from edge-connect's normalized WebSocket ([PROTOCOL.md](../../PROTOCOL.md)). A connector's order books and public trades come from edge-connect; order entry, account streams, funding and mark price stay on the venue. Hummingbot is neither forked nor patched on disk.

Hummingbot hard-codes connector URLs and has no plugin mechanism, so the adapter replaces a connector's order-book data source when a V2 script loads it. Pointing the stock Hyperliquid connector at edge-connect's [Hyperliquid-compatible sink](../../docs/output-sinks.md#hyperliquid-compatible-sink) instead freezes funding and mark price, and gives every trade the same ID.

## Supported connectors

| Connector | From edge-connect | From the venue |
|---|---|---|
| `hyperliquid_perpetual` | Order books and trades, for native perps and HIP-3 markets such as `XYZ:XYZ100-USD` | Funding, mark and index price, orders, account, trading rules |
| `hyperliquid` (spot) | Order books and trades | Orders, account, trading rules |

edge-connect carries no Hyperliquid spot feed today, so a `hyperliquid` pair waits at startup, logging that edge-connect carries no such market.

Funding stays on Hummingbot's own connector, bug included: from its first WebSocket update on, v2.18.0 fills `FundingInfo.rate` with the market's open interest (`_parse_funding_info_message`). Mark and index price are unaffected.

The bridge must be subscribed to both of a market's groups: the book comes from `edge-hyper-hl-mbo` (`edge-hyper-xyz-mbo` for `xyz:` markets) and trades from `edge-hyper-hl-tob` (`edge-hyper-xyz-tob`). It joins the groups its access pass allows, and on its host the [`doublezero-edge`](../../README.md#query-market-data-the-doublezero-edge-cli) CLI lists them: `doublezero-edge diagnose --jq '.diagnostics.subscriptions.market_data_codes'`.

Binance is not supported: edge-connect carries only its top of book, and Hummingbot's depth queries return NaN on a one-level book.

## Install

The adapter needs a running edge-connect bridge ([Install](../../README.md#install)) and Hummingbot v2.18.0, the release [CI tests](#tested-hummingbot-versions). Hummingbot's [`hbot` guide](https://github.com/hummingbot/hummingbot/blob/v2.18.0/hummingbot/cli/README.md#running-in-docker) covers running it in Docker. Hummingbot's `docker-compose.yml` pulls `:latest`, so set `image: hummingbot/hummingbot:version-2.18.0` there.

Copy `dz_hummingbot/` into Hummingbot's `scripts/` directory, which that `docker-compose.yml` mounts at `/home/hummingbot/scripts`. It needs nothing Hummingbot does not already ship.

```bash
git clone https://github.com/malbeclabs/doublezero-edge-connect
cp -r doublezero-edge-connect/integrations/hummingbot/dz_hummingbot <hummingbot>/scripts/
```

## Use

Call `use_doublezero` at the top level of a V2 script, here `scripts/dz_book.py`:

```python
import os

from hummingbot.core.data_type.common import MarketDict, PriceType
from hummingbot.strategy.strategy_v2_base import StrategyV2Base, StrategyV2ConfigBase

from scripts.dz_hummingbot import use_doublezero

use_doublezero(["hyperliquid_perpetual"], url="ws://127.0.0.1:8081")

CONNECTOR = "hyperliquid_perpetual_paper_trade"


class DoubleZeroBookConfig(StrategyV2ConfigBase):
    script_file_name: str = os.path.basename(__file__)

    def update_markets(self, markets: MarketDict) -> MarketDict:
        markets[CONNECTOR] = {"BTC-USD"}
        return markets


class DoubleZeroBook(StrategyV2Base):
    def on_tick(self):
        mid = self.connectors[CONNECTOR].get_price_by_type("BTC-USD", PriceType.MidPrice)
        self.logger().info(f"BTC-USD mid {mid}")
```

Hummingbot imports a script before it builds the script's connectors, which is what lets the call take effect. Hummingbot reloads the script on every `start`; calling `use_doublezero` again replaces the URL.

The example runs on paper trading, which needs no keys but needs `hyperliquid_perpetual` among the paper exchanges in `conf/conf_client.yml`:

```yaml
paper_trade:
  paper_trade_exchanges:
  - hyperliquid_perpetual
```

A paper script that places orders also needs a `USD` balance under `paper_trade.paper_trade_account_balance`, which has none by default. Paper trading has no funding. To trade live, set `CONNECTOR` to `hyperliquid_perpetual` and add its keys first, with `connect hyperliquid_perpetual` in the interactive client or `hbot connect hyperliquid_perpetual`.

In v2.18, a V2 script starts from a config file in `conf/scripts/`: here `dz_book.yml`, holding the one line `script_file_name: dz_book.py`. Start it with `start --v2 dz_book.yml` in the interactive client, or `hbot start dz_book.yml`.

**The replacement is process-wide and lasts until Hummingbot exits.** Every connector of that type reads edge-connect from then on, including those that `MarketDataProvider` and paper trading build, and those of strategies that never call `use_doublezero`, V1 strategies among them. The interactive client imports every script in `scripts/` when it starts, so there, one script that calls `use_doublezero` applies it whichever strategy you run. Run strategies that should read the venue's own feed from an install without such a script. `hbot`, by contrast, imports no script but the one it starts: there, a strategy reads edge-connect only if that script, or a controller it loads, calls `use_doublezero`, and otherwise reads the venue's own feed, with no warning.

**Which URL.** The bridge serves `ws://127.0.0.1:8081` by default.

- Hummingbot on the bridge's machine, outside Docker or in a container on the host network (Hummingbot's own `docker-compose.yml` runs it that way): `ws://127.0.0.1:8081`.
- A bridge on another host: `ws://<host>:8081`, with the bridge started with `WS_BIND=0.0.0.0:8081`. It has no TLS or authentication, so firewall the port. Across a network you do not trust, anyone on the path can rewrite the books you quote against: put the bridge behind a TLS reverse proxy and use `wss://<host>` instead.

**Controllers.** A V2 controller can call `use_doublezero` at its module's top level instead: Hummingbot imports a script's controllers while it loads their configs, before it builds any connector. That holds while the script's `init_markets` calls `load_controller_configs`, as `StrategyV2Base`'s does and `v2_with_controllers.py` inherits; a script that overrides it without that call must call `use_doublezero` itself. Hummingbot's own controllers, and the `v2_with_controllers.py` that runs them, never call it.

**V1 strategies cannot call it**, since they load no user code before their connectors are built, though in the interactive client the scope above still reaches them.

## What to expect

- Each connector that reads edge-connect logs `<connector> reads its order books and trades from edge-connect at <url>` when Hummingbot builds it, and is otherwise quiet while it works. No such line means no connector reads edge-connect: `use_doublezero` never ran, or did not name the strategy's connector.
- A pair's first book comes from edge-connect's replay rather than the venue's REST API, and edge-connect's later corrections arrive as ordinary book updates. Hummingbot sees a book only at the end of each logical event, never mid-event.
- A pair Hummingbot starts with waits for its book, and the connector's startup with it, logging every 30 seconds what it waits for: edge-connect may name a market only once it has priced it, so one it does not carry yet can still arrive. For `not connected`, check the URL, then run `doublezero-edge diagnose` on the bridge's host, since the bridge serves its WebSocket only while subscribed to a market-data group. A symbol two edge-connect markets share, and a pair whose subscription edge-connect refuses, stop the startup with an error naming them. A pair added at runtime is refused, and removed from the connector again, if edge-connect refuses it or has served no book for it within 60 seconds.
- While edge-connect is unreachable, or reports the venue's feed down, the adapter empties the pair's book, so its prices read NaN and Hummingbot logs that the book is empty, rather than leave a strategy quoting against a stale book. The book returns whole with edge-connect's next update to it, never with the copy edge-connect replays to a new connection, which an outage there leaves stale. Two cases can still read stale with nothing logged: a pair's first book, which is that copy, when edge-connect is mid-outage as Hummingbot starts; and a book whose order-book feed falls silent alone, since edge-connect reports only the venue's quote feed.
- Each pair takes two of the 256 subscriptions edge-connect allows a client by default, plus one per connector, so a connector carries up to 127 pairs.
- Testnet connectors keep the venue's feed, since edge-connect carries mainnet.

## Tested Hummingbot versions

CI runs the tests and an end-to-end check in each supported release's published image. Today that is Hummingbot v2.18.0 (`hummingbot/hummingbot:version-2.18.0`), listed in the `image` matrix of [`.github/workflows/hummingbot.yml`](../../.github/workflows/hummingbot.yml).

- `tests/` covers the book assembler against PROTOCOL.md's rules, and the data source against a stub edge-connect driving Hummingbot's real order-book tracker. Run them from this directory against a Hummingbot checkout compiled with `./compile`, as `PYTHONPATH=<hummingbot> python -m pytest`, or in an image as CI does: `docker run --rm -v "$PWD:/work:ro" -w /work -e PYTHONPATH=/home/hummingbot hummingbot/hummingbot:version-2.18.0 python -m pytest -p no:cacheprovider`.
- `e2e/run.sh <image>` runs a V2 script in a Hummingbot image against `e2e/stub.py`, which plays a synthetic edge-connect session and Hyperliquid's public API. It checks that the books move, that trades carry distinct IDs, that funding changes after startup, and that neither edge-connect nor Hyperliquid was asked for anything it does not serve.
