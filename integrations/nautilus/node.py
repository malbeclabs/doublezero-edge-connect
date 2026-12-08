"""Runs a NautilusTrader TradingNode on one engine of edge-connect's Binance sink: `node.py usdsm|spot`.

The data client is the stock one, configured as docs/output-sinks.md tells a user to, except that
instruments load from stub.py's fixture rather than Binance's REST API. Exits 0 once quotes and trades
from that engine, and only that engine, have arrived.
"""

import argparse
import sys

from nautilus_trader.adapters.binance import BINANCE
from nautilus_trader.adapters.binance import BinanceAccountType
from nautilus_trader.adapters.binance import BinanceDataClientConfig
from nautilus_trader.adapters.binance import BinanceInstrumentProviderConfig
from nautilus_trader.adapters.binance import BinanceLiveDataClientFactory
from nautilus_trader.common.actor import Actor
from nautilus_trader.config import LoggingConfig
from nautilus_trader.config import TradingNodeConfig
from nautilus_trader.live.node import TradingNode
from nautilus_trader.model.data import QuoteTick
from nautilus_trader.model.data import TradeTick
from nautilus_trader.model.enums import AggressorSide
from nautilus_trader.model.identifiers import InstrumentId

# Instrument, account type, and how stub.py prices that engine's BTCUSDT: a band, then price and size precision.
ENGINES = {
    "usdsm": ("BTCUSDT-PERP.BINANCE", BinanceAccountType.USDT_FUTURES, (60_000, 70_000), 2, 3),
    "spot": ("BTCUSDT.BINANCE", BinanceAccountType.SPOT, (80_000, 90_000), 8, 8),
}
WANT = 20


class Probe(Actor):
    def __init__(self, instrument_id, band, price_precision, size_precision, done):
        super().__init__()
        self.instrument_id, self.band, self.done = instrument_id, band, done
        self.price_precision, self.size_precision = price_precision, size_precision
        self.quotes, self.trades, self.problems = 0, [], []

    def on_start(self):
        if self.cache.instrument(self.instrument_id) is None:
            self.problems.append(f"{self.instrument_id} did not load from the fixture")
        self.subscribe_quote_ticks(self.instrument_id)
        self.subscribe_trade_ticks(self.instrument_id)

    def on_quote_tick(self, tick: QuoteTick):
        self.quotes += 1
        self.check(tick, tick.bid_price, tick.bid_size)
        self.check(tick, tick.ask_price, tick.ask_size)
        if not tick.bid_price < tick.ask_price:
            self.problems.append(f"crossed quote {tick}")
        self.finish_if_done()

    def on_trade_tick(self, tick: TradeTick):
        self.trades.append(tick)
        self.check(tick, tick.price, tick.size)
        side = AggressorSide.SELLER if int(tick.trade_id.value) % 4 == 0 else AggressorSide.BUYER
        if tick.aggressor_side != side:
            self.problems.append(f"{tick} has the wrong aggressor side")
        self.finish_if_done()

    def check(self, tick, price, size):
        low, high = self.band
        if not low < float(price) < high:
            self.problems.append(f"{tick} is outside {self.band}, so not this engine's")
        for value, want in ((price, self.price_precision), (size, self.size_precision)):
            if value.precision != want:
                self.problems.append(f"{tick} has {value} at precision {value.precision}, the feed declares {want}")

    def finish_if_done(self):
        if self.problems or (self.quotes >= WANT and len(self.trades) >= WANT):
            self.done()

    def verdict(self):
        ids = {t.trade_id for t in self.trades}
        yield from self.problems
        if self.quotes < WANT:
            yield f"{self.quotes} quote ticks, wanted {WANT}"
        if len(self.trades) < WANT or len(ids) != len(self.trades):
            yield f"{len(self.trades)} trade ticks with {len(ids)} distinct ids, wanted {WANT} distinct"


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("engine", choices=ENGINES)
    parser.add_argument("--sink", required=True, help="the Binance sink's base URL, ws://host:port")
    parser.add_argument("--rest", required=True, help="stub.py's exchangeInfo, http://host:port")
    parser.add_argument("--timeout", type=float, default=60)
    args = parser.parse_args()
    instrument, account_type, band, price_precision, size_precision = ENGINES[args.engine]
    instrument_id = InstrumentId.from_str(instrument)

    client = BinanceDataClientConfig(
        account_type=account_type,
        base_url_ws=f"{args.sink}/{args.engine}",
        base_url_http=args.rest,
        instrument_provider=BinanceInstrumentProviderConfig(load_ids=frozenset([instrument_id])),
    )
    node = TradingNode(TradingNodeConfig(
        trader_id=f"DZ-{args.engine.upper()}-001",
        logging=LoggingConfig(log_level="INFO"),
        data_clients={BINANCE: client},
    ))
    node.add_data_client_factory(BINANCE, BinanceLiveDataClientFactory)
    node.build()
    stopping = []

    def stop():
        if not stopping:
            stopping.append(True)
            node.stop()

    probe = Probe(instrument_id, band, price_precision, size_precision, stop)
    node.trader.add_actor(probe)
    node.kernel.loop.call_later(args.timeout, stop)
    try:
        node.run()
    finally:
        node.dispose()

    problems = list(probe.verdict())
    for problem in problems:
        print(f"FAIL {args.engine}: {problem}")
    if not problems:
        print(f"PASS {args.engine}: {probe.quotes} quote ticks, {len(probe.trades)} trade ticks")
    sys.exit(1 if problems else 0)


if __name__ == "__main__":
    main()
