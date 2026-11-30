"""Folds edge-connect's `book` and `order_book` batches (PROTOCOL.md) into price levels.

Pure Python, so it is testable without Hummingbot installed.
"""

from dataclasses import dataclass, field
from typing import Dict, List, Optional, Set, Tuple

BID = "bid"
ASK = "ask"
SIDES = (BID, ASK)

# (source_id, channel, instrument_id): PROTOCOL.md's book identity. `symbol` is a display label.
MarketKey = Tuple[int, int, int]
Level = Tuple[float, float]


def market_key(msg: dict) -> MarketKey:
    return (msg["source_id"], msg["channel"], msg["instrument_id"])


@dataclass
class Event:
    """One logical book event's effect on the published levels. A size of 0 removes the level."""

    bids: List[Level]
    asks: List[Level]
    source_ts_ns: int


@dataclass
class _Market:
    # The price-aggregated population (`book`) and the order-level one (`order_book`). A market uses
    # one; a `clear` empties both on its side.
    levels: Dict[str, Dict[float, float]] = field(default_factory=lambda: {BID: {}, ASK: {}})
    orders: Dict[int, Tuple[str, float, float]] = field(default_factory=dict)
    level_orders: Dict[Tuple[str, float], Dict[int, float]] = field(default_factory=dict)
    # What the consumer holds: the levels as of the last closed event.
    published: Dict[str, Dict[float, float]] = field(default_factory=lambda: {BID: {}, ASK: {}})
    touched: Dict[str, Set[float]] = field(default_factory=lambda: {BID: set(), ASK: set()})
    cleared: Set[str] = field(default_factory=set)
    complete: bool = False
    source_ts_ns: int = 0
    # The consumer holds an empty book: closes publish nothing until `restore` sends it whole.
    withdrawn: bool = False
    # Whether an event without a `clear` has closed since `require_rebaselines`: a replayed book is always
    # `clear`-led, so only such an event shows edge-connect's copy is moving rather than left by an outage.
    moving: bool = False
    # Hummingbot truncates a crossed book on every diff, so any level between these prices may be
    # gone there; they are resent once the book uncrosses.
    crossed: Optional[Tuple[float, float]] = None
    # Bounds on `published`'s best prices, None for an empty side: a bid bound is at or above the best
    # bid and an ask bound at or below the best ask, exact unless its side is `loose`. The levels are
    # scanned only when the bounds overlap, so taking the top of a deep book does not cost a scan.
    bound: Dict[str, Optional[float]] = field(default_factory=lambda: {BID: None, ASK: None})
    loose: Set[str] = field(default_factory=set)

    def clear(self, side: str) -> None:
        for s in SIDES if side == "both" else (side,):
            self.cleared.add(s)
            self.touched[s].update(self.published[s])
            self.levels[s].clear()
            for level in [k for k in self.level_orders if k[0] == s]:
                for order_id in self.level_orders.pop(level):
                    del self.orders[order_id]

    def set_level(self, side: str, price: float, size: float) -> None:
        self.touched[side].add(price)
        if size > 0:
            self.levels[side][price] = size
        else:
            self.levels[side].pop(price, None)

    def set_order(self, order_id: int, side: str, price: float, size: float) -> None:
        previous = self.orders.pop(order_id, None)
        if previous is not None:
            old_level = previous[:2]
            resting = self.level_orders[old_level]
            del resting[order_id]
            if not resting:
                del self.level_orders[old_level]
            self.touched[old_level[0]].add(old_level[1])
        if size > 0:
            self.orders[order_id] = (side, price, size)
            self.level_orders.setdefault((side, price), {})[order_id] = size
            self.touched[side].add(price)

    def size(self, side: str, price: float) -> float:
        # Summed afresh from the resting orders: a running total would keep float residue after
        # its last order leaves, and the level would never be removed.
        return self.levels[side].get(price, 0.0) + sum(self.level_orders.get((side, price), {}).values())

    def close(self) -> Optional[Event]:
        rebaselined, self.cleared = self.cleared, set()
        if rebaselined == set(SIDES):
            self.complete = True
        if not rebaselined:
            self.moving = True
        if self.withdrawn:
            for side in SIDES:
                self.touched[side].clear()
            return None
        bids, asks = self._uncross(self._publish(BID, BID in rebaselined), self._publish(ASK, ASK in rebaselined))
        return Event(bids, asks, self.source_ts_ns) if bids or asks else None

    def withdraw(self) -> Tuple[List[Level], List[Level]]:
        bids, asks = ([(price, 0.0) for price in self.published[side]] for side in SIDES)
        for side in SIDES:
            self.published[side], self.bound[side] = {}, None
            self.touched[side].clear()
        self.loose.clear()
        self.crossed, self.withdrawn = None, True
        return bids, asks

    def restore(self) -> Tuple[List[Level], List[Level]]:
        self.withdrawn = False
        for side in SIDES:
            prices = self.levels[side].keys() | {price for s, price in self.level_orders if s == side}
            published = self.published[side] = {price: size for price in prices if (size := self.size(side, price)) > 0}
            self.bound[side] = (max(published) if side == BID else min(published)) if published else None
        self.loose.clear()
        return self._uncross(list(self.published[BID].items()), list(self.published[ASK].items()))

    def _publish(self, side: str, rebaselined: bool) -> List[Level]:
        # A rebuilt side is sent whole, so it also restores a level the consumer dropped on its own.
        published, out = self.published[side], []
        for price in self.touched[side]:
            size = self.size(side, price)
            if size != published.get(price, 0.0) or (rebaselined and size > 0):
                out.append((price, size))
                if size > 0:
                    published[price] = size
                    bound = self.bound[side]
                    if bound is None or (price > bound if side == BID else price < bound):
                        self.bound[side] = price
                        self.loose.discard(side)
                else:
                    del published[price]
                    if not published:
                        self.bound[side] = None
                        self.loose.discard(side)
                    elif price == self.bound[side]:
                        self.loose.add(side)
        self.touched[side].clear()
        return out

    def _best(self, side: str) -> Optional[float]:
        if side in self.loose:
            published = self.published[side]
            self.bound[side] = max(published) if side == BID else min(published)
            self.loose.discard(side)
        return self.bound[side]

    def _uncross(self, bids: List[Level], asks: List[Level]) -> Tuple[List[Level], List[Level]]:
        high, low = self.bound[BID], self.bound[ASK]
        if high is not None and low is not None and high >= low:
            high, low = self._best(BID), self._best(ASK)
        if high is not None and low is not None and high >= low:
            if self.crossed is not None:
                low, high = min(low, self.crossed[0]), max(high, self.crossed[1])
            self.crossed = (low, high)
        elif self.crossed is not None:
            (low, high), self.crossed = self.crossed, None
            bids, asks = bids + self._within(BID, low, high, bids), asks + self._within(ASK, low, high, asks)
        return bids, asks

    def _within(self, side: str, low: float, high: float, sent: List[Level]) -> List[Level]:
        sent_prices = {price for price, _ in sent}
        return [(price, size) for price, size in self.published[side].items()
                if low <= price <= high and price not in sent_prices]


class BookAssembler:
    """Turns edge-connect book batches into level changes, one per closed logical event.

    Changes are applied as they arrive but published only at `last: true`, so a consumer never sees
    an event's intermediate (possibly crossed) book. A `clear` empties its side and the rebuild
    that follows is published as changes to what the consumer already holds, which makes a
    re-baseline an ordinary event rather than a snapshot.
    """

    def __init__(self) -> None:
        self._markets: Dict[MarketKey, _Market] = {}

    def apply(self, msg: dict) -> Optional[Event]:
        """Applies one `book`/`order_book` message; returns the changes if it closes an event."""
        key = market_key(msg)
        market = self._markets.get(key)
        if market is None:
            market = self._markets[key] = _Market()
        for change in msg["changes"]:
            action, side = change["action"], change["side"]
            if action == "clear":
                market.clear(side)
                continue
            size = change["size"] if action == "update" else 0.0
            order_id = change.get("order_id", 0)
            if order_id:
                market.set_order(order_id, side, change["price"], size)
            else:
                market.set_level(side, change["price"], size)
        market.source_ts_ns = msg.get("source_ts_ns") or market.source_ts_ns
        return market.close() if msg["last"] else None

    def is_complete(self, key: MarketKey) -> bool:
        """Whether a re-baseline of both sides has closed, so the published levels are the whole book."""
        market = self._markets.get(key)
        return market is not None and market.complete

    def require_rebaselines(self) -> None:
        """Holds every market incomplete until its next re-baseline, and not moving until an update after it."""
        for market in self._markets.values():
            market.complete = market.moving = False

    def is_moving(self, key: MarketKey) -> bool:
        return self._markets[key].moving

    def withdraw(self, key: MarketKey) -> Tuple[List[Level], List[Level]]:
        """The changes that empty the consumer's book; the market publishes nothing more until `restore`."""
        return self._markets[key].withdraw()

    def is_withdrawn(self, key: MarketKey) -> bool:
        return self._markets[key].withdrawn

    def restore(self, key: MarketKey) -> Tuple[List[Level], List[Level]]:
        """The whole current book, for a consumer whose book was withdrawn; called between events."""
        return self._markets[key].restore()

    def snapshot(self, key: MarketKey) -> Tuple[List[Level], List[Level]]:
        """The published book, best first."""
        published = self._markets[key].published
        return sorted(published[BID].items(), reverse=True), sorted(published[ASK].items())

    def replace(self, old: MarketKey, new: MarketKey) -> Tuple[List[Level], List[Level]]:
        """The changes that turn `old`'s published book into `new`'s; `old` is forgotten."""
        before, after = self._markets.pop(old).published, self._markets[new].published
        bids, asks = ([(price, after[side].get(price, 0.0)) for price in before[side].keys() | after[side].keys()]
                      for side in SIDES)
        return bids, asks

    def forget(self, key: MarketKey) -> None:
        self._markets.pop(key, None)
