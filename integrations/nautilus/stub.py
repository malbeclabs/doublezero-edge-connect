"""Stands in for the two Binance publishers and for Binance's REST API, so the E2E needs no network.

It multicasts Top-of-Book & Trades datagrams (schema 3) to the groups and ports in registry.json, one
publisher per engine, and serves fixtures/ as each engine's `exchangeInfo` for Nautilus's instrument
providers. Standard library only.
"""

import argparse
import http.server
import os
import socket
import struct
import threading
import time

MAGIC = 0x445A
SCHEMA = 3
DEFINITION, QUOTE, TRADE, MANIFEST = 0x02, 0x03, 0x04, 0x07
BUY, SELL = 1, 2
HERE = os.path.dirname(os.path.abspath(__file__))

# Both engines list BTCUSDT, at prices far apart, so a quote served from the wrong engine shows. Spot's
# quotes are spotp's: a Venue Update ID and no Source Timestamp.
ENGINES = {
    "usdsm": {"group": "233.84.178.23", "source_id": 6, "asset_class": 5, "price_exp": -2, "qty_exp": -3,
              "tick": 10, "bid": 6_182_540, "qty": 5_512, "exchange_info": "/fapi/v1/exchangeInfo",
              "update_ids": False},
    "spot": {"group": "233.84.178.35", "source_id": 10, "asset_class": 0, "price_exp": -8, "qty_exp": -8,
             "tick": 1_000_000, "bid": 8_278_338_000_000, "qty": 8_000, "exchange_info": "/api/v3/exchangeInfo",
             "update_ids": True},
}
MKTDATA, REFDATA = 30001, 30002
INSTRUMENT_ID, SYMBOL = 1, b"BTCUSDT"


def message(kind, body):
    return struct.pack("<BBH", kind, 4 + len(body), 0) + body


def datagram(sequence, messages):
    body = b"".join(messages)
    header = struct.pack("<HBBQQBBH", MAGIC, SCHEMA, 0, sequence, time.time_ns(), len(messages), 0, 24 + len(body))
    return header + body


def manifest():
    return message(MANIFEST, struct.pack("<BBxxHxxIQ", 0, 1, 1, 1, time.time_ns()))


def definition(engine):
    return message(DEFINITION, struct.pack(
        "<IH64s16xBbbxq26xH", INSTRUMENT_ID, engine["source_id"], SYMBOL,
        engine["asset_class"], engine["price_exp"], engine["qty_exp"], engine["tick"], 1))


def quote(engine, bid, update_id):
    ask = bid + engine["tick"]
    source_ts, update_id = (0, update_id) if engine["update_ids"] else (time.time_ns(), 0)
    return message(QUOTE, struct.pack(
        "<IHBxQqQqQHHI", INSTRUMENT_ID, engine["source_id"], 0, source_ts,
        bid, engine["qty"], ask, engine["qty"] * 2, 1, 1, update_id))


def trade(engine, price, trade_id, side):
    return message(TRADE, struct.pack(
        "<IHBBQqQQQ", INSTRUMENT_ID, engine["source_id"], side, 0, time.time_ns(),
        price, engine["qty"], trade_id, 0))


def publish(iface):
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM, socket.IPPROTO_UDP)
    # As tests/common/replay.rs sends: loopback on and, unless told otherwise, no pinned interface, so
    # the kernel routes the group out of the default interface and loops it back to the bridge.
    sock.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_LOOP, 1)
    sock.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_TTL, 1)
    if iface:
        sock.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_IF, socket.inet_aton(iface))
    sequence = {(name, port): 0 for name in ENGINES for port in (MKTDATA, REFDATA)}

    def send(name, port, messages):
        sequence[name, port] += 1
        sock.sendto(datagram(sequence[name, port], messages), (ENGINES[name]["group"], port))

    tick = 0
    while True:
        for name, engine in ENGINES.items():
            if tick % 10 == 0:
                send(name, REFDATA, [manifest(), definition(engine)])
            bid = engine["bid"] + (tick % 20) * engine["tick"]
            messages = [quote(engine, bid, tick + 1)]
            if tick % 2 == 0:
                trade_id = 1_000_000 + tick
                # node.py checks this rule: a sell on every id divisible by 4, otherwise a buy.
                messages.append(trade(engine, bid, trade_id, SELL if trade_id % 4 == 0 else BUY))
            send(name, MKTDATA, messages)
        tick += 1
        time.sleep(0.1)


class ExchangeInfo(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        path = self.path.split("?")[0]
        name = next((n for n, e in ENGINES.items() if e["exchange_info"] == path), None)
        if name is None:
            self.send_error(404, f"the stub serves no {path}")
            return
        with open(os.path.join(HERE, "fixtures", f"exchange_info_{name}.json"), "rb") as f:
            body = f.read()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--http-port", type=int, required=True)
    parser.add_argument("--iface", help="the IPv4 address to send multicast from, as the bridge's --iface")
    args = parser.parse_args()
    server = http.server.ThreadingHTTPServer(("127.0.0.1", args.http_port), ExchangeInfo)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    publish(args.iface)


if __name__ == "__main__":
    main()
