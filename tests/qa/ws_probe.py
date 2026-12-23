#!/usr/bin/env python3
# Minimal, dependency-free WebSocket probe for the edge-connect WS sink.
#
# Connects to ws://127.0.0.1:$WS_QA_PORT (firehose — no subscribe frame), reads the
# on-connect replay + live stream, and exits 0 once it has seen BOTH a valid
# `instrument` definition (precision) AND at least one valid market-data message
# (quote/trade/midpoint/depth/book/order_book) within $WS_READ_TIMEOUT seconds.
# Exits 1 otherwise, and also if any frame of those types fails validation against
# the fields PROTOCOL.md requires — a serialization regression that drops or
# retypes a field must not read as "data is flowing".
#
# Stdlib only (raw RFC6455 client) so it runs on any host that has python3 — the
# same interpreter the installer already depends on. Server Pings are answered with
# a masked Pong: the sink reaps a client that sends nothing for its idle timeout,
# which is shorter than the read window this probe may be given.
import base64
import json
import math
import os
import socket
import sys
import time

HOST = "127.0.0.1"
PORT = int(os.environ.get("WS_QA_PORT", "18081"))
DEADLINE = time.time() + float(os.environ.get("WS_READ_TIMEOUT", "25"))

TS_FIELDS = ("source_ts_ns", "recv_ts_ns", "kernel_rx_ts_ns", "ws_send_ts_ns")


def is_int(v, lo=None, hi=None):
    if isinstance(v, bool) or not isinstance(v, int):
        return False
    return (lo is None or v >= lo) and (hi is None or v <= hi)


def is_num(v):
    return not isinstance(v, bool) and isinstance(v, (int, float)) and math.isfinite(v)


def is_str(v):
    return isinstance(v, str) and v != ""


def check_envelope(m):
    """Fields every symbol-bearing message carries. Returns an error string or None."""
    for f in ("venue", "source_name", "symbol"):
        if not is_str(m.get(f)):
            return f"{f} missing or not a non-empty string"
    if m["venue"] != m["source_name"]:
        return "venue differs from source_name"
    if not is_int(m.get("source_id"), 0, 0xFFFF):
        return "source_id missing or not a uint16"
    return None


def check_ts(m, fields):
    for f in fields:
        if not is_int(m.get(f), 0):
            return f"{f} missing or not a uint64"
    if m["recv_ts_ns"] <= 0:
        return "recv_ts_ns is 0"
    return None


def check_identity(m):
    if not is_int(m.get("channel"), 0, 255):
        return "channel missing or not a uint8"
    if not is_int(m.get("instrument_id"), 0, 0xFFFFFFFF):
        return "instrument_id missing or not a uint32"
    return None


def check_instrument(m):
    err = check_identity(m)
    if err:
        return err
    for f in ("price_exponent", "qty_exponent"):
        if not is_int(m.get(f), -128, 127):
            return f"{f} missing or not an int8"
    if not is_int(m.get("tick_size"), -(2**63), 2**63 - 1):
        return "tick_size missing or not an int64"
    return None


def check_quote(m):
    for f in ("bid", "ask", "bid_size", "ask_size"):
        if not is_num(m.get(f)):
            return f"{f} missing or not a number"
    for f in ("bid_n", "ask_n"):
        if not is_int(m.get(f), 0, 0xFFFF):
            return f"{f} missing or not a uint16"
    return check_ts(m, TS_FIELDS)


def check_trade(m):
    err = check_identity(m)
    if err:
        return err
    for f in ("price", "size", "cumulative_volume"):
        if not is_num(m.get(f)):
            return f"{f} missing or not a number"
    if not is_str(m.get("aggressor_side")):
        return "aggressor_side missing"
    if not is_int(m.get("trade_id"), 0):
        return "trade_id missing or not a uint64"
    return check_ts(m, TS_FIELDS)


def check_midpoint(m):
    if not is_num(m.get("mid")):
        return "mid missing or not a number"
    for f in ("method", "quality_flags"):
        if not is_int(m.get(f), 0, 255):
            return f"{f} missing or not a uint8"
    return check_ts(m, ("book_ts_ns", "compute_ts_ns", "recv_ts_ns", "kernel_rx_ts_ns", "ws_send_ts_ns"))


def check_depth(m):
    for side in ("bids", "asks"):
        levels = m.get(side)
        if not isinstance(levels, list):
            return f"{side} missing or not an array"
        for lvl in levels:
            if not (isinstance(lvl, list) and len(lvl) == 2 and all(is_num(x) for x in lvl)):
                return f"{side} holds a level that is not a [price, size] pair"
    return check_ts(m, TS_FIELDS)


def check_book(m):
    err = check_identity(m)
    if err:
        return err
    changes = m.get("changes")
    if not isinstance(changes, list):
        return "changes missing or not an array"
    for c in changes:
        if not isinstance(c, dict):
            return "a change is not an object"
        if c.get("action") not in ("clear", "update", "delete"):
            return f"change action {c.get('action')!r} not clear/update/delete"
        if c.get("side") not in ("bid", "ask", "both"):
            return f"change side {c.get('side')!r} not bid/ask/both"
        if not (is_num(c.get("price")) and is_num(c.get("size"))):
            return "change price/size missing or not a number"
        if not is_int(c.get("order_id"), 0):
            return "change order_id missing or not a uint64"
        if m["type"] == "book" and c["order_id"] != 0:
            return "a price-aggregated book change carries a non-zero order_id"
    for f in ("snapshot", "last"):
        if not isinstance(m.get(f), bool):
            return f"{f} missing or not a bool"
    if "batch_id" in m and not is_int(m["batch_id"], 1, 0xFFFFFFFF):
        return "batch_id present but not a non-zero uint32"
    return check_ts(m, TS_FIELDS)


DATA_CHECKS = {
    "quote": check_quote,
    "trade": check_trade,
    "midpoint": check_midpoint,
    "depth": check_depth,
    "book": check_book,
    "order_book": check_book,
}


def validate(m):
    """(kind, error) where kind is 'instrument', 'data' or None (ignored type)."""
    mtype = m.get("type")
    if mtype == "instrument":
        kind, check = "instrument", check_instrument
    elif mtype in DATA_CHECKS:
        kind, check = "data", DATA_CHECKS[mtype]
    else:
        return None, None
    return kind, (check_envelope(m) or check(m))


def readn(sock, n, pre):
    """Read exactly n bytes, returning (chunk, leftover); honours the deadline."""
    buf = pre
    while len(buf) < n:
        remaining = DEADLINE - time.time()
        if remaining <= 0:
            raise TimeoutError("deadline reached")
        sock.settimeout(max(0.1, remaining))
        data = sock.recv(65536)
        if not data:
            raise EOFError("connection closed")
        buf += data
    return buf[:n], buf[n:]


def send_control(sock, opcode, payload):
    """Send a client control frame. RFC 6455 requires client frames to be masked."""
    payload = payload[:125]
    mask = os.urandom(4)
    body = bytes(b ^ mask[i % 4] for i, b in enumerate(payload))
    sock.sendall(bytes([0x80 | opcode, 0x80 | len(payload)]) + mask + body)


def main():
    key = base64.b64encode(os.urandom(16)).decode()
    sock = socket.create_connection((HOST, PORT), timeout=5)
    handshake = (
        "GET / HTTP/1.1\r\n"
        f"Host: {HOST}:{PORT}\r\n"
        "Upgrade: websocket\r\n"
        "Connection: Upgrade\r\n"
        f"Sec-WebSocket-Key: {key}\r\n"
        "Sec-WebSocket-Version: 13\r\n\r\n"
    )
    sock.sendall(handshake.encode())

    buf = b""
    while b"\r\n\r\n" not in buf:
        if time.time() > DEADLINE:
            sys.exit("timed out on handshake")
        sock.settimeout(max(0.1, DEADLINE - time.time()))
        chunk = sock.recv(4096)
        if not chunk:
            sys.exit("no handshake response")
        buf += chunk
    status_line = buf.split(b"\r\n", 1)[0]
    if b" 101 " not in status_line:
        sys.exit(f"bad WS handshake: {status_line!r}")
    leftover = buf.split(b"\r\n\r\n", 1)[1]

    seen = {"instrument": 0, "data": 0}
    seen_types = set()
    invalid = []
    fragments = None  # payload of a fragmented text message being reassembled
    try:
        while time.time() < DEADLINE and not (seen["instrument"] and seen["data"]):
            hdr, leftover = readn(sock, 2, leftover)
            fin = hdr[0] & 0x80
            opcode = hdr[0] & 0x0F
            masked = hdr[1] & 0x80
            length = hdr[1] & 0x7F
            if length == 126:
                ext, leftover = readn(sock, 2, leftover)
                length = int.from_bytes(ext, "big")
            elif length == 127:
                ext, leftover = readn(sock, 8, leftover)
                length = int.from_bytes(ext, "big")
            mask = b""
            if masked:
                mask, leftover = readn(sock, 4, leftover)
            payload, leftover = readn(sock, length, leftover)
            if masked:
                payload = bytes(payload[i] ^ mask[i % 4] for i in range(length))

            if opcode == 0x8:  # close
                break
            if opcode == 0x9:  # ping: answer, or the sink reaps us as idle
                send_control(sock, 0xA, payload)
                continue
            if opcode == 0xA:  # pong
                continue
            if opcode == 0x1:  # text (possibly the first fragment)
                fragments = payload
            elif opcode == 0x0 and fragments is not None:  # continuation
                fragments += payload
            else:  # binary, or a stray continuation: not part of the protocol
                fragments = None
                continue
            if not fin:
                continue
            text, fragments = fragments, None
            try:
                msg = json.loads(text.decode("utf-8"))
            except ValueError:
                invalid.append(("<non-json>", "frame is not valid UTF-8 JSON"))
                continue
            if not isinstance(msg, dict):
                continue
            kind, err = validate(msg)
            if kind is None:
                continue
            if err:
                invalid.append((msg.get("type"), err))
                continue
            seen[kind] += 1
            seen_types.add(msg["type"])
    except (TimeoutError, EOFError, OSError):
        pass

    ok = bool(seen["instrument"] and seen["data"] and not invalid)
    print(json.dumps({
        "instrument": seen["instrument"],
        "data": seen["data"],
        "types": sorted(seen_types),
        "invalid": len(invalid),
        "first_invalid": invalid[:3],
    }))
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
