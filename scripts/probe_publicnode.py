#!/usr/bin/env python3
"""Probe a free Solana RPC provider (PublicNode) before building on it.

Checks
  1. access:   HTTP RPC works, websocket connects, which calls succeed.
  2. limits:   a burst of calls to see latency and 429 / error rates.
  3. soak:     logsSubscribe on watched addresses for --duration seconds,
               logging disconnects, reconnect gaps and events. If a reference
               endpoint is configured, compares which signatures each saw.
  4. diagnose: one connection with a slot stream (control) plus two
               logsSubscribe filters, to see which subscriptions deliver data.

  5. grpc:     Yellowstone gRPC transaction stream with auto-reconnect; reports
               disconnects, gaps, longest silence and throughput. Uses
               GRPC_HOST and GRPC_ADDRESSES (keep the filter narrow: the
               default Pump.fun program alone is ~375 KB/s).
               e.g. python scripts/probe_publicnode.py --check grpc --duration 900

PUBLICNODE_API_KEY is appended to the RPC and WS URL paths (PublicNode's
tokenized-link format) unless PUBLICNODE_AUTH_HEADER is set.

Usage
  pip install -r scripts/requirements-probe.txt
  python scripts/probe_publicnode.py --check access
  python scripts/probe_publicnode.py --check limits
  python scripts/probe_publicnode.py --check soak --duration 3600

Config comes from .env (see .env.example). Secrets are never printed.
Output goes to probe_output/ (gitignored).

gRPC auth: the same token is sent as the `x-token` header. Requests are
encoded by hand, so no protobuf stubs are required.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import os
import statistics
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlsplit, urlunsplit

import httpx
import websockets

ROOT = Path(__file__).resolve().parent.parent
OUT = ROOT / "probe_output"


# ---------- config ----------

def load_env(path: Path) -> None:
    if not path.exists():
        return
    for line in path.read_text().splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        os.environ.setdefault(k.strip(), v.strip())


def redact(url: str) -> str:
    """Drop query string and any path segment that looks like a token."""
    p = urlsplit(url)
    parts = [seg if len(seg) < 24 else "<redacted>" for seg in p.path.split("/")]
    return urlunsplit((p.scheme, p.netloc, "/".join(parts), "", ""))


def now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


class Endpoint:
    def __init__(self, name: str, rpc: str, ws: str, key: str = "", header: str = ""):
        self.name, self.rpc, self.ws = name, rpc, ws
        self.headers = {header: key} if (header and key) else {}

    def __str__(self) -> str:
        return f"{self.name} rpc={redact(self.rpc)} ws={redact(self.ws) or '-'}"


def with_token(url: str, key: str) -> str:
    """Append the token to the URL path (PublicNode's tokenized-link format)."""
    if not url or not key:
        return url
    p = urlsplit(url)
    if key in p.path:
        return url
    return urlunsplit((p.scheme, p.netloc, p.path.rstrip("/") + "/" + key, p.query, p.fragment))


def build_endpoints() -> tuple[Endpoint, Endpoint | None]:
    e = os.environ.get
    key, header = e("PUBLICNODE_API_KEY", ""), e("PUBLICNODE_AUTH_HEADER", "")
    rpc_url, ws_url = e("PUBLICNODE_RPC_URL", ""), e("PUBLICNODE_WS_URL", "")
    if not ws_url and rpc_url.startswith("https://"):
        ws_url = "wss://" + rpc_url[len("https://"):]
    if not header:  # no header configured: the key is a path token
        rpc_url, ws_url = with_token(rpc_url, key), with_token(ws_url, key)
        key = ""
    primary = Endpoint("primary", rpc_url, ws_url, key, header)
    ref = None
    if e("REF_RPC_URL") or e("REF_WS_URL"):
        ref = Endpoint("reference", e("REF_RPC_URL", ""), e("REF_WS_URL", ""))
    return primary, ref


# ---------- JSON-RPC over HTTP ----------

async def rpc(client: httpx.AsyncClient, ep: Endpoint, method: str, params: list | None = None):
    body = {"jsonrpc": "2.0", "id": 1, "method": method, "params": params or []}
    t0 = time.monotonic()
    try:
        r = await client.post(ep.rpc, json=body, headers=ep.headers, timeout=20)
        dt = (time.monotonic() - t0) * 1000
        if r.status_code != 200:
            return {"ok": False, "status": r.status_code, "ms": dt, "err": r.text[:120]}
        data = r.json()
        if "error" in data:
            return {"ok": False, "status": 200, "ms": dt, "err": str(data["error"])[:160]}
        return {"ok": True, "status": 200, "ms": dt, "result": data.get("result")}
    except Exception as exc:  # network errors, timeouts
        return {"ok": False, "status": 0, "ms": (time.monotonic() - t0) * 1000, "err": repr(exc)[:160]}


# ---------- check 1: access ----------

async def check_access(ep: Endpoint) -> dict:
    report: dict = {"endpoint": str(ep), "at": now(), "calls": {}}
    addr = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"  # Pump.fun program
    wsol = "So11111111111111111111111111111111111111112"
    tests = {
        "getHealth": ("getHealth", []),
        "getSlot": ("getSlot", []),
        "getLatestBlockhash": ("getLatestBlockhash", []),
        "getSignaturesForAddress": ("getSignaturesForAddress", [addr, {"limit": 5}]),
        "getTokenLargestAccounts": ("getTokenLargestAccounts", [wsol]),
    }
    async with httpx.AsyncClient() as client:
        for label, (method, params) in tests.items():
            res = await rpc(client, ep, method, params)
            res.pop("result", None)
            report["calls"][label] = res
            print(f"  {label:26s} ok={res['ok']} status={res['status']} {res['ms']:.0f}ms {res.get('err', '')}")
    report["websocket"] = await ws_connect_test(ep)
    print(f"  websocket                  {report['websocket']}")
    return report


async def ws_connect_test(ep: Endpoint) -> str:
    if not ep.ws:
        return "skipped (no ws url configured)"
    try:
        async with websockets.connect(ep.ws, additional_headers=ep.headers or None, open_timeout=15) as ws:
            await ws.send(json.dumps({"jsonrpc": "2.0", "id": 1, "method": "slotSubscribe"}))
            msg = await asyncio.wait_for(ws.recv(), timeout=15)
            return "ok: " + msg[:80]
    except Exception as exc:
        return "FAILED: " + repr(exc)[:160]


# ---------- check 2: limits ----------

async def check_limits(ep: Endpoint, n: int = 60, concurrency: int = 5) -> dict:
    addr = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"
    sem = asyncio.Semaphore(concurrency)
    results: list[dict] = []

    async with httpx.AsyncClient() as client:
        async def one():
            async with sem:
                results.append(await rpc(client, ep, "getSignaturesForAddress", [addr, {"limit": 10}]))

        t0 = time.monotonic()
        await asyncio.gather(*[one() for _ in range(n)])
        wall = time.monotonic() - t0

    lat = [r["ms"] for r in results if r["ok"]]
    statuses: dict[str, int] = {}
    for r in results:
        k = str(r["status"]) if r["ok"] else f"{r['status']}:{r.get('err', '')[:40]}"
        statuses[k] = statuses.get(k, 0) + 1
    report = {
        "endpoint": str(ep), "at": now(), "requests": n, "concurrency": concurrency,
        "wall_seconds": round(wall, 2), "req_per_sec": round(n / wall, 2),
        "ok": sum(r["ok"] for r in results),
        "p50_ms": round(statistics.median(lat)) if lat else None,
        "p95_ms": round(sorted(lat)[int(len(lat) * 0.95) - 1]) if len(lat) > 1 else None,
        "statuses": statuses,
    }
    print(json.dumps(report, indent=2))
    return report


# ---------- check 3: soak ----------

class Soak:
    """Subscribe to logsSubscribe(mentions=addr) and record signatures seen."""

    def __init__(self, ep: Endpoint, addresses: list[str], out_path: Path):
        self.ep, self.addresses, self.out_path = ep, addresses, out_path
        self.seen: dict[str, float] = {}  # signature -> first seen (epoch)
        self.disconnects = 0
        self.acks = 0
        self.gap_seconds = 0.0
        self.errors: list[str] = []
        self._fh = out_path.open("a")

    def log(self, kind: str, **fields):
        self._fh.write(json.dumps({"t": now(), "ep": self.ep.name, "kind": kind, **fields}) + "\n")
        self._fh.flush()

    async def run(self, stop_at: float):
        backoff = 1.0
        lost_at: float | None = None
        while time.monotonic() < stop_at:
            try:
                async with websockets.connect(
                    self.ep.ws, additional_headers=self.ep.headers or None,
                    open_timeout=20, ping_interval=20, ping_timeout=20,
                ) as ws:
                    for i, addr in enumerate(self.addresses, start=1):
                        await ws.send(json.dumps({
                            "jsonrpc": "2.0", "id": i, "method": "logsSubscribe",
                            "params": [{"mentions": [addr]}, {"commitment": "confirmed"}],
                        }))
                    if lost_at is not None:
                        self.gap_seconds += time.monotonic() - lost_at
                        lost_at = None
                    self.log("connected")
                    backoff = 1.0
                    while time.monotonic() < stop_at:
                        try:
                            raw = await asyncio.wait_for(ws.recv(), timeout=min(30, max(1, stop_at - time.monotonic())))
                        except asyncio.TimeoutError:
                            continue
                        msg = json.loads(raw)
                        value = (msg.get("params") or {}).get("result", {}).get("value")
                        if value and value.get("signature"):
                            sig = value["signature"]
                            if sig not in self.seen:
                                self.seen[sig] = time.time()
                                self.log("event", sig=sig, err=bool(value.get("err")))
                        elif "error" in msg:
                            self.errors.append(str(msg["error"])[:160])
                            self.log("rpc_error", error=str(msg["error"])[:160])
                        elif "result" in msg and "id" in msg:
                            self.log("subscribed", id=msg["id"], sub=msg["result"])
                            self.acks += 1
            except Exception as exc:
                if lost_at is None:
                    lost_at = time.monotonic()
                self.disconnects += 1
                self.errors.append(repr(exc)[:160])
                self.log("disconnect", error=repr(exc)[:160])
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 30)
        if lost_at is not None:
            self.gap_seconds += time.monotonic() - lost_at
        self._fh.close()

    def summary(self) -> dict:
        return {
            "endpoint": str(self.ep), "events": len(self.seen), "subscription_acks": self.acks,
            "disconnects": self.disconnects,
            "approx_gap_seconds": round(self.gap_seconds, 1),
            "distinct_errors": sorted(set(self.errors))[:5],
        }


async def check_soak(primary: Endpoint, ref: Endpoint | None, duration: int) -> dict:
    addresses = [a.strip() for a in os.environ.get("PROBE_ADDRESSES", "").split(",") if a.strip()]
    if not addresses:
        sys.exit("PROBE_ADDRESSES is empty")
    if not primary.ws:
        sys.exit("PUBLICNODE_WS_URL is not set; get it from your dashboard")
    OUT.mkdir(exist_ok=True)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
    stop_at = time.monotonic() + duration

    soaks = [Soak(primary, addresses, OUT / f"soak_{stamp}_primary.jsonl")]
    if ref and ref.ws:
        soaks.append(Soak(ref, addresses, OUT / f"soak_{stamp}_reference.jsonl"))
    print(f"soaking {duration}s on {len(addresses)} addresses; {len(soaks)} endpoint(s)")
    await asyncio.gather(*[s.run(stop_at) for s in soaks])

    report: dict = {"at": now(), "duration_s": duration, "endpoints": [s.summary() for s in soaks]}
    if len(soaks) == 2:
        a, b = set(soaks[0].seen), set(soaks[1].seen)
        report["comparison"] = {
            "seen_by_both": len(a & b),
            "primary_only": len(a - b),
            "reference_only": len(b - a),
            "primary_miss_rate_vs_reference": round(len(b - a) / len(b), 4) if b else None,
        }
    print(json.dumps(report, indent=2))
    return report


# ---------- check 4: diagnose ----------

async def check_diagnose(ep: Endpoint, duration: int) -> dict:
    """One connection, three streams, to see which subscriptions deliver data."""
    if not ep.ws:
        sys.exit("no websocket URL configured")
    pump = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"
    streams = {
        1: ("slotSubscribe (control)", "slotSubscribe", []),
        2: ("logsSubscribe mentions=Pump.fun", "logsSubscribe", [{"mentions": [pump]}, {"commitment": "confirmed"}]),
        3: ("logsSubscribe all", "logsSubscribe", ["all", {"commitment": "confirmed"}]),
    }
    report: dict = {"at": now(), "duration_s": duration, "streams": {}, "close": None}
    for rid, (label, _, _) in streams.items():
        report["streams"][label] = {"ack": None, "error": None, "notifications": 0}
    sub_to_label: dict[int, str] = {}
    first_note: dict[str, float] = {}
    t0 = time.monotonic()
    try:
        async with websockets.connect(ep.ws, additional_headers=ep.headers or None, open_timeout=20,
                                      ping_interval=20, ping_timeout=20) as ws:
            for rid, (_, method, params) in streams.items():
                await ws.send(json.dumps({"jsonrpc": "2.0", "id": rid, "method": method, "params": params}))
            while time.monotonic() - t0 < duration:
                try:
                    raw = await asyncio.wait_for(ws.recv(), timeout=5)
                except asyncio.TimeoutError:
                    continue
                msg = json.loads(raw)
                if "id" in msg and msg["id"] in streams:
                    label = streams[msg["id"]][0]
                    if "error" in msg:
                        report["streams"][label]["error"] = str(msg["error"])[:200]
                    elif "result" in msg:
                        report["streams"][label]["ack"] = msg["result"]
                        sub_to_label[msg["result"]] = label
                    else:
                        report["streams"][label]["error"] = "unexpected reply: " + json.dumps(msg)[:200]
                elif msg.get("method", "").endswith("Notification"):
                    label = sub_to_label.get(msg["params"]["subscription"], "unknown")
                    st = report["streams"].setdefault(label, {"ack": None, "error": None, "notifications": 0})
                    st["notifications"] += 1
                    first_note.setdefault(label, round(time.monotonic() - t0, 1))
    except Exception as exc:
        report["close"] = f"{round(time.monotonic() - t0)}s: {repr(exc)[:200]}"
    for label, secs in first_note.items():
        report["streams"][label]["first_notification_after_s"] = secs
    print(json.dumps(report, indent=2))
    return report


# ---------- check 5: grpc (Yellowstone) ----------
# Minimal protobuf encoding by hand so no generated stubs are needed.

def _varint(n: int) -> bytes:
    out = bytearray()
    while True:
        b = n & 0x7F
        n >>= 7
        out.append(b | (0x80 if n else 0))
        if not n:
            return bytes(out)


def _ld(field: int, payload: bytes) -> bytes:
    return _varint((field << 3) | 2) + _varint(len(payload)) + payload


def _varint_field(field: int, val: int) -> bytes:
    return _varint((field << 3) | 0) + _varint(val)


def _read_varint(b: bytes, i: int) -> tuple[int, int]:
    n = shift = 0
    while True:
        c = b[i]
        i += 1
        n |= (c & 0x7F) << shift
        shift += 7
        if not c & 0x80:
            return n, i


def _parse_fields(b: bytes) -> list[tuple[int, int, int | bytes]]:
    """Decode top-level protobuf fields as (field_number, wire_type, value)."""
    i = 0
    n = len(b)
    out: list[tuple[int, int, int | bytes]] = []
    while i < n:
        k, i = _read_varint(b, i)
        f, wire = k >> 3, k & 7
        if wire == 0:
            val, i = _read_varint(b, i)
            out.append((f, wire, val))
        elif wire == 1:
            out.append((f, wire, b[i : i + 8]))
            i += 8
        elif wire == 2:
            ln, i = _read_varint(b, i)
            out.append((f, wire, b[i : i + ln]))
            i += ln
        elif wire == 5:
            out.append((f, wire, b[i : i + 4]))
            i += 4
        else:
            break
    return out


def _top_fields(b: bytes):
    """Yield the field numbers present at the top level of a protobuf message."""
    for f, _, _ in _parse_fields(b):
        yield f


COMMITMENT_MAP = {"processed": 0, "confirmed": 1, "finalized": 2}
PUMPSWAP_PROGRAM = "pAMMBay6oceH9fJKBRHGP5D4bD4sWpmSwMn52FMfXEA"
RAYDIUM_CPMM_PROGRAM = "CPMMoo8L3F4NbTegBCKVNunggL7H1ZpdTHKxQB5qKP1C"
METEORA_DLMM_PROGRAM = "LBUZKhRxPF3XUpBCjp4YzTKgLccjZhTSDM9YuVaPwxo"


def grpc_subscribe_request(
    addresses: list[str],
    *,
    single_filter: bool = True,
    include_blocks_meta: bool = True,
    include_slots: bool = True,
    commitment: str = "confirmed",
    from_slot: int | None = None,
) -> bytes:
    """Build Yellowstone SubscribeRequest protobuf bytes (no votes, no failed)."""
    req = b""
    if single_filter:
        tx_filter = bytes([0x08, 0x00, 0x10, 0x00])
        for addr in addresses:
            tx_filter += _ld(3, addr.encode())
        req += _ld(3, _ld(1, b"tx") + _ld(2, tx_filter))
    else:
        for i, addr in enumerate(addresses):
            tx_filter = bytes([0x08, 0x00, 0x10, 0x00]) + _ld(3, addr.encode())
            req += _ld(3, _ld(1, f"a{i}".encode()) + _ld(2, tx_filter))
    if include_slots:
        # filter_by_commitment = true (field 1 = 1)
        req += _ld(2, _ld(1, b"slots") + _ld(2, bytes([0x08, 0x01])))
    if include_blocks_meta:
        req += _ld(5, _ld(1, b"bmeta") + _ld(2, b""))
    req += _varint_field(6, COMMITMENT_MAP[commitment])
    if from_slot is not None:
        req += _varint_field(11, from_slot)
    return req


def grpc_ping_request(ping_id: int) -> bytes:
    """Build Yellowstone SubscribeRequestPing (field 9 -> field 1 = id)."""
    return _ld(9, _varint_field(1, ping_id))


def _parse_update_summary(resp: bytes) -> dict:
    """Extract kind, slot, parent_slot, block_time, and created_at from SubscribeUpdate."""
    info: dict = {"kind": "other"}
    for f, w, v in _parse_fields(resp):
        if f == 4 and w == 2:
            info["kind"] = "tx"
            for sf, sw, sv in _parse_fields(v):
                if sf == 2 and sw == 0:
                    info["slot"] = sv
        elif f == 7 and w == 2:
            info["kind"] = "block_meta"
            for sf, sw, sv in _parse_fields(v):
                if sf == 1 and sw == 0:
                    info["slot"] = sv
                elif sf == 6 and sw == 0:
                    info["parent_slot"] = sv
                elif sf == 8 and sw == 0:
                    info["tx_count"] = sv
                elif sf == 4 and sw == 2:
                    for btf, btw, btv in _parse_fields(sv):
                        if btf == 1 and btw == 0:
                            info["block_time"] = btv
        elif f == 3 and w == 2:
            info["kind"] = "slot"
            for sf, sw, sv in _parse_fields(v):
                if sf == 1 and sw == 0:
                    info["slot"] = sv
                elif sf == 2 and sw == 0:
                    info["parent_slot"] = sv
                elif sf == 3 and sw == 0:
                    info["status"] = sv
        elif f == 6:
            info["kind"] = "ping"
        elif f == 9:
            info["kind"] = "pong"
        elif f == 11 and w == 2:
            secs = nanos = 0
            for tf, tw, tv in _parse_fields(v):
                if tf == 1 and tw == 0:
                    secs = tv
                elif tf == 2 and tw == 0:
                    nanos = tv
            if secs:
                info["created_at"] = secs + nanos / 1e9
    return info


def _pct_stats(values: list[float], digits: int = 3) -> dict | None:
    if not values:
        return None
    s = sorted(values)
    n = len(s)

    def pct(p: float) -> float:
        idx = min(n - 1, max(0, int(round(p * (n - 1)))))
        return round(s[idx], digits)

    return {
        "count": n,
        "min": round(s[0], digits),
        "p50": pct(0.50),
        "mean": round(statistics.mean(s), digits),
        "p95": pct(0.95),
        "p99": pct(0.99),
        "max": round(s[-1], digits),
    }


def _grpc_channel_options() -> list[tuple[str, int]]:
    return [
        ("grpc.max_receive_message_length", 64 * 1024 * 1024),
        ("grpc.http2.max_frame_size", 4 * 1024 * 1024),
        ("grpc.http2.lookahead_bytes", 16 * 1024 * 1024),
        ("grpc.http2.bdp_probe", 1),
        ("grpc.keepalive_time_ms", 20_000),
        ("grpc.keepalive_timeout_ms", 10_000),
        ("grpc.keepalive_permit_without_calls", 1),
    ]


async def check_grpc(
    duration: int,
    addresses: list[str] | None = None,
    commitment: str = "confirmed",
) -> dict:
    """Stream transactions + blocks_meta + slots over Yellowstone gRPC, reconnecting on drops.

    Reports connection drops & reconnect times, messages/sec, block/slot gaps
    (separating true missing blocks from leader-skipped slots), and latency from
    on-chain block_time to local receipt.
    """
    try:
        import grpc
        import grpc.aio
    except ImportError:
        sys.exit("grpcio is not installed: pip install -r scripts/requirements-probe.txt")

    host = os.environ.get("GRPC_HOST", "solana-yellowstone-grpc.publicnode.com:443")
    key = os.environ.get("PUBLICNODE_API_KEY", "")
    if not key:
        sys.exit("PUBLICNODE_API_KEY is empty; gRPC needs the personal token")
    if addresses is None:
        env_addrs = os.environ.get("GRPC_ADDRESSES", "")
        addresses = [a.strip() for a in (env_addrs or PUMPSWAP_PROGRAM).split(",") if a.strip()]
    request = grpc_subscribe_request(
        addresses,
        single_filter=True,
        include_blocks_meta=True,
        include_slots=True,
        commitment=commitment,
    )
    STALL_S = 45

    OUT.mkdir(exist_ok=True)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
    log_path = OUT / f"grpc_{stamp}.jsonl"
    fh = log_path.open("a")

    def log(kind: str, **fields):
        fh.write(json.dumps({"t": now(), "kind": kind, **fields}) + "\n")
        fh.flush()

    print(f"grpc host={host} addresses={len(addresses)} commitment={commitment} duration={duration}s")
    start = time.monotonic()
    tx = bmeta_count = slot_count = pings = pongs = other = nbytes = 0
    longest_silence = gap_total = 0.0
    per_min: dict[int, int] = {}
    conns: list[float] = []
    reconnect_times: list[float] = []
    errors: list[str] = []
    last_msg = start
    lost_at: float | None = None
    backoff = 1.0

    # Slot & latency tracking
    bmeta_by_slot: dict[int, tuple[int | None, int | None, float]] = {}  # slot -> (parent_slot, block_time, recv_epoch)
    tx_events: list[tuple[int, float]] = []  # (slot, recv_epoch)
    created_latencies_ms: list[float] = []
    max_bmeta_slot = 0
    out_of_order_bmeta = 0
    max_tx_slot = 0
    out_of_order_tx_slot = 0
    last_progress_log = start

    while time.monotonic() - start < duration:
        req_q: asyncio.Queue[bytes | None] = asyncio.Queue()
        await req_q.put(request)

        async def reqs():
            while True:
                item = await req_q.get()
                if item is None:
                    break
                yield item

        async def ping_loop():
            pid = 1
            while True:
                await asyncio.sleep(25)
                await req_q.put(grpc_ping_request(pid))
                pid += 1

        channel = grpc.aio.secure_channel(
            host, grpc.ssl_channel_credentials(), options=_grpc_channel_options()
        )
        stub = channel.stream_stream(
            "/geyser.Geyser/Subscribe",
            request_serializer=lambda x: x,
            response_deserializer=lambda b: b,
        )
        c0 = time.monotonic()
        log("connect", attempt=len(conns) + 1)
        call = stub(reqs(), metadata=(("x-token", key),))
        ping_task = asyncio.create_task(ping_loop())
        got_first = False
        try:
            it = call.__aiter__()
            while time.monotonic() - start < duration:
                rem = max(0.5, duration - (time.monotonic() - start))
                resp = await asyncio.wait_for(it.__anext__(), timeout=min(STALL_S, rem))
                t = time.monotonic()
                recv_epoch = time.time()
                if not got_first:
                    got_first = True
                    if lost_at is not None:
                        rec_s = t - lost_at
                        gap_total += rec_s
                        reconnect_times.append(round(rec_s, 3))
                        log("reconnected", downtime_s=round(rec_s, 3))
                        lost_at = None
                longest_silence = max(longest_silence, t - last_msg)
                last_msg = t
                nbytes += len(resp)

                upd = _parse_update_summary(resp)
                kind = upd["kind"]
                if "created_at" in upd:
                    created_latencies_ms.append((recv_epoch - upd["created_at"]) * 1000.0)

                if kind == "tx":
                    tx += 1
                    m = int((t - start) // 60)
                    per_min[m] = per_min.get(m, 0) + 1
                    sl = upd.get("slot")
                    if sl is not None:
                        tx_events.append((sl, recv_epoch))
                        if sl < max_tx_slot:
                            out_of_order_tx_slot += 1
                        else:
                            max_tx_slot = sl
                elif kind == "block_meta":
                    bmeta_count += 1
                    sl = upd.get("slot")
                    if sl is not None:
                        if sl < max_bmeta_slot:
                            out_of_order_bmeta += 1
                        else:
                            max_bmeta_slot = sl
                        if sl not in bmeta_by_slot:
                            bmeta_by_slot[sl] = (upd.get("parent_slot"), upd.get("block_time"), recv_epoch)
                elif kind == "slot":
                    slot_count += 1
                elif kind == "ping":
                    pings += 1
                elif kind == "pong":
                    pongs += 1
                else:
                    other += 1

                backoff = 1.0
                if t - last_progress_log >= 60.0:
                    elapsed = t - start
                    latest_lat = None
                    if max_bmeta_slot and max_bmeta_slot in bmeta_by_slot:
                        bt = bmeta_by_slot[max_bmeta_slot][1]
                        re = bmeta_by_slot[max_bmeta_slot][2]
                        if bt is not None:
                            latest_lat = round(re - bt, 2)
                    print(
                        f"  [{int(elapsed)}s/{duration}s] tx={tx} ({tx/elapsed:.1f}/s) "
                        f"blocks={len(bmeta_by_slot)} conns={len(conns)+1} drops={len(errors)} "
                        f"kb/s={nbytes/elapsed/1024:.0f} latest_bmeta_lat={latest_lat}s",
                        flush=True,
                    )
                    last_progress_log = t
        except asyncio.TimeoutError:
            if time.monotonic() - start >= duration:
                break
            errors.append(f"stall>{STALL_S}s")
            log("stall", seconds=STALL_S)
            lost_at = lost_at if lost_at is not None else time.monotonic() - STALL_S
        except StopAsyncIteration:
            errors.append("stream ended")
            log("disconnect", error="stream ended")
            lost_at = lost_at if lost_at is not None else time.monotonic()
        except grpc.aio.AioRpcError as e:
            msg = f"{e.code().name}: {(e.details() or '').replace(key, '<token>')[:150]}"
            errors.append(msg)
            log("disconnect", error=msg)
            lost_at = lost_at if lost_at is not None else time.monotonic()
        finally:
            ping_task.cancel()
            await req_q.put(None)
            call.cancel()
            await channel.close()
            conns.append(round(time.monotonic() - c0, 2))
        if time.monotonic() - start < duration:
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 30)

    dt = max(0.001, time.monotonic() - start)
    fh.close()

    # Analyze block_meta parent chain for true missing blocks vs Solana leader-skipped slots
    sorted_slots = sorted(bmeta_by_slot.keys())
    missing_block_gaps: list[dict] = []
    leader_skipped_jumps = 0
    leader_skipped_slots_total = 0
    missing_block_slots_est = 0
    for idx in range(1, len(sorted_slots)):
        prev_s = sorted_slots[idx - 1]
        curr_s = sorted_slots[idx]
        parent_s = bmeta_by_slot[curr_s][0]
        if parent_s is not None and parent_s > prev_s:
            missing_block_gaps.append({
                "prev_slot": prev_s,
                "curr_slot": curr_s,
                "curr_parent_slot": parent_s,
                "missing_slot_span": parent_s - prev_s,
            })
            missing_block_slots_est += parent_s - prev_s
        elif curr_s - prev_s > 1:
            leader_skipped_jumps += 1
            leader_skipped_slots_total += curr_s - prev_s - 1

    # Compute block_time -> receipt latency for both transactions and blocks_meta
    tx_bt_latencies: list[float] = []
    for sl, recv_ep in tx_events:
        bm = bmeta_by_slot.get(sl)
        if bm and bm[1] is not None:
            tx_bt_latencies.append(recv_ep - bm[1])

    bmeta_bt_latencies: list[float] = [
        recv_ep - bt for _, (_, bt, recv_ep) in bmeta_by_slot.items() if bt is not None
    ]

    total_msgs = tx + bmeta_count + slot_count + pings + pongs + other
    n_full_mins = int(dt // 60)
    tx_per_min_list = [per_min.get(m, 0) for m in range(n_full_mins)]

    report = {
        "at": now(),
        "host": host,
        "addresses": addresses if len(addresses) <= 10 else f"{len(addresses)} addresses",
        "address_count": len(addresses),
        "commitment": commitment,
        "duration_s": round(dt, 1),
        "messages": {
            "total": total_msgs,
            "total_per_sec": round(total_msgs / dt, 2),
            "transactions": tx,
            "tx_per_sec": round(tx / dt, 2),
            "blocks_meta": bmeta_count,
            "slots": slot_count,
            "pings": pings,
            "pongs": pongs,
            "other": other,
            "kb_per_sec": round(nbytes / dt / 1024, 1),
        },
        "stability": {
            "connections": len(conns),
            "drops": len(errors),
            "connection_seconds": conns,
            "reconnect_times_s": reconnect_times,
            "approx_gap_seconds": round(gap_total, 3),
            "longest_silence_s": round(longest_silence, 2),
            "errors": errors[:20],
        },
        "slot_continuity": {
            "first_block_slot": sorted_slots[0] if sorted_slots else None,
            "last_block_slot": sorted_slots[-1] if sorted_slots else None,
            "unique_blocks_seen": len(sorted_slots),
            "missing_block_gap_count": len(missing_block_gaps),
            "missing_block_slots_est": missing_block_slots_est,
            "missing_block_gaps_sample": missing_block_gaps[:20],
            "leader_skipped_jumps": leader_skipped_jumps,
            "leader_skipped_slots_total": leader_skipped_slots_total,
            "out_of_order_bmeta": out_of_order_bmeta,
            "out_of_order_tx_slot": out_of_order_tx_slot,
            "unique_tx_slots": len({sl for sl, _ in tx_events}),
        },
        "latency": {
            "tx_block_time_to_receipt_s": _pct_stats(tx_bt_latencies, 3),
            "tx_matched_block_time_pct": round(100.0 * len(tx_bt_latencies) / tx, 2) if tx else 0.0,
            "bmeta_block_time_to_receipt_s": _pct_stats(bmeta_bt_latencies, 3),
            "server_created_to_receipt_ms": _pct_stats(created_latencies_ms, 1),
            "note": "Solana block_time has 1s integer resolution; server_created_to_receipt_ms includes any host-vs-server clock offset.",
        },
        "tx_per_minute": tx_per_min_list,
        "log": str(log_path.relative_to(ROOT)),
    }
    print(json.dumps(report, indent=2))
    return report


def _synthetic_base58_pubkeys(count: int) -> list[str]:
    """Generate deterministic valid 32-byte base58 Solana pubkeys for filter-limit testing."""
    alphabet = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
    out: list[str] = []
    for i in range(count):
        raw = b"\x01" + (i + 1).to_bytes(4, "big") + b"\x02" * 27
        num = int.from_bytes(raw, "big")
        chars = []
        while num > 0:
            num, rem = divmod(num, 58)
            chars.append(alphabet[rem])
        out.append("".join(reversed(chars)))
    return out


async def check_grpc_limits() -> dict:
    """Test PublicNode Yellowstone gRPC filter limits over dynamic bidi updates + from_slot."""
    try:
        import grpc
        import grpc.aio
    except ImportError:
        sys.exit("grpcio is not installed: pip install -r scripts/requirements-probe.txt")

    host = os.environ.get("GRPC_HOST", "solana-yellowstone-grpc.publicnode.com:443")
    key = os.environ.get("PUBLICNODE_API_KEY", "")
    if not key:
        sys.exit("PUBLICNODE_API_KEY is empty")

    # Load real tracked pool addresses if DB is available, pad with synthetic valid pubkeys for larger sizes
    real_pools: list[str] = []
    try:
        import asyncpg
        db_url = os.environ.get("DATABASE_URL", "postgresql:///trading_os")
        conn = await asyncpg.connect(db_url)
        rows = await conn.fetch(
            """
            SELECT DISTINCT pool_address FROM tracked_tokens
            WHERE length(pool_address) BETWEEN 32 AND 44
              AND pool_address ~ '^[1-9A-HJ-NP-Za-km-z]{32,44}$'
              AND pool_address <> mint_address
            """
        )
        await conn.close()
        real_pools = [r["pool_address"] for r in rows]
    except Exception:
        pass

    synth = _synthetic_base58_pubkeys(1200)
    dex_progs = [PUMPSWAP_PROGRAM, RAYDIUM_CPMM_PROGRAM, METEORA_DLMM_PROGRAM]

    def make_pool_list(n: int) -> list[str]:
        combined = list(real_pools)
        for s in synth:
            if len(combined) >= n:
                break
            if s not in combined:
                combined.append(s)
        return combined[:n]

    cases: list[tuple[str, bytes]] = [
        ("1_program_pumpswap", grpc_subscribe_request([PUMPSWAP_PROGRAM], single_filter=True)),
        ("3_dex_programs", grpc_subscribe_request(dex_progs, single_filter=True)),
        ("single_filter_230_pools_plus_3_dex", grpc_subscribe_request(make_pool_list(230) + dex_progs, single_filter=True)),
        ("single_filter_500_addrs_plus_3_dex", grpc_subscribe_request(make_pool_list(500) + dex_progs, single_filter=True)),
        ("single_filter_1000_addrs_plus_3_dex", grpc_subscribe_request(make_pool_list(1000) + dex_progs, single_filter=True)),
        ("multi_filter_25_entries", grpc_subscribe_request(make_pool_list(25), single_filter=False, include_slots=False)),
        ("multi_filter_230_entries", grpc_subscribe_request(make_pool_list(230), single_filter=False, include_slots=False)),
    ]

    results: dict[str, dict] = {}
    last_slot: int | None = None

    # Test cases over a single stream (reopening only if a case triggers an RPC error)
    async def run_one_on_new_stream(req: bytes, wait_s: float = 3.0) -> tuple[bool, int, int | None, str | None]:
        stop = asyncio.Event()

        async def reqs():
            yield req
            await stop.wait()

        ch = grpc.aio.secure_channel(host, grpc.ssl_channel_credentials(), options=_grpc_channel_options())
        stub = ch.stream_stream(
            "/geyser.Geyser/Subscribe",
            request_serializer=lambda x: x,
            response_deserializer=lambda b: b,
        )
        call = stub(reqs(), metadata=(("x-token", key),))
        msgs = 0
        sl = None
        err = None
        try:
            it = call.__aiter__()
            t0 = time.monotonic()
            while msgs < 3 and time.monotonic() - t0 < wait_s:
                resp = await asyncio.wait_for(it.__anext__(), timeout=max(0.5, wait_s - (time.monotonic() - t0)))
                msgs += 1
                upd = _parse_update_summary(resp)
                if "slot" in upd:
                    sl = upd["slot"]
        except asyncio.TimeoutError:
            pass
        except grpc.aio.AioRpcError as e:
            err = f"{e.code().name}: {(e.details() or '').replace(key, '<token>')[:180]}"
        finally:
            stop.set()
            call.cancel()
            await ch.close()
        return err is None, msgs, sl, err

    # Run all single/multi filter cases on one bidi stream first to avoid connection rate limits
    q: asyncio.Queue[bytes | None] = asyncio.Queue()
    resp_q: asyncio.Queue[tuple[str, object]] = asyncio.Queue()

    async def bidi_reqs():
        while True:
            item = await q.get()
            if item is None:
                break
            yield item

    ch = grpc.aio.secure_channel(host, grpc.ssl_channel_credentials(), options=_grpc_channel_options())
    stub = ch.stream_stream(
        "/geyser.Geyser/Subscribe",
        request_serializer=lambda x: x,
        response_deserializer=lambda b: b,
    )
    call = stub(bidi_reqs(), metadata=(("x-token", key),))

    async def reader():
        try:
            async for resp in call:
                await resp_q.put(("msg", resp))
            await resp_q.put(("eof", "stream ended"))
        except grpc.aio.AioRpcError as e:
            msg = f"{e.code().name}: {(e.details() or '').replace(key, '<token>')[:180]}"
            await resp_q.put(("err", msg))
        except asyncio.CancelledError:
            pass
        except Exception as e:
            await resp_q.put(("err", repr(e)[:180]))

    reader_task = asyncio.create_task(reader())
    stream_alive = True
    try:
        for label, req_bytes in cases:
            if not stream_alive:
                await asyncio.sleep(5)
                ok, msgs, sl, err = await run_one_on_new_stream(req_bytes, wait_s=6.0)
                if sl:
                    last_slot = sl
                results[label] = {"accepted": ok, "msgs_in_window": msgs, "error": err}
                print(f"  [{label}] accepted={ok} msgs={msgs} err={err}")
                continue
            # Drain any stale buffered messages before sending the next filter
            while not resp_q.empty():
                resp_q.get_nowait()
            await q.put(req_bytes)
            msgs = 0
            err = None
            t0 = time.monotonic()
            window_s = 6.0
            while msgs < 3 and time.monotonic() - t0 < window_s:
                rem = max(0.1, window_s - (time.monotonic() - t0))
                try:
                    kind, payload = await asyncio.wait_for(resp_q.get(), timeout=rem)
                except asyncio.TimeoutError:
                    break
                if kind == "msg":
                    assert isinstance(payload, bytes)
                    msgs += 1
                    upd = _parse_update_summary(payload)
                    if "slot" in upd:
                        last_slot = upd["slot"]
                else:
                    err = str(payload)
                    stream_alive = False
                    break
            results[label] = {"accepted": err is None, "msgs_in_window": msgs, "error": err}
            print(f"  [{label}] accepted={err is None} msgs={msgs} err={err}")
    finally:
        reader_task.cancel()
        await q.put(None)
        call.cancel()
        await ch.close()

    # Test from_slot replay with confirmed vs processed commitment
    if last_slot is not None:
        for comm in ("confirmed", "processed"):
            await asyncio.sleep(3)
            req_fs = grpc_subscribe_request(
                [PUMPSWAP_PROGRAM],
                single_filter=True,
                include_blocks_meta=False,
                include_slots=False,
                commitment=comm,
                from_slot=last_slot - 10,
            )
            ok, msgs, _, err = await run_one_on_new_stream(req_fs, wait_s=4.0)
            label = f"from_slot_{comm}"
            results[label] = {"accepted": ok, "msgs_in_window": msgs, "error": err}
            print(f"  [{label}] accepted={ok} msgs={msgs} err={err}")

    report = {
        "at": now(),
        "host": host,
        "real_db_pools_loaded": len(real_pools),
        "cases": results,
    }
    print(json.dumps(report, indent=2))
    return report


# ---------- main ----------

async def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument(
        "--check",
        choices=["access", "limits", "soak", "diagnose", "grpc", "grpc-limits", "all"],
        default="access",
    )
    ap.add_argument("--duration", type=int, default=3600, help="soak seconds")
    ap.add_argument(
        "--addresses",
        type=str,
        default="",
        help="Comma-separated addresses for --check grpc (overrides GRPC_ADDRESSES)",
    )
    ap.add_argument(
        "--commitment",
        choices=["processed", "confirmed", "finalized"],
        default="confirmed",
        help="Yellowstone gRPC commitment level",
    )
    args = ap.parse_args()

    load_env(ROOT / ".env")
    primary, ref = build_endpoints()
    if not primary.rpc and args.check not in ("grpc", "grpc-limits"):
        sys.exit("PUBLICNODE_RPC_URL is not set")

    OUT.mkdir(exist_ok=True)
    print(f"primary: {primary}")
    if ref:
        print(f"reference: {ref}")

    reports: dict = {}
    if args.check in ("access", "all"):
        print("\n[access]")
        reports["access"] = await check_access(primary)
    if args.check in ("limits", "all"):
        print("\n[limits]")
        reports["limits"] = await check_limits(primary)
    if args.check == "grpc-limits":
        print("\n[grpc-limits]")
        reports["grpc_limits"] = await check_grpc_limits()
    if args.check == "grpc":
        print("\n[grpc]")
        cli_addrs = [a.strip() for a in args.addresses.split(",") if a.strip()] or None
        reports["grpc"] = await check_grpc(args.duration, addresses=cli_addrs, commitment=args.commitment)
    if args.check == "diagnose":
        print("\n[diagnose]")
        reports["diagnose"] = await check_diagnose(primary, min(args.duration, 600))
    if args.check in ("soak", "all"):
        print("\n[soak]")
        reports["soak"] = await check_soak(primary, ref, args.duration)

    path = OUT / f"report_{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S')}.json"
    path.write_text(json.dumps(reports, indent=2))
    print(f"\nreport written to {path.relative_to(ROOT)}")


if __name__ == "__main__":
    asyncio.run(main())
