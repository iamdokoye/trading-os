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


def _read_varint(b: bytes, i: int) -> tuple[int, int]:
    n = shift = 0
    while True:
        c = b[i]
        i += 1
        n |= (c & 0x7F) << shift
        shift += 7
        if not c & 0x80:
            return n, i


def _top_fields(b: bytes):
    """Yield the field numbers present at the top level of a protobuf message."""
    i = 0
    while i < len(b):
        k, i = _read_varint(b, i)
        f, wire = k >> 3, k & 7
        if wire == 2:
            ln, i = _read_varint(b, i)
            i += ln
            yield f
        elif wire == 0:
            _, i = _read_varint(b, i)
            yield f
        else:
            return


def grpc_subscribe_request(addresses: list[str]) -> bytes:
    """SubscribeRequest: one transaction filter per address (no votes, no failed),
    commitment = confirmed."""
    req = b""
    for i, addr in enumerate(addresses):
        tx_filter = bytes([0x08, 0x00, 0x10, 0x00]) + _ld(3, addr.encode())
        req += _ld(3, _ld(1, f"a{i}".encode()) + _ld(2, tx_filter))
    return req + bytes([0x30, 0x01])


async def check_grpc(duration: int) -> dict:
    """Stream transactions over Yellowstone gRPC, reconnecting on drops.

    Reports connections, disconnects, reconnect gaps, longest silence and
    per-minute throughput. A connection with no message (including server
    pings) for STALL_S seconds is treated as stalled and restarted.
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
    default = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"  # Pump.fun program (busy: ~375 KB/s)
    addresses = [a.strip() for a in (os.environ.get("GRPC_ADDRESSES") or default).split(",") if a.strip()]
    request = grpc_subscribe_request(addresses)
    STALL_S = 45

    OUT.mkdir(exist_ok=True)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
    log_path = OUT / f"grpc_{stamp}.jsonl"
    fh = log_path.open("a")

    def log(kind: str, **fields):
        fh.write(json.dumps({"t": now(), "kind": kind, **fields}) + "\n")
        fh.flush()

    print(f"grpc host={host} addresses={len(addresses)} duration={duration}s")
    start = time.monotonic()
    tx = pings = nbytes = 0
    longest_silence = gap_total = 0.0
    per_min: dict[int, int] = {}
    conns: list[int] = []
    errors: list[str] = []
    last_msg = start
    lost_at: float | None = None
    backoff = 1.0

    while time.monotonic() - start < duration:
        stop = asyncio.Event()

        async def reqs():
            yield request
            await stop.wait()

        channel = grpc.aio.secure_channel(host, grpc.ssl_channel_credentials())
        stub = channel.stream_stream("/geyser.Geyser/Subscribe",
                                     request_serializer=lambda x: x,
                                     response_deserializer=lambda b: b)
        c0 = time.monotonic()
        log("connect")
        call = stub(reqs(), metadata=(("x-token", key),))
        got_first = False
        try:
            it = call.__aiter__()
            while time.monotonic() - start < duration:
                resp = await asyncio.wait_for(it.__anext__(), timeout=STALL_S)
                t = time.monotonic()
                if not got_first:
                    got_first = True
                    if lost_at is not None:
                        gap_total += t - lost_at
                        lost_at = None
                longest_silence = max(longest_silence, t - last_msg)
                last_msg = t
                nbytes += len(resp)
                for f in _top_fields(resp):
                    if f == 4:
                        tx += 1
                        m = int((t - start) // 60)
                        per_min[m] = per_min.get(m, 0) + 1
                    elif f == 6:
                        pings += 1
                backoff = 1.0
        except asyncio.TimeoutError:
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
            stop.set()
            call.cancel()
            await channel.close()
            conns.append(round(time.monotonic() - c0))
        if time.monotonic() - start < duration:
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 30)

    dt = time.monotonic() - start
    fh.close()
    report = {
        "at": now(), "host": host, "addresses": len(addresses), "duration_s": round(dt),
        "transactions": tx, "pings": pings, "kb_per_sec": round(nbytes / dt / 1024),
        "connections": len(conns), "connection_seconds": conns,
        "approx_gap_seconds": round(gap_total, 1),
        "longest_silence_s": round(longest_silence, 1),
        "tx_per_minute": [per_min.get(m, 0) for m in range(int(dt // 60))],
        "errors": errors[:10],
        "log": str(log_path.relative_to(ROOT)),
    }
    print(json.dumps(report, indent=2))
    return report


# ---------- main ----------

async def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--check", choices=["access", "limits", "soak", "diagnose", "grpc", "all"], default="access")
    ap.add_argument("--duration", type=int, default=3600, help="soak seconds")
    args = ap.parse_args()

    load_env(ROOT / ".env")
    primary, ref = build_endpoints()
    if not primary.rpc:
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
    if args.check == "grpc":
        print("\n[grpc]")
        reports["grpc"] = await check_grpc(args.duration)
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
