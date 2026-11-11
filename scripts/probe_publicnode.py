#!/usr/bin/env python3
"""Probe a free Solana RPC provider (PublicNode) before building on it.

Checks
  1. access:   HTTP RPC works, websocket connects, which calls succeed.
  2. limits:   a burst of calls to see latency and 429 / error rates.
  3. soak:     logsSubscribe on watched addresses for --duration seconds,
               logging disconnects, reconnect gaps and events. If a reference
               endpoint is configured, compares which signatures each saw.

Usage
  pip install -r scripts/requirements-probe.txt
  python scripts/probe_publicnode.py --check access
  python scripts/probe_publicnode.py --check limits
  python scripts/probe_publicnode.py --check soak --duration 3600

Config comes from .env (see .env.example). Secrets are never printed.
Output goes to probe_output/ (gitignored).

NOT covered: Yellowstone gRPC. It needs the endpoint and token format from
your PublicNode / Allnodes dashboard plus generated protobuf stubs. Add it
once those are known.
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


def build_endpoints() -> tuple[Endpoint, Endpoint | None]:
    e = os.environ.get
    primary = Endpoint(
        "primary",
        e("PUBLICNODE_RPC_URL", ""),
        e("PUBLICNODE_WS_URL", ""),
        e("PUBLICNODE_API_KEY", ""),
        e("PUBLICNODE_AUTH_HEADER", ""),
    )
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
            "endpoint": str(self.ep), "events": len(self.seen), "disconnects": self.disconnects,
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


# ---------- main ----------

async def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--check", choices=["access", "limits", "soak", "all"], default="access")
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
    if args.check in ("soak", "all"):
        print("\n[soak]")
        reports["soak"] = await check_soak(primary, ref, args.duration)

    path = OUT / f"report_{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S')}.json"
    path.write_text(json.dumps(reports, indent=2))
    print(f"\nreport written to {path.relative_to(ROOT)}")


if __name__ == "__main__":
    asyncio.run(main())
