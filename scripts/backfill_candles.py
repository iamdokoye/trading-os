#!/usr/bin/env python3
"""One-off debug backfill of 1-minute OHLCV candles from GeckoTerminal for tracked pools.

Throttled by the shared TokenBucket (GT_MAX_CALLS_PER_MIN, default 20/min).
All rows inserted by this script are explicitly tagged `source = 'backfill'` per
docs/experiments/PROTOCOL.md §2 (debug only; excluded from pass/fail evaluation).
Never overwrites existing `source = 'live'` candles.

Usage:
  python scripts/backfill_candles.py --limit 100
  python scripts/backfill_candles.py --limit 60 --max-pools 20
"""
from __future__ import annotations

import argparse
import asyncio
import logging
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from packages.recorder.config import config
from packages.recorder.db import get_db_pool, upsert_pool_candles_1m
from packages.recorder.gt_collector import GeckoTerminalClient, TokenBucket

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("scripts.backfill_candles")


async def run_backfill(limit: int, max_pools: int | None, cap: int) -> None:
    db_pool = await get_db_pool()
    bucket = TokenBucket(max_calls_per_min=cap)
    gt_client = GeckoTerminalClient(bucket=bucket, db_pool=db_pool)

    try:
        async with db_pool.acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT mint_address, pool_address, venue, symbol
                FROM tracked_tokens
                WHERE length(pool_address) BETWEEN 32 AND 44
                  AND pool_address ~ '^[1-9A-HJ-NP-Za-km-z]{32,44}$'
                  AND pool_address <> mint_address
                ORDER BY discovered_at DESC
                """
            )

        if max_pools is not None:
            rows = rows[:max_pools]

        logger.info(
            "Backfilling 1m candles (source='backfill', limit=%d, cap=%d/min) for %d tracked pools...",
            limit,
            cap,
            len(rows),
        )

        pools_done = 0
        candles_written = 0

        for r in rows:
            mint = r["mint_address"]
            pool_addr = r["pool_address"]
            candles = await gt_client.fetch_ohlcv_1m(
                pool_address=pool_addr,
                mint_address=mint,
                limit=limit,
                source="backfill",
            )
            written = await upsert_pool_candles_1m(db_pool, candles)
            candles_written += written
            pools_done += 1
            if pools_done % 10 == 0 or pools_done == len(rows):
                logger.info(
                    "Progress: %d/%d pools | candles_written=%d | calls/min=%d/%d | 429s=%d",
                    pools_done,
                    len(rows),
                    candles_written,
                    bucket.calls_in_last_minute(),
                    cap,
                    gt_client.http_429_count,
                )

        print("\n=== BACKFILL SUMMARY ===")
        print(f"Pools processed  : {pools_done}")
        print(f"Candles upserted : {candles_written} (all tagged source='backfill')")
        print(f"API calls made   : {bucket.total_acquired}")
        print(f"HTTP 429 count   : {gt_client.http_429_count}")
    finally:
        await gt_client.close()
        await db_pool.close()


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--limit", type=int, default=100, help="Number of 1m candles per pool (max 1000)")
    ap.add_argument("--max-pools", type=int, default=None, help="Optional limit on number of pools to backfill")
    ap.add_argument(
        "--cap",
        type=int,
        default=config.gt_max_calls_per_min,
        help="Max GeckoTerminal calls per minute (default from GT_MAX_CALLS_PER_MIN)",
    )
    args = ap.parse_args()
    asyncio.run(run_backfill(limit=args.limit, max_pools=args.max_pools, cap=args.cap))
