#!/usr/bin/env python3
"""Idempotent backfill script to repair placeholder pool_address values in tracked_tokens and token_snapshots.

Does NOT delete any rows. Resolves placeholders ('pump-amm', 'raydium-cpmm', etc.) using:
  1. Valid real pool addresses already captured in `token_snapshots` (unless --gecko-only).
  2. GeckoTerminal GET /api/v2/networks/solana/tokens/{mint}/pools via the shared rate-limited client.

Usage:
  python scripts/fix_pool_addresses.py
  python scripts/fix_pool_addresses.py --gecko-only
"""
from __future__ import annotations

import argparse
import asyncio
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from packages.recorder.config import config
from packages.recorder.db import (
    get_db_pool,
    is_valid_solana_address,
    mark_unresolved_placeholders,
)
from packages.recorder.gt_collector import GeckoTerminalClient, TokenBucket, normalize_venue

PLACEHOLDER_WHERE = """
(
    length(pool_address) < 32
    OR pool_address !~ '^[1-9A-HJ-NP-Za-km-z]{32,44}$'
    OR pool_address = mint_address
)
"""


async def snapshot_counts(pool) -> dict[str, int]:
    async with pool.acquire() as conn:
        tt_total = await conn.fetchval("SELECT count(*) FROM tracked_tokens")
        tt_bad = await conn.fetchval(f"SELECT count(*) FROM tracked_tokens WHERE {PLACEHOLDER_WHERE}")
        ts_total = await conn.fetchval("SELECT count(*) FROM token_snapshots")
        ts_bad = await conn.fetchval(f"SELECT count(*) FROM token_snapshots WHERE {PLACEHOLDER_WHERE}")
    return {
        "tracked_total": int(tt_total),
        "tracked_placeholders": int(tt_bad),
        "snapshots_total": int(ts_total),
        "snapshots_placeholders": int(ts_bad),
    }


async def run_fix(gecko_only: bool = False, mark_unresolved: bool = False) -> None:
    db_pool = await get_db_pool()
    bucket = TokenBucket(max_calls_per_min=config.gt_max_calls_per_min)
    gt_client = GeckoTerminalClient(bucket=bucket, db_pool=db_pool)

    try:
        before = await snapshot_counts(db_pool)
        print("=== BEFORE ===")
        print(
            f"tracked_tokens : {before['tracked_placeholders']} placeholders / {before['tracked_total']} total"
        )
        print(
            f"token_snapshots: {before['snapshots_placeholders']} placeholders / {before['snapshots_total']} total"
        )

        async with db_pool.acquire() as conn:
            bad_rows = await conn.fetch(
                f"""
                SELECT
                    tt.mint_address,
                    tt.pool_address,
                    tt.venue,
                    COALESCE((
                        SELECT MAX(ts.liquidity_usd)::float
                        FROM token_snapshots ts
                        WHERE ts.mint_address = tt.mint_address
                    ), 0.0) AS max_liq_usd
                FROM tracked_tokens tt
                WHERE {PLACEHOLDER_WHERE}
                ORDER BY tt.discovered_at DESC
                """
            )

        fixed_from_snaps = 0
        fixed_from_gt = 0
        dead_tokens = 0
        unresolved_tokens = 0
        snapshots_repaired = 0

        for r in bad_rows:
            mint = r["mint_address"]
            expected_venue = normalize_venue(r["venue"])
            max_liq = float(r["max_liq_usd"] or 0.0)

            resolved_addr: str | None = None
            resolved_venue: str = expected_venue
            source_used: str = ""

            # 1. Check valid pool already captured point-in-time in token_snapshots
            if not gecko_only:
                async with db_pool.acquire() as conn:
                    snap_row = await conn.fetchrow(
                        """
                        SELECT pool_address, venue, MAX(liquidity_usd)::float AS best_liq
                        FROM token_snapshots
                        WHERE mint_address = $1
                          AND length(pool_address) BETWEEN 32 AND 44
                          AND pool_address ~ '^[1-9A-HJ-NP-Za-km-z]{32,44}$'
                          AND pool_address <> mint_address
                        GROUP BY pool_address, venue
                        ORDER BY
                            (CASE WHEN lower(venue) = $2 THEN 0 ELSE 1 END) ASC,
                            MAX(liquidity_usd) DESC
                        LIMIT 1
                        """,
                        mint,
                        expected_venue,
                    )
                if snap_row and is_valid_solana_address(snap_row["pool_address"]):
                    resolved_addr = snap_row["pool_address"]
                    resolved_venue = normalize_venue(snap_row["venue"])
                    source_used = "snapshots"

            # 2. Resolve via GeckoTerminal /networks/solana/tokens/{mint}/pools
            if resolved_addr is None:
                gt_pool, api_ok = await gt_client.resolve_pool_for_mint(
                    mint, expected_venue=expected_venue
                )
                if gt_pool is not None and is_valid_solana_address(gt_pool.pool_address):
                    resolved_addr = gt_pool.pool_address
                    resolved_venue = gt_pool.venue
                    source_used = "geckoterminal"
                else:
                    if api_ok and max_liq <= 0.0:
                        dead_tokens += 1
                    else:
                        unresolved_tokens += 1
                    continue

            # 3. Update tracked_tokens & matching placeholder rows in token_snapshots
            async with db_pool.acquire() as conn:
                async with conn.transaction():
                    await conn.execute(
                        """
                        UPDATE tracked_tokens
                        SET pool_address = $2, venue = $3
                        WHERE mint_address = $1
                        """,
                        mint,
                        resolved_addr,
                        resolved_venue,
                    )
                    res_str = await conn.execute(
                        f"""
                        UPDATE token_snapshots
                        SET pool_address = $2
                        WHERE mint_address = $1
                          AND {PLACEHOLDER_WHERE}
                        """,
                        mint,
                        resolved_addr,
                    )
                    updated_snaps = int(res_str.split()[-1])
                    snapshots_repaired += updated_snaps

            if source_used == "snapshots":
                fixed_from_snaps += 1
            else:
                fixed_from_gt += 1

        # 4. Also repair any orphaned placeholder snapshots whose tracked_tokens row is already valid
        async with db_pool.acquire() as conn:
            orphan_res = await conn.execute(
                """
                UPDATE token_snapshots ts
                SET pool_address = tt.pool_address
                FROM tracked_tokens tt
                WHERE ts.mint_address = tt.mint_address
                  AND (length(ts.pool_address) < 32 OR ts.pool_address !~ '^[1-9A-HJ-NP-Za-km-z]{32,44}$' OR ts.pool_address = ts.mint_address)
                  AND length(tt.pool_address) BETWEEN 32 AND 44
                  AND tt.pool_address ~ '^[1-9A-HJ-NP-Za-km-z]{32,44}$'
                  AND tt.pool_address <> tt.mint_address
                """
            )
            orphan_repaired = int(orphan_res.split()[-1])
            snapshots_repaired += orphan_repaired

        marked_unresolved = 0
        if mark_unresolved:
            marked_unresolved = await mark_unresolved_placeholders(db_pool)

        after = await snapshot_counts(db_pool)

        print("\n=== REPAIR SUMMARY ===")
        print(f"Fixed total            : {fixed_from_snaps + fixed_from_gt} (via snapshots={fixed_from_snaps}, via GeckoTerminal={fixed_from_gt})")
        print(f"Dead tokens            : {dead_tokens}")
        print(f"Unresolved tokens      : {unresolved_tokens}")
        print(f"Marked unresolved      : {marked_unresolved}")
        print(f"Snapshot rows repaired : {snapshots_repaired}")
        print(f"GeckoTerminal calls    : {bucket.total_acquired} (429s={gt_client.http_429_count})")

        print("\n=== AFTER ===")
        print(
            f"tracked_tokens : {after['tracked_placeholders']} placeholders / {after['tracked_total']} total"
        )
        print(
            f"token_snapshots: {after['snapshots_placeholders']} placeholders / {after['snapshots_total']} total"
        )
    finally:
        await gt_client.close()
        await db_pool.close()


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument(
        "--gecko-only",
        action="store_true",
        help="Resolve every placeholder exclusively through GeckoTerminal instead of reusing snapshot pools first.",
    )
    ap.add_argument(
        "--mark-unresolved",
        action="store_true",
        help="Mark any remaining unresolved placeholder rows in tracked_tokens as status='unresolved' (no rows deleted).",
    )
    args = ap.parse_args()
    asyncio.run(run_fix(gecko_only=args.gecko_only, mark_unresolved=args.mark_unresolved))
