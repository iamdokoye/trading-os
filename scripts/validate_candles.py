#!/usr/bin/env python3
"""Compare on-chain 1m/5m candles against GeckoTerminal candles and print coverage report (Phase 5).

Usage:
  .venv/bin/python scripts/validate_candles.py --since-minutes 60
  .venv/bin/python scripts/validate_candles.py --since-minutes 30 --source live --json-out probe_output/candle_validation.json
"""
from __future__ import annotations

import argparse
import asyncio
import json
import statistics
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Sequence

import asyncpg

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from packages.recorder.config import config
from packages.recorder.db import get_db_pool
from packages.recorder.swap_decoder import SUPPORTED_PROGRAMS


def _pct_diff(a: float, b: float) -> float | None:
    """Absolute percentage difference ``|a - b| / |b| * 100`` (returns None if b == 0)."""
    if b == 0.0:
        return 0.0 if a == 0.0 else None
    return abs(a - b) / abs(b) * 100.0


def _dist_stats(values: Sequence[float]) -> dict[str, Any] | None:
    if not values:
        return None
    s = sorted(values)
    n = len(s)

    def pct(p: float) -> float:
        idx = min(n - 1, max(0, int(round(p * (n - 1)))))
        return round(s[idx], 4)

    return {
        "count": n,
        "min": round(s[0], 4),
        "p50": pct(0.50),
        "mean": round(statistics.mean(s), 4),
        "p95": pct(0.95),
        "max": round(s[-1], 4),
    }


def compute_candle_diffs(
    paired_rows: Sequence[dict[str, Any]],
    *,
    price_mismatch_threshold_pct: float = 0.5,
) -> dict[str, Any]:
    """Pure comparison of paired (onchain_candles_1m, pool_candles_1m) rows.

    Each row must contain:
      pool_address, bucket_start, is_complete,
      oc_open, oc_high, oc_low, oc_close, oc_volume_usd, oc_trade_count,
      gt_open, gt_high, gt_low, gt_close, gt_volume_usd
    """
    diffs: dict[str, list[float]] = {
        "open_pct": [],
        "high_pct": [],
        "low_pct": [],
        "close_pct": [],
        "volume_pct": [],
    }
    complete_close_diffs: list[float] = []
    outliers: list[dict[str, Any]] = []
    matched_pools: set[str] = set()
    incomplete_matched = 0

    for r in paired_rows:
        matched_pools.add(str(r["pool_address"]))
        is_complete = bool(r.get("is_complete", True))
        if not is_complete:
            incomplete_matched += 1

        o_d = _pct_diff(float(r["oc_open"]), float(r["gt_open"]))
        h_d = _pct_diff(float(r["oc_high"]), float(r["gt_high"]))
        l_d = _pct_diff(float(r["oc_low"]), float(r["gt_low"]))
        c_d = _pct_diff(float(r["oc_close"]), float(r["gt_close"]))
        v_d = _pct_diff(float(r["oc_volume_usd"]), float(r["gt_volume_usd"]))

        if o_d is not None:
            diffs["open_pct"].append(o_d)
        if h_d is not None:
            diffs["high_pct"].append(h_d)
        if l_d is not None:
            diffs["low_pct"].append(l_d)
        if c_d is not None:
            diffs["close_pct"].append(c_d)
            if is_complete:
                complete_close_diffs.append(c_d)
        if v_d is not None:
            diffs["volume_pct"].append(v_d)

        max_price_d = max(d for d in (o_d, h_d, l_d, c_d) if d is not None) if any(
            d is not None for d in (o_d, h_d, l_d, c_d)
        ) else 0.0
        if max_price_d > price_mismatch_threshold_pct:
            b_start = r["bucket_start"]
            outliers.append(
                {
                    "pool_address": str(r["pool_address"]),
                    "bucket_start": b_start.isoformat() if isinstance(b_start, datetime) else str(b_start),
                    "is_complete": is_complete,
                    "oc_close": float(r["oc_close"]),
                    "gt_close": float(r["gt_close"]),
                    "close_diff_pct": round(c_d, 4) if c_d is not None else None,
                    "max_ohlc_diff_pct": round(max_price_d, 4),
                    "volume_diff_pct": round(v_d, 4) if v_d is not None else None,
                    "oc_trade_count": int(r.get("oc_trade_count") or 0),
                }
            )

    outliers.sort(key=lambda item: item["max_ohlc_diff_pct"], reverse=True)

    return {
        "matched_buckets": len(paired_rows),
        "matched_pools": len(matched_pools),
        "matched_incomplete_buckets": incomplete_matched,
        "price_mismatch_threshold_pct": price_mismatch_threshold_pct,
        "ohlc_outliers_above_threshold": len(outliers),
        "open_diff_pct": _dist_stats(diffs["open_pct"]),
        "high_diff_pct": _dist_stats(diffs["high_pct"]),
        "low_diff_pct": _dist_stats(diffs["low_pct"]),
        "close_diff_pct": _dist_stats(diffs["close_pct"]),
        "close_diff_complete_only_pct": _dist_stats(complete_close_diffs),
        "volume_diff_pct": _dist_stats(diffs["volume_pct"]),
        "top_outliers": outliers[:10],
    }


async def generate_validation_report(
    db_pool: asyncpg.Pool,
    *,
    since: datetime,
    until: datetime | None = None,
    source_filter: str = "all",
    price_mismatch_threshold_pct: float = 0.5,
) -> dict[str, Any]:
    """Query PostgreSQL and build the full Phase 5 coverage & GT candle diff report."""
    end_dt = until or datetime.now(timezone.utc)
    src_clause = ""
    if source_filter != "all":
        src_clause = "AND source = $3"

    async with db_pool.acquire() as conn:
        # 1. Tracked pool universe active during [since, end_dt]
        tracked_pools_total = int(
            await conn.fetchval(
                """
                SELECT count(DISTINCT pool_address)
                FROM tracked_tokens
                WHERE status IN ('tracking', 'completed')
                  AND discovered_at <= $2
                  AND stop_tracking_at >= $1
                  AND length(pool_address) BETWEEN 32 AND 44
                  AND pool_address ~ '^[1-9A-HJ-NP-Za-km-z]{32,44}$'
                  AND pool_address <> mint_address
                """,
                since,
                end_dt,
            )
        )

        # 2. Swap events coverage & per-venue counts
        swap_params: list[Any] = [since, end_dt]
        if source_filter != "all":
            swap_params.append(source_filter)
        swap_summary = await conn.fetchrow(
            f"""
            SELECT
                count(*) AS total_events,
                count(DISTINCT pool_address) AS pools_with_trades,
                min(slot) AS first_slot,
                max(slot) AS last_slot
            FROM swap_events
            WHERE block_time >= $1 AND block_time <= $2
              {src_clause}
            """,
            *swap_params,
        )
        venue_rows = await conn.fetch(
            f"""
            SELECT program_id, count(*) AS cnt
            FROM swap_events
            WHERE block_time >= $1 AND block_time <= $2
              {src_clause}
            GROUP BY program_id
            ORDER BY cnt DESC
            """,
            *swap_params,
        )
        events_by_venue = {
            SUPPORTED_PROGRAMS.get(str(r["program_id"]), str(r["program_id"])): int(r["cnt"])
            for r in venue_rows
        }

        # 3. On-chain 1m & 5m candle coverage & completeness
        c1m_stats = await conn.fetchrow(
            f"""
            SELECT
                count(*) AS total_candles,
                count(DISTINCT pool_address) AS pools_with_candles,
                count(*) FILTER (WHERE is_complete) AS complete_candles,
                count(*) FILTER (WHERE NOT is_complete) AS incomplete_candles
            FROM onchain_candles_1m
            WHERE bucket_start >= $1 AND bucket_start <= $2
              {src_clause}
            """,
            *swap_params,
        )
        c5m_stats = await conn.fetchrow(
            f"""
            SELECT
                count(*) AS total_candles,
                count(DISTINCT pool_address) AS pools_with_candles,
                count(*) FILTER (WHERE is_complete) AS complete_candles,
                count(*) FILTER (WHERE NOT is_complete) AS incomplete_candles
            FROM onchain_candles_5m
            WHERE bucket_start >= $1 AND bucket_start <= $2
              {src_clause}
            """,
            *swap_params,
        )

        # 4. Revisions, checkpoints & Yellowstone gaps
        revisions_count = int(
            await conn.fetchval(
                "SELECT count(*) FROM onchain_candle_revisions WHERE recorded_at >= $1 AND recorded_at <= $2",
                since,
                end_dt,
            )
        )
        gap_rows = await conn.fetch(
            """
            SELECT severity, count(*) AS cnt
            FROM collector_gaps
            WHERE source = 'yellowstone'
              AND gap_start <= $2
              AND COALESCE(gap_end, NOW()) >= $1
            GROUP BY severity
            """,
            since,
            end_dt,
        )
        ys_gaps = {str(r["severity"]): int(r["cnt"]) for r in gap_rows}
        cp_rows = await conn.fetch("SELECT stream_name, last_slot, updated_at, source FROM stream_checkpoints ORDER BY stream_name")
        checkpoints = [
            {
                "stream_name": str(r["stream_name"]),
                "last_slot": int(r["last_slot"]),
                "updated_at": r["updated_at"].isoformat(),
                "source": str(r["source"]),
            }
            for r in cp_rows
        ]

        # 5. Pair onchain_candles_1m against GeckoTerminal pool_candles_1m (source='live')
        oc_src_clause = "AND oc.source = $3" if source_filter != "all" else ""
        paired_1m = await conn.fetch(
            f"""
            SELECT
                oc.pool_address,
                oc.bucket_start,
                oc.is_complete,
                oc.open::float AS oc_open,
                oc.high::float AS oc_high,
                oc.low::float AS oc_low,
                oc.close::float AS oc_close,
                oc.volume_quote_usd::float AS oc_volume_usd,
                oc.trade_count AS oc_trade_count,
                gt.open::float AS gt_open,
                gt.high::float AS gt_high,
                gt.low::float AS gt_low,
                gt.close::float AS gt_close,
                gt.volume_usd::float AS gt_volume_usd
            FROM onchain_candles_1m oc
            INNER JOIN pool_candles_1m gt
                ON gt.pool_address = oc.pool_address
               AND gt.bucket_start = oc.bucket_start
               AND gt.source = 'live'
            WHERE oc.bucket_start >= $1 AND oc.bucket_start <= $2
              {oc_src_clause}
            ORDER BY oc.bucket_start ASC, oc.pool_address ASC
            """,
            *swap_params,
        )

        # 6. Pair onchain_candles_5m against 5-minute rollup of GeckoTerminal 1m candles (where all 5 mins exist)
        paired_5m = await conn.fetch(
            f"""
            WITH gt_5m AS (
                SELECT
                    pool_address,
                    to_timestamp(floor(extract(epoch FROM bucket_start) / 300) * 300) AS bucket_5m,
                    (ARRAY_AGG(open ORDER BY bucket_start ASC))[1]::float AS gt_open,
                    MAX(high)::float AS gt_high,
                    MIN(low)::float AS gt_low,
                    (ARRAY_AGG(close ORDER BY bucket_start DESC))[1]::float AS gt_close,
                    SUM(volume_usd)::float AS gt_volume_usd,
                    COUNT(*) AS gt_1m_count
                FROM pool_candles_1m
                WHERE source = 'live'
                  AND bucket_start >= $1::timestamptz - INTERVAL '5 minutes'
                  AND bucket_start <= $2::timestamptz + INTERVAL '5 minutes'
                GROUP BY pool_address, 2
                HAVING COUNT(*) = 5
            )
            SELECT
                oc.pool_address,
                oc.bucket_start,
                oc.is_complete,
                oc.open::float AS oc_open,
                oc.high::float AS oc_high,
                oc.low::float AS oc_low,
                oc.close::float AS oc_close,
                oc.volume_quote_usd::float AS oc_volume_usd,
                oc.trade_count AS oc_trade_count,
                gt.gt_open,
                gt.gt_high,
                gt.gt_low,
                gt.gt_close,
                gt.gt_volume_usd
            FROM onchain_candles_5m oc
            INNER JOIN gt_5m gt
                ON gt.pool_address = oc.pool_address
               AND gt.bucket_5m = oc.bucket_start
            WHERE oc.bucket_start >= $1::timestamptz AND oc.bucket_start <= $2::timestamptz
              {oc_src_clause}
            ORDER BY oc.bucket_start ASC, oc.pool_address ASC
            """,
            *swap_params,
        )

    diff_1m = compute_candle_diffs(
        [dict(r) for r in paired_1m],
        price_mismatch_threshold_pct=price_mismatch_threshold_pct,
    )
    diff_5m = compute_candle_diffs(
        [dict(r) for r in paired_5m],
        price_mismatch_threshold_pct=price_mismatch_threshold_pct,
    )

    c1m_total = int(c1m_stats["total_candles"] or 0)
    c1m_inc = int(c1m_stats["incomplete_candles"] or 0)
    c5m_total = int(c5m_stats["total_candles"] or 0)
    c5m_inc = int(c5m_stats["incomplete_candles"] or 0)
    pools_with_trades = int(swap_summary["pools_with_trades"] or 0)

    return {
        "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "window": {
            "since": since.isoformat(timespec="seconds"),
            "until": end_dt.isoformat(timespec="seconds"),
            "source_filter": source_filter,
        },
        "coverage": {
            "tracked_pools_in_window": tracked_pools_total,
            "pools_with_swap_events": pools_with_trades,
            "trade_pool_coverage_pct": (
                round(100.0 * pools_with_trades / tracked_pools_total, 2)
                if tracked_pools_total > 0
                else 0.0
            ),
            "swap_events_total": int(swap_summary["total_events"] or 0),
            "swap_events_by_venue": events_by_venue,
            "slot_range": [swap_summary["first_slot"], swap_summary["last_slot"]],
            "candles_1m": {
                "total": c1m_total,
                "pools": int(c1m_stats["pools_with_candles"] or 0),
                "complete": int(c1m_stats["complete_candles"] or 0),
                "incomplete": c1m_inc,
                "incomplete_pct": round(100.0 * c1m_inc / c1m_total, 2) if c1m_total else 0.0,
            },
            "candles_5m": {
                "total": c5m_total,
                "pools": int(c5m_stats["pools_with_candles"] or 0),
                "complete": int(c5m_stats["complete_candles"] or 0),
                "incomplete": c5m_inc,
                "incomplete_pct": round(100.0 * c5m_inc / c5m_total, 2) if c5m_total else 0.0,
            },
            "closed_candle_revisions": revisions_count,
            "yellowstone_gaps": ys_gaps,
            "stream_checkpoints": checkpoints,
        },
        "diff_vs_geckoterminal_1m": diff_1m,
        "diff_vs_geckoterminal_5m": diff_5m,
    }


def format_human_summary(report: dict[str, Any]) -> str:
    cov = report["coverage"]
    d1 = report["diff_vs_geckoterminal_1m"]
    d5 = report["diff_vs_geckoterminal_5m"]
    lines = [
        "=== On-Chain Candle Validation & Coverage Report ===",
        f"Window            : {report['window']['since']} -> {report['window']['until']} (source={report['window']['source_filter']})",
        f"Tracked pools     : {cov['tracked_pools_in_window']} | pools with swaps: {cov['pools_with_swap_events']} ({cov['trade_pool_coverage_pct']}%)",
        f"Swap events       : {cov['swap_events_total']} | by venue: {cov['swap_events_by_venue']}",
        f"Candles 1m        : {cov['candles_1m']['total']} ({cov['candles_1m']['pools']} pools, incomplete={cov['candles_1m']['incomplete']} / {cov['candles_1m']['incomplete_pct']}%)",
        f"Candles 5m        : {cov['candles_5m']['total']} ({cov['candles_5m']['pools']} pools, incomplete={cov['candles_5m']['incomplete']} / {cov['candles_5m']['incomplete_pct']}%)",
        f"Revisions / Gaps  : revisions={cov['closed_candle_revisions']} | yellowstone_gaps={cov['yellowstone_gaps']}",
        f"Checkpoints       : {cov['stream_checkpoints']}",
        "",
        f"--- 1m Diff vs GeckoTerminal (matched={d1['matched_buckets']} buckets across {d1['matched_pools']} pools, outliers>{d1['price_mismatch_threshold_pct']}%={d1['ohlc_outliers_above_threshold']}) ---",
        f"  close_diff_pct  : {d1['close_diff_pct']}",
        f"  high_diff_pct   : {d1['high_diff_pct']}",
        f"  low_diff_pct    : {d1['low_diff_pct']}",
        f"  volume_diff_pct : {d1['volume_diff_pct']}",
        "",
        f"--- 5m Diff vs GeckoTerminal 5m rollup (matched={d5['matched_buckets']} buckets across {d5['matched_pools']} pools, outliers>{d5['price_mismatch_threshold_pct']}%={d5['ohlc_outliers_above_threshold']}) ---",
        f"  close_diff_pct  : {d5['close_diff_pct']}",
        f"  volume_diff_pct : {d5['volume_diff_pct']}",
    ]
    if d1["top_outliers"]:
        lines.append("\nTop 1m OHLC outliers:")
        for o in d1["top_outliers"][:5]:
            lines.append(
                f"  pool={o['pool_address'][:10]} @ {o['bucket_start']} complete={o['is_complete']} "
                f"oc_close={o['oc_close']:.8g} gt_close={o['gt_close']:.8g} "
                f"max_ohlc_diff={o['max_ohlc_diff_pct']}% vol_diff={o['volume_diff_pct']}%"
            )
    return "\n".join(lines)


async def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--since-minutes", type=int, default=60, help="Lookback window in minutes (default: 60)")
    ap.add_argument(
        "--source",
        choices=["all", "live", "recovered", "derived"],
        default="all",
        help="Filter on-chain swap/candle provenance source (default: all)",
    )
    ap.add_argument(
        "--threshold-pct",
        type=float,
        default=0.5,
        help="OHLC mismatch threshold percentage for outlier counting (default: 0.5)",
    )
    ap.add_argument("--json-out", type=str, default="", help="Optional path to write full JSON report")
    args = ap.parse_args()

    until = datetime.now(timezone.utc)
    since = until - timedelta(minutes=args.since_minutes)

    db_pool = await get_db_pool()
    try:
        report = await generate_validation_report(
            db_pool,
            since=since,
            until=until,
            source_filter=args.source,
            price_mismatch_threshold_pct=args.threshold_pct,
        )
    finally:
        await db_pool.close()

    print(format_human_summary(report))
    if args.json_out:
        out_path = Path(args.json_out)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(json.dumps(report, indent=2) + "\n")
        print(f"\nJSON report written to {out_path}")


if __name__ == "__main__":
    asyncio.run(main())
