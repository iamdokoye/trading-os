"""Phase 5 unit & live-Postgres integration tests for scripts/validate_candles.py."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone

import asyncpg
import pytest

from packages.recorder.config import config
from packages.recorder.db import (
    insert_swap_events,
    record_collector_gap,
    upsert_onchain_candles,
    upsert_pool_candles_1m,
)
from packages.recorder.swap_decoder import PUMPSWAP_PROGRAM_ID
from scripts.validate_candles import compute_candle_diffs, generate_validation_report


def test_compute_candle_diffs_exact_and_outlier_detection() -> None:
    b0 = datetime(2026, 11, 18, 5, 0, 0, tzinfo=timezone.utc)
    b1 = datetime(2026, 11, 18, 5, 1, 0, tzinfo=timezone.utc)
    rows = [
        {
            "pool_address": "Poo1ValA111111111111111111111111111111111111",
            "bucket_start": b0,
            "is_complete": True,
            "oc_open": 1.0,
            "oc_high": 1.1,
            "oc_low": 0.9,
            "oc_close": 1.002,
            "oc_volume_usd": 100.0,
            "oc_trade_count": 5,
            "gt_open": 1.0,
            "gt_high": 1.1,
            "gt_low": 0.9,
            "gt_close": 1.0,
            "gt_volume_usd": 100.0,
        },
        {
            "pool_address": "Poo1ValB111111111111111111111111111111111111",
            "bucket_start": b1,
            "is_complete": False,
            "oc_open": 2.0,
            "oc_high": 2.2,
            "oc_low": 1.9,
            "oc_close": 2.04,  # 2.0% diff -> flagged as outlier (> 0.5%)
            "oc_volume_usd": 55.0,  # 10% diff
            "oc_trade_count": 2,
            "gt_open": 2.0,
            "gt_high": 2.2,
            "gt_low": 1.9,
            "gt_close": 2.0,
            "gt_volume_usd": 50.0,
        },
    ]

    res = compute_candle_diffs(rows, price_mismatch_threshold_pct=0.5)
    assert res["matched_buckets"] == 2
    assert res["matched_pools"] == 2
    assert res["matched_incomplete_buckets"] == 1
    assert res["ohlc_outliers_above_threshold"] == 1
    assert res["close_diff_pct"]["min"] == pytest.approx(0.2)
    assert res["close_diff_pct"]["max"] == pytest.approx(2.0)
    assert res["close_diff_complete_only_pct"]["max"] == pytest.approx(0.2)
    assert res["volume_diff_pct"]["max"] == pytest.approx(10.0)
    assert len(res["top_outliers"]) == 1
    assert res["top_outliers"][0]["pool_address"].startswith("Poo1ValB")


@pytest.mark.asyncio
async def test_generate_validation_report_live_postgres() -> None:
    """End-to-end validation report test against local PostgreSQL with clean teardown."""
    db_pool = await asyncpg.create_pool(dsn=config.database_url, min_size=1, max_size=2)
    test_mint = "TestP5Mnt11111111111111111111111111111111111"
    test_pool = "TestP5Poo11111111111111111111111111111111111"
    test_sig = "test_p5_validation_sig_11111111111111111111"
    base_5m = datetime(2026, 11, 18, 4, 0, 0, tzinfo=timezone.utc)

    try:
        async with db_pool.acquire() as conn:
            await conn.execute(
                """
                INSERT INTO tracked_tokens (
                    mint_address, pool_address, venue, migrated_at, discovered_at,
                    stop_tracking_at, status
                )
                VALUES ($1, $2, 'pumpswap', $3, $3, $4, 'tracking')
                """,
                test_mint,
                test_pool,
                base_5m - timedelta(minutes=10),
                base_5m + timedelta(hours=6),
            )

        # Insert 1 raw swap event
        await insert_swap_events(
            db_pool,
            [
                {
                    "signature": test_sig,
                    "slot": 470800001,
                    "tx_index": 0,
                    "instruction_index": 0,
                    "event_index": 0,
                    "block_time": base_5m + timedelta(seconds=15),
                    "received_at": base_5m + timedelta(seconds=16),
                    "pool_address": test_pool,
                    "program_id": PUMPSWAP_PROGRAM_ID,
                    "base_mint": test_mint,
                    "quote_mint": "So11111111111111111111111111111111111111112",
                    "side": "buy",
                    "base_amount": 1000.0,
                    "quote_amount": 1.0,
                    "price_quote": 0.001,
                    "price_usd": 0.075,
                    "price_usd_source": "sol_price:test",
                    "commitment": "confirmed",
                }
            ],
            source="live",
        )

        # Insert 5 matching 1m candles in BOTH onchain_candles_1m and pool_candles_1m + 1 5m candle
        oc_1m = []
        gt_1m = []
        for m in range(5):
            b = base_5m + timedelta(minutes=m)
            oc_1m.append(
                {
                    "pool_address": test_pool,
                    "bucket_start": b,
                    "open": 0.075,
                    "high": 0.080,
                    "low": 0.070,
                    "close": 0.076,
                    "volume_base": 1000.0,
                    "volume_quote_usd": 75.0,
                    "trade_count": 3,
                    "first_slot": 470800001 + m * 100,
                    "last_slot": 470800050 + m * 100,
                    "source": "live",
                    "recorded_at": b + timedelta(seconds=75),
                    "is_complete": m != 4,  # mark last minute incomplete
                }
            )
            gt_1m.append(
                {
                    "pool_address": test_pool,
                    "mint_address": test_mint,
                    "bucket_start": b,
                    "open": 0.075,
                    "high": 0.080,
                    "low": 0.070,
                    "close": 0.076,
                    "volume_usd": 75.0,
                    "recorded_at": b + timedelta(seconds=80),
                    "source": "live",
                }
            )
        await upsert_onchain_candles(db_pool, "onchain_candles_1m", oc_1m)
        await upsert_pool_candles_1m(db_pool, gt_1m)
        await upsert_onchain_candles(
            db_pool,
            "onchain_candles_5m",
            [
                {
                    "pool_address": test_pool,
                    "bucket_start": base_5m,
                    "open": 0.075,
                    "high": 0.080,
                    "low": 0.070,
                    "close": 0.076,
                    "volume_base": 5000.0,
                    "volume_quote_usd": 375.0,
                    "trade_count": 15,
                    "first_slot": 470800001,
                    "last_slot": 470800450,
                    "source": "live",
                    "recorded_at": base_5m + timedelta(seconds=320),
                    "is_complete": False,
                }
            ],
        )
        await record_collector_gap(
            db_pool,
            source="yellowstone",
            channel_or_sub="slots:470800400-470800420",
            gap_start=base_5m + timedelta(minutes=4),
            gap_end=base_5m + timedelta(minutes=4, seconds=8),
            severity="warning",
        )

        report = await generate_validation_report(
            db_pool,
            since=base_5m,
            until=base_5m + timedelta(minutes=5),
            source_filter="live",
        )
        cov = report["coverage"]
        assert cov["swap_events_total"] == 1
        assert cov["swap_events_by_venue"] == {"pumpswap": 1}
        assert cov["candles_1m"]["total"] == 5
        assert cov["candles_1m"]["incomplete"] == 1
        assert cov["candles_5m"]["total"] == 1
        assert cov["candles_5m"]["incomplete"] == 1
        assert cov["yellowstone_gaps"].get("warning", 0) >= 1

        d1 = report["diff_vs_geckoterminal_1m"]
        assert d1["matched_buckets"] == 5
        assert d1["ohlc_outliers_above_threshold"] == 0
        assert d1["close_diff_pct"]["max"] == pytest.approx(0.0)
        assert d1["volume_diff_pct"]["max"] == pytest.approx(0.0)

        d5 = report["diff_vs_geckoterminal_5m"]
        assert d5["matched_buckets"] == 1
        assert d5["close_diff_pct"]["max"] == pytest.approx(0.0)
        assert d5["volume_diff_pct"]["max"] == pytest.approx(0.0)
    finally:
        async with db_pool.acquire() as conn:
            await conn.execute("DELETE FROM swap_events WHERE signature = $1", test_sig)
            await conn.execute("DELETE FROM onchain_candles_1m WHERE pool_address = $1", test_pool)
            await conn.execute("DELETE FROM onchain_candles_5m WHERE pool_address = $1", test_pool)
            await conn.execute("DELETE FROM pool_candles_1m WHERE pool_address = $1", test_pool)
            await conn.execute("DELETE FROM tracked_tokens WHERE mint_address = $1", test_mint)
            await conn.execute(
                "DELETE FROM collector_gaps WHERE source = 'yellowstone' AND channel_or_sub = 'slots:470800400-470800420'"
            )
        await db_pool.close()
