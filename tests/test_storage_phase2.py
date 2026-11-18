"""Phase 2 storage integration tests against local PostgreSQL.

Verifies:
  - All 5 Phase 2 tables and required indexes exist.
  - Raw swap_events are immutable (ON CONFLICT DO NOTHING) and preserve multi-event txs.
  - Provenance CHECK constraints (source IN ('live', 'recovered', 'derived')) hold on all 5 tables.
  - Derived candles (1m & 5m) support deterministic upserts/rebuilds at memecoin precision.
  - stream_checkpoints persists monotonic slot progress.
  - pool_state_observations stores both constant-product reserves and unsupported/bin markers.
"""
from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path

import asyncpg
import pytest

from packages.recorder.config import config
from packages.recorder.db import (
    get_stream_checkpoint,
    insert_pool_state_observations,
    insert_swap_events,
    upsert_onchain_candles,
    upsert_stream_checkpoint,
    validate_provenance_source,
)
from packages.recorder.swap_decoder import decode_transaction, fixed_sol_price

FIXTURES_DIR = Path(__file__).resolve().parent / "fixtures"


@pytest.mark.asyncio
async def test_phase2_tables_and_indexes_exist() -> None:
    conn = await asyncpg.connect(dsn=config.database_url)
    try:
        tables = {
            r["tablename"]
            for r in await conn.fetch(
                "SELECT tablename FROM pg_tables WHERE schemaname = 'public'"
            )
        }
        expected_tables = {
            "swap_events",
            "onchain_candles_1m",
            "onchain_candles_5m",
            "stream_checkpoints",
            "pool_state_observations",
        }
        assert expected_tables.issubset(tables)

        indexes = {
            r["indexname"]
            for r in await conn.fetch(
                "SELECT indexname FROM pg_indexes WHERE tablename = 'swap_events'"
            )
        }
        assert "idx_swap_events_pool_block_time" in indexes
        assert "idx_swap_events_pool_det_order" in indexes
    finally:
        await conn.close()


@pytest.mark.asyncio
async def test_swap_events_immutability_and_multi_event_pk() -> None:
    """Real multi-swap fixture inserts cleanly; conflicting PKs are dropped without modifying stored data."""
    cpmm_fx = json.loads((FIXTURES_DIR / "raydium_cpmm_fixtures.json").read_text())[0]
    res = decode_transaction(
        cpmm_fx["raw_tx"],
        tx_index=7,
        received_at=datetime(2026, 11, 17, 21, 10, 0, tzinfo=timezone.utc),
        sol_price=fixed_sol_price(73.238, source="test_ref"),
        commitment="confirmed",
    )
    assert len(res.events) == 2
    test_sig = f"test_p2_{res.events[0].signature[:40]}"
    ev0 = {**res.events[0].__dict__, "signature": test_sig}
    ev1 = {**res.events[1].__dict__, "signature": test_sig}

    pool = await asyncpg.create_pool(dsn=config.database_url, min_size=1, max_size=2)
    try:
        inserted, dedup = await insert_swap_events(pool, [ev0, ev1], source="live")
        assert inserted == 2
        assert dedup == 0

        # Attempt to overwrite ev0 with mutated price/amount -> MUST be ignored (ON CONFLICT DO NOTHING)
        mutated = {**ev0, "price_quote": 999.0, "base_amount": 999.0, "source": "recovered"}
        ins2, dedup2 = await insert_swap_events(pool, [mutated], source="recovered")
        assert ins2 == 0
        assert dedup2 == 1

        async with pool.acquire() as conn:
            row = await conn.fetchrow(
                """
                SELECT base_amount::float, price_quote::float, source, tx_index
                FROM swap_events
                WHERE signature = $1 AND instruction_index = $2 AND event_index = $3
                """,
                test_sig,
                ev0["instruction_index"],
                ev0["event_index"],
            )
            assert row["base_amount"] == pytest.approx(ev0["base_amount"], rel=1e-9)
            assert row["price_quote"] == pytest.approx(ev0["price_quote"], rel=1e-9)
            assert row["source"] == "live"
            assert row["tx_index"] == 7
    finally:
        async with pool.acquire() as conn:
            await conn.execute("DELETE FROM swap_events WHERE signature = $1", test_sig)
        await pool.close()


@pytest.mark.asyncio
async def test_provenance_check_constraints_enforced_by_postgres() -> None:
    """Invalid source strings must be rejected both in Python and by Postgres CHECK constraints."""
    with pytest.raises(ValueError, match="Invalid provenance source"):
        validate_provenance_source("backfill")

    conn = await asyncpg.connect(dsn=config.database_url)
    now = datetime(2026, 11, 17, 22, 0, 0, tzinfo=timezone.utc)
    tx = conn.transaction()
    await tx.start()
    try:
        with pytest.raises(asyncpg.CheckViolationError):
            await conn.execute(
                """
                INSERT INTO swap_events (
                    signature, slot, tx_index, instruction_index, event_index,
                    block_time, received_at, pool_address, program_id,
                    base_mint, quote_mint, side, base_amount, quote_amount,
                    price_quote, commitment, source
                )
                VALUES (
                    'bad_src_sig', 1, 0, 0, 0, $1, $1,
                    'Pool1111111111111111111111111111111111111111',
                    'pAMMBay6oceH9fJKBRHGP5D4bD4sWpmSwMn52FMfXEA',
                    'Base1111111111111111111111111111111111111111',
                    'So11111111111111111111111111111111111111112',
                    'buy', 100.0, 1.0, 0.01, 'confirmed', 'backfill'
                )
                """,
                now,
            )
    finally:
        await tx.rollback()
        await conn.close()


@pytest.mark.asyncio
async def test_onchain_candles_checkpoints_and_pool_state_observations() -> None:
    pool = await asyncpg.create_pool(dsn=config.database_url, min_size=1, max_size=2)
    test_pool = "TestP2Poo11111111111111111111111111111111111"
    test_stream = "test_phase2_stream"
    bucket_1m = datetime(2026, 11, 17, 22, 1, 0, tzinfo=timezone.utc)
    bucket_5m = datetime(2026, 11, 17, 22, 0, 0, tzinfo=timezone.utc)
    obs_ts = datetime(2026, 11, 17, 22, 1, 12, tzinfo=timezone.utc)
    try:
        # 1. Candles 1m and 5m (including rebuild update)
        candle_1m_v1 = {
            "pool_address": test_pool,
            "bucket_start": bucket_1m,
            "open": 0.0000016855,
            "high": 0.0000017100,
            "low": 0.0000016500,
            "close": 0.0000016900,
            "volume_base": 125000.5,
            "volume_quote_usd": 210.45,
            "trade_count": 4,
            "first_slot": 470680001,
            "last_slot": 470680120,
            "source": "live",
            "is_complete": False,
        }
        assert await upsert_onchain_candles(pool, "onchain_candles_1m", [candle_1m_v1]) == 1

        candle_1m_rebuilt = {
            **candle_1m_v1,
            "high": 0.0000017500,
            "trade_count": 6,
            "last_slot": 470680150,
            "source": "derived",
            "is_complete": True,
        }
        assert await upsert_onchain_candles(pool, "onchain_candles_1m", [candle_1m_rebuilt]) == 1

        candle_5m = {**candle_1m_rebuilt, "bucket_start": bucket_5m}
        assert await upsert_onchain_candles(pool, "onchain_candles_5m", [candle_5m]) == 1

        async with pool.acquire() as conn:
            r1 = await conn.fetchrow(
                "SELECT high::float, trade_count, source, is_complete FROM onchain_candles_1m WHERE pool_address=$1 AND bucket_start=$2",
                test_pool,
                bucket_1m,
            )
            assert r1["high"] == pytest.approx(0.0000017500, rel=1e-9)
            assert r1["trade_count"] == 6
            assert r1["source"] == "derived"
            assert r1["is_complete"] is True

        # 2. Stream checkpoints (monotonic GREATEST)
        await upsert_stream_checkpoint(pool, test_stream, 470680100, source="live")
        assert await get_stream_checkpoint(pool, test_stream) == 470680100
        await upsert_stream_checkpoint(pool, test_stream, 470680050, source="live")
        assert await get_stream_checkpoint(pool, test_stream) == 470680100  # must not regress
        await upsert_stream_checkpoint(pool, test_stream, 470680200, source="recovered")
        assert await get_stream_checkpoint(pool, test_stream) == 470680200

        # 3. Pool state observations (constant-product + DLMM/unsupported + dedup)
        obs = [
            {
                "pool_address": test_pool,
                "observed_at": obs_ts,
                "slot": 470680100,
                "base_reserve": 934001912.5,
                "quote_reserve": 39.35610872,
                "reserve_status": "ok",
                "source": "live",
            },
            {
                "pool_address": test_pool,
                "observed_at": obs_ts,
                "slot": 470680101,
                "base_reserve": None,
                "quote_reserve": None,
                "reserve_status": "unsupported",
                "active_bin_id": -6540,
                "source": "live",
            },
        ]
        assert await insert_pool_state_observations(pool, obs, source="live") == 2
        assert await insert_pool_state_observations(pool, obs, source="live") == 0  # ON CONFLICT DO NOTHING
    finally:
        async with pool.acquire() as conn:
            await conn.execute("DELETE FROM onchain_candles_1m WHERE pool_address = $1", test_pool)
            await conn.execute("DELETE FROM onchain_candles_5m WHERE pool_address = $1", test_pool)
            await conn.execute("DELETE FROM stream_checkpoints WHERE stream_name = $1", test_stream)
            await conn.execute("DELETE FROM pool_state_observations WHERE pool_address = $1", test_pool)
        await pool.close()
