"""Unit tests for GeckoTerminal token bucket, tier selection, pool resolution, and candle upsert."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
import random
import pytest
import asyncpg

from packages.recorder.config import config
from packages.recorder.db import (
    CANDLE_UPSERT_SQL,
    get_active_pools_with_drawdown,
    is_valid_solana_address,
    register_migration,
)
from packages.recorder.gt_collector import (
    TokenBucket,
    build_due_poll_queue,
    classify_tier,
    compute_backoff_seconds,
    needs_trades_poll,
    parse_retry_after,
    seed_staggered_first_polls,
    select_best_pool_from_payload,
)


# ---------- 1. Token Bucket & Backoff Tests ----------

@pytest.mark.asyncio
async def test_token_bucket_never_exceeds_calls_per_minute():
    """Simulated clock test: default cap=10/min must NEVER exceed 10 in any 60s window."""
    now = [1000.0]
    timestamps: list[float] = []

    async def fake_sleep(dt: float) -> None:
        assert dt > 0
        now[0] += dt

    bucket = TokenBucket(
        burst_capacity=2,
        clock=lambda: now[0],
        sleeper=fake_sleep,
    )
    assert bucket.max_calls_per_min == 10

    for _ in range(32):
        await bucket.acquire()
        timestamps.append(now[0])

    assert bucket.total_acquired == 32

    # Check EVERY rolling 60-second window
    for i, t_start in enumerate(timestamps):
        in_window = [t for t in timestamps if t_start <= t < t_start + 60.0]
        assert len(in_window) <= 10, f"Exceeded 10/min at index {i}: {len(in_window)} calls"


def test_retry_after_and_backoff():
    assert parse_retry_after("12") == 12.0
    # Retry-After: 0 and negative values must be treated as unknown (None)
    assert parse_retry_after("0") is None
    assert parse_retry_after("-5") is None
    assert parse_retry_after(None) is None

    # Past HTTP-date must be treated as unknown (None)
    now_epoch = 1_800_000_000.0
    assert parse_retry_after("Thu, 01 Jan 2026 00:00:00 GMT", now_epoch=now_epoch) is None

    # Future HTTP-date returns positive delta
    http_date = "Thu, 15 Jan 2027 08:00:30 GMT"
    parsed = parse_retry_after(http_date, now_epoch=now_epoch)
    assert parsed is not None and abs(parsed - (datetime(2027, 1, 15, 8, 0, 30, tzinfo=timezone.utc).timestamp() - now_epoch)) < 1.0

    rng = random.Random(7)
    # 429 with Retry-After: 0 (parsed as None) MUST enforce minimum 30s cooldown
    d_zero = compute_backoff_seconds(
        attempt=0,
        base_seconds=5.0,
        retry_after=parse_retry_after("0"),
        min_cooldown_seconds=30.0,
        rng=rng,
    )
    assert d_zero >= 30.0

    # Larger Retry-After (> 30s) must still be respected
    d_large = compute_backoff_seconds(
        attempt=0,
        base_seconds=5.0,
        retry_after=parse_retry_after("45"),
        min_cooldown_seconds=30.0,
        rng=rng,
    )
    assert d_large >= 45.0

    d_exp = compute_backoff_seconds(attempt=3, base_seconds=2.0, max_seconds=60.0, rng=rng)
    assert 16.0 <= d_exp <= 60.0


# ---------- 2. Tier Selection, Staggering & Priority Queue Tests ----------

def test_tier_selection_rules():
    # Fast tier: drawdown in [30%, 70%]
    assert classify_tier(0.30, has_open_position=False) == "fast"
    assert classify_tier(0.52, has_open_position=False) == "fast"
    assert classify_tier(0.70, has_open_position=False) == "fast"

    # Slow tier: outside [30%, 70%] and no open position / trigger
    assert classify_tier(0.29, has_open_position=False) == "slow"
    assert classify_tier(0.71, has_open_position=False) == "slow"
    assert classify_tier(None, has_open_position=False) == "slow"

    # Open position or recent trigger always forces fast tier
    assert classify_tier(0.05, has_open_position=True) == "fast"
    assert classify_tier(0.90, has_open_position=True) == "fast"
    assert classify_tier(None, has_open_position=True) == "fast"
    assert classify_tier(0.10, has_open_position=False, has_recent_trigger=True) == "fast"

    # Trades polled ONLY for open positions or recent triggers (NOT generic fast-tier drawdown)
    assert needs_trades_poll("fast", has_open_position=False, has_recent_trigger=False) is False
    assert needs_trades_poll("fast", has_open_position=True, has_recent_trigger=False) is True
    assert needs_trades_poll("fast", has_open_position=False, has_recent_trigger=True) is True
    assert needs_trades_poll("slow", has_open_position=True, has_recent_trigger=False) is True
    assert needs_trades_poll("slow", has_open_position=False, has_recent_trigger=False) is False


def test_priority_queue_fast_preempts_slow_and_limits_trades():
    pools = [
        {
            "mint_address": "MintSlow111111111111111111111111111111111111",
            "pool_address": "PoolSlow111111111111111111111111111111111111",
            "drawdown": 0.10,
            "has_open_position": False,
            "has_recent_trigger": False,
        },
        {
            "mint_address": "MintFast111111111111111111111111111111111111",
            "pool_address": "PoolFast111111111111111111111111111111111111",
            "drawdown": 0.55,
            "has_open_position": False,
            "has_recent_trigger": False,
        },
        {
            "mint_address": "MintOpen111111111111111111111111111111111111",
            "pool_address": "PoolOpen111111111111111111111111111111111111",
            "drawdown": 0.05,
            "has_open_position": True,
            "has_recent_trigger": False,
        },
        {
            "mint_address": "MintTrig111111111111111111111111111111111111",
            "pool_address": "PoolTrig111111111111111111111111111111111111",
            "drawdown": 0.45,
            "has_open_position": False,
            "has_recent_trigger": True,
        },
    ]

    # Even if slow pool is massively overdue, fast tier must come first
    now = 10_000.0
    last_polled = {
        ("PoolSlow111111111111111111111111111111111111", "candles"): 100.0,
        ("PoolFast111111111111111111111111111111111111", "candles"): 9850.0,
        ("PoolFast111111111111111111111111111111111111", "trades"): 9850.0,
        ("PoolOpen111111111111111111111111111111111111", "candles"): 9800.0,
        ("PoolOpen111111111111111111111111111111111111", "trades"): 9800.0,
        ("PoolTrig111111111111111111111111111111111111", "candles"): 9820.0,
        ("PoolTrig111111111111111111111111111111111111", "trades"): 9820.0,
    }

    queue, counts = build_due_poll_queue(
        pools=pools,
        last_polled=last_polled,
        now=now,
        fast_interval=90.0,
        slow_interval=1200.0,
        trades_interval=120.0,
    )

    assert counts == {"fast": 3, "slow": 1, "open_positions": 1, "recent_triggers": 1}
    # Priority: 3 fast candles (1) -> 2 trades (open + trigger ONLY, NOT PoolFast) (2) -> 1 slow candle (3)
    assert [j.priority for j in queue] == [1, 1, 1, 2, 2, 3]
    trade_pools = {j.pool_address for j in queue if j.kind == "trades"}
    assert trade_pools == {
        "PoolOpen111111111111111111111111111111111111",
        "PoolTrig111111111111111111111111111111111111",
    }
    assert queue[-1].tier == "slow"
    assert queue[-1].kind == "candles"
    assert queue[-1].limit == 45
    assert all(j.limit == 5 for j in queue if j.tier == "fast" and j.kind == "candles")


def test_staggered_first_polls_avoid_startup_burst():
    """On cold start with 10 slow pools + 1 open position, only 1 slow pool + open position are due at t=0."""
    pools = [
        {
            "mint_address": f"MintSlow{i:02d}1111111111111111111111111111111111",
            "pool_address": f"PoolSlow{i:02d}1111111111111111111111111111111111",
            "drawdown": 0.10,
            "has_open_position": False,
            "has_recent_trigger": False,
        }
        for i in range(10)
    ]
    pools.append(
        {
            "mint_address": "MintOpen001111111111111111111111111111111111",
            "pool_address": "PoolOpen001111111111111111111111111111111111",
            "drawdown": 0.10,
            "has_open_position": True,
            "has_recent_trigger": False,
        }
    )

    t0 = 1000.0
    last_polled: dict[tuple[str, str], float] = {}
    seeded = seed_staggered_first_polls(
        pools=pools,
        last_polled=last_polled,
        now=t0,
        fast_interval=90.0,
        slow_interval=1200.0,
        trades_interval=120.0,
    )
    # 10 slow candles + 1 open candle + 1 open trades = 12 seeded entries
    assert seeded == 12

    # At t0: open position (candles + trades) + ONLY the 1st staggered slow pool are due
    q0, _ = build_due_poll_queue(pools, last_polled, t0, 90.0, 1200.0, 120.0)
    slow_due_t0 = [j for j in q0 if j.tier == "slow"]
    open_due_t0 = [j for j in q0 if j.pool_address.startswith("PoolOpen")]
    assert len(slow_due_t0) == 1
    assert len(open_due_t0) == 2

    # Halfway through slow_interval (+600s): ~6 of 10 slow pools are due (evenly spread)
    q_mid, _ = build_due_poll_queue(pools, last_polled, t0 + 600.0, 90.0, 1200.0, 120.0)
    slow_due_mid = [j for j in q_mid if j.tier == "slow"]
    assert len(slow_due_mid) == 6

    # After full slow_interval (+1200s): all 10 slow pools have become due
    q_end, _ = build_due_poll_queue(pools, last_polled, t0 + 1200.0, 90.0, 1200.0, 120.0)
    slow_due_end = [j for j in q_end if j.tier == "slow"]
    assert len(slow_due_end) == 10


# ---------- 3. Pool Address Validation & Resolver Tests ----------

def test_pool_address_validation_and_resolver():
    assert is_valid_solana_address("pump-amm") is False
    assert is_valid_solana_address("raydium-cpmm") is False
    assert is_valid_solana_address("") is False
    assert is_valid_solana_address("EJHur4FVts85xqWskjUAoaUBMAvccEDXUTUpPZe9gUEn") is True

    mint = "VAYMVikuYQpWz5sXCeCsQDeho2QcGqDSNq9rhCspump"
    pools_payload = [
        {
            "attributes": {"address": "BondingCurve11111111111111111111111111111111", "reserve_in_usd": "999999"},
            "relationships": {"dex": {"data": {"id": "pump-fun"}}},
        },
        {
            "attributes": {"address": "LowLiqPumpSwap111111111111111111111111111111", "reserve_in_usd": "12000.5"},
            "relationships": {"dex": {"data": {"id": "pumpswap"}}},
        },
        {
            "attributes": {"address": "EJHur4FVts85xqWskjUAoaUBMAvccEDXUTUpPZe9gUEn", "reserve_in_usd": "55131.37"},
            "relationships": {"dex": {"data": {"id": "pumpswap"}}},
        },
        {
            "attributes": {"address": "RaydiumBig1111111111111111111111111111111111", "reserve_in_usd": "120000"},
            "relationships": {"dex": {"data": {"id": "raydium"}}},
        },
    ]

    # Expected venue 'pump-amm' -> picks highest liquidity pumpswap pool (ignores pump-fun & raydium)
    best = select_best_pool_from_payload(pools_payload, mint, expected_venue="pump-amm")
    assert best is not None
    assert best.pool_address == "EJHur4FVts85xqWskjUAoaUBMAvccEDXUTUpPZe9gUEn"
    assert best.venue == "pumpswap"


@pytest.mark.asyncio
async def test_register_migration_refuses_placeholder():
    with pytest.raises(ValueError, match="Refusing placeholder"):
        await register_migration(
            pool=None,  # type: ignore[arg-type]
            mint="VAYMVikuYQpWz5sXCeCsQDeho2QcGqDSNq9rhCspump",
            pool_address="pump-amm",
            venue="pumpswap",
        )


# ---------- 4. Candle Upsert Immutability & Source Preservation Tests ----------

@pytest.mark.asyncio
async def test_candle_upsert_preserves_live_history():
    """Tests CANDLE_UPSERT_SQL against local Postgres inside a rolled-back transaction."""
    conn = await asyncpg.connect(dsn=config.database_url)
    tx = conn.transaction()
    await tx.start()
    try:
        pool_addr = "TestPool111111111111111111111111111111111111"
        mint_addr = "TestMint111111111111111111111111111111111111"
        bucket = datetime(2026, 11, 17, 19, 0, 0, tzinfo=timezone.utc)

        # 1. Insert an in-progress live candle captured at bucket + 20s
        r1 = await conn.fetchval(
            CANDLE_UPSERT_SQL,
            pool_addr, mint_addr, bucket,
            0.0010, 0.0012, 0.0009, 0.0011, 500.0,
            bucket + timedelta(seconds=20), "live",
        )
        assert r1 == 1

        # 2. Finalize that live candle at bucket + 70s (higher high, lower low, higher volume)
        r2 = await conn.fetchval(
            CANDLE_UPSERT_SQL,
            pool_addr, mint_addr, bucket,
            0.0010, 0.0015, 0.0008, 0.0014, 1200.0,
            bucket + timedelta(seconds=70), "live",
        )
        assert r2 == 1

        row = await conn.fetchrow(
            "SELECT high::float, low::float, close::float, volume_usd::float, source FROM pool_candles_1m WHERE pool_address=$1 AND bucket_start=$2",
            pool_addr, bucket,
        )
        assert row["high"] == pytest.approx(0.0015)
        assert row["low"] == pytest.approx(0.0008)
        assert row["close"] == pytest.approx(0.0014)
        assert row["volume_usd"] == pytest.approx(1200.0)
        assert row["source"] == "live"

        # 3. Backfill MUST NEVER overwrite an existing live candle
        r3 = await conn.fetchval(
            CANDLE_UPSERT_SQL,
            pool_addr, mint_addr, bucket,
            0.9999, 0.9999, 0.9999, 0.9999, 99999.0,
            bucket + timedelta(hours=1), "backfill",
        )
        assert r3 is None
        row_after_bf = await conn.fetchrow(
            "SELECT close::float, source FROM pool_candles_1m WHERE pool_address=$1 AND bucket_start=$2",
            pool_addr, bucket,
        )
        assert row_after_bf["close"] == pytest.approx(0.0014)
        assert row_after_bf["source"] == "live"

        # 4. Separate bucket: backfill first, then live upgrades it to source='live'
        bucket2 = datetime(2026, 11, 17, 19, 1, 0, tzinfo=timezone.utc)
        await conn.fetchval(
            CANDLE_UPSERT_SQL,
            pool_addr, mint_addr, bucket2,
            0.0014, 0.0016, 0.0013, 0.0015, 400.0,
            bucket2 + timedelta(minutes=10), "backfill",
        )
        r4 = await conn.fetchval(
            CANDLE_UPSERT_SQL,
            pool_addr, mint_addr, bucket2,
            0.0014, 0.0017, 0.0013, 0.0016, 450.0,
            bucket2 + timedelta(seconds=68), "live",
        )
        assert r4 == 1
        row2 = await conn.fetchrow(
            "SELECT high::float, source FROM pool_candles_1m WHERE pool_address=$1 AND bucket_start=$2",
            pool_addr, bucket2,
        )
        assert row2["high"] == pytest.approx(0.0017)
        assert row2["source"] == "live"
    finally:
        await tx.rollback()
        await conn.close()


@pytest.mark.asyncio
async def test_active_pools_drawdown_respects_6h_window_and_recent_trigger():
    """Verify get_active_pools_with_drawdown ignores >6h old snapshots and flags recent triggers."""
    pool = await asyncpg.create_pool(dsn=config.database_url, min_size=1, max_size=2)
    mint_addr = "TestDrawdownMnt11111111111111111111111111111"
    pool_addr = "TestDrawdownPoo11111111111111111111111111111"
    now = datetime.now(timezone.utc)
    try:
        async with pool.acquire() as conn:
            await conn.execute(
                """
                INSERT INTO tracked_tokens (
                    mint_address, pool_address, venue, migrated_at, stop_tracking_at, status
                )
                VALUES ($1, $2, 'pumpswap', $3, $4, 'tracking')
                ON CONFLICT (mint_address) DO NOTHING
                """,
                mint_addr,
                pool_addr,
                now - timedelta(hours=1),
                now + timedelta(hours=5),
            )
            # Stale 10h-old high price MUST be excluded by the 6h scan window
            await conn.execute(
                """
                INSERT INTO token_snapshots (
                    mint_address, snapshot_at, pool_address, venue, created_at,
                    price_usd, liquidity_usd, volume_1h_usd
                )
                VALUES
                    ($1, $2, $3, 'pumpswap', $4, 10.0, 20000.0, 5000.0),
                    ($1, $5, $3, 'pumpswap', $4, 2.0, 20000.0, 5000.0),
                    ($1, $6, $3, 'pumpswap', $4, 1.0, 20000.0, 5000.0)
                """,
                mint_addr,
                now - timedelta(hours=10),
                pool_addr,
                now - timedelta(hours=1),
                now - timedelta(hours=2),
                now - timedelta(minutes=5),
            )
            await conn.execute(
                """
                INSERT INTO paper_fills (mint_address, strategy, side, sol_amount, trigger_at)
                VALUES ($1, 'exp-002', 'BUY', 0.1, $2)
                """,
                mint_addr,
                now - timedelta(minutes=5),
            )

        rows = await get_active_pools_with_drawdown(pool, lookback_hours=6, recent_trigger_minutes=30)
        match = [r for r in rows if r["mint_address"] == mint_addr]
        assert len(match) == 1
        row = match[0]
        # Peak must be 2.0 (from -2h), NOT 10.0 (from -10h)
        assert row["peak_price"] == pytest.approx(2.0)
        assert row["last_price"] == pytest.approx(1.0)
        assert row["drawdown"] == pytest.approx(0.5)
        assert row["has_recent_trigger"] is True
        assert row["has_open_position"] is False
    finally:
        async with pool.acquire() as conn:
            await conn.execute("DELETE FROM paper_fills WHERE mint_address = $1", mint_addr)
            await conn.execute("DELETE FROM token_snapshots WHERE mint_address = $1", mint_addr)
            await conn.execute("DELETE FROM tracked_tokens WHERE mint_address = $1", mint_addr)
        await pool.close()
