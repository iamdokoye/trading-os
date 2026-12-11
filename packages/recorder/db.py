"""Database client and repository for Trading OS Recorder."""
from __future__ import annotations

import json
import logging
import math
import re
from datetime import datetime, timezone, timedelta
from pathlib import Path
from typing import Any
import asyncpg
from .config import config

logger = logging.getLogger("recorder.db")

BASE58_ADDR_RE = re.compile(r"^[1-9A-HJ-NP-Za-km-z]{32,44}$")


def is_valid_solana_address(addr: str | None) -> bool:
    """Return True iff addr is a plausible 32-44 char Solana Base58 address."""
    return bool(addr and isinstance(addr, str) and BASE58_ADDR_RE.match(addr))


async def get_db_pool() -> asyncpg.Pool:
    return await asyncpg.create_pool(dsn=config.database_url, min_size=2, max_size=10)


async def ensure_schema(pool: asyncpg.Pool) -> None:
    """Idempotently apply infra/schema.sql under a Postgres advisory lock."""
    schema_path = Path(__file__).resolve().parents[2] / "infra" / "schema.sql"
    if not schema_path.exists():
        logger.warning("Schema file not found at %s; skipping auto-migration.", schema_path)
        return
    ddl = schema_path.read_text(encoding="utf-8")
    async with pool.acquire() as conn:
        await conn.execute("SELECT pg_advisory_lock(73014)")
        try:
            await conn.execute(ddl)
            logger.info("Verified PostgreSQL schema (%s).", schema_path.name)
        finally:
            await conn.execute("SELECT pg_advisory_unlock(73014)")


async def register_migration(
    pool: asyncpg.Pool,
    mint: str,
    pool_address: str,
    venue: str,
    symbol: str | None = None,
    name: str | None = None,
    migrated_at: datetime | None = None,
    initial_liquidity_usd: float | None = None,
    metadata: dict[str, Any] | None = None,
) -> bool:
    """Register a newly migrated token to start tracking its 6h post-migration curve.

    Refuses placeholder pool_address values (e.g. 'pump-amm', 'raydium-cpmm', or mint fallback).
    """
    if not is_valid_solana_address(mint):
        raise ValueError(f"Invalid mint address: {mint!r}")
    if not is_valid_solana_address(pool_address) or pool_address == mint:
        raise ValueError(f"Refusing placeholder or invalid pool_address: {pool_address!r} for mint {mint}")
    if migrated_at is None:
        migrated_at = datetime.now(timezone.utc)
    stop_tracking_at = migrated_at + timedelta(hours=config.tracking_duration_hours)

    query = """
    INSERT INTO tracked_tokens (
        mint_address, pool_address, venue, symbol, name,
        migrated_at, stop_tracking_at, status, initial_liquidity_usd, metadata
    )
    VALUES ($1, $2, $3, $4, $5, $6, $7, 'tracking', $8, $9)
    ON CONFLICT (mint_address) DO NOTHING
    RETURNING mint_address;
    """
    meta_json = json.dumps(metadata or {})
    async with pool.acquire() as conn:
        res = await conn.fetchval(
            query,
            mint,
            pool_address,
            venue,
            symbol,
            name,
            migrated_at,
            stop_tracking_at,
            initial_liquidity_usd,
            meta_json,
        )
        return res is not None


async def get_active_tracked_tokens(pool: asyncpg.Pool) -> list[asyncpg.Record]:
    """Retrieve all tokens currently actively being recorded."""
    query = """
    SELECT mint_address, pool_address, venue, symbol, name, migrated_at, stop_tracking_at
    FROM tracked_tokens
    WHERE status = 'tracking';
    """
    async with pool.acquire() as conn:
        return await conn.fetch(query)


async def insert_token_snapshot(
    pool: asyncpg.Pool,
    mint_address: str,
    snapshot_at: datetime,
    pool_address: str,
    venue: str,
    created_at: datetime,
    liquidity_usd: float,
    volume_1h_usd: float,
    price_usd: float | None = None,
    fdv_usd: float | None = None,
    volume_5m_usd: float | None = None,
    reserve_base: float | None = None,
    reserve_quote: float | None = None,
    buys_5m: int | None = None,
    sells_5m: int | None = None,
    holder_count: int = 0,
    top_10_holder_percent: float = 0.0,
    mint_authority_revoked: bool = True,
    freeze_authority_revoked: bool = True,
    lp_burned_or_locked: bool = True,
    gatekeeper_passed: bool = False,
) -> None:
    """Insert a point-in-time token snapshot (preserves dead/zero tokens and pool reserves)."""
    query = """
    INSERT INTO token_snapshots (
        mint_address, snapshot_at, pool_address, venue, created_at,
        price_usd, liquidity_usd, fdv_usd, volume_1h_usd,
        volume_5m_usd, reserve_base, reserve_quote, buys_5m, sells_5m,
        holder_count, top_10_holder_percent,
        mint_authority_revoked, freeze_authority_revoked,
        lp_burned_or_locked, gatekeeper_passed
    )
    VALUES (
        $1, $2, $3, $4, $5,
        $6, $7, $8, $9,
        $10, $11, $12, $13, $14,
        $15, $16,
        $17, $18,
        $19, $20
    )
    ON CONFLICT (mint_address, snapshot_at) DO NOTHING;
    """
    async with pool.acquire() as conn:
        await conn.execute(
            query,
            mint_address,
            snapshot_at,
            pool_address,
            venue,
            created_at,
            price_usd,
            liquidity_usd,
            fdv_usd,
            volume_1h_usd,
            volume_5m_usd,
            reserve_base,
            reserve_quote,
            buys_5m,
            sells_5m,
            holder_count,
            top_10_holder_percent,
            mint_authority_revoked,
            freeze_authority_revoked,
            lp_burned_or_locked,
            gatekeeper_passed,
        )


async def mark_tracking_completed(pool: asyncpg.Pool, mint_address: str) -> None:
    """Mark a token tracking window as completed."""
    query = "UPDATE tracked_tokens SET status = 'completed' WHERE mint_address = $1;"
    async with pool.acquire() as conn:
        await conn.execute(query, mint_address)


async def record_collector_gap(
    pool: asyncpg.Pool,
    source: str,
    channel_or_sub: str,
    gap_start: datetime,
    gap_end: datetime | None,
    severity: str,
) -> None:
    """Log collector outages to exclude affected research windows per RULES.md Section 3."""
    query = """
    INSERT INTO collector_gaps (source, channel_or_sub, gap_start, gap_end, severity)
    VALUES ($1, $2, $3, $4, $5);
    """
    async with pool.acquire() as conn:
        await conn.execute(query, source, channel_or_sub, gap_start, gap_end, severity)


CANDLE_UPSERT_SQL = """
INSERT INTO pool_candles_1m (
    pool_address, mint_address, bucket_start,
    open, high, low, close, volume_usd, recorded_at, source
)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
ON CONFLICT (pool_address, bucket_start) DO UPDATE
SET
    open = EXCLUDED.open,
    high = GREATEST(pool_candles_1m.high, EXCLUDED.high),
    low = LEAST(pool_candles_1m.low, EXCLUDED.low),
    close = EXCLUDED.close,
    volume_usd = GREATEST(pool_candles_1m.volume_usd, EXCLUDED.volume_usd),
    recorded_at = CASE
        WHEN pool_candles_1m.source = 'backfill' AND EXCLUDED.source = 'live' THEN EXCLUDED.recorded_at
        ELSE LEAST(pool_candles_1m.recorded_at, EXCLUDED.recorded_at)
    END,
    source = CASE
        WHEN pool_candles_1m.source = 'live' THEN 'live'
        ELSE EXCLUDED.source
    END
WHERE
    (pool_candles_1m.source = 'backfill' AND EXCLUDED.source = 'live')
    OR (
        pool_candles_1m.source = 'live'
        AND EXCLUDED.source = 'live'
        AND pool_candles_1m.recorded_at < pool_candles_1m.bucket_start + INTERVAL '65 seconds'
    )
    OR (
        pool_candles_1m.source = 'backfill'
        AND EXCLUDED.source = 'backfill'
        AND EXCLUDED.volume_usd > pool_candles_1m.volume_usd
    )
RETURNING 1;
"""


async def upsert_pool_candles_1m(pool: asyncpg.Pool, candles: list[dict[str, Any]]) -> int:
    """Upsert 1-minute OHLCV candles without overwriting finalized live history."""
    if not candles:
        return 0
    written = 0
    async with pool.acquire() as conn:
        async with conn.transaction():
            for c in candles:
                res = await conn.fetchval(
                    CANDLE_UPSERT_SQL,
                    c["pool_address"],
                    c["mint_address"],
                    c["bucket_start"],
                    c["open"],
                    c["high"],
                    c["low"],
                    c["close"],
                    c["volume_usd"],
                    c["recorded_at"],
                    c.get("source", "live"),
                )
                if res is not None:
                    written += 1
    return written


async def insert_pool_trades(pool: asyncpg.Pool, trades: list[dict[str, Any]]) -> int:
    """Insert immutable pool trades (ON CONFLICT DO NOTHING)."""
    if not trades:
        return 0
    query = """
    INSERT INTO pool_trades (
        pool_address, tx_signature, block_timestamp, side,
        price_usd, volume_usd, recorded_at, source
    )
    VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
    ON CONFLICT (pool_address, tx_signature) DO NOTHING
    RETURNING 1;
    """
    inserted = 0
    async with pool.acquire() as conn:
        async with conn.transaction():
            for t in trades:
                res = await conn.fetchval(
                    query,
                    t["pool_address"],
                    t["tx_signature"],
                    t["block_timestamp"],
                    t["side"],
                    t["price_usd"],
                    t["volume_usd"],
                    t["recorded_at"],
                    t.get("source", "live"),
                )
                if res is not None:
                    inserted += 1
    return inserted


async def mark_unresolved_placeholders(pool: asyncpg.Pool) -> int:
    """Mark placeholder pool_address rows (e.g. 'pump-amm') as status='unresolved' without deleting them."""
    query = """
    UPDATE tracked_tokens
    SET
        status = 'unresolved',
        metadata = COALESCE(metadata, '{}'::jsonb) || '{"pool_resolution": "unresolved"}'::jsonb
    WHERE (
        length(pool_address) < 32
        OR pool_address !~ '^[1-9A-HJ-NP-Za-km-z]{32,44}$'
        OR pool_address = mint_address
    )
      AND status <> 'unresolved';
    """
    async with pool.acquire() as conn:
        res = await conn.execute(query)
        return int(res.split()[-1])


async def get_active_pools_with_drawdown(
    pool: asyncpg.Pool,
    lookback_hours: int = 6,
    recent_trigger_minutes: int = 30,
) -> list[dict[str, Any]]:
    """Return active tracked pools (excluding placeholders) with 6h drawdown, open-position, and recent-trigger flags."""
    query = """
    WITH active_pools AS (
        SELECT
            mint_address,
            pool_address,
            venue,
            migrated_at,
            stop_tracking_at
        FROM tracked_tokens
        WHERE status = 'tracking'
          AND length(pool_address) BETWEEN 32 AND 44
          AND pool_address ~ '^[1-9A-HJ-NP-Za-km-z]{32,44}$'
          AND pool_address <> mint_address
    ),
    snap_stats AS (
        SELECT
            ts.mint_address,
            MAX(ts.price_usd)::float AS snap_peak,
            (ARRAY_AGG(ts.price_usd ORDER BY ts.snapshot_at DESC))[1]::float AS snap_last,
            MAX(ts.snapshot_at) AS snap_last_at
        FROM token_snapshots ts
        INNER JOIN active_pools ap ON ap.mint_address = ts.mint_address
        WHERE ts.price_usd > 0
          AND ts.snapshot_at >= NOW() - make_interval(hours => $1)
        GROUP BY ts.mint_address
    ),
    candle_stats AS (
        SELECT
            pc.pool_address,
            MAX(pc.high)::float AS candle_peak,
            (ARRAY_AGG(pc.close ORDER BY pc.bucket_start DESC))[1]::float AS candle_last,
            MAX(pc.bucket_start) AS candle_last_at
        FROM pool_candles_1m pc
        INNER JOIN active_pools ap ON ap.pool_address = pc.pool_address
        WHERE pc.high > 0
          AND pc.bucket_start >= NOW() - make_interval(hours => $1)
        GROUP BY pc.pool_address
    ),
    open_pos AS (
        SELECT DISTINCT mint_address
        FROM positions
        WHERE status = 'open'
    ),
    recent_triggers AS (
        SELECT DISTINCT mint_address
        FROM (
            SELECT mint_address
            FROM paper_fills
            WHERE trigger_at >= NOW() - make_interval(mins => $2)
            UNION
            SELECT mint_address
            FROM positions
            WHERE opened_at >= NOW() - make_interval(mins => $2)
        ) t
    )
    SELECT
        ap.mint_address,
        ap.pool_address,
        ap.venue,
        ap.migrated_at,
        ap.stop_tracking_at,
        ss.snap_peak,
        ss.snap_last,
        ss.snap_last_at,
        cs.candle_peak,
        cs.candle_last,
        cs.candle_last_at,
        (op.mint_address IS NOT NULL) AS has_open_position,
        (rt.mint_address IS NOT NULL) AS has_recent_trigger
    FROM active_pools ap
    LEFT JOIN snap_stats ss ON ss.mint_address = ap.mint_address
    LEFT JOIN candle_stats cs ON cs.pool_address = ap.pool_address
    LEFT JOIN open_pos op ON op.mint_address = ap.mint_address
    LEFT JOIN recent_triggers rt ON rt.mint_address = ap.mint_address;
    """
    async with pool.acquire() as conn:
        rows = await conn.fetch(query, int(lookback_hours), int(recent_trigger_minutes))

    results: list[dict[str, Any]] = []
    for r in rows:
        peaks = [p for p in (r["snap_peak"], r["candle_peak"]) if p and p > 0]
        peak = max(peaks) if peaks else 0.0

        # Pick the fresher close between token_snapshots and pool_candles_1m
        snap_t = r["snap_last_at"]
        candle_t = r["candle_last_at"]
        if candle_t and (not snap_t or candle_t >= snap_t):
            last_price = float(r["candle_last"] or 0.0)
        else:
            last_price = float(r["snap_last"] or 0.0)

        drawdown = ((peak - last_price) / peak) if (peak > 0 and last_price > 0) else None

        results.append({
            "mint_address": r["mint_address"],
            "pool_address": r["pool_address"],
            "venue": r["venue"],
            "migrated_at": r["migrated_at"],
            "stop_tracking_at": r["stop_tracking_at"],
            "peak_price": peak,
            "last_price": last_price,
            "drawdown": drawdown,
            "has_open_position": bool(r["has_open_position"]),
            "has_recent_trigger": bool(r["has_recent_trigger"]),
        })
    return results


# ============================================================================
# Phase 2 Storage Helpers: swap_events, onchain_candles_1m/5m,
# stream_checkpoints, and pool_state_observations
# ============================================================================

VALID_PROVENANCE_SOURCES = frozenset({"live", "recovered", "derived"})
ONCHAIN_CANDLE_TABLES = frozenset({"onchain_candles_1m", "onchain_candles_5m"})


def validate_provenance_source(source: str) -> str:
    """Validate PROTOCOL.md §2 provenance tag ('live', 'recovered', 'derived')."""
    if source not in VALID_PROVENANCE_SOURCES:
        raise ValueError(
            f"Invalid provenance source {source!r}; expected one of {sorted(VALID_PROVENANCE_SOURCES)}"
        )
    return source


SWAP_EVENT_INSERT_SQL = """
INSERT INTO swap_events (
    signature, slot, tx_index, instruction_index, event_index,
    block_time, received_at, pool_address, program_id,
    base_mint, quote_mint, side,
    base_amount, quote_amount, price_quote, price_usd, price_usd_source,
    commitment, source
)
VALUES (
    $1, $2, $3, $4, $5,
    $6, $7, $8, $9,
    $10, $11, $12,
    $13, $14, $15, $16, $17,
    $18, $19
)
ON CONFLICT (signature, instruction_index, event_index) DO NOTHING
RETURNING 1;
"""


def _field(obj: Any, name: str, default: Any = None) -> Any:
    if isinstance(obj, dict):
        return obj.get(name, default)
    return getattr(obj, name, default)


async def insert_swap_events(
    pool: asyncpg.Pool,
    events: list[Any],
    source: str = "live",
) -> tuple[int, int]:
    """Insert immutable swap_events (ON CONFLICT DO NOTHING).

    Accepts :class:`SwapEvent` instances or dicts. Returns ``(inserted, dedup_hits)``.
    """
    validate_provenance_source(source)
    if not events:
        return 0, 0
    inserted = 0
    dedup_hits = 0
    async with pool.acquire() as conn:
        async with conn.transaction():
            for ev in events:
                ev_source = validate_provenance_source(_field(ev, "source", source) or source)
                res = await conn.fetchval(
                    SWAP_EVENT_INSERT_SQL,
                    _field(ev, "signature"),
                    int(_field(ev, "slot")),
                    int(_field(ev, "tx_index")),
                    int(_field(ev, "instruction_index")),
                    int(_field(ev, "event_index")),
                    _field(ev, "block_time"),
                    _field(ev, "received_at") or datetime.now(timezone.utc),
                    _field(ev, "pool_address"),
                    _field(ev, "program_id"),
                    _field(ev, "base_mint"),
                    _field(ev, "quote_mint"),
                    _field(ev, "side"),
                    float(_field(ev, "base_amount")),
                    float(_field(ev, "quote_amount")),
                    float(_field(ev, "price_quote")),
                    (
                        float(_field(ev, "price_usd"))
                        if _field(ev, "price_usd") is not None
                        else None
                    ),
                    _field(ev, "price_usd_source", "unavailable") or "unavailable",
                    _field(ev, "commitment", "confirmed"),
                    ev_source,
                )
                if res is not None:
                    inserted += 1
                else:
                    dedup_hits += 1
    return inserted, dedup_hits


async def upsert_onchain_candles(
    pool: asyncpg.Pool,
    table_name: str,
    candles: list[dict[str, Any]],
) -> int:
    """Upsert derived on-chain candles into ``onchain_candles_1m`` or ``onchain_candles_5m``."""
    if table_name not in ONCHAIN_CANDLE_TABLES:
        raise ValueError(f"Unsupported candle table: {table_name!r}")
    if not candles:
        return 0
    query = f"""
    INSERT INTO {table_name} (
        pool_address, bucket_start,
        open, high, low, close,
        volume_base, volume_quote_usd, trade_count,
        first_slot, last_slot, source, recorded_at, is_complete
    )
    VALUES (
        $1, $2,
        $3, $4, $5, $6,
        $7, $8, $9,
        $10, $11, $12, $13, $14
    )
    ON CONFLICT (pool_address, bucket_start) DO UPDATE
    SET
        open = EXCLUDED.open,
        high = EXCLUDED.high,
        low = EXCLUDED.low,
        close = EXCLUDED.close,
        volume_base = EXCLUDED.volume_base,
        volume_quote_usd = EXCLUDED.volume_quote_usd,
        trade_count = EXCLUDED.trade_count,
        first_slot = EXCLUDED.first_slot,
        last_slot = EXCLUDED.last_slot,
        source = EXCLUDED.source,
        recorded_at = EXCLUDED.recorded_at,
        is_complete = EXCLUDED.is_complete
    RETURNING 1;
    """
    written = 0
    async with pool.acquire() as conn:
        async with conn.transaction():
            for c in candles:
                src = validate_provenance_source(c.get("source", "derived"))
                res = await conn.fetchval(
                    query,
                    c["pool_address"],
                    c["bucket_start"],
                    float(c["open"]),
                    float(c["high"]),
                    float(c["low"]),
                    float(c["close"]),
                    float(c.get("volume_base", 0.0)),
                    float(c.get("volume_quote_usd", 0.0)),
                    int(c.get("trade_count", 0)),
                    int(c["first_slot"]),
                    int(c["last_slot"]),
                    src,
                    c.get("recorded_at") or datetime.now(timezone.utc),
                    bool(c.get("is_complete", True)),
                )
                if res is not None:
                    written += 1
    return written


async def upsert_stream_checkpoint(
    pool: asyncpg.Pool,
    stream_name: str,
    last_slot: int,
    source: str = "live",
) -> None:
    """Persist the latest processed slot checkpoint for a named ingestion stream."""
    validate_provenance_source(source)
    query = """
    INSERT INTO stream_checkpoints (stream_name, last_slot, updated_at, source)
    VALUES ($1, $2, NOW(), $3)
    ON CONFLICT (stream_name) DO UPDATE
    SET
        last_slot = GREATEST(stream_checkpoints.last_slot, EXCLUDED.last_slot),
        updated_at = NOW(),
        source = EXCLUDED.source;
    """
    async with pool.acquire() as conn:
        await conn.execute(query, stream_name, int(last_slot), source)


async def get_stream_checkpoint(pool: asyncpg.Pool, stream_name: str) -> int | None:
    """Return the persisted last_slot for stream_name, or None if not yet recorded."""
    query = "SELECT last_slot FROM stream_checkpoints WHERE stream_name = $1;"
    async with pool.acquire() as conn:
        val = await conn.fetchval(query, stream_name)
        return int(val) if val is not None else None


async def insert_pool_state_observations(
    pool: asyncpg.Pool,
    observations: list[dict[str, Any]],
    source: str = "live",
) -> int:
    """Insert immutable pool reserve/state observations (ON CONFLICT DO NOTHING)."""
    validate_provenance_source(source)
    if not observations:
        return 0
    query = """
    INSERT INTO pool_state_observations (
        pool_address, observed_at, slot,
        base_reserve, quote_reserve, reserve_status, active_bin_id, source
    )
    VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
    ON CONFLICT (pool_address, observed_at, slot) DO NOTHING
    RETURNING 1;
    """
    inserted = 0
    async with pool.acquire() as conn:
        async with conn.transaction():
            for obs in observations:
                obs_src = validate_provenance_source(obs.get("source", source))
                res = await conn.fetchval(
                    query,
                    obs["pool_address"],
                    obs.get("observed_at") or datetime.now(timezone.utc),
                    int(obs["slot"]),
                    (
                        float(obs["base_reserve"])
                        if obs.get("base_reserve") is not None
                        else None
                    ),
                    (
                        float(obs["quote_reserve"])
                        if obs.get("quote_reserve") is not None
                        else None
                    ),
                    obs.get("reserve_status", "ok"),
                    obs.get("active_bin_id"),
                    obs_src,
                )
                if res is not None:
                    inserted += 1
    return inserted


async def fetch_active_tracked_pool_addresses(pool: asyncpg.Pool) -> set[str]:
    """Return valid Solana pool_addresses currently tracked (never deletes inactive/dead pools)."""
    query = """
    SELECT DISTINCT pool_address
    FROM tracked_tokens
    WHERE status = 'tracking'
      AND length(pool_address) BETWEEN 32 AND 44
      AND pool_address ~ '^[1-9A-HJ-NP-Za-km-z]{32,44}$'
      AND pool_address <> mint_address;
    """
    async with pool.acquire() as conn:
        rows = await conn.fetch(query)
        return {str(r["pool_address"]) for r in rows}


_CANDLE_NUMERIC_SCALES: dict[str, int] = {
    "open": 14,
    "high": 14,
    "low": 14,
    "close": 14,
    "volume_base": 10,
    "volume_quote_usd": 4,
}


def _candle_values_equal(existing: asyncpg.Record, new: dict[str, Any]) -> bool:
    for col, scale in _CANDLE_NUMERIC_SCALES.items():
        if round(float(existing[col]), scale) != round(float(new[col]), scale):
            return False
    for col in ("trade_count", "first_slot", "last_slot"):
        if int(existing[col]) != int(new[col]):
            return False
    if bool(existing["is_complete"]) != bool(new.get("is_complete", True)):
        return False
    return True


def _serialize_candle_audit(row: Any) -> dict[str, Any]:
    return {
        "open": float(row["open"]),
        "high": float(row["high"]),
        "low": float(row["low"]),
        "close": float(row["close"]),
        "volume_base": float(row["volume_base"]),
        "volume_quote_usd": float(row["volume_quote_usd"]),
        "trade_count": int(row["trade_count"]),
        "first_slot": int(row["first_slot"]),
        "last_slot": int(row["last_slot"]),
        "source": str(row["source"]),
        "is_complete": bool(row["is_complete"]),
    }


async def finalize_and_upsert_onchain_candle(
    pool: asyncpg.Pool,
    table_name: str,
    candle: dict[str, Any],
    reason: str = "finalize",
) -> str:
    """Write a closed candle idempotently; record an audit row if an already-written candle changes.

    Returns ``'inserted'``, ``'unchanged'``, or ``'revised'``.
    """
    if table_name not in ONCHAIN_CANDLE_TABLES:
        raise ValueError(f"Unsupported candle table: {table_name!r}")
    src = validate_provenance_source(candle.get("source", "live"))
    rec_at = candle.get("recorded_at") or datetime.now(timezone.utc)
    normalized = {
        "pool_address": candle["pool_address"],
        "bucket_start": candle["bucket_start"],
        "open": float(candle["open"]),
        "high": float(candle["high"]),
        "low": float(candle["low"]),
        "close": float(candle["close"]),
        "volume_base": float(candle.get("volume_base", 0.0)),
        "volume_quote_usd": float(candle.get("volume_quote_usd", 0.0)),
        "trade_count": int(candle.get("trade_count", 0)),
        "first_slot": int(candle["first_slot"]),
        "last_slot": int(candle["last_slot"]),
        "source": src,
        "recorded_at": rec_at,
        "is_complete": bool(candle.get("is_complete", True)),
    }

    async with pool.acquire() as conn:
        async with conn.transaction():
            existing = await conn.fetchrow(
                f"""
                SELECT open, high, low, close, volume_base, volume_quote_usd,
                       trade_count, first_slot, last_slot, source, is_complete
                FROM {table_name}
                WHERE pool_address = $1 AND bucket_start = $2
                FOR UPDATE
                """,
                normalized["pool_address"],
                normalized["bucket_start"],
            )
            if existing is None:
                await conn.execute(
                    f"""
                    INSERT INTO {table_name} (
                        pool_address, bucket_start,
                        open, high, low, close,
                        volume_base, volume_quote_usd, trade_count,
                        first_slot, last_slot, source, recorded_at, is_complete
                    )
                    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)
                    """,
                    normalized["pool_address"],
                    normalized["bucket_start"],
                    normalized["open"],
                    normalized["high"],
                    normalized["low"],
                    normalized["close"],
                    normalized["volume_base"],
                    normalized["volume_quote_usd"],
                    normalized["trade_count"],
                    normalized["first_slot"],
                    normalized["last_slot"],
                    normalized["source"],
                    normalized["recorded_at"],
                    normalized["is_complete"],
                )
                return "inserted"

            if _candle_values_equal(existing, normalized):
                return "unchanged"

            prev_audit = _serialize_candle_audit(existing)
            new_audit = _serialize_candle_audit(normalized)
            await conn.execute(
                """
                INSERT INTO onchain_candle_revisions (
                    table_name, pool_address, bucket_start,
                    previous_values, new_values, reason
                )
                VALUES ($1, $2, $3, $4::jsonb, $5::jsonb, $6)
                """,
                table_name,
                normalized["pool_address"],
                normalized["bucket_start"],
                json.dumps(prev_audit),
                json.dumps(new_audit),
                reason,
            )
            logger.warning(
                "Closed candle revised (%s %s @ %s, reason=%s): prev=%s -> new=%s",
                table_name,
                normalized["pool_address"][:8],
                normalized["bucket_start"].isoformat(),
                reason,
                prev_audit,
                new_audit,
            )
            await conn.execute(
                f"""
                UPDATE {table_name}
                SET
                    open = $3,
                    high = $4,
                    low = $5,
                    close = $6,
                    volume_base = $7,
                    volume_quote_usd = $8,
                    trade_count = $9,
                    first_slot = $10,
                    last_slot = $11,
                    source = $12,
                    recorded_at = $13,
                    is_complete = $14
                WHERE pool_address = $1 AND bucket_start = $2
                """,
                normalized["pool_address"],
                normalized["bucket_start"],
                normalized["open"],
                normalized["high"],
                normalized["low"],
                normalized["close"],
                normalized["volume_base"],
                normalized["volume_quote_usd"],
                normalized["trade_count"],
                normalized["first_slot"],
                normalized["last_slot"],
                normalized["source"],
                normalized["recorded_at"],
                normalized["is_complete"],
            )
            return "revised"


async def mark_candles_incomplete_for_gap(
    pool: asyncpg.Pool,
    gap_start: datetime,
    gap_end: datetime,
    reason: str = "yellowstone_slot_gap",
) -> int:
    """Mark any existing 1m/5m candles overlapping [gap_start, gap_end] as is_complete=FALSE and audit each revision."""
    marked = 0
    for table_name, bucket_secs in (("onchain_candles_1m", 60), ("onchain_candles_5m", 300)):
        async with pool.acquire() as conn:
            async with conn.transaction():
                rows = await conn.fetch(
                    f"""
                    SELECT pool_address, bucket_start, open, high, low, close,
                           volume_base, volume_quote_usd, trade_count,
                           first_slot, last_slot, source, is_complete
                    FROM {table_name}
                    WHERE is_complete = TRUE
                      AND bucket_start <= $2
                      AND bucket_start + make_interval(secs => $3) > $1
                    FOR UPDATE
                    """,
                    gap_start,
                    gap_end,
                    float(bucket_secs),
                )
                for r in rows:
                    prev_audit = _serialize_candle_audit(r)
                    new_audit = {**prev_audit, "is_complete": False}
                    await conn.execute(
                        """
                        INSERT INTO onchain_candle_revisions (
                            table_name, pool_address, bucket_start,
                            previous_values, new_values, reason
                        )
                        VALUES ($1, $2, $3, $4::jsonb, $5::jsonb, $6)
                        """,
                        table_name,
                        r["pool_address"],
                        r["bucket_start"],
                        json.dumps(prev_audit),
                        json.dumps(new_audit),
                        reason,
                    )
                    await conn.execute(
                        f"UPDATE {table_name} SET is_complete = FALSE WHERE pool_address = $1 AND bucket_start = $2",
                        r["pool_address"],
                        r["bucket_start"],
                    )
                    marked += 1
    return marked


async def fetch_swap_events_for_rebuild(
    pool: asyncpg.Pool,
    *,
    pool_address: str | None = None,
    since: datetime | None = None,
    until: datetime | None = None,
) -> list[dict[str, Any]]:
    """Fetch swap_events in strict deterministic order for candle building / rebuilds."""
    clauses = ["block_time IS NOT NULL"]
    params: list[Any] = []
    if pool_address is not None:
        params.append(pool_address)
        clauses.append(f"pool_address = ${len(params)}")
    if since is not None:
        params.append(since)
        clauses.append(f"block_time >= ${len(params)}")
    if until is not None:
        params.append(until)
        clauses.append(f"block_time < ${len(params)}")

    where_sql = " AND ".join(clauses)
    query = f"""
    SELECT
        signature, slot, tx_index, instruction_index, event_index,
        block_time, received_at, pool_address, program_id,
        base_mint, quote_mint, side,
        base_amount::float AS base_amount,
        quote_amount::float AS quote_amount,
        price_quote::float AS price_quote,
        price_usd::float AS price_usd,
        price_usd_source, commitment, source
    FROM swap_events
    WHERE {where_sql}
    ORDER BY slot ASC, tx_index ASC, instruction_index ASC, event_index ASC, signature ASC;
    """
    async with pool.acquire() as conn:
        rows = await conn.fetch(query, *params)
        return [dict(r) for r in rows]


async def fetch_yellowstone_gap_windows(
    pool: asyncpg.Pool,
    *,
    since: datetime | None = None,
    until: datetime | None = None,
) -> list[tuple[datetime, datetime]]:
    """Return recorded Yellowstone gap windows (gap_start, gap_end) for completeness checks."""
    clauses = ["source = 'yellowstone'"]
    params: list[Any] = []
    if since is not None:
        params.append(since)
        clauses.append(f"COALESCE(gap_end, NOW()) >= ${len(params)}")
    if until is not None:
        params.append(until)
        clauses.append(f"gap_start <= ${len(params)}")
    where_sql = " AND ".join(clauses)
    query = f"""
    SELECT gap_start, COALESCE(gap_end, NOW()) AS gap_end
    FROM collector_gaps
    WHERE {where_sql}
    ORDER BY gap_start ASC;
    """
    async with pool.acquire() as conn:
        rows = await conn.fetch(query, *params)
        return [(r["gap_start"], r["gap_end"]) for r in rows]


async def get_latest_pool_state_observation(
    pool: asyncpg.Pool,
    pool_address: str,
    at_time: datetime,
) -> dict[str, Any] | None:
    """Return the latest point-in-time pool_state_observations row at or before ``at_time``.

    Strictly excludes future observations (``observed_at > at_time``) per PROTOCOL.md §2.
    """
    query = """
    SELECT
        obs.pool_address,
        obs.observed_at,
        obs.slot,
        obs.base_reserve::float AS base_reserve,
        obs.quote_reserve::float AS quote_reserve,
        obs.reserve_status,
        obs.active_bin_id,
        obs.source,
        tt.venue
    FROM pool_state_observations obs
    LEFT JOIN LATERAL (
        SELECT venue FROM tracked_tokens WHERE pool_address = obs.pool_address LIMIT 1
    ) tt ON TRUE
    WHERE obs.pool_address = $1
      AND obs.observed_at <= $2
    ORDER BY obs.observed_at DESC, obs.slot DESC
    LIMIT 1;
    """
    async with pool.acquire() as conn:
        row = await conn.fetchrow(query, pool_address, at_time)
        return dict(row) if row is not None else None
