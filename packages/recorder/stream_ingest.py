"""Yellowstone gRPC live swap ingestion and deterministic 1m/5m candle engine (Phase 3).

Started from :mod:`packages.recorder.run` behind ``YELLOWSTONE_INGEST_ENABLED``
(default ``false``). Consumes executed swaps for tracked pools, persists
immutable ``swap_events`` and monotonic ``stream_checkpoints``, detects slot
discontinuities into ``collector_gaps`` (marking overlapping candles
``is_complete = false``), and finalizes deterministic 1m/5m candles from raw
``swap_events`` after a configurable delay.
"""
from __future__ import annotations

import asyncio
import json
import logging
import random
import time
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Sequence

import asyncpg
import httpx

from .config import config
from .db import (
    fetch_active_tracked_pool_addresses,
    fetch_swap_events_for_rebuild,
    fetch_yellowstone_gap_windows,
    finalize_and_upsert_onchain_candle,
    get_stream_checkpoint,
    insert_pool_state_observations,
    insert_swap_events,
    is_valid_solana_address,
    mark_candles_incomplete_for_gap,
    record_collector_gap,
    upsert_stream_checkpoint,
    validate_provenance_source,
)
from .reserves import extract_reserve_observations
from .swap_decoder import (
    METEORA_DLMM_PROGRAM_ID,
    PUMPSWAP_PROGRAM_ID,
    RAYDIUM_CPMM_PROGRAM_ID,
    SUPPORTED_PROGRAMS,
    USDC_MINT,
    USDT_MINT,
    WSOL_MINT,
    SolPriceQuote,
    SwapEvent,
    _pb_fields,
    decode_transaction,
    yellowstone_tx_to_dict,
)

logger = logging.getLogger("recorder.stream_ingest")

COMMITMENT_TO_PROTO: dict[str, int] = {
    "processed": 0,
    "confirmed": 1,
    "finalized": 2,
}

MAX_KEYS_PER_TX_FILTER = 200
MAX_TX_FILTERS_PER_REQUEST = 20
SUPPORTED_PROGRAM_LIST = (
    PUMPSWAP_PROGRAM_ID,
    RAYDIUM_CPMM_PROGRAM_ID,
    METEORA_DLMM_PROGRAM_ID,
)


# ---------------------------------------------------------------------------
# Minimal Protobuf Wire Helpers (zero generated stub dependency)
# ---------------------------------------------------------------------------


def _pb_varint(n: int) -> bytes:
    out = bytearray()
    while True:
        b = n & 0x7F
        n >>= 7
        out.append(b | (0x80 if n else 0))
        if not n:
            return bytes(out)


def _pb_ld(field_num: int, payload: bytes) -> bytes:
    return _pb_varint((field_num << 3) | 2) + _pb_varint(len(payload)) + payload


def _pb_varint_field(field_num: int, val: int) -> bytes:
    return _pb_varint((field_num << 3) | 0) + _pb_varint(val)


def build_subscribe_request(
    addresses: Sequence[str],
    *,
    commitment: str = "confirmed",
    include_blocks_meta: bool = True,
    from_slot: int | None = None,
    max_keys_per_filter: int = MAX_KEYS_PER_TX_FILTER,
) -> bytes:
    """Build Yellowstone ``SubscribeRequest`` protobuf bytes.

    Chunks ``addresses`` across multiple named transaction filters of up to
    ``max_keys_per_filter`` keys each (compatible with Chainstack's 20x200
    limit as well as larger single-filter providers), excluding vote and failed
    transactions. ``from_slot`` is only attached when ``commitment == 'processed'``
    (Yellowstone rejects ``from_slot`` on confirmed/finalized streams).
    """
    if commitment not in COMMITMENT_TO_PROTO:
        raise ValueError(f"Unsupported commitment {commitment!r}; expected processed/confirmed/finalized")
    unique_addrs = sorted({a for a in addresses if a})
    req = b""
    if unique_addrs:
        for chunk_idx in range(0, len(unique_addrs), max_keys_per_filter):
            chunk = unique_addrs[chunk_idx : chunk_idx + max_keys_per_filter]
            filter_num = chunk_idx // max_keys_per_filter
            if filter_num >= MAX_TX_FILTERS_PER_REQUEST:
                logger.warning(
                    "Truncating subscription filter list at %d addresses (%d filter cap)",
                    MAX_TX_FILTERS_PER_REQUEST * max_keys_per_filter,
                    MAX_TX_FILTERS_PER_REQUEST,
                )
                break
            tx_filter = bytes([0x08, 0x00, 0x10, 0x00])  # vote=false, failed=false
            for addr in chunk:
                tx_filter += _pb_ld(3, addr.encode("ascii"))
            req += _pb_ld(3, _pb_ld(1, f"tx{filter_num}".encode("ascii")) + _pb_ld(2, tx_filter))
    if include_blocks_meta:
        req += _pb_ld(5, _pb_ld(1, b"bmeta") + _pb_ld(2, b""))
    req += _pb_varint_field(6, COMMITMENT_TO_PROTO[commitment])
    if from_slot is not None and commitment == "processed":
        req += _pb_varint_field(11, int(from_slot))
    return req


def build_ping_request(ping_id: int) -> bytes:
    """Build Yellowstone ``SubscribeRequestPing`` keepalive frame."""
    return _pb_ld(9, _pb_varint_field(1, int(ping_id)))


def parse_block_meta_update(bmeta_bytes: bytes) -> tuple[int, int | None, datetime | None]:
    """Parse ``SubscribeUpdateBlockMeta`` into ``(slot, parent_slot, block_time_utc)``."""
    slot = 0
    parent_slot: int | None = None
    block_time: datetime | None = None
    for f, w, v in _pb_fields(bmeta_bytes):
        if f == 1 and w == 0:
            slot = int(v)
        elif f == 6 and w == 0:
            parent_slot = int(v)
        elif f == 4 and w == 2 and isinstance(v, bytes):
            for bf, bw, bv in _pb_fields(v):
                if bf == 1 and bw == 0 and int(bv) > 0:
                    block_time = datetime.fromtimestamp(int(bv), tz=timezone.utc)
    return slot, parent_slot, block_time


# ---------------------------------------------------------------------------
# Pure Deterministic Slot Discontinuity / Gap Detector
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class SlotGapEvent:
    start_slot: int
    end_slot: int
    missing_slots: int
    gap_start: datetime
    gap_end: datetime
    severity: str  # "warning" | "critical"

    @property
    def channel_label(self) -> str:
        return f"slots:{self.start_slot}-{self.end_slot}"


class SlotGapTracker:
    """Detects true missing confirmed blocks using block_meta's (slot, parent_slot) chain.

    Solana leader-skipped slots (where ``slot > prev_slot + 1`` but
    ``parent_slot == prev_slot``) are NOT treated as gaps. Any block where
    ``parent_slot > last_slot`` proves one or more real confirmed blocks were
    missed by the stream.
    """

    def __init__(
        self,
        initial_slot: int | None = None,
        initial_block_time: datetime | None = None,
        critical_slot_threshold: int = 25,
        critical_seconds_threshold: float = 10.0,
    ):
        self.last_slot: int | None = initial_slot
        self.last_block_time: datetime | None = initial_block_time
        self.critical_slot_threshold = critical_slot_threshold
        self.critical_seconds_threshold = critical_seconds_threshold
        self.gaps_detected = 0

    def observe_block(
        self,
        slot: int,
        parent_slot: int | None,
        block_time: datetime | None,
        received_at: datetime | None = None,
    ) -> SlotGapEvent | None:
        """Record a confirmed block; returns a :class:`SlotGapEvent` if slots were missed."""
        now_dt = received_at or datetime.now(timezone.utc)
        bt = block_time or now_dt
        gap: SlotGapEvent | None = None

        if self.last_slot is not None and slot > self.last_slot:
            if parent_slot is not None and parent_slot > self.last_slot:
                missing = parent_slot - self.last_slot
                gap_start = self.last_block_time or (
                    bt - timedelta(seconds=max(1.0, missing * 0.4))
                )
                gap_end = bt if bt >= gap_start else gap_start
                duration_s = (gap_end - gap_start).total_seconds()
                severity = (
                    "critical"
                    if (
                        missing >= self.critical_slot_threshold
                        or duration_s >= self.critical_seconds_threshold
                    )
                    else "warning"
                )
                gap = SlotGapEvent(
                    start_slot=self.last_slot + 1,
                    end_slot=parent_slot,
                    missing_slots=missing,
                    gap_start=gap_start,
                    gap_end=gap_end,
                    severity=severity,
                )
                self.gaps_detected += 1

        if self.last_slot is None or slot > self.last_slot:
            self.last_slot = slot
            self.last_block_time = bt

        return gap


# ---------------------------------------------------------------------------
# Pure Deterministic 1m & 5m Candle Builder
# ---------------------------------------------------------------------------


def floor_bucket_start(ts: datetime, bucket_seconds: int) -> datetime:
    """Align a UTC timestamp down to its ``bucket_seconds`` (60 or 300) boundary."""
    if bucket_seconds not in (60, 300):
        raise ValueError(f"bucket_seconds must be 60 or 300, got {bucket_seconds}")
    dt = ts if ts.tzinfo is not None else ts.replace(tzinfo=timezone.utc)
    epoch = int(dt.timestamp())
    floored = epoch - (epoch % bucket_seconds)
    return datetime.fromtimestamp(floored, tz=timezone.utc)


def bucket_overlaps_gaps(
    bucket_start: datetime,
    bucket_seconds: int,
    gap_windows: Sequence[tuple[datetime, datetime]],
) -> bool:
    """Return True if ``[bucket_start, bucket_start + bucket_seconds)`` intersects any gap window."""
    bucket_end = bucket_start + timedelta(seconds=bucket_seconds)
    for g_start, g_end in gap_windows:
        if g_start <= bucket_end and g_end >= bucket_start:
            # Exclude touching-at-boundary zero overlap where gap ends right at bucket_start
            if g_end > bucket_start and g_start < bucket_end:
                return True
    return False


def _ev_attr(ev: Any, key: str, default: Any = None) -> Any:
    if isinstance(ev, dict):
        return ev.get(key, default)
    return getattr(ev, key, default)


def _deterministic_swap_key(ev: Any) -> tuple[int, int, int, int, str]:
    return (
        int(_ev_attr(ev, "slot", 0)),
        int(_ev_attr(ev, "tx_index", 0)),
        int(_ev_attr(ev, "instruction_index", 0)),
        int(_ev_attr(ev, "event_index", 0)),
        str(_ev_attr(ev, "signature", "")),
    )


def build_candles_from_swaps(
    swaps: Sequence[SwapEvent | dict[str, Any]],
    bucket_seconds: int,
    *,
    gap_windows: Sequence[tuple[datetime, datetime]] = (),
    source: str = "live",
    recorded_at: datetime | None = None,
) -> list[dict[str, Any]]:
    """Deterministically build 1m (60s) or 5m (300s) OHLCV candles from raw swap events.

    Ordering within every ``(pool_address, bucket_start)`` bucket is strictly
    by ``(slot, tx_index, instruction_index, event_index, signature)`` — never
    by arrival order. Swaps without ``block_time`` or ``price_usd`` are skipped
    rather than mixing SOL-denominated and USD-denominated prices.
    """
    validate_provenance_source(source)
    if bucket_seconds not in (60, 300):
        raise ValueError(f"bucket_seconds must be 60 or 300, got {bucket_seconds}")

    rec_dt = recorded_at or datetime.now(timezone.utc)
    grouped: dict[tuple[str, datetime], list[Any]] = defaultdict(list)

    for ev in swaps:
        bt = _ev_attr(ev, "block_time")
        price_usd = _ev_attr(ev, "price_usd")
        if bt is None or price_usd is None:
            continue
        price_val = float(price_usd)
        base_amt = float(_ev_attr(ev, "base_amount", 0.0))
        if price_val <= 0.0 or base_amt <= 0.0:
            continue
        pool_addr = str(_ev_attr(ev, "pool_address"))
        b_start = floor_bucket_start(bt, bucket_seconds)
        grouped[(pool_addr, b_start)].append(ev)

    candles: list[dict[str, Any]] = []
    for (pool_addr, b_start) in sorted(grouped.keys()):
        ordered = sorted(grouped[(pool_addr, b_start)], key=_deterministic_swap_key)
        prices = [float(_ev_attr(e, "price_usd")) for e in ordered]
        base_amounts = [float(_ev_attr(e, "base_amount")) for e in ordered]
        slots = [int(_ev_attr(e, "slot")) for e in ordered]
        vol_usd = sum(b * p for b, p in zip(base_amounts, prices))

        is_complete = not bucket_overlaps_gaps(b_start, bucket_seconds, gap_windows)
        candles.append(
            {
                "pool_address": pool_addr,
                "bucket_start": b_start,
                "open": prices[0],
                "high": max(prices),
                "low": min(prices),
                "close": prices[-1],
                "volume_base": sum(base_amounts),
                "volume_quote_usd": vol_usd,
                "trade_count": len(ordered),
                "first_slot": min(slots),
                "last_slot": max(slots),
                "source": source,
                "recorded_at": rec_dt,
                "is_complete": is_complete,
            }
        )

    return candles


def is_bucket_ready_to_finalize(
    bucket_start: datetime,
    bucket_seconds: int,
    now_utc: datetime,
    finalization_delay_seconds: int,
) -> bool:
    """Return True iff the bucket has closed and the finalization delay has elapsed."""
    ready_at = bucket_start + timedelta(seconds=bucket_seconds + finalization_delay_seconds)
    return now_utc >= ready_at


def compute_reconnect_backoff(
    attempt: int,
    *,
    is_rate_limited: bool = False,
    base_seconds: float = 2.0,
    max_seconds: float = 60.0,
    rng: random.Random | None = None,
) -> float:
    """Exponential reconnect backoff with jitter; enforces >= 30s cooldown on HTTP/2 429."""
    r = rng or random
    exp_s = min(max_seconds, base_seconds * (2 ** min(attempt, 6)))
    jitter = r.uniform(0.0, min(2.0, exp_s * 0.5))
    delay = min(max_seconds, exp_s + jitter)
    if is_rate_limited:
        delay = max(delay, 30.0 + r.uniform(0.0, 5.0))
    return delay


async def rebuild_candles_from_db(
    db_pool: asyncpg.Pool,
    *,
    pool_address: str | None = None,
    since: datetime | None = None,
    until: datetime | None = None,
    source: str = "derived",
    reason: str = "deterministic_rebuild",
) -> dict[str, dict[str, int]]:
    """Deterministically rebuild 1m and 5m candles from raw ``swap_events`` in PostgreSQL.

    Handles reorgs or late-arriving recoveries cleanly by reading ``swap_events``
    in strict ``(slot, tx_index, instruction_index, event_index, signature)``
    order, applying recorded ``collector_gaps`` completeness masks, and auditing
    any closed-candle revisions into ``onchain_candle_revisions``.
    """
    validate_provenance_source(source)
    swaps = await fetch_swap_events_for_rebuild(
        db_pool, pool_address=pool_address, since=since, until=until
    )
    gap_windows = await fetch_yellowstone_gap_windows(db_pool, since=since, until=until)

    summary: dict[str, dict[str, int]] = {
        "onchain_candles_1m": {"inserted": 0, "unchanged": 0, "revised": 0},
        "onchain_candles_5m": {"inserted": 0, "unchanged": 0, "revised": 0},
    }
    now_utc = datetime.now(timezone.utc)
    for table_name, bucket_secs in (("onchain_candles_1m", 60), ("onchain_candles_5m", 300)):
        candles = build_candles_from_swaps(
            swaps,
            bucket_seconds=bucket_secs,
            gap_windows=gap_windows,
            source=source,
            recorded_at=now_utc,
        )
        for candle in candles:
            status = await finalize_and_upsert_onchain_candle(
                db_pool, table_name, candle, reason=reason
            )
            summary[table_name][status] += 1
    return summary


# ---------------------------------------------------------------------------
# Configurable SOL/USD Reference Price Cache (Explicit Provenance)
# ---------------------------------------------------------------------------


class SolUsdPriceCache:
    """Maintains a live SOL/USD reference quote with explicit source provenance.

    Can be updated from on-chain SOL/USDC swaps or periodically refreshed from
    DexScreener's WSOL/USDC pair as a fallback. Never invents a hardcoded price.
    """

    def __init__(self, refresh_interval_seconds: float = 30.0):
        self._quote: SolPriceQuote | None = None
        self._updated_mono: float = 0.0
        self._refresh_interval = refresh_interval_seconds

    def update_from_onchain(self, price_usd: float, source: str = "onchain_sol_usdc") -> None:
        if 1.0 <= price_usd <= 100_000.0:
            self._quote = SolPriceQuote(price_usd=float(price_usd), source=source)
            self._updated_mono = time.monotonic()

    def get_quote(self, _block_time: datetime | None = None) -> SolPriceQuote | None:
        return self._quote

    async def refresh_http_if_stale(self, client: httpx.AsyncClient) -> SolPriceQuote | None:
        now_m = time.monotonic()
        if self._quote is not None and (now_m - self._updated_mono) < self._refresh_interval:
            return self._quote
        url = f"https://api.dexscreener.com/latest/dex/tokens/{WSOL_MINT}"
        try:
            resp = await client.get(url, timeout=8.0)
            if resp.status_code == 200:
                pairs = resp.json().get("pairs") or []
                best_liq = -1.0
                best_price: float | None = None
                for p in pairs:
                    if p.get("chainId") != "solana":
                        continue
                    base_addr = (p.get("baseToken") or {}).get("address")
                    quote_addr = (p.get("quoteToken") or {}).get("address")
                    if base_addr != WSOL_MINT or quote_addr not in (USDC_MINT, USDT_MINT):
                        continue
                    liq = float((p.get("liquidity") or {}).get("usd") or 0.0)
                    price = float(p.get("priceUsd") or 0.0)
                    if price > 0.0 and liq > best_liq:
                        best_liq = liq
                        best_price = price
                if best_price is not None:
                    self._quote = SolPriceQuote(price_usd=best_price, source="dexscreener_sol_usd")
                    self._updated_mono = now_m
        except Exception as e:
            logger.debug("SOL/USD HTTP refresh failed: %s", e)
        return self._quote


# ---------------------------------------------------------------------------
# Live Yellowstone gRPC Stream Ingestor
# ---------------------------------------------------------------------------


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


class YellowstoneStreamIngestor:
    """Async Yellowstone gRPC swap ingestor, gap detector, and 1m/5m candle engine."""

    def __init__(
        self,
        db_pool: asyncpg.Pool,
        redis_client: Any = None,
        *,
        host: str | None = None,
        api_key: str | None = None,
        commitment: str | None = None,
        filter_mode: str | None = None,
        stream_name: str | None = None,
        finalization_delay_seconds: int | None = None,
        pool_refresh_seconds: int | None = None,
        checkpoint_interval_seconds: int | None = None,
        sol_price_cache: SolUsdPriceCache | None = None,
    ):
        self.db_pool = db_pool
        self.redis = redis_client
        self.host = host or config.grpc_host
        self._api_key = api_key if api_key is not None else config.grpc_api_key
        self.commitment = (commitment or config.yellowstone_commitment).lower()
        if self.commitment not in ("processed", "confirmed"):
            raise ValueError(
                f"Stream ingestion commitment must be 'processed' or 'confirmed', got {self.commitment!r}"
            )
        self.filter_mode = (filter_mode or config.yellowstone_filter_mode).lower()
        if self.filter_mode not in ("pools", "programs"):
            raise ValueError(
                f"filter_mode must be 'pools' or 'programs', got {self.filter_mode!r}"
            )
        self.stream_name = stream_name or config.yellowstone_stream_name
        self.finalization_delay_seconds = (
            finalization_delay_seconds
            if finalization_delay_seconds is not None
            else config.candle_finalization_delay_seconds
        )
        self.pool_refresh_seconds = (
            pool_refresh_seconds
            if pool_refresh_seconds is not None
            else config.yellowstone_pool_refresh_seconds
        )
        self.checkpoint_interval_seconds = (
            checkpoint_interval_seconds
            if checkpoint_interval_seconds is not None
            else config.yellowstone_checkpoint_interval_seconds
        )
        self.sol_price_cache = sol_price_cache or SolUsdPriceCache()

        self._running = False
        self._pool_allowlist: set[str] = set()
        self._req_queue: asyncio.Queue[bytes | None] | None = None
        self._gap_tracker = SlotGapTracker()
        self._block_times: dict[int, datetime] = {}
        self._pending_slot_txs: dict[int, list[tuple[bytes, datetime]]] = defaultdict(list)
        self._dirty_buckets_1m: set[tuple[str, datetime]] = set()
        self._velocity_pub_at: dict[str, float] = {}
        self._dirty_buckets_5m: set[tuple[str, datetime]] = set()
        self._gap_windows: list[tuple[datetime, datetime]] = []
        self._last_checkpoint_slot: int | None = None
        self._last_checkpoint_mono: float = 0.0

        # Observability metrics (reported every 60s in heartbeat)
        self.events_decoded_total = 0
        self.events_inserted_total = 0
        self.events_by_venue: dict[str, int] = defaultdict(int)
        self.dedup_hits_total = 0
        self.unsupported_program_counts: dict[str, int] = defaultdict(int)
        self.gap_count_total = 0
        self.candles_1m_finalized = 0
        self.candles_5m_finalized = 0
        self.candle_revisions_total = 0
        self.latest_block_slot: int = 0
        self.latest_slot_lag_s: float | None = None
        self._hb_events_prev = 0
        self._hb_mono_prev = time.monotonic()

    def _current_subscribe_addresses(self) -> list[str]:
        if self.filter_mode == "programs":
            return list(SUPPORTED_PROGRAM_LIST)
        return sorted(self._pool_allowlist)

    async def _push_subscription_update(self) -> None:
        if self._req_queue is None:
            return
        addrs = self._current_subscribe_addresses()
        req = build_subscribe_request(
            addrs,
            commitment=self.commitment,
            include_blocks_meta=True,
        )
        await self._req_queue.put(req)

    async def refresh_tracked_pools(self) -> bool:
        """Reload active tracked pool allowlist from Postgres; update live filter if changed."""
        latest = await fetch_active_tracked_pool_addresses(self.db_pool)
        if latest != self._pool_allowlist:
            added = len(latest - self._pool_allowlist)
            self._pool_allowlist = latest
            logger.info(
                "Yellowstone pool allowlist refreshed: total=%d (+%d new)",
                len(self._pool_allowlist),
                added,
            )
            if self.filter_mode == "pools":
                await self._push_subscription_update()
            return True
        return False

    async def add_discovered_pool(self, pool_address: str) -> bool:
        """Immediately start streaming a newly discovered pool (called from Redis migration event)."""
        if not is_valid_solana_address(pool_address) or pool_address in self._pool_allowlist:
            return False
        self._pool_allowlist.add(pool_address)
        logger.info(
            "Yellowstone fast pool discovery: added %s (tracked=%d)",
            pool_address[:10],
            len(self._pool_allowlist),
        )
        if self.filter_mode == "pools":
            await self._push_subscription_update()
        return True

    async def start(self) -> None:
        if not self._api_key:
            logger.error("Yellowstone stream ingestor cannot start: no API token configured in env.")
            return
        try:
            import grpc  # noqa: F401
            import grpc.aio  # noqa: F401
        except ImportError:
            logger.error("Yellowstone stream ingestor requires grpcio installed in .venv.")
            return

        self._running = True
        saved_cp = await get_stream_checkpoint(self.db_pool, self.stream_name)
        if saved_cp is not None:
            self._gap_tracker = SlotGapTracker(initial_slot=saved_cp)
            self._last_checkpoint_slot = saved_cp
        self._gap_windows = await fetch_yellowstone_gap_windows(
            self.db_pool, since=datetime.now(timezone.utc) - timedelta(hours=6)
        )
        await self.refresh_tracked_pools()

        logger.info(
            "Yellowstone stream ingestor started (host=%s, commitment=%s, filter_mode=%s, pools=%d, checkpoint=%s)",
            self.host,
            self.commitment,
            self.filter_mode,
            len(self._pool_allowlist),
            saved_cp,
        )

        bg_tasks = [
            asyncio.create_task(self._pool_refresh_loop(), name="ys_pool_refresh"),
            asyncio.create_task(self._candle_finalizer_loop(), name="ys_candle_finalizer"),
            asyncio.create_task(self._sol_price_loop(), name="ys_sol_price"),
            asyncio.create_task(self._heartbeat_loop(), name="ys_heartbeat"),
        ]
        if self.redis is not None:
            bg_tasks.append(
                asyncio.create_task(self._redis_migration_loop(), name="ys_redis_migrations")
            )

        try:
            await self._stream_loop()
        finally:
            self._running = False
            for t in bg_tasks:
                t.cancel()
            await asyncio.gather(*bg_tasks, return_exceptions=True)
            await self._persist_checkpoint(force=True)
            logger.info("Yellowstone stream ingestor stopped cleanly.")

    async def stop(self) -> None:
        self._running = False
        if self._req_queue is not None:
            await self._req_queue.put(None)

    async def _pool_refresh_loop(self) -> None:
        while self._running:
            await asyncio.sleep(self.pool_refresh_seconds)
            if not self._running:
                break
            try:
                await self.refresh_tracked_pools()
            except Exception as e:
                logger.warning("Yellowstone pool refresh failed: %s", e)

    async def _redis_migration_loop(self) -> None:
        """Listen to trading_os:migrations so brand-new pools begin streaming within seconds."""
        pubsub = None
        try:
            pubsub = self.redis.pubsub()
            await pubsub.subscribe("trading_os:migrations")
            while self._running:
                msg = await pubsub.get_message(ignore_subscribe_messages=True, timeout=1.0)
                if msg and msg.get("data"):
                    try:
                        payload = json.loads(msg["data"])
                        pool_addr = payload.get("pool")
                        if pool_addr:
                            await self.add_discovered_pool(pool_addr)
                    except Exception:
                        pass
                await asyncio.sleep(0.1)
        except asyncio.CancelledError:
            pass
        except Exception as e:
            logger.warning("Yellowstone Redis migration listener stopped (%s); DB polling continues.", e)
        finally:
            if pubsub is not None:
                try:
                    await pubsub.unsubscribe("trading_os:migrations")
                    await pubsub.aclose()
                except Exception:
                    pass

    async def _sol_price_loop(self) -> None:
        async with httpx.AsyncClient(timeout=10.0) as client:
            while self._running:
                await self.sol_price_cache.refresh_http_if_stale(client)
                await asyncio.sleep(30.0)

    async def _persist_checkpoint(self, force: bool = False) -> None:
        slot = self._gap_tracker.last_slot
        if slot is None:
            return
        now_m = time.monotonic()
        if not force and (
            slot == self._last_checkpoint_slot
            or (now_m - self._last_checkpoint_mono) < self.checkpoint_interval_seconds
        ):
            return
        try:
            await upsert_stream_checkpoint(self.db_pool, self.stream_name, slot, source="live")
            self._last_checkpoint_slot = slot
            self._last_checkpoint_mono = now_m
        except Exception as e:
            logger.warning("Failed to persist stream checkpoint %d: %s", slot, e)

    async def _stream_loop(self) -> None:
        import grpc
        import grpc.aio

        attempt = 0
        stall_timeout_s = 45.0

        while self._running:
            req_q: asyncio.Queue[bytes | None] = asyncio.Queue()
            self._req_queue = req_q

            from_slot = (
                self._gap_tracker.last_slot + 1
                if (self.commitment == "processed" and self._gap_tracker.last_slot is not None)
                else None
            )
            init_req = build_subscribe_request(
                self._current_subscribe_addresses(),
                commitment=self.commitment,
                include_blocks_meta=True,
                from_slot=from_slot,
            )
            await req_q.put(init_req)

            async def req_iter():
                while True:
                    item = await req_q.get()
                    if item is None:
                        break
                    yield item

            async def ping_loop():
                pid = 1
                while self._running:
                    await asyncio.sleep(25.0)
                    await req_q.put(build_ping_request(pid))
                    pid += 1

            channel = grpc.aio.secure_channel(
                self.host,
                grpc.ssl_channel_credentials(),
                options=_grpc_channel_options(),
            )
            stub = channel.stream_stream(
                "/geyser.Geyser/Subscribe",
                request_serializer=lambda x: x,
                response_deserializer=lambda b: b,
            )
            call = stub(req_iter(), metadata=(("x-token", self._api_key),))
            ping_task = asyncio.create_task(ping_loop())
            is_rate_limited = False

            try:
                it = call.__aiter__()
                while self._running:
                    resp = await asyncio.wait_for(it.__anext__(), timeout=stall_timeout_s)
                    attempt = 0
                    await self._handle_update(resp)
            except asyncio.CancelledError:
                break
            except asyncio.TimeoutError:
                logger.warning("Yellowstone stream stalled (>%.0fs); reconnecting...", stall_timeout_s)
            except StopAsyncIteration:
                logger.warning("Yellowstone stream ended by server; reconnecting...")
            except grpc.aio.AioRpcError as e:
                details = (e.details() or "").replace(self._api_key, "<redacted>")[:160]
                is_rate_limited = "429" in details or e.code().name == "RESOURCE_EXHAUSTED"
                logger.warning("Yellowstone gRPC error %s: %s", e.code().name, details)
            except Exception as e:
                logger.error("Yellowstone stream unexpected error: %s", e, exc_info=True)
            finally:
                self._req_queue = None
                ping_task.cancel()
                await req_q.put(None)
                call.cancel()
                await channel.close()
                await self._persist_checkpoint(force=True)

            if not self._running:
                break
            delay = compute_reconnect_backoff(attempt, is_rate_limited=is_rate_limited)
            attempt += 1
            logger.info("Reconnecting to Yellowstone in %.1fs (attempt=%d)...", delay, attempt)
            await asyncio.sleep(delay)

    async def _handle_update(self, raw_update: bytes) -> None:
        recv_at = datetime.now(timezone.utc)
        for f, w, v in _pb_fields(raw_update):
            if f == 7 and w == 2 and isinstance(v, bytes):
                await self._handle_block_meta(v, recv_at)
            elif f == 4 and w == 2 and isinstance(v, bytes):
                await self._handle_tx_update(v, recv_at)

    async def _handle_block_meta(self, bmeta_bytes: bytes, recv_at: datetime) -> None:
        slot, parent_slot, block_time = parse_block_meta_update(bmeta_bytes)
        if slot <= 0:
            return
        self.latest_block_slot = max(self.latest_block_slot, slot)
        if block_time is not None:
            self._block_times[slot] = block_time
            self.latest_slot_lag_s = max(0.0, (recv_at - block_time).total_seconds())
            # Prune old block_time cache entries (> 500 slots old)
            cutoff_slot = slot - 500
            for old_s in [s for s in self._block_times if s < cutoff_slot]:
                self._block_times.pop(old_s, None)

        gap = self._gap_tracker.observe_block(slot, parent_slot, block_time, received_at=recv_at)
        if gap is not None:
            self.gap_count_total += 1
            self._gap_windows.append((gap.gap_start, gap.gap_end))
            logger.warning(
                "Yellowstone slot gap detected: %s (missing=%d slots, severity=%s)",
                gap.channel_label,
                gap.missing_slots,
                gap.severity,
            )
            await record_collector_gap(
                self.db_pool,
                source="yellowstone",
                channel_or_sub=gap.channel_label,
                gap_start=gap.gap_start,
                gap_end=gap.gap_end,
                severity=gap.severity,
            )
            await mark_candles_incomplete_for_gap(
                self.db_pool, gap.gap_start, gap.gap_end, reason="yellowstone_slot_gap"
            )

        # Flush any buffered transactions waiting on this slot's block_time
        pending = self._pending_slot_txs.pop(slot, None)
        if pending:
            for tx_bytes, tx_recv in pending:
                await self._decode_and_store_tx(tx_bytes, block_time, tx_recv)

        # Flush stale buffered slots (> 15 slots behind) even if block_meta never arrived
        stale_cutoff = slot - 15
        for stale_slot in [s for s in list(self._pending_slot_txs.keys()) if s < stale_cutoff]:
            items = self._pending_slot_txs.pop(stale_slot, [])
            for tx_bytes, tx_recv in items:
                await self._decode_and_store_tx(tx_bytes, self._block_times.get(stale_slot), tx_recv)

        await self._persist_checkpoint(force=False)

    async def _handle_tx_update(self, tx_update_bytes: bytes, recv_at: datetime) -> None:
        slot = 0
        for f, w, v in _pb_fields(tx_update_bytes):
            if f == 2 and w == 0:
                slot = int(v)
                break
        bt = self._block_times.get(slot)
        if bt is None and slot > 0:
            self._pending_slot_txs[slot].append((tx_update_bytes, recv_at))
            return
        await self._decode_and_store_tx(tx_update_bytes, bt, recv_at)

    async def _decode_and_store_tx(
        self,
        tx_update_bytes: bytes,
        block_time: datetime | None,
        received_at: datetime,
    ) -> None:
        bt_epoch = int(block_time.timestamp()) if block_time is not None else None
        tx_dict = yellowstone_tx_to_dict(tx_update_bytes, block_time=bt_epoch)
        result = decode_transaction(
            tx_dict,
            received_at=received_at,
            sol_price=self.sol_price_cache.get_quote,
            commitment=self.commitment,
            pool_allowlist=self._pool_allowlist if self._pool_allowlist else None,
        )
        for prog, cnt in result.unsupported_programs.items():
            self.unsupported_program_counts[prog] += cnt
        if result.skipped_failed or not result.events:
            return

        # Opportunistically update SOL/USD reference from live on-chain SOL/USDC swaps
        for ev in result.events:
            if ev.base_mint == WSOL_MINT and ev.quote_mint in (USDC_MINT, USDT_MINT):
                self.sol_price_cache.update_from_onchain(ev.price_quote, source="onchain_sol_usdc")

        inserted, dedup_hits = await insert_swap_events(self.db_pool, result.events, source="live")
        self.events_decoded_total += len(result.events)
        self.events_inserted_total += inserted
        self.dedup_hits_total += dedup_hits

        reserve_obs = extract_reserve_observations(tx_dict, result, source="live")
        if reserve_obs:
            await insert_pool_state_observations(
                self.db_pool,
                [o.to_db_dict() for o in reserve_obs],
                source="live",
            )

        for ev in result.events:
            venue_name = SUPPORTED_PROGRAMS.get(ev.program_id, ev.program_id[:8])
            self.events_by_venue[venue_name] += 1
            if ev.block_time is not None:
                self._dirty_buckets_1m.add((ev.pool_address, floor_bucket_start(ev.block_time, 60)))
                self._dirty_buckets_5m.add((ev.pool_address, floor_bucket_start(ev.block_time, 300)))
            if self.redis is not None and ev.side == "buy" and ev.base_mint != WSOL_MINT:
                now_mono = time.monotonic()
                if now_mono - self._velocity_pub_at.get(ev.base_mint, 0.0) >= 5.0:
                    self._velocity_pub_at[ev.base_mint] = now_mono
                    try:
                        await self.redis.publish(
                            "events:swaps:velocity",
                            json.dumps({
                                "mint": ev.base_mint,
                                "pool": ev.pool_address,
                                "venue": venue_name,
                                "quote_amount": float(ev.quote_amount),
                                "price_usd": float(ev.price_usd or 0),
                                "slot": ev.slot,
                            }),
                        )
                    except Exception:
                        pass

    async def finalize_ready_buckets(self, now_utc: datetime | None = None) -> tuple[int, int]:
        """Finalize closed 1m and 5m buckets past the configured delay from raw ``swap_events``."""
        now_dt = now_utc or datetime.now(timezone.utc)
        done_1m = 0
        done_5m = 0

        for dirty_set, table_name, bucket_secs in (
            (self._dirty_buckets_1m, "onchain_candles_1m", 60),
            (self._dirty_buckets_5m, "onchain_candles_5m", 300),
        ):
            ready = [
                key
                for key in sorted(dirty_set)
                if is_bucket_ready_to_finalize(
                    key[1], bucket_secs, now_dt, self.finalization_delay_seconds
                )
            ]
            for pool_addr, b_start in ready:
                b_end = b_start + timedelta(seconds=bucket_secs)
                swaps = await fetch_swap_events_for_rebuild(
                    self.db_pool, pool_address=pool_addr, since=b_start, until=b_end
                )
                candles = build_candles_from_swaps(
                    swaps,
                    bucket_seconds=bucket_secs,
                    gap_windows=self._gap_windows,
                    source="live",
                    recorded_at=now_dt,
                )
                for candle in candles:
                    status = await finalize_and_upsert_onchain_candle(
                        self.db_pool, table_name, candle, reason="live_finalize"
                    )
                    if status == "revised":
                        self.candle_revisions_total += 1
                    if bucket_secs == 60:
                        done_1m += 1
                        self.candles_1m_finalized += 1
                    else:
                        done_5m += 1
                        self.candles_5m_finalized += 1
                dirty_set.discard((pool_addr, b_start))

        return done_1m, done_5m

    async def _candle_finalizer_loop(self) -> None:
        while self._running:
            await asyncio.sleep(5.0)
            if not self._running:
                break
            try:
                await self.finalize_ready_buckets()
            except Exception as e:
                logger.error("Candle finalizer error: %s", e, exc_info=True)

    async def _heartbeat_loop(self) -> None:
        while self._running:
            await asyncio.sleep(60.0)
            if not self._running:
                break
            now_m = time.monotonic()
            dt = max(1.0, now_m - self._hb_mono_prev)
            ev_rate = (self.events_decoded_total - self._hb_events_prev) / dt
            self._hb_events_prev = self.events_decoded_total
            self._hb_mono_prev = now_m
            logger.info(
                "Yellowstone Heartbeat | events/s=%.2f total=%d dedup=%d | slot_lag=%s | checkpoint=%s | gaps=%d | unsupported=%s | candles_1m=%d candles_5m=%d revisions=%d | pools=%d",
                ev_rate,
                self.events_decoded_total,
                self.dedup_hits_total,
                f"{self.latest_slot_lag_s:.2f}s" if self.latest_slot_lag_s is not None else "n/a",
                self._last_checkpoint_slot,
                self.gap_count_total,
                dict(self.unsupported_program_counts),
                self.candles_1m_finalized,
                self.candles_5m_finalized,
                self.candle_revisions_total,
                len(self._pool_allowlist),
            )
