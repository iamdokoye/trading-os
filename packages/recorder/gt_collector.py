"""GeckoTerminal OHLCV & Trades Collector with Shared Rate Limiter and Pool Resolver.

Provides:
  - TokenBucket: strict sliding-window + token-bucket limiter capped at GT_MAX_CALLS_PER_MIN (default 10).
  - GeckoTerminalClient: shared async HTTP client with 429/5xx exponential backoff + jitter + Retry-After
    (treating Retry-After <= 0 as unknown with a minimum 30s cooldown on HTTP 429).
  - Pool resolver: GET /networks/solana/tokens/{mint}/pools -> highest-liquidity pool on matching venue.
  - GeckoTerminalCollector: tiered polling (fast tier 30%-70% DD, open position, or recent trigger;
    slow tier all others), staggered first polls to avoid startup bursts, trades polled only for
    open positions or recent triggers, logging 429s & delayed pulls into `collector_gaps`.
"""
from __future__ import annotations

import asyncio
import logging
import random
import time
from collections import deque
from dataclasses import dataclass
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from typing import Any, Awaitable, Callable

import asyncpg
import httpx

from .config import config
from .db import (
    get_active_pools_with_drawdown,
    insert_pool_trades,
    is_valid_solana_address,
    record_collector_gap,
    upsert_pool_candles_1m,
)

logger = logging.getLogger("recorder.gt_collector")

GT_ACCEPT_HEADER = "application/json;version=20230302"

# Map PumpPortal / DEX venue slugs into canonical venue families
VENUE_ALIASES: dict[str, str] = {
    "pump-amm": "pumpswap",
    "pump_amm": "pumpswap",
    "pumpswap": "pumpswap",
    "raydium": "raydium",
    "raydium-cpmm": "raydium",
    "raydium-clmm": "raydium",
    "raydium_amm": "raydium",
    "meteora": "meteora",
    "meteora-dlmm": "meteora",
    "orca": "orca",
}


def normalize_venue(raw: str | None) -> str:
    if not raw:
        return "pumpswap"
    key = raw.strip().lower()
    if key in VENUE_ALIASES:
        return VENUE_ALIASES[key]
    for prefix in ("raydium", "pumpswap", "meteora", "orca"):
        if key.startswith(prefix):
            return prefix
    return key


def dex_matches_venue(gt_dex_id: str | None, expected_venue: str | None) -> bool:
    """Return True if GeckoTerminal dex id matches expected venue (excluding bonding curves)."""
    if not gt_dex_id:
        return False
    gt_low = gt_dex_id.strip().lower()
    # Explicitly exclude Pump.fun bonding curve pools (not migrated AMMs)
    if gt_low in ("pump-fun", "pumpfun", "pump_fun"):
        return False
    if not expected_venue:
        return True
    return normalize_venue(gt_low) == normalize_venue(expected_venue)


def parse_retry_after(header_value: str | None, now_epoch: float | None = None) -> float | None:
    """Parse HTTP Retry-After header (seconds or HTTP-date) into positive delay seconds.

    Values <= 0 (including '0' or past HTTP-dates) are treated as unknown (None)
    so callers enforce their minimum cooldown instead of retrying immediately.
    """
    if not header_value:
        return None
    raw = header_value.strip()
    try:
        secs = float(raw)
        return secs if secs > 0.0 else None
    except ValueError:
        pass
    try:
        dt = parsedate_to_datetime(raw)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        now_ts = now_epoch if now_epoch is not None else time.time()
        delta = dt.timestamp() - now_ts
        return delta if delta > 0.0 else None
    except Exception:
        return None


def compute_backoff_seconds(
    attempt: int,
    base_seconds: float = 2.0,
    max_seconds: float = 60.0,
    retry_after: float | None = None,
    min_cooldown_seconds: float = 0.0,
    rng: random.Random | None = None,
) -> float:
    """Exponential backoff with full jitter, enforcing min_cooldown_seconds and larger Retry-After."""
    r = rng or random
    exp_delay = min(max_seconds, base_seconds * (2 ** attempt))
    jitter = r.uniform(0.0, min(2.0, exp_delay * 0.5))
    delay = min(max_seconds, exp_delay + jitter)
    if min_cooldown_seconds > 0.0:
        delay = max(delay, min_cooldown_seconds + r.uniform(0.0, 2.0))
    if retry_after is not None and retry_after > 0.0:
        delay = max(delay, min(max(max_seconds * 2, min_cooldown_seconds * 2), retry_after + r.uniform(0.1, 0.5)))
    return delay


def classify_tier(
    drawdown: float | None,
    has_open_position: bool,
    has_recent_trigger: bool = False,
    fast_dd_min: float = 0.30,
    fast_dd_max: float = 0.70,
) -> str:
    """Classify an active pool into 'fast' or 'slow' polling tier.

    Fast tier: latest drawdown from peak in [30%, 70%], has an open position, or has a recent trigger.
    Slow tier: all other active pools.
    """
    if has_open_position or has_recent_trigger:
        return "fast"
    if drawdown is not None and fast_dd_min <= drawdown <= fast_dd_max:
        return "fast"
    return "slow"


def needs_trades_poll(
    tier: str,
    has_open_position: bool,
    has_recent_trigger: bool = False,
) -> bool:
    """Trades are fetched ONLY for tokens with an open position or a recent trigger."""
    _ = tier  # kept in signature for backwards compatibility
    return bool(has_open_position or has_recent_trigger)


class TokenBucket:
    """Shared async rate limiter combining smooth token bucket + strict 60s rolling ceiling.

    Guarantees that calls in ANY rolling 60-second window never exceed `max_calls_per_min`.
    """

    def __init__(
        self,
        max_calls_per_min: int = 10,
        burst_capacity: int | None = None,
        clock: Callable[[], float] | None = None,
        sleeper: Callable[[float], Awaitable[None]] | None = None,
    ):
        if max_calls_per_min <= 0:
            raise ValueError("max_calls_per_min must be positive")
        self.max_calls_per_min = max_calls_per_min
        self.refill_rate = max_calls_per_min / 60.0
        self.capacity = float(
            min(max_calls_per_min, burst_capacity if burst_capacity is not None else 1)
        )
        self._tokens = self.capacity
        self._clock = clock or time.monotonic
        self._sleeper = sleeper or asyncio.sleep
        self._last_refill = self._clock()
        self._window: deque[float] = deque()
        self._lock = asyncio.Lock()
        self._paused_until: float = 0.0
        self.total_acquired = 0

    def penalize(self, seconds: float) -> None:
        """Apply a shared cooldown across all callers after HTTP 429."""
        target = self._clock() + max(0.0, seconds)
        if target > self._paused_until:
            self._paused_until = target

    def _prune_window(self, now: float) -> None:
        cutoff = now - 60.0
        while self._window and self._window[0] <= cutoff:
            self._window.popleft()

    def _refill(self, now: float) -> None:
        elapsed = max(0.0, now - self._last_refill)
        self._tokens = min(self.capacity, self._tokens + elapsed * self.refill_rate)
        self._last_refill = now

    def calls_in_last_minute(self) -> int:
        now = self._clock()
        self._prune_window(now)
        return len(self._window)

    def available_tokens(self) -> float:
        now = self._clock()
        self._refill(now)
        return self._tokens

    async def acquire(self) -> None:
        """Wait until cooldown, token bucket, and strict 60s rolling window permit 1 call."""
        async with self._lock:
            while True:
                now = self._clock()
                self._refill(now)
                self._prune_window(now)

                wait_pause = max(0.0, self._paused_until - now)

                wait_window = 0.0
                if len(self._window) >= self.max_calls_per_min:
                    wait_window = (self._window[0] + 60.0) - now + 0.01

                wait_token = 0.0
                if self._tokens < 1.0:
                    wait_token = (1.0 - self._tokens) / self.refill_rate

                wait_s = max(wait_pause, wait_window, wait_token)
                if wait_s <= 0.0:
                    self._tokens -= 1.0
                    self._window.append(now)
                    self.total_acquired += 1
                    return

                await self._sleeper(wait_s)


@dataclass
class ResolvedPool:
    pool_address: str
    venue: str
    dex_id: str
    reserve_usd: float


def select_best_pool_from_payload(
    pools_data: list[dict[str, Any]],
    mint: str,
    expected_venue: str | None = None,
) -> ResolvedPool | None:
    """Pick the highest-liquidity valid AMM pool matching expected_venue from GeckoTerminal response."""
    matching: list[ResolvedPool] = []
    fallback_amm: list[ResolvedPool] = []

    for item in pools_data:
        attrs = item.get("attributes") or {}
        addr = attrs.get("address")
        if not is_valid_solana_address(addr) or addr == mint:
            continue

        dex_id = (
            (item.get("relationships") or {})
            .get("dex", {})
            .get("data", {})
            .get("id", "")
        )
        try:
            reserve_usd = float(attrs.get("reserve_in_usd") or 0.0)
        except (TypeError, ValueError):
            reserve_usd = 0.0

        cand = ResolvedPool(
            pool_address=addr,
            venue=normalize_venue(dex_id),
            dex_id=dex_id,
            reserve_usd=reserve_usd,
        )

        if dex_matches_venue(dex_id, expected_venue):
            matching.append(cand)
        elif dex_matches_venue(dex_id, None):
            fallback_amm.append(cand)

    if matching:
        matching.sort(key=lambda p: p.reserve_usd, reverse=True)
        return matching[0]

    # If expected_venue had no hit, do not silently pick an empty/wrong bonding curve;
    # fall back only if no specific venue was required.
    if not expected_venue and fallback_amm:
        fallback_amm.sort(key=lambda p: p.reserve_usd, reverse=True)
        return fallback_amm[0]

    return None


class GeckoTerminalClient:
    """Rate-limited GeckoTerminal v2 async client shared across listener, collector & scripts."""

    def __init__(
        self,
        bucket: TokenBucket | None = None,
        db_pool: asyncpg.Pool | None = None,
        base_url: str | None = None,
        http_client: httpx.AsyncClient | None = None,
        max_retries: int = 3,
        min_429_cooldown_seconds: float | None = None,
    ):
        self.bucket = bucket or TokenBucket(max_calls_per_min=config.gt_max_calls_per_min)
        self.db_pool = db_pool
        self.base_url = (base_url or config.gt_base_url).rstrip("/")
        self._owns_client = http_client is None
        self._client = http_client or httpx.AsyncClient(
            timeout=15.0,
            headers={"Accept": GT_ACCEPT_HEADER},
        )
        self.max_retries = max_retries
        self.min_429_cooldown_seconds = (
            float(min_429_cooldown_seconds)
            if min_429_cooldown_seconds is not None
            else float(config.gt_429_min_cooldown_seconds)
        )
        self.http_429_count = 0
        self.http_5xx_count = 0
        self._consecutive_429 = 0

    async def close(self) -> None:
        if self._owns_client:
            await self._client.aclose()

    async def _log_gap(self, channel: str, gap_start: datetime, gap_end: datetime, severity: str) -> None:
        if self.db_pool is None:
            return
        try:
            await record_collector_gap(
                self.db_pool,
                source="geckoterminal",
                channel_or_sub=channel,
                gap_start=gap_start,
                gap_end=gap_end,
                severity=severity,
            )
        except Exception as e:
            logger.warning("Failed to record collector_gap: %s", e)

    async def get_json(
        self,
        path: str,
        params: dict[str, Any] | None = None,
        endpoint_tag: str = "api",
    ) -> dict[str, Any] | None:
        url = f"{self.base_url}/{path.lstrip('/')}"

        for attempt in range(self.max_retries + 1):
            await self.bucket.acquire()
            req_start = datetime.now(timezone.utc)
            try:
                resp = await self._client.get(url, params=params)
            except Exception as e:
                if attempt >= self.max_retries:
                    logger.warning("GT request error (%s): %s", endpoint_tag, e)
                    return None
                delay = compute_backoff_seconds(attempt)
                await asyncio.sleep(delay)
                continue

            if resp.status_code == 200:
                self._consecutive_429 = 0
                return resp.json()

            if resp.status_code == 404:
                self._consecutive_429 = 0
                return None

            if resp.status_code == 429:
                self.http_429_count += 1
                self._consecutive_429 += 1
                retry_after = parse_retry_after(resp.headers.get("Retry-After"))
                delay = compute_backoff_seconds(
                    attempt,
                    base_seconds=5.0,
                    retry_after=retry_after,
                    min_cooldown_seconds=self.min_429_cooldown_seconds,
                )
                self.bucket.penalize(delay)
                severity = "critical" if self._consecutive_429 >= 3 else "warning"
                logger.warning(
                    "GT HTTP 429 on %s (attempt %d/%d, retry_after=%s, sleeping %.1fs)",
                    endpoint_tag,
                    attempt + 1,
                    self.max_retries + 1,
                    retry_after if retry_after is not None else "unknown",
                    delay,
                )
                await self._log_gap(f"429:{endpoint_tag}", req_start, datetime.now(timezone.utc), severity)
                if attempt >= self.max_retries:
                    return None
                await asyncio.sleep(delay)
                continue

            if 500 <= resp.status_code < 600:
                self.http_5xx_count += 1
                retry_after = parse_retry_after(resp.headers.get("Retry-After"))
                delay = compute_backoff_seconds(attempt, base_seconds=3.0, retry_after=retry_after)
                logger.warning(
                    "GT HTTP %d on %s (attempt %d/%d, sleeping %.1fs)",
                    resp.status_code,
                    endpoint_tag,
                    attempt + 1,
                    self.max_retries + 1,
                    delay,
                )
                if attempt >= self.max_retries:
                    return None
                await asyncio.sleep(delay)
                continue

            logger.warning("GT unexpected HTTP %d on %s", resp.status_code, endpoint_tag)
            return None

        return None

    async def resolve_pool_for_mint(
        self,
        mint: str,
        expected_venue: str | None = None,
    ) -> tuple[ResolvedPool | None, bool]:
        """Resolve canonical pool address via GeckoTerminal /tokens/{mint}/pools.

        Returns (ResolvedPool | None, api_responded_ok).
        """
        payload = await self.get_json(
            f"/networks/solana/tokens/{mint}/pools",
            endpoint_tag="token_pools",
        )
        if payload is None:
            return None, False
        pools_data = payload.get("data") or []
        best = select_best_pool_from_payload(pools_data, mint, expected_venue=expected_venue)
        # If strict venue match returned None, retry once allowing any migrated AMM pool
        if best is None and expected_venue:
            best = select_best_pool_from_payload(pools_data, mint, expected_venue=None)
        return best, True

    async def fetch_ohlcv_1m(
        self,
        pool_address: str,
        mint_address: str,
        limit: int = 10,
        source: str = "live",
    ) -> list[dict[str, Any]]:
        """Fetch 1-minute OHLCV candles from /networks/solana/pools/{pool}/ohlcv/minute."""
        payload = await self.get_json(
            f"/networks/solana/pools/{pool_address}/ohlcv/minute",
            params={"aggregate": 1, "limit": limit},
            endpoint_tag="ohlcv_1m",
        )
        if not payload:
            return []

        ohlcv_list = (
            (payload.get("data") or {})
            .get("attributes", {})
            .get("ohlcv_list")
            or []
        )
        recorded_at = datetime.now(timezone.utc)
        candles: list[dict[str, Any]] = []

        for row in ohlcv_list:
            if not isinstance(row, list) or len(row) < 6:
                continue
            try:
                ts_sec, o, h, l, c, v = row[:6]
                candles.append({
                    "pool_address": pool_address,
                    "mint_address": mint_address,
                    "bucket_start": datetime.fromtimestamp(int(ts_sec), tz=timezone.utc),
                    "open": float(o),
                    "high": float(h),
                    "low": float(l),
                    "close": float(c),
                    "volume_usd": float(v),
                    "recorded_at": recorded_at,
                    "source": source,
                })
            except (TypeError, ValueError):
                continue

        return candles

    async def fetch_trades(
        self,
        pool_address: str,
        mint_address: str,
        source: str = "live",
    ) -> list[dict[str, Any]]:
        """Fetch recent pool trades from /networks/solana/pools/{pool}/trades."""
        payload = await self.get_json(
            f"/networks/solana/pools/{pool_address}/trades",
            endpoint_tag="pool_trades",
        )
        if not payload:
            return []

        recorded_at = datetime.now(timezone.utc)
        trades: list[dict[str, Any]] = []

        for item in payload.get("data") or []:
            attrs = item.get("attributes") or {}
            tx_sig = attrs.get("tx_hash")
            ts_str = attrs.get("block_timestamp")
            side = (attrs.get("kind") or "").lower()
            if not tx_sig or not ts_str or side not in ("buy", "sell"):
                continue

            try:
                block_ts = datetime.fromisoformat(ts_str.replace("Z", "+00:00"))
                if block_ts.tzinfo is None:
                    block_ts = block_ts.replace(tzinfo=timezone.utc)

                from_addr = attrs.get("from_token_address")
                if from_addr == mint_address:
                    price_usd = float(attrs.get("price_from_in_usd") or 0.0)
                else:
                    price_usd = float(attrs.get("price_to_in_usd") or 0.0)
                volume_usd = float(attrs.get("volume_in_usd") or 0.0)
            except (TypeError, ValueError):
                continue

            trades.append({
                "pool_address": pool_address,
                "tx_signature": tx_sig,
                "block_timestamp": block_ts,
                "side": side,
                "price_usd": price_usd,
                "volume_usd": volume_usd,
                "recorded_at": recorded_at,
                "source": source,
            })

        return trades


@dataclass
class ScheduledPollJob:
    priority: int          # 1 = fast tier / open position, 2 = slow tier
    overdue_s: float
    kind: str              # 'candles' | 'trades'
    tier: str              # 'fast' | 'slow'
    pool_address: str
    mint_address: str
    limit: int


def seed_staggered_first_polls(
    pools: list[dict[str, Any]],
    last_polled: dict[tuple[str, str], float],
    now: float,
    fast_interval: float,
    slow_interval: float,
    trades_interval: float,
    fast_dd_min: float = 0.30,
    fast_dd_max: float = 0.70,
) -> int:
    """Spread initial poll times of unseen pools evenly across their tier interval.

    Prevents a startup thundering herd when hundreds of active pools are loaded
    at once. Open positions and recent triggers are never delayed (offset = 0);
    single newly discovered pools also poll immediately (offset = 0).
    Returns the number of schedule entries seeded.
    """
    unseen_fast_candles: list[str] = []
    unseen_slow_candles: list[str] = []
    immediate_keys: list[tuple[str, str, float]] = []

    for p in sorted(pools, key=lambda item: item["pool_address"]):
        pool_addr = p["pool_address"]
        has_open = bool(p.get("has_open_position", False))
        has_trigger = bool(p.get("has_recent_trigger", False))
        dd = p.get("drawdown")
        tier = classify_tier(
            dd,
            has_open,
            has_recent_trigger=has_trigger,
            fast_dd_min=fast_dd_min,
            fast_dd_max=fast_dd_max,
        )

        if (pool_addr, "candles") not in last_polled:
            if has_open or has_trigger:
                immediate_keys.append((pool_addr, "candles", fast_interval))
            elif tier == "fast":
                unseen_fast_candles.append(pool_addr)
            else:
                unseen_slow_candles.append(pool_addr)

        if needs_trades_poll(tier, has_open, has_trigger) and (pool_addr, "trades") not in last_polled:
            immediate_keys.append((pool_addr, "trades", trades_interval))

    seeded = 0
    for pool_addr, kind, interval in immediate_keys:
        last_polled[(pool_addr, kind)] = now - interval
        seeded += 1

    for bucket, interval in (
        (unseen_fast_candles, fast_interval),
        (unseen_slow_candles, slow_interval),
    ):
        n = len(bucket)
        for idx, pool_addr in enumerate(bucket):
            offset = (idx / n) * interval if n > 1 else 0.0
            last_polled[(pool_addr, "candles")] = now - interval + offset
            seeded += 1

    return seeded


def build_due_poll_queue(
    pools: list[dict[str, Any]],
    last_polled: dict[tuple[str, str], float],
    now: float,
    fast_interval: float,
    slow_interval: float,
    trades_interval: float,
    fast_limit: int = 5,
    slow_limit: int = 45,
    fast_dd_min: float = 0.30,
    fast_dd_max: float = 0.70,
) -> tuple[list[ScheduledPollJob], dict[str, int]]:
    """Build priority-sorted queue of due GeckoTerminal poll jobs.

    Fast tier (30-70% drawdown, open position, or recent trigger) precedes slow tier.
    Trades are polled ONLY for open positions or recent triggers.
    """
    jobs: list[ScheduledPollJob] = []
    counts = {"fast": 0, "slow": 0, "open_positions": 0, "recent_triggers": 0}

    for p in pools:
        has_open = bool(p.get("has_open_position", False))
        has_trigger = bool(p.get("has_recent_trigger", False))
        dd = p.get("drawdown")
        tier = classify_tier(
            dd,
            has_open,
            has_recent_trigger=has_trigger,
            fast_dd_min=fast_dd_min,
            fast_dd_max=fast_dd_max,
        )
        counts[tier] += 1
        if has_open:
            counts["open_positions"] += 1
        if has_trigger:
            counts["recent_triggers"] += 1

        pool_addr = p["pool_address"]
        mint_addr = p["mint_address"]

        if tier == "fast":
            last_c = last_polled.get((pool_addr, "candles"))
            if last_c is None:
                overdue_c = fast_interval
                is_due_c = True
            else:
                overdue_c = (now - last_c) - fast_interval
                is_due_c = overdue_c >= 0.0
            if is_due_c:
                jobs.append(
                    ScheduledPollJob(
                        priority=1,
                        overdue_s=max(0.0, overdue_c),
                        kind="candles",
                        tier="fast",
                        pool_address=pool_addr,
                        mint_address=mint_addr,
                        limit=fast_limit,
                    )
                )

            if needs_trades_poll(tier, has_open, has_trigger):
                last_t = last_polled.get((pool_addr, "trades"))
                if last_t is None:
                    overdue_t = trades_interval
                    is_due_t = True
                else:
                    overdue_t = (now - last_t) - trades_interval
                    is_due_t = overdue_t >= 0.0
                if is_due_t:
                    jobs.append(
                        ScheduledPollJob(
                            priority=2,
                            overdue_s=max(0.0, overdue_t),
                            kind="trades",
                            tier="fast",
                            pool_address=pool_addr,
                            mint_address=mint_addr,
                            limit=0,
                        )
                    )
        else:
            last_c = last_polled.get((pool_addr, "candles"))
            if last_c is None:
                overdue_c = slow_interval
                is_due_c = True
            else:
                overdue_c = (now - last_c) - slow_interval
                is_due_c = overdue_c >= 0.0
            if is_due_c:
                jobs.append(
                    ScheduledPollJob(
                        priority=3,
                        overdue_s=max(0.0, overdue_c),
                        kind="candles",
                        tier="slow",
                        pool_address=pool_addr,
                        mint_address=mint_addr,
                        limit=slow_limit,
                    )
                )

    # Sort: highest priority (1 before 2 before 3), then most overdue first
    jobs.sort(key=lambda j: (j.priority, -j.overdue_s))
    return jobs, counts


class GeckoTerminalCollector:
    """Tiered live OHLCV & Trades collector respecting strict GeckoTerminal rate cap."""

    def __init__(self, db_pool: asyncpg.Pool, client: GeckoTerminalClient):
        self.db_pool = db_pool
        self.client = client
        self._running = False
        self._last_polled: dict[tuple[str, str], float] = {}
        self._last_gap_logged: dict[str, float] = {}
        self._cached_pools: list[dict[str, Any]] = []
        self._last_pool_refresh = 0.0

        # Observability counters
        self.tier_counts = {"fast": 0, "slow": 0, "open_positions": 0, "recent_triggers": 0}
        self.last_queue_depth = 0
        self.candles_stored_total = 0
        self.trades_stored_total = 0
        self.delayed_pulls_logged = 0

    async def start(self) -> None:
        self._running = True
        logger.info(
            "GeckoTerminal collector started (cap=%d/min, fast=%ds, slow=%ds, trades=%ds)",
            self.client.bucket.max_calls_per_min,
            config.gt_fast_interval_seconds,
            config.gt_slow_interval_seconds,
            config.gt_trades_interval_seconds,
        )
        hb_task = asyncio.create_task(self._heartbeat_loop(), name="gt_heartbeat")
        try:
            while self._running:
                try:
                    await self._run_one_cycle()
                except asyncio.CancelledError:
                    break
                except Exception as e:
                    logger.error("GT collector loop error: %s", e, exc_info=True)
                    await asyncio.sleep(5.0)
        finally:
            hb_task.cancel()
            await asyncio.gather(hb_task, return_exceptions=True)

    async def stop(self) -> None:
        self._running = False

    async def _heartbeat_loop(self) -> None:
        while self._running:
            await asyncio.sleep(60.0)
            if not self._running:
                break
            cpm = self.client.bucket.calls_in_last_minute()
            logger.info(
                "GT Heartbeat | calls/min=%d/%d | queue_depth=%d | fast=%d slow=%d open_pos=%d triggers=%d | candles=%d trades=%d | 429s=%d delayed_gaps=%d",
                cpm,
                self.client.bucket.max_calls_per_min,
                self.last_queue_depth,
                self.tier_counts["fast"],
                self.tier_counts["slow"],
                self.tier_counts["open_positions"],
                self.tier_counts.get("recent_triggers", 0),
                self.candles_stored_total,
                self.trades_stored_total,
                self.client.http_429_count,
                self.delayed_pulls_logged,
            )

    async def _maybe_log_delay_gap(self, job: ScheduledPollJob, now_mono: float) -> None:
        """Log delayed/starved pulls into collector_gaps (throttled per channel)."""
        threshold = (
            config.gt_fast_interval_seconds * 2.0
            if job.tier == "fast"
            else config.gt_slow_interval_seconds * 1.5
        )
        if job.overdue_s < threshold:
            return

        channel = f"delay:{job.tier}:{job.kind}"
        last_logged = self._last_gap_logged.get(channel, 0.0)
        if now_mono - last_logged < 300.0:  # at most once per 5 min per channel
            return

        self._last_gap_logged[channel] = now_mono
        self.delayed_pulls_logged += 1
        now_utc = datetime.now(timezone.utc)
        gap_start = datetime.fromtimestamp(now_utc.timestamp() - job.overdue_s, tz=timezone.utc)
        severity = "critical" if job.overdue_s >= 1800.0 else "warning"
        logger.warning(
            "GT delayed pull (%s) for %s: overdue %.0fs (queue=%d)",
            channel,
            job.pool_address[:8],
            job.overdue_s,
            self.last_queue_depth,
        )
        await record_collector_gap(
            self.db_pool,
            source="geckoterminal",
            channel_or_sub=channel,
            gap_start=gap_start,
            gap_end=now_utc,
            severity=severity,
        )

    async def _run_one_cycle(self) -> None:
        now_mono = time.monotonic()

        # Refresh active pool tiers every 30s (6h scan cap)
        if now_mono - self._last_pool_refresh >= 30.0 or not self._cached_pools:
            self._cached_pools = await get_active_pools_with_drawdown(
                self.db_pool,
                lookback_hours=6,
                recent_trigger_minutes=config.gt_recent_trigger_window_minutes,
            )
            seed_staggered_first_polls(
                pools=self._cached_pools,
                last_polled=self._last_polled,
                now=now_mono,
                fast_interval=float(config.gt_fast_interval_seconds),
                slow_interval=float(config.gt_slow_interval_seconds),
                trades_interval=float(config.gt_trades_interval_seconds),
                fast_dd_min=config.gt_fast_dd_min,
                fast_dd_max=config.gt_fast_dd_max,
            )
            self._last_pool_refresh = now_mono

        queue, counts = build_due_poll_queue(
            pools=self._cached_pools,
            last_polled=self._last_polled,
            now=now_mono,
            fast_interval=float(config.gt_fast_interval_seconds),
            slow_interval=float(config.gt_slow_interval_seconds),
            trades_interval=float(config.gt_trades_interval_seconds),
            fast_limit=config.gt_fast_candle_limit,
            slow_limit=config.gt_slow_candle_limit,
            fast_dd_min=config.gt_fast_dd_min,
            fast_dd_max=config.gt_fast_dd_max,
        )
        self.tier_counts = counts
        self.last_queue_depth = len(queue)

        if not queue:
            await asyncio.sleep(2.0)
            return

        # Execute the single highest-priority due job (fast tier always beats slow tier),
        # then re-evaluate queue so newly overdue fast-tier jobs can preempt slow-tier jobs.
        job = queue[0]
        await self._maybe_log_delay_gap(job, now_mono)

        if job.kind == "candles":
            candles = await self.client.fetch_ohlcv_1m(
                pool_address=job.pool_address,
                mint_address=job.mint_address,
                limit=job.limit,
                source="live",
            )
            written = await upsert_pool_candles_1m(self.db_pool, candles)
            self.candles_stored_total += written
        else:
            trades = await self.client.fetch_trades(
                pool_address=job.pool_address,
                mint_address=job.mint_address,
                source="live",
            )
            inserted = await insert_pool_trades(self.db_pool, trades)
            self.trades_stored_total += inserted

        self._last_polled[(job.pool_address, job.kind)] = time.monotonic()
