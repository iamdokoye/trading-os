"""Migration and Pool Creation Listener.

Captures Pump.fun migrations to AMM (PumpSwap / Raydium), resolves the real
Solana pool address via GeckoTerminal (never writing venue placeholders such as
'pump-amm' or 'raydium-cpmm'), and registers them into `tracked_tokens`.
"""
from __future__ import annotations

import asyncio
import json
import logging
import time
from datetime import datetime, timezone
from typing import Any

import asyncpg
import redis.asyncio as aioredis
import websockets

from .config import config
from .db import is_valid_solana_address, record_collector_gap, register_migration
from .gt_collector import GeckoTerminalClient, normalize_venue
from .redis_buffer import LaunchTimestampCache, RedisPublishBuffer

logger = logging.getLogger("recorder.migration_listener")


class MigrationListener:
    def __init__(
        self,
        db_pool: asyncpg.Pool,
        redis_client: aioredis.Redis | None = None,
        gt_client: GeckoTerminalClient | None = None,
    ):
        self.db_pool = db_pool
        self.redis = redis_client
        self.gt_client = gt_client
        self._redis_buffer = RedisPublishBuffer(redis_client)
        self.launch_cache = LaunchTimestampCache()
        self._running = False
        self._last_event_time = time.monotonic()
        self._disconnected_at: float | None = None
        self._pending_tasks: set[asyncio.Task[Any]] = set()

    async def start(self) -> None:
        self._running = True
        backoff = 1.0

        while self._running:
            try:
                logger.info("Connecting to migration websocket: %s", config.pumpportal_ws_url)
                async with websockets.connect(
                    config.pumpportal_ws_url,
                    ping_interval=20,
                    ping_timeout=20,
                ) as ws:
                    if self._disconnected_at is not None:
                        gap_duration = time.monotonic() - self._disconnected_at
                        if gap_duration > 900:  # > 15 min warning
                            sev = "critical" if gap_duration > 1800 else "warning"
                            now_utc = datetime.now(timezone.utc)
                            gap_start = datetime.fromtimestamp(
                                now_utc.timestamp() - gap_duration, tz=timezone.utc
                            )
                            await record_collector_gap(
                                self.db_pool,
                                source="pumpportal_ws",
                                channel_or_sub="subscribeMigration",
                                gap_start=gap_start,
                                gap_end=now_utc,
                                severity=sev,
                            )
                        self._disconnected_at = None

                    await ws.send(json.dumps({"method": "subscribeNewToken"}))
                    await ws.send(json.dumps({"method": "subscribeMigration"}))
                    logger.info("Subscribed to 'subscribeNewToken' and 'subscribeMigration' streams.")
                    backoff = 1.0

                    async for message in ws:
                        if not self._running:
                            break
                        self._last_event_time = time.monotonic()
                        await self._handle_message(message)

            except asyncio.CancelledError:
                logger.info("Migration listener cancelled.")
                break
            except Exception as e:
                logger.warning("Websocket error (%s). Reconnecting in %.1fs...", e, backoff)
                if self._disconnected_at is None:
                    self._disconnected_at = time.monotonic()
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 30.0)

    async def stop(self) -> None:
        self._running = False
        for task in list(self._pending_tasks):
            task.cancel()
        if self._pending_tasks:
            await asyncio.gather(*self._pending_tasks, return_exceptions=True)

    async def _resolve_and_register(
        self,
        mint: str,
        raw_pool: str | None,
        venue: str,
        symbol: str | None,
        name: str | None,
        migrated_at: datetime,
        raw_data: dict[str, Any],
    ) -> None:
        """Resolve real pool address via GeckoTerminal (with short retries) and register."""
        pool_address: str | None = None
        initial_liq: float | None = None

        if is_valid_solana_address(raw_pool) and raw_pool != mint:
            pool_address = raw_pool
        elif self.gt_client is not None:
            # Brand-new migrations take a few seconds to appear on GeckoTerminal
            for wait_s in (4.0, 12.0, 25.0):
                if not self._running:
                    return
                await asyncio.sleep(wait_s)
                resolved, _ = await self.gt_client.resolve_pool_for_mint(
                    mint, expected_venue=venue
                )
                if resolved is not None:
                    pool_address = resolved.pool_address
                    venue = resolved.venue
                    initial_liq = resolved.reserve_usd
                    break

        if not is_valid_solana_address(pool_address) or pool_address == mint:
            logger.warning(
                "Rejected migration %s (%s): could not resolve valid pool_address (raw=%r); refusing placeholder.",
                symbol or mint[:8],
                mint,
                raw_pool,
            )
            return

        assert pool_address is not None
        fill_seconds = self.launch_cache.fill_seconds(mint, migrated_at)
        raw_creator = (
            self.launch_cache.get_creator(mint)
            or raw_data.get("traderPublicKey")
            or raw_data.get("creator")
            or raw_data.get("deployer")
        )
        creator_wallet = raw_creator if is_valid_solana_address(raw_creator) else None
        enriched_meta = dict(raw_data)
        if fill_seconds is not None:
            enriched_meta["bonding_curve_fill_seconds"] = fill_seconds
        if creator_wallet is not None:
            enriched_meta["creator_wallet"] = creator_wallet

        inserted = await register_migration(
            pool=self.db_pool,
            mint=mint,
            pool_address=pool_address,
            venue=venue,
            symbol=symbol,
            name=name,
            migrated_at=migrated_at,
            initial_liquidity_usd=initial_liq,
            metadata=enriched_meta,
        )

        if inserted:
            logger.info(
                "New migration tracked: %s (%s) -> pool %s (%s)%s",
                symbol or mint[:8],
                mint,
                pool_address,
                venue,
                f" [fill={fill_seconds:.0f}s]" if fill_seconds is not None else "",
            )
            if self.redis:
                await self._redis_buffer.publish(
                    "trading_os:migrations",
                    json.dumps({
                        "mint": mint,
                        "pool": pool_address,
                        "venue": venue,
                        "symbol": symbol,
                        "name": name,
                        "migrated_at": migrated_at.isoformat(),
                        "bonding_curve_fill_seconds": fill_seconds,
                        "creator_wallet": creator_wallet,
                    }),
                )

    async def _handle_message(self, raw: str | bytes) -> None:
        try:
            data = json.loads(raw)
            if "message" in data:
                logger.debug("WS message: %s", data["message"])
                return

            mint = data.get("mint")
            if not is_valid_solana_address(mint):
                return

            # Record Pump.fun creation timestamps from subscribeNewToken so later
            # migrations compute bonding_curve_fill_seconds; never register unmigrated
            # bonding-curve tokens as migrated pools.
            tx_type = data.get("txType")
            if tx_type == "create":
                raw_creator = data.get("traderPublicKey") or data.get("creator") or data.get("deployer")
                creator = raw_creator if is_valid_solana_address(raw_creator) else None
                self.launch_cache.record(mint, creator=creator)
                return
            if tx_type is not None and tx_type != "migrate":
                return

            # PumpPortal's `pool` field is typically a venue slug ('pump-amm', 'raydium-cpmm'),
            # NOT a Solana pool address. Extract venue cleanly and resolve real pool address.
            raw_pool = data.get("pool_address") or data.get("pair") or data.get("pool")
            raw_venue = data.get("venue") or (
                raw_pool if (raw_pool and not is_valid_solana_address(raw_pool)) else "pumpswap"
            )
            venue = normalize_venue(raw_venue)
            symbol = data.get("symbol")
            name = data.get("name")
            migrated_at = datetime.now(timezone.utc)

            # Resolve off the WS receive loop so slow HTTP/rate-limit waits never stall WS pings
            task = asyncio.create_task(
                self._resolve_and_register(
                    mint=mint,
                    raw_pool=raw_pool,
                    venue=venue,
                    symbol=symbol,
                    name=name,
                    migrated_at=migrated_at,
                    raw_data=data,
                )
            )
            self._pending_tasks.add(task)
            task.add_done_callback(self._pending_tasks.discard)

        except Exception as e:
            logger.error("Failed to parse migration message: %s (%s)", raw, e)
