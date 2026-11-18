"""Periodic Point-in-Time Snapshot Worker.

Polls price, volume, and liquidity every 60 seconds for all tokens in their
active tracking window, preserving dead and rugged tokens to guarantee zero survivorship bias.
"""
from __future__ import annotations

import asyncio
import logging
from datetime import datetime, timezone
import asyncpg
import httpx
from .config import config
from .db import (
    get_active_tracked_tokens,
    insert_token_snapshot,
    mark_tracking_completed,
    record_collector_gap,
)

logger = logging.getLogger("recorder.snapshot_worker")


class SnapshotWorker:
    def __init__(self, db_pool: asyncpg.Pool):
        self.db_pool = db_pool
        self._running = False
        self._client: httpx.AsyncClient | None = None
        self._outage_started_at: datetime | None = None

    async def start(self) -> None:
        self._running = True
        self._client = httpx.AsyncClient(timeout=10.0)
        logger.info("Snapshot worker started (interval=%ds)", config.snapshot_interval_seconds)

        while self._running:
            start_t = asyncio.get_event_loop().time()
            try:
                await self._sample_all_active()
            except Exception as e:
                logger.error("Error in snapshot sampling loop: %s", e, exc_info=True)

            elapsed = asyncio.get_event_loop().time() - start_t
            sleep_time = max(0.0, config.snapshot_interval_seconds - elapsed)
            try:
                await asyncio.sleep(sleep_time)
            except asyncio.CancelledError:
                break

    async def stop(self) -> None:
        self._running = False
        if self._client:
            await self._client.aclose()

    async def _sample_all_active(self) -> None:
        active = await get_active_tracked_tokens(self.db_pool)
        now_utc = datetime.now(timezone.utc)

        if not active:
            logger.debug("No active tokens to sample.")
            return

        logger.info("Sampling %d active tokens for point-in-time snapshots...", len(active))

        # Check for expired tracking windows
        valid_records = []
        for r in active:
            if now_utc >= r["stop_tracking_at"]:
                logger.info("Tracking window completed for %s", r["mint_address"])
                await mark_tracking_completed(self.db_pool, r["mint_address"])
            else:
                valid_records.append(r)

        if not valid_records:
            return

        # Batch into groups of 30 for DexScreener token endpoint
        chunk_size = 30
        for i in range(0, len(valid_records), chunk_size):
            chunk = valid_records[i : i + chunk_size]
            await self._fetch_and_record_batch(chunk, now_utc)

    async def _fetch_and_record_batch(self, chunk: list[asyncpg.Record], snapshot_time: datetime) -> None:
        mints = [r["mint_address"] for r in chunk]
        mints_str = ",".join(mints)
        url = f"https://api.dexscreener.com/latest/dex/tokens/{mints_str}"

        dex_pairs_by_mint: dict[str, dict] = {}
        fetch_ok = False
        try:
            assert self._client is not None
            resp = await self._client.get(url)
            if resp.status_code == 200:
                fetch_ok = True
                data = resp.json()
                pairs = data.get("pairs") or []
                for p in pairs:
                    base_addr = p.get("baseToken", {}).get("address")
                    # Prefer highest liquidity Solana pair
                    if base_addr and p.get("chainId") == "solana":
                        curr = dex_pairs_by_mint.get(base_addr)
                        liq = float(p.get("liquidity", {}).get("usd") or 0.0)
                        if curr is None or liq > float(curr.get("liquidity", {}).get("usd") or 0.0):
                            dex_pairs_by_mint[base_addr] = p
        except Exception as e:
            logger.warning("DexScreener batch fetch failed: %s", e)

        if not fetch_ok:
            if self._outage_started_at is None:
                self._outage_started_at = snapshot_time
            return
        elif self._outage_started_at is not None:
            gap_sec = (snapshot_time - self._outage_started_at).total_seconds()
            if gap_sec >= 900:
                sev = "critical" if gap_sec >= 1800 else "warning"
                await record_collector_gap(
                    self.db_pool,
                    source="dexscreener_rest",
                    channel_or_sub="snapshot_worker",
                    gap_start=self._outage_started_at,
                    gap_end=snapshot_time,
                    severity=sev,
                )
            self._outage_started_at = None

        for record in chunk:
            mint = record["mint_address"]
            migrated_at = record["migrated_at"]
            pool_from_db = record["pool_address"]
            venue_from_db = record["venue"]

            pair_data = dex_pairs_by_mint.get(mint)
            if pair_data:
                liq_obj = pair_data.get("liquidity") or {}
                vol_obj = pair_data.get("volume") or {}
                txns_m5 = (pair_data.get("txns") or {}).get("m5") or {}

                price = float(pair_data.get("priceUsd") or 0.0)
                liq = float(liq_obj.get("usd") or 0.0)
                reserve_base = float(liq_obj.get("base") or 0.0)
                reserve_quote = float(liq_obj.get("quote") or 0.0)
                vol_1h = float(vol_obj.get("h1") or 0.0)
                vol_5m = float(vol_obj.get("m5") or 0.0)
                buys_5m = int(txns_m5.get("buys") or 0)
                sells_5m = int(txns_m5.get("sells") or 0)
                fdv = float(pair_data.get("fdv") or 0.0)
                pool_addr = pair_data.get("pairAddress") or pool_from_db
                venue = pair_data.get("dexId") or venue_from_db
            else:
                # Token may be dead, rugged, or not yet indexed by DexScreener
                # We record zero-liquidity snapshot to avoid survivorship bias!
                price = 0.0
                liq = 0.0
                reserve_base = 0.0
                reserve_quote = 0.0
                vol_1h = 0.0
                vol_5m = 0.0
                buys_5m = 0
                sells_5m = 0
                fdv = 0.0
                pool_addr = pool_from_db
                venue = venue_from_db

            # Gatekeeper qualification per RULES.md Section 2
            # 1. Liquidity >= calibrated minimum threshold ($12,000)
            # 2. Pool age >= 15 minutes (avoids block-0 sniper PVP)
            age_min = (snapshot_time - migrated_at).total_seconds() / 60.0
            gatekeeper_passed = (
                liq >= config.min_liquidity_usd
                and age_min >= 15.0
            )

            await insert_token_snapshot(
                pool=self.db_pool,
                mint_address=mint,
                snapshot_at=snapshot_time,
                pool_address=pool_addr,
                venue=venue,
                created_at=migrated_at,
                liquidity_usd=liq,
                volume_1h_usd=vol_1h,
                price_usd=price,
                fdv_usd=fdv,
                volume_5m_usd=vol_5m,
                reserve_base=reserve_base,
                reserve_quote=reserve_quote,
                buys_5m=buys_5m,
                sells_5m=sells_5m,
                holder_count=0,
                top_10_holder_percent=0.0,
                mint_authority_revoked=True,
                freeze_authority_revoked=True,
                lp_burned_or_locked=True,
                gatekeeper_passed=gatekeeper_passed,
            )

        logger.debug("Recorded %d snapshots at %s", len(chunk), snapshot_time.isoformat())
