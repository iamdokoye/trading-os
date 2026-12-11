"""Main entrypoint for the Trading OS Stage 1 Live Point-in-Time Data Recorder."""
from __future__ import annotations

import argparse
import asyncio
import logging
import signal
import sys
from datetime import datetime, timezone
import httpx
import redis.asyncio as aioredis
from .config import config
from .db import get_db_pool, ensure_schema, register_migration
from .gt_collector import GeckoTerminalClient, GeckoTerminalCollector, TokenBucket
from .heartbeat import HeartbeatMonitor
from .migration_listener import MigrationListener
from .snapshot_worker import SnapshotWorker
from .stream_ingest import YellowstoneStreamIngestor

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("recorder.main")


async def bootstrap_initial_tokens(db_pool) -> None:
    """Bootstrap active pools on initial launch so snapshots accumulate immediately."""
    logger.info("Bootstrapping active Solana pools into tracked_tokens...")
    url = "https://api.dexscreener.com/latest/dex/search?q=solana"
    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            resp = await client.get(url)
            if resp.status_code == 200:
                pairs = resp.json().get("pairs") or []
                count = 0
                for p in pairs:
                    if p.get("chainId") != "solana":
                        continue
                    base = p.get("baseToken", {})
                    mint = base.get("address")
                    pool = p.get("pairAddress")
                    venue = p.get("dexId", "raydium")
                    symbol = base.get("symbol")
                    name = base.get("name")
                    liq = float(p.get("liquidity", {}).get("usd") or 0.0)

                    # Only bootstrap if pool has reasonable liquidity (> $10k)
                    if mint and pool and liq >= 10000.0:
                        inserted = await register_migration(
                            pool=db_pool,
                            mint=mint,
                            pool_address=pool,
                            venue=venue,
                            symbol=symbol,
                            name=name,
                            initial_liquidity_usd=liq,
                            metadata={"bootstrap": True, "pair_data": p},
                        )
                        if inserted:
                            count += 1
                logger.info("Bootstrapped %d tokens into tracked_tokens.", count)
    except Exception as e:
        logger.warning("Failed to bootstrap tokens from DexScreener: %s", e)


async def main() -> None:
    parser = argparse.ArgumentParser(description="Trading OS Live Data Recorder")
    parser.add_argument("--bootstrap", action="store_true", help="Bootstrap recent active tokens from DexScreener")
    args = parser.parse_args()

    logger.info("Starting Trading OS Stage 1 Live Recorder...")
    logger.info("Database URL: %s", config.database_url)
    logger.info("Redis URL: %s", config.redis_url)

    db_pool = await get_db_pool()
    await ensure_schema(db_pool)

    redis_client = None
    try:
        redis_client = aioredis.from_url(config.redis_url, decode_responses=True)
        await redis_client.ping()
        logger.info("Redis connected successfully.")
    except Exception as e:
        logger.warning("Redis unavailable (%s), proceeding with local database only.", e)
        redis_client = None

    if args.bootstrap:
        await bootstrap_initial_tokens(db_pool)

    # Shared GeckoTerminal rate-limited client (strictly capped at GT_MAX_CALLS_PER_MIN)
    gt_bucket = TokenBucket(max_calls_per_min=config.gt_max_calls_per_min)
    gt_client = GeckoTerminalClient(bucket=gt_bucket, db_pool=db_pool)

    # Initialize sub-services
    migration_listener = MigrationListener(
        db_pool=db_pool, redis_client=redis_client, gt_client=gt_client
    )
    snapshot_worker = SnapshotWorker(db_pool=db_pool)
    gt_collector = GeckoTerminalCollector(db_pool=db_pool, client=gt_client)
    heartbeat_monitor = HeartbeatMonitor(db_pool=db_pool, interval_seconds=60)
    stream_ingestor: YellowstoneStreamIngestor | None = None
    if config.yellowstone_ingest_enabled:
        stream_ingestor = YellowstoneStreamIngestor(
            db_pool=db_pool, redis_client=redis_client
        )
    else:
        logger.info("Yellowstone stream ingestor disabled (YELLOWSTONE_INGEST_ENABLED=false).")

    stop_event = asyncio.Event()

    def handle_sig(*_):
        logger.info("Shutdown signal received.")
        stop_event.set()

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, handle_sig)
        except NotImplementedError:
            pass

    tasks = [
        asyncio.create_task(migration_listener.start(), name="migration_listener"),
        asyncio.create_task(snapshot_worker.start(), name="snapshot_worker"),
        asyncio.create_task(gt_collector.start(), name="gt_collector"),
        asyncio.create_task(heartbeat_monitor.start(), name="heartbeat_monitor"),
    ]
    if stream_ingestor is not None:
        tasks.append(
            asyncio.create_task(stream_ingestor.start(), name="yellowstone_stream_ingest")
        )

    logger.info("All recorder services active. Press Ctrl+C to stop.")

    try:
        await stop_event.wait()
    finally:
        logger.info("Stopping all services...")
        await migration_listener.stop()
        await snapshot_worker.stop()
        await gt_collector.stop()
        await heartbeat_monitor.stop()
        if stream_ingestor is not None:
            await stream_ingestor.stop()

        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)

        await gt_client.close()
        if redis_client:
            await redis_client.aclose()
        await db_pool.close()
        logger.info("Recorder shut down cleanly.")


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
