"""Automated 24h Predictive Shield Walk-Forward Retraining Loop.

Runs `train_and_evaluate` on a cadence (default every 24 hours) and publishes
Champion/Challenger promotion summaries to Redis `trading_os:alerts`.
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
import signal

import redis.asyncio as aioredis

from packages.recorder.db import ensure_schema, get_db_pool
from .trainer import DB_URL, train_and_evaluate

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("shield.scheduler")

INTERVAL_SECONDS = int(os.getenv("SHIELD_RETRAIN_INTERVAL_SECONDS", str(24 * 3600)))
RETRY_SECONDS = int(os.getenv("SHIELD_RETRY_INTERVAL_SECONDS", "900"))
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")


async def publish_alert(message: str) -> None:
    try:
        client = aioredis.from_url(REDIS_URL, decode_responses=True)
        await client.publish("trading_os:alerts", json.dumps({"message": message}))
        await client.aclose()
    except Exception as exc:
        logger.warning("Failed to publish shield alert: %s", exc)


async def run_once() -> dict:
    res = await train_and_evaluate(db_url=DB_URL, promote=True)
    logger.info("Shield retrain result: %s", json.dumps(res))
    if res.get("promoted"):
        metrics = res.get("metrics", {})
        rug_auc = metrics.get("is_rug", {}).get("oos_auc", 0)
        dump_auc = metrics.get("is_dump_5m", {}).get("oos_auc", 0)
        win_auc = metrics.get("is_winner_2x", {}).get("oos_auc", 0)
        await publish_alert(
            f"🧠 *SHIELD CHAMPION PROMOTED* (`{res.get('model_version')}`)\n"
            f"• OOS Samples: {res.get('oos_samples')} | Avg AUC: *{res.get('avg_oos_auc')}* | Brier: {res.get('avg_oos_brier')}\n"
            f"• AUCs: rug={rug_auc} | dump5m={dump_auc} | win2x={win_auc}"
        )
    return res


async def main() -> None:
    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except NotImplementedError:
            pass

    logger.info("Starting Shield trainer scheduler (interval=%ss)...", INTERVAL_SECONDS)
    try:
        pool = await get_db_pool()
        await ensure_schema(pool)
        await pool.close()
    except Exception as exc:
        logger.warning("Schema check skipped: %s", exc)
    while not stop_event.is_set():
        wait_seconds = INTERVAL_SECONDS
        try:
            res = await run_once()
            if res.get("status") in ("insufficient_data", "insufficient_oos_split"):
                wait_seconds = min(INTERVAL_SECONDS, RETRY_SECONDS)
                logger.info("Insufficient data for Shield retrain; retrying in %ds.", wait_seconds)
        except Exception as exc:
            wait_seconds = min(INTERVAL_SECONDS, RETRY_SECONDS)
            logger.exception("Shield retrain failed (retrying in %ds): %s", wait_seconds, exc)
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=wait_seconds)
        except asyncio.TimeoutError:
            continue


if __name__ == "__main__":
    asyncio.run(main())
