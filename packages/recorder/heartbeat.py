"""Heartbeat and Collector Health Monitor.

Ensures that collector downtime or network stalls are recorded as gap windows
in `collector_gaps` per RULES.md Section 3 and NARRATIVE_SPEC.md Section 2.
"""
from __future__ import annotations

import asyncio
import logging
from datetime import datetime, timezone
import asyncpg
from .db import record_collector_gap

logger = logging.getLogger("recorder.heartbeat")


class HeartbeatMonitor:
    def __init__(self, db_pool: asyncpg.Pool, interval_seconds: int = 60):
        self.db_pool = db_pool
        self.interval = interval_seconds
        self._running = False
        self._last_heartbeat: datetime | None = None

    async def start(self) -> None:
        self._running = True
        logger.info("Heartbeat monitor started (interval=%ds)", self.interval)
        self._last_heartbeat = datetime.now(timezone.utc)

        while self._running:
            try:
                now_utc = datetime.now(timezone.utc)
                if self._last_heartbeat is not None:
                    gap_seconds = (now_utc - self._last_heartbeat).total_seconds()
                    # Check for unexpected stalls (>15 min warning, >30 min critical)
                    if gap_seconds >= 1800:
                        logger.error("Critical collector stall detected: %.1fs gap", gap_seconds)
                        await record_collector_gap(
                            self.db_pool,
                            source="system",
                            channel_or_sub="heartbeat",
                            gap_start=self._last_heartbeat,
                            gap_end=now_utc,
                            severity="critical",
                        )
                    elif gap_seconds >= 900:
                        logger.warning("Collector warning stall detected: %.1fs gap", gap_seconds)
                        await record_collector_gap(
                            self.db_pool,
                            source="system",
                            channel_or_sub="heartbeat",
                            gap_start=self._last_heartbeat,
                            gap_end=now_utc,
                            severity="warning",
                        )

                self._last_heartbeat = now_utc
                logger.debug("Heartbeat tick: %s", now_utc.isoformat())
            except Exception as e:
                logger.error("Error in heartbeat tick: %s", e)

            try:
                await asyncio.sleep(self.interval)
            except asyncio.CancelledError:
                break

    async def stop(self) -> None:
        self._running = False
