"""Resilient Redis publish ring buffer and Pump.fun launch timestamp cache."""
from __future__ import annotations

import logging
from collections import OrderedDict, deque
from datetime import datetime, timezone
from typing import Any

logger = logging.getLogger("recorder.redis_buffer")


class RedisPublishBuffer:
    """Bounded outbox buffer for Redis Pub/Sub events.

    Buffers up to ``maxlen`` ``(channel, payload)`` messages when Redis
    transiently disconnects and flushes them in FIFO order on the next
    successful publish, avoiding dropped migration/velocity alerts.
    """

    def __init__(self, redis_client: Any | None, *, maxlen: int = 500) -> None:
        self._redis = redis_client
        self._buffer: deque[tuple[str, str]] = deque(maxlen=maxlen)

    @property
    def buffered_count(self) -> int:
        return len(self._buffer)

    async def flush(self) -> int:
        if self._redis is None:
            return 0
        flushed = 0
        while self._buffer:
            channel, payload = self._buffer[0]
            try:
                await self._redis.publish(channel, payload)
            except Exception as exc:
                logger.warning(
                    "redis flush stalled (%s); keeping %d buffered event(s)",
                    exc,
                    len(self._buffer),
                )
                return flushed
            self._buffer.popleft()
            flushed += 1
        return flushed

    async def publish(self, channel: str, payload: str) -> bool:
        if self._redis is None:
            return False
        await self.flush()
        if self._buffer:
            # Earlier flush stalled: preserve FIFO ordering by buffering behind it
            self._enqueue(channel, payload)
            return False
        try:
            await self._redis.publish(channel, payload)
            return True
        except Exception as exc:
            logger.warning("redis publish failed on %s (%s); buffering event", channel, exc)
            self._enqueue(channel, payload)
            return False

    def _enqueue(self, channel: str, payload: str) -> None:
        if self._buffer.maxlen and len(self._buffer) == self._buffer.maxlen:
            dropped_ch, _ = self._buffer[0]
            logger.warning("redis publish buffer full; dropping oldest event from %s", dropped_ch)
        self._buffer.append((channel, payload))


class LaunchTimestampCache:
    """Bounded TTL cache recording Pump.fun token creation times and creators for fill-speed & deployer tracking."""

    def __init__(self, *, max_entries: int = 20_000, ttl_seconds: float = 72 * 3600.0) -> None:
        self._max_entries = max_entries
        self._ttl_seconds = ttl_seconds
        self._entries: OrderedDict[str, datetime] = OrderedDict()
        self._creators: dict[str, str] = {}

    def __len__(self) -> int:
        return len(self._entries)

    def _evict_expired(self, now_dt: datetime) -> None:
        while self._entries:
            oldest_mint, oldest_dt = next(iter(self._entries.items()))
            if (now_dt - oldest_dt).total_seconds() > self._ttl_seconds:
                self._entries.pop(oldest_mint, None)
                self._creators.pop(oldest_mint, None)
            else:
                break

    def record(
        self,
        mint: str,
        created_at: datetime | None = None,
        creator: str | None = None,
    ) -> None:
        if not mint:
            return
        now_dt = created_at or datetime.now(timezone.utc)
        if now_dt.tzinfo is None:
            now_dt = now_dt.replace(tzinfo=timezone.utc)
        self._evict_expired(now_dt)
        if creator and mint not in self._creators:
            self._creators[mint] = creator
        if mint in self._entries:
            return
        if len(self._entries) >= self._max_entries:
            evicted_mint, _ = self._entries.popitem(last=False)
            self._creators.pop(evicted_mint, None)
        self._entries[mint] = now_dt

    def get_creator(self, mint: str) -> str | None:
        return self._creators.get(mint)

    def fill_seconds(self, mint: str, migrated_at: datetime | None = None) -> float | None:
        created_at = self._entries.get(mint)
        if created_at is None:
            return None
        mig_dt = migrated_at or datetime.now(timezone.utc)
        if mig_dt.tzinfo is None:
            mig_dt = mig_dt.replace(tzinfo=timezone.utc)
        elapsed = (mig_dt - created_at).total_seconds()
        if elapsed < 0 or elapsed > self._ttl_seconds:
            self._entries.pop(mint, None)
            self._creators.pop(mint, None)
            return None
        return round(elapsed, 2)
