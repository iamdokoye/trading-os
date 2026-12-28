"""Tests for RedisPublishBuffer, LaunchTimestampCache, and MigrationListener fill timing."""
from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock

import pytest

from packages.recorder.migration_listener import MigrationListener
from packages.recorder.redis_buffer import LaunchTimestampCache, RedisPublishBuffer


class _FlakyRedis:
    def __init__(self, fail_times: int = 0) -> None:
        self.fail_times = fail_times
        self.published: list[tuple[str, str]] = []

    async def publish(self, channel: str, payload: str) -> int:
        if self.fail_times > 0:
            self.fail_times -= 1
            raise ConnectionError("redis down")
        self.published.append((channel, payload))
        return 1


@pytest.mark.asyncio
async def test_redis_publish_buffer_queues_on_outage_and_flushes_fifo():
    redis = _FlakyRedis(fail_times=2)
    buf = RedisPublishBuffer(redis, maxlen=3)

    assert await buf.publish("ch", "m1") is False
    assert await buf.publish("ch", "m2") is False
    assert buf.buffered_count == 2

    # Next publish recovers and flushes m1, m2 before m3
    assert await buf.publish("ch", "m3") is True
    assert buf.buffered_count == 0
    assert redis.published == [("ch", "m1"), ("ch", "m2"), ("ch", "m3")]


@pytest.mark.asyncio
async def test_redis_publish_buffer_respects_maxlen_ring():
    redis = _FlakyRedis(fail_times=10)
    buf = RedisPublishBuffer(redis, maxlen=2)

    await buf.publish("ch", "a")
    await buf.publish("ch", "b")
    await buf.publish("ch", "c")
    assert buf.buffered_count == 2

    redis.fail_times = 0
    await buf.flush()
    assert redis.published == [("ch", "b"), ("ch", "c")]


def test_launch_timestamp_cache_computes_fill_seconds_and_evicts():
    cache = LaunchTimestampCache(max_entries=2, ttl_seconds=3600)
    t0 = datetime(2026, 12, 1, 0, 0, 0, tzinfo=timezone.utc)
    cache.record("MintA", t0)
    cache.record("MintB", t0 + timedelta(seconds=10))
    cache.record("MintC", t0 + timedelta(seconds=20))

    # MintA evicted due to max_entries=2
    assert cache.fill_seconds("MintA", t0 + timedelta(seconds=30)) is None
    assert cache.fill_seconds("MintB", t0 + timedelta(seconds=55)) == 45.0
    # Expired beyond ttl_seconds
    assert cache.fill_seconds("MintC", t0 + timedelta(seconds=4000)) is None


@pytest.mark.asyncio
async def test_migration_listener_records_create_and_computes_fill_on_migrate(monkeypatch):
    redis = _FlakyRedis()
    listener = MigrationListener(db_pool=object(), redis_client=redis)

    valid_mint = "7xKXtg2CW87d97TXJSDpbD5jBkheTqA83TZRuJosgAsU"
    valid_pool = "58oQChx4yWmvKdwLLZzBi4ChoCc2fqCUWBkwMihLYQo2"
    valid_creator = "9xQeWvG816bUx9EPjHmaT23yvVM2ZWbrrpZb9PusVFin"

    # 1. PumpPortal create event records launch timestamp + creator without spawning migration task
    await listener._handle_message(
        json.dumps({"txType": "create", "mint": valid_mint, "traderPublicKey": valid_creator})
    )
    assert len(listener.launch_cache) == 1
    assert listener.launch_cache.get_creator(valid_mint) == valid_creator
    assert len(listener._pending_tasks) == 0

    # Backdate creation time by 42s to verify fill calculation deterministically
    listener.launch_cache._entries[valid_mint] = datetime.now(timezone.utc) - timedelta(seconds=42)

    captured: dict = {}

    async def fake_register_migration(**kwargs):
        captured.update(kwargs)
        return True

    monkeypatch.setattr("packages.recorder.migration_listener.register_migration", fake_register_migration)

    # 2. Migration resolves and publishes bonding_curve_fill_seconds + creator_wallet
    await listener._resolve_and_register(
        mint=valid_mint,
        raw_pool=valid_pool,
        venue="pumpswap",
        symbol="TEST",
        name="Test Token",
        migrated_at=datetime.now(timezone.utc),
        raw_data={"txType": "migrate", "mint": valid_mint},
    )

    assert "bonding_curve_fill_seconds" in captured["metadata"]
    assert captured["metadata"]["bonding_curve_fill_seconds"] >= 40.0
    assert captured["metadata"]["creator_wallet"] == valid_creator
    assert len(redis.published) == 1
    channel, payload_str = redis.published[0]
    assert channel == "trading_os:migrations"
    payload = json.loads(payload_str)
    assert payload["bonding_curve_fill_seconds"] >= 40.0
    assert payload["creator_wallet"] == valid_creator
