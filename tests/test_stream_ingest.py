"""Phase 3 unit & live-Postgres integration tests for packages/recorder/stream_ingest.py.

Verifies:
  - Config feature flag defaults OFF.
  - Yellowstone SubscribeRequest chunking (<=200 keys/filter) & from_slot commitment rules.
  - SlotGapTracker distinguishes leader-skipped slots from real missing blocks.
  - Pure 1m/5m candle builder uses strict deterministic ordering (never arrival order),
    respects finalization delay, and marks gap-overlapping buckets is_complete=False.
  - End-to-end YellowstoneStreamIngestor processing of real protobuf frames, dedupe,
    gap persistence to collector_gaps, closed-candle revision auditing, deterministic
    rebuilds from swap_events, and fast dynamic pool discovery.
"""
from __future__ import annotations

import asyncio
import base64
import json
import random
from datetime import datetime, timedelta, timezone
from pathlib import Path

import asyncpg
import pytest

from packages.recorder.config import config
from packages.recorder.stream_ingest import (
    SlotGapTracker,
    SolUsdPriceCache,
    YellowstoneStreamIngestor,
    _pb_ld,
    _pb_varint_field,
    build_candles_from_swaps,
    build_subscribe_request,
    compute_reconnect_backoff,
    floor_bucket_start,
    is_bucket_ready_to_finalize,
    parse_block_meta_update,
    rebuild_candles_from_db,
)
from packages.recorder.swap_decoder import _pb_fields

FIXTURES_DIR = Path(__file__).resolve().parent / "fixtures"


def _make_bmeta_update_frame(slot: int, parent_slot: int, block_time_sec: int) -> bytes:
    """Build a synthetic Yellowstone SubscribeUpdate containing a SubscribeUpdateBlockMeta (field 7)."""
    bt_msg = _pb_varint_field(1, block_time_sec)
    bmeta = (
        _pb_varint_field(1, slot)
        + _pb_ld(4, bt_msg)
        + _pb_varint_field(6, parent_slot)
    )
    return _pb_ld(7, bmeta)


def test_yellowstone_ingest_default_flag_is_off() -> None:
    assert config.yellowstone_ingest_enabled is False


def test_build_subscribe_request_chunking_and_from_slot() -> None:
    addrs = [f"PoolAddr{i:04d}11111111111111111111111111111111" for i in range(450)]
    req_conf = build_subscribe_request(addrs, commitment="confirmed", from_slot=12345)
    top_fields = _pb_fields(req_conf)
    tx_filters = [v for f, w, v in top_fields if f == 3 and w == 2]
    # 450 addresses chunked at 200 per filter -> 3 transaction filter entries
    assert len(tx_filters) == 3
    # from_slot (field 11) must NOT be included on confirmed commitment
    assert not any(f == 11 for f, _, _ in top_fields)
    # blocks_meta (field 5) included
    assert any(f == 5 for f, _, _ in top_fields)

    req_proc = build_subscribe_request(addrs[:5], commitment="processed", from_slot=12345)
    proc_fields = _pb_fields(req_proc)
    assert any(f == 11 and v == 12345 for f, _, v in proc_fields)


def test_slot_gap_tracker_separates_leader_skips_from_true_gaps() -> None:
    t0 = datetime(2026, 11, 17, 22, 0, 0, tzinfo=timezone.utc)
    tracker = SlotGapTracker(initial_slot=100, initial_block_time=t0)

    # Normal consecutive block
    assert tracker.observe_block(101, 100, t0 + timedelta(seconds=1)) is None

    # Leader-skipped slots (102, 103 had no block; 104's parent is 101) -> NOT a gap
    assert tracker.observe_block(104, 101, t0 + timedelta(seconds=2)) is None

    # Small true gap (slots 105..108 missed; 109's parent is 108) -> warning
    g1 = tracker.observe_block(109, 108, t0 + timedelta(seconds=5))
    assert g1 is not None
    assert g1.start_slot == 105
    assert g1.end_slot == 108
    assert g1.missing_slots == 4
    assert g1.severity == "warning"
    assert g1.channel_label == "slots:105-108"

    # Large true gap (80 slots missed) -> critical
    g2 = tracker.observe_block(190, 189, t0 + timedelta(seconds=40))
    assert g2 is not None
    assert g2.start_slot == 110
    assert g2.end_slot == 189
    assert g2.missing_slots == 80
    assert g2.severity == "critical"
    assert tracker.gaps_detected == 2


def test_candle_builder_deterministic_order_and_gap_completeness() -> None:
    pool = "Poo1DetTest111111111111111111111111111111111"
    b0 = datetime(2026, 11, 17, 22, 0, 0, tzinfo=timezone.utc)
    b1 = datetime(2026, 11, 17, 22, 1, 0, tzinfo=timezone.utc)

    # Deliberately supply swaps in scrambled arrival order!
    swaps = [
        # Last trade in minute 0 (slot 200, tx 2, ix 1, ev 1) -> close = 1.50
        {
            "signature": "sig_c", "slot": 200, "tx_index": 2, "instruction_index": 1, "event_index": 1,
            "block_time": b0 + timedelta(seconds=40), "pool_address": pool,
            "base_amount": 10.0, "price_usd": 1.50,
        },
        # Middle high trade in minute 0 (slot 200, tx 2, ix 1, ev 0) -> high = 2.00
        {
            "signature": "sig_b", "slot": 200, "tx_index": 2, "instruction_index": 1, "event_index": 0,
            "block_time": b0 + timedelta(seconds=40), "pool_address": pool,
            "base_amount": 5.0, "price_usd": 2.00,
        },
        # First trade in minute 0 (slot 199, tx 5, ix 0, ev 0) -> open = 1.00, low = 1.00
        {
            "signature": "sig_a", "slot": 199, "tx_index": 5, "instruction_index": 0, "event_index": 0,
            "block_time": b0 + timedelta(seconds=10), "pool_address": pool,
            "base_amount": 20.0, "price_usd": 1.00,
        },
        # Trade in minute 1 (overlaps gap window!)
        {
            "signature": "sig_d", "slot": 250, "tx_index": 1, "instruction_index": 0, "event_index": 0,
            "block_time": b1 + timedelta(seconds=15), "pool_address": pool,
            "base_amount": 8.0, "price_usd": 1.25,
        },
    ]

    gap_windows = [(b1 + timedelta(seconds=5), b1 + timedelta(seconds=20))]
    c1m = build_candles_from_swaps(swaps, 60, gap_windows=gap_windows, source="live")
    assert len(c1m) == 2

    m0, m1 = c1m[0], c1m[1]
    assert m0["bucket_start"] == b0
    assert m0["open"] == pytest.approx(1.00)
    assert m0["high"] == pytest.approx(2.00)
    assert m0["low"] == pytest.approx(1.00)
    assert m0["close"] == pytest.approx(1.50)
    assert m0["volume_base"] == pytest.approx(35.0)
    assert m0["volume_quote_usd"] == pytest.approx(20.0 * 1.0 + 5.0 * 2.0 + 10.0 * 1.5)
    assert m0["trade_count"] == 3
    assert m0["first_slot"] == 199
    assert m0["last_slot"] == 200
    assert m0["is_complete"] is True

    assert m1["bucket_start"] == b1
    assert m1["is_complete"] is False  # overlaps gap window!

    # 5m bucket spans both minute 0 and minute 1 -> open from sig_a, close from sig_d, incomplete!
    c5m = build_candles_from_swaps(swaps, 300, gap_windows=gap_windows, source="live")
    assert len(c5m) == 1
    assert c5m[0]["open"] == pytest.approx(1.00)
    assert c5m[0]["close"] == pytest.approx(1.25)
    assert c5m[0]["high"] == pytest.approx(2.00)
    assert c5m[0]["trade_count"] == 4
    assert c5m[0]["is_complete"] is False

    # Reversing input order produces bit-identical candles
    c1m_rev = build_candles_from_swaps(list(reversed(swaps)), 60, gap_windows=gap_windows, source="live", recorded_at=m0["recorded_at"])
    assert c1m_rev == c1m


def test_finalization_delay_and_reconnect_backoff() -> None:
    b0 = datetime(2026, 11, 17, 22, 0, 0, tzinfo=timezone.utc)
    assert is_bucket_ready_to_finalize(b0, 60, b0 + timedelta(seconds=74), 15) is False
    assert is_bucket_ready_to_finalize(b0, 60, b0 + timedelta(seconds=75), 15) is True

    rng = random.Random(42)
    assert compute_reconnect_backoff(0, is_rate_limited=True, rng=rng) >= 30.0
    assert 2.0 <= compute_reconnect_backoff(0, is_rate_limited=False, rng=rng) <= 4.0


@pytest.mark.asyncio
async def test_stream_ingestor_end_to_end_live_postgres() -> None:
    """End-to-end test using a real captured Yellowstone protobuf tx against local Postgres."""
    pb_fx = json.loads((FIXTURES_DIR / "yellowstone_pb_fixture.json").read_text())
    tx_update_bytes = base64.b64decode(pb_fx["update_tx_b64"])
    rpc_tx = pb_fx["rpc_tx"]
    real_sig = pb_fx["signature"]
    real_slot = int(rpc_tx["slot"])
    real_bt_sec = int(rpc_tx["blockTime"])
    real_bt_dt = datetime.fromtimestamp(real_bt_sec, tz=timezone.utc)

    pool_db = await asyncpg.create_pool(dsn=config.database_url, min_size=1, max_size=2)
    sol_cache = SolUsdPriceCache()
    sol_cache.update_from_onchain(73.20, source="test_sol_usdc")
    test_stream = "test_p3_yellowstone_stream"
    ing = YellowstoneStreamIngestor(
        db_pool=pool_db,
        commitment="confirmed",
        filter_mode="pools",
        stream_name=test_stream,
        finalization_delay_seconds=15,
        sol_price_cache=sol_cache,
    )
    pool_addr = "8VvNLGXFfFJNUtsnATgpNyj9YzXjY4kDe3vGUNx4ma4S"
    ing._pool_allowlist = {pool_addr}
    ing._req_queue = asyncio.Queue()

    b1m = floor_bucket_start(real_bt_dt, 60)
    b5m = floor_bucket_start(real_bt_dt, 300)
    late_sig = f"test_p3_late_{real_sig[:30]}"

    try:
        # 1. Feed tx BEFORE block_meta arrives -> should buffer cleanly until block_meta arrives
        tx_frame = _pb_ld(4, tx_update_bytes)
        await ing._handle_update(tx_frame)
        assert ing.events_inserted_total == 0

        # 2. Feed block_meta for real_slot -> flushes buffered tx, writes swap_events, updates checkpoint
        bmeta_frame = _make_bmeta_update_frame(real_slot, real_slot - 1, real_bt_sec)
        await ing._handle_update(bmeta_frame)
        assert ing.events_inserted_total == 1
        assert ing.dedup_hits_total == 0
        assert ing._gap_tracker.last_slot == real_slot

        # 3. Replay identical tx frame -> deduped cleanly on PK
        await ing._handle_update(tx_frame)
        assert ing.events_inserted_total == 1
        assert ing.dedup_hits_total == 1

        # 4. Before finalization delay elapses -> nothing finalized
        d1_early, d5_early = await ing.finalize_ready_buckets(now_utc=b1m + timedelta(seconds=70))
        assert (d1_early, d5_early) == (0, 0)

        # 5. After delay elapses -> both 1m and 5m finalize cleanly
        d1, d5 = await ing.finalize_ready_buckets(now_utc=b5m + timedelta(seconds=320))
        assert (d1, d5) == (1, 1)

        # 6. Idempotent rebuild produces 'unchanged' and 0 revisions
        reb1 = await rebuild_candles_from_db(
            pool_db,
            pool_address=pool_addr,
            since=b5m,
            until=b5m + timedelta(seconds=300),
            source="derived",
        )
        assert reb1["onchain_candles_1m"] == {"inserted": 0, "unchanged": 1, "revised": 0}
        assert reb1["onchain_candles_5m"] == {"inserted": 0, "unchanged": 1, "revised": 0}

        # 7. Simulate late/reorg trade arriving in same closed bucket -> rebuild records revision!
        async with pool_db.acquire() as conn:
            await conn.execute(
                """
                INSERT INTO swap_events (
                    signature, slot, tx_index, instruction_index, event_index,
                    block_time, received_at, pool_address, program_id,
                    base_mint, quote_mint, side, base_amount, quote_amount,
                    price_quote, price_usd, price_usd_source, commitment, source
                )
                VALUES (
                    $1, $2, 999, 0, 0, $3, $3, $4,
                    'pAMMBay6oceH9fJKBRHGP5D4bD4sWpmSwMn52FMfXEA',
                    'HRtcoHqcFCBrKST5fb6uRgFtRbDVvbiLz5k46auspump',
                    'So11111111111111111111111111111111111111112',
                    'buy', 1000.0, 0.001, 0.000001, 0.0000732,
                    'sol_price:test_sol_usdc', 'confirmed', 'recovered'
                )
                """,
                late_sig,
                real_slot + 1,
                real_bt_dt + timedelta(seconds=2),
                pool_addr,
            )

        reb2 = await rebuild_candles_from_db(
            pool_db,
            pool_address=pool_addr,
            since=b5m,
            until=b5m + timedelta(seconds=300),
            source="derived",
            reason="reorg_rebuild",
        )
        assert reb2["onchain_candles_1m"]["revised"] == 1
        assert reb2["onchain_candles_5m"]["revised"] == 1

        # 8. Simulate slot discontinuity overlapping bucket -> writes collector_gaps & marks candles incomplete
        gap_bmeta = _make_bmeta_update_frame(real_slot + 40, real_slot + 39, real_bt_sec + 16)
        await ing._handle_update(gap_bmeta)
        assert ing.gap_count_total == 1

        async with pool_db.acquire() as conn:
            gap_row = await conn.fetchrow(
                "SELECT source, channel_or_sub, severity FROM collector_gaps WHERE source = 'yellowstone' AND channel_or_sub = $1",
                f"slots:{real_slot + 1}-{real_slot + 39}",
            )
            assert gap_row is not None
            assert gap_row["severity"] == "critical"

            c1_row = await conn.fetchrow(
                "SELECT is_complete, trade_count FROM onchain_candles_1m WHERE pool_address = $1 AND bucket_start = $2",
                pool_addr,
                b1m,
            )
            assert c1_row["is_complete"] is False
            assert c1_row["trade_count"] == 2

            rev_cnt = await conn.fetchval(
                "SELECT count(*) FROM onchain_candle_revisions WHERE pool_address = $1",
                pool_addr,
            )
            # 2 revisions from reorg_rebuild (1m+5m) + 2 revisions from yellowstone_slot_gap (1m+5m)
            assert rev_cnt == 4

        # 9. Fast dynamic pool discovery pushes updated SubscribeRequest immediately
        new_pool = "NewDiscovPoo11111111111111111111111111111111"
        added = await ing.add_discovered_pool(new_pool)
        assert added is True
        assert new_pool in ing._pool_allowlist
        assert not ing._req_queue.empty()
    finally:
        async with pool_db.acquire() as conn:
            await conn.execute("DELETE FROM swap_events WHERE signature IN ($1, $2)", real_sig, late_sig)
            await conn.execute("DELETE FROM onchain_candles_1m WHERE pool_address = $1", pool_addr)
            await conn.execute("DELETE FROM onchain_candles_5m WHERE pool_address = $1", pool_addr)
            await conn.execute("DELETE FROM onchain_candle_revisions WHERE pool_address = $1", pool_addr)
            await conn.execute("DELETE FROM stream_checkpoints WHERE stream_name = $1", test_stream)
            await conn.execute("DELETE FROM pool_state_observations WHERE pool_address = $1", pool_addr)
            await conn.execute(
                "DELETE FROM collector_gaps WHERE source = 'yellowstone' AND channel_or_sub = $1",
                f"slots:{real_slot + 1}-{real_slot + 39}",
            )
        await pool_db.close()
