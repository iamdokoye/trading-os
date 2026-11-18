"""Phase 4 tests for packages/recorder/reserves.py.

Verifies:
  - Reserve extraction from real mainnet transactions for PumpSwap, Raydium CPMM,
    and explicit 'unsupported' + active_bin_id for Meteora DLMM.
  - Constant-product fill simulation tested directly against actual executed
    mainnet swaps on PumpSwap (virtual reserves caveat) and Raydium CPMM
    (Token-2022 3% transfer fee + uncollected vault fee caveat).
  - End-to-end point-in-time DB lookup in simulate_fill(pool, side, notional_sol, at_time).
"""
from __future__ import annotations

import base64
import json
import struct
from datetime import datetime, timedelta, timezone
from pathlib import Path

import asyncpg
import pytest

from packages.recorder.config import config
from packages.recorder.db import insert_pool_state_observations
from packages.recorder.reserves import (
    extract_reserve_observations,
    simulate_constant_product_fill,
    simulate_fill,
)
from packages.recorder.swap_decoder import (
    ANCHOR_EVENT_IX_TAG,
    PUMPSWAP_BUY_EVENT_DISC,
    PUMPSWAP_PROGRAM_ID,
    PUMPSWAP_SELL_EVENT_DISC,
    RAYDIUM_CPMM_SWAP_EVENT_DISC,
    _extract_account_keys,
    _ix_program_id,
    b58decode,
    decode_transaction,
)

FIXTURES_DIR = Path(__file__).resolve().parent / "fixtures"
RECV_AT = datetime(2026, 11, 17, 21, 10, 0, tzinfo=timezone.utc)


def _load(name: str):
    return json.loads((FIXTURES_DIR / name).read_text())


def test_extract_reserves_pumpswap_cpmm_and_dlmm_unsupported() -> None:
    # 1. PumpSwap: records effective curve reserves (incl. V2 virtual quote reserve) + raw vault balances
    ps_tx = _load("pumpswap_fixtures.json")[0]["raw_tx"]
    ps_res = decode_transaction(ps_tx, received_at=RECV_AT, sol_price=73.2)
    ps_obs = extract_reserve_observations(ps_tx, ps_res, source="live")
    assert len(ps_obs) == 1
    o = ps_obs[0]
    assert o.reserve_status == "ok"
    assert o.active_bin_id is None
    assert o.base_reserve is not None and o.base_reserve > 0
    assert o.quote_reserve is not None and o.vault_quote_reserve is not None
    # PumpSwap V2 virtual quote reserve makes effective quote reserve > raw vault balance
    assert o.quote_reserve > o.vault_quote_reserve

    # 2. Raydium CPMM: records curve reserves + raw vault balances (vault > curve due to uncollected fees)
    cpmm_tx = _load("raydium_cpmm_fixtures.json")[3]["raw_tx"]
    cpmm_res = decode_transaction(cpmm_tx, received_at=RECV_AT, sol_price=73.17)
    cpmm_obs = extract_reserve_observations(cpmm_tx, cpmm_res, source="live")
    assert len(cpmm_obs) == 1
    co = cpmm_obs[0]
    assert co.reserve_status == "ok"
    assert co.base_reserve is not None and co.vault_base_reserve is not None
    assert co.quote_reserve is not None and co.vault_quote_reserve is not None
    assert co.vault_quote_reserve >= co.quote_reserve

    # 3. Meteora DLMM: explicitly records reserve_status='unsupported' while preserving active_bin_id
    dlmm_tx = _load("meteora_dlmm_fixtures.json")[0]["raw_tx"]
    dlmm_res = decode_transaction(dlmm_tx, received_at=RECV_AT)
    dlmm_obs = extract_reserve_observations(dlmm_tx, dlmm_res, source="live")
    assert len(dlmm_obs) == 1
    do = dlmm_obs[0]
    assert do.reserve_status == "unsupported"
    assert do.base_reserve is None
    assert do.quote_reserve is None
    assert do.active_bin_id == -6540


def test_simulate_fill_matches_actual_pumpswap_swaps_and_shows_virtual_reserve_caveat() -> None:
    """Compare constant-product fill model against 5 real mainnet PumpSwap buys & sells."""
    cases = [("yellowstone_pb", _load("yellowstone_pb_fixture.json")["rpc_tx"])]
    for idx, fx in enumerate(_load("pumpswap_fixtures.json")):
        cases.append((f"ps[{idx}]", fx["raw_tx"]))

    for label, tx in cases:
        res = decode_transaction(tx, received_at=RECV_AT, sol_price=73.2)
        ev = res.events[0]
        accs = _extract_account_keys(tx)

        pl = None
        for grp in tx["meta"]["innerInstructions"]:
            for ix in grp["instructions"]:
                if _ix_program_id(ix, accs) == PUMPSWAP_PROGRAM_ID:
                    raw = b58decode(ix["data"])
                    if raw.startswith(ANCHOR_EVENT_IX_TAG) and raw[8:16] in (
                        PUMPSWAP_BUY_EVENT_DISC,
                        PUMPSWAP_SELL_EVENT_DISC,
                    ):
                        pl = raw[16:]
        assert pl is not None
        vals = struct.unpack_from("<q13Q", pl, 0)
        pre_b = vals[5] / 1e6
        pre_q_real = vals[6] / 1e9
        v_q = struct.unpack_from("<Q", pl, len(pl) - 57)[0] / 1e9
        pre_q_eff = pre_q_real + v_q

        if ev.side == "buy":
            fee_bps = float(vals[8])
            sim_eff = simulate_constant_product_fill(
                pre_b, pre_q_eff, "buy", ev.quote_amount, fee_bps=fee_bps
            )
            sim_vault_only = simulate_constant_product_fill(
                pre_b, pre_q_real, "buy", ev.quote_amount, fee_bps=fee_bps
            )
        else:
            actual_fee_bps = (vals[7] - vals[13]) / vals[7] * 10_000.0
            notional_sol = ev.base_amount * (pre_q_eff / pre_b)
            sim_eff = simulate_constant_product_fill(
                pre_b, pre_q_eff, "sell", notional_sol, fee_bps=actual_fee_bps, fee_on="output"
            )
            sim_vault_only = simulate_constant_product_fill(
                pre_b,
                pre_q_real,
                "sell",
                ev.base_amount * (pre_q_real / pre_b),
                fee_bps=actual_fee_bps,
                fee_on="output",
            )

        err_eff_bps = abs(sim_eff.execution_price_quote - ev.price_quote) / ev.price_quote * 10_000.0
        err_vault_bps = (
            abs(sim_vault_only.execution_price_quote - ev.price_quote) / ev.price_quote * 10_000.0
        )
        # Effective reserves (vault + virtual quote reserve) match actual execution within < 1 bp!
        assert err_eff_bps < 1.0, f"{label} effective-reserve error {err_eff_bps:.3f} bps >= 1 bp"
        # Raw vault-only reserves diverge dramatically (> 1,500 bps) on PumpSwap V2 virtual-reserve pools
        assert err_vault_bps > 1500.0


def test_simulate_fill_matches_actual_raydium_cpmm_token2022_swap() -> None:
    """Test Raydium CPMM constant-product model against a real Token-2022 3%-transfer-fee swap."""
    tx = _load("raydium_cpmm_fixtures.json")[3]["raw_tx"]
    res = decode_transaction(tx, received_at=RECV_AT, sol_price=73.17)
    ev = res.events[0]

    swap_event_payload = None
    for lg in tx["meta"]["logMessages"]:
        if lg.startswith("Program data: "):
            raw = base64.b64decode(lg[14:])
            if raw[:8] == RAYDIUM_CPMM_SWAP_EVENT_DISC:
                swap_event_payload = raw[40:]
                break
    assert swap_event_payload is not None
    ivb, ovb, ia, _oa, itf, _otf, _bi = struct.unpack_from("<6Q?", swap_event_payload, 0)

    pre_base = ivb / 1e6
    pre_quote = ovb / 1e9
    tf_bps = itf / (ia + itf) * 10_000.0  # 300.0 bps (3% Token-2022 transfer fee)
    assert tf_bps == pytest.approx(300.0, abs=0.5)

    notional_sol = ev.base_amount * (pre_quote / pre_base)
    sim_with_tf = simulate_constant_product_fill(
        pre_base, pre_quote, "sell", notional_sol, fee_bps=25.0, token_transfer_fee_bps=tf_bps, fee_on="input"
    )
    sim_without_tf = simulate_constant_product_fill(
        pre_base, pre_quote, "sell", notional_sol, fee_bps=25.0, token_transfer_fee_bps=0.0, fee_on="input"
    )

    err_with_bps = abs(sim_with_tf.execution_price_quote - ev.price_quote) / ev.price_quote * 10_000.0
    err_without_bps = abs(sim_without_tf.execution_price_quote - ev.price_quote) / ev.price_quote * 10_000.0
    # Including Token-2022 transfer fee matches actual mainnet swap within ~5 bps (pool trade fee tier)
    assert err_with_bps < 10.0
    # Omitting Token-2022 transfer fee understates cost by > 300 bps
    assert err_without_bps > 300.0


@pytest.mark.asyncio
async def test_simulate_fill_db_point_in_time_and_dlmm_unsupported() -> None:
    """Verify async simulate_fill(pool, side, notional_sol, at_time) against live PostgreSQL."""
    db_pool = await asyncpg.create_pool(dsn=config.database_url, min_size=1, max_size=2)
    cp_pool = "TestP4CpPoo111111111111111111111111111111111"
    dlmm_pool = "TestP4D1mmP111111111111111111111111111111111"
    t1 = datetime(2026, 11, 18, 5, 0, 0, tzinfo=timezone.utc)
    t2 = datetime(2026, 11, 18, 5, 5, 0, tzinfo=timezone.utc)

    try:
        obs_rows = [
            {
                "pool_address": cp_pool,
                "observed_at": t1,
                "slot": 470700001,
                "base_reserve": 1_000_000.0,
                "quote_reserve": 50.0,
                "reserve_status": "ok",
                "active_bin_id": None,
                "source": "live",
            },
            {
                "pool_address": cp_pool,
                "observed_at": t2,
                "slot": 470700100,
                "base_reserve": 1_000_000.0,
                "quote_reserve": 100.0,
                "reserve_status": "ok",
                "active_bin_id": None,
                "source": "live",
            },
            {
                "pool_address": dlmm_pool,
                "observed_at": t1,
                "slot": 470700001,
                "base_reserve": None,
                "quote_reserve": None,
                "reserve_status": "unsupported",
                "active_bin_id": -6540,
                "source": "live",
            },
        ]
        assert await insert_pool_state_observations(db_pool, obs_rows, source="live") == 3

        # 1. Before first observation -> no_observation (never peeks into future!)
        r_before = await simulate_fill(cp_pool, "buy", 1.0, t1 - timedelta(seconds=1), db_pool=db_pool)
        assert r_before.supported is False
        assert r_before.status == "no_observation"

        # 2. Between t1 and t2 -> strictly uses t1 reserves (50 SOL), NOT t2 (100 SOL)
        r_t1 = await simulate_fill(cp_pool, "buy", 1.0, t1 + timedelta(minutes=2), db_pool=db_pool, fee_bps=25.0)
        assert r_t1.supported is True
        assert r_t1.status == "ok"
        assert r_t1.quote_reserve == pytest.approx(50.0)
        assert r_t1.pure_slippage_pct == pytest.approx(2.0, rel=1e-6)  # 1 / 50 = 2.0%
        assert r_t1.price_impact_pct is not None and r_t1.price_impact_pct > r_t1.pure_slippage_pct

        # 3. At/after t2 -> uses deeper 100 SOL reserves -> lower impact than at t1, monotonic with size
        r_t2_small = await simulate_fill(cp_pool, "buy", 1.0, t2 + timedelta(seconds=10), db_pool=db_pool, fee_bps=25.0)
        r_t2_large = await simulate_fill(cp_pool, "buy", 5.0, t2 + timedelta(seconds=10), db_pool=db_pool, fee_bps=25.0)
        assert r_t2_small.quote_reserve == pytest.approx(100.0)
        assert r_t2_small.pure_slippage_pct == pytest.approx(1.0, rel=1e-6)  # 1 / 100 = 1.0%
        assert r_t2_large.price_impact_pct > r_t2_small.price_impact_pct

        # 4. Meteora DLMM pool -> explicit unsupported with active_bin_id preserved
        r_dlmm = await simulate_fill(dlmm_pool, "buy", 1.0, t2, db_pool=db_pool)
        assert r_dlmm.supported is False
        assert r_dlmm.status == "unsupported"
        assert r_dlmm.active_bin_id == -6540
    finally:
        async with db_pool.acquire() as conn:
            await conn.execute(
                "DELETE FROM pool_state_observations WHERE pool_address IN ($1, $2)",
                cp_pool,
                dlmm_pool,
            )
        await db_pool.close()
