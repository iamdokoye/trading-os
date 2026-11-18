"""Unit tests for packages/recorder/swap_decoder.py using real mainnet fixtures.

Verifies:
  - Golden output parity across PumpSwap, Raydium CPMM, and Meteora DLMM fixtures.
  - Cross-check against GeckoTerminal /pools/{pool}/trades (< 0.5% tolerance on every fixture).
  - Exclusion of failed transactions.
  - Explicit logging and counting of unsupported DEX programs (Raydium AMM v4,
    Raydium CLMM, Meteora DAMM v2).
  - Deterministic ordering by (slot, tx_index, instruction_index, event_index).
  - Live Yellowstone gRPC protobuf parity with RPC JSON.
  - Configurable SOL/USD pricing source provenance and Raydium CPMM log-stack isolation.
"""
from __future__ import annotations

import base64
import copy
import json
import logging
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pytest

from packages.recorder.swap_decoder import (
    METEORA_DAMM_V2_PROGRAM_ID,
    METEORA_DLMM_PROGRAM_ID,
    PUMPSWAP_PROGRAM_ID,
    RAYDIUM_AMM_V4_PROGRAM_ID,
    RAYDIUM_CLMM_PROGRAM_ID,
    RAYDIUM_CPMM_PROGRAM_ID,
    WSOL_MINT,
    SolPriceQuote,
    SwapEvent,
    decode_transaction,
    fixed_sol_price,
    sort_swap_events,
    yellowstone_tx_to_dict,
)

FIXTURES_DIR = Path(__file__).resolve().parent / "fixtures"
RECV_AT = datetime(2026, 11, 17, 21, 10, 0, tzinfo=timezone.utc)


def _load_json(name: str) -> Any:
    return json.loads((FIXTURES_DIR / name).read_text())


@pytest.mark.parametrize(
    ("venue", "fixture_file", "expected_program"),
    [
        ("pumpswap", "pumpswap_fixtures.json", PUMPSWAP_PROGRAM_ID),
        ("raydium_cpmm", "raydium_cpmm_fixtures.json", RAYDIUM_CPMM_PROGRAM_ID),
        ("meteora_dlmm", "meteora_dlmm_fixtures.json", METEORA_DLMM_PROGRAM_ID),
    ],
)
def test_venue_fixtures_match_golden_and_geckoterminal(
    venue: str, fixture_file: str, expected_program: str
) -> None:
    fixtures = _load_json(fixture_file)
    golden_list = _load_json("golden_expected.json")[venue]
    assert len(fixtures) == len(golden_list) and len(fixtures) >= 4

    for idx, (fx, golden) in enumerate(zip(fixtures, golden_list)):
        gt = fx["gt_trade"]
        sol_usd = golden["sol_usd_ref"]
        sol_provider = fixed_sol_price(sol_usd, source="gt_trade_ref") if sol_usd else None

        res = decode_transaction(
            fx["raw_tx"],
            tx_index=idx,
            received_at=RECV_AT,
            sol_price=sol_provider,
            commitment="confirmed",
        )
        assert not res.skipped_failed
        assert res.unsupported_programs == golden["unsupported_programs"]
        assert len(res.events) == len(golden["events"])

        # 1. Exact golden field assertions
        for ev, exp in zip(res.events, golden["events"]):
            assert ev.signature == exp["signature"]
            assert ev.slot == exp["slot"]
            assert ev.tx_index == exp["tx_index"]
            assert ev.instruction_index == exp["instruction_index"]
            assert ev.event_index == exp["event_index"]
            assert (ev.block_time.isoformat() if ev.block_time else None) == exp["block_time"]
            assert ev.received_at == RECV_AT
            assert ev.pool_address == exp["pool_address"]
            assert ev.program_id == expected_program
            assert ev.base_mint == exp["base_mint"]
            assert ev.quote_mint == exp["quote_mint"]
            assert ev.side == exp["side"]
            assert ev.base_amount == pytest.approx(exp["base_amount"], rel=1e-12)
            assert ev.quote_amount == pytest.approx(exp["quote_amount"], rel=1e-12)
            assert ev.price_quote == pytest.approx(exp["price_quote"], rel=1e-12)
            assert ev.price_usd == pytest.approx(exp["price_usd"], rel=1e-12)
            assert ev.price_usd_source == exp["price_usd_source"]
            assert ev.commitment == "confirmed"

        # 2. Cross-check against GeckoTerminal /pools/{pool}/trades (< 0.5% tolerance)
        gt_kind = gt["kind"]
        from_amt = float(gt["from_token_amount"])
        to_amt = float(gt["to_token_amount"])
        if gt_kind == "buy":
            gt_base_amt, gt_quote_amt = to_amt, from_amt
            gt_price_usd = float(gt["price_to_in_usd"])
        else:
            gt_base_amt, gt_quote_amt = from_amt, to_amt
            gt_price_usd = float(gt["price_from_in_usd"])
        gt_price_quote = gt_quote_amt / gt_base_amt

        pool_side_events = [
            ev
            for ev in res.events
            if ev.pool_address == fx["pool_address"] and ev.side == gt_kind
        ]
        assert pool_side_events, f"No decoded {gt_kind} event for pool {fx['pool_address']}"

        # For transactions with multiple swaps on the same pool/side (e.g. two buys in one tx),
        # pick the event whose executed base_amount matches the GT trade record.
        best_ev = min(pool_side_events, key=lambda e: abs(e.base_amount - gt_base_amt))
        pq_diff_pct = abs(best_ev.price_quote - gt_price_quote) / gt_price_quote * 100.0
        assert pq_diff_pct < 0.5, f"{venue}[{idx}] price_quote mismatch {pq_diff_pct:.4f}%"
        assert best_ev.price_usd is not None
        pusd_diff_pct = abs(best_ev.price_usd - gt_price_usd) / gt_price_usd * 100.0
        assert pusd_diff_pct < 0.5, f"{venue}[{idx}] price_usd mismatch {pusd_diff_pct:.4f}%"


def test_failed_transaction_is_excluded() -> None:
    edges = _load_json("edge_case_fixtures.json")
    failed_tx = edges["failed_tx"]["raw_tx"]
    res = decode_transaction(failed_tx, received_at=RECV_AT, commitment="confirmed")
    assert res.skipped_failed is True
    assert res.events == []
    assert res.unsupported_program_total == 0


@pytest.mark.parametrize(
    ("fixture_key", "program_id"),
    [
        ("raydium_amm_v4", RAYDIUM_AMM_V4_PROGRAM_ID),
        ("raydium_clmm", RAYDIUM_CLMM_PROGRAM_ID),
        ("meteora_damm_v2", METEORA_DAMM_V2_PROGRAM_ID),
    ],
)
def test_unsupported_programs_logged_and_counted(
    fixture_key: str, program_id: str, caplog: pytest.LogCaptureFixture
) -> None:
    edges = _load_json("edge_case_fixtures.json")
    raw_tx = edges[fixture_key]["raw_tx"]
    with caplog.at_level(logging.INFO, logger="recorder.swap_decoder"):
        res = decode_transaction(raw_tx, received_at=RECV_AT, commitment="confirmed")
    assert res.skipped_failed is False
    assert res.events == []
    assert res.unsupported_programs.get(program_id, 0) >= 1
    assert any("unsupported_program=" in rec.message and program_id in rec.message for rec in caplog.records)


def test_deterministic_ordering_ignores_arrival_order() -> None:
    # Multi-swap real tx (contains swaps at ix=2 and ix=6)
    cpmm_fixtures = _load_json("raydium_cpmm_fixtures.json")
    multi_tx = cpmm_fixtures[0]["raw_tx"]
    res = decode_transaction(multi_tx, tx_index=5, received_at=RECV_AT)
    assert len(res.events) == 2
    assert [ev.instruction_index for ev in res.events] == [2, 6]

    # Build a shuffled batch across slots, tx_index, instruction_index, event_index
    base = res.events[0]

    def _mk(slot: int, txi: int, ixi: int, evi: int) -> SwapEvent:
        return SwapEvent(
            signature=f"sig_{slot}_{txi}_{ixi}_{evi}",
            slot=slot,
            tx_index=txi,
            instruction_index=ixi,
            event_index=evi,
            block_time=base.block_time,
            received_at=RECV_AT,
            pool_address=base.pool_address,
            program_id=base.program_id,
            base_mint=base.base_mint,
            quote_mint=base.quote_mint,
            side=base.side,
            base_amount=base.base_amount,
            quote_amount=base.quote_amount,
            price_quote=base.price_quote,
            price_usd=base.price_usd,
            price_usd_source=base.price_usd_source,
            commitment="confirmed",
        )

    arrival = [
        _mk(101, 0, 1, 0),
        _mk(100, 2, 1, 1),
        _mk(100, 2, 1, 0),
        _mk(100, 1, 4, 0),
        _mk(100, 2, 0, 0),
    ]
    ordered = sort_swap_events(arrival)
    assert [(e.slot, e.tx_index, e.instruction_index, e.event_index) for e in ordered] == [
        (100, 1, 4, 0),
        (100, 2, 0, 0),
        (100, 2, 1, 0),
        (100, 2, 1, 1),
        (101, 0, 1, 0),
    ]


def test_yellowstone_protobuf_parity_with_rpc_json() -> None:
    fx = _load_json("yellowstone_pb_fixture.json")
    pb_bytes = base64.b64decode(fx["update_tx_b64"])
    bt = fx["rpc_tx"]["blockTime"]

    pb_dict = yellowstone_tx_to_dict(pb_bytes, block_time=bt)
    assert pb_dict["tx_index"] == 114

    res_pb = decode_transaction(
        pb_dict, received_at=RECV_AT, sol_price=73.2, commitment="confirmed"
    )
    res_rpc = decode_transaction(
        fx["rpc_tx"],
        tx_index=pb_dict["tx_index"],
        received_at=RECV_AT,
        sol_price=73.2,
        commitment="confirmed",
    )
    assert len(res_pb.events) == 1
    assert res_pb.events == res_rpc.events


def test_sol_price_source_is_configurable_and_marked() -> None:
    ps_tx = _load_json("pumpswap_fixtures.json")[0]["raw_tx"]
    dlmm_tx = _load_json("meteora_dlmm_fixtures.json")[0]["raw_tx"]

    # Without SOL price configured: WSOL-quoted pool yields price_usd=None, USDC pool still prices in USD
    res_no_sol = decode_transaction(ps_tx, received_at=RECV_AT, sol_price=None)
    assert res_no_sol.events[0].quote_mint == WSOL_MINT
    assert res_no_sol.events[0].price_usd is None
    assert res_no_sol.events[0].price_usd_source == "unavailable"

    res_usdc = decode_transaction(dlmm_tx, received_at=RECV_AT, sol_price=None)
    assert res_usdc.events[0].price_usd == pytest.approx(res_usdc.events[0].price_quote)
    assert res_usdc.events[0].price_usd_source == "stablecoin_quote"

    # With custom provider: provenance tag is preserved
    def _custom_provider(_bt: datetime | None) -> SolPriceQuote:
        return SolPriceQuote(price_usd=150.0, source="pyth_sol_usd")

    res_custom = decode_transaction(ps_tx, received_at=RECV_AT, sol_price=_custom_provider)
    ev = res_custom.events[0]
    assert ev.price_usd == pytest.approx(ev.price_quote * 150.0)
    assert ev.price_usd_source == "sol_price:pyth_sol_usd"


def test_cpmm_log_stack_ignores_other_program_swap_event_discriminator() -> None:
    """Inject a colliding SwapEvent log under Raydium CLMM and verify CPMM decoder ignores it."""
    cpmm_tx = copy.deepcopy(_load_json("raydium_cpmm_fixtures.json")[3]["raw_tx"])
    logs = list(cpmm_tx["meta"]["logMessages"])
    # Grab the real CPMM Program data line and replay it under an unrelated program's call stack
    # both as a nested CPI (invoke [2]) and as a trailing top-level instruction (invoke [1]).
    data_line = next(lg for lg in logs if lg.startswith("Program data: "))
    first_invoke_idx = next(i for i, lg in enumerate(logs) if "invoke [1]" in lg)
    nested_collision = [
        f"Program {RAYDIUM_CLMM_PROGRAM_ID} invoke [2]",
        data_line,
        f"Program {RAYDIUM_CLMM_PROGRAM_ID} success",
    ]
    trailing_collision = [
        f"Program {RAYDIUM_CLMM_PROGRAM_ID} invoke [1]",
        data_line,
        f"Program {RAYDIUM_CLMM_PROGRAM_ID} success",
    ]
    cpmm_tx["meta"]["logMessages"] = (
        logs[: first_invoke_idx + 1]
        + nested_collision
        + logs[first_invoke_idx + 1 :]
        + trailing_collision
    )

    res = decode_transaction(cpmm_tx, received_at=RECV_AT, sol_price=73.17)
    # Only the genuine Raydium CPMM event should decode (1 event, not 3)
    assert len(res.events) == 1
    assert res.events[0].program_id == RAYDIUM_CPMM_PROGRAM_ID


def test_pool_allowlist_filters_events() -> None:
    ps_fx = _load_json("pumpswap_fixtures.json")[0]
    res_in = decode_transaction(
        ps_fx["raw_tx"], received_at=RECV_AT, pool_allowlist={ps_fx["pool_address"]}
    )
    res_out = decode_transaction(
        ps_fx["raw_tx"], received_at=RECV_AT, pool_allowlist={"11111111111111111111111111111111"}
    )
    assert len(res_in.events) == 1
    assert res_out.events == []
