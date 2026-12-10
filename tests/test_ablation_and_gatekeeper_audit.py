from datetime import datetime, timedelta, timezone

import pandas as pd
import pytest

from packages.shield.gatekeeper_audit import compute_flag_precision
from scripts.compare_strategies_and_model import assert_no_lookahead, compute_ablation_rows


def test_assert_no_lookahead_enforces_trigger_ordering():
    t0 = datetime(2026, 12, 1, 12, 0, tzinfo=timezone.utc)
    bars = pd.DataFrame([
        {"bucket": t0},
        {"bucket": t0 + timedelta(minutes=1)},
        {"bucket": t0 + timedelta(minutes=2)},
    ])

    # Entry at or after trigger passes
    assert_no_lookahead(bars, 1, t0 + timedelta(minutes=1))
    assert_no_lookahead(bars, 2, t0 + timedelta(minutes=1))

    # Entry strictly before trigger fails loudly
    with pytest.raises(ValueError, match="Look-ahead violation"):
        assert_no_lookahead(bars, 0, t0 + timedelta(minutes=1))


def test_compute_ablation_rows_tracks_marginal_deltas():
    stages = [
        ("0. Baseline", [{"r_1x": -0.10, "r_2x": -0.15, "rugged": True}, {"r_1x": 0.10, "r_2x": 0.05, "rugged": False}], []),
        ("1. +SmartExits", [{"r_1x": 0.05, "r_2x": 0.01, "rugged": True}, {"r_1x": 0.15, "r_2x": 0.11, "rugged": False}], []),
        ("2. +ShieldGate", [{"r_1x": 0.15, "r_2x": 0.11, "rugged": False}], [{"rugged": True}]),
    ]
    rows = compute_ablation_rows(stages)
    assert len(rows) == 3
    assert rows[0]["delta_1x"] is None
    assert rows[0]["mean_1x"] == pytest.approx(0.0)
    assert rows[1]["mean_1x"] == pytest.approx(10.0)
    assert rows[1]["delta_1x"] == pytest.approx(10.0)
    assert rows[2]["mean_1x"] == pytest.approx(15.0)
    assert rows[2]["delta_1x"] == pytest.approx(5.0)
    assert rows[2]["blocked"] == 1


def test_compute_flag_precision_identifies_true_rugs_and_false_positives():
    audits = [
        {
            "mint_address": "MintA",
            "audited_at_iso": "2026-12-01T10:00:00+00:00",
            "passed": False,
            "failure_flags": ["honeypot"],
            "warning_flags": [],
        },
        {
            "mint_address": "MintB",
            "audited_at_iso": "2026-12-01T11:00:00+00:00",
            "passed": False,
            "failure_flags": ["pool_too_young"],
            "warning_flags": ["rugcheck_unindexed"],
        },
        {
            "mint_address": "MintC",
            "audited_at_iso": "2026-12-01T12:00:00+00:00",
            "passed": True,
            "failure_flags": [],
            "warning_flags": [],
        },
    ]
    outcomes = {
        ("MintA", "2026-12-01T10:00:00+00:00"): {"min_liq_ratio": 0.10, "max_price_ratio": 0.15},  # rugged
        ("MintB", "2026-12-01T11:00:00+00:00"): {"min_liq_ratio": 1.10, "max_price_ratio": 1.80},  # false pos winner
        ("MintC", "2026-12-01T12:00:00+00:00"): {"min_liq_ratio": 0.95, "max_price_ratio": 1.10},  # clean pass
    }

    report = compute_flag_precision(audits, outcomes)
    assert report["baseline"]["passed_rug_rate"] == 0.0
    assert report["baseline"]["rejected_rug_rate"] == 0.5

    by_flag = {f["flag"]: f for f in report["flags"]}
    assert by_flag["honeypot"]["rug_precision"] == 1.0
    assert by_flag["honeypot"]["lift_vs_passed"] == 1.0
    assert by_flag["pool_too_young"]["rug_precision"] == 0.0
    assert by_flag["pool_too_young"]["false_pos_winner_rate"] == 1.0
