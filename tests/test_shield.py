"""Tests for packages/shield feature extraction, logistic fitting, and online scoring."""
from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone

import numpy as np
from packages.shield.scorer import PredictiveShield
from packages.shield.trainer import (
    FEATURE_NAMES,
    compute_roc_auc,
    compute_weight_deltas,
    extract_metadata_features,
    fit_gbdt,
    fit_l2_logistic,
    merge_prediction_metadata,
    predict_head,
    predict_logistic,
)
from scripts.backtest_snipe import (
    V4_RULES,
    V5_RULES,
    passes_entry_filter,
    simulate_snipe_trade,
    summarize_trades,
)


def test_metadata_features_detect_spoof_and_hype():
    clean = extract_metadata_features("BONK", "Bonk Inu", {"info": {"socials": [{"url": "https://x.com/bonk"}]}}, 0)
    assert clean["has_socials"] == 1.0
    assert clean["has_unicode_spoof"] == 0.0
    assert clean["symbol_hype_score"] >= 1.0

    # Cyrillic 'О' lookalike spoof mixed with Latin
    spoof = extract_metadata_features("SОL", "Fake Sol", {}, copycat_count=7)
    assert spoof["has_unicode_spoof"] == 1.0
    assert spoof["copycat_ticker_count"] == 7.0
    assert spoof["has_socials"] == 0.0

    # Legitimate CJK / accented meme ticker should NOT be flagged as homoglyph spoof
    legit_non_ascii = extract_metadata_features("NEKO猫", "Café Cat", {}, copycat_count=0)
    assert legit_non_ascii["has_unicode_spoof"] == 0.0


def test_fit_l2_logistic_learns_separable_signal():
    rng = np.random.default_rng(42)
    n = 300
    X = rng.normal(size=(n, len(FEATURE_NAMES)))
    # True risk signal driven by features 0 and 1
    logits = 2.5 * X[:, 0] - 2.0 * X[:, 1]
    probs = 1.0 / (1.0 + np.exp(-logits))
    y = (rng.random(n) < probs).astype(float)

    head = fit_l2_logistic(X[:210], y[:210], l2_reg=0.5, epochs=400)
    preds = predict_logistic(head, X[210:])
    auc = compute_roc_auc(y[210:], preds)
    assert auc > 0.85


def test_predictive_shield_scores_loaded_or_fallback(tmp_path):
    shield = PredictiveShield(model_path=tmp_path / "nonexistent.json")
    feats = {name: 0.0 for name in FEATURE_NAMES}
    feats["log_liq_usd"] = 8.0  # ~$2,980
    res = shield.score(feats)
    assert 0.0 <= res["p_rug"] <= 1.0
    assert 0.0 <= res["p_dump_5m"] <= 1.0
    assert 0.0 <= res["p_winner_2x"] <= 1.0


def test_compute_weight_deltas_ranks_largest_changes():
    old_heads = {"is_rug": {"weights": [0.1, -0.5] + [0.0] * (len(FEATURE_NAMES) - 2)}}
    new_heads = {"is_rug": {"weights": [0.9, -0.4] + [0.0] * (len(FEATURE_NAMES) - 2)}}
    deltas = compute_weight_deltas(old_heads, new_heads, top_k=2)
    assert deltas["is_rug"][0]["feature"] == FEATURE_NAMES[0]
    assert deltas["is_rug"][0]["delta"] == 0.8
    assert deltas["is_rug"][1]["feature"] == FEATURE_NAMES[1]


def test_merge_prediction_metadata_backfills_missing_ws_fields():
    # Simulate PumpPortal migration lacking symbol/name/socials at registration time
    empty_meta = extract_metadata_features(None, None, {}, copycat_count=0)
    assert empty_meta == {
        "has_socials": 0.0,
        "has_unicode_spoof": 0.0,
        "copycat_ticker_count": 0.0,
        "symbol_hype_score": 0.0,
    }
    pred_feats = {
        "has_socials": 1.0,
        "has_unicode_spoof": 1.0,
        "copycat_ticker_count": 4.0,
        "symbol_hype_score": 2.0,
    }
    merged = merge_prediction_metadata(empty_meta, pred_feats)
    assert merged == pred_feats


def test_gbdt_learns_nonlinear_interaction_and_scorer_evaluates_v3_artifact(tmp_path):
    rng = np.random.default_rng(7)
    n = 400
    X = rng.normal(size=(n, len(FEATURE_NAMES)))
    # Non-monotonic sweet-spot band + interaction (e.g. organic fill timing band + healthy avg tx size)
    # where a linear logistic model cannot separate both tails simultaneously, while GBDT nails it.
    y = ((X[:, 0] > -0.9) & (X[:, 0] < 0.9) & (X[:, 1] > -0.4)).astype(float)

    lin_head = fit_l2_logistic(X[:280], y[:280])
    gbdt_head = fit_gbdt(X[:280], y[:280], n_trees=35, max_depth=3, learning_rate=0.12)
    lin_auc = compute_roc_auc(y[280:], predict_head(lin_head, X[280:]))
    gbdt_auc = compute_roc_auc(y[280:], predict_head(gbdt_head, X[280:]))
    assert gbdt_auc > 0.88
    assert gbdt_auc > lin_auc + 0.15

    # Verify PredictiveShield scores a schema v3 GBDT artifact including is_winner_30pct_30m
    artifact = {
        "schema_version": 3,
        "model_version": "shield-test-v3",
        "feature_names": FEATURE_NAMES,
        "heads": {
            "is_rug": gbdt_head,
            "is_dump_5m": gbdt_head,
            "is_winner_2x": gbdt_head,
            "is_winner_30pct_30m": gbdt_head,
        },
    }
    model_file = tmp_path / "champion.json"
    model_file.write_text(json.dumps(artifact))
    shield = PredictiveShield(model_path=model_file)
    feats = {name: 0.0 for name in FEATURE_NAMES}
    feats[FEATURE_NAMES[0]] = 0.0  # inside sweet-spot band
    feats[FEATURE_NAMES[1]] = 1.0  # above threshold
    res = shield.score(feats)
    assert res["model_version"] == "shield-test-v3"
    assert res["p_rug"] > 0.70
    assert "p_winner_30pct_30m" in res and res["p_winner_30pct_30m"] > 0.70


def test_backtest_snipe_v5_blocks_bump_bots_and_locks_breakeven():
    t0 = datetime(2026, 12, 20, 0, 0, 0, tzinfo=timezone.utc)
    bump_snap = {
        "snapshot_at": t0 + timedelta(minutes=2),
        "price_usd": 0.001,
        "liquidity_usd": 30_000.0,
        "volume_5m_usd": 6_000.0,
        "buys_5m": 400,
        "sells_5m": 20,  # avg_tx = $14.3, ratio = 20x -> bump bot!
        "top_10_holder_percent": 20.0,
    }
    assert passes_entry_filter(bump_snap, V4_RULES, curve_fill_sec=120.0) is True
    assert passes_entry_filter(bump_snap, V5_RULES, curve_fill_sec=120.0) is False

    # Sub-20s instant coordinated curve fill blocked in v5
    organic_snap = {
        **bump_snap,
        "volume_5m_usd": 20_000.0,
        "buys_5m": 60,
        "sells_5m": 20,  # avg_tx = $250, ratio = 3x
    }
    assert passes_entry_filter(organic_snap, V5_RULES, curve_fill_sec=10.0) is False
    assert passes_entry_filter(organic_snap, V5_RULES, curve_fill_sec=180.0) is True

    # Reversal from +22% peak: v4 loses ~-10% (floor -8%), v5 locks breakeven (+2%)
    snaps = [
        {"snapshot_at": t0 + timedelta(minutes=2), "price_usd": 1.00, "liquidity_usd": 30_000.0, "buys_5m": 60, "sells_5m": 20, "volume_5m_usd": 20_000.0},
        {"snapshot_at": t0 + timedelta(minutes=3), "price_usd": 1.22, "liquidity_usd": 34_000.0, "buys_5m": 80, "sells_5m": 25, "volume_5m_usd": 25_000.0},
        {"snapshot_at": t0 + timedelta(minutes=4), "price_usd": 1.01, "liquidity_usd": 31_000.0, "buys_5m": 70, "sells_5m": 40, "volume_5m_usd": 22_000.0},
        {"snapshot_at": t0 + timedelta(minutes=5), "price_usd": 0.88, "liquidity_usd": 28_000.0, "buys_5m": 60, "sells_5m": 60, "volume_5m_usd": 20_000.0},
    ]
    t_v4 = simulate_snipe_trade(snaps, 0, V4_RULES, mint="M1", symbol="REV", migrated_at=t0)
    t_v5 = simulate_snipe_trade(snaps, 0, V5_RULES, mint="M1", symbol="REV", migrated_at=t0)
    assert t_v4.net_pnl_pct < -8.0
    assert t_v5.net_pnl_pct > -2.0
    assert t_v5.pnl_sol > t_v4.pnl_sol
    summary = summarize_trades([t_v5])
    assert summary["n"] == 1
