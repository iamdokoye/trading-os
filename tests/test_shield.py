"""Tests for packages/shield feature extraction, logistic fitting, and online scoring."""
from __future__ import annotations

import numpy as np
from packages.shield.scorer import PredictiveShield
from packages.shield.trainer import (
    FEATURE_NAMES,
    compute_roc_auc,
    compute_weight_deltas,
    extract_metadata_features,
    fit_l2_logistic,
    merge_prediction_metadata,
    predict_logistic,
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
