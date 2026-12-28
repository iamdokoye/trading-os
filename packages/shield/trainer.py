"""Predictive Shield & Self-Learning Champion/Challenger Trainer.

Extracts point-in-time on-chain, orderflow, liquidity, concentration, and token
metadata/description features from recorded `tracked_tokens` + `token_snapshots`,
trains calibrated walk-forward L2 logistic models for:
  - p_rug       : probability of rug / liquidity collapse (<$5k or -75% liq / -80% price)
  - p_dump_5m   : probability of imminent 15m dump (>15% price or liquidity drop)
  - p_winner_2x : probability of achieving >=2x upside before rugging

Strictly uses chronological out-of-sample splits (no random-split future leakage)
and promotes a Challenger model to `champion.json` only if OOS AUC & Brier beat
the existing champion.
"""
from __future__ import annotations

import asyncio
import json
import logging
import math
import os
import re
import unicodedata
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import asyncpg
import numpy as np
import pandas as pd

logger = logging.getLogger("shield.trainer")

DB_URL = os.getenv("DATABASE_URL", "postgresql:///trading_os")
MODELS_DIR = Path(__file__).resolve().parent / "models"
CHAMPION_PATH = MODELS_DIR / "champion.json"

FEATURE_NAMES: list[str] = [
    "log_liq_usd",
    "liq_to_fdv_ratio",
    "liq_change_5m_pct",
    "liq_drawdown_peak_pct",
    "ret_5m_pct",
    "price_drawdown_peak_pct",
    "vol_1h_to_liq_ratio",
    "vol_5m_to_liq_ratio",
    "buys_sells_imbalance",
    "tx_velocity_5m",
    "top_10_holder_pct",
    "mint_revoked",
    "freeze_revoked",
    "lp_burned_or_locked",
    "has_socials",
    "has_unicode_spoof",
    "copycat_ticker_count",
    "symbol_hype_score",
    "log_avg_tx_usd",
    "buy_sell_ratio",
    "log_curve_fill_sec",
    "vel_x_avg_tx",
]

CORE_TARGETS: list[str] = ["is_rug", "is_dump_5m", "is_winner_2x"]
ALL_TARGETS: list[str] = ["is_rug", "is_dump_5m", "is_winner_2x", "is_winner_30pct_30m"]


def _sigmoid(z: np.ndarray) -> np.ndarray:
    z_clipped = np.clip(z, -30.0, 30.0)
    return 1.0 / (1.0 + np.exp(-z_clipped))


def compute_roc_auc(y_true: np.ndarray, y_score: np.ndarray) -> float:
    """Exact rank-based ROC-AUC without requiring scikit-learn."""
    pos = y_true == 1
    neg = y_true == 0
    n_pos = int(pos.sum())
    n_neg = int(neg.sum())
    if n_pos == 0 or n_neg == 0:
        return 0.5
    order = np.argsort(y_score)
    ranks = np.empty_like(order, dtype=float)
    ranks[order] = np.arange(1, len(y_score) + 1)
    # Average ranks for ties
    _, inv, counts = np.unique(y_score, return_inverse=True, return_counts=True)
    if np.any(counts > 1):
        for val_idx in np.where(counts > 1)[0]:
            mask = inv == val_idx
            ranks[mask] = ranks[mask].mean()
    sum_pos_ranks = ranks[pos].sum()
    return float((sum_pos_ranks - n_pos * (n_pos + 1) / 2.0) / (n_pos * n_neg))


def fit_l2_logistic(
    X_train: np.ndarray,
    y_train: np.ndarray,
    l2_reg: float = 1.0,
    lr: float = 0.08,
    epochs: int = 600,
) -> dict[str, Any]:
    """Fits standardized L2 logistic regression via deterministic batch gradient descent."""
    mean = X_train.mean(axis=0)
    std = X_train.std(axis=0)
    std = np.where(std < 1e-6, 1.0, std)
    Xs = (X_train - mean) / std

    n, d = Xs.shape
    w = np.zeros(d, dtype=float)
    pos_rate = float(np.clip(y_train.mean(), 1e-4, 1.0 - 1e-4))
    b = math.log(pos_rate / (1.0 - pos_rate))

    for _ in range(epochs):
        probs = _sigmoid(Xs @ w + b)
        err = probs - y_train
        grad_w = (Xs.T @ err) / n + (l2_reg / n) * w
        grad_b = float(err.mean())
        w -= lr * grad_w
        b -= lr * grad_b

    return {
        "model_type": "logistic",
        "mean": [round(float(v), 6) for v in mean],
        "std": [round(float(v), 6) for v in std],
        "weights": [round(float(v), 6) for v in w],
        "bias": round(float(b), 6),
    }


def _build_gbdt_tree(
    X: np.ndarray,
    grad: np.ndarray,
    hess: np.ndarray,
    indices: np.ndarray,
    depth: int,
    max_depth: int,
    min_samples_leaf: int,
    reg_lambda: float,
    importances: np.ndarray,
) -> dict[str, Any]:
    g_sum = float(grad[indices].sum())
    h_sum = float(hess[indices].sum())
    leaf_val = -g_sum / (h_sum + reg_lambda)
    if depth >= max_depth or len(indices) < 2 * min_samples_leaf:
        return {"v": round(leaf_val, 6)}

    parent_score = (g_sum * g_sum) / (h_sum + reg_lambda)
    best_gain = 1e-6
    best_feat = -1
    best_thr = 0.0
    best_left: np.ndarray | None = None
    best_right: np.ndarray | None = None

    X_sub = X[indices]
    g_sub = grad[indices]
    h_sub = hess[indices]
    n_features = X.shape[1]

    for f in range(n_features):
        col = X_sub[:, f]
        uniq = np.unique(col)
        if len(uniq) <= 1:
            continue
        if len(uniq) > 16:
            thresholds = np.unique(np.quantile(col, np.linspace(0.08, 0.92, 12)))
        else:
            thresholds = (uniq[:-1] + uniq[1:]) * 0.5
        for thr in thresholds:
            left_mask = col <= thr
            n_left = int(left_mask.sum())
            n_right = len(indices) - n_left
            if n_left < min_samples_leaf or n_right < min_samples_leaf:
                continue
            g_l = float(g_sub[left_mask].sum())
            h_l = float(h_sub[left_mask].sum())
            g_r = g_sum - g_l
            h_r = h_sum - h_l
            gain = 0.5 * (
                (g_l * g_l) / (h_l + reg_lambda)
                + (g_r * g_r) / (h_r + reg_lambda)
                - parent_score
            )
            if gain > best_gain:
                best_gain = gain
                best_feat = f
                best_thr = float(thr)
                best_left = indices[left_mask]
                best_right = indices[~left_mask]

    if best_feat < 0 or best_left is None or best_right is None:
        return {"v": round(leaf_val, 6)}

    importances[best_feat] += best_gain
    return {
        "f": best_feat,
        "thr": round(best_thr, 6),
        "l": _build_gbdt_tree(X, grad, hess, best_left, depth + 1, max_depth, min_samples_leaf, reg_lambda, importances),
        "r": _build_gbdt_tree(X, grad, hess, best_right, depth + 1, max_depth, min_samples_leaf, reg_lambda, importances),
    }


def _eval_tree_matrix(tree: dict[str, Any], X: np.ndarray) -> np.ndarray:
    if "v" in tree:
        return np.full(X.shape[0], float(tree["v"]), dtype=float)
    mask = X[:, int(tree["f"])] <= float(tree["thr"])
    out = np.empty(X.shape[0], dtype=float)
    if np.any(mask):
        out[mask] = _eval_tree_matrix(tree["l"], X[mask])
    if np.any(~mask):
        out[~mask] = _eval_tree_matrix(tree["r"], X[~mask])
    return out


def fit_gbdt(
    X_train: np.ndarray,
    y_train: np.ndarray,
    *,
    n_trees: int = 35,
    max_depth: int = 3,
    learning_rate: float = 0.10,
    min_samples_leaf: int = 15,
    reg_lambda: float = 3.0,
) -> dict[str, Any]:
    """Fits a compact binary log-loss GBDT ensemble using pure NumPy (JSON-serializable for TS/Py)."""
    n, d = X_train.shape
    pos_rate = float(np.clip(y_train.mean(), 1e-4, 1.0 - 1e-4))
    base_score = math.log(pos_rate / (1.0 - pos_rate))
    raw_preds = np.full(n, base_score, dtype=float)
    all_idx = np.arange(n)
    importances = np.zeros(d, dtype=float)
    trees: list[dict[str, Any]] = []

    eff_min_leaf = max(5, min(min_samples_leaf, n // 8))
    for _ in range(n_trees):
        probs = _sigmoid(raw_preds)
        grad = probs - y_train
        hess = np.maximum(1e-4, probs * (1.0 - probs))
        tree = _build_gbdt_tree(
            X_train, grad, hess, all_idx, 0, max_depth, eff_min_leaf, reg_lambda, importances
        )
        if "v" in tree and abs(float(tree["v"])) < 1e-6:
            break
        trees.append(tree)
        raw_preds += learning_rate * _eval_tree_matrix(tree, X_train)

    total_imp = float(importances.sum())
    norm_imp = [round(float(v / total_imp), 6) if total_imp > 0 else 0.0 for v in importances]
    return {
        "model_type": "gbdt",
        "base_score": round(float(base_score), 6),
        "learning_rate": round(float(learning_rate), 6),
        "feature_importances": norm_imp,
        "trees": trees,
    }


def predict_head(model: dict[str, Any], X: np.ndarray) -> np.ndarray:
    """Evaluates either a linear logistic head (schema v2/v3) or a GBDT tree ensemble (schema v3)."""
    if model.get("model_type") == "gbdt":
        z = np.full(X.shape[0], float(model.get("base_score", 0.0)), dtype=float)
        lr = float(model.get("learning_rate", 0.1))
        for tree in model.get("trees", []):
            z += lr * _eval_tree_matrix(tree, X)
        return _sigmoid(z)
    return predict_logistic(model, X)


def predict_logistic(model: dict[str, Any], X: np.ndarray) -> np.ndarray:
    mean = np.array(model["mean"], dtype=float)
    std = np.array(model["std"], dtype=float)
    w = np.array(model["weights"], dtype=float)
    b = float(model["bias"])
    Xs = (X - mean) / np.where(std < 1e-6, 1.0, std)
    return _sigmoid(Xs @ w + b)


def extract_metadata_features(
    symbol: str | None,
    name: str | None,
    metadata: dict[str, Any] | None,
    copycat_count: int = 0,
) -> dict[str, float]:
    sym = (symbol or "").strip()
    nm = (name or "").strip()
    combined = f"{sym} {nm}".strip()
    has_ascii_latin = bool(re.search(r"[A-Za-z]", combined))
    has_zero_width = bool(re.search(r"[\u200B-\u200D\uFEFF\u202A-\u202E]", combined))
    has_confusable_script = any(
        unicodedata.category(ch).startswith("L") and ("\u0370" <= ch <= "\u04ff")
        for ch in combined
    )
    has_unicode_spoof = 1.0 if (has_zero_width or (has_ascii_latin and has_confusable_script)) else 0.0

    hype_terms = ("inu", "pepe", "doge", "trump", "elon", "ai", "gpt", "100x", "moon", "gem", "pump")
    low = combined.lower()
    hype_hits = sum(1 for t in hype_terms if t in low)
    if re.search(r"[^a-zA-Z0-9\s\$\.\-_]", combined):
        hype_hits += 1

    has_socials = 0.0
    if isinstance(metadata, dict):
        pair_data = metadata.get("pair_data") if isinstance(metadata.get("pair_data"), dict) else metadata
        info = pair_data.get("info") if isinstance(pair_data, dict) else None
        if isinstance(info, dict):
            socials = info.get("socials") or []
            websites = info.get("websites") or []
            if len(socials) > 0 or len(websites) > 0:
                has_socials = 1.0

    return {
        "has_socials": has_socials,
        "has_unicode_spoof": has_unicode_spoof,
        "copycat_ticker_count": float(min(20, copycat_count)),
        "symbol_hype_score": float(min(5, hype_hits)),
    }


def merge_prediction_metadata(
    meta_feats: dict[str, float],
    pred_feats: dict[str, Any],
) -> dict[str, float]:
    """Backfills missing token metadata/text signals from Gateway's logged pre-entry prediction."""
    merged = dict(meta_feats)
    for meta_key in ("has_socials", "has_unicode_spoof", "copycat_ticker_count", "symbol_hype_score"):
        if meta_key in pred_feats:
            merged[meta_key] = max(merged.get(meta_key, 0.0), float(pred_feats[meta_key] or 0.0))
    return merged


def compute_weight_deltas(
    prev_heads: dict[str, Any],
    new_heads: dict[str, Any],
    feature_names: list[str] = FEATURE_NAMES,
    top_k: int = 5,
) -> dict[str, list[dict[str, Any]]]:
    """Computes per-head largest feature weight changes between incumbent and challenger."""
    deltas: dict[str, list[dict[str, Any]]] = {}
    for target, new_head in new_heads.items():
        old_head = prev_heads.get(target) if isinstance(prev_heads, dict) else None
        old_w = (
            old_head.get("weights", old_head.get("feature_importances", []))
            if isinstance(old_head, dict)
            else []
        )
        new_w = new_head.get("weights", new_head.get("feature_importances", []))
        rows = []
        for i, fname in enumerate(feature_names):
            w_old = float(old_w[i]) if i < len(old_w) else 0.0
            w_new = float(new_w[i]) if i < len(new_w) else 0.0
            diff = w_new - w_old
            rows.append({
                "feature": fname,
                "old_weight": round(w_old, 4),
                "new_weight": round(w_new, 4),
                "delta": round(diff, 4),
                "abs_delta": abs(diff),
            })
        rows.sort(key=lambda r: r["abs_delta"], reverse=True)
        deltas[target] = [{k: v for k, v in r.items() if k != "abs_delta"} for r in rows[:top_k]]
    return deltas


async def build_training_dataset(db_url: str = DB_URL) -> pd.DataFrame:
    """Extracts point-in-time feature rows & future outcome labels from PostgreSQL."""
    conn = await asyncpg.connect(db_url)
    try:
        tokens = await conn.fetch("""
            SELECT mint_address, symbol, name, migrated_at, metadata
            FROM tracked_tokens
            WHERE metadata->>'bootstrap' IS NULL
            ORDER BY migrated_at ASC
        """)
        # Aggregate 1m bars per mint so dataset extraction stays fast at millions of snapshots
        bars = await conn.fetch("""
            WITH binned AS (
                SELECT
                    ts.mint_address,
                    date_bin('1 minute', ts.snapshot_at, '2020-01-01'::timestamptz) AS bucket,
                    ts.snapshot_at,
                    ts.price_usd::float AS price_usd,
                    ts.liquidity_usd::float AS liquidity_usd,
                    ts.fdv_usd::float AS fdv_usd,
                    ts.volume_1h_usd::float AS volume_1h_usd,
                    ts.volume_5m_usd::float AS volume_5m_usd,
                    COALESCE(ts.buys_5m, 0)::int AS buys_5m,
                    COALESCE(ts.sells_5m, 0)::int AS sells_5m,
                    ts.top_10_holder_percent::float AS top_10_holder_percent,
                    ts.mint_authority_revoked,
                    ts.freeze_authority_revoked,
                    ts.lp_burned_or_locked
                FROM token_snapshots ts
                JOIN tracked_tokens tt ON ts.mint_address = tt.mint_address
                WHERE tt.metadata->>'bootstrap' IS NULL
                  AND ts.price_usd > 0
            )
            SELECT DISTINCT ON (mint_address, bucket)
                mint_address, bucket, price_usd, liquidity_usd, fdv_usd,
                volume_1h_usd, volume_5m_usd, buys_5m, sells_5m,
                top_10_holder_percent, mint_authority_revoked,
                freeze_authority_revoked, lp_burned_or_locked
            FROM binned
            ORDER BY mint_address, bucket, snapshot_at DESC
        """)
        # Also fetch live/paper predictions logged online so realized outcomes & real on-chain static features feed back
        # Newest 5000 (mint, minute) points: the limit must cut by age, not by mint address.
        live_preds = await conn.fetch("""
            SELECT mint_address, date_bin('1 minute', scored_at, '2020-01-01'::timestamptz) AS bucket
            FROM shield_predictions
            WHERE scored_at <= NOW() - INTERVAL '30 minutes'
            GROUP BY 1, 2
            ORDER BY 2 DESC, 1
            LIMIT 5000
        """)
        # One static feature set per mint: the earliest pre-entry score (least look-ahead), else the earliest score.
        static_preds = await conn.fetch("""
            SELECT DISTINCT ON (mint_address) mint_address, features
            FROM shield_predictions
            WHERE scored_at <= NOW() - INTERVAL '30 minutes'
            ORDER BY mint_address, (context = 'pre_entry') DESC, scored_at ASC
        """)
        try:
            gk_rows = await conn.fetch("""
                SELECT DISTINCT ON (mint_address)
                    mint_address, passed, failure_flags, warning_flags
                FROM gatekeeper_audits
                ORDER BY mint_address, audited_at DESC
            """)
        except Exception:
            gk_rows = []
    finally:
        await conn.close()

    if not bars or not tokens:
        return pd.DataFrame()

    bar_df = pd.DataFrame([dict(r) for r in bars])
    bars_by_mint = {m: g.sort_values("bucket").reset_index(drop=True) for m, g in bar_df.groupby("mint_address")}
    live_preds_by_mint: dict[str, list[dict[str, Any]]] = {}
    static_pred_by_mint: dict[str, dict[str, Any]] = {}
    for lp in live_preds:
        live_preds_by_mint.setdefault(lp["mint_address"], []).append(dict(lp))
    for sp in static_preds:
        feats_raw = sp["features"]
        if isinstance(feats_raw, str):
            try:
                feats_raw = json.loads(feats_raw)
            except Exception:
                feats_raw = {}
        if isinstance(feats_raw, dict) and feats_raw:
            static_pred_by_mint[sp["mint_address"]] = feats_raw

    gk_by_mint: dict[str, dict[str, Any]] = {
        r["mint_address"]: {
            "failure_flags": set(r["failure_flags"] or []),
            "warning_flags": set(r["warning_flags"] or []),
        }
        for r in gk_rows
    }

    # Track copycat symbol collisions chronologically (no future leakage)
    seen_symbols: dict[str, int] = {}
    samples: list[dict[str, Any]] = []
    seen_sample_keys: set[tuple[str, Any]] = set()

    for tok in tokens:
        mint = tok["mint_address"]
        sym_norm = (tok["symbol"] or "").strip().upper()
        copycat_count = seen_symbols.get(sym_norm, 0) if sym_norm else 0
        if sym_norm:
            seen_symbols[sym_norm] = copycat_count + 1

        g = bars_by_mint.get(mint)
        if g is None or len(g) < 6:
            continue

        raw_meta = tok["metadata"]
        if isinstance(raw_meta, str):
            try:
                raw_meta = json.loads(raw_meta)
            except Exception:
                raw_meta = {}
        meta_feats = extract_metadata_features(tok["symbol"], tok["name"], raw_meta, copycat_count)

        # Sample up to 4 real-time checkpoints after migration (+5m, +15m, +30m, +60m)
        # ONLY when the pool is actually alive and investable at t_obs (prevents circular <$5k rug label leakage!)
        migrated_at = tok["migrated_at"]
        bucket_times = g["bucket"].tolist()
        target_offsets = (5, 15, 30, 60)
        checkpoint_indices: list[int] = []
        for off_min in target_offsets:
            target_t = migrated_at + pd.Timedelta(minutes=off_min)
            # First bar at or after target_t within 10 minutes
            for i, bt in enumerate(bucket_times):
                if bt >= target_t and (bt - target_t).total_seconds() <= 600:
                    if i not in checkpoint_indices:
                        checkpoint_indices.append(i)
                    break

        # Also include any logged live `shield_predictions` timestamps for this mint (feedback loop)
        for lp in live_preds_by_mint.get(mint, []):
            lp_t = lp["bucket"]
            for i, bt in enumerate(bucket_times):
                if abs((bt - lp_t).total_seconds()) <= 90:
                    if i not in checkpoint_indices:
                        checkpoint_indices.append(i)
                    break

        for idx in sorted(checkpoint_indices):
            cur = g.iloc[idx]
            t_obs = cur["bucket"]
            sample_key = (mint, t_obs)
            if sample_key in seen_sample_keys:
                continue

            hist = g[g["bucket"] <= t_obs]
            future = g[g["bucket"] > t_obs]
            if future.empty:
                continue

            cur_p = float(cur["price_usd"])
            cur_liq = float(cur["liquidity_usd"])
            peak_p_so_far = float(hist["price_usd"].max())
            peak_liq_so_far = float(hist["liquidity_usd"].max())

            # Investable-pool filter at t_obs: never train/evaluate rug prediction on already-dead (<$10k) tokens
            if cur_p <= 0 or cur_liq < 10_000.0 or (peak_liq_so_far > 0 and cur_liq < peak_liq_so_far * 0.50):
                continue

            # Real timestamp-based 5m lookback (nearest bar at or before t_obs - 5m, within 12m)
            t_back_5m = t_obs - pd.Timedelta(minutes=5)
            prev_candidates = hist[hist["bucket"] <= t_back_5m]
            if not prev_candidates.empty and (t_obs - prev_candidates.iloc[-1]["bucket"]).total_seconds() <= 720:
                prev5 = prev_candidates.iloc[-1]
            else:
                prev5 = hist.iloc[0]

            prev5_p = float(prev5["price_usd"])
            prev5_liq = float(prev5["liquidity_usd"])
            fdv = float(cur["fdv_usd"] or 0.0)
            vol1h = float(cur["volume_1h_usd"] or 0.0)
            vol5m = float(cur["volume_5m_usd"]) if cur["volume_5m_usd"] is not None else vol1h / 12.0
            buys = float(cur["buys_5m"] or 0)
            sells = float(cur["sells_5m"] or 0)

            # Real timestamp-based future windows (require at least one observation in the 15m dump window)
            fut_15m = future[future["bucket"] <= t_obs + pd.Timedelta(minutes=15)]
            if fut_15m.empty:
                continue
            fut_6h = future[future["bucket"] <= t_obs + pd.Timedelta(hours=6)]
            if fut_6h.empty:
                fut_6h = future

            fut_min_liq = float(fut_6h["liquidity_usd"].min())
            fut_min_p = float(fut_6h["price_usd"].min())
            fut15_min_p = float(fut_15m["price_usd"].min())
            fut15_min_liq = float(fut_15m["liquidity_usd"].min())

            is_rug = 1 if (fut_min_liq < 5000.0 or fut_min_liq <= cur_liq * 0.25 or fut_min_p <= cur_p * 0.20) else 0
            is_dump_5m = 1 if (fut15_min_p <= cur_p * 0.85 or fut15_min_liq <= cur_liq * 0.85) else 0
            hit_2x = 0
            for _, frow in fut_6h.iterrows():
                fp = float(frow["price_usd"])
                fliq = float(frow["liquidity_usd"])
                if fliq < 5000.0 or fp <= cur_p * 0.25:
                    break
                if fp >= cur_p * 2.0:
                    hit_2x = 1
                    break

            fut_30m = future[future["bucket"] <= t_obs + pd.Timedelta(minutes=30)]
            if fut_30m.empty:
                fut_30m = fut_15m
            hit_30pct_30m = 0
            for _, frow in fut_30m.iterrows():
                fp = float(frow["price_usd"])
                fliq = float(frow["liquidity_usd"])
                if fliq < 8000.0 or fp <= cur_p * 0.85:
                    break
                if fp >= cur_p * 1.30:
                    hit_30pct_30m = 1
                    break

            pred_feats = static_pred_by_mint.get(mint, {})
            gk_info = gk_by_mint.get(mint, {})
            gk_fail = gk_info.get("failure_flags", set())

            top10_val = float(cur["top_10_holder_percent"] or 0.0)
            if top10_val <= 0.0 and "top_10_holder_pct" in pred_feats:
                top10_val = float(pred_feats["top_10_holder_pct"] or 0.0)

            mint_rev = float(pred_feats["mint_revoked"]) if "mint_revoked" in pred_feats else (
                0.0 if "mint_not_revoked" in gk_fail else (1.0 if cur["mint_authority_revoked"] else 0.0)
            )
            freeze_rev = float(pred_feats["freeze_revoked"]) if "freeze_revoked" in pred_feats else (
                0.0 if "freeze_not_revoked" in gk_fail else (1.0 if cur["freeze_authority_revoked"] else 0.0)
            )
            lp_ok = float(pred_feats["lp_burned_or_locked"]) if "lp_burned_or_locked" in pred_feats else (
                0.0 if "lp_not_locked" in gk_fail else (1.0 if cur["lp_burned_or_locked"] else 0.0)
            )
            merged_meta = merge_prediction_metadata(meta_feats, pred_feats)

            tx_vel = min(500.0, buys + sells)
            avg_tx_usd = (vol5m / max(1.0, buys + sells)) if (buys + sells) > 0 else 0.0
            log_avg_tx = math.log1p(max(0.0, avg_tx_usd))
            buy_sell_ratio = min(20.0, buys / max(1.0, sells))
            raw_fill_sec = raw_meta.get("bonding_curve_fill_seconds") if isinstance(raw_meta, dict) else None
            try:
                fill_sec_val = float(raw_fill_sec) if raw_fill_sec is not None else 0.0
            except (TypeError, ValueError):
                fill_sec_val = 0.0
            log_curve_fill = math.log1p(max(0.0, fill_sec_val)) if fill_sec_val > 0 else 0.0
            vel_x_avg_tx = math.log1p(tx_vel) * log_avg_tx

            seen_sample_keys.add(sample_key)
            samples.append({
                "mint_address": mint,
                "migrated_at": migrated_at,
                "observed_at": t_obs,
                "log_liq_usd": math.log1p(max(0.0, cur_liq)),
                "liq_to_fdv_ratio": min(2.0, cur_liq / fdv) if fdv > 0 else 0.0,
                "liq_change_5m_pct": ((cur_liq - prev5_liq) / prev5_liq * 100.0) if prev5_liq > 0 else 0.0,
                "liq_drawdown_peak_pct": ((peak_liq_so_far - cur_liq) / peak_liq_so_far * 100.0) if peak_liq_so_far > 0 else 0.0,
                "ret_5m_pct": ((cur_p - prev5_p) / prev5_p * 100.0) if prev5_p > 0 else 0.0,
                "price_drawdown_peak_pct": ((peak_p_so_far - cur_p) / peak_p_so_far * 100.0) if peak_p_so_far > 0 else 0.0,
                "vol_1h_to_liq_ratio": min(50.0, vol1h / cur_liq),
                "vol_5m_to_liq_ratio": min(20.0, vol5m / cur_liq),
                "buys_sells_imbalance": (buys - sells) / (buys + sells + 1.0),
                "tx_velocity_5m": tx_vel,
                "top_10_holder_pct": top10_val,
                "mint_revoked": mint_rev,
                "freeze_revoked": freeze_rev,
                "lp_burned_or_locked": lp_ok,
                **merged_meta,
                "log_avg_tx_usd": log_avg_tx,
                "buy_sell_ratio": buy_sell_ratio,
                "log_curve_fill_sec": log_curve_fill,
                "vel_x_avg_tx": vel_x_avg_tx,
                "is_rug": is_rug,
                "is_dump_5m": is_dump_5m,
                "is_winner_2x": hit_2x,
                "is_winner_30pct_30m": hit_30pct_30m,
            })

    return pd.DataFrame(samples)


async def train_and_evaluate(db_url: str = DB_URL, promote: bool = True) -> dict[str, Any]:
    """Runs mint-grouped chronological walk-forward training and strict Champion/Challenger promotion."""
    df = await build_training_dataset(db_url)
    if df.empty or len(df) < 50:
        return {"status": "insufficient_data", "samples": len(df)}

    # Group chronological split strictly by mint migration time (zero cross-split same-token leakage)
    mint_order = (
        df.groupby("mint_address")["migrated_at"]
        .min()
        .sort_values()
        .index.tolist()
    )
    split_mint_idx = max(1, int(len(mint_order) * 0.70))
    train_mints = set(mint_order[:split_mint_idx])
    train_df = df[df["mint_address"].isin(train_mints)].reset_index(drop=True)
    oos_df = df[~df["mint_address"].isin(train_mints)].reset_index(drop=True)
    if train_df.empty or oos_df.empty:
        return {"status": "insufficient_oos_split", "samples": len(df)}

    X_train = train_df[FEATURE_NAMES].to_numpy(dtype=float)
    X_oos = oos_df[FEATURE_NAMES].to_numpy(dtype=float)

    trained_heads: dict[str, Any] = {}
    metrics: dict[str, Any] = {}

    for target in ALL_TARGETS:
        y_train = train_df[target].to_numpy(dtype=float)
        y_oos = oos_df[target].to_numpy(dtype=float)
        lin_head = fit_l2_logistic(X_train, y_train)
        lin_probs = predict_head(lin_head, X_oos)
        lin_auc = compute_roc_auc(y_oos, lin_probs)
        lin_brier = float(np.mean((lin_probs - y_oos) ** 2))

        gbdt_head = fit_gbdt(X_train, y_train)
        gbdt_probs = predict_head(gbdt_head, X_oos)
        gbdt_auc = compute_roc_auc(y_oos, gbdt_probs)
        gbdt_brier = float(np.mean((gbdt_probs - y_oos) ** 2))

        # Prefer GBDT when it beats linear OOS AUC (or matches within 0.005 with better Brier calibration)
        use_gbdt = (gbdt_auc > lin_auc + 0.005) or (gbdt_auc >= lin_auc - 0.005 and gbdt_brier < lin_brier)
        best_head = gbdt_head if use_gbdt else lin_head
        best_auc = gbdt_auc if use_gbdt else lin_auc
        best_brier = gbdt_brier if use_gbdt else lin_brier

        trained_heads[target] = best_head
        metrics[target] = {
            "model_type": best_head.get("model_type", "logistic"),
            "train_pos_rate": round(float(y_train.mean()), 4),
            "oos_pos_rate": round(float(y_oos.mean()), 4),
            "oos_auc": round(best_auc, 4),
            "oos_brier": round(best_brier, 4),
            "linear_oos_auc": round(lin_auc, 4),
            "gbdt_oos_auc": round(gbdt_auc, 4),
        }

    version = f"shield-{datetime.now(timezone.utc).strftime('%Y%m%d-%H%M%S')}"
    artifact = {
        "schema_version": 3,
        "model_version": version,
        "trained_at": datetime.now(timezone.utc).isoformat(),
        "feature_names": FEATURE_NAMES,
        "train_samples": int(len(train_df)),
        "oos_samples": int(len(oos_df)),
        "metrics": metrics,
        "heads": trained_heads,
    }

    MODELS_DIR.mkdir(parents=True, exist_ok=True)
    challenger_path = MODELS_DIR / f"{version}.json"
    challenger_path.write_text(json.dumps(artifact, indent=2))

    # Strict Champion/Challenger Gate: evaluate BOTH Challenger and Incumbent on the SAME OOS slice
    # across the 3 core heads (using each model's own feature_names so v2 -> v3 compares apples-to-apples!).
    avg_auc = float(np.mean([metrics[t]["oos_auc"] for t in CORE_TARGETS]))
    avg_brier = float(np.mean([metrics[t]["oos_brier"] for t in CORE_TARGETS]))
    promoted = False
    champion_status = "challenger"
    incumbent_avg_auc = 0.0
    incumbent_avg_brier = 1.0
    incumbent_metrics_same_oos: dict[str, Any] | None = None
    incumbent_compatible = False
    prev_heads: dict[str, Any] = {}
    prev_version: str | None = None

    if CHAMPION_PATH.exists():
        try:
            prev = json.loads(CHAMPION_PATH.read_text())
            prev_version = prev.get("model_version")
            prev_feats = prev.get("feature_names", [])
            if prev.get("schema_version") in (2, 3) and prev_feats and all(f in oos_df.columns for f in prev_feats):
                prev_heads = prev.get("heads", {})
                X_oos_inc = oos_df[prev_feats].to_numpy(dtype=float)
                aucs = []
                briers = []
                inc_m: dict[str, Any] = {}
                for t in CORE_TARGETS:
                    if t in prev_heads:
                        y_oos = oos_df[t].to_numpy(dtype=float)
                        p_inc = predict_head(prev_heads[t], X_oos_inc)
                        t_auc = compute_roc_auc(y_oos, p_inc)
                        t_brier = float(np.mean((p_inc - y_oos) ** 2))
                        aucs.append(t_auc)
                        briers.append(t_brier)
                        inc_m[t] = {"oos_auc": round(t_auc, 4), "oos_brier": round(t_brier, 4)}
                if len(aucs) == len(CORE_TARGETS):
                    incumbent_avg_auc = float(np.mean(aucs))
                    incumbent_avg_brier = float(np.mean(briers))
                    incumbent_metrics_same_oos = inc_m
                    incumbent_compatible = True
        except Exception:
            incumbent_compatible = False

    weight_deltas = compute_weight_deltas(prev_heads, trained_heads, FEATURE_NAMES)
    metric_deltas = {
        "prev_champion": prev_version,
        "avg_oos_auc_delta": round(avg_auc - incumbent_avg_auc, 4) if incumbent_compatible else None,
        "avg_oos_brier_delta": round(avg_brier - incumbent_avg_brier, 4) if incumbent_compatible else None,
        "per_head_auc_delta": {
            t: round(metrics[t]["oos_auc"] - incumbent_metrics_same_oos[t]["oos_auc"], 4)
            for t in CORE_TARGETS
        } if incumbent_metrics_same_oos else None,
        "top_weight_changes": weight_deltas,
    }

    if promote and avg_auc >= 0.58 and (
        not incumbent_compatible
        or (avg_auc > incumbent_avg_auc and avg_brier <= incumbent_avg_brier)
    ):
        artifact["incumbent_metrics"] = incumbent_metrics_same_oos
        artifact["deltas"] = metric_deltas
        CHAMPION_PATH.write_text(json.dumps(artifact, indent=2))
        promoted = True
        champion_status = "champion"

    cadence_hours: float | None = None
    try:
        conn = await asyncpg.connect(db_url)
        last_t = await conn.fetchval(
            "SELECT max(trained_at) FROM shield_models WHERE model_version <> $1", version
        )
        if last_t is not None:
            cadence_hours = round(
                max(0.0, (datetime.now(timezone.utc) - last_t).total_seconds() / 3600.0), 2
            )
        if promoted:
            await conn.execute("UPDATE shield_models SET status = 'retired' WHERE status = 'champion'")
        await conn.execute(
            """
            INSERT INTO shield_models (
                model_version, status, train_samples, oos_samples, metrics,
                incumbent_metrics, deltas, cadence_hours, artifact_path
            )
            VALUES ($1, $2, $3, $4, $5::jsonb, $6::jsonb, $7::jsonb, $8, $9)
            ON CONFLICT (model_version) DO NOTHING
            """,
            version,
            champion_status,
            len(train_df),
            len(oos_df),
            json.dumps(metrics),
            json.dumps(incumbent_metrics_same_oos) if incumbent_metrics_same_oos else None,
            json.dumps(metric_deltas),
            cadence_hours,
            str(CHAMPION_PATH if promoted else challenger_path),
        )
        await conn.close()
    except Exception as exc:
        logger.exception("Failed to record shield model %s in shield_models: %s", version, exc)

    return {
        "status": champion_status,
        "promoted": promoted,
        "model_version": version,
        "train_samples": len(train_df),
        "oos_samples": len(oos_df),
        "avg_oos_auc": round(avg_auc, 4),
        "avg_oos_brier": round(avg_brier, 4),
        "incumbent_same_oos_auc": round(incumbent_avg_auc, 4) if incumbent_compatible else None,
        "cadence_hours": cadence_hours,
        "deltas": metric_deltas,
        "metrics": metrics,
        "artifact_path": str(CHAMPION_PATH if promoted else challenger_path),
    }


if __name__ == "__main__":
    res = asyncio.run(train_and_evaluate())
    print(json.dumps(res, indent=2))
