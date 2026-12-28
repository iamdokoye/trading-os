"""Online Predictive Shield Scorer (Python companion to TypeScript shield.ts)."""
from __future__ import annotations

import json
import math
from pathlib import Path
from typing import Any

from .trainer import CHAMPION_PATH, FEATURE_NAMES

DEFAULT_WEIGHTS = {
    "model_version": "heuristic-fallback-v1",
    "feature_names": FEATURE_NAMES,
    "heads": {},
}


def _eval_tree(node: dict[str, Any], vec: list[float]) -> float:
    while "v" not in node:
        f_idx = int(node["f"])
        val = vec[f_idx] if 0 <= f_idx < len(vec) else 0.0
        node = node["l"] if val <= float(node["thr"]) else node["r"]
    return float(node["v"])


def _score_head(head: dict[str, Any] | None, vec: list[float]) -> float:
    if not head:
        return 0.5
    if head.get("model_type") == "gbdt":
        z = float(head.get("base_score", 0.0))
        lr = float(head.get("learning_rate", 0.1))
        for tree in head.get("trees", []):
            z += lr * _eval_tree(tree, vec)
        z = max(-30.0, min(30.0, z))
        return round(1.0 / (1.0 + math.exp(-z)), 4)

    z = float(head["bias"])
    for x_i, mu, sd, w in zip(vec, head["mean"], head["std"], head["weights"]):
        sd_safe = sd if abs(sd) >= 1e-6 else 1.0
        z += ((x_i - mu) / sd_safe) * w
    z = max(-30.0, min(30.0, z))
    return round(1.0 / (1.0 + math.exp(-z)), 4)


class PredictiveShield:
    def __init__(self, model_path: Path = CHAMPION_PATH):
        self.model_path = model_path
        self.artifact = self._load()

    def _load(self) -> dict[str, Any]:
        if self.model_path.exists():
            try:
                return json.loads(self.model_path.read_text())
            except Exception:
                pass
        return DEFAULT_WEIGHTS

    def score(self, features: dict[str, float]) -> dict[str, Any]:
        heads = self.artifact.get("heads", {})
        if not heads:
            # Deterministic heuristic fallback before first champion model is trained
            liq = math.expm1(features.get("log_liq_usd", 0.0))
            p_rug = 0.75 if liq < 8000 else (0.45 if features.get("top_10_holder_pct", 0.0) > 35 else 0.25)
            p_dump = 0.65 if features.get("buys_sells_imbalance", 0.0) < -0.4 else 0.20
            p_win = 0.25 if features.get("vol_5m_to_liq_ratio", 0.0) > 0.5 else 0.12
            p_win30 = 0.35 if features.get("vol_5m_to_liq_ratio", 0.0) > 0.5 else 0.18
            return {
                "model_version": self.artifact.get("model_version", "heuristic-fallback-v1"),
                "p_rug": round(p_rug, 4),
                "p_dump_5m": round(p_dump, 4),
                "p_winner_2x": round(p_win, 4),
                "p_winner_30pct_30m": round(p_win30, 4),
            }

        vec = [float(features.get(name, 0.0)) for name in self.artifact.get("feature_names", FEATURE_NAMES)]
        out: dict[str, float] = {}
        for key, target in (
            ("p_rug", "is_rug"),
            ("p_dump_5m", "is_dump_5m"),
            ("p_winner_2x", "is_winner_2x"),
        ):
            out[key] = _score_head(heads.get(target), vec)
        if "is_winner_30pct_30m" in heads:
            out["p_winner_30pct_30m"] = _score_head(heads.get("is_winner_30pct_30m"), vec)

        return {
            "model_version": self.artifact.get("model_version", "unknown"),
            **out,
        }
