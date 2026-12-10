"""Predictive Shield Self-Improvement & Evolution Report.

Quantifies:
  - Retraining frequency (configured schedule & observed intervals)
  - Promotion rate (accepted champions vs. rejected challengers)
  - Per-version OOS AUC / Brier progression & same-OOS metric deltas
  - Top learned feature weights and what weights changed across iterations
  - Online `shield_predictions` telemetry count
"""
from __future__ import annotations

import asyncio
import json
import os
from typing import Any

import asyncpg

from .trainer import CHAMPION_PATH, DB_URL, FEATURE_NAMES

CONFIGURED_CADENCE_HOURS = round(int(os.getenv("SHIELD_RETRAIN_INTERVAL_SECONDS", "86400")) / 3600.0, 2)


async def generate_evolution_report(db_url: str = DB_URL) -> dict[str, Any]:
    conn = await asyncpg.connect(db_url)
    try:
        models = await conn.fetch(
            """
            SELECT model_version, trained_at, status, train_samples, oos_samples,
                   metrics, incumbent_metrics, deltas, cadence_hours
            FROM shield_models
            ORDER BY trained_at ASC
            """
        )
        pred_counts = await conn.fetchrow(
            """
            SELECT
                count(*)::int AS total,
                count(*) FILTER (WHERE context = 'pre_entry')::int AS pre_entry,
                count(*) FILTER (WHERE context = 'mid_trade')::int AS mid_trade
            FROM shield_predictions
            """
        )
    finally:
        await conn.close()

    history = []
    promoted_count = 0
    cadences = []
    for m in models:
        metrics = json.loads(m["metrics"]) if isinstance(m["metrics"], str) else (m["metrics"] or {})
        deltas = json.loads(m["deltas"]) if isinstance(m["deltas"], str) else m["deltas"]
        if m["status"] in ("champion", "retired"):
            promoted_count += 1
        if m["cadence_hours"] is not None:
            cadences.append(float(m["cadence_hours"]))
        aucs = [metrics[t]["oos_auc"] for t in ("is_rug", "is_dump_5m", "is_winner_2x") if t in metrics]
        briers = [metrics[t]["oos_brier"] for t in ("is_rug", "is_dump_5m", "is_winner_2x") if t in metrics]
        history.append({
            "model_version": m["model_version"],
            "trained_at": m["trained_at"].isoformat(),
            "status": m["status"],
            "train_samples": m["train_samples"],
            "oos_samples": m["oos_samples"],
            "avg_oos_auc": round(sum(aucs) / len(aucs), 4) if aucs else None,
            "avg_oos_brier": round(sum(briers) / len(briers), 4) if briers else None,
            "cadence_hours": float(m["cadence_hours"]) if m["cadence_hours"] is not None else None,
            "deltas": deltas,
            "metrics": metrics,
        })

    champion_drivers: dict[str, list[dict[str, Any]]] = {}
    champion_version = None
    if CHAMPION_PATH.exists():
        art = json.loads(CHAMPION_PATH.read_text())
        champion_version = art.get("model_version")
        fnames = art.get("feature_names", FEATURE_NAMES)
        for target, head in (art.get("heads") or {}).items():
            weights = head.get("weights") or []
            pairs = [
                {"feature": fnames[i], "weight": round(float(weights[i]), 4)}
                for i in range(min(len(fnames), len(weights)))
                if abs(float(weights[i])) > 1e-4
            ]
            pairs.sort(key=lambda x: abs(x["weight"]), reverse=True)
            champion_drivers[target] = pairs[:6]

    return {
        "configured_retrain_cadence_hours": CONFIGURED_CADENCE_HOURS,
        "observed_mean_cadence_hours": round(sum(cadences) / len(cadences), 2) if cadences else None,
        "total_runs": len(history),
        "promotions_accepted": promoted_count,
        "promotion_rate_pct": round((promoted_count / len(history)) * 100.0, 1) if history else 0.0,
        "active_champion": champion_version,
        "champion_top_drivers": champion_drivers,
        "live_predictions_logged": dict(pred_counts) if pred_counts else {"total": 0, "pre_entry": 0, "mid_trade": 0},
        "history": history,
    }


if __name__ == "__main__":
    rep = asyncio.run(generate_evolution_report())
    print("=" * 78)
    print("        TRADING OS — PREDICTIVE SHIELD SELF-IMPROVEMENT & EVOLUTION")
    print("=" * 78)
    print(f"• Active Champion       : {rep['active_champion']}")
    print(f"• Configured Cadence    : Every {rep['configured_retrain_cadence_hours']}h (Scheduler: packages.shield.scheduler)")
    print(f"• Observed Mean Cadence : {rep['observed_mean_cadence_hours']}h | Total Runs: {rep['total_runs']} | Promoted: {rep['promotions_accepted']} ({rep['promotion_rate_pct']}%)")
    lp = rep["live_predictions_logged"]
    print(f"• Live Telemetry Logged : {lp['total']} predictions (pre_entry={lp['pre_entry']}, mid_trade={lp['mid_trade']})")
    print("\n1. TOP LEARNED FEATURE DRIVERS IN ACTIVE CHAMPION")
    print("-" * 78)
    for target, drivers in rep["champion_top_drivers"].items():
        d_str = ", ".join(f"{d['feature']}={d['weight']:+.3f}" for d in drivers)
        print(f"• {target:<14}: {d_str}")
    print("\n2. MODEL VERSION HISTORY & WEIGHT DELTAS")
    print("-" * 78)
    for h in rep["history"]:
        delta_str = ""
        if isinstance(h.get("deltas"), dict) and h["deltas"].get("avg_oos_auc_delta") is not None:
            delta_str = f" | ΔAUC={h['deltas']['avg_oos_auc_delta']:+.4f} ΔBrier={h['deltas']['avg_oos_brier_delta']:+.4f}"
        print(
            f"• {h['model_version']} [{h['status']:<10}] | N_oos={h['oos_samples']:>4} | "
            f"AvgAUC={h['avg_oos_auc']} AvgBrier={h['avg_oos_brier']}{delta_str}"
        )
    print("=" * 78)
