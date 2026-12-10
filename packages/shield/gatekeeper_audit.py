"""Counterfactual Gatekeeper Flag Precision & False-Positive Tracker.

Evaluates recorded `gatekeeper_audits` rows against subsequent `token_snapshots`
to measure which individual safety flags actually predict rugs (>=70% liquidity
drain or >=80% price collapse) vs. which flags create noisy false positives.
"""
from __future__ import annotations

import asyncio
import os
from collections import defaultdict
from typing import Any

import asyncpg

DB_URL = os.getenv("DATABASE_URL", "postgresql:///trading_os")


def compute_flag_precision(
    audits: list[dict[str, Any]],
    outcomes: dict[tuple[str, str], dict[str, float]],
) -> dict[str, Any]:
    """Pure evaluator computing per-flag rug precision and false-positive rates.

    Args:
        audits: list of {mint_address, audited_at_iso, passed, failure_flags, warning_flags,
                         price_usd_at_audit, liquidity_usd_at_audit}
        outcomes: mapping of (mint_address, audited_at_iso) -> {min_liq_ratio, max_price_ratio}
                  measured over the 1h-6h window strictly after audited_at.
    """
    flag_stats: dict[str, dict[str, int]] = defaultdict(
        lambda: {"total": 0, "rugged": 0, "survived_up_50": 0}
    )
    baseline = {"passed_total": 0, "passed_rugged": 0, "rejected_total": 0, "rejected_rugged": 0}

    for a in audits:
        key = (str(a["mint_address"]), str(a["audited_at_iso"]))
        out = outcomes.get(key)
        if not out:
            continue

        min_liq_ratio = float(out.get("min_liq_ratio", 1.0))
        max_price_ratio = float(out.get("max_price_ratio", 1.0))
        is_rug = min_liq_ratio <= 0.30 or max_price_ratio <= 0.20
        survived_up = (not is_rug) and max_price_ratio >= 1.50

        if a.get("passed"):
            baseline["passed_total"] += 1
            if is_rug:
                baseline["passed_rugged"] += 1
        else:
            baseline["rejected_total"] += 1
            if is_rug:
                baseline["rejected_rugged"] += 1

        all_flags = set(a.get("failure_flags") or []) | set(a.get("warning_flags") or [])
        for flag in all_flags:
            st = flag_stats[flag]
            st["total"] += 1
            if is_rug:
                st["rugged"] += 1
            elif survived_up:
                st["survived_up_50"] += 1

    pass_rug_rate = (
        baseline["passed_rugged"] / baseline["passed_total"]
        if baseline["passed_total"] > 0
        else 0.0
    )

    ranked_flags = []
    for flag, st in flag_stats.items():
        total = st["total"]
        rug_prec = st["rugged"] / total if total > 0 else 0.0
        fp_up_rate = st["survived_up_50"] / total if total > 0 else 0.0
        ranked_flags.append({
            "flag": flag,
            "samples": total,
            "rugged": st["rugged"],
            "rug_precision": round(rug_prec, 4),
            "lift_vs_passed": round(rug_prec - pass_rug_rate, 4),
            "false_pos_winner_rate": round(fp_up_rate, 4),
        })

    ranked_flags.sort(key=lambda r: (r["rug_precision"], r["samples"]), reverse=True)
    return {
        "baseline": {
            **baseline,
            "passed_rug_rate": round(pass_rug_rate, 4),
            "rejected_rug_rate": round(
                baseline["rejected_rugged"] / baseline["rejected_total"], 4
            )
            if baseline["rejected_total"] > 0
            else 0.0,
        },
        "flags": ranked_flags,
    }


async def run_gatekeeper_precision_report(db_url: str = DB_URL, lookback_days: int = 30) -> dict[str, Any]:
    conn = await asyncpg.connect(db_url)
    try:
        rows = await conn.fetch(
            """
            SELECT
                ga.mint_address,
                ga.audited_at,
                ga.passed,
                ga.failure_flags,
                ga.warning_flags,
                ga.price_usd_at_audit::float AS p0,
                ga.liquidity_usd_at_audit::float AS l0,
                MIN(ts.liquidity_usd::float) AS min_liq,
                MAX(ts.price_usd::float) AS max_price,
                MIN(ts.price_usd::float) AS min_price
            FROM gatekeeper_audits ga
            JOIN token_snapshots ts
              ON ts.mint_address = ga.mint_address
             AND ts.snapshot_at > ga.audited_at
             AND ts.snapshot_at <= ga.audited_at + INTERVAL '6 hours'
            WHERE ga.audited_at >= NOW() - ($1::int * INTERVAL '1 day')
              AND ga.price_usd_at_audit > 0
              AND ga.liquidity_usd_at_audit > 0
            GROUP BY ga.id
            """,
            lookback_days,
        )
    finally:
        await conn.close()

    audits = []
    outcomes: dict[tuple[str, str], dict[str, float]] = {}
    for r in rows:
        ts_iso = r["audited_at"].isoformat()
        p0 = float(r["p0"])
        l0 = float(r["l0"])
        audits.append({
            "mint_address": r["mint_address"],
            "audited_at_iso": ts_iso,
            "passed": bool(r["passed"]),
            "failure_flags": list(r["failure_flags"] or []),
            "warning_flags": list(r["warning_flags"] or []),
        })
        outcomes[(r["mint_address"], ts_iso)] = {
            "min_liq_ratio": float(r["min_liq"]) / l0 if l0 > 0 else 1.0,
            "max_price_ratio": float(r["max_price"]) / p0 if p0 > 0 else 1.0,
        }

    return compute_flag_precision(audits, outcomes)


if __name__ == "__main__":
    import json
    print(json.dumps(asyncio.run(run_gatekeeper_precision_report()), indent=2))
