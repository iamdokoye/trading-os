"""Comparative Strategy & Model Decision Harness (Conservative vs. Aggressive Snipe).

Replays recorded point-in-time PostgreSQL `token_snapshots` (aggregated cleanly to
1-minute closed bars) across BOTH sleeves on strictly chronological splits:
  1. Conservative Sleeve (EXP-002 Post-Migration Pullback + EXP-003 Volume/Buyer Breakout)
  2. Aggressive Snipe Sleeve (snipe_migration: fresh migration buy-flow velocity)

For each sleeve, directly compares:
  - Unshielded Baseline (no ML gate, fixed/naive exits)
  - Current Model (Predictive Shield v2 pre-entry + mid-trade PREDICTIVE_DUMP_EXIT
    + sleeve-aware Smart Exit / House-Money TP1 + volatility-scaled stops)

Also quantifies Predictive Shield self-improvement (Heuristic Fallback v1 vs. Champion v2)
strictly on the Out-of-Sample (OOS) 30% mints.
"""
from __future__ import annotations

import asyncio
import json
import math
import os
import statistics
import sys
from collections import Counter
from datetime import timedelta
from pathlib import Path
from typing import Any

ROOT_DIR = str(Path(__file__).resolve().parent.parent)
if ROOT_DIR not in sys.path:
    sys.path.insert(0, ROOT_DIR)

import asyncpg
import pandas as pd

from packages.shield.scorer import PredictiveShield
from packages.shield.trainer import CHAMPION_PATH, FEATURE_NAMES, extract_metadata_features

DB_URL = os.getenv("DATABASE_URL", "postgresql:///trading_os")
SOL_USD = 150.0
DEX_FEE_RATE = 0.0025
JITO_TIP_SOL = 0.004


def cp_impact(trade_usd: float, liq_usd: float) -> float:
    if liq_usd <= 0:
        return 0.99
    return trade_usd / (0.5 * liq_usd + trade_usd)


def compute_rsi(closes: list[float], max_period: int = 14) -> list[float]:
    rsi = [50.0] * len(closes)
    if len(closes) < 3:
        return rsi
    period = min(max_period, max(5, len(closes) - 1))
    for i in range(period, len(closes)):
        gains = losses = 0.0
        for j in range(i - period + 1, i + 1):
            d = closes[j] - closes[j - 1]
            if d > 0:
                gains += d
            else:
                losses += -d
        avg_g = gains / period
        avg_l = losses / period
        rs = 100.0 if avg_l == 0 else avg_g / avg_l
        rsi[i] = 100.0 - (100.0 / (1.0 + rs))
    return rsi


def build_features_from_bar(
    cur: pd.Series,
    prev5: pd.Series,
    peak_p: float,
    peak_liq: float,
    meta_feats: dict[str, float],
) -> dict[str, float]:
    cur_p = float(cur["price_usd"])
    cur_liq = max(1.0, float(cur["liquidity_usd"]))
    prev5_p = float(prev5["price_usd"])
    prev5_liq = float(prev5["liquidity_usd"])
    fdv = float(cur["fdv_usd"] or 0.0)
    vol1h = float(cur["volume_1h_usd"] or 0.0)
    vol5m = float(cur["volume_5m_usd"]) if cur["volume_5m_usd"] is not None else vol1h / 12.0
    buys = float(cur["buys_5m"] or 0.0)
    sells = float(cur["sells_5m"] or 0.0)
    return {
        "log_liq_usd": math.log1p(max(0.0, cur_liq)),
        "liq_to_fdv_ratio": min(2.0, cur_liq / fdv) if fdv > 0 else 0.0,
        "liq_change_5m_pct": ((cur_liq - prev5_liq) / prev5_liq * 100.0) if prev5_liq > 0 else 0.0,
        "liq_drawdown_peak_pct": ((peak_liq - cur_liq) / peak_liq * 100.0) if peak_liq > 0 else 0.0,
        "ret_5m_pct": ((cur_p - prev5_p) / prev5_p * 100.0) if prev5_p > 0 else 0.0,
        "price_drawdown_peak_pct": ((peak_p - cur_p) / peak_p * 100.0) if peak_p > 0 else 0.0,
        "vol_1h_to_liq_ratio": min(50.0, vol1h / cur_liq),
        "vol_5m_to_liq_ratio": min(20.0, vol5m / cur_liq),
        "buys_sells_imbalance": (buys - sells) / (buys + sells + 1.0),
        "tx_velocity_5m": min(500.0, buys + sells),
        "top_10_holder_pct": float(cur["top_10_holder_percent"] or 0.0),
        "mint_revoked": 1.0 if cur["mint_authority_revoked"] else 0.0,
        "freeze_revoked": 1.0 if cur["freeze_authority_revoked"] else 0.0,
        "lp_burned_or_locked": 1.0 if cur["lp_burned_or_locked"] else 0.0,
        **meta_feats,
    }


def assert_no_lookahead(bars: pd.DataFrame, entry_idx: int, trigger_time: Any) -> None:
    """Invariant check: entry bar timestamp must be at or after trigger close time."""
    if entry_idx < 0 or entry_idx >= len(bars):
        raise ValueError(f"Invalid entry_idx={entry_idx}")
    entry_t = bars.iloc[entry_idx]["bucket"]
    if entry_t < trigger_time:
        raise ValueError(f"Look-ahead violation: entry {entry_t} < trigger {trigger_time}")


def simulate_position(
    bars: pd.DataFrame,
    entry_idx: int,
    trade_sol: float,
    sleeve: str,
    meta_feats: dict[str, float],
    shield: PredictiveShield | None,
    use_smart_exit: bool,
    cost_mult: float = 1.0,
    jito_tip_sol: float = JITO_TIP_SOL,
    use_mid_trade_shield: bool = True,
) -> tuple[float, str, bool]:
    """Replays position lifecycle matching gateway exit_analyzer.ts logic."""
    entry_row = bars.iloc[entry_idx]
    entry_p = float(entry_row["price_usd"])
    entry_liq = float(entry_row["liquidity_usd"])
    entry_t = entry_row["bucket"]
    if entry_p <= 0 or entry_liq <= 0:
        return -1.0, "BAD_ENTRY", True

    trade_usd = trade_sol * SOL_USD
    in_impact = cp_impact(trade_usd, entry_liq) * cost_mult
    eff_sol_in = max(0.0, trade_sol - jito_tip_sol * cost_mult)
    entry_eff = (eff_sol_in * (1.0 - min(0.95, in_impact + DEX_FEE_RATE * cost_mult))) / trade_sol

    def sell_slice(slice_pct: float, p: float, liq: float, emergency: bool) -> float:
        if p <= 0 or liq <= 0:
            return 0.0
        gross_sol = trade_sol * (slice_pct / 100.0) * entry_eff * (p / entry_p)
        imp = cp_impact(gross_sol * SOL_USD, liq) * cost_mult * (2.0 if emergency else 1.0)
        fee = DEX_FEE_RATE * cost_mult
        return max(0.0, gross_sol * (1.0 - min(0.95, imp + fee)) - jito_tip_sol * cost_mult)

    is_snipe = sleeve == "snipe"
    max_hold_min = 120.0 if is_snipe else 360.0
    stagnation_min = 25.0 if is_snipe else 90.0
    hard_stop_pct = (22.0 if entry_liq < 25000 else 18.0) if is_snipe else 15.0
    tp1_target = 60.0 if is_snipe else 35.0
    tp2_target = 150.0 if is_snipe else 80.0

    rem_pct = 100.0
    tp1_taken = False
    tp2_taken = False
    peak_p = entry_p
    peak_liq = entry_liq
    prev_liq = entry_liq
    realized_sol = 0.0
    last_reason = "TIME_EXIT"

    # Also track whether the token eventually rugged in the 6h window (for block precision stats)
    post = bars.iloc[entry_idx + 1 :]
    if post.empty:
        return 0.0, "NO_FUTURE", False

    horizon_bars = post[post["bucket"] <= entry_t + timedelta(minutes=max_hold_min)]
    if horizon_bars.empty:
        horizon_bars = post.iloc[:1]

    eventually_rugged = bool(
        float(horizon_bars["liquidity_usd"].min()) < 5000.0
        or float(horizon_bars["liquidity_usd"].min()) <= entry_liq * 0.25
        or float(horizon_bars["price_usd"].min()) <= entry_p * 0.20
    )

    if not use_smart_exit:
        # Simple baseline: fixed hard stop (-20% snipe / -15% conservative) or time exit at max_hold_min
        base_stop = 20.0 if is_snipe else 15.0
        for _, row in horizon_bars.iterrows():
            p = float(row["price_usd"])
            liq = float(row["liquidity_usd"])
            if p <= entry_p * (1.0 - base_stop / 100.0):
                realized_sol += sell_slice(100.0, p, liq, False)
                return (realized_sol - trade_sol) / trade_sol, "HARD_STOP", eventually_rugged
        last = horizon_bars.iloc[-1]
        realized_sol += sell_slice(100.0, float(last["price_usd"]), float(last["liquidity_usd"]), False)
        return (realized_sol - trade_sol) / trade_sol, "TIME_EXIT", eventually_rugged

    for pos_idx, (_, row) in enumerate(horizon_bars.iterrows()):
        cur_bar_idx = entry_idx + 1 + pos_idx
        p = float(row["price_usd"])
        liq = float(row["liquidity_usd"])
        peak_p = max(peak_p, p)
        peak_liq = max(peak_liq, liq)
        age_min = (row["bucket"] - entry_t).total_seconds() / 60.0

        gain_pct = ((p - entry_p) / entry_p) * 100.0
        peak_gain_pct = ((peak_p - entry_p) / entry_p) * 100.0
        dd_peak_pct = ((peak_p - p) / peak_p) * 100.0 if peak_p > 0 else 0.0

        # Layer 1: Liquidity Drain Rug Shield
        single_liq_drop = ((prev_liq - liq) / prev_liq * 100.0) if prev_liq > 0 else 0.0
        peak_liq_drop = ((peak_liq - liq) / peak_liq * 100.0) if peak_liq > 0 else 0.0
        if p <= 0 or liq < 8000.0 or single_liq_drop >= 15.0 or peak_liq_drop >= 25.0:
            realized_sol += sell_slice(rem_pct, p, liq, emergency=True)
            rem_pct = 0.0
            last_reason = "LIQ_DRAIN_EXIT"
            break

        # Layer 1B: Predictive Shield Early Dump Escape
        if shield is not None and use_mid_trade_shield:
            prev5_idx = max(0, cur_bar_idx - 5)
            feats = build_features_from_bar(row, bars.iloc[prev5_idx], peak_p, peak_liq, meta_feats)
            sc = shield.score(feats)
            if sc["p_dump_5m"] >= 0.88 or sc["p_rug"] >= 0.92:
                realized_sol += sell_slice(rem_pct, p, liq, emergency=True)
                rem_pct = 0.0
                last_reason = "PREDICTIVE_DUMP_EXIT"
                break

        # Layer 2: Tiered Partial TPs + Snipe House-Money Recovery
        if not tp2_taken and gain_pct >= tp2_target and rem_pct > 25.0:
            sell_amt = min(rem_pct - 25.0, 25.0 if tp1_taken else 75.0)
            realized_sol += sell_slice(sell_amt, p, liq, False)
            rem_pct -= sell_amt
            tp1_taken = tp2_taken = True
        elif not tp1_taken and gain_pct >= tp1_target and rem_pct >= 50.0:
            sell_amt = min(65.0, max(50.0, float(math.ceil(100.0 / (1.0 + gain_pct / 100.0))))) if is_snipe else 50.0
            realized_sol += sell_slice(sell_amt, p, liq, False)
            rem_pct -= sell_amt
            tp1_taken = True

        # Layer 3: Momentum Exhaustion / Sell Wall
        buys = float(row["buys_5m"] or 0.0)
        sells = float(row["sells_5m"] or 0.0)
        if gain_pct >= 15.0 and sells >= 10.0 and (sells / max(1.0, buys)) >= 1.8 and dd_peak_pct >= 8.0:
            realized_sol += sell_slice(rem_pct, p, liq, False)
            rem_pct = 0.0
            last_reason = "MOMENTUM_EXHAUSTION"
            break

        # Layer 4: Dynamic Trailing / Volatility-Scaled Hard Stop
        stop_p = entry_p * (1.0 - hard_stop_pct / 100.0)
        if tp2_taken or peak_gain_pct >= tp2_target:
            stop_p = max(peak_p * 0.88, entry_p * (1.6 if is_snipe else 1.4))
        elif tp1_taken or peak_gain_pct >= tp1_target:
            stop_p = max(peak_p * 0.85, entry_p * 1.0)
        elif peak_gain_pct >= 15.0:
            stop_p = max(stop_p, entry_p * 0.95)

        if p <= stop_p:
            realized_sol += sell_slice(rem_pct, p, liq, False)
            rem_pct = 0.0
            last_reason = "TRAIL_STOP" if (tp1_taken or peak_gain_pct >= 15.0) else "HARD_STOP"
            break

        # Layer 5: Stagnation Time Exit
        if age_min >= stagnation_min and gain_pct < 5.0 and peak_gain_pct < 15.0:
            realized_sol += sell_slice(rem_pct, p, liq, False)
            rem_pct = 0.0
            last_reason = "STAGNATION_EXIT"
            break

        prev_liq = liq

    if rem_pct > 0.0:
        last = horizon_bars.iloc[-1]
        realized_sol += sell_slice(rem_pct, float(last["price_usd"]), float(last["liquidity_usd"]), False)
        last_reason = "TIME_EXIT"

    return (realized_sol - trade_sol) / trade_sol, last_reason, eventually_rugged


def compute_ablation_rows(
    stages: list[tuple[str, list[dict[str, Any]], list[dict[str, Any]]]],
) -> list[dict[str, Any]]:
    """Computes per-stage metrics and marginal Mean1x delta vs. previous ablation step."""
    rows: list[dict[str, Any]] = []
    prev_mean_1x: float | None = None
    for name, trades, blocked in stages:
        if not trades:
            rows.append({
                "name": name,
                "n": 0,
                "win_pct": 0.0,
                "mean_1x": 0.0,
                "mean_2x": 0.0,
                "delta_1x": None,
                "rugs": 0,
                "blocked": len(blocked),
            })
            continue
        rets_1x = [t["r_1x"] * 100.0 for t in trades]
        rets_2x = [t["r_2x"] * 100.0 for t in trades]
        mean_1x = statistics.mean(rets_1x)
        mean_2x = statistics.mean(rets_2x)
        wins = sum(1 for r in rets_1x if r > 0)
        rugs = sum(1 for t in trades if t["rugged"])
        delta_1x = (mean_1x - prev_mean_1x) if prev_mean_1x is not None else None
        prev_mean_1x = mean_1x
        rows.append({
            "name": name,
            "n": len(trades),
            "win_pct": wins / len(trades) * 100.0,
            "mean_1x": mean_1x,
            "mean_2x": mean_2x,
            "delta_1x": delta_1x,
            "rugs": rugs,
            "blocked": len(blocked),
        })
    return rows


def print_ablation_table(title: str, stages: list[tuple[str, list[dict[str, Any]], list[dict[str, Any]]]]) -> None:
    print(f"\n   STEPWISE ABLATION — {title}")
    print("   " + "-" * 89)
    for row in compute_ablation_rows(stages):
        delta_str = f"{row['delta_1x']:>+6.2f}%" if row["delta_1x"] is not None else "   base"
        print(
            f"   {row['name']:<36} | N={row['n']:>3} | Win={row['win_pct']:>4.1f}% | "
            f"Mean1x={row['mean_1x']:>+6.2f}% ({delta_str}) | Mean2x={row['mean_2x']:>+6.2f}% | "
            f"Rugs={row['rugs']:>2} | Blk={row['blocked']:>2}"
        )


def summarize_trades(name: str, trades: list[dict[str, Any]], blocked: list[dict[str, Any]]) -> None:
    if not trades:
        print(f"• {name:<36} | Trades:   0 | Blocked: {len(blocked)}")
        return
    rets_1x = [t["r_1x"] * 100.0 for t in trades]
    rets_2x = [t["r_2x"] * 100.0 for t in trades]
    wins = sum(1 for r in rets_1x if r > 0)
    rugs = sum(1 for t in trades if t["rugged"])
    gross_win = sum(r for r in rets_1x if r > 0)
    gross_loss = abs(sum(r for r in rets_1x if r < 0))
    pf = (gross_win / gross_loss) if gross_loss > 0 else float("inf")
    reasons = Counter(t["reason"] for t in trades)
    top_reasons = ", ".join(f"{k}:{v}" for k, v in reasons.most_common(4))

    block_prec_str = ""
    if blocked:
        blk_rugs = sum(1 for b in blocked if b["rugged"])
        block_prec_str = f" | Blocked={len(blocked)} ({blk_rugs}/{len(blocked)}={blk_rugs/len(blocked)*100:.0f}% rugged)"

    print(
        f"• {name:<36} | N={len(trades):>3} | Win={wins/len(trades)*100:>4.1f}% | "
        f"Mean1x={statistics.mean(rets_1x):>+6.2f}% | Mean2x={statistics.mean(rets_2x):>+6.2f}% | "
        f"Med={statistics.median(rets_1x):>+6.2f}% | PF={pf:>4.2f} | Rugs={rugs:>2}{block_prec_str}"
    )
    print(f"  Exits: {top_reasons}")


async def run_comparison() -> None:
    conn = await asyncpg.connect(DB_URL)
    tokens = await conn.fetch("""
        SELECT mint_address, symbol, name, venue, migrated_at, metadata
        FROM tracked_tokens
        WHERE metadata->>'bootstrap' IS NULL
        ORDER BY migrated_at ASC
    """)
    all_mints_sorted = [t["mint_address"] for t in tokens]
    oos_start_idx = int(len(all_mints_sorted) * 0.70)
    oos_mints = set(all_mints_sorted[oos_start_idx:])

    bars_rows = await conn.fetch(
        """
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
            WHERE ts.mint_address = ANY($1::varchar[])
              AND ts.price_usd > 0
        )
        SELECT DISTINCT ON (mint_address, bucket)
            mint_address, bucket, price_usd, liquidity_usd, fdv_usd,
            volume_1h_usd, volume_5m_usd, buys_5m, sells_5m,
            top_10_holder_percent, mint_authority_revoked,
            freeze_authority_revoked, lp_burned_or_locked
        FROM binned
        ORDER BY mint_address, bucket, snapshot_at DESC
        """,
        list(oos_mints),
    )
    await conn.close()

    bar_df = pd.DataFrame([dict(r) for r in bars_rows])
    bars_by_mint = {m: g.sort_values("bucket").reset_index(drop=True) for m, g in bar_df.groupby("mint_address")}

    shield_champ = PredictiveShield(model_path=CHAMPION_PATH)
    shield_heuristic = PredictiveShield(model_path=CHAMPION_PATH.parent / "__nonexistent__.json")

    seen_symbols: dict[str, int] = {}

    results: dict[str, list[dict[str, Any]]] = {
        "cons_base": [],
        "cons_smart_unshielded": [],
        "cons_spoof_only": [],
        "cons_pre_entry_only": [],
        "cons_model": [],
        "cons_blocked_spoof": [],
        "cons_blocked_champ": [],
        "cons_blocked_heur": [],
        "snipe_base": [],
        "snipe_smart_unshielded": [],
        "snipe_heur": [],
        "snipe_pre_entry_only": [],
        "snipe_model": [],
        "snipe_tuned": [],
        "snipe_blocked_champ": [],
        "snipe_blocked_tuned": [],
        "snipe_blocked_heur": [],
    }

    for tok in tokens:
        mint = tok["mint_address"]
        sym_norm = (tok["symbol"] or "").strip().upper()
        copycat = seen_symbols.get(sym_norm, 0) if sym_norm else 0
        if sym_norm:
            seen_symbols[sym_norm] = copycat + 1

        if mint not in oos_mints:
            continue
        bars = bars_by_mint.get(mint)
        if bars is None or len(bars) < 10:
            continue

        raw_meta = tok["metadata"]
        if isinstance(raw_meta, str):
            try:
                raw_meta = json.loads(raw_meta)
            except Exception:
                raw_meta = {}
        meta_feats = extract_metadata_features(tok["symbol"], tok["name"], raw_meta, copycat)
        migrated_at = tok["migrated_at"]

        # ── 1. CONSERVATIVE SLEEVE (EXP-002 Pullback on 5m bars) ──
        bars_5m = bars.copy()
        bars_5m["b5"] = bars_5m["bucket"].dt.floor("5min")
        b5_agg = bars_5m.groupby("b5").agg(
            high=("price_usd", "max"),
            close=("price_usd", "last"),
            liquidity=("liquidity_usd", "last"),
            vol1h=("volume_1h_usd", "last"),
            vol5m=("volume_5m_usd", "max"),
            last_bucket=("bucket", "last"),
        ).reset_index()
        if len(b5_agg) >= 7:
            b5_closed = b5_agg.iloc[:-1].reset_index(drop=True)
            b5_closed["eff_vol5m"] = pd.to_numeric(b5_closed["vol5m"], errors="coerce").fillna(b5_closed["vol1h"] / 12.0)
            rsi = compute_rsi(b5_closed["close"].tolist(), 14)
            cum_p = 0.0
            max_v = 0.0
            for i in range(len(b5_closed)):
                r5 = b5_closed.iloc[i]
                cum_p = max(cum_p, float(r5["high"]))
                max_v = max(max_v, float(r5["eff_vol5m"]))
                if i < 5 or cum_p <= 0:
                    continue
                age_m = ((r5["b5"] + timedelta(minutes=5)) - migrated_at).total_seconds() / 60.0
                if age_m < 15.0 or age_m > 360.0 or float(r5["liquidity"]) < 12000.0:
                    continue
                dd = (cum_p - float(r5["close"])) / cum_p
                vol_ok = max_v <= 0 or float(r5["eff_vol5m"]) <= 0.5 * max_v
                if 0.40 <= dd <= 0.70 and vol_ok and rsi[i] > 35.0 and rsi[i - 1] <= 35.0:
                    # Locate entry 1m bar after trigger
                    trig_t = r5["b5"] + timedelta(minutes=5)
                    post_idx = bars.index[bars["bucket"] >= trig_t].tolist()
                    if not post_idx:
                        break
                    ei = post_idx[0]
                    assert_no_lookahead(bars, ei, trig_t)
                    feats = build_features_from_bar(
                        bars.iloc[ei], bars.iloc[max(0, ei - 5)], cum_p, float(bars.iloc[: ei + 1]["liquidity_usd"].max()), meta_feats
                    )
                    sc_champ = shield_champ.score(feats)
                    sc_heur = shield_heuristic.score(feats)

                    r1_b, reas_b, rug_b = simulate_position(bars, ei, 0.10, "conservative", meta_feats, None, False, 1.0)
                    r2_b, _, _ = simulate_position(bars, ei, 0.10, "conservative", meta_feats, None, False, 2.0)
                    results["cons_base"].append({"r_1x": r1_b, "r_2x": r2_b, "reason": reas_b, "rugged": rug_b})

                    r1_s, reas_s, rug_s = simulate_position(bars, ei, 0.10, "conservative", meta_feats, None, True, 1.0)
                    r2_s, _, _ = simulate_position(bars, ei, 0.10, "conservative", meta_feats, None, True, 2.0)
                    results["cons_smart_unshielded"].append({"r_1x": r1_s, "r_2x": r2_s, "reason": reas_s, "rugged": rug_s})

                    if meta_feats["has_unicode_spoof"] == 1.0:
                        results["cons_blocked_spoof"].append({"rugged": rug_b})
                    else:
                        results["cons_spoof_only"].append({"r_1x": r1_s, "r_2x": r2_s, "reason": reas_s, "rugged": rug_s})

                    if sc_heur["p_rug"] >= 0.85:
                        results["cons_blocked_heur"].append({"rugged": rug_b})

                    if sc_champ["p_rug"] >= 0.85 or meta_feats["has_unicode_spoof"] == 1.0:
                        results["cons_blocked_champ"].append({"rugged": rug_b})
                    else:
                        r1_p, reas_p, rug_p = simulate_position(
                            bars, ei, 0.10, "conservative", meta_feats, shield_champ, True, 1.0, use_mid_trade_shield=False
                        )
                        r2_p, _, _ = simulate_position(
                            bars, ei, 0.10, "conservative", meta_feats, shield_champ, True, 2.0, use_mid_trade_shield=False
                        )
                        results["cons_pre_entry_only"].append({"r_1x": r1_p, "r_2x": r2_p, "reason": reas_p, "rugged": rug_p})

                        r1_m, reas_m, rug_m = simulate_position(bars, ei, 0.10, "conservative", meta_feats, shield_champ, True, 1.0)
                        r2_m, _, _ = simulate_position(bars, ei, 0.10, "conservative", meta_feats, shield_champ, True, 2.0)
                        results["cons_model"].append({"r_1x": r1_m, "r_2x": r2_m, "reason": reas_m, "rugged": rug_m})
                    break

        # ── 2. AGGRESSIVE SNIPE SLEEVE (snipe_migration: age 1m–10m, liq >= $10k, strong buy velocity) ──
        for ei in range(1, min(len(bars) - 2, 12)):
            cur = bars.iloc[ei]
            age_m = (cur["bucket"] - migrated_at).total_seconds() / 60.0
            if age_m < 1.0 or age_m > 10.0:
                continue
            liq = float(cur["liquidity_usd"])
            buys = float(cur["buys_5m"] or 0.0)
            sells = float(cur["sells_5m"] or 0.0)
            prev_p = float(bars.iloc[max(0, ei - 5)]["price_usd"])
            ret5 = ((float(cur["price_usd"]) - prev_p) / prev_p * 100.0) if prev_p > 0 else 0.0
            if liq >= 10_000.0 and buys >= 10.0 and (buys / max(1.0, sells)) >= 1.3 and ret5 >= -20.0:
                hist = bars.iloc[: ei + 1]
                feats = build_features_from_bar(
                    cur, bars.iloc[max(0, ei - 5)], float(hist["price_usd"].max()), float(hist["liquidity_usd"].max()), meta_feats
                )
                sc_champ = shield_champ.score(feats)
                sc_heur = shield_heuristic.score(feats)

                r1_b, reas_b, rug_b = simulate_position(bars, ei, 0.05, "snipe", meta_feats, None, False, 1.0)
                r2_b, _, _ = simulate_position(bars, ei, 0.05, "snipe", meta_feats, None, False, 2.0)
                results["snipe_base"].append({"r_1x": r1_b, "r_2x": r2_b, "reason": reas_b, "rugged": rug_b})

                r1_su, reas_su, rug_su = simulate_position(bars, ei, 0.05, "snipe", meta_feats, None, True, 1.0)
                r2_su, _, _ = simulate_position(bars, ei, 0.05, "snipe", meta_feats, None, True, 2.0)
                results["snipe_smart_unshielded"].append({"r_1x": r1_su, "r_2x": r2_su, "reason": reas_su, "rugged": rug_su})

                if sc_heur["p_rug"] >= 0.78:
                    results["snipe_blocked_heur"].append({"rugged": rug_b})
                else:
                    r1_h, reas_h, rug_h = simulate_position(bars, ei, 0.05, "snipe", meta_feats, shield_heuristic, True, 1.0)
                    r2_h, _, _ = simulate_position(bars, ei, 0.05, "snipe", meta_feats, shield_heuristic, True, 2.0)
                    results["snipe_heur"].append({"r_1x": r1_h, "r_2x": r2_h, "reason": reas_h, "rugged": rug_h})

                if sc_champ["p_rug"] >= 0.78 or meta_feats["has_unicode_spoof"] == 1.0:
                    results["snipe_blocked_champ"].append({"rugged": rug_b})
                else:
                    r1_p, reas_p, rug_p = simulate_position(
                        bars, ei, 0.05, "snipe", meta_feats, shield_champ, True, 1.0, use_mid_trade_shield=False
                    )
                    r2_p, _, _ = simulate_position(
                        bars, ei, 0.05, "snipe", meta_feats, shield_champ, True, 2.0, use_mid_trade_shield=False
                    )
                    results["snipe_pre_entry_only"].append({"r_1x": r1_p, "r_2x": r2_p, "reason": reas_p, "rugged": rug_p})

                    r1_m, reas_m, rug_m = simulate_position(bars, ei, 0.05, "snipe", meta_feats, shield_champ, True, 1.0)
                    r2_m, _, _ = simulate_position(bars, ei, 0.05, "snipe", meta_feats, shield_champ, True, 2.0)
                    results["snipe_model"].append({"r_1x": r1_m, "r_2x": r2_m, "reason": reas_m, "rugged": rug_m})

                if sc_champ["p_rug"] >= 0.78 or meta_feats["has_unicode_spoof"] == 1.0:
                    results["snipe_blocked_tuned"].append({"rugged": rug_b})
                else:
                    r1_t, reas_t, rug_t = simulate_position(
                        bars, ei, 0.08, "snipe", meta_feats, shield_champ, True, 1.0, jito_tip_sol=0.001
                    )
                    r2_t, _, _ = simulate_position(
                        bars, ei, 0.08, "snipe", meta_feats, shield_champ, True, 2.0, jito_tip_sol=0.001
                    )
                    results["snipe_tuned"].append({"r_1x": r1_t, "r_2x": r2_t, "reason": reas_t, "rugged": rug_t})
                break

    print("=" * 92)
    print("   TRADING OS — STRICTLY OUT-OF-SAMPLE (30% HELD-OUT MINTS) STRATEGY & MODEL COMPARISON")
    print(f"   OOS Mints Evaluated: {len(oos_mints)} (chronologically after first {oos_start_idx} train mints)")
    print(f"   Active Champion: {shield_champ.artifact.get('model_version')} | Friction: CP Depth + 0.25% DEX + {JITO_TIP_SOL} SOL Tip")
    print("=" * 92)
    print("\n1. CONSERVATIVE SLEEVE (EXP-002 Post-Migration Pullback, 0.10 SOL)")
    print("-" * 92)
    summarize_trades("Baseline (No Shield, Fixed -15%/6h)", results["cons_base"], [])
    summarize_trades("Smart Exit Only (No Shield)", results["cons_smart_unshielded"], [])
    summarize_trades("Current Model (Shield v2 + SmartExit)", results["cons_model"], results["cons_blocked_champ"])
    print_ablation_table("Conservative Sleeve", [
        ("0. Baseline (Fixed -15%/6h)", results["cons_base"], []),
        ("1. +Smart Exits (No Shield)", results["cons_smart_unshielded"], []),
        ("2. +Unicode Spoof Gate", results["cons_spoof_only"], results["cons_blocked_spoof"]),
        ("3. +Shield Pre-Entry (pRug<0.85)", results["cons_pre_entry_only"], results["cons_blocked_champ"]),
        ("4. +Mid-Trade Dump Exit", results["cons_model"], results["cons_blocked_champ"]),
    ])

    print("\n2. AGGRESSIVE SNIPE SLEEVE (snipe_migration: 1-10m Velocity)")
    print("-" * 92)
    summarize_trades("Baseline Snipe (0.05 SOL, 0.004 Tip)", results["snipe_base"], [])
    summarize_trades("Heuristic Fallback v1 + SmartExit", results["snipe_heur"], results["snipe_blocked_heur"])
    summarize_trades("Shield v2 (pRug<0.78, 0.004 Tip)", results["snipe_model"], results["snipe_blocked_champ"])
    summarize_trades("Tuned Snipe (0.08 SOL, 0.001 Tip)", results["snipe_tuned"], results["snipe_blocked_tuned"])
    print_ablation_table("Aggressive Snipe Sleeve", [
        ("0. Baseline Snipe (Fixed -20%/2h)", results["snipe_base"], []),
        ("1. +Smart Exits (No Shield)", results["snipe_smart_unshielded"], []),
        ("2. +Heuristic Shield Gate", results["snipe_heur"], results["snipe_blocked_heur"]),
        ("3. +Shield v2 Pre-Entry (pRug<0.78)", results["snipe_pre_entry_only"], results["snipe_blocked_champ"]),
        ("4. +Mid-Trade Dump Exit", results["snipe_model"], results["snipe_blocked_champ"]),
        ("5. +Tuned Size/Tip (0.08/0.001)", results["snipe_tuned"], results["snipe_blocked_tuned"]),
    ])
    print("=" * 92)


if __name__ == "__main__":
    asyncio.run(run_comparison())
