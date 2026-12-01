"""PROTOCOL.md-Compliant Backtest Replay Harness for EXP-002 (Post-Migration Pullback).

Replays recorded point-in-time PostgreSQL `token_snapshots` with:
  - Strict closed 5-minute bar evaluation (no look-ahead, no repainting)
  - Collector gap audit (`collector_gaps`)
  - Point-in-time matched counterfactual baselines (EXP-002 cohort matching)
  - Depth-based constant-product slippage + DEX fees + Jito tips at 1x and 2x friction
  - 15% random fill-failure model (seeded deterministically)
  - Side-by-side A/B comparison: Pure Protocol 6h Hold vs. Bot 3 5-Layer Managed Exit
"""
from __future__ import annotations

import asyncio
import random
import statistics
from datetime import datetime, timedelta
import asyncpg
import pandas as pd

DB_URL = "postgresql:///trading_os"
SOL_USD = 150.0
TRADE_SOL = 0.10
TRADE_USD = TRADE_SOL * SOL_USD
MIN_LIQ_USD = 12000.0
JITO_TIP_SOL = 0.004  # provisional per RULES.md §3 (0.003–0.005 SOL)
DEX_FEE_RATE = 0.0025


def cp_impact(trade_usd: float, liq_usd: float) -> float:
    """Constant-product AMM slippage fraction: dx / (0.5 * liq + dx)."""
    if liq_usd <= 0:
        return 0.99
    return trade_usd / (0.5 * liq_usd + trade_usd)


def net_return_with_friction(
    entry_p: float,
    entry_liq: float,
    exit_p: float,
    exit_liq: float,
    cost_mult: float = 1.0,
) -> float:
    """Net percentage return after constant-product depth slippage, DEX fee, and Jito tips."""
    if entry_p <= 0 or exit_p <= 0 or exit_liq <= 0:
        return -1.0

    # Entry cost
    in_impact = cp_impact(TRADE_USD, entry_liq) * cost_mult
    in_fee = DEX_FEE_RATE * cost_mult
    eff_sol_in = max(0.0, TRADE_SOL - JITO_TIP_SOL * cost_mult)
    tokens_ratio = (eff_sol_in * (1.0 - min(0.95, in_impact + in_fee))) / TRADE_SOL

    # Exit value
    gross_exit_sol = TRADE_SOL * tokens_ratio * (exit_p / entry_p)
    exit_trade_usd = gross_exit_sol * SOL_USD
    out_impact = cp_impact(exit_trade_usd, exit_liq) * cost_mult
    out_fee = DEX_FEE_RATE * cost_mult
    net_exit_sol = max(0.0, gross_exit_sol * (1.0 - min(0.95, out_impact + out_fee)) - JITO_TIP_SOL * cost_mult)

    return (net_exit_sol - TRADE_SOL) / TRADE_SOL


def compute_rsi_series(closes: list[float], max_period: int = 14) -> list[float]:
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


def simulate_managed_5layer(
    post_snaps: pd.DataFrame,
    entry_p: float,
    entry_liq: float,
    cost_mult: float = 1.0,
) -> tuple[float, str]:
    """Replays Bot 3's 5-layer exit logic on recorded post-entry snapshots with depth-based slippage."""
    if post_snaps.empty or entry_p <= 0:
        return 0.0, "NO_DATA"

    rem_pct = 100.0
    tp1_taken = False
    tp2_taken = False
    peak_p = entry_p
    peak_liq = entry_liq
    prev_liq = entry_liq
    realized_sol = 0.0
    last_reason = "TIME_EXIT"

    # Entry net multiplier (slippage + fee + Jito tip)
    in_impact = cp_impact(TRADE_USD, entry_liq) * cost_mult
    eff_sol_in = max(0.0, TRADE_SOL - JITO_TIP_SOL * cost_mult)
    entry_eff_factor = (eff_sol_in * (1.0 - min(0.95, in_impact + DEX_FEE_RATE * cost_mult))) / TRADE_SOL

    def sell_slice(slice_pct: float, price: float, liq: float, emergency: bool) -> float:
        if price <= 0 or liq <= 0:
            return 0.0
        gross_sol = TRADE_SOL * (slice_pct / 100.0) * entry_eff_factor * (price / entry_p)
        imp = cp_impact(gross_sol * SOL_USD, liq) * cost_mult * (2.0 if emergency else 1.0)
        fee = DEX_FEE_RATE * cost_mult
        return max(0.0, gross_sol * (1.0 - min(0.95, imp + fee)) - JITO_TIP_SOL * cost_mult)

    for _, row in post_snaps.iterrows():
        p = float(row["price_usd"])
        liq = float(row["liquidity_usd"])
        peak_p = max(peak_p, p)
        peak_liq = max(peak_liq, liq)

        gain_pct = ((p - entry_p) / entry_p) * 100.0 if entry_p > 0 else -100.0
        peak_gain_pct = ((peak_p - entry_p) / entry_p) * 100.0

        # Dynamic stop floor
        stop_p = entry_p * 0.85
        if tp2_taken or peak_gain_pct >= 80.0:
            stop_p = max(peak_p * 0.88, entry_p * 1.40)
        elif tp1_taken or peak_gain_pct >= 35.0:
            stop_p = max(peak_p * 0.85, entry_p * 1.00)
        elif peak_gain_pct >= 15.0:
            stop_p = max(stop_p, entry_p * 0.95)

        # Layer 1: Liquidity Drain Shield
        tick_drop = ((prev_liq - liq) / prev_liq * 100.0) if prev_liq > 0 else 0.0
        peak_drop = ((peak_liq - liq) / peak_liq * 100.0) if peak_liq > 0 else 0.0
        if p <= 0 or liq < 8000.0 or tick_drop >= 15.0 or peak_drop >= 25.0:
            realized_sol += sell_slice(rem_pct, p, liq, emergency=True)
            rem_pct = 0.0
            last_reason = "LIQ_DRAIN_EXIT"
            break

        # Layer 2: Partial TPs
        if not tp2_taken and gain_pct >= 80.0 and rem_pct > 25.0:
            amt = min(rem_pct - 25.0, 25.0 if tp1_taken else 75.0)
            realized_sol += sell_slice(amt, p, liq, emergency=False)
            rem_pct -= amt
            tp1_taken = tp2_taken = True
        elif not tp1_taken and gain_pct >= 35.0 and rem_pct >= 50.0:
            realized_sol += sell_slice(50.0, p, liq, emergency=False)
            rem_pct -= 50.0
            tp1_taken = True

        # Layer 4: Trailing / Hard Stop
        if p <= stop_p:
            realized_sol += sell_slice(rem_pct, p, liq, emergency=False)
            rem_pct = 0.0
            last_reason = "TRAIL_STOP" if (tp1_taken or peak_gain_pct >= 15.0) else "HARD_STOP"
            break

        prev_liq = liq

    # Close any remaining moonbag at horizon end
    if rem_pct > 0:
        last_row = post_snaps.iloc[-1]
        realized_sol += sell_slice(rem_pct, float(last_row["price_usd"]), float(last_row["liquidity_usd"]), False)
        last_reason = "TIME_EXIT"

    return (realized_sol - TRADE_SOL) / TRADE_SOL, last_reason


async def run_backtest() -> None:
    conn = await asyncpg.connect(DB_URL)

    # 1. Collector gaps audit (PROTOCOL.md §2)
    gaps = await conn.fetch("SELECT source, severity, gap_start, gap_end FROM collector_gaps ORDER BY gap_start DESC")
    crit_gaps = [g for g in gaps if g["severity"] == "critical"]

    # 2. Summary metadata + SQL-aggregated 5-minute bars (avoids loading millions of raw rows)
    meta_row = await conn.fetchrow("""
        SELECT
            min(ts.snapshot_at) AS t_min,
            max(ts.snapshot_at) AS t_max,
            count(*)::bigint AS total_snaps,
            count(DISTINCT ts.mint_address)::int AS n_tokens
        FROM token_snapshots ts
        JOIN tracked_tokens tt ON ts.mint_address = tt.mint_address
        WHERE tt.metadata->>'bootstrap' IS NULL
    """)
    if not meta_row or not meta_row["total_snaps"]:
        await conn.close()
        print("No real migration snapshots found.")
        return

    bar_rows = await conn.fetch("""
        WITH binned AS (
            SELECT
                ts.mint_address,
                date_bin('5 minutes', ts.snapshot_at, '2020-01-01'::timestamptz) AS bucket,
                ts.snapshot_at,
                ts.price_usd::float AS price_usd,
                ts.liquidity_usd::float AS liquidity_usd,
                ts.volume_1h_usd::float AS volume_1h_usd,
                ts.volume_5m_usd::float AS volume_5m_usd
            FROM token_snapshots ts
            JOIN tracked_tokens tt ON ts.mint_address = tt.mint_address
            WHERE tt.metadata->>'bootstrap' IS NULL
              AND ts.price_usd > 0
        ),
        agg AS (
            SELECT
                mint_address,
                bucket,
                max(price_usd) AS high,
                max(volume_5m_usd) AS vol5m,
                count(*)::int AS snap_count
            FROM binned
            GROUP BY mint_address, bucket
        ),
        last_in_bucket AS (
            SELECT DISTINCT ON (mint_address, bucket)
                mint_address,
                bucket,
                price_usd AS close,
                liquidity_usd AS liquidity,
                volume_1h_usd AS vol1h
            FROM binned
            ORDER BY mint_address, bucket, snapshot_at DESC
        )
        SELECT
            a.mint_address,
            tt.symbol,
            tt.venue,
            tt.migrated_at,
            a.bucket,
            a.high,
            l.close,
            l.liquidity,
            l.vol1h,
            a.vol5m,
            a.snap_count
        FROM agg a
        JOIN last_in_bucket l ON a.mint_address = l.mint_address AND a.bucket = l.bucket
        JOIN tracked_tokens tt ON a.mint_address = tt.mint_address
        ORDER BY a.mint_address, a.bucket ASC
    """)

    bars_df = pd.DataFrame([dict(r) for r in bar_rows])
    if bars_df.empty:
        await conn.close()
        print("No closed 5-minute bars found.")
        return

    t_min, t_max = meta_row["t_min"], meta_row["t_max"]
    hours = (t_max - t_min).total_seconds() / 3600.0
    n_tokens = meta_row["n_tokens"]

    print("=" * 76)
    print("        TRADING OS — EXP-002 PROTOCOL.md BACKTEST REPLAY HARNESS")
    print(f" Window: {t_min.strftime('%Y-%m-%d %H:%M UTC')} → {t_max.strftime('%Y-%m-%d %H:%M UTC')} ({hours:.2f}h)")
    print(f" Snapshots: {meta_row['total_snaps']:,} | Real Migrations: {n_tokens} | Collector Gaps: {len(gaps)} ({len(crit_gaps)} critical)")
    print(f" Friction: Constant-Product Depth Slippage + 0.25% DEX + {JITO_TIP_SOL} SOL Jito Tip | Trade: {TRADE_SOL} SOL")
    print("=" * 76)

    meta_by_mint: dict[str, dict] = {}
    bars_by_mint: dict[str, pd.DataFrame] = {}
    for mint, g in bars_df.groupby("mint_address"):
        g = g.sort_values("bucket").reset_index(drop=True)
        bars_by_mint[mint] = g
        meta_by_mint[mint] = {
            "symbol": g["symbol"].iloc[0] or mint[:8],
            "venue": g["venue"].iloc[0],
            "migrated_at": g["migrated_at"].iloc[0],
        }

    # Replay closed 5-minute bars strictly chronologically to detect triggers
    rng = random.Random(42)  # deterministic seed for 15% fill-failure simulation
    candidate_triggers = []

    for mint, bars in bars_by_mint.items():
        if int(bars["snap_count"].sum()) < 15 or len(bars) < 7:
            continue
        migrated_at = meta_by_mint[mint]["migrated_at"]
        last_bucket = bars["bucket"].max()
        closed_bars = bars[bars["bucket"] < last_bucket].reset_index(drop=True)
        if len(closed_bars) < 6:
            continue

        closed_bars["eff_vol5m"] = pd.to_numeric(closed_bars["vol5m"], errors="coerce").fillna(closed_bars["vol1h"] / 12.0)
        closes = closed_bars["close"].tolist()
        rsi = compute_rsi_series(closes, 14)

        cum_peak = 0.0
        max_vol5m = 0.0

        for i in range(len(closed_bars)):
            row = closed_bars.iloc[i]
            cum_peak = max(cum_peak, float(row["high"]))
            max_vol5m = max(max_vol5m, float(row["eff_vol5m"]))
            if i < 5 or cum_peak <= 0:
                continue

            bar_close_time = row["bucket"] + timedelta(minutes=5)
            age_min = (bar_close_time - migrated_at).total_seconds() / 60.0
            if age_min < 15.0 or age_min > 360.0:
                continue

            liq = float(row["liquidity"])
            if liq < MIN_LIQ_USD:
                continue

            dd = (cum_peak - float(row["close"])) / cum_peak
            vol_ok = max_vol5m <= 0 or float(row["eff_vol5m"]) <= 0.5 * max_vol5m
            rsi_cross = rsi[i] > 35.0 and rsi[i - 1] <= 35.0

            if 0.40 <= dd <= 0.70 and vol_ok and rsi_cross:
                candidate_triggers.append({
                    "mint": mint,
                    "symbol": meta_by_mint[mint]["symbol"],
                    "venue": meta_by_mint[mint]["venue"],
                    "migrated_at": migrated_at,
                    "trigger_at": bar_close_time,
                    "age_min": age_min,
                    "dd_pct": dd * 100.0,
                })
                break  # 1 trade per token per EXP-002

    # Determine only the mints we actually need raw snapshots for (triggers + bar-matched candidate controls)
    triggered_mints_all = {t["mint"] for t in candidate_triggers}
    relevant_mints = set(triggered_mints_all)
    for t in candidate_triggers:
        trig_t = t["trigger_at"]
        for cand_mint, cm in meta_by_mint.items():
            if cand_mint in triggered_mints_all:
                continue
            if cm["venue"] != t["venue"] or abs((cm["migrated_at"] - t["migrated_at"]).total_seconds()) > 7200:
                continue
            cand_age_min = (trig_t - cm["migrated_at"]).total_seconds() / 60.0
            if not (t["age_min"] * 0.75 <= cand_age_min <= t["age_min"] * 1.25):
                continue
            cand_bars = bars_by_mint.get(cand_mint)
            if cand_bars is None:
                continue
            pit_bars = cand_bars[(cand_bars["bucket"] <= trig_t) & (cand_bars["bucket"] >= trig_t - timedelta(minutes=10))]
            if pit_bars.empty:
                continue
            approx_liq = float(pit_bars.iloc[-1]["liquidity"])
            if approx_liq > 0:
                relevant_mints.add(cand_mint)

    by_mint: dict[str, pd.DataFrame] = {}
    if relevant_mints:
        raw_rows = await conn.fetch(
            """
            SELECT mint_address, snapshot_at, price_usd::float AS price_usd, liquidity_usd::float AS liquidity_usd
            FROM token_snapshots
            WHERE mint_address = ANY($1::varchar[])
            ORDER BY mint_address, snapshot_at ASC
            """,
            list(relevant_mints),
        )
        raw_df = pd.DataFrame([dict(r) for r in raw_rows])
        for mint, g in raw_df.groupby("mint_address"):
            by_mint[mint] = g.sort_values("snapshot_at").reset_index(drop=True)
    await conn.close()

    triggers = []
    for cand in candidate_triggers:
        g = by_mint.get(cand["mint"])
        if g is None:
            continue
        entry_time = cand["trigger_at"] + timedelta(seconds=5)
        post = g[g["snapshot_at"] >= entry_time]
        if len(post) < 2:
            continue
        entry_row = post.iloc[0]
        entry_p = float(entry_row["price_usd"])
        entry_liq = float(entry_row["liquidity_usd"])
        if entry_p <= 0 or entry_liq < MIN_LIQ_USD:
            continue

        horizon_end = entry_time + timedelta(hours=6)
        window = post[post["snapshot_at"] <= horizon_end]
        exit_row = window.iloc[-1]
        exit_p = float(exit_row["price_usd"])
        exit_liq = float(exit_row["liquidity_usd"])
        filled = rng.random() >= 0.15

        triggers.append({
            **cand,
            "entry_p": entry_p,
            "entry_liq": entry_liq,
            "exit_p": exit_p,
            "exit_liq": exit_liq,
            "filled": filled,
            "post_window": window.iloc[1:],
        })

    triggered_mints = {t["mint"] for t in triggers}
    print(f"\n1. SIGNAL FREQUENCY & FILL MODEL")
    print("-" * 60)
    print(f"• Closed-Bar EXP-002 Triggers Fired: {len(triggers)}")
    filled_triggers = [t for t in triggers if t["filled"]]
    fill_rate = (len(filled_triggers) / len(triggers) * 100.0) if triggers else 0.0
    print(f"• Simulated Fills (15% failure penalty): {len(filled_triggers)} / {len(triggers)} ({fill_rate:.1f}%)")

    if not triggers:
        print("\nNo closed-bar EXP-002 triggers met all 5 strict criteria in this window yet.")
        print("Outcome: INCONCLUSIVE (requires >= 100 matched pairs per PROTOCOL.md §7).")
        return

    # 3. Point-in-time Matched Counterfactual Baseline Selection (EXP-002 §Matched Baseline)
    used_controls: set[str] = set()
    matched_results = []
    unmatched = 0

    for t in filled_triggers:
        best_ctrl = None
        best_dist = float("inf")
        trig_t = t["trigger_at"]

        for cand_mint, cand_g in by_mint.items():
            if cand_mint in triggered_mints or cand_mint in used_controls:
                continue
            cm = meta_by_mint[cand_mint]
            if cm["venue"] != t["venue"]:
                continue
            # Same migration cohort within +/- 2h
            if abs((cm["migrated_at"] - t["migrated_at"]).total_seconds()) > 7200:
                continue
            cand_age_min = (trig_t - cm["migrated_at"]).total_seconds() / 60.0
            if not (t["age_min"] * 0.75 <= cand_age_min <= t["age_min"] * 1.25):
                continue

            # Point-in-time snapshot at or before trigger (within 5 min)
            pit = cand_g[(cand_g["snapshot_at"] <= trig_t) & (cand_g["snapshot_at"] >= trig_t - timedelta(minutes=5))]
            if pit.empty:
                continue
            c_liq = float(pit.iloc[-1]["liquidity_usd"])
            if not (t["entry_liq"] * 0.80 <= c_liq <= t["entry_liq"] * 1.20):
                continue

            # Ensure control has post-trigger data
            c_post = cand_g[cand_g["snapshot_at"] >= trig_t + timedelta(seconds=5)]
            if len(c_post) < 2:
                continue

            dist = abs(c_liq - t["entry_liq"]) / max(1.0, t["entry_liq"])
            if dist < best_dist:
                best_dist = dist
                best_ctrl = (cand_mint, c_post)

        r_proto_1x = net_return_with_friction(t["entry_p"], t["entry_liq"], t["exit_p"], t["exit_liq"], 1.0)
        r_proto_2x = net_return_with_friction(t["entry_p"], t["entry_liq"], t["exit_p"], t["exit_liq"], 2.0)
        r_mgd_1x, mgd_reason = simulate_managed_5layer(t["post_window"], t["entry_p"], t["entry_liq"], 1.0)
        r_mgd_2x, _ = simulate_managed_5layer(t["post_window"], t["entry_p"], t["entry_liq"], 2.0)

        ctrl_mint = None
        r_ctrl_1x = r_ctrl_2x = None
        if best_ctrl:
            ctrl_mint, c_post = best_ctrl
            used_controls.add(ctrl_mint)
            c_win = c_post[c_post["snapshot_at"] <= trig_t + timedelta(hours=6)]
            c_en, c_ex = c_win.iloc[0], c_win.iloc[-1]
            r_ctrl_1x = net_return_with_friction(float(c_en["price_usd"]), float(c_en["liquidity_usd"]), float(c_ex["price_usd"]), float(c_ex["liquidity_usd"]), 1.0)
            r_ctrl_2x = net_return_with_friction(float(c_en["price_usd"]), float(c_en["liquidity_usd"]), float(c_ex["price_usd"]), float(c_ex["liquidity_usd"]), 2.0)
        else:
            unmatched += 1

        matched_results.append({
            **t,
            "ctrl_mint": ctrl_mint,
            "r_proto_1x": r_proto_1x,
            "r_proto_2x": r_proto_2x,
            "r_mgd_1x": r_mgd_1x,
            "r_mgd_2x": r_mgd_2x,
            "mgd_reason": mgd_reason,
            "r_ctrl_1x": r_ctrl_1x,
            "r_ctrl_2x": r_ctrl_2x,
            "d_1x": (r_proto_1x - r_ctrl_1x) if r_ctrl_1x is not None else None,
            "d_2x": (r_proto_2x - r_ctrl_2x) if r_ctrl_2x is not None else None,
        })

    print("\n2. TRADE-BY-TRADE REPLAY (1x DEPTH FRICTION)")
    print("-" * 76)
    for m in matched_results:
        ctrl_str = f"Ctrl={m['r_ctrl_1x']*100:+.1f}% (d={m['d_1x']*100:+.1f}%)" if m["r_ctrl_1x"] is not None else "Unmatched"
        print(
            f"• {m['symbol']:<9} | DD=-{m['dd_pct']:.0f}% | Liq=${m['entry_liq']:>7,.0f} | "
            f"Proto-6h: {m['r_proto_1x']*100:>+6.1f}% | 5-Layer: {m['r_mgd_1x']*100:>+6.1f}% ({m['mgd_reason']:<14}) | {ctrl_str}"
        )

    proto_1x = [m["r_proto_1x"] * 100 for m in matched_results]
    proto_2x = [m["r_proto_2x"] * 100 for m in matched_results]
    mgd_1x = [m["r_mgd_1x"] * 100 for m in matched_results]
    mgd_2x = [m["r_mgd_2x"] * 100 for m in matched_results]
    d_1x_list = [m["d_1x"] * 100 for m in matched_results if m["d_1x"] is not None]

    print("\n3. A/B STRATEGY COMPARISON & PROTOCOL.md SCORECARD")
    print("-" * 76)
    print(f"• Matched Pairs: {len(d_1x_list)} / {len(matched_results)} (Unmatched rate: {unmatched/len(matched_results)*100:.1f}%)")
    print(f"• Track A [exp-002-protocol-6h]    Mean Net Return: 1x={statistics.mean(proto_1x):+.2f}% | 2x={statistics.mean(proto_2x):+.2f}%")
    print(f"• Track B [exp-002-managed-5layer] Mean Net Return: 1x={statistics.mean(mgd_1x):+.2f}% | 2x={statistics.mean(mgd_2x):+.2f}%")
    if d_1x_list:
        print(f"• Mean Excess Return vs Matched Controls (d_1x): {statistics.mean(d_1x_list):+.2f}% ({statistics.mean(d_1x_list)*100:+.0f} bps)")
    verdict = "INCONCLUSIVE (need >= 100 matched pairs across 2 regimes)" if len(d_1x_list) < 100 else "READY FOR BOOTSTRAP GATE"
    print(f"• PROTOCOL.md Verdict: {verdict}")
    print("=" * 76)


if __name__ == "__main__":
    asyncio.run(run_backtest())
