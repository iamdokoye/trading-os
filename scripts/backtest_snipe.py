"""Walk-Forward Backtest & MAE/MFE Replay Harness for `snipe_migration` (v4 vs. v5).

Replays recorded point-in-time PostgreSQL `tracked_tokens` + `token_snapshots`
(zero-survivorship-bias, strictly chronological mint-grouped 70/30 Train/OOS split)
comparing the legacy v4 snipe rules against the v5 anti-bump-bot / launch-forensics /
exit-geometry / tiered-tip rules at 1x and 2x execution friction (docs/RULES.md §3).

Usage:
    python scripts/backtest_snipe.py
    python scripts/backtest_snipe.py --days 14 --cost-mult 1.0
    python scripts/backtest_snipe.py --db-url postgresql://... --json
"""
from __future__ import annotations

import argparse
import asyncio
import json
import os
import statistics
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta, timezone
from typing import Any

import asyncpg
import pandas as pd

DEFAULT_DB_URL = os.getenv("DATABASE_URL", "postgresql:///trading_os")
SOL_USD = 150.0
ENTRY_SOL = 0.05
DEX_FEE_RATE = 0.0025


@dataclass
class SnipeRuleSet:
    name: str
    min_liq_usd: float = 25_000.0
    min_buys_5m: int = 30
    min_sells_5m: int = 0
    min_buy_sell_ratio: float = 1.8
    min_vol_5m_usd: float = 0.0
    min_avg_tx_usd: float = 0.0
    spoof_ratio_cap: float = 999.0
    spoof_avg_tx_floor_usd: float = 0.0
    min_curve_fill_sec: float = 0.0
    max_curve_fill_sec: float = 1e9
    max_top10_pct: float = 100.0
    hard_stop_pct: float = 18.0
    breakeven_trigger_pct: float = 20.0
    breakeven_floor_mult: float = 0.92
    tp1_gain_pct: float = 25.0
    tp1_sell_pct: float = 65.0
    tp2_gain_pct: float = 100.0
    tp2_min_sell_pct: float = 1.0
    post_tp1_trail_frac: float = 0.78
    post_tp1_floor_mult: float = 1.02
    post_tp2_trail_frac: float = 0.82
    post_tp2_floor_mult: float = 1.60
    exhaust_min_gain_pct: float = 35.0
    exhaust_min_dd_pct: float = 14.0
    exhaust_min_sell_ratio: float = 1.8
    exhaust_min_sells: int = 10
    dead_snipe_minutes: float = 999.0
    dead_snipe_max_peak_pct: float = 5.0
    dead_snipe_max_gain_pct: float = -6.0
    stagnation_minutes: float = 25.0
    max_hold_minutes: float = 120.0
    tiered_exit_tips: bool = False


V4_RULES = SnipeRuleSet(
    name="v4",
    min_sells_5m=0,
    min_vol_5m_usd=0.0,
    min_avg_tx_usd=0.0,
    spoof_ratio_cap=999.0,
    min_curve_fill_sec=0.0,
    max_curve_fill_sec=1e9,
    max_top10_pct=100.0,
    hard_stop_pct=18.0,
    breakeven_trigger_pct=20.0,
    breakeven_floor_mult=0.92,
    tp1_sell_pct=65.0,
    tp2_gain_pct=100.0,
    tp2_min_sell_pct=1.0,
    post_tp1_trail_frac=0.78,
    post_tp1_floor_mult=1.02,
    post_tp2_trail_frac=0.82,
    post_tp2_floor_mult=1.60,
    exhaust_min_gain_pct=35.0,
    exhaust_min_dd_pct=14.0,
    exhaust_min_sell_ratio=1.8,
    exhaust_min_sells=10,
    dead_snipe_minutes=999.0,
    tiered_exit_tips=False,
)

V5_RULES = SnipeRuleSet(
    name="v5",
    min_sells_5m=5,
    min_vol_5m_usd=5_000.0,
    min_avg_tx_usd=25.0,
    spoof_ratio_cap=8.0,
    spoof_avg_tx_floor_usd=50.0,
    min_curve_fill_sec=20.0,
    max_curve_fill_sec=12 * 3600.0,
    max_top10_pct=30.0,
    hard_stop_pct=14.0,
    breakeven_trigger_pct=18.0,
    breakeven_floor_mult=1.02,
    tp1_sell_pct=50.0,
    tp2_gain_pct=85.0,
    tp2_min_sell_pct=20.0,
    post_tp1_trail_frac=0.82,
    post_tp1_floor_mult=1.04,
    post_tp2_trail_frac=0.85,
    post_tp2_floor_mult=1.55,
    exhaust_min_gain_pct=25.0,
    exhaust_min_dd_pct=12.0,
    exhaust_min_sell_ratio=1.15,
    exhaust_min_sells=15,
    dead_snipe_minutes=10.0,
    dead_snipe_max_peak_pct=5.0,
    dead_snipe_max_gain_pct=-6.0,
    tiered_exit_tips=True,
)


@dataclass
class SimulatedTrade:
    mint: str
    symbol: str
    migrated_at: str
    entry_at: str
    entry_liq_usd: float
    entry_avg_tx_usd: float
    curve_fill_sec: float | None
    hold_minutes: float
    entry_sol: float
    realized_sol: float
    pnl_sol: float
    net_pnl_pct: float
    mfe_pct: float
    mae_pct: float
    tp1_taken: bool
    tp2_taken: bool
    exit_reason: str


def cp_impact(trade_usd: float, liq_usd: float) -> float:
    if liq_usd <= 0:
        return 0.99
    return trade_usd / (0.5 * liq_usd + trade_usd)


def exit_tip_sol(entry_sol: float, action: str, tiered: bool) -> float:
    if not tiered:
        return min(0.001, max(0.0003, round(entry_sol * 0.015, 4)))
    if action in ("PARTIAL_TP", "TIME_EXIT"):
        return 0.00015
    if action == "LIQ_DRAIN_EXIT":
        return min(0.001, max(0.0003, round(entry_sol * 0.01, 4)))
    return min(0.0005, max(0.0002, round(entry_sol * 0.006, 5)))


def passes_entry_filter(
    row: dict[str, Any],
    rules: SnipeRuleSet,
    curve_fill_sec: float | None = None,
    age_from_migration_min: float = 2.0,
) -> bool:
    if age_from_migration_min < 1.5 or age_from_migration_min > 12.0:
        return False
    liq = float(row.get("liquidity_usd") or 0.0)
    price = float(row.get("price_usd") or 0.0)
    buys = int(row.get("buys_5m") or 0)
    sells = int(row.get("sells_5m") or 0)
    vol5m = float(row.get("volume_5m_usd") or 0.0)
    top10 = float(row.get("top_10_holder_percent") or 0.0)

    if price <= 0 or liq < rules.min_liq_usd:
        return False
    if buys < rules.min_buys_5m or sells < rules.min_sells_5m:
        return False
    ratio = buys / max(1, sells)
    if ratio < rules.min_buy_sell_ratio:
        return False
    if vol5m < rules.min_vol_5m_usd:
        return False
    avg_tx = vol5m / max(1, buys + sells)
    if avg_tx < rules.min_avg_tx_usd:
        return False
    if ratio > rules.spoof_ratio_cap and avg_tx < rules.spoof_avg_tx_floor_usd:
        return False
    if top10 > 0 and top10 > rules.max_top10_pct:
        return False
    if curve_fill_sec is not None:
        if curve_fill_sec < rules.min_curve_fill_sec or curve_fill_sec > rules.max_curve_fill_sec:
            return False
    return True


def simulate_snipe_trade(
    snaps: list[dict[str, Any]],
    entry_idx: int,
    rules: SnipeRuleSet,
    *,
    mint: str,
    symbol: str,
    migrated_at: datetime,
    curve_fill_sec: float | None = None,
    entry_sol: float = ENTRY_SOL,
    cost_mult: float = 1.0,
) -> SimulatedTrade:
    """Replays exact snipe exit rules tick-by-tick over recorded post-entry snapshots."""
    entry_row = snaps[entry_idx]
    entry_p = float(entry_row["price_usd"])
    entry_liq = float(entry_row["liquidity_usd"])
    entry_t: datetime = entry_row["snapshot_at"]
    entry_buys = int(entry_row.get("buys_5m") or 0)
    entry_sells = int(entry_row.get("sells_5m") or 0)
    entry_vol5m = float(entry_row.get("volume_5m_usd") or 0.0)
    entry_avg_tx = entry_vol5m / max(1, entry_buys + entry_sells)

    rem_pct = 100.0
    tp1_taken = False
    tp2_taken = False
    peak_p = entry_p
    min_p = entry_p
    peak_liq = entry_liq
    prev_liq = entry_liq
    liq_drain_strikes = 0
    realized_sol = 0.0
    exit_reason = "TIME_EXIT"
    exit_t = entry_t

    # Entry AMM depth + DEX fee multiplier (matches paper fill realism)
    in_impact = cp_impact(entry_sol * SOL_USD, entry_liq) * cost_mult
    entry_eff = max(0.0, 1.0 - min(0.95, in_impact + DEX_FEE_RATE * cost_mult))

    def sell_slice(slice_pct: float, price: float, liq: float, action: str) -> float:
        if price <= 0 or liq <= 0:
            return 0.0
        emergency = action == "LIQ_DRAIN_EXIT"
        gross_sol = entry_sol * (slice_pct / 100.0) * entry_eff * (price / entry_p)
        imp = cp_impact(gross_sol * SOL_USD, liq) * cost_mult * (2.0 if emergency else 1.0)
        fee = DEX_FEE_RATE * cost_mult
        tip = exit_tip_sol(entry_sol, action, rules.tiered_exit_tips) * cost_mult
        return max(0.0, gross_sol * (1.0 - min(0.95, imp + fee)) - tip)

    for row in snaps[entry_idx + 1 :]:
        t: datetime = row["snapshot_at"]
        p = float(row.get("price_usd") or 0.0)
        liq = float(row.get("liquidity_usd") or 0.0)
        buys = int(row.get("buys_5m") or 0)
        sells = int(row.get("sells_5m") or 0)
        exit_t = t

        if p <= 0 or liq <= 0:
            continue

        peak_p = max(peak_p, p)
        min_p = min(min_p, p)
        peak_liq = max(peak_liq, liq)

        gain_pct = ((p - entry_p) / entry_p) * 100.0
        peak_gain_pct = ((peak_p - entry_p) / entry_p) * 100.0
        dd_peak_pct = ((peak_p - p) / peak_p) * 100.0 if peak_p > 0 else 0.0
        age_min = (t - entry_t).total_seconds() / 60.0

        # Active stop floor
        stop_p = entry_p * (1.0 - rules.hard_stop_pct / 100.0)
        if tp2_taken or peak_gain_pct >= rules.tp2_gain_pct:
            stop_p = max(peak_p * rules.post_tp2_trail_frac, entry_p * rules.post_tp2_floor_mult)
        elif tp1_taken or peak_gain_pct >= rules.tp1_gain_pct:
            stop_p = max(peak_p * rules.post_tp1_trail_frac, entry_p * rules.post_tp1_floor_mult)
        elif peak_gain_pct >= rules.breakeven_trigger_pct:
            stop_p = max(stop_p, entry_p * rules.breakeven_floor_mult)

        # Layer 1: Liquidity Drain (2 consecutive strikes on non-zero reads)
        single_drop = ((prev_liq - liq) / prev_liq) * 100.0 if prev_liq > 0 else 0.0
        peak_drop = ((peak_liq - liq) / peak_liq) * 100.0 if peak_liq > 0 else 0.0
        if liq < 8000.0 or single_drop >= 15.0 or peak_drop >= 25.0:
            liq_drain_strikes += 1
            if liq_drain_strikes >= 2:
                realized_sol += sell_slice(rem_pct, p, liq, "LIQ_DRAIN_EXIT")
                rem_pct = 0.0
                exit_reason = "LIQ_DRAIN_EXIT"
                break
            prev_liq = liq
            continue
        liq_drain_strikes = 0

        # Layer 2: Partial TPs
        if not tp2_taken and gain_pct >= rules.tp2_gain_pct and rem_pct > 25.0:
            sell_amt = min(rem_pct - 25.0, 25.0 if tp1_taken else 75.0)
            if sell_amt >= rules.tp2_min_sell_pct:
                realized_sol += sell_slice(sell_amt, p, liq, "PARTIAL_TP")
                rem_pct -= sell_amt
                tp1_taken = True
                tp2_taken = True
                prev_liq = liq
                continue

        if not tp1_taken and gain_pct >= rules.tp1_gain_pct and rem_pct >= 50.0:
            sell_amt = rules.tp1_sell_pct
            realized_sol += sell_slice(sell_amt, p, liq, "PARTIAL_TP")
            rem_pct -= sell_amt
            tp1_taken = True
            prev_liq = liq
            continue

        # Layer 3: Momentum Exhaustion
        sell_ratio = sells / max(1, buys)
        if (
            gain_pct >= rules.exhaust_min_gain_pct
            and sells >= rules.exhaust_min_sells
            and sell_ratio >= rules.exhaust_min_sell_ratio
            and dd_peak_pct >= rules.exhaust_min_dd_pct
        ):
            realized_sol += sell_slice(rem_pct, p, liq, "MOMENTUM_EXHAUSTION")
            rem_pct = 0.0
            exit_reason = "MOMENTUM_EXHAUSTION"
            break

        # Layer 4: Trail / Hard Stop
        if p <= stop_p:
            action = "TRAIL_STOP" if (tp1_taken or peak_gain_pct >= rules.breakeven_trigger_pct) else "HARD_STOP"
            realized_sol += sell_slice(rem_pct, p, liq, action)
            rem_pct = 0.0
            exit_reason = action
            break

        # Layer 5: Time / Dead-snipe exit (never closes locked-profit runners)
        has_locked = tp1_taken or tp2_taken or stop_p >= entry_p
        if not has_locked:
            if age_min >= rules.max_hold_minutes:
                realized_sol += sell_slice(rem_pct, p, liq, "TIME_EXIT")
                rem_pct = 0.0
                exit_reason = "TIME_EXIT"
                break
            if (
                age_min >= rules.dead_snipe_minutes
                and peak_gain_pct < rules.dead_snipe_max_peak_pct
                and gain_pct <= rules.dead_snipe_max_gain_pct
            ):
                realized_sol += sell_slice(rem_pct, p, liq, "TIME_EXIT")
                rem_pct = 0.0
                exit_reason = "TIME_EXIT"
                break
            if age_min >= rules.stagnation_minutes and gain_pct < 5.0 and peak_gain_pct < 15.0:
                realized_sol += sell_slice(rem_pct, p, liq, "TIME_EXIT")
                rem_pct = 0.0
                exit_reason = "TIME_EXIT"
                break

        prev_liq = liq

    if rem_pct > 0:
        last_row = snaps[-1]
        realized_sol += sell_slice(
            rem_pct,
            float(last_row.get("price_usd") or 0.0),
            float(last_row.get("liquidity_usd") or 0.0),
            "TIME_EXIT",
        )
        exit_reason = "HORIZON_CLOSE"

    pnl_sol = realized_sol - entry_sol
    return SimulatedTrade(
        mint=mint,
        symbol=symbol,
        migrated_at=migrated_at.isoformat(),
        entry_at=entry_t.isoformat(),
        entry_liq_usd=round(entry_liq, 2),
        entry_avg_tx_usd=round(entry_avg_tx, 2),
        curve_fill_sec=curve_fill_sec,
        hold_minutes=round(max(0.0, (exit_t - entry_t).total_seconds() / 60.0), 2),
        entry_sol=entry_sol,
        realized_sol=round(realized_sol, 6),
        pnl_sol=round(pnl_sol, 6),
        net_pnl_pct=round((pnl_sol / entry_sol) * 100.0, 2),
        mfe_pct=round(((peak_p - entry_p) / entry_p) * 100.0, 2),
        mae_pct=round(((min_p - entry_p) / entry_p) * 100.0, 2),
        tp1_taken=tp1_taken,
        tp2_taken=tp2_taken,
        exit_reason=exit_reason,
    )


def summarize_trades(trades: list[SimulatedTrade]) -> dict[str, Any]:
    if not trades:
        return {"n": 0, "win_rate_pct": 0.0, "total_pnl_sol": 0.0, "roi_pct": 0.0, "profit_factor": 0.0}
    wins = [t for t in trades if t.pnl_sol > 0]
    losses = [t for t in trades if t.pnl_sol <= 0]
    tot_entry = sum(t.entry_sol for t in trades)
    tot_pnl = sum(t.pnl_sol for t in trades)
    gross_win = sum(t.pnl_sol for t in wins)
    gross_loss = abs(sum(t.pnl_sol for t in losses))
    pf = (gross_win / gross_loss) if gross_loss > 0 else (99.0 if gross_win > 0 else 0.0)

    by_exit: dict[str, dict[str, Any]] = {}
    for t in trades:
        b = by_exit.setdefault(t.exit_reason, {"n": 0, "pnl_sol": 0.0, "pcts": []})
        b["n"] += 1
        b["pnl_sol"] += t.pnl_sol
        b["pcts"].append(t.net_pnl_pct)
    exit_summary = {
        k: {
            "n": v["n"],
            "pnl_sol": round(v["pnl_sol"], 5),
            "avg_pct": round(statistics.mean(v["pcts"]), 2),
        }
        for k, v in sorted(by_exit.items(), key=lambda kv: kv[1]["pnl_sol"])
    }

    return {
        "n": len(trades),
        "wins": len(wins),
        "losses": len(losses),
        "win_rate_pct": round(len(wins) / len(trades) * 100.0, 1),
        "total_pnl_sol": round(tot_pnl, 5),
        "roi_pct": round((tot_pnl / tot_entry) * 100.0, 2) if tot_entry > 0 else 0.0,
        "profit_factor": round(pf, 2),
        "avg_win_pct": round(statistics.mean(t.net_pnl_pct for t in wins), 2) if wins else 0.0,
        "avg_loss_pct": round(statistics.mean(t.net_pnl_pct for t in losses), 2) if losses else 0.0,
        "median_winner_mae_pct": round(statistics.median(t.mae_pct for t in wins), 2) if wins else 0.0,
        "median_winner_mfe_pct": round(statistics.median(t.mfe_pct for t in wins), 2) if wins else 0.0,
        "median_loser_mfe_pct": round(statistics.median(t.mfe_pct for t in losses), 2) if losses else 0.0,
        "by_exit": exit_summary,
    }


def replay_cohort(
    tokens: list[dict[str, Any]],
    snaps_by_mint: dict[str, list[dict[str, Any]]],
    rules: SnipeRuleSet,
    cost_mult: float = 1.0,
) -> list[SimulatedTrade]:
    trades: list[SimulatedTrade] = []
    for tok in tokens:
        mint = tok["mint_address"]
        snaps = snaps_by_mint.get(mint)
        if not snaps or len(snaps) < 3:
            continue
        migrated_at: datetime = tok["migrated_at"]
        meta = tok.get("metadata") or {}
        if isinstance(meta, str):
            try:
                meta = json.loads(meta)
            except Exception:
                meta = {}
        raw_fill = meta.get("bonding_curve_fill_seconds") if isinstance(meta, dict) else None
        try:
            curve_fill_sec = float(raw_fill) if raw_fill is not None else None
        except (TypeError, ValueError):
            curve_fill_sec = None

        entry_idx: int | None = None
        for i, row in enumerate(snaps[:-1]):
            age_min = (row["snapshot_at"] - migrated_at).total_seconds() / 60.0
            if passes_entry_filter(row, rules, curve_fill_sec=curve_fill_sec, age_from_migration_min=age_min):
                entry_idx = i
                break

        if entry_idx is None:
            continue
        trades.append(
            simulate_snipe_trade(
                snaps,
                entry_idx,
                rules,
                mint=mint,
                symbol=tok.get("symbol") or mint[:6],
                migrated_at=migrated_at,
                curve_fill_sec=curve_fill_sec,
                cost_mult=cost_mult,
            )
        )
    return trades


async def run_backtest(db_url: str, days: int, cost_mult: float, as_json: bool) -> dict[str, Any]:
    since = datetime.now(timezone.utc) - timedelta(days=days)
    conn = await asyncpg.connect(db_url)
    try:
        tok_rows = await conn.fetch(
            """
            SELECT mint_address, symbol, venue, migrated_at, metadata
            FROM tracked_tokens
            WHERE metadata->>'bootstrap' IS NULL
              AND migrated_at >= $1
            ORDER BY migrated_at ASC
            """,
            since,
        )
        snap_rows = await conn.fetch(
            """
            SELECT
                ts.mint_address,
                ts.snapshot_at,
                ts.price_usd::float AS price_usd,
                ts.liquidity_usd::float AS liquidity_usd,
                COALESCE(ts.volume_5m_usd, ts.volume_1h_usd / 12.0)::float AS volume_5m_usd,
                COALESCE(ts.buys_5m, 0)::int AS buys_5m,
                COALESCE(ts.sells_5m, 0)::int AS sells_5m,
                COALESCE(ts.top_10_holder_percent, 0)::float AS top_10_holder_percent
            FROM token_snapshots ts
            JOIN tracked_tokens tt ON tt.mint_address = ts.mint_address
            WHERE tt.metadata->>'bootstrap' IS NULL
              AND tt.migrated_at >= $1
              AND ts.price_usd > 0
            ORDER BY ts.mint_address, ts.snapshot_at ASC
            """,
            since,
        )
    finally:
        await conn.close()

    tokens = [dict(r) for r in tok_rows]
    snaps_by_mint: dict[str, list[dict[str, Any]]] = {}
    for r in snap_rows:
        snaps_by_mint.setdefault(r["mint_address"], []).append(dict(r))

    split_idx = max(1, int(len(tokens) * 0.70))
    train_tokens = tokens[:split_idx]
    oos_tokens = tokens[split_idx:]

    report: dict[str, Any] = {
        "window_days": days,
        "cost_mult": cost_mult,
        "total_migrations": len(tokens),
        "train_migrations": len(train_tokens),
        "oos_migrations": len(oos_tokens),
        "results": {},
    }

    for rules in (V4_RULES, V5_RULES):
        train_trades = replay_cohort(train_tokens, snaps_by_mint, rules, cost_mult=cost_mult)
        oos_trades = replay_cohort(oos_tokens, snaps_by_mint, rules, cost_mult=cost_mult)
        all_trades = train_trades + oos_trades
        report["results"][rules.name] = {
            "all": summarize_trades(all_trades),
            "train": summarize_trades(train_trades),
            "oos": summarize_trades(oos_trades),
            "all_2x_friction": summarize_trades(replay_cohort(tokens, snaps_by_mint, rules, cost_mult=2.0)),
        }

    if as_json:
        print(json.dumps(report, indent=2))
    else:
        print(f"=== SNIPE_MIGRATION WALK-FORWARD BACKTEST ({days}d, {len(tokens)} migrations, cost={cost_mult}x) ===")
        for name in ("v4", "v5"):
            res = report["results"][name]
            print(f"\n--- {name.upper()} ---")
            for split in ("train", "oos", "all", "all_2x_friction"):
                s = res[split]
                print(
                    f"  {split:16s}: n={s['n']:3d}, WR={s['win_rate_pct']:5.1f}%, "
                    f"PnL={s['total_pnl_sol']:+.5f} SOL ({s['roi_pct']:+6.2f}%), PF={s['profit_factor']:.2f}, "
                    f"AvgW={s.get('avg_win_pct', 0):+5.1f}%, AvgL={s.get('avg_loss_pct', 0):+5.1f}%, "
                    f"MedWinMAE={s.get('median_winner_mae_pct', 0):+5.1f}%"
                )
            print("  Exits (all):")
            for ex, stat in res["all"].get("by_exit", {}).items():
                print(f"    {ex:20s}: n={stat['n']:3d}, pnl={stat['pnl_sol']:+.5f} SOL, avg={stat['avg_pct']:+6.2f}%")

    return report


def main() -> None:
    parser = argparse.ArgumentParser(description="Walk-forward snipe_migration backtester (v4 vs v5)")
    parser.add_argument("--db-url", default=DEFAULT_DB_URL)
    parser.add_argument("--days", type=int, default=14)
    parser.add_argument("--cost-mult", type=float, default=1.0)
    parser.add_argument("--json", action="store_true")
    args = parser.parse_args()
    asyncio.run(run_backtest(args.db_url, args.days, args.cost_mult, args.json))


if __name__ == "__main__":
    main()
