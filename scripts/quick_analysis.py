"""Fast zero-dependency snapshot analysis using asyncpg and pure Python stdlib."""
from __future__ import annotations

import asyncio
from datetime import datetime, timezone
import statistics
import asyncpg

DB_URL = "postgresql:///trading_os"


async def main():
    conn = await asyncpg.connect(DB_URL)
    
    # 1. High level statistics
    total_snaps = await conn.fetchval("SELECT count(*) FROM token_snapshots")
    total_tokens = await conn.fetchval("SELECT count(*) FROM tracked_tokens")
    time_span = await conn.fetchrow("""
        SELECT min(snapshot_at) as t_start, max(snapshot_at) as t_end 
        FROM token_snapshots
    """)
    t_start, t_end = time_span["t_start"], time_span["t_end"]
    duration_hrs = (t_end - t_start).total_seconds() / 3600.0 if t_start and t_end else 0.0

    print("=" * 72)
    print("           TRADING OS — STAGE 1 LIVE DATA ANALYSIS REPORT")
    print(f" Window: {t_start.strftime('%Y-%m-%d %H:%M:%S UTC')} to {t_end.strftime('%Y-%m-%d %H:%M:%S UTC')} ({duration_hrs:.2f} hours)")
    print(f" Total Snapshots: {total_snaps:,}  |  Total Tracked Tokens: {total_tokens}")
    print("=" * 72)

    # 2. Per-token aggregated trajectory
    query = """
    WITH token_stats AS (
        SELECT 
            ts.mint_address,
            tt.symbol,
            tt.name,
            tt.venue,
            tt.migrated_at,
            count(ts.snapshot_at) as snap_count,
            min(ts.price_usd) as min_price,
            max(ts.price_usd) as max_price,
            (array_agg(ts.price_usd ORDER BY ts.snapshot_at ASC))[1] as first_price,
            (array_agg(ts.price_usd ORDER BY ts.snapshot_at DESC))[1] as last_price,
            (array_agg(ts.liquidity_usd ORDER BY ts.snapshot_at ASC))[1] as first_liq,
            (array_agg(ts.liquidity_usd ORDER BY ts.snapshot_at DESC))[1] as last_liq,
            max(ts.liquidity_usd) as max_liq,
            max(ts.fdv_usd) as max_fdv,
            (array_agg(ts.fdv_usd ORDER BY ts.snapshot_at DESC))[1] as last_fdv,
            bool_or(ts.gatekeeper_passed) as ever_passed_gk,
            count(*) FILTER (WHERE ts.gatekeeper_passed) as gk_pass_count
        FROM token_snapshots ts
        JOIN tracked_tokens tt ON ts.mint_address = tt.mint_address
        GROUP BY ts.mint_address, tt.symbol, tt.name, tt.venue, tt.migrated_at
    )
    SELECT * FROM token_stats ORDER BY max_liq DESC;
    """
    rows = await conn.fetch(query)
    await conn.close()

    if not rows:
        print("No tokens found.")
        return

    # Process metrics
    analyzed = []
    for r in rows:
        first_p = float(r["first_price"] or 0.0)
        last_p = float(r["last_price"] or 0.0)
        max_p = float(r["max_price"] or 0.0)
        first_l = float(r["first_liq"] or 0.0)
        last_l = float(r["last_liq"] or 0.0)
        max_l = float(r["max_liq"] or 0.0)
        
        peak_gain_pct = ((max_p - first_p) / first_p * 100) if first_p > 0 else 0.0
        net_return_pct = ((last_p - first_p) / first_p * 100) if first_p > 0 else 0.0
        cur_drawdown_pct = ((max_p - last_p) / max_p * 100) if max_p > 0 else 0.0
        liq_change_pct = ((last_l - first_l) / first_l * 100) if first_l > 0 else 0.0

        analyzed.append({
            "mint": r["mint_address"],
            "symbol": r["symbol"] or r["mint_address"][:8],
            "venue": r["venue"],
            "snaps": r["snap_count"],
            "first_p": first_p,
            "last_p": last_p,
            "max_p": max_p,
            "first_l": first_l,
            "last_l": last_l,
            "max_l": max_l,
            "peak_gain_pct": peak_gain_pct,
            "net_return_pct": net_return_pct,
            "cur_drawdown_pct": cur_drawdown_pct,
            "liq_change_pct": liq_change_pct,
            "ever_passed_gk": r["ever_passed_gk"],
            "gk_pass_count": r["gk_pass_count"],
        })

    n = len(analyzed)
    
    # Section 1: Gatekeeper & Survival
    passed_gk = [t for t in analyzed if t["ever_passed_gk"]]
    drained = [t for t in analyzed if t["last_l"] < 5000 or t["liq_change_pct"] <= -75]
    
    print("\n1. SURVIVAL & GATEKEEPER PASS RATES")
    print("-" * 50)
    print(f"• Total Migrated / Discovered Tokens Tracked: {n}")
    print(f"• Tokens Qualified by Gatekeeper (Liq >= $50k & Age >= 15m): {len(passed_gk)} ({len(passed_gk)/n*100:.1f}%)")
    print(f"• Drained / Rugged / Dead Tokens (Liq < $5k or -75% collapse): {len(drained)} ({len(drained)/n*100:.1f}%)")
    
    # Section 2: Return Dynamics
    net_pos = [t for t in analyzed if t["net_return_pct"] > 0]
    net_neg = [t for t in analyzed if t["net_return_pct"] < 0]
    doubled = [t for t in analyzed if t["peak_gain_pct"] >= 100]
    
    med_peak_gain = statistics.median([t["peak_gain_pct"] for t in analyzed])
    med_net_return = statistics.median([t["net_return_pct"] for t in analyzed])
    med_drawdown = statistics.median([t["cur_drawdown_pct"] for t in analyzed])

    print("\n2. RETURN DYNAMICS POST-MIGRATION")
    print("-" * 50)
    print(f"• Tokens Net Positive from first seen: {len(net_pos)} ({len(net_pos)/n*100:.1f}%)")
    print(f"• Tokens Net Negative from first seen: {len(net_neg)} ({len(net_neg)/n*100:.1f}%)")
    print(f"• Tokens That Doubled (+100% or more at peak): {len(doubled)} ({len(doubled)/n*100:.1f}%)")
    print(f"• Median Peak Gain: {med_peak_gain:+.1f}%")
    print(f"• Median Current Return: {med_net_return:+.1f}%")
    print(f"• Median Drawdown from Peak: -{med_drawdown:.1f}%")

    # Section 3: EXP-002 Pullback Hypothesis Screening
    pullback_40_70 = [t for t in analyzed if 40.0 <= t["cur_drawdown_pct"] <= 70.0]
    severe_crash = [t for t in analyzed if t["cur_drawdown_pct"] > 70.0]

    print("\n3. EXP-002 HYPOTHESIS TESTING (40%–70% PULLBACK BRACKET)")
    print("-" * 50)
    print(f"• Tokens currently in 40%–70% Pullback Setup: {len(pullback_40_70)} ({len(pullback_40_70)/n*100:.1f}%)")
    print(f"• Tokens Crashed Beyond 70% from Peak: {len(severe_crash)} ({len(severe_crash)/n*100:.1f}%)")

    # Section 4: Top 5 Performers
    print("\n4. TOP 5 PERFORMERS (MAX GAIN TO PEAK)")
    print("-" * 50)
    top_gainers = sorted(analyzed, key=lambda x: x["peak_gain_pct"], reverse=True)[:5]
    for t in top_gainers:
        print(f"• {t['symbol']:<10} ({t['mint'][:8]}...): Peak: +{t['peak_gain_pct']:>6.1f}% | Net: {t['net_return_pct']:>+6.1f}% | Max Liq: ${t['max_l']:>10,.0f} | Cur DD: -{t['cur_drawdown_pct']:>4.1f}%")

    # Section 5: Notable Gatekeeper Candidates
    print("\n5. NOTABLE TOKENS MEETING GATEKEEPER PASS CRITERIA")
    print("-" * 50)
    top_gk = sorted(passed_gk, key=lambda x: x["last_l"], reverse=True)[:5]
    for t in top_gk:
        print(f"• {t['symbol']:<10} ({t['mint'][:8]}...): Cur Liq: ${t['last_l']:>10,.0f} | Price: ${t['last_p']:<10.6f} | Net: {t['net_return_pct']:>+6.1f}% | Passed Snaps: {t['gk_pass_count']}")

    print("\n" + "=" * 72)


if __name__ == "__main__":
    asyncio.run(main())
