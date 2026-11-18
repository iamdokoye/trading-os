"""Exploratory data analysis of the recorded point-in-time token snapshots.

Evaluates post-migration survival rates, liquidity decay, drawdown distributions,
and Gatekeeper qualification rates over the recorded dataset.
"""
from __future__ import annotations

import asyncio
from datetime import datetime, timezone
import asyncpg
import pandas as pd
import numpy as np

DB_URL = "postgresql:///trading_os"


async def run_analysis():
    conn = await asyncpg.connect(DB_URL)
    
    # 1. Overview counts
    total_snaps = await conn.fetchval("SELECT count(*) FROM token_snapshots")
    total_tokens = await conn.fetchval("SELECT count(*) FROM tracked_tokens")
    time_span = await conn.fetchrow("""
        SELECT min(snapshot_at) as t_start, max(snapshot_at) as t_end 
        FROM token_snapshots
    """)
    
    t_start, t_end = time_span["t_start"], time_span["t_end"]
    duration_hrs = (t_end - t_start).total_seconds() / 3600.0
    
    print("=" * 70)
    print("TRADING OS - STAGE 1 PRELIMINARY DATA ANALYSIS REPORT")
    print(f"Time Window: {t_start.strftime('%Y-%m-%d %H:%M:%S UTC')} to {t_end.strftime('%Y-%m-%d %H:%M:%S UTC')} ({duration_hrs:.2f} hours)")
    print(f"Total Snapshots: {total_snaps:,} | Total Tracked Tokens: {total_tokens}")
    print("=" * 70)
    
    # 2. Pull all snapshots for analysis
    rows = await conn.fetch("""
        SELECT 
            ts.mint_address,
            tt.symbol,
            tt.name,
            tt.venue,
            tt.migrated_at,
            ts.snapshot_at,
            ts.price_usd::float,
            ts.liquidity_usd::float,
            ts.fdv_usd::float,
            ts.volume_1h_usd::float,
            ts.gatekeeper_passed
        FROM token_snapshots ts
        JOIN tracked_tokens tt ON ts.mint_address = tt.mint_address
        ORDER BY ts.mint_address, ts.snapshot_at ASC
    """)
    
    df = pd.DataFrame([dict(r) for r in rows])
    await conn.close()
    
    if df.empty:
        print("No snapshot data available.")
        return

    # Filter out initial bootstrap tokens if wanted, or analyze all
    tokens = df.groupby("mint_address")
    
    summary = []
    for mint, group in tokens:
        group = group.sort_values("snapshot_at")
        symbol = group["symbol"].iloc[0] or mint[:8]
        migrated_at = group["migrated_at"].iloc[0]
        snap_count = len(group)
        
        first_liq = group["liquidity_usd"].iloc[0]
        last_liq = group["liquidity_usd"].iloc[-1]
        max_liq = group["liquidity_usd"].max()
        
        first_price = group["price_usd"].iloc[0]
        last_price = group["price_usd"].iloc[-1]
        max_price = group["price_usd"].max()
        min_price = group["price_usd"].min()
        
        max_fdv = group["fdv_usd"].max()
        last_fdv = group["fdv_usd"].iloc[-1]
        
        ever_passed_gk = group["gatekeeper_passed"].any()
        passed_gk_count = group["gatekeeper_passed"].sum()
        
        # Max drawdown from peak after peak is reached
        peak_idx = group["price_usd"].idxmax()
        post_peak = group.loc[peak_idx:]
        if len(post_peak) > 1 and max_price > 0:
            lowest_after_peak = post_peak["price_usd"].min()
            max_drawdown = (max_price - lowest_after_peak) / max_price
            cur_drawdown = (max_price - last_price) / max_price
        else:
            max_drawdown = 0.0
            cur_drawdown = 0.0

        # Return from first recorded price to peak, and first to last
        gain_to_peak = ((max_price - first_price) / first_price) if first_price > 0 else 0.0
        net_return = ((last_price - first_price) / first_price) if first_price > 0 else 0.0
        
        # Liquidity change
        liq_change = ((last_liq - first_liq) / first_liq) if first_liq > 0 else 0.0

        summary.append({
            "mint": mint,
            "symbol": symbol,
            "snaps": snap_count,
            "first_liq": first_liq,
            "last_liq": last_liq,
            "max_liq": max_liq,
            "first_price": first_price,
            "max_price": max_price,
            "last_price": last_price,
            "max_fdv": max_fdv,
            "last_fdv": last_fdv,
            "gain_to_peak_pct": gain_to_peak * 100,
            "net_return_pct": net_return * 100,
            "max_drawdown_pct": max_drawdown * 100,
            "cur_drawdown_pct": cur_drawdown * 100,
            "liq_change_pct": liq_change * 100,
            "ever_passed_gk": ever_passed_gk,
            "passed_gk_snaps": passed_gk_count,
        })
        
    res = pd.DataFrame(summary)
    
    # 3. Overall Statistics
    print("\n--- 1. SURVIVAL & GATEKEEPER PASS RATES ---")
    total_analyzed = len(res)
    passed_gk = res[res["ever_passed_gk"] == True]
    print(f"Total tokens analyzed: {total_analyzed}")
    print(f"Tokens ever passing Gatekeeper (Liquidity >= $50k & Age >= 15m): {len(passed_gk)} ({len(passed_gk)/total_analyzed*100:.1f}%)")
    
    # Dead / rugged check (liquidity dropped by >80% or under $5k)
    dead_tokens = res[(res["last_liq"] < 5000) | (res["liq_change_pct"] <= -80)]
    print(f"Drained / Collapsed tokens (Liquidity < $5k or -80% drop): {len(dead_tokens)} ({len(dead_tokens)/total_analyzed*100:.1f}%)")
    
    # 4. Return Distribution
    print("\n--- 2. RETURN DYNAMICS POST-MIGRATION ---")
    pos_return = res[res["net_return_pct"] > 0]
    neg_return = res[res["net_return_pct"] < 0]
    doubled = res[res["gain_to_peak_pct"] >= 100]
    print(f"Tokens currently net positive from first observation: {len(pos_return)} ({len(pos_return)/total_analyzed*100:.1f}%)")
    print(f"Tokens currently net negative: {len(neg_return)} ({len(neg_return)/total_analyzed*100:.1f}%)")
    print(f"Tokens that doubled (+100% or more) at peak: {len(doubled)} ({len(doubled)/total_analyzed*100:.1f}%)")
    
    print(f"Median Peak Gain: {res['gain_to_peak_pct'].median():.1f}%")
    print(f"Median Net Return: {res['net_return_pct'].median():.1f}%")
    print(f"Median Max Drawdown: {res['max_drawdown_pct'].median():.1f}%")
    
    # 5. EXP-002 Pullback Hypothesis Screening
    # EXP-002 hypothesis: Drawdown between 40% and 70% from peak, then stabilization
    in_pullback_range = res[(res["cur_drawdown_pct"] >= 40) & (res["cur_drawdown_pct"] <= 70)]
    deep_dump = res[res["cur_drawdown_pct"] > 70]
    
    print("\n--- 3. EXP-002 HYPOTHESIS SCREENING (PULLBACK BRACKET) ---")
    print(f"Tokens currently in 40%-70% pullback range: {len(in_pullback_range)} ({len(in_pullback_range)/total_analyzed*100:.1f}%)")
    print(f"Tokens with severe crash (>70% drawdown from peak): {len(deep_dump)} ({len(deep_dump)/total_analyzed*100:.1f}%)")
    
    # 6. Top Performers & Notable Outliers
    print("\n--- 4. TOP 5 PERFORMERS (MAX GAIN TO PEAK) ---")
    top_5 = res.sort_values("gain_to_peak_pct", ascending=False).head(5)
    for _, row in top_5.iterrows():
        print(f"• {row['symbol']} ({row['mint'][:8]}...): Peak Gain: +{row['gain_to_peak_pct']:.1f}% | Net: {row['net_return_pct']:+.1f}% | Max Liq: ${row['max_liq']:,.0f} | Cur Drawdown: -{row['cur_drawdown_pct']:.1f}%")

    print("\n--- 5. SAMPLE TOKENS MEETING GATEKEEPER ---")
    if not passed_gk.empty:
        sample_gk = passed_gk.sort_values("last_liq", ascending=False).head(5)
        for _, row in sample_gk.iterrows():
            print(f"• {row['symbol']} ({row['mint'][:8]}...): Cur Liq: ${row['last_liq']:,.0f} | Price: ${row['last_price']:.6f} | Net: {row['net_return_pct']:+.1f}% | GK Snaps: {row['passed_gk_snaps']}")
    else:
        print("None met gatekeeper yet.")


if __name__ == "__main__":
    asyncio.run(run_analysis())
