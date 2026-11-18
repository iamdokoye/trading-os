import assert from "node:assert/strict";
import { config } from "./config.js";
import { impliedPriceUsdFromQuote, replayMissedWindow } from "./exit_pricing.js";
import type { LiveMarketTick, OpenPositionState } from "./exit_analyzer.js";

const t0 = new Date("2026-11-18T00:00:00Z");
const min = (m: number) => new Date(t0.getTime() + m * 60000);

function pos(strategy: string): OpenPositionState {
  return {
    id: 1, mintAddress: "M", poolAddress: null, symbol: "T", venue: "pumpswap", mode: "paper",
    strategy, openedAt: t0, entrySol: 0.1, remainingPct: 100, entryPriceUsd: 1,
    entryLiquidityUsd: 20000, peakPriceUsd: 1, peakLiquidityUsd: 20000, lastPriceUsd: 1,
    lastLiquidityUsd: 20000, tp1Taken: false, tp2Taken: false, realizedSol: 0, rawTokensHeld: "1000",
  };
}
const tick = (m: number, price: number, liq = 20000): LiveMarketTick => ({
  priceUsd: price, liquidityUsd: liq, volume5mUsd: 100, buys5m: 5, sells5m: 5,
  priceChange5mPct: 0, observedAt: min(m), priceSource: "snapshot_replay",
});

// Implied price: quote returns 0.085 SOL for a 0.1 SOL basis => -15% realizable.
assert.equal(impliedPriceUsdFromQuote(1, 0.1, 100, 0.085), 0.85);
// Remaining 50% basis is 0.05 SOL.
assert.ok(Math.abs(impliedPriceUsdFromQuote(2, 0.1, 50, 0.0525) - 2.1) < 1e-9);
assert.equal(impliedPriceUsdFromQuote(1, 0.1, 100, 0), 0);

// Protocol track: time exit fires at the first snapshot past 6h, not at wake time.
{
  const h = config.maxHoldMinutes;
  const ticks = [tick(h - 10, 1.2), tick(h + 2, 0.7), tick(h + 480, 0.2)];
  const r = replayMissedWindow(pos("exp-002-protocol-6h"), ticks, min(h + 500));
  assert.equal(r.decision?.action, "TIME_EXIT");
  assert.equal(r.tick?.observedAt.getTime(), min(h + 2).getTime());
}

// Managed track: hard stop fires at the historical crossing, not at the later wake price.
{
  const r = replayMissedWindow(pos("exp-002-managed-5layer"), [tick(5, 0.98), tick(30, 0.8), tick(300, 0.1)], min(400));
  assert.equal(r.decision?.action, "HARD_STOP");
  assert.equal(r.tick?.observedAt.getTime(), min(30).getTime());
}

// Zero-price / zero-liq snapshots are API misses and must not trigger LIQ_DRAIN_EXIT.
{
  const r = replayMissedWindow(pos("exp-002-managed-5layer"), [tick(5, 0, 0), tick(6, 1.0, 0), tick(7, 1.02)], min(60));
  assert.equal(r.decision, null);
  assert.equal(r.ticksReplayed, 1);
}

// Peaks advance through a quiet replay so later live ticks use the right trailing reference.
{
  const r = replayMissedWindow(pos("exp-002-managed-5layer"), [tick(5, 1.2), tick(10, 1.25)], min(60));
  assert.equal(r.decision, null);
  assert.equal(r.state.peakPriceUsd, 1.25);
}

console.log("✅ exit timing / pricing unit tests passed");
