import assert from "node:assert/strict";
import { config } from "./config.js";
import {
  classifyJupiterQuoteError,
  confirmExtremeJupiterMark,
  impliedPriceUsdFromQuote,
  isPaperFillQuoteSane,
  replayMissedWindow,
  shouldTriggerDeadRouteClose,
  type ExtremeMarkPending,
} from "./exit_pricing.js";
import { shouldEmitRateLimitAlert } from "./db.js";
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

// Junk-quote guard: >= 20x spike diverging >= 3x from DexScreener requires 2nd sweep confirmation
{
  const pending = new Map<number, ExtremeMarkPending>();
  const first = confirmExtremeJupiterMark({
    posId: 7,
    entryPriceUsd: 1.0,
    impliedPriceUsd: 25.0,
    dexPriceUsd: 1.2,
    priorConfirmedPriceUsd: 1.15,
    pendingMap: pending,
    nowMs: 1000,
  });
  assert.equal(first.accepted, false);
  assert.equal(first.priceUsd, 1.15);

  const second = confirmExtremeJupiterMark({
    posId: 7,
    entryPriceUsd: 1.0,
    impliedPriceUsd: 24.0, // within [0.5x, 2.0x] of 25.0
    dexPriceUsd: 1.2,
    priorConfirmedPriceUsd: 1.15,
    pendingMap: pending,
    nowMs: 3000,
  });
  assert.equal(second.accepted, true);
  assert.equal(second.priceUsd, 24.0);
  assert.equal(pending.has(7), false);

  // When DexScreener agrees (< 3x divergence), >= 20x passes immediately
  const agreed = confirmExtremeJupiterMark({
    posId: 8,
    entryPriceUsd: 1.0,
    impliedPriceUsd: 22.0,
    dexPriceUsd: 18.0,
    pendingMap: pending,
    nowMs: 4000,
  });
  assert.equal(agreed.accepted, true);
  assert.equal(agreed.priceUsd, 22.0);
}

// Paper fill sanity + Jupiter error classification + dead-route + rate-limit alert throttling
{
  assert.equal(isPaperFillQuoteSane(0.15, 0.1), true);
  assert.equal(isPaperFillQuoteSane(0.5, 0.1), false);
  assert.equal(isPaperFillQuoteSane(0.02, 0.1), false);

  assert.equal(classifyJupiterQuoteError("Jupiter sell quote failed (429): slow down"), "rate_limit");
  assert.equal(
    classifyJupiterQuoteError("Jupiter sell quote failed (400): COULD_NOT_FIND_ANY_ROUTE"),
    "permanent_no_route"
  );
  assert.equal(classifyJupiterQuoteError("fetch timeout"), "transient");

  assert.equal(
    shouldTriggerDeadRouteClose({
      consecutiveNoRoute: 5,
      openedAt: t0,
      maxHoldMinutes: 120,
      nowMs: min(125).getTime(),
    }),
    true
  );
  assert.equal(
    shouldTriggerDeadRouteClose({
      consecutiveNoRoute: 5,
      openedAt: t0,
      maxHoldMinutes: 120,
      nowMs: min(60).getTime(),
    }),
    false
  );

  const tracker = new Map<string, number>();
  assert.equal(shouldEmitRateLimitAlert("jupiter", 1000, 60_000, tracker), true);
  assert.equal(shouldEmitRateLimitAlert("jupiter", 10_000, 60_000, tracker), false);
  assert.equal(shouldEmitRateLimitAlert("jupiter", 62_000, 60_000, tracker), true);
}

console.log("✅ exit timing / pricing unit tests passed");
