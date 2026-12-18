import {
  evaluatorFor,
  type ExitDecision,
  type LiveMarketTick,
  type OpenPositionState,
} from "./exit_analyzer.js";

/**
 * Converts a Jupiter sell quote for the position's remaining tokens into an implied USD price,
 * expressed relative to the entry fill. Because the entry cost basis (entrySol) and the quote are
 * both SOL amounts for the same token quantity, no token decimals are needed:
 *   impliedPrice = entryPrice * (quotedSol / costBasisOfRemaining)
 * The result is a *realizable* (post-impact) mark, so stops trigger on what an exit would
 * actually return rather than on a lagging DexScreener price.
 */
export function impliedPriceUsdFromQuote(
  entryPriceUsd: number,
  entrySol: number,
  remainingPct: number,
  quotedSol: number
): number {
  const costBasisSol = entrySol * (remainingPct / 100);
  if (entryPriceUsd <= 0 || costBasisSol <= 0 || quotedSol <= 0) return 0;
  return entryPriceUsd * (quotedSol / costBasisSol);
}

/**
 * Pure cache-freshness check for Jupiter marks: reuses cached realizable price within `ttlMs`
 * unless DexScreener moves >= 5% from the cached mark (spike toward TP or dump toward stop).
 */
export function shouldRefreshJupiterMark(params: {
  cached: { at: number; priceUsd: number } | undefined;
  dexPriceUsd: number;
  ttlMs: number;
  nowMs: number;
}): boolean {
  const { cached, dexPriceUsd, ttlMs, nowMs } = params;
  if (!cached) return true;
  if (nowMs - cached.at >= ttlMs) return true;
  if (cached.priceUsd > 0 && dexPriceUsd > 0) {
    const moveFrac = Math.abs(dexPriceUsd - cached.priceUsd) / cached.priceUsd;
    if (moveFrac >= 0.05) return true;
  }
  return false;
}

export interface EntryDriftInput {
  queuedPriceUsd: number;
  queuedLiquidityUsd: number;
  /** Fresh market read at execution time; undefined when the lookup failed. */
  live: { priceUsd: number; liquidityUsd: number } | undefined;
  maxChasePct: number;
  maxDropPct: number;
  maxLiquidityDropPct: number;
  minSafeLiquidityUsd: number;
}

/**
 * Re-validates an automated entry against the market as it is now, not as it was when the signal was queued.
 * Returns the abort reason, or null when the entry may proceed. Fails closed when there is no fresh price.
 */
export function checkEntryDrift(i: EntryDriftInput): string | null {
  if (!i.live || i.live.priceUsd <= 0) return "Aborted: no live price at execution time.";
  const { priceUsd, liquidityUsd } = i.live;
  if (liquidityUsd < i.minSafeLiquidityUsd) {
    return `Aborted: live liquidity $${Math.round(liquidityUsd)} < $${i.minSafeLiquidityUsd} safe floor.`;
  }
  if (i.queuedLiquidityUsd > 0) {
    const liqDropPct = ((i.queuedLiquidityUsd - liquidityUsd) / i.queuedLiquidityUsd) * 100;
    if (liqDropPct > i.maxLiquidityDropPct) {
      return `Aborted: liquidity fell ${liqDropPct.toFixed(2)}% while queued (limit ${i.maxLiquidityDropPct}%).`;
    }
  }
  if (i.queuedPriceUsd > 0) {
    const driftPct = ((priceUsd - i.queuedPriceUsd) / i.queuedPriceUsd) * 100;
    if (driftPct > i.maxChasePct) {
      return `Aborted: queued price drift +${driftPct.toFixed(2)}% exceeds ${i.maxChasePct.toFixed(2)}% chase limit.`;
    }
    if (-driftPct > i.maxDropPct) {
      return `Aborted: price fell ${(-driftPct).toFixed(2)}% while queued (limit ${i.maxDropPct.toFixed(2)}%).`;
    }
  }
  return null;
}

export interface ReplayResult {
  /** First non-HOLD decision found in the missed window, or null if none. */
  decision: ExitDecision | null;
  /** The (historical) tick the decision fired on. */
  tick: LiveMarketTick | null;
  /** Position state with peaks / last-liquidity advanced through the replayed window. */
  state: OpenPositionState;
  ticksReplayed: number;
}

/**
 * Replays recorded snapshots through the exit evaluator so a stop / take-profit / time exit that
 * should have fired while the watcher was asleep fires at the historical snapshot, not at wake
 * time. Snapshots with price<=0 or liquidity<=0 are DexScreener API misses, not rugs, and are
 * skipped so they cannot trigger a false LIQ_DRAIN_EXIT.
 */
export function replayMissedWindow(
  pos: OpenPositionState,
  ticks: LiveMarketTick[],
  now: Date
): ReplayResult {
  const evaluate = evaluatorFor(pos.strategy);
  let state: OpenPositionState = { ...pos };
  let replayed = 0;

  for (const tick of ticks) {
    if (tick.observedAt.getTime() > now.getTime()) break;
    if (tick.priceUsd <= 0 || tick.liquidityUsd <= 0) continue;
    replayed++;
    const d = evaluate(state, tick);
    if (d.action !== "HOLD") {
      return { decision: d, tick, state, ticksReplayed: replayed };
    }
    state = {
      ...state,
      peakPriceUsd: d.newPeakPriceUsd,
      peakLiquidityUsd: d.newPeakLiquidityUsd,
      lastPriceUsd: tick.priceUsd,
      lastLiquidityUsd: tick.liquidityUsd,
    };
  }
  return { decision: null, tick: null, state, ticksReplayed: replayed };
}
