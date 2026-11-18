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
