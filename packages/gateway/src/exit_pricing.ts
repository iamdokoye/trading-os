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

export interface ExtremeMarkPending {
  priceUsd: number;
  at: number;
}

export interface ExtremeMarkDecision {
  accepted: boolean;
  priceUsd: number;
  heldReason?: string;
}

/**
 * Two-sweep junk-quote guard for Jupiter marks (inspired by zetryn-ai's extreme_x guard):
 * If a quote suddenly implies >= 20x entry AND diverges >= 3x above DexScreener when the
 * prior confirmed mark was < 10x entry, hold fire until a second consecutive sweep agrees
 * within [0.5x, 2.0x] of the spike.
 */
export function confirmExtremeJupiterMark(params: {
  posId: number;
  entryPriceUsd: number;
  impliedPriceUsd: number;
  dexPriceUsd: number;
  priorConfirmedPriceUsd?: number;
  pendingMap: Map<number, ExtremeMarkPending>;
  nowMs: number;
  extremeMultiple?: number;
  dexDivergenceRatio?: number;
  maxConfirmWindowMs?: number;
}): ExtremeMarkDecision {
  const {
    posId,
    entryPriceUsd,
    impliedPriceUsd,
    dexPriceUsd,
    priorConfirmedPriceUsd,
    pendingMap,
    nowMs,
    extremeMultiple = 20,
    dexDivergenceRatio = 3,
    maxConfirmWindowMs = 60_000,
  } = params;

  const isExtremeVsEntry = entryPriceUsd > 0 && impliedPriceUsd / entryPriceUsd >= extremeMultiple;
  const divergesFromDex = dexPriceUsd > 0 && impliedPriceUsd / dexPriceUsd >= dexDivergenceRatio;
  const wasAlreadyHigh =
    priorConfirmedPriceUsd !== undefined &&
    entryPriceUsd > 0 &&
    priorConfirmedPriceUsd / entryPriceUsd >= extremeMultiple / 2;

  if (!isExtremeVsEntry || !divergesFromDex || wasAlreadyHigh) {
    pendingMap.delete(posId);
    return { accepted: true, priceUsd: impliedPriceUsd };
  }

  const pending = pendingMap.get(posId);
  const withinWindow = pending !== undefined && nowMs - pending.at <= maxConfirmWindowMs;
  const agreesWithPending =
    withinWindow &&
    pending.priceUsd > 0 &&
    impliedPriceUsd >= pending.priceUsd * 0.5 &&
    impliedPriceUsd <= pending.priceUsd * 2.0;

  if (agreesWithPending) {
    pendingMap.delete(posId);
    return { accepted: true, priceUsd: impliedPriceUsd };
  }

  pendingMap.set(posId, { priceUsd: impliedPriceUsd, at: nowMs });
  const fallback =
    priorConfirmedPriceUsd && priorConfirmedPriceUsd > 0 ? priorConfirmedPriceUsd : dexPriceUsd;
  return {
    accepted: false,
    priceUsd: fallback,
    heldReason: `extreme Jupiter mark $${impliedPriceUsd.toPrecision(4)} vs Dex $${dexPriceUsd.toPrecision(4)} awaiting 2nd sweep`,
  };
}

/**
 * Sanity check for paper-mode Jupiter exit quotes: rejects anomalous quotes that
 * deviate > 3x from the sweep-implied gross SOL proceeds.
 */
export function isPaperFillQuoteSane(quotedSol: number, expectedGrossSol: number): boolean {
  if (quotedSol < 0 || !Number.isFinite(quotedSol)) return false;
  if (expectedGrossSol <= 0) return true;
  return quotedSol >= expectedGrossSol / 3 && quotedSol <= expectedGrossSol * 3;
}

export type JupiterQuoteErrorKind = "rate_limit" | "permanent_no_route" | "transient";

/**
 * Separates transient Jupiter errors (network/timeout/5xx) and rate limits (429)
 * from permanent routing failures (HTTP 400/404 / COULD_NOT_FIND_ANY_ROUTE).
 */
export function classifyJupiterQuoteError(message: string): JupiterQuoteErrorKind {
  const m = message.toLowerCase();
  if (m.includes("(429)") || m.includes("rate limit")) return "rate_limit";
  if (
    m.includes("(400)") ||
    m.includes("(404)") ||
    m.includes("could_not_find_any_route") ||
    m.includes("no routes found") ||
    m.includes("route not found")
  ) {
    return "permanent_no_route";
  }
  return "transient";
}

/**
 * True when a position has exhausted its max-hold window and hit >= `threshold`
 * consecutive permanent Jupiter no-route responses.
 */
export function shouldTriggerDeadRouteClose(params: {
  consecutiveNoRoute: number;
  openedAt: Date;
  maxHoldMinutes: number;
  nowMs?: number;
  threshold?: number;
}): boolean {
  const threshold = params.threshold ?? 5;
  const nowMs = params.nowMs ?? Date.now();
  const heldMinutes = (nowMs - params.openedAt.getTime()) / 60_000;
  return params.consecutiveNoRoute >= threshold && heldMinutes >= params.maxHoldMinutes;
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
