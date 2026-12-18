import { classifySleeve } from "@trading-os/risk";
import { config } from "./config.js";
import type { ShieldScoreResult } from "./shield.js";

export interface OpenPositionState {
  id: number;
  mintAddress: string;
  poolAddress: string | null;
  symbol: string;
  venue: string;
  mode: "paper" | "live";
  strategy: string;
  openedAt: Date;
  entrySol: number;
  remainingPct: number;
  entryPriceUsd: number;
  entryLiquidityUsd: number;
  peakPriceUsd: number;
  peakLiquidityUsd: number;
  lastPriceUsd: number;
  lastLiquidityUsd: number;
  tp1Taken: boolean;
  tp2Taken: boolean;
  realizedSol: number;
  rawTokensHeld: string | null;
}

export interface LiveMarketTick {
  priceUsd: number;
  liquidityUsd: number;
  volume5mUsd: number;
  buys5m: number;
  sells5m: number;
  priceChange5mPct: number;
  observedAt: Date;
  /** Where priceUsd came from: DexScreener (default), a live Jupiter sell quote, or a recorder snapshot. */
  priceSource?: "dexscreener" | "jupiter_quote" | "snapshot_replay";
  /** Optional real-time Predictive Shield score for early dump/rug exit. */
  shieldScore?: ShieldScoreResult;
}

export type ExitActionType =
  | "HOLD"
  | "PARTIAL_TP"
  | "LIQ_DRAIN_EXIT"
  | "PREDICTIVE_DUMP_EXIT"
  | "MOMENTUM_EXHAUSTION"
  | "TRAIL_STOP"
  | "HARD_STOP"
  | "TIME_EXIT";

export interface ExitDecision {
  action: ExitActionType;
  /** Percentage of ORIGINAL position size to sell (0 to remainingPct). */
  sellPctOfOriginal: number;
  /** Whether this action closes the position completely. */
  closesPosition: boolean;
  /** Flag to mark tp1_taken / tp2_taken in DB. */
  markTp1?: boolean;
  markTp2?: boolean;
  /** New peak values to persist. */
  newPeakPriceUsd: number;
  newPeakLiquidityUsd: number;
  /** Computed live diagnostics. */
  gainPct: number;
  peakGainPct: number;
  drawdownFromPeakPct: number;
  activeStopPriceUsd: number;
  reason: string;
}

/**
 * Deterministic 5-Layer Profit-Taking, Crash-Avoidance, and Anti-Rug Analyzer.
 * Pure function so it can be backtested and unit-tested deterministically.
 */
export function evaluateExitDecision(
  pos: OpenPositionState,
  tick: LiveMarketTick
): ExitDecision {
  const sleeve = classifySleeve(pos.strategy);
  const isSnipe = sleeve === "snipe";
  const newPeakPriceUsd = Math.max(pos.peakPriceUsd, tick.priceUsd);
  const newPeakLiquidityUsd = Math.max(pos.peakLiquidityUsd, tick.liquidityUsd);

  const gainPct =
    pos.entryPriceUsd > 0
      ? ((tick.priceUsd - pos.entryPriceUsd) / pos.entryPriceUsd) * 100
      : -100;
  const peakGainPct =
    pos.entryPriceUsd > 0
      ? ((newPeakPriceUsd - pos.entryPriceUsd) / pos.entryPriceUsd) * 100
      : 0;
  const drawdownFromPeakPct =
    newPeakPriceUsd > 0
      ? ((newPeakPriceUsd - tick.priceUsd) / newPeakPriceUsd) * 100
      : 0;

  // Volatility-normalized initial hard stop: thin snipes get slightly wider wiggle room to avoid noise wicks,
  // while conservative positions use config.hardStopPct (15%).
  const initialHardStopPct = isSnipe
    ? pos.entryLiquidityUsd < 25000
      ? Math.max(config.hardStopPct, 22)
      : Math.max(config.hardStopPct, 18)
    : config.hardStopPct;

  const tp1TargetPct = isSnipe ? 25 : config.tp1GainPct;
  const tp2TargetPct = isSnipe ? 100 : config.tp2GainPct;

  // Compute dynamic stop-loss price floor
  let activeStopPriceUsd = pos.entryPriceUsd * (1 - initialHardStopPct / 100);
  if (pos.tp2Taken || peakGainPct >= tp2TargetPct) {
    // Post-TP2 runner/moonbag trail: snipes get 18% trail floored at +60%, standard gets 12% floored at +40%
    activeStopPriceUsd = Math.max(
      newPeakPriceUsd * (isSnipe ? 0.82 : 0.88),
      pos.entryPriceUsd * (isSnipe ? 1.6 : 1.4)
    );
  } else if (pos.tp1Taken || peakGainPct >= tp1TargetPct) {
    // Post-TP1 trail: snipes get wider 22% room on remaining house-money bag so normal swings don't shake out runners
    activeStopPriceUsd = Math.max(
      newPeakPriceUsd * (isSnipe ? 0.78 : 0.85),
      pos.entryPriceUsd * 1.02
    );
  } else if (peakGainPct >= 20) {
    // Standard: ratchet to +2% breakeven; Snipe (between +20% and +25% TP1): tighten stop to -8% so wicks don't clip before TP1 fires
    activeStopPriceUsd = Math.max(
      activeStopPriceUsd,
      pos.entryPriceUsd * (isSnipe ? 0.92 : 1.02)
    );
  }

  const base = {
    newPeakPriceUsd,
    newPeakLiquidityUsd,
    gainPct: Number(gainPct.toFixed(2)),
    peakGainPct: Number(peakGainPct.toFixed(2)),
    drawdownFromPeakPct: Number(drawdownFromPeakPct.toFixed(2)),
    activeStopPriceUsd,
  };

  // ── LAYER 1: EMERGENCY LIQUIDITY DRAIN / RUG ESCAPE ──
  const singleTickLiqDropPct =
    pos.lastLiquidityUsd > 0
      ? ((pos.lastLiquidityUsd - tick.liquidityUsd) / pos.lastLiquidityUsd) * 100
      : 0;
  const peakLiqDropPct =
    newPeakLiquidityUsd > 0
      ? ((newPeakLiquidityUsd - tick.liquidityUsd) / newPeakLiquidityUsd) * 100
      : 0;

  if (tick.priceUsd <= 0 || tick.liquidityUsd <= 0) {
    return {
      ...base,
      action: "LIQ_DRAIN_EXIT",
      sellPctOfOriginal: pos.remainingPct,
      closesPosition: true,
      reason: "Pool liquidity or price dropped to zero (rug/delist detected).",
    };
  }

  if (tick.liquidityUsd < config.minSafeLiquidityUsd) {
    return {
      ...base,
      action: "LIQ_DRAIN_EXIT",
      sellPctOfOriginal: pos.remainingPct,
      closesPosition: true,
      reason: `Liquidity $${tick.liquidityUsd.toFixed(0)} fell below safe floor ($${config.minSafeLiquidityUsd}).`,
    };
  }

  if (singleTickLiqDropPct >= config.liqDrainSingleTickPct) {
    return {
      ...base,
      action: "LIQ_DRAIN_EXIT",
      sellPctOfOriginal: pos.remainingPct,
      closesPosition: true,
      reason: `Sudden liquidity drain: -${singleTickLiqDropPct.toFixed(1)}% in a single tick.`,
    };
  }

  if (peakLiqDropPct >= config.liqDrainFromPeakPct) {
    return {
      ...base,
      action: "LIQ_DRAIN_EXIT",
      sellPctOfOriginal: pos.remainingPct,
      closesPosition: true,
      reason: `Cumulative liquidity bleed: -${peakLiqDropPct.toFixed(1)}% from peak pool depth.`,
    };
  }

  // ── LAYER 1B: PREDICTIVE SHIELD EARLY DUMP / RUG ESCAPE ──
  // Require either extreme rug risk (pRug >= 0.92) or market weakness confirmation so healthy
  // high-velocity runners aren't panic-sold solely because high volume raises pDump5m.
  const dumpConfirmed =
    tick.shieldScore &&
    (tick.shieldScore.pRug >= 0.92 ||
      (tick.shieldScore.emergencyExit &&
        (gainPct < 10 || tick.sells5m > tick.buys5m || drawdownFromPeakPct >= 5)));
  if (dumpConfirmed && tick.shieldScore) {
    return {
      ...base,
      action: "PREDICTIVE_DUMP_EXIT",
      sellPctOfOriginal: pos.remainingPct,
      closesPosition: true,
      reason: `Predictive Shield emergency exit (${tick.shieldScore.modelVersion}): pDump5m=${(tick.shieldScore.pDump5m * 100).toFixed(1)}%, pRug=${(tick.shieldScore.pRug * 100).toFixed(1)}% [${tick.shieldScore.reasons.join(", ")}].`,
    };
  }

  // ── LAYER 2: TIERED PARTIAL TAKE-PROFITS ("HOUSE MONEY" RECOVERY & MOONBAG) ──
  if (!pos.tp2Taken && gainPct >= tp2TargetPct && pos.remainingPct > 25) {
    const sellAmt = Math.min(pos.remainingPct - 25, pos.tp1Taken ? 25 : 75);
    return {
      ...base,
      action: "PARTIAL_TP",
      sellPctOfOriginal: sellAmt,
      closesPosition: false,
      markTp1: true,
      markTp2: true,
      reason: `Tier-2 Take Profit hit (+${gainPct.toFixed(1)}%): selling ${sellAmt}% (keeping 25% moonbag with 12% trail).`,
    };
  }

  if (!pos.tp1Taken && gainPct >= tp1TargetPct && pos.remainingPct >= 50) {
    // Recover initial principal ("house money") on snipes when gain allows, else sell 50%
    const sellAmt = isSnipe
      ? Math.min(65, Math.max(50, Math.ceil(100 / (1 + gainPct / 100))))
      : 50;
    return {
      ...base,
      action: "PARTIAL_TP",
      sellPctOfOriginal: sellAmt,
      closesPosition: false,
      markTp1: true,
      reason: `Tier-1 Take Profit hit (+${gainPct.toFixed(1)}%): selling ${sellAmt}% & ratcheting stop-loss to breakeven.`,
    };
  }

  // ── LAYER 3: MOMENTUM EXHAUSTION / SELL-WALL DISTRIBUTION EXIT ──
  const sellRatio = tick.sells5m / Math.max(1, tick.buys5m);
  const exhaustMinGain = isSnipe ? 35 : 15;
  const exhaustMinDrawdown = isSnipe ? 14 : 8;
  if (
    gainPct >= exhaustMinGain &&
    tick.sells5m >= 10 &&
    sellRatio >= 1.8 &&
    drawdownFromPeakPct >= exhaustMinDrawdown
  ) {
    return {
      ...base,
      action: "MOMENTUM_EXHAUSTION",
      sellPctOfOriginal: pos.remainingPct,
      closesPosition: true,
      reason: `Profit lock on distribution: +${gainPct.toFixed(1)}% gain, ${tick.sells5m} sells vs ${tick.buys5m} buys (${sellRatio.toFixed(1)}x sell wall), -${drawdownFromPeakPct.toFixed(1)}% off peak.`,
    };
  }

  // ── LAYER 4: DYNAMIC TRAILING STOP / HARD STOP FLOOR ──
  if (tick.priceUsd <= activeStopPriceUsd) {
    const isTrailing = pos.tp1Taken || peakGainPct >= 20;
    return {
      ...base,
      action: isTrailing ? "TRAIL_STOP" : "HARD_STOP",
      sellPctOfOriginal: pos.remainingPct,
      closesPosition: true,
      reason: isTrailing
        ? `Dynamic trailing stop triggered at ${gainPct >= 0 ? "+" : ""}${gainPct.toFixed(1)}% (peak was +${peakGainPct.toFixed(1)}%, -${drawdownFromPeakPct.toFixed(1)}% off peak).`
        : `Hard stop-loss triggered at ${gainPct.toFixed(1)}% (floor -${initialHardStopPct}%).`,
    };
  }

  // ── LAYER 5: STAGNATION & MAX HORIZON TIME EXIT ──
  const ageMinutes = (tick.observedAt.getTime() - pos.openedAt.getTime()) / 60000;
  // Never force-close a trade that already took TP1/TP2 or locked its stop at/above entry:
  // winners exit strictly via trailing stop, sell-wall distribution, or liquidity drain—never a clock.
  const hasLockedProfitRunner =
    pos.tp1Taken || pos.tp2Taken || activeStopPriceUsd >= pos.entryPriceUsd;
  const effectiveMaxHold = isSnipe ? Math.min(config.maxHoldMinutes, 120) : config.maxHoldMinutes;
  const effectiveStagnation = isSnipe ? Math.min(config.stagnationMinutes, 25) : config.stagnationMinutes;
  if (!hasLockedProfitRunner && ageMinutes >= effectiveMaxHold) {
    return {
      ...base,
      action: "TIME_EXIT",
      sellPctOfOriginal: pos.remainingPct,
      closesPosition: true,
      reason: `Max hold horizon (${effectiveMaxHold}m) reached at ${gainPct >= 0 ? "+" : ""}${gainPct.toFixed(1)}%.`,
    };
  }

  if (!hasLockedProfitRunner && ageMinutes >= effectiveStagnation && gainPct < 5 && peakGainPct < 15) {
    return {
      ...base,
      action: "TIME_EXIT",
      sellPctOfOriginal: pos.remainingPct,
      closesPosition: true,
      reason: `Stagnant chart (${ageMinutes.toFixed(0)}m open, gain ${gainPct.toFixed(1)}%): exiting to free capital slot.`,
    };
  }

  return {
    ...base,
    action: "HOLD",
    sellPctOfOriginal: 0,
    closesPosition: false,
    reason: `Holding (${gainPct >= 0 ? "+" : ""}${gainPct.toFixed(1)}%, stop @ $${activeStopPriceUsd.toPrecision(4)}).`,
  };
}

/**
 * Pure PROTOCOL.md §3 Evaluator (for `exp-002-protocol-6h`).
 * NO stops, NO partial take-profits — strictly holds until maxHoldMinutes (6h)
 * so the entry signal itself is evaluated cleanly without exit confounding.
 */
export function evaluateProtocolTimeExitOnly(
  pos: OpenPositionState,
  tick: LiveMarketTick
): ExitDecision {
  const newPeakPriceUsd = Math.max(pos.peakPriceUsd, tick.priceUsd);
  const newPeakLiquidityUsd = Math.max(pos.peakLiquidityUsd, tick.liquidityUsd);
  const gainPct =
    pos.entryPriceUsd > 0
      ? ((tick.priceUsd - pos.entryPriceUsd) / pos.entryPriceUsd) * 100
      : -100;
  const peakGainPct =
    pos.entryPriceUsd > 0
      ? ((newPeakPriceUsd - pos.entryPriceUsd) / pos.entryPriceUsd) * 100
      : 0;
  const drawdownFromPeakPct =
    newPeakPriceUsd > 0
      ? ((newPeakPriceUsd - tick.priceUsd) / newPeakPriceUsd) * 100
      : 0;
  const ageMinutes = (tick.observedAt.getTime() - pos.openedAt.getTime()) / 60000;

  if (ageMinutes >= config.maxHoldMinutes) {
    return {
      action: "TIME_EXIT",
      sellPctOfOriginal: pos.remainingPct,
      closesPosition: true,
      newPeakPriceUsd,
      newPeakLiquidityUsd,
      gainPct: Number(gainPct.toFixed(2)),
      peakGainPct: Number(peakGainPct.toFixed(2)),
      drawdownFromPeakPct: Number(drawdownFromPeakPct.toFixed(2)),
      activeStopPriceUsd: 0,
      reason: `PROTOCOL.md fixed ${config.maxHoldMinutes}m (6h) time exit reached at ${gainPct >= 0 ? "+" : ""}${gainPct.toFixed(1)}%.`,
    };
  }

  return {
    action: "HOLD",
    sellPctOfOriginal: 0,
    closesPosition: false,
    newPeakPriceUsd,
    newPeakLiquidityUsd,
    gainPct: Number(gainPct.toFixed(2)),
    peakGainPct: Number(peakGainPct.toFixed(2)),
    drawdownFromPeakPct: Number(drawdownFromPeakPct.toFixed(2)),
    activeStopPriceUsd: 0,
    reason: `PROTOCOL.md hold (${ageMinutes.toFixed(0)}/${config.maxHoldMinutes}m, no stops).`,
  };
}

/** Picks the exit evaluator for a strategy track (protocol track never uses stops). */
export function evaluatorFor(
  strategy: string
): (pos: OpenPositionState, tick: LiveMarketTick) => ExitDecision {
  return strategy === "exp-002-protocol-6h" ? evaluateProtocolTimeExitOnly : evaluateExitDecision;
}
