export type TradingSleeve = "conservative" | "snipe";
export type TradingMode = "paper" | "live";

export interface RiskPolicyConfig {
  /** Base working capital in SOL used to compute drawdown percentages & profit sweep thresholds. */
  workingCapitalSol: number;
  /** Absolute hard cap per conservative trade in SOL (RULES.md / config.maxTradeSol). */
  maxConservativeTradeSol: number;
  /** Absolute hard cap per aggressive snipe trade in SOL. */
  maxSnipeTradeSol: number;
  /** Max single-trade allocation as fraction of current equity for conservative sleeve (e.g. 0.02 = 2%). */
  conservativeEquityPctCap: number;
  /** Max single-trade allocation as fraction of current equity for snipe sleeve (e.g. 0.005 = 0.5%). */
  snipeEquityPctCap: number;
  /** Max distinct open tokens in conservative sleeve (RULES.md §2 = 4). */
  maxConservativePositions: number;
  /** Max distinct open tokens in snipe sleeve. */
  maxSnipePositions: number;
  /** Daily drawdown fraction triggering 24h halt (RULES.md §2 = 0.03 = 3%). */
  dailyDrawdownLimitPct: number;
  /** Absolute daily realized loss cap in SOL (backstop when portfolio is small). */
  dailyMaxLossSol: number;
  /** Peak-to-trough portfolio drawdown triggering manual kill-switch (RULES.md §2 = 0.10 = 10%). */
  maxPortfolioDrawdownPct: number;
  /** Max allowed slippage in bps (RULES.md §2 = 250 = 2.5%). */
  maxSlippageBps: number;
  /** Cold-wallet profit sweep trigger multiplier above working capital (e.g. 1.25 = sweep excess above +25%). */
  profitSweepTriggerRatio: number;
  /** Minimum excess SOL before recommending/recording a sweep. */
  minSweepSol: number;
}

export const DEFAULT_RISK_POLICY: RiskPolicyConfig = {
  workingCapitalSol: Number(process.env.RISK_WORKING_CAPITAL_SOL || "10"),
  maxConservativeTradeSol: Number(process.env.MAX_TRADE_SOL || "0.5"),
  maxSnipeTradeSol: Number(process.env.MAX_SNIPE_SOL || "0.15"),
  conservativeEquityPctCap: Number(process.env.RISK_CONSERVATIVE_PCT_CAP || "0.02"),
  snipeEquityPctCap: Number(process.env.RISK_SNIPE_PCT_CAP || "0.005"),
  maxConservativePositions: Number(process.env.MAX_CONCURRENT_POSITIONS || "4"),
  maxSnipePositions: Number(process.env.MAX_SNIPE_POSITIONS || "10"),
  dailyDrawdownLimitPct: Number(process.env.RISK_DAILY_DRAWDOWN_PCT || "0.03"),
  dailyMaxLossSol: Number(process.env.DAILY_MAX_LOSS_SOL || "0.5"),
  maxPortfolioDrawdownPct: Number(process.env.RISK_PEAK_DRAWDOWN_PCT || "0.10"),
  maxSlippageBps: Number(process.env.MAX_SLIPPAGE_BPS || "250"),
  profitSweepTriggerRatio: Number(process.env.RISK_SWEEP_RATIO || "1.25"),
  minSweepSol: Number(process.env.RISK_MIN_SWEEP_SOL || "0.5"),
};

export interface RiskSnapshotState {
  mode: TradingMode;
  workingCapitalSol: number;
  peakEquitySol: number;
  dayStartEquitySol: number;
  dayStartDate: string; // YYYY-MM-DD UTC
  haltedUntil: Date | null;
  killSwitchActive: boolean;
  killSwitchReason: string | null;
  totalSweptSol: number;
}

export interface EntryRiskRequest {
  mint: string;
  strategy: string;
  requestedSol: number;
  requestedSlippageBps?: number;
  currentEquitySol: number;
  dailyRealizedPnlSol: number;
  openConservativeMints: string[];
  openSnipeMints: string[];
  state: RiskSnapshotState;
  now?: Date;
}

export interface EntryRiskDecision {
  allowed: boolean;
  sleeve: TradingSleeve;
  approvedSol: number;
  approvedSlippageBps: number;
  triggerDailyHalt: boolean;
  triggerKillSwitch: boolean;
  sweepRecommendedSol: number;
  reason: string;
}

/**
 * Computes mark-to-market unrealized PnL (in SOL) across open positions.
 */
export function computeUnrealizedPnlSol(
  openPositions: Array<{
    entrySol: number;
    remainingPct: number;
    entryPriceUsd: number;
    lastPriceUsd: number;
    realizedSol: number;
  }>
): number {
  let total = 0;
  for (const p of openPositions) {
    if (p.entrySol <= 0) continue;
    const remFrac = Math.max(0, Math.min(1, p.remainingPct / 100));
    const remBasis = p.entrySol * remFrac;
    const ratio =
      p.entryPriceUsd > 0 && p.lastPriceUsd > 0 ? p.lastPriceUsd / p.entryPriceUsd : 1;
    const markValue = remBasis * ratio;
    total += p.realizedSol + markValue - p.entrySol;
  }
  return Number(total.toFixed(6));
}

/**
 * Classifies a strategy identifier into its risk sleeve.
 */
export function classifySleeve(strategy: string): TradingSleeve {
  const s = strategy.toLowerCase();
  if (s.startsWith("snipe") || s.includes("pump_sniper") || s.includes("fast_sniper")) {
    return "snipe";
  }
  return "conservative";
}

/**
 * Pure deterministic risk evaluation function (zero I/O, zero LLM involvement).
 * Enforces RULES.md §2 hard limits, per-sleeve sizing & concurrency isolation,
 * daily 3% halt, and 10% peak-equity emergency kill switch.
 */
export function evaluateEntryRisk(
  req: EntryRiskRequest,
  policy: RiskPolicyConfig = DEFAULT_RISK_POLICY
): EntryRiskDecision {
  const now = req.now ?? new Date();
  const sleeve = classifySleeve(req.strategy);
  const effectiveEquity = Math.max(0.01, req.currentEquitySol);
  const peakEquity = Math.max(req.state.peakEquitySol, effectiveEquity);
  const dayStartEquity = Math.max(0.01, req.state.dayStartEquitySol);

  const peakDrawdown = (peakEquity - effectiveEquity) / peakEquity;
  const dailyDrawdown = (dayStartEquity - effectiveEquity) / dayStartEquity;
  const sweepThreshold = req.state.workingCapitalSol * policy.profitSweepTriggerRatio;
  const excessProfit = effectiveEquity - req.state.workingCapitalSol;
  const sweepRecommendedSol =
    effectiveEquity >= sweepThreshold && excessProfit >= policy.minSweepSol
      ? Number(excessProfit.toFixed(4))
      : 0;

  const approvedSlippageBps = Math.min(
    policy.maxSlippageBps,
    Math.max(10, Math.round(req.requestedSlippageBps ?? policy.maxSlippageBps))
  );

  // 1. Existing emergency kill switch
  if (req.state.killSwitchActive) {
    return {
      allowed: false,
      sleeve,
      approvedSol: 0,
      approvedSlippageBps,
      triggerDailyHalt: false,
      triggerKillSwitch: false,
      sweepRecommendedSol,
      reason: `KILL SWITCH ACTIVE (${req.state.killSwitchReason || "manual unlock required"}).`,
    };
  }

  // 2. Peak-to-trough portfolio drawdown breach (RULES.md §2: 10%)
  if (peakDrawdown >= policy.maxPortfolioDrawdownPct) {
    return {
      allowed: false,
      sleeve,
      approvedSol: 0,
      approvedSlippageBps,
      triggerDailyHalt: false,
      triggerKillSwitch: true,
      sweepRecommendedSol,
      reason: `Max portfolio drawdown breached: -${(peakDrawdown * 100).toFixed(2)}% from peak (${peakEquity.toFixed(2)} -> ${effectiveEquity.toFixed(2)} SOL).`,
    };
  }

  // 3. Existing 24h daily halt
  if (req.state.haltedUntil && req.state.haltedUntil.getTime() > now.getTime()) {
    return {
      allowed: false,
      sleeve,
      approvedSol: 0,
      approvedSlippageBps,
      triggerDailyHalt: false,
      triggerKillSwitch: false,
      sweepRecommendedSol,
      reason: `Daily risk halt active until ${req.state.haltedUntil.toISOString()}.`,
    };
  }

  // 4. Daily drawdown breach (RULES.md §2: 3% of day-start equity OR dailyMaxLossSol)
  if (
    dailyDrawdown >= policy.dailyDrawdownLimitPct ||
    req.dailyRealizedPnlSol <= -policy.dailyMaxLossSol
  ) {
    return {
      allowed: false,
      sleeve,
      approvedSol: 0,
      approvedSlippageBps,
      triggerDailyHalt: true,
      triggerKillSwitch: false,
      sweepRecommendedSol,
      reason: `Daily drawdown limit breached (dayDd=-${(dailyDrawdown * 100).toFixed(2)}%, realized=${req.dailyRealizedPnlSol.toFixed(4)} SOL). Halting new entries for 24h.`,
    };
  }

  // 5. Sleeve concurrency isolation
  const openSet = new Set(
    sleeve === "snipe" ? req.openSnipeMints : req.openConservativeMints
  );
  const maxSlots =
    sleeve === "snipe" ? policy.maxSnipePositions : policy.maxConservativePositions;
  if (openSet.size >= maxSlots && !openSet.has(req.mint)) {
    return {
      allowed: false,
      sleeve,
      approvedSol: 0,
      approvedSlippageBps,
      triggerDailyHalt: false,
      triggerKillSwitch: false,
      sweepRecommendedSol,
      reason: `Max concurrent ${sleeve} positions (${maxSlots} distinct tokens) reached.`,
    };
  }

  // 6. Deterministic sizing cap (clamped to sleeve equity % cap & absolute SOL cap)
  if (!Number.isFinite(req.requestedSol) || req.requestedSol <= 0) {
    return {
      allowed: false,
      sleeve,
      approvedSol: 0,
      approvedSlippageBps,
      triggerDailyHalt: false,
      triggerKillSwitch: false,
      sweepRecommendedSol,
      reason: `Invalid requested trade size: ${req.requestedSol} SOL.`,
    };
  }

  const absCap =
    sleeve === "snipe" ? policy.maxSnipeTradeSol : policy.maxConservativeTradeSol;
  const equityCap =
    sleeve === "snipe"
      ? effectiveEquity * policy.snipeEquityPctCap
      : effectiveEquity * policy.conservativeEquityPctCap;

  // Never allocate below dust floor 0.005 SOL; respect hard absCap and equityCap
  const maxAllowedSol = Math.min(absCap, Math.max(0.01, equityCap));
  const approvedSol = Number(Math.min(req.requestedSol, maxAllowedSol).toFixed(4));

  if (approvedSol < 0.005) {
    return {
      allowed: false,
      sleeve,
      approvedSol: 0,
      approvedSlippageBps,
      triggerDailyHalt: false,
      triggerKillSwitch: false,
      sweepRecommendedSol,
      reason: `Approved size ${approvedSol} SOL below minimum executable dust floor (0.005 SOL).`,
    };
  }

  return {
    allowed: true,
    sleeve,
    approvedSol,
    approvedSlippageBps,
    triggerDailyHalt: false,
    triggerKillSwitch: false,
    sweepRecommendedSol,
    reason: `Approved (${sleeve} sleeve: ${approvedSol} SOL, cap=${maxAllowedSol.toFixed(4)} SOL).`,
  };
}
