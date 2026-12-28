import { config } from "./config.js";
import {
  getRecentSymbolCollisionCount,
  hasPositionForMint,
  hasRecentPositionForMint,
  publishAlert,
  pushToExecQueue,
  recordGatekeeperAudit,
} from "./db.js";
import { auditToken, extractGatekeeperFlags, type GatekeeperReport } from "./gatekeeper.js";
import { resolveToken, type ResolvedToken } from "./parser.js";
import {
  buildShieldFeaturesFromToken,
  loadHistoryShieldFeatures,
  recordShieldPrediction,
  scoreWithShield,
  type ShieldScoreResult,
} from "./shield.js";

export interface VetAndEnqueueParams {
  mint: string;
  strategy: string;
  solAmount?: number;
  jitoTipSol?: number;
  slippageBps?: number;
  score: number;
  rationale: string;
  /** Optional pre-resolved token to avoid duplicate DexScreener lookups. */
  resolved?: ResolvedToken;
  /** Optional pre-computed Gatekeeper report to avoid duplicate RPC + Jupiter checks. */
  audit?: GatekeeperReport;
  /** Optional pre-computed Predictive Shield result to avoid duplicate scoring/logging. */
  shield?: ShieldScoreResult;
  /** Snipe strategies relax the 15-minute minimum pool age gate while keeping all safety/honeypot checks. */
  allowFreshPool?: boolean;
  /** Maximum acceptable Predictive Shield p_rug probability (default 0.85, tighter for snipes). */
  maxRugProb?: number;
  /** Minimum required Predictive Shield p_winner_2x probability (optional, filters flat dead-money setups). */
  minWinner2xProb?: number;
  minLiquidityUsd?: number;
  /** Enforces top-10 concentration cap during Gatekeeper audit (defaults to true for automated strategies). */
  enforceTop10Cap?: boolean;
  /** Skip entry if any strategy already traded this mint within the last N hours (prevents late chasing). */
  preventCrossStrategyChasingHours?: number;
}

export async function vetAndEnqueueSignal(
  params: VetAndEnqueueParams
): Promise<{ enqueued: boolean; reason: string; shield?: ShieldScoreResult }> {
  if (await hasPositionForMint(params.mint, params.strategy)) {
    return { enqueued: false, reason: `Already holding ${params.strategy} position for ${params.mint}` };
  }
  if (
    params.preventCrossStrategyChasingHours &&
    params.preventCrossStrategyChasingHours > 0 &&
    (await hasRecentPositionForMint(params.mint, params.preventCrossStrategyChasingHours))
  ) {
    return {
      enqueued: false,
      reason: `Skipped cross-strategy chase: mint ${params.mint} already traded within ${params.preventCrossStrategyChasingHours}h`,
    };
  }

  const resolved: ResolvedToken | null = params.resolved ?? (await resolveToken(params.mint));
  if (!resolved) {
    return { enqueued: false, reason: "Token could not be resolved on DexScreener" };
  }

  const minLiq = params.minLiquidityUsd ?? config.minLiquidityUsd;
  if (resolved.liquidityUsd < minLiq) {
    return {
      enqueued: false,
      reason: `Liquidity $${Math.round(resolved.liquidityUsd)} < $${minLiq} minimum`,
    };
  }

  const audit: GatekeeperReport =
    params.audit ??
    (await auditToken(resolved, {
      requireHoneypotVerified: true,
      enforceTop10Cap: params.enforceTop10Cap ?? true,
    }));
  if (!params.audit) {
    const flags = extractGatekeeperFlags(audit);
    void recordGatekeeperAudit({
      mintAddress: resolved.mint,
      poolAddress: resolved.poolAddress,
      source: params.strategy,
      passed: audit.passed,
      priceUsd: resolved.priceUsd,
      liquidityUsd: resolved.liquidityUsd,
      failureFlags: flags.failureFlags,
      warningFlags: flags.warningFlags,
      latencyMs: audit.latencyMs,
    });
  }
  // For snipes, allow poolAgeMinutes < minPoolAgeMinutes ONLY if that was the sole failure
  const nonAgeFailures = params.allowFreshPool
    ? audit.failures.filter((f) => !f.includes("block-0 PVP zone"))
    : audit.failures;

  if (nonAgeFailures.length > 0) {
    return {
      enqueued: false,
      reason: `Gatekeeper rejected: ${nonAgeFailures.join("; ")}`,
    };
  }

  let shield = params.shield;
  if (!shield) {
    const copycatCount = await getRecentSymbolCollisionCount(resolved.symbol, resolved.mint);
    const history = await loadHistoryShieldFeatures(resolved.mint);
    const features = buildShieldFeaturesFromToken(resolved, audit, copycatCount, history);
    shield = scoreWithShield(features, {
      maxRugProb: params.maxRugProb ?? 0.85,
      emergencyDumpProb: 0.88,
      minWinner2xProb: params.minWinner2xProb,
    });

    void recordShieldPrediction({
      mintAddress: resolved.mint,
      context: "pre_entry",
      score: shield,
      features,
    });
  }

  if (shield.blockEntry) {
    return {
      enqueued: false,
      reason: `Predictive Shield blocked (${shield.reasons.join(", ")})`,
      shield,
    };
  }

  const solAmount = params.solAmount ?? config.defaultAutoTradeSol;
  await pushToExecQueue({
    mint: resolved.mint,
    poolAddress: resolved.poolAddress,
    symbol: resolved.symbol,
    venue: resolved.venue,
    strategy: params.strategy,
    solAmount,
    priceUsd: resolved.priceUsd,
    liquidityUsd: resolved.liquidityUsd,
    score: params.score,
    rationale: `${params.rationale} | Shield pWin2x=${(shield.pWinner2x * 100).toFixed(0)}% pRug=${(shield.pRug * 100).toFixed(0)}%`,
    enqueuedAt: new Date().toISOString(),
    jitoTipSol: params.jitoTipSol,
    slippageBps: params.slippageBps,
  });

  await publishAlert(
    `🎯 *SIGNAL (${params.strategy.toUpperCase()})* — *${resolved.symbol}* (\`${resolved.mint.slice(0, 8)}...\`)\n` +
      `• *Score:* ${params.score}/100 | *pWin2x:* ${(shield.pWinner2x * 100).toFixed(0)}% | *pRug:* ${(shield.pRug * 100).toFixed(0)}%\n` +
      `• *Reason:* ${params.rationale}\n` +
      `• *Liq:* $${Math.round(resolved.liquidityUsd).toLocaleString("en-US")} | *Price:* $${resolved.priceUsd.toPrecision(4)}`
  );

  return { enqueued: true, reason: "Enqueued to queue:exec", shield };
}
