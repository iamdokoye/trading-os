/**
 * BOT 4: Aggressive Snipe Sleeve Worker (Fresh Migrations & Real-Time gRPC Velocity)
 *
 * Designed for fast-lane sniping with strict automated defenses:
 *  - Listens on Redis (`trading_os:migrations` / `events:swaps:velocity`) when Yellowstone gRPC is streaming,
 *    plus polls fresh migrations (< 10 minutes old) every 5s.
 *  - Relaxes the 15-minute age requirement while STRICTLY enforcing:
 *      1. Mint & freeze authority revoked
 *      2. Zero dangerous Token-2022 extensions (transferHook, permanentDelegate, frozen, >5% fee)
 *      3. Round-trip Jupiter buy->sell honeypot check passing
 *      4. Predictive Shield pRug < 0.48, pWinner2x >= 0.22 & zero Unicode spoof
 *      5. Strong early buy-flow imbalance (liq >= $25k, buys >= 30, buys/sells >= 1.8x)
 *  - Scales Jito priority tip dynamically based on Predictive Shield pWinner2x.
 *  - Routes to `queue:exec` under `snipe_migration` where `@trading-os/risk` clamps
 *    allocation to the micro-risk snipe sleeve (<= 0.5% equity / <= 0.15 SOL, max 10 slots).
 */
import { Redis } from "ioredis";
import { config } from "./config.js";
import {
  closeConnections,
  dbPool,
  ensureSchema,
  getRecentSymbolCollisionCount,
  getTokenLaunchContext,
  hasPositionForMint,
  recordGatekeeperAudit,
  redis,
  type TokenLaunchContext,
} from "./db.js";
import { resolveToken, type ResolvedToken } from "./parser.js";
import { auditToken, extractGatekeeperFlags } from "./gatekeeper.js";
import {
  buildShieldFeaturesFromToken,
  loadHistoryShieldFeatures,
  recordShieldPrediction,
  scoreWithShield,
} from "./shield.js";
import { vetAndEnqueueSignal } from "./strategy_common.js";

export const SNIPE_MIN_LIQUIDITY_USD = 25_000;
export const SNIPE_MAX_LIQUIDITY_USD = 250_000;
export const SNIPE_MIN_VOLUME_5M_USD = 5_000;
export const SNIPE_MIN_AVG_TX_USD = 35;
export const SNIPE_MIN_SELLS_5M = 5;
export const SNIPE_SPOOF_RATIO_CAP = 8.0;
export const SNIPE_SPOOF_AVG_TX_FLOOR_USD = 50;
export const SNIPE_MAX_RUG_PROB = 0.48;
export const SNIPE_MIN_WINNER_2X_PROB = 0.22;
export const SNIPE_MIN_WINNER_30M_PROB = 0.25;
export const SNIPE_MIN_CURVE_FILL_SEC = 20;
export const SNIPE_MAX_CURVE_FILL_SEC = 12 * 3600;
const TRADED_OR_PERM_LOCKOUT_MS = 24 * 60 * 60 * 1000;
const SOFT_SHIELD_RETRY_MS = 5 * 60 * 1000;

export interface LaunchContextGate {
  allowed: boolean;
  scoreDelta: number;
  reason: string;
}

/**
 * Pure launch-forensics filter using Pump.fun bonding-curve fill timing and creator history:
 *  - Blocks sub-20s instant fills (coordinated insider bundle graduations)
 *  - Blocks >12h stale zombie graduations
 *  - Blocks serial rugger deployers (>=2 prior rugged tokens, 0 winners)
 *  - Rewards clean repeat deployers and organic 1m–30m curve fill timing
 */
export function evaluateLaunchContext(ctx: TokenLaunchContext): LaunchContextGate {
  if (ctx.creatorPriorRugs >= 2 && ctx.creatorPriorWinners === 0) {
    return {
      allowed: false,
      scoreDelta: 0,
      reason: `Serial rugger creator (${ctx.creatorPriorRugs} prior rugs / ${ctx.creatorPriorTokens} tokens)`,
    };
  }
  if (ctx.bondingCurveFillSeconds !== null) {
    if (ctx.bondingCurveFillSeconds < SNIPE_MIN_CURVE_FILL_SEC) {
      return {
        allowed: false,
        scoreDelta: 0,
        reason: `Instant coordinated curve fill (${ctx.bondingCurveFillSeconds.toFixed(1)}s < ${SNIPE_MIN_CURVE_FILL_SEC}s)`,
      };
    }
    if (ctx.bondingCurveFillSeconds > SNIPE_MAX_CURVE_FILL_SEC) {
      return {
        allowed: false,
        scoreDelta: 0,
        reason: `Stale zombie curve fill (${(ctx.bondingCurveFillSeconds / 3600).toFixed(1)}h > 12h)`,
      };
    }
  }

  let scoreDelta = 0;
  const notes: string[] = [];
  if (ctx.creatorPriorWinners >= 1 && ctx.creatorPriorRugs === 0) {
    scoreDelta += 8;
    notes.push(`clean_creator(${ctx.creatorPriorWinners}W)`);
  }
  if (
    ctx.bondingCurveFillSeconds !== null &&
    ctx.bondingCurveFillSeconds >= 60 &&
    ctx.bondingCurveFillSeconds <= 1800
  ) {
    scoreDelta += 5;
    notes.push(`organic_fill(${Math.round(ctx.bondingCurveFillSeconds)}s)`);
  }
  return {
    allowed: true,
    scoreDelta,
    reason: notes.length > 0 ? notes.join(", ") : "launch_context_ok",
  };
}

export interface SnipeEligibility {
  eligible: boolean;
  dynamicJitoTipSol: number;
  score: number;
  reason: string;
}

/**
 * Pure velocity & flow filter for fresh-pool snipes.
 */
export function evaluateSnipeVelocity(token: ResolvedToken): SnipeEligibility {
  const buys5m = token.rawPair?.txns?.m5?.buys ?? 0;
  const sells5m = token.rawPair?.txns?.m5?.sells ?? 0;
  const vol5mUsd = token.rawPair?.volume?.m5 ?? 0;
  const liq = token.liquidityUsd;
  const priceChange5m = token.rawPair?.priceChange?.m5 ?? 0;

  if (token.isBondingCurve) {
    return { eligible: false, dynamicJitoTipSol: config.jitoTipSol, score: 0, reason: "Bonding curve (not migrated)" };
  }
  if (liq < SNIPE_MIN_LIQUIDITY_USD) {
    return { eligible: false, dynamicJitoTipSol: config.jitoTipSol, score: 0, reason: `Liquidity $${Math.round(liq)} < $${SNIPE_MIN_LIQUIDITY_USD.toLocaleString("en-US")} snipe floor` };
  }
  if (liq > SNIPE_MAX_LIQUIDITY_USD) {
    return {
      eligible: false,
      dynamicJitoTipSol: config.jitoTipSol,
      score: 0,
      reason: `Liquidity $${Math.round(liq).toLocaleString("en-US")} > $${SNIPE_MAX_LIQUIDITY_USD.toLocaleString("en-US")} snipe ceiling (non-migration pool)`,
    };
  }
  if (buys5m < 30) {
    return { eligible: false, dynamicJitoTipSol: config.jitoTipSol, score: 0, reason: `Low 5m buy velocity (${buys5m} < 30)` };
  }
  if (sells5m < SNIPE_MIN_SELLS_5M) {
    return { eligible: false, dynamicJitoTipSol: config.jitoTipSol, score: 0, reason: `One-sided flow (${sells5m} sells < ${SNIPE_MIN_SELLS_5M} min two-way activity)` };
  }
  const ratio = buys5m / Math.max(1, sells5m);
  if (ratio < 1.8) {
    return { eligible: false, dynamicJitoTipSol: config.jitoTipSol, score: 0, reason: `Buy/sell ratio ${ratio.toFixed(2)} < 1.80` };
  }
  if (vol5mUsd < SNIPE_MIN_VOLUME_5M_USD) {
    return { eligible: false, dynamicJitoTipSol: config.jitoTipSol, score: 0, reason: `Low 5m volume ($${Math.round(vol5mUsd)} < $${SNIPE_MIN_VOLUME_5M_USD.toLocaleString("en-US")})` };
  }
  const totalTxns5m = buys5m + sells5m;
  const avgTxUsd = totalTxns5m > 0 ? vol5mUsd / totalTxns5m : 0;
  if (avgTxUsd < SNIPE_MIN_AVG_TX_USD) {
    return {
      eligible: false,
      dynamicJitoTipSol: config.jitoTipSol,
      score: 0,
      reason: `Micro-tx bump-bot flow ($${avgTxUsd.toFixed(1)}/tx < $${SNIPE_MIN_AVG_TX_USD} floor)`,
    };
  }
  if (ratio > SNIPE_SPOOF_RATIO_CAP && avgTxUsd < SNIPE_SPOOF_AVG_TX_FLOOR_USD) {
    return {
      eligible: false,
      dynamicJitoTipSol: config.jitoTipSol,
      score: 0,
      reason: `Spoofed buy ratio (${ratio.toFixed(1)}x > ${SNIPE_SPOOF_RATIO_CAP}x at $${avgTxUsd.toFixed(1)}/tx)`,
    };
  }
  if (priceChange5m < 0) {
    return { eligible: false, dynamicJitoTipSol: config.jitoTipSol, score: 0, reason: `Negative 5m momentum (${priceChange5m.toFixed(1)}% < 0%)` };
  }
  if (priceChange5m > 120) {
    return { eligible: false, dynamicJitoTipSol: config.jitoTipSol, score: 0, reason: `Vertical chase (${priceChange5m.toFixed(1)}% in 5m > 120%)` };
  }

  const score = Math.min(100, Math.round(45 + Math.min(25, buys5m * 0.5) + Math.min(30, (ratio - 1) * 15)));
  // Keep priority tip proportional to micro snipe size (~0.0004–0.0008 SOL) so entry fee drag stays low
  const dynamicJitoTipSol = Number(Math.min(0.0008, Math.max(0.0004, 0.0004 + (score / 100) * 0.0004)).toFixed(4));

  return {
    eligible: true,
    dynamicJitoTipSol,
    score,
    reason: `Velocity pass (buys=${buys5m}, sells=${sells5m}, ratio=${ratio.toFixed(2)}x, avgTx=$${avgTxUsd.toFixed(0)}, liq=$${Math.round(liq)})`,
  };
}

const snipedOrChecked = new Map<string, number>();
const launchHints = new Map<string, { bondingCurveFillSeconds: number | null; creatorWallet: string | null }>();

async function processSnipeCandidate(mint: string): Promise<void> {
  const now = Date.now();
  if ((snipedOrChecked.get(mint) ?? 0) > now) return;
  // Short in-flight lock during resolution/audit; extended below once checked or traded.
  snipedOrChecked.set(mint, now + 30_000);
  if (snipedOrChecked.size > 2000) {
    for (const [k, exp] of snipedOrChecked.entries()) {
      if (exp <= now) snipedOrChecked.delete(k);
    }
  }

  // Never re-audit mints already traded by snipe_migration (eliminates 80x/mint RPC spam across restarts)
  if (await hasPositionForMint(mint, "snipe_migration")) {
    snipedOrChecked.set(mint, now + TRADED_OR_PERM_LOCKOUT_MS);
    return;
  }

  const resolved = await resolveToken(mint);
  if (!resolved) return;

  const vel = evaluateSnipeVelocity(resolved);
  if (!vel.eligible) {
    return;
  }

  const poolAgeMinutes = resolved.pairCreatedAt
    ? (Date.now() - resolved.pairCreatedAt.getTime()) / 60000
    : null;
  if (poolAgeMinutes !== null && poolAgeMinutes < 1.5) {
    // Allow brief retry after clearing immediate block-0 sniper chaos
    return;
  }

  const launchCtx = await getTokenLaunchContext(resolved.mint, launchHints.get(resolved.mint));
  const launchGate = evaluateLaunchContext(launchCtx);
  if (!launchGate.allowed) {
    snipedOrChecked.set(mint, now + TRADED_OR_PERM_LOCKOUT_MS);
    console.log(`[bot-4:snipe] Launch forensics blocked ${resolved.symbol}: ${launchGate.reason}`);
    return;
  }

  // Run rapid Gatekeeper once (strict fail-closed honeypot, slot-0 bundle, top-10 concentration, and authority checks)
  const audit = await auditToken(resolved, {
    requireHoneypotVerified: true,
    requireBundleCheck: true,
    enforceTop10Cap: true,
  });
  const gkFlags = extractGatekeeperFlags(audit);
  void recordGatekeeperAudit({
    mintAddress: resolved.mint,
    poolAddress: resolved.poolAddress,
    source: "snipe_migration",
    passed: audit.passed,
    priceUsd: resolved.priceUsd,
    liquidityUsd: resolved.liquidityUsd,
    failureFlags: gkFlags.failureFlags,
    warningFlags: gkFlags.warningFlags,
    latencyMs: audit.latencyMs,
  });
  const nonAgeFailures = audit.failures.filter((f) => !f.includes("block-0 PVP zone"));
  if (nonAgeFailures.length > 0) {
    // Transient unindexed/unverified failures retry in 2m; permanent mint/freeze/honeypot/tax blocks lock out 24h
    const transientOnly = gkFlags.failureFlags.every(
      (f) => f === "lp_not_locked" || f === "honeypot_unverified" || f === "mint_unverified" || f === "freeze_unverified" || f === "pool_too_young"
    );
    snipedOrChecked.set(mint, now + (transientOnly ? 2 * 60 * 1000 : TRADED_OR_PERM_LOCKOUT_MS));
    console.log(`[bot-4:snipe] Rejected ${resolved.symbol}: ${nonAgeFailures.join("; ")}`);
    return;
  }

  const copycatCount = await getRecentSymbolCollisionCount(resolved.symbol, resolved.mint);
  const history = await loadHistoryShieldFeatures(resolved.mint);
  const features = buildShieldFeaturesFromToken(
    resolved,
    audit,
    copycatCount,
    history,
    launchCtx.bondingCurveFillSeconds
  );
  const shield = scoreWithShield(features, {
    maxRugProb: SNIPE_MAX_RUG_PROB,
    emergencyDumpProb: 0.80,
    minWinner2xProb: SNIPE_MIN_WINNER_2X_PROB,
    minWinner30mProb: SNIPE_MIN_WINNER_30M_PROB,
  });
  void recordShieldPrediction({
    mintAddress: resolved.mint,
    context: "pre_entry",
    score: shield,
    features,
  });
  if (shield.blockEntry) {
    // Soft Shield blocks retry in 5m (prevents 60s re-audit loops while letting strengthening flows re-qualify)
    snipedOrChecked.set(mint, now + SOFT_SHIELD_RETRY_MS);
    console.log(`[bot-4:snipe] Shield blocked ${resolved.symbol}: ${shield.reasons.join(", ")}`);
    return;
  }

  const snipeSizeSol = Math.min(config.defaultAutoTradeSol, 0.08);
  // Cap Jito tip <= 2% of trade size so micro-snipes aren't eaten by round-trip priority fee drag
  const maxProportionalTip = Number((snipeSizeSol * 0.02).toFixed(4));
  const boostedTip = Number(
    Math.min(maxProportionalTip, vel.dynamicJitoTipSol + (shield.pWinner2x >= 0.4 ? 0.0004 : 0)).toFixed(4)
  );

  const finalScore = Math.min(100, Math.max(0, vel.score + launchGate.scoreDelta));
  const res = await vetAndEnqueueSignal({
    mint: resolved.mint,
    resolved,
    audit,
    shield,
    strategy: "snipe_migration",
    solAmount: snipeSizeSol,
    jitoTipSol: boostedTip,
    slippageBps: config.maxSlippageBps,
    score: finalScore,
    rationale: `SNIPE: ${vel.reason}${launchGate.scoreDelta > 0 ? ` [${launchGate.reason}]` : ""}`,
    allowFreshPool: true,
    maxRugProb: SNIPE_MAX_RUG_PROB,
    minWinner2xProb: SNIPE_MIN_WINNER_2X_PROB,
    minLiquidityUsd: SNIPE_MIN_LIQUIDITY_USD,
  });

  snipedOrChecked.set(mint, now + (res.enqueued ? TRADED_OR_PERM_LOCKOUT_MS : SOFT_SHIELD_RETRY_MS));
  if (res.enqueued) {
    console.log(`[bot-4:snipe] ⚡ Enqueued snipe ${resolved.symbol} (${mint.slice(0, 8)}...) tip=${boostedTip} SOL`);
  }
}

async function pollFreshMigrations(stopSignal: { stopped: boolean }): Promise<void> {
  while (!stopSignal.stopped) {
    void redis.set("hb:bot4:snipe", new Date().toISOString(), "EX", 120).catch(() => {});
    try {
      const res = await dbPool.query<{ mint_address: string }>(`
        SELECT mint_address
        FROM tracked_tokens
        WHERE status = 'tracking'
          AND metadata->>'bootstrap' IS NULL
          AND migrated_at >= NOW() - INTERVAL '10 minutes'
        ORDER BY migrated_at DESC
        LIMIT 25
      `);
      for (const row of res.rows) {
        if (stopSignal.stopped) break;
        await processSnipeCandidate(row.mint_address);
      }
    } catch (err) {
      console.warn("[bot-4:snipe] Migration poll error:", (err as Error).message);
    }
    await new Promise((r) => setTimeout(r, 5000));
  }
}

async function subscribeFastEvents(stopSignal: { stopped: boolean }): Promise<void> {
  const sub = new Redis(config.redisUrl);
  sub.on("error", (err) => console.warn("[bot-4:redis]", err.message));
  await sub.subscribe("trading_os:migrations", "events:swaps:velocity");
  sub.on("message", (_channel, message) => {
    try {
      const parsed = JSON.parse(message) as {
        mint?: string;
        mint_address?: string;
        base_mint?: string;
        bonding_curve_fill_seconds?: number | null;
        creator_wallet?: string | null;
      };
      const mint = parsed.mint || parsed.mint_address || parsed.base_mint;
      if (mint && !stopSignal.stopped) {
        if (parsed.bonding_curve_fill_seconds !== undefined || parsed.creator_wallet !== undefined) {
          if (launchHints.size > 2000) {
            const firstKey = launchHints.keys().next().value;
            if (firstKey) launchHints.delete(firstKey);
          }
          launchHints.set(mint, {
            bondingCurveFillSeconds: parsed.bonding_curve_fill_seconds ?? null,
            creatorWallet: parsed.creator_wallet ?? null,
          });
        }
        void processSnipeCandidate(mint);
      }
    } catch {
      // Ignore malformed event
    }
  });

  while (!stopSignal.stopped) {
    await new Promise((r) => setTimeout(r, 1000));
  }
  await sub.quit();
}

async function main(): Promise<void> {
  console.log(`[bot-4:snipe] Starting Aggressive Snipe Worker (mode=${config.executionMode})...`);
  await ensureSchema();
  const stopSignal = { stopped: false };
  const shutdown = async () => {
    stopSignal.stopped = true;
    await closeConnections();
    process.exit(0);
  };
  process.once("SIGINT", shutdown);
  process.once("SIGTERM", shutdown);

  await Promise.all([pollFreshMigrations(stopSignal), subscribeFastEvents(stopSignal)]);
}

if (process.argv[1]?.endsWith("worker-snipe.ts") || process.argv[1]?.endsWith("worker-snipe.js")) {
  main().catch((err) => {
    console.error("[bot-4:snipe] Fatal:", err);
    process.exit(1);
  });
}
