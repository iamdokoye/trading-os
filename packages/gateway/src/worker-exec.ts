/**
 * BOT 3: Execution Engine, Dual-Track Strategy Shadow Runner & 5-Layer Smart Exit Watcher
 *
 * Upgrades aligned with docs/RULES.md §2–§3 & docs/experiments/PROTOCOL.md:
 *  1. Never mixes strategies: every `exp-002` trigger opens TWO clearly labelled paper records:
 *       - `exp-002-protocol-6h`    : strictly fixed 6h time exit, zero stops (tests raw signal)
 *       - `exp-002-managed-5layer` : identical entry, managed by Bot 3's 5-layer TP/Anti-Rug engine
 *  2. Depth-based fill realism: uses live Jupiter reverse quotes (token -> SOL) on exits, falling
 *     back to constant-product AMM slippage (`tradeUsd / (0.5 * liqUsd + tradeUsd)`) + DEX fee + Jito tip.
 *  3. Stage 4 Latency Logger (`paper_fills`): logs trigger price at T+0s, T+5s, and T+15s alongside
 *     Jupiter quoted impact vs. constant-product modeled impact.
 */
import { LAMPORTS_PER_SOL } from "@solana/web3.js";
import { classifySleeve, computeUnrealizedPnlSol, RiskEngineStore } from "@trading-os/risk";
import { Redis } from "ioredis";
import { config } from "./config.js";
import {
  cancelLimitOrder,
  closeConnections,
  createLimitOrder,
  dbPool,
  ensureSchema,
  getBotSettings,
  getOpenLimitOrders,
  getOpenPositions,
  getPositionById,
  getRecentSymbolCollisionCount,
  getRiskPnlBreakdown,
  getSnapshotTicksSince,
  getWatchedWallets,
  getWatchlist,
  hasPositionForMint,
  openPosition,
  publishAlert,
  pushToExecQueue,
  recordPaperFill,
  recordPositionExit,
  redis,
  touchWatchlistAlert,
  updateLimitOrderStatus,
  updatePaperFillLatency,
  updatePositionTick,
  updateWatchedWalletCursor,
  type ExecJobPayload,
  type LimitOrder,
  type WatchlistItem,
} from "./db.js";
import {
  computeConstantProductImpactPct,
  executeBuyOrder,
  executeSellOrder,
  getJupiterSellQuote,
  getLiveSolUsdPrice,
  verifyBuyRoundTripSpread,
  type ExecutionOverrides,
} from "./jito.js";
import {
  evaluatorFor,
  type ExitActionType,
  type ExitDecision,
  type LiveMarketTick,
  type OpenPositionState,
} from "./exit_analyzer.js";
import {
  checkEntryDrift,
  classifyJupiterQuoteError,
  confirmExtremeJupiterMark,
  impliedPriceUsdFromQuote,
  isPaperFillQuoteSane,
  replayMissedWindow,
  shouldRefreshJupiterMark,
  shouldTriggerDeadRouteClose,
  type ExtremeMarkPending,
} from "./exit_pricing.js";
import { auditToken } from "./gatekeeper.js";
import { resolveToken } from "./parser.js";
import {
  buildShieldFeaturesFromToken,
  loadHistoryShieldFeatures,
  loadStaticShieldFeatures,
  recordShieldPrediction,
  scoreWithShield,
  type ShieldFeatures,
} from "./shield.js";
import { getWalletBalances, scanWalletForNewBuys } from "./wallet.js";

/**
 * Strategies already Gatekeeper-audited and Predictive-Shield-vetted upstream
 * (via `vetAndEnqueueSignal` or `worker-snipe`) so `bot3-exec` avoids duplicate
 * RPC/Jupiter round-trip probes and duplicate `shield_predictions` rows.
 */
export const SHIELDED_UPSTREAM_STRATEGIES = new Set([
  "exp-001",
  "exp-003",
  "exp-004",
  "snipe_migration",
]);

export function shouldRunExecPreEntryShield(strategy: string): boolean {
  return (
    strategy !== "exp-002" &&
    strategy !== "exp-002-protocol-6h" &&
    strategy !== "manual_tg" &&
    !SHIELDED_UPSTREAM_STRATEGIES.has(strategy)
  );
}

interface DexLivePair {
  chainId: string;
  dexId: string;
  pairAddress: string;
  baseToken: { address: string; symbol?: string };
  priceUsd?: string;
  liquidity?: { usd?: number };
  volume?: { m5?: number; h1?: number };
  txns?: { m5?: { buys?: number; sells?: number } };
  priceChange?: { m5?: number };
}

/**
 * Action-tiered Jito exit tip so micro-size snipes aren't bled by paying ~1.5% per exit leg
 * on routine take-profits and time exits, while emergencies keep fast priority landing.
 */
export function exitTipForPosition(
  pos: Pick<OpenPositionState, "strategy" | "entrySol">,
  action?: ExitActionType
): number {
  const isEmergency = action === "LIQ_DRAIN_EXIT" || action === "PREDICTIVE_DUMP_EXIT";
  const isRoutine = action === "PARTIAL_TP" || action === "TIME_EXIT";
  if (classifySleeve(pos.strategy) === "snipe") {
    if (isRoutine) {
      return Math.min(config.jitoTipSol, 0.00015);
    }
    if (isEmergency) {
      return Math.min(config.jitoTipSol, Math.max(0.0003, Number((pos.entrySol * 0.01).toFixed(4))));
    }
    return Math.min(config.jitoTipSol, Math.max(0.0002, Number((pos.entrySol * 0.006).toFixed(5))));
  }
  if (isRoutine) {
    return Math.min(config.jitoTipSol, 0.0003);
  }
  return config.jitoTipSol;
}

/**
 * Calculates realistic exit SOL proceeds using:
 *  1. Live Jupiter reverse quote (`token -> SOL`) when available and not a zero-liq rug, OR
 *  2. Constant-product AMM depth slippage formula (`tradeUsd / (0.5 * liqUsd + tradeUsd)`) + 0.25% DEX fee + Jito tip.
 */
async function calculateRealisticExitSol(
  pos: OpenPositionState,
  sellPctOfOriginal: number,
  exitPriceUsd: number,
  exitLiquidityUsd: number,
  isEmergency: boolean,
  allowLiveQuote: boolean = true,
  overrides?: ExecutionOverrides
): Promise<{
  netSol: number;
  jupiterImpactPct: number | null;
  cpImpactPct: number;
  source: "jupiter_live" | "jito_live" | "constant_product";
  liveError?: string;
}> {
  // A live position must still attempt a real sell on emergencies even if market data reads zero
  // (the data may be stale/missing); only paper positions can be priced as a total loss here.
  const liveAttemptPossible = pos.mode === "live" && allowLiveQuote && Boolean(pos.rawTokensHeld);
  if (
    pos.entryPriceUsd <= 0 ||
    ((exitPriceUsd <= 0 || exitLiquidityUsd <= 0) && !(liveAttemptPossible && isEmergency))
  ) {
    return { netSol: 0, jupiterImpactPct: null, cpImpactPct: 100, source: "constant_product" };
  }

  const solUsd = await getLiveSolUsdPrice();
  const solCostBasis = pos.entrySol * (sellPctOfOriginal / 100);
  const priceRatio = exitPriceUsd / pos.entryPriceUsd;
  const grossSol = solCostBasis * priceRatio;
  const tradeUsd = grossSol * solUsd;

  const cpImpactPct = computeConstantProductImpactPct(tradeUsd, exitLiquidityUsd);
  const tipSol = overrides?.jitoTipSol ?? config.jitoTipSol;
  const slipBps = Math.min(config.maxSlippageBps, Math.max(10, Math.round(overrides?.slippageBps ?? config.maxSlippageBps)));

  if (liveAttemptPossible && pos.rawTokensHeld && (exitLiquidityUsd >= 500 || isEmergency)) {
    const rawTotal = BigInt(pos.rawTokensHeld);
    const sellBps = BigInt(Math.round(sellPctOfOriginal * 100));
    const rawSell = (rawTotal * sellBps) / BigInt(10000);
    if (rawSell > BigInt(0)) {
      const liveRes = await executeSellOrder(pos.mintAddress, rawSell.toString(), {
        slippageBps: slipBps,
        jitoTipSol: tipSol,
        ignoreImpactCap: isEmergency,
      });
      if (liveRes.ok) {
        const netSol = Math.max(0, Number((liveRes.solOut - liveRes.jitoTipSol).toFixed(6)));
        return {
          netSol,
          jupiterImpactPct: Number(liveRes.priceImpactPct.toFixed(4)),
          cpImpactPct,
          source: "jito_live",
        };
      }
      return {
        netSol: 0,
        jupiterImpactPct: liveRes.priceImpactPct || null,
        cpImpactPct,
        source: "jito_live",
        liveError: liveRes.error || "Live sell execution failed",
      };
    }
  }

  // Attempt live Jupiter reverse quote if we know exact raw tokens held and pool isn't dead
  if (allowLiveQuote && pos.rawTokensHeld && !isEmergency && exitLiquidityUsd >= 2000) {
    try {
      const rawTotal = BigInt(pos.rawTokensHeld);
      const sellBps = BigInt(Math.round(sellPctOfOriginal * 100));
      const rawSell = (rawTotal * sellBps) / BigInt(10000);
      if (rawSell > BigInt(0)) {
        const quote = await getJupiterSellQuote(
          pos.mintAddress,
          rawSell.toString(),
          slipBps
        );
        const quotedSol = Number(quote.outAmount) / LAMPORTS_PER_SOL;
        if (!isPaperFillQuoteSane(quotedSol, grossSol)) {
          console.warn(
            `[bot-3] Discarding anomalous paper Jupiter quote for #${pos.id} ${pos.symbol}: quoted=${quotedSol.toFixed(4)} SOL vs mark=${grossSol.toFixed(4)} SOL — falling back to depth model`
          );
        } else {
          const jupImpactPct = Number(quote.priceImpactPct || 0) * 100;
          const netSol = Math.max(0, Number((quotedSol - tipSol).toFixed(6)));
          return {
            netSol,
            jupiterImpactPct: Number(jupImpactPct.toFixed(4)),
            cpImpactPct,
            source: "jupiter_live",
          };
        }
      }
    } catch {
      // Fall through cleanly to constant-product depth model
    }
  }

  // Depth-based constant-product model (2x impact multiplier during emergency panic sells)
  const effectiveImpactFrac = Math.min(0.95, (cpImpactPct / 100) * (isEmergency ? 2.0 : 1.0));
  const dexFeeFrac = 0.0025; // 25 bps AMM fee
  const netSol = grossSol * (1 - effectiveImpactFrac - dexFeeFrac) - tipSol;
  return {
    netSol: Math.max(0, Number(netSol.toFixed(6))),
    jupiterImpactPct: null,
    cpImpactPct,
    source: "constant_product",
  };
}

const DEX_MAX_ADDRESSES = 30;
const MISSING_TICKS_BEFORE_RUG = 3;
const missingTickCount = new Map<string, number>();

interface LiveTickBatch {
  byMint: Map<string, LiveMarketTick>;
  byPool: Map<string, LiveMarketTick>;
}

function pairToTick(p: DexLivePair, observedAt: Date): LiveMarketTick {
  return {
    priceUsd: Number(p.priceUsd || 0),
    liquidityUsd: Number(p.liquidity?.usd || 0),
    volume5mUsd: Number(p.volume?.m5 || 0),
    buys5m: Number(p.txns?.m5?.buys || 0),
    sells5m: Number(p.txns?.m5?.sells || 0),
    priceChange5mPct: Number(p.priceChange?.m5 || 0),
    observedAt,
  };
}

function pickTickForPool(
  batch: LiveTickBatch,
  mint: string,
  poolAddress: string | null
): LiveMarketTick | undefined {
  if (poolAddress) {
    const exact = batch.byPool.get(poolAddress);
    if (exact) {
      missingTickCount.delete(`pool:${poolAddress}`);
      return exact;
    }
    const poolMissKey = `pool:${poolAddress}`;
    const misses = (missingTickCount.get(poolMissKey) ?? 0) + 1;
    missingTickCount.set(poolMissKey, misses);
    if (misses < MISSING_TICKS_BEFORE_RUG) {
      // Wait before falling back to a secondary pool or treating a temporary API omission as a rug.
      return undefined;
    }
  }
  return batch.byMint.get(mint);
}

async function fetchLiveTicksForMints(mints: string[]): Promise<LiveTickBatch> {
  const byMint = new Map<string, LiveMarketTick>();
  const byPool = new Map<string, LiveMarketTick>();
  const unique = Array.from(new Set(mints));
  if (unique.length === 0) return { byMint, byPool };

  for (let i = 0; i < unique.length; i += DEX_MAX_ADDRESSES) {
    const chunk = unique.slice(i, i + DEX_MAX_ADDRESSES);
    const now = new Date();
    try {
      const resp = await fetch(`https://api.dexscreener.com/latest/dex/tokens/${chunk.join(",")}`, {
        signal: AbortSignal.timeout(1800),
        headers: { Accept: "application/json" },
      });
      if (!resp.ok) continue; // API trouble is not evidence of a rug: leave these mints without a tick

      const data = (await resp.json()) as { pairs?: DexLivePair[] };
      const bestByMint = new Map<string, DexLivePair>();
      for (const p of data.pairs || []) {
        if (p.chainId !== "solana") continue;
        const mint = p.baseToken?.address;
        if (!mint) continue;
        if (p.pairAddress) {
          byPool.set(p.pairAddress, pairToTick(p, now));
        }
        const liq = Number(p.liquidity?.usd || 0);
        const curr = bestByMint.get(mint);
        if (!curr || liq > Number(curr.liquidity?.usd || 0)) bestByMint.set(mint, p);
      }

      for (const mint of chunk) {
        const p = bestByMint.get(mint);
        if (p) {
          missingTickCount.delete(mint);
          byMint.set(mint, pairToTick(p, now));
        } else {
          // Only treat a pair as gone (rug/delist) after several consecutive misses.
          const misses = (missingTickCount.get(mint) ?? 0) + 1;
          missingTickCount.set(mint, misses);
          if (misses >= MISSING_TICKS_BEFORE_RUG) {
            byMint.set(mint, {
              priceUsd: 0,
              liquidityUsd: 0,
              volume5mUsd: 0,
              buys5m: 0,
              sells5m: 0,
              priceChange5mPct: -100,
              observedAt: now,
            });
          }
        }
      }
    } catch (err) {
      console.warn("[bot-3] Live tick fetch error:", (err as Error).message);
    }
  }

  return { byMint, byPool };
}

/**
 * Non-blocking Stage 4 latency drift tracker: records real market price at T+5s and T+15s
 * after a signal fires so we can measure whether paper fills match modeled fills within 5%.
 */
function scheduleFillLatencyAudit(fillId: number, mint: string, priceT0Usd: number): void {
  const sampleAt = (delayMs: number, horizon: "5s" | "15s") => {
    setTimeout(async () => {
      try {
        const ticks = await fetchLiveTicksForMints([mint]);
        const t = ticks.byMint.get(mint);
        if (t && t.priceUsd > 0) {
          await updatePaperFillLatency(fillId, horizon, t.priceUsd, priceT0Usd);
        }
      } catch {
        // Non-fatal telemetry probe
      }
    }, delayMs);
  };

  sampleAt(5000, "5s");
  sampleAt(15000, "15s");
}

async function closeOpenOrdersForPosition(positionId: number): Promise<void> {
  const openOrders = await getOpenLimitOrders();
  for (const ord of openOrders) {
    if (ord.positionId === positionId) {
      await cancelLimitOrder(ord.id);
    }
  }
}

async function handleManualSellJob(job: ExecJobPayload): Promise<void> {
  if (!job.positionId) {
    console.warn("[bot-3] Manual sell job missing positionId.");
    return;
  }

  const pos = await getPositionById(job.positionId);
  if (!pos || pos.status !== "open" || pos.remainingPct <= 0) {
    if (job.sourceOrderId) {
      await updateLimitOrderStatus(job.sourceOrderId, "failed", "Position already closed or missing");
    }
    await publishAlert(`ℹ️ Sell skipped: Position #${job.positionId} is already closed.`);
    return;
  }

  // Strictly protect scientific control arm per docs/experiments/PROTOCOL.md
  if (pos.strategy === "exp-002-protocol-6h") {
    if (job.sourceOrderId) {
      await updateLimitOrderStatus(job.sourceOrderId, "cancelled", "Control arm locked");
    }
    await publishAlert(
      `🔒 *SELL BLOCKED* — Position #${pos.id} (${pos.symbol}) is on scientific control arm \`exp-002-protocol-6h\` and cannot be manually closed.`
    );
    return;
  }

  const requestedPct = Math.min(100, Math.max(1, Number(job.sellPct ?? 100)));
  let soldPctOfOriginal = Number(((pos.remainingPct * requestedPct) / 100).toFixed(2));
  const closesPosition = requestedPct >= 100 || soldPctOfOriginal >= pos.remainingPct - 0.05;
  if (closesPosition) {
    soldPctOfOriginal = pos.remainingPct;
  }
  const newRemainingPct = closesPosition
    ? 0
    : Number(Math.max(0, pos.remainingPct - soldPctOfOriginal).toFixed(2));

  const liveTicks = await fetchLiveTicksForMints([pos.mintAddress]);
  const fallbackTick: LiveMarketTick = {
    priceUsd: pos.lastPriceUsd || pos.entryPriceUsd,
    liquidityUsd: pos.lastLiquidityUsd || pos.entryLiquidityUsd,
    volume5mUsd: 0,
    buys5m: 0,
    sells5m: 0,
    priceChange5mPct: 0,
    observedAt: new Date(),
  };
  let tick = pickTickForPool(liveTicks, pos.mintAddress, pos.poolAddress) ?? fallbackTick;
  tick = await withJupiterMark(pos, tick);

  const isPanic = Boolean(job.rationale?.includes("PANIC"));
  const exitPricing = await calculateRealisticExitSol(
    pos,
    soldPctOfOriginal,
    tick.priceUsd,
    tick.liquidityUsd,
    isPanic,
    true,
    { slippageBps: job.slippageBps, jitoTipSol: job.jitoTipSol }
  );

  if (exitPricing.liveError) {
    if (job.sourceOrderId) {
      await updateLimitOrderStatus(job.sourceOrderId, "failed", exitPricing.liveError);
    }
    await publishAlert(
      `🛑 *LIVE SELL ABORTED* — *${pos.symbol}* (#${pos.id})\n• Reason: ${exitPricing.liveError}`
    );
    return;
  }

  const solProceeds = exitPricing.netSol;
  const totalRealizedSol = Number((pos.realizedSol + solProceeds).toFixed(6));
  const netPnlSol = totalRealizedSol - pos.entrySol;
  const netPnlPct = pos.entrySol > 0 ? (netPnlSol / pos.entrySol) * 100 : 0;
  const eventType = isPanic ? "PANIC_SELL" : job.sourceOrderId ? "LIMIT_EXIT" : "MANUAL_SELL";

  await recordPositionExit({
    posId: pos.id,
    eventType,
    soldPctOfOriginal,
    newRemainingPct,
    closesPosition,
    markTp1: pos.tp1Taken,
    markTp2: pos.tp2Taken,
    priceUsd: tick.priceUsd,
    liquidityUsd: tick.liquidityUsd,
    peakPriceUsd: Math.max(pos.peakPriceUsd, tick.priceUsd),
    peakLiquidityUsd: Math.max(pos.peakLiquidityUsd, tick.liquidityUsd),
    solProceeds,
    totalRealizedSol,
    entrySol: pos.entrySol,
    reason: job.rationale || `Manual sell (${requestedPct}% of remaining)`,
    metrics: {
      requestedPct,
      exitPricingSource: exitPricing.source,
      markSource: tick.priceSource ?? "dexscreener",
      jupiterImpactPct: exitPricing.jupiterImpactPct,
      cpImpactPct: exitPricing.cpImpactPct,
      sourceOrderId: job.sourceOrderId ?? null,
    },
  });

  await recordPaperFill({
    positionId: pos.id,
    mintAddress: pos.mintAddress,
    strategy: pos.strategy,
    side: "SELL",
    solAmount: solProceeds,
    priceT0Usd: tick.priceUsd,
    liquidityUsd: tick.liquidityUsd,
    jupiterQuotedImpactPct: exitPricing.jupiterImpactPct,
    cpModeledImpactPct: exitPricing.cpImpactPct,
    fillOk: true,
    notes: `${eventType} (${exitPricing.source}): sold ${soldPctOfOriginal}%`,
  });

  if (job.sourceOrderId) {
    await updateLimitOrderStatus(job.sourceOrderId, "filled", `Proceeds: ${solProceeds} SOL`);
  }
  if (closesPosition) {
    await closeOpenOrdersForPosition(pos.id);
  }

  const emoji = isPanic ? "🚨" : job.sourceOrderId ? "🎯" : "💸";
  const statusLine = closesPosition
    ? `• *FINAL NET PnL:* ${netPnlSol >= 0 ? "+" : ""}${netPnlSol.toFixed(4)} SOL (${netPnlPct >= 0 ? "+" : ""}${netPnlPct.toFixed(1)}%)`
    : `• *Remaining Open:* ${newRemainingPct}% | *Realized:* ${totalRealizedSol.toFixed(4)} SOL`;

  await publishAlert(
    `${emoji} *${eventType}* — *${pos.symbol}* (#${pos.id})\n` +
      `• *Sold:* ${requestedPct}% of remaining (${soldPctOfOriginal}% orig) -> *+${solProceeds.toFixed(4)} SOL*\n` +
      `• *Price:* $${tick.priceUsd.toPrecision(4)} (${exitPricing.source})\n` +
      `${statusLine}`
  );
}

const riskStore = new RiskEngineStore(dbPool);

async function abortBuyEntry(params: {
  job: ExecJobPayload;
  approvedSol: number;
  execPriceUsd: number;
  execLiquidityUsd: number;
  jupiterImpactPct: number | null;
  cpImpactPct: number;
  errMsg: string;
}): Promise<void> {
  await recordPaperFill({
    positionId: null,
    mintAddress: params.job.mint,
    strategy: params.job.strategy,
    side: "BUY",
    solAmount: params.approvedSol,
    priceT0Usd: params.execPriceUsd,
    liquidityUsd: params.execLiquidityUsd,
    jupiterQuotedImpactPct: params.jupiterImpactPct,
    cpModeledImpactPct: params.cpImpactPct,
    fillOk: false,
    notes: params.errMsg,
  });
  if (params.job.sourceOrderId) {
    await updateLimitOrderStatus(params.job.sourceOrderId, "failed", params.errMsg);
  }
}

async function handleExecJob(job: ExecJobPayload): Promise<void> {
  if (job.action === "SELL") {
    await handleManualSellJob(job);
    return;
  }

  // 1. Deterministic Risk Engine check (packages/risk/ — RULES.md §2, sleeve isolation, drawdown halts)
  // Exclude scientific control-arm positions (`exp-002-protocol-6h`) from equity & slot limits.
  const [openPositions, riskPnl] = await Promise.all([
    getOpenPositions(),
    getRiskPnlBreakdown(config.executionMode),
  ]);

  const modeOpenPositions = openPositions.filter(
    (p) => p.mode === config.executionMode && p.strategy !== "exp-002-protocol-6h"
  );
  const unrealizedPnlSol = computeUnrealizedPnlSol(modeOpenPositions);

  const riskDecision = await riskStore.evaluateAndPersistEntry({
    mode: config.executionMode,
    mint: job.mint,
    strategy: job.strategy,
    requestedSol: job.solAmount,
    requestedSlippageBps: job.slippageBps,
    openPositions: modeOpenPositions.map((p) => ({ mintAddress: p.mintAddress, strategy: p.strategy })),
    totalRealizedPnlSol: riskPnl.allPnlSol,
    unrealizedPnlSol,
    dailyRealizedPnlSol: riskPnl.dailyPnlSol,
  });

  if (!riskDecision.allowed) {
    if (job.sourceOrderId) {
      await updateLimitOrderStatus(job.sourceOrderId, "failed", riskDecision.reason);
    }
    console.warn(`[risk-engine] Entry blocked for ${job.symbol} (${job.strategy}): ${riskDecision.reason}`);
    if (riskDecision.triggerKillSwitch || riskDecision.triggerDailyHalt) {
      await publishAlert(
        `🚨 *RISK ENGINE ${riskDecision.triggerKillSwitch ? "KILL SWITCH" : "24H HALT"}*\n• ${riskDecision.reason}`
      );
    }
    return;
  }

  if (riskDecision.sweepRecommendedSol > 0) {
    await publishAlert(
      `💰 *PROFIT SWEEP DUE* (${config.executionMode}): *+${riskDecision.sweepRecommendedSol.toFixed(4)} SOL* above working capital threshold ready for cold storage.`
    );
  }

  const approvedSol = riskDecision.approvedSol;
  const approvedSlippageBps = riskDecision.approvedSlippageBps;

  // 1b. Predictive Shield pre-entry check (never bypasses Gatekeeper; protects against rugs/spoofs)
  // Skipped for: the exp-002 experiment (both arms must enter on identical signals so the A/B stays clean),
  // manual trades, and strategies already shield-vetted upstream by vetAndEnqueueSignal with real features.
  if (shouldRunExecPreEntryShield(job.strategy)) {
    // Real inputs only: resolve the live token and run the Gatekeeper audit (authorities, holders, LP).
    const resolvedForShield = await resolveToken(job.mint);
    if (!resolvedForShield) {
      console.warn(`[shield] Could not resolve ${job.symbol}; pre-entry shield skipped (no fabricated inputs).`);
    }
    const shieldAudit = resolvedForShield ? await auditToken(resolvedForShield) : undefined;
    const copycatCount = resolvedForShield
      ? await getRecentSymbolCollisionCount(resolvedForShield.symbol, resolvedForShield.mint)
      : 0;
    const preFeatures: ShieldFeatures | null = resolvedForShield
      ? buildShieldFeaturesFromToken(
          resolvedForShield,
          shieldAudit,
          copycatCount,
          await loadHistoryShieldFeatures(resolvedForShield.mint)
        )
      : null;
    const shieldRes = preFeatures ? scoreWithShield(preFeatures) : null;
    if (preFeatures && shieldRes) {
      void recordShieldPrediction({
        mintAddress: job.mint,
        context: "pre_entry",
        score: shieldRes,
        features: preFeatures,
      });
    }
    if (shieldRes?.blockEntry) {
      if (job.sourceOrderId) {
        await updateLimitOrderStatus(job.sourceOrderId, "failed", `Shield blocked: ${shieldRes.reasons.join(", ")}`);
      }
      console.warn(
        `[shield] Blocked ${job.symbol} (${job.strategy}): pRug=${(shieldRes.pRug * 100).toFixed(1)}% [${shieldRes.reasons.join(", ")}]`
      );
      return;
    }
  }

  // Determine which strategy track(s) to open (never mix protocol 6h hold with managed exits!)
  const strategiesToOpen: string[] =
    job.strategy === "exp-002"
      ? ["exp-002-protocol-6h", "exp-002-managed-5layer"]
      : [job.strategy];

  // Filter out any track already opened for this mint (allow scaling into manual_tg)
  const pendingStrategies: string[] = [];
  for (const strat of strategiesToOpen) {
    if (strat === "manual_tg" || !(await hasPositionForMint(job.mint, strat))) {
      pendingStrategies.push(strat);
    }
  }
  if (pendingStrategies.length === 0) {
    console.log(`[bot-3] Skipping ${job.symbol}: already tracked for ${strategiesToOpen.join(", ")}.`);
    return;
  }

  // 2. Refresh live market tick, guard against queue-chase drift, & fetch Jupiter quote
  const preTicks = await fetchLiveTicksForMints([job.mint]);
  const liveEntryTick = pickTickForPool(preTicks, job.mint, job.poolAddress);
  const execPriceUsd =
    liveEntryTick && liveEntryTick.priceUsd > 0 ? liveEntryTick.priceUsd : job.priceUsd;
  const execLiquidityUsd =
    liveEntryTick && liveEntryTick.liquidityUsd > 0 ? liveEntryTick.liquidityUsd : job.liquidityUsd;
  const maxImpactPct = approvedSlippageBps / 100;

  const solUsd = await getLiveSolUsdPrice();
  const cpImpactPct = computeConstantProductImpactPct(approvedSol * solUsd, execLiquidityUsd);

  if (job.strategy !== "manual_tg") {
    const isSnipeEntry = classifySleeve(job.strategy) === "snipe";
    const errMsg = checkEntryDrift({
      queuedPriceUsd: job.priceUsd,
      queuedLiquidityUsd: job.liquidityUsd,
      live: liveEntryTick,
      maxChasePct: isSnipeEntry ? Math.max(maxImpactPct, 5.0) : maxImpactPct,
      maxDropPct: config.maxQueueDropPct,
      maxLiquidityDropPct: config.liqDrainSingleTickPct,
      minSafeLiquidityUsd: config.minSafeLiquidityUsd,
    });
    if (errMsg) {
      await abortBuyEntry({
        job,
        approvedSol,
        execPriceUsd,
        execLiquidityUsd,
        jupiterImpactPct: null,
        cpImpactPct,
        errMsg,
      });
      console.warn(`[bot-3] Entry abort for ${job.symbol}: ${errMsg}`);
      return;
    }
  }

  // Guard real pool depth (CP impact) before buying, then let Jupiter verify high USD-oracle tags via SOL round-trip spread
  if (cpImpactPct > maxImpactPct) {
    const errMsg = `Pool depth impact ${cpImpactPct.toFixed(2)}% exceeds limit (${maxImpactPct.toFixed(2)}%) on $${Math.round(execLiquidityUsd).toLocaleString("en-US")} pool.`;
    await abortBuyEntry({
      job,
      approvedSol,
      execPriceUsd,
      execLiquidityUsd,
      jupiterImpactPct: null,
      cpImpactPct,
      errMsg,
    });
    console.warn(`[bot-3] Depth-slippage abort for ${job.symbol}: ${errMsg}`);
    return;
  }

  const fill = await executeBuyOrder(job.mint, approvedSol, {
    slippageBps: approvedSlippageBps,
    jitoTipSol: job.jitoTipSol,
    verifyRoundTripWhenOracleHigh: true,
  });

  if (!fill.ok) {
    const errMsg = fill.error || "Buy execution failed";
    await abortBuyEntry({
      job,
      approvedSol,
      execPriceUsd,
      execLiquidityUsd,
      jupiterImpactPct: fill.priceImpactPct || null,
      cpImpactPct,
      errMsg,
    });
    console.warn(`[bot-3] Order aborted for ${job.symbol}: ${errMsg}`);
    await publishAlert(`🛑 *BOT 3 ENTRY ABORTED* — *${job.symbol}*\n• Reason: ${errMsg}`);
    return;
  }

  // Verify actual round-trip exit spread on paper fills if not already checked inside executeBuyOrder
  if (
    fill.mode === "paper" &&
    job.strategy !== "manual_tg" &&
    fill.roundTripLossPct === undefined
  ) {
    const rt = await verifyBuyRoundTripSpread(
      job.mint,
      approvedSol,
      fill.estimatedTokensOut,
      approvedSlippageBps
    );
    if (!rt.ok) {
      const errMsg = rt.error || `Round-trip spread check failed.`;
      await abortBuyEntry({
        job,
        approvedSol,
        execPriceUsd,
        execLiquidityUsd,
        jupiterImpactPct: Math.max(fill.priceImpactPct, rt.reverseImpactPct),
        cpImpactPct,
        errMsg,
      });
      console.warn(`[bot-3] Spread abort for ${job.symbol}: ${errMsg}`);
      return;
    }
  }

  // 3. Persist position(s) + record Stage 4 latency fill audit (T+0s, T+5s, T+15s)
  const openedIds: Array<{ id: number; strategy: string }> = [];
  for (const strat of pendingStrategies) {
    // Only the managed track would ever execute live in Stage 5; protocol track stays paper
    const trackMode = strat === "exp-002-protocol-6h" ? "paper" : fill.mode;
    const posId = await openPosition({
      mintAddress: job.mint,
      poolAddress: job.poolAddress,
      symbol: job.symbol,
      venue: job.venue,
      mode: trackMode,
      strategy: strat,
      entrySol: approvedSol,
      entryPriceUsd: execPriceUsd,
      entryLiquidityUsd: execLiquidityUsd,
      rawTokensHeld: fill.estimatedTokensOut,
      reason: job.rationale,
      metrics: {
        score: job.score,
        jupiterImpactPct: fill.priceImpactPct,
        cpImpactPct,
        jitoTipSol: fill.jitoTipSol,
        bundleId: fill.bundleId,
        signature: fill.signature,
      },
    });
    openedIds.push({ id: posId, strategy: strat });
  }

  // Record primary paper_fill latency audit for T+0s / T+5s / T+15s
  const fillId = await recordPaperFill({
    positionId: openedIds[0].id,
    mintAddress: job.mint,
    strategy: job.strategy,
    side: "BUY",
    solAmount: approvedSol,
    priceT0Usd: execPriceUsd,
    liquidityUsd: execLiquidityUsd,
    jupiterQuotedImpactPct: fill.priceImpactPct,
    cpModeledImpactPct: cpImpactPct,
    fillOk: true,
    notes: `Opened tracks: ${openedIds.map((x) => `#${x.id}:${x.strategy}`).join(", ")}`,
  });
  scheduleFillLatencyAudit(fillId, job.mint, execPriceUsd);

  if (job.sourceOrderId) {
    await updateLimitOrderStatus(job.sourceOrderId, "filled", `Opened pos #${openedIds[0].id}`);
  }

  // Auto-attach user's default TP / SL limit orders for manual positions when configured
  if (job.chatId && job.strategy === "manual_tg" && execPriceUsd > 0) {
    try {
      const settings = await getBotSettings(job.chatId);
      if (settings.defaultTpPct && settings.defaultTpPct > 0) {
        await createLimitOrder({
          chatId: job.chatId,
          mintAddress: job.mint,
          poolAddress: job.poolAddress,
          symbol: job.symbol,
          venue: job.venue,
          orderType: "TAKE_PROFIT",
          targetPriceUsd: execPriceUsd * (1 + settings.defaultTpPct / 100),
          sellPct: 100,
          positionId: openedIds[0].id,
          slippageBps: settings.slippageBps,
          notes: `Auto TP +${settings.defaultTpPct}%`,
        });
      }
      if (settings.defaultSlPct && settings.defaultSlPct > 0) {
        await createLimitOrder({
          chatId: job.chatId,
          mintAddress: job.mint,
          poolAddress: job.poolAddress,
          symbol: job.symbol,
          venue: job.venue,
          orderType: "STOP_LOSS",
          targetPriceUsd: execPriceUsd * Math.max(0.01, 1 - settings.defaultSlPct / 100),
          sellPct: 100,
          positionId: openedIds[0].id,
          slippageBps: settings.slippageBps,
          notes: `Auto SL -${settings.defaultSlPct}%`,
        });
      }
    } catch (err) {
      console.warn("[bot-3] Default TP/SL creation skipped:", (err as Error).message);
    }
  }

  console.log(
    `[bot-3] ✅ Opened ${openedIds.map((x) => `#${x.id}(${x.strategy})`).join(" + ")}: ${job.symbol} | ${approvedSol} SOL @ $${execPriceUsd.toPrecision(4)} | JupImpact=${fill.priceImpactPct.toFixed(2)}% CPImpact=${cpImpactPct.toFixed(2)}%`
  );

  await publishAlert(
    `${fill.mode === "paper" ? "🧪" : "⚡"} *BOT 3 OPENED (${fill.mode.toUpperCase()})* — *${job.symbol}*\n` +
      `• *Tracks:* ${openedIds.map((x) => `\`#${x.id} ${x.strategy}\``).join(" & ")}\n` +
      `• *Entry:* ${approvedSol} SOL @ $${execPriceUsd.toPrecision(4)}\n` +
      `• *Impact:* Jup ${fill.priceImpactPct.toFixed(2)}% | CP Depth ${cpImpactPct.toFixed(2)}% | *Liq:* $${Math.round(execLiquidityUsd).toLocaleString("en-US")}`
  );
}

// ── Pricing integrity: Jupiter-implied marks ──────────────────────────────────────────────
// DexScreener lags the pool, which let stops fire on stale prices while the realized Jupiter
// proceeds told a different story (e.g. BI: stop at -15.3%, realized +2.55%). Managed positions
// are therefore marked off a live Jupiter sell quote of the remaining tokens (the realizable
// value). DexScreener remains the fallback and the source of liquidity / order-flow data.
const markCache = new Map<number, { at: number; priceUsd: number }>();
const extremeMarkPending = new Map<number, ExtremeMarkPending>();
const noRouteFailures = new Map<number, number>();
const liveExitFailures = new Map<number, number>();
const liveExitAlertAt = new Map<number, number>();
const MAX_EMERGENCY_SELL_FAILS = 5;

async function withJupiterMark(
  pos: OpenPositionState,
  tick: LiveMarketTick,
  openCount = 1
): Promise<LiveMarketTick> {
  const dexTick: LiveMarketTick = { ...tick, priceSource: "dexscreener" };
  // Protocol track has no price-driven exits, so it needs no mark. Rug/delist ticks stay on Dex data.
  if (pos.strategy === "exp-002-protocol-6h") return dexTick;
  if (!pos.rawTokensHeld || tick.priceUsd <= 0 || tick.liquidityUsd < 2000) return dexTick;

  const cached = markCache.get(pos.id);
  const nowMs = Date.now();
  const ttlMs = openCount >= 6 ? Math.max(config.jupiterMarkMs, 6000) : config.jupiterMarkMs;
  if (!shouldRefreshJupiterMark({ cached, dexPriceUsd: tick.priceUsd, ttlMs, nowMs })) {
    return { ...tick, priceUsd: cached!.priceUsd, priceSource: "jupiter_quote" };
  }

  try {
    const rawSell =
      (BigInt(pos.rawTokensHeld) * BigInt(Math.round(pos.remainingPct * 100))) / BigInt(10000);
    if (rawSell <= BigInt(0)) return dexTick;
    const quote = await getJupiterSellQuote(pos.mintAddress, rawSell.toString(), config.maxSlippageBps);
    noRouteFailures.delete(pos.id);
    const quotedSol = Number(quote.outAmount) / LAMPORTS_PER_SOL;
    const implied = impliedPriceUsdFromQuote(pos.entryPriceUsd, pos.entrySol, pos.remainingPct, quotedSol);
    if (implied <= 0) return dexTick;

    const guard = confirmExtremeJupiterMark({
      posId: pos.id,
      entryPriceUsd: pos.entryPriceUsd,
      impliedPriceUsd: implied,
      dexPriceUsd: tick.priceUsd,
      priorConfirmedPriceUsd: cached?.priceUsd,
      pendingMap: extremeMarkPending,
      nowMs,
    });
    if (!guard.accepted) {
      console.warn(`[bot-3] Junk-quote guard #${pos.id} ${pos.symbol}: ${guard.heldReason}`);
      return {
        ...tick,
        priceUsd: guard.priceUsd,
        priceSource: cached ? "jupiter_quote" : "dexscreener",
      };
    }

    markCache.set(pos.id, { at: nowMs, priceUsd: guard.priceUsd });
    const divergencePct = ((guard.priceUsd - tick.priceUsd) / tick.priceUsd) * 100;
    if (Math.abs(divergencePct) >= 10) {
      console.warn(
        `[bot-3] Price divergence #${pos.id} ${pos.symbol}: Jupiter-implied $${guard.priceUsd.toPrecision(4)} vs Dex $${tick.priceUsd.toPrecision(4)} (${divergencePct.toFixed(1)}%)`
      );
    }
    return { ...tick, priceUsd: guard.priceUsd, priceSource: "jupiter_quote" };
  } catch (err) {
    const kind = classifyJupiterQuoteError((err as Error).message || "");
    if (kind === "permanent_no_route") {
      const fails = (noRouteFailures.get(pos.id) ?? 0) + 1;
      noRouteFailures.set(pos.id, fails);
      const effectiveMaxHold =
        classifySleeve(pos.strategy) === "snipe"
          ? Math.min(config.maxHoldMinutes, 120)
          : config.maxHoldMinutes;
      if (
        shouldTriggerDeadRouteClose({
          consecutiveNoRoute: fails,
          openedAt: pos.openedAt,
          maxHoldMinutes: effectiveMaxHold,
          nowMs,
        })
      ) {
        if (pos.mode === "paper") {
          console.warn(
            `[bot-3] Dead-route write-off #${pos.id} ${pos.symbol}: ${fails} consecutive Jupiter no-route errors past ${effectiveMaxHold}m hold`
          );
          return { ...tick, priceUsd: 0, liquidityUsd: 0, priceSource: "dexscreener" };
        }
        const lastAlert = liveExitAlertAt.get(pos.id) ?? 0;
        if (nowMs - lastAlert > 5 * 60_000) {
          liveExitAlertAt.set(pos.id, nowMs);
          void publishAlert(
            `⚠️ *PERMANENT NO-ROUTE* — *${pos.symbol}* (#${pos.id})\n• ${fails} consecutive Jupiter no-route responses past ${effectiveMaxHold}m hold; manual wallet check advised.`
          );
        }
      }
    }
    return dexTick; // Jupiter unavailable: degrade to Dex price rather than stalling exits
  }
}

// ── Exit timing integrity: replay windows the watcher missed ───────────────────────────────
// If the process is suspended (laptop sleep) or stalls, a 6h exit used to fire at wake time at
// the wake-time price (7h53m holds). On a detected gap, recorded snapshots are replayed through
// the same evaluator so exits fire at the first snapshot that should have triggered them.
let lastWatcherTickAt: Date | null = null;
const replayFrom = new Map<number, Date>();

async function evaluateLimitOrders(
  orders: LimitOrder[],
  ticks: Map<string, LiveMarketTick>
): Promise<void> {
  for (const order of orders) {
    const tick = ticks.get(order.mintAddress);
    if (!tick || tick.priceUsd <= 0) continue;

    if (order.orderType === "BUY_DIP") {
      if (tick.priceUsd > order.targetPriceUsd) continue;

      await updateLimitOrderStatus(order.id, "triggered", `Hit $${tick.priceUsd.toPrecision(4)}`);
      try {
        const resolved = await resolveToken(order.mintAddress);
        if (!resolved) {
          await updateLimitOrderStatus(order.id, "failed", "DexScreener resolution failed");
          await publishAlert(`🛑 *DIP BUY FAILED* — *${order.symbol}* (#${order.id}): Could not resolve token.`);
          continue;
        }
        // Hard RULES.md §1/§2 Gatekeeper requirement before buying
        const report = await auditToken(resolved);
        if (!report.passed) {
          const reason = report.failures.slice(0, 2).join("; ") || "Failed audit";
          await updateLimitOrderStatus(order.id, "failed", `Gatekeeper blocked: ${reason}`);
          await publishAlert(
            `🛑 *DIP BUY BLOCKED BY GATEKEEPER* — *${order.symbol}* (#${order.id})\n• ${reason}`
          );
          continue;
        }

        const settings = await getBotSettings(order.chatId);
        const solAmt = Math.min(config.maxTradeSol, Math.max(0.01, order.solAmount ?? settings.autoBuySol));
        await pushToExecQueue({
          action: "BUY",
          mint: order.mintAddress,
          poolAddress: order.poolAddress ?? resolved.poolAddress,
          symbol: order.symbol || resolved.symbol,
          venue: order.venue || resolved.venue,
          strategy: "manual_tg",
          solAmount: solAmt,
          priceUsd: resolved.priceUsd || tick.priceUsd,
          liquidityUsd: resolved.liquidityUsd || tick.liquidityUsd,
          score: report.rugCheck.score ?? 100,
          rationale: `Limit Dip Buy (#${order.id}) triggered <= $${order.targetPriceUsd.toPrecision(4)}`,
          enqueuedAt: new Date().toISOString(),
          slippageBps: Math.min(order.slippageBps, settings.slippageBps),
          jitoTipSol: settings.jitoTipSol,
          chatId: order.chatId,
          sourceOrderId: order.id,
        });
      } catch (err) {
        await updateLimitOrderStatus(order.id, "failed", (err as Error).message);
      }
      continue;
    }

    // TAKE_PROFIT or STOP_LOSS linked to a non-control open position
    if (!order.positionId) {
      await updateLimitOrderStatus(order.id, "failed", "Missing positionId");
      continue;
    }
    const pos = await getPositionById(order.positionId);
    if (!pos || pos.status !== "open" || pos.remainingPct <= 0) {
      await cancelLimitOrder(order.id);
      continue;
    }
    if (pos.strategy === "exp-002-protocol-6h") {
      await cancelLimitOrder(order.id);
      continue;
    }

    const hitTp = order.orderType === "TAKE_PROFIT" && tick.priceUsd >= order.targetPriceUsd;
    const hitSl = order.orderType === "STOP_LOSS" && tick.priceUsd <= order.targetPriceUsd;
    if (!hitTp && !hitSl) continue;

    await updateLimitOrderStatus(order.id, "triggered", `Hit $${tick.priceUsd.toPrecision(4)}`);
    const settings = await getBotSettings(order.chatId);
    await pushToExecQueue({
      action: "SELL",
      mint: pos.mintAddress,
      poolAddress: pos.poolAddress,
      symbol: pos.symbol,
      venue: pos.venue,
      strategy: "manual_tg",
      solAmount: 0,
      priceUsd: tick.priceUsd,
      liquidityUsd: tick.liquidityUsd,
      score: 100,
      rationale: `${order.orderType} (#${order.id}) triggered @ $${tick.priceUsd.toPrecision(4)}`,
      enqueuedAt: new Date().toISOString(),
      positionId: pos.id,
      sellPct: order.sellPct ?? 100,
      slippageBps: Math.min(order.slippageBps, settings.slippageBps),
      jitoTipSol: settings.jitoTipSol,
      chatId: order.chatId,
      sourceOrderId: order.id,
    });
  }
}

async function evaluateWatchlistAlerts(
  watchlist: WatchlistItem[],
  ticks: Map<string, LiveMarketTick>
): Promise<void> {
  const nowMs = Date.now();
  const COOLDOWN_MS = 5 * 60 * 1000;

  for (const item of watchlist) {
    const tick = ticks.get(item.mintAddress);
    if (!tick || tick.priceUsd <= 0) continue;

    if (item.lastAlertedAt && nowMs - new Date(item.lastAlertedAt).getTime() < COOLDOWN_MS) {
      continue;
    }

    const hitAbove = item.alertAboveUsd !== null && tick.priceUsd >= item.alertAboveUsd;
    const hitBelow = item.alertBelowUsd !== null && tick.priceUsd <= item.alertBelowUsd;
    if (!hitAbove && !hitBelow) continue;

    await touchWatchlistAlert(item.chatId, item.mintAddress);
    const dir = hitAbove
      ? `crossed ABOVE $${item.alertAboveUsd!.toPrecision(4)}`
      : `dropped BELOW $${item.alertBelowUsd!.toPrecision(4)}`;
    await publishAlert(
      `🔔 *WATCHLIST ALERT* — *${item.symbol}*\n` +
        `• Price ${dir} (Now: *$${tick.priceUsd.toPrecision(4)}* | Liq: $${Math.round(tick.liquidityUsd).toLocaleString("en-US")})\n` +
        `• Mint: \`${item.mintAddress}\``
    );
  }
}

const lastMidShieldLogAt = new Map<number, number>();
const MID_SHIELD_LOG_INTERVAL_MS = 5 * 60 * 1000;
let lastMtmCheckAt = 0;
let lastReconcileAt = 0;
const zeroBalanceStrikes = new Map<number, number>();
const liqDrainStrikes = new Map<number, number>();
const orphanAlertedMints = new Set<string>();

async function reconcileLiveWallet(openPositions: OpenPositionState[]): Promise<void> {
  if (config.executionMode !== "live") return;
  const now = Date.now();
  if (now - lastReconcileAt < 45_000) return;
  lastReconcileAt = now;

  try {
    const snap = await getWalletBalances();
    if (!snap) return;
    const onChainByMint = new Map(snap.tokens.map((t) => [t.mint, BigInt(t.rawAmount)]));
    const liveOpen = openPositions.filter((p) => p.mode === "live");
    const liveMints = new Set(liveOpen.map((p) => p.mintAddress));

    for (const pos of liveOpen) {
      const rawBal = onChainByMint.get(pos.mintAddress) ?? 0n;
      if (rawBal <= 0n) {
        const strikes = (zeroBalanceStrikes.get(pos.id) ?? 0) + 1;
        zeroBalanceStrikes.set(pos.id, strikes);
        if (strikes >= 2) {
          zeroBalanceStrikes.delete(pos.id);
          await recordPositionExit({
            posId: pos.id,
            entrySol: pos.entrySol,
            soldPctOfOriginal: pos.remainingPct,
            newRemainingPct: 0,
            closesPosition: true,
            priceUsd: pos.lastPriceUsd,
            liquidityUsd: pos.lastLiquidityUsd,
            peakPriceUsd: pos.peakPriceUsd,
            peakLiquidityUsd: pos.peakLiquidityUsd,
            solProceeds: 0,
            totalRealizedSol: pos.realizedSol,
            eventType: "RECONCILED_ZERO_BAL",
            reason: "On-chain burner wallet balance is 0 across 2 reconciliation scans; marked closed.",
          });
          await publishAlert(
            `⚠️ *WALLET RECONCILER* — Closed *${pos.symbol}* (#${pos.id}): on-chain balance is 0.`
          );
        }
      } else {
        zeroBalanceStrikes.delete(pos.id);
      }
    }

    for (const tok of snap.tokens) {
      if (BigInt(tok.rawAmount) > 0n && !liveMints.has(tok.mint) && !orphanAlertedMints.has(tok.mint)) {
        orphanAlertedMints.add(tok.mint);
        await publishAlert(
          `⚠️ *ORPHAN TOKEN DETECTED* in burner wallet: \`${tok.mint}\` (ui=${tok.uiAmount.toLocaleString("en-US")}) has no open live position.`
        );
      }
    }
  } catch (err) {
    console.warn("[bot-3:reconcile] Wallet reconciliation error:", (err as Error).message);
  }
}

async function runWatcherTick(): Promise<void> {
  const tickStartedAt = new Date();
  void redis.set("hb:bot3:exec", tickStartedAt.toISOString(), "EX", 120).catch(() => {});

  const [openPositions, openOrders, watchlist] = await Promise.all([
    getOpenPositions(),
    getOpenLimitOrders(),
    getWatchlist(),
  ]);

  await reconcileLiveWallet(openPositions);

  if (Date.now() - lastMtmCheckAt >= 15_000) {
    lastMtmCheckAt = Date.now();
    try {
      const riskPnl = await getRiskPnlBreakdown(config.executionMode);
      const modeOpen = openPositions.filter(
        (p) => p.mode === config.executionMode && p.strategy !== "exp-002-protocol-6h"
      );
      const mtm = await riskStore.checkMarkToMarketBreach({
        mode: config.executionMode,
        totalRealizedPnlSol: riskPnl.allPnlSol,
        unrealizedPnlSol: computeUnrealizedPnlSol(modeOpen),
        dailyRealizedPnlSol: riskPnl.dailyPnlSol,
      });
      if ((mtm.triggerKillSwitch || mtm.triggerDailyHalt) && mtm.reason) {
        await publishAlert(
          `🚨 *MTM RISK ${mtm.triggerKillSwitch ? "KILL SWITCH" : "24H HALT"}*\n• ${mtm.reason}`
        );
      }
    } catch (err) {
      console.warn("[bot-3:risk] MTM drawdown check error:", (err as Error).message);
    }
  }

  if (
    lastWatcherTickAt &&
    tickStartedAt.getTime() - lastWatcherTickAt.getTime() > config.watcherGapSec * 1000
  ) {
    const gapSec = Math.round((tickStartedAt.getTime() - lastWatcherTickAt.getTime()) / 1000);
    console.warn(
      `[bot-3] ⚠️ Watcher gap of ${gapSec}s detected (sleep/stall). Replaying recorded snapshots for ${openPositions.length} open position(s).`
    );
    for (const p of openPositions) {
      if (!replayFrom.has(p.id)) {
        replayFrom.set(p.id, new Date(Math.max(lastWatcherTickAt.getTime(), p.openedAt.getTime())));
      }
    }
  }
  lastWatcherTickAt = tickStartedAt;

  if (openPositions.length === 0 && openOrders.length === 0 && watchlist.length === 0) return;

  const uniqueMints = Array.from(
    new Set([
      ...openPositions.map((p) => p.mintAddress),
      ...openOrders.map((o) => o.mintAddress),
      ...watchlist.map((w) => w.mintAddress),
    ])
  );
  const ticks = await fetchLiveTicksForMints(uniqueMints);

  await evaluateLimitOrders(openOrders, ticks.byMint);
  await evaluateWatchlistAlerts(watchlist, ticks.byMint);

  if (openPositions.length === 0) return;

  // Prefetch live Jupiter marks + static Shield features concurrently across all open positions
  // so 10+ concurrent snipes + standard positions never stall the 2s watcher tick sequentially.
  const preloaded = new Map<
    number,
    { tick: LiveMarketTick; staticShield: Awaited<ReturnType<typeof loadStaticShieldFeatures>> | null }
  >();
  const liveTargets: Array<{ pos: OpenPositionState; tick: LiveMarketTick }> = [];
  for (const basePos of openPositions) {
    if (replayFrom.has(basePos.id)) continue;
    const t = pickTickForPool(ticks, basePos.mintAddress, basePos.poolAddress);
    if (t) liveTargets.push({ pos: basePos, tick: t });
  }
  if (liveTargets.length > 0) {
    const fetched = await Promise.all(
      liveTargets.map(async ({ pos, tick }) => {
        const [markedTick, staticShield] = await Promise.all([
          withJupiterMark(pos, tick, openPositions.length),
          pos.strategy !== "exp-002-protocol-6h"
            ? loadStaticShieldFeatures(pos.mintAddress)
            : Promise.resolve(null),
        ]);
        return { posId: pos.id, tick: markedTick, staticShield };
      })
    );
    for (const item of fetched) {
      preloaded.set(item.posId, { tick: item.tick, staticShield: item.staticShield });
    }
  }

  for (const basePos of openPositions) {
    let pos = basePos;
    const pre = preloaded.get(pos.id);
    let tick: LiveMarketTick | undefined =
      pre?.tick ?? pickTickForPool(ticks, pos.mintAddress, pos.poolAddress);
    let decision: ExitDecision | null = null;
    let isReplay = false;

    // 1. Catch up on any window the watcher missed, using recorded snapshots.
    const since = replayFrom.get(pos.id);
    if (since) {
      try {
        const snaps = await getSnapshotTicksSince(pos.mintAddress, since);
        const r = replayMissedWindow(pos, snaps, tickStartedAt);
        if (r.decision && r.tick) {
          decision = r.decision;
          tick = r.tick;
          isReplay = true;
          pos = r.state;
          // Partial TPs don't close the position: keep replaying from this point next tick.
          if (r.decision.closesPosition) replayFrom.delete(pos.id);
          else replayFrom.set(pos.id, r.tick.observedAt);
        } else {
          replayFrom.delete(pos.id);
          if (r.ticksReplayed > 0) {
            pos = r.state;
            await updatePositionTick(
              pos.id,
              pos.lastPriceUsd,
              pos.lastLiquidityUsd,
              pos.peakPriceUsd,
              pos.peakLiquidityUsd
            );
          }
        }
      } catch (err) {
        console.warn(`[bot-3] Snapshot replay failed for #${pos.id}:`, (err as Error).message);
        replayFrom.delete(pos.id);
      }
    }

    // 2. Normal live evaluation (Jupiter-implied mark + Predictive Shield dump check for managed positions).
    if (!decision) {
      if (!tick) continue;
      if (!pre) tick = await withJupiterMark(pos, tick, openPositions.length);
      // Static features (authorities, holders, socials) come from the real entry-time record; with none
      // on file we skip shield scoring rather than score fabricated inputs and trigger a false emergency exit.
      const staticShield =
        pre !== undefined
          ? pre.staticShield
          : pos.strategy !== "exp-002-protocol-6h"
            ? await loadStaticShieldFeatures(pos.mintAddress)
            : null;
      if (staticShield) {
        const liqSafe = Math.max(1, tick.liquidityUsd);
        const liqChg5m =
          pos.lastLiquidityUsd > 0
            ? ((tick.liquidityUsd - pos.lastLiquidityUsd) / pos.lastLiquidityUsd) * 100
            : 0;
        const liqDdPeak =
          pos.peakLiquidityUsd > 0
            ? Math.max(0, ((pos.peakLiquidityUsd - tick.liquidityUsd) / pos.peakLiquidityUsd) * 100)
            : 0;
        const priceDdPeak =
          pos.peakPriceUsd > 0
            ? Math.max(0, ((pos.peakPriceUsd - tick.priceUsd) / pos.peakPriceUsd) * 100)
            : 0;
        const txVel = Math.min(500, tick.buys5m + tick.sells5m);
        const avgTxUsd = tick.buys5m + tick.sells5m > 0 ? tick.volume5mUsd / (tick.buys5m + tick.sells5m) : 0;
        const logAvgTx = Math.log1p(Math.max(0, avgTxUsd));
        const midFeatures: ShieldFeatures = {
          log_liq_usd: Math.log1p(Math.max(0, tick.liquidityUsd)),
          ...staticShield,
          liq_change_5m_pct: liqChg5m,
          liq_drawdown_peak_pct: liqDdPeak,
          ret_5m_pct: tick.priceChange5mPct,
          price_drawdown_peak_pct: priceDdPeak,
          vol_1h_to_liq_ratio: Math.min(50, (tick.volume5mUsd * 12) / liqSafe),
          vol_5m_to_liq_ratio: Math.min(20, tick.volume5mUsd / liqSafe),
          buys_sells_imbalance: (tick.buys5m - tick.sells5m) / (tick.buys5m + tick.sells5m + 1),
          tx_velocity_5m: txVel,
          log_avg_tx_usd: logAvgTx,
          buy_sell_ratio: Math.min(20, tick.buys5m / Math.max(1, tick.sells5m)),
          log_curve_fill_sec: 0,
          vel_x_avg_tx: Math.log1p(txVel) * logAvgTx,
        };
        tick.shieldScore = scoreWithShield(midFeatures);
        const lastLog = lastMidShieldLogAt.get(pos.id) ?? 0;
        if (tick.shieldScore.emergencyExit || Date.now() - lastLog >= MID_SHIELD_LOG_INTERVAL_MS) {
          lastMidShieldLogAt.set(pos.id, Date.now());
          void recordShieldPrediction({
            mintAddress: pos.mintAddress,
            context: "mid_trade",
            score: tick.shieldScore,
            features: midFeatures,
          });
        }
      }
      // Strictly separate pure PROTOCOL 6h hold from managed 5-layer exit engine!
      decision = evaluatorFor(pos.strategy)(pos, tick);
    }
    if (!tick) continue;

    if (decision.action === "HOLD") {
      liqDrainStrikes.delete(pos.id);
      await updatePositionTick(
        pos.id,
        tick.priceUsd,
        tick.liquidityUsd,
        decision.newPeakPriceUsd,
        decision.newPeakLiquidityUsd
      );
      continue;
    }

    // Require 2 consecutive non-zero LIQ_DRAIN_EXIT ticks before exiting so a single-poll DexScreener
    // liquidity glitch never closes a healthy pool prematurely.
    if (!isReplay && decision.action === "LIQ_DRAIN_EXIT" && tick.priceUsd > 0 && tick.liquidityUsd > 0) {
      const strikes = (liqDrainStrikes.get(pos.id) ?? 0) + 1;
      liqDrainStrikes.set(pos.id, strikes);
      if (strikes < 2) {
        console.warn(
          `[bot-3] ⚠️ Liq drain strike 1/2 for #${pos.id} (${pos.symbol}): liq=$${Math.round(tick.liquidityUsd)} (confirming next tick)`
        );
        continue;
      }
    }
    liqDrainStrikes.delete(pos.id);

    const isEmergency =
      decision.action === "LIQ_DRAIN_EXIT" || decision.action === "PREDICTIVE_DUMP_EXIT";
    const exitPricing = await calculateRealisticExitSol(
      pos,
      decision.sellPctOfOriginal,
      tick.priceUsd,
      tick.liquidityUsd,
      isEmergency,
      !isReplay, // historical exits can't use a live quote: price them off the snapshot via the depth model
      { jitoTipSol: exitTipForPosition(pos, decision.action) }
    );

    if (exitPricing.liveError) {
      // The real sell did not happen: keep the position open and retry next tick. Recording it as
      // closed would hide tokens that are still in the wallet.
      const fails = (liveExitFailures.get(pos.id) ?? 0) + 1;
      liveExitFailures.set(pos.id, fails);
      const writeOff = isEmergency && tick.liquidityUsd <= 0 && fails >= MAX_EMERGENCY_SELL_FAILS;
      if (!writeOff) {
        console.warn(
          `[bot-3] LIVE exit failed for #${pos.id} ${pos.symbol} (${decision.action}, attempt ${fails}): ${exitPricing.liveError}`
        );
        const lastAlert = liveExitAlertAt.get(pos.id) ?? 0;
        if (Date.now() - lastAlert > 60_000) {
          liveExitAlertAt.set(pos.id, Date.now());
          await publishAlert(
            `⚠️ *LIVE EXIT FAILED* — *${pos.symbol}* (#${pos.id}) ${decision.action}\n• ${exitPricing.liveError}\n• Position stays OPEN; retrying.`
          );
        }
        continue;
      }
      await publishAlert(
        `☠️ *WRITE-OFF* — *${pos.symbol}* (#${pos.id}): liquidity is zero and ${fails} live sells failed. Recording total loss.`
      );
    }
    liveExitFailures.delete(pos.id);
    liveExitAlertAt.delete(pos.id);

    const solProceeds = exitPricing.netSol;
    const totalRealizedSol = Number((pos.realizedSol + solProceeds).toFixed(6));
    const newRemainingPct = Number((pos.remainingPct - decision.sellPctOfOriginal).toFixed(2));
    const netPnlSol = totalRealizedSol - pos.entrySol;
    const netPnlPct = pos.entrySol > 0 ? (netPnlSol / pos.entrySol) * 100 : 0;

    await recordPositionExit({
      posId: pos.id,
      eventType: decision.action,
      soldPctOfOriginal: decision.sellPctOfOriginal,
      newRemainingPct,
      closesPosition: decision.closesPosition,
      markTp1: decision.markTp1,
      markTp2: decision.markTp2,
      priceUsd: tick.priceUsd,
      liquidityUsd: tick.liquidityUsd,
      peakPriceUsd: decision.newPeakPriceUsd,
      peakLiquidityUsd: decision.newPeakLiquidityUsd,
      solProceeds,
      totalRealizedSol,
      entrySol: pos.entrySol,
      reason: decision.reason,
      metrics: {
        gainPct: decision.gainPct,
        peakGainPct: decision.peakGainPct,
        drawdownFromPeakPct: decision.drawdownFromPeakPct,
        buys5m: tick.buys5m,
        sells5m: tick.sells5m,
        volume5mUsd: tick.volume5mUsd,
        exitPricingSource: exitPricing.source,
        markSource: tick.priceSource ?? "dexscreener",
        replayedFromSnapshot: isReplay,
        decisionAt: tick.observedAt.toISOString(),
        executedAt: tickStartedAt.toISOString(),
        lateByMin: Number(((tickStartedAt.getTime() - tick.observedAt.getTime()) / 60000).toFixed(1)),
        jupiterImpactPct: exitPricing.jupiterImpactPct,
        cpImpactPct: exitPricing.cpImpactPct,
      },
    });

    await recordPaperFill({
      positionId: pos.id,
      mintAddress: pos.mintAddress,
      strategy: pos.strategy,
      side: "SELL",
      solAmount: solProceeds,
      priceT0Usd: tick.priceUsd,
      liquidityUsd: tick.liquidityUsd,
      jupiterQuotedImpactPct: exitPricing.jupiterImpactPct,
      cpModeledImpactPct: exitPricing.cpImpactPct,
      fillOk: true,
      notes: `${decision.action} (${exitPricing.source}): sold ${decision.sellPctOfOriginal}%`,
    });

    if (decision.closesPosition) {
      await closeOpenOrdersForPosition(pos.id);
    }

    const emoji =
      decision.action === "PARTIAL_TP"
        ? "💰"
        : decision.action === "LIQ_DRAIN_EXIT"
          ? "🚨"
          : decision.action === "MOMENTUM_EXHAUSTION"
            ? "🎯"
            : decision.action === "TRAIL_STOP"
              ? "🔒"
              : decision.action === "HARD_STOP"
                ? "🛑"
                : "⏱️";

    console.log(
      `[bot-3] ${emoji} Pos #${pos.id} (${pos.symbol} | ${pos.strategy}) -> ${decision.action} | Sold ${decision.sellPctOfOriginal}% | Proceeds: ${solProceeds} SOL (${exitPricing.source}, CP=${exitPricing.cpImpactPct}%) | ${decision.reason}`
    );

    const statusLine = decision.closesPosition
      ? `• *FINAL NET PnL:* ${netPnlSol >= 0 ? "+" : ""}${netPnlSol.toFixed(4)} SOL (${netPnlPct >= 0 ? "+" : ""}${netPnlPct.toFixed(1)}%)`
      : `• *Remaining Open:* ${newRemainingPct}% | *Realized So Far:* ${totalRealizedSol.toFixed(4)} SOL`;

    await publishAlert(
      `${emoji} *BOT 3 ${decision.action}* — *${pos.symbol}* (#${pos.id} \`${pos.strategy}\`)\n` +
        `• *Action:* Sold ${decision.sellPctOfOriginal}% @ $${tick.priceUsd.toPrecision(4)} (${exitPricing.source})\n` +
        `• *Reason:* ${decision.reason}\n` +
        `${statusLine}`
    );
  }
}

async function runExecQueueLoop(stopSignal: { stopped: boolean }): Promise<void> {
  const blockingRedis = new Redis(config.redisUrl);
  blockingRedis.on("error", (err) => console.warn("[bot-3:redis]", err.message));

  while (!stopSignal.stopped) {
    try {
      const item = await blockingRedis.brpop("queue:exec", 5);
      if (!item) continue;
      const job = JSON.parse(item[1]) as ExecJobPayload;
      await handleExecJob(job);
    } catch (err) {
      if (!stopSignal.stopped) {
        console.warn("[bot-3] Exec queue error:", (err as Error).message);
        await new Promise((r) => setTimeout(r, 2000));
      }
    }
  }
  await blockingRedis.quit();
}

async function runWatcherLoop(stopSignal: { stopped: boolean }): Promise<void> {
  while (!stopSignal.stopped) {
    const t0 = Date.now();
    try {
      await runWatcherTick();
    } catch (err) {
      console.error("[bot-3] Watcher tick error:", (err as Error).message);
    }
    const elapsed = Date.now() - t0;
    const delayMs = Math.max(200, config.watcherPollMs - elapsed);
    await new Promise((r) => setTimeout(r, delayMs));
  }
}

async function runCopyWalletLoop(stopSignal: { stopped: boolean }): Promise<void> {
  const POLL_MS = 15000;
  while (!stopSignal.stopped) {
    try {
      const wallets = await getWatchedWallets();
      if (wallets.length > 0) {
        for (const w of wallets) {
          if (stopSignal.stopped) break;
          try {
            const scan = await scanWalletForNewBuys(w.walletAddress, w.lastSignature);
            if (scan.latestSignature && scan.latestSignature !== w.lastSignature) {
              await updateWatchedWalletCursor(w.chatId, w.walletAddress, scan.latestSignature);
            } else if (!w.lastCheckedAt) {
              await updateWatchedWalletCursor(w.chatId, w.walletAddress, scan.latestSignature);
            }

            for (const buy of scan.buys) {
              const resolved = await resolveToken(buy.mint);
              const sym = resolved?.symbol || buy.mint.slice(0, 6);
              let copyNote = "Alert only";

              if (w.copyBuyEnabled) {
                if (!resolved) {
                  copyNote = "Copy skipped (unresolvable token)";
                } else {
                  const report = await auditToken(resolved);
                  if (!report.passed) {
                    copyNote = `Copy blocked by Gatekeeper (${report.failures.slice(0, 2).join("; ") || "Failed audit"})`;
                  } else if (await hasPositionForMint(buy.mint, "manual_tg")) {
                    copyNote = "Copy skipped (already holding mint)";
                  } else {
                    const settings = await getBotSettings(w.chatId);
                    const solAmt = Math.min(config.maxTradeSol, Math.max(0.01, w.copySolAmount));
                    await pushToExecQueue({
                      action: "BUY",
                      mint: buy.mint,
                      poolAddress: resolved.poolAddress,
                      symbol: sym,
                      venue: resolved.venue,
                      strategy: "manual_tg",
                      solAmount: solAmt,
                      priceUsd: resolved.priceUsd,
                      liquidityUsd: resolved.liquidityUsd,
                      score: report.rugCheck.score ?? 100,
                      rationale: `Copy wallet ${w.label} (${buy.signature.slice(0, 8)})`,
                      enqueuedAt: new Date().toISOString(),
                      slippageBps: settings.slippageBps,
                      jitoTipSol: settings.jitoTipSol,
                      chatId: w.chatId,
                    });
                    copyNote = `Queued copy buy (${solAmt} SOL)`;
                  }
                }
              }

              await publishAlert(
                `🐋 *WALLET TRACKER* — *${w.label}*\n` +
                  `• Bought *${sym}* (~${buy.solSpentApprox.toFixed(3)} SOL)\n` +
                  `• Mint: \`${buy.mint}\`\n` +
                  `• Action: ${copyNote}\n` +
                  `• Tx: https://solscan.io/tx/${buy.signature}`
              );
            }
          } catch (err) {
            console.warn(`[bot-3:copy] Scan error for ${w.label}:`, (err as Error).message);
          }
        }
      }
    } catch (err) {
      console.warn("[bot-3:copy] Loop error:", (err as Error).message);
    }
    await new Promise((r) => setTimeout(r, POLL_MS));
  }
}

async function main(): Promise<void> {
  console.log(
    `[bot-3] Starting Execution & Dual-Track Smart Exit Watcher (mode=${config.executionMode}, poll=${config.watcherPollMs / 1000}s, maxTokens=${config.maxConcurrentPositions})...`
  );
  await ensureSchema();
  const stopSignal = { stopped: false };

  const shutdown = async () => {
    console.log("[bot-3] Shutting down...");
    stopSignal.stopped = true;
    await closeConnections();
    process.exit(0);
  };
  process.once("SIGINT", shutdown);
  process.once("SIGTERM", shutdown);

  await Promise.all([
    runExecQueueLoop(stopSignal),
    runWatcherLoop(stopSignal),
    runCopyWalletLoop(stopSignal),
  ]);
}

if (process.argv[1]?.endsWith("worker-exec.ts") || process.argv[1]?.endsWith("worker-exec.js")) {
  main().catch((err) => {
    console.error("[bot-3] Fatal error:", err);
    process.exit(1);
  });
}
