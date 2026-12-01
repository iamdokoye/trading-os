/**
 * BOT 4: Aggressive Snipe Sleeve Worker (Fresh Migrations & Real-Time gRPC Velocity)
 *
 * Designed for fast-lane sniping with strict automated defenses:
 *  - Listens on Redis (`events:migrations` / `events:swaps`) when Yellowstone gRPC is streaming,
 *    plus polls fresh migrations (< 10 minutes old) every 5s.
 *  - Relaxes the 15-minute age requirement while STRICTLY enforcing:
 *      1. Mint & freeze authority revoked
 *      2. Zero dangerous Token-2022 extensions (transferHook, permanentDelegate, frozen, >5% fee)
 *      3. Round-trip Jupiter buy->sell honeypot check passing
 *      4. Predictive Shield pRug < 0.78 & zero Unicode spoof
 *      5. Strong early buy-flow imbalance (buys >= 10 and buys/sells >= 1.3x)
 *  - Scales Jito priority tip dynamically based on Predictive Shield pWinner2x.
 *  - Routes to `queue:exec` under `snipe_migration` where `@trading-os/risk` clamps
 *    allocation to the micro-risk snipe sleeve (<= 0.5% equity / <= 0.15 SOL, max 3 slots).
 */
import { Redis } from "ioredis";
import { config } from "./config.js";
import { closeConnections, dbPool } from "./db.js";
import { resolveToken, type ResolvedToken } from "./parser.js";
import { auditToken } from "./gatekeeper.js";
import { buildShieldFeaturesFromToken, scoreWithShield } from "./shield.js";
import { vetAndEnqueueSignal } from "./strategy_common.js";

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
  const liq = token.liquidityUsd;
  const priceChange5m = token.rawPair?.priceChange?.m5 ?? 0;

  if (token.isBondingCurve) {
    return { eligible: false, dynamicJitoTipSol: config.jitoTipSol, score: 0, reason: "Bonding curve (not migrated)" };
  }
  if (liq < 10_000) {
    return { eligible: false, dynamicJitoTipSol: config.jitoTipSol, score: 0, reason: `Liquidity $${Math.round(liq)} < $10,000 snipe floor` };
  }
  if (buys5m < 10) {
    return { eligible: false, dynamicJitoTipSol: config.jitoTipSol, score: 0, reason: `Low 5m buy velocity (${buys5m} < 10)` };
  }
  const ratio = buys5m / Math.max(1, sells5m);
  if (ratio < 1.3) {
    return { eligible: false, dynamicJitoTipSol: config.jitoTipSol, score: 0, reason: `Buy/sell ratio ${ratio.toFixed(2)} < 1.30` };
  }
  if (priceChange5m < -20) {
    return { eligible: false, dynamicJitoTipSol: config.jitoTipSol, score: 0, reason: `Already dumping (${priceChange5m.toFixed(1)}% in 5m)` };
  }

  const score = Math.min(100, Math.round(45 + Math.min(25, buys5m * 0.5) + Math.min(30, (ratio - 1) * 15)));
  const dynamicJitoTipSol = Number(Math.min(0.008, Math.max(config.jitoTipSol, 0.002 + (score / 100) * 0.003)).toFixed(4));

  return {
    eligible: true,
    dynamicJitoTipSol,
    score,
    reason: `Velocity pass (buys=${buys5m}, sells=${sells5m}, ratio=${ratio.toFixed(2)}x, liq=$${Math.round(liq)})`,
  };
}

const snipedOrChecked = new Map<string, number>();

async function processSnipeCandidate(mint: string): Promise<void> {
  const now = Date.now();
  if ((snipedOrChecked.get(mint) ?? 0) > now) return;
  snipedOrChecked.set(mint, now + 10 * 60 * 1000);

  const resolved = await resolveToken(mint);
  if (!resolved) return;

  const vel = evaluateSnipeVelocity(resolved);
  if (!vel.eligible) {
    return;
  }

  // Run rapid Gatekeeper (strict fail-closed honeypot check) + Shield preview to scale Jito tip by predicted 2x potential
  const audit = await auditToken(resolved, { requireHoneypotVerified: true });
  const nonAgeFailures = audit.failures.filter((f) => !f.includes("block-0 PVP zone"));
  if (nonAgeFailures.length > 0) {
    console.log(`[bot-4:snipe] Rejected ${resolved.symbol}: ${nonAgeFailures.join("; ")}`);
    return;
  }

  const shield = scoreWithShield(buildShieldFeaturesFromToken(resolved, audit, 0), {
    maxRugProb: 0.78,
    emergencyDumpProb: 0.88,
  });
  if (shield.blockEntry) {
    console.log(`[bot-4:snipe] Shield blocked ${resolved.symbol}: ${shield.reasons.join(", ")}`);
    return;
  }

  const boostedTip = Number(
    Math.min(0.01, vel.dynamicJitoTipSol + (shield.pWinner2x >= 0.4 ? 0.002 : 0)).toFixed(4)
  );
  const snipeSizeSol = Math.min(config.defaultAutoTradeSol, 0.08);

  const res = await vetAndEnqueueSignal({
    mint: resolved.mint,
    strategy: "snipe_migration",
    solAmount: snipeSizeSol,
    jitoTipSol: boostedTip,
    slippageBps: config.maxSlippageBps,
    score: vel.score,
    rationale: `SNIPE: ${vel.reason}`,
    allowFreshPool: true,
    maxRugProb: 0.78,
    minLiquidityUsd: 10_000,
  });

  if (res.enqueued) {
    console.log(`[bot-4:snipe] ⚡ Enqueued snipe ${resolved.symbol} (${mint.slice(0, 8)}...) tip=${boostedTip} SOL`);
  }
}

async function pollFreshMigrations(stopSignal: { stopped: boolean }): Promise<void> {
  while (!stopSignal.stopped) {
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
  await sub.subscribe("trading_os:migrations", "events:migrations", "events:swaps:velocity");
  sub.on("message", (_channel, message) => {
    try {
      const parsed = JSON.parse(message) as { mint?: string; mint_address?: string; base_mint?: string };
      const mint = parsed.mint || parsed.mint_address || parsed.base_mint;
      if (mint && !stopSignal.stopped) {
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
