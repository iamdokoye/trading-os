/**
 * BOT 2: Vetting, Ranking & Live EXP-002 Signal Worker
 *
 * Dual-lane ingestion:
 *  1. Priority Queue: consumes manual Telegram jobs from Redis `queue:vet:priority`.
 *  2. Auto Strategy Scanner: scans live PostgreSQL `token_snapshots` every 60s for
 *     EXP-002 (Post-Migration Pullback + Momentum Recovery), runs full on-chain
 *     Gatekeeper vetting, ranks passing candidates (0-100), and pushes winners to
 *     Redis `queue:exec` for Bot 3.
 */
import { Redis } from "ioredis";
import { config } from "./config.js";
import {
  closeConnections,
  dbPool,
  ensureSchema,
  getRecentSymbolCollisionCount,
  hasPositionForMint,
  publishAlert,
  pushToExecQueue,
  recordGatekeeperAudit,
  redis,
} from "./db.js";
import { resolveToken } from "./parser.js";
import { auditToken, extractGatekeeperFlags } from "./gatekeeper.js";
import {
  scanExp001Confluence,
  scanExp003Breakouts,
  scanExp004CompressionBreakouts,
} from "./strategies_conservative.js";
import {
  buildShieldFeaturesFromToken,
  loadHistoryShieldFeatures,
  recordShieldPrediction,
  scoreWithShield,
} from "./shield.js";

interface SnapshotRow {
  mint_address: string;
  symbol: string | null;
  venue: string;
  migrated_at: Date;
  snapshot_at: Date;
  price_usd: number;
  liquidity_usd: number;
  volume_1h_usd: number;
  volume_5m_usd: number | null;
}

interface Bar5m {
  bucketMs: number;
  high: number;
  close: number;
  liquidity: number;
  volume5m: number;
  volume1h: number;
}

// Track recently rejected/evaluated mints to avoid spamming RPC every 60s
const cooldownUntil = new Map<string, number>();

function computeRsi(closes: number[], maxPeriod = 14): number[] {
  const rsi: number[] = new Array(closes.length).fill(50);
  if (closes.length < 3) return rsi;

  const period = Math.min(maxPeriod, Math.max(5, closes.length - 1));
  for (let i = period; i < closes.length; i++) {
    let gains = 0;
    let losses = 0;
    for (let j = i - period + 1; j <= i; j++) {
      const diff = closes[j] - closes[j - 1];
      if (diff > 0) gains += diff;
      else losses += -diff;
    }
    const avgGain = gains / period;
    const avgLoss = losses / period;
    const rs = avgLoss === 0 ? 100 : avgGain / avgLoss;
    rsi[i] = 100 - 100 / (1 + rs);
  }
  return rsi;
}

function buildClosed5mBars(rows: SnapshotRow[], nowMs: number): { bars: Bar5m[]; peakPrice: number } {
  const FIVE_MIN_MS = 5 * 60 * 1000;
  const currentBucketMs = Math.floor(nowMs / FIVE_MIN_MS) * FIVE_MIN_MS;
  const buckets = new Map<number, Bar5m>();
  let peakPrice = 0;

  for (const r of rows) {
    if (r.price_usd <= 0) continue;
    const ms = new Date(r.snapshot_at).getTime();
    const bucket = Math.floor(ms / FIVE_MIN_MS) * FIVE_MIN_MS;
    if (bucket >= currentBucketMs) continue; // strictly closed 5-minute bars only!

    if (r.price_usd > peakPrice) peakPrice = r.price_usd;

    const existing = buckets.get(bucket);
    const vol5 = r.volume_5m_usd !== null ? r.volume_5m_usd : r.volume_1h_usd / 12;
    if (!existing) {
      buckets.set(bucket, {
        bucketMs: bucket,
        high: r.price_usd,
        close: r.price_usd,
        liquidity: r.liquidity_usd,
        volume5m: vol5,
        volume1h: r.volume_1h_usd,
      });
    } else {
      existing.high = Math.max(existing.high, r.price_usd);
      existing.close = r.price_usd; // rows ordered ASC -> keeps exact 5m close
      existing.liquidity = r.liquidity_usd;
      existing.volume5m = Math.max(existing.volume5m, vol5);
      existing.volume1h = r.volume_1h_usd;
    }
  }

  return {
    bars: Array.from(buckets.values()).sort((a, b) => a.bucketMs - b.bucketMs),
    peakPrice,
  };
}

function scoreCandidate(params: {
  liquidityUsd: number;
  drawdownPct: number;
  top10Pct: number | null;
  rugCheckOk: boolean;
  volume1hUsd: number;
}): number {
  let score = 0;

  // 1. Liquidity depth (up to 35 pts)
  if (params.liquidityUsd >= 50000) score += 35;
  else if (params.liquidityUsd >= 25000) score += 28;
  else if (params.liquidityUsd >= 12000) score += 20;

  // 2. Pullback sweet-spot quality: ideal around 45%–60% (up to 25 pts)
  const distFromIdeal = Math.abs(params.drawdownPct - 52.5);
  score += Math.max(0, Math.round(25 - distFromIdeal * 1.2));

  // 3. Holder spread / low Top-10 concentration (up to 20 pts)
  if (params.top10Pct === null) score += 10;
  else if (params.top10Pct <= 15) score += 20;
  else if (params.top10Pct <= 25) score += 15;
  else if (params.top10Pct <= 30) score += 10;

  // 4. Activity & RugCheck clean status (up to 20 pts)
  if (params.volume1hUsd >= 50000) score += 10;
  else if (params.volume1hUsd >= 15000) score += 6;
  if (params.rugCheckOk) score += 10;
  else score += 4; // neutral if fresh/unindexed

  return Math.min(100, score);
}

async function scanExp002Candidates(): Promise<void> {
  const res = await dbPool.query<SnapshotRow>(`
    SELECT
      ts.mint_address,
      tt.symbol,
      tt.venue,
      tt.migrated_at,
      ts.snapshot_at,
      ts.price_usd::float AS price_usd,
      ts.liquidity_usd::float AS liquidity_usd,
      ts.volume_1h_usd::float AS volume_1h_usd,
      ts.volume_5m_usd::float AS volume_5m_usd
    FROM token_snapshots ts
    JOIN tracked_tokens tt ON ts.mint_address = tt.mint_address
    WHERE tt.status = 'tracking'
      AND tt.metadata->>'bootstrap' IS NULL
      AND tt.migrated_at <= NOW() - INTERVAL '15 minutes'
    ORDER BY ts.mint_address, ts.snapshot_at ASC
  `);

  if (res.rows.length === 0) return;

  // Group snapshots by mint
  const byMint = new Map<string, SnapshotRow[]>();
  for (const row of res.rows) {
    const arr = byMint.get(row.mint_address);
    if (arr) arr.push(row);
    else byMint.set(row.mint_address, [row]);
  }

  const now = Date.now();
  let scanned = 0;
  let signalsTriggered = 0;

  for (const [mint, rows] of byMint.entries()) {
    if (rows.length < 15) continue;
    const until = cooldownUntil.get(mint) || 0;
    if (now < until) continue;

    // One trade per token per EXP-002
    if (await hasPositionForMint(mint, "exp-002-protocol-6h")) {
      cooldownUntil.set(mint, now + 6 * 60 * 60 * 1000);
      continue;
    }

    scanned++;
    const { bars, peakPrice } = buildClosed5mBars(rows, now);
    // Require >= 16 closed 5m bars so RSI(14) uses full 14-period lookback (not 5-bar whipsaws)
    if (bars.length < 16 || peakPrice <= 0) continue;

    const latest = bars[bars.length - 1];
    const prevBar = bars[bars.length - 2];
    if (latest.liquidity < config.minLiquidityUsd) continue;
    if (latest.volume5m < 500) continue; // skip dead dust pools

    // Condition 1 & 2: Drawdown 40% to 70% below highest post-migration price
    const drawdownPct = ((peakPrice - latest.close) / peakPrice) * 100;
    if (drawdownPct < 40 || drawdownPct > 70) continue;

    // Condition 3: Volume stabilising (last closed 5m bar <= 50% of max 5m volume since migration)
    const maxVol5m = Math.max(...bars.map((b) => b.volume5m));
    if (maxVol5m > 0 && latest.volume5m > maxVol5m * 0.5) continue;

    // Condition 4: Momentum recovery — RSI(14) crosses from <= 35 to > 35 on a rising close
    const closes = bars.map((b) => b.close);
    const rsi = computeRsi(closes, 14);
    const prevRsi = rsi[rsi.length - 2];
    const currRsi = rsi[rsi.length - 1];
    const rsiRecovery = currRsi > 35 && prevRsi <= 35 && latest.close > prevBar.close;

    if (!rsiRecovery) continue;

    // Setup triggered! Now run full live Gatekeeper verification + Ranking
    console.log(
      `[bot-2] EXP-002 candidate detected: ${mint.slice(0, 8)}... | DD: -${drawdownPct.toFixed(1)}% | RSI: ${prevRsi.toFixed(1)} -> ${currRsi.toFixed(1)}`
    );

    const resolved = await resolveToken(mint);
    if (!resolved) {
      cooldownUntil.set(mint, now + 10 * 60 * 1000);
      continue;
    }

    const audit = await auditToken(resolved, { requireHoneypotVerified: true });
    const gkFlags = extractGatekeeperFlags(audit);
    void recordGatekeeperAudit({
      mintAddress: resolved.mint,
      poolAddress: resolved.poolAddress,
      source: "exp-002",
      passed: audit.passed,
      priceUsd: resolved.priceUsd,
      liquidityUsd: resolved.liquidityUsd,
      failureFlags: gkFlags.failureFlags,
      warningFlags: gkFlags.warningFlags,
      latencyMs: audit.latencyMs,
    });
    if (!audit.passed) {
      console.log(
        `[bot-2] Rejected ${resolved.symbol} (${mint.slice(0, 8)}...): ${audit.failures.join("; ")}`
      );
      cooldownUntil.set(mint, now + 15 * 60 * 1000);
      continue;
    }

    const rankScore = scoreCandidate({
      liquidityUsd: resolved.liquidityUsd,
      drawdownPct,
      top10Pct: audit.top10ExclVaultPct,
      rugCheckOk: audit.rugCheck.status === "ok",
      volume1hUsd: resolved.volume1hUsd,
    });

    if (rankScore < 50) {
      console.log(`[bot-2] Low rank score (${rankScore}/100) for ${resolved.symbol}; skipping.`);
      cooldownUntil.set(mint, now + 15 * 60 * 1000);
      continue;
    }

    // Predictive Shield pre-entry filter on EXP-002: gates BOTH arms upstream so A/B stays matched
    // while blocking high-rug/spoof tokens (set EXP002_SHIELD_OBSERVE_ONLY=true to revert to observe-only).
    const copycatCount = await getRecentSymbolCollisionCount(resolved.symbol, resolved.mint);
    const history = await loadHistoryShieldFeatures(mint);
    const shieldFeatures = buildShieldFeaturesFromToken(resolved, audit, copycatCount, history);
    const shield = scoreWithShield(shieldFeatures, {
      maxRugProb: 0.65,
      emergencyDumpProb: 0.85,
    });
    void recordShieldPrediction({
      mintAddress: resolved.mint,
      context: "pre_entry",
      score: shield,
      features: shieldFeatures,
    });
    if (shield.blockEntry && process.env.EXP002_SHIELD_OBSERVE_ONLY !== "true") {
      console.log(
        `[bot-2] Shield blocked ${resolved.symbol} (pRug=${(shield.pRug * 100).toFixed(1)}%): ${shield.reasons.join(", ")}`
      );
      cooldownUntil.set(mint, now + 15 * 60 * 1000);
      continue;
    }

    signalsTriggered++;
    const rationale = `EXP-002 Pullback (-${drawdownPct.toFixed(1)}%) + RSI Recovery (${prevRsi.toFixed(1)}→${currRsi.toFixed(1)}) | Rank ${rankScore}/100 | Liq $${Math.round(resolved.liquidityUsd).toLocaleString("en-US")}`;

    await pushToExecQueue({
      mint: resolved.mint,
      poolAddress: resolved.poolAddress,
      symbol: resolved.symbol,
      venue: resolved.venue,
      strategy: "exp-002",
      solAmount: config.defaultAutoTradeSol,
      priceUsd: resolved.priceUsd,
      liquidityUsd: resolved.liquidityUsd,
      score: rankScore,
      rationale,
      enqueuedAt: new Date().toISOString(),
    });

    await publishAlert(
      `🎯 *BOT 2 SIGNAL (EXP-002)* — *${resolved.symbol}* (\`${resolved.mint.slice(0, 8)}...\`)\n` +
        `• *Rank Score:* ${rankScore}/100\n` +
        `• *Setup:* -${drawdownPct.toFixed(1)}% Pullback | RSI ${prevRsi.toFixed(1)} → ${currRsi.toFixed(1)}\n` +
        `• *Liquidity:* $${Math.round(resolved.liquidityUsd).toLocaleString("en-US")} | *Price:* $${resolved.priceUsd.toPrecision(4)}\n` +
        `• _Routed to Bot 3 (` +
        config.executionMode.toUpperCase() +
        ` mode)_`
    );

    console.log(`[bot-2] ✅ Enqueued to queue:exec -> ${resolved.symbol} (${rationale})`);
    cooldownUntil.set(mint, now + 6 * 60 * 60 * 1000);
  }

  console.log(
    `[bot-2] Scan complete: evaluated ${scanned} mature migrations, emitted ${signalsTriggered} qualified signal(s).`
  );
}

async function runPriorityQueueLoop(stopSignal: { stopped: boolean }): Promise<void> {
  const blockingRedis = new Redis(config.redisUrl);
  blockingRedis.on("error", (err) => console.warn("[bot-2:redis]", err.message));

  while (!stopSignal.stopped) {
    try {
      const item = await blockingRedis.brpop("queue:vet:priority", 5);
      if (!item) continue;
      const job = JSON.parse(item[1]) as { mint?: string; gatekeeperPassed?: boolean };
      console.log(
        `[bot-2] Processed manual priority vet event: mint=${job.mint?.slice(0, 8)}... passed=${job.gatekeeperPassed}`
      );
    } catch (err) {
      if (!stopSignal.stopped) {
        console.warn("[bot-2] Priority queue error:", (err as Error).message);
        await new Promise((r) => setTimeout(r, 2000));
      }
    }
  }
  await blockingRedis.quit();
}

async function runScannerLoop(stopSignal: { stopped: boolean }): Promise<void> {
  while (!stopSignal.stopped) {
    void redis.set("hb:bot2:vet", new Date().toISOString(), "EX", 180).catch(() => {});
    try {
      if (config.exp002Enabled) {
        await scanExp002Candidates();
      }
      await scanExp001Confluence();
      await scanExp003Breakouts();
      await scanExp004CompressionBreakouts();
    } catch (err) {
      console.error("[bot-2] Strategy scanner error:", (err as Error).message);
    }
    await new Promise((r) => setTimeout(r, config.vetScanMs));
  }
}

async function main(): Promise<void> {
  console.log(
    `[bot-2] Starting Vetting & Conservative Strategy Worker (scan=${config.vetScanMs / 1000}s, minLiq=$${config.minLiquidityUsd}, exp002=${config.exp002Enabled})...`
  );
  await ensureSchema();
  const stopSignal = { stopped: false };

  const shutdown = async () => {
    console.log("[bot-2] Shutting down...");
    stopSignal.stopped = true;
    await closeConnections();
    process.exit(0);
  };
  process.once("SIGINT", shutdown);
  process.once("SIGTERM", shutdown);

  await Promise.all([runPriorityQueueLoop(stopSignal), runScannerLoop(stopSignal)]);
}

main().catch((err) => {
  console.error("[bot-2] Fatal error:", err);
  process.exit(1);
});
