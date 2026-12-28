import { dbPool } from "./db.js";
import { scanWalletForNewBuys } from "./wallet.js";
import { vetAndEnqueueSignal } from "./strategy_common.js";

export interface Bar15m {
  bucketMs: number;
  open: number;
  close: number;
  liquidity: number;
  volume15m: number;
  buys15m: number;
}

export interface Exp003Signal {
  triggered: boolean;
  volMultiple: number;
  buyerMultiple: number;
  reason: string;
}

export const EXP003_MIN_VOLUME_15M_USD = 2_500;
export const EXP003_MIN_BUYS_15M = 10;
export const EXP004_MIN_VOLUME_15M_USD = 2_000;
export const EXP004_MIN_BUYS_15M = 8;

/**
 * Pure closed-bar evaluator for EXP-003 (Volume & Unique-Buyer Breakout):
 *  1. Quiet precondition: trailing 4h mean 15m vol < trailing 7d median 15m vol
 *  2. Volume surge: latest closed 15m bar volume >= 4x trailing 4h mean AND >= $2,500
 *  3. Buyer surge: latest closed 15m bar buys >= 3x trailing 4h mean AND >= 10 buys
 *  4. Direction: bar closes > open
 */
export function evaluateExp003Breakout(bars: Bar15m[]): Exp003Signal {
  // Need at least 16 prior 15m bars (4h) + 1 current closed bar = 17 bars
  if (bars.length < 17) {
    return { triggered: false, volMultiple: 0, buyerMultiple: 0, reason: "Insufficient 15m history" };
  }

  const latest = bars[bars.length - 1];
  const prior = bars.slice(0, -1);
  const trailing4h = prior.slice(-16);

  const meanVol4h = trailing4h.reduce((s, b) => s + b.volume15m, 0) / trailing4h.length;
  const meanBuys4h = trailing4h.reduce((s, b) => s + b.buys15m, 0) / trailing4h.length;

  const sorted7dVol = prior
    .slice(-672) // up to 7d of 15m bars
    .map((b) => b.volume15m)
    .sort((a, b) => a - b);
  const median7dVol = sorted7dVol[Math.floor(sorted7dVol.length / 2)] ?? 0;

  if (meanVol4h <= 0 || meanBuys4h <= 0) {
    return { triggered: false, volMultiple: 0, buyerMultiple: 0, reason: "Zero trailing activity" };
  }

  // Quiet precondition (strict EXP-003: 4h mean below 7d median)
  if (sorted7dVol.length >= 20 && meanVol4h >= median7dVol) {
    return {
      triggered: false,
      volMultiple: latest.volume15m / meanVol4h,
      buyerMultiple: latest.buys15m / meanBuys4h,
      reason: "Not in quiet precondition",
    };
  }

  const volMultiple = latest.volume15m / meanVol4h;
  const buyerMultiple = latest.buys15m / meanBuys4h;
  const greenClose = latest.close > latest.open;

  if (latest.volume15m < EXP003_MIN_VOLUME_15M_USD || latest.buys15m < EXP003_MIN_BUYS_15M) {
    return {
      triggered: false,
      volMultiple: Number(volMultiple.toFixed(2)),
      buyerMultiple: Number(buyerMultiple.toFixed(2)),
      reason: `Below absolute activity floor (vol=$${Math.round(latest.volume15m)} < $${EXP003_MIN_VOLUME_15M_USD} or buys=${latest.buys15m} < ${EXP003_MIN_BUYS_15M})`,
    };
  }

  if (volMultiple >= 4.0 && buyerMultiple >= 3.0 && greenClose) {
    return {
      triggered: true,
      volMultiple: Number(volMultiple.toFixed(2)),
      buyerMultiple: Number(buyerMultiple.toFixed(2)),
      reason: `EXP-003 Breakout: vol=${volMultiple.toFixed(1)}x 4h mean, buyers=${buyerMultiple.toFixed(1)}x 4h mean, green close`,
    };
  }

  return {
    triggered: false,
    volMultiple: Number(volMultiple.toFixed(2)),
    buyerMultiple: Number(buyerMultiple.toFixed(2)),
    reason: "Breakout thresholds not met",
  };
}

export interface CompressionBreakoutSignal {
  triggered: boolean;
  compressionRangePct: number;
  compressionRatio: number;
  volMultiple: number;
  buyerMultiple: number;
  breakoutLevel: number;
  invalidationLevel: number;
  reason: string;
}

/**
 * Pure closed-bar evaluator for EXP-004 (Volatility Compression + Volume/Buyer Breakout):
 *  1. Trailing 4h (16x 15m bars) is tightly compressed in price range (<= 12% range, or <= 55% of baseline bar range & <= 20%)
 *  2. Quiet volume precondition when >= 20 prior bars exist (4h mean < trailing baseline median)
 *  3. Latest closed 15m bar breaks out above the 4h compression high with >= 3.0x volume and >= 2.5x unique buyers
 *  4. Exposes explicit breakout & invalidation (compression low) levels for chart & risk inspection
 */
export function evaluateCompressionBreakout(bars: Bar15m[]): CompressionBreakoutSignal {
  if (bars.length < 17) {
    return {
      triggered: false,
      compressionRangePct: 0,
      compressionRatio: 1,
      volMultiple: 0,
      buyerMultiple: 0,
      breakoutLevel: 0,
      invalidationLevel: 0,
      reason: "Insufficient 15m history",
    };
  }

  const latest = bars[bars.length - 1];
  const prior = bars.slice(0, -1);
  const trailing4h = prior.slice(-16);

  const compHigh = Math.max(...trailing4h.map((b) => Math.max(b.open, b.close)));
  const compLow = Math.min(...trailing4h.map((b) => Math.min(b.open, b.close)));
  const compRangePct = compLow > 0 ? ((compHigh - compLow) / compLow) * 100 : 999;

  const meanVol4h = trailing4h.reduce((s, b) => s + b.volume15m, 0) / trailing4h.length;
  const meanBuys4h = trailing4h.reduce((s, b) => s + b.buys15m, 0) / trailing4h.length;

  const meanBodyPct = (arr: Bar15m[]) =>
    arr.reduce((s, b) => s + (b.open > 0 ? Math.abs(b.close - b.open) / b.open : 0), 0) /
    Math.max(1, arr.length);

  const body4h = meanBodyPct(trailing4h);
  const earlierBaseline = prior.length >= 32 ? prior.slice(-96, -16) : prior;
  const bodyBase = meanBodyPct(earlierBaseline);
  const compressionRatio = bodyBase > 0 ? body4h / bodyBase : 1;

  if (meanVol4h <= 0 || meanBuys4h <= 0 || compHigh <= 0 || compLow <= 0) {
    return {
      triggered: false,
      compressionRangePct: Number(compRangePct.toFixed(2)),
      compressionRatio: Number(compressionRatio.toFixed(2)),
      volMultiple: 0,
      buyerMultiple: 0,
      breakoutLevel: compHigh,
      invalidationLevel: compLow,
      reason: "Zero trailing activity",
    };
  }

  const volMultiple = latest.volume15m / meanVol4h;
  const buyerMultiple = latest.buys15m / meanBuys4h;

  const isTightBand = compRangePct <= 12.0;
  const isRelativeSqueeze = prior.length >= 32 && compressionRatio <= 0.55 && compRangePct <= 20.0;
  if (!isTightBand && !isRelativeSqueeze) {
    return {
      triggered: false,
      compressionRangePct: Number(compRangePct.toFixed(2)),
      compressionRatio: Number(compressionRatio.toFixed(2)),
      volMultiple: Number(volMultiple.toFixed(2)),
      buyerMultiple: Number(buyerMultiple.toFixed(2)),
      breakoutLevel: compHigh,
      invalidationLevel: compLow,
      reason: "Price range not compressed",
    };
  }

  const sortedBaselineVol = prior
    .slice(-672)
    .map((b) => b.volume15m)
    .sort((a, b) => a - b);
  const medianBaselineVol = sortedBaselineVol[Math.floor(sortedBaselineVol.length / 2)] ?? 0;
  if (sortedBaselineVol.length >= 20 && meanVol4h >= medianBaselineVol) {
    return {
      triggered: false,
      compressionRangePct: Number(compRangePct.toFixed(2)),
      compressionRatio: Number(compressionRatio.toFixed(2)),
      volMultiple: Number(volMultiple.toFixed(2)),
      buyerMultiple: Number(buyerMultiple.toFixed(2)),
      breakoutLevel: compHigh,
      invalidationLevel: compLow,
      reason: "Not in quiet volume precondition",
    };
  }

  const brokeHigh = latest.close > compHigh && latest.close > latest.open;
  if (
    brokeHigh &&
    volMultiple >= 3.0 &&
    buyerMultiple >= 2.5 &&
    latest.volume15m >= EXP004_MIN_VOLUME_15M_USD &&
    latest.buys15m >= EXP004_MIN_BUYS_15M
  ) {
    return {
      triggered: true,
      compressionRangePct: Number(compRangePct.toFixed(2)),
      compressionRatio: Number(compressionRatio.toFixed(2)),
      volMultiple: Number(volMultiple.toFixed(2)),
      buyerMultiple: Number(buyerMultiple.toFixed(2)),
      breakoutLevel: compHigh,
      invalidationLevel: compLow,
      reason: `EXP-004 Compression Breakout: range=${compRangePct.toFixed(1)}%, ratio=${compressionRatio.toFixed(2)}x, vol=${volMultiple.toFixed(1)}x, buyers=${buyerMultiple.toFixed(1)}x`,
    };
  }

  return {
    triggered: false,
    compressionRangePct: Number(compRangePct.toFixed(2)),
    compressionRatio: Number(compressionRatio.toFixed(2)),
    volMultiple: Number(volMultiple.toFixed(2)),
    buyerMultiple: Number(buyerMultiple.toFixed(2)),
    breakoutLevel: compHigh,
    invalidationLevel: compLow,
    reason: "Compression breakout thresholds not met",
  };
}

/**
 * Pure rolling-window evaluator for EXP-001 (Smart Money Confluence):
 * Triggers when >= minWallets distinct smart-money wallets buy the same mint within windowMs.
 */
export function evaluateExp001Confluence(
  events: Array<{ wallet: string; mint: string; timestampMs: number }>,
  nowMs = Date.now(),
  minWallets = 3,
  windowMs = 10 * 60 * 1000
): Array<{ mint: string; wallets: string[]; count: number }> {
  const byMint = new Map<string, Set<string>>();
  for (const ev of events) {
    if (nowMs - ev.timestampMs > windowMs) continue;
    const set = byMint.get(ev.mint) ?? new Set<string>();
    set.add(ev.wallet);
    byMint.set(ev.mint, set);
  }
  const hits: Array<{ mint: string; wallets: string[]; count: number }> = [];
  for (const [mint, set] of byMint.entries()) {
    if (set.size >= minWallets) {
      hits.push({ mint, wallets: Array.from(set), count: set.size });
    }
  }
  return hits;
}

// In-memory rolling smart-money buy buffer for EXP-001
const smartMoneyBuffer: Array<{ wallet: string; mint: string; timestampMs: number }> = [];
const exp001Cooldown = new Map<string, number>();
const exp003Cooldown = new Map<string, number>();
const exp004Cooldown = new Map<string, number>();

/**
 * Scans curated smart-money wallets (`exp001_wallet_cursors`, seeded once from `watched_wallets`
 * if empty) using its own isolated cursor so copy-trade `watched_wallets.last_signature` is never touched.
 */
export async function scanExp001Confluence(minLiquidityUsd = 50_000): Promise<number> {
  // Seed isolated EXP-001 cursor table from watched_wallets only if empty
  await dbPool.query(`
    INSERT INTO exp001_wallet_cursors (wallet_address, source)
    SELECT DISTINCT wallet_address, 'watched_seed'
    FROM watched_wallets
    ON CONFLICT (wallet_address) DO NOTHING
  `);

  const res = await dbPool.query<{ wallet_address: string; last_signature: string | null }>(`
    SELECT wallet_address, last_signature
    FROM exp001_wallet_cursors
    ORDER BY avg_6h_return DESC NULLS LAST, updated_at ASC
    LIMIT 30
  `);
  if (res.rows.length < 3) return 0;

  const now = Date.now();
  for (const row of res.rows) {
    try {
      const scan = await scanWalletForNewBuys(row.wallet_address, row.last_signature);
      for (const buy of scan.buys) {
        smartMoneyBuffer.push({
          wallet: row.wallet_address,
          mint: buy.mint,
          timestampMs: buy.blockTime ? buy.blockTime * 1000 : now,
        });
      }
      if (scan.latestSignature && scan.latestSignature !== row.last_signature) {
        await dbPool.query(
          `UPDATE exp001_wallet_cursors SET last_signature = $2, updated_at = NOW() WHERE wallet_address = $1`,
          [row.wallet_address, scan.latestSignature]
        );
      }
    } catch {
      // Non-fatal RPC timeout on individual wallet
    }
  }

  // Prune entries older than 15 minutes
  while (smartMoneyBuffer.length > 0 && now - smartMoneyBuffer[0].timestampMs > 15 * 60 * 1000) {
    smartMoneyBuffer.shift();
  }

  const hits = evaluateExp001Confluence(smartMoneyBuffer, now, 3, 10 * 60 * 1000);
  let emitted = 0;
  for (const hit of hits) {
    if ((exp001Cooldown.get(hit.mint) ?? 0) > now) continue;
    const out = await vetAndEnqueueSignal({
      mint: hit.mint,
      strategy: "exp-001",
      score: Math.min(100, 65 + hit.count * 10),
      rationale: `EXP-001 Smart Money Confluence (${hit.count} distinct wallets in 10m)`,
      minLiquidityUsd,
      maxRugProb: 0.65,
    });
    exp001Cooldown.set(hit.mint, now + 6 * 60 * 60 * 1000);
    if (out.enqueued) emitted++;
  }
  return emitted;
}

/**
 * Fetches closed 15m bars for mature liquid tokens (>= 4h old) shared by EXP-003 and EXP-004.
 */
async function fetchClosed15mBarsByMint(minLiquidityUsd: number): Promise<Map<string, Bar15m[]>> {
  const res = await dbPool.query<{
    mint_address: string;
    bucket: Date;
    open_p: number;
    close_p: number;
    liq: number;
    vol_15m: number;
    buys_15m: number;
  }>(
    `
    WITH eligible_mints AS (
      SELECT DISTINCT ON (ts.mint_address) ts.mint_address
      FROM tracked_tokens tt
      JOIN token_snapshots ts ON ts.mint_address = tt.mint_address
      WHERE tt.status = 'tracking'
        AND tt.migrated_at <= NOW() - INTERVAL '4 hours'
        AND ts.snapshot_at >= NOW() - INTERVAL '15 minutes'
      ORDER BY ts.mint_address, ts.snapshot_at DESC
    ),
    liquid_mints AS (
      SELECT DISTINCT ON (ts.mint_address) ts.mint_address
      FROM eligible_mints em
      JOIN token_snapshots ts ON ts.mint_address = em.mint_address
      WHERE ts.snapshot_at >= NOW() - INTERVAL '15 minutes'
        AND ts.liquidity_usd >= $1
      ORDER BY ts.mint_address, ts.snapshot_at DESC
    ),
    binned AS (
      SELECT
        ts.mint_address,
        date_bin('15 minutes', ts.snapshot_at, '2020-01-01'::timestamptz) AS bucket,
        ts.snapshot_at,
        ts.price_usd::float AS price_usd,
        ts.liquidity_usd::float AS liquidity_usd,
        COALESCE(ts.volume_5m_usd, ts.volume_1h_usd / 12.0)::float AS vol5m,
        COALESCE(ts.buys_5m, 0)::float AS buys5m
      FROM token_snapshots ts
      JOIN liquid_mints lm ON lm.mint_address = ts.mint_address
      WHERE ts.snapshot_at >= NOW() - INTERVAL '7 days'
        AND ts.snapshot_at < date_bin('15 minutes', NOW(), '2020-01-01'::timestamptz)
        AND ts.price_usd > 0
    ),
    first_in AS (
      SELECT DISTINCT ON (mint_address, bucket) mint_address, bucket, price_usd AS open_p
      FROM binned ORDER BY mint_address, bucket, snapshot_at ASC
    ),
    last_in AS (
      SELECT DISTINCT ON (mint_address, bucket) mint_address, bucket, price_usd AS close_p, liquidity_usd AS liq
      FROM binned ORDER BY mint_address, bucket, snapshot_at DESC
    ),
    agg AS (
      SELECT
        mint_address,
        bucket,
        SUM(vol5m) / GREATEST(1, COUNT(*) / 3.0) AS vol_15m,
        SUM(buys5m) / GREATEST(1, COUNT(*) / 3.0) AS buys_15m
      FROM binned
      GROUP BY mint_address, bucket
    )
    SELECT a.mint_address, a.bucket, f.open_p, l.close_p, l.liq, a.vol_15m, a.buys_15m
    FROM agg a
    JOIN first_in f ON a.mint_address = f.mint_address AND a.bucket = f.bucket
    JOIN last_in l ON a.mint_address = l.mint_address AND a.bucket = l.bucket
    ORDER BY a.mint_address, a.bucket ASC
    `,
    [minLiquidityUsd]
  );

  const byMint = new Map<string, Bar15m[]>();
  for (const r of res.rows) {
    const arr = byMint.get(r.mint_address) ?? [];
    arr.push({
      bucketMs: new Date(r.bucket).getTime(),
      open: Number(r.open_p),
      close: Number(r.close_p),
      liquidity: Number(r.liq),
      volume15m: Number(r.vol_15m || 0),
      buys15m: Number(r.buys_15m || 0),
    });
    byMint.set(r.mint_address, arr);
  }
  return byMint;
}

/**
 * Scans mature tokens (>= 4.5h of closed 15m bars, >= $50k liq) for EXP-003 Volume + Buyer Breakouts.
 */
export async function scanExp003Breakouts(minLiquidityUsd = 50_000): Promise<number> {
  const byMint = await fetchClosed15mBarsByMint(minLiquidityUsd);
  if (byMint.size === 0) return 0;

  const now = Date.now();
  let emitted = 0;
  for (const [mint, bars] of byMint.entries()) {
    if ((exp003Cooldown.get(mint) ?? 0) > now) continue;
    const latest = bars[bars.length - 1];
    if (!latest || latest.liquidity < minLiquidityUsd) continue;

    const sig = evaluateExp003Breakout(bars);
    if (!sig.triggered) continue;

    const score = Math.min(100, Math.round(60 + sig.volMultiple * 4 + sig.buyerMultiple * 4));
    const out = await vetAndEnqueueSignal({
      mint,
      strategy: "exp-003",
      score,
      rationale: sig.reason,
      minLiquidityUsd,
      maxRugProb: 0.65,
      enforceTop10Cap: true,
      preventCrossStrategyChasingHours: 24,
    });
    exp003Cooldown.set(mint, now + 24 * 60 * 60 * 1000);
    if (out.enqueued) emitted++;
  }
  return emitted;
}

/**
 * Scans mature tokens (>= 4.5h of closed 15m bars, >= $35k liq) for EXP-004 Volatility Compression Breakouts.
 */
export async function scanExp004CompressionBreakouts(minLiquidityUsd = 35_000): Promise<number> {
  const byMint = await fetchClosed15mBarsByMint(minLiquidityUsd);
  if (byMint.size === 0) return 0;

  const now = Date.now();
  let emitted = 0;
  for (const [mint, bars] of byMint.entries()) {
    if ((exp004Cooldown.get(mint) ?? 0) > now) continue;
    const latest = bars[bars.length - 1];
    if (!latest || latest.liquidity < minLiquidityUsd) continue;

    const sig = evaluateCompressionBreakout(bars);
    if (!sig.triggered) continue;

    const score = Math.min(100, Math.round(65 + sig.volMultiple * 4 + sig.buyerMultiple * 4));
    const out = await vetAndEnqueueSignal({
      mint,
      strategy: "exp-004",
      score,
      rationale: sig.reason,
      minLiquidityUsd,
      maxRugProb: 0.65,
      minWinner2xProb: 0.11,
      enforceTop10Cap: true,
      preventCrossStrategyChasingHours: 24,
    });
    exp004Cooldown.set(mint, now + 24 * 60 * 60 * 1000);
    if (out.enqueued) emitted++;
  }
  return emitted;
}
