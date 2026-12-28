import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import pg from "pg";
import { Redis } from "ioredis";
import { config } from "./config.js";
import type { ResolvedToken } from "./parser.js";
import type { LiveMarketTick, OpenPositionState } from "./exit_analyzer.js";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const SCHEMA_SQL_PATH = path.resolve(__dirname, "../../../infra/schema.sql");

const { Pool } = pg;

export const dbPool = new Pool({
  connectionString: config.databaseUrl,
  max: 10,
  idleTimeoutMillis: 30_000,
  connectionTimeoutMillis: 5_000,
});

export const redis = new Redis(config.redisUrl, {
  lazyConnect: true,
  maxRetriesPerRequest: 2,
});

redis.on("error", (err) => {
  console.warn("[redis] connection warning:", err.message);
});

/**
 * Idempotently applies infra/schema.sql under a Postgres advisory lock so fresh
 * or upgraded deployments (e.g. Coolify without bind-mounted init.sql) always have all tables.
 */
export async function ensureSchema(): Promise<void> {
  if (!fs.existsSync(SCHEMA_SQL_PATH)) {
    console.warn(`[db] Schema file not found at ${SCHEMA_SQL_PATH}; skipping auto-migration.`);
    return;
  }
  const ddl = fs.readFileSync(SCHEMA_SQL_PATH, "utf8");
  const client = await dbPool.connect();
  try {
    await client.query("SELECT pg_advisory_lock(73014)");
    try {
      await client.query(ddl);
    } finally {
      await client.query("SELECT pg_advisory_unlock(73014)").catch(() => {});
    }
  } finally {
    client.release();
  }
}

export interface DbTokenHistory {
  isTracked: boolean;
  status: string | null;
  migratedAt: Date | null;
  snapshotCount: number;
  firstPriceUsd: number | null;
  maxPriceUsd: number | null;
  lastPriceUsd: number | null;
  drawdownFromPeakPct: number | null;
  everPassedGatekeeper: boolean;
}

export interface SystemStatus {
  totalSnapshots: number;
  intervalsRecorded: number;
  latestSnapshotAt: Date | null;
  totalTrackedTokens: number;
  realMigrations: number;
  activelyTracking: number;
  gatekeeperQualifiedTokens: number;
}

export async function recordManualSocialEvent(
  chatId: string,
  externalId: string,
  textContent: string,
  rawPayload: Record<string, unknown>
): Promise<void> {
  const sql = `
    INSERT INTO raw_social_events (
      source, channel_or_sub, external_id, event_timestamp, raw_payload, text_content, author_id
    )
    VALUES ('telegram_manual', $1, $2, NOW(), $3::jsonb, $4, $1)
    ON CONFLICT (source, external_id) DO NOTHING;
  `;
  await dbPool.query(sql, [chatId, externalId, JSON.stringify(rawPayload), textContent]);
}

export async function trackTokenInRecorder(token: ResolvedToken): Promise<boolean> {
  const now = new Date();
  const stopAt = new Date(now.getTime() + 6 * 60 * 60 * 1000); // 6h observation window
  const sql = `
    INSERT INTO tracked_tokens (
      mint_address, pool_address, venue, symbol, name,
      migrated_at, stop_tracking_at, status, initial_liquidity_usd, metadata
    )
    VALUES ($1, $2, $3, $4, $5, $6, $7, 'tracking', $8, $9::jsonb)
    ON CONFLICT (mint_address) DO NOTHING
    RETURNING mint_address;
  `;
  const res = await dbPool.query(sql, [
    token.mint,
    token.poolAddress || token.mint,
    token.venue,
    token.symbol,
    token.name,
    token.pairCreatedAt || now,
    stopAt,
    token.liquidityUsd,
    JSON.stringify({ source: "telegram_gateway", inputAddress: token.inputAddress }),
  ]);
  return (res.rowCount || 0) > 0;
}

export async function getTokenHistoryFromDb(mint: string): Promise<DbTokenHistory> {
  const trackedRes = await dbPool.query(
    `SELECT status, migrated_at FROM tracked_tokens WHERE mint_address = $1`,
    [mint]
  );

  const snapRes = await dbPool.query(
    `
    SELECT
      count(*)::int AS snap_count,
      (array_agg(price_usd ORDER BY snapshot_at ASC))[1]::float AS first_price,
      max(price_usd)::float AS max_price,
      (array_agg(price_usd ORDER BY snapshot_at DESC))[1]::float AS last_price,
      bool_or(gatekeeper_passed) AS ever_passed_gk
    FROM token_snapshots
    WHERE mint_address = $1
    `,
    [mint]
  );

  const tracked = trackedRes.rows[0];
  const snap = snapRes.rows[0];
  const maxP = snap?.max_price ?? null;
  const lastP = snap?.last_price ?? null;
  const drawdown =
    maxP && maxP > 0 && lastP !== null ? ((maxP - lastP) / maxP) * 100 : null;

  return {
    isTracked: Boolean(tracked),
    status: tracked?.status ?? null,
    migratedAt: tracked?.migrated_at ?? null,
    snapshotCount: snap?.snap_count || 0,
    firstPriceUsd: snap?.first_price ?? null,
    maxPriceUsd: maxP,
    lastPriceUsd: lastP,
    drawdownFromPeakPct: drawdown,
    everPassedGatekeeper: Boolean(snap?.ever_passed_gk),
  };
}

let systemStatusCache: { at: number; value: SystemStatus } | null = null;
const SYSTEM_STATUS_TTL_MS = 30_000;

export async function getSystemStatus(opts: { forceFresh?: boolean } = {}): Promise<SystemStatus> {
  if (!opts.forceFresh && systemStatusCache && Date.now() - systemStatusCache.at < SYSTEM_STATUS_TTL_MS) {
    return systemStatusCache.value;
  }

  const [estRes, latestRes, tokRes, gkRes] = await Promise.all([
    // Fast catalog estimate avoids multi-second full-table scans on large token_snapshots tables
    dbPool.query<{ approx_rows: number }>(`
      SELECT COALESCE(reltuples, 0)::bigint AS approx_rows
      FROM pg_class
      WHERE oid = to_regclass('public.token_snapshots')
    `).catch(() => ({ rows: [{ approx_rows: 0 }] })),
    // Uses idx_token_snapshots_time descending index scan (instant O(log N))
    dbPool.query<{ latest_snapshot: Date | null }>(`
      SELECT snapshot_at AS latest_snapshot
      FROM token_snapshots
      ORDER BY snapshot_at DESC
      LIMIT 1
    `),
    dbPool.query<{ total_tracked: number; real_migrations: number; actively_tracking: number }>(`
      SELECT
        count(*)::int AS total_tracked,
        count(*) FILTER (WHERE metadata->>'bootstrap' IS NULL)::int AS real_migrations,
        count(*) FILTER (WHERE status = 'tracking')::int AS actively_tracking
      FROM tracked_tokens
    `),
    // Bound recent GK-qualified lookup to 7d so query stays fast as snapshots grow
    dbPool.query<{ gk_qualified: number }>(`
      SELECT count(DISTINCT mint_address)::int AS gk_qualified
      FROM token_snapshots
      WHERE gatekeeper_passed = TRUE
        AND snapshot_at >= NOW() - INTERVAL '7 days'
    `),
  ]);

  let totalSnapshots = Number(estRes.rows[0]?.approx_rows || 0);
  if (totalSnapshots <= 0) {
    const exact = await dbPool
      .query<{ cnt: number }>(`SELECT count(*)::int AS cnt FROM token_snapshots`)
      .catch(() => ({ rows: [{ cnt: 0 }] }));
    totalSnapshots = Number(exact.rows[0]?.cnt || 0);
  }
  const latestSnapshotAt = latestRes.rows[0]?.latest_snapshot || null;

  const value: SystemStatus = {
    totalSnapshots,
    intervalsRecorded: Math.max(0, Math.round(totalSnapshots / Math.max(1, Number(tokRes.rows[0]?.actively_tracking || 1)))),
    latestSnapshotAt,
    totalTrackedTokens: Number(tokRes.rows[0]?.total_tracked || 0),
    realMigrations: Number(tokRes.rows[0]?.real_migrations || 0),
    activelyTracking: Number(tokRes.rows[0]?.actively_tracking || 0),
    gatekeeperQualifiedTokens: Number(gkRes.rows[0]?.gk_qualified || 0),
  };
  systemStatusCache = { at: Date.now(), value };
  return value;
}

/**
 * Dual-queue priority enqueue: manual operator events always jump ahead
 * of automated firehose jobs via `BRPOP queue:vet:priority queue:vet:normal`.
 */
export async function pushToPriorityQueue(payload: Record<string, unknown>): Promise<void> {
  try {
    if (redis.status === "wait") {
      await redis.connect();
    }
    await redis.lpush("queue:vet:priority", JSON.stringify(payload));
  } catch (err) {
    console.warn("[redis] failed to push priority job:", (err as Error).message);
  }
}

export interface ExecJobPayload {
  action?: "BUY" | "SELL";
  mint: string;
  poolAddress: string | null;
  symbol: string;
  venue: string;
  strategy: "exp-001" | "exp-002" | "exp-003" | "snipe_migration" | "manual_tg" | (string & {});
  solAmount: number;
  priceUsd: number;
  liquidityUsd: number;
  score: number;
  rationale: string;
  enqueuedAt: string;
  positionId?: number;
  sellPct?: number;
  slippageBps?: number;
  jitoTipSol?: number;
  chatId?: string;
  sourceOrderId?: number;
}

export interface PortfolioSummary {
  openCount: number;
  closedCount: number;
  winCount: number;
  lossCount: number;
  realizedPnlSol: number;
  totalDeployedSol: number;
  dailyRealizedPnlSol: number;
}

export async function pushToExecQueue(job: ExecJobPayload): Promise<void> {
  try {
    if (redis.status === "wait") await redis.connect();
    await redis.lpush("queue:exec", JSON.stringify(job));
  } catch (err) {
    console.warn("[redis] failed to push exec job:", (err as Error).message);
  }
}

export async function publishAlert(message: string): Promise<void> {
  try {
    if (redis.status === "wait") await redis.connect();
    await redis.publish("trading_os:alerts", JSON.stringify({ message, ts: Date.now() }));
  } catch (err) {
    console.warn("[redis] failed to publish alert:", (err as Error).message);
  }
}

const rateLimitAlertAt = new Map<string, number>();

export function shouldEmitRateLimitAlert(
  source: string,
  nowMs = Date.now(),
  cooldownMs = 5 * 60_000,
  tracker: Map<string, number> = rateLimitAlertAt
): boolean {
  const last = tracker.get(source);
  if (last !== undefined && nowMs - last < cooldownMs) return false;
  tracker.set(source, nowMs);
  return true;
}

/**
 * Forwards upstream HTTP 429 rate-limit bursts to Telegram with per-source throttling
 * so silent API throttling never stalls exits or Gatekeeper checks unnoticed.
 */
export async function publishRateLimitAlert(
  source: string,
  detail: string,
  cooldownMs = 5 * 60_000
): Promise<void> {
  if (!shouldEmitRateLimitAlert(source, Date.now(), cooldownMs)) return;
  console.warn(`[rate-limit] ${source}: ${detail}`);
  await publishAlert(`⚠️ *UPSTREAM RATE LIMIT (${source.toUpperCase()})*\n• ${detail}`);
}

export async function hasPositionForMint(mint: string, strategy?: string): Promise<boolean> {
  if (strategy) {
    const res = await dbPool.query(
      `SELECT 1 FROM positions WHERE mint_address = $1 AND strategy = $2 LIMIT 1`,
      [mint, strategy]
    );
    return (res.rowCount || 0) > 0;
  }
  const res = await dbPool.query(
    `SELECT 1 FROM positions WHERE mint_address = $1 LIMIT 1`,
    [mint]
  );
  return (res.rowCount || 0) > 0;
}

export async function hasRecentPositionForMint(mint: string, withinHours = 24): Promise<boolean> {
  const res = await dbPool.query(
    `SELECT 1 FROM positions WHERE mint_address = $1 AND opened_at >= NOW() - ($2 * INTERVAL '1 hour') LIMIT 1`,
    [mint, withinHours]
  );
  return (res.rowCount || 0) > 0;
}

export interface TokenLaunchContext {
  bondingCurveFillSeconds: number | null;
  creatorWallet: string | null;
  creatorPriorTokens: number;
  creatorPriorRugs: number;
  creatorPriorWinners: number;
}

/**
 * Loads Pump.fun bonding-curve fill timing and deployer/creator historical track record
 * from `tracked_tokens`, `positions`, and `token_snapshots`.
 */
export async function getTokenLaunchContext(
  mint: string,
  hint?: { bondingCurveFillSeconds?: number | null; creatorWallet?: string | null }
): Promise<TokenLaunchContext> {
  let bondingCurveFillSeconds: number | null =
    hint?.bondingCurveFillSeconds !== undefined && hint.bondingCurveFillSeconds !== null
      ? Number(hint.bondingCurveFillSeconds)
      : null;
  let creatorWallet: string | null = hint?.creatorWallet ?? null;

  try {
    const tokRes = await dbPool.query<{ fill_sec: number | null; creator: string | null }>(
      `
      SELECT
        CASE WHEN (metadata->>'bonding_curve_fill_seconds') ~ '^[0-9]+(\\.[0-9]+)?$'
             THEN (metadata->>'bonding_curve_fill_seconds')::float
             ELSE NULL END AS fill_sec,
        COALESCE(metadata->>'creator_wallet', metadata->>'traderPublicKey', metadata->>'creator') AS creator
      FROM tracked_tokens
      WHERE mint_address = $1
      LIMIT 1
      `,
      [mint]
    );
    if (tokRes.rows.length > 0) {
      if (bondingCurveFillSeconds === null && tokRes.rows[0].fill_sec !== null) {
        bondingCurveFillSeconds = Number(tokRes.rows[0].fill_sec);
      }
      if (!creatorWallet && tokRes.rows[0].creator) {
        creatorWallet = tokRes.rows[0].creator;
      }
    }

    if (!creatorWallet) {
      return {
        bondingCurveFillSeconds,
        creatorWallet: null,
        creatorPriorTokens: 0,
        creatorPriorRugs: 0,
        creatorPriorWinners: 0,
      };
    }

    const repRes = await dbPool.query<{
      prior_tokens: number;
      prior_rugs: number;
      prior_winners: number;
    }>(
      `
      WITH creator_mints AS (
        SELECT mint_address
        FROM tracked_tokens
        WHERE mint_address <> $1
          AND COALESCE(metadata->>'creator_wallet', metadata->>'traderPublicKey', metadata->>'creator') = $2
      ),
      snap_outcome AS (
        SELECT
          cm.mint_address,
          MAX(ts.liquidity_usd::float) AS max_liq,
          MIN(ts.liquidity_usd::float) AS min_liq
        FROM creator_mints cm
        LEFT JOIN token_snapshots ts ON ts.mint_address = cm.mint_address
        GROUP BY cm.mint_address
      ),
      pos_outcome AS (
        SELECT
          cm.mint_address,
          BOOL_OR(p.exit_reason = 'LIQ_DRAIN_EXIT' OR p.net_pnl_pct <= -50) AS pos_rug,
          BOOL_OR(p.net_pnl_pct >= 20) AS pos_win
        FROM creator_mints cm
        LEFT JOIN positions p ON p.mint_address = cm.mint_address AND p.status = 'closed'
        GROUP BY cm.mint_address
      )
      SELECT
        COUNT(*)::int AS prior_tokens,
        COUNT(*) FILTER (
          WHERE COALESCE(po.pos_rug, FALSE)
             OR (so.max_liq >= 15000 AND so.min_liq < 5000)
        )::int AS prior_rugs,
        COUNT(*) FILTER (WHERE COALESCE(po.pos_win, FALSE))::int AS prior_winners
      FROM creator_mints cm
      LEFT JOIN snap_outcome so ON so.mint_address = cm.mint_address
      LEFT JOIN pos_outcome po ON po.mint_address = cm.mint_address
      `,
      [mint, creatorWallet]
    );
    const row = repRes.rows[0];
    return {
      bondingCurveFillSeconds,
      creatorWallet,
      creatorPriorTokens: Number(row?.prior_tokens ?? 0),
      creatorPriorRugs: Number(row?.prior_rugs ?? 0),
      creatorPriorWinners: Number(row?.prior_winners ?? 0),
    };
  } catch {
    return {
      bondingCurveFillSeconds,
      creatorWallet,
      creatorPriorTokens: 0,
      creatorPriorRugs: 0,
      creatorPriorWinners: 0,
    };
  }
}

const POSITION_SELECT_COLS = `
  id, mint_address, pool_address, symbol, venue, mode, strategy, status, opened_at,
  entry_sol::float, remaining_pct::float, entry_price_usd::float, entry_liquidity_usd::float,
  peak_price_usd::float, peak_liquidity_usd::float, last_price_usd::float, last_liquidity_usd::float,
  tp1_taken, tp2_taken, realized_sol::float, raw_tokens_held::text
`;

function mapPositionRow(r: Record<string, unknown>): OpenPositionState & { status: string } {
  const mintAddress = String(r.mint_address);
  return {
    id: Number(r.id),
    mintAddress,
    poolAddress: (r.pool_address as string | null) ?? null,
    symbol: (r.symbol as string) || mintAddress.slice(0, 8),
    venue: (r.venue as string) || "unknown",
    mode: (r.mode as "paper" | "live") || "paper",
    strategy: String(r.strategy),
    status: String(r.status || "open"),
    openedAt: new Date(String(r.opened_at)),
    entrySol: Number(r.entry_sol),
    remainingPct: Number(r.remaining_pct),
    entryPriceUsd: Number(r.entry_price_usd),
    entryLiquidityUsd: Number(r.entry_liquidity_usd),
    peakPriceUsd: Number(r.peak_price_usd),
    peakLiquidityUsd: Number(r.peak_liquidity_usd),
    lastPriceUsd: Number(r.last_price_usd),
    lastLiquidityUsd: Number(r.last_liquidity_usd),
    tp1Taken: Boolean(r.tp1_taken),
    tp2Taken: Boolean(r.tp2_taken),
    realizedSol: Number(r.realized_sol),
    rawTokensHeld: (r.raw_tokens_held as string | null) ?? null,
  };
}

export async function getOpenPositions(): Promise<OpenPositionState[]> {
  const res = await dbPool.query(
    `SELECT ${POSITION_SELECT_COLS} FROM positions WHERE status = 'open' ORDER BY opened_at ASC`
  );
  return res.rows.map((r) => mapPositionRow(r));
}

export async function getPositionById(
  id: number
): Promise<(OpenPositionState & { status: string }) | null> {
  const res = await dbPool.query(
    `SELECT ${POSITION_SELECT_COLS} FROM positions WHERE id = $1 LIMIT 1`,
    [id]
  );
  if (res.rows.length === 0) return null;
  return mapPositionRow(res.rows[0]);
}

export async function openPosition(params: {
  mintAddress: string;
  poolAddress: string | null;
  symbol: string;
  venue: string;
  mode: "paper" | "live";
  strategy: string;
  entrySol: number;
  entryPriceUsd: number;
  entryLiquidityUsd: number;
  rawTokensHeld?: string | null;
  reason: string;
  metrics?: Record<string, unknown>;
  cohort?: string;
}): Promise<number> {
  const res = await dbPool.query(
    `
    INSERT INTO positions (
      mint_address, pool_address, symbol, venue, mode, strategy, status,
      entry_sol, remaining_pct, entry_price_usd, entry_liquidity_usd,
      peak_price_usd, peak_liquidity_usd, last_price_usd, last_liquidity_usd,
      raw_tokens_held, cohort
    )
    VALUES ($1, $2, $3, $4, $5, $6, 'open', $7, 100.0, $8, $9, $8, $9, $8, $9, $10, $11)
    RETURNING id
    `,
    [
      params.mintAddress,
      params.poolAddress,
      params.symbol,
      params.venue,
      params.mode,
      params.strategy,
      params.entrySol,
      params.entryPriceUsd,
      params.entryLiquidityUsd,
      params.rawTokensHeld && /^\d+$/.test(params.rawTokensHeld) ? params.rawTokensHeld : null,
      params.cohort ?? config.cohort,
    ]
  );

  const posId = Number(res.rows[0].id);

  await dbPool.query(
    `
    INSERT INTO position_events (position_id, event_type, sold_pct, price_usd, liquidity_usd, sol_value, reason, metrics)
    VALUES ($1, 'OPEN', 0, $2, $3, $4, $5, $6::jsonb)
    `,
    [
      posId,
      params.entryPriceUsd,
      params.entryLiquidityUsd,
      params.entrySol,
      params.reason,
      JSON.stringify(params.metrics || {}),
    ]
  );

  return posId;
}

export async function recordPaperFill(params: {
  positionId: number | null;
  mintAddress: string;
  strategy: string;
  side: "BUY" | "SELL";
  solAmount: number;
  priceT0Usd: number;
  liquidityUsd: number;
  jupiterQuotedImpactPct: number | null;
  cpModeledImpactPct: number;
  fillOk: boolean;
  notes?: string;
}): Promise<number> {
  const res = await dbPool.query(
    `
    INSERT INTO paper_fills (
      position_id, mint_address, strategy, side, sol_amount,
      price_t0_usd, liquidity_usd, jupiter_quoted_impact_pct, cp_modeled_impact_pct,
      fill_ok, notes
    )
    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
    RETURNING id
    `,
    [
      params.positionId,
      params.mintAddress,
      params.strategy,
      params.side,
      params.solAmount,
      params.priceT0Usd,
      params.liquidityUsd,
      params.jupiterQuotedImpactPct,
      params.cpModeledImpactPct,
      params.fillOk,
      params.notes || null,
    ]
  );
  return Number(res.rows[0].id);
}

export async function updatePaperFillLatency(
  fillId: number,
  horizon: "5s" | "15s",
  priceUsd: number,
  priceT0Usd: number
): Promise<void> {
  const driftPct =
    priceT0Usd > 0 ? Number((((priceUsd - priceT0Usd) / priceT0Usd) * 100).toFixed(4)) : null;
  if (horizon === "5s") {
    await dbPool.query(
      `UPDATE paper_fills SET price_t5s_usd = $2, latency_drift_5s_pct = $3 WHERE id = $1`,
      [fillId, priceUsd, driftPct]
    );
  } else {
    await dbPool.query(
      `UPDATE paper_fills SET price_t15s_usd = $2, latency_drift_15s_pct = $3 WHERE id = $1`,
      [fillId, priceUsd, driftPct]
    );
  }
}

/**
 * Recorder snapshots for a mint after `since`, oldest first. Used to replay exit logic over a
 * window the watcher missed (laptop sleep, process stall). Rows are returned as LiveMarketTicks.
 */
export async function getSnapshotTicksSince(
  mint: string,
  since: Date
): Promise<LiveMarketTick[]> {
  const res = await dbPool.query(
    `
    SELECT snapshot_at, price_usd::float, liquidity_usd::float, volume_5m_usd::float,
           buys_5m, sells_5m
    FROM token_snapshots
    WHERE mint_address = $1 AND snapshot_at > $2
    ORDER BY snapshot_at ASC
    LIMIT 5000
    `,
    [mint, since]
  );
  return res.rows.map((r) => ({
    priceUsd: Number(r.price_usd || 0),
    liquidityUsd: Number(r.liquidity_usd || 0),
    volume5mUsd: Number(r.volume_5m_usd || 0),
    buys5m: Number(r.buys_5m || 0),
    sells5m: Number(r.sells_5m || 0),
    priceChange5mPct: 0,
    observedAt: new Date(r.snapshot_at),
    priceSource: "snapshot_replay" as const,
  }));
}

export async function updatePositionTick(
  posId: number,
  priceUsd: number,
  liquidityUsd: number,
  peakPriceUsd: number,
  peakLiquidityUsd: number
): Promise<void> {
  await dbPool.query(
    `
    UPDATE positions
    SET last_price_usd = $2,
        last_liquidity_usd = $3,
        peak_price_usd = $4,
        peak_liquidity_usd = $5
    WHERE id = $1
    `,
    [posId, priceUsd, liquidityUsd, peakPriceUsd, peakLiquidityUsd]
  );
}

export async function recordPositionExit(params: {
  posId: number;
  eventType: string;
  soldPctOfOriginal: number;
  newRemainingPct: number;
  closesPosition: boolean;
  markTp1?: boolean;
  markTp2?: boolean;
  priceUsd: number;
  liquidityUsd: number;
  peakPriceUsd: number;
  peakLiquidityUsd: number;
  solProceeds: number;
  totalRealizedSol: number;
  entrySol: number;
  reason: string;
  metrics?: Record<string, unknown>;
}): Promise<void> {
  const netPnlPct =
    params.closesPosition && params.entrySol > 0
      ? Number((((params.totalRealizedSol - params.entrySol) / params.entrySol) * 100).toFixed(2))
      : null;

  await dbPool.query(
    `
    UPDATE positions
    SET remaining_pct = $2,
        status = CASE WHEN $3 THEN 'closed' ELSE status END,
        closed_at = CASE WHEN $3 THEN NOW() ELSE closed_at END,
        tp1_taken = tp1_taken OR $4,
        tp2_taken = tp2_taken OR $5,
        last_price_usd = $6,
        last_liquidity_usd = $7,
        peak_price_usd = $8,
        peak_liquidity_usd = $9,
        realized_sol = $10,
        net_pnl_pct = COALESCE($11, net_pnl_pct),
        exit_reason = CASE WHEN $3 THEN $12 ELSE exit_reason END,
        exit_metrics = CASE WHEN $3 THEN $13::jsonb ELSE exit_metrics END
    WHERE id = $1
    `,
    [
      params.posId,
      Math.max(0, params.newRemainingPct),
      params.closesPosition,
      Boolean(params.markTp1),
      Boolean(params.markTp2),
      params.priceUsd,
      params.liquidityUsd,
      params.peakPriceUsd,
      params.peakLiquidityUsd,
      params.totalRealizedSol,
      netPnlPct,
      params.eventType,
      JSON.stringify(params.metrics || {}),
    ]
  );

  await dbPool.query(
    `
    INSERT INTO position_events (position_id, event_type, sold_pct, price_usd, liquidity_usd, sol_value, reason, metrics)
    VALUES ($1, $2, $3, $4, $5, $6, $7, $8::jsonb)
    `,
    [
      params.posId,
      params.eventType,
      params.soldPctOfOriginal,
      params.priceUsd,
      params.liquidityUsd,
      params.solProceeds,
      params.reason,
      JSON.stringify(params.metrics || {}),
    ]
  );
}

export async function getPortfolioSummary(): Promise<PortfolioSummary> {
  const res = await dbPool.query(`
    SELECT
      count(*) FILTER (WHERE status = 'open')::int AS open_count,
      count(*) FILTER (WHERE status = 'closed')::int AS closed_count,
      count(*) FILTER (WHERE status = 'closed' AND realized_sol > entry_sol)::int AS win_count,
      count(*) FILTER (WHERE status = 'closed' AND realized_sol <= entry_sol)::int AS loss_count,
      COALESCE(SUM(realized_sol - entry_sol) FILTER (WHERE status = 'closed'), 0)::float AS realized_pnl_sol,
      COALESCE(SUM(entry_sol) FILTER (WHERE status = 'open'), 0)::float AS total_deployed_sol,
      COALESCE(SUM(realized_sol - entry_sol) FILTER (WHERE status = 'closed' AND closed_at >= NOW() - INTERVAL '24 hours'), 0)::float AS daily_realized_pnl_sol
    FROM positions
  `);
  const r = res.rows[0];
  return {
    openCount: r.open_count || 0,
    closedCount: r.closed_count || 0,
    winCount: r.win_count || 0,
    lossCount: r.loss_count || 0,
    realizedPnlSol: r.realized_pnl_sol || 0,
    totalDeployedSol: r.total_deployed_sol || 0,
    dailyRealizedPnlSol: r.daily_realized_pnl_sol || 0,
  };
}

export interface PnlWindow {
  trades: number;
  wins: number;
  pnlSol: number;
}

export interface PnlBreakdown {
  mode: "paper" | "live";
  day: PnlWindow;
  week: PnlWindow;
  month: PnlWindow;
  all: PnlWindow;
  volumeSol: number;
  bestSol: number | null;
  worstSol: number | null;
  avgHoldMin: number | null;
}

/** Realized PnL windows for closed positions in one execution mode (paper and live are never mixed). */
export async function getPnlBreakdown(mode: "paper" | "live"): Promise<PnlBreakdown> {
  const res = await dbPool.query(
    `
    SELECT
      count(*) FILTER (WHERE closed_at >= NOW() - INTERVAL '24 hours')::int AS n_day,
      count(*) FILTER (WHERE closed_at >= NOW() - INTERVAL '24 hours' AND realized_sol > entry_sol)::int AS w_day,
      COALESCE(SUM(realized_sol - entry_sol) FILTER (WHERE closed_at >= NOW() - INTERVAL '24 hours'), 0)::float AS p_day,
      count(*) FILTER (WHERE closed_at >= NOW() - INTERVAL '7 days')::int AS n_week,
      count(*) FILTER (WHERE closed_at >= NOW() - INTERVAL '7 days' AND realized_sol > entry_sol)::int AS w_week,
      COALESCE(SUM(realized_sol - entry_sol) FILTER (WHERE closed_at >= NOW() - INTERVAL '7 days'), 0)::float AS p_week,
      count(*) FILTER (WHERE closed_at >= NOW() - INTERVAL '30 days')::int AS n_month,
      count(*) FILTER (WHERE closed_at >= NOW() - INTERVAL '30 days' AND realized_sol > entry_sol)::int AS w_month,
      COALESCE(SUM(realized_sol - entry_sol) FILTER (WHERE closed_at >= NOW() - INTERVAL '30 days'), 0)::float AS p_month,
      count(*)::int AS n_all,
      count(*) FILTER (WHERE realized_sol > entry_sol)::int AS w_all,
      COALESCE(SUM(realized_sol - entry_sol), 0)::float AS p_all,
      COALESCE(SUM(entry_sol), 0)::float AS volume,
      MAX(realized_sol - entry_sol)::float AS best,
      MIN(realized_sol - entry_sol)::float AS worst,
      AVG(EXTRACT(EPOCH FROM (closed_at - opened_at)) / 60)::float AS avg_hold_min
    FROM positions
    WHERE status = 'closed' AND mode = $1
    `,
    [mode]
  );
  const r = res.rows[0] ?? {};
  const w = (n: unknown, wins: unknown, pnl: unknown): PnlWindow => ({
    trades: Number(n || 0),
    wins: Number(wins || 0),
    pnlSol: Number(pnl || 0),
  });
  return {
    mode,
    day: w(r.n_day, r.w_day, r.p_day),
    week: w(r.n_week, r.w_week, r.p_week),
    month: w(r.n_month, r.w_month, r.p_month),
    all: w(r.n_all, r.w_all, r.p_all),
    volumeSol: Number(r.volume || 0),
    bestSol: r.best === null || r.best === undefined ? null : Number(r.best),
    worstSol: r.worst === null || r.worst === undefined ? null : Number(r.worst),
    avgHoldMin: r.avg_hold_min === null || r.avg_hold_min === undefined ? null : Number(r.avg_hold_min),
  };
}

/**
 * Risk-engine PnL breakdown scoped to the active cohort and excluding scientific control-arm
 * positions (`exp-002-protocol-6h`), so historical pre-fix rows or unstopped control holds
 * never falsely trip Risk Engine drawdown halts.
 */
export async function getRiskPnlBreakdown(
  mode: "paper" | "live",
  cohort: string = config.cohort
): Promise<{ allPnlSol: number; dailyPnlSol: number }> {
  const res = await dbPool.query<{ p_all: number; p_day: number }>(
    `
    SELECT
      COALESCE(SUM(realized_sol - entry_sol), 0)::float AS p_all,
      COALESCE(SUM(realized_sol - entry_sol) FILTER (WHERE closed_at >= NOW() - INTERVAL '24 hours'), 0)::float AS p_day
    FROM positions
    WHERE status = 'closed'
      AND mode = $1
      AND cohort = $2
      AND strategy <> 'exp-002-protocol-6h'
    `,
    [mode, cohort]
  );
  const r = res.rows[0] ?? { p_all: 0, p_day: 0 };
  return {
    allPnlSol: Number(r.p_all || 0),
    dailyPnlSol: Number(r.p_day || 0),
  };
}

export interface ClosedTrade {
  id: number;
  symbol: string;
  mintAddress: string;
  strategy: string;
  entrySol: number;
  realizedSol: number;
  pnlSol: number;
  pnlPct: number;
  exitReason: string | null;
  openedAt: Date;
  closedAt: Date;
}

export async function getClosedTrades(mode: "paper" | "live", limit = 10): Promise<ClosedTrade[]> {
  const res = await dbPool.query(
    `
    SELECT id, symbol, mint_address, strategy, entry_sol::float, realized_sol::float,
           exit_reason, opened_at, closed_at
    FROM positions
    WHERE status = 'closed' AND mode = $1 AND closed_at IS NOT NULL
    ORDER BY closed_at DESC
    LIMIT $2
    `,
    [mode, Math.min(50, Math.max(1, limit))]
  );
  return res.rows.map((r) => {
    const entry = Number(r.entry_sol);
    const realized = Number(r.realized_sol);
    const pnl = realized - entry;
    return {
      id: Number(r.id),
      symbol: (r.symbol as string) || String(r.mint_address).slice(0, 6),
      mintAddress: String(r.mint_address),
      strategy: String(r.strategy),
      entrySol: entry,
      realizedSol: realized,
      pnlSol: pnl,
      pnlPct: entry > 0 ? (pnl / entry) * 100 : 0,
      exitReason: (r.exit_reason as string | null) ?? null,
      openedAt: new Date(String(r.opened_at)),
      closedAt: new Date(String(r.closed_at)),
    };
  });
}

export interface DiscoveryRow {
  mint: string;
  symbol: string;
  venue: string;
  priceUsd: number;
  liquidityUsd: number;
  fdvUsd: number;
  volume5mUsd: number;
  volume1hUsd: number;
  buys5m: number;
  sells5m: number;
  gatekeeperPassed: boolean;
  /** Price change vs ~1h ago, from our own recorder snapshots. null when no 1h-old snapshot exists. */
  change1hPct: number | null;
  migratedAt: Date;
}

/**
 * Hot tokens from the recorder's own snapshots (migrated tokens only): ranked by 5m volume,
 * optionally restricted to Gatekeeper-qualified tokens. This is our dataset, not the whole market.
 */
export async function getHotTokens(limit = 8, gatekeeperOnly = true): Promise<DiscoveryRow[]> {
  const res = await dbPool.query(
    `
    WITH latest AS (
      SELECT DISTINCT ON (mint_address)
        mint_address, price_usd::float AS price, liquidity_usd::float AS liq, fdv_usd::float AS fdv,
        volume_5m_usd::float AS v5, volume_1h_usd::float AS v1h, buys_5m, sells_5m, gatekeeper_passed
      FROM token_snapshots
      WHERE snapshot_at > NOW() - INTERVAL '10 minutes'
      ORDER BY mint_address, snapshot_at DESC
    ),
    prev AS (
      SELECT DISTINCT ON (mint_address) mint_address, price_usd::float AS price_prev
      FROM token_snapshots
      WHERE snapshot_at BETWEEN NOW() - INTERVAL '75 minutes' AND NOW() - INTERVAL '45 minutes'
      ORDER BY mint_address, snapshot_at DESC
    )
    SELECT l.*, tt.symbol, tt.venue, tt.migrated_at, p.price_prev
    FROM latest l
    JOIN tracked_tokens tt ON tt.mint_address = l.mint_address
    LEFT JOIN prev p ON p.mint_address = l.mint_address
    WHERE ($2::boolean = FALSE OR l.gatekeeper_passed = TRUE)
    ORDER BY l.v5 DESC NULLS LAST
    LIMIT $1
    `,
    [Math.min(20, Math.max(1, limit)), gatekeeperOnly]
  );
  return res.rows.map(mapDiscoveryRow);
}

/** Most recent migrations the recorder caught, with their latest snapshot state. */
export async function getRecentMigrations(limit = 8): Promise<DiscoveryRow[]> {
  const res = await dbPool.query(
    `
    SELECT tt.mint_address, tt.symbol, tt.venue, tt.migrated_at,
           s.price_usd::float AS price, s.liquidity_usd::float AS liq, s.fdv_usd::float AS fdv,
           s.volume_5m_usd::float AS v5, s.volume_1h_usd::float AS v1h, s.buys_5m, s.sells_5m,
           COALESCE(s.gatekeeper_passed, FALSE) AS gatekeeper_passed,
           NULL::float AS price_prev
    FROM tracked_tokens tt
    LEFT JOIN LATERAL (
      SELECT * FROM token_snapshots ts
      WHERE ts.mint_address = tt.mint_address
      ORDER BY ts.snapshot_at DESC LIMIT 1
    ) s ON TRUE
    ORDER BY tt.migrated_at DESC
    LIMIT $1
    `,
    [Math.min(20, Math.max(1, limit))]
  );
  return res.rows.map(mapDiscoveryRow);
}

function mapDiscoveryRow(r: Record<string, unknown>): DiscoveryRow {
  const price = Number(r.price || 0);
  const prev = r.price_prev === null || r.price_prev === undefined ? null : Number(r.price_prev);
  return {
    mint: String(r.mint_address),
    symbol: (r.symbol as string) || String(r.mint_address).slice(0, 6),
    venue: String(r.venue || "unknown"),
    priceUsd: price,
    liquidityUsd: Number(r.liq || 0),
    fdvUsd: Number(r.fdv || 0),
    volume5mUsd: Number(r.v5 || 0),
    volume1hUsd: Number(r.v1h || 0),
    buys5m: Number(r.buys_5m || 0),
    sells5m: Number(r.sells_5m || 0),
    gatekeeperPassed: Boolean(r.gatekeeper_passed),
    change1hPct: prev && prev > 0 && price > 0 ? ((price - prev) / prev) * 100 : null,
    migratedAt: new Date(String(r.migrated_at)),
  };
}

export interface BotSettings {
  chatId: string;
  buyPresetsSol: number[];
  sellPresetsPct: number[];
  slippageBps: number;
  jitoTipSol: number;
  autoBuyEnabled: boolean;
  autoBuySol: number;
  defaultTpPct: number | null;
  defaultSlPct: number | null;
  updatedAt: string;
}

export type LimitOrderType = "BUY_DIP" | "TAKE_PROFIT" | "STOP_LOSS";
export type LimitOrderStatus = "open" | "triggered" | "filled" | "cancelled" | "failed";

export interface LimitOrder {
  id: number;
  chatId: string;
  mintAddress: string;
  poolAddress: string | null;
  symbol: string;
  venue: string;
  orderType: LimitOrderType;
  targetPriceUsd: number;
  solAmount: number | null;
  sellPct: number | null;
  positionId: number | null;
  slippageBps: number;
  status: LimitOrderStatus;
  createdAt: string;
  expiresAt: string | null;
  triggeredAt: string | null;
  notes: string | null;
}

export interface WatchlistItem {
  chatId: string;
  mintAddress: string;
  symbol: string;
  poolAddress: string | null;
  venue: string;
  alertAboveUsd: number | null;
  alertBelowUsd: number | null;
  alertOnGkPass: boolean;
  addedPriceUsd: number;
  createdAt: string;
  lastAlertedAt: string | null;
}

export interface WatchedWallet {
  chatId: string;
  walletAddress: string;
  label: string;
  copyBuyEnabled: boolean;
  copySolAmount: number;
  lastSignature: string | null;
  lastCheckedAt: string | null;
  createdAt: string;
}

export function defaultBotSettings(chatId: string): BotSettings {
  return {
    chatId,
    buyPresetsSol: [0.05, 0.1, 0.25, 0.5].filter((v) => v <= config.maxTradeSol),
    sellPresetsPct: [25, 50, 100],
    slippageBps: config.maxSlippageBps,
    jitoTipSol: config.jitoTipSol,
    autoBuyEnabled: false,
    autoBuySol: Math.min(config.defaultAutoTradeSol, config.maxTradeSol),
    defaultTpPct: null,
    defaultSlPct: null,
    updatedAt: new Date().toISOString(),
  };
}

/**
 * Pure clamping helper enforcing docs/RULES.md risk ceilings on per-chat settings.
 */
export function clampBotSettings(
  chatId: string,
  partial: Partial<BotSettings>,
  base?: BotSettings
): BotSettings {
  const cur = base ?? defaultBotSettings(chatId);

  const buyPresetsSol = Array.isArray(partial.buyPresetsSol)
    ? partial.buyPresetsSol
        .map(Number)
        .filter((n) => Number.isFinite(n) && n > 0 && n <= config.maxTradeSol)
        .slice(0, 6)
    : cur.buyPresetsSol;

  const sellPresetsPct = Array.isArray(partial.sellPresetsPct)
    ? partial.sellPresetsPct
        .map((n) => Math.round(Number(n)))
        .filter((n) => Number.isFinite(n) && n >= 1 && n <= 100)
        .slice(0, 4)
    : cur.sellPresetsPct;

  const slippageBps =
    partial.slippageBps !== undefined
      ? Math.min(config.maxSlippageBps, Math.max(10, Math.round(Number(partial.slippageBps) || cur.slippageBps)))
      : cur.slippageBps;

  const jitoTipSol =
    partial.jitoTipSol !== undefined
      ? Math.min(0.05, Math.max(0, Number(partial.jitoTipSol) || 0))
      : cur.jitoTipSol;

  const autoBuySol =
    partial.autoBuySol !== undefined
      ? Math.min(config.maxTradeSol, Math.max(0.005, Number(partial.autoBuySol) || cur.autoBuySol))
      : cur.autoBuySol;

  const defaultTpPct =
    partial.defaultTpPct === null
      ? null
      : partial.defaultTpPct !== undefined
        ? Math.min(5000, Math.max(5, Number(partial.defaultTpPct)))
        : cur.defaultTpPct;

  const defaultSlPct =
    partial.defaultSlPct === null
      ? null
      : partial.defaultSlPct !== undefined
        ? Math.min(95, Math.max(5, Math.abs(Number(partial.defaultSlPct))))
        : cur.defaultSlPct;

  return {
    chatId,
    buyPresetsSol: buyPresetsSol.length > 0 ? buyPresetsSol : cur.buyPresetsSol,
    sellPresetsPct: sellPresetsPct.length > 0 ? sellPresetsPct : cur.sellPresetsPct,
    slippageBps,
    jitoTipSol,
    autoBuyEnabled: partial.autoBuyEnabled ?? cur.autoBuyEnabled,
    autoBuySol,
    defaultTpPct: defaultTpPct !== null && Number.isFinite(defaultTpPct) ? defaultTpPct : null,
    defaultSlPct: defaultSlPct !== null && Number.isFinite(defaultSlPct) ? defaultSlPct : null,
    updatedAt: new Date().toISOString(),
  };
}

function mapSettingsRow(r: Record<string, unknown>): BotSettings {
  const chatId = String(r.chat_id);
  const rawBuys = Array.isArray(r.buy_presets_sol) ? r.buy_presets_sol.map(Number) : [0.05, 0.1, 0.25, 0.5];
  const rawSells = Array.isArray(r.sell_presets_pct) ? r.sell_presets_pct.map(Number) : [25, 50, 100];
  return clampBotSettings(chatId, {
    buyPresetsSol: rawBuys,
    sellPresetsPct: rawSells,
    slippageBps: Number(r.slippage_bps),
    jitoTipSol: Number(r.jito_tip_sol),
    autoBuyEnabled: Boolean(r.auto_buy_enabled),
    autoBuySol: Number(r.auto_buy_sol),
    defaultTpPct: r.default_tp_pct !== null && r.default_tp_pct !== undefined ? Number(r.default_tp_pct) : null,
    defaultSlPct: r.default_sl_pct !== null && r.default_sl_pct !== undefined ? Number(r.default_sl_pct) : null,
    updatedAt: r.updated_at ? new Date(String(r.updated_at)).toISOString() : new Date().toISOString(),
  });
}

export async function getBotSettings(chatId: string): Promise<BotSettings> {
  const res = await dbPool.query(`SELECT * FROM bot_settings WHERE chat_id = $1 LIMIT 1`, [chatId]);
  if (res.rows.length > 0) {
    return mapSettingsRow(res.rows[0]);
  }
  const defaults = defaultBotSettings(chatId);
  await dbPool.query(
    `
    INSERT INTO bot_settings (
      chat_id, buy_presets_sol, sell_presets_pct, slippage_bps, jito_tip_sol,
      auto_buy_enabled, auto_buy_sol, default_tp_pct, default_sl_pct
    ) VALUES ($1, $2::jsonb, $3::jsonb, $4, $5, $6, $7, $8, $9)
    ON CONFLICT (chat_id) DO NOTHING
    `,
    [
      defaults.chatId,
      JSON.stringify(defaults.buyPresetsSol),
      JSON.stringify(defaults.sellPresetsPct),
      defaults.slippageBps,
      defaults.jitoTipSol,
      defaults.autoBuyEnabled,
      defaults.autoBuySol,
      defaults.defaultTpPct,
      defaults.defaultSlPct,
    ]
  );
  return defaults;
}

export async function updateBotSettings(
  chatId: string,
  partial: Partial<BotSettings>
): Promise<BotSettings> {
  const current = await getBotSettings(chatId);
  const next = clampBotSettings(chatId, partial, current);
  const res = await dbPool.query(
    `
    INSERT INTO bot_settings (
      chat_id, buy_presets_sol, sell_presets_pct, slippage_bps, jito_tip_sol,
      auto_buy_enabled, auto_buy_sol, default_tp_pct, default_sl_pct, updated_at
    ) VALUES ($1, $2::jsonb, $3::jsonb, $4, $5, $6, $7, $8, $9, NOW())
    ON CONFLICT (chat_id) DO UPDATE SET
      buy_presets_sol = EXCLUDED.buy_presets_sol,
      sell_presets_pct = EXCLUDED.sell_presets_pct,
      slippage_bps = EXCLUDED.slippage_bps,
      jito_tip_sol = EXCLUDED.jito_tip_sol,
      auto_buy_enabled = EXCLUDED.auto_buy_enabled,
      auto_buy_sol = EXCLUDED.auto_buy_sol,
      default_tp_pct = EXCLUDED.default_tp_pct,
      default_sl_pct = EXCLUDED.default_sl_pct,
      updated_at = NOW()
    RETURNING *
    `,
    [
      next.chatId,
      JSON.stringify(next.buyPresetsSol),
      JSON.stringify(next.sellPresetsPct),
      next.slippageBps,
      next.jitoTipSol,
      next.autoBuyEnabled,
      next.autoBuySol,
      next.defaultTpPct,
      next.defaultSlPct,
    ]
  );
  return mapSettingsRow(res.rows[0]);
}

function mapLimitOrderRow(r: Record<string, unknown>): LimitOrder {
  return {
    id: Number(r.id),
    chatId: String(r.chat_id),
    mintAddress: String(r.mint_address),
    poolAddress: (r.pool_address as string | null) ?? null,
    symbol: String(r.symbol),
    venue: String(r.venue || "unknown"),
    orderType: r.order_type as LimitOrderType,
    targetPriceUsd: Number(r.target_price_usd),
    solAmount: r.sol_amount !== null && r.sol_amount !== undefined ? Number(r.sol_amount) : null,
    sellPct: r.sell_pct !== null && r.sell_pct !== undefined ? Number(r.sell_pct) : null,
    positionId: r.position_id !== null && r.position_id !== undefined ? Number(r.position_id) : null,
    slippageBps: Number(r.slippage_bps),
    status: r.status as LimitOrderStatus,
    createdAt: new Date(String(r.created_at)).toISOString(),
    expiresAt: r.expires_at ? new Date(String(r.expires_at)).toISOString() : null,
    triggeredAt: r.triggered_at ? new Date(String(r.triggered_at)).toISOString() : null,
    notes: (r.notes as string | null) ?? null,
  };
}

export async function createLimitOrder(params: {
  chatId: string;
  mintAddress: string;
  poolAddress?: string | null;
  symbol: string;
  venue?: string;
  orderType: LimitOrderType;
  targetPriceUsd: number;
  solAmount?: number | null;
  sellPct?: number | null;
  positionId?: number | null;
  slippageBps?: number;
  expiresAt?: Date | null;
  notes?: string | null;
}): Promise<LimitOrder> {
  if (!Number.isFinite(params.targetPriceUsd) || params.targetPriceUsd <= 0) {
    throw new Error("targetPriceUsd must be a positive finite number");
  }
  const slippageBps = Math.min(
    config.maxSlippageBps,
    Math.max(10, Math.round(params.slippageBps ?? config.maxSlippageBps))
  );
  const solAmount =
    params.orderType === "BUY_DIP"
      ? Math.min(config.maxTradeSol, Math.max(0.005, Number(params.solAmount ?? 0.1)))
      : null;
  const sellPct =
    params.orderType !== "BUY_DIP"
      ? Math.min(100, Math.max(1, Number(params.sellPct ?? 100)))
      : null;

  const res = await dbPool.query(
    `
    INSERT INTO limit_orders (
      chat_id, mint_address, pool_address, symbol, venue, order_type,
      target_price_usd, sol_amount, sell_pct, position_id, slippage_bps, expires_at, notes
    )
    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
    RETURNING *
    `,
    [
      params.chatId,
      params.mintAddress,
      params.poolAddress ?? null,
      params.symbol.slice(0, 32),
      params.venue ?? "unknown",
      params.orderType,
      params.targetPriceUsd,
      solAmount,
      sellPct,
      params.positionId ?? null,
      slippageBps,
      params.expiresAt ?? null,
      params.notes ?? null,
    ]
  );
  return mapLimitOrderRow(res.rows[0]);
}

export async function getOpenLimitOrders(chatId?: string): Promise<LimitOrder[]> {
  const res = chatId
    ? await dbPool.query(
        `
        SELECT * FROM limit_orders
        WHERE status = 'open' AND chat_id = $1 AND (expires_at IS NULL OR expires_at > NOW())
        ORDER BY created_at DESC
        `,
        [chatId]
      )
    : await dbPool.query(
        `
        SELECT * FROM limit_orders
        WHERE status = 'open' AND (expires_at IS NULL OR expires_at > NOW())
        ORDER BY created_at ASC
        `
      );
  return res.rows.map(mapLimitOrderRow);
}

export async function cancelLimitOrder(id: number, chatId?: string): Promise<boolean> {
  const res = chatId
    ? await dbPool.query(
        `UPDATE limit_orders SET status = 'cancelled' WHERE id = $1 AND chat_id = $2 AND status = 'open'`,
        [id, chatId]
      )
    : await dbPool.query(
        `UPDATE limit_orders SET status = 'cancelled' WHERE id = $1 AND status = 'open'`,
        [id]
      );
  return (res.rowCount || 0) > 0;
}

export async function updateLimitOrderStatus(
  id: number,
  status: LimitOrderStatus,
  notes?: string
): Promise<void> {
  await dbPool.query(
    `
    UPDATE limit_orders
    SET status = $2::varchar,
        triggered_at = CASE WHEN $2 IN ('triggered', 'filled', 'failed') AND triggered_at IS NULL THEN NOW() ELSE triggered_at END,
        notes = COALESCE($3, notes)
    WHERE id = $1
    `,
    [id, status, notes ?? null]
  );
}

function mapWatchlistRow(r: Record<string, unknown>): WatchlistItem {
  return {
    chatId: String(r.chat_id),
    mintAddress: String(r.mint_address),
    symbol: String(r.symbol),
    poolAddress: (r.pool_address as string | null) ?? null,
    venue: String(r.venue || "unknown"),
    alertAboveUsd: r.alert_above_usd !== null && r.alert_above_usd !== undefined ? Number(r.alert_above_usd) : null,
    alertBelowUsd: r.alert_below_usd !== null && r.alert_below_usd !== undefined ? Number(r.alert_below_usd) : null,
    alertOnGkPass: Boolean(r.alert_on_gk_pass),
    addedPriceUsd: Number(r.added_price_usd || 0),
    createdAt: new Date(String(r.created_at)).toISOString(),
    lastAlertedAt: r.last_alerted_at ? new Date(String(r.last_alerted_at)).toISOString() : null,
  };
}

export async function upsertWatchlistItem(params: {
  chatId: string;
  mintAddress: string;
  symbol: string;
  poolAddress?: string | null;
  venue?: string;
  alertAboveUsd?: number | null;
  alertBelowUsd?: number | null;
  alertOnGkPass?: boolean;
  addedPriceUsd?: number;
}): Promise<WatchlistItem> {
  const res = await dbPool.query(
    `
    INSERT INTO token_watchlist (
      chat_id, mint_address, symbol, pool_address, venue,
      alert_above_usd, alert_below_usd, alert_on_gk_pass, added_price_usd
    )
    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
    ON CONFLICT (chat_id, mint_address) DO UPDATE SET
      symbol = EXCLUDED.symbol,
      pool_address = COALESCE(EXCLUDED.pool_address, token_watchlist.pool_address),
      venue = COALESCE(EXCLUDED.venue, token_watchlist.venue),
      alert_above_usd = COALESCE(EXCLUDED.alert_above_usd, token_watchlist.alert_above_usd),
      alert_below_usd = COALESCE(EXCLUDED.alert_below_usd, token_watchlist.alert_below_usd),
      alert_on_gk_pass = COALESCE(EXCLUDED.alert_on_gk_pass, token_watchlist.alert_on_gk_pass)
    RETURNING *
    `,
    [
      params.chatId,
      params.mintAddress,
      params.symbol.slice(0, 32),
      params.poolAddress ?? null,
      params.venue ?? "unknown",
      params.alertAboveUsd ?? null,
      params.alertBelowUsd ?? null,
      params.alertOnGkPass ?? false,
      params.addedPriceUsd ?? 0,
    ]
  );
  return mapWatchlistRow(res.rows[0]);
}

export async function getWatchlist(chatId?: string): Promise<WatchlistItem[]> {
  const res = chatId
    ? await dbPool.query(`SELECT * FROM token_watchlist WHERE chat_id = $1 ORDER BY created_at DESC`, [chatId])
    : await dbPool.query(`SELECT * FROM token_watchlist ORDER BY created_at DESC`);
  return res.rows.map(mapWatchlistRow);
}

export async function removeWatchlistItem(chatId: string, mintAddress: string): Promise<boolean> {
  const res = await dbPool.query(
    `DELETE FROM token_watchlist WHERE chat_id = $1 AND mint_address = $2`,
    [chatId, mintAddress]
  );
  return (res.rowCount || 0) > 0;
}

export async function touchWatchlistAlert(chatId: string, mintAddress: string): Promise<void> {
  await dbPool.query(
    `UPDATE token_watchlist SET last_alerted_at = NOW() WHERE chat_id = $1 AND mint_address = $2`,
    [chatId, mintAddress]
  );
}

function mapWatchedWalletRow(r: Record<string, unknown>): WatchedWallet {
  return {
    chatId: String(r.chat_id),
    walletAddress: String(r.wallet_address),
    label: String(r.label),
    copyBuyEnabled: Boolean(r.copy_buy_enabled),
    copySolAmount: Number(r.copy_sol_amount),
    lastSignature: (r.last_signature as string | null) ?? null,
    lastCheckedAt: r.last_checked_at ? new Date(String(r.last_checked_at)).toISOString() : null,
    createdAt: new Date(String(r.created_at)).toISOString(),
  };
}

export async function upsertWatchedWallet(params: {
  chatId: string;
  walletAddress: string;
  label: string;
  copyBuyEnabled?: boolean;
  copySolAmount?: number;
  lastSignature?: string | null;
}): Promise<WatchedWallet> {
  const clampedSol = Math.min(config.maxTradeSol, Math.max(0.01, params.copySolAmount ?? 0.1));
  const res = await dbPool.query(
    `
    INSERT INTO watched_wallets (
      chat_id, wallet_address, label, copy_buy_enabled, copy_sol_amount, last_signature
    )
    VALUES ($1, $2, $3, $4, $5, $6)
    ON CONFLICT (chat_id, wallet_address) DO UPDATE SET
      label = EXCLUDED.label,
      copy_buy_enabled = EXCLUDED.copy_buy_enabled,
      copy_sol_amount = EXCLUDED.copy_sol_amount,
      last_signature = COALESCE(watched_wallets.last_signature, EXCLUDED.last_signature)
    RETURNING *
    `,
    [
      params.chatId,
      params.walletAddress,
      params.label.slice(0, 64),
      params.copyBuyEnabled ?? false,
      clampedSol,
      params.lastSignature ?? null,
    ]
  );
  return mapWatchedWalletRow(res.rows[0]);
}

export async function getWatchedWallets(chatId?: string): Promise<WatchedWallet[]> {
  const res = chatId
    ? await dbPool.query(`SELECT * FROM watched_wallets WHERE chat_id = $1 ORDER BY created_at DESC`, [chatId])
    : await dbPool.query(`SELECT * FROM watched_wallets ORDER BY created_at DESC`);
  return res.rows.map(mapWatchedWalletRow);
}

export async function removeWatchedWallet(chatId: string, walletAddress: string): Promise<boolean> {
  const res = await dbPool.query(
    `DELETE FROM watched_wallets WHERE chat_id = $1 AND wallet_address = $2`,
    [chatId, walletAddress]
  );
  return (res.rowCount || 0) > 0;
}

export async function updateWatchedWalletCursor(
  chatId: string,
  walletAddress: string,
  lastSignature: string | null
): Promise<void> {
  await dbPool.query(
    `
    UPDATE watched_wallets
    SET last_signature = COALESCE($3, last_signature),
        last_checked_at = NOW()
    WHERE chat_id = $1 AND wallet_address = $2
    `,
    [chatId, walletAddress, lastSignature]
  );
}

export async function getRecentSymbolCollisionCount(
  symbol: string,
  excludeMint: string
): Promise<number> {
  const sym = (symbol || "").trim();
  if (!sym) return 0;
  try {
    const res = await dbPool.query<{ cnt: number }>(
      `
      SELECT count(*)::int AS cnt
      FROM tracked_tokens
      WHERE UPPER(symbol) = UPPER($1)
        AND mint_address <> $2
        AND migrated_at >= NOW() - INTERVAL '24 hours'
      `,
      [sym, excludeMint]
    );
    return Number(res.rows[0]?.cnt || 0);
  } catch {
    return 0;
  }
}

export async function getTokenChartPoints(
  mintAddress: string,
  limit = 120
): Promise<Array<{ tsMs: number; priceUsd: number; liquidityUsd: number }>> {
  const res = await dbPool.query<{ snapshot_at: Date; price_usd: number; liquidity_usd: number }>(
    `
    SELECT snapshot_at, price_usd::float, liquidity_usd::float
    FROM (
      SELECT snapshot_at, price_usd, liquidity_usd
      FROM token_snapshots
      WHERE mint_address = $1 AND price_usd > 0
      ORDER BY snapshot_at DESC
      LIMIT $2
    ) s
    ORDER BY snapshot_at ASC
    `,
    [mintAddress, Math.max(10, Math.min(360, limit))]
  );
  return res.rows.map((r) => ({
    tsMs: new Date(r.snapshot_at).getTime(),
    priceUsd: Number(r.price_usd),
    liquidityUsd: Number(r.liquidity_usd),
  }));
}

export async function recordGatekeeperAudit(params: {
  mintAddress: string;
  poolAddress?: string | null;
  source: string;
  passed: boolean;
  priceUsd?: number | null;
  liquidityUsd?: number | null;
  failureFlags: string[];
  warningFlags: string[];
  latencyMs?: number | null;
}): Promise<void> {
  try {
    await dbPool.query(
      `
      INSERT INTO gatekeeper_audits (
        mint_address, pool_address, source, passed,
        price_usd_at_audit, liquidity_usd_at_audit,
        failure_flags, warning_flags, latency_ms
      )
      VALUES ($1, $2, $3, $4, $5, $6, $7::text[], $8::text[], $9)
      `,
      [
        params.mintAddress,
        params.poolAddress ?? null,
        params.source,
        params.passed,
        params.priceUsd ?? null,
        params.liquidityUsd ?? null,
        params.failureFlags,
        params.warningFlags,
        params.latencyMs ?? null,
      ]
    );
  } catch {
    // Non-fatal if migration hasn't been applied yet
  }
}

export async function getClosedTradesSince(
  mode: "paper" | "live",
  days = 7,
  limit = 100
): Promise<ClosedTrade[]> {
  const res = await dbPool.query(
    `
    SELECT id, symbol, mint_address, strategy, entry_sol::float, realized_sol::float,
           exit_reason, opened_at, closed_at
    FROM positions
    WHERE status = 'closed'
      AND mode = $1
      AND closed_at IS NOT NULL
      AND closed_at >= NOW() - ($2::int * INTERVAL '1 day')
    ORDER BY closed_at DESC
    LIMIT $3
    `,
    [mode, Math.max(1, Math.min(90, days)), Math.max(1, Math.min(500, limit))]
  );
  return res.rows.map((r) => {
    const entry = Number(r.entry_sol);
    const realized = Number(r.realized_sol);
    const pnl = realized - entry;
    return {
      id: Number(r.id),
      symbol: (r.symbol as string) || String(r.mint_address).slice(0, 6),
      mintAddress: String(r.mint_address),
      strategy: String(r.strategy),
      entrySol: entry,
      realizedSol: realized,
      pnlSol: pnl,
      pnlPct: entry > 0 ? (pnl / entry) * 100 : 0,
      exitReason: (r.exit_reason as string | null) ?? null,
      openedAt: new Date(String(r.opened_at)),
      closedAt: new Date(String(r.closed_at)),
    };
  });
}

export async function closeConnections(): Promise<void> {
  await dbPool.end();
  if (redis.status === "ready") {
    await redis.quit();
  }
}
