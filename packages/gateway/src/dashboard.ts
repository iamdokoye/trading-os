import crypto from "node:crypto";
import fs from "node:fs";
import http from "node:http";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { Redis } from "ioredis";
import { config } from "./config.js";
import {
  cancelLimitOrder,
  dbPool,
  getBotSettings,
  getOpenLimitOrders,
  getOpenPositions,
  getPositionById,
  getSystemStatus,
  getWatchlist,
  pushToExecQueue,
  redis,
  removeWatchlistItem,
  updateBotSettings,
  type BotSettings,
  type ClosedTrade,
} from "./db.js";
import { summarizeClosedTrades } from "./journal.js";
import { runDataExport } from "./export.js";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const PAGE_PATH = path.join(__dirname, "dashboard.html");
const CHAMPION_PATH = path.resolve(__dirname, "../../shield/models/champion.json");
const SEED_CHAMPION_PATH = path.resolve(__dirname, "../../shield/models-seed/champion.json");
const MAX_AUTH_AGE_SEC = 24 * 60 * 60;

export const CONTROL_STRATEGY = "exp-002-protocol-6h";

export type SleeveBucket = "standard" | "snipe" | "control" | "manual";

export function classifySleeveBucket(strategy: string): SleeveBucket {
  const s = (strategy || "").toLowerCase();
  if (s === CONTROL_STRATEGY) return "control";
  if (s.startsWith("snipe") || s.includes("sniper")) return "snipe";
  if (s === "manual_tg") return "manual";
  return "standard";
}

const armOf = (strategy: string): "control" | "managed" =>
  strategy === CONTROL_STRATEGY ? "control" : "managed";

/**
 * Validates Telegram Mini App initData (https://core.telegram.org/bots/webapps#validating-data-received-via-the-mini-app)
 * and returns the Telegram user id if the signature is valid, fresh, and the user is allowed.
 */
export function verifyInitData(initData: string, botToken: string): string | null {
  if (!initData || !botToken) return null;
  const params = new URLSearchParams(initData);
  const hash = params.get("hash");
  if (!hash) return null;
  params.delete("hash");

  const dataCheckString = [...params.entries()]
    .sort(([a], [b]) => (a < b ? -1 : 1))
    .map(([k, v]) => `${k}=${v}`)
    .join("\n");

  const secret = crypto.createHmac("sha256", "WebAppData").update(botToken).digest();
  const expected = crypto.createHmac("sha256", secret).update(dataCheckString).digest("hex");

  const a = Buffer.from(expected, "hex");
  const b = Buffer.from(hash, "hex");
  if (a.length !== b.length || !crypto.timingSafeEqual(a, b)) return null;

  const authDate = Number(params.get("auth_date") || "0");
  if (!authDate || Date.now() / 1000 - authDate > MAX_AUTH_AGE_SEC) return null;

  try {
    const user = JSON.parse(params.get("user") || "{}") as { id?: number };
    if (!user.id) return null;
    const id = String(user.id);
    if (!config.telegramAllowedChatIds.has(id)) return null;
    return id;
  } catch {
    return null;
  }
}

export function verifyBearerToken(token: string, expected: string): boolean {
  if (!token || !expected) return false;
  const a = Buffer.from(token, "utf8");
  const b = Buffer.from(expected, "utf8");
  return a.length === b.length && crypto.timingSafeEqual(a, b);
}

export function authenticateDashboardRequest(
  authHeader: string,
  botToken = config.telegramBotToken,
  dashboardToken = config.dashboardToken
): { ok: true; authMode: "tma" | "browser"; chatId: string | null } | { ok: false } {
  if (authHeader.startsWith("tma ")) {
    const chatId = verifyInitData(authHeader.slice(4), botToken);
    if (chatId) return { ok: true, authMode: "tma", chatId };
    return { ok: false };
  }
  if (authHeader.startsWith("Bearer ")) {
    if (verifyBearerToken(authHeader.slice(7).trim(), dashboardToken)) {
      return { ok: true, authMode: "browser", chatId: null };
    }
    return { ok: false };
  }
  return { ok: false };
}

export interface SleevePositionRow {
  status: string;
  strategy: string;
  entrySol: number;
  realizedSol: number;
  remainingPct: number;
  entryPriceUsd: number;
  lastPriceUsd: number;
  openedAt: Date;
  closedAt: Date | null;
  exitReason: string | null;
}

export interface SleeveFillAgg {
  bucket: SleeveBucket;
  fills: number;
  okFills: number;
  avgJupImpactPct: number | null;
  avgCpImpactPct: number | null;
  avgDrift5sPct: number | null;
}

export function computeSleeveComparison(
  positions: SleevePositionRow[],
  fillAggs: SleeveFillAgg[] = []
) {
  const fillByBucket = new Map(fillAggs.map((f) => [f.bucket, f]));
  const buckets: Array<{ key: SleeveBucket; label: string }> = [
    { key: "snipe", label: "Snipe Sleeve" },
    { key: "standard", label: "Standard (Conservative)" },
    { key: "control", label: "Control (6h Hold)" },
    { key: "manual", label: "Manual (Telegram)" },
  ];

  return buckets.map(({ key, label }) => {
    const rows = positions.filter((p) => classifySleeveBucket(p.strategy) === key);
    const open = rows.filter((r) => r.status === "open");
    const closed = rows.filter((r) => r.status !== "open");

    let wins = 0;
    let losses = 0;
    let realizedPnlSol = 0;
    let grossProfit = 0;
    let grossLoss = 0;
    let pctSum = 0;
    let holdMinSum = 0;
    const exitCounts = new Map<string, number>();

    for (const c of closed) {
      const pnl = c.realizedSol - c.entrySol;
      realizedPnlSol += pnl;
      if (pnl > 0) {
        wins++;
        grossProfit += pnl;
      } else {
        losses++;
        grossLoss += Math.abs(pnl);
      }
      if (c.entrySol > 0) pctSum += (pnl / c.entrySol) * 100;
      if (c.closedAt) {
        holdMinSum += Math.max(0, (c.closedAt.getTime() - c.openedAt.getTime()) / 60_000);
      }
      const rsn = c.exitReason || "UNKNOWN";
      exitCounts.set(rsn, (exitCounts.get(rsn) ?? 0) + 1);
    }

    let unrealizedPnlSol = 0;
    for (const o of open) {
      const remFrac = Math.max(0, Math.min(1, o.remainingPct / 100));
      const ratio = o.entryPriceUsd > 0 && o.lastPriceUsd > 0 ? o.lastPriceUsd / o.entryPriceUsd : 1;
      unrealizedPnlSol += o.realizedSol + o.entrySol * remFrac * ratio - o.entrySol;
    }

    const fills = fillByBucket.get(key);
    const topExits = Array.from(exitCounts.entries())
      .sort((a, b) => b[1] - a[1])
      .slice(0, 4)
      .map(([reason, count]) => ({ reason, count }));

    return {
      bucket: key,
      label,
      openCount: open.length,
      closedCount: closed.length,
      wins,
      losses,
      winRatePct: closed.length > 0 ? Number(((wins / closed.length) * 100).toFixed(1)) : null,
      realizedPnlSol: Number(realizedPnlSol.toFixed(4)),
      unrealizedPnlSol: Number(unrealizedPnlSol.toFixed(4)),
      netPnlSol: Number((realizedPnlSol + unrealizedPnlSol).toFixed(4)),
      avgNetPct: closed.length > 0 ? Number((pctSum / closed.length).toFixed(2)) : null,
      profitFactor:
        grossLoss > 0 ? Number((grossProfit / grossLoss).toFixed(2)) : grossProfit > 0 ? 999 : null,
      avgHoldMin: closed.length > 0 ? Number((holdMinSum / closed.length).toFixed(1)) : null,
      topExits,
      fills: fills?.fills ?? 0,
      fillOkRatePct:
        fills && fills.fills > 0 ? Number(((fills.okFills / fills.fills) * 100).toFixed(1)) : null,
      avgJupImpactPct: fills?.avgJupImpactPct ?? null,
      avgCpImpactPct: fills?.avgCpImpactPct ?? null,
      avgDrift5sPct: fills?.avgDrift5sPct ?? null,
    };
  });
}

function readActiveChampionMeta(): { modelVersion: string; trainedAt: string | null } {
  for (const p of [CHAMPION_PATH, SEED_CHAMPION_PATH]) {
    try {
      const parsed = JSON.parse(fs.readFileSync(p, "utf8")) as {
        model_version?: string;
        trained_at?: string;
      };
      return {
        modelVersion: parsed.model_version || "unknown",
        trainedAt: parsed.trained_at ?? null,
      };
    } catch {
      // Try fallback
    }
  }
  return { modelVersion: "heuristic-fallback-v1", trainedAt: null };
}

function formatHeartbeat(iso: string | null) {
  if (!iso) return { status: "offline" as const, lastSeenAt: null, ageSec: null };
  const ms = new Date(iso).getTime();
  if (!Number.isFinite(ms)) return { status: "offline" as const, lastSeenAt: iso, ageSec: null };
  const ageSec = Math.max(0, Math.round((Date.now() - ms) / 1000));
  const status = ageSec <= 180 ? ("online" as const) : ("stale" as const);
  return { status, lastSeenAt: iso, ageSec };
}

async function safeQuery<T = Record<string, unknown>>(
  sql: string,
  params: unknown[] = [],
  label = "query"
): Promise<T[]> {
  try {
    const res = await dbPool.query(sql, params);
    return res.rows as T[];
  } catch (err) {
    console.warn(`[dashboard] ${label} failed:`, (err as Error).message);
    return [];
  }
}

let cachedPage: { mtimeMs: number; html: string } | null = null;
function readDashboardHtml(): string {
  try {
    const st = fs.statSync(PAGE_PATH);
    if (cachedPage && cachedPage.mtimeMs === st.mtimeMs) return cachedPage.html;
    const html = fs.readFileSync(PAGE_PATH, "utf8");
    cachedPage = { mtimeMs: st.mtimeMs, html };
    return html;
  } catch {
    return fs.readFileSync(PAGE_PATH, "utf8");
  }
}

const snapshotCache = new Map<string, { at: number; data: unknown }>();
const snapshotInFlight = new Map<string, Promise<unknown>>();
const SNAPSHOT_CACHE_TTL_MS = 3_000;

async function getCachedSnapshot(
  requestedCohort: string | null,
  chatId: string | null = null,
  authMode: "tma" | "browser" = "tma",
  forceFresh = false
) {
  const key = `${requestedCohort ?? ""}|${chatId ?? ""}|${authMode}`;
  const cached = snapshotCache.get(key);
  if (!forceFresh && cached && Date.now() - cached.at < SNAPSHOT_CACHE_TTL_MS) {
    return cached.data;
  }
  const existing = snapshotInFlight.get(key);
  if (existing) return existing;

  const p = buildSnapshot(requestedCohort, chatId, authMode)
    .then((data) => {
      snapshotCache.set(key, { at: Date.now(), data });
      return data;
    })
    .finally(() => {
      snapshotInFlight.delete(key);
    });
  snapshotInFlight.set(key, p);
  return p;
}

// Cache heavy observability aggregates (7d/24h counts, gap counts, swap counts) for 15s
// so live position updates stay fast without hammering Postgres.
interface SlowTelemetry {
  gapCounts24h: Array<{ severity: string; cnt: number }>;
  onchain24h: Array<{ swaps_24h: number; candles_24h: number }>;
  shieldModels: Array<{
    model_version: string;
    trained_at: string;
    status: string;
    train_samples: number;
    oos_samples: number;
    metrics: Record<string, { oos_auc?: number; oos_brier?: number }>;
    deltas: { avg_oos_auc_delta?: number; avg_oos_brier_delta?: number } | null;
    cadence_hours: number | null;
  }>;
  shieldPredCounts: Array<{ total: number; pre_entry: number; mid_trade: number; last_24h: number }>;
  gkSummary24h: Array<{ source: string; total: number; passed: number; rejected: number }>;
  gkFlagRows: Array<{ flag: string; cnt: number; failed_cnt: number }>;
}

let slowTelemetryCache: { at: number; data: SlowTelemetry } | null = null;
const SLOW_TELEMETRY_TTL_MS = 15_000;

async function getSlowTelemetry(): Promise<SlowTelemetry> {
  if (slowTelemetryCache && Date.now() - slowTelemetryCache.at < SLOW_TELEMETRY_TTL_MS) {
    return slowTelemetryCache.data;
  }
  const [gapCounts24h, onchain24h, shieldModels, shieldPredCounts, gkSummary24h, gkFlagRows] =
    await Promise.all([
      safeQuery<{ severity: string; cnt: number }>(
        `SELECT severity, count(*)::int AS cnt FROM collector_gaps
         WHERE gap_start >= NOW() - INTERVAL '24 hours' GROUP BY severity`,
        [],
        "gapCounts24h"
      ),
      safeQuery<{ swaps_24h: number; candles_24h: number }>(
        `SELECT
           (SELECT count(*)::int FROM swap_events WHERE received_at >= NOW() - INTERVAL '24 hours') AS swaps_24h,
           (SELECT count(*)::int FROM onchain_candles_1m WHERE recorded_at >= NOW() - INTERVAL '24 hours') AS candles_24h`,
        [],
        "onchain24h"
      ),
      safeQuery<SlowTelemetry["shieldModels"][number]>(
        `SELECT model_version, trained_at, status, train_samples, oos_samples, metrics, deltas, cadence_hours::float
         FROM shield_models ORDER BY trained_at DESC LIMIT 10`,
        [],
        "shieldModels"
      ),
      safeQuery<SlowTelemetry["shieldPredCounts"][number]>(
        `SELECT
           count(*)::int AS total,
           count(*) FILTER (WHERE context = 'pre_entry')::int AS pre_entry,
           count(*) FILTER (WHERE context = 'mid_trade')::int AS mid_trade,
           count(*) FILTER (WHERE scored_at >= NOW() - INTERVAL '24 hours')::int AS last_24h
         FROM shield_predictions`,
        [],
        "shieldPredCounts"
      ),
      safeQuery<SlowTelemetry["gkSummary24h"][number]>(
        `SELECT source, count(*)::int AS total,
                count(*) FILTER (WHERE passed)::int AS passed,
                count(*) FILTER (WHERE NOT passed)::int AS rejected
         FROM gatekeeper_audits
         WHERE audited_at >= NOW() - INTERVAL '24 hours'
         GROUP BY source`,
        [],
        "gkSummary24h"
      ),
      safeQuery<SlowTelemetry["gkFlagRows"][number]>(
        `SELECT f AS flag, count(*)::int AS cnt, count(*) FILTER (WHERE NOT passed)::int AS failed_cnt
         FROM gatekeeper_audits, unnest(failure_flags || warning_flags) AS f
         WHERE audited_at >= NOW() - INTERVAL '7 days'
         GROUP BY f ORDER BY cnt DESC LIMIT 12`,
        [],
        "gkFlagRows"
      ),
    ]);
  const data: SlowTelemetry = {
    gapCounts24h,
    onchain24h,
    shieldModels,
    shieldPredCounts,
    gkSummary24h,
    gkFlagRows,
  };
  slowTelemetryCache = { at: Date.now(), data };
  return data;
}

async function buildSnapshot(
  requestedCohort: string | null,
  chatId: string | null = null,
  authMode: "tma" | "browser" = "tma"
) {
  const cohortRows = await safeQuery<{ cohort: string }>(
    `SELECT cohort FROM positions GROUP BY cohort ORDER BY max(opened_at) DESC`
  );
  const cohorts: string[] = cohortRows.map((r) => r.cohort);
  if (!cohorts.includes(config.cohort)) cohorts.unshift(config.cohort);
  const cohort =
    requestedCohort && cohorts.includes(requestedCohort) ? requestedCohort : config.cohort;

  const effectiveChatId =
    chatId ??
    (config.telegramAllowedChatIds.size === 1 ? Array.from(config.telegramAllowedChatIds)[0] : null);

  const [
    openAll,
    cohortPositions,
    stats,
    recentRes,
    orders,
    watchlist,
    settings,
    sysStatus,
    hbVet,
    hbExec,
    hbSnipe,
    slow,
    fillStatsRows,
    riskStateRows,
    recentShieldPreds,
    recentGkAudits,
    recentPosEvents,
    recentPaperFills,
    recentRiskEvents,
    recentGaps,
  ] = await Promise.all([
    getOpenPositions().catch(() => []),
    safeQuery<{
      id: number;
      status: string;
      strategy: string;
      symbol: string | null;
      mint_address: string;
      entry_sol: number;
      realized_sol: number;
      remaining_pct: number;
      entry_price_usd: number;
      last_price_usd: number;
      opened_at: string;
      closed_at: string | null;
      exit_reason: string | null;
    }>(
      `SELECT id, status, strategy, symbol, mint_address, entry_sol::float, realized_sol::float,
              remaining_pct::float, entry_price_usd::float, last_price_usd::float,
              opened_at, closed_at, exit_reason
       FROM positions WHERE cohort = $1`,
      [cohort],
      "cohortPositions"
    ),
    safeQuery<{
      is_control: boolean;
      open_count: number;
      closed_count: number;
      win_count: number;
      loss_count: number;
      realized_pnl_sol: number;
      total_deployed_sol: number;
      daily_realized_pnl_sol: number;
    }>(
      `
      SELECT
        (strategy = '${CONTROL_STRATEGY}') AS is_control,
        count(*) FILTER (WHERE status = 'open')::int AS open_count,
        count(*) FILTER (WHERE status = 'closed')::int AS closed_count,
        count(*) FILTER (WHERE status = 'closed' AND realized_sol > entry_sol)::int AS win_count,
        count(*) FILTER (WHERE status = 'closed' AND realized_sol <= entry_sol)::int AS loss_count,
        COALESCE(SUM(realized_sol - entry_sol) FILTER (WHERE status = 'closed'), 0)::float AS realized_pnl_sol,
        COALESCE(SUM(entry_sol) FILTER (WHERE status = 'open'), 0)::float AS total_deployed_sol,
        COALESCE(SUM(realized_sol - entry_sol) FILTER (WHERE status = 'closed' AND closed_at >= NOW() - INTERVAL '24 hours'), 0)::float AS daily_realized_pnl_sol
      FROM positions WHERE cohort = $1 GROUP BY 1
      `,
      [cohort],
      "stats"
    ),
    safeQuery<{
      id: number;
      symbol: string | null;
      strategy: string;
      mode: string;
      opened_at: string;
      closed_at: string | null;
      entry_sol: number;
      realized_sol: number;
      net_pnl_pct: number | null;
      exit_reason: string | null;
    }>(
      `SELECT id, symbol, strategy, mode, opened_at, closed_at, entry_sol::float AS entry_sol,
              realized_sol::float AS realized_sol, net_pnl_pct::float AS net_pnl_pct, exit_reason
       FROM positions WHERE status <> 'open' AND cohort = $1 ORDER BY closed_at DESC NULLS LAST LIMIT 40`,
      [cohort],
      "recentClosed"
    ),
    effectiveChatId ? getOpenLimitOrders(effectiveChatId).catch(() => []) : Promise.resolve([]),
    effectiveChatId ? getWatchlist(effectiveChatId).catch(() => []) : Promise.resolve([]),
    effectiveChatId ? getBotSettings(effectiveChatId).catch(() => null) : Promise.resolve(null),
    getSystemStatus().catch(() => ({
      totalSnapshots: 0,
      intervalsRecorded: 0,
      latestSnapshotAt: null,
      totalTrackedTokens: 0,
      realMigrations: 0,
      activelyTracking: 0,
      gatekeeperQualifiedTokens: 0,
    })),
    redis.get("hb:bot2:vet").catch(() => null),
    redis.get("hb:bot3:exec").catch(() => null),
    redis.get("hb:bot4:snipe").catch(() => null),
    getSlowTelemetry(),
    safeQuery<{
      strategy: string;
      fills: number;
      ok_fills: number;
      avg_jup: number | null;
      avg_cp: number | null;
      avg_drift5s: number | null;
    }>(
      `SELECT pf.strategy,
              count(*)::int AS fills,
              count(*) FILTER (WHERE pf.fill_ok)::int AS ok_fills,
              avg(pf.jupiter_quoted_impact_pct) FILTER (WHERE pf.fill_ok)::float AS avg_jup,
              avg(pf.cp_modeled_impact_pct) FILTER (WHERE pf.fill_ok)::float AS avg_cp,
              avg(abs(pf.latency_drift_5s_pct)) FILTER (WHERE pf.fill_ok)::float AS avg_drift5s
       FROM paper_fills pf
       LEFT JOIN positions p ON p.id = pf.position_id
       WHERE p.cohort = $1 OR (pf.position_id IS NULL AND $1 = $2)
       GROUP BY pf.strategy`,
      [cohort, config.cohort],
      "fillStats"
    ),
    safeQuery<{
      working_capital_sol: number;
      peak_equity_sol: number;
      day_start_equity_sol: number;
      halted_until: string | null;
      kill_switch_active: boolean;
      kill_switch_reason: string | null;
      total_swept_sol: number;
    }>(
      `SELECT working_capital_sol::float, peak_equity_sol::float, day_start_equity_sol::float,
              halted_until, kill_switch_active, kill_switch_reason, total_swept_sol::float
       FROM risk_state WHERE mode = $1`,
      [config.executionMode],
      "riskState"
    ),
    safeQuery<{
      mint_address: string;
      symbol: string | null;
      scored_at: string;
      model_version: string;
      context: string;
      p_rug: number;
      p_dump_5m: number;
      p_winner_2x: number;
    }>(
      `SELECT sp.mint_address, tt.symbol, sp.scored_at, sp.model_version, sp.context,
              sp.p_rug::float, sp.p_dump_5m::float, sp.p_winner_2x::float
       FROM shield_predictions sp
       LEFT JOIN tracked_tokens tt ON tt.mint_address = sp.mint_address
       ORDER BY sp.scored_at DESC LIMIT 30`,
      [],
      "recentShieldPreds"
    ),
    safeQuery<{
      mint_address: string;
      symbol: string | null;
      source: string;
      passed: boolean;
      price_usd_at_audit: number | null;
      liquidity_usd_at_audit: number | null;
      failure_flags: string[];
      warning_flags: string[];
      latency_ms: number | null;
      audited_at: string;
    }>(
      `SELECT ga.mint_address, tt.symbol, ga.source, ga.passed,
              ga.price_usd_at_audit::float, ga.liquidity_usd_at_audit::float,
              ga.failure_flags, ga.warning_flags, ga.latency_ms, ga.audited_at
       FROM gatekeeper_audits ga
       LEFT JOIN tracked_tokens tt ON tt.mint_address = ga.mint_address
       ORDER BY ga.audited_at DESC LIMIT 25`,
      [],
      "recentGkAudits"
    ),
    safeQuery<{
      position_id: number;
      symbol: string | null;
      strategy: string | null;
      event_type: string;
      sold_pct: number;
      price_usd: number;
      liquidity_usd: number;
      sol_value: number;
      reason: string;
      event_at: string;
    }>(
      `SELECT pe.position_id, p.symbol, p.strategy, pe.event_type, pe.sold_pct::float,
              pe.price_usd::float, pe.liquidity_usd::float, pe.sol_value::float,
              pe.reason, pe.event_at
       FROM position_events pe
       LEFT JOIN positions p ON p.id = pe.position_id
       ORDER BY pe.event_at DESC LIMIT 30`,
      [],
      "recentPosEvents"
    ),
    safeQuery<{
      id: number;
      position_id: number | null;
      mint_address: string;
      strategy: string;
      side: string;
      sol_amount: number;
      price_t0_usd: number | null;
      price_t5s_usd: number | null;
      price_t15s_usd: number | null;
      jupiter_quoted_impact_pct: number | null;
      cp_modeled_impact_pct: number | null;
      latency_drift_5s_pct: number | null;
      latency_drift_15s_pct: number | null;
      fill_ok: boolean;
      notes: string | null;
      trigger_at: string;
    }>(
      `SELECT id, position_id, mint_address, strategy, side, sol_amount::float,
              price_t0_usd::float, price_t5s_usd::float, price_t15s_usd::float,
              jupiter_quoted_impact_pct::float, cp_modeled_impact_pct::float,
              latency_drift_5s_pct::float, latency_drift_15s_pct::float,
              fill_ok, notes, trigger_at
       FROM paper_fills ORDER BY trigger_at DESC LIMIT 25`,
      [],
      "recentPaperFills"
    ),
    safeQuery<{
      id: number;
      created_at: string;
      mode: string;
      event_type: string;
      sleeve: string | null;
      details: Record<string, unknown>;
    }>(
      `SELECT id, created_at, mode, event_type, sleeve, details
       FROM risk_events ORDER BY created_at DESC LIMIT 20`,
      [],
      "recentRiskEvents"
    ),
    safeQuery<{
      source: string;
      channel_or_sub: string | null;
      gap_start: string;
      gap_end: string | null;
      severity: string;
    }>(
      `SELECT source, channel_or_sub, gap_start, gap_end, severity
       FROM collector_gaps ORDER BY gap_start DESC LIMIT 15`,
      [],
      "recentGaps"
    ),
  ]);
  const { gapCounts24h, onchain24h, shieldModels, shieldPredCounts, gkSummary24h, gkFlagRows } = slow;

  const openInCohort = new Set<number>(
    cohortPositions.filter((p) => p.status === "open").map((p) => Number(p.id))
  );

  const emptySummary = {
    openCount: 0,
    closedCount: 0,
    winCount: 0,
    lossCount: 0,
    realizedPnlSol: 0,
    totalDeployedSol: 0,
    dailyRealizedPnlSol: 0,
  };
  const summaries = { control: { ...emptySummary }, managed: { ...emptySummary } };
  for (const r of stats) {
    summaries[r.is_control ? "control" : "managed"] = {
      openCount: r.open_count,
      closedCount: r.closed_count,
      winCount: r.win_count,
      lossCount: r.loss_count,
      realizedPnlSol: r.realized_pnl_sol,
      totalDeployedSol: r.total_deployed_sol,
      dailyRealizedPnlSol: r.daily_realized_pnl_sol,
    };
  }

  const mapOpen = (p: (typeof openAll)[number]) => ({
    id: p.id,
    symbol: p.symbol,
    mint: p.mintAddress,
    strategy: p.strategy,
    sleeveBucket: classifySleeveBucket(p.strategy),
    mode: p.mode,
    openedAt: p.openedAt.toISOString(),
    entrySol: p.entrySol,
    remainingPct: p.remainingPct,
    entryPriceUsd: p.entryPriceUsd,
    lastPriceUsd: p.lastPriceUsd,
    peakPriceUsd: p.peakPriceUsd,
    lastLiquidityUsd: p.lastLiquidityUsd,
    realizedSol: p.realizedSol,
    tp1Taken: p.tp1Taken,
    tp2Taken: p.tp2Taken,
    gainPct: p.entryPriceUsd > 0 ? ((p.lastPriceUsd - p.entryPriceUsd) / p.entryPriceUsd) * 100 : 0,
    peakPct: p.entryPriceUsd > 0 ? ((p.peakPriceUsd - p.entryPriceUsd) / p.entryPriceUsd) * 100 : 0,
  });

  const arm = (name: "control" | "managed") => ({
    summary: summaries[name],
    open: openAll
      .filter((p) => openInCohort.has(p.id) && armOf(p.strategy) === name)
      .map(mapOpen),
    recent: recentRes.filter((r) => armOf(r.strategy) === name).slice(0, 15),
  });

  const fillBuckets = new Map<
    SleeveBucket,
    { fills: number; ok: number; jupSum: number; jupN: number; cpSum: number; cpN: number; dSum: number; dN: number }
  >();
  for (const r of fillStatsRows) {
    const b = classifySleeveBucket(r.strategy);
    const cur = fillBuckets.get(b) ?? { fills: 0, ok: 0, jupSum: 0, jupN: 0, cpSum: 0, cpN: 0, dSum: 0, dN: 0 };
    cur.fills += r.fills;
    cur.ok += r.ok_fills;
    const w = Math.max(1, r.ok_fills);
    if (r.avg_jup !== null) {
      cur.jupSum += r.avg_jup * w;
      cur.jupN += w;
    }
    if (r.avg_cp !== null) {
      cur.cpSum += r.avg_cp * w;
      cur.cpN += w;
    }
    if (r.avg_drift5s !== null) {
      cur.dSum += r.avg_drift5s * w;
      cur.dN += w;
    }
    fillBuckets.set(b, cur);
  }
  const fillAggs: SleeveFillAgg[] = Array.from(fillBuckets.entries()).map(([bucket, v]) => ({
    bucket,
    fills: v.fills,
    okFills: v.ok,
    avgJupImpactPct: v.jupN > 0 ? Number((v.jupSum / v.jupN).toFixed(3)) : null,
    avgCpImpactPct: v.cpN > 0 ? Number((v.cpSum / v.cpN).toFixed(3)) : null,
    avgDrift5sPct: v.dN > 0 ? Number((v.dSum / v.dN).toFixed(3)) : null,
  }));

  const sleevePositions: SleevePositionRow[] = cohortPositions.map((p) => ({
    status: p.status,
    strategy: p.strategy,
    entrySol: Number(p.entry_sol),
    realizedSol: Number(p.realized_sol),
    remainingPct: Number(p.remaining_pct),
    entryPriceUsd: Number(p.entry_price_usd),
    lastPriceUsd: Number(p.last_price_usd),
    openedAt: new Date(p.opened_at),
    closedAt: p.closed_at ? new Date(p.closed_at) : null,
    exitReason: p.exit_reason,
  }));
  const sleeveComparison = computeSleeveComparison(sleevePositions, fillAggs);

  const closedForJournal: ClosedTrade[] = cohortPositions
    .filter((p) => p.status !== "open" && p.closed_at)
    .map((p) => {
      const pnl = Number(p.realized_sol) - Number(p.entry_sol);
      return {
        id: Number(p.id),
        symbol: p.symbol || p.mint_address.slice(0, 6),
        mintAddress: p.mint_address,
        strategy: p.strategy,
        entrySol: Number(p.entry_sol),
        realizedSol: Number(p.realized_sol),
        pnlSol: pnl,
        pnlPct: Number(p.entry_sol) > 0 ? (pnl / Number(p.entry_sol)) * 100 : 0,
        exitReason: p.exit_reason,
        openedAt: new Date(p.opened_at),
        closedAt: new Date(p.closed_at!),
      };
    });
  const journal = summarizeClosedTrades(closedForJournal, config.executionMode, 30);

  const gkBySource = new Map(gkSummary24h.map((r) => [r.source, r]));
  const snipeAudit24 = gkBySource.get("snipe_migration");
  const vetAudit24 = ["exp-001", "exp-002", "exp-003"].reduce(
    (acc, k) => {
      const r = gkBySource.get(k);
      if (r) {
        acc.total += r.total;
        acc.passed += r.passed;
        acc.rejected += r.rejected;
      }
      return acc;
    },
    { total: 0, passed: 0, rejected: 0 }
  );
  const manualAudit24 = gkBySource.get("manual_tg");
  const gapMap = Object.fromEntries(gapCounts24h.map((g) => [g.severity, g.cnt]));
  const championMeta = readActiveChampionMeta();
  const latestModel = shieldModels[0] ?? null;

  const snapAgeSec = sysStatus.latestSnapshotAt
    ? Math.max(0, Math.round((Date.now() - sysStatus.latestSnapshotAt.getTime()) / 1000))
    : null;

  return {
    ts: Date.now(),
    authMode,
    mode: config.executionMode,
    maxConcurrent: config.maxConcurrentPositions,
    maxSlippageBps: config.maxSlippageBps,
    cohort,
    cohorts,
    arms: { managed: arm("managed"), control: arm("control") },
    orders,
    watchlist,
    settings,
    bots: {
      recorder: {
        role: "Stage 1 Live Discovery, 15s Snapshots & Candles",
        status: snapAgeSec !== null && snapAgeSec <= 120 ? "online" : snapAgeSec !== null ? "stale" : "offline",
        latestSnapshotAt: sysStatus.latestSnapshotAt?.toISOString() ?? null,
        snapshotAgeSec: snapAgeSec,
        totalSnapshots: sysStatus.totalSnapshots,
        intervalsRecorded: sysStatus.intervalsRecorded,
        realMigrations: sysStatus.realMigrations,
        activelyTracking: sysStatus.activelyTracking,
        gatekeeperQualified: sysStatus.gatekeeperQualifiedTokens,
        swaps24h: onchain24h[0]?.swaps_24h ?? 0,
        candles24h: onchain24h[0]?.candles_24h ?? 0,
        warningGaps24h: gapMap.warning ?? 0,
        criticalGaps24h: gapMap.critical ?? 0,
      },
      vet: {
        role: "EXP-001/002/003 Scanner & On-Chain Gatekeeper",
        ...formatHeartbeat(hbVet),
        audits24h: vetAudit24,
        standardTradesInCohort:
          (sleeveComparison.find((s) => s.bucket === "standard")?.openCount ?? 0) +
          (sleeveComparison.find((s) => s.bucket === "standard")?.closedCount ?? 0),
      },
      exec: {
        role: "Paper/Jito Execution, Risk Engine & 2s Smart Exit Watcher",
        ...formatHeartbeat(hbExec),
        riskState: riskStateRows[0] ?? null,
        totalFillsRecorded: fillStatsRows.reduce((s, r) => s + r.fills, 0),
      },
      snipe: {
        role: "Aggressive Fresh-Migration Snipe Sleeve (1-10m)",
        ...formatHeartbeat(hbSnipe),
        audits24h: snipeAudit24 ?? { total: 0, passed: 0, rejected: 0 },
        snipeTradesInCohort:
          (sleeveComparison.find((s) => s.bucket === "snipe")?.openCount ?? 0) +
          (sleeveComparison.find((s) => s.bucket === "snipe")?.closedCount ?? 0),
      },
      shieldTrainer: {
        role: "24h Walk-Forward Champion/Challenger Trainer",
        activeChampion: championMeta.modelVersion,
        latestRunAt: latestModel?.trained_at ?? championMeta.trainedAt,
        totalRuns: shieldModels.length,
        predictionsLogged: shieldPredCounts[0] ?? { total: 0, pre_entry: 0, mid_trade: 0, last_24h: 0 },
      },
      gateway: {
        role: "Telegram Controller, Charts & Observability Dashboard",
        status: "online" as const,
        manualAudits24h: manualAudit24 ?? { total: 0, passed: 0, rejected: 0 },
        openOrders: orders.length,
        watchlistCount: watchlist.length,
      },
    },
    sleeveComparison,
    journal,
    predictions: {
      activeChampion: championMeta.modelVersion,
      counts: shieldPredCounts[0] ?? { total: 0, pre_entry: 0, mid_trade: 0, last_24h: 0 },
      models: shieldModels,
      recent: recentShieldPreds,
    },
    gatekeeper: {
      summary24h: gkSummary24h,
      topFlags: gkFlagRows,
      recentAudits: recentGkAudits,
    },
    logs: {
      positionEvents: recentPosEvents,
      paperFills: recentPaperFills,
      riskEvents: recentRiskEvents,
      collectorGaps: recentGaps,
    },
  };
}

function readJsonBody(req: http.IncomingMessage, maxBytes = 8192): Promise<Record<string, unknown>> {
  return new Promise((resolve, reject) => {
    let total = 0;
    const chunks: Buffer[] = [];
    req.on("data", (chunk: Buffer) => {
      total += chunk.length;
      if (total > maxBytes) {
        reject(new Error("Payload too large"));
        req.destroy();
        return;
      }
      chunks.push(chunk);
    });
    req.on("end", () => {
      try {
        const parsed = JSON.parse(Buffer.concat(chunks).toString("utf8") || "{}") as Record<string, unknown>;
        resolve(parsed);
      } catch {
        reject(new Error("Invalid JSON"));
      }
    });
    req.on("error", reject);
  });
}

function send(res: http.ServerResponse, status: number, body: string, type: string): void {
  res.writeHead(status, {
    "Content-Type": type,
    "Cache-Control": "no-store",
    "X-Content-Type-Options": "nosniff",
  });
  res.end(body);
}

interface SseClient {
  res: http.ServerResponse;
  cohort: string | null;
  chatId: string | null;
  authMode: "tma" | "browser";
}

function formatSseEvent(event: string, data: unknown): string {
  return `event: ${event}\ndata: ${JSON.stringify(data)}\n\n`;
}

export function startDashboard(): http.Server {
  const sseClients = new Set<SseClient>();
  let streamTimer: ReturnType<typeof setInterval> | null = null;
  let pingTimer: ReturnType<typeof setInterval> | null = null;
  let wakeTimer: ReturnType<typeof setTimeout> | null = null;
  let streamInFlight = false;
  let streamSub: Redis | null = null;

  const broadcastSnapshots = async () => {
    if (sseClients.size === 0 || streamInFlight) return;
    streamInFlight = true;
    try {
      // Group clients by (cohort, chatId, authMode) so multiple open tabs share one DB query pass
      const groups = new Map<string, { params: SseClient; targets: SseClient[] }>();
      for (const client of sseClients) {
        if (client.res.writableEnded) {
          sseClients.delete(client);
          continue;
        }
        const key = `${client.cohort ?? ""}|${client.chatId ?? ""}|${client.authMode}`;
        const g = groups.get(key);
        if (g) g.targets.push(client);
        else groups.set(key, { params: client, targets: [client] });
      }

      for (const { params, targets } of groups.values()) {
        const snap = await getCachedSnapshot(params.cohort, params.chatId, params.authMode, true);
        const payload = formatSseEvent("snapshot", snap);
        for (const c of targets) {
          try {
            c.res.write(payload);
          } catch {
            sseClients.delete(c);
          }
        }
      }
    } catch (err) {
      console.warn("[dashboard] SSE broadcast error:", (err as Error).message);
    } finally {
      streamInFlight = false;
    }
  };

  const ensureStreamHub = () => {
    if (streamTimer) return;
    streamTimer = setInterval(() => void broadcastSnapshots(), 4000);
    pingTimer = setInterval(() => {
      for (const c of sseClients) {
        try {
          c.res.write(": ping\n\n");
        } catch {
          sseClients.delete(c);
        }
      }
    }, 15_000);

    // Push promptly (debounced 1500ms) on live migration/alert Redis events without flooding Postgres
    streamSub = new Redis(config.redisUrl, { lazyConnect: true, maxRetriesPerRequest: 2 });
    streamSub.on("error", () => {});
    streamSub
      .subscribe("trading_os:alerts", "trading_os:migrations")
      .catch(() => {});
    streamSub.on("message", () => {
      if (sseClients.size === 0 || wakeTimer) return;
      wakeTimer = setTimeout(() => {
        wakeTimer = null;
        void broadcastSnapshots();
      }, 1500);
    });
  };

  const stopStreamHubIfEmpty = () => {
    if (sseClients.size > 0) return;
    if (streamTimer) {
      clearInterval(streamTimer);
      streamTimer = null;
    }
    if (pingTimer) {
      clearInterval(pingTimer);
      pingTimer = null;
    }
    if (wakeTimer) {
      clearTimeout(wakeTimer);
      wakeTimer = null;
    }
    if (streamSub) {
      void streamSub.quit().catch(() => {});
      streamSub = null;
    }
  };

  const server = http.createServer(async (req, res) => {
    const url = new URL(req.url || "/", "http://localhost");

    if (req.method === "GET" && (url.pathname === "/" || url.pathname === "/index.html")) {
      send(res, 200, readDashboardHtml(), "text/html; charset=utf-8");
      return;
    }

    if (req.method === "GET" && url.pathname === "/api/health") {
      try {
        await dbPool.query("SELECT 1");
        send(
          res,
          200,
          JSON.stringify({ ok: true, cohort: config.cohort, mode: config.executionMode, ts: Date.now() }),
          "application/json"
        );
      } catch (err) {
        send(
          res,
          503,
          JSON.stringify({ ok: false, error: (err as Error).message }),
          "application/json"
        );
      }
      return;
    }

    if (req.method === "GET" && url.pathname === "/api/stream") {
      const authRes = authenticateDashboardRequest(req.headers.authorization || "");
      if (!authRes.ok) {
        send(res, 401, JSON.stringify({ error: "unauthorized" }), "application/json");
        return;
      }
      res.writeHead(200, {
        "Content-Type": "text/event-stream; charset=utf-8",
        "Cache-Control": "no-cache, no-store, no-transform",
        Connection: "keep-alive",
        "X-Accel-Buffering": "no",
        "X-Content-Type-Options": "nosniff",
      });
      res.flushHeaders?.();
      // Immediately flush an SSE comment frame so reverse proxies release the response stream
      try {
        res.write(": connected\n\n");
      } catch {
        return;
      }

      const client: SseClient = {
        res,
        cohort: url.searchParams.get("cohort"),
        chatId: authRes.chatId,
        authMode: authRes.authMode,
      };
      sseClients.add(client);
      ensureStreamHub();

      req.on("close", () => {
        sseClients.delete(client);
        stopStreamHubIfEmpty();
      });

      try {
        const initial = await getCachedSnapshot(client.cohort, client.chatId, client.authMode);
        if (!res.writableEnded) {
          res.write(formatSseEvent("snapshot", initial));
        }
      } catch (err) {
        console.warn("[dashboard] initial SSE snapshot failed:", (err as Error).message);
      }
      return;
    }

    if (req.method === "GET" && url.pathname === "/api/dashboard") {
      const authRes = authenticateDashboardRequest(req.headers.authorization || "");
      if (!authRes.ok) {
        send(res, 401, JSON.stringify({ error: "unauthorized" }), "application/json");
        return;
      }
      try {
        const snap = await getCachedSnapshot(
          url.searchParams.get("cohort"),
          authRes.chatId,
          authRes.authMode
        );
        send(res, 200, JSON.stringify(snap), "application/json");
      } catch (err) {
        console.warn("[dashboard] snapshot failed:", (err as Error).message);
        send(res, 500, JSON.stringify({ error: "internal" }), "application/json");
      }
      return;
    }

    if (req.method === "GET" && url.pathname === "/api/export") {
      const authRes = authenticateDashboardRequest(req.headers.authorization || "");
      if (!authRes.ok) {
        send(res, 401, JSON.stringify({ error: "unauthorized" }), "application/json");
        return;
      }
      try {
        const exported = await runDataExport({
          dataset: url.searchParams.get("dataset"),
          format: url.searchParams.get("format"),
          window: url.searchParams.get("window"),
          from: url.searchParams.get("from"),
          to: url.searchParams.get("to"),
          cohort: url.searchParams.get("cohort"),
        });
        res.writeHead(200, {
          "Content-Type": exported.contentType,
          "Content-Disposition": `attachment; filename="${exported.filename}"`,
          "X-Export-Count": String(exported.count),
          "Cache-Control": "no-store",
          "X-Content-Type-Options": "nosniff",
        });
        res.end(exported.body);
      } catch (err) {
        const msg = (err as Error).message;
        const isClientErr = /Unknown |Invalid |must be/.test(msg);
        send(res, isClientErr ? 400 : 500, JSON.stringify({ error: msg }), "application/json");
      }
      return;
    }

    if (req.method === "POST" && url.pathname === "/api/action") {
      const auth = req.headers.authorization || "";
      const initData = auth.startsWith("tma ") ? auth.slice(4) : "";
      const chatId = verifyInitData(initData, config.telegramBotToken);
      if (!chatId) {
        send(res, 401, JSON.stringify({ error: "unauthorized" }), "application/json");
        return;
      }

      try {
        const body = await readJsonBody(req);
        const action = String(body.action || "");

        if (action === "sell") {
          const positionId = Number(body.positionId);
          const sellPct = Math.min(100, Math.max(1, Number(body.sellPct ?? 100)));
          const pos = Number.isInteger(positionId) ? await getPositionById(positionId) : null;
          if (!pos || pos.status !== "open" || pos.remainingPct <= 0) {
            send(res, 400, JSON.stringify({ error: "Position not open" }), "application/json");
            return;
          }
          if (pos.strategy === CONTROL_STRATEGY) {
            send(res, 403, JSON.stringify({ error: "Control arm is locked" }), "application/json");
            return;
          }
          const settings = await getBotSettings(chatId);
          await pushToExecQueue({
            action: "SELL",
            mint: pos.mintAddress,
            poolAddress: pos.poolAddress,
            symbol: pos.symbol,
            venue: pos.venue,
            strategy: "manual_tg",
            solAmount: 0,
            priceUsd: pos.lastPriceUsd,
            liquidityUsd: pos.lastLiquidityUsd,
            score: 100,
            rationale: `Dashboard sell ${sellPct}% on #${pos.id}`,
            enqueuedAt: new Date().toISOString(),
            positionId: pos.id,
            sellPct,
            slippageBps: settings.slippageBps,
            jitoTipSol: settings.jitoTipSol,
            chatId,
          });
          send(res, 200, JSON.stringify({ ok: true, queued: "sell" }), "application/json");
          return;
        }

        if (action === "cancel_order") {
          const ok = await cancelLimitOrder(Number(body.orderId), chatId);
          send(res, 200, JSON.stringify({ ok }), "application/json");
          return;
        }

        if (action === "unwatch") {
          const ok = await removeWatchlistItem(chatId, String(body.mint || ""));
          send(res, 200, JSON.stringify({ ok }), "application/json");
          return;
        }

        if (action === "update_settings") {
          const patch = (body.settings ?? {}) as Partial<BotSettings>;
          const updated = await updateBotSettings(chatId, patch);
          send(res, 200, JSON.stringify({ ok: true, settings: updated }), "application/json");
          return;
        }

        send(res, 400, JSON.stringify({ error: "Unknown action" }), "application/json");
      } catch (err) {
        send(res, 400, JSON.stringify({ error: (err as Error).message }), "application/json");
      }
      return;
    }

    send(res, 404, "not found", "text/plain");
  });

  server.on("close", () => {
    for (const c of sseClients) {
      try {
        c.res.end();
      } catch {}
    }
    sseClients.clear();
    stopStreamHubIfEmpty();
  });

  server.listen(config.dashboardPort, config.dashboardHost, () => {
    console.log(`[dashboard] listening on http://${config.dashboardHost}:${config.dashboardPort}`);
  });
  return server;
}
