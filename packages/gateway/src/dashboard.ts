import crypto from "node:crypto";
import fs from "node:fs";
import http from "node:http";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { config } from "./config.js";
import {
  cancelLimitOrder,
  dbPool,
  getBotSettings,
  getOpenLimitOrders,
  getOpenPositions,
  getPositionById,
  getWatchlist,
  pushToExecQueue,
  removeWatchlistItem,
  updateBotSettings,
  type BotSettings,
} from "./db.js";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const PAGE_PATH = path.join(__dirname, "dashboard.html");
const MAX_AUTH_AGE_SEC = 24 * 60 * 60;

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
    // Fail closed: require an allow-list entry for the dashboard.
    if (!config.telegramAllowedChatIds.has(id)) return null;
    return id;
  } catch {
    return null;
  }
}

// The control arm (pure PROTOCOL.md 6h hold, no stops) is an experiment baseline and must never be
// pooled with the managed 5-layer arm, or the win rate / PnL becomes meaningless.
const CONTROL_STRATEGY = "exp-002-protocol-6h";
const armOf = (strategy: string): "control" | "managed" =>
  strategy === CONTROL_STRATEGY ? "control" : "managed";

async function buildSnapshot(requestedCohort: string | null, chatId: string | null = null) {
  // Cohorts newest-first. The active cohort (config.cohort) is always listed, even before it has rows.
  const cohortRows = await dbPool.query(
    `SELECT cohort FROM positions GROUP BY cohort ORDER BY max(opened_at) DESC`
  );
  const cohorts: string[] = cohortRows.rows.map((r) => r.cohort);
  if (!cohorts.includes(config.cohort)) cohorts.unshift(config.cohort);
  const cohort =
    requestedCohort && cohorts.includes(requestedCohort) ? requestedCohort : config.cohort;

  const [openAll, openIds, stats, recentRes, orders, watchlist, settings] = await Promise.all([
    getOpenPositions(),
    dbPool.query(`SELECT id FROM positions WHERE status = 'open' AND cohort = $1`, [cohort]),
    dbPool.query(`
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
    `, [cohort]),
    dbPool.query(
      `SELECT id, symbol, strategy, mode, opened_at, closed_at, entry_sol::float AS entry_sol,
              realized_sol::float AS realized_sol, net_pnl_pct::float AS net_pnl_pct, exit_reason
       FROM positions WHERE status <> 'open' AND cohort = $1 ORDER BY closed_at DESC NULLS LAST LIMIT 40`,
      [cohort]
    ),
    chatId ? getOpenLimitOrders(chatId) : Promise.resolve([]),
    chatId ? getWatchlist(chatId) : Promise.resolve([]),
    chatId ? getBotSettings(chatId) : Promise.resolve(null),
  ]);
  const openInCohort = new Set<number>(openIds.rows.map((r) => Number(r.id)));

  const emptySummary = {
    openCount: 0, closedCount: 0, winCount: 0, lossCount: 0,
    realizedPnlSol: 0, totalDeployedSol: 0, dailyRealizedPnlSol: 0,
  };
  const summaries = { control: { ...emptySummary }, managed: { ...emptySummary } };
  for (const r of stats.rows) {
    summaries[r.is_control ? "control" : "managed"] = {
      openCount: r.open_count, closedCount: r.closed_count, winCount: r.win_count,
      lossCount: r.loss_count, realizedPnlSol: r.realized_pnl_sol,
      totalDeployedSol: r.total_deployed_sol, dailyRealizedPnlSol: r.daily_realized_pnl_sol,
    };
  }

  const mapOpen = (p: (typeof openAll)[number]) => ({
    id: p.id,
    symbol: p.symbol,
    mint: p.mintAddress,
    strategy: p.strategy,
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
    recent: recentRes.rows.filter((r) => armOf(r.strategy) === name).slice(0, 10),
  });

  return {
    ts: Date.now(),
    mode: config.executionMode,
    maxConcurrent: config.maxConcurrentPositions,
    maxSlippageBps: config.maxSlippageBps,
    cohort,
    cohorts,
    arms: { managed: arm("managed"), control: arm("control") },
    orders,
    watchlist,
    settings,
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

export function startDashboard(): http.Server {
  const server = http.createServer(async (req, res) => {
    const url = new URL(req.url || "/", "http://localhost");

    if (req.method === "GET" && (url.pathname === "/" || url.pathname === "/index.html")) {
      // Page itself contains no data; all data goes through the authenticated API.
      send(res, 200, fs.readFileSync(PAGE_PATH, "utf8"), "text/html; charset=utf-8");
      return;
    }

    if (req.method === "GET" && url.pathname === "/api/dashboard") {
      const auth = req.headers.authorization || "";
      const initData = auth.startsWith("tma ") ? auth.slice(4) : "";
      const chatId = verifyInitData(initData, config.telegramBotToken);
      if (!chatId) {
        send(res, 401, JSON.stringify({ error: "unauthorized" }), "application/json");
        return;
      }
      try {
        send(res, 200, JSON.stringify(await buildSnapshot(url.searchParams.get("cohort"), chatId)), "application/json");
      } catch (err) {
        console.warn("[dashboard] snapshot failed:", (err as Error).message);
        send(res, 500, JSON.stringify({ error: "internal" }), "application/json");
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

  // Bind to configured host (defaults to loopback 127.0.0.1 locally; 0.0.0.0 inside Docker behind host loopback port-map)
  server.listen(config.dashboardPort, config.dashboardHost, () => {
    console.log(`[dashboard] listening on http://${config.dashboardHost}:${config.dashboardPort}`);
  });
  return server;
}
