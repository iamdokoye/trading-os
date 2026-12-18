import { Bot, GrammyError, InlineKeyboard, InputFile, type Context } from "grammy";
import { computeUnrealizedPnlSol, RiskEngineStore } from "@trading-os/risk";
import { Redis } from "ioredis";
import { config } from "./config.js";
import { extractCandidate, isValidSolanaPublicKey, resolveToken, type ResolvedToken } from "./parser.js";
import { auditToken, extractGatekeeperFlags } from "./gatekeeper.js";
import {
  cancelLimitOrder,
  closeConnections,
  createLimitOrder,
  dbPool,
  ensureSchema,
  getBotSettings,
  getClosedTrades,
  getClosedTradesSince,
  getHotTokens,
  getOpenLimitOrders,
  getOpenPositions,
  getPnlBreakdown,
  getPositionById,
  getRecentMigrations,
  getSystemStatus,
  getTokenChartPoints,
  getTokenHistoryFromDb,
  getWatchedWallets,
  getWatchlist,
  hasPositionForMint,
  pushToExecQueue,
  pushToPriorityQueue,
  recordGatekeeperAudit,
  recordManualSocialEvent,
  redis,
  removeWatchedWallet,
  removeWatchlistItem,
  trackTokenInRecorder,
  updateBotSettings,
  upsertWatchedWallet,
  upsertWatchlistItem,
  type BotSettings,
  type DbTokenHistory,
  type DiscoveryRow,
} from "./db.js";
import { evaluateExitDecision, type OpenPositionState } from "./exit_analyzer.js";
import { getJupiterBuyQuote } from "./jito.js";
import { generateTradeJournalHtml } from "./journal.js";
import { startDashboard } from "./dashboard.js";
import { runDataExport } from "./export.js";
import { getConfiguredWalletAddress } from "./wallet.js";
import { buildTokenKeyboard, formatTokenCard } from "./tg/card.js";
import { renderPriceChartPng, type ChartPoint } from "./tg/chart.js";
import { esc, findHtmlError, fmtPct, fmtPrice, htmlToPlain, shortAddr, stripMarkdown } from "./tg/format.js";
import { getSolUsd, getWalletCached, invalidateWalletCache, lookupTokens } from "./tg/market.js";
import { computePositionPnl, sellInitialMessage, sellInitialPct } from "./tg/pnl.js";
import {
  allowUpdate,
  claimOnce,
  clearPrompt,
  loadTokenSession,
  saveTokenSession,
  setPrompt,
  takePrompt,
  type PendingPrompt,
  type TokenSession,
} from "./tg/state.js";
import {
  CONTROL_STRATEGY,
  discoveryView,
  historyView,
  mainMenu,
  pnlReport,
  positionCard,
  positionsDashboard,
  walletView,
  type View,
  type WalletHolding,
} from "./tg/views.js";

if (!config.telegramBotToken) {
  console.error(
    "[gateway] Missing TELEGRAM_BOT_TOKEN in .env.\n" +
      "Create a bot via @BotFather, add TELEGRAM_BOT_TOKEN=<token> to .env, and run `npm start`."
  );
  process.exit(1);
}

const bot = new Bot(config.telegramBotToken);

const HTML = { parse_mode: "HTML" as const, link_preview_options: { is_disabled: true } };
const AUDIT_MAX_AGE_MS = 120_000; // buys never ride on an audit older than this
const MIN_BUY_SOL = 0.005;

const EMPTY_HIST: DbTokenHistory = {
  isTracked: false,
  status: null,
  migratedAt: null,
  snapshotCount: 0,
  firstPriceUsd: null,
  maxPriceUsd: null,
  lastPriceUsd: null,
  drawdownFromPeakPct: null,
  everPassedGatekeeper: false,
};

// ---------------------------------------------------------------------------
// Small helpers
// ---------------------------------------------------------------------------

const cid = (ctx: Context): string => String(ctx.chat?.id ?? "unknown");

const acked = new WeakSet<Context>();
/** Answer a callback query exactly once (Telegram allows only one answer per query). */
async function ack(ctx: Context, text?: string, alert = false): Promise<void> {
  if (acked.has(ctx)) return;
  acked.add(ctx);
  try {
    await ctx.answerCallbackQuery(text ? { text, show_alert: alert } : undefined);
  } catch {
    /* query may have expired; not actionable */
  }
}

function isNotModified(err: unknown): boolean {
  return err instanceof GrammyError && /message is not modified/i.test(err.description);
}

/**
 * Telegram rejects a whole message on one bad HTML entity. Validate first and degrade to plain text
 * rather than throwing, so a rendering bug never costs the operator the card (or a Sell button).
 */
function prepare(text: string): { text: string; extra: Record<string, unknown> } {
  const problem = findHtmlError(text);
  if (problem) {
    console.warn(`[gateway] Invalid HTML (${problem}); sending plain text.`);
    return { text: htmlToPlain(text), extra: { link_preview_options: { is_disabled: true } } };
  }
  return { text, extra: HTML };
}

/** Edit the message a button was pressed on, or send a fresh message. */
async function showView(ctx: Context, v: View, mode: "edit" | "send"): Promise<void> {
  const { text, extra } = prepare(v.text);
  if (mode === "edit" && ctx.callbackQuery?.message) {
    try {
      await ctx.editMessageText(text, { ...extra, reply_markup: v.kb });
      return;
    } catch (err) {
      if (isNotModified(err)) return;
      /* message too old / deleted: fall through to a new message */
    }
  }
  await ctx.reply(text, { ...extra, reply_markup: v.kb });
}

function parseAmount(raw: string): number {
  return Number(raw.trim().replace(",", "."));
}

function parsePriceOrPct(raw: string, basePrice: number): number | null {
  const cleaned = raw.trim().replace(/^\$/, "");
  if (cleaned.endsWith("%")) {
    const pct = Number(cleaned.slice(0, -1));
    if (!Number.isFinite(pct) || basePrice <= 0) return null;
    const target = basePrice * (1 + pct / 100);
    return target > 0 ? target : null;
  }
  const num = Number(cleaned);
  return Number.isFinite(num) && num > 0 ? num : null;
}

// ---------------------------------------------------------------------------
// Security + stability middleware
// ---------------------------------------------------------------------------

// Fail closed: with no allowlist the bot only reveals the chat ID needed to configure one.
// (Previously an empty allowlist let any Telegram user trade with the operator wallet.)
bot.use(async (ctx, next) => {
  const chatId = ctx.chat?.id ? String(ctx.chat.id) : "";
  const allow = config.telegramAllowedChatIds;

  if (allow.size === 0) {
    if (ctx.message?.text?.startsWith("/start")) {
      await ctx.reply(
        [
          "🔒 <b>Trading OS is locked.</b>",
          `Your chat ID: <code>${esc(chatId)}</code>`,
          "",
          "Add it to <code>TELEGRAM_ALLOWED_CHAT_IDS</code> in <code>.env</code> and restart the bot.",
        ].join("\n"),
        HTML
      );
    }
    return;
  }
  if (!allow.has(chatId)) {
    console.warn(`[gateway] Blocked unauthorized chatId=${chatId}`);
    return;
  }
  if (!allowUpdate(chatId)) {
    if (ctx.callbackQuery) await ack(ctx, "Slow down — too many taps.");
    return;
  }
  await next();
});

// grammY's default is to STOP long-polling on any handler error. Never let one bad render kill the bot.
bot.catch(async (err) => {
  const e = err.error;
  console.error(`[gateway] Handler error (update ${err.ctx.update.update_id}):`, e);
  if (isNotModified(e)) return;
  try {
    const msg = e instanceof Error ? e.message : String(e);
    if (err.ctx.callbackQuery) await ack(err.ctx, `⚠️ ${msg}`.slice(0, 190), true);
    else await err.ctx.reply(`⚠️ Something went wrong: ${esc(msg.slice(0, 300))}`, HTML);
  } catch {
    /* nothing else we can do */
  }
});

process.on("unhandledRejection", (reason) => {
  console.error("[gateway] Unhandled rejection:", reason);
});

// ---------------------------------------------------------------------------
// Token card pipeline
// ---------------------------------------------------------------------------

async function buildCard(
  session: TokenSession,
  chatId: string,
  opts: { note?: string; live?: boolean } = {}
): Promise<View> {
  const { token, report } = session;
  const [dbHist, settings, wallet, open] = await Promise.all([
    getTokenHistoryFromDb(token.mint).catch(() => EMPTY_HIST),
    getBotSettings(chatId),
    getWalletCached(),
    getOpenPositions().catch((): OpenPositionState[] => []),
  ]);
  const positions = open.filter((p) => p.mintAddress === token.mint);
  const held = wallet?.tokens.find((t) => t.mint === token.mint)?.uiAmount ?? null;

  const text = formatTokenCard(token, report, {
    dbHist,
    walletSol: wallet?.solBalance ?? null,
    heldUi: held,
    positions,
    note: opts.note,
    live: opts.live,
  });
  const kb = buildTokenKeyboard(token, report, dbHist, settings, {
    live: Boolean(opts.live),
    positionIds: positions.map((p) => p.id),
  });
  return { text, kb };
}

async function auditToSession(token: ResolvedToken): Promise<TokenSession> {
  const report = await auditToken(token);
  const flags = extractGatekeeperFlags(report);
  void recordGatekeeperAudit({
    mintAddress: token.mint,
    poolAddress: token.poolAddress,
    source: "manual_tg",
    passed: report.passed,
    priceUsd: token.priceUsd,
    liquidityUsd: token.liquidityUsd,
    failureFlags: flags.failureFlags,
    warningFlags: flags.warningFlags,
    latencyMs: report.latencyMs,
  });
  const session = { token, report };
  await saveTokenSession(session);
  return session;
}

async function sendTokenChart(
  ctx: Context,
  mint: string,
  symbolHint?: string,
  livePriceUsd?: number,
  pos?: OpenPositionState
): Promise<void> {
  const pts = await getTokenChartPoints(mint, 120).catch(() => []);
  const points: ChartPoint[] = [...pts];
  if (livePriceUsd && livePriceUsd > 0) {
    points.push({ tsMs: Date.now(), priceUsd: livePriceUsd });
  }
  if (points.length === 0) {
    await ctx.reply("📉 No recorded price snapshots available yet for this token.");
    return;
  }

  let stopPriceUsd: number | null = null;
  if (pos) {
    const decision = evaluateExitDecision(pos, {
      priceUsd: livePriceUsd && livePriceUsd > 0 ? livePriceUsd : pos.lastPriceUsd,
      liquidityUsd: pos.lastLiquidityUsd,
      volume5mUsd: 0,
      buys5m: 0,
      sells5m: 0,
      priceChange5mPct: 0,
      observedAt: new Date(),
    });
    stopPriceUsd = decision.activeStopPriceUsd > 0 ? decision.activeStopPriceUsd : null;
  }

  const png = renderPriceChartPng(points, {
    entryPriceUsd: pos?.entryPriceUsd ?? null,
    peakPriceUsd: pos?.peakPriceUsd ?? null,
    stopPriceUsd,
  });

  const lastPrice = points[points.length - 1].priceUsd;
  const label = esc(symbolHint || pos?.symbol || shortAddr(mint, 6, 4));
  const legend: string[] = [`📊 <b>${label}</b> · Now ${fmtPrice(lastPrice)} (${points.length} pts)`];
  if (pos) {
    legend.push(
      `🔵 Entry ${fmtPrice(pos.entryPriceUsd)} · 🟠 Peak ${fmtPrice(pos.peakPriceUsd)}${stopPriceUsd ? ` · 🔴 Stop ${fmtPrice(stopPriceUsd)}` : ""}`
    );
  }
  await ctx.replyWithPhoto(new InputFile(png, `${label.replace(/[^a-z0-9_-]/gi, "_")}_chart.png`), {
    caption: legend.join("\n"),
    ...HTML,
  });
}

/** Returns a session whose Gatekeeper audit is recent enough to trade on, re-auditing if needed. */
async function ensureFreshAudit(session: TokenSession): Promise<{ session: TokenSession; reaudited: boolean }> {
  if (Date.now() - session.report.checkedAt.getTime() <= AUDIT_MAX_AGE_MS) {
    return { session, reaudited: false };
  }
  const fresh = (await resolveToken(session.token.mint)) ?? session.token;
  return { session: await auditToSession(fresh), reaudited: true };
}

async function queueCheckedBuy(
  chatId: string,
  session: TokenSession,
  rawSolAmount: number,
  settings: BotSettings,
  rationale: string
): Promise<number> {
  const { token, report } = session;
  if (!report.passed) throw new Error("Blocked by Gatekeeper (RULES.md)");
  const solAmount = Math.min(config.maxTradeSol, Math.max(MIN_BUY_SOL, rawSolAmount));
  await pushToExecQueue({
    action: "BUY",
    mint: token.mint,
    poolAddress: token.poolAddress,
    symbol: token.symbol,
    venue: token.venue,
    strategy: "manual_tg",
    solAmount,
    priceUsd: token.priceUsd,
    liquidityUsd: token.liquidityUsd,
    score: report.rugCheck.score ?? 100,
    rationale,
    enqueuedAt: new Date().toISOString(),
    slippageBps: settings.slippageBps,
    jitoTipSol: settings.jitoTipSol,
    chatId,
  });
  invalidateWalletCache();
  return solAmount;
}

/** Audit a token and present its card. `record` is the raw user text, logged for the research dataset. */
async function runCardFlow(ctx: Context, token: ResolvedToken, record?: string): Promise<void> {
  const chatId = cid(ctx);
  const status = await ctx.reply(`🔍 Auditing <b>${esc(token.symbol)}</b> <code>${esc(shortAddr(token.mint, 6, 4))}</code>…`, HTML);
  try {
    const session = await auditToSession(token);
    const { report } = session;

    if (record !== undefined) {
      const msgId = String(ctx.message?.message_id || Date.now());
      // Research/queue writes must not delay the card.
      void Promise.all([
        recordManualSocialEvent(chatId, `${chatId}:${msgId}`, record, {
          mint: token.mint,
          pool: token.poolAddress,
          sourceType: token.sourceType,
          gatekeeperPassed: report.passed,
        }),
        pushToPriorityQueue({
          priority: "manual",
          mint: token.mint,
          pool: token.poolAddress,
          venue: token.venue,
          gatekeeperPassed: report.passed,
          checkedAt: report.checkedAt.toISOString(),
        }),
      ]).catch((err) => console.warn("[gateway] manual-event persist failed:", (err as Error).message));
    }

    let note: string | undefined;
    const settings = await getBotSettings(chatId);
    if (settings.autoBuyEnabled && report.passed) {
      if (await hasPositionForMint(token.mint, "manual_tg")) {
        note = "⚡ <b>Auto-Buy:</b> already holding a manual position in this mint.";
      } else if (await claimOnce(`auto:${chatId}:${token.mint}`, 60)) {
        const bought = await queueCheckedBuy(
          chatId,
          session,
          settings.autoBuySol,
          settings,
          `Auto-Buy on CA paste (${settings.autoBuySol} SOL) after Gatekeeper pass`
        );
        note = `⚡ <b>Auto-Buy queued:</b> ${bought} SOL (${config.executionMode.toUpperCase()})`;
      }
    }

    const view = await buildCard(session, chatId, { note });
    const out = prepare(view.text);
    await ctx.api.editMessageText(ctx.chat!.id, status.message_id, out.text, { ...out.extra, reply_markup: view.kb });
  } catch (err) {
    await ctx.api
      .editMessageText(ctx.chat!.id, status.message_id, `❌ Audit failed: ${esc((err as Error).message)}`, HTML)
      .catch(() => {});
  }
}

async function handleVetText(ctx: Context, text: string): Promise<void> {
  const token = await resolveToken(text);
  if (!token) return;
  await runCardFlow(ctx, token, text);
}

// ---------------------------------------------------------------------------
// Live-updating cards (watch price move without tapping Refresh)
// ---------------------------------------------------------------------------

interface LiveCard {
  timer: ReturnType<typeof setInterval>;
  ticks: number;
  errors: number;
  busy: boolean;
  chatId: number;
  messageId: number;
  mint: string;
}
const liveCards = new Map<string, LiveCard>();
const MAX_LIVE_CARDS = 3;
const LIVE_INTERVAL_MS = 8_000;
const LIVE_MAX_TICKS = 15; // ~2 minutes

const liveKey = (chatId: number | string, messageId: number): string => `${chatId}:${messageId}`;

function stopLive(key: string): boolean {
  const l = liveCards.get(key);
  if (!l) return false;
  clearInterval(l.timer);
  liveCards.delete(key);
  return true;
}

async function tickLive(key: string): Promise<void> {
  const l = liveCards.get(key);
  if (!l || l.busy) return;
  l.busy = true;
  try {
    l.ticks++;
    const done = l.ticks >= LIVE_MAX_TICKS;
    const session = await loadTokenSession(l.mint);
    if (!session) {
      stopLive(key);
      return;
    }
    const fresh = await resolveToken(l.mint);
    if (fresh) {
      session.token = fresh; // refresh market data; keep the last Gatekeeper report
      await saveTokenSession(session);
    }
    const view = await buildCard(session, String(l.chatId), { live: !done });
    try {
      const out = prepare(view.text);
      await bot.api.editMessageText(l.chatId, l.messageId, out.text, { ...out.extra, reply_markup: view.kb });
    } catch (err) {
      if (!isNotModified(err)) throw err;
    }
    l.errors = 0;
    if (done) stopLive(key);
  } catch (err) {
    l.errors++;
    console.warn("[gateway:live] tick failed:", (err as Error).message);
    if (l.errors >= 3) stopLive(key);
  } finally {
    l.busy = false;
  }
}

function startLive(chatId: number, messageId: number, mint: string): void {
  const key = liveKey(chatId, messageId);
  stopLive(key);
  if (liveCards.size >= MAX_LIVE_CARDS) {
    const oldest = liveCards.keys().next().value;
    if (oldest) stopLive(oldest);
  }
  const l: LiveCard = {
    timer: setInterval(() => void tickLive(key), LIVE_INTERVAL_MS),
    ticks: 0,
    errors: 0,
    busy: false,
    chatId,
    messageId,
    mint,
  };
  liveCards.set(key, l);
}

// ---------------------------------------------------------------------------
// Views that need I/O
// ---------------------------------------------------------------------------

async function showPositions(ctx: Context, mode: "edit" | "send"): Promise<void> {
  const [open, solUsd] = await Promise.all([getOpenPositions(), getSolUsd()]);
  await showView(ctx, positionsDashboard(open, solUsd), mode);
}

async function showPosition(ctx: Context, id: number, mode: "edit" | "send", statusLine?: string): Promise<void> {
  const [pos, settings, solUsd] = await Promise.all([getPositionById(id), getBotSettings(cid(ctx)), getSolUsd()]);
  if (!pos) {
    await ack(ctx, "Position not found.");
    return;
  }
  if (pos.status !== "open") {
    await showView(
      ctx,
      {
        text: `✅ Position <b>#${pos.id} ${esc(pos.symbol)}</b> is <b>${esc(pos.status)}</b>.`,
        kb: new InlineKeyboard().text("🧾 History", "menu:hist").text("📈 Positions", "posl"),
      },
      mode
    );
    return;
  }
  await showView(ctx, positionCard(pos, settings, solUsd, statusLine), mode);
}

async function showWallet(ctx: Context, mode: "edit" | "send", force = false): Promise<void> {
  const addr = getConfiguredWalletAddress();
  if (!addr) {
    await ctx.reply(
      "👛 No wallet configured. Set <code>WALLET_ADDRESS</code> (view only) or <code>BURNER_PRIVATE_KEY</code> (live mode) in <code>.env</code>.",
      HTML
    );
    return;
  }
  const snap = await getWalletCached(force);
  if (!snap) {
    await ctx.reply("❌ Unable to read wallet balances (RPC).");
    return;
  }
  const top = snap.tokens.slice(0, 12);
  const [solUsd, quotes] = await Promise.all([getSolUsd(), lookupTokens(top.map((t) => t.mint))]);
  const holdings: WalletHolding[] = top.map((t) => {
    const q = quotes.get(t.mint);
    return {
      mint: t.mint,
      symbol: q?.symbol ?? shortAddr(t.mint, 4, 0),
      uiAmount: t.uiAmount,
      valueUsd: q && q.priceUsd > 0 ? t.uiAmount * q.priceUsd : null,
    };
  });
  await showView(ctx, walletView(snap, solUsd, holdings), mode);
}

async function showPnl(ctx: Context): Promise<void> {
  const [b, open] = await Promise.all([getPnlBreakdown(config.executionMode), getOpenPositions()]);
  const mine = open.filter((p) => p.mode === config.executionMode);
  const unrealized = mine.reduce((a, p) => a + computePositionPnl(p).unrealizedSol, 0);
  const deployed = mine.reduce((a, p) => a + computePositionPnl(p).costBasisRemainingSol, 0);
  await showView(ctx, pnlReport(b, { count: mine.length, deployedSol: deployed, unrealizedSol: unrealized }), "send");
}

async function showHistory(ctx: Context): Promise<void> {
  const trades = await getClosedTrades(config.executionMode, 10);
  await showView(ctx, historyView(trades, config.executionMode), "send");
}

/**
 * The recorder often stores only the first 6 chars of the mint as `symbol`. Resolve real tickers
 * with one batched DexScreener call so the lists are readable.
 */
async function enrichSymbols(rows: DiscoveryRow[]): Promise<DiscoveryRow[]> {
  const missing = rows.filter((r) => r.symbol === r.mint.slice(0, 6)).map((r) => r.mint);
  if (missing.length === 0) return rows;
  const quotes = await lookupTokens(missing);
  return rows.map((r) => {
    const q = quotes.get(r.mint);
    return q ? { ...r, symbol: q.symbol } : r;
  });
}

async function showTrending(ctx: Context, gkOnly: boolean, mode: "edit" | "send"): Promise<void> {
  const rows = await enrichSymbols(await getHotTokens(8, gkOnly));
  await showView(ctx, discoveryView("trend", rows, { gkOnly }), mode);
}

async function showNew(ctx: Context, mode: "edit" | "send"): Promise<void> {
  const rows = await enrichSymbols(await getRecentMigrations(8));
  await showView(ctx, discoveryView("new", rows, { gkOnly: false }), mode);
}

async function ordersView(chatId: string): Promise<View> {
  const orders = await getOpenLimitOrders(chatId);
  const kb = new InlineKeyboard();
  if (orders.length === 0) {
    return {
      text: "📭 <b>No open limit orders.</b>\nUse 🎯 Dip Buy on a token card, TP/SL on a position, or <code>/limit buy &lt;CA&gt; &lt;-20%|price&gt; [SOL]</code>.",
      kb,
    };
  }
  const lines = [`🎯 <b>Open Limit Orders (${orders.length})</b>`, ""];
  for (const o of orders.slice(0, 12)) {
    const size = o.orderType === "BUY_DIP" ? `${o.solAmount ?? 0.1} SOL` : `${o.sellPct ?? 100}% of #${o.positionId}`;
    lines.push(`• <b>#${o.id}</b> <code>${o.orderType}</code> <b>${esc(o.symbol)}</b> @ <b>${fmtPrice(o.targetPriceUsd)}</b> (${size})`);
    kb.text(`❌ Cancel #${o.id} ${o.symbol.slice(0, 8)}`, `ordc:${o.id}`).row();
  }
  return { text: lines.join("\n"), kb };
}

async function watchlistView(chatId: string): Promise<View> {
  const list = await getWatchlist(chatId);
  const kb = new InlineKeyboard();
  if (list.length === 0) {
    return { text: "📭 <b>Watchlist is empty.</b>\nPress 👁 Watch on a token card or <code>/watch &lt;CA&gt; [above] [below]</code>.", kb };
  }
  const quotes = await lookupTokens(list.map((w) => w.mintAddress));
  const lines = [`👁 <b>Watchlist (${list.length})</b>`, ""];
  for (const w of list.slice(0, 15)) {
    const now = quotes.get(w.mintAddress)?.priceUsd ?? 0;
    const chg = w.addedPriceUsd > 0 && now > 0 ? ` (${fmtPct(((now - w.addedPriceUsd) / w.addedPriceUsd) * 100)} since add)` : "";
    const ab = w.alertAboveUsd ? ` ⬆️${fmtPrice(w.alertAboveUsd)}` : "";
    const bl = w.alertBelowUsd ? ` ⬇️${fmtPrice(w.alertBelowUsd)}` : "";
    lines.push(`• <b>${esc(w.symbol)}</b> ${now > 0 ? fmtPrice(now) : "—"}${chg}${ab}${bl}`);
    kb.text(`📈 ${w.symbol.slice(0, 9)}`, `open:${w.mintAddress}`).text("❌", `unw:${w.mintAddress}`).row();
  }
  return { text: lines.join("\n"), kb };
}

async function copyView(chatId: string): Promise<View> {
  const wallets = await getWatchedWallets(chatId);
  const kb = new InlineKeyboard();
  if (wallets.length === 0) {
    return {
      text: [
        "🐋 <b>Wallet Copy Tracker</b>",
        "No tracked wallets yet.",
        "<code>/copy add &lt;WALLET&gt; &lt;LABEL&gt; [solAmount|off]</code>",
      ].join("\n"),
      kb,
    };
  }
  const lines = [`🐋 <b>Watched Wallets (${wallets.length})</b>`, ""];
  for (const w of wallets.slice(0, 10)) {
    lines.push(
      `• <b>${esc(w.label)}</b> <code>${esc(shortAddr(w.walletAddress, 6, 4))}</code> — ${w.copyBuyEnabled ? `Copy ${w.copySolAmount} SOL ✅ (Gatekeeper-gated)` : "alerts only"}`
    );
    kb.text(`${w.copyBuyEnabled ? "Disable" : "Enable"} copy · ${w.label.slice(0, 10)}`, `cptog:${w.walletAddress}`)
      .text("🗑", `cprm:${w.walletAddress}`)
      .row();
  }
  return { text: lines.join("\n"), kb };
}

function settingsView(s: BotSettings): View {
  const text = [
    `⚙️ <b>Settings</b> · mode <code>${config.executionMode.toUpperCase()}</code>`,
    "",
    `• Buy presets: <b>${s.buyPresetsSol.join(", ")}</b> SOL`,
    `• Sell presets: <b>${s.sellPresetsPct.map((v) => `${v}%`).join(", ")}</b>`,
    `• Max slippage: <b>${(s.slippageBps / 100).toFixed(2)}%</b> <i>(hard cap ${(config.maxSlippageBps / 100).toFixed(2)}%)</i>`,
    `• Jito priority tip: <b>${s.jitoTipSol} SOL</b>`,
    `• Auto-Buy on paste (Gatekeeper-gated): ${s.autoBuyEnabled ? `✅ ON (${s.autoBuySol} SOL)` : "❌ OFF"}`,
    `• Default manual TP / SL: ${s.defaultTpPct ? `+${s.defaultTpPct}%` : "off"} / ${s.defaultSlPct ? `-${s.defaultSlPct}%` : "off"}`,
  ].join("\n");

  const kb = new InlineKeyboard()
    .text(s.autoBuyEnabled ? "Auto-Buy: ON ✅" : "Auto-Buy: OFF ❌", "cset:autobuy")
    .text(`Auto-Buy SOL (${s.autoBuySol})`, "cset:autosol")
    .row()
    .text("Slip 1%", "cset:slip:100")
    .text("Slip 2%", "cset:slip:200")
    .text(`Slip ${(config.maxSlippageBps / 100).toFixed(1)}%`, `cset:slip:${config.maxSlippageBps}`)
    .row()
    .text("Tip 0.001", "cset:tip:0.001")
    .text("Tip 0.003", "cset:tip:0.003")
    .text("Tip 0.01", "cset:tip:0.01")
    .row()
    .text("Def TP +50%", "cset:tp:50")
    .text("Def TP Off", "cset:tp:off")
    .text("Def SL -20%", "cset:sl:20")
    .text("Def SL Off", "cset:sl:off")
    .row()
    .text("✏️ Edit Buy Presets", "cset:buypresets");
  return { text, kb };
}

async function showPanicConfirm(ctx: Context): Promise<void> {
  const open = await getOpenPositions();
  const sellable = open.filter((p) => p.strategy !== CONTROL_STRATEGY);
  const locked = open.length - sellable.length;
  if (sellable.length === 0) {
    await ctx.reply(
      locked > 0
        ? `ℹ️ Nothing to liquidate. ${locked} <code>${CONTROL_STRATEGY}</code> control position(s) remain locked.`
        : "📭 No open positions to liquidate.",
      HTML
    );
    return;
  }
  await ctx.reply(
    `⚠️ <b>PANIC LIQUIDATION</b>\nQueues immediate <b>100% market sells</b> for <b>${sellable.length}</b> position(s).` +
      (locked > 0 ? `\n(${locked} <code>${CONTROL_STRATEGY}</code> control position(s) stay untouched.)` : ""),
    {
      ...HTML,
      reply_markup: new InlineKeyboard().text(`🚨 CONFIRM SELL ALL (${sellable.length})`, "panic:confirm").text("Cancel", "panic:cancel"),
    }
  );
}

// ---------------------------------------------------------------------------
// Sells
// ---------------------------------------------------------------------------

async function queueSell(
  chatId: string,
  pos: OpenPositionState,
  sellPct: number,
  rationale: string,
  settings: BotSettings
): Promise<void> {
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
    rationale,
    enqueuedAt: new Date().toISOString(),
    positionId: pos.id,
    sellPct,
    slippageBps: settings.slippageBps,
    jitoTipSol: settings.jitoTipSol,
    chatId,
  });
  invalidateWalletCache();
}

/** Loads an open, sellable position or answers the callback with why not. */
async function loadSellable(ctx: Context, id: number): Promise<OpenPositionState | null> {
  const pos = Number.isInteger(id) ? await getPositionById(id) : null;
  if (!pos) {
    await ack(ctx, "Position not found.");
    return null;
  }
  if (pos.status !== "open" || pos.remainingPct <= 0) {
    await ack(ctx, "Position is already closed.");
    return null;
  }
  if (pos.strategy === CONTROL_STRATEGY) {
    await ack(ctx, `Blocked: control arm ${CONTROL_STRATEGY} is locked by PROTOCOL.md.`, true);
    return null;
  }
  return pos;
}

// ---------------------------------------------------------------------------
// Commands
// ---------------------------------------------------------------------------

bot.command(["start", "menu"], async (ctx) => {
  const m = mainMenu(ctx.chat.id);
  await ctx.reply(m.text, { ...HTML, reply_markup: m.kb });
});

bot.command("help", async (ctx) => {
  await ctx.reply(
    [
      `<b>Trading OS</b> · <code>${config.executionMode.toUpperCase()}</code>`,
      "",
      "<b>Trade</b>",
      "Paste any CA / DexScreener / Pump.fun / Birdeye link → audit card with one-tap buys.",
      "/positions — dashboard; tap a position to sell, sell-initial, TP/SL",
      "/limit — <code>buy &lt;CA&gt; &lt;-20%|price&gt; [SOL]</code> · <code>tp|sl &lt;posId&gt; &lt;±%|price&gt; [sell%]</code>",
      "/orders — open limit orders",
      "/quote <code>&lt;CA&gt; [SOL]</code> · /vet <code>&lt;CA&gt;</code> · /chart <code>&lt;CA|posId&gt;</code>",
      "",
      "<b>Discover</b>",
      "/trending — hot Gatekeeper-qualified tokens (recorder data)",
      "/new — latest migrations",
      "/watch · /watchlist · /copy — alerts and wallet tracking",
      "",
      "<b>Account</b>",
      "/wallet · /pnl · /history · /journal <code>[days]</code> · /export <code>[dataset] [window] [fmt]</code>",
      "/settings · /status · /dash",
      "/panic — liquidate all non-control positions",
    ].join("\n"),
    HTML
  );
});

bot.command("dash", async (ctx) => {
  if (!config.dashboardUrl.startsWith("https://")) {
    await ctx.reply(
      `Dashboard URL not set. Start a tunnel to port ${config.dashboardPort} and set DASHBOARD_URL=https://… in .env, then restart the bot.`
    );
    return;
  }
  await ctx.reply("📊 Open the live trades dashboard:", {
    reply_markup: new InlineKeyboard().webApp("Open Dashboard", config.dashboardUrl),
  });
});

bot.command("positions", (ctx) => showPositions(ctx, "send"));
bot.command("wallet", (ctx) => showWallet(ctx, "send", true));
bot.command("pnl", (ctx) => showPnl(ctx));
bot.command("history", (ctx) => showHistory(ctx));
bot.command("journal", async (ctx) => {
  const rawDays = Number((ctx.match || "").trim());
  const days = Number.isFinite(rawDays) && rawDays >= 1 ? Math.min(90, Math.round(rawDays)) : 7;
  const trades = await getClosedTradesSince(config.executionMode, days, 150);
  const html = await generateTradeJournalHtml(trades, config.executionMode, days);
  const out = prepare(html);
  await ctx.reply(out.text, out.extra);
});
bot.command("export", async (ctx) => {
  const tokens = (ctx.match || "")
    .trim()
    .split(/\s+/)
    .filter(Boolean);
  if (tokens[0] === "help" || tokens[0] === "?") {
    await ctx.reply(
      [
        "<b>Export Data</b>",
        "Usage: <code>/export [dataset] [window] [format] [cohort]</code>",
        "• <b>Datasets:</b> <code>all</code> (ZIP/JSON bundle), <code>positions</code> (default), <code>fills</code>, <code>events</code>, <code>audits</code>, <code>predictions</code>, <code>snapshots</code>, <code>risk</code>",
        "• <b>Windows:</b> <code>24h</code>, <code>1d</code>, <code>3d</code>, <code>7d</code> (default), <code>2w</code>, <code>30d</code>, <code>90d</code>, <code>all</code>",
        "• <b>Formats:</b> <code>csv</code> (default), <code>tsv</code>, <code>json</code>, <code>jsonl</code>",
        "• <b>Example:</b> <code>/export all 7d csv</code> · <code>/export fills 2w csv</code>",
      ].join("\n"),
      HTML
    );
    return;
  }

  let dataset = "positions";
  let win = "7d";
  let format = "csv";
  let cohort = "all";
  let sawDataset = false;
  for (const tok of tokens) {
    const low = tok.toLowerCase();
    if (/^(csv|tsv|json|jsonl)$/.test(low)) format = low;
    else if (/^(bundle|everything)$/.test(low) || (low === "all" && !sawDataset)) {
      dataset = "all";
      sawDataset = true;
    } else if (/^(all|full|ever|\d+[hdwmy])$/.test(low)) win = low;
    else if (/^(positions|trades|fills|events|audits|gatekeeper|predictions|shield|snapshots|risk)$/.test(low)) {
      dataset = low;
      sawDataset = true;
    } else if (/^cohort:(.+)$/.test(low)) {
      cohort = tok.slice(7);
    } else if (/^v\d+/.test(low)) {
      cohort = tok;
    } else {
      await ctx.reply(
        `❌ Unrecognized export option <code>${esc(tok)}</code>. Run <code>/export help</code> for usage.`,
        HTML
      );
      return;
    }
  }

  try {
    const exported = await runDataExport({ dataset, window: win, format, cohort });
    const buf = Buffer.isBuffer(exported.body) ? exported.body : Buffer.from(exported.body, "utf8");
    await ctx.replyWithDocument(new InputFile(buf, exported.filename), {
      caption: `📦 ${exported.dataset} · window=${exported.window} · cohort=${exported.cohort} · ${exported.count} row(s)`,
    });
  } catch (err) {
    await ctx.reply(`❌ Export failed: <code>${esc((err as Error).message)}</code>`, HTML);
  }
});
bot.command("chart", async (ctx) => {
  const raw = (ctx.match || "").trim();
  if (!raw) {
    await ctx.reply("Usage: <code>/chart &lt;CA or positionId&gt;</code>", HTML);
    return;
  }
  const posId = Number(raw);
  if (Number.isInteger(posId) && posId > 0) {
    const pos = await getPositionById(posId);
    if (!pos) {
      await ctx.reply(`❌ Position #${posId} not found.`);
      return;
    }
    await sendTokenChart(ctx, pos.mintAddress, pos.symbol, pos.lastPriceUsd, pos);
    return;
  }
  const token = await resolveToken(raw);
  if (!token) {
    await ctx.reply("❌ Could not resolve Solana token or position.");
    return;
  }
  const open = await getOpenPositions().catch((): OpenPositionState[] => []);
  const pos = open.find((p) => p.mintAddress === token.mint);
  await sendTokenChart(ctx, token.mint, token.symbol, token.priceUsd, pos);
});
bot.command("trending", (ctx) => showTrending(ctx, true, "send"));
bot.command("new", (ctx) => showNew(ctx, "send"));
bot.command("panic", (ctx) => showPanicConfirm(ctx));

bot.command("settings", async (ctx) => {
  await showView(ctx, settingsView(await getBotSettings(cid(ctx))), "send");
});

bot.command("orders", async (ctx) => {
  await showView(ctx, await ordersView(cid(ctx)), "send");
});

bot.command("watchlist", async (ctx) => {
  await showView(ctx, await watchlistView(cid(ctx)), "send");
});

bot.command("cancel", async (ctx) => {
  const had = await clearPrompt(cid(ctx));
  await ctx.reply(had ? "✅ Cancelled the active prompt." : "ℹ️ No active prompt to cancel.");
});

bot.command("status", async (ctx) => {
  const [st, hbVet, hbExec, hbSnipe] = await Promise.all([
    getSystemStatus(),
    redis.get("hb:bot2:vet").catch(() => null),
    redis.get("hb:bot3:exec").catch(() => null),
    redis.get("hb:bot4:snipe").catch(() => null),
  ]);
  const latest = st.latestSnapshotAt ? st.latestSnapshotAt.toISOString().replace("T", " ").slice(0, 19) + " UTC" : "None";
  const fmtHb = (iso: string | null) => {
    if (!iso) return "offline";
    const sec = Math.max(0, Math.round((Date.now() - new Date(iso).getTime()) / 1000));
    return `${sec}s ago`;
  };
  await ctx.reply(
    [
      "📊 <b>Stage 1 Recorder &amp; Worker Status</b>",
      "",
      `• Total snapshots: ${st.totalSnapshots.toLocaleString("en-US")}`,
      `• 1-min intervals: ${st.intervalsRecorded.toLocaleString("en-US")}`,
      `• Real migrations caught: ${st.realMigrations}`,
      `• Actively tracking (6h): ${st.activelyTracking}`,
      `• Gatekeeper qualified: ${st.gatekeeperQualifiedTokens}`,
      `• Latest snapshot: <code>${esc(latest)}</code>`,
      `• Workers: vet=${fmtHb(hbVet)} | exec=${fmtHb(hbExec)} | snipe=${fmtHb(hbSnipe)}`,
      `• Gatekeeper min liq: $${config.minLiquidityUsd.toLocaleString("en-US")}`,
      `• Mode: <code>${config.executionMode.toUpperCase()}</code>`,
    ].join("\n"),
    HTML
  );
});

const riskStore = new RiskEngineStore(dbPool);

bot.command("risk", async (ctx) => {
  const raw = (ctx.match || "").trim();
  const [sub, ...rest] = raw ? raw.split(/\s+/) : ["status"];
  const mode = config.executionMode;
  const [state, pnl, openPositions] = await Promise.all([
    riskStore.ensureState(mode),
    getPnlBreakdown(mode),
    getOpenPositions(),
  ]);
  const unrealized = computeUnrealizedPnlSol(openPositions.filter((p) => p.mode === mode));
  const equity = Math.max(0.01, state.workingCapitalSol + pnl.all.pnlSol + unrealized - state.totalSweptSol);

  if (sub === "unlock") {
    const note = rest.join(" ").trim();
    if (!note) {
      await ctx.reply("Usage: <code>/risk unlock &lt;operator note&gt;</code>", HTML);
      return;
    }
    const next = await riskStore.unlockKillSwitch(mode, `tg:${note}`, equity);
    await ctx.reply(
      `✅ <b>Risk Unlocked</b> (<code>${mode.toUpperCase()}</code>)\n` +
        `• Watermarks re-baselined to <b>${equity.toFixed(4)} SOL</b> (peak=${next.peakEquitySol.toFixed(4)})`,
      HTML
    );
    return;
  }

  if (sub === "sweep") {
    const amt = parseAmount(rest[0] || "");
    if (!Number.isFinite(amt) || amt <= 0) {
      await ctx.reply("Usage: <code>/risk sweep &lt;SOL_AMOUNT&gt; [label]</code>", HTML);
      return;
    }
    const label = rest[1] || "cold_storage";
    const next = await riskStore.recordProfitSweep(mode, amt, label);
    await ctx.reply(
      `💰 Recorded profit sweep of <b>${amt.toFixed(4)} SOL</b> (${esc(label)}). Total swept: <b>${next.totalSweptSol.toFixed(4)} SOL</b>.`,
      HTML
    );
    return;
  }

  const peakDdPct = state.peakEquitySol > 0 ? ((state.peakEquitySol - equity) / state.peakEquitySol) * 100 : 0;
  await ctx.reply(
    [
      `🛡️ <b>Risk Engine (${mode.toUpperCase()})</b>`,
      "",
      `• Equity (MTM): <b>${equity.toFixed(4)} SOL</b> (unrealized ${unrealized >= 0 ? "+" : ""}${unrealized.toFixed(4)})`,
      `• Peak Equity: ${state.peakEquitySol.toFixed(4)} SOL (DD: ${peakDdPct.toFixed(2)}%)`,
      `• Day Start: ${state.dayStartEquitySol.toFixed(4)} SOL`,
      `• Kill Switch: ${state.killSwitchActive ? `🚨 <b>ACTIVE</b> (${esc(state.killSwitchReason || "locked")})` : "✅ Clear"}`,
      `• 24h Halt: ${state.haltedUntil && state.haltedUntil.getTime() > Date.now() ? `⏸ Until ${state.haltedUntil.toISOString()}` : "✅ Clear"}`,
      `• Swept Total: ${state.totalSweptSol.toFixed(4)} SOL`,
      "",
      `<i>Commands: /risk unlock &lt;note&gt; · /risk sweep &lt;sol&gt; [label]</i>`,
    ].join("\n"),
    HTML
  );
});

bot.command("shield", async (ctx) => {
  const [modelsRes, predRes] = await Promise.all([
    dbPool.query<{
      model_version: string;
      trained_at: Date;
      status: string;
      train_samples: number;
      oos_samples: number;
      metrics: Record<string, { oos_auc?: number; oos_brier?: number }>;
      deltas: {
        avg_oos_auc_delta?: number | null;
        avg_oos_brier_delta?: number | null;
      } | null;
      cadence_hours: number | null;
    }>(`
      SELECT model_version, trained_at, status, train_samples, oos_samples, metrics, deltas, cadence_hours
      FROM shield_models
      ORDER BY trained_at DESC
      LIMIT 6
    `),
    dbPool.query<{ total: number; pre_entry: number; mid_trade: number }>(`
      SELECT
        count(*)::int AS total,
        count(*) FILTER (WHERE context = 'pre_entry')::int AS pre_entry,
        count(*) FILTER (WHERE context = 'mid_trade')::int AS mid_trade
      FROM shield_predictions
    `),
  ]);

  const rows = modelsRes.rows;
  const champ = rows.find((r) => r.status === "champion") || rows[0];
  if (!champ) {
    await ctx.reply("🧠 No Predictive Shield models trained yet. Run <code>python -m packages.shield.trainer</code>.", HTML);
    return;
  }
  const m = champ.metrics || {};
  const preds = predRes.rows[0] || { total: 0, pre_entry: 0, mid_trade: 0 };
  const promoted = rows.filter((r) => r.status === "champion" || r.status === "retired").length;
  const dStr =
    champ.deltas?.avg_oos_auc_delta !== undefined && champ.deltas?.avg_oos_auc_delta !== null
      ? ` (ΔAUC ${champ.deltas.avg_oos_auc_delta >= 0 ? "+" : ""}${champ.deltas.avg_oos_auc_delta})`
      : "";

  await ctx.reply(
    [
      `🧠 <b>Predictive Shield Self-Learning</b>`,
      "",
      `• Active Champion: <code>${esc(champ.model_version)}</code>${esc(dStr)}`,
      `• Train / OOS: ${champ.train_samples} / ${champ.oos_samples} samples`,
      `• OOS AUCs: rug=<b>${m.is_rug?.oos_auc ?? "-"}</b> | dump5m=<b>${m.is_dump_5m?.oos_auc ?? "-"}</b> | win2x=<b>${m.is_winner_2x?.oos_auc ?? "-"}</b>`,
      `• Cadence: every 24h | Recent runs: ${rows.length} (promoted: ${promoted})`,
      `• Live telemetry: ${preds.total} scores (pre=${preds.pre_entry}, mid=${preds.mid_trade})`,
    ].join("\n"),
    HTML
  );
});

bot.command("quote", async (ctx) => {
  const args = (ctx.match || "").trim().split(/\s+/);
  if (!args[0]) {
    await ctx.reply("Usage: <code>/quote &lt;CA or URL&gt; [SOL_AMOUNT]</code>", HTML);
    return;
  }
  const solAmt = parseAmount(args[1] || "0.1");
  if (!Number.isFinite(solAmt) || solAmt <= 0) {
    await ctx.reply("❌ Invalid SOL amount.");
    return;
  }
  const token = await resolveToken(args[0]);
  if (!token) {
    await ctx.reply("❌ Could not extract a valid Solana address from input.");
    return;
  }
  try {
    const quote = await getJupiterBuyQuote(token.mint, solAmt);
    const impact = Number(quote.priceImpactPct || 0) * 100;
    const ok = impact <= config.maxSlippageBps / 100;
    await ctx.reply(
      [
        `<b>Jupiter quote — ${esc(token.symbol)}</b>`,
        `• In: ${solAmt} SOL`,
        `• Est. raw out: <code>${esc(quote.outAmount)}</code>`,
        `• Price impact: ${impact.toFixed(3)}% ${ok ? "✅" : `🛑 exceeds ${(config.maxSlippageBps / 100).toFixed(1)}% cap`}`,
      ].join("\n"),
      HTML
    );
  } catch (err) {
    await ctx.reply(`❌ Quote error: ${esc((err as Error).message)}`, HTML);
  }
});

bot.command("vet", async (ctx) => {
  const text = (ctx.match || "").trim();
  if (!text) {
    await ctx.reply("Usage: <code>/vet &lt;CA, DexScreener URL, or tweet&gt;</code>", HTML);
    return;
  }
  await handleVetText(ctx, text);
});

bot.command("limit", async (ctx) => {
  const chatId = cid(ctx);
  const args = (ctx.match || "").trim().split(/\s+/).filter(Boolean);
  const sub = (args[0] || "").toLowerCase();

  if (sub === "buy" && args.length >= 3) {
    const token = await resolveToken(args[1]);
    if (!token) {
      await ctx.reply("❌ Could not resolve Solana token.");
      return;
    }
    const target = parsePriceOrPct(args[2], token.priceUsd);
    if (!target) {
      await ctx.reply("❌ Invalid target. Use e.g. <code>-20%</code> or <code>0.00015</code>.", HTML);
      return;
    }
    const solAmt = Math.min(config.maxTradeSol, Math.max(0.01, parseAmount(args[3] || "0.1") || 0.1));
    const settings = await getBotSettings(chatId);
    const ord = await createLimitOrder({
      chatId,
      mintAddress: token.mint,
      poolAddress: token.poolAddress,
      symbol: token.symbol,
      venue: token.venue,
      orderType: "BUY_DIP",
      targetPriceUsd: target,
      solAmount: solAmt,
      slippageBps: settings.slippageBps,
      notes: "Created via /limit buy",
    });
    await ctx.reply(
      `🎯 <b>BUY_DIP #${ord.id}</b> <b>${esc(token.symbol)}</b>: buy <b>${solAmt} SOL</b> when price ≤ <b>${fmtPrice(target)}</b> (now ${fmtPrice(token.priceUsd)}). Gatekeeper is re-checked at trigger.`,
      HTML
    );
    return;
  }

  if ((sub === "tp" || sub === "sl") && args.length >= 3) {
    const posId = Number(args[1]);
    const pos = Number.isInteger(posId) ? await getPositionById(posId) : null;
    if (!pos || pos.status !== "open") {
      await ctx.reply(`❌ Open position #${esc(args[1])} not found.`, HTML);
      return;
    }
    if (pos.strategy === CONTROL_STRATEGY) {
      await ctx.reply(`🔒 Position #${pos.id} is on control arm <code>${CONTROL_STRATEGY}</code> and cannot have limit exits.`, HTML);
      return;
    }
    const ref = pos.lastPriceUsd || pos.entryPriceUsd;
    const target = parsePriceOrPct(args[2], ref);
    if (!target) {
      await ctx.reply("❌ Invalid target. Use <code>+50%</code>, <code>-20%</code> or a USD price.", HTML);
      return;
    }
    const sellPct = Math.min(100, Math.max(1, parseAmount(args[3] || "100") || 100));
    const settings = await getBotSettings(chatId);
    const orderType = sub === "tp" ? "TAKE_PROFIT" : "STOP_LOSS";
    const ord = await createLimitOrder({
      chatId,
      mintAddress: pos.mintAddress,
      poolAddress: pos.poolAddress,
      symbol: pos.symbol,
      venue: pos.venue,
      orderType,
      targetPriceUsd: target,
      sellPct,
      positionId: pos.id,
      slippageBps: settings.slippageBps,
      notes: `Created via /limit ${sub}`,
    });
    await ctx.reply(
      `🎯 <b>${orderType} #${ord.id}</b> on <b>#${pos.id} ${esc(pos.symbol)}</b>: sell <b>${sellPct}%</b> at <b>${fmtPrice(target)}</b> (now ${fmtPrice(ref)}).`,
      HTML
    );
    return;
  }

  await ctx.reply(
    [
      "🎯 <b>Limit orders</b>",
      "• <code>/limit buy &lt;CA&gt; &lt;-20%|price&gt; [SOL]</code>",
      "• <code>/limit tp &lt;posId&gt; &lt;+50%|price&gt; [sell%]</code>",
      "• <code>/limit sl &lt;posId&gt; &lt;-20%|price&gt; [sell%]</code>",
      "• /orders — view and cancel",
    ].join("\n"),
    HTML
  );
});

bot.command("watch", async (ctx) => {
  const chatId = cid(ctx);
  const args = (ctx.match || "").trim().split(/\s+/).filter(Boolean);
  if (args.length === 0) {
    await ctx.reply("Usage: <code>/watch &lt;CA or URL&gt; [alertAboveUsd] [alertBelowUsd]</code>", HTML);
    return;
  }
  const token = await resolveToken(args[0]);
  if (!token) {
    await ctx.reply("❌ Could not resolve Solana token.");
    return;
  }
  const above = args[1] ? Number(args[1].replace(/^\$/, "")) : null;
  const below = args[2] ? Number(args[2].replace(/^\$/, "")) : null;
  await upsertWatchlistItem({
    chatId,
    mintAddress: token.mint,
    symbol: token.symbol,
    poolAddress: token.poolAddress,
    venue: token.venue,
    alertAboveUsd: above && Number.isFinite(above) && above > 0 ? above : null,
    alertBelowUsd: below && Number.isFinite(below) && below > 0 ? below : null,
    addedPriceUsd: token.priceUsd,
  });
  await ctx.reply(
    `👁 Watching <b>${esc(token.symbol)}</b> @ ${fmtPrice(token.priceUsd)}` +
      `${above ? `\n• Alert above ${fmtPrice(above)}` : ""}${below ? `\n• Alert below ${fmtPrice(below)}` : ""}`,
    HTML
  );
});

bot.command("copy", async (ctx) => {
  const chatId = cid(ctx);
  const args = (ctx.match || "").trim().split(/\s+/).filter(Boolean);
  const sub = (args[0] || "").toLowerCase();

  if (sub === "add" && args.length >= 2) {
    const addr = args[1];
    if (!isValidSolanaPublicKey(addr)) {
      await ctx.reply("❌ Invalid Solana wallet address.");
      return;
    }
    const label = (args[2] || addr.slice(0, 8)).slice(0, 64);
    const third = (args[3] || "off").toLowerCase();
    const copySol = third === "off" || third === "false" ? 0 : parseAmount(third);
    const copyEnabled = Number.isFinite(copySol) && copySol > 0;
    const saved = await upsertWatchedWallet({
      chatId,
      walletAddress: addr,
      label,
      copyBuyEnabled: copyEnabled,
      copySolAmount: copyEnabled ? Math.min(config.maxTradeSol, Math.max(0.01, copySol)) : 0.1,
    });
    await ctx.reply(
      `🐋 Tracking <b>${esc(saved.label)}</b> <code>${esc(saved.walletAddress)}</code>\n• Copy-buy: ${
        saved.copyBuyEnabled ? `✅ ${saved.copySolAmount} SOL (Gatekeeper-gated)` : "alerts only"
      }`,
      HTML
    );
    return;
  }

  if ((sub === "rm" || sub === "remove") && args[1]) {
    const ok = await removeWatchedWallet(chatId, args[1]);
    await ctx.reply(ok ? `🗑 Removed <code>${esc(args[1])}</code>.` : "❌ Wallet not found in your tracker.", HTML);
    return;
  }

  await showView(ctx, await copyView(chatId), "send");
});

// ---------------------------------------------------------------------------
// Text input: token paste, or the reply to a pending prompt
// ---------------------------------------------------------------------------

async function handlePromptReply(ctx: Context, chatId: string, prompt: PendingPrompt, text: string): Promise<void> {
  const amount = parseAmount(text);

  if (prompt.kind === "custom_buy") {
    const stored = await loadTokenSession(prompt.mint);
    if (!stored) {
      await ctx.reply("⚠️ Token session expired — paste the CA again.");
      return;
    }
    if (!Number.isFinite(amount) || amount <= 0 || amount > config.maxTradeSol) {
      await ctx.reply(`❌ Amount must be > 0 and ≤ ${config.maxTradeSol} SOL (RULES.md cap).`);
      return;
    }
    if (!(await claimOnce(`buy:${chatId}:${prompt.mint}:${amount}`, 5))) return;
    const { session, reaudited } = await ensureFreshAudit(stored);
    if (!session.report.passed) {
      await ctx.reply(`🛑 Buy blocked — Gatekeeper no longer passes${reaudited ? " (re-audited)" : ""}: ${esc(session.report.failures.join("; "))}`, HTML);
      return;
    }
    const settings = await getBotSettings(chatId);
    const bought = await queueCheckedBuy(chatId, session, amount, settings, `Manual custom buy (${amount} SOL) after Gatekeeper pass`);
    await ctx.reply(`📤 Queued <b>${bought} SOL</b> buy of <b>${esc(session.token.symbol)}</b> (${config.executionMode.toUpperCase()}).`, HTML);
    return;
  }

  if (prompt.kind === "dip_buy") {
    const session = await loadTokenSession(prompt.mint);
    if (!session) {
      await ctx.reply("⚠️ Token session expired — paste the CA again.");
      return;
    }
    const parts = text.trim().split(/\s+/);
    const target = parsePriceOrPct(parts[0], session.token.priceUsd);
    if (!target) {
      await ctx.reply("❌ Invalid dip target. Reply e.g. <code>-20%</code>, <code>-30% 0.1</code> or <code>0.00012</code>.", HTML);
      return;
    }
    const settings = await getBotSettings(chatId);
    const solAmt = parts[1]
      ? Math.min(config.maxTradeSol, Math.max(MIN_BUY_SOL, parseAmount(parts[1]) || settings.autoBuySol))
      : settings.autoBuySol;
    const ord = await createLimitOrder({
      chatId,
      mintAddress: session.token.mint,
      poolAddress: session.token.poolAddress,
      symbol: session.token.symbol,
      venue: session.token.venue,
      orderType: "BUY_DIP",
      targetPriceUsd: target,
      solAmount: solAmt,
      slippageBps: settings.slippageBps,
      notes: "Created from card Dip Buy prompt",
    });
    await ctx.reply(
      `🎯 <b>Dip Buy #${ord.id}</b> <b>${esc(session.token.symbol)}</b>: ${solAmt} SOL @ ≤ <b>${fmtPrice(target)}</b> (Gatekeeper re-checked at trigger).`,
      HTML
    );
    return;
  }

  if (prompt.kind === "custom_sell") {
    const pos = await getPositionById(prompt.positionId);
    if (!pos || pos.status !== "open" || pos.strategy === CONTROL_STRATEGY) {
      await ctx.reply("❌ Position is closed, missing, or locked.");
      return;
    }
    if (!Number.isFinite(amount) || amount <= 0 || amount > 100) {
      await ctx.reply("❌ Reply with a percentage between 1 and 100.");
      return;
    }
    const pct = Math.min(100, Math.max(1, Math.round(amount)));
    if (!(await claimOnce(`sell:${chatId}:${pos.id}:${pct}`, 4))) return;
    await queueSell(chatId, pos, pct, `Telegram custom Sell ${pct}% on #${pos.id}`, await getBotSettings(chatId));
    await ctx.reply(`💸 Queued sell <b>${pct}%</b> of <b>${esc(pos.symbol)}</b> (#${pos.id}). Result will follow.`, HTML);
    return;
  }

  if (prompt.kind === "set_autobuy_sol") {
    if (!Number.isFinite(amount) || amount < MIN_BUY_SOL || amount > config.maxTradeSol) {
      await ctx.reply(`❌ Auto-Buy size must be between ${MIN_BUY_SOL} and ${config.maxTradeSol} SOL.`);
      return;
    }
    await showView(ctx, settingsView(await updateBotSettings(chatId, { autoBuySol: amount })), "send");
    return;
  }

  if (prompt.kind === "set_buy_presets") {
    const nums = text
      .split(/[,\s]+/)
      .map(parseAmount)
      .filter((n) => Number.isFinite(n) && n > 0 && n <= config.maxTradeSol)
      .slice(0, 4);
    if (nums.length === 0) {
      await ctx.reply(`❌ Provide 1-4 comma-separated values ≤ ${config.maxTradeSol} SOL (e.g. <code>0.05, 0.1, 0.25, 0.5</code>).`, HTML);
      return;
    }
    await showView(ctx, settingsView(await updateBotSettings(chatId, { buyPresetsSol: nums })), "send");
  }
}

bot.on("message:text", async (ctx) => {
  const text = ctx.message.text;
  if (text.startsWith("/")) return;
  const chatId = cid(ctx);

  // A pasted token always wins over a stale prompt, so prompts can never swallow a new CA.
  if (extractCandidate(text) !== null) {
    await clearPrompt(chatId);
    await handleVetText(ctx, text);
    return;
  }
  const prompt = await takePrompt(chatId);
  if (prompt) await handlePromptReply(ctx, chatId, prompt, text);
});

// ---------------------------------------------------------------------------
// Callbacks
// ---------------------------------------------------------------------------

const arg = (ctx: Context, i: number): string => (ctx.callbackQuery?.data ?? "").split(":")[i] ?? "";

bot.callbackQuery("prm:cancel", async (ctx) => {
  await clearPrompt(cid(ctx));
  await ack(ctx, "Cancelled.");
  await ctx.editMessageText("✅ Prompt cancelled.").catch(() => {});
});

bot.callbackQuery(/^noop:/, (ctx) => ack(ctx, `Control arm ${CONTROL_STRATEGY} is locked by PROTOCOL.md.`, true));

// --- main menu -------------------------------------------------------------

bot.callbackQuery(/^menu:/, async (ctx) => {
  await ack(ctx);
  const chatId = cid(ctx);
  switch (arg(ctx, 1)) {
    case "pos": return showPositions(ctx, "send");
    case "wallet": return showWallet(ctx, "send", true);
    case "pnl": return showPnl(ctx);
    case "hist": return showHistory(ctx);
    case "trend": return showTrending(ctx, true, "send");
    case "new": return showNew(ctx, "send");
    case "orders": return showView(ctx, await ordersView(chatId), "send");
    case "watch": return showView(ctx, await watchlistView(chatId), "send");
    case "copy": return showView(ctx, await copyView(chatId), "send");
    case "settings": return showView(ctx, settingsView(await getBotSettings(chatId)), "send");
    case "panic": return showPanicConfirm(ctx);
  }
});

bot.callbackQuery(/^trend:/, async (ctx) => {
  await ack(ctx);
  await showTrending(ctx, arg(ctx, 1) !== "all", "edit");
});
bot.callbackQuery("newr", async (ctx) => {
  await ack(ctx);
  await showNew(ctx, "edit");
});
bot.callbackQuery("walletr", async (ctx) => {
  await ack(ctx, "Refreshing…");
  await showWallet(ctx, "edit", true);
});

// --- positions -------------------------------------------------------------

bot.callbackQuery("posl", async (ctx) => {
  await ack(ctx);
  await showPositions(ctx, "edit");
});
bot.callbackQuery(/^pos:/, async (ctx) => {
  await ack(ctx);
  await showPosition(ctx, Number(arg(ctx, 1)), "edit");
});
bot.callbackQuery(/^posr:/, async (ctx) => {
  await ack(ctx, "Refreshed.");
  await showPosition(ctx, Number(arg(ctx, 1)), "edit");
});
bot.callbackQuery(/^posc:/, async (ctx) => {
  await ack(ctx, "Rendering chart…");
  const pos = await getPositionById(Number(arg(ctx, 1)));
  if (!pos) {
    await ctx.reply("❌ Position not found.");
    return;
  }
  await sendTokenChart(ctx, pos.mintAddress, pos.symbol, pos.lastPriceUsd, pos);
});
bot.callbackQuery(/^posm:/, async (ctx) => {
  await ack(ctx);
  const mint = arg(ctx, 1);
  const mine = (await getOpenPositions()).filter((p) => p.mintAddress === mint);
  if (mine.length === 1) await showPosition(ctx, mine[0].id, "send");
  else await showPositions(ctx, "send");
});

bot.callbackQuery(/^sell:/, async (ctx) => {
  const chatId = cid(ctx);
  const pos = await loadSellable(ctx, Number(arg(ctx, 1)));
  if (!pos) return;
  const pct = Math.min(100, Math.max(1, Number(arg(ctx, 2) || "100")));
  if (!(await claimOnce(`sell:${chatId}:${pos.id}:${pct}`, 4))) {
    await ack(ctx, "Already queued — hold on…");
    return;
  }
  await queueSell(chatId, pos, pct, `Telegram button Sell ${pct}% on #${pos.id}`, await getBotSettings(chatId));
  await ack(ctx, `⏳ Sell ${pct}% queued`);
  await showPosition(ctx, pos.id, "edit", `⏳ <b>Sell ${pct}%</b> queued (${config.executionMode.toUpperCase()}) — result will follow.`);
});

bot.callbackQuery(/^sini:/, async (ctx) => {
  const chatId = cid(ctx);
  const pos = await loadSellable(ctx, Number(arg(ctx, 1)));
  if (!pos) return;
  const r = sellInitialPct(pos);
  if (!r.ok) {
    await ack(ctx, sellInitialMessage(r), true);
    return;
  }
  if (!(await claimOnce(`sell:${chatId}:${pos.id}:${r.pct}`, 4))) {
    await ack(ctx, "Already queued — hold on…");
    return;
  }
  await queueSell(chatId, pos, r.pct, `Telegram Sell Initial (${r.pct}%) on #${pos.id}`, await getBotSettings(chatId));
  await ack(ctx, `⏳ Selling ${r.pct}% to recover initial`);
  await showPosition(ctx, pos.id, "edit", `🏦 <b>Sell Initial</b>: ${r.pct}% queued — you'll be holding a free bag.`);
});

bot.callbackQuery(/^sellx:/, async (ctx) => {
  const pos = await loadSellable(ctx, Number(arg(ctx, 1)));
  if (!pos) return;
  await setPrompt(cid(ctx), { kind: "custom_sell", positionId: pos.id });
  await ack(ctx, "Reply with a percentage");
  await ctx.reply(`✏️ Reply with the <b>% of ${esc(pos.symbol)}</b> to sell (1-100). Expires in 2 min.`, {
    ...HTML,
    reply_markup: new InlineKeyboard().text("Cancel", "prm:cancel"),
  });
});

bot.callbackQuery(/^padd:/, async (ctx) => {
  const chatId = cid(ctx);
  const pos = await loadSellable(ctx, Number(arg(ctx, 1)));
  if (!pos) return;
  const addSol = Math.min(0.1, config.maxTradeSol);
  if (!(await claimOnce(`padd:${chatId}:${pos.id}`, 6))) {
    await ack(ctx, "Already queued — hold on…");
    return;
  }
  await ack(ctx, "Re-auditing…");
  const resolved = await resolveToken(pos.mintAddress);
  if (!resolved) {
    await ctx.reply("❌ Token resolution failed.");
    return;
  }
  const session = await auditToSession(resolved);
  if (!session.report.passed) {
    await ctx.reply(`🛑 Scale-in blocked for <b>${esc(pos.symbol)}</b>: ${esc(session.report.failures.join("; "))}`, HTML);
    return;
  }
  await queueCheckedBuy(chatId, session, addSol, await getBotSettings(chatId), `Scale-in +${addSol} SOL from position #${pos.id}`);
  await showPosition(ctx, pos.id, "edit", `➕ <b>+${addSol} SOL</b> scale-in queued.`);
});

bot.callbackQuery(/^(tp|sl):/, async (ctx) => {
  const chatId = cid(ctx);
  const kind = arg(ctx, 0) as "tp" | "sl";
  const pos = await loadSellable(ctx, Number(arg(ctx, 1)));
  if (!pos) return;
  const pct = Number(arg(ctx, 2) || (kind === "tp" ? "50" : "15"));
  const ref = pos.lastPriceUsd || pos.entryPriceUsd;
  const target = kind === "tp" ? ref * (1 + pct / 100) : ref * Math.max(0.01, 1 - pct / 100);
  if (!(await claimOnce(`lim:${chatId}:${pos.id}:${kind}:${pct}`, 4))) {
    await ack(ctx, "Already set.");
    return;
  }
  const ord = await createLimitOrder({
    chatId,
    mintAddress: pos.mintAddress,
    poolAddress: pos.poolAddress,
    symbol: pos.symbol,
    venue: pos.venue,
    orderType: kind === "tp" ? "TAKE_PROFIT" : "STOP_LOSS",
    targetPriceUsd: target,
    sellPct: 100,
    positionId: pos.id,
    slippageBps: (await getBotSettings(chatId)).slippageBps,
    notes: `Quick ${kind.toUpperCase()} ${pct}% button`,
  });
  await ack(ctx, `${kind.toUpperCase()} #${ord.id} set`);
  await showPosition(ctx, pos.id, "edit", `🎯 <b>${ord.orderType} #${ord.id}</b> set @ <b>${fmtPrice(target)}</b> (${kind === "tp" ? "+" : "-"}${pct}%).`);
});

// --- orders / watchlist / copy --------------------------------------------

bot.callbackQuery(/^ordc:/, async (ctx) => {
  const ok = await cancelLimitOrder(Number(arg(ctx, 1)), cid(ctx));
  await ack(ctx, ok ? "Order cancelled." : "Order already closed.");
  await showView(ctx, await ordersView(cid(ctx)), "edit");
});

bot.callbackQuery(/^unw:/, async (ctx) => {
  const ok = await removeWatchlistItem(cid(ctx), arg(ctx, 1));
  await ack(ctx, ok ? "Removed from watchlist." : "Already removed.");
  await showView(ctx, await watchlistView(cid(ctx)), "edit");
});

bot.callbackQuery(/^cprm:/, async (ctx) => {
  const ok = await removeWatchedWallet(cid(ctx), arg(ctx, 1));
  await ack(ctx, ok ? "Wallet removed." : "Already removed.");
  await showView(ctx, await copyView(cid(ctx)), "edit");
});

bot.callbackQuery(/^cptog:/, async (ctx) => {
  const chatId = cid(ctx);
  const target = (await getWatchedWallets(chatId)).find((w) => w.walletAddress === arg(ctx, 1));
  if (!target) {
    await ack(ctx, "Wallet not found.");
    return;
  }
  const next = await upsertWatchedWallet({
    chatId,
    walletAddress: target.walletAddress,
    label: target.label,
    copyBuyEnabled: !target.copyBuyEnabled,
    copySolAmount: target.copySolAmount,
    lastSignature: target.lastSignature,
  });
  await ack(ctx, `${next.label} copy-buy ${next.copyBuyEnabled ? "ON" : "OFF"}`);
  await showView(ctx, await copyView(chatId), "edit");
});

// --- panic -----------------------------------------------------------------

bot.callbackQuery(/^panic:/, async (ctx) => {
  const chatId = cid(ctx);
  if (arg(ctx, 1) === "cancel") {
    await ack(ctx, "Panic sell cancelled.");
    await ctx.editMessageText("Cancelled panic liquidation.").catch(() => {});
    return;
  }
  // One confirm per 30s: a double-tap must not queue every sell twice.
  if (!(await claimOnce(`panic:${chatId}`, 30))) {
    await ack(ctx, "Panic already queued.");
    return;
  }
  const sellable = (await getOpenPositions()).filter((p) => p.strategy !== CONTROL_STRATEGY);
  const settings = await getBotSettings(chatId);
  for (const p of sellable) await queueSell(chatId, p, 100, `PANIC_SELL from Telegram on #${p.id}`, settings);
  await ack(ctx, `Queued ${sellable.length} panic sells`);
  await ctx
    .editMessageText(
      `🚨 Queued immediate 100% liquidation for <b>${sellable.length}</b> position(s). Control arm (<code>${CONTROL_STRATEGY}</code>) untouched.`,
      HTML
    )
    .catch(() => {});
});

// --- settings --------------------------------------------------------------

bot.callbackQuery(/^cset:/, async (ctx) => {
  const chatId = cid(ctx);
  const field = arg(ctx, 1);
  const val = arg(ctx, 2);
  const current = await getBotSettings(chatId);

  const apply = async (partial: Partial<BotSettings>, toast: string): Promise<void> => {
    const updated = await updateBotSettings(chatId, partial);
    await ack(ctx, toast);
    await showView(ctx, settingsView(updated), "edit");
  };

  if (field === "autobuy") return apply({ autoBuyEnabled: !current.autoBuyEnabled }, `Auto-Buy ${!current.autoBuyEnabled ? "ENABLED" : "DISABLED"}`);
  if (field === "slip") return apply({ slippageBps: Number(val) }, `Slippage set to ${Number(val) / 100}%`);
  if (field === "tip") return apply({ jitoTipSol: Number(val) }, `Jito tip set to ${val} SOL`);
  if (field === "tp") return apply({ defaultTpPct: val === "off" ? null : Number(val) }, "Default TP updated");
  if (field === "sl") return apply({ defaultSlPct: val === "off" ? null : Number(val) }, "Default SL updated");
  if (field === "autosol") {
    await setPrompt(chatId, { kind: "set_autobuy_sol" });
    await ack(ctx, "Reply with Auto-Buy SOL amount");
    await ctx.reply(`✏️ Reply with Auto-Buy SOL size (max ${config.maxTradeSol}):`, {
      reply_markup: new InlineKeyboard().text("Cancel", "prm:cancel"),
    });
    return;
  }
  if (field === "buypresets") {
    await setPrompt(chatId, { kind: "set_buy_presets" });
    await ack(ctx, "Reply with comma-separated presets");
    await ctx.reply(`✏️ Reply with 1-4 buy presets in SOL (e.g. <code>0.05, 0.1, 0.25, 0.5</code>, max ${config.maxTradeSol}):`, {
      ...HTML,
      reply_markup: new InlineKeyboard().text("Cancel", "prm:cancel"),
    });
  }
});

// --- token card actions ----------------------------------------------------

/** Loads the card session for a button; answers the callback if it expired. */
async function sessionFor(ctx: Context, mint: string): Promise<TokenSession | null> {
  const s = await loadTokenSession(mint);
  if (!s) await ack(ctx, "Session expired — paste the CA again.", true);
  return s;
}

bot.callbackQuery(/^open:/, async (ctx) => {
  await ack(ctx, "Loading…");
  const token = await resolveToken(arg(ctx, 1));
  if (!token) {
    await ctx.reply("❌ Could not resolve that token.");
    return;
  }
  await runCardFlow(ctx, token);
});

bot.callbackQuery(/^why:/, async (ctx) => {
  const s = await sessionFor(ctx, arg(ctx, 1));
  if (!s) return;
  const reasons = s.report.failures.length ? s.report.failures.join(" • ") : "Gatekeeper did not pass.";
  await ack(ctx, `Buys are Gatekeeper-gated (RULES.md): ${reasons}`.slice(0, 195), true);
});

bot.callbackQuery(/^ref:/, async (ctx) => {
  const mint = arg(ctx, 1);
  await ack(ctx, "Refreshing…");
  const fresh = await resolveToken(mint);
  if (!fresh) return;
  const session = await auditToSession(fresh);
  const msg = ctx.callbackQuery.message;
  const isLive = msg ? liveCards.has(liveKey(msg.chat.id, msg.message_id)) : false;
  await showView(ctx, await buildCard(session, cid(ctx), { live: isLive }), "edit");
});

bot.callbackQuery(/^live:/, async (ctx) => {
  const mint = arg(ctx, 1);
  const msg = ctx.callbackQuery.message;
  if (!msg) {
    await ack(ctx);
    return;
  }
  const key = liveKey(msg.chat.id, msg.message_id);
  const s = await sessionFor(ctx, mint);
  if (!s) return;
  if (stopLive(key)) {
    await ack(ctx, "Live updates stopped.");
    await showView(ctx, await buildCard(s, cid(ctx), { live: false }), "edit");
    return;
  }
  startLive(msg.chat.id, msg.message_id, mint);
  await ack(ctx, "🔴 Live for ~2 min");
  await showView(ctx, await buildCard(s, cid(ctx), { live: true }), "edit");
});

bot.callbackQuery(/^wat:/, async (ctx) => {
  const s = await sessionFor(ctx, arg(ctx, 1));
  if (!s) return;
  await upsertWatchlistItem({
    chatId: cid(ctx),
    mintAddress: s.token.mint,
    symbol: s.token.symbol,
    poolAddress: s.token.poolAddress,
    venue: s.token.venue,
    addedPriceUsd: s.token.priceUsd,
  });
  await ack(ctx, `Added ${s.token.symbol} to watchlist`);
});

bot.callbackQuery(/^track:/, async (ctx) => {
  const s = await sessionFor(ctx, arg(ctx, 1));
  if (!s) return;
  const inserted = await trackTokenInRecorder(s.token);
  await ack(ctx, inserted ? `Tracking ${s.token.symbol} for 6h` : `${s.token.symbol} is already tracked`);
});

bot.callbackQuery(/^chart:/, async (ctx) => {
  const mint = arg(ctx, 1);
  await ack(ctx, "Rendering chart…");
  const s = await loadTokenSession(mint).catch(() => null);
  const open = await getOpenPositions().catch((): OpenPositionState[] => []);
  const pos = open.find((p) => p.mintAddress === mint);
  await sendTokenChart(ctx, mint, s?.token.symbol, s?.token.priceUsd, pos);
});

bot.callbackQuery(/^buyc:/, async (ctx) => {
  const mint = arg(ctx, 1);
  const s = await sessionFor(ctx, mint);
  if (!s) return;
  if (!s.report.passed) {
    await ack(ctx, "Blocked by Gatekeeper (RULES.md).", true);
    return;
  }
  await setPrompt(cid(ctx), { kind: "custom_buy", mint });
  await ack(ctx, "Reply with SOL amount");
  await ctx.reply(`✏️ Reply with the SOL amount to buy <b>${esc(s.token.symbol)}</b> (max ${config.maxTradeSol}). Expires in 2 min.`, {
    ...HTML,
    reply_markup: new InlineKeyboard().text("Cancel", "prm:cancel"),
  });
});

bot.callbackQuery(/^dip:/, async (ctx) => {
  const mint = arg(ctx, 1);
  const s = await sessionFor(ctx, mint);
  if (!s) return;
  await setPrompt(cid(ctx), { kind: "dip_buy", mint });
  await ack(ctx, "Reply with target");
  await ctx.reply(
    `🎯 Reply with a dip target for <b>${esc(s.token.symbol)}</b> (now ${fmtPrice(s.token.priceUsd)}).\nExamples: <code>-20%</code> · <code>-30% 0.1</code> · <code>0.00012</code>`,
    { ...HTML, reply_markup: new InlineKeyboard().text("Cancel", "prm:cancel") }
  );
});

bot.callbackQuery(/^buy:/, async (ctx) => {
  const chatId = cid(ctx);
  const mint = arg(ctx, 1);
  const amt = Number(arg(ctx, 2) || "0.1");
  const stored = await sessionFor(ctx, mint);
  if (!stored) return;
  if (!stored.report.passed) {
    await ack(ctx, "Blocked by Gatekeeper (RULES.md).", true);
    return;
  }
  if (!Number.isFinite(amt) || amt <= 0) {
    await ack(ctx, "Invalid amount.");
    return;
  }
  // Idempotency: a double-tap or Telegram retry must not queue the same buy twice.
  if (!(await claimOnce(`buy:${chatId}:${mint}:${amt}`, 5))) {
    await ack(ctx, "Already queued — hold on…");
    return;
  }

  const stale = Date.now() - stored.report.checkedAt.getTime() > AUDIT_MAX_AGE_MS;
  if (stale) await ack(ctx, "Re-auditing before buying…");
  const { session } = await ensureFreshAudit(stored);
  if (!session.report.passed) {
    await ack(ctx, "Blocked: Gatekeeper no longer passes.", true);
    await showView(ctx, await buildCard(session, chatId, { note: "🛑 <b>Buy cancelled:</b> the fresh audit failed." }), "edit");
    return;
  }

  const settings = await getBotSettings(chatId);
  const bought = await queueCheckedBuy(chatId, session, amt, settings, `Manual Telegram buy (${amt} SOL) after Gatekeeper pass`);
  await ack(ctx, `⏳ ${bought} SOL buy queued`);
  await showView(
    ctx,
    await buildCard(session, chatId, { note: `⏳ <b>Buy ${bought} SOL</b> queued (${config.executionMode.toUpperCase()}) — fill result will follow.` }),
    "edit"
  );
});

// ---------------------------------------------------------------------------
// Alerts from the executor / vetting workers
// ---------------------------------------------------------------------------

const alertSub = new Redis(config.redisUrl);
alertSub.on("error", (err) => console.warn("[gateway:alerts]", err.message));

async function sendAlert(chatId: string, message: string): Promise<void> {
  try {
    await bot.api.sendMessage(chatId, message, { parse_mode: "Markdown", link_preview_options: { is_disabled: true } });
  } catch (err) {
    // Executor alerts are Markdown; a token name with `_` or `*` makes Telegram reject the entities.
    // Never lose a fill/exit alert over formatting — resend as plain text.
    if (err instanceof GrammyError && /can't parse entities/i.test(err.description)) {
      await bot.api
        .sendMessage(chatId, stripMarkdown(message), { link_preview_options: { is_disabled: true } })
        .catch((e) => console.warn(`[gateway:alerts] plain resend failed for ${chatId}:`, (e as Error).message));
      return;
    }
    console.warn(`[gateway:alerts] Failed to notify chat ${chatId}:`, (err as Error).message);
  }
}

async function startAlertListener(): Promise<void> {
  await alertSub.subscribe("trading_os:alerts");
  alertSub.on("message", async (_channel, raw) => {
    try {
      const { message } = JSON.parse(raw) as { message?: string };
      if (!message) return;
      for (const chatId of config.telegramAllowedChatIds) await sendAlert(chatId, message);
    } catch {
      /* ignore malformed alert payload */
    }
  });
}

const watchdogAlertedAt = new Map<string, number>();
let watchdogTimer: ReturnType<typeof setInterval> | null = null;

function startHeartbeatWatchdog(): void {
  const startedAt = Date.now();
  watchdogTimer = setInterval(async () => {
    // Allow 3 minutes after gateway startup before alerting on missing heartbeats
    if (Date.now() - startedAt < 180_000) return;
    try {
      const [hbExec, hbVet] = await Promise.all([
        redis.get("hb:bot3:exec").catch(() => null),
        redis.get("hb:bot2:vet").catch(() => null),
      ]);
      const now = Date.now();
      const checkWorker = async (name: string, iso: string | null, maxAgeMs: number) => {
        const age = iso ? now - new Date(iso).getTime() : Infinity;
        if (age > maxAgeMs) {
          const last = watchdogAlertedAt.get(name) ?? 0;
          if (now - last >= 15 * 60_000) {
            watchdogAlertedAt.set(name, now);
            const msg = `⚠️ *WATCHDOG*: \`${name}\` heartbeat stale (${iso ? `${Math.round(age / 1000)}s ago` : "missing"}). Check worker health.`;
            for (const chatId of config.telegramAllowedChatIds) await sendAlert(chatId, msg);
          }
        }
      };
      await checkWorker("bot3-exec", hbExec, 5 * 60_000);
      await checkWorker("bot2-vet", hbVet, 5 * 60_000);
    } catch {
      /* ignore transient redis hiccup */
    }
  }, 60_000);
}

// ---------------------------------------------------------------------------
// Lifecycle
// ---------------------------------------------------------------------------

async function start(): Promise<void> {
  console.log(`[gateway] Starting Trading OS Telegram Gateway (mode=${config.executionMode}, minLiq=$${config.minLiquidityUsd})...`);
  await ensureSchema();
  if (config.telegramAllowedChatIds.size === 0) {
    console.warn(
      "[gateway] TELEGRAM_ALLOWED_CHAT_IDS is empty: the bot is LOCKED and only answers /start with your chat ID. Add it to .env and restart."
    );
  }
  await startAlertListener();
  startHeartbeatWatchdog();
  startDashboard();

  try {
    await bot.api.setMyCommands([
      { command: "start", description: "Main menu" },
      { command: "positions", description: "Open positions — sell, sell-initial, TP/SL" },
      { command: "pnl", description: "PnL: 24h / 7d / 30d / all-time" },
      { command: "history", description: "Last closed trades" },
      { command: "wallet", description: "Balances, holdings and total value" },
      { command: "trending", description: "Hot Gatekeeper-qualified tokens" },
      { command: "new", description: "Latest migrations" },
      { command: "orders", description: "Open limit orders" },
      { command: "limit", description: "Create Dip Buy / TP / SL order" },
      { command: "watch", description: "Watch a token with price alerts" },
      { command: "watchlist", description: "Manage watchlist" },
      { command: "copy", description: "Wallet tracker & copy-buy" },
      { command: "quote", description: "Jupiter quote + price impact" },
      { command: "settings", description: "Presets, slippage, tip, auto-buy" },
      { command: "risk", description: "Risk engine MTM status, unlock, sweep" },
      { command: "shield", description: "Predictive Shield self-learning metrics" },
      { command: "status", description: "Recorder & worker health" },
      { command: "panic", description: "Liquidate all non-control positions" },
      { command: "help", description: "All commands" },
    ]);
  } catch (err) {
    console.warn("[gateway] setMyCommands warning:", (err as Error).message);
  }

  if (config.dashboardUrl.startsWith("https://")) {
    // Telegram can be briefly unreachable right at startup (wake from sleep, VPN/DNS settling).
    for (let attempt = 1; attempt <= 4; attempt++) {
      try {
        await bot.api.setChatMenuButton({
          menu_button: { type: "web_app", text: "Dashboard", web_app: { url: config.dashboardUrl } },
        });
        console.log("[gateway] Dashboard menu button set.");
        break;
      } catch (err) {
        const cause = (err as { error?: { cause?: { code?: string; message?: string }; code?: string; message?: string } }).error;
        const detail = cause?.cause?.code || cause?.cause?.message || cause?.code || cause?.message || (err as Error).message;
        console.warn(`[gateway] setChatMenuButton attempt ${attempt}/4 failed: ${detail}`);
        if (attempt < 4) await new Promise((r) => setTimeout(r, 3000 * attempt));
      }
    }
  }
  await bot.start();
}

async function shutdown(): Promise<void> {
  if (watchdogTimer) clearInterval(watchdogTimer);
  for (const key of Array.from(liveCards.keys())) stopLive(key);
  bot.stop();
  await alertSub.quit();
  await closeConnections();
  process.exit(0);
}
process.once("SIGINT", () => void shutdown());
process.once("SIGTERM", () => void shutdown());

start().catch((err) => {
  console.error("[gateway] Fatal error:", err);
  process.exit(1);
});
