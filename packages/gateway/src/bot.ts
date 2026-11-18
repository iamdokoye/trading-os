import { Bot, InlineKeyboard, type Context } from "grammy";
import { Redis } from "ioredis";
import { config } from "./config.js";
import { isValidSolanaPublicKey, resolveToken, type ResolvedToken } from "./parser.js";
import { auditToken, type GatekeeperReport } from "./gatekeeper.js";
import {
  cancelLimitOrder,
  closeConnections,
  createLimitOrder,
  getBotSettings,
  getOpenLimitOrders,
  getOpenPositions,
  getPortfolioSummary,
  getPositionById,
  getSystemStatus,
  getTokenHistoryFromDb,
  getWatchedWallets,
  getWatchlist,
  hasPositionForMint,
  pushToExecQueue,
  pushToPriorityQueue,
  recordManualSocialEvent,
  removeWatchedWallet,
  removeWatchlistItem,
  trackTokenInRecorder,
  updateBotSettings,
  upsertWatchedWallet,
  upsertWatchlistItem,
  type BotSettings,
  type DbTokenHistory,
} from "./db.js";
import type { OpenPositionState } from "./exit_analyzer.js";
import { getJupiterBuyQuote } from "./jito.js";
import { startDashboard } from "./dashboard.js";
import { getConfiguredWalletAddress, getWalletBalances } from "./wallet.js";

if (!config.telegramBotToken) {
  console.error(
    "[gateway] Missing TELEGRAM_BOT_TOKEN in .env.\n" +
      "Create a bot via @BotFather, add TELEGRAM_BOT_TOKEN=<token> to .env, and run `npm start`."
  );
  process.exit(1);
}

const bot = new Bot(config.telegramBotToken);
const CONTROL_STRATEGY = "exp-002-protocol-6h";

// In-memory short-lived cache mapping short key -> ResolvedToken for inline button callbacks
const tokenCache = new Map<string, { token: ResolvedToken; report: GatekeeperReport }>();

type PendingPrompt =
  | { kind: "custom_buy"; key: string }
  | { kind: "dip_buy"; key: string }
  | { kind: "set_autobuy_sol" }
  | { kind: "set_buy_presets" };

const pendingPrompts = new Map<string, PendingPrompt>();

function cacheKey(mint: string): string {
  return mint.slice(0, 12);
}

function fmtUsd(val: number): string {
  if (val >= 1_000_000) return `$${(val / 1_000_000).toFixed(2)}M`;
  if (val >= 1_000) return `$${(val / 1_000).toFixed(1)}k`;
  return `$${val.toFixed(0)}`;
}

function fmtSignedPct(val: number | undefined | null): string {
  if (val === undefined || val === null || !Number.isFinite(val)) return "N/A";
  return `${val >= 0 ? "+" : ""}${val.toFixed(1)}%`;
}

function formatAuditCard(
  token: ResolvedToken,
  report: GatekeeperReport,
  dbHist: DbTokenHistory,
  extraNote?: string
): string {
  const badge = report.passed ? "✅ GATEKEEPER PASS" : "🛑 GATEKEEPER REJECT";
  const authStr =
    report.mintAuthorityRevoked && report.freezeAuthorityRevoked
      ? "Revoked ✅"
      : `Mint:${report.mintAuthorityRevoked ? "✅" : "❌"} Freeze:${report.freezeAuthorityRevoked ? "✅" : "❌"}`;

  const m5 = token.rawPair?.txns?.m5;
  const txStr = m5 ? `${m5.buys ?? 0}B / ${m5.sells ?? 0}S (5m)` : "N/A";
  const pc5 = fmtSignedPct(token.rawPair?.priceChange?.m5);
  const pc1h = fmtSignedPct(token.rawPair?.priceChange?.h1);

  const lines: string[] = [
    `*${badge}* — *${token.symbol}* (${token.name})`,
    `\`${token.mint}\``,
    "",
    `• *Venue:* ${token.venue}${token.isBondingCurve ? " (Bonding Curve)" : ""}`,
    `• *Price:* $${token.priceUsd > 0 ? token.priceUsd.toPrecision(4) : "0"} | 5m: ${pc5} | 1h: ${pc1h}`,
    `• *Liquidity:* ${fmtUsd(token.liquidityUsd)}  |  *FDV:* ${fmtUsd(token.fdvUsd)}`,
    `• *1h Vol:* ${fmtUsd(token.volume1hUsd)}  |  *Txns:* ${txStr} | *Age:* ${report.poolAgeMinutes !== null ? `${report.poolAgeMinutes}m` : "N/A"}`,
    `• *Authorities:* ${authStr}`,
    `• *Top-10 Non-Vault:* ${report.top10ExclVaultPct !== null ? `${report.top10ExclVaultPct}%` : "N/A"} (max ${config.maxTop10ConcentrationPct}%)`,
    `• *RugCheck:* ${report.rugCheck.status === "ok" ? `Score ${report.rugCheck.score ?? "N/A"}` : report.rugCheck.status}`,
  ];

  if (dbHist.isTracked) {
    const ddStr =
      dbHist.drawdownFromPeakPct !== null
        ? ` | Drawdown: -${dbHist.drawdownFromPeakPct.toFixed(1)}%`
        : "";
    lines.push(`• *Trading OS DB:* Tracked (${dbHist.snapshotCount} snaps${ddStr})`);
  } else {
    lines.push(`• *Trading OS DB:* Not yet tracked`);
  }

  if (extraNote) {
    lines.push("", extraNote);
  }

  if (report.failures.length > 0) {
    lines.push("", "*Failures (RULES.md):*");
    for (const f of report.failures) lines.push(`  ❌ ${f}`);
  }

  if (report.warnings.length > 0) {
    lines.push("", "*Warnings:*");
    for (const w of report.warnings) lines.push(`  ⚠️ ${w}`);
  }

  lines.push("", `_Audit latency: ${report.latencyMs}ms | Mode: ${config.executionMode.toUpperCase()}_`);
  return lines.join("\n");
}

function buildActionKeyboard(
  token: ResolvedToken,
  report: GatekeeperReport,
  dbHist: DbTokenHistory,
  settings: BotSettings
) {
  const key = cacheKey(token.mint);
  const kb = new InlineKeyboard();

  // Strictly enforce RULES.md: Only offer buy action buttons if Gatekeeper PASSED
  if (report.passed) {
    const icon = config.executionMode === "live" ? "⚡" : "🧪";
    settings.buyPresetsSol.slice(0, 4).forEach((amt, idx) => {
      kb.text(`${icon} Buy ${amt}`, `buy:${key}:${amt}`);
      if (idx % 2 === 1 || idx === Math.min(3, settings.buyPresetsSol.length - 1)) {
        kb.row();
      }
    });
    kb.text("✏️ Custom SOL", `buyc:${key}`)
      .text("🎯 Dip Buy", `dip:${key}`)
      .row();
  }

  kb.text("👁 Watch", `wat:${key}`);
  if (!dbHist.isTracked) {
    kb.text("📊 Track 6h", `track:${key}`);
  }
  kb.text("🔄 Refresh", `ref:${key}`).row();

  if (token.dexScreenerUrl) {
    kb.url("📈 DexScreener", token.dexScreenerUrl);
  }
  kb.url("🔍 Solscan", `https://solscan.io/token/${token.mint}`);

  return kb;
}

function formatPositionCard(p: OpenPositionState, settings: BotSettings): { text: string; kb: InlineKeyboard } {
  const gainPct =
    p.entryPriceUsd > 0 ? ((p.lastPriceUsd - p.entryPriceUsd) / p.entryPriceUsd) * 100 : 0;
  const peakPct =
    p.entryPriceUsd > 0 ? ((p.peakPriceUsd - p.entryPriceUsd) / p.entryPriceUsd) * 100 : 0;
  const flags = [p.tp1Taken ? "TP1✅" : "", p.tp2Taken ? "TP2✅" : ""].filter(Boolean).join(" ");
  const isControl = p.strategy === CONTROL_STRATEGY;

  const text = [
    `*#${p.id} ${p.symbol}* ${isControl ? "🔒 `CONTROL LOCKED`" : `\`${p.strategy}\``} (${p.mode.toUpperCase()})`,
    `• *PnL:* *${gainPct >= 0 ? "+" : ""}${gainPct.toFixed(1)}%* (Peak +${peakPct.toFixed(1)}%) | *Rem:* ${p.remainingPct}% ${flags}`,
    `• *Size:* ${p.entrySol} SOL | *Realized:* ${p.realizedSol.toFixed(4)} SOL | *Liq:* ${fmtUsd(p.lastLiquidityUsd)}`,
    `• *Price:* Entry $${p.entryPriceUsd.toPrecision(4)} -> Now $${p.lastPriceUsd.toPrecision(4)}`,
  ].join("\n");

  const kb = new InlineKeyboard();
  if (isControl) {
    kb.text("🔒 Scientific Hold (6h)", `noop:${p.id}`).text("🔄 Refresh", `posr:${p.id}`);
  } else {
    for (const pct of settings.sellPresetsPct.slice(0, 3)) {
      kb.text(`💸 Sell ${pct}%`, `sell:${p.id}:${pct}`);
    }
    kb.row();
    kb.text("➕ Buy 0.1", `padd:${p.id}`)
      .text("🎯 TP +50%", `tp:${p.id}:50`)
      .text("🛑 SL -15%", `sl:${p.id}:15`)
      .text("🔄", `posr:${p.id}`);
  }

  return { text, kb };
}

function formatSettingsMessage(s: BotSettings): { text: string; kb: InlineKeyboard } {
  const text = [
    `*⚙️ Trading OS Settings* (Mode: \`${config.executionMode.toUpperCase()}\`)`,
    "",
    `• *Buy Presets:* ${s.buyPresetsSol.map((v) => `${v}`).join(", ")} SOL`,
    `• *Sell Presets:* ${s.sellPresetsPct.map((v) => `${v}%`).join(", ")}`,
    `• *Max Slippage:* ${(s.slippageBps / 100).toFixed(2)}% (${s.slippageBps} bps, hard cap ${config.maxSlippageBps} bps)`,
    `• *Jito Priority Tip:* ${s.jitoTipSol} SOL`,
    `• *Auto-Buy on CA Paste (GK-gated):* ${s.autoBuyEnabled ? `✅ ON (${s.autoBuySol} SOL)` : "❌ OFF"}`,
    `• *Default Manual TP / SL:* ${s.defaultTpPct ? `+${s.defaultTpPct}%` : "Off"} / ${s.defaultSlPct ? `-${s.defaultSlPct}%` : "Off"}`,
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

// Security Middleware: restrict to TELEGRAM_ALLOWED_CHAT_IDS when configured
bot.use(async (ctx, next) => {
  const chatId = ctx.chat?.id ? String(ctx.chat.id) : "";
  if (config.telegramAllowedChatIds.size > 0 && !config.telegramAllowedChatIds.has(chatId)) {
    console.warn(`[gateway] Blocked unauthorized chatId=${chatId}`);
    return;
  }
  await next();
});

bot.command(["start", "help"], async (ctx) => {
  const chatId = ctx.chat?.id;
  await ctx.reply(
    [
      `*Trading OS Gateway* (Mode: \`${config.executionMode.toUpperCase()}\`)`,
      `Your Chat ID: \`${chatId}\``,
      "",
      "*Quick Actions:*",
      "• Paste *any* Solana CA, DexScreener URL, Pump.fun URL, or tweet for instant Gatekeeper Audit + Buy/Dip/Watch buttons",
      "",
      "*Commands:*",
      "• `/positions` — Interactive position cards (Sell %, Scale, TP/SL)",
      "• `/orders` — View & cancel open Dip Buy / TP / SL limit orders",
      "• `/limit buy <CA> <price|-pct%> [SOL]` — Create Dip Buy limit order",
      "• `/watch <CA> [aboveUsd] [belowUsd]` & `/watchlist` — Price alerts",
      "• `/copy [add <WALLET> <LABEL> [sol|off]]` — Wallet copy tracker",
      "• `/settings` — Buy presets, slippage, Jito tip, Auto-Buy, default TP/SL",
      "• `/wallet` — Live SOL & SPL balance check",
      "• `/pnl` & `/status` & `/dash` — Portfolio PnL, Stage 1 Recorder, Mini App",
      "• `/quote <CA> [SOL]` & `/vet <CA>` & `/panic` (emergency sell non-control)",
    ].join("\n"),
    { parse_mode: "Markdown" }
  );
});

bot.command("dash", async (ctx) => {
  if (!config.dashboardUrl.startsWith("https://")) {
    await ctx.reply(
      "Dashboard URL not set. Start a tunnel to port " +
        `${config.dashboardPort} and set DASHBOARD_URL=https://... in .env, then restart the bot.`
    );
    return;
  }
  await ctx.reply("📊 Open the live trades dashboard:", {
    reply_markup: new InlineKeyboard().webApp("Open Dashboard", config.dashboardUrl),
  });
});

bot.command("positions", async (ctx) => {
  try {
    const chatId = String(ctx.chat?.id || "unknown");
    const [open, settings] = await Promise.all([getOpenPositions(), getBotSettings(chatId)]);
    if (open.length === 0) {
      await ctx.reply("📭 No open positions right now. Bot 2 is scanning live migrations for EXP-002 setups.");
      return;
    }

    await ctx.reply(
      `*📈 Open Positions (${open.length}/${config.maxConcurrentPositions} slots)* — Mode: \`${config.executionMode.toUpperCase()}\``,
      { parse_mode: "Markdown" }
    );
    for (const p of open.slice(0, 10)) {
      const card = formatPositionCard(p, settings);
      await ctx.reply(card.text, { parse_mode: "Markdown", reply_markup: card.kb });
    }
  } catch (err) {
    await ctx.reply(`❌ Failed to load positions: ${(err as Error).message}`);
  }
});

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

bot.command("settings", async (ctx) => {
  try {
    const chatId = String(ctx.chat?.id || "unknown");
    const settings = await getBotSettings(chatId);
    const view = formatSettingsMessage(settings);
    await ctx.reply(view.text, { parse_mode: "Markdown", reply_markup: view.kb });
  } catch (err) {
    await ctx.reply(`❌ Failed to load settings: ${(err as Error).message}`);
  }
});

bot.command("orders", async (ctx) => {
  try {
    const chatId = String(ctx.chat?.id || "unknown");
    const orders = await getOpenLimitOrders(chatId);
    if (orders.length === 0) {
      await ctx.reply(
        "📭 No open limit orders.\nUse 🎯 *Dip Buy* on a token card, TP/SL buttons on `/positions`, or `/limit buy <CA> <price|-pct%> [SOL]`.",
        { parse_mode: "Markdown" }
      );
      return;
    }
    const kb = new InlineKeyboard();
    const lines = [`*🎯 Open Limit Orders (${orders.length})*`, ""];
    for (const o of orders.slice(0, 12)) {
      const sizeStr =
        o.orderType === "BUY_DIP" ? `${o.solAmount ?? 0.1} SOL` : `${o.sellPct ?? 100}% Pos #${o.positionId}`;
      lines.push(
        `• *#${o.id}* \`${o.orderType}\` *${o.symbol}* @ *$${o.targetPriceUsd.toPrecision(4)}* (${sizeStr})`
      );
      kb.text(`❌ Cancel #${o.id} ${o.symbol}`, `ordc:${o.id}`).row();
    }
    await ctx.reply(lines.join("\n"), { parse_mode: "Markdown", reply_markup: kb });
  } catch (err) {
    await ctx.reply(`❌ Failed to load orders: ${(err as Error).message}`);
  }
});

bot.command("limit", async (ctx) => {
  const chatId = String(ctx.chat?.id || "unknown");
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
      await ctx.reply("❌ Invalid target price or `-pct%` (e.g. `-20%` or `0.00015`).", { parse_mode: "Markdown" });
      return;
    }
    const solAmt = Math.min(config.maxTradeSol, Math.max(0.01, Number(args[3] || "0.1") || 0.1));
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
      `🎯 Created *BUY_DIP* order *#${ord.id}* for *${token.symbol}*: Buy *${solAmt} SOL* when price <= *$${target.toPrecision(4)}* (now $${token.priceUsd.toPrecision(4)}). Note: Gatekeeper audit still required at trigger.`,
      { parse_mode: "Markdown" }
    );
    return;
  }

  if ((sub === "tp" || sub === "sl") && args.length >= 3) {
    const posId = Number(args[1]);
    const pos = Number.isInteger(posId) ? await getPositionById(posId) : null;
    if (!pos || pos.status !== "open") {
      await ctx.reply(`❌ Open position #${args[1]} not found.`);
      return;
    }
    if (pos.strategy === CONTROL_STRATEGY) {
      await ctx.reply(`🔒 Position #${pos.id} is on control arm \`${CONTROL_STRATEGY}\` and cannot have limit exits.`, { parse_mode: "Markdown" });
      return;
    }
    const refPrice = pos.lastPriceUsd || pos.entryPriceUsd;
    const target = parsePriceOrPct(args[2], refPrice);
    if (!target) {
      await ctx.reply("❌ Invalid target price or `+%`/`-%`.", { parse_mode: "Markdown" });
      return;
    }
    const sellPct = Math.min(100, Math.max(1, Number(args[3] || "100") || 100));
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
      `🎯 Created *${orderType}* order *#${ord.id}* for *#${pos.id} ${pos.symbol}*: Sell *${sellPct}%* at *$${target.toPrecision(4)}* (now $${refPrice.toPrecision(4)}).`,
      { parse_mode: "Markdown" }
    );
    return;
  }

  await ctx.reply(
    [
      "*🎯 Limit Order Usage:*",
      "• `/limit buy <CA> <-20% | priceUsd> [SOL]`",
      "• `/limit tp <posId> <+50% | priceUsd> [sellPct]`",
      "• `/limit sl <posId> <-20% | priceUsd> [sellPct]`",
      "• `/orders` — View & cancel open limit orders",
    ].join("\n"),
    { parse_mode: "Markdown" }
  );
});

bot.command("watch", async (ctx) => {
  const chatId = String(ctx.chat?.id || "unknown");
  const args = (ctx.match || "").trim().split(/\s+/).filter(Boolean);
  if (args.length === 0) {
    await ctx.reply("Usage: `/watch <CA or URL> [alertAboveUsd] [alertBelowUsd]`", { parse_mode: "Markdown" });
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
    `👁 Added *${token.symbol}* (\`${token.mint}\`) to watchlist @ $${token.priceUsd.toPrecision(4)}.` +
      `${above ? `\n• Alert Above: $${above}` : ""}${below ? `\n• Alert Below: $${below}` : ""}`,
    { parse_mode: "Markdown" }
  );
});

bot.command("watchlist", async (ctx) => {
  const chatId = String(ctx.chat?.id || "unknown");
  const list = await getWatchlist(chatId);
  if (list.length === 0) {
    await ctx.reply("📭 Watchlist is empty. Paste a CA and press 👁 *Watch* or run `/watch <CA> [above] [below]`.", {
      parse_mode: "Markdown",
    });
    return;
  }
  const kb = new InlineKeyboard();
  const lines = [`*👁 Watchlist (${list.length})*`, ""];
  for (const w of list.slice(0, 15)) {
    const ab = w.alertAboveUsd ? `⬆️$${w.alertAboveUsd.toPrecision(3)}` : "";
    const bl = w.alertBelowUsd ? `⬇️$${w.alertBelowUsd.toPrecision(3)}` : "";
    lines.push(`• *${w.symbol}* (\`${w.mintAddress.slice(0, 8)}...\`) added @ $${w.addedPriceUsd.toPrecision(4)} ${ab} ${bl}`);
    kb.text(`❌ Unwatch ${w.symbol}`, `unw:${w.mintAddress}`).row();
  }
  await ctx.reply(lines.join("\n"), { parse_mode: "Markdown", reply_markup: kb });
});

bot.command("copy", async (ctx) => {
  const chatId = String(ctx.chat?.id || "unknown");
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
    const copySol = third === "off" || third === "false" ? 0 : Number(third);
    const copyEnabled = Number.isFinite(copySol) && copySol > 0;
    const saved = await upsertWatchedWallet({
      chatId,
      walletAddress: addr,
      label,
      copyBuyEnabled: copyEnabled,
      copySolAmount: copyEnabled ? Math.min(config.maxTradeSol, Math.max(0.01, copySol)) : 0.1,
    });
    await ctx.reply(
      `🐋 Tracking wallet *${saved.label}* (\`${saved.walletAddress}\`)\n• Copy-Buy: ${saved.copyBuyEnabled ? `✅ ${saved.copySolAmount} SOL (Gatekeeper-gated)` : "Alerts only"}`,
      { parse_mode: "Markdown" }
    );
    return;
  }

  if ((sub === "rm" || sub === "remove") && args[1]) {
    const ok = await removeWatchedWallet(chatId, args[1]);
    await ctx.reply(ok ? `🗑 Removed watched wallet \`${args[1]}\`.` : "❌ Wallet not found in your tracker.", {
      parse_mode: "Markdown",
    });
    return;
  }

  const wallets = await getWatchedWallets(chatId);
  if (wallets.length === 0) {
    await ctx.reply(
      [
        "*🐋 Wallet Copy Tracker*",
        "No tracked wallets yet.",
        "Usage: `/copy add <WALLET> <LABEL> [solAmount|off]`",
        "Example: `/copy add 7x...abc Whale1 0.1`",
      ].join("\n"),
      { parse_mode: "Markdown" }
    );
    return;
  }

  const kb = new InlineKeyboard();
  const lines = [`*🐋 Watched Wallets (${wallets.length})*`, ""];
  for (const w of wallets.slice(0, 10)) {
    lines.push(
      `• *${w.label}* (\`${w.walletAddress.slice(0, 6)}...${w.walletAddress.slice(-4)}\`) — ${w.copyBuyEnabled ? `Copy ${w.copySolAmount} SOL ✅` : "Alert Only"}`
    );
    kb.text(`${w.copyBuyEnabled ? "Disable" : "Enable"} Copy (${w.label})`, `cptog:${w.walletAddress}`)
      .text(`🗑 ${w.label}`, `cprm:${w.walletAddress}`)
      .row();
  }
  await ctx.reply(lines.join("\n"), { parse_mode: "Markdown", reply_markup: kb });
});

bot.command("wallet", async (ctx) => {
  const addr = getConfiguredWalletAddress();
  if (!addr) {
    await ctx.reply(
      "👛 No wallet configured. Set `WALLET_ADDRESS=<pubkey>` (for balance viewing) or `BURNER_PRIVATE_KEY` (for live mode) in `.env`.",
      { parse_mode: "Markdown" }
    );
    return;
  }
  try {
    const snap = await getWalletBalances(addr);
    if (!snap) {
      await ctx.reply("❌ Unable to read wallet balances.");
      return;
    }
    const lines = [
      `*👛 Wallet Overview*`,
      `\`${snap.address}\``,
      `• *SOL Balance:* *${snap.solBalance.toFixed(4)} SOL*`,
      "",
      `*SPL Tokens Held (${snap.tokens.length}):*`,
    ];
    if (snap.tokens.length === 0) {
      lines.push("  _(None)_");
    } else {
      for (const t of snap.tokens.slice(0, 12)) {
        lines.push(`• \`${t.mint.slice(0, 8)}...\`: ${t.uiAmount.toLocaleString("en-US", { maximumFractionDigits: 4 })}`);
      }
    }
    await ctx.reply(lines.join("\n"), { parse_mode: "Markdown" });
  } catch (err) {
    await ctx.reply(`❌ RPC wallet lookup failed: ${(err as Error).message}`);
  }
});

bot.command("panic", async (ctx) => {
  const open = await getOpenPositions();
  const sellable = open.filter((p) => p.strategy !== CONTROL_STRATEGY);
  const lockedCount = open.length - sellable.length;

  if (sellable.length === 0) {
    await ctx.reply(
      lockedCount > 0
        ? `ℹ️ No manual/managed positions to liquidate. (${lockedCount} \`${CONTROL_STRATEGY}\` control position(s) remain locked.)`
        : "📭 No open positions to liquidate.",
      { parse_mode: "Markdown" }
    );
    return;
  }

  const kb = new InlineKeyboard()
    .text(`🚨 CONFIRM PANIC SELL (${sellable.length})`, "panic:confirm")
    .text("Cancel", "panic:cancel");
  await ctx.reply(
    `⚠️ *PANIC LIQUIDATION CHECK*\nThis will immediately queue *100% market sells* for *${sellable.length}* non-control position(s).\n` +
      (lockedCount > 0 ? `(${lockedCount} \`${CONTROL_STRATEGY}\` control position(s) will remain untouched.)` : ""),
    { parse_mode: "Markdown", reply_markup: kb }
  );
});

bot.command("cancel", async (ctx) => {
  const chatId = String(ctx.chat?.id || "unknown");
  const had = pendingPrompts.delete(chatId);
  await ctx.reply(had ? "✅ Cancelled active input prompt." : "ℹ️ No active prompt to cancel.");
});

bot.command("pnl", async (ctx) => {
  try {
    const s = await getPortfolioSummary();
    const winRate = s.closedCount > 0 ? (s.winCount / s.closedCount) * 100 : 0;
    await ctx.reply(
      [
        `*💼 Trading OS Portfolio (${config.executionMode.toUpperCase()})*`,
        "",
        `• *Open Positions:* ${s.openCount} / ${config.maxConcurrentPositions} (${s.totalDeployedSol.toFixed(3)} SOL deployed)`,
        `• *Closed Trades:* ${s.closedCount} (${s.winCount}W / ${s.lossCount}L — ${winRate.toFixed(1)}% win rate)`,
        `• *Total Realized PnL:* ${s.realizedPnlSol >= 0 ? "+" : ""}${s.realizedPnlSol.toFixed(4)} SOL`,
        `• *24h Realized PnL:* ${s.dailyRealizedPnlSol >= 0 ? "+" : ""}${s.dailyRealizedPnlSol.toFixed(4)} SOL`,
      ].join("\n"),
      { parse_mode: "Markdown" }
    );
  } catch (err) {
    await ctx.reply(`❌ Failed to load PnL: ${(err as Error).message}`);
  }
});

bot.command("status", async (ctx) => {
  try {
    const st = await getSystemStatus();
    const latestStr = st.latestSnapshotAt
      ? st.latestSnapshotAt.toISOString().replace("T", " ").slice(0, 19) + " UTC"
      : "None";

    await ctx.reply(
      [
        "*📊 Trading OS — Stage 1 Live Recorder Status*",
        "",
        `• *Total Snapshots:* ${st.totalSnapshots.toLocaleString("en-US")}`,
        `• *1-Min Intervals:* ${st.intervalsRecorded.toLocaleString("en-US")}`,
        `• *Real Migrations Caught:* ${st.realMigrations}`,
        `• *Actively Tracking (6h):* ${st.activelyTracking}`,
        `• *Gatekeeper Qualified:* ${st.gatekeeperQualifiedTokens}`,
        `• *Latest Snapshot:* \`${latestStr}\``,
        `• *Gatekeeper Min Liq:* $${config.minLiquidityUsd.toLocaleString("en-US")}`,
        `• *Execution Mode:* \`${config.executionMode.toUpperCase()}\``,
      ].join("\n"),
      { parse_mode: "Markdown" }
    );
  } catch (err) {
    await ctx.reply(`❌ Failed to query PostgreSQL: ${(err as Error).message}`);
  }
});

bot.command("quote", async (ctx) => {
  const args = (ctx.match || "").trim().split(/\s+/);
  const input = args[0];
  const solAmt = Number(args[1] || "0.1");

  if (!input) {
    await ctx.reply("Usage: `/quote <CA or URL> [SOL_AMOUNT]`", { parse_mode: "Markdown" });
    return;
  }

  const token = await resolveToken(input);
  if (!token) {
    await ctx.reply("❌ Could not extract a valid Solana address from input.");
    return;
  }

  try {
    const quote = await getJupiterBuyQuote(token.mint, solAmt);
    const impact = Number(quote.priceImpactPct || 0) * 100;
    const withinLimit = impact <= config.maxSlippageBps / 100;
    await ctx.reply(
      [
        `*Jupiter Quote — ${token.symbol}*`,
        `• *Input:* ${solAmt} SOL`,
        `• *Estimated Raw Out:* \`${quote.outAmount}\``,
        `• *Price Impact:* ${impact.toFixed(3)}% ${withinLimit ? "✅" : "🛑 EXCEEDS 2.5% LIMIT"}`,
      ].join("\n"),
      { parse_mode: "Markdown" }
    );
  } catch (err) {
    await ctx.reply(`❌ Quote error: ${(err as Error).message}`);
  }
});

async function queueCheckedBuy(
  chatId: string,
  token: ResolvedToken,
  report: GatekeeperReport,
  rawSolAmount: number,
  settings: BotSettings,
  rationale: string
): Promise<number> {
  if (!report.passed) {
    throw new Error("Blocked by Gatekeeper (RULES.md)");
  }
  const solAmount = Math.min(config.maxTradeSol, Math.max(0.005, rawSolAmount));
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
  return solAmount;
}

async function handleVetText(ctx: Context, text: string): Promise<void> {
  const token = await resolveToken(text);
  if (!token) return;

  const statusMsg = await ctx.reply(`🔍 Auditing *${token.symbol}* (\`${token.mint.slice(0, 8)}...\`)...`, {
    parse_mode: "Markdown",
  });

  try {
    const chatId = String(ctx.chat?.id || "unknown");
    const [report, dbHist, settings] = await Promise.all([
      auditToken(token),
      getTokenHistoryFromDb(token.mint),
      getBotSettings(chatId),
    ]);

    tokenCache.set(cacheKey(token.mint), { token, report });

    // Record raw manual ingestion into Postgres & push to Redis priority queue
    const msgId = String(ctx.message?.message_id || Date.now());
    await Promise.all([
      recordManualSocialEvent(chatId, `${chatId}:${msgId}`, text, {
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
    ]);

    let extraNote: string | undefined;
    if (settings.autoBuyEnabled && report.passed) {
      if (await hasPositionForMint(token.mint, "manual_tg")) {
        extraNote = "⚡ *Auto-Buy:* Already holding manual position for this mint.";
      } else {
        const bought = await queueCheckedBuy(
          chatId,
          token,
          report,
          settings.autoBuySol,
          settings,
          `Auto-Buy on CA paste (${settings.autoBuySol} SOL) after Gatekeeper pass`
        );
        extraNote = `⚡ *Auto-Buy Triggered:* Queued *${bought} SOL* (${config.executionMode.toUpperCase()})`;
      }
    }

    const card = formatAuditCard(token, report, dbHist, extraNote);
    const kb = buildActionKeyboard(token, report, dbHist, settings);

    await ctx.api.editMessageText(ctx.chat!.id, statusMsg.message_id, card, {
      parse_mode: "Markdown",
      reply_markup: kb,
    });
  } catch (err) {
    await ctx.api.editMessageText(
      ctx.chat!.id,
      statusMsg.message_id,
      `❌ Audit failed: ${(err as Error).message}`
    );
  }
}

bot.command("vet", async (ctx) => {
  const text = (ctx.match || "").trim();
  if (!text) {
    await ctx.reply("Usage: `/vet <CA, DexScreener URL, or tweet>`", { parse_mode: "Markdown" });
    return;
  }
  await handleVetText(ctx, text);
});

async function handlePendingPromptReply(ctx: Context, chatId: string, text: string): Promise<boolean> {
  const prompt = pendingPrompts.get(chatId);
  if (!prompt) return false;
  pendingPrompts.delete(chatId);

  if (prompt.kind === "custom_buy") {
    const cached = tokenCache.get(prompt.key);
    if (!cached) {
      await ctx.reply("⚠️ Token session expired — paste the CA again.");
      return true;
    }
    const amt = Number(text.trim());
    if (!Number.isFinite(amt) || amt <= 0 || amt > config.maxTradeSol) {
      await ctx.reply(`❌ Invalid SOL amount. Must be > 0 and <= ${config.maxTradeSol} SOL (RULES.md cap).`);
      return true;
    }
    const settings = await getBotSettings(chatId);
    const bought = await queueCheckedBuy(
      chatId,
      cached.token,
      cached.report,
      amt,
      settings,
      `Manual custom buy (${amt} SOL) after Gatekeeper pass`
    );
    await ctx.reply(
      `📤 Queued custom buy *${bought} SOL* of *${cached.token.symbol}* (${config.executionMode.toUpperCase()}).`,
      { parse_mode: "Markdown" }
    );
    return true;
  }

  if (prompt.kind === "dip_buy") {
    const cached = tokenCache.get(prompt.key);
    if (!cached) {
      await ctx.reply("⚠️ Token session expired — paste the CA again.");
      return true;
    }
    const parts = text.trim().split(/\s+/);
    const target = parsePriceOrPct(parts[0], cached.token.priceUsd);
    if (!target) {
      await ctx.reply("❌ Invalid dip target. Reply e.g. `-20%` or `0.00012`.", { parse_mode: "Markdown" });
      return true;
    }
    const settings = await getBotSettings(chatId);
    const solAmt = parts[1]
      ? Math.min(config.maxTradeSol, Math.max(0.005, Number(parts[1]) || settings.autoBuySol))
      : settings.autoBuySol;
    const ord = await createLimitOrder({
      chatId,
      mintAddress: cached.token.mint,
      poolAddress: cached.token.poolAddress,
      symbol: cached.token.symbol,
      venue: cached.token.venue,
      orderType: "BUY_DIP",
      targetPriceUsd: target,
      solAmount: solAmt,
      slippageBps: settings.slippageBps,
      notes: "Created from card Dip Buy prompt",
    });
    await ctx.reply(
      `🎯 Created Dip Buy *#${ord.id}* for *${cached.token.symbol}*: Buy *${solAmt} SOL* @ <= *$${target.toPrecision(4)}* (Gatekeeper checked at trigger).`,
      { parse_mode: "Markdown" }
    );
    return true;
  }

  if (prompt.kind === "set_autobuy_sol") {
    const amt = Number(text.trim());
    if (!Number.isFinite(amt) || amt <= 0 || amt > config.maxTradeSol) {
      await ctx.reply(`❌ Auto-Buy size must be between 0.005 and ${config.maxTradeSol} SOL.`);
      return true;
    }
    const updated = await updateBotSettings(chatId, { autoBuySol: amt });
    const view = formatSettingsMessage(updated);
    await ctx.reply(view.text, { parse_mode: "Markdown", reply_markup: view.kb });
    return true;
  }

  if (prompt.kind === "set_buy_presets") {
    const nums = text
      .split(/[,\s]+/)
      .map(Number)
      .filter((n) => Number.isFinite(n) && n > 0 && n <= config.maxTradeSol);
    if (nums.length === 0) {
      await ctx.reply(`❌ Provide 1-4 comma-separated values <= ${config.maxTradeSol} SOL (e.g. \`0.05, 0.1, 0.25, 0.5\`).`, {
        parse_mode: "Markdown",
      });
      return true;
    }
    const updated = await updateBotSettings(chatId, { buyPresetsSol: nums });
    const view = formatSettingsMessage(updated);
    await ctx.reply(view.text, { parse_mode: "Markdown", reply_markup: view.kb });
    return true;
  }

  return false;
}

// Direct paste handler: pending prompts first, otherwise CA/DEX URL audit
bot.on("message:text", async (ctx) => {
  const text = ctx.message.text;
  if (text.startsWith("/")) return;
  const chatId = String(ctx.chat?.id || "unknown");
  if (await handlePendingPromptReply(ctx, chatId, text)) return;
  await handleVetText(ctx, text);
});

// Inline button callbacks
bot.on("callback_query:data", async (ctx) => {
  const chatId = String(ctx.chat?.id || "unknown");
  const data = ctx.callbackQuery.data;
  const parts = data.split(":");
  const action = parts[0];

  if (action === "prm" && parts[1] === "cancel") {
    pendingPrompts.delete(chatId);
    await ctx.answerCallbackQuery({ text: "Cancelled." });
    await ctx.reply("✅ Cancelled prompt.");
    return;
  }

  if (action === "noop") {
    await ctx.answerCallbackQuery({ text: "Control arm exp-002-protocol-6h is locked by PROTOCOL.md." });
    return;
  }

  // Settings buttons
  if (action === "cset") {
    const field = parts[1];
    const val = parts[2];
    const current = await getBotSettings(chatId);
    if (field === "autobuy") {
      const updated = await updateBotSettings(chatId, { autoBuyEnabled: !current.autoBuyEnabled });
      const view = formatSettingsMessage(updated);
      await ctx.editMessageText(view.text, { parse_mode: "Markdown", reply_markup: view.kb }).catch(() => {});
      await ctx.answerCallbackQuery({ text: `Auto-Buy ${updated.autoBuyEnabled ? "ENABLED" : "DISABLED"}` });
      return;
    }
    if (field === "slip") {
      const updated = await updateBotSettings(chatId, { slippageBps: Number(val) });
      const view = formatSettingsMessage(updated);
      await ctx.editMessageText(view.text, { parse_mode: "Markdown", reply_markup: view.kb }).catch(() => {});
      await ctx.answerCallbackQuery({ text: `Slippage set to ${updated.slippageBps} bps` });
      return;
    }
    if (field === "tip") {
      const updated = await updateBotSettings(chatId, { jitoTipSol: Number(val) });
      const view = formatSettingsMessage(updated);
      await ctx.editMessageText(view.text, { parse_mode: "Markdown", reply_markup: view.kb }).catch(() => {});
      await ctx.answerCallbackQuery({ text: `Jito Tip set to ${updated.jitoTipSol} SOL` });
      return;
    }
    if (field === "tp") {
      const updated = await updateBotSettings(chatId, {
        defaultTpPct: val === "off" ? null : Number(val),
      });
      const view = formatSettingsMessage(updated);
      await ctx.editMessageText(view.text, { parse_mode: "Markdown", reply_markup: view.kb }).catch(() => {});
      await ctx.answerCallbackQuery({ text: `Default TP updated` });
      return;
    }
    if (field === "sl") {
      const updated = await updateBotSettings(chatId, {
        defaultSlPct: val === "off" ? null : Number(val),
      });
      const view = formatSettingsMessage(updated);
      await ctx.editMessageText(view.text, { parse_mode: "Markdown", reply_markup: view.kb }).catch(() => {});
      await ctx.answerCallbackQuery({ text: `Default SL updated` });
      return;
    }
    if (field === "autosol") {
      pendingPrompts.set(chatId, { kind: "set_autobuy_sol" });
      await ctx.answerCallbackQuery({ text: "Reply with Auto-Buy SOL amount" });
      await ctx.reply(`✏️ Reply with Auto-Buy SOL size (max ${config.maxTradeSol} SOL):`, {
        reply_markup: new InlineKeyboard().text("Cancel", "prm:cancel"),
      });
      return;
    }
    if (field === "buypresets") {
      pendingPrompts.set(chatId, { kind: "set_buy_presets" });
      await ctx.answerCallbackQuery({ text: "Reply with comma-separated presets" });
      await ctx.reply(`✏️ Reply with 1-4 buy presets in SOL (e.g. \`0.05, 0.1, 0.25, 0.5\`, max ${config.maxTradeSol}):`, {
        parse_mode: "Markdown",
        reply_markup: new InlineKeyboard().text("Cancel", "prm:cancel"),
      });
      return;
    }
  }

  // Position actions: sell / scale / TP / SL / refresh
  if (action === "sell" || action === "padd" || action === "tp" || action === "sl" || action === "posr") {
    const posId = Number(parts[1]);
    const pos = Number.isInteger(posId) ? await getPositionById(posId) : null;
    if (!pos) {
      await ctx.answerCallbackQuery({ text: "Position not found." });
      return;
    }
    const settings = await getBotSettings(chatId);

    if (action === "posr") {
      if (pos.status !== "open") {
        await ctx.answerCallbackQuery({ text: `Position #${pos.id} is ${pos.status}.` });
        return;
      }
      const card = formatPositionCard(pos, settings);
      await ctx.editMessageText(card.text, { parse_mode: "Markdown", reply_markup: card.kb }).catch(() => {});
      await ctx.answerCallbackQuery({ text: "Refreshed." });
      return;
    }

    if (pos.status !== "open" || pos.remainingPct <= 0) {
      await ctx.answerCallbackQuery({ text: "Position is already closed." });
      return;
    }

    if (pos.strategy === CONTROL_STRATEGY) {
      await ctx.answerCallbackQuery({ text: "Blocked: control arm exp-002-protocol-6h is locked." });
      return;
    }

    if (action === "sell") {
      const sellPct = Math.min(100, Math.max(1, Number(parts[2] || "100")));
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
        rationale: `Telegram button Sell ${sellPct}% on #${pos.id}`,
        enqueuedAt: new Date().toISOString(),
        positionId: pos.id,
        sellPct,
        slippageBps: settings.slippageBps,
        jitoTipSol: settings.jitoTipSol,
        chatId,
      });
      await ctx.answerCallbackQuery({ text: `Queued Sell ${sellPct}% for ${pos.symbol}` });
      return;
    }

    if (action === "padd") {
      const resolved = await resolveToken(pos.mintAddress);
      if (!resolved) {
        await ctx.answerCallbackQuery({ text: "Token resolution failed." });
        return;
      }
      const report = await auditToken(resolved);
      if (!report.passed) {
        await ctx.answerCallbackQuery({ text: "Scale blocked: Gatekeeper no longer passes." });
        await ctx.reply(`🛑 Scale blocked for *${pos.symbol}*: ${report.failures.join("; ")}`, {
          parse_mode: "Markdown",
        });
        return;
      }
      const addSol = Math.min(0.1, config.maxTradeSol);
      await queueCheckedBuy(
        chatId,
        resolved,
        report,
        addSol,
        settings,
        `Scale-in +${addSol} SOL from position #${pos.id}`
      );
      await ctx.answerCallbackQuery({ text: `Queued +${addSol} SOL buy for ${pos.symbol}` });
      return;
    }

    if (action === "tp" || action === "sl") {
      const pct = Number(parts[2] || (action === "tp" ? "50" : "15"));
      const refPrice = pos.lastPriceUsd || pos.entryPriceUsd;
      const targetPriceUsd =
        action === "tp" ? refPrice * (1 + pct / 100) : refPrice * Math.max(0.01, 1 - pct / 100);
      const ord = await createLimitOrder({
        chatId,
        mintAddress: pos.mintAddress,
        poolAddress: pos.poolAddress,
        symbol: pos.symbol,
        venue: pos.venue,
        orderType: action === "tp" ? "TAKE_PROFIT" : "STOP_LOSS",
        targetPriceUsd,
        sellPct: 100,
        positionId: pos.id,
        slippageBps: settings.slippageBps,
        notes: `Quick ${action.toUpperCase()} ${pct}% button`,
      });
      await ctx.answerCallbackQuery({
        text: `Set ${action.toUpperCase()} #${ord.id} @ $${targetPriceUsd.toPrecision(4)}`,
      });
      await ctx.reply(
        `🎯 Set *${ord.orderType}* order *#${ord.id}* on *#${pos.id} ${pos.symbol}* @ *$${targetPriceUsd.toPrecision(4)}*.`,
        { parse_mode: "Markdown" }
      );
      return;
    }
  }

  // Order / Watchlist / Copy management
  if (action === "ordc") {
    const ok = await cancelLimitOrder(Number(parts[1]), chatId);
    await ctx.answerCallbackQuery({ text: ok ? "Order cancelled." : "Order already closed." });
    return;
  }

  if (action === "unw") {
    const mint = parts[1];
    const ok = await removeWatchlistItem(chatId, mint);
    await ctx.answerCallbackQuery({ text: ok ? "Removed from watchlist." : "Already removed." });
    return;
  }

  if (action === "cprm") {
    const wallet = parts[1];
    const ok = await removeWatchedWallet(chatId, wallet);
    await ctx.answerCallbackQuery({ text: ok ? "Wallet removed." : "Already removed." });
    return;
  }

  if (action === "cptog") {
    const wallet = parts[1];
    const list = await getWatchedWallets(chatId);
    const target = list.find((w) => w.walletAddress === wallet);
    if (!target) {
      await ctx.answerCallbackQuery({ text: "Wallet not found." });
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
    await ctx.answerCallbackQuery({
      text: `${next.label} copy-buy ${next.copyBuyEnabled ? "ON" : "OFF"}`,
    });
    return;
  }

  if (action === "panic") {
    if (parts[1] === "cancel") {
      await ctx.answerCallbackQuery({ text: "Panic sell cancelled." });
      await ctx.editMessageText("Cancelled panic liquidation.").catch(() => {});
      return;
    }
    if (parts[1] === "confirm") {
      const open = await getOpenPositions();
      const sellable = open.filter((p) => p.strategy !== CONTROL_STRATEGY);
      const settings = await getBotSettings(chatId);
      for (const p of sellable) {
        await pushToExecQueue({
          action: "SELL",
          mint: p.mintAddress,
          poolAddress: p.poolAddress,
          symbol: p.symbol,
          venue: p.venue,
          strategy: "manual_tg",
          solAmount: 0,
          priceUsd: p.lastPriceUsd,
          liquidityUsd: p.lastLiquidityUsd,
          score: 100,
          rationale: `PANIC_SELL from Telegram on #${p.id}`,
          enqueuedAt: new Date().toISOString(),
          positionId: p.id,
          sellPct: 100,
          slippageBps: settings.slippageBps,
          jitoTipSol: settings.jitoTipSol,
          chatId,
        });
      }
      await ctx.answerCallbackQuery({ text: `Queued ${sellable.length} panic sells!` });
      await ctx.editMessageText(
        `🚨 Queued immediate 100% liquidation for *${sellable.length}* non-control position(s). Control track (\`${CONTROL_STRATEGY}\`) untouched.`,
        { parse_mode: "Markdown" }
      ).catch(() => {});
      return;
    }
  }

  // Token audit card actions
  const key = parts[1];
  const cached = tokenCache.get(key);

  if (!cached) {
    await ctx.answerCallbackQuery({ text: "Session expired — paste the link again." });
    return;
  }

  if (action === "ref") {
    const fresh = await resolveToken(cached.token.mint);
    if (!fresh) {
      await ctx.answerCallbackQuery({ text: "Refresh failed." });
      return;
    }
    const [report, dbHist, settings] = await Promise.all([
      auditToken(fresh),
      getTokenHistoryFromDb(fresh.mint),
      getBotSettings(chatId),
    ]);
    tokenCache.set(key, { token: fresh, report });
    await ctx.editMessageText(formatAuditCard(fresh, report, dbHist), {
      parse_mode: "Markdown",
      reply_markup: buildActionKeyboard(fresh, report, dbHist, settings),
    }).catch(() => {});
    await ctx.answerCallbackQuery({ text: `Refreshed ${fresh.symbol}` });
    return;
  }

  if (action === "wat") {
    await upsertWatchlistItem({
      chatId,
      mintAddress: cached.token.mint,
      symbol: cached.token.symbol,
      poolAddress: cached.token.poolAddress,
      venue: cached.token.venue,
      addedPriceUsd: cached.token.priceUsd,
    });
    await ctx.answerCallbackQuery({ text: `Added ${cached.token.symbol} to watchlist!` });
    return;
  }

  if (action === "track") {
    const inserted = await trackTokenInRecorder(cached.token);
    await ctx.answerCallbackQuery({
      text: inserted
        ? `Added ${cached.token.symbol} to Stage 1 Recorder!`
        : `${cached.token.symbol} is already being tracked.`,
    });
    await ctx.reply(
      inserted
        ? `📊 *${cached.token.symbol}* registered in \`tracked_tokens\`. Stage 1 Recorder will capture 1-min snapshots for the next 6 hours.`
        : `ℹ️ *${cached.token.symbol}* is already active in \`tracked_tokens\`.`,
      { parse_mode: "Markdown" }
    );
    return;
  }

  if (action === "buyc") {
    if (!cached.report.passed) {
      await ctx.answerCallbackQuery({ text: "Blocked by Gatekeeper (RULES.md)." });
      return;
    }
    pendingPrompts.set(chatId, { kind: "custom_buy", key });
    await ctx.answerCallbackQuery({ text: "Reply with SOL amount" });
    await ctx.reply(
      `✏️ Reply with SOL amount to buy *${cached.token.symbol}* (max ${config.maxTradeSol} SOL):`,
      {
        parse_mode: "Markdown",
        reply_markup: new InlineKeyboard().text("Cancel", "prm:cancel"),
      }
    );
    return;
  }

  if (action === "dip") {
    pendingPrompts.set(chatId, { kind: "dip_buy", key });
    await ctx.answerCallbackQuery({ text: "Reply with target price or -pct%" });
    await ctx.reply(
      `🎯 Reply with dip target for *${cached.token.symbol}* (now $${cached.token.priceUsd.toPrecision(4)}).\nExamples: \`-20%\` or \`-30% 0.1\` or \`0.00012\`:`,
      {
        parse_mode: "Markdown",
        reply_markup: new InlineKeyboard().text("Cancel", "prm:cancel"),
      }
    );
    return;
  }

  if (action === "buy") {
    if (!cached.report.passed) {
      await ctx.answerCallbackQuery({ text: "Blocked by Gatekeeper (RULES.md)." });
      return;
    }

    const settings = await getBotSettings(chatId);
    const bought = await queueCheckedBuy(
      chatId,
      cached.token,
      cached.report,
      Number(parts[2] || "0.1"),
      settings,
      `Manual Telegram buy (${parts[2] || "0.1"} SOL) after Gatekeeper pass`
    );

    await ctx.answerCallbackQuery({
      text: `Queued ${config.executionMode.toUpperCase()} buy (${bought} SOL) to Bot 3...`,
    });

    await ctx.reply(
      `📤 Routed *${cached.token.symbol}* (${bought} SOL) to *Bot 3* (` +
        `${config.executionMode.toUpperCase()} mode). Bot 3 will execute & apply Trading OS protections.`,
      { parse_mode: "Markdown" }
    );
  }
});

const alertSub = new Redis(config.redisUrl);
alertSub.on("error", (err) => console.warn("[gateway:alerts]", err.message));

async function startAlertListener(): Promise<void> {
  await alertSub.subscribe("trading_os:alerts");
  alertSub.on("message", async (_channel, raw) => {
    try {
      const { message } = JSON.parse(raw) as { message?: string };
      if (!message) return;
      for (const chatId of config.telegramAllowedChatIds) {
        await bot.api.sendMessage(chatId, message, { parse_mode: "Markdown" }).catch((err) => {
          console.warn(`[gateway:alerts] Failed to notify chat ${chatId}:`, err.message);
        });
      }
    } catch {
      // Ignore malformed alert payload
    }
  });
}

async function start(): Promise<void> {
  console.log(
    `[gateway] Starting Trading OS Telegram Gateway (mode=${config.executionMode}, minLiq=$${config.minLiquidityUsd})...`
  );
  if (config.telegramAllowedChatIds.size === 0) {
    console.warn(
      "[gateway] WARNING: TELEGRAM_ALLOWED_CHAT_IDS is empty. Send /start to your bot to get your Chat ID and lock it in .env."
    );
  }
  await startAlertListener();
  startDashboard();

  try {
    await bot.api.setMyCommands([
      { command: "positions", description: "Interactive open positions (sell, scale, TP/SL)" },
      { command: "orders", description: "View & cancel open limit orders" },
      { command: "limit", description: "Create Dip Buy / TP / SL limit order" },
      { command: "watch", description: "Add token to watchlist with optional price alerts" },
      { command: "watchlist", description: "View & manage token watchlist" },
      { command: "copy", description: "Track wallets & configure Gatekeeper-gated copy buys" },
      { command: "settings", description: "Buy presets, slippage, Jito tip, Auto-Buy" },
      { command: "wallet", description: "Check live SOL & SPL wallet balances" },
      { command: "pnl", description: "Portfolio realized PnL & win rate" },
      { command: "dash", description: "Open live trades Mini App dashboard" },
      { command: "status", description: "Stage 1 PostgreSQL Recorder health" },
      { command: "panic", description: "Emergency liquidate non-control positions" },
      { command: "help", description: "Show all Trading OS commands" },
    ]);
  } catch (err) {
    console.warn("[gateway] setMyCommands warning:", (err as Error).message);
  }

  if (config.dashboardUrl.startsWith("https://")) {
    // Telegram can be briefly unreachable right at startup (wake from sleep, VPN/DNS settling), so retry
    // and surface the underlying cause: grammy's own message ("Network request failed") hides it.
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

process.once("SIGINT", async () => {
  bot.stop();
  await alertSub.quit();
  await closeConnections();
  process.exit(0);
});
process.once("SIGTERM", async () => {
  bot.stop();
  await alertSub.quit();
  await closeConnections();
  process.exit(0);
});

start().catch((err) => {
  console.error("[gateway] Fatal error:", err);
  process.exit(1);
});
