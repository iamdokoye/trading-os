/**
 * View builders (HTML text + inline keyboards) for positions, PnL, trade history and discovery.
 * Pure: they take data and return {text, kb}; all I/O stays in bot.ts.
 */
import { InlineKeyboard } from "grammy";
import { config } from "../config.js";
import type { BotSettings, ClosedTrade, DiscoveryRow, PnlBreakdown } from "../db.js";
import type { OpenPositionState } from "../exit_analyzer.js";
import type { WalletBalanceSnapshot } from "../wallet.js";
import {
  dot,
  esc,
  fmtAgeMinutes,
  fmtPct,
  fmtPrice,
  fmtSignedSol,
  fmtSol,
  fmtTokens,
  fmtUsd,
  shortAddr,
} from "./format.js";
import { computePositionPnl, sellInitialMessage, sellInitialPct } from "./pnl.js";

export const CONTROL_STRATEGY = "exp-002-protocol-6h";

export interface View {
  text: string;
  kb: InlineKeyboard;
}

function usd(sol: number, solUsd: number | null): string {
  return solUsd ? ` (~${fmtUsd(sol * solUsd)})` : "";
}

// ---------------------------------------------------------------------------
// Positions
// ---------------------------------------------------------------------------

export function positionsDashboard(open: OpenPositionState[], solUsd: number | null): View {
  const kb = new InlineKeyboard();
  if (open.length === 0) {
    kb.text("🔥 Trending", "menu:trend").text("🆕 New", "menu:new");
    return {
      text: "📭 <b>No open positions.</b>\nPaste a token address to audit and trade it, or browse Trending / New.",
      kb,
    };
  }

  let totalValue = 0;
  let totalUnreal = 0;
  let totalAll = 0;
  const lines: string[] = [];
  open.slice(0, 12).forEach((p, i) => {
    const pnl = computePositionPnl(p);
    totalValue += pnl.valueSol;
    totalUnreal += pnl.unrealizedSol;
    totalAll += pnl.totalSol;
    const lock = p.strategy === CONTROL_STRATEGY ? " 🔒" : "";
    lines.push(
      `${i + 1}. ${dot(pnl.totalSol)} <b>${esc(p.symbol)}</b>${lock} ${fmtPct(pnl.totalPct)} · ${fmtSol(pnl.valueSol)} SOL · ${p.remainingPct}% left`
    );
    kb.text(`#${p.id} ${p.symbol.slice(0, 8)} ${fmtPct(pnl.totalPct, 0)}`, `pos:${p.id}`);
    if (i % 2 === 1) kb.row();
  });
  if (open.length % 2 === 1 || open.length > 12) kb.row();
  kb.text("🔄 Refresh", "posl").text("🚨 Panic", "menu:panic");

  const header = [
    `📈 <b>Open Positions</b> ${open.length}/${config.maxConcurrentPositions} · <code>${config.executionMode.toUpperCase()}</code>`,
    `Value <b>${fmtSol(totalValue)} SOL</b>${usd(totalValue, solUsd)} · Unrealized ${dot(totalUnreal)} ${fmtSignedSol(totalUnreal)} · Total PnL ${dot(totalAll)} <b>${fmtSignedSol(totalAll)}</b>`,
    "",
  ];
  return { text: [...header, ...lines].join("\n"), kb };
}

export function positionCard(
  p: OpenPositionState,
  settings: BotSettings,
  solUsd: number | null,
  statusLine?: string
): View {
  const pnl = computePositionPnl(p);
  const isControl = p.strategy === CONTROL_STRATEGY;
  const flags = [p.tp1Taken ? "TP1✅" : "", p.tp2Taken ? "TP2✅" : ""].filter(Boolean).join(" ");
  const heldMin = (Date.now() - p.openedAt.getTime()) / 60000;

  const lines = [
    `📦 <b>#${p.id} ${esc(p.symbol)}</b> ${isControl ? "🔒 <code>CONTROL</code>" : `<code>${esc(p.strategy)}</code>`} · ${p.mode.toUpperCase()}`,
    `Held ${fmtAgeMinutes(heldMin)} · <b>${p.remainingPct}%</b> remaining ${flags}`,
    "",
    `${dot(pnl.totalSol)} <b>${fmtPct(pnl.totalPct)}</b>  (${fmtSignedSol(pnl.totalSol)} SOL${usd(pnl.totalSol, solUsd)})`,
    `Value ${fmtSol(pnl.valueSol)} SOL${usd(pnl.valueSol, solUsd)} · cost ${fmtSol(pnl.costBasisRemainingSol)} SOL`,
    `Unrealized ${fmtSignedSol(pnl.unrealizedSol)} · Realized ${fmtSignedSol(pnl.realizedSol)} SOL`,
    "",
    `Entry ${fmtPrice(p.entryPriceUsd)} → Now ${fmtPrice(p.lastPriceUsd)} (<b>${pnl.priceMultiple.toFixed(2)}x</b>) · Peak ${fmtPct(pnl.peakPct, 0)}`,
    `Liq ${fmtUsd(p.lastLiquidityUsd)} (entry ${fmtUsd(p.entryLiquidityUsd)})`,
  ];
  if (!isControl) {
    lines.push(`🏦 <i>${esc(sellInitialMessage(sellInitialPct(p)))}</i>`);
  }
  if (statusLine) lines.push("", statusLine);
  lines.push("", `<code>${esc(p.mintAddress)}</code>`);

  const kb = new InlineKeyboard();
  if (isControl) {
    kb.text("🔒 Scientific hold (locked by PROTOCOL.md)", `noop:${p.id}`).row();
  } else {
    for (const pct of settings.sellPresetsPct.slice(0, 3)) kb.text(`💸 ${pct}%`, `sell:${p.id}:${pct}`);
    kb.row();
    kb.text("🏦 Sell Initial", `sini:${p.id}`).text("✏️ Sell X%", `sellx:${p.id}`).row();
    kb.text("➕ Add 0.1", `padd:${p.id}`).text("🎯 TP +50%", `tp:${p.id}:50`).text("🎯 TP +100%", `tp:${p.id}:100`).row();
    kb.text("🛑 SL -15%", `sl:${p.id}:15`).text("🛑 SL -30%", `sl:${p.id}:30`).row();
  }
  kb.text("🔄 Refresh", `posr:${p.id}`)
    .text("📊 Chart", `posc:${p.id}`)
    .text("⬅️ List", "posl")
    .text("📈 Token", `open:${p.mintAddress}`);
  return { text: lines.join("\n"), kb };
}

// ---------------------------------------------------------------------------
// PnL + history
// ---------------------------------------------------------------------------

function pnlRow(label: string, w: { trades: number; wins: number; pnlSol: number }): string {
  const wr = w.trades > 0 ? `${((w.wins / w.trades) * 100).toFixed(0)}%` : "—";
  return `${dot(w.pnlSol)} <b>${label}</b> ${fmtSignedSol(w.pnlSol)} SOL · ${w.trades} trades · WR ${wr}`;
}

export function pnlReport(
  b: PnlBreakdown,
  open: { count: number; deployedSol: number; unrealizedSol: number }
): View {
  const lines = [
    `💼 <b>PnL</b> · <code>${b.mode.toUpperCase()}</code> <i>(paper and live are never mixed)</i>`,
    "",
    pnlRow("24h", b.day),
    pnlRow("7d ", b.week),
    pnlRow("30d", b.month),
    pnlRow("All", b.all),
    "",
    `Volume ${fmtSol(b.volumeSol)} SOL · Avg hold ${fmtAgeMinutes(b.avgHoldMin)}`,
    `Best ${b.bestSol === null ? "N/A" : fmtSignedSol(b.bestSol)} · Worst ${b.worstSol === null ? "N/A" : fmtSignedSol(b.worstSol)} SOL`,
    "",
    `Open: ${open.count} positions · ${fmtSol(open.deployedSol)} SOL deployed · unrealized ${fmtSignedSol(open.unrealizedSol)} SOL`,
  ];
  const kb = new InlineKeyboard().text("🧾 History", "menu:hist").text("📈 Positions", "menu:pos");
  return { text: lines.join("\n"), kb };
}

export function historyView(trades: ClosedTrade[], mode: string): View {
  const kb = new InlineKeyboard().text("💼 PnL", "menu:pnl").text("📈 Positions", "menu:pos");
  if (trades.length === 0) {
    return { text: `🧾 No closed ${mode} trades yet.`, kb };
  }
  const lines = [`🧾 <b>Last ${trades.length} closed trades</b> · <code>${mode.toUpperCase()}</code>`, ""];
  for (const t of trades) {
    const held = (t.closedAt.getTime() - t.openedAt.getTime()) / 60000;
    lines.push(
      `${dot(t.pnlSol)} <b>${esc(t.symbol)}</b> ${fmtPct(t.pnlPct)} (${fmtSignedSol(t.pnlSol)} SOL) · ${fmtAgeMinutes(held)} · <i>${esc(t.exitReason ?? "closed")}</i>`
    );
  }
  return { text: lines.join("\n"), kb };
}

// ---------------------------------------------------------------------------
// Wallet
// ---------------------------------------------------------------------------

export interface WalletHolding {
  mint: string;
  symbol: string;
  uiAmount: number;
  valueUsd: number | null;
}

export function walletView(snap: WalletBalanceSnapshot, solUsd: number | null, holdings: WalletHolding[]): View {
  const tokensUsd = holdings.reduce((a, h) => a + (h.valueUsd ?? 0), 0);
  const solUsdVal = solUsd ? snap.solBalance * solUsd : 0;
  const lines = [
    `👛 <b>Wallet</b> · <code>${config.executionMode.toUpperCase()}</code>`,
    `<code>${esc(snap.address)}</code>`,
    "",
    `◎ <b>${fmtSol(snap.solBalance)} SOL</b>${solUsd ? ` (~${fmtUsd(solUsdVal)})` : ""}`,
    `Tokens ${holdings.length}${tokensUsd > 0 ? ` · ~${fmtUsd(tokensUsd)}` : ""}${solUsd ? ` · Total ~${fmtUsd(solUsdVal + tokensUsd)}` : ""}`,
    "",
  ];
  const kb = new InlineKeyboard();
  if (holdings.length === 0) {
    lines.push("<i>No SPL tokens held.</i>");
  } else {
    holdings.slice(0, 12).forEach((h, i) => {
      lines.push(
        `• <b>${esc(h.symbol)}</b> ${fmtTokens(h.uiAmount)}${h.valueUsd !== null ? ` · ${fmtUsd(h.valueUsd)}` : ""} <code>${shortAddr(h.mint, 4, 4)}</code>`
      );
      kb.text(`${h.symbol.slice(0, 10)}`, `open:${h.mint}`);
      if (i % 3 === 2) kb.row();
    });
    kb.row();
  }
  kb.text("🔄 Refresh", "walletr");
  return { text: lines.join("\n"), kb };
}

// ---------------------------------------------------------------------------
// Discovery (trending / new migrations) — recorder dataset only
// ---------------------------------------------------------------------------

export function discoveryView(
  kind: "trend" | "new",
  rows: DiscoveryRow[],
  opts: { gkOnly: boolean }
): View {
  const kb = new InlineKeyboard();
  const title = kind === "trend" ? "🔥 <b>Trending</b>" : "🆕 <b>New migrations</b>";
  const scope = kind === "trend" ? (opts.gkOnly ? "Gatekeeper-qualified, by 5m volume" : "all tracked, by 5m volume") : "latest caught by the recorder";
  const lines = [`${title} <i>(${scope})</i>`, ""];

  if (rows.length === 0) {
    lines.push("<i>Nothing matching right now. The recorder only covers migrated tokens it is tracking.</i>");
  }
  rows.forEach((r, i) => {
    const age = fmtAgeMinutes((Date.now() - r.migratedAt.getTime()) / 60000);
    const ch = r.change1hPct === null ? "" : ` · 1h ${dot(r.change1hPct)}${fmtPct(r.change1hPct, 0)}`;
    lines.push(
      `${i + 1}. ${r.gatekeeperPassed ? "✅" : "▫️"} <b>${esc(r.symbol)}</b> <i>${esc(r.venue)}</i> · MC ${fmtUsd(r.fdvUsd)} · Liq ${fmtUsd(r.liquidityUsd)} · 5m vol ${fmtUsd(r.volume5mUsd)} (${r.buys5m}B/${r.sells5m}S)${ch} · ${age}`
    );
    kb.text(`${i + 1}. ${r.symbol.slice(0, 9)}`, `open:${r.mint}`);
    if (i % 3 === 2) kb.row();
  });
  if (rows.length % 3 !== 0) kb.row();

  if (kind === "trend") {
    kb.text(opts.gkOnly ? "Show all" : "GK only", opts.gkOnly ? "trend:all" : "trend:gk").text("🆕 New", "menu:new");
  } else {
    kb.text("🔥 Trending", "menu:trend");
  }
  kb.text("🔄", kind === "trend" ? (opts.gkOnly ? "trend:gk" : "trend:all") : "newr");
  return { text: lines.join("\n"), kb };
}

// ---------------------------------------------------------------------------
// Main menu
// ---------------------------------------------------------------------------

export function mainMenu(chatId: string | number): View {
  const kb = new InlineKeyboard()
    .text("📈 Positions", "menu:pos")
    .text("👛 Wallet", "menu:wallet")
    .text("💼 PnL", "menu:pnl")
    .row()
    .text("🔥 Trending", "menu:trend")
    .text("🆕 New", "menu:new")
    .text("🧾 History", "menu:hist")
    .row()
    .text("🎯 Orders", "menu:orders")
    .text("👁 Watchlist", "menu:watch")
    .text("🐋 Copy", "menu:copy")
    .row()
    .text("⚙️ Settings", "menu:settings")
    .text("🚨 Panic", "menu:panic");
  const text = [
    `<b>Trading OS</b> · mode <code>${config.executionMode.toUpperCase()}</code>`,
    `Chat ID <code>${esc(chatId)}</code>`,
    "",
    "Paste any <b>token address</b>, DexScreener / Pump.fun / Birdeye link or a tweet to get the full audit card with one-tap buys.",
    "",
    "<i>Buys are always Gatekeeper-gated (RULES.md). Max trade " + config.maxTradeSol + " SOL.</i>",
  ].join("\n");
  return { text, kb };
}
