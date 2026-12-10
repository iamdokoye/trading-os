/**
 * Token card (HTML) + action keyboard. Replaces the old Markdown card in bot.ts.
 *
 * Buys stay gated on the Gatekeeper per docs/RULES.md: when the audit fails we do NOT silently
 * hide the buy row — we show a "Buy blocked — why?" button so the operator sees the reason.
 */
import { InlineKeyboard } from "grammy";
import { config } from "../config.js";
import type { DbTokenHistory, BotSettings } from "../db.js";
import type { OpenPositionState } from "../exit_analyzer.js";
import type { GatekeeperReport } from "../gatekeeper.js";
import type { ResolvedToken } from "../parser.js";
import {
  dot,
  esc,
  fmtAgeMinutes,
  fmtCount,
  fmtPct,
  fmtPrice,
  fmtSignedSol,
  fmtSol,
  fmtTokens,
  fmtUsd,
  link,
} from "./format.js";
import { computePositionPnl } from "./pnl.js";
import { inspectMetadataUrl } from "./url_safety.js";

export interface CardContext {
  dbHist: DbTokenHistory;
  /** Operator wallet SOL balance, if known. */
  walletSol: number | null;
  /** UI amount of this token currently in the wallet, if known. */
  heldUi: number | null;
  /** Open positions on this mint. */
  positions: OpenPositionState[];
  note?: string;
  live?: boolean;
}

function txLine(label: string, t?: { buys?: number; sells?: number }): string | null {
  if (!t) return null;
  const b = t.buys ?? 0;
  const s = t.sells ?? 0;
  return `${label} ${fmtCount(b)}🟢/${fmtCount(s)}🔴`;
}

function formatMetadataLink(label: string, rawUrl: string): string {
  const check = inspectMetadataUrl(rawUrl);
  if (check.safe && check.normalizedUrl) {
    return link(label, check.normalizedUrl);
  }
  return `⚠️ ${esc(label)} (blocked: ${esc(check.reason ?? "unsafe")})`;
}

export function socialLinks(token: ResolvedToken): string[] {
  const out: string[] = [];
  const info = token.rawPair?.info;
  for (const s of info?.socials ?? []) {
    if (!s.url) continue;
    const t = (s.type || "").toLowerCase();
    const label = t === "twitter" ? "𝕏" : t === "telegram" ? "TG" : t === "discord" ? "Discord" : s.type || "Link";
    out.push(formatMetadataLink(label, s.url));
  }
  for (const w of info?.websites ?? []) {
    if (w.url) out.push(formatMetadataLink("Web", w.url));
  }
  return out;
}

export function formatTokenCard(token: ResolvedToken, report: GatekeeperReport, cx: CardContext): string {
  const pair = token.rawPair;
  const mc = pair?.marketCap ?? token.fdvUsd;
  const venue = `${esc(token.venue)}${token.isBondingCurve ? " · bonding curve" : ""}`;
  const verdict = report.passed ? "✅ <b>PASS</b>" : "🛑 <b>REJECT</b>";

  const pc = pair?.priceChange;
  const changes = [
    `5m ${dot(pc?.m5)}${fmtPct(pc?.m5)}`,
    `1h ${dot(pc?.h1)}${fmtPct(pc?.h1)}`,
    `6h ${dot(pc?.h6)}${fmtPct(pc?.h6)}`,
    `24h ${dot(pc?.h24)}${fmtPct(pc?.h24)}`,
  ].join(" · ");

  const txns = [txLine("5m", pair?.txns?.m5), txLine("1h", pair?.txns?.h1), txLine("24h", pair?.txns?.h24)]
    .filter(Boolean)
    .join(" · ");

  const liqToMc = mc > 0 && token.liquidityUsd > 0 ? ` (${((token.liquidityUsd / mc) * 100).toFixed(1)}% of MC)` : "";

  const authOk = report.mintAuthorityRevoked && report.freezeAuthorityRevoked;
  const authStr = authOk
    ? "Mint ✅ Freeze ✅"
    : `Mint ${report.mintAuthorityRevoked === null ? "❓" : report.mintAuthorityRevoked ? "✅" : "❌"} Freeze ${
        report.freezeAuthorityRevoked === null ? "❓" : report.freezeAuthorityRevoked ? "✅" : "❌"
      }`;

  const rc = report.rugCheck;
  const dangers = rc.risks.filter((r) => r.level?.toLowerCase() === "danger").map((r) => r.name);
  const rcStr =
    rc.status === "ok"
      ? `score ${rc.score ?? "N/A"}${dangers.length ? ` · ⚠️ ${esc(dangers.slice(0, 3).join(", "))}` : ""}`
      : esc(rc.status);

  const lines: string[] = [
    `${report.passed ? "🟢" : "🔴"} <b>${esc(token.symbol)}</b> · ${esc(token.name)}  <i>[${venue}]</i>`,
    `<code>${esc(token.mint)}</code>`,
    "",
    `💰 <b>${fmtPrice(token.priceUsd)}</b>   MC <b>${fmtUsd(mc)}</b>`,
    `📈 ${changes}`,
    `💧 Liq <b>${fmtUsd(token.liquidityUsd)}</b>${liqToMc}`,
    `📊 Vol 1h ${fmtUsd(token.volume1hUsd)}${pair?.volume?.h24 ? ` · 24h ${fmtUsd(pair.volume.h24)}` : ""}`,
  ];
  if (txns) lines.push(`🔁 ${txns}`);
  lines.push(`🕐 Age ${fmtAgeMinutes(report.poolAgeMinutes)}`);

  lines.push(
    "",
    `🛡 <b>Gatekeeper ${verdict}</b>`,
    `  ${authStr} · Top10 ${
      report.top10ExclVaultPct !== null ? `${report.top10ExclVaultPct}%` : "N/A"
    } <i>(max ${config.maxTop10ConcentrationPct}%)</i>`,
    `  RugCheck: ${rcStr}`
  );

  if (cx.dbHist.isTracked) {
    const dd =
      cx.dbHist.drawdownFromPeakPct !== null ? ` · DD -${cx.dbHist.drawdownFromPeakPct.toFixed(1)}%` : "";
    lines.push(`  OS DB: tracked (${cx.dbHist.snapshotCount} snaps${dd})`);
  }

  // Operator context: wallet + holdings + open positions on this mint
  const ctxBits: string[] = [];
  if (cx.walletSol !== null) ctxBits.push(`👛 ${fmtSol(cx.walletSol)} SOL`);
  if (cx.heldUi !== null && cx.heldUi > 0) {
    ctxBits.push(`Holding ${fmtTokens(cx.heldUi)} ${esc(token.symbol)} (~${fmtUsd(cx.heldUi * token.priceUsd)})`);
  }
  if (ctxBits.length) lines.push("", ctxBits.join(" · "));

  for (const p of cx.positions) {
    const pnl = computePositionPnl(p);
    lines.push(
      `📦 #${p.id} ${dot(pnl.totalSol)} <b>${fmtPct(pnl.totalPct)}</b> (${fmtSignedSol(pnl.totalSol)} SOL) · ${p.remainingPct}% left`
    );
  }

  if (report.failures.length) {
    lines.push("", "<b>Blocked by RULES.md:</b>");
    for (const f of report.failures) lines.push(`  ❌ ${esc(f)}`);
  }
  if (report.warnings.length) {
    lines.push("", "<b>Warnings:</b>");
    for (const w of report.warnings.slice(0, 4)) lines.push(`  ⚠️ ${esc(w)}`);
  }

  const socials = socialLinks(token);
  if (socials.length) lines.push("", socials.join(" · "));
  if (cx.note) lines.push("", cx.note);

  lines.push(
    "",
    `<i>${cx.live ? "🔴 LIVE · " : ""}audit ${report.latencyMs}ms · ${config.executionMode.toUpperCase()} · ${new Date().toISOString().slice(11, 19)}Z</i>`
  );
  return lines.join("\n");
}

export interface KeyboardOptions {
  live: boolean;
  /** Open position ids on this mint, used to show the Sell row. */
  positionIds: number[];
}

export function buildTokenKeyboard(
  token: ResolvedToken,
  report: GatekeeperReport,
  dbHist: DbTokenHistory,
  settings: BotSettings,
  opts: KeyboardOptions
): InlineKeyboard {
  const m = token.mint;
  const kb = new InlineKeyboard();

  if (report.passed) {
    const icon = config.executionMode === "live" ? "⚡" : "🧪";
    const presets = settings.buyPresetsSol.slice(0, 4);
    presets.forEach((amt, i) => {
      kb.text(`${icon} ${amt} SOL`, `buy:${m}:${amt}`);
      if (i % 2 === 1) kb.row();
    });
    if (presets.length % 2 === 1) kb.row();
    kb.text("✏️ Custom", `buyc:${m}`).text("🎯 Dip Buy", `dip:${m}`).row();
  } else {
    kb.text("🛑 Buy blocked — why?", `why:${m}`).row();
  }

  if (opts.positionIds.length > 0) {
    kb.text(`📦 Position${opts.positionIds.length > 1 ? "s" : ""}`, `posm:${m}`).row();
  }

  kb.text(opts.live ? "⏹ Stop live" : "🔴 Live 2m", `live:${m}`).text("🔄 Refresh", `ref:${m}`).row();
  kb.text("👁 Watch", `wat:${m}`).text("📊 Chart", `chart:${m}`);
  if (!dbHist.isTracked) kb.text("📡 Track 6h", `track:${m}`);
  kb.row();

  if (token.dexScreenerUrl) kb.url("DexScreener", token.dexScreenerUrl);
  kb.url("Birdeye", `https://birdeye.so/token/${m}?chain=solana`)
    .url("RugCheck", `https://rugcheck.xyz/tokens/${m}`)
    .row();
  kb.url("Solscan", `https://solscan.io/token/${m}`).url("𝕏 Search", `https://x.com/search?q=${encodeURIComponent(m)}`);

  return kb;
}
