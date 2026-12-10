/**
 * Read-only Post-Trade Analytical Journal (docs/RULES.md §1.2).
 *
 * Strictly analytical: summarizes closed trades by strategy and exit reason
 * into a deterministic operator digest, with optional LLM narrative commentary
 * over aggregate metrics only (never touches execution, sizing, risk, or keys).
 */
import type { ClosedTrade } from "./db.js";
import { dot, esc, fmtAgeMinutes, fmtPct, fmtSignedSol } from "./tg/format.js";

export interface StrategyStats {
  strategy: string;
  trades: number;
  wins: number;
  winRatePct: number;
  pnlSol: number;
}

export interface ExitReasonStats {
  reason: string;
  trades: number;
  wins: number;
  pnlSol: number;
  avgPnlPct: number;
}

export interface TradeJournalSummary {
  mode: "paper" | "live";
  windowDays: number;
  totalTrades: number;
  wins: number;
  losses: number;
  winRatePct: number;
  netPnlSol: number;
  grossProfitSol: number;
  grossLossSol: number;
  profitFactor: number | null;
  avgHoldMin: number;
  bestTrade: ClosedTrade | null;
  worstTrade: ClosedTrade | null;
  byStrategy: StrategyStats[];
  byExitReason: ExitReasonStats[];
  observations: string[];
}

export function summarizeClosedTrades(
  trades: ClosedTrade[],
  mode: "paper" | "live",
  windowDays = 7
): TradeJournalSummary {
  if (trades.length === 0) {
    return {
      mode,
      windowDays,
      totalTrades: 0,
      wins: 0,
      losses: 0,
      winRatePct: 0,
      netPnlSol: 0,
      grossProfitSol: 0,
      grossLossSol: 0,
      profitFactor: null,
      avgHoldMin: 0,
      bestTrade: null,
      worstTrade: null,
      byStrategy: [],
      byExitReason: [],
      observations: ["No closed trades recorded in this window."],
    };
  }

  let wins = 0;
  let netPnlSol = 0;
  let grossProfitSol = 0;
  let grossLossSol = 0;
  let totalHoldMin = 0;
  let bestTrade = trades[0];
  let worstTrade = trades[0];

  const stratMap = new Map<string, { trades: number; wins: number; pnlSol: number }>();
  const exitMap = new Map<string, { trades: number; wins: number; pnlSol: number; pctSum: number }>();

  for (const t of trades) {
    const isWin = t.pnlSol > 0;
    if (isWin) {
      wins++;
      grossProfitSol += t.pnlSol;
    } else {
      grossLossSol += Math.abs(t.pnlSol);
    }
    netPnlSol += t.pnlSol;
    totalHoldMin += Math.max(0, (t.closedAt.getTime() - t.openedAt.getTime()) / 60_000);

    if (t.pnlSol > bestTrade.pnlSol) bestTrade = t;
    if (t.pnlSol < worstTrade.pnlSol) worstTrade = t;

    const s = stratMap.get(t.strategy) ?? { trades: 0, wins: 0, pnlSol: 0 };
    s.trades++;
    if (isWin) s.wins++;
    s.pnlSol += t.pnlSol;
    stratMap.set(t.strategy, s);

    const reason = t.exitReason || "UNKNOWN";
    const e = exitMap.get(reason) ?? { trades: 0, wins: 0, pnlSol: 0, pctSum: 0 };
    e.trades++;
    if (isWin) e.wins++;
    e.pnlSol += t.pnlSol;
    e.pctSum += t.pnlPct;
    exitMap.set(reason, e);
  }

  const byStrategy: StrategyStats[] = Array.from(stratMap.entries())
    .map(([strategy, s]) => ({
      strategy,
      trades: s.trades,
      wins: s.wins,
      winRatePct: (s.wins / s.trades) * 100,
      pnlSol: s.pnlSol,
    }))
    .sort((a, b) => b.pnlSol - a.pnlSol);

  const byExitReason: ExitReasonStats[] = Array.from(exitMap.entries())
    .map(([reason, e]) => ({
      reason,
      trades: e.trades,
      wins: e.wins,
      pnlSol: e.pnlSol,
      avgPnlPct: e.pctSum / e.trades,
    }))
    .sort((a, b) => b.trades - a.trades);

  const profitFactor = grossLossSol > 0 ? grossProfitSol / grossLossSol : grossProfitSol > 0 ? Infinity : null;
  const winRatePct = (wins / trades.length) * 100;
  const avgHoldMin = totalHoldMin / trades.length;

  const observations: string[] = [];
  const topStrat = byStrategy[0];
  const botStrat = byStrategy[byStrategy.length - 1];
  if (topStrat && topStrat.pnlSol > 0) {
    observations.push(
      `Best sleeve: ${topStrat.strategy} (${topStrat.pnlSol >= 0 ? "+" : ""}${topStrat.pnlSol.toFixed(4)} SOL across ${topStrat.trades} trades).`
    );
  }
  if (botStrat && botStrat.pnlSol < 0 && botStrat.strategy !== topStrat?.strategy) {
    observations.push(
      `Main drag: ${botStrat.strategy} (${botStrat.pnlSol.toFixed(4)} SOL, ${botStrat.winRatePct.toFixed(0)}% win rate).`
    );
  }
  const hardStops = exitMap.get("HARD_STOP");
  if (hardStops && hardStops.trades / trades.length >= 0.4) {
    observations.push(
      `High HARD_STOP share (${hardStops.trades}/${trades.length}) — inspect entry timing or pre-entry Shield threshold.`
    );
  }
  const dumpExits = exitMap.get("PREDICTIVE_DUMP_EXIT");
  if (dumpExits && dumpExits.trades > 0) {
    const avgDumpPct = dumpExits.pctSum / dumpExits.trades;
    observations.push(
      `Predictive Shield cut ${dumpExits.trades} position(s) early via PREDICTIVE_DUMP_EXIT (avg ${avgDumpPct.toFixed(1)}%).`
    );
  }
  if (observations.length === 0) {
    observations.push("Outcomes are balanced across exit layers with no single dominant leak.");
  }

  return {
    mode,
    windowDays,
    totalTrades: trades.length,
    wins,
    losses: trades.length - wins,
    winRatePct,
    netPnlSol,
    grossProfitSol,
    grossLossSol,
    profitFactor,
    avgHoldMin,
    bestTrade,
    worstTrade,
    byStrategy,
    byExitReason,
    observations,
  };
}

export function formatJournalHtml(summary: TradeJournalSummary, llmNote?: string | null): string {
  if (summary.totalTrades === 0) {
    return `📓 <b>Trade Journal (${summary.mode.toUpperCase()} · ${summary.windowDays}d)</b>\n\nNo closed trades recorded in the last ${summary.windowDays} days.`;
  }

  const pfStr =
    summary.profitFactor === null
      ? "N/A"
      : !Number.isFinite(summary.profitFactor)
        ? "∞"
        : summary.profitFactor.toFixed(2);

  const lines: string[] = [
    `📓 <b>Trade Journal (${summary.mode.toUpperCase()} · ${summary.windowDays}d)</b>`,
    `${dot(summary.netPnlSol)} Net <b>${fmtSignedSol(summary.netPnlSol)} SOL</b> · ${summary.wins}/${summary.totalTrades} wins (${summary.winRatePct.toFixed(0)}%) · PF <b>${pfStr}</b> · Avg hold ${fmtAgeMinutes(summary.avgHoldMin)}`,
    "",
    "<b>By Strategy</b>",
  ];

  for (const s of summary.byStrategy.slice(0, 6)) {
    lines.push(
      `  ${dot(s.pnlSol)} <code>${esc(s.strategy)}</code>: ${fmtSignedSol(s.pnlSol)} SOL · ${s.wins}/${s.trades} (${s.winRatePct.toFixed(0)}%)`
    );
  }

  lines.push("", "<b>By Exit Reason</b>");
  for (const e of summary.byExitReason.slice(0, 6)) {
    lines.push(
      `  • <code>${esc(e.reason)}</code>: ${e.trades}x · ${fmtSignedSol(e.pnlSol)} SOL (avg ${fmtPct(e.avgPnlPct)})`
    );
  }

  if (summary.bestTrade && summary.worstTrade) {
    lines.push(
      "",
      `🏆 Best: <b>${esc(summary.bestTrade.symbol)}</b> ${fmtSignedSol(summary.bestTrade.pnlSol)} SOL (${fmtPct(summary.bestTrade.pnlPct)})`,
      `💀 Worst: <b>${esc(summary.worstTrade.symbol)}</b> ${fmtSignedSol(summary.worstTrade.pnlSol)} SOL (${fmtPct(summary.worstTrade.pnlPct)})`
    );
  }

  lines.push("", "<b>Takeaways</b>");
  for (const obs of summary.observations) {
    lines.push(`  • ${esc(obs)}`);
  }

  if (llmNote) {
    lines.push("", `<i>AI Note (read-only): ${esc(llmNote.slice(0, 500))}</i>`);
  }

  return lines.join("\n");
}

/**
 * Generates a read-only analytical journal over closed trades.
 * Optionally queries an OpenAI-compatible chat endpoint if JOURNAL_LLM_API_KEY
 * is set, passing only aggregate trade statistics (never keys or secrets).
 */
export async function generateTradeJournalHtml(
  trades: ClosedTrade[],
  mode: "paper" | "live",
  windowDays = 7
): Promise<string> {
  const summary = summarizeClosedTrades(trades, mode, windowDays);
  if (summary.totalTrades === 0) {
    return formatJournalHtml(summary);
  }

  const apiKey = process.env.JOURNAL_LLM_API_KEY || "";
  const apiUrl = process.env.JOURNAL_LLM_URL || "https://api.openai.com/v1/chat/completions";
  const model = process.env.JOURNAL_LLM_MODEL || "gpt-4o-mini";

  let llmNote: string | null = null;
  if (apiKey) {
    try {
      const payloadStats = {
        mode: summary.mode,
        windowDays: summary.windowDays,
        totalTrades: summary.totalTrades,
        winRatePct: Number(summary.winRatePct.toFixed(1)),
        netPnlSol: Number(summary.netPnlSol.toFixed(4)),
        byStrategy: summary.byStrategy,
        byExitReason: summary.byExitReason,
      };
      const controller = new AbortController();
      const timer = setTimeout(() => controller.abort(), 6000);
      try {
        const resp = await fetch(apiUrl, {
          method: "POST",
          headers: {
            "Content-Type": "application/json",
            Authorization: `Bearer ${apiKey}`,
          },
          body: JSON.stringify({
            model,
            temperature: 0.2,
            max_tokens: 180,
            messages: [
              {
                role: "system",
                content:
                  "You are a concise quantitative trading journal reviewer. Summarize the key performance pattern and one concrete research hypothesis in 2 short sentences. Do not suggest changing live risk limits or executing trades directly.",
              },
              { role: "user", content: JSON.stringify(payloadStats) },
            ],
          }),
          signal: controller.signal,
        });
        if (resp.ok) {
          const data = (await resp.json()) as {
            choices?: Array<{ message?: { content?: string } }>;
          };
          llmNote = data.choices?.[0]?.message?.content?.trim() || null;
        }
      } finally {
        clearTimeout(timer);
      }
    } catch {
      llmNote = null;
    }
  }

  return formatJournalHtml(summary, llmNote);
}
