/**
 * Pure position PnL math. The executor's `sellPct` is a percentage of the REMAINING position
 * (see handleManualSellJob in worker-exec.ts), and every helper here follows that convention.
 */
import type { OpenPositionState } from "../exit_analyzer.js";

export type PnlInput = Pick<
  OpenPositionState,
  "entrySol" | "remainingPct" | "entryPriceUsd" | "lastPriceUsd" | "peakPriceUsd" | "realizedSol"
>;

export interface PositionPnl {
  /** Cost basis (SOL) of the part of the position still held. */
  costBasisRemainingSol: number;
  /** Mark-to-market value (SOL) of the part still held. */
  valueSol: number;
  unrealizedSol: number;
  realizedSol: number;
  /** realized + unrealized, relative to the full original entry. */
  totalSol: number;
  totalPct: number;
  /** last / entry price multiple (e.g. 2.5 = 2.5x). */
  priceMultiple: number;
  pricePct: number;
  peakPct: number;
}

export function computePositionPnl(p: PnlInput): PositionPnl {
  const entry = p.entryPriceUsd;
  const multiple = entry > 0 ? p.lastPriceUsd / entry : 0;
  const costBasisRemainingSol = p.entrySol * (p.remainingPct / 100);
  const valueSol = entry > 0 ? costBasisRemainingSol * multiple : 0;
  const unrealizedSol = valueSol - costBasisRemainingSol;
  const totalSol = p.realizedSol + valueSol - p.entrySol;
  return {
    costBasisRemainingSol,
    valueSol,
    unrealizedSol,
    realizedSol: p.realizedSol,
    totalSol,
    totalPct: p.entrySol > 0 ? (totalSol / p.entrySol) * 100 : 0,
    priceMultiple: multiple,
    pricePct: entry > 0 ? (multiple - 1) * 100 : 0,
    peakPct: entry > 0 ? (p.peakPriceUsd / entry - 1) * 100 : 0,
  };
}

export type SellInitialResult =
  | { ok: true; pct: number }
  | { ok: false; reason: "recovered" | "no_value" | "underwater" };

/**
 * Percent of the REMAINING position to sell so that proceeds repay the still-unrecovered initial
 * investment ("sell initials", "take out the principal"). Rounded up so we never fall short.
 */
export function sellInitialPct(p: PnlInput): SellInitialResult {
  const need = p.entrySol - p.realizedSol;
  if (need <= 0) return { ok: false, reason: "recovered" };
  const { valueSol } = computePositionPnl(p);
  if (valueSol <= 0) return { ok: false, reason: "no_value" };
  const pct = (need / valueSol) * 100;
  if (pct >= 100) return { ok: false, reason: "underwater" };
  return { ok: true, pct: Math.min(99, Math.max(1, Math.ceil(pct))) };
}

export function sellInitialMessage(r: SellInitialResult): string {
  if (r.ok) return `Sell ${r.pct}% to recover your initial`;
  if (r.reason === "recovered") return "Initial already recovered";
  if (r.reason === "no_value") return "No position value to sell";
  return "Position is below your initial; selling can't recover it";
}
