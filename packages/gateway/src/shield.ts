import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { dbPool } from "./db.js";
import type { GatekeeperReport } from "./gatekeeper.js";
import type { ResolvedToken } from "./parser.js";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const CHAMPION_MODEL_PATH = path.resolve(__dirname, "../../shield/models/champion.json");
const SEED_CHAMPION_MODEL_PATH = path.resolve(__dirname, "../../shield/models-seed/champion.json");

export type GbdtNode =
  | { v: number }
  | { f: number; thr: number; l: GbdtNode; r: GbdtNode };

export interface ShieldHead {
  model_type?: "logistic" | "gbdt";
  // Logistic fields
  mean?: number[];
  std?: number[];
  weights?: number[];
  bias?: number;
  // GBDT fields (schema v3)
  base_score?: number;
  learning_rate?: number;
  feature_importances?: number[];
  trees?: GbdtNode[];
}

export interface ShieldArtifact {
  schema_version?: number;
  model_version: string;
  feature_names: string[];
  heads: {
    is_rug?: ShieldHead;
    is_dump_5m?: ShieldHead;
    is_winner_2x?: ShieldHead;
    is_winner_30pct_30m?: ShieldHead;
  };
}

export interface ShieldFeatures {
  log_liq_usd: number;
  liq_to_fdv_ratio: number;
  liq_change_5m_pct: number;
  liq_drawdown_peak_pct: number;
  ret_5m_pct: number;
  price_drawdown_peak_pct: number;
  vol_1h_to_liq_ratio: number;
  vol_5m_to_liq_ratio: number;
  buys_sells_imbalance: number;
  tx_velocity_5m: number;
  top_10_holder_pct: number;
  mint_revoked: number;
  freeze_revoked: number;
  lp_burned_or_locked: number;
  has_socials: number;
  has_unicode_spoof: number;
  copycat_ticker_count: number;
  symbol_hype_score: number;
  // v3 non-linear & launch features (optional for backwards compatibility with v2 callers)
  log_avg_tx_usd?: number;
  buy_sell_ratio?: number;
  log_curve_fill_sec?: number;
  vel_x_avg_tx?: number;
}

export interface ShieldScoreResult {
  modelVersion: string;
  pRug: number;
  pDump5m: number;
  pWinner2x: number;
  pWinner30m?: number;
  blockEntry: boolean;
  emergencyExit: boolean;
  reasons: string[];
}

let cachedArtifact: { path: string; mtimeMs: number; artifact: ShieldArtifact } | null = null;

function loadChampionArtifact(): ShieldArtifact | null {
  for (const modelPath of [CHAMPION_MODEL_PATH, SEED_CHAMPION_MODEL_PATH]) {
    try {
      const st = fs.statSync(modelPath);
      if (cachedArtifact && cachedArtifact.mtimeMs === st.mtimeMs && cachedArtifact.path === modelPath) {
        return cachedArtifact.artifact;
      }
      const parsed = JSON.parse(fs.readFileSync(modelPath, "utf8")) as ShieldArtifact;
      cachedArtifact = { path: modelPath, mtimeMs: st.mtimeMs, artifact: parsed };
      return parsed;
    } catch {
      // Try fallback path
    }
  }
  return null;
}

function sigmoid(z: number): number {
  const clipped = Math.max(-30, Math.min(30, z));
  return 1 / (1 + Math.exp(-clipped));
}

function evalGbdtTree(node: GbdtNode, vec: number[]): number {
  let cur: GbdtNode = node;
  while (!("v" in cur)) {
    const val = vec[cur.f] ?? 0;
    cur = val <= cur.thr ? cur.l : cur.r;
  }
  return cur.v;
}

export function scoreHead(head: ShieldHead | undefined, vec: number[]): number {
  if (!head) return 0.5;
  if (head.model_type === "gbdt" && Array.isArray(head.trees)) {
    let z = head.base_score ?? 0;
    const lr = head.learning_rate ?? 0.1;
    for (const tree of head.trees) {
      z += lr * evalGbdtTree(tree, vec);
    }
    return Number(sigmoid(z).toFixed(4));
  }
  let z = head.bias ?? 0;
  const mean = head.mean ?? [];
  const std = head.std ?? [];
  const weights = head.weights ?? [];
  for (let i = 0; i < vec.length; i++) {
    const sd = Math.abs(std[i] ?? 1) >= 1e-6 ? (std[i] ?? 1) : 1;
    z += ((vec[i] - (mean[i] ?? 0)) / sd) * (weights[i] ?? 0);
  }
  return Number(sigmoid(z).toFixed(4));
}

export function extractTokenTextSignals(
  symbol: string,
  name: string,
  hasSocials: boolean,
  copycatTickerCount = 0
): Pick<ShieldFeatures, "has_socials" | "has_unicode_spoof" | "copycat_ticker_count" | "symbol_hype_score"> {
  const combined = `${symbol || ""} ${name || ""}`.trim();
  const hasAsciiLatin = /[A-Za-z]/.test(combined);
  // Flag zero-width/bidi obfuscation or Cyrillic/Greek homoglyphs mixed with ASCII Latin (classic "SОL" spoof),
  // rather than blocking legitimate CJK/accented meme tickers.
  const hasZeroWidthOrBidi = /[\u200B-\u200D\uFEFF\u202A-\u202E]/.test(combined);
  const hasConfusableScript = /[\u0370-\u03FF\u0400-\u04FF]/.test(combined);
  const hasUnicodeSpoof = hasZeroWidthOrBidi || (hasAsciiLatin && hasConfusableScript) ? 1 : 0;

  const hypeTerms = ["inu", "pepe", "doge", "trump", "elon", "ai", "gpt", "100x", "moon", "gem", "pump"];
  const low = combined.toLowerCase();
  let hypeHits = hypeTerms.filter((t) => low.includes(t)).length;
  if (/[^a-zA-Z0-9\s$._-]/.test(combined)) hypeHits += 1;

  return {
    has_socials: hasSocials ? 1 : 0,
    has_unicode_spoof: hasUnicodeSpoof,
    copycat_ticker_count: Math.min(20, Math.max(0, copycatTickerCount)),
    symbol_hype_score: Math.min(5, hypeHits),
  };
}

export type HistoryShieldFeatures = Pick<
  ShieldFeatures,
  "liq_change_5m_pct" | "liq_drawdown_peak_pct" | "price_drawdown_peak_pct"
>;

export interface HistoryBar {
  at: Date;
  priceUsd: number;
  liquidityUsd: number;
}

/**
 * The three history features, computed from 1-minute snapshot bars (oldest first) the same way
 * `trainer.py` computes them. Returns null when the newest bar is too old to describe the market now.
 */
export function computeHistoryFeatures(bars: HistoryBar[], now: Date = new Date()): HistoryShieldFeatures | null {
  const cur = bars[bars.length - 1];
  if (!cur || now.getTime() - cur.at.getTime() > 180_000) return null;

  const back = cur.at.getTime() - 5 * 60_000;
  let prev = bars[0];
  for (let i = bars.length - 1; i >= 0; i--) {
    if (bars[i].at.getTime() <= back) {
      if (cur.at.getTime() - bars[i].at.getTime() <= 720_000) prev = bars[i];
      break;
    }
  }

  const peakPrice = Math.max(...bars.map((b) => b.priceUsd));
  const peakLiq = Math.max(...bars.map((b) => b.liquidityUsd));
  return {
    liq_change_5m_pct:
      prev.liquidityUsd > 0 ? ((cur.liquidityUsd - prev.liquidityUsd) / prev.liquidityUsd) * 100 : 0,
    liq_drawdown_peak_pct: peakLiq > 0 ? ((peakLiq - cur.liquidityUsd) / peakLiq) * 100 : 0,
    price_drawdown_peak_pct: peakPrice > 0 ? ((peakPrice - cur.priceUsd) / peakPrice) * 100 : 0,
  };
}

/** Loads recorded snapshots for a mint. Null (features stay 0) when the recorder has no fresh data. */
export async function loadHistoryShieldFeatures(mint: string): Promise<HistoryShieldFeatures | null> {
  try {
    const res = await dbPool.query<{ at: Date; price: number; liq: number }>(
      `SELECT DISTINCT ON (date_bin('1 minute', snapshot_at, '2020-01-01'::timestamptz))
              date_bin('1 minute', snapshot_at, '2020-01-01'::timestamptz) AS at,
              price_usd::float AS price, liquidity_usd::float AS liq
       FROM token_snapshots
       WHERE mint_address = $1 AND price_usd > 0
       ORDER BY date_bin('1 minute', snapshot_at, '2020-01-01'::timestamptz), snapshot_at DESC`,
      [mint]
    );
    return computeHistoryFeatures(res.rows.map((r) => ({ at: r.at, priceUsd: r.price, liquidityUsd: r.liq })));
  } catch (err) {
    console.warn(`[shield] history lookup failed for ${mint}:`, (err as Error).message);
    return null;
  }
}

export function buildShieldFeaturesFromToken(
  token: ResolvedToken,
  report?: GatekeeperReport,
  copycatTickerCount = 0,
  history: HistoryShieldFeatures | null = null,
  bondingCurveFillSeconds: number | null = null
): ShieldFeatures {
  const liq = Math.max(1, token.liquidityUsd);
  const fdv = Math.max(0, token.fdvUsd || 0);
  const pair = token.rawPair;
  const vol1h = pair?.volume?.h1 ?? token.volume1hUsd;
  const vol5m = pair?.volume?.m5 ?? vol1h / 12;
  const buys = pair?.txns?.m5?.buys ?? 0;
  const sells = pair?.txns?.m5?.sells ?? 0;
  const txVel = Math.min(500, buys + sells);
  const avgTxUsd = buys + sells > 0 ? vol5m / (buys + sells) : 0;
  const logAvgTxUsd = Math.log1p(Math.max(0, avgTxUsd));
  const buySellRatio = Math.min(20, buys / Math.max(1, sells));
  const logCurveFillSec =
    bondingCurveFillSeconds !== null && bondingCurveFillSeconds > 0
      ? Math.log1p(bondingCurveFillSeconds)
      : 0;
  const hasSocials = Boolean(
    (pair?.info?.socials && pair.info.socials.length > 0) ||
      (pair?.info?.websites && pair.info.websites.length > 0)
  );
  const textSig = extractTokenTextSignals(token.symbol, token.name, hasSocials, copycatTickerCount);

  return {
    log_liq_usd: Math.log1p(Math.max(0, token.liquidityUsd)),
    liq_to_fdv_ratio: fdv > 0 ? Math.min(2, liq / fdv) : 0,
    liq_change_5m_pct: history?.liq_change_5m_pct ?? 0,
    liq_drawdown_peak_pct: history?.liq_drawdown_peak_pct ?? 0,
    ret_5m_pct: pair?.priceChange?.m5 ?? 0,
    price_drawdown_peak_pct: history?.price_drawdown_peak_pct ?? 0,
    vol_1h_to_liq_ratio: Math.min(50, vol1h / liq),
    vol_5m_to_liq_ratio: Math.min(20, vol5m / liq),
    buys_sells_imbalance: (buys - sells) / (buys + sells + 1),
    tx_velocity_5m: txVel,
    top_10_holder_pct: report?.top10ExclVaultPct ?? 0,
    mint_revoked: report?.mintAuthorityRevoked === false ? 0 : 1,
    freeze_revoked: report?.freezeAuthorityRevoked === false ? 0 : 1,
    lp_burned_or_locked: report?.passed === false && report.failures.some((f) => f.includes("LP")) ? 0 : 1,
    ...textSig,
    log_avg_tx_usd: logAvgTxUsd,
    buy_sell_ratio: buySellRatio,
    log_curve_fill_sec: logCurveFillSec,
    vel_x_avg_tx: Math.log1p(txVel) * logAvgTxUsd,
  };
}

export interface ShieldThresholds {
  maxRugProb: number;
  emergencyDumpProb: number;
  minWinner2xProb?: number;
  minWinner30mProb?: number;
}

/**
 * Evaluates rug, 5m dump, 2x winner, and optional 30m +30% winner probabilities from champion.json.
 * Supports both schema v2 linear logistic models and schema v3 GBDT ensembles.
 */
export function scoreWithShield(
  features: ShieldFeatures,
  thresholds: ShieldThresholds = { maxRugProb: 0.85, emergencyDumpProb: 0.88 },
  artifactOverride?: ShieldArtifact | null
): ShieldScoreResult {
  const artifact = artifactOverride !== undefined ? artifactOverride : loadChampionArtifact();
  let modelVersion = "heuristic-fallback-v1";
  let pRug: number;
  let pDump5m: number;
  let pWinner2x: number;
  let pWinner30m: number | undefined;

  let top10WeightZero = false;
  if (artifact && artifact.heads?.is_rug) {
    modelVersion = artifact.model_version;
    const vec = artifact.feature_names.map((name) => Number((features as unknown as Record<string, number>)[name] ?? 0));
    pRug = scoreHead(artifact.heads.is_rug, vec);
    pDump5m = scoreHead(artifact.heads.is_dump_5m, vec);
    pWinner2x = scoreHead(artifact.heads.is_winner_2x, vec);
    if (artifact.heads.is_winner_30pct_30m) {
      pWinner30m = scoreHead(artifact.heads.is_winner_30pct_30m, vec);
    }
    const top10Idx = artifact.feature_names.indexOf("top_10_holder_pct");
    if (top10Idx >= 0) {
      const rugHead = artifact.heads.is_rug;
      const top10Signal =
        rugHead.model_type === "gbdt"
          ? (rugHead.feature_importances?.[top10Idx] ?? 0)
          : Math.abs(rugHead.weights?.[top10Idx] ?? 0);
      top10WeightZero = top10Signal < 1e-6;
    }
  } else {
    const liq = Math.expm1(features.log_liq_usd);
    pRug = liq < 8000 ? 0.78 : features.top_10_holder_pct > 35 ? 0.55 : 0.3;
    pDump5m = features.buys_sells_imbalance < -0.45 ? 0.75 : 0.25;
    pWinner2x = features.vol_5m_to_liq_ratio > 0.4 ? 0.25 : 0.12;
  }

  const reasons: string[] = [];
  // Deterministic safeguard when champion.json has a zero weight/importance on top_10_holder_pct (e.g. seed model)
  // so concentrated insider distributions (>30%) cannot silently bypass Predictive Shield.
  if (top10WeightZero && features.top_10_holder_pct > 30) {
    const floorRug = Number(Math.min(0.95, 0.45 + (features.top_10_holder_pct - 30) * 0.015).toFixed(4));
    if (floorRug > pRug) pRug = floorRug;
    reasons.push(`concentrated_top10(${features.top_10_holder_pct.toFixed(1)}%)`);
  }
  if (features.has_unicode_spoof === 1) reasons.push("unicode_lookalike_ticker");
  if (features.copycat_ticker_count >= 3) reasons.push(`copycat_flood(${features.copycat_ticker_count})`);
  if (pRug >= thresholds.maxRugProb) reasons.push(`high_rug_prob(${(pRug * 100).toFixed(1)}%)`);
  if (pDump5m >= thresholds.emergencyDumpProb) reasons.push(`imminent_dump_prob(${(pDump5m * 100).toFixed(1)}%)`);
  const lowUpside =
    thresholds.minWinner2xProb !== undefined && pWinner2x < thresholds.minWinner2xProb;
  if (lowUpside) {
    reasons.push(`low_upside_prob(${(pWinner2x * 100).toFixed(1)}%<${(thresholds.minWinner2xProb! * 100).toFixed(0)}%)`);
  }
  const low30mUpside =
    thresholds.minWinner30mProb !== undefined &&
    pWinner30m !== undefined &&
    pWinner30m < thresholds.minWinner30mProb;
  if (low30mUpside) {
    reasons.push(`low_30m_upside(${(pWinner30m! * 100).toFixed(1)}%<${(thresholds.minWinner30mProb! * 100).toFixed(0)}%)`);
  }

  return {
    modelVersion,
    pRug,
    pDump5m,
    pWinner2x,
    pWinner30m,
    blockEntry: pRug >= thresholds.maxRugProb || features.has_unicode_spoof === 1 || lowUpside || low30mUpside,
    emergencyExit: pDump5m >= thresholds.emergencyDumpProb || pRug >= 0.92,
    reasons,
  };
}

/** Per-token features that do not change tick to tick (on-chain authorities, holders, metadata text). */
export type StaticShieldFeatures = Pick<
  ShieldFeatures,
  | "liq_to_fdv_ratio"
  | "top_10_holder_pct"
  | "mint_revoked"
  | "freeze_revoked"
  | "lp_burned_or_locked"
  | "has_socials"
  | "has_unicode_spoof"
  | "copycat_ticker_count"
  | "symbol_hype_score"
>;

const STATIC_KEYS: Array<keyof StaticShieldFeatures> = [
  "liq_to_fdv_ratio",
  "top_10_holder_pct",
  "mint_revoked",
  "freeze_revoked",
  "lp_burned_or_locked",
  "has_socials",
  "has_unicode_spoof",
  "copycat_ticker_count",
  "symbol_hype_score",
];

const staticCache = new Map<string, { at: number; value: StaticShieldFeatures | null }>();

export function pickStaticFeatures(f: ShieldFeatures): StaticShieldFeatures {
  const out = {} as Record<string, number>;
  for (const k of STATIC_KEYS) out[k] = f[k];
  return out as unknown as StaticShieldFeatures;
}

/**
 * Returns the real static features recorded at entry (latest pre_entry row in shield_predictions).
 * Returns null when none exist so callers can skip scoring instead of scoring made-up inputs.
 */
export function clearStaticShieldCache(): void {
  staticCache.clear();
}

type StaticQueryFn = (
  sql: string,
  params: unknown[]
) => Promise<{ rows: Array<{ features: Record<string, unknown> }> }>;

export async function loadStaticShieldFeatures(
  mint: string,
  queryFn: StaticQueryFn = (sql, params) => dbPool.query(sql, params)
): Promise<StaticShieldFeatures | null> {
  const hit = staticCache.get(mint);
  const now = Date.now();
  if (hit && now - hit.at < (hit.value ? 10 * 60_000 : 60_000)) return hit.value;
  let value: StaticShieldFeatures | null = null;
  try {
    const res = await queryFn(
      `SELECT features FROM shield_predictions
       WHERE mint_address = $1 AND context = 'pre_entry'
       ORDER BY scored_at DESC LIMIT 1`,
      [mint]
    );
    const raw = res.rows[0]?.features;
    if (raw && STATIC_KEYS.every((k) => Number.isFinite(Number(raw[k])))) {
      value = Object.fromEntries(STATIC_KEYS.map((k) => [k, Number(raw[k])])) as unknown as StaticShieldFeatures;
    }
  } catch {
    value = null;
  }
  staticCache.set(mint, { at: now, value });
  return value;
}

export async function recordShieldPrediction(params: {
  mintAddress: string;
  context: "pre_entry" | "mid_trade";
  score: ShieldScoreResult;
  features: ShieldFeatures;
}): Promise<void> {
  try {
    await dbPool.query(
      `
      INSERT INTO shield_predictions (
        mint_address, model_version, context, p_rug, p_dump_5m, p_winner_2x, features
      )
      VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb)
      `,
      [
        params.mintAddress,
        params.score.modelVersion,
        params.context,
        params.score.pRug,
        params.score.pDump5m,
        params.score.pWinner2x,
        JSON.stringify(params.features),
      ]
    );
  } catch {
    // Telemetry should never block execution
  }
}
