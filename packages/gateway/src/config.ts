import path from "node:path";
import { fileURLToPath } from "node:url";
import dotenv from "dotenv";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const ROOT_DIR = path.resolve(__dirname, "../../..");

dotenv.config({ path: path.join(ROOT_DIR, ".env") });

function buildRpcUrl(): string {
  const base = (process.env.PUBLICNODE_RPC_URL || "https://solana-rpc.publicnode.com").replace(/\/+$/, "");
  const key = process.env.PUBLICNODE_API_KEY || "";
  const authHeader = process.env.PUBLICNODE_AUTH_HEADER || "";
  if (key && !authHeader && !base.includes(key)) {
    return `${base}/${key}`;
  }
  return base;
}

const allowedIdsRaw = process.env.TELEGRAM_ALLOWED_CHAT_IDS || "";
const allowedChatIds = new Set(
  allowedIdsRaw
    .split(",")
    .map((s) => s.trim())
    .filter(Boolean)
);

export const config = {
  // Infrastructure
  databaseUrl: process.env.DATABASE_URL || "postgresql:///trading_os",
  redisUrl: process.env.REDIS_URL || "redis://localhost:6379/0",
  rpcUrl: buildRpcUrl(),
  rpcAuthHeader: process.env.PUBLICNODE_AUTH_HEADER || "",
  rpcApiKey: process.env.PUBLICNODE_API_KEY || "",

  // Telegram Controller
  telegramBotToken: process.env.TELEGRAM_BOT_TOKEN || "",
  telegramAllowedChatIds: allowedChatIds,

  // Experiment cohort stamped on every new position. Bump (e.g. v2) whenever exit/pricing logic changes.
  cohort: process.env.COHORT || "v4",

  // Mini app dashboard (Telegram requires a public HTTPS URL, e.g. a Cloudflare/ngrok tunnel locally)
  dashboardHost: process.env.DASHBOARD_HOST || "127.0.0.1",
  dashboardPort: Number(process.env.DASHBOARD_PORT || "8787"),
  dashboardUrl: (process.env.DASHBOARD_URL || "").replace(/\/+$/, ""),
  dashboardToken: process.env.DASHBOARD_TOKEN || "",

  // Jito & Execution (STRICTLY defaults to 'paper' per docs/RULES.md Stage 4)
  executionMode: (process.env.EXECUTION_MODE === "live" ? "live" : "paper") as "paper" | "live",
  burnerPrivateKey: process.env.BURNER_PRIVATE_KEY || "",
  walletAddress: process.env.WALLET_ADDRESS || "",
  jitoBlockEngineUrl:
    process.env.JITO_BLOCK_ENGINE_URL || "https://mainnet.block-engine.jito.wtf/api/v1/bundles",
  jitoTipSol: Number(process.env.JITO_TIP_SOL || "0.001"),
  jupiterQuoteApi: process.env.JUPITER_QUOTE_API || "https://lite-api.jup.ag/swap/v1/quote",
  jupiterSwapApi: process.env.JUPITER_SWAP_API || "https://lite-api.jup.ag/swap/v1/swap",

  // Non-Negotiable Risk & Gatekeeper Thresholds (docs/RULES.md §2 & calibrated EXP-002)
  minLiquidityUsd: Number(process.env.MIN_LIQUIDITY_USD || "12000"),
  minPoolAgeMinutes: Number(process.env.MIN_POOL_AGE_MINUTES || "10"),
  maxTop10ConcentrationPct: Number(process.env.MAX_TOP10_CONCENTRATION_PCT || "30"),
  maxSlippageBps: Number(process.env.MAX_SLIPPAGE_BPS || "250"), // 2.5% hard cap
  maxRoundTripLossPct: Number(process.env.MAX_ROUND_TRIP_LOSS_PCT || "6.0"), // max Jupiter buy->sell spread/tax
  maxToken2022FeeBps: Number(process.env.MAX_TOKEN2022_FEE_BPS || "100"), // 1% max Token-2022 transfer fee
  maxQueueDropPct: Number(process.env.MAX_QUEUE_DROP_PCT || "8"), // abort if price fell this much while queued
  maxTradeSol: Number(process.env.MAX_TRADE_SOL || "0.5"),
  maxConcurrentPositions: Number(process.env.MAX_CONCURRENT_POSITIONS || "4"), // RULES.md §2
  defaultAutoTradeSol: Number(process.env.DEFAULT_AUTO_TRADE_SOL || "0.1"),
  dailyMaxLossSol: Number(process.env.DAILY_MAX_LOSS_SOL || "0.5"),

  // Bot 3 Smart Exit & Anti-Rug Parameters
  hardStopPct: Number(process.env.HARD_STOP_PCT || "15"), // -15% floor
  tp1GainPct: Number(process.env.TP1_GAIN_PCT || "35"),   // +35% sell 50% & ratchet stop to breakeven
  tp2GainPct: Number(process.env.TP2_GAIN_PCT || "80"),   // +80% sell 25% & tighten trail to 12%
  liqDrainSingleTickPct: Number(process.env.LIQ_DRAIN_SINGLE_TICK_PCT || "15"),
  liqDrainFromPeakPct: Number(process.env.LIQ_DRAIN_FROM_PEAK_PCT || "25"),
  minSafeLiquidityUsd: Number(process.env.MIN_SAFE_LIQUIDITY_USD || "8000"),
  stagnationMinutes: Number(process.env.STAGNATION_MINUTES || "90"),
  maxHoldMinutes: Number(process.env.MAX_HOLD_MINUTES || "360"), // 6h EXP-002 primary horizon
  watcherPollMs: Number(process.env.WATCHER_POLL_MS || "2000"),  // 2s live position monitoring
  // Pricing / timing integrity
  jupiterMarkMs: Number(process.env.JUPITER_MARK_MS || "6000"),         // refresh Jupiter mark every 6s (2s on >=5% move)
  watcherGapSec: Number(process.env.WATCHER_GAP_SEC || "45"),           // gap between watcher ticks that triggers snapshot replay (sleep/stall)
  vetScanMs: Number(process.env.VET_SCAN_MS || "60000"),         // 60s conservative signal scanner
  exp002Enabled: process.env.EXP002_ENABLED === "true",          // paused by default after Control 1W/15L (-44.7%) failure per PROTOCOL.md
} as const;
