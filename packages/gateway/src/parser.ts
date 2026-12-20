import { PublicKey } from "@solana/web3.js";
import { publishRateLimitAlert } from "./db.js";

// Word-bounded Base58 regex: excludes 87-88 char transaction signatures and prevents substring matches
const BASE58_CANDIDATE_REGEX = /\b[1-9A-HJ-NP-Za-km-z]{32,44}\b/g;

// Known URL patterns for Solana DEX & token explorers
const DEXSCREENER_REGEX = /dexscreener\.com\/solana\/([1-9A-HJ-NP-Za-km-z]{32,44})/i;
const PUMPFUN_REGEX = /pump\.fun\/(?:coin\/)?([1-9A-HJ-NP-Za-km-z]{32,44})/i;
const EXPLORER_REGEX =
  /(?:birdeye\.so\/token|solscan\.io\/token|gmgn\.ai\/sol\/token|axiom\.trade\/t)\/([1-9A-HJ-NP-Za-km-z]{32,44})/i;

export type InputSourceType = "dexscreener_url" | "pumpfun_url" | "explorer_url" | "raw_text";

export interface ExtractedCandidate {
  address: string;
  sourceType: InputSourceType;
}

export interface DexPairSummary {
  chainId: string;
  dexId: string;
  pairAddress: string;
  baseToken: {
    address: string;
    name: string;
    symbol: string;
  };
  quoteToken: {
    address: string;
    symbol: string;
  };
  priceUsd?: string;
  liquidity?: { usd?: number; base?: number; quote?: number };
  fdv?: number;
  marketCap?: number;
  volume?: { h1?: number; h6?: number; h24?: number; m5?: number };
  txns?: {
    m5?: { buys?: number; sells?: number };
    h1?: { buys?: number; sells?: number };
    h24?: { buys?: number; sells?: number };
  };
  priceChange?: { m5?: number; h1?: number; h6?: number; h24?: number };
  pairCreatedAt?: number;
  url?: string;
  info?: {
    websites?: Array<{ url?: string; label?: string }>;
    socials?: Array<{ type?: string; url?: string }>;
  };
}

export interface ResolvedToken {
  inputAddress: string;
  sourceType: InputSourceType;
  mint: string;
  symbol: string;
  name: string;
  poolAddress: string | null;
  venue: string;
  priceUsd: number;
  liquidityUsd: number;
  fdvUsd: number;
  volume1hUsd: number;
  pairCreatedAt: Date | null;
  dexScreenerUrl: string | null;
  isBondingCurve: boolean;
  rawPair: DexPairSummary | null;
}

export function isValidSolanaPublicKey(candidate: string): boolean {
  try {
    const pk = new PublicKey(candidate);
    return pk.toBase58() === candidate;
  } catch {
    return false;
  }
}

/**
 * Extracts all valid Solana Base58 addresses from arbitrary text, tweets, or URLs.
 * Prioritizes explicit DEX/explorer URLs before falling back to raw text regex.
 */
export function extractCandidate(text: string): ExtractedCandidate | null {
  const dexMatch = text.match(DEXSCREENER_REGEX);
  if (dexMatch && isValidSolanaPublicKey(dexMatch[1])) {
    return { address: dexMatch[1], sourceType: "dexscreener_url" };
  }

  const pumpMatch = text.match(PUMPFUN_REGEX);
  if (pumpMatch && isValidSolanaPublicKey(pumpMatch[1])) {
    return { address: pumpMatch[1], sourceType: "pumpfun_url" };
  }

  const expMatch = text.match(EXPLORER_REGEX);
  if (expMatch && isValidSolanaPublicKey(expMatch[1])) {
    return { address: expMatch[1], sourceType: "explorer_url" };
  }

  const matches = text.match(BASE58_CANDIDATE_REGEX) || [];
  for (const m of matches) {
    if (isValidSolanaPublicKey(m)) {
      return { address: m, sourceType: "raw_text" };
    }
  }

  return null;
}

async function fetchDexScreenerJson(url: string): Promise<{ pairs?: DexPairSummary[] } | null> {
  try {
    const resp = await fetch(url, {
      signal: AbortSignal.timeout(5000),
      headers: { Accept: "application/json" },
    });
    if (resp.status === 429) {
      void publishRateLimitAlert("dexscreener", "DexScreener API rate limited (HTTP 429)");
      return null;
    }
    if (!resp.ok) return null;
    return (await resp.json()) as { pairs?: DexPairSummary[] };
  } catch {
    return null;
  }
}

function selectBestSolanaPair(pairs: DexPairSummary[]): DexPairSummary | null {
  const solPairs = pairs.filter((p) => p.chainId === "solana");
  if (solPairs.length === 0) return null;

  // Prefer migrated AMM pools over bonding curves, then highest USD liquidity
  return solPairs.sort((a, b) => {
    const aCurve = a.dexId.toLowerCase() === "pumpfun" ? 1 : 0;
    const bCurve = b.dexId.toLowerCase() === "pumpfun" ? 1 : 0;
    if (aCurve !== bCurve) return aCurve - bCurve;
    return (b.liquidity?.usd || 0) - (a.liquidity?.usd || 0);
  })[0];
}

/**
 * Resolves any Solana mint address OR DexScreener pair address into a canonical token + best pool.
 * Handles the DexScreener pair-vs-mint ambiguity by checking both endpoints.
 */
export async function resolveToken(text: string): Promise<ResolvedToken | null> {
  const candidate = extractCandidate(text);
  if (!candidate) return null;

  const { address, sourceType } = candidate;

  // For DexScreener URLs, check /pairs/solana/ first since URLs usually contain Pair addresses;
  // otherwise check /tokens/ first. Always fall back to the other endpoint.
  const endpoints =
    sourceType === "dexscreener_url"
      ? [
          `https://api.dexscreener.com/latest/dex/pairs/solana/${address}`,
          `https://api.dexscreener.com/latest/dex/tokens/${address}`,
        ]
      : [
          `https://api.dexscreener.com/latest/dex/tokens/${address}`,
          `https://api.dexscreener.com/latest/dex/pairs/solana/${address}`,
        ];

  let bestPair: DexPairSummary | null = null;
  for (const url of endpoints) {
    const data = await fetchDexScreenerJson(url);
    if (data?.pairs && data.pairs.length > 0) {
      bestPair = selectBestSolanaPair(data.pairs);
      if (bestPair) break;
    }
  }

  if (!bestPair) {
    // Token may be brand new or unindexed on DexScreener — return raw mint fallback
    return {
      inputAddress: address,
      sourceType,
      mint: address,
      symbol: address.slice(0, 6),
      name: "Unindexed Token",
      poolAddress: null,
      venue: "unknown",
      priceUsd: 0,
      liquidityUsd: 0,
      fdvUsd: 0,
      volume1hUsd: 0,
      pairCreatedAt: null,
      dexScreenerUrl: null,
      isBondingCurve: sourceType === "pumpfun_url",
      rawPair: null,
    };
  }

  return {
    inputAddress: address,
    sourceType,
    mint: bestPair.baseToken.address,
    symbol: bestPair.baseToken.symbol || bestPair.baseToken.address.slice(0, 6),
    name: bestPair.baseToken.name || "Unknown",
    poolAddress: bestPair.pairAddress,
    venue: bestPair.dexId,
    priceUsd: Number(bestPair.priceUsd || 0),
    liquidityUsd: Number(bestPair.liquidity?.usd || 0),
    fdvUsd: Number(bestPair.fdv || 0),
    volume1hUsd: Number(bestPair.volume?.h1 || 0),
    pairCreatedAt: bestPair.pairCreatedAt ? new Date(bestPair.pairCreatedAt) : null,
    dexScreenerUrl: bestPair.url || `https://dexscreener.com/solana/${bestPair.pairAddress}`,
    isBondingCurve: bestPair.dexId.toLowerCase() === "pumpfun",
    rawPair: bestPair,
  };
}
