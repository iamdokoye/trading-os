/**
 * Cached market/wallet lookups for UI rendering. Every card render would otherwise issue several
 * RPC + DexScreener calls; these short TTL caches keep us inside public-endpoint rate limits.
 */
import { getConfiguredWalletAddress, getWalletBalances, type WalletBalanceSnapshot } from "../wallet.js";

const SOL_MINT = "So11111111111111111111111111111111111111112";
const DEX_BATCH = 30;

let solCache: { at: number; price: number | null } | null = null;

export async function getSolUsd(): Promise<number | null> {
  if (solCache && Date.now() - solCache.at < 60_000) return solCache.price;
  let price: number | null = solCache?.price ?? null;
  try {
    const resp = await fetch(`https://api.dexscreener.com/latest/dex/tokens/${SOL_MINT}`, {
      signal: AbortSignal.timeout(3000),
      headers: { Accept: "application/json" },
    });
    if (resp.ok) {
      const data = (await resp.json()) as {
        pairs?: Array<{ chainId?: string; priceUsd?: string; liquidity?: { usd?: number }; baseToken?: { address?: string } }>;
      };
      const best = (data.pairs ?? [])
        .filter((p) => p.chainId === "solana" && p.baseToken?.address === SOL_MINT && Number(p.priceUsd) > 0)
        .sort((a, b) => (b.liquidity?.usd ?? 0) - (a.liquidity?.usd ?? 0))[0];
      if (best) price = Number(best.priceUsd);
    }
  } catch {
    /* keep stale price */
  }
  solCache = { at: Date.now(), price };
  return price;
}

let walletCache: { at: number; snap: WalletBalanceSnapshot | null } | null = null;

export async function getWalletCached(force = false): Promise<WalletBalanceSnapshot | null> {
  const addr = getConfiguredWalletAddress();
  if (!addr) return null;
  if (!force && walletCache && Date.now() - walletCache.at < 20_000) return walletCache.snap;
  try {
    const snap = await getWalletBalances(addr);
    walletCache = { at: Date.now(), snap };
    return snap;
  } catch {
    return walletCache?.snap ?? null;
  }
}

export function invalidateWalletCache(): void {
  walletCache = null;
}

export interface TokenQuote {
  symbol: string;
  priceUsd: number;
}

/** Batched symbol + price lookup for a list of mints (best-liquidity Solana pair per mint). */
export async function lookupTokens(mints: string[]): Promise<Map<string, TokenQuote>> {
  const out = new Map<string, TokenQuote>();
  const unique = Array.from(new Set(mints));
  for (let i = 0; i < unique.length; i += DEX_BATCH) {
    const chunk = unique.slice(i, i + DEX_BATCH);
    try {
      const resp = await fetch(`https://api.dexscreener.com/latest/dex/tokens/${chunk.join(",")}`, {
        signal: AbortSignal.timeout(4000),
        headers: { Accept: "application/json" },
      });
      if (!resp.ok) continue;
      const data = (await resp.json()) as {
        pairs?: Array<{
          chainId?: string;
          priceUsd?: string;
          liquidity?: { usd?: number };
          baseToken?: { address?: string; symbol?: string };
        }>;
      };
      const bestLiq = new Map<string, number>();
      for (const p of data.pairs ?? []) {
        if (p.chainId !== "solana" || !p.baseToken?.address) continue;
        const mint = p.baseToken.address;
        const liq = p.liquidity?.usd ?? 0;
        if (liq >= (bestLiq.get(mint) ?? -1)) {
          bestLiq.set(mint, liq);
          out.set(mint, { symbol: p.baseToken.symbol || mint.slice(0, 6), priceUsd: Number(p.priceUsd || 0) });
        }
      }
    } catch {
      /* partial results are fine for display */
    }
  }
  return out;
}
