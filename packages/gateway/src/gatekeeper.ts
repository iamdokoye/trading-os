import { Connection, PublicKey, type ParsedAccountData } from "@solana/web3.js";
import { config } from "./config.js";
import type { ResolvedToken } from "./parser.js";

const httpHeaders =
  config.rpcAuthHeader && config.rpcApiKey
    ? { [config.rpcAuthHeader]: config.rpcApiKey }
    : undefined;

export const solanaConnection = new Connection(config.rpcUrl, {
  commitment: "confirmed",
  httpHeaders,
});

export interface RugCheckSummary {
  status: "ok" | "unindexed" | "error";
  score: number | null;
  risks: Array<{ name: string; level: string; description?: string }>;
}

export interface GatekeeperReport {
  passed: boolean;
  checkedAt: Date;
  latencyMs: number;
  mintAuthorityRevoked: boolean | null;
  freezeAuthorityRevoked: boolean | null;
  supply: number | null;
  top10ExclVaultPct: number | null;
  poolAgeMinutes: number | null;
  rugCheck: RugCheckSummary;
  failures: string[];
  warnings: string[];
}

async function checkOnChainMint(mintPubkey: PublicKey): Promise<{
  mintAuthorityRevoked: boolean | null;
  freezeAuthorityRevoked: boolean | null;
  supply: number | null;
}> {
  try {
    const info = await solanaConnection.getParsedAccountInfo(mintPubkey);
    const data = info.value?.data;
    if (!data || !("parsed" in data)) {
      return { mintAuthorityRevoked: null, freezeAuthorityRevoked: null, supply: null };
    }
    const parsed = (data as ParsedAccountData).parsed?.info;
    if (!parsed) {
      return { mintAuthorityRevoked: null, freezeAuthorityRevoked: null, supply: null };
    }
    const decimals = Number(parsed.decimals || 0);
    const rawSupply = Number(parsed.supply || 0);
    const uiSupply = decimals > 0 ? rawSupply / Math.pow(10, decimals) : rawSupply;

    return {
      mintAuthorityRevoked: parsed.mintAuthority === null,
      freezeAuthorityRevoked: parsed.freezeAuthority === null,
      supply: uiSupply,
    };
  } catch {
    return { mintAuthorityRevoked: null, freezeAuthorityRevoked: null, supply: null };
  }
}

function withTimeout<T>(promise: Promise<T>, ms: number, fallback: T): Promise<T> {
  return Promise.race([
    promise,
    new Promise<T>((resolve) => setTimeout(() => resolve(fallback), ms)),
  ]);
}

async function checkTop10Concentration(
  mintPubkey: PublicKey,
  totalSupply: number | null
): Promise<number | null> {
  try {
    const [largest, supplyRes] = await Promise.all([
      solanaConnection.getTokenLargestAccounts(mintPubkey),
      totalSupply === null ? solanaConnection.getTokenSupply(mintPubkey) : Promise.resolve(null),
    ]);

    const supply =
      totalSupply ?? Number(supplyRes?.value?.uiAmount || 0);
    if (!supply || supply <= 0) return null;

    const accounts = largest.value || [];
    if (accounts.length === 0) return null;

    // Exclude rank-1 token account (almost always the AMM liquidity pool / bonding curve vault)
    // and sum the next top 10 holder accounts.
    const nonVault = accounts.slice(1, 11);
    const sumTop10 = nonVault.reduce((acc, a) => acc + Number(a.uiAmount || 0), 0);
    return Number(((sumTop10 / supply) * 100).toFixed(2));
  } catch {
    return null;
  }
}

async function fetchRugCheck(mint: string): Promise<RugCheckSummary> {
  try {
    const resp = await fetch(`https://api.rugcheck.xyz/v1/tokens/${mint}/report/summary`, {
      signal: AbortSignal.timeout(2500),
      headers: { Accept: "application/json" },
    });
    if (resp.status === 404) {
      return { status: "unindexed", score: null, risks: [] };
    }
    if (!resp.ok) {
      return { status: "error", score: null, risks: [] };
    }
    const data = (await resp.json()) as {
      score?: number;
      risks?: Array<{ name: string; level: string; description?: string }>;
    };
    return {
      status: "ok",
      score: typeof data.score === "number" ? data.score : null,
      risks: Array.isArray(data.risks) ? data.risks : [],
    };
  } catch {
    return { status: "error", score: null, risks: [] };
  }
}

/**
 * Deterministic Gatekeeper Audit enforcing docs/RULES.md §2 & calibrated EXP-002 thresholds.
 */
export async function auditToken(token: ResolvedToken): Promise<GatekeeperReport> {
  const t0 = Date.now();
  const mintPubkey = new PublicKey(token.mint);

  // Run all on-chain RPC + RugCheck queries concurrently with strict timeouts
  const [mintCheck, top10ExclVaultPct, rugCheck] = await Promise.all([
    withTimeout(checkOnChainMint(mintPubkey), 3000, {
      mintAuthorityRevoked: null,
      freezeAuthorityRevoked: null,
      supply: null,
    }),
    withTimeout(checkTop10Concentration(mintPubkey, null), 3000, null),
    token.isBondingCurve
      ? Promise.resolve<RugCheckSummary>({ status: "unindexed", score: null, risks: [] })
      : fetchRugCheck(token.mint),
  ]);

  const poolAgeMinutes = token.pairCreatedAt
    ? Number(((Date.now() - token.pairCreatedAt.getTime()) / 60000).toFixed(1))
    : null;

  const failures: string[] = [];
  const warnings: string[] = [];

  // 1. Venue check (migrated AMM pool required per RULES.md / NARRATIVE_SPEC.md)
  if (token.isBondingCurve) {
    failures.push("Bonding curve token (not yet migrated to AMM pool)");
  }

  // 2. Authorities check
  if (mintCheck.mintAuthorityRevoked === false) {
    failures.push("Mint authority is NOT revoked");
  } else if (mintCheck.mintAuthorityRevoked === null) {
    warnings.push("Could not verify mint authority via RPC");
  }

  if (mintCheck.freezeAuthorityRevoked === false) {
    failures.push("Freeze authority is NOT revoked (honeypot risk)");
  } else if (mintCheck.freezeAuthorityRevoked === null) {
    warnings.push("Could not verify freeze authority via RPC");
  }

  // 3. Liquidity check
  if (token.liquidityUsd < config.minLiquidityUsd) {
    failures.push(
      `Liquidity $${token.liquidityUsd.toLocaleString("en-US", { maximumFractionDigits: 0 })} < $${config.minLiquidityUsd.toLocaleString("en-US")} minimum`
    );
  }

  // 4. Pool age check (avoids block-0 sniper PVP)
  if (poolAgeMinutes !== null && poolAgeMinutes < config.minPoolAgeMinutes) {
    failures.push(
      `Pool age ${poolAgeMinutes}m < ${config.minPoolAgeMinutes}m minimum (block-0 PVP zone)`
    );
  } else if (poolAgeMinutes === null) {
    warnings.push("Pool creation time unknown");
  }

  // 5. Top-10 holder concentration check (RULES.md §2: <= 30%)
  if (top10ExclVaultPct !== null && top10ExclVaultPct > config.maxTop10ConcentrationPct) {
    failures.push(
      `Top-10 non-vault holders ${top10ExclVaultPct}% > ${config.maxTop10ConcentrationPct}% max`
    );
  }

  // 6. RugCheck danger flags
  const dangerRisks = rugCheck.risks.filter((r) => r.level?.toLowerCase() === "danger");
  if (dangerRisks.length > 0) {
    warnings.push(`RugCheck danger flags: ${dangerRisks.map((r) => r.name).join(", ")}`);
  } else if (rugCheck.status === "unindexed") {
    warnings.push("RugCheck not indexed yet (fresh token)");
  }

  return {
    passed: failures.length === 0,
    checkedAt: new Date(),
    latencyMs: Date.now() - t0,
    mintAuthorityRevoked: mintCheck.mintAuthorityRevoked,
    freezeAuthorityRevoked: mintCheck.freezeAuthorityRevoked,
    supply: mintCheck.supply,
    top10ExclVaultPct,
    poolAgeMinutes,
    rugCheck,
    failures,
    warnings,
  };
}
