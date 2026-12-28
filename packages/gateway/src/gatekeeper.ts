import { Connection, PublicKey, type ParsedAccountData } from "@solana/web3.js";
import { config } from "./config.js";
import { publishRateLimitAlert } from "./db.js";
import { getJupiterBuyQuote, getJupiterSellQuote } from "./jito.js";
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
  lpLockedPct?: number | null;
  risks: Array<{ name: string; level: string; description?: string }>;
}

export interface HoneypotSimulationResult {
  status: "safe" | "honeypot" | "high_tax" | "unverified";
  buyOk: boolean;
  sellOk: boolean;
  roundTripLossPct: number | null;
  reason: string;
}

export interface GatekeeperReport {
  passed: boolean;
  checkedAt: Date;
  latencyMs: number;
  mintAuthorityRevoked: boolean | null;
  freezeAuthorityRevoked: boolean | null;
  tokenProgram: "spl-token" | "token-2022" | "unknown";
  dangerousExtensions: string[];
  supply: number | null;
  top10ExclVaultPct: number | null;
  poolAgeMinutes: number | null;
  rugCheck: RugCheckSummary;
  honeypotCheck: HoneypotSimulationResult;
  failures: string[];
  warnings: string[];
}

const TOKEN_2022_PROGRAM = "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb";

interface ParsedMintExtension {
  extension?: string;
  state?: Record<string, unknown>;
}

function inspectToken2022Extensions(extensions: ParsedMintExtension[] | undefined): string[] {
  if (!Array.isArray(extensions)) return [];
  const dangerous: string[] = [];
  for (const ext of extensions) {
    const name = ext.extension || "";
    const state = ext.state || {};
    if (name === "transferHook" && state.programId) {
      dangerous.push(`transferHook(${String(state.programId).slice(0, 8)}...)`);
    } else if (name === "permanentDelegate" && state.delegate) {
      dangerous.push(`permanentDelegate(${String(state.delegate).slice(0, 8)}...)`);
    } else if (name === "defaultAccountState" && state.accountState === "frozen") {
      dangerous.push("defaultAccountState(frozen)");
    } else if (name === "transferFeeConfig") {
      const newer = (state.newerTransferFee as { transferFeeBasisPoints?: number } | undefined)?.transferFeeBasisPoints ?? 0;
      const older = (state.olderTransferFee as { transferFeeBasisPoints?: number } | undefined)?.transferFeeBasisPoints ?? 0;
      const maxFeeBps = Math.max(Number(newer) || 0, Number(older) || 0);
      if (maxFeeBps > config.maxToken2022FeeBps) {
        dangerous.push(`transferFee(${(maxFeeBps / 100).toFixed(1)}%)`);
      }
    }
  }
  return dangerous;
}

interface CachedMintCheck {
  expiresAt: number;
  value: {
    mintAuthorityRevoked: boolean | null;
    freezeAuthorityRevoked: boolean | null;
    tokenProgram: "spl-token" | "token-2022" | "unknown";
    dangerousExtensions: string[];
    supply: number | null;
  };
}

// Once both authorities are revoked and no dangerous extensions exist, mint state is immutable.
const revokedMintCache = new Map<string, CachedMintCheck>();
const MINT_CACHE_TTL_MS = 30 * 60 * 1000;

async function checkOnChainMint(mintPubkey: PublicKey): Promise<CachedMintCheck["value"]> {
  const key = mintPubkey.toBase58();
  const cached = revokedMintCache.get(key);
  if (cached && cached.expiresAt > Date.now()) {
    return cached.value;
  }
  try {
    const info = await solanaConnection.getParsedAccountInfo(mintPubkey);
    const owner = info.value?.owner?.toBase58() || "";
    const tokenProgram =
      owner === TOKEN_2022_PROGRAM ? "token-2022" : owner ? "spl-token" : "unknown";
    const data = info.value?.data;
    if (!data || !("parsed" in data)) {
      return {
        mintAuthorityRevoked: null,
        freezeAuthorityRevoked: null,
        tokenProgram,
        dangerousExtensions: [],
        supply: null,
      };
    }
    const parsed = (data as ParsedAccountData).parsed?.info;
    if (!parsed) {
      return {
        mintAuthorityRevoked: null,
        freezeAuthorityRevoked: null,
        tokenProgram,
        dangerousExtensions: [],
        supply: null,
      };
    }
    const decimals = Number(parsed.decimals || 0);
    const rawSupply = Number(parsed.supply || 0);
    const uiSupply = decimals > 0 ? rawSupply / Math.pow(10, decimals) : rawSupply;
    const dangerousExtensions =
      tokenProgram === "token-2022"
        ? inspectToken2022Extensions(parsed.extensions as ParsedMintExtension[] | undefined)
        : [];

    const result: CachedMintCheck["value"] = {
      mintAuthorityRevoked: parsed.mintAuthority === null,
      freezeAuthorityRevoked: parsed.freezeAuthority === null,
      tokenProgram,
      dangerousExtensions,
      supply: uiSupply,
    };
    if (
      result.mintAuthorityRevoked === true &&
      result.freezeAuthorityRevoked === true &&
      result.dangerousExtensions.length === 0
    ) {
      if (revokedMintCache.size > 2000) {
        const now = Date.now();
        for (const [k, v] of revokedMintCache.entries()) {
          if (v.expiresAt <= now) revokedMintCache.delete(k);
        }
      }
      revokedMintCache.set(key, { expiresAt: Date.now() + MINT_CACHE_TTL_MS, value: result });
    }
    return result;
  } catch {
    return {
      mintAuthorityRevoked: null,
      freezeAuthorityRevoked: null,
      tokenProgram: "unknown",
      dangerousExtensions: [],
      supply: null,
    };
  }
}

/**
 * Simulates a live Jupiter buy -> reverse sell round-trip to detect non-sellable
 * honeypots or hidden extreme transfer taxes before committing real SOL.
 * Uses a 0.02 SOL (~$3) probe so thin legitimate pools don't trip artificial slippage.
 */
export async function simulateRoundTrip(
  mint: string,
  probeSol = 0.02
): Promise<HoneypotSimulationResult> {
  if (mint === "So11111111111111111111111111111111111111112") {
    return { status: "safe", buyOk: true, sellOk: true, roundTripLossPct: 0, reason: "Native SOL" };
  }

  let buyOutAmount = "";
  try {
    const buyQuote = await getJupiterBuyQuote(mint, probeSol, config.maxSlippageBps);
    buyOutAmount = buyQuote.outAmount || "";
    if (!buyOutAmount || BigInt(buyOutAmount) <= BigInt(0)) {
      return {
        status: "unverified",
        buyOk: false,
        sellOk: false,
        roundTripLossPct: null,
        reason: "No buy route available for probe quote.",
      };
    }
  } catch (err) {
    return {
      status: "unverified",
      buyOk: false,
      sellOk: false,
      roundTripLossPct: null,
      reason: `Buy quote unavailable: ${(err as Error).message.slice(0, 80)}`,
    };
  }

  try {
    const sellQuote = await getJupiterSellQuote(mint, buyOutAmount, config.maxSlippageBps);
    const backLamports = Number(sellQuote.outAmount || 0);
    if (!Number.isFinite(backLamports) || backLamports <= 0) {
      return {
        status: "honeypot",
        buyOk: true,
        sellOk: false,
        roundTripLossPct: 100,
        reason: "Buy route exists but reverse sell returned 0 SOL (honeypot).",
      };
    }

    const probeLamports = probeSol * 1_000_000_000;
    const roundTripLossPct = Number((((probeLamports - backLamports) / probeLamports) * 100).toFixed(2));
    if (roundTripLossPct > config.maxRoundTripLossPct) {
      return {
        status: "high_tax",
        buyOk: true,
        sellOk: true,
        roundTripLossPct,
        reason: `Round-trip loss ${roundTripLossPct}% exceeds ${config.maxRoundTripLossPct}% safety cap (hidden tax / illiquid route).`,
      };
    }

    return {
      status: "safe",
      buyOk: true,
      sellOk: true,
      roundTripLossPct,
      reason: `Round-trip verified (${roundTripLossPct}% spread/fee).`,
    };
  } catch (err) {
    const msg = (err as Error).message;
    // Only treat explicit Jupiter no-route / untradable token errors on the reverse sell as a honeypot;
    // transient 429/5xx/network errors remain 'unverified'.
    if (
      msg.includes("COULD_NOT_FIND_ANY_ROUTE") ||
      msg.includes("NO_ROUTES_FOUND") ||
      msg.includes("ROUTE_NOT_FOUND") ||
      msg.includes("TOKEN_NOT_TRADABLE")
    ) {
      return {
        status: "honeypot",
        buyOk: true,
        sellOk: false,
        roundTripLossPct: 100,
        reason: `Buy succeeded but reverse sell route rejected: ${msg.slice(0, 90)}`,
      };
    }
    return {
      status: "unverified",
      buyOk: true,
      sellOk: false,
      roundTripLossPct: null,
      reason: `Reverse sell quote unverified: ${msg.slice(0, 80)}`,
    };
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
      signal: AbortSignal.timeout(1800),
      headers: { Accept: "application/json" },
    });
    if (resp.status === 404) {
      return { status: "unindexed", score: null, lpLockedPct: null, risks: [] };
    }
    if (resp.status === 429) {
      void publishRateLimitAlert("rugcheck", `RugCheck API rate limited (HTTP 429) on ${mint.slice(0, 8)}...`);
      return { status: "error", score: null, lpLockedPct: null, risks: [] };
    }
    if (!resp.ok) {
      return { status: "error", score: null, lpLockedPct: null, risks: [] };
    }
    const data = (await resp.json()) as {
      score?: number;
      lpLockedPct?: number;
      risks?: Array<{ name: string; level: string; description?: string }>;
    };
    return {
      status: "ok",
      score: typeof data.score === "number" ? data.score : null,
      lpLockedPct: typeof data.lpLockedPct === "number" ? data.lpLockedPct : null,
      risks: Array.isArray(data.risks) ? data.risks : [],
    };
  } catch {
    return { status: "error", score: null, lpLockedPct: null, risks: [] };
  }
}

export interface AuditOptions {
  /** When true (e.g. snipes), an unverified round-trip honeypot check fails closed instead of warning. */
  requireHoneypotVerified?: boolean;
  /** When true (e.g. snipes), a detected slot-0 sniper bundle fails Gatekeeper instead of warning. */
  requireBundleCheck?: boolean;
  /** When true, top-10 non-vault holder concentration above config.maxTop10ConcentrationPct fails Gatekeeper. */
  enforceTop10Cap?: boolean;
}

export interface BundleRiskResult {
  checked: boolean;
  highRisk: boolean;
  slot0Count: number;
  twoSlotCount: number;
  reason: string;
}

/**
 * Pure slot-clustering heuristic for launch-block sniper bundle detection.
 */
export function analyzeSlotClustering(slots: number[], reachedGenesis: boolean): BundleRiskResult {
  if (!reachedGenesis || slots.length === 0) {
    return {
      checked: false,
      highRisk: false,
      slot0Count: 0,
      twoSlotCount: 0,
      reason: "History truncated before genesis slot",
    };
  }
  const minSlot = Math.min(...slots);
  const slot0Count = slots.filter((s) => s === minSlot).length;
  const twoSlotCount = slots.filter((s) => s <= minSlot + 1).length;
  const highRisk = slot0Count >= 4 || twoSlotCount >= 6;
  return {
    checked: true,
    highRisk,
    slot0Count,
    twoSlotCount,
    reason: highRisk
      ? `Slot-0 sniper bundle detected (${slot0Count} txs in genesis slot, ${twoSlotCount} in first 2 slots)`
      : `Clean launch slot distribution (${slot0Count} txs in genesis slot)`,
  };
}

async function checkLaunchBundleRisk(mintPubkey: PublicKey): Promise<BundleRiskResult> {
  try {
    const sigs = await solanaConnection.getSignaturesForAddress(mintPubkey, { limit: 25 });
    const okSlots = sigs.filter((s) => s.err === null).map((s) => s.slot);
    return analyzeSlotClustering(okSlots, sigs.length < 25);
  } catch {
    return { checked: false, highRisk: false, slot0Count: 0, twoSlotCount: 0, reason: "Bundle RPC unavailable" };
  }
}

/**
 * Deterministic Gatekeeper Audit enforcing docs/RULES.md §2 & calibrated EXP-002 thresholds.
 */
export async function auditToken(
  token: ResolvedToken,
  options: AuditOptions = {}
): Promise<GatekeeperReport> {
  const t0 = Date.now();
  const mintPubkey = new PublicKey(token.mint);

  const poolAgeMinutes = token.pairCreatedAt
    ? Number(((Date.now() - token.pairCreatedAt.getTime()) / 60000).toFixed(1))
    : null;
  const shouldCheckBundle = Boolean(options.requireBundleCheck) || poolAgeMinutes === null || poolAgeMinutes <= 120;

  // Run all on-chain RPC, RugCheck, bundle forensics, and round-trip honeypot queries concurrently
  const [mintCheck, top10ExclVaultPct, rugCheck, honeypotCheck, bundleRisk] = await Promise.all([
    withTimeout(checkOnChainMint(mintPubkey), 1500, {
      mintAuthorityRevoked: null,
      freezeAuthorityRevoked: null,
      tokenProgram: "unknown" as const,
      dangerousExtensions: [],
      supply: null,
    }),
    withTimeout(checkTop10Concentration(mintPubkey, null), 1000, null),
    token.isBondingCurve
      ? Promise.resolve<RugCheckSummary>({ status: "unindexed", score: null, lpLockedPct: null, risks: [] })
      : fetchRugCheck(token.mint),
    token.isBondingCurve
      ? Promise.resolve<HoneypotSimulationResult>({
          status: "unverified",
          buyOk: false,
          sellOk: false,
          roundTripLossPct: null,
          reason: "Skipped round-trip quote on bonding curve.",
        })
      : withTimeout(simulateRoundTrip(token.mint), 2500, {
          status: "unverified" as const,
          buyOk: false,
          sellOk: false,
          roundTripLossPct: null,
          reason: "Round-trip simulation timed out.",
        }),
    shouldCheckBundle
      ? withTimeout(checkLaunchBundleRisk(mintPubkey), 1000, {
          checked: false,
          highRisk: false,
          slot0Count: 0,
          twoSlotCount: 0,
          reason: "Bundle check timed out",
        })
      : Promise.resolve<BundleRiskResult>({
          checked: false,
          highRisk: false,
          slot0Count: 0,
          twoSlotCount: 0,
          reason: "Skipped on mature pool",
        }),
  ]);

  const failures: string[] = [];
  const warnings: string[] = [];

  // 1. Venue check (migrated AMM pool required per RULES.md / NARRATIVE_SPEC.md)
  if (token.isBondingCurve) {
    failures.push("Bonding curve token (not yet migrated to AMM pool)");
  }

  // 2. Authorities & Token-2022 dangerous extensions check
  if (mintCheck.mintAuthorityRevoked === false) {
    failures.push("Mint authority is NOT revoked");
  } else if (mintCheck.mintAuthorityRevoked === null) {
    if (options.requireHoneypotVerified) {
      failures.push("Could not verify mint authority via RPC");
    } else {
      warnings.push("Could not verify mint authority via RPC");
    }
  }

  if (mintCheck.freezeAuthorityRevoked === false) {
    failures.push("Freeze authority is NOT revoked (honeypot risk)");
  } else if (mintCheck.freezeAuthorityRevoked === null) {
    if (options.requireHoneypotVerified) {
      failures.push("Could not verify freeze authority via RPC");
    } else {
      warnings.push("Could not verify freeze authority via RPC");
    }
  }

  if (mintCheck.dangerousExtensions.length > 0) {
    failures.push(`Dangerous Token-2022 extensions: ${mintCheck.dangerousExtensions.join(", ")}`);
  }

  // 3. Round-trip Honeypot / Hidden Tax check
  if (honeypotCheck.status === "honeypot" || honeypotCheck.status === "high_tax") {
    failures.push(honeypotCheck.reason);
  } else if (honeypotCheck.status === "unverified") {
    if (options.requireHoneypotVerified) {
      failures.push(`Honeypot check unverified (strict fail-closed): ${honeypotCheck.reason}`);
    } else {
      warnings.push(honeypotCheck.reason);
    }
  }

  // 3b. Slot-0 sniper bundle check (blocks when requireBundleCheck is set, else warns)
  if (bundleRisk.highRisk) {
    if (options.requireBundleCheck) {
      failures.push(bundleRisk.reason);
    } else {
      warnings.push(bundleRisk.reason);
    }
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

  // 5. Top-10 holder concentration check (blocks when enforceTop10Cap is set, else advisory warning)
  if (top10ExclVaultPct !== null && top10ExclVaultPct > config.maxTop10ConcentrationPct) {
    const msg = `Top-10 non-vault holders ${top10ExclVaultPct}% > ${config.maxTop10ConcentrationPct}% max`;
    if (options.enforceTop10Cap) {
      failures.push(msg);
    } else {
      warnings.push(msg);
    }
  }

  // 6. Proven LP lock/burn failure & RugCheck flags (never reject fresh PumpSwap/Raydium pools just because
  // RugCheck hasn't indexed them; Meteora DLMM pools CAN be single-sided pulled instantly, so fail closed on unverified Meteora LP).
  const dangerRisks = rugCheck.risks.filter((r) => r.level?.toLowerCase() === "danger");
  const lpDanger = dangerRisks.some((r) => /\b(lp|unlocked|liquidity)\b/i.test(r.name || ""));
  const lpLockedPct = rugCheck.lpLockedPct ?? null;
  const isMeteora = token.venue.toLowerCase().includes("meteora");
  if (
    lpDanger ||
    (rugCheck.status === "ok" &&
      lpLockedPct !== null &&
      lpLockedPct < 80 &&
      poolAgeMinutes !== null &&
      poolAgeMinutes <= 360)
  ) {
    const pctStr = lpLockedPct !== null ? `${lpLockedPct.toFixed(1)}%` : "unverified";
    failures.push(`LP not sufficiently burned/locked (${pctStr} locked)`);
  } else if (isMeteora && options.requireHoneypotVerified && (lpLockedPct === null || lpLockedPct < 80)) {
    const pctStr = lpLockedPct !== null ? `${lpLockedPct.toFixed(1)}%` : "unverified";
    failures.push(`LP not sufficiently burned/locked on Meteora DLMM (${pctStr} locked)`);
  } else if (rugCheck.status === "ok" && lpLockedPct === null) {
    warnings.push("LP lock status unverified (RugCheck missing lpLockedPct)");
  }
  const nonLpDangerRisks = dangerRisks.filter((r) => !/\b(lp|unlocked|liquidity)\b/i.test(r.name || ""));
  if (nonLpDangerRisks.length > 0) {
    warnings.push(`RugCheck danger flags: ${nonLpDangerRisks.map((r) => r.name).join(", ")}`);
  } else if (rugCheck.status === "unindexed") {
    warnings.push("RugCheck not indexed yet (fresh token)");
  }

  return {
    passed: failures.length === 0,
    checkedAt: new Date(),
    latencyMs: Date.now() - t0,
    mintAuthorityRevoked: mintCheck.mintAuthorityRevoked,
    freezeAuthorityRevoked: mintCheck.freezeAuthorityRevoked,
    tokenProgram: mintCheck.tokenProgram,
    dangerousExtensions: mintCheck.dangerousExtensions,
    supply: mintCheck.supply,
    top10ExclVaultPct,
    poolAgeMinutes,
    rugCheck,
    honeypotCheck,
    failures,
    warnings,
  };
}

function classifyFlagText(text: string): string {
  const s = text.toLowerCase();
  if (s.includes("bonding curve")) return "bonding_curve";
  if (s.includes("mint authority is not revoked")) return "mint_not_revoked";
  if (s.includes("verify mint authority")) return "mint_unverified";
  if (s.includes("freeze authority is not revoked")) return "freeze_not_revoked";
  if (s.includes("verify freeze authority")) return "freeze_unverified";
  if (s.includes("token-2022")) return "token2022_dangerous_ext";
  if (s.includes("honeypot check unverified")) return "honeypot_unverified";
  if (s.includes("honeypot") || s.includes("cannot sell")) return "honeypot";
  if (s.includes("tax") || s.includes("round-trip")) return "high_tax";
  if (s.includes("bundle") || s.includes("slot")) return "slot0_bundle";
  if (s.includes("liquidity")) return "low_liquidity";
  if (s.includes("block-0 pvp")) return "pool_too_young";
  if (s.includes("creation time unknown")) return "pool_age_unknown";
  if (s.includes("top-10")) return "top10_concentration";
  if (s.includes("lp lock status unverified")) return "lp_unverified";
  if (s.includes("lp not sufficiently") || s.includes("lp unlocked")) return "lp_not_locked";
  if (s.includes("rugcheck danger")) return "rugcheck_danger";
  if (s.includes("rugcheck not indexed")) return "rugcheck_unindexed";
  return "other";
}

/**
 * Normalizes human-readable Gatekeeper failure & warning strings into stable flag keys
 * for counterfactual rug-precision tracking (`gatekeeper_audits`).
 */
export function extractGatekeeperFlags(report: GatekeeperReport): {
  failureFlags: string[];
  warningFlags: string[];
} {
  const failureFlags = Array.from(new Set(report.failures.map(classifyFlagText)));
  const warningFlags = Array.from(new Set(report.warnings.map(classifyFlagText)));
  return { failureFlags, warningFlags };
}
