import {
  Keypair,
  LAMPORTS_PER_SOL,
  VersionedTransaction,
} from "@solana/web3.js";
import bs58 from "bs58";
import { config } from "./config.js";
import { publishRateLimitAlert } from "./db.js";
import { solanaConnection } from "./gatekeeper.js";
import { getWalletBalances } from "./wallet.js";

const SOL_MINT = "So11111111111111111111111111111111111111112";

// Official Jito mainnet tip accounts fallback (refreshed dynamically via getTipAccounts)
const FALLBACK_JITO_TIP_ACCOUNTS = [
  "96gYZGLnJYVFmbjzopPSU6QiEV5fGqZNyN9nmNhvrZU5",
  "HFqU5x63VTqvQss8hp11i4wVV8bD44PvwucfZ2bU7gRe",
  "Cw8CFyM9FkoMi7K7Crf6HNQqf4uEMzpKw6QNghXLvLkY",
  "ADaUMid9yfUytqMBgopwjb2DTLSokTSzL1zt6iGPaS49",
  "DfXygSm4jCyNCybVYYK6DwvWqjKee8pbDmJGcLWNDXjh",
  "ADuUkR4vqLUMWXxW9gh6D6L8pMSawimctcNZ5pGwDcEt",
  "DttWaMuVvTiduZRnguLF7jNxTgiMBZ1hyAumKUiL2KRL",
  "3AVi9Tg9Uo68tJfuvoKvqKNWKkC5wPdSSdeBnizKZ6jT",
];

let cachedTipAccounts: { accounts: string[]; fetchedAt: number } | null = null;

export interface JupiterQuote {
  inputMint: string;
  outputMint: string;
  inAmount: string;
  outAmount: string;
  priceImpactPct: string;
  slippageBps: number;
  routePlan: unknown[];
}

export interface ExecutionResult {
  mode: "paper" | "live";
  ok: boolean;
  mint: string;
  solAmount: number;
  estimatedTokensOut: string;
  priceImpactPct: number;
  roundTripLossPct?: number;
  jitoTipSol: number;
  bundleId?: string;
  signature?: string;
  error?: string;
}

export interface SellExecutionResult {
  mode: "paper" | "live";
  ok: boolean;
  mint: string;
  rawTokenAmount: string;
  solOut: number;
  priceImpactPct: number;
  jitoTipSol: number;
  bundleId?: string;
  signature?: string;
  error?: string;
}

export interface ExecutionOverrides {
  slippageBps?: number;
  jitoTipSol?: number;
  /** Emergency exits (rug/liquidity drain) skip the price-impact abort: getting out beats a clean fill. */
  ignoreImpactCap?: boolean;
  /**
   * When true, a high Jupiter USD-oracle `priceImpactPct` (> slippageBps) is verified via an actual
   * reverse-sell SOL round-trip probe rather than aborting immediately on stale USD oracle tags.
   */
  verifyRoundTripWhenOracleHigh?: boolean;
}

/**
 * Polls RPC until the signature is confirmed/finalized, errors, or the timeout elapses.
 * A Jito bundle id only proves acceptance by the block engine, not that the tx landed.
 */
async function waitForLanding(signature: string, timeoutMs = 45_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    try {
      const { value } = await solanaConnection.getSignatureStatuses([signature], {
        searchTransactionHistory: true,
      });
      const st = value[0];
      if (st) {
        if (st.err) throw new Error(`Transaction failed on-chain: ${JSON.stringify(st.err)}`);
        if (st.confirmationStatus === "confirmed" || st.confirmationStatus === "finalized") return;
      }
    } catch (err) {
      if ((err as Error).message.startsWith("Transaction failed on-chain")) throw err;
    }
    await new Promise((r) => setTimeout(r, 1500));
  }
  throw new Error(`Bundle not confirmed within ${Math.round(timeoutMs / 1000)}s (tx ${signature}); treated as not landed.`);
}

async function rawBalanceOf(mint: string): Promise<bigint | null> {
  try {
    const snap = await getWalletBalances(null, [mint]);
    if (!snap) return null;
    return BigInt(snap.tokens.find((t) => t.mint === mint)?.rawAmount ?? "0");
  } catch {
    return null;
  }
}

/**
 * Parses confirmed on-chain transaction balance changes for the burner wallet so live
 * entries and exits record exact realized SOL and raw token amounts rather than estimates.
 */
async function parseExecutedSwapFill(
  signature: string,
  walletAddress: string,
  targetMint: string
): Promise<{ solDelta: number | null; rawTokenDelta: string | null }> {
  try {
    const tx = await solanaConnection.getTransaction(signature, {
      commitment: "confirmed",
      maxSupportedTransactionVersion: 0,
    });
    if (!tx?.meta) return { solDelta: null, rawTokenDelta: null };

    const keys = tx.transaction.message.getAccountKeys().staticAccountKeys.map((k) => k.toBase58());
    const walletIdx = keys.indexOf(walletAddress);
    const solDelta =
      walletIdx >= 0 && tx.meta.preBalances[walletIdx] !== undefined && tx.meta.postBalances[walletIdx] !== undefined
        ? (tx.meta.postBalances[walletIdx] - tx.meta.preBalances[walletIdx]) / LAMPORTS_PER_SOL
        : null;

    const sumForOwnerMint = (arr: typeof tx.meta.preTokenBalances) => {
      let sum = 0n;
      let found = false;
      for (const b of arr || []) {
        if (b.owner === walletAddress && b.mint === targetMint) {
          sum += BigInt(b.uiTokenAmount?.amount || "0");
          found = true;
        }
      }
      return { sum, found };
    };

    const preTok = sumForOwnerMint(tx.meta.preTokenBalances);
    const postTok = sumForOwnerMint(tx.meta.postTokenBalances);
    const rawTokenDelta =
      preTok.found || postTok.found ? (postTok.sum - preTok.sum).toString() : null;

    return { solDelta, rawTokenDelta };
  } catch {
    return { solDelta: null, rawTokenDelta: null };
  }
}

/**
 * Dynamically fetches active Jito Block Engine tip accounts via JSON-RPC `getTipAccounts`.
 */
export async function getJitoTipAccounts(): Promise<string[]> {
  if (cachedTipAccounts && Date.now() - cachedTipAccounts.fetchedAt < 10 * 60 * 1000) {
    return cachedTipAccounts.accounts;
  }

  try {
    const resp = await fetch(config.jitoBlockEngineUrl, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      signal: AbortSignal.timeout(4000),
      body: JSON.stringify({
        jsonrpc: "2.0",
        id: 1,
        method: "getTipAccounts",
        params: [],
      }),
    });

    if (resp.ok) {
      const json = (await resp.json()) as { result?: string[] };
      if (Array.isArray(json.result) && json.result.length > 0) {
        cachedTipAccounts = { accounts: json.result, fetchedAt: Date.now() };
        return json.result;
      }
    }
  } catch {
    // Fall back cleanly to known official tip accounts
  }

  return FALLBACK_JITO_TIP_ACCOUNTS;
}

export async function pickRandomTipAccount(): Promise<string> {
  const accounts = await getJitoTipAccounts();
  return accounts[Math.floor(Math.random() * accounts.length)];
}

/**
 * Constant-product AMM (x * y = k) price impact model per docs/RULES.md §3.
 * On a 50/50 pool, quote-side reserve = 0.5 * liquidityUsd.
 * Returns percentage impact (e.g. 2.44 for 2.44%).
 */
export function computeConstantProductImpactPct(
  tradeUsd: number,
  poolLiquidityUsd: number
): number {
  if (tradeUsd <= 0) return 0;
  if (poolLiquidityUsd <= 0) return 100;
  const quoteReserveUsd = poolLiquidityUsd * 0.5;
  return Number(((tradeUsd / (quoteReserveUsd + tradeUsd)) * 100).toFixed(4));
}

let cachedSolPrice: { usd: number; fetchedAt: number } | null = null;

export async function getLiveSolUsdPrice(): Promise<number> {
  if (cachedSolPrice && Date.now() - cachedSolPrice.fetchedAt < 60_000) {
    return cachedSolPrice.usd;
  }
  try {
    const resp = await fetch(`https://api.dexscreener.com/latest/dex/tokens/${SOL_MINT}`, {
      signal: AbortSignal.timeout(3000),
    });
    if (resp.ok) {
      const data = (await resp.json()) as { pairs?: Array<{ priceUsd?: string; liquidity?: { usd?: number } }> };
      const best = (data.pairs || []).sort(
        (a, b) => (b.liquidity?.usd || 0) - (a.liquidity?.usd || 0)
      )[0];
      const usd = Number(best?.priceUsd || 0);
      if (usd > 10) {
        cachedSolPrice = { usd, fetchedAt: Date.now() };
        return usd;
      }
    }
  } catch {
    // fallback below
  }
  return cachedSolPrice?.usd || 150;
}

/**
 * Fetches a live swap quote from Jupiter Swap API v1 for SOL -> outputMint.
 */
export async function getJupiterBuyQuote(
  outputMint: string,
  solAmount: number,
  slippageBps: number = config.maxSlippageBps
): Promise<JupiterQuote> {
  const lamports = Math.floor(solAmount * LAMPORTS_PER_SOL);
  const url = new URL(config.jupiterQuoteApi);
  url.searchParams.set("inputMint", SOL_MINT);
  url.searchParams.set("outputMint", outputMint);
  url.searchParams.set("amount", String(lamports));
  url.searchParams.set("slippageBps", String(slippageBps));

  const resp = await fetch(url.toString(), {
    signal: AbortSignal.timeout(4000),
    headers: { Accept: "application/json" },
  });

  if (!resp.ok) {
    const errText = await resp.text();
    if (resp.status === 429) {
      void publishRateLimitAlert("jupiter", `Buy quote rate limited (HTTP 429) for ${outputMint.slice(0, 8)}...`);
    }
    throw new Error(`Jupiter quote failed (${resp.status}): ${errText.slice(0, 150)}`);
  }

  return (await resp.json()) as JupiterQuote;
}

/**
 * Fetches a live reverse swap quote from Jupiter Swap API v1 for inputMint -> SOL.
 * Used for realistic Stage 4 paper exits and live Jito sells.
 */
export async function getJupiterSellQuote(
  inputMint: string,
  rawTokenAmount: string,
  slippageBps: number = config.maxSlippageBps
): Promise<JupiterQuote> {
  const url = new URL(config.jupiterQuoteApi);
  url.searchParams.set("inputMint", inputMint);
  url.searchParams.set("outputMint", SOL_MINT);
  url.searchParams.set("amount", rawTokenAmount);
  url.searchParams.set("slippageBps", String(slippageBps));

  const resp = await fetch(url.toString(), {
    signal: AbortSignal.timeout(4000),
    headers: { Accept: "application/json" },
  });

  if (!resp.ok) {
    const errText = await resp.text();
    if (resp.status === 429) {
      void publishRateLimitAlert("jupiter", `Sell quote rate limited (HTTP 429) for ${inputMint.slice(0, 8)}...`);
    }
    throw new Error(`Jupiter sell quote failed (${resp.status}): ${errText.slice(0, 150)}`);
  }

  return (await resp.json()) as JupiterQuote;
}

/**
 * Submits a signed VersionedTransaction to Jito Block Engine via JSON-RPC `sendBundle`.
 */
async function sendJitoBundle(signedTxBase58: string): Promise<string> {
  const resp = await fetch(config.jitoBlockEngineUrl, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    signal: AbortSignal.timeout(8000),
    body: JSON.stringify({
      jsonrpc: "2.0",
      id: 1,
      method: "sendBundle",
      params: [[signedTxBase58]],
    }),
  });

  const json = (await resp.json()) as { result?: string; error?: { message?: string } };
  if (!resp.ok || json.error || !json.result) {
    throw new Error(`Jito sendBundle failed: ${json.error?.message || resp.statusText}`);
  }
  return json.result;
}

/**
 * Clamps per-order execution overrides against docs/RULES.md hard ceilings.
 */
export function clampExecutionOverrides(overrides?: ExecutionOverrides): {
  slippageBps: number;
  jitoTipSol: number;
} {
  const rawSlip = overrides?.slippageBps ?? config.maxSlippageBps;
  const rawTip = overrides?.jitoTipSol ?? config.jitoTipSol;
  const slippageBps = Math.min(config.maxSlippageBps, Math.max(10, Math.round(rawSlip)));
  const jitoTipSol = Math.min(0.05, Math.max(0, Number.isFinite(rawTip) ? rawTip : config.jitoTipSol));
  return { slippageBps, jitoTipSol };
}

/**
 * Signs and submits a Jupiter swap transaction as a Jito bundle in live mode.
 */
async function submitJupiterJitoSwap(
  quote: JupiterQuote,
  jitoTipSol: number
): Promise<{ bundleId: string; signature: string }> {
  const keypair = Keypair.fromSecretKey(bs58.decode(config.burnerPrivateKey));
  const jitoTipLamports = Math.floor(jitoTipSol * LAMPORTS_PER_SOL);

  const swapResp = await fetch(config.jupiterSwapApi, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    signal: AbortSignal.timeout(8000),
    body: JSON.stringify({
      quoteResponse: quote,
      userPublicKey: keypair.publicKey.toBase58(),
      wrapAndUnwrapSol: true,
      dynamicComputeUnitLimit: true,
      prioritizationFeeLamports: {
        jitoTipLamports,
      },
    }),
  });

  if (!swapResp.ok) {
    throw new Error(`Jupiter swap build failed (${swapResp.status}): ${await swapResp.text()}`);
  }

  const { swapTransaction } = (await swapResp.json()) as { swapTransaction: string };
  const txBuf = Buffer.from(swapTransaction, "base64");
  const tx = VersionedTransaction.deserialize(txBuf);
  tx.sign([keypair]);

  const signature = bs58.encode(tx.signatures[0]);
  const serializedBase58 = bs58.encode(tx.serialize());
  const bundleId = await sendJitoBundle(serializedBase58);
  return { bundleId, signature };
}

export interface RoundTripSpreadCheck {
  ok: boolean;
  roundTripLossPct: number | null;
  reverseImpactPct: number;
  error?: string;
}

/**
 * Verifies real SOL -> token -> SOL execution loss using a live Jupiter reverse-sell quote.
 * Unlike Jupiter's off-chain USD-oracle `priceImpactPct`, this directly measures route slippage + hidden tax in SOL.
 */
export async function verifyBuyRoundTripSpread(
  mint: string,
  solAmount: number,
  estimatedTokensOut: string,
  slippageBps: number
): Promise<RoundTripSpreadCheck> {
  if (!estimatedTokensOut || BigInt(estimatedTokensOut) <= 0n || solAmount <= 0) {
    return {
      ok: false,
      roundTripLossPct: null,
      reverseImpactPct: 0,
      error: "Buy quote returned zero tokens.",
    };
  }
  try {
    const revQuote = await getJupiterSellQuote(mint, estimatedTokensOut, slippageBps);
    const revSol = Number(revQuote.outAmount || 0) / LAMPORTS_PER_SOL;
    if (!Number.isFinite(revSol) || revSol <= 0) {
      return {
        ok: false,
        roundTripLossPct: 100,
        reverseImpactPct: 100,
        error: "Reverse sell quote returned 0 SOL (illiquid or honeypot route).",
      };
    }
    const roundTripLossPct = Number((((solAmount - revSol) / solAmount) * 100).toFixed(2));
    const reverseImpactPct = Number(revQuote.priceImpactPct || 0) * 100;
    if (roundTripLossPct > config.maxRoundTripLossPct) {
      return {
        ok: false,
        roundTripLossPct,
        reverseImpactPct,
        error: `Round-trip spread ${roundTripLossPct.toFixed(2)}% exceeds safety cap (${config.maxRoundTripLossPct}%).`,
      };
    }
    return { ok: true, roundTripLossPct, reverseImpactPct };
  } catch {
    return {
      ok: false,
      roundTripLossPct: null,
      reverseImpactPct: 0,
      error: "Reverse sell quote unavailable at entry; aborting fill.",
    };
  }
}

/**
 * Pure gate deciding whether `executeBuyOrder` should abort or verify a high Jupiter `priceImpactPct`.
 * Exported for deterministic unit testing without live Jupiter calls.
 */
export function evaluateBuyImpactGate(params: {
  priceImpactPct: number;
  maxImpactPct: number;
  verifyRoundTripWhenOracleHigh?: boolean;
}): "pass" | "verify_round_trip" | "abort" {
  if (params.priceImpactPct <= params.maxImpactPct) return "pass";
  return params.verifyRoundTripWhenOracleHigh ? "verify_round_trip" : "abort";
}

/**
 * Deterministic Buy Execution enforcing docs/RULES.md hard limits:
 * - Hard trade size cap (config.maxTradeSol)
 * - Hard price impact / slippage abort or round-trip SOL spread check
 * - Paper mode simulation by default (Stage 4); Live Jito bundle only if explicitly enabled
 */
export async function executeBuyOrder(
  outputMint: string,
  solAmount: number,
  overrides?: ExecutionOverrides
): Promise<ExecutionResult> {
  const { slippageBps, jitoTipSol } = clampExecutionOverrides(overrides);

  // Hard Risk Limit 1: Capital per trade cap
  if (solAmount <= 0 || solAmount > config.maxTradeSol) {
    return {
      mode: config.executionMode,
      ok: false,
      mint: outputMint,
      solAmount,
      estimatedTokensOut: "0",
      priceImpactPct: 0,
      jitoTipSol,
      error: `Order size ${solAmount} SOL violates hard cap (max ${config.maxTradeSol} SOL).`,
    };
  }

  // Fetch live Jupiter quote
  let quote: JupiterQuote;
  try {
    quote = await getJupiterBuyQuote(outputMint, solAmount, slippageBps);
  } catch (err) {
    return {
      mode: config.executionMode,
      ok: false,
      mint: outputMint,
      solAmount,
      estimatedTokensOut: "0",
      priceImpactPct: 0,
      jitoTipSol,
      error: (err as Error).message,
    };
  }

  // Hard Risk Limit 2: Max Slippage / Price Impact <= maxImpactPct (or SOL round-trip check when USD oracle lags on fresh pools)
  const priceImpactPct = Number(quote.priceImpactPct || 0) * 100;
  const maxImpactPct = slippageBps / 100;
  let verifiedRoundTripLossPct: number | undefined;
  const impactAction = evaluateBuyImpactGate({
    priceImpactPct,
    maxImpactPct,
    verifyRoundTripWhenOracleHigh: overrides?.verifyRoundTripWhenOracleHigh,
  });
  if (impactAction === "abort") {
    return {
      mode: config.executionMode,
      ok: false,
      mint: outputMint,
      solAmount,
      estimatedTokensOut: quote.outAmount,
      priceImpactPct,
      jitoTipSol,
      error: `Aborted: price impact ${priceImpactPct.toFixed(2)}% exceeds limit (${maxImpactPct.toFixed(2)}%).`,
    };
  }
  if (impactAction === "verify_round_trip") {
    const rt = await verifyBuyRoundTripSpread(outputMint, solAmount, quote.outAmount, slippageBps);
    if (!rt.ok) {
      return {
        mode: config.executionMode,
        ok: false,
        mint: outputMint,
        solAmount,
        estimatedTokensOut: quote.outAmount,
        priceImpactPct: Math.max(priceImpactPct, rt.reverseImpactPct),
        roundTripLossPct: rt.roundTripLossPct ?? undefined,
        jitoTipSol,
        error: rt.error || `Aborted: price impact ${priceImpactPct.toFixed(2)}% exceeds limit (${maxImpactPct.toFixed(2)}%).`,
      };
    }
    verifiedRoundTripLossPct = rt.roundTripLossPct ?? undefined;
  }

  // Stage 4 Paper Mode (Default Safe Path)
  if (config.executionMode === "paper") {
    return {
      mode: "paper",
      ok: true,
      mint: outputMint,
      solAmount,
      estimatedTokensOut: quote.outAmount,
      priceImpactPct,
      roundTripLossPct: verifiedRoundTripLossPct,
      jitoTipSol,
    };
  }

  // Stage 5 Live Mode (Requires explicit EXECUTION_MODE=live + BURNER_PRIVATE_KEY)
  if (!config.burnerPrivateKey) {
    return {
      mode: "live",
      ok: false,
      mint: outputMint,
      solAmount,
      estimatedTokensOut: quote.outAmount,
      priceImpactPct,
      jitoTipSol,
      error: "EXECUTION_MODE=live requires BURNER_PRIVATE_KEY in .env.",
    };
  }

  try {
    const preBal = await rawBalanceOf(outputMint);
    const { bundleId, signature } = await submitJupiterJitoSwap(quote, jitoTipSol);
    await waitForLanding(signature);
    // Prefer exact confirmed tx meta token delta; fall back to wallet balance diff, then quote estimate.
    let tokensOut = quote.outAmount;
    const kpAddr = Keypair.fromSecretKey(bs58.decode(config.burnerPrivateKey)).publicKey.toBase58();
    const parsed = await parseExecutedSwapFill(signature, kpAddr, outputMint);
    if (parsed.rawTokenDelta && BigInt(parsed.rawTokenDelta) > 0n) {
      tokensOut = parsed.rawTokenDelta;
    } else {
      const postBal = await rawBalanceOf(outputMint);
      if (preBal !== null && postBal !== null && postBal > preBal) {
        tokensOut = (postBal - preBal).toString();
      }
    }
    return {
      mode: "live",
      ok: true,
      mint: outputMint,
      solAmount: parsed.solDelta !== null && parsed.solDelta < 0 ? Number(Math.abs(parsed.solDelta).toFixed(6)) : solAmount,
      estimatedTokensOut: tokensOut,
      priceImpactPct,
      jitoTipSol,
      bundleId,
      signature,
    };
  } catch (err) {
    return {
      mode: "live",
      ok: false,
      mint: outputMint,
      solAmount,
      estimatedTokensOut: quote.outAmount,
      priceImpactPct,
      jitoTipSol,
      error: (err as Error).message,
    };
  }
}

/**
 * Deterministic Sell Execution enforcing docs/RULES.md slippage ceiling.
 * Supports Stage 4 paper sell quotes and Stage 5 live Jito bundle liquidation.
 */
export async function executeSellOrder(
  inputMint: string,
  rawTokenAmount: string,
  overrides?: ExecutionOverrides
): Promise<SellExecutionResult> {
  const { slippageBps, jitoTipSol } = clampExecutionOverrides(overrides);

  let amountBig: bigint;
  try {
    amountBig = BigInt(rawTokenAmount);
  } catch {
    amountBig = 0n;
  }

  if (amountBig <= 0n) {
    return {
      mode: config.executionMode,
      ok: false,
      mint: inputMint,
      rawTokenAmount,
      solOut: 0,
      priceImpactPct: 0,
      jitoTipSol,
      error: `Invalid rawTokenAmount (${rawTokenAmount}) for sell order.`,
    };
  }

  let quote: JupiterQuote;
  try {
    quote = await getJupiterSellQuote(inputMint, rawTokenAmount, slippageBps);
  } catch (err) {
    return {
      mode: config.executionMode,
      ok: false,
      mint: inputMint,
      rawTokenAmount,
      solOut: 0,
      priceImpactPct: 0,
      jitoTipSol,
      error: (err as Error).message,
    };
  }

  const solOut = Number(quote.outAmount || 0) / LAMPORTS_PER_SOL;
  const priceImpactPct = Number(quote.priceImpactPct || 0) * 100;
  const maxImpactPct = slippageBps / 100;
  if (priceImpactPct > maxImpactPct && !overrides?.ignoreImpactCap) {
    return {
      mode: config.executionMode,
      ok: false,
      mint: inputMint,
      rawTokenAmount,
      solOut,
      priceImpactPct,
      jitoTipSol,
      error: `Aborted sell: price impact ${priceImpactPct.toFixed(2)}% exceeds limit (${maxImpactPct.toFixed(2)}%).`,
    };
  }

  if (config.executionMode === "paper") {
    return {
      mode: "paper",
      ok: true,
      mint: inputMint,
      rawTokenAmount,
      solOut,
      priceImpactPct,
      jitoTipSol,
    };
  }

  if (!config.burnerPrivateKey) {
    return {
      mode: "live",
      ok: false,
      mint: inputMint,
      rawTokenAmount,
      solOut,
      priceImpactPct,
      jitoTipSol,
      error: "EXECUTION_MODE=live requires BURNER_PRIVATE_KEY in .env.",
    };
  }

  try {
    const { bundleId, signature } = await submitJupiterJitoSwap(quote, jitoTipSol);
    await waitForLanding(signature);
    const kpAddr = Keypair.fromSecretKey(bs58.decode(config.burnerPrivateKey)).publicKey.toBase58();
    const parsed = await parseExecutedSwapFill(signature, kpAddr, inputMint);
    const actualSolOut =
      parsed.solDelta !== null && parsed.solDelta > 0 ? Number(parsed.solDelta.toFixed(6)) : solOut;
    return {
      mode: "live",
      ok: true,
      mint: inputMint,
      rawTokenAmount,
      solOut: actualSolOut,
      priceImpactPct,
      jitoTipSol,
      bundleId,
      signature,
    };
  } catch (err) {
    return {
      mode: "live",
      ok: false,
      mint: inputMint,
      rawTokenAmount,
      solOut,
      priceImpactPct,
      jitoTipSol,
      error: (err as Error).message,
    };
  }
}
