import { Keypair, LAMPORTS_PER_SOL, PublicKey } from "@solana/web3.js";
import bs58 from "bs58";
import { config } from "./config.js";
import { solanaConnection } from "./gatekeeper.js";

const SOL_MINT = "So11111111111111111111111111111111111111112";
const TOKEN_PROGRAM_ID = new PublicKey("TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA");
const TOKEN_2022_PROGRAM_ID = new PublicKey("TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb");

export interface WalletTokenBalance {
  mint: string;
  uiAmount: number;
  rawAmount: string;
  decimals: number;
}

export interface WalletBalanceSnapshot {
  address: string;
  solBalance: number;
  tokens: WalletTokenBalance[];
}

export interface DetectedWalletBuy {
  signature: string;
  mint: string;
  rawTokenDelta: string;
  uiTokenDelta: number;
  solSpentApprox: number;
  blockTime: number | null;
}

/**
 * Resolves the active Trading OS wallet public address without ever exposing secret keys.
 */
export function getConfiguredWalletAddress(): string | null {
  if (config.walletAddress) {
    try {
      return new PublicKey(config.walletAddress).toBase58();
    } catch {
      return null;
    }
  }
  if (config.burnerPrivateKey) {
    try {
      const kp = Keypair.fromSecretKey(bs58.decode(config.burnerPrivateKey));
      return kp.publicKey.toBase58();
    } catch {
      return null;
    }
  }
  return null;
}

/**
 * Queries native SOL and SPL + Token-2022 balances for the configured (or specified) wallet.
 */
export async function getWalletBalances(
  addressOverride?: string | null,
  mintFilter?: string[]
): Promise<WalletBalanceSnapshot | null> {
  const address = addressOverride || getConfiguredWalletAddress();
  if (!address) return null;

  const pubkey = new PublicKey(address);
  const filterSet = mintFilter ? new Set(mintFilter) : null;

  const [lamports, splRes, t22Res] = await Promise.all([
    solanaConnection.getBalance(pubkey, "confirmed"),
    solanaConnection.getParsedTokenAccountsByOwner(pubkey, { programId: TOKEN_PROGRAM_ID }),
    solanaConnection
      .getParsedTokenAccountsByOwner(pubkey, { programId: TOKEN_2022_PROGRAM_ID })
      .catch(() => ({ value: [] })),
  ]);

  const byMint = new Map<string, WalletTokenBalance>();
  for (const item of [...splRes.value, ...t22Res.value]) {
    const info = item.account.data.parsed?.info as
      | { mint?: string; tokenAmount?: { amount?: string; decimals?: number; uiAmount?: number | null } }
      | undefined;
    const mint = info?.mint;
    const amt = info?.tokenAmount;
    if (!mint || !amt) continue;
    if (filterSet && !filterSet.has(mint)) continue;

    const raw = BigInt(amt.amount || "0");
    if (raw <= 0n) continue;

    const decimals = Number(amt.decimals ?? 6);
    const uiAmount = Number(amt.uiAmount ?? Number(raw) / 10 ** decimals);
    const prev = byMint.get(mint);
    if (prev) {
      prev.rawAmount = (BigInt(prev.rawAmount) + raw).toString();
      prev.uiAmount += uiAmount;
    } else {
      byMint.set(mint, {
        mint,
        uiAmount,
        rawAmount: raw.toString(),
        decimals,
      });
    }
  }

  return {
    address,
    solBalance: lamports / LAMPORTS_PER_SOL,
    tokens: Array.from(byMint.values()).sort((a, b) => b.uiAmount - a.uiAmount),
  };
}

/**
 * Scans a watched wallet's latest confirmed signatures via RPC for net non-SOL token acquisitions.
 * On first scan (lastSignature == null), sets the baseline signature without emitting stale historical buys.
 */
export async function scanWalletForNewBuys(
  walletAddress: string,
  lastSignature: string | null
): Promise<{ latestSignature: string | null; buys: DetectedWalletBuy[] }> {
  const pubkey = new PublicKey(walletAddress);
  const sigInfos = await solanaConnection.getSignaturesForAddress(pubkey, { limit: 8 });
  if (sigInfos.length === 0) {
    return { latestSignature: lastSignature, buys: [] };
  }

  const latestSignature = sigInfos[0].signature;
  if (!lastSignature) {
    // First observation establishes cursor cleanly without triggering copy trades on past history
    return { latestSignature, buys: [] };
  }

  const newSigs: string[] = [];
  for (const info of sigInfos) {
    if (info.signature === lastSignature) break;
    if (!info.err) newSigs.push(info.signature);
  }
  if (newSigs.length === 0) {
    return { latestSignature, buys: [] };
  }

  const buys: DetectedWalletBuy[] = [];
  // Evaluate oldest-to-newest. newSigs is already bounded by the signature page size (8), so no
  // buy is skipped while the cursor advances past it.
  for (const sig of [...newSigs].reverse()) {
    try {
      const tx = await solanaConnection.getParsedTransaction(sig, {
        maxSupportedTransactionVersion: 0,
        commitment: "confirmed",
      });
      if (!tx || !tx.meta) continue;

      const keys = tx.transaction.message.accountKeys;
      const ownerIdx = keys.findIndex((k) => k.pubkey.toBase58() === walletAddress);
      const solSpentApprox =
        ownerIdx >= 0 && tx.meta.preBalances[ownerIdx] !== undefined && tx.meta.postBalances[ownerIdx] !== undefined
          ? Math.max(0, (tx.meta.preBalances[ownerIdx] - tx.meta.postBalances[ownerIdx]) / LAMPORTS_PER_SOL)
          : 0;

      // Wrapped-SOL outflow counts as SOL spent (swaps often fund from a wSOL account).
      let wsolSpent = 0;
      for (const tb of tx.meta.preTokenBalances ?? []) {
        if (tb.owner === walletAddress && tb.mint === SOL_MINT) wsolSpent += Number(tb.uiTokenAmount.uiAmount ?? 0);
      }
      for (const tb of tx.meta.postTokenBalances ?? []) {
        if (tb.owner === walletAddress && tb.mint === SOL_MINT) wsolSpent -= Number(tb.uiTokenAmount.uiAmount ?? 0);
      }
      const spentSol = Math.max(solSpentApprox, wsolSpent);
      // A real buy pays SOL; token receipts with no SOL outflow (airdrops/transfers) are ignored.
      if (spentSol < 0.001) continue;

      const preMap = new Map<string, { raw: bigint; decimals: number }>();
      for (const tb of tx.meta.preTokenBalances ?? []) {
        if (tb.owner !== walletAddress || tb.mint === SOL_MINT) continue;
        const prev = preMap.get(tb.mint)?.raw ?? 0n;
        preMap.set(tb.mint, {
          raw: prev + BigInt(tb.uiTokenAmount.amount || "0"),
          decimals: tb.uiTokenAmount.decimals ?? 6,
        });
      }

      const postMap = new Map<string, { raw: bigint; decimals: number }>();
      for (const tb of tx.meta.postTokenBalances ?? []) {
        if (tb.owner !== walletAddress || tb.mint === SOL_MINT) continue;
        const prev = postMap.get(tb.mint)?.raw ?? 0n;
        postMap.set(tb.mint, {
          raw: prev + BigInt(tb.uiTokenAmount.amount || "0"),
          decimals: tb.uiTokenAmount.decimals ?? 6,
        });
      }

      for (const [mint, post] of postMap.entries()) {
        const pre = preMap.get(mint)?.raw ?? 0n;
        const delta = post.raw - pre;
        if (delta > 0n) {
          buys.push({
            signature: sig,
            mint,
            rawTokenDelta: delta.toString(),
            uiTokenDelta: Number(delta) / 10 ** post.decimals,
            solSpentApprox: spentSol,
            blockTime: tx.blockTime ?? null,
          });
        }
      }
    } catch {
      // Skip malformed or pruned RPC transactions silently
    }
  }

  return { latestSignature, buys };
}
