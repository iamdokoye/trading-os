import assert from "node:assert/strict";
import { extractCandidate, resolveToken } from "./parser.js";
import { auditToken } from "./gatekeeper.js";
import {
  cancelLimitOrder,
  clampBotSettings,
  closeConnections,
  createLimitOrder,
  dbPool,
  getBotSettings,
  getOpenLimitOrders,
  getSystemStatus,
  getTokenHistoryFromDb,
  getWatchedWallets,
  getWatchlist,
  redis,
  removeWatchedWallet,
  removeWatchlistItem,
  updateBotSettings,
  upsertWatchedWallet,
  upsertWatchlistItem,
} from "./db.js";
import {
  clampExecutionOverrides,
  computeConstantProductImpactPct,
  executeBuyOrder,
  executeSellOrder,
  getJitoTipAccounts,
} from "./jito.js";
import { config } from "./config.js";
import { getConfiguredWalletAddress } from "./wallet.js";
import {
  evaluateExitDecision,
  evaluateProtocolTimeExitOnly,
  type OpenPositionState,
} from "./exit_analyzer.js";

async function runTests(): Promise<void> {
  console.log("=== Trading OS Gateway Integration Test Suite ===\n");

  // 1. Parser Edge-Case Tests (including 88-char Tx Signature rejection)
  console.log("[1/5] Testing Link & Base58 Parser...");
  const fakeTxSig =
    "5VERv8NMvzbJMEkV8xnrLkEaWRtSz9CosKDYjCJjBRnbJLgp8uirBgmQpjKhoR4tjF3ZpRzrFmBV6UjKdiSZkQUW";
  const txExtract = extractCandidate(`Check out this tx: ${fakeTxSig}`);
  assert.equal(txExtract, null, "Must NOT slice an 88-char transaction signature into a mint");

  // Test DexScreener Pair URL -> Canonical Mint Resolution (using BONK/SOL Raydium pair)
  const bonkMint = "DezXAZ8z7PnrnRJjz3wXBoRgixCa6xjnB7YaB1pPB263";
  const tweetInput = `Watching this setup on CT 🚀 https://dexscreener.com/solana/${bonkMint} looks strong!`;
  const resolved = await resolveToken(tweetInput);
  assert.ok(resolved, "Should resolve token from DexScreener URL");
  assert.equal(resolved.mint, bonkMint, "Resolved mint should match BONK");
  assert.ok(resolved.poolAddress, "Should resolve a live Solana pool address");
  console.log(
    `  ✅ Resolved ${resolved.symbol} (${resolved.mint.slice(0, 8)}...) | Pool: ${resolved.poolAddress?.slice(0, 8)}... | Venue: ${resolved.venue} | Liq: $${resolved.liquidityUsd.toLocaleString("en-US", { maximumFractionDigits: 0 })}`
  );

  // Test resolving a DexScreener PAIR URL back to its underlying baseToken mint
  const pairUrlInput = `https://dexscreener.com/solana/${resolved.poolAddress}`;
  const resolvedFromPair = await resolveToken(pairUrlInput);
  assert.ok(resolvedFromPair, "Should resolve DexScreener Pair URL");
  assert.equal(
    resolvedFromPair.mint,
    bonkMint,
    "Pair URL must resolve back to underlying baseToken mint"
  );
  console.log(
    `  ✅ Pair-to-Mint resolution verified: Pair ${resolved.poolAddress?.slice(0, 8)}... -> Mint ${resolvedFromPair.mint.slice(0, 8)}...`
  );

  // 2. Gatekeeper On-Chain RPC + RugCheck Audit
  console.log("\n[2/5] Testing Gatekeeper Audit (Solana RPC + RugCheck)...");
  const report = await auditToken(resolved);
  console.log(
    `  ✅ Audit completed in ${report.latencyMs}ms | Passed: ${report.passed} | MintRevoked: ${report.mintAuthorityRevoked} | FreezeRevoked: ${report.freezeAuthorityRevoked} | Top10NonVault: ${report.top10ExclVaultPct}% | RugCheck: ${report.rugCheck.status}`
  );

  // 3. Live PostgreSQL & Redis Bridge
  console.log("\n[3/5] Testing PostgreSQL & Redis Bridge...");
  const status = await getSystemStatus();
  assert.ok(status.totalSnapshots > 0, "Should read live snapshots from trading_os DB");
  console.log(
    `  ✅ PostgreSQL connected | Snapshots: ${status.totalSnapshots.toLocaleString("en-US")} | Real Migrations: ${status.realMigrations} | Actively Tracking: ${status.activelyTracking}`
  );

  const hist = await getTokenHistoryFromDb(resolved.mint);
  console.log(`  ✅ DB token history lookup works (isTracked=${hist.isTracked})`);

  if (redis.status === "wait") await redis.connect();
  await redis.lpush("queue:vet:priority:test", JSON.stringify({ test: true, mint: resolved.mint, ts: Date.now() }));
  const popped = await redis.rpop("queue:vet:priority:test");
  assert.ok(popped, "Should enqueue & pop from isolated Redis priority queue test key");
  console.log(`  ✅ Redis priority queue verified (lpush/rpop round-trip)`);

  // 4. Jito Block Engine Tip Accounts
  console.log("\n[4/5] Testing Jito Block Engine Tip Accounts...");
  const tipAccounts = await getJitoTipAccounts();
  assert.ok(tipAccounts.length >= 1, "Should fetch Jito tip accounts");
  console.log(`  ✅ Jito tip accounts loaded (${tipAccounts.length} accounts, sample: ${tipAccounts[0].slice(0, 10)}...)`);

  // 5. Execution Risk Guards + Jupiter Paper Execution
  console.log("\n[5/5] Testing Hard Risk Cap & Paper Execution (Jupiter)...");
  const blockedCap = await executeBuyOrder(bonkMint, 10.0); // exceeds maxTradeSol (0.5)
  assert.equal(blockedCap.ok, false, "Order above maxTradeSol must be blocked");
  console.log(`  ✅ Oversized order correctly blocked: "${blockedCap.error}"`);

  const paperFill = await executeBuyOrder(bonkMint, 0.1);
  console.log(
    paperFill.ok
      ? `  ✅ Paper fill verified | Mode: ${paperFill.mode} | In: 0.1 SOL | Est Out: ${paperFill.estimatedTokensOut} | Impact: ${paperFill.priceImpactPct.toFixed(4)}%`
      : `  ⚠️ Jupiter quote returned note: ${paperFill.error}`
  );

  // 6. Bot 3 5-Layer Profit-Taking & Anti-Rug Analyzer Unit Tests
  console.log("\n[6/6] Testing Bot 3 5-Layer Smart Exit & Anti-Rug Analyzer...");
  const basePos: OpenPositionState = {
    id: 1,
    mintAddress: bonkMint,
    poolAddress: "pool123",
    symbol: "TEST",
    venue: "pumpswap",
    mode: "paper",
    strategy: "exp-002",
    openedAt: new Date(Date.now() - 10 * 60 * 1000),
    entrySol: 0.1,
    remainingPct: 100,
    entryPriceUsd: 0.001,
    entryLiquidityUsd: 25000,
    peakPriceUsd: 0.001,
    peakLiquidityUsd: 25000,
    lastPriceUsd: 0.001,
    lastLiquidityUsd: 25000,
    tp1Taken: false,
    tp2Taken: false,
    realizedSol: 0,
    rawTokensHeld: null,
  };

  // Constant-product depth slippage sanity check ($150 swap on $12k pool = $6k quote reserve -> 2.439%)
  const cpImp = computeConstantProductImpactPct(150, 12000);
  assert.ok(cpImp > 2.4 && cpImp < 2.5, `Expected ~2.44% CP impact, got ${cpImp}%`);
  console.log(`  ✅ Constant-Product Depth Slippage ($150 on $12k pool): ${cpImp}%`);

  // Protocol-6h purity check: must NOT stop out at -16%, must HOLD until 6h
  const dProtoHold = evaluateProtocolTimeExitOnly(basePos, {
    priceUsd: 0.00084,
    liquidityUsd: 23000,
    volume5mUsd: 4000,
    buys5m: 5,
    sells5m: 8,
    priceChange5mPct: -8,
    observedAt: new Date(),
  });
  assert.equal(dProtoHold.action, "HOLD", "Protocol-6h track must ignore stops before 6h");
  const dProtoExit = evaluateProtocolTimeExitOnly(
    { ...basePos, openedAt: new Date(Date.now() - 361 * 60 * 1000) },
    {
      priceUsd: 0.0012,
      liquidityUsd: 25000,
      volume5mUsd: 4000,
      buys5m: 5,
      sells5m: 5,
      priceChange5mPct: 1,
      observedAt: new Date(),
    }
  );
  assert.equal(dProtoExit.action, "TIME_EXIT", "Protocol-6h track must exit at 6h");
  console.log(`  ✅ Protocol-6h Track Isolation verified (holds through -16%, exits cleanly at 6h)`);

  // A) Tier-1 Partial TP (+38% gain) -> sells 50%, leaves 50%, ratchets stop to breakeven
  const dTp1 = evaluateExitDecision(basePos, {
    priceUsd: 0.00138,
    liquidityUsd: 30000,
    volume5mUsd: 12000,
    buys5m: 20,
    sells5m: 8,
    priceChange5mPct: 12,
    observedAt: new Date(),
  });
  assert.equal(dTp1.action, "PARTIAL_TP");
  assert.equal(dTp1.sellPctOfOriginal, 50);
  assert.equal(dTp1.closesPosition, false);
  assert.equal(dTp1.markTp1, true);
  console.log(`  ✅ Tier-1 TP (+38%): sells 50% -> ${dTp1.reason}`);

  // B) Tier-2 Partial TP (+85% gain after TP1) -> sells 25%, leaves 25% moonbag
  const dTp2 = evaluateExitDecision(
    { ...basePos, remainingPct: 50, tp1Taken: true, peakPriceUsd: 0.0015 },
    {
      priceUsd: 0.00185,
      liquidityUsd: 38000,
      volume5mUsd: 20000,
      buys5m: 35,
      sells5m: 12,
      priceChange5mPct: 25,
      observedAt: new Date(),
    }
  );
  assert.equal(dTp2.action, "PARTIAL_TP");
  assert.equal(dTp2.sellPctOfOriginal, 25);
  assert.equal(dTp2.markTp2, true);
  console.log(`  ✅ Tier-2 TP (+85%): sells 25% -> ${dTp2.reason}`);

  // C) Emergency Liquidity Drain Shield (-20% LP drop in single 10s tick)
  const dRug = evaluateExitDecision(basePos, {
    priceUsd: 0.00105,
    liquidityUsd: 20000, // -20% drop from 25,000 in one tick!
    volume5mUsd: 5000,
    buys5m: 5,
    sells5m: 6,
    priceChange5mPct: -2,
    observedAt: new Date(),
  });
  assert.equal(dRug.action, "LIQ_DRAIN_EXIT");
  assert.equal(dRug.closesPosition, true);
  console.log(`  ✅ Liquidity Drain Shield (-20% single tick): ${dRug.reason}`);

  // D) Momentum Exhaustion / Sell-Wall Distribution (+22% profit, 2.5x sells vs buys, -9% off peak)
  const dExhaust = evaluateExitDecision(
    { ...basePos, peakPriceUsd: 0.00134 },
    {
      priceUsd: 0.00122, // +22% gain, -9% off peak
      liquidityUsd: 26000,
      volume5mUsd: 15000,
      buys5m: 10,
      sells5m: 25, // 2.5x sell wall!
      priceChange5mPct: -6,
      observedAt: new Date(),
    }
  );
  assert.equal(dExhaust.action, "MOMENTUM_EXHAUSTION");
  assert.equal(dExhaust.closesPosition, true);
  console.log(`  ✅ Momentum Exhaustion Exit: ${dExhaust.reason}`);

  // E) Hard Stop-Loss (-16%)
  const dHardStop = evaluateExitDecision(basePos, {
    priceUsd: 0.00084,
    liquidityUsd: 23000,
    volume5mUsd: 4000,
    buys5m: 5,
    sells5m: 8,
    priceChange5mPct: -8,
    observedAt: new Date(),
  });
  assert.equal(dHardStop.action, "HARD_STOP");
  assert.equal(dHardStop.closesPosition, true);
  console.log(`  ✅ Hard Stop-Loss (-16%): ${dHardStop.reason}`);

  // F) Dynamic Trailing Stop after +50% peak pulls back -16%
  const dTrail = evaluateExitDecision(
    { ...basePos, remainingPct: 50, tp1Taken: true, peakPriceUsd: 0.0015 },
    {
      priceUsd: 0.00126, // +26% gain, -16% off 0.0015 peak
      liquidityUsd: 28000,
      volume5mUsd: 7000,
      buys5m: 12,
      sells5m: 10,
      priceChange5mPct: -5,
      observedAt: new Date(),
    }
  );
  assert.equal(dTrail.action, "TRAIL_STOP");
  assert.equal(dTrail.closesPosition, true);
  console.log(`  ✅ Trailing Stop Lock (+26% locked): ${dTrail.reason}`);

  // 7. Trading OS Features: Settings clamping, Limit Orders, Watchlist, Wallet Copy CRUD & Sell guards
  console.log("\n[7/7] Testing Trading OS Order/Settings/Watchlist/Copy & Guards...");
  const clamped = clampBotSettings("test", {
    slippageBps: 9999,
    autoBuySol: 10,
    jitoTipSol: 1.5,
    buyPresetsSol: [-1, 0.1, 99],
  });
  assert.equal(clamped.slippageBps, config.maxSlippageBps, "Slippage must be clamped to RULES.md max");
  assert.equal(clamped.autoBuySol, config.maxTradeSol, "autoBuySol must be clamped to maxTradeSol");
  assert.equal(clamped.jitoTipSol, 0.05, "Jito tip must be clamped <= 0.05 SOL");
  assert.deepEqual(clamped.buyPresetsSol, [0.1], "Oversized/negative buy presets must be filtered");

  const clampedOv = clampExecutionOverrides({ slippageBps: 5000, jitoTipSol: 2.0 });
  assert.equal(clampedOv.slippageBps, config.maxSlippageBps);
  assert.equal(clampedOv.jitoTipSol, 0.05);

  const badSell = await executeSellOrder("So11111111111111111111111111111111111111112", "0");
  assert.equal(badSell.ok, false, "Zero rawTokenAmount sell must fail cleanly");

  const _walletAddr = getConfiguredWalletAddress();
  assert.ok(_walletAddr === null || typeof _walletAddr === "string");

  const testChat = "__test_chat_999__";
  const testMint = "So11111111111111111111111111111111111111112";
  const testWallet = "11111111111111111111111111111111";
  try {
    const s0 = await getBotSettings(testChat);
    assert.equal(s0.autoBuyEnabled, false);
    const s1 = await updateBotSettings(testChat, { autoBuyEnabled: true, slippageBps: 9999, autoBuySol: 0.15 });
    assert.equal(s1.autoBuyEnabled, true);
    assert.equal(s1.slippageBps, config.maxSlippageBps);

    const ord = await createLimitOrder({
      chatId: testChat,
      mintAddress: testMint,
      symbol: "TEST",
      orderType: "BUY_DIP",
      targetPriceUsd: 0.001,
      solAmount: 0.1,
    });
    const openOrders = await getOpenLimitOrders(testChat);
    assert.ok(openOrders.some((o) => o.id === ord.id));
    assert.equal(await cancelLimitOrder(ord.id, testChat), true);
    assert.equal((await getOpenLimitOrders(testChat)).length, 0);

    await upsertWatchlistItem({
      chatId: testChat,
      mintAddress: testMint,
      symbol: "TEST",
      addedPriceUsd: 1.0,
      alertBelowUsd: 0.8,
    });
    assert.equal((await getWatchlist(testChat)).length, 1);
    assert.equal(await removeWatchlistItem(testChat, testMint), true);

    await upsertWatchedWallet({
      chatId: testChat,
      walletAddress: testWallet,
      label: "TestWhale",
      copyBuyEnabled: false,
      copySolAmount: 0.1,
    });
    assert.equal((await getWatchedWallets(testChat)).length, 1);
    assert.equal(await removeWatchedWallet(testChat, testWallet), true);
    console.log("  ✅ Trading OS DB CRUD + RULES.md clamping + Sell guards passed!");
  } finally {
    await dbPool.query(`DELETE FROM limit_orders WHERE chat_id = $1`, [testChat]);
    await dbPool.query(`DELETE FROM token_watchlist WHERE chat_id = $1`, [testChat]);
    await dbPool.query(`DELETE FROM watched_wallets WHERE chat_id = $1`, [testChat]);
    await dbPool.query(`DELETE FROM bot_settings WHERE chat_id = $1`, [testChat]);
  }

  console.log("\n=== All 7 Gateway & 3-Bot Pipeline Integration Tests Passed! ===");
}

runTests()
  .catch((err) => {
    console.error("\n❌ Test failed:", err);
    process.exitCode = 1;
  })
  .finally(async () => {
    await closeConnections();
  });
