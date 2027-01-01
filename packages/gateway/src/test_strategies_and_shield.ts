import assert from "node:assert/strict";
import { evaluateExitDecision, type OpenPositionState } from "./exit_analyzer.js";
import { analyzeSlotClustering, extractGatekeeperFlags, type GatekeeperReport } from "./gatekeeper.js";
import {
  buildShieldFeaturesFromToken,
  clearStaticShieldCache,
  computeHistoryFeatures,
  extractTokenTextSignals,
  loadStaticShieldFeatures,
  pickStaticFeatures,
  scoreWithShield,
  type ShieldArtifact,
  type ShieldFeatures,
} from "./shield.js";
import { exitTipForPosition, shouldRunExecPreEntryShield } from "./worker-exec.js";
import {
  evaluateCompressionBreakout,
  evaluateExp001Confluence,
  evaluateExp003Breakout,
  type Bar15m,
} from "./strategies_conservative.js";
import { evaluateLaunchContext, evaluateSnipeVelocity } from "./worker-snipe.js";
import { checkEntryDrift, shouldRefreshJupiterMark } from "./exit_pricing.js";
import { evaluateBuyImpactGate } from "./jito.js";
import {
  buildZipArchive,
  normalizeDataset,
  normalizeFormat,
  parseExportWindow,
  serializeRows,
} from "./export.js";
import type { ResolvedToken } from "./parser.js";

function makePos(strategy: string, entryLiq = 18000): OpenPositionState {
  return {
    id: 1,
    mintAddress: "MintTest111111111111111111111111111111111111",
    poolAddress: "PoolTest111111111111111111111111111111111111",
    symbol: "TEST",
    venue: "pumpswap",
    mode: "paper",
    strategy,
    openedAt: new Date(Date.now() - 10 * 60 * 1000),
    entrySol: 0.05,
    remainingPct: 100,
    entryPriceUsd: 1.0,
    entryLiquidityUsd: entryLiq,
    peakPriceUsd: 1.0,
    peakLiquidityUsd: entryLiq,
    lastPriceUsd: 1.0,
    lastLiquidityUsd: entryLiq,
    tp1Taken: false,
    tp2Taken: false,
    realizedSol: 0,
    rawTokensHeld: "1000",
  };
}

// 1. Snipe sleeve v5 stops (-14% on >=$25k, -18% on <$25k), +18% breakeven lock, clean 50/25/25 TP, exhaustion & dead-snipe cut
{
  const thinSnipe = { ...makePos("snipe_migration", 18000), openedAt: new Date(Date.now() - 3 * 60 * 1000) };
  const holdThinNoise = evaluateExitDecision(thinSnipe, {
    priceUsd: 0.84, // -16%, within -18% thin-snipe volatility band
    liquidityUsd: 17500,
    volume5mUsd: 8000,
    buys5m: 15,
    sells5m: 12,
    priceChange5mPct: -5,
    observedAt: new Date(),
  });
  assert.equal(holdThinNoise.action, "HOLD");

  const thinHardOut = evaluateExitDecision(thinSnipe, {
    priceUsd: 0.81, // -19%, exceeds -18% thin-snipe floor
    liquidityUsd: 17500,
    volume5mUsd: 8000,
    buys5m: 10,
    sells5m: 18,
    priceChange5mPct: -12,
    observedAt: new Date(),
  });
  assert.equal(thinHardOut.action, "HARD_STOP");

  const snipePos = makePos("snipe_migration", 30000);
  const liquidHardOut = evaluateExitDecision(snipePos, {
    priceUsd: 0.85, // -15%, exceeds -14% >=$25k snipe floor
    liquidityUsd: 29000,
    volume5mUsd: 8000,
    buys5m: 10,
    sells5m: 18,
    priceChange5mPct: -12,
    observedAt: new Date(),
  });
  assert.equal(liquidHardOut.action, "HARD_STOP");

  // Early 10m dead-snipe cut: >=10m old, never reached +5%, currently <= -6% -> TIME_EXIT before -14% hard stop
  const deadSnipeCut = evaluateExitDecision(
    { ...snipePos, openedAt: new Date(Date.now() - 11 * 60 * 1000), peakPriceUsd: 1.03 },
    {
      priceUsd: 0.93, // -7%
      liquidityUsd: 29000,
      volume5mUsd: 5000,
      buys5m: 10,
      sells5m: 12,
      priceChange5mPct: -4,
      observedAt: new Date(),
    }
  );
  assert.equal(deadSnipeCut.action, "TIME_EXIT");

  // TP1 at +25% sells exactly 50% (so TP2 at +85% executes a clean 25% slice, no 10% dust leg)
  const earlyTp1 = evaluateExitDecision(snipePos, {
    priceUsd: 1.26, // +26% -> triggers snipe TP1 (25%)
    liquidityUsd: 35000,
    volume5mUsd: 15000,
    buys5m: 30,
    sells5m: 10,
    priceChange5mPct: 26,
    observedAt: new Date(),
  });
  assert.equal(earlyTp1.action, "PARTIAL_TP");
  assert.equal(earlyTp1.sellPctOfOriginal, 50);

  const snipeTp2 = evaluateExitDecision(
    { ...snipePos, tp1Taken: true, remainingPct: 50, peakPriceUsd: 1.88 },
    {
      priceUsd: 1.88, // +88% -> triggers snipe TP2 (85%) selling 25% & keeping 25% moonbag
      liquidityUsd: 45000,
      volume5mUsd: 25000,
      buys5m: 40,
      sells5m: 15,
      priceChange5mPct: 35,
      observedAt: new Date(),
    }
  );
  assert.equal(snipeTp2.action, "PARTIAL_TP");
  assert.equal(snipeTp2.sellPctOfOriginal, 25);
  assert.equal(snipeTp2.markTp2, true);

  // Dust guard: if remainingPct is only 35% (e.g. legacy position), TP2 skips 10% dust sell
  const noDustTp2 = evaluateExitDecision(
    { ...snipePos, tp1Taken: true, remainingPct: 35, peakPriceUsd: 1.9 },
    {
      priceUsd: 1.9,
      liquidityUsd: 45000,
      volume5mUsd: 25000,
      buys5m: 40,
      sells5m: 15,
      priceChange5mPct: 35,
      observedAt: new Date(),
    }
  );
  assert.equal(noDustTp2.action, "HOLD");

  // Layer 3 MOMENTUM_EXHAUSTION fires on snipe distribution (gain >= 25%, dd >= 12%, sells/buys >= 1.15)
  const exhaustHit = evaluateExitDecision(
    { ...snipePos, tp1Taken: true, remainingPct: 50, peakPriceUsd: 1.55 },
    {
      priceUsd: 1.34, // +34% gain, -13.5% off peak (inside 18% trail, caught by exhaustion!)
      liquidityUsd: 38000,
      volume5mUsd: 20000,
      buys5m: 20,
      sells5m: 25, // 1.25x sell pressure >= 1.15x
      priceChange5mPct: -8,
      observedAt: new Date(),
    }
  );
  assert.equal(exhaustHit.action, "MOMENTUM_EXHAUSTION");

  // Stop must NOT ratchet to a -5% loss at +16% peak; at +22% peak it ratchets to +2% true breakeven
  const consPos = makePos("exp-002-managed-5layer", 30000);
  const sub20Peak = evaluateExitDecision(
    { ...consPos, peakPriceUsd: 1.16 },
    {
      priceUsd: 0.96, // -4% should HOLD (not stopped out at -5%!)
      liquidityUsd: 30000,
      volume5mUsd: 5000,
      buys5m: 10,
      sells5m: 10,
      priceChange5mPct: -2,
      observedAt: new Date(),
    }
  );
  assert.equal(sub20Peak.action, "HOLD");

  const above20Peak = evaluateExitDecision(
    { ...consPos, peakPriceUsd: 1.22 },
    {
      priceUsd: 1.01, // +1% falls below +2% ratcheted breakeven stop -> TRAIL_STOP
      liquidityUsd: 30000,
      volume5mUsd: 5000,
      buys5m: 10,
      sells5m: 10,
      priceChange5mPct: -2,
      observedAt: new Date(),
    }
  );
  assert.equal(above20Peak.action, "TRAIL_STOP");

  // Snipe +18%..+24% peak locks breakeven (+2%) so strong early spikes never reverse into -12% losses!
  const preTp1BreakevenLock = evaluateExitDecision(
    { ...snipePos, peakPriceUsd: 1.22 },
    {
      priceUsd: 1.01, // +1% drops below +2% locked breakeven -> TRAIL_STOP (no more -8% reversal trap!)
      liquidityUsd: 30000,
      volume5mUsd: 15000,
      buys5m: 20,
      sells5m: 15,
      priceChange5mPct: -5,
      observedAt: new Date(),
    }
  );
  assert.equal(preTp1BreakevenLock.action, "TRAIL_STOP");

  // (b) winning locked-profit runner keeps riding even at 600m (never TIME_EXIT), while unlocked unproven snipe exits at 125m.
  const snipeRunner600m = evaluateExitDecision(
    {
      ...snipePos,
      openedAt: new Date(Date.now() - 600 * 60 * 1000),
      tp1Taken: true,
      remainingPct: 50,
      peakPriceUsd: 1.45,
    },
    {
      priceUsd: 1.32, // +32% (only -9% off peak, inside 18% runner trail) -> HOLD beyond any clock horizon
      liquidityUsd: 30000,
      volume5mUsd: 12000,
      buys5m: 20,
      sells5m: 15,
      priceChange5mPct: 3,
      observedAt: new Date(),
    }
  );
  assert.equal(snipeRunner600m.action, "HOLD");

  const snipeUnlocked125m = evaluateExitDecision(
    {
      ...snipePos,
      openedAt: new Date(Date.now() - 125 * 60 * 1000),
      tp1Taken: false,
      peakPriceUsd: 1.12,
    },
    {
      priceUsd: 1.04, // never unlocked TP1 or +18% stop -> still frees slot at 120m TIME_EXIT
      liquidityUsd: 30000,
      volume5mUsd: 12000,
      buys5m: 20,
      sells5m: 15,
      priceChange5mPct: 0,
      observedAt: new Date(),
    }
  );
  assert.equal(snipeUnlocked125m.action, "TIME_EXIT");

  // Action-tiered exit tips cut routine TP/TIME tip drag sharply vs emergency exits
  assert.equal(exitTipForPosition({ strategy: "snipe_migration", entrySol: 0.05 }, "PARTIAL_TP"), 0.00015);
  assert.equal(exitTipForPosition({ strategy: "snipe_migration", entrySol: 0.05 }, "TIME_EXIT"), 0.00015);
  assert.equal(exitTipForPosition({ strategy: "snipe_migration", entrySol: 0.05 }, "HARD_STOP"), 0.0003);
  assert.equal(exitTipForPosition({ strategy: "snipe_migration", entrySol: 0.05 }, "LIQ_DRAIN_EXIT"), 0.0005);
}

// 2. Predictive Shield emergency dump exit
{
  const pos = makePos("exp-002-managed-5layer", 30000);
  const feats: ShieldFeatures = {
    log_liq_usd: Math.log1p(30000),
    liq_to_fdv_ratio: 0.2,
    liq_change_5m_pct: -8,
    liq_drawdown_peak_pct: 10,
    ret_5m_pct: -12,
    price_drawdown_peak_pct: 14,
    vol_1h_to_liq_ratio: 2,
    vol_5m_to_liq_ratio: 0.5,
    buys_sells_imbalance: -0.7,
    tx_velocity_5m: 40,
    top_10_holder_pct: 25,
    mint_revoked: 1,
    freeze_revoked: 1,
    lp_burned_or_locked: 1,
    ...extractTokenTextSignals("TEST", "Test Token", true, 0),
  };
  const shield = scoreWithShield(feats);
  assert.ok(shield.pRug >= 0 && shield.pRug <= 1);

  const forcedDump = evaluateExitDecision(pos, {
    priceUsd: 0.96,
    liquidityUsd: 28000,
    volume5mUsd: 9000,
    buys5m: 5,
    sells5m: 25,
    priceChange5mPct: -8,
    observedAt: new Date(),
    shieldScore: { ...shield, emergencyExit: true, pDump5m: 0.93, reasons: ["imminent_dump_prob(93.0%)"] },
  });
  assert.equal(forcedDump.action, "PREDICTIVE_DUMP_EXIT");
  assert.equal(forcedDump.closesPosition, true);

  // Healthy winning runner (+25%, net buyers) AND fresh high-volume launch (-1%, 4x buys>sells) must NOT panic-exit on pDump5m alone
  const healthyRunner = evaluateExitDecision(pos, {
    priceUsd: 1.25,
    liquidityUsd: 35000,
    volume5mUsd: 20000,
    buys5m: 30,
    sells5m: 10,
    priceChange5mPct: 18,
    observedAt: new Date(),
    shieldScore: { ...shield, pRug: 0.45, emergencyExit: true, pDump5m: 0.91, reasons: ["imminent_dump_prob(91.0%)"] },
  });
  assert.equal(healthyRunner.action, "HOLD");

  const freshHighVolLaunch = evaluateExitDecision(pos, {
    priceUsd: 0.99, // -1% right after entry, strong net buying (4:1)
    liquidityUsd: 35000,
    volume5mUsd: 120000,
    buys5m: 400,
    sells5m: 100,
    priceChange5mPct: 2,
    observedAt: new Date(),
    shieldScore: { ...shield, pRug: 0.40, emergencyExit: true, pDump5m: 0.91, reasons: ["imminent_dump_prob(91.0%)"] },
  });
  assert.equal(freshHighVolLaunch.action, "HOLD");

  // Deterministic top-10 concentration safeguard when champion.json has 0 weight on top_10_holder_pct
  const concentratedShield = scoreWithShield(
    { ...feats, log_liq_usd: Math.log1p(90_000), top_10_holder_pct: 42 },
    { maxRugProb: 0.48, emergencyDumpProb: 0.88 }
  );
  assert.equal(concentratedShield.blockEntry, true);
  assert.ok(concentratedShield.pRug >= 0.60);
  assert.ok(concentratedShield.reasons.some((r) => r.startsWith("concentrated_top10")));

  // Mixed-script homoglyph ("SОL") triggers spoof; legitimate CJK/accented ticker does not
  assert.equal(extractTokenTextSignals("SОL", "Fake Sol", false).has_unicode_spoof, 1);
  assert.equal(extractTokenTextSignals("NEKO猫", "Café Cat", true).has_unicode_spoof, 0);

  // Slot-0 bundle forensics
  const bundled = analyzeSlotClustering([100, 100, 100, 100, 101, 105], true);
  assert.equal(bundled.checked, true);
  assert.equal(bundled.highRisk, true);
  assert.equal(bundled.slot0Count, 4);

  const organic = analyzeSlotClustering([100, 102, 104, 107, 110], true);
  assert.equal(organic.checked, true);
  assert.equal(organic.highRisk, false);
}

// 3. EXP-003 Volume & Buyer Breakout
{
  const bars: Bar15m[] = [];
  const t0 = Date.now() - 30 * 15 * 60 * 1000;
  // Earlier bars with higher median volume (so 4h mean is quieter than 7d median)
  for (let i = 0; i < 20; i++) {
    bars.push({ bucketMs: t0 + i * 900_000, open: 1, close: 1.01, liquidity: 100_000, volume15m: 20_000, buys15m: 20 });
  }
  // Quiet trailing 4h (16 bars)
  for (let i = 20; i < 36; i++) {
    bars.push({ bucketMs: t0 + i * 900_000, open: 1, close: 1.0, liquidity: 100_000, volume15m: 4_000, buys15m: 5 });
  }
  // Breakout bar: 5x volume (20k), 4x buys (20), green close
  bars.push({ bucketMs: t0 + 36 * 900_000, open: 1.0, close: 1.12, liquidity: 105_000, volume15m: 20_000, buys15m: 20 });

  const sig = evaluateExp003Breakout(bars);
  assert.equal(sig.triggered, true);
  assert.ok(sig.volMultiple >= 4.0);
  assert.ok(sig.buyerMultiple >= 3.0);

  // Zombie breakout: huge relative multiple (10x vol, 8x buys) but below absolute USD/buyer floors
  const zombieBars = [];
  for (let i = 0; i < 36; i++) {
    zombieBars.push({ bucketMs: t0 + i * 900_000, open: 1.0, close: 1.0, liquidity: 100_000, volume15m: 20, buys15m: 0.25 });
  }
  zombieBars.push({ bucketMs: t0 + 36 * 900_000, open: 1.0, close: 1.12, liquidity: 105_000, volume15m: 200, buys15m: 2 });
  assert.equal(evaluateExp003Breakout(zombieBars).triggered, false);
}

// 4. EXP-001 Smart Money Confluence
{
  const now = Date.now();
  const hits = evaluateExp001Confluence(
    [
      { wallet: "W1", mint: "M1", timestampMs: now - 60_000 },
      { wallet: "W2", mint: "M1", timestampMs: now - 30_000 },
      { wallet: "W3", mint: "M1", timestampMs: now - 10_000 },
      { wallet: "W1", mint: "M2", timestampMs: now - 10_000 },
    ],
    now,
    3,
    10 * 60 * 1000
  );
  assert.equal(hits.length, 1);
  assert.equal(hits[0].mint, "M1");
  assert.equal(hits[0].count, 3);
}

// 5. Snipe Velocity Eligibility
{
  const tok: ResolvedToken = {
    inputAddress: "MintSnipe",
    sourceType: "raw_text",
    mint: "MintSnipe",
    poolAddress: "PoolSnipe",
    venue: "pumpswap",
    symbol: "SNIP",
    name: "Snipe Token",
    priceUsd: 0.001,
    liquidityUsd: 28_000,
    fdvUsd: 150_000,
    volume1hUsd: 80_000,
    pairCreatedAt: new Date(),
    dexScreenerUrl: null,
    isBondingCurve: false,
    rawPair: {
      chainId: "solana",
      dexId: "pumpswap",
      pairAddress: "PoolSnipe",
      baseToken: { address: "MintSnipe", symbol: "SNIP", name: "Snipe Token" },
      quoteToken: { address: "So11111111111111111111111111111111111111112", symbol: "SOL" },
      volume: { m5: 18_000 }, // $400 avg tx across 45 txns -> clean organic flow
      txns: { m5: { buys: 35, sells: 10 } },
      priceChange: { m5: 18 },
    },
  };
  const vel = evaluateSnipeVelocity(tok);
  assert.equal(vel.eligible, true);
  assert.ok(vel.dynamicJitoTipSol >= 0.0004 && vel.dynamicJitoTipSol <= 0.0008);

  // Rejects thin <$25k pools, abnormal >$250k pools, low <30 buy count, one-sided sells < 5, micro-tx bump bots (<$35/tx), negative 5m momentum, spoofed buy ratios, and vertical >120% chases
  assert.equal(evaluateSnipeVelocity({ ...tok, liquidityUsd: 20_000 }).eligible, false);
  const giantPool = evaluateSnipeVelocity({ ...tok, liquidityUsd: 825_000 });
  assert.equal(giantPool.eligible, false);
  assert.match(giantPool.reason, /ceiling/);
  assert.equal(
    evaluateSnipeVelocity({
      ...tok,
      rawPair: { ...tok.rawPair!, txns: { m5: { buys: 22, sells: 5 } } },
    }).eligible,
    false
  );
  assert.equal(
    evaluateSnipeVelocity({
      ...tok,
      rawPair: { ...tok.rawPair!, txns: { m5: { buys: 40, sells: 2 } } },
    }).eligible,
    false
  );
  // Micro-tx bump-bot trap (including borderline $26/tx like $LEANBOY)
  const bumpBot = evaluateSnipeVelocity({
    ...tok,
    rawPair: { ...tok.rawPair!, volume: { m5: 9_000 }, txns: { m5: { buys: 600, sells: 30 } } },
  });
  assert.equal(bumpBot.eligible, false);
  assert.match(bumpBot.reason, /bump-bot/);
  const borderlineBump = evaluateSnipeVelocity({
    ...tok,
    rawPair: { ...tok.rawPair!, volume: { m5: 12_250 }, txns: { m5: { buys: 366, sells: 105 } } }, // $26/tx
  });
  assert.equal(borderlineBump.eligible, false);
  assert.match(borderlineBump.reason, /bump-bot/);

  // Negative 5m momentum rejected (prevents buying mid-dump)
  const redMomentum = evaluateSnipeVelocity({
    ...tok,
    rawPair: { ...tok.rawPair!, priceChange: { m5: -6.5 } },
  });
  assert.equal(redMomentum.eligible, false);
  assert.match(redMomentum.reason, /Negative 5m momentum/);

  // Extreme spoofed buy ratio (>8x at <$50/tx, e.g. 400 buys / 20 sells on $15,000 = $35.7/tx)
  const spoofRatio = evaluateSnipeVelocity({
    ...tok,
    rawPair: { ...tok.rawPair!, volume: { m5: 15_000 }, txns: { m5: { buys: 400, sells: 20 } } },
  });
  assert.equal(spoofRatio.eligible, false);
  assert.match(spoofRatio.reason, /Spoofed buy ratio/);

  assert.equal(
    evaluateSnipeVelocity({
      ...tok,
      rawPair: { ...tok.rawPair!, priceChange: { m5: 150 } },
    }).eligible,
    false
  );

  // minWinner2xProb gate blocks low-upside setups even if pRug is acceptable
  const flatFeatures: ShieldFeatures = {
    log_liq_usd: Math.log1p(120_000),
    liq_to_fdv_ratio: 0.5,
    liq_change_5m_pct: 0,
    liq_drawdown_peak_pct: 0,
    ret_5m_pct: 0,
    price_drawdown_peak_pct: 0,
    vol_1h_to_liq_ratio: 0.2,
    vol_5m_to_liq_ratio: 0.05,
    buys_sells_imbalance: 0,
    tx_velocity_5m: 5,
    top_10_holder_pct: 15,
    mint_revoked: 1,
    freeze_revoked: 1,
    lp_burned_or_locked: 1,
    ...extractTokenTextSignals("FLAT", "Flat Token", true, 0),
  };
  const blockedLowUpside = scoreWithShield(flatFeatures, {
    maxRugProb: 0.85,
    emergencyDumpProb: 0.88,
    minWinner2xProb: 0.35,
  });
  assert.equal(blockedLowUpside.blockEntry, true);
  assert.ok(blockedLowUpside.reasons.some((r) => r.startsWith("low_upside_prob")));
}

// ── Static shield features: real entry-time values only, never fabricated ──
{
  const fullFeatures: ShieldFeatures = {
    log_liq_usd: 10,
    liq_to_fdv_ratio: 0.4,
    liq_change_5m_pct: 0,
    liq_drawdown_peak_pct: 0,
    ret_5m_pct: 3,
    price_drawdown_peak_pct: 0,
    vol_1h_to_liq_ratio: 1,
    vol_5m_to_liq_ratio: 0.1,
    buys_sells_imbalance: 0.2,
    tx_velocity_5m: 30,
    top_10_holder_pct: 41.5,
    mint_revoked: 1,
    freeze_revoked: 0,
    lp_burned_or_locked: 1,
    has_socials: 0,
    has_unicode_spoof: 1,
    copycat_ticker_count: 4,
    symbol_hype_score: 2,
  };

  // pickStaticFeatures keeps only the static keys
  const picked = pickStaticFeatures(fullFeatures);
  assert.deepEqual(Object.keys(picked).sort(), [
    "copycat_ticker_count",
    "freeze_revoked",
    "has_socials",
    "has_unicode_spoof",
    "liq_to_fdv_ratio",
    "lp_burned_or_locked",
    "mint_revoked",
    "symbol_hype_score",
    "top_10_holder_pct",
  ]);
  assert.equal(picked.top_10_holder_pct, 41.5);

  // Returns the recorded values (JSONB numbers may arrive as strings) and caches them
  clearStaticShieldCache();
  let calls = 0;
  const found = async () => {
    calls++;
    return { rows: [{ features: { ...fullFeatures, top_10_holder_pct: "41.5" } as unknown as Record<string, unknown> }] };
  };
  const a = await loadStaticShieldFeatures("MintFound", found);
  assert.equal(a?.top_10_holder_pct, 41.5);
  assert.equal(a?.freeze_revoked, 0);
  assert.equal(a?.has_unicode_spoof, 1);
  await loadStaticShieldFeatures("MintFound", found);
  assert.equal(calls, 1, "found result must be cached");

  // No record -> null (caller skips scoring), negative result cached briefly
  clearStaticShieldCache();
  let emptyCalls = 0;
  const empty = async () => {
    emptyCalls++;
    return { rows: [] };
  };
  assert.equal(await loadStaticShieldFeatures("MintNone", empty), null);
  assert.equal(await loadStaticShieldFeatures("MintNone", empty), null);
  assert.equal(emptyCalls, 1, "null result must be cached to avoid per-tick DB hits");

  // Incomplete record (missing a static key) -> null, not partially filled defaults
  clearStaticShieldCache();
  const { top_10_holder_pct: _omit, ...partial } = fullFeatures;
  void _omit;
  const incomplete = async () => ({ rows: [{ features: partial as unknown as Record<string, unknown> }] });
  assert.equal(await loadStaticShieldFeatures("MintPartial", incomplete), null);

  // DB failure -> null, never throws
  clearStaticShieldCache();
  const boom = async () => {
    throw new Error("db down");
  };
  assert.equal(await loadStaticShieldFeatures("MintErr", boom), null);
}

// 5. EXP-004 Volatility Compression + Breakout
{
  const t0 = Date.now() - 40 * 15 * 60 * 1000;
  const compBars: Bar15m[] = [];
  // Earlier volatile bars (wide bars, higher median volume)
  for (let i = 0; i < 20; i++) {
    compBars.push({
      bucketMs: t0 + i * 900_000,
      open: 1.0,
      close: i % 2 === 0 ? 1.18 : 0.92,
      liquidity: 100_000,
      volume15m: 25_000,
      buys15m: 25,
    });
  }
  // Trailing 4h (16 bars) coiled tightly between 1.00 and 1.05 with quiet volume
  for (let i = 20; i < 36; i++) {
    compBars.push({
      bucketMs: t0 + i * 900_000,
      open: 1.01,
      close: i % 2 === 0 ? 1.04 : 1.02,
      liquidity: 100_000,
      volume15m: 4_000,
      buys15m: 6,
    });
  }
  // Closed breakout bar above compHigh=1.04 with >=3x vol & >=2.5x buys
  compBars.push({
    bucketMs: t0 + 36 * 900_000,
    open: 1.03,
    close: 1.12,
    liquidity: 108_000,
    volume15m: 16_000,
    buys15m: 18,
  });

  const sig = evaluateCompressionBreakout(compBars);
  assert.equal(sig.triggered, true);
  assert.ok(sig.compressionRangePct <= 12);
  assert.equal(sig.breakoutLevel, 1.04);
  assert.equal(sig.invalidationLevel, 1.01);

  // Rejects when trailing 4h range is too wide (uncompressed)
  const wideBars = compBars.map((b, idx) =>
    idx >= 20 && idx < 36 ? { ...b, open: 0.9, close: 1.25 } : b
  );
  const noComp = evaluateCompressionBreakout(wideBars);
  assert.equal(noComp.triggered, false);
  assert.match(noComp.reason, /compressed/);
}

// 6. Gatekeeper canonical flag extraction
{
  const gkReport: GatekeeperReport = {
    passed: false,
    checkedAt: new Date(),
    latencyMs: 120,
    mintAuthorityRevoked: false,
    freezeAuthorityRevoked: true,
    tokenProgram: "token-2022",
    dangerousExtensions: ["transferHook(abc...)"],
    supply: 1_000_000,
    top10ExclVaultPct: 45,
    poolAgeMinutes: 5,
    rugCheck: { status: "ok", score: 500, risks: [{ name: "Top holders", level: "danger" }] },
    honeypotCheck: { status: "honeypot", buyOk: true, sellOk: false, roundTripLossPct: null, reason: "Cannot sell (honeypot)" },
    failures: [
      "Mint authority is NOT revoked",
      "Dangerous Token-2022 extensions: transferHook(abc...)",
      "Cannot sell (honeypot)",
      "Top-10 non-vault holders 45% > 30% max",
      "Pool age 5m < 15m minimum (block-0 PVP zone)",
      "LP not sufficiently burned/locked (0.0% locked)",
    ],
    warnings: ["RugCheck danger flags: Top holders"],
  };
  const flags = extractGatekeeperFlags(gkReport);
  assert.deepEqual(flags.failureFlags, [
    "mint_not_revoked",
    "token2022_dangerous_ext",
    "honeypot",
    "top10_concentration",
    "pool_too_young",
    "lp_not_locked",
  ]);
  assert.deepEqual(flags.warningFlags, ["rugcheck_danger"]);
}

// Queued entries are re-validated in both directions and fail closed without a live price
{
  const base = {
    queuedPriceUsd: 1,
    queuedLiquidityUsd: 30_000,
    live: { priceUsd: 1, liquidityUsd: 30_000 },
    maxChasePct: 2.5,
    maxDropPct: 8,
    maxLiquidityDropPct: 15,
    minSafeLiquidityUsd: 8_000,
  };
  assert.equal(checkEntryDrift(base), null);
  assert.equal(checkEntryDrift({ ...base, live: { priceUsd: 0.95, liquidityUsd: 29_000 } }), null);
  assert.match(checkEntryDrift({ ...base, live: undefined })!, /no live price/);
  assert.match(checkEntryDrift({ ...base, live: { priceUsd: 1.04, liquidityUsd: 30_000 } })!, /chase limit/);
  assert.match(checkEntryDrift({ ...base, live: { priceUsd: 0.88, liquidityUsd: 30_000 } })!, /price fell/);
  assert.match(checkEntryDrift({ ...base, live: { priceUsd: 1, liquidityUsd: 24_000 } })!, /liquidity fell/);
  assert.match(checkEntryDrift({ ...base, live: { priceUsd: 1, liquidityUsd: 5_000 } })!, /safe floor/);
}

// History features match the trainer's definitions and ignore stale snapshots
{
  const now = new Date("2026-01-01T00:10:00Z");
  const bar = (minute: number, priceUsd: number, liquidityUsd: number) => ({
    at: new Date(Date.UTC(2026, 0, 1, 0, minute)),
    priceUsd,
    liquidityUsd,
  });
  const h = computeHistoryFeatures([bar(0, 1, 20_000), bar(4, 2, 40_000), bar(9, 1.5, 30_000)], now)!;
  assert.equal(h.liq_change_5m_pct, -25); // against the 00:04 bar
  assert.equal(h.liq_drawdown_peak_pct, 25);
  assert.equal(h.price_drawdown_peak_pct, 25);
  assert.equal(computeHistoryFeatures([bar(0, 1, 20_000)], now), null);
  assert.equal(computeHistoryFeatures([], now), null);
}

// Data export: dataset/format validation, window parsing (days/weeks/custom), and CSV/JSON/JSONL/TSV serialization
{
  assert.equal(normalizeDataset("trades"), "positions");
  assert.equal(normalizeDataset("fills"), "fills");
  assert.equal(normalizeDataset("gatekeeper"), "audits");
  assert.throws(() => normalizeDataset("bogus"), /Unknown dataset/);

  assert.equal(normalizeFormat("csv"), "csv");
  assert.equal(normalizeFormat("jsonl"), "jsonl");
  assert.throws(() => normalizeFormat("xml"), /Unknown format/);

  const ref = new Date("2026-12-18T12:00:00.000Z");
  const w2 = parseExportWindow("2w", null, null, ref);
  assert.equal(w2.label, "2w");
  assert.equal(w2.since?.toISOString(), "2026-12-04T12:00:00.000Z");

  const d3 = parseExportWindow("3d", null, null, ref);
  assert.equal(d3.since?.toISOString(), "2026-12-15T12:00:00.000Z");

  const allWin = parseExportWindow("all", null, null, ref);
  assert.equal(allWin.since, null);
  assert.equal(allWin.until, null);

  const custom = parseExportWindow(null, "2026-12-01", "2026-12-10", ref);
  assert.equal(custom.since?.toISOString(), "2026-12-01T00:00:00.000Z");
  assert.equal(custom.until?.toISOString(), "2026-12-10T23:59:59.999Z");
  assert.throws(() => parseExportWindow(null, "2026-12-12", "2026-12-10", ref), /before/);

  const rows = [
    { id: 1, symbol: "=CMD|'/C calc'!A0", pnl_sol: -0.025, notes: 'a, "b"\nc' },
    { id: 2, symbol: "BONK", pnl_sol: 0.14, notes: null },
  ];
  const csv = serializeRows(rows, ["id", "symbol", "pnl_sol", "notes"], "csv", {
    dataset: "positions",
    window: "7d",
    cohort: "v3",
  });
  assert.equal(csv.ext, "csv");
  assert.ok(csv.body.startsWith("id,symbol,pnl_sol,notes\n"));
  assert.ok(csv.body.includes("'=CMD")); // formula neutralized
  assert.ok(csv.body.includes(",-0.025,")); // negative number stays unquoted numeric
  assert.ok(csv.body.includes('"a, ""b""\nc"')); // RFC 4180 quoting

  const jsonl = serializeRows(rows, ["id", "symbol", "pnl_sol"], "jsonl", {
    dataset: "positions",
    window: "7d",
    cohort: "v3",
  });
  assert.equal(jsonl.body.trim().split("\n").length, 2);

  const jsonOut = serializeRows(rows, ["id", "symbol", "pnl_sol"], "json", {
    dataset: "positions",
    window: "7d",
    cohort: "v3",
  });
  const parsedJson = JSON.parse(jsonOut.body) as { count: number; dataset: string; rows: unknown[] };
  assert.equal(parsedJson.count, 2);
  assert.equal(parsedJson.dataset, "positions");
  assert.equal(parsedJson.rows.length, 2);

  const tsv = serializeRows(rows, ["id", "symbol", "pnl_sol"], "tsv", {
    dataset: "positions",
    window: "7d",
    cohort: "v3",
  });
  assert.ok(tsv.body.startsWith("id\tsymbol\tpnl_sol\n"));

  assert.equal(normalizeDataset("all"), "all");
  assert.equal(normalizeDataset("bundle"), "all");
  const z = buildZipArchive([{ name: "a.csv", data: Buffer.from("x,y\n1,2\n") }]);
  assert.equal(z.readUInt32LE(0), 0x04034b50);
  assert.ok(z.includes(Buffer.from("a.csv")));
}

// Execution buy impact gate: fallback to round-trip SOL verification when Jupiter USD oracle spikes
{
  assert.equal(
    evaluateBuyImpactGate({ priceImpactPct: 1.8, maxImpactPct: 2.5, verifyRoundTripWhenOracleHigh: false }),
    "pass"
  );
  assert.equal(
    evaluateBuyImpactGate({ priceImpactPct: 12.5, maxImpactPct: 2.5, verifyRoundTripWhenOracleHigh: false }),
    "abort"
  );
  assert.equal(
    evaluateBuyImpactGate({ priceImpactPct: 12.5, maxImpactPct: 2.5, verifyRoundTripWhenOracleHigh: true }),
    "verify_round_trip"
  );
}

// Adaptive Jupiter mark cache: reuses fresh marks within 6s unless DexScreener jumps >= 5%
{
  const nowMs = 100_000;
  assert.equal(
    shouldRefreshJupiterMark({
      cached: { at: nowMs - 2000, priceUsd: 1.0 },
      dexPriceUsd: 1.02, // +2% < 5% threshold -> reuse cached mark
      ttlMs: 6000,
      nowMs,
    }),
    false
  );
  assert.equal(
    shouldRefreshJupiterMark({
      cached: { at: nowMs - 2000, priceUsd: 1.0 },
      dexPriceUsd: 1.06, // +6% spike -> refresh immediately
      ttlMs: 6000,
      nowMs,
    }),
    true
  );
  assert.equal(
    shouldRefreshJupiterMark({
      cached: { at: nowMs - 6500, priceUsd: 1.0 },
      dexPriceUsd: 1.0,
      ttlMs: 6000,
      nowMs,
    }),
    true
  );
}

// Exec pre-entry shield skip guard: upstream-vetted strategies (including exp-004) are not double-vetted
{
  assert.equal(shouldRunExecPreEntryShield("exp-001"), false);
  assert.equal(shouldRunExecPreEntryShield("exp-003"), false);
  assert.equal(shouldRunExecPreEntryShield("exp-004"), false);
  assert.equal(shouldRunExecPreEntryShield("snipe_migration"), false);
  assert.equal(shouldRunExecPreEntryShield("exp-002"), false);
  assert.equal(shouldRunExecPreEntryShield("exp-002-protocol-6h"), false);
  assert.equal(shouldRunExecPreEntryShield("manual_tg"), false);
  assert.equal(shouldRunExecPreEntryShield("copy_trade"), true);
}

// Shield train/serve alignment: missing Gatekeeper top10ExclVaultPct defaults to 0 (matching trainer.py/scorer.py)
{
  const tokenStub: ResolvedToken = {
    inputAddress: "MintAlign1111111111111111111111111111111111",
    sourceType: "raw_text",
    mint: "MintAlign1111111111111111111111111111111111",
    poolAddress: "PoolAlign1111111111111111111111111111111111",
    venue: "pumpswap",
    symbol: "ALIGN",
    name: "Align Token",
    priceUsd: 0.01,
    liquidityUsd: 25_000,
    fdvUsd: 100_000,
    volume1hUsd: 10_000,
    isBondingCurve: false,
    pairCreatedAt: new Date(Date.now() - 3600_000),
    dexScreenerUrl: null,
    rawPair: null,
  };
  const missingReport = buildShieldFeaturesFromToken(tokenStub);
  assert.equal(missingReport.top_10_holder_pct, 0);

  const nullTop10 = buildShieldFeaturesFromToken(tokenStub, {
    passed: true,
    checkedAt: new Date(),
    latencyMs: 10,
    mintAuthorityRevoked: true,
    freezeAuthorityRevoked: true,
    tokenProgram: "spl-token",
    dangerousExtensions: [],
    supply: 1_000_000,
    top10ExclVaultPct: null,
    poolAgeMinutes: 60,
    rugCheck: { status: "ok", score: 0, risks: [] },
    honeypotCheck: { status: "safe", buyOk: true, sellOk: true, roundTripLossPct: 0.5, reason: "OK" },
    failures: [],
    warnings: [],
  });
  assert.equal(nullTop10.top_10_holder_pct, 0);
}

// Launch forensics (curve fill timing + deployer track record) & Schema v3 GBDT scoring
{
  // Blocks sub-20s instant coordinated curve fill
  const instantFill = evaluateLaunchContext({
    bondingCurveFillSeconds: 12,
    creatorWallet: "Creator11111111111111111111111111111111111",
    creatorPriorTokens: 0,
    creatorPriorRugs: 0,
    creatorPriorWinners: 0,
  });
  assert.equal(instantFill.allowed, false);
  assert.match(instantFill.reason, /Instant coordinated/);

  // Blocks >12h stale zombie curve fill
  const staleFill = evaluateLaunchContext({
    bondingCurveFillSeconds: 14 * 3600,
    creatorWallet: null,
    creatorPriorTokens: 0,
    creatorPriorRugs: 0,
    creatorPriorWinners: 0,
  });
  assert.equal(staleFill.allowed, false);
  assert.match(staleFill.reason, /Stale zombie/);

  // Blocks serial rugger deployer (>=2 rugs, 0 winners)
  const serialRugger = evaluateLaunchContext({
    bondingCurveFillSeconds: 240,
    creatorWallet: "Rugger111111111111111111111111111111111111",
    creatorPriorTokens: 3,
    creatorPriorRugs: 2,
    creatorPriorWinners: 0,
  });
  assert.equal(serialRugger.allowed, false);
  assert.match(serialRugger.reason, /Serial rugger/);

  // Boosts clean repeat creator + organic 1m-30m fill
  const cleanCreator = evaluateLaunchContext({
    bondingCurveFillSeconds: 300,
    creatorWallet: "Clean1111111111111111111111111111111111111",
    creatorPriorTokens: 2,
    creatorPriorRugs: 0,
    creatorPriorWinners: 2,
  });
  assert.equal(cleanCreator.allowed, true);
  assert.equal(cleanCreator.scoreDelta, 13);

  // Schema v3 GBDT evaluation + 30m upside gate
  const gbdtArtifact: ShieldArtifact = {
    schema_version: 3,
    model_version: "shield-gbdt-test",
    feature_names: ["log_avg_tx_usd", "top_10_holder_pct"],
    heads: {
      is_rug: {
        model_type: "gbdt",
        base_score: 0,
        learning_rate: 1.0,
        feature_importances: [0.5, 0.5],
        // Low avg_tx (< 3.2 ~= $24) -> +2.0 logit (high rug); else -2.0 logit (low rug)
        trees: [{ f: 0, thr: 3.2, l: { v: 2.0 }, r: { v: -2.0 } }],
      },
      is_dump_5m: {
        model_type: "gbdt",
        base_score: -1.5,
        learning_rate: 1.0,
        feature_importances: [1.0, 0.0],
        trees: [{ v: 0 }],
      },
      is_winner_2x: {
        model_type: "gbdt",
        base_score: -0.5,
        learning_rate: 1.0,
        feature_importances: [1.0, 0.0],
        trees: [{ v: 0 }],
      },
      is_winner_30pct_30m: {
        model_type: "gbdt",
        base_score: 0,
        learning_rate: 1.0,
        feature_importances: [1.0, 0.0],
        trees: [{ f: 0, thr: 3.2, l: { v: -2.0 }, r: { v: 1.5 } }],
      },
    },
  };
  const baseFeats: ShieldFeatures = {
    log_liq_usd: Math.log1p(30_000),
    liq_to_fdv_ratio: 0.2,
    liq_change_5m_pct: 0,
    liq_drawdown_peak_pct: 0,
    ret_5m_pct: 5,
    price_drawdown_peak_pct: 0,
    vol_1h_to_liq_ratio: 2,
    vol_5m_to_liq_ratio: 0.5,
    buys_sells_imbalance: 0.4,
    tx_velocity_5m: 80,
    top_10_holder_pct: 15,
    mint_revoked: 1,
    freeze_revoked: 1,
    lp_burned_or_locked: 1,
    has_socials: 1,
    has_unicode_spoof: 0,
    copycat_ticker_count: 0,
    symbol_hype_score: 0,
    log_avg_tx_usd: Math.log1p(12), // bump bot
  };
  const bumpScored = scoreWithShield(
    baseFeats,
    { maxRugProb: 0.48, emergencyDumpProb: 0.88, minWinner30mProb: 0.25 },
    gbdtArtifact
  );
  assert.equal(bumpScored.blockEntry, true);
  assert.ok(bumpScored.pRug > 0.80);
  assert.ok((bumpScored.pWinner30m ?? 1) < 0.20);

  const organicScored = scoreWithShield(
    { ...baseFeats, log_avg_tx_usd: Math.log1p(60) },
    { maxRugProb: 0.48, emergencyDumpProb: 0.88, minWinner30mProb: 0.25 },
    gbdtArtifact
  );
  assert.equal(organicScored.blockEntry, false);
  assert.ok(organicScored.pRug < 0.20);
  assert.ok((organicScored.pWinner30m ?? 0) > 0.75);
}

console.log("✅ All strategies, predictive shield, and smart exit unit tests passed");
