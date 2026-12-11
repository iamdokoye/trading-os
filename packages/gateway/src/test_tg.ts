import assert from "node:assert/strict";
import type { InlineKeyboard } from "grammy";
import { closeConnections } from "./db.js";
import type { BotSettings, DbTokenHistory } from "./db.js";
import type { OpenPositionState } from "./exit_analyzer.js";
import type { GatekeeperReport } from "./gatekeeper.js";
import type { ResolvedToken } from "./parser.js";
import {
  authenticateDashboardRequest,
  classifySleeveBucket,
  computeSleeveComparison,
  verifyBearerToken,
} from "./dashboard.js";
import { buildTokenKeyboard, formatTokenCard, socialLinks } from "./tg/card.js";
import { renderPriceChartPng } from "./tg/chart.js";
import { formatJournalHtml, summarizeClosedTrades } from "./journal.js";
import { inspectMetadataUrl } from "./tg/url_safety.js";
import {
  bar, dot, esc, findHtmlError, fmtAgeMinutes, fmtPct, fmtPrice, fmtSignedSol, fmtSol, fmtTokens, fmtUsd, htmlToPlain,
  shortAddr, stripMarkdown,
} from "./tg/format.js";
import { computePositionPnl, sellInitialPct } from "./tg/pnl.js";
import {
  _resetStateForTests, allowUpdate, claimOnce, clearPrompt, kvDel, kvGet, kvSet, loadTokenSession,
  saveTokenSession, setPrompt, takePrompt,
} from "./tg/state.js";
import { discoveryView, historyView, mainMenu, pnlReport, positionCard, positionsDashboard } from "./tg/views.js";

let passed = 0;
function t(name: string, fn: () => void | Promise<void>): Promise<void> {
  return Promise.resolve(fn()).then(
    () => {
      passed++;
      console.log(`  ✓ ${name}`);
    },
    (err) => {
      console.error(`  ✗ ${name}\n`, err);
      process.exitCode = 1;
    }
  );
}

const MINT = "7GCihgDB8fe6KNjn2MYtkzZcRjQy3t9GHdC8uHYmW2hr"; // 44-char base58 (max length case)

const pos = (over: Partial<OpenPositionState> = {}): OpenPositionState => ({
  id: 12, mintAddress: MINT, poolAddress: null, symbol: "T", venue: "pumpswap", mode: "paper",
  strategy: "manual_tg", openedAt: new Date(Date.now() - 3_600_000), entrySol: 0.1, remainingPct: 100,
  entryPriceUsd: 1, entryLiquidityUsd: 20000, peakPriceUsd: 3, peakLiquidityUsd: 20000, lastPriceUsd: 2,
  lastLiquidityUsd: 20000, tp1Taken: false, tp2Taken: false, realizedSol: 0, rawTokensHeld: "1000", ...over,
});

const token = (symbol = "T", name = "Test"): ResolvedToken => ({
  inputAddress: MINT, sourceType: "raw_text", mint: MINT, symbol, name, poolAddress: "POOL", venue: "pumpswap",
  priceUsd: 0.00001234, liquidityUsd: 50_000, fdvUsd: 1_200_000, volume1hUsd: 12_000, pairCreatedAt: new Date(),
  dexScreenerUrl: "https://dexscreener.com/solana/POOL", isBondingCurve: false,
  rawPair: {
    chainId: "solana", dexId: "pumpswap", pairAddress: "POOL",
    baseToken: { address: MINT, name, symbol }, quoteToken: { address: "SOL", symbol: "SOL" },
    marketCap: 1_100_000, priceChange: { m5: 3.2, h1: -4.5, h6: 10, h24: 55 },
    txns: { m5: { buys: 12, sells: 8 } },
    info: { socials: [{ type: "twitter", url: "https://x.com/t" }], websites: [{ url: "https://t.xyz" }] },
  },
});

const report = (over: Partial<GatekeeperReport> = {}): GatekeeperReport => ({
  passed: true, checkedAt: new Date(), latencyMs: 420, mintAuthorityRevoked: true, freezeAuthorityRevoked: true,
  tokenProgram: "spl-token", dangerousExtensions: [],
  supply: 1e9, top10ExclVaultPct: 12.3, poolAgeMinutes: 90,
  rugCheck: { status: "ok", score: 200, risks: [] },
  honeypotCheck: { status: "safe", buyOk: true, sellOk: true, roundTripLossPct: 0.4, reason: "Round-trip verified (0.4% spread/fee)." },
  failures: [], warnings: [], ...over,
});

const hist: DbTokenHistory = {
  isTracked: false, status: null, migratedAt: null, snapshotCount: 0, firstPriceUsd: null, maxPriceUsd: null,
  lastPriceUsd: null, drawdownFromPeakPct: null, everPassedGatekeeper: false,
};

const settings: BotSettings = {
  chatId: "1", buyPresetsSol: [0.05, 0.1, 0.25, 0.5], sellPresetsPct: [25, 50, 100], slippageBps: 250,
  jitoTipSol: 0.001, autoBuyEnabled: false, autoBuySol: 0.1, defaultTpPct: null, defaultSlPct: null,
  updatedAt: new Date().toISOString(),
};

/** Every callback_data must fit Telegram's 64-byte limit or the whole message is rejected. */
function assertCallbackLimits(kb: InlineKeyboard, label: string): void {
  for (const b of kb.inline_keyboard.flat()) {
    if ("callback_data" in b) {
      assert.ok(Buffer.byteLength(b.callback_data) <= 64, `${label}: callback_data too long: ${b.callback_data}`);
    }
  }
}

async function main(): Promise<void> {
  console.log("format");
  await t("esc neutralises HTML", () => assert.equal(esc(`<b>&"x"</b>`), `&lt;b&gt;&amp;"x"&lt;/b&gt;`));
  await t("fmtPrice subscript zeros", () => {
    assert.equal(fmtPrice(0.00001234), "$0.0₄1234");
    assert.equal(fmtPrice(0.0000000123), "$0.0₇123");
    assert.equal(fmtPrice(0.00123), "$0.00123");
    assert.equal(fmtPrice(0.0123), "$0.0123");
    assert.equal(fmtPrice(12.5), "$12.50");
    assert.equal(fmtPrice(2500), "$2,500");
    assert.equal(fmtPrice(0), "$0");
    assert.equal(fmtPrice(NaN), "$0");
  });
  await t("fmtUsd / fmtPct / fmtSol", () => {
    assert.equal(fmtUsd(1_500_000), "$1.50M");
    assert.equal(fmtUsd(12_345), "$12.3k");
    assert.equal(fmtUsd(950), "$950");
    assert.equal(fmtUsd(2_100_000_000), "$2.10B");
    assert.equal(fmtUsd(NaN), "N/A");
    assert.equal(fmtPct(12.34), "+12.3%");
    assert.equal(fmtPct(-3), "-3.0%");
    assert.equal(fmtPct(undefined), "N/A");
    assert.equal(fmtSol(0.1), "0.1");
    assert.equal(fmtSol(1.23456789), "1.2346");
    assert.equal(fmtSol(2), "2");
    assert.equal(fmtSignedSol(-0.05), "-0.05");
    assert.equal(fmtSignedSol(0.05), "+0.05");
  });
  await t("age / tokens / addr / bar / dot / strip", () => {
    assert.equal(fmtAgeMinutes(5), "5m");
    assert.equal(fmtAgeMinutes(135), "2h 15m");
    assert.equal(fmtAgeMinutes(3000), "2d 2h");
    assert.equal(fmtAgeMinutes(null), "N/A");
    assert.equal(fmtTokens(1_250_000), "1.25M");
    assert.equal(shortAddr(MINT), "7GCi…W2hr");
    assert.equal(bar(50), "▰▰▰▰▰▱▱▱▱▱");
    assert.equal(dot(1), "🟢");
    assert.equal(dot(-1), "🔴");
    assert.equal(stripMarkdown("*A_B* `x`"), "AB x");
  });

  console.log("pnl");
  await t("computePositionPnl: full position at 2x", () => {
    const p = computePositionPnl(pos());
    assert.ok(Math.abs(p.valueSol - 0.2) < 1e-9);
    assert.ok(Math.abs(p.totalSol - 0.1) < 1e-9);
    assert.ok(Math.abs(p.totalPct - 100) < 1e-9);
    assert.equal(p.priceMultiple, 2);
    assert.equal(p.peakPct, 200);
  });
  await t("computePositionPnl: half sold, realized counted once", () => {
    // sold 50% at 2x => 0.1 SOL proceeds; remaining 50% still marked at 2x => 0.1 SOL
    const p = computePositionPnl(pos({ remainingPct: 50, realizedSol: 0.1 }));
    assert.ok(Math.abs(p.costBasisRemainingSol - 0.05) < 1e-9);
    assert.ok(Math.abs(p.valueSol - 0.1) < 1e-9);
    assert.ok(Math.abs(p.totalSol - 0.1) < 1e-9);
  });
  await t("computePositionPnl: guards zero entry price", () => {
    const p = computePositionPnl(pos({ entryPriceUsd: 0 }));
    assert.equal(p.valueSol, 0);
    assert.ok(Number.isFinite(p.totalPct));
  });
  await t("sellInitialPct recovers principal (rounded up)", () => {
    const r2 = sellInitialPct(pos()); // 2x: need 0.1 of 0.2 value => 50%
    assert.deepEqual(r2, { ok: true, pct: 50 });
    const r3 = sellInitialPct(pos({ lastPriceUsd: 3 })); // 0.1/0.3 = 33.3% -> 34%
    assert.deepEqual(r3, { ok: true, pct: 34 });
    assert.ok(0.3 * 0.34 >= 0.1);
  });
  await t("sellInitialPct refuses when it cannot work", () => {
    assert.deepEqual(sellInitialPct(pos({ lastPriceUsd: 0.5 })), { ok: false, reason: "underwater" });
    assert.deepEqual(sellInitialPct(pos({ realizedSol: 0.1 })), { ok: false, reason: "recovered" });
    assert.deepEqual(sellInitialPct(pos({ lastPriceUsd: 0 })), { ok: false, reason: "no_value" });
  });

  console.log("card + views");
  await t("card escapes hostile token names (no HTML injection)", () => {
    const evil = token(`<b>X_*&`, `<a href="x">N</a>`);
    const text = formatTokenCard(evil, report(), { dbHist: hist, walletSol: 1.5, heldUi: null, positions: [] });
    assert.ok(!text.includes("<b>X_"), "raw symbol leaked");
    assert.ok(text.includes("&lt;b&gt;X_*&amp;"));
    assert.ok(!text.includes(`<a href="x">N</a>`));
  });
  await t("card shows MC, subscript price, changes, socials, wallet", () => {
    const text = formatTokenCard(token(), report(), { dbHist: hist, walletSol: 1.5, heldUi: 2000, positions: [pos()] });
    assert.ok(text.includes("$0.0₄1234"));
    assert.ok(text.includes("MC <b>$1.10M</b>"));
    assert.ok(text.includes("24h 🟢+55.0%"));
    assert.ok(text.includes("𝕏"));
    assert.ok(text.includes("👛 1.5 SOL"));
    assert.ok(text.includes("📦 #12"));
  });
  await t("buy buttons only when Gatekeeper passed; otherwise a 'why' button", () => {
    const pass = buildTokenKeyboard(token(), report(), hist, settings, { live: false, positionIds: [] });
    const fail = buildTokenKeyboard(token(), report({ passed: false, failures: ["x"] }), hist, settings, { live: false, positionIds: [] });
    const data = (kb: InlineKeyboard) => kb.inline_keyboard.flat().map((b) => ("callback_data" in b ? b.callback_data : ""));
    assert.ok(data(pass).some((d) => d.startsWith("buy:")));
    assert.ok(!data(fail).some((d) => d.startsWith("buy:") || d.startsWith("buyc:") || d.startsWith("dip:")));
    assert.ok(data(fail).some((d) => d.startsWith("why:")));
  });
  await t("every callback_data fits Telegram's 64-byte limit (44-char mint)", () => {
    assertCallbackLimits(buildTokenKeyboard(token(), report(), hist, settings, { live: true, positionIds: [1, 2] }), "card");
    const open = [pos(), pos({ id: 99999, strategy: "exp-002-protocol-6h" })];
    assertCallbackLimits(positionsDashboard(open, 150).kb, "dashboard");
    assertCallbackLimits(positionCard(pos(), settings, 150).kb, "positionCard");
    assertCallbackLimits(positionCard(pos({ strategy: "exp-002-protocol-6h" }), settings, null).kb, "controlCard");
    const row = { mint: MINT, symbol: "ABC", venue: "raydium", priceUsd: 1, liquidityUsd: 1, fdvUsd: 1, volume5mUsd: 1, volume1hUsd: 1, buys5m: 1, sells5m: 1, gatekeeperPassed: true, change1hPct: 5, migratedAt: new Date() };
    assertCallbackLimits(discoveryView("trend", [row], { gkOnly: true }).kb, "trend");
    assertCallbackLimits(discoveryView("new", [row], { gkOnly: false }).kb, "new");
    assertCallbackLimits(mainMenu(123).kb, "menu");
  });
  await t("control-arm positions expose no sell buttons", () => {
    const kb = positionCard(pos({ strategy: "exp-002-protocol-6h" }), settings, null).kb;
    const data = kb.inline_keyboard.flat().map((b) => ("callback_data" in b ? b.callback_data : ""));
    assert.ok(!data.some((d) => /^(sell|sini|sellx|padd|tp|sl):/.test(d)));
    assert.ok(data.some((d) => d.startsWith("noop:")));
  });
  await t("empty states render", () => {
    assert.ok(positionsDashboard([], null).text.includes("No open positions"));
    assert.ok(historyView([], "paper").text.includes("No closed"));
    assert.ok(discoveryView("trend", [], { gkOnly: true }).text.includes("Nothing matching"));
    const b = { mode: "paper" as const, day: { trades: 0, wins: 0, pnlSol: 0 }, week: { trades: 0, wins: 0, pnlSol: 0 }, month: { trades: 0, wins: 0, pnlSol: 0 }, all: { trades: 0, wins: 0, pnlSol: 0 }, volumeSol: 0, bestSol: null, worstSol: null, avgHoldMin: null };
    assert.ok(pnlReport(b, { count: 0, deployedSol: 0, unrealizedSol: 0 }).text.includes("PnL"));
  });

  console.log("url safety + png chart + journal");
  await t("inspectMetadataUrl allows safe domains and blocks phishing/drainers", () => {
    assert.equal(inspectMetadataUrl("https://x.com/solana").safe, true);
    assert.equal(inspectMetadataUrl("https://pumpshiba.xyz/").safe, true);
    assert.equal(inspectMetadataUrl("javascript:alert(1)").safe, false);
    assert.equal(inspectMetadataUrl("grokbot://app/v1/bot-template?id=1").safe, false);
    assert.equal(inspectMetadataUrl("https://xn--pple-43d.com").safe, false);
    assert.equal(inspectMetadataUrl("http://127.0.0.1/claim").safe, false);
    assert.equal(inspectMetadataUrl("https://user:pass@evil.com").safe, false);
    assert.equal(inspectMetadataUrl("https://bit.ly/3xDrainer").safe, false);
    assert.equal(inspectMetadataUrl("https://my-airdrop-claim.xyz").safe, false);
    assert.equal(inspectMetadataUrl("https://dexscreener-verify.com").safe, false);
    assert.equal(inspectMetadataUrl("https://pump-fun-claim.com").safe, false);
  });
  await t("socialLinks neutralizes suspicious metadata links", () => {
    const phishToken = token();
    phishToken.rawPair!.info = {
      socials: [
        { type: "twitter", url: "https://x.com/legit" },
        { type: "telegram", url: "https://bit.ly/phish" },
      ],
      websites: [{ url: "https://xn--80ak6aa92e.com" }],
    };
    const rendered = socialLinks(phishToken).join(" · ");
    assert.ok(rendered.includes(`<a href="https://x.com/legit">𝕏</a>`));
    assert.ok(!rendered.includes("bit.ly/phish"));
    assert.ok(!rendered.includes("xn--80ak6aa92e"));
    assert.ok(rendered.includes("⚠️ TG (blocked: URL shortener)"));
    assert.ok(rendered.includes("⚠️ Web (blocked: punycode/IDN host)"));
    assert.equal(findHtmlError(rendered), null);
  });
  await t("renderPriceChartPng outputs valid PNG for empty, single, flat, and multi-point series", () => {
    const sig = Buffer.from([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a]);
    for (const pts of [
      [],
      [{ tsMs: 1000, priceUsd: 0.001 }],
      [{ tsMs: 1000, priceUsd: 1 }, { tsMs: 2000, priceUsd: 1 }],
      [
        { tsMs: 1000, priceUsd: 1.0 },
        { tsMs: 2000, priceUsd: 1.25 },
        { tsMs: 3000, priceUsd: 1.15 },
        { tsMs: 4000, priceUsd: 1.4 },
      ],
    ]) {
      const buf = renderPriceChartPng(pts, { entryPriceUsd: 1.0, peakPriceUsd: 1.4, stopPriceUsd: 0.9 });
      assert.ok(buf.subarray(0, 8).equals(sig), "missing PNG signature");
      assert.ok(buf.includes(Buffer.from("IHDR")));
      assert.ok(buf.includes(Buffer.from("IDAT")));
      assert.ok(buf.includes(Buffer.from("IEND")));
    }
  });
  await t("journal summarizes closed trades and renders valid Telegram HTML", () => {
    const now = Date.now();
    const trades = [
      { id: 1, symbol: "WIN<1>", mintAddress: MINT, strategy: "exp-002", entrySol: 0.1, realizedSol: 0.18, pnlSol: 0.08, pnlPct: 80, exitReason: "TRAIL_STOP", openedAt: new Date(now - 3_600_000), closedAt: new Date(now) },
      { id: 2, symbol: "LOSS&2", mintAddress: MINT, strategy: "snipe", entrySol: 0.1, realizedSol: 0.06, pnlSol: -0.04, pnlPct: -40, exitReason: "HARD_STOP", openedAt: new Date(now - 1_800_000), closedAt: new Date(now) },
    ];
    const summary = summarizeClosedTrades(trades, "paper", 7);
    assert.equal(summary.totalTrades, 2);
    assert.equal(summary.wins, 1);
    assert.ok(Math.abs(summary.netPnlSol - 0.04) < 1e-9);
    assert.ok(Math.abs((summary.profitFactor ?? 0) - 2.0) < 1e-9);
    const html = formatJournalHtml(summary, "Good risk discipline.");
    assert.equal(findHtmlError(html), null);
    assert.ok(html.includes("WIN&lt;1&gt;"));
    assert.ok(html.includes("Good risk discipline."));
  });

  console.log("dashboard auth + sleeve comparison");
  await t("verifyBearerToken and authenticateDashboardRequest fail closed", () => {
    assert.equal(verifyBearerToken("secret123", "secret123"), true);
    assert.equal(verifyBearerToken("wrong", "secret123"), false);
    assert.equal(verifyBearerToken("", ""), false);
    assert.equal(authenticateDashboardRequest("Bearer secret123", "bot", "secret123").ok, true);
    assert.equal(authenticateDashboardRequest("Bearer secret123", "bot", "").ok, false);
    assert.equal(authenticateDashboardRequest("", "bot", "secret123").ok, false);
  });
  await t("computeSleeveComparison separates snipe, standard, control, and manual", () => {
    assert.equal(classifySleeveBucket("snipe_migration"), "snipe");
    assert.equal(classifySleeveBucket("exp-002-managed-5layer"), "standard");
    assert.equal(classifySleeveBucket("exp-002-protocol-6h"), "control");
    assert.equal(classifySleeveBucket("manual_tg"), "manual");

    const now = Date.now();
    const rows = computeSleeveComparison(
      [
        { status: "closed", strategy: "snipe_migration", entrySol: 0.08, realizedSol: 0.12, remainingPct: 0, entryPriceUsd: 1, lastPriceUsd: 1.5, openedAt: new Date(now - 600_000), closedAt: new Date(now), exitReason: "PARTIAL_TP" },
        { status: "closed", strategy: "exp-002-managed-5layer", entrySol: 0.10, realizedSol: 0.08, remainingPct: 0, entryPriceUsd: 1, lastPriceUsd: 0.8, openedAt: new Date(now - 1_200_000), closedAt: new Date(now), exitReason: "HARD_STOP" },
      ],
      [
        { bucket: "snipe", fills: 2, okFills: 2, avgJupImpactPct: 1.5, avgCpImpactPct: 0.1, avgDrift5sPct: 0.4 },
      ]
    );
    const snipe = rows.find((r) => r.bucket === "snipe")!;
    const std = rows.find((r) => r.bucket === "standard")!;
    assert.equal(snipe.closedCount, 1);
    assert.equal(snipe.winRatePct, 100);
    assert.equal(snipe.netPnlSol, 0.04);
    assert.equal(snipe.avgJupImpactPct, 1.5);
    assert.equal(std.closedCount, 1);
    assert.equal(std.winRatePct, 0);
    assert.equal(std.netPnlSol, -0.02);
  });

  console.log("telegram HTML validity");
  await t("validator accepts valid and rejects each class of violation", () => {
    assert.equal(findHtmlError(`<b>a</b> <i>b</i> <code>c &amp; d &lt;e&gt;</code> <a href="https://x.y/?a=1&amp;b=2">l</a>`), null);
    assert.match(findHtmlError("1 < 2") ?? "", /unescaped/);
    assert.match(findHtmlError("a > b") ?? "", /unescaped/);
    assert.match(findHtmlError("A & B") ?? "", /unescaped &/);
    assert.match(findHtmlError("<b>open") ?? "", /unclosed/);
    assert.match(findHtmlError("<b><i>x</b></i>") ?? "", /unbalanced/);
    assert.match(findHtmlError("<div>x</div>") ?? "", /unsupported/);
    assert.equal(htmlToPlain("<b>A &amp; B &lt;c&gt;</b>"), "A & B <c>");
  });
  await t("every view renders valid Telegram HTML, even with hostile names", () => {
    const evil = token(`<b>&_*\`[x](y)`, `"><script>alert(1)</script> & co`);
    const pass = report();
    const fail = report({ passed: false, failures: [`bad <thing> & more`], warnings: [`warn <x>`] });
    const cx = { dbHist: hist, walletSol: 2, heldUi: 5, positions: [pos({ symbol: `<S&P>` })] };
    const texts: Record<string, string> = {
      cardPass: formatTokenCard(evil, pass, cx),
      cardFail: formatTokenCard(evil, fail, { ...cx, note: "⏳ <b>queued</b>" }),
      cardLive: formatTokenCard(token(), pass, { ...cx, live: true }),
      dash: positionsDashboard([pos({ symbol: `<A&B>` }), pos({ id: 2, strategy: "exp-002-protocol-6h" })], 150).text,
      posCard: positionCard(pos({ symbol: `<A&B>` }), settings, 150, "🏦 <b>x</b>").text,
      posCtl: positionCard(pos({ strategy: "exp-002-protocol-6h" }), settings, null).text,
      menu: mainMenu("123").text,
      hist: historyView([{ id: 1, symbol: "<X>", mintAddress: MINT, strategy: "s", entrySol: 0.1, realizedSol: 0.2, pnlSol: 0.1, pnlPct: 100, exitReason: "a<b", openedAt: new Date(Date.now() - 6e5), closedAt: new Date() }], "paper").text,
      disc: discoveryView("trend", [{ mint: MINT, symbol: "<T&>", venue: "x<y", priceUsd: 1, liquidityUsd: 1, fdvUsd: 1, volume5mUsd: 1, volume1hUsd: 1, buys5m: 1, sells5m: 1, gatekeeperPassed: true, change1hPct: null, migratedAt: new Date() }], { gkOnly: false }).text,
    };
    for (const [name, text] of Object.entries(texts)) {
      assert.equal(findHtmlError(text), null, `${name}: ${findHtmlError(text)}`);
    }
  });

  console.log("state (real Redis)");
  _resetStateForTests();
  await t("claimOnce is first-caller-wins and expires", async () => {
    const key = `test:${Date.now()}:${Math.random()}`;
    assert.equal(await claimOnce(key, 1), true);
    assert.equal(await claimOnce(key, 1), false);
    await new Promise((r) => setTimeout(r, 1200));
    assert.equal(await claimOnce(key, 1), true);
  });
  await t("concurrent claimOnce: exactly one winner", async () => {
    const key = `test:conc:${Date.now()}:${Math.random()}`;
    const results = await Promise.all(Array.from({ length: 10 }, () => claimOnce(key, 5)));
    assert.equal(results.filter(Boolean).length, 1);
  });
  await t("kv set/get/del", async () => {
    const k = `kv:${Date.now()}`;
    await kvSet(k, "v", 5);
    assert.equal(await kvGet(k), "v");
    assert.equal(await kvDel(k), true);
    assert.equal(await kvGet(k), null);
  });
  await t("token session round-trips with Dates revived", async () => {
    const s = { token: token("RT"), report: report() };
    await saveTokenSession(s);
    const back = await loadTokenSession(MINT);
    assert.ok(back);
    assert.ok(back!.token.pairCreatedAt instanceof Date);
    assert.ok(back!.report.checkedAt instanceof Date);
    assert.equal(back!.token.symbol, "RT");
    assert.equal(back!.report.checkedAt.getTime(), s.report.checkedAt.getTime());
  });
  await t("prompts are single-use and clearable", async () => {
    const chat = `chat-${Date.now()}`;
    await setPrompt(chat, { kind: "custom_sell", positionId: 7 });
    assert.deepEqual(await takePrompt(chat), { kind: "custom_sell", positionId: 7 });
    assert.equal(await takePrompt(chat), null);
    await setPrompt(chat, { kind: "set_buy_presets" });
    assert.equal(await clearPrompt(chat), true);
    assert.equal(await takePrompt(chat), null);
  });
  await t("rate limiter blocks floods and recovers", () => {
    const now = 1_000_000;
    for (let i = 0; i < 15; i++) assert.equal(allowUpdate("rl", 15, 10_000, now + i), true);
    assert.equal(allowUpdate("rl", 15, 10_000, now + 20), false);
    assert.equal(allowUpdate("rl", 15, 10_000, now + 20_000), true);
    assert.equal(allowUpdate("other-chat", 15, 10_000, now), true, "limits are per chat");
  });

  console.log(`\n${passed} tests passed${process.exitCode ? " (WITH FAILURES)" : ""}`);
}

main()
  .catch((err) => {
    console.error(err);
    process.exitCode = 1;
  })
  .finally(async () => {
    await closeConnections().catch(() => {});
    process.exit(process.exitCode ?? 0);
  });
