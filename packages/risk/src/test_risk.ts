import assert from "node:assert/strict";
import {
  classifySleeve,
  computeUnrealizedPnlSol,
  DEFAULT_RISK_POLICY,
  evaluateEntryRisk,
  type RiskSnapshotState,
} from "./engine.js";
import { RiskEngineStore } from "./store.js";

function baseState(over: Partial<RiskSnapshotState> = {}): RiskSnapshotState {
  return {
    mode: "paper",
    workingCapitalSol: 10,
    peakEquitySol: 10,
    dayStartEquitySol: 10,
    dayStartDate: "2026-12-01",
    haltedUntil: null,
    killSwitchActive: false,
    killSwitchReason: null,
    totalSweptSol: 0,
    ...over,
  };
}

// 1. Sleeve classification
assert.equal(classifySleeve("exp-002"), "conservative");
assert.equal(classifySleeve("exp-001"), "conservative");
assert.equal(classifySleeve("snipe_migration"), "snipe");
assert.equal(classifySleeve("fast_sniper_v1"), "snipe");

// 2. Sizing clamps per sleeve (conservative: 2% of 10 SOL = 0.2 SOL; snipe: 0.5% of 10 SOL = 0.05 SOL)
{
  const res = evaluateEntryRisk({
    mint: "MintA",
    strategy: "exp-002",
    requestedSol: 0.5,
    currentEquitySol: 10,
    dailyRealizedPnlSol: 0,
    openConservativeMints: [],
    openSnipeMints: [],
    state: baseState(),
  });
  assert.equal(res.allowed, true);
  assert.equal(res.sleeve, "conservative");
  assert.equal(res.approvedSol, 0.2);

  const snipeRes = evaluateEntryRisk({
    mint: "MintB",
    strategy: "snipe_migration",
    requestedSol: 0.2,
    currentEquitySol: 10,
    dailyRealizedPnlSol: 0,
    openConservativeMints: ["MintA"],
    openSnipeMints: [],
    state: baseState(),
  });
  assert.equal(snipeRes.allowed, true);
  assert.equal(snipeRes.sleeve, "snipe");
  assert.equal(snipeRes.approvedSol, 0.05);
}

// 3. Sleeve isolation: full conservative slots do not block snipe sleeve
{
  const res = evaluateEntryRisk({
    mint: "MintSnipe",
    strategy: "snipe_v1",
    requestedSol: 0.05,
    currentEquitySol: 10,
    dailyRealizedPnlSol: 0,
    openConservativeMints: ["M1", "M2", "M3", "M4"],
    openSnipeMints: [],
    state: baseState(),
  });
  assert.equal(res.allowed, true);

  const blockedCons = evaluateEntryRisk({
    mint: "M5",
    strategy: "exp-003",
    requestedSol: 0.1,
    currentEquitySol: 10,
    dailyRealizedPnlSol: 0,
    openConservativeMints: ["M1", "M2", "M3", "M4"],
    openSnipeMints: [],
    state: baseState(),
  });
  assert.equal(blockedCons.allowed, false);

  // Snipe sleeve allows up to DEFAULT_RISK_POLICY.maxSnipePositions (10) concurrent mints
  assert.equal(DEFAULT_RISK_POLICY.maxSnipePositions, 10);
  const snipeAt9 = evaluateEntryRisk({
    mint: "Snipe10",
    strategy: "snipe_migration",
    requestedSol: 0.05,
    currentEquitySol: 10,
    dailyRealizedPnlSol: 0,
    openConservativeMints: [],
    openSnipeMints: ["S1", "S2", "S3", "S4", "S5", "S6", "S7", "S8", "S9"],
    state: baseState(),
  });
  assert.equal(snipeAt9.allowed, true);
  const snipeAt10 = evaluateEntryRisk({
    mint: "Snipe11",
    strategy: "snipe_migration",
    requestedSol: 0.05,
    currentEquitySol: 10,
    dailyRealizedPnlSol: 0,
    openConservativeMints: [],
    openSnipeMints: ["S1", "S2", "S3", "S4", "S5", "S6", "S7", "S8", "S9", "S10"],
    state: baseState(),
  });
  assert.equal(snipeAt10.allowed, false);
}

// 4. Daily 3% drawdown halt
{
  const res = evaluateEntryRisk({
    mint: "MintC",
    strategy: "exp-002",
    requestedSol: 0.1,
    currentEquitySol: 9.65, // -3.5% from 10 day-start
    dailyRealizedPnlSol: -0.35,
    openConservativeMints: [],
    openSnipeMints: [],
    state: baseState(),
  });
  assert.equal(res.allowed, false);
  assert.equal(res.triggerDailyHalt, true);
  assert.equal(res.triggerKillSwitch, false);
}

// 5. Peak 10% drawdown kill switch
{
  const res = evaluateEntryRisk({
    mint: "MintD",
    strategy: "snipe_v1",
    requestedSol: 0.05,
    currentEquitySol: 8.9, // -11% from 10 peak
    dailyRealizedPnlSol: -0.1,
    openConservativeMints: [],
    openSnipeMints: [],
    state: baseState({ dayStartEquitySol: 9.0 }),
  });
  assert.equal(res.allowed, false);
  assert.equal(res.triggerKillSwitch, true);
}

// 6. Profit sweep recommendation when equity > workingCapital * 1.25
{
  const res = evaluateEntryRisk({
    mint: "MintE",
    strategy: "exp-001",
    requestedSol: 0.1,
    currentEquitySol: 13.2,
    dailyRealizedPnlSol: 0.5,
    openConservativeMints: [],
    openSnipeMints: [],
    state: baseState({ peakEquitySol: 13.2 }),
  });
  assert.equal(res.allowed, true);
  assert.equal(res.sweepRecommendedSol, 3.2);
}

// 7. Slippage clamped strictly to RULES.md max (250 bps)
{
  const res = evaluateEntryRisk(
    {
      mint: "MintF",
      strategy: "exp-002",
      requestedSol: 0.1,
      requestedSlippageBps: 9000,
      currentEquitySol: 10,
      dailyRealizedPnlSol: 0,
      openConservativeMints: [],
      openSnipeMints: [],
      state: baseState(),
    },
    DEFAULT_RISK_POLICY
  );
  assert.equal(res.approvedSlippageBps, 250);
}

// ── RiskEngineStore: kill-switch unlock must re-baseline watermarks (in-memory fake pool) ──
function makeFakePool(initial: Record<string, unknown>) {
  const row: Record<string, unknown> = { ...initial };
  const events: Array<{ type: string; details: unknown }> = [];
  const pool = {
    async query(sql: string, params: unknown[] = []) {
      if (/INSERT INTO risk_state/.test(sql)) return { rows: [] };
      if (/SELECT \* FROM risk_state/.test(sql)) return { rows: [{ ...row }] };
      if (/INSERT INTO risk_events/.test(sql)) {
        events.push({ type: String(params[1]), details: JSON.parse(String(params[3])) });
        return { rows: [] };
      }
      if (/kill_switch_active = FALSE/.test(sql)) {
        row.kill_switch_active = false;
        row.kill_switch_reason = null;
        row.halted_until = null;
        row.peak_equity_sol = params[1];
        row.day_start_equity_sol = params[1];
        row.day_start_date = new Date().toISOString().slice(0, 10);
        return { rows: [] };
      }
      if (/kill_switch_active = TRUE/.test(sql)) {
        row.kill_switch_active = true;
        row.kill_switch_reason = params[1];
        return { rows: [] };
      }
      if (/SET peak_equity_sol/.test(sql)) {
        row.peak_equity_sol = params[1];
        return { rows: [] };
      }
      if (/SET halted_until/.test(sql)) {
        row.halted_until = params[1];
        return { rows: [] };
      }
      if (/SET day_start_equity_sol/.test(sql)) {
        row.day_start_equity_sol = params[1];
        row.day_start_date = params[2];
        return { rows: [] };
      }
      throw new Error(`unexpected SQL in fake pool: ${sql}`);
    },
  };
  return { pool, row, events };
}

const today = new Date().toISOString().slice(0, 10);
const trippedRow = {
  working_capital_sol: 10,
  peak_equity_sol: 10,
  day_start_equity_sol: 10,
  day_start_date: today,
  halted_until: null,
  kill_switch_active: true,
  kill_switch_reason: "Max portfolio drawdown breached",
  total_swept_sol: 0,
};
const entryParams = {
  mode: "paper" as const,
  mint: "MintA",
  strategy: "exp-002",
  requestedSol: 0.1,
  openPositions: [],
  totalRealizedPnlSol: -1.1, // equity 8.9 SOL = 11% below the 10 SOL peak
  dailyRealizedPnlSol: 0,
};

{
  // Sanity: with the old peak and an active switch, entries are blocked.
  const { pool } = makeFakePool(trippedRow);
  const store = new RiskEngineStore(pool as never);
  const blocked = await store.evaluateAndPersistEntry(entryParams);
  assert.equal(blocked.allowed, false);
}

{
  // Unlock re-baselines peak/day-start to current equity, so the same drawdown does not re-trip.
  const { pool, row, events } = makeFakePool(trippedRow);
  const store = new RiskEngineStore(pool as never);
  const unlocked = await store.unlockKillSwitch("paper", "reviewed, resuming", 8.9);
  assert.equal(unlocked.killSwitchActive, false);
  assert.equal(unlocked.haltedUntil, null);
  assert.equal(Number(row.peak_equity_sol), 8.9);
  assert.equal(Number(row.day_start_equity_sol), 8.9);
  assert.ok(events.some((e) => e.type === "MANUAL_UNLOCK"));

  const after = await store.evaluateAndPersistEntry(entryParams);
  assert.equal(after.triggerKillSwitch, false, "must not instantly re-trip after unlock");
  assert.equal(after.allowed, true);
  assert.equal(row.kill_switch_active, false);

  // A fresh 10% fall from the NEW peak still trips it.
  const worse = await store.evaluateAndPersistEntry({ ...entryParams, totalRealizedPnlSol: -2.1 });
  assert.equal(worse.triggerKillSwitch, true);
  assert.equal(row.kill_switch_active, true);
}

{
  // Unlock refuses an invalid equity baseline.
  const { pool } = makeFakePool(trippedRow);
  const store = new RiskEngineStore(pool as never);
  await assert.rejects(() => store.unlockKillSwitch("paper", "x", 0));
  await assert.rejects(() => store.unlockKillSwitch("paper", "x", Number.NaN));
}

// ── Unrealized PnL & Mark-to-Market drawdown checks ──
{
  const u = computeUnrealizedPnlSol([
    { entrySol: 0.2, remainingPct: 100, entryPriceUsd: 1.0, lastPriceUsd: 0.5, realizedSol: 0 },
    { entrySol: 0.2, remainingPct: 50, entryPriceUsd: 1.0, lastPriceUsd: 2.0, realizedSol: 0.2 },
  ]);
  assert.equal(u, 0.1);

  const { pool, row } = makeFakePool({
    mode: "paper",
    working_capital_sol: 10,
    peak_equity_sol: 10,
    day_start_equity_sol: 10,
    day_start_date: new Date().toISOString().slice(0, 10),
    halted_until: null,
    kill_switch_active: false,
    kill_switch_reason: null,
    total_swept_sol: 0,
  });
  const store = new RiskEngineStore(pool as never);
  const mtm = await store.checkMarkToMarketBreach({
    mode: "paper",
    totalRealizedPnlSol: 0,
    unrealizedPnlSol: -1.1, // -11% unrealized drawdown trips kill switch even without realized closes
    dailyRealizedPnlSol: 0,
  });
  assert.equal(mtm.triggerKillSwitch, true);
  assert.equal(row.kill_switch_active, true);
}

console.log("✅ All @trading-os/risk unit tests passed");
