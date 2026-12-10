/**
 * Operator CLI for the deterministic risk engine.
 *
 *   npm run risk -- status
 *   npm run risk -- unlock "reviewed drawdown, resuming"
 *   npm run risk -- sweep 0.75 [destination_label]
 *
 * `unlock` re-baselines peak / day-start equity to current equity so the same drawdown
 * does not immediately re-trip the kill switch.
 */
import { computeUnrealizedPnlSol, RiskEngineStore } from "@trading-os/risk";
import { config } from "./config.js";
import { closeConnections, dbPool, getOpenPositions, getPnlBreakdown } from "./db.js";

async function main(): Promise<void> {
  const [cmd, ...args] = process.argv.slice(2);
  const mode = config.executionMode;
  const store = new RiskEngineStore(dbPool);
  const [state, pnl, openPositions] = await Promise.all([
    store.ensureState(mode),
    getPnlBreakdown(mode),
    getOpenPositions(),
  ]);
  const unrealized = computeUnrealizedPnlSol(openPositions.filter((p) => p.mode === mode));
  const equity = Math.max(0.01, state.workingCapitalSol + pnl.all.pnlSol + unrealized - state.totalSweptSol);

  switch (cmd) {
    case "status": {
      console.log(
        JSON.stringify(
          {
            mode,
            equitySol: Number(equity.toFixed(4)),
            peakEquitySol: state.peakEquitySol,
            dayStartEquitySol: state.dayStartEquitySol,
            haltedUntil: state.haltedUntil,
            killSwitchActive: state.killSwitchActive,
            killSwitchReason: state.killSwitchReason,
            totalSweptSol: state.totalSweptSol,
          },
          null,
          2
        )
      );
      break;
    }
    case "unlock": {
      const note = args.join(" ").trim();
      if (!note) throw new Error('unlock requires an operator note: npm run risk -- unlock "<note>"');
      const next = await store.unlockKillSwitch(mode, note, equity);
      console.log(
        `Unlocked (${mode}); watermarks re-baselined to ${equity.toFixed(4)} SOL (peak=${next.peakEquitySol}).`
      );
      break;
    }
    case "sweep": {
      const amount = Number(args[0]);
      const next = await store.recordProfitSweep(mode, amount, args[1] || "cold_storage");
      console.log(`Recorded sweep of ${amount} SOL (${mode}); total swept ${next.totalSweptSol} SOL.`);
      break;
    }
    default:
      throw new Error("usage: risk <status | unlock <note> | sweep <sol> [label]>");
  }
}

main()
  .catch((err) => {
    console.error("[risk-cli]", (err as Error).message);
    process.exitCode = 1;
  })
  .finally(() => closeConnections());
