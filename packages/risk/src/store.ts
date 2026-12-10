import type { Pool } from "pg";
import {
  classifySleeve,
  DEFAULT_RISK_POLICY,
  evaluateEntryRisk,
  type EntryRiskDecision,
  type RiskPolicyConfig,
  type RiskSnapshotState,
  type TradingMode,
  type TradingSleeve,
} from "./engine.js";

function utcDateStr(d = new Date()): string {
  return d.toISOString().slice(0, 10);
}

export class RiskEngineStore {
  constructor(
    private readonly pool: Pool,
    private readonly policy: RiskPolicyConfig = DEFAULT_RISK_POLICY
  ) {}

  async ensureState(mode: TradingMode): Promise<RiskSnapshotState> {
    const today = utcDateStr();
    await this.pool.query(
      `
      INSERT INTO risk_state (
        mode, working_capital_sol, peak_equity_sol, day_start_equity_sol, day_start_date
      )
      VALUES ($1, $2, $2, $2, $3::date)
      ON CONFLICT (mode) DO NOTHING
      `,
      [mode, this.policy.workingCapitalSol, today]
    );

    const res = await this.pool.query(`SELECT * FROM risk_state WHERE mode = $1`, [mode]);
    const row = res.rows[0];
    return {
      mode,
      workingCapitalSol: Number(row.working_capital_sol),
      peakEquitySol: Number(row.peak_equity_sol),
      dayStartEquitySol: Number(row.day_start_equity_sol),
      dayStartDate:
        row.day_start_date instanceof Date
          ? row.day_start_date.toISOString().slice(0, 10)
          : String(row.day_start_date).slice(0, 10),
      haltedUntil: row.halted_until ? new Date(row.halted_until) : null,
      killSwitchActive: Boolean(row.kill_switch_active),
      killSwitchReason: row.kill_switch_reason ?? null,
      totalSweptSol: Number(row.total_swept_sol || 0),
    };
  }

  async logEvent(
    mode: TradingMode,
    eventType: string,
    sleeve: TradingSleeve | null,
    details: Record<string, unknown>
  ): Promise<void> {
    await this.pool.query(
      `
      INSERT INTO risk_events (mode, event_type, sleeve, details)
      VALUES ($1, $2, $3, $4::jsonb)
      `,
      [mode, eventType, sleeve, JSON.stringify(details)]
    );
  }

  /**
   * Checks mark-to-market portfolio drawdown during idle/open-position ticks (not only on new entries),
   * tripping the 24h halt or emergency kill switch immediately if open losses breach limits.
   */
  async checkMarkToMarketBreach(params: {
    mode: TradingMode;
    totalRealizedPnlSol: number;
    unrealizedPnlSol: number;
    dailyRealizedPnlSol: number;
  }): Promise<{
    triggerDailyHalt: boolean;
    triggerKillSwitch: boolean;
    reason: string | null;
    currentEquitySol: number;
  }> {
    const state = await this.ensureState(params.mode);
    const currentEquitySol = Math.max(
      0.01,
      state.workingCapitalSol + params.totalRealizedPnlSol + params.unrealizedPnlSol - state.totalSweptSol
    );
    const today = utcDateStr();
    if (state.dayStartDate !== today) {
      state.dayStartDate = today;
      state.dayStartEquitySol = currentEquitySol;
      await this.pool.query(
        `UPDATE risk_state SET day_start_equity_sol = $2, day_start_date = $3::date, updated_at = NOW() WHERE mode = $1`,
        [params.mode, currentEquitySol, today]
      );
    }
    if (currentEquitySol > state.peakEquitySol) {
      state.peakEquitySol = currentEquitySol;
      await this.pool.query(
        `UPDATE risk_state SET peak_equity_sol = $2, updated_at = NOW() WHERE mode = $1`,
        [params.mode, currentEquitySol]
      );
    }

    const decision = evaluateEntryRisk(
      {
        mint: "__mtm__",
        strategy: "exp-002",
        requestedSol: 0.01,
        currentEquitySol,
        dailyRealizedPnlSol: params.dailyRealizedPnlSol + params.unrealizedPnlSol,
        openConservativeMints: [],
        openSnipeMints: [],
        state,
      },
      this.policy
    );

    if (decision.triggerKillSwitch && !state.killSwitchActive) {
      await this.pool.query(
        `UPDATE risk_state SET kill_switch_active = TRUE, kill_switch_reason = $2, updated_at = NOW() WHERE mode = $1`,
        [params.mode, decision.reason]
      );
      await this.logEvent(params.mode, "KILL_SWITCH_TRIGGERED", null, {
        source: "mark_to_market",
        reason: decision.reason,
        currentEquitySol,
        peakEquitySol: state.peakEquitySol,
      });
      return { triggerDailyHalt: false, triggerKillSwitch: true, reason: decision.reason, currentEquitySol };
    }
    if (decision.triggerDailyHalt && (!state.haltedUntil || state.haltedUntil.getTime() <= Date.now())) {
      const haltedUntil = new Date(Date.now() + 24 * 60 * 60 * 1000);
      await this.pool.query(
        `UPDATE risk_state SET halted_until = $2, updated_at = NOW() WHERE mode = $1`,
        [params.mode, haltedUntil]
      );
      await this.logEvent(params.mode, "DAILY_HALT_TRIGGERED", null, {
        source: "mark_to_market",
        reason: decision.reason,
        haltedUntil: haltedUntil.toISOString(),
      });
      return { triggerDailyHalt: true, triggerKillSwitch: false, reason: decision.reason, currentEquitySol };
    }

    return { triggerDailyHalt: false, triggerKillSwitch: false, reason: null, currentEquitySol };
  }

  /**
   * Computes current equity from working capital + net realized + unrealized PnL for this mode,
   * updates peak / day-start equity watermarks, and evaluates entry risk atomically.
   */
  async evaluateAndPersistEntry(params: {
    mode: TradingMode;
    mint: string;
    strategy: string;
    requestedSol: number;
    requestedSlippageBps?: number;
    openPositions: Array<{ mintAddress: string; strategy: string }>;
    totalRealizedPnlSol: number;
    unrealizedPnlSol?: number;
    dailyRealizedPnlSol: number;
  }): Promise<EntryRiskDecision & { state: RiskSnapshotState; currentEquitySol: number }> {
    const state = await this.ensureState(params.mode);
    const now = new Date();
    const today = utcDateStr(now);
    const unrealized = params.unrealizedPnlSol ?? 0;
    const currentEquitySol = Math.max(
      0.01,
      state.workingCapitalSol + params.totalRealizedPnlSol + unrealized - state.totalSweptSol
    );

    // Roll day-start equity at UTC midnight
    if (state.dayStartDate !== today) {
      state.dayStartDate = today;
      state.dayStartEquitySol = currentEquitySol;
      await this.pool.query(
        `
        UPDATE risk_state
        SET day_start_equity_sol = $2, day_start_date = $3::date, updated_at = NOW()
        WHERE mode = $1
        `,
        [params.mode, currentEquitySol, today]
      );
    }

    // Advance peak equity high-watermark
    if (currentEquitySol > state.peakEquitySol) {
      state.peakEquitySol = currentEquitySol;
      await this.pool.query(
        `UPDATE risk_state SET peak_equity_sol = $2, updated_at = NOW() WHERE mode = $1`,
        [params.mode, currentEquitySol]
      );
    }

    const openConservativeMints: string[] = [];
    const openSnipeMints: string[] = [];
    for (const p of params.openPositions) {
      if (classifySleeve(p.strategy) === "snipe") openSnipeMints.push(p.mintAddress);
      else openConservativeMints.push(p.mintAddress);
    }

    const decision = evaluateEntryRisk(
      {
        mint: params.mint,
        strategy: params.strategy,
        requestedSol: params.requestedSol,
        requestedSlippageBps: params.requestedSlippageBps,
        currentEquitySol,
        dailyRealizedPnlSol: params.dailyRealizedPnlSol + unrealized,
        openConservativeMints,
        openSnipeMints,
        state,
        now,
      },
      this.policy
    );

    if (decision.triggerKillSwitch) {
      state.killSwitchActive = true;
      state.killSwitchReason = decision.reason;
      await this.pool.query(
        `
        UPDATE risk_state
        SET kill_switch_active = TRUE, kill_switch_reason = $2, updated_at = NOW()
        WHERE mode = $1
        `,
        [params.mode, decision.reason]
      );
      await this.logEvent(params.mode, "KILL_SWITCH_TRIGGERED", decision.sleeve, {
        reason: decision.reason,
        currentEquitySol,
        peakEquitySol: state.peakEquitySol,
      });
    } else if (decision.triggerDailyHalt) {
      const haltedUntil = new Date(now.getTime() + 24 * 60 * 60 * 1000);
      state.haltedUntil = haltedUntil;
      await this.pool.query(
        `UPDATE risk_state SET halted_until = $2, updated_at = NOW() WHERE mode = $1`,
        [params.mode, haltedUntil]
      );
      await this.logEvent(params.mode, "DAILY_HALT_TRIGGERED", decision.sleeve, {
        reason: decision.reason,
        haltedUntil: haltedUntil.toISOString(),
        dailyRealizedPnlSol: params.dailyRealizedPnlSol,
      });
    } else if (!decision.allowed) {
      await this.logEvent(params.mode, "ENTRY_REJECTED", decision.sleeve, {
        mint: params.mint,
        strategy: params.strategy,
        requestedSol: params.requestedSol,
        reason: decision.reason,
      });
    }

    return { ...decision, state, currentEquitySol };
  }

  /**
   * Clears the kill switch / halt. `currentEquitySol` re-baselines the peak and day-start
   * watermarks; without it the same peak-to-trough drawdown would re-trip the switch on the next entry.
   */
  async unlockKillSwitch(
    mode: TradingMode,
    operatorNote: string,
    currentEquitySol: number
  ): Promise<RiskSnapshotState> {
    if (!Number.isFinite(currentEquitySol) || currentEquitySol <= 0) {
      throw new Error("currentEquitySol must be > 0 to re-baseline the drawdown watermarks");
    }
    await this.ensureState(mode);
    await this.pool.query(
      `
      UPDATE risk_state
      SET kill_switch_active = FALSE, kill_switch_reason = NULL, halted_until = NULL,
          peak_equity_sol = $2, day_start_equity_sol = $2, day_start_date = CURRENT_DATE,
          updated_at = NOW()
      WHERE mode = $1
      `,
      [mode, currentEquitySol]
    );
    await this.logEvent(mode, "MANUAL_UNLOCK", null, { operatorNote, rebaselinedEquitySol: currentEquitySol });
    return this.ensureState(mode);
  }

  async recordProfitSweep(mode: TradingMode, amountSol: number, destinationLabel = "cold_storage"): Promise<RiskSnapshotState> {
    await this.ensureState(mode);
    if (!Number.isFinite(amountSol) || amountSol <= 0) {
      throw new Error("Sweep amount must be > 0");
    }
    await this.pool.query(
      `UPDATE risk_state SET total_swept_sol = total_swept_sol + $2, updated_at = NOW() WHERE mode = $1`,
      [mode, amountSol]
    );
    await this.logEvent(mode, "PROFIT_SWEPT", null, { amountSol, destinationLabel });
    return this.ensureState(mode);
  }
}
