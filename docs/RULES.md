# Trading OS: Operating Rules & Research Gates

**Version:** 1.0.0  
**Status:** Active  
**Scope:** Universal (applies to all packages, strategies, and contributors)

---

## 1. Core Operating Principles

1. **Separation of Concerns:** 
   - Signal generation (e.g. narrative detection), risk management, and order execution are strictly decoupled packages.
   - Signals never execute trades directly; they emit candidate watchlists to rule-based strategy classes.
2. **Deterministic Execution & Risk:**
   - LLMs, embeddings, and heuristic models are restricted to feature extraction, narrative clustering, and post-trade analytical journaling.
   - **No LLM or untrusted external text may ever touch trade execution, sizing, risk limits, or transaction signing.**
3. **Security Invariants:**
   - Live trading runs only via dedicated burner wallets.
   - Private keys reside only in runtime environment variables on the VPS; keys are never checked into git, logged, or exposed to AI prompts.
   - Profits above working balance thresholds must be swept to cold storage automatically or on a weekly schedule.
4. **The Route 3 Principle (Anti-Delusion):**
   - If a strategy or signal fails its pre-registered gate, we do not curve-fit until it works. We fail it cleanly and pivot that component to **Route 3** (reusable open-source tooling, data pipelines, and research portfolio artifacts).

---

## 2. Hard Risk Limits (Non-Negotiable)

The Risk Engine (`packages/risk/`) enforces these rules deterministically. They cannot be bypassed by any strategy, signal, or configuration flag.

> The numeric values below are **provisional starting points**, not measured results. Changing one requires a dated entry in `docs/experiments/`; loosening a limit is never done mid-drawdown.

| Parameter | Limit | Enforcement Action |
| :--- | :--- | :--- |
| **Max Capital per Trade** | 1.0% of portfolio value | Hard cap on order quote amount |
| **Max Concurrent Positions** | 4 open tokens | New signals queued or dropped |
| **Daily Drawdown Limit** | 3.0% of day-start equity | Immediate trading halt for 24h; alert triggered |
| **Max Portfolio Drawdown** | 10.0% from peak equity | Emergency kill switch triggered; manual unlock required |
| **Max Slippage Allowed** | 2.5% | Trade aborted if quote impact exceeds threshold |
| **LP Quality Minimum** | 100% burned or locked $\ge$ 30d | Gatekeeper rejection before strategy ingestion |
| **Top 10 Concentration** | $\le 30\%$ non-DEX supply | Gatekeeper rejection |

---

## 3. Research & Experimentation Protocol

To prevent retrospective bias, survivorship bias, and curve-fitting:

1. **Pre-Registration:** Before running a backtest or deploying a variant, an entry must be created in `docs/experiments/` recording:
   - Date and commit hash.
   - Explicit hypothesis.
   - In-sample (train) vs. out-of-sample (test) date ranges.
   - Fixed parameters and variable parameters.
2. **Point-in-Time Data Guarantee:**
   - All research data must be timestamped as recorded live. 
   - The data recorder must archive tokens that died or got rugged (zero-survivorship bias).
3. **Realistic Friction Cost Model:**
   - Every backtest must simulate:
     - Solana priority fee / Jito tip (provisional: 0.003–0.005 SOL per swap).
     - DEX swap fees (Raydium / Meteora / PumpSwap fees).
     - Dynamic slippage based on pool depth and trade size.
     - Execution failure rate (provisional: 15% random failure penalty during high-volatility periods).
   - Provisional values are replaced by rates measured from recorded data and paper fills (Stage 4) as soon as they exist. Until then, backtests must also be run at 2x the friction values, and a result that only passes at 1x does not pass.

---

## 4. Staged Progression & Milestones

Each stage has an explicit verification gate. The next stage cannot start until the gate has passed.

```
Stage 0: Foundation ────────► Tests pass in CI; secret scanner passes
Stage 1: Data & Gatekeeper ─► Ingest runs unattended for 14+ days; captures dead tokens
Stage 1b: Narrative Recorder ► Collectors run 14+ days with raw payloads stored, gaps
                               logged, schema frozen (see NARRATIVE_SPEC.md); no signals used
Stage 2: Backtester ────────► Accurately reproduces baseline toy results & fees
Stage 3: Strategy Research ─► Hard Gate: Net positive after costs in 2+ market regimes
Stage 4: Paper Trading ─────► 14+ days live paper fills match modeled fills within 5%
Stage 5: Micro-Live ────────► Real burner wallet fills match paper; zero limit breaches
Stage 6: Scaling & AI ──────► LLM regime router beats rule-only baseline out-of-sample
Stage 7: Productize ────────► Packaging and open-sourcing (Route 3)
```

---

## 5. Pre-Registered Gate N-1: Narrative Signal Alpha

This gate governs the inclusion of `packages/narrative/` into active trading strategy watchlists.

### Hypothesis
Solana tokens that the narrative engine links (`is_canonical = TRUE`, first accepted version) to an emerging, multi-source narrative earn a higher **24h net return** than age-, liquidity- and volume-matched control tokens with no narrative link, after full transaction and slippage costs.

The universe is the target regime in `NARRATIVE_SPEC.md` (migrated AMM pools passing the Gatekeeper; provisional liquidity $\ge$ $100k, FDV $500k–$10M). Bonding-curve tokens are out of scope.

### Primary Test (fixed before any data is evaluated)
- **Primary horizon:** 24h only. 4h and 72h are reported as secondary results and **do not count toward pass/fail**, which avoids picking the best of three horizons.
- **Entry / exit (identical for A and B):** enter at the first watchlist emission time plus the modeled latency; fixed position size; exit at $T + 24\text{h}$. No discretionary stops, so strategy rules cannot confound the signal. Costs per `Section 3`.
- **Statistic:** per-pair net return difference $d_i = r_{A,i} - r_{B,i}$.

### Confounding Controls & Matched Counterfactual Pairs
To isolate narrative alpha from generic meme market beta:
1. Every candidate token $A$ linked at time $T_{\text{link}}$ is paired with a control token $B$, selected using only data recorded at or before $T_{\text{link}}$ (see `NARRATIVE_SPEC.md` Section 7), satisfying:
   - Same venue (Raydium, Meteora or PumpSwap).
   - Liquidity within $\pm 20\%$ of Token $A$.
   - Pool age within $\pm 25\%$ of Token $A$.
   - 1-hour volume within $\pm 30\%$ of Token $A$.
   - No narrative link in the prior 7 days and no mention of its mint or ticker in recorded social data in the prior 24h.
2. Candidates with no acceptable control are logged as unmatched and excluded. The unmatched rate is reported.
3. Controls that receive a narrative link during the evaluation window are flagged. Results are reported with and without them.
4. Control pairs are stored in `gate_control_pairs` and are never visible to strategies or execution.

### Gate Evaluation Criteria
All of the following must hold on an **out-of-sample** period (recorded after the thresholds above were frozen and logged in `docs/experiments/`):
- **Sample size:** at least **100 matched pairs** spanning at least **two distinct market regimes** (e.g., SOL macro uptrend vs. sideways) and at least 30 days. Fewer pairs gives **Inconclusive**: keep recording, do not declare a pass.
- **Effect size:** mean $d \ge 300\text{ bps}$ net of costs.
- **Significance:** the lower bound of a 95% bootstrap confidence interval for mean $d$ is $> 0$.
- **Consistency:** mean $d > 0$ in each regime separately.
- **Cost robustness:** the same result holds with friction costs doubled.

**Pass (Go):** all criteria met. The narrative engine may feed strategy watchlists.  
**Inconclusive:** sample size not met. Continue recording; no live use.  
**Fail (No-Go):** sample size met but any other criterion fails. The narrative engine is retired from the live strategy pipeline and kept as a visualization / market-intelligence module (Route 3). Thresholds are not retuned to rescue a failed gate; a new hypothesis needs a new pre-registered entry.
