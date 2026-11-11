# Experiment Protocol (shared by EXP-001 to EXP-003)

Applies on top of [`../RULES.md`](../RULES.md) Sections 3 and 4. Each experiment file states only what is specific to it; everything below is inherited. Values marked **(provisional)** are placeholders to be replaced by measured values before the experiment is frozen.

## 1. Lifecycle

1. **Draft:** the file may be edited freely.
2. **Registered (frozen):** the file is committed with `Status: Registered`, its commit hash is written into the *next* commit's Result section, and the freeze date `F` is recorded. After this, parameters, universe, baseline and pass criteria **cannot change**. Only the Result section and dated Amendments (clarifications that do not alter criteria) may be added.
3. **Run:** the experiment is evaluated once on out-of-sample data (recorded strictly after `F`).
4. **Closed:** Pass, Fail, Inconclusive or Untestable. A failed experiment is never edited to pass; a new hypothesis gets a new ID and a new registration.

## 2. Data rules

- **Source:** all pass/fail evidence comes from the live recorder (Stage 1 / 1b), timestamped at capture, including dead and rugged tokens.
- **Backfill:** historical data (GeckoTerminal, Dune) may be used only to debug the pipeline. It never counts toward pass/fail, because it is not point-in-time and omits dead tokens.
- **No tuning:** every parameter is fixed in the experiment file. In-sample data (recorded before `F`) is for checking that the pipeline works, not for choosing parameters. The only in-sample selection allowed is one explicitly specified in the experiment (e.g. EXP-001's wallet list).
- **Gaps:** windows overlapping a `collector_gaps` entry of severity `critical` are excluded, and the excluded fraction is reported.

## 3. Trade model (identical across experiments)

- **Observation:** one trade per token per experiment, fixed notional (1 unit), independent of the Risk Engine's sizing.
- **Entry latency (provisional):** 5 s after the trigger. Entry price is the first price recorded at or after that time.
- **Fill failure (provisional):** 15% of entries fail at random; failed entries are counted as unfilled, reported as a fill rate, and excluded from return statistics.
- **Costs:** per `RULES.md` Section 3 (priority fee/tip, DEX fee, depth-based slippage).
- **Primary exit:** time exit (horizon stated per experiment). No stops, so that the signal is evaluated rather than an exit rule. Stop and trailing-stop variants are secondary, reported, and do not count toward pass/fail. If only a variant works, that is a new experiment.
- **Return:** net return per trade `r` after all costs.

## 4. Baseline

Every experiment defines a matched baseline. For each signal trade `A`, one baseline trade `B` is entered at the same timestamp with the same exit rule, on a token that did **not** trigger the signal, matched as specified in the experiment. Unmatched signal trades are excluded and the unmatched rate is reported. Baselines are selected using only data recorded at or before the entry timestamp.

Per-pair difference: `d_i = r_A,i - r_B,i`.

## 5. Market regimes (provisional)

Each trade is assigned the regime in force at entry, from SOL's trailing 30-day return: **uptrend** (> +10%), **downtrend** (< -10%), **sideways** (otherwise). A regime counts toward the criteria only if it has at least 30 trades.

## 6. Statistics

- **Bootstrap:** 10,000 resamples, **block-resampled by calendar day** because same-day trades are correlated.
- **Confidence level:** 98.3% (a Bonferroni correction for three experiments, alpha = 0.05 / 3). Adding more experiments requires recomputing this level and is logged as an Amendment.
- **Secondary results** (other horizons, stop variants, per-regime detail) are reported in full but never used to decide pass/fail.

## 7. Pass criteria (all must hold)

| # | Criterion |
| :-- | :-- |
| 1 | **Sample:** at least 100 matched pairs, spanning at least two counted regimes |
| 2 | **Absolute edge:** mean net return `r` of signal trades is greater than 0 |
| 3 | **Relative edge:** mean `d` is at least 300 bps (provisional) |
| 4 | **Significance:** lower bound of the 98.3% block-bootstrap interval for mean `d` is greater than 0 |
| 5 | **Consistency:** mean `d` is greater than 0 in each counted regime |
| 6 | **Cost robustness:** criteria 2-4 still hold with friction costs doubled |
| 7 | **Not outlier-driven:** criteria 2-3 still hold after removing the top 5% of trades by `r` |

## 8. Outcomes

- **Pass:** all criteria hold. The strategy may proceed to Stage 4 (paper trading).
- **Fail:** criterion 1 is met but any other fails. The strategy is retired; its tooling is kept for Route 3.
- **Inconclusive:** fewer than 100 pairs after 90 days out of sample. Continue recording, up to 180 days.
- **Untestable:** still fewer than 100 pairs after 180 days. The rule is too rare to validate and is not used live.

## 9. Stage 3 gate

Stage 3 passes if **at least one** experiment passes. If none passes, `RULES.md` Section 4 applies: pivot to Route 3 only.
