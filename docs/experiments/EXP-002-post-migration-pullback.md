# EXP-002: Post-Migration Pullback

- **Status:** Draft (not frozen)
- **Drafted:** 2026-11-11
- **Freeze date `F`:** TBD
- **Registered at commit:** TBD
- **Inherits:** [`PROTOCOL.md`](PROTOCOL.md)

## Hypothesis
Tokens that migrate from a Pump.fun bonding curve to an AMM pool, draw down 40-70% from their post-migration peak, and then show stabilising volume and momentum recovery, earn a higher 6h net return than matched same-age tokens from the same migration cohort that do not show that pattern.

## Universe
Tokens with a recorded Pump.fun-to-AMM migration event (Raydium / PumpSwap), passing the Gatekeeper at trigger time, with liquidity at least $12k (calibrated from Stage 1 live migration data; Pump.fun curves typically migrate with ~$12k–$15k initial pool liquidity). Setup must occur within 6h of migration. One trade per token.

## Setup and trigger (all must hold on a closed 5-minute bar)
1. **Peak:** the highest 1-minute close since migration.
2. **Drawdown:** current close is between 40% and 70% below that peak.
3. **Volume stabilising:** volume of the last 5-minute bar is at most 50% of the maximum 5-minute volume since migration.
4. **Momentum recovery:** RSI(14) on 5-minute closes crosses from at or below 35 to above 35 on this bar.
5. **Gatekeeper:** passes at that time, including LP burned or locked.

The trigger time is the close of the bar satisfying all five.

## Trade
- **Entry:** per PROTOCOL (trigger + 5 s).
- **Primary exit:** time exit at **6h**.
- **Secondary (report only):** exits at 1h and 24h; a -15% stop variant.

## Matched baseline
A token from the same migration cohort (migrated within ±2h of the signal token) that has **not** met conditions 2-4 at the trigger timestamp, matched on: same venue, liquidity within ±20%, time since migration within ±25%. Selected from snapshots recorded at or before the trigger.

## Fixed parameters
| Parameter | Value |
| :-- | :-- |
| Drawdown range | 40% to 70% |
| Volume ratio | at most 0.5 of max 5-min volume |
| RSI | period 14, cross above 35, 5-min bars |
| Setup window | within 6h of migration |
| Primary horizon | 6h |
| Min liquidity | $12k (calibrated from migration cohort) |

## Risks specific to this experiment
- **Parameter-count temptation:** the thresholds above come from folklore, not measurement. They are frozen as-is; if they fail, other thresholds need a new experiment, not an edit.
- **Cohort size:** migration volume varies by market. Fewer than 100 pairs yields Inconclusive per PROTOCOL.
- **Overlap with the narrative engine:** tokens may qualify for both. This experiment ignores narrative links, which are evaluated separately under Gate N-1.

## Result
- **Outcome:**
- **Numbers (pairs, mean r, mean d, CI, per-regime, 2x cost, top-5% removed, fill rate, unmatched rate):**
- **Notes and deviations:**
