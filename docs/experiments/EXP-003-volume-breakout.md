# EXP-003: Volume and Unique-Buyer Breakout

- **Status:** Draft (not frozen)
- **Drafted:** 2026-11-11
- **Freeze date `F`:** TBD
- **Registered at commit:** TBD
- **Inherits:** [`PROTOCOL.md`](PROTOCOL.md)

## Hypothesis
Established tokens that have been quiet and then show a joint surge in 15-minute volume and unique buyers earn a higher 6h net return than matched established tokens with no surge, after costs.

**Deviation from the source idea:** the original strategy also used X (Twitter) mentions. X is deferred in `NARRATIVE_SPEC.md` because of cost and access, so this experiment uses only recorder-captured on-chain data. A social-confirmation variant needs a new experiment.

## Universe
Tokens older than 24h, on a migrated AMM pool, passing the Gatekeeper, with FDV between $250k and $10M (provisional) and liquidity at least $100k (provisional).

## Trigger (all must hold on a closed 15-minute bar)
1. **Quiet precondition:** the trailing 4h mean 15-minute volume is below the token's trailing 7-day median 15-minute volume.
2. **Volume surge:** current 15-minute volume is at least 4x the trailing 4h mean of 15-minute volume (excluding the current bar), i.e. 300% above.
3. **Buyer surge:** unique buyers in the current 15-minute bar are at least 3x the trailing 4h mean per 15-minute bar (excluding the current bar).
4. **Direction:** the bar closes above its open.

The trigger time is the close of the bar. One trade per token; a token can trigger again only after 24h, and only the first trigger is used.

## Trade
- **Entry:** per PROTOCOL (trigger + 5 s).
- **Primary exit:** time exit at **6h**.
- **Secondary (report only):** exits at 1h and 24h; a 15% trailing-stop variant with a 24h maximum hold. This variant is the strategy's originally intended exit. It is not gated because the protocol evaluates the signal, not the exit rule.

## Matched baseline
A token from the same universe with no trigger in the prior 24h, evaluated at the same timestamp, matched on: liquidity within ±20%, age bucket (24-72h, 72h-7d, over 7d), and 24h volume within ±30%. Selected from snapshots recorded at or before the trigger.

## Fixed parameters
| Parameter | Value |
| :-- | :-- |
| Bar | 15 min |
| Volume multiple | 4x trailing 4h mean |
| Unique-buyer multiple | 3x trailing 4h mean |
| Quiet reference | trailing 7-day median |
| Min age | 24h |
| FDV band | $250k - $10M (provisional) |
| Min liquidity | $100k (provisional) |
| Primary horizon | 6h |

## Risks specific to this experiment
- **Wash trading and bot volume:** volume surges are cheap to fake. Unique buyers help but are also gameable. Fake-volume cases are not filtered in v1; their effect shows up in the result.
- **Momentum vs. mean reversion:** a volume spike may mark exhaustion, not the start of a trend. The matched baseline controls for general market drift, not for this.
- **Rarity:** the age and size band is narrow, so trigger counts may be low. Fewer than 100 pairs yields Inconclusive per PROTOCOL.

## Result
- **Outcome:**
- **Numbers (pairs, mean r, mean d, CI, per-regime, 2x cost, top-5% removed, fill rate, unmatched rate):**
- **Notes and deviations:**
