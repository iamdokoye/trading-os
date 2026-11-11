# EXP-001: Smart Money Confluence

- **Status:** Draft (not frozen)
- **Drafted:** 2026-11-11
- **Freeze date `F`:** TBD
- **Registered at commit:** TBD
- **Inherits:** [`PROTOCOL.md`](PROTOCOL.md)

## Hypothesis
Tokens that are bought by at least 3 distinct wallets from a frozen "smart money" list within 10 minutes earn a higher 6h net return than matched tokens with no such confluence, after costs.

## Universe
Tokens on a migrated AMM pool (Raydium / Meteora / PumpSwap) that pass the Gatekeeper at trigger time, with pool age at least 15 minutes. Liquidity at least $50k (provisional). Bonding-curve tokens are out of scope.

## Wallet list construction (the only in-sample selection)
Built once from in-sample data (recorded before `F`) with a fixed rule, then committed as `docs/experiments/EXP-001-wallets.txt` with its SHA-256 recorded in the Result section. The list is **not updated** during the out-of-sample period.

1. Candidates: wallets with at least 30 recorded buys of Gatekeeper-passing tokens in-sample.
2. Exclude **uncopyable** wallets: more than 50% of their buys occur within 60 s of pool creation, or they share a funding source with the token's deployer.
3. Rank by in-sample mean 6h net return of their buys (using the PROTOCOL trade model, with each wallet's own buy time plus 5 s latency).
4. Take the top 30. If fewer than 20 qualify, the experiment is **Untestable** at registration and is not run.

The list is chosen on in-sample returns, so evaluation is out-of-sample only; in-sample results from this list are never reported as evidence.

## Trigger
At least 3 distinct wallets from the list buy the same mint within a rolling 10-minute window. The trigger time is the confirmation time of the third distinct buy.

## Trade
- **Entry:** per PROTOCOL (trigger + 5 s).
- **Primary exit:** time exit at **6h**.
- **Secondary (report only):** exits at 1h and 24h; a -15% stop variant.

## Matched baseline
For each signal token, a token with no list-wallet buy in the prior 24h, matched at the trigger timestamp on: same venue, liquidity within ±20%, pool age within ±25%, 1h volume within ±30%. Selected from snapshots recorded at or before the trigger.

## Fixed parameters
| Parameter | Value |
| :-- | :-- |
| List size | 30 wallets |
| Min distinct wallets | 3 |
| Window | 10 min |
| Primary horizon | 6h |
| Min liquidity | $50k (provisional) |

## Risks specific to this experiment
- **Alpha decay and adverse selection:** followed wallets may be selling into copiers. The frozen list ages, so a Fail may reflect list staleness, not the idea. Staleness is itself reported as a secondary result (performance by weeks since `F`).
- **Rarity:** 3-wallet confluence in a 30-wallet list may fire rarely. If it yields fewer than 100 pairs the outcome is Inconclusive/Untestable per PROTOCOL.

## Result
- **Outcome:**
- **Numbers (pairs, mean r, mean d, CI, per-regime, 2x cost, top-5% removed, fill rate, unmatched rate):**
- **Wallet list SHA-256:**
- **Notes and deviations:**
