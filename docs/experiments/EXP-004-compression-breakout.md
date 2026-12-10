# EXP-004: Volatility Compression & Breakout

- **Status:** Draft (not frozen)
- **Drafted:** 2026-12-08
- **Freeze date `F`:** TBD
- **Registered at commit:** TBD
- **Inherits:** [`PROTOCOL.md`](PROTOCOL.md)

## Hypothesis
Mature Gatekeeper-passing tokens that coil inside a tight 4-hour price-range and volatility squeeze while volume is quiet, and then close a 15-minute bar strictly above the 4-hour compression high with simultaneous volume and unique-buyer expansion, earn a higher 6h net return than matched quiet tokens with no compression breakout, after costs.

## Universe
Tokens older than 24h, on a migrated AMM pool (Raydium / Meteora / PumpSwap), passing the Gatekeeper, with FDV between $250k and $10M (provisional) and liquidity at least $100k (provisional).

## Trigger (all must hold on a closed 15-minute bar)
1. **Compression precondition (trailing 4h = 16 prior 15m bars):**
   - Total 4h price range `(compHigh - compLow) / compLow <= 12%`, **or**
   - When >= 32 prior bars exist, trailing 4h mean bar body `%` is `<= 0.55x` the prior 24h baseline mean bar body `%` with total 4h range `<= 20%`.
2. **Quiet volume precondition:** when >= 20 prior bars exist, trailing 4h mean 15m volume is below the trailing baseline median 15m volume.
3. **Expansion breakout:** latest closed 15m bar closes green and strictly above `compHigh`, with `volume >= 3.0x` trailing 4h mean and `unique buyers >= 2.5x` trailing 4h mean.
4. **Explicit invalidation reference:** `compLow` (compression floor) is recorded alongside `compHigh` for chart/diagnostic review.

## Trade
- **Entry:** per PROTOCOL (trigger + 5 s).
- **Primary exit:** time exit at **6h**.
- **Secondary (report only):** exits at 1h and 24h; invalidation-level stop (`close < compLow`).

## Matched baseline
A token from the same universe with no trigger in the prior 24h, evaluated at the same timestamp, matched on: liquidity within ±20%, age bucket (24-72h, 72h-7d, over 7d), and 24h volume within ±30%. Selected from snapshots recorded at or before the trigger.

## Result
- **Outcome:**
- **Numbers (pairs, mean r, mean d, CI, per-regime, 2x cost, top-5% removed, fill rate, unmatched rate):**
- **Notes and deviations:**
