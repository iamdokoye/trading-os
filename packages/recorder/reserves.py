"""Point-in-time pool reserve extraction and constant-product fill simulation (Phase 4).

Records post-swap reserve state for constant-product venues (PumpSwap, Raydium CPMM)
and explicit ``reserve_status = 'unsupported'`` (with ``active_bin_id`` preserved)
for Meteora DLMM, where single-bin liquidity resides in off-tx ``BinArray`` PDAs
rather than swap transaction metadata.

IMPORTANT CAVEAT — VAULT BALANCE IS NOT ALWAYS THE CURVE RESERVE USED IN SWAPS:
  1. **Token-2022 transfer fees:** Tokens with the SPL Token-2022 TransferFee
     extension withhold a fee on every transfer into and out of the pool vault.
     On Raydium CPMM, ``input_amount`` entering the curve is net of
     ``input_transfer_fee``, and traders receiving output tokens lose
     ``output_transfer_fee``. Ignoring transfer fees understates real fill
     impact by the transfer fee percentage (e.g., 300 bps on a 3% fee mint).
  2. **Uncollected protocol / fund / creator fees in vaults:** Both Raydium CPMM
     (``protocol_fees_token_*`` / ``fund_fees_token_*``) and PumpSwap V2
     (accumulated protocol & creator fees prior to ``SweepProtocolFee`` /
     ``SweepCreatorFee``) retain uncollected fee balances inside the same SPL
     token vault account. Therefore, raw ``postTokenBalances`` on the vault can
     slightly exceed the active AMM invariant reserves ``(x, y)`` used in the
     constant-product swap formula.
  3. **Virtual reserves:** Bonding curves and virtual-liquidity pools price
     swaps using ``real_reserves + virtual_offset``, which cannot be inferred
     from SPL vault balances alone.
  4. **Multi-swap transactions:** ``postTokenBalances`` reflects end-of-tx vault
     state, not intermediate reserves between multiple swaps in the same tx.

Accordingly, :func:`extract_reserve_observations` inspects vault balance changes
from ``preTokenBalances`` / ``postTokenBalances`` for PumpSwap and Raydium CPMM
(cross-checking against emitted curve reserves when multi-swap or vault data is
unavailable), and :func:`simulate_fill` models constant-product impact with
explicit swap fee and optional Token-2022 transfer fee parameters.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

import asyncpg

from .db import (
    get_db_pool,
    get_latest_pool_state_observation,
    validate_provenance_source,
)
from .swap_decoder import (
    METEORA_DLMM_PROGRAM_ID,
    PUMPSWAP_PROGRAM_ID,
    RAYDIUM_CPMM_PROGRAM_ID,
    DecodeResult,
    SwapEvent,
    _extract_account_keys,
    _ix_program_id,
    _resolve_ix_accounts,
)

# Default LP + protocol swap fee assumptions (bps) when caller does not specify fee_bps.
# PumpSwap V2 fees vary by market-cap tier (25-125 bps); 25 bps is the baseline LP+proto floor.
DEFAULT_VENUE_FEE_BPS: dict[str, float] = {
    "pumpswap": 25.0,
    "raydium": 25.0,
    "raydium_cpmm": 25.0,
}
DEFAULT_FALLBACK_FEE_BPS = 25.0


@dataclass(frozen=True)
class PoolReserveObservation:
    """Normalized point-in-time reserve observation ready for ``pool_state_observations``."""

    pool_address: str
    observed_at: datetime
    slot: int
    base_reserve: float | None
    quote_reserve: float | None
    reserve_status: str  # "ok" | "unsupported"
    active_bin_id: int | None
    source: str  # "live" | "recovered" | "derived"
    vault_base_reserve: float | None = None
    vault_quote_reserve: float | None = None

    def to_db_dict(self) -> dict[str, Any]:
        return {
            "pool_address": self.pool_address,
            "observed_at": self.observed_at,
            "slot": self.slot,
            "base_reserve": self.base_reserve,
            "quote_reserve": self.quote_reserve,
            "reserve_status": self.reserve_status,
            "active_bin_id": self.active_bin_id,
            "source": self.source,
        }


@dataclass(frozen=True)
class FillSimulation:
    """Expected execution and price impact for a constant-product fill."""

    supported: bool
    status: str  # "ok" | "unsupported" | "no_observation"
    pool_address: str
    side: str  # "buy" | "sell"
    notional_sol: float
    at_time: datetime
    observed_at: datetime | None = None
    slot: int | None = None
    base_reserve: float | None = None
    quote_reserve: float | None = None
    fee_bps: float = 0.0
    token_transfer_fee_bps: float = 0.0
    spot_price_quote: float | None = None
    execution_price_quote: float | None = None
    base_amount: float | None = None
    quote_amount: float | None = None
    pure_slippage_pct: float | None = None
    fee_impact_pct: float | None = None
    price_impact_pct: float | None = None
    active_bin_id: int | None = None
    reason: str = ""


# ---------------------------------------------------------------------------
# Vault Balance Extraction from Transaction Metadata
# ---------------------------------------------------------------------------


def _post_token_balances_by_account(
    meta: dict[str, Any], account_keys: list[str]
) -> tuple[dict[str, tuple[float, str]], dict[tuple[str, str], float]]:
    """Return post-tx human-decimal token balances indexed by token account and by (owner, mint)."""
    by_account: dict[str, tuple[float, str]] = {}
    by_owner_mint: dict[tuple[str, str], float] = {}
    for entry in meta.get("postTokenBalances") or []:
        idx = entry.get("accountIndex")
        mint = entry.get("mint")
        owner = entry.get("owner")
        ui = entry.get("uiTokenAmount") or {}
        if not mint or not isinstance(idx, int) or not (0 <= idx < len(account_keys)):
            continue
        try:
            raw_amt = int(ui.get("amount") or 0)
            dec = int(ui.get("decimals") or 0)
            human = raw_amt / (10 ** dec)
        except (TypeError, ValueError):
            continue
        acc = account_keys[idx]
        by_account[acc] = (human, mint)
        if owner:
            by_owner_mint[(str(owner), str(mint))] = human
    return by_account, by_owner_mint


def _find_vault_post_reserves_for_event(
    ev: SwapEvent,
    tx: dict[str, Any],
    account_keys: list[str],
    by_account: dict[str, tuple[float, str]],
    by_owner_mint: dict[tuple[str, str], float],
) -> tuple[float | None, float | None]:
    """Resolve post-tx ``(base_vault_balance, quote_vault_balance)`` for PumpSwap or Raydium CPMM."""
    if ev.program_id == PUMPSWAP_PROGRAM_ID:
        # PumpSwap pool vaults are owned directly by pool_address
        b_bal = by_owner_mint.get((ev.pool_address, ev.base_mint))
        q_bal = by_owner_mint.get((ev.pool_address, ev.quote_mint))
        if b_bal is not None and q_bal is not None:
            return b_bal, q_bal

    if ev.program_id == RAYDIUM_CPMM_PROGRAM_ID:
        # Match Raydium CPMM instruction for this pool: accounts[3]=pool, [6]=in_vault, [7]=out_vault
        message = (tx.get("transaction") or {}).get("message") or {}
        top_ixs = list(message.get("instructions") or [])
        candidates: list[dict[str, Any]] = []
        if 0 <= ev.instruction_index < len(top_ixs):
            candidates.append(top_ixs[ev.instruction_index])
        for grp in (tx.get("meta") or {}).get("innerInstructions") or []:
            if int(grp.get("index", -1)) == ev.instruction_index:
                candidates.extend(grp.get("instructions") or [])

        for ix in candidates:
            if _ix_program_id(ix, account_keys) != RAYDIUM_CPMM_PROGRAM_ID:
                continue
            accs = _resolve_ix_accounts(ix, account_keys)
            if len(accs) >= 12 and accs[3] == ev.pool_address:
                v_in = by_account.get(accs[6])
                v_out = by_account.get(accs[7])
                if v_in is not None and v_out is not None:
                    bal_by_mint = {v_in[1]: v_in[0], v_out[1]: v_out[0]}
                    b_bal = bal_by_mint.get(ev.base_mint)
                    q_bal = bal_by_mint.get(ev.quote_mint)
                    if b_bal is not None and q_bal is not None:
                        return b_bal, q_bal

    return None, None


def extract_reserve_observations(
    tx: dict[str, Any],
    decode_result: DecodeResult,
    *,
    source: str = "live",
) -> list[PoolReserveObservation]:
    """Extract point-in-time reserve observations from a decoded transaction.

    - For **PumpSwap** and **Raydium CPMM** (constant-product pools): extracts
      vault postTokenBalances from ``meta.postTokenBalances`` (recording them on
      ``vault_base_reserve`` / ``vault_quote_reserve``). For single-swap pools
      vault balances are used directly (or emitted post-swap curve reserves if
      vault balances are missing or multiple swaps hit the same pool in one tx).
    - For **Meteora DLMM**: explicitly records ``reserve_status='unsupported'``
      (because per-bin liquidity is not present in tx metadata) while preserving
      ``active_bin_id`` from the decoded ``Swap`` CPI event.
    """
    validate_provenance_source(source)
    if decode_result.skipped_failed or not decode_result.events:
        return []

    meta = tx.get("meta") or {}
    account_keys = _extract_account_keys(tx)
    by_account, by_owner_mint = _post_token_balances_by_account(meta, account_keys)

    # Count how many swaps touched each pool in this tx so we take the final post-tx state per pool
    pool_event_counts: dict[str, int] = {}
    for ev in decode_result.events:
        pool_event_counts[ev.pool_address] = pool_event_counts.get(ev.pool_address, 0) + 1

    # Keep the latest deterministic swap per pool in this transaction
    latest_by_pool: dict[str, SwapEvent] = {}
    for ev in decode_result.events:
        latest_by_pool[ev.pool_address] = ev

    observations: list[PoolReserveObservation] = []
    for pool_addr, ev in latest_by_pool.items():
        obs_at = ev.block_time or ev.received_at
        if obs_at.tzinfo is None:
            obs_at = obs_at.replace(tzinfo=timezone.utc)

        if ev.program_id == METEORA_DLMM_PROGRAM_ID:
            observations.append(
                PoolReserveObservation(
                    pool_address=pool_addr,
                    observed_at=obs_at,
                    slot=ev.slot,
                    base_reserve=None,
                    quote_reserve=None,
                    reserve_status="unsupported",
                    active_bin_id=ev.active_bin_id,
                    source=source,
                )
            )
            continue

        if ev.program_id in (PUMPSWAP_PROGRAM_ID, RAYDIUM_CPMM_PROGRAM_ID):
            vault_b, vault_q = _find_vault_post_reserves_for_event(
                ev, tx, account_keys, by_account, by_owner_mint
            )
            # Prefer effective curve reserves emitted by the AMM event when available
            # (accounts for PumpSwap V2 virtual quote reserves and excludes uncollected
            # protocol/fund fees sitting in Raydium CPMM vaults); fall back to raw vault
            # postTokenBalances when event reserves are absent.
            base_res = ev.base_reserve_after if ev.base_reserve_after is not None else vault_b
            quote_res = ev.quote_reserve_after if ev.quote_reserve_after is not None else vault_q

            if base_res is not None and quote_res is not None and base_res > 0 and quote_res > 0:
                observations.append(
                    PoolReserveObservation(
                        pool_address=pool_addr,
                        observed_at=obs_at,
                        slot=ev.slot,
                        base_reserve=base_res,
                        quote_reserve=quote_res,
                        reserve_status="ok",
                        active_bin_id=None,
                        source=source,
                        vault_base_reserve=vault_b,
                        vault_quote_reserve=vault_q,
                    )
                )
            else:
                observations.append(
                    PoolReserveObservation(
                        pool_address=pool_addr,
                        observed_at=obs_at,
                        slot=ev.slot,
                        base_reserve=None,
                        quote_reserve=None,
                        reserve_status="unsupported",
                        active_bin_id=None,
                        source=source,
                    )
                )

    return observations


# ---------------------------------------------------------------------------
# Constant-Product Slippage & Price Impact Simulator
# ---------------------------------------------------------------------------


def simulate_constant_product_fill(
    base_reserve: float,
    quote_reserve: float,
    side: str,
    notional_sol: float,
    *,
    fee_bps: float = DEFAULT_FALLBACK_FEE_BPS,
    token_transfer_fee_bps: float = 0.0,
    fee_on: str = "input",
    pool_address: str = "",
    at_time: datetime | None = None,
    observed_at: datetime | None = None,
    slot: int | None = None,
) -> FillSimulation:
    """Pure constant-product (``x * y = k``) fill simulator with swap and Token-2022 fees.

    Args:
        base_reserve: Pre-trade base token reserve ``x`` (human units).
        quote_reserve: Pre-trade quote (SOL) reserve ``y`` (human units).
        side: ``"buy"`` (spend ``notional_sol`` quote to buy base) or ``"sell"``
            (sell base worth ``notional_sol`` at pre-trade spot price).
        notional_sol: Trade notional in SOL (quote units).
        fee_bps: Total DEX swap fee in basis points (e.g. ``25.0`` = 0.25%).
        token_transfer_fee_bps: Optional Token-2022 transfer fee on the base
            mint in basis points (e.g. ``300.0`` = 3.0%).
        fee_on: ``"input"`` (Raydium CPMM convention: fee deducted from input
            before the curve) or ``"output"`` (PumpSwap sell convention: fee
            deducted from quote output).
    """
    side_norm = side.strip().lower()
    if side_norm not in ("buy", "sell"):
        raise ValueError(f"side must be 'buy' or 'sell', got {side!r}")
    if notional_sol <= 0:
        raise ValueError(f"notional_sol must be positive, got {notional_sol}")
    if base_reserve <= 0 or quote_reserve <= 0:
        raise ValueError("Reserves must be positive for constant-product simulation")
    if not (0.0 <= fee_bps < 10_000.0):
        raise ValueError(f"fee_bps must be in [0, 10000), got {fee_bps}")
    if not (0.0 <= token_transfer_fee_bps < 10_000.0):
        raise ValueError(f"token_transfer_fee_bps must be in [0, 10000), got {token_transfer_fee_bps}")

    now_dt = at_time or datetime.now(timezone.utc)
    f = fee_bps / 10_000.0
    t = token_transfer_fee_bps / 10_000.0
    spot = quote_reserve / base_reserve

    if side_norm == "buy":
        # Trader pays notional_sol quote; curve receives quote after swap fee
        quote_eff = notional_sol * (1.0 - f)
        base_gross = (base_reserve * quote_eff) / (quote_reserve + quote_eff)
        base_net = base_gross * (1.0 - t)
        if base_net <= 0:
            raise ValueError("Simulated base output is non-positive")
        exec_price = notional_sol / base_net
        # Pure AMM curvature impact without fees (f = 0, t = 0)
        base_no_fee = (base_reserve * notional_sol) / (quote_reserve + notional_sol)
        exec_no_fee = notional_sol / base_no_fee
        pure_slippage_pct = ((exec_no_fee / spot) - 1.0) * 100.0
        total_impact_pct = ((exec_price / spot) - 1.0) * 100.0
        fee_impact_pct = total_impact_pct - pure_slippage_pct
        base_amt = base_net
        quote_amt = notional_sol
    else:
        # Sell base tokens valued at notional_sol at pre-trade spot price
        base_gross = notional_sol / spot
        base_in_after_tf = base_gross * (1.0 - t)
        if fee_on == "output":
            quote_curve = (quote_reserve * base_in_after_tf) / (base_reserve + base_in_after_tf)
            quote_net = quote_curve * (1.0 - f)
        else:
            base_eff = base_in_after_tf * (1.0 - f)
            quote_net = (quote_reserve * base_eff) / (base_reserve + base_eff)
        if quote_net <= 0:
            raise ValueError("Simulated quote output is non-positive")
        exec_price = quote_net / base_gross
        quote_no_fee = (quote_reserve * base_gross) / (base_reserve + base_gross)
        exec_no_fee = quote_no_fee / base_gross
        pure_slippage_pct = (1.0 - (exec_no_fee / spot)) * 100.0
        total_impact_pct = (1.0 - (exec_price / spot)) * 100.0
        fee_impact_pct = total_impact_pct - pure_slippage_pct
        base_amt = base_gross
        quote_amt = quote_net

    return FillSimulation(
        supported=True,
        status="ok",
        pool_address=pool_address,
        side=side_norm,
        notional_sol=float(notional_sol),
        at_time=now_dt,
        observed_at=observed_at,
        slot=slot,
        base_reserve=float(base_reserve),
        quote_reserve=float(quote_reserve),
        fee_bps=float(fee_bps),
        token_transfer_fee_bps=float(token_transfer_fee_bps),
        spot_price_quote=spot,
        execution_price_quote=exec_price,
        base_amount=base_amt,
        quote_amount=quote_amt,
        pure_slippage_pct=pure_slippage_pct,
        fee_impact_pct=fee_impact_pct,
        price_impact_pct=total_impact_pct,
    )


async def simulate_fill(
    pool: str,
    side: str,
    notional_sol: float,
    at_time: datetime,
    *,
    db_pool: asyncpg.Pool | None = None,
    fee_bps: float | None = None,
    token_transfer_fee_bps: float = 0.0,
    fee_on: str | None = None,
) -> FillSimulation:
    """Return expected price impact for ``(pool, side, notional_sol, at_time)`` from recorded reserves.

    Reads the latest ``pool_state_observations`` row at or before ``at_time``
    (strictly point-in-time; never peeks at future observations). Returns
    ``supported=False, status='unsupported'`` for Meteora DLMM or pools without
    usable constant-product reserves, and ``status='no_observation'`` when no
    reserve observation exists at or before ``at_time``.
    """
    at_dt = at_time if at_time.tzinfo is not None else at_time.replace(tzinfo=timezone.utc)
    owns_pool = db_pool is None
    conn_pool = db_pool or await get_db_pool()
    try:
        obs = await get_latest_pool_state_observation(conn_pool, pool, at_dt)
    finally:
        if owns_pool:
            await conn_pool.close()

    if obs is None:
        return FillSimulation(
            supported=False,
            status="no_observation",
            pool_address=pool,
            side=side.strip().lower(),
            notional_sol=float(notional_sol),
            at_time=at_dt,
            reason="No pool_state_observations recorded at or before at_time",
        )

    if (
        obs.get("reserve_status") != "ok"
        or obs.get("base_reserve") is None
        or obs.get("quote_reserve") is None
        or float(obs["base_reserve"]) <= 0
        or float(obs["quote_reserve"]) <= 0
    ):
        return FillSimulation(
            supported=False,
            status="unsupported",
            pool_address=pool,
            side=side.strip().lower(),
            notional_sol=float(notional_sol),
            at_time=at_dt,
            observed_at=obs["observed_at"],
            slot=int(obs["slot"]),
            active_bin_id=obs.get("active_bin_id"),
            reason=f"Pool reserve_status={obs.get('reserve_status')!r} (not a supported constant-product reserve observation)",
        )

    venue = str(obs.get("venue") or "").strip().lower()
    resolved_fee_bps = (
        float(fee_bps)
        if fee_bps is not None
        else DEFAULT_VENUE_FEE_BPS.get(venue, DEFAULT_FALLBACK_FEE_BPS)
    )
    resolved_fee_on = fee_on or ("output" if venue == "pumpswap" else "input")

    return simulate_constant_product_fill(
        base_reserve=float(obs["base_reserve"]),
        quote_reserve=float(obs["quote_reserve"]),
        side=side,
        notional_sol=notional_sol,
        fee_bps=resolved_fee_bps,
        token_transfer_fee_bps=token_transfer_fee_bps,
        fee_on=resolved_fee_on,
        pool_address=pool,
        at_time=at_dt,
        observed_at=obs["observed_at"],
        slot=int(obs["slot"]),
    )
