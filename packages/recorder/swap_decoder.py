"""Pure, deterministic Solana DEX swap decoder (no database I/O).

Decodes executed swaps from Solana transaction data (JSON-RPC ``getTransaction``
``encoding="json"`` dicts or Yellowstone gRPC ``SubscribeUpdateTransaction``
protobuf bytes converted via :func:`yellowstone_tx_to_dict`) into normalized
:class:`SwapEvent` records.

Supported venues (executed amounts strictly from emitted events + token balance
metadata, never instruction arguments):
  - PumpSwap (``pAMMBay6oceH9fJKBRHGP5D4bD4sWpmSwMn52FMfXEA``): CPI events
    (``BuyEvent`` / ``SellEvent``) in inner instructions.
  - Raydium CPMM (``CPMMoo8L3F4NbTegBCKVNunggL7H1ZpdTHKxQB5qKP1C``): Anchor log
    events (``SwapEvent``) attributed via the Solana program call stack.
  - Meteora DLMM (``LBUZKhRxPF3XUpBCjp4YzTKgLccjZhTSDM9YuVaPwxo``): CPI events
    (``Swap``) in inner instructions.

Out-of-scope venues (Raydium AMM v4, Raydium CLMM, Meteora DAMM v2) are
explicitly logged and counted under ``unsupported_program`` so nothing is
silently dropped.
"""
from __future__ import annotations

import base64
import hashlib
import logging
import re
import struct
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Callable, Iterable, Optional

logger = logging.getLogger("recorder.swap_decoder")

# ---------------------------------------------------------------------------
# Program IDs & Well-Known Mints
# ---------------------------------------------------------------------------

PUMPSWAP_PROGRAM_ID = "pAMMBay6oceH9fJKBRHGP5D4bD4sWpmSwMn52FMfXEA"
RAYDIUM_CPMM_PROGRAM_ID = "CPMMoo8L3F4NbTegBCKVNunggL7H1ZpdTHKxQB5qKP1C"
METEORA_DLMM_PROGRAM_ID = "LBUZKhRxPF3XUpBCjp4YzTKgLccjZhTSDM9YuVaPwxo"

SUPPORTED_PROGRAMS: dict[str, str] = {
    PUMPSWAP_PROGRAM_ID: "pumpswap",
    RAYDIUM_CPMM_PROGRAM_ID: "raydium_cpmm",
    METEORA_DLMM_PROGRAM_ID: "meteora_dlmm",
}

RAYDIUM_AMM_V4_PROGRAM_ID = "675kPX9MHTjS2zt1qfr1NYHuzeLXfQM9H24wFSUt1Mp8"
RAYDIUM_CLMM_PROGRAM_ID = "CAMMCzo5YL8w4VFF8KVHrK22GGUsp5VTaW7grrKgrWqK"
METEORA_DAMM_V2_PROGRAM_ID = "cpamdpZCGKUy5JxQXB4dcpGPiikHawvSWAd6mEn1sGG"

UNSUPPORTED_DEX_PROGRAMS: dict[str, str] = {
    RAYDIUM_AMM_V4_PROGRAM_ID: "raydium_amm_v4",
    RAYDIUM_CLMM_PROGRAM_ID: "raydium_clmm",
    METEORA_DAMM_V2_PROGRAM_ID: "meteora_damm_v2",
}

WSOL_MINT = "So11111111111111111111111111111111111111112"
USDC_MINT = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v"
USDT_MINT = "Es9vMFrzaCERmJfrF4H2FYD4KCoNkY11McCe8BenwNYB"

STABLECOIN_MINTS = frozenset({USDC_MINT, USDT_MINT})

KNOWN_DECIMALS: dict[str, int] = {
    WSOL_MINT: 9,
    USDC_MINT: 6,
    USDT_MINT: 6,
}

# Anchor CPI self-invocation event prefix (`anchor_lang::event::EVENT_IX_TAG_LE`)
ANCHOR_EVENT_IX_TAG = bytes.fromhex("e445a52e51cb9a1d")


def _anchor_event_disc(event_name: str) -> bytes:
    return hashlib.sha256(f"event:{event_name}".encode("utf-8")).digest()[:8]


PUMPSWAP_BUY_EVENT_DISC = _anchor_event_disc("BuyEvent")
PUMPSWAP_SELL_EVENT_DISC = _anchor_event_disc("SellEvent")
RAYDIUM_CPMM_SWAP_EVENT_DISC = _anchor_event_disc("SwapEvent")
METEORA_DLMM_SWAP_EVENT_DISC = _anchor_event_disc("Swap")

# ---------------------------------------------------------------------------
# Pure-Python Base58 (zero external dependency)
# ---------------------------------------------------------------------------

_B58_ALPHABET = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
_B58_MAP = {ch: idx for idx, ch in enumerate(_B58_ALPHABET)}


def b58decode(text: str) -> bytes:
    """Decode a Base58 string to bytes."""
    if not text:
        return b""
    num = 0
    for ch in text:
        num = num * 58 + _B58_MAP[ch]
    pad = len(text) - len(text.lstrip("1"))
    raw = num.to_bytes((num.bit_length() + 7) // 8, "big") if num else b""
    return (b"\x00" * pad) + raw


def b58encode(data: bytes) -> str:
    """Encode bytes to a Base58 string."""
    if not data:
        return ""
    pad = len(data) - len(data.lstrip(b"\x00"))
    num = int.from_bytes(data, "big")
    chars: list[str] = []
    while num > 0:
        num, rem = divmod(num, 58)
        chars.append(_B58_ALPHABET[rem])
    return ("1" * pad) + "".join(reversed(chars))


# ---------------------------------------------------------------------------
# Data Models
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class SolPriceQuote:
    """SOL/USD reference price with explicit provenance."""

    price_usd: float
    source: str


SolPriceProvider = Callable[[Optional[datetime]], Optional[SolPriceQuote]]


def fixed_sol_price(price_usd: float, source: str = "fixed") -> SolPriceProvider:
    """Return a deterministic :type:`SolPriceProvider` returning a fixed quote."""
    quote = SolPriceQuote(price_usd=float(price_usd), source=source)

    def _resolve(_block_time: datetime | None) -> SolPriceQuote:
        return quote

    return _resolve


@dataclass(frozen=True)
class SwapEvent:
    """Normalized executed swap event ordered deterministically."""

    signature: str
    slot: int
    tx_index: int
    instruction_index: int
    event_index: int
    block_time: datetime | None
    received_at: datetime
    pool_address: str
    program_id: str
    base_mint: str
    quote_mint: str
    side: str  # "buy" | "sell" of base_mint
    base_amount: float
    quote_amount: float
    price_quote: float
    price_usd: float | None
    price_usd_source: str
    commitment: str
    # Optional pool-state telemetry emitted alongside the swap (used in Phase 4)
    base_reserve_after: float | None = None
    quote_reserve_after: float | None = None
    active_bin_id: int | None = None

    def sort_key(self) -> tuple[int, int, int, int, str]:
        return (
            self.slot,
            self.tx_index,
            self.instruction_index,
            self.event_index,
            self.signature,
        )


@dataclass
class DecodeResult:
    """Result of decoding a single Solana transaction."""

    events: list[SwapEvent] = field(default_factory=list)
    unsupported_programs: dict[str, int] = field(default_factory=dict)
    skipped_failed: bool = False
    warnings: list[str] = field(default_factory=list)

    @property
    def unsupported_program_total(self) -> int:
        return sum(self.unsupported_programs.values())


def sort_swap_events(events: Iterable[SwapEvent]) -> list[SwapEvent]:
    """Deterministically order swap events by (slot, tx_index, instruction_index, event_index)."""
    return sorted(events, key=lambda ev: ev.sort_key())


# ---------------------------------------------------------------------------
# Helpers: Accounts, Token Balances, Canonical Orientation, USD Pricing
# ---------------------------------------------------------------------------


def _extract_account_keys(tx: dict[str, Any]) -> list[str]:
    """Return full account key table including v0 address lookup table loaded addresses."""
    transaction = tx.get("transaction") or {}
    message = transaction.get("message") or {}
    raw_keys = message.get("accountKeys") or []
    keys: list[str] = []
    for item in raw_keys:
        if isinstance(item, str):
            keys.append(item)
        elif isinstance(item, dict) and "pubkey" in item:
            keys.append(str(item["pubkey"]))
    loaded = (tx.get("meta") or {}).get("loadedAddresses") or {}
    keys.extend(str(a) for a in (loaded.get("writable") or []))
    keys.extend(str(a) for a in (loaded.get("readonly") or []))
    return keys


def _extract_signature(tx: dict[str, Any], override: str | None = None) -> str:
    if override:
        return override
    sigs = (tx.get("transaction") or {}).get("signatures") or []
    if sigs:
        return str(sigs[0])
    return str(tx.get("signature") or "")


def _extract_decimals_and_vaults(
    meta: dict[str, Any], account_keys: list[str]
) -> tuple[dict[str, int], dict[str, str], dict[str, tuple[int, int, str]]]:
    """Build lookup tables from preTokenBalances / postTokenBalances.

    Returns:
      - mint_decimals: ``mint -> decimals``
      - account_to_mint: ``token_account_pubkey -> mint``
      - owner_mint_post_bal: ``token_account_pubkey -> (pre_raw, post_raw, mint)``
    """
    mint_decimals: dict[str, int] = dict(KNOWN_DECIMALS)
    account_to_mint: dict[str, str] = {}
    pre_raw: dict[str, tuple[int, str]] = {}
    post_raw: dict[str, tuple[int, str]] = {}

    for entry in meta.get("preTokenBalances") or []:
        mint = entry.get("mint")
        ui = entry.get("uiTokenAmount") or {}
        idx = entry.get("accountIndex")
        if mint and "decimals" in ui:
            mint_decimals[mint] = int(ui["decimals"])
        if isinstance(idx, int) and 0 <= idx < len(account_keys) and mint:
            acc = account_keys[idx]
            account_to_mint[acc] = mint
            try:
                pre_raw[acc] = (int(ui.get("amount") or 0), mint)
            except (TypeError, ValueError):
                pass

    for entry in meta.get("postTokenBalances") or []:
        mint = entry.get("mint")
        ui = entry.get("uiTokenAmount") or {}
        idx = entry.get("accountIndex")
        if mint and "decimals" in ui:
            mint_decimals[mint] = int(ui["decimals"])
        if isinstance(idx, int) and 0 <= idx < len(account_keys) and mint:
            acc = account_keys[idx]
            account_to_mint[acc] = mint
            try:
                post_raw[acc] = (int(ui.get("amount") or 0), mint)
            except (TypeError, ValueError):
                pass

    vault_bals: dict[str, tuple[int, int, str]] = {}
    for acc in set(pre_raw) | set(post_raw):
        if acc in pre_raw:
            p0, m0 = pre_raw[acc]
        else:
            p0, m0 = 0, post_raw[acc][1]
        if acc in post_raw:
            p1, m1 = post_raw[acc]
        else:
            p1, m1 = 0, m0
        vault_bals[acc] = (p0, p1, m1)

    return mint_decimals, account_to_mint, vault_bals


def canonicalize_pair(
    mint_a: str,
    mint_b: str,
    input_mint: str,
    output_mint: str,
    executed_in: float,
    executed_out: float,
) -> tuple[str, str, str, float, float]:
    """Normalize (mint_a, mint_b) into canonical (base_mint, quote_mint, side, base_amt, quote_amt).

    Convention (matches Solana DEX & GeckoTerminal pricing):
      - Token / WSOL -> base=Token, quote=WSOL
      - WSOL / USDC(T) -> base=WSOL, quote=USDC(T)
      - Token / USDC(T) -> base=Token, quote=USDC(T)
      - Otherwise preserve (mint_a, mint_b) as (base, quote).

    ``side`` is always from the trader's perspective on ``base_mint``:
      - ``"buy"``: trader receives ``base_mint`` (pays ``quote_mint``)
      - ``"sell"``: trader sends ``base_mint`` (receives ``quote_mint``)
    """
    if mint_a in STABLECOIN_MINTS and mint_b not in STABLECOIN_MINTS:
        base_mint, quote_mint = mint_b, mint_a
    elif mint_b in STABLECOIN_MINTS and mint_a not in STABLECOIN_MINTS:
        base_mint, quote_mint = mint_a, mint_b
    elif mint_a == WSOL_MINT and mint_b != WSOL_MINT:
        base_mint, quote_mint = mint_b, mint_a
    elif mint_b == WSOL_MINT and mint_a != WSOL_MINT:
        base_mint, quote_mint = mint_a, mint_b
    else:
        base_mint, quote_mint = mint_a, mint_b

    if output_mint == base_mint and input_mint == quote_mint:
        return base_mint, quote_mint, "buy", executed_out, executed_in
    if input_mint == base_mint and output_mint == quote_mint:
        return base_mint, quote_mint, "sell", executed_in, executed_out
    raise ValueError(
        f"Swap input/output mints ({input_mint}, {output_mint}) do not match pool pair ({mint_a}, {mint_b})"
    )


def _compute_price_usd(
    quote_mint: str,
    price_quote: float,
    block_time: datetime | None,
    sol_price: float | SolPriceQuote | SolPriceProvider | None,
) -> tuple[float | None, str]:
    if quote_mint in STABLECOIN_MINTS:
        return price_quote, "stablecoin_quote"
    if quote_mint == WSOL_MINT:
        if sol_price is None:
            return None, "unavailable"
        if isinstance(sol_price, (int, float)):
            if sol_price <= 0:
                return None, "unavailable"
            return price_quote * float(sol_price), "sol_price:configured"
        if isinstance(sol_price, SolPriceQuote):
            if sol_price.price_usd <= 0:
                return None, "unavailable"
            return price_quote * sol_price.price_usd, f"sol_price:{sol_price.source}"
        if callable(sol_price):
            quote = sol_price(block_time)
            if quote is None or quote.price_usd <= 0:
                return None, "unavailable"
            return price_quote * quote.price_usd, f"sol_price:{quote.source}"
    return None, "unavailable"


def _resolve_ix_accounts(ix: dict[str, Any], account_keys: list[str]) -> list[str]:
    out: list[str] = []
    for idx in ix.get("accounts") or []:
        if isinstance(idx, int) and 0 <= idx < len(account_keys):
            out.append(account_keys[idx])
        elif isinstance(idx, str):
            out.append(idx)
    return out


def _ix_program_id(ix: dict[str, Any], account_keys: list[str]) -> str:
    if "programId" in ix and ix["programId"]:
        return str(ix["programId"])
    idx = ix.get("programIdIndex")
    if isinstance(idx, int) and 0 <= idx < len(account_keys):
        return account_keys[idx]
    return ""


def _decode_ix_data(ix: dict[str, Any]) -> bytes:
    data = ix.get("data")
    if not data:
        return b""
    if isinstance(data, bytes):
        return data
    if isinstance(data, str):
        try:
            return b58decode(data)
        except KeyError:
            return b""
    return b""


# ---------------------------------------------------------------------------
# Venue 1: PumpSwap CPI Event Decoder
# ---------------------------------------------------------------------------


def _find_pumpswap_mints(
    pool_address: str,
    top_ix: dict[str, Any] | None,
    inner_ixs: list[dict[str, Any]],
    cpi_inner_pos: int,
    account_keys: list[str],
    meta: dict[str, Any],
) -> tuple[str | None, str | None]:
    """Resolve (pool_base_mint, pool_quote_mint) from enclosing PumpSwap instruction or pool vaults."""
    # 1. Check closest preceding inner instruction invoking PumpSwap for this pool
    for prev in reversed(inner_ixs[:cpi_inner_pos]):
        if _ix_program_id(prev, account_keys) == PUMPSWAP_PROGRAM_ID:
            accs = _resolve_ix_accounts(prev, account_keys)
            if len(accs) >= 5 and accs[0] == pool_address:
                return accs[3], accs[4]

    # 2. Check top-level instruction
    if top_ix is not None and _ix_program_id(top_ix, account_keys) == PUMPSWAP_PROGRAM_ID:
        accs = _resolve_ix_accounts(top_ix, account_keys)
        if len(accs) >= 5 and accs[0] == pool_address:
            return accs[3], accs[4]

    # 3. Fallback: inspect pool-owned token accounts in pre/postTokenBalances
    pool_mints: list[str] = []
    for key in ("preTokenBalances", "postTokenBalances"):
        for b in meta.get(key) or []:
            if b.get("owner") == pool_address and b.get("mint") and b["mint"] not in pool_mints:
                pool_mints.append(b["mint"])
    if len(pool_mints) == 2:
        # Place WSOL/stablecoin second if present
        if pool_mints[0] in (WSOL_MINT, *STABLECOIN_MINTS) and pool_mints[1] not in (WSOL_MINT, *STABLECOIN_MINTS):
            return pool_mints[1], pool_mints[0]
        return pool_mints[0], pool_mints[1]
    return None, None


def _decode_pumpswap_cpi_event(
    payload: bytes,
    is_buy: bool,
    *,
    signature: str,
    slot: int,
    tx_index: int,
    instruction_index: int,
    event_index: int,
    block_time: datetime | None,
    received_at: datetime,
    commitment: str,
    top_ix: dict[str, Any] | None,
    inner_ixs: list[dict[str, Any]],
    cpi_inner_pos: int,
    account_keys: list[str],
    meta: dict[str, Any],
    mint_decimals: dict[str, int],
    sol_price: float | SolPriceQuote | SolPriceProvider | None,
) -> SwapEvent | None:
    """Decode PumpSwap BuyEvent or SellEvent CPI payload (after 16-byte tag+disc)."""
    if len(payload) < 144:
        return None
    # Layout (verified against live mainnet PumpSwap Buy / BuyExactQuoteInV2 / SellV2):
    #   [0]  timestamp (i64)
    #   [1]  base_amount_out (Buy) / base_amount_in (Sell) (u64)
    #   [2]  max_quote_amount_in / min_quote_amount_out (u64)
    #   [3]  user_base_token_reserves (u64)
    #   [4]  user_quote_token_reserves (u64)
    #   [5]  pool_base_token_reserves (u64, pre-swap)
    #   [6]  pool_quote_token_reserves (u64, pre-swap)
    #   [7]  quote_amount_in / quote_amount_out (u64)
    #   [8]  lp_fee_basis_points (u64)
    #   [9]  lp_fee (u64)
    #   [10] protocol_fee_basis_points (u64)
    #   [11] protocol_fee (u64)
    #   [12] quote_amount_in_with_lp_fee (Buy) / quote_amount_out_without_lp_fee (Sell) (u64)
    #   [13] user_quote_amount_in (Buy) or quote_without_fees (BuyExactQuoteInV2) / user_quote_amount_out (Sell) (u64)
    #   [112:144] pool pubkey (32 bytes)
    vals = struct.unpack_from("<q13Q", payload, 0)
    base_raw = vals[1]
    pool_base_res_before = vals[5]
    pool_quote_res_before = vals[6]
    quote_with_lp_fee = vals[12]
    user_quote_field = vals[13]
    pool_address = b58encode(payload[112:144])

    # Executed quote amount:
    # - Buy (both Buy and BuyExactQuoteInV2): vals[12] is quote_amount_in_with_lp_fee
    #   (matches pool vault inflow & GeckoTerminal to the exact lamport).
    # - Sell (Sell / SellV2): vals[13] is user_quote_amount_out
    #   (net quote received by trader; matches GeckoTerminal to the exact lamport).
    quote_raw = quote_with_lp_fee if is_buy else user_quote_field

    if base_raw <= 0 or quote_raw <= 0:
        return None

    pool_base_mint, pool_quote_mint = _find_pumpswap_mints(
        pool_address, top_ix, inner_ixs, cpi_inner_pos, account_keys, meta
    )
    if not pool_base_mint or not pool_quote_mint:
        return None

    base_dec = mint_decimals.get(pool_base_mint)
    quote_dec = mint_decimals.get(pool_quote_mint)
    if base_dec is None or quote_dec is None:
        return None

    pool_base_amt = base_raw / (10 ** base_dec)
    pool_quote_amt = quote_raw / (10 ** quote_dec)

    # PumpSwap V2 pools may carry a virtual quote reserve at payload[len - 57 : len - 49]
    # (verified across live Buy / BuyExactQuoteInV2 / SellV2 events, len >= 441).
    # Self-validate against the executed swap ratio so future IDL changes cannot corrupt reserves.
    virtual_quote_raw = 0
    if len(payload) >= 441:
        cand_vq = struct.unpack_from("<Q", payload, len(payload) - 57)[0]
        if cand_vq > 0 and pool_base_res_before > 0 and pool_quote_res_before > 0:
            actual_raw_ratio = quote_raw / base_raw
            real_raw_ratio = pool_quote_res_before / pool_base_res_before
            eff_raw_ratio = (pool_quote_res_before + cand_vq) / pool_base_res_before
            if abs(eff_raw_ratio - actual_raw_ratio) < abs(real_raw_ratio - actual_raw_ratio) * 0.25:
                virtual_quote_raw = cand_vq

    if is_buy:
        input_mint, output_mint = pool_quote_mint, pool_base_mint
        executed_in, executed_out = pool_quote_amt, pool_base_amt
        base_res_after_raw = max(0, pool_base_res_before - base_raw)
        quote_res_after_raw = pool_quote_res_before + virtual_quote_raw + quote_with_lp_fee
    else:
        input_mint, output_mint = pool_base_mint, pool_quote_mint
        executed_in, executed_out = pool_base_amt, pool_quote_amt
        base_res_after_raw = pool_base_res_before + base_raw
        quote_res_after_raw = max(0, pool_quote_res_before + virtual_quote_raw - quote_with_lp_fee)

    base_mint, quote_mint, side, base_amount, quote_amount = canonicalize_pair(
        pool_base_mint, pool_quote_mint, input_mint, output_mint, executed_in, executed_out
    )
    if base_amount <= 0 or quote_amount <= 0:
        return None

    # Map reserves to canonical orientation
    if base_mint == pool_base_mint:
        base_res_after = base_res_after_raw / (10 ** base_dec)
        quote_res_after = quote_res_after_raw / (10 ** quote_dec)
    else:
        base_res_after = quote_res_after_raw / (10 ** quote_dec)
        quote_res_after = base_res_after_raw / (10 ** base_dec)

    price_quote = quote_amount / base_amount
    price_usd, price_usd_source = _compute_price_usd(quote_mint, price_quote, block_time, sol_price)

    return SwapEvent(
        signature=signature,
        slot=slot,
        tx_index=tx_index,
        instruction_index=instruction_index,
        event_index=event_index,
        block_time=block_time,
        received_at=received_at,
        pool_address=pool_address,
        program_id=PUMPSWAP_PROGRAM_ID,
        base_mint=base_mint,
        quote_mint=quote_mint,
        side=side,
        base_amount=base_amount,
        quote_amount=quote_amount,
        price_quote=price_quote,
        price_usd=price_usd,
        price_usd_source=price_usd_source,
        commitment=commitment,
        base_reserve_after=base_res_after,
        quote_reserve_after=quote_res_after,
    )


# ---------------------------------------------------------------------------
# Venue 2: Raydium CPMM Log Event Decoder (with Call-Stack Attribution)
# ---------------------------------------------------------------------------

_LOG_INVOKE_RE = re.compile(r"^Program ([1-9A-HJ-NP-Za-km-z]{32,44}) invoke \[(\d+)\]$")
_LOG_EXIT_RE = re.compile(r"^Program ([1-9A-HJ-NP-Za-km-z]{32,44}) (?:success|failed:.*)$")


def _extract_cpmm_log_events(log_messages: list[str]) -> list[tuple[int, bytes]]:
    """Walk Solana log stack and return ``(top_level_ix_index, raw_event_payload)`` for Raydium CPMM SwapEvents.

    Checking the active program at the top of the call stack prevents
    discriminator collisions with other Anchor programs (e.g. Raydium CLMM)
    that also define an event named ``SwapEvent``.
    """
    stack: list[str] = []
    top_ix_idx = -1
    results: list[tuple[int, bytes]] = []

    for line in log_messages:
        m_inv = _LOG_INVOKE_RE.match(line)
        if m_inv:
            prog, depth_s = m_inv.group(1), int(m_inv.group(2))
            if depth_s == 1:
                top_ix_idx += 1
                stack = [prog]
            else:
                stack.append(prog)
            continue

        m_exit = _LOG_EXIT_RE.match(line)
        if m_exit:
            if stack:
                stack.pop()
            continue

        if stack and stack[-1] == RAYDIUM_CPMM_PROGRAM_ID and line.startswith("Program data: "):
            b64_part = line[len("Program data: ") :].strip()
            try:
                raw = base64.b64decode(b64_part)
            except Exception:
                continue
            if len(raw) >= 89 and raw[:8] == RAYDIUM_CPMM_SWAP_EVENT_DISC:
                results.append((max(0, top_ix_idx), raw[8:]))

    return results


def _collect_cpmm_invocations(
    top_ixs: list[dict[str, Any]],
    inner_by_ix: dict[int, list[dict[str, Any]]],
    account_keys: list[str],
) -> dict[int, list[tuple[str, str, str]]]:
    """Collect Raydium CPMM swap invocations per top-level instruction index.

    Returns ``ix_idx -> [(pool_id, input_mint, output_mint), ...]`` in execution order.
    """
    per_ix: dict[int, list[tuple[str, str, str]]] = {}
    for ix_idx, top_ix in enumerate(top_ixs):
        calls: list[tuple[str, str, str]] = []
        if _ix_program_id(top_ix, account_keys) == RAYDIUM_CPMM_PROGRAM_ID:
            accs = _resolve_ix_accounts(top_ix, account_keys)
            if len(accs) >= 12:
                calls.append((accs[3], accs[10], accs[11]))
        for inner_ix in inner_by_ix.get(ix_idx, ()):
            if _ix_program_id(inner_ix, account_keys) == RAYDIUM_CPMM_PROGRAM_ID:
                accs = _resolve_ix_accounts(inner_ix, account_keys)
                if len(accs) >= 12:
                    calls.append((accs[3], accs[10], accs[11]))
        if calls:
            per_ix[ix_idx] = calls
    return per_ix


def _decode_raydium_cpmm_events(
    *,
    signature: str,
    slot: int,
    tx_index: int,
    block_time: datetime | None,
    received_at: datetime,
    commitment: str,
    top_ixs: list[dict[str, Any]],
    inner_by_ix: dict[int, list[dict[str, Any]]],
    account_keys: list[str],
    meta: dict[str, Any],
    mint_decimals: dict[str, int],
    sol_price: float | SolPriceQuote | SolPriceProvider | None,
    event_counters: dict[int, int],
) -> list[SwapEvent]:
    log_messages = meta.get("logMessages") or []
    raw_events = _extract_cpmm_log_events(log_messages)
    if not raw_events:
        return []

    invocations_by_ix = _collect_cpmm_invocations(top_ixs, inner_by_ix, account_keys)
    consumed: dict[int, int] = {}
    events: list[SwapEvent] = []

    for ix_idx, payload in raw_events:
        pool_address = b58encode(payload[0:32])
        in_res_before, out_res_before, input_amount, output_amount, input_tf, output_tf, _base_in = (
            struct.unpack_from("<6Q?", payload, 32)
        )
        # Executed amounts: input_amount is net received by pool after Token-2022
        # input_transfer_fee; gross input sent by user is input_amount + input_tf.
        executed_in_raw = input_amount + input_tf
        executed_out_raw = output_amount
        if executed_in_raw <= 0 or executed_out_raw <= 0:
            continue

        # Match to Raydium CPMM instruction accounts in execution order
        input_mint = output_mint = None
        candidates = invocations_by_ix.get(ix_idx) or []
        start_pos = consumed.get(ix_idx, 0)
        for pos in range(start_pos, len(candidates)):
            cand_pool, cand_in, cand_out = candidates[pos]
            if cand_pool == pool_address:
                input_mint, output_mint = cand_in, cand_out
                consumed[ix_idx] = pos + 1
                break
        if not input_mint or not output_mint:
            # Retry from beginning in case multiple pools appeared out of order
            for cand_pool, cand_in, cand_out in candidates:
                if cand_pool == pool_address:
                    input_mint, output_mint = cand_in, cand_out
                    break
        if not input_mint or not output_mint:
            continue

        in_dec = mint_decimals.get(input_mint)
        out_dec = mint_decimals.get(output_mint)
        if in_dec is None or out_dec is None:
            continue

        executed_in = executed_in_raw / (10 ** in_dec)
        executed_out = executed_out_raw / (10 ** out_dec)

        base_mint, quote_mint, side, base_amount, quote_amount = canonicalize_pair(
            input_mint, output_mint, input_mint, output_mint, executed_in, executed_out
        )
        if base_amount <= 0 or quote_amount <= 0:
            continue

        in_res_after_raw = in_res_before + input_amount
        out_res_after_raw = max(0, out_res_before - output_amount)
        if base_mint == input_mint:
            base_res_after = in_res_after_raw / (10 ** in_dec)
            quote_res_after = out_res_after_raw / (10 ** out_dec)
        else:
            base_res_after = out_res_after_raw / (10 ** out_dec)
            quote_res_after = in_res_after_raw / (10 ** in_dec)

        price_quote = quote_amount / base_amount
        price_usd, price_usd_source = _compute_price_usd(
            quote_mint, price_quote, block_time, sol_price
        )

        ev_idx = event_counters.get(ix_idx, 0)
        event_counters[ix_idx] = ev_idx + 1

        events.append(
            SwapEvent(
                signature=signature,
                slot=slot,
                tx_index=tx_index,
                instruction_index=ix_idx,
                event_index=ev_idx,
                block_time=block_time,
                received_at=received_at,
                pool_address=pool_address,
                program_id=RAYDIUM_CPMM_PROGRAM_ID,
                base_mint=base_mint,
                quote_mint=quote_mint,
                side=side,
                base_amount=base_amount,
                quote_amount=quote_amount,
                price_quote=price_quote,
                price_usd=price_usd,
                price_usd_source=price_usd_source,
                commitment=commitment,
                base_reserve_after=base_res_after,
                quote_reserve_after=quote_res_after,
            )
        )

    return events


# ---------------------------------------------------------------------------
# Venue 3: Meteora DLMM CPI Event Decoder
# ---------------------------------------------------------------------------


def _find_dlmm_mints(
    pool_address: str,
    top_ix: dict[str, Any] | None,
    inner_ixs: list[dict[str, Any]],
    cpi_inner_pos: int,
    account_keys: list[str],
    account_to_mint: dict[str, str],
) -> tuple[str | None, str | None]:
    """Resolve (token_x_mint, token_y_mint) from enclosing Meteora DLMM swap instruction."""
    # Standard Meteora DLMM swap / swap2 / swap_exact_out / swap_exact_out2 accounts:
    #   [0] lb_pair, [1] bin_array_bitmap_ext, [2] reserve_x, [3] reserve_y,
    #   [4] user_token_in, [5] user_token_out, [6] token_x_mint, [7] token_y_mint
    candidates: list[dict[str, Any]] = list(reversed(inner_ixs[:cpi_inner_pos]))
    if top_ix is not None:
        candidates.append(top_ix)

    for ix in candidates:
        if _ix_program_id(ix, account_keys) != METEORA_DLMM_PROGRAM_ID:
            continue
        accs = _resolve_ix_accounts(ix, account_keys)
        if len(accs) >= 8 and accs[0] == pool_address:
            rx_mint = account_to_mint.get(accs[2]) or accs[6]
            ry_mint = account_to_mint.get(accs[3]) or accs[7]
            return rx_mint, ry_mint
    return None, None


def _decode_meteora_dlmm_cpi_event(
    payload: bytes,
    *,
    signature: str,
    slot: int,
    tx_index: int,
    instruction_index: int,
    event_index: int,
    block_time: datetime | None,
    received_at: datetime,
    commitment: str,
    top_ix: dict[str, Any] | None,
    inner_ixs: list[dict[str, Any]],
    cpi_inner_pos: int,
    account_keys: list[str],
    account_to_mint: dict[str, str],
    mint_decimals: dict[str, int],
    sol_price: float | SolPriceQuote | SolPriceProvider | None,
) -> SwapEvent | None:
    """Decode Meteora DLMM ``event:Swap`` CPI payload (after 16-byte tag+disc)."""
    if len(payload) < 129:
        return None
    # Layout:
    #   lb_pair (32), from (32), start_bin_id (i32), end_bin_id (i32),
    #   amount_in (u64), amount_out (u64), swap_for_y (bool),
    #   fee (u64), protocol_fee (u64), fee_bps (u128), host_fee (u64)
    pool_address = b58encode(payload[0:32])
    _start_bin, end_bin, amount_in, amount_out, swap_for_y = struct.unpack_from(
        "<iiQQ?", payload, 64
    )
    if amount_in <= 0 or amount_out <= 0:
        return None

    token_x_mint, token_y_mint = _find_dlmm_mints(
        pool_address, top_ix, inner_ixs, cpi_inner_pos, account_keys, account_to_mint
    )
    if not token_x_mint or not token_y_mint:
        return None

    dec_x = mint_decimals.get(token_x_mint)
    dec_y = mint_decimals.get(token_y_mint)
    if dec_x is None or dec_y is None:
        return None

    if swap_for_y:
        input_mint, output_mint = token_x_mint, token_y_mint
        executed_in = amount_in / (10 ** dec_x)
        executed_out = amount_out / (10 ** dec_y)
    else:
        input_mint, output_mint = token_y_mint, token_x_mint
        executed_in = amount_in / (10 ** dec_y)
        executed_out = amount_out / (10 ** dec_x)

    base_mint, quote_mint, side, base_amount, quote_amount = canonicalize_pair(
        token_x_mint, token_y_mint, input_mint, output_mint, executed_in, executed_out
    )
    if base_amount <= 0 or quote_amount <= 0:
        return None

    price_quote = quote_amount / base_amount
    price_usd, price_usd_source = _compute_price_usd(
        quote_mint, price_quote, block_time, sol_price
    )

    return SwapEvent(
        signature=signature,
        slot=slot,
        tx_index=tx_index,
        instruction_index=instruction_index,
        event_index=event_index,
        block_time=block_time,
        received_at=received_at,
        pool_address=pool_address,
        program_id=METEORA_DLMM_PROGRAM_ID,
        base_mint=base_mint,
        quote_mint=quote_mint,
        side=side,
        base_amount=base_amount,
        quote_amount=quote_amount,
        price_quote=price_quote,
        price_usd=price_usd,
        price_usd_source=price_usd_source,
        commitment=commitment,
        active_bin_id=end_bin,
    )


# ---------------------------------------------------------------------------
# Unsupported Program Detection
# ---------------------------------------------------------------------------


def _count_unsupported_programs(
    top_ixs: list[dict[str, Any]],
    inner_by_ix: dict[int, list[dict[str, Any]]],
    account_keys: list[str],
    signature: str,
) -> dict[str, int]:
    """Count invocations of explicitly out-of-scope DEX programs (never silent drop)."""
    counts: dict[str, int] = {}

    def _check(ix: dict[str, Any]) -> None:
        prog = _ix_program_id(ix, account_keys)
        if prog in UNSUPPORTED_DEX_PROGRAMS:
            counts[prog] = counts.get(prog, 0) + 1

    for ix_idx, top_ix in enumerate(top_ixs):
        _check(top_ix)
        for inner_ix in inner_by_ix.get(ix_idx, ()):
            _check(inner_ix)

    for prog, cnt in counts.items():
        logger.info(
            "unsupported_program=%s (%s) count=%d signature=%s",
            UNSUPPORTED_DEX_PROGRAMS[prog],
            prog,
            cnt,
            signature[:16],
        )
    return counts


# ---------------------------------------------------------------------------
# Public Entrypoint: decode_transaction
# ---------------------------------------------------------------------------


def decode_transaction(
    tx: dict[str, Any],
    *,
    signature: str | None = None,
    slot: int | None = None,
    tx_index: int | None = None,
    block_time: int | datetime | None = None,
    received_at: datetime | None = None,
    sol_price: float | SolPriceQuote | SolPriceProvider | None = None,
    commitment: str = "confirmed",
    pool_allowlist: set[str] | frozenset[str] | None = None,
) -> DecodeResult:
    """Decode all executed swaps from a single Solana transaction dict.

    Pure function (no DB or network I/O). Excludes failed transactions, counts
    and logs unsupported DEX programs, and returns events deterministically
    ordered by ``(slot, tx_index, instruction_index, event_index)``.
    """
    result = DecodeResult()
    if not tx:
        return result

    meta = tx.get("meta") or {}
    if meta.get("err") is not None:
        result.skipped_failed = True
        return result

    sig = _extract_signature(tx, signature)
    tx_slot = int(slot if slot is not None else (tx.get("slot") or 0))
    tx_idx = int(tx_index if tx_index is not None else (tx.get("tx_index") or 0))

    raw_bt = block_time if block_time is not None else tx.get("blockTime")
    if isinstance(raw_bt, datetime):
        bt_dt: datetime | None = (
            raw_bt if raw_bt.tzinfo is not None else raw_bt.replace(tzinfo=timezone.utc)
        )
    elif isinstance(raw_bt, (int, float)) and raw_bt > 0:
        bt_dt = datetime.fromtimestamp(float(raw_bt), tz=timezone.utc)
    else:
        bt_dt = None

    recv_dt = received_at or datetime.now(timezone.utc)
    if recv_dt.tzinfo is None:
        recv_dt = recv_dt.replace(tzinfo=timezone.utc)

    account_keys = _extract_account_keys(tx)
    if not account_keys:
        return result

    message = (tx.get("transaction") or {}).get("message") or {}
    top_ixs: list[dict[str, Any]] = list(message.get("instructions") or [])
    inner_by_ix: dict[int, list[dict[str, Any]]] = {}
    for grp in meta.get("innerInstructions") or []:
        idx = int(grp.get("index", 0))
        inner_by_ix[idx] = list(grp.get("instructions") or [])

    # Track out-of-scope DEX programs explicitly (never silently dropped)
    result.unsupported_programs = _count_unsupported_programs(
        top_ixs, inner_by_ix, account_keys, sig
    )

    mint_decimals, account_to_mint, _vault_bals = _extract_decimals_and_vaults(meta, account_keys)
    event_counters: dict[int, int] = {}
    decoded: list[SwapEvent] = []

    # 1. CPI events (PumpSwap & Meteora DLMM) across inner instructions in deterministic order
    for ix_idx in sorted(inner_by_ix.keys()):
        inner_ixs = inner_by_ix[ix_idx]
        top_ix = top_ixs[ix_idx] if 0 <= ix_idx < len(top_ixs) else None
        for inner_pos, ix in enumerate(inner_ixs):
            prog = _ix_program_id(ix, account_keys)
            if prog not in (PUMPSWAP_PROGRAM_ID, METEORA_DLMM_PROGRAM_ID):
                continue
            raw = _decode_ix_data(ix)
            if len(raw) < 16 or not raw.startswith(ANCHOR_EVENT_IX_TAG):
                continue
            disc = raw[8:16]
            payload = raw[16:]

            ev: SwapEvent | None = None
            if prog == PUMPSWAP_PROGRAM_ID and disc in (
                PUMPSWAP_BUY_EVENT_DISC,
                PUMPSWAP_SELL_EVENT_DISC,
            ):
                ev_idx = event_counters.get(ix_idx, 0)
                ev = _decode_pumpswap_cpi_event(
                    payload,
                    is_buy=(disc == PUMPSWAP_BUY_EVENT_DISC),
                    signature=sig,
                    slot=tx_slot,
                    tx_index=tx_idx,
                    instruction_index=ix_idx,
                    event_index=ev_idx,
                    block_time=bt_dt,
                    received_at=recv_dt,
                    commitment=commitment,
                    top_ix=top_ix,
                    inner_ixs=inner_ixs,
                    cpi_inner_pos=inner_pos,
                    account_keys=account_keys,
                    meta=meta,
                    mint_decimals=mint_decimals,
                    sol_price=sol_price,
                )
                if ev is not None:
                    event_counters[ix_idx] = ev_idx + 1
            elif prog == METEORA_DLMM_PROGRAM_ID and disc == METEORA_DLMM_SWAP_EVENT_DISC:
                ev_idx = event_counters.get(ix_idx, 0)
                ev = _decode_meteora_dlmm_cpi_event(
                    payload,
                    signature=sig,
                    slot=tx_slot,
                    tx_index=tx_idx,
                    instruction_index=ix_idx,
                    event_index=ev_idx,
                    block_time=bt_dt,
                    received_at=recv_dt,
                    commitment=commitment,
                    top_ix=top_ix,
                    inner_ixs=inner_ixs,
                    cpi_inner_pos=inner_pos,
                    account_keys=account_keys,
                    account_to_mint=account_to_mint,
                    mint_decimals=mint_decimals,
                    sol_price=sol_price,
                )
                if ev is not None:
                    event_counters[ix_idx] = ev_idx + 1

            if ev is not None:
                decoded.append(ev)

    # 2. Log events (Raydium CPMM) attributed via Solana program call stack
    cpmm_events = _decode_raydium_cpmm_events(
        signature=sig,
        slot=tx_slot,
        tx_index=tx_idx,
        block_time=bt_dt,
        received_at=recv_dt,
        commitment=commitment,
        top_ixs=top_ixs,
        inner_by_ix=inner_by_ix,
        account_keys=account_keys,
        meta=meta,
        mint_decimals=mint_decimals,
        sol_price=sol_price,
        event_counters=event_counters,
    )
    decoded.extend(cpmm_events)

    if pool_allowlist is not None:
        decoded = [ev for ev in decoded if ev.pool_address in pool_allowlist]

    result.events = sort_swap_events(decoded)
    return result


# ---------------------------------------------------------------------------
# Minimal Protobuf Adapter for Yellowstone gRPC SubscribeUpdateTransaction
# ---------------------------------------------------------------------------


def _pb_read_varint(b: bytes, i: int) -> tuple[int, int]:
    n = shift = 0
    while True:
        c = b[i]
        i += 1
        n |= (c & 0x7F) << shift
        shift += 7
        if not (c & 0x80):
            return n, i


def _pb_fields(b: bytes) -> list[tuple[int, int, int | bytes]]:
    i = 0
    end = len(b)
    out: list[tuple[int, int, int | bytes]] = []
    while i < end:
        key, i = _pb_read_varint(b, i)
        fnum, wire = key >> 3, key & 7
        if wire == 0:
            val, i = _pb_read_varint(b, i)
            out.append((fnum, wire, val))
        elif wire == 1:
            out.append((fnum, wire, b[i : i + 8]))
            i += 8
        elif wire == 2:
            ln, i = _pb_read_varint(b, i)
            out.append((fnum, wire, b[i : i + ln]))
            i += ln
        elif wire == 5:
            out.append((fnum, wire, b[i : i + 4]))
            i += 4
        else:
            break
    return out


def _pb_parse_compiled_ix(b: bytes) -> dict[str, Any]:
    prog_idx = 0
    accounts: list[int] = []
    data = b""
    for f, w, v in _pb_fields(b):
        if f == 1 and w == 0:
            prog_idx = int(v)
        elif f == 2 and w == 2 and isinstance(v, bytes):
            accounts = list(v)
        elif f == 3 and w == 2 and isinstance(v, bytes):
            data = v
    return {"programIdIndex": prog_idx, "accounts": accounts, "data": data}


def _pb_parse_token_balance(b: bytes) -> dict[str, Any]:
    acc_idx = 0
    mint = ""
    owner = ""
    amount = "0"
    decimals = 0
    for f, w, v in _pb_fields(b):
        if f == 1 and w == 0:
            acc_idx = int(v)
        elif f == 2 and w == 2 and isinstance(v, bytes):
            mint = v.decode("utf-8", errors="ignore")
        elif f == 3 and w == 2 and isinstance(v, bytes):
            for uf, uw, uv in _pb_fields(v):
                if uf == 2 and uw == 0:
                    decimals = int(uv)
                elif uf == 3 and uw == 2 and isinstance(uv, bytes):
                    amount = uv.decode("utf-8", errors="ignore")
        elif f == 4 and w == 2 and isinstance(v, bytes):
            owner = v.decode("utf-8", errors="ignore")
    return {
        "accountIndex": acc_idx,
        "mint": mint,
        "owner": owner,
        "uiTokenAmount": {"amount": amount, "decimals": decimals},
    }


def yellowstone_tx_to_dict(
    update_tx_bytes: bytes,
    *,
    block_time: int | None = None,
) -> dict[str, Any]:
    """Convert raw Yellowstone ``SubscribeUpdateTransaction`` protobuf bytes into
    the same normalized dict shape accepted by :func:`decode_transaction`.
    """
    slot = 0
    sig = ""
    tx_index = 0
    account_keys: list[str] = []
    instructions: list[dict[str, Any]] = []
    err_present = False
    inner_instructions: list[dict[str, Any]] = []
    log_messages: list[str] = []
    pre_token_balances: list[dict[str, Any]] = []
    post_token_balances: list[dict[str, Any]] = []
    loaded_writable: list[str] = []
    loaded_readonly: list[str] = []

    tx_info_bytes = b""
    for f, w, v in _pb_fields(update_tx_bytes):
        if f == 1 and w == 2 and isinstance(v, bytes):
            tx_info_bytes = v
        elif f == 2 and w == 0:
            slot = int(v)

    tx_bytes = b""
    meta_bytes = b""
    for f, w, v in _pb_fields(tx_info_bytes):
        if f == 1 and w == 2 and isinstance(v, bytes):
            sig = b58encode(v)
        elif f == 3 and w == 2 and isinstance(v, bytes):
            tx_bytes = v
        elif f == 4 and w == 2 and isinstance(v, bytes):
            meta_bytes = v
        elif f == 5 and w == 0:
            tx_index = int(v)

    # solana.storage.ConfirmedBlock.Transaction -> field 2 = Message
    for f, w, v in _pb_fields(tx_bytes):
        if f == 2 and w == 2 and isinstance(v, bytes):
            for mf, mw, mv in _pb_fields(v):
                if mf == 2 and mw == 2 and isinstance(mv, bytes):
                    account_keys.append(b58encode(mv))
                elif mf == 4 and mw == 2 and isinstance(mv, bytes):
                    instructions.append(_pb_parse_compiled_ix(mv))

    # solana.storage.ConfirmedBlock.TransactionStatusMeta
    for f, w, v in _pb_fields(meta_bytes):
        if f == 1 and w == 2 and isinstance(v, bytes) and len(v) > 0:
            err_present = True
        elif f == 5 and w == 2 and isinstance(v, bytes):
            grp_idx = 0
            grp_ixs: list[dict[str, Any]] = []
            for gf, gw, gv in _pb_fields(v):
                if gf == 1 and gw == 0:
                    grp_idx = int(gv)
                elif gf == 2 and gw == 2 and isinstance(gv, bytes):
                    grp_ixs.append(_pb_parse_compiled_ix(gv))
            inner_instructions.append({"index": grp_idx, "instructions": grp_ixs})
        elif f == 6 and w == 2 and isinstance(v, bytes):
            log_messages.append(v.decode("utf-8", errors="replace"))
        elif f == 8 and w == 2 and isinstance(v, bytes):
            pre_token_balances.append(_pb_parse_token_balance(v))
        elif f == 9 and w == 2 and isinstance(v, bytes):
            post_token_balances.append(_pb_parse_token_balance(v))
        elif f == 12 and w == 2 and isinstance(v, bytes):
            loaded_writable.append(b58encode(v))
        elif f == 13 and w == 2 and isinstance(v, bytes):
            loaded_readonly.append(b58encode(v))

    return {
        "slot": slot,
        "tx_index": tx_index,
        "blockTime": block_time,
        "transaction": {
            "signatures": [sig] if sig else [],
            "message": {
                "accountKeys": account_keys,
                "instructions": instructions,
            },
        },
        "meta": {
            "err": {"failed": True} if err_present else None,
            "innerInstructions": inner_instructions,
            "logMessages": log_messages,
            "preTokenBalances": pre_token_balances,
            "postTokenBalances": post_token_balances,
            "loadedAddresses": {
                "writable": loaded_writable,
                "readonly": loaded_readonly,
            },
        },
    }
