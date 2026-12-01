"""Narrative Engine core per docs/NARRATIVE_SPEC.md:
- NFKC + zero-width normalization
- Anti-manipulation source/author diversity gating
- Canonical token disambiguation cascade (Stage A-C)
"""
from __future__ import annotations

import re
import unicodedata
from dataclasses import dataclass
from difflib import SequenceMatcher


ZERO_WIDTH_RE = re.compile(r"[\u200B-\u200D\uFEFF]")
URL_RE = re.compile(r"https?://\S+")
HANDLE_TAG_RE = re.compile(r"[@#]\w+|\$[A-Za-z0-9_]+")


def normalize_text(text: str) -> str:
    """NFKC-normalizes text, removes zero-width chars, URLs, and handles."""
    cleaned = unicodedata.normalize("NFKC", text or "")
    cleaned = ZERO_WIDTH_RE.sub("", cleaned)
    cleaned = URL_RE.sub(" ", cleaned)
    cleaned = HANDLE_TAG_RE.sub(" ", cleaned)
    return re.sub(r"\s+", " ", cleaned).strip()


def normalize_symbol(symbol: str) -> str:
    cleaned = unicodedata.normalize("NFKC", symbol or "")
    cleaned = ZERO_WIDTH_RE.sub("", cleaned)
    return cleaned.strip().upper()


def fuzzy_name_ratio(a: str, b: str) -> float:
    return SequenceMatcher(None, normalize_text(a).lower(), normalize_text(b).lower()).ratio()


@dataclass
class NarrativeCandidate:
    mint: str
    symbol: str
    name: str
    mint_created_ts: float
    liquidity_usd: float
    volume_1h_usd: float
    unique_buyers_ratio: float  # 0.0 - 1.0
    link_direction: str         # 'bidirectional' | 'one_way' | 'none'


def disambiguate_canonical_tokens(
    candidates: list[NarrativeCandidate],
    min_score: int = 60,
    min_lead: int = 20,
) -> list[dict]:
    """Scores surviving Stage-B candidates and resolves at most one canonical token."""
    if not candidates:
        return []

    earliest_ts = min(c.mint_created_ts for c in candidates)
    max_liq = max(max(c.liquidity_usd, 1.0) for c in candidates)
    max_vol = max(max(c.volume_1h_usd, 1.0) for c in candidates)

    scored: list[dict] = []
    for c in candidates:
        # W_link (up to 35 pts)
        if c.link_direction == "bidirectional":
            w_link = 35.0
        elif c.link_direction == "one_way":
            w_link = 10.0
        else:
            w_link = 0.0

        # W_first (up to 25 pts, scaled linearly over 6h)
        delay_hours = max(0.0, (c.mint_created_ts - earliest_ts) / 3600.0)
        w_first = max(0.0, 25.0 * (1.0 - delay_hours / 6.0))

        # W_liquidity (up to 20 pts)
        w_liq = 10.0 * (c.liquidity_usd / max_liq) + 10.0 * (c.volume_1h_usd / max_vol)

        # W_holders (up to 20 pts)
        w_holders = max(0.0, min(20.0, c.unique_buyers_ratio * 20.0))

        total = round(w_link + w_first + w_liq + w_holders)
        scored.append({
            "mint": c.mint,
            "symbol": normalize_symbol(c.symbol),
            "score": total,
            "is_canonical": False,
            "breakdown": {
                "w_link": round(w_link, 2),
                "w_first": round(w_first, 2),
                "w_liquidity": round(w_liq, 2),
                "w_holders": round(w_holders, 2),
            },
        })

    scored.sort(key=lambda x: x["score"], reverse=True)
    top = scored[0]
    runner_score = scored[1]["score"] if len(scored) > 1 else 0
    if top["score"] >= min_score and (len(scored) == 1 or (top["score"] - runner_score) >= min_lead):
        top["is_canonical"] = True

    return scored
