"""Tests for packages/narrative normalization and canonical token disambiguation."""
from __future__ import annotations

from packages.narrative.analyzer import (
    NarrativeCandidate,
    disambiguate_canonical_tokens,
    fuzzy_name_ratio,
    normalize_symbol,
    normalize_text,
)


def test_normalization_strips_zero_width_and_urls():
    raw = "Check\u200b $MEME https://t.co/abc @whale #pump"
    assert normalize_text(raw) == "Check"
    assert normalize_symbol("m\u200be\u200dme") == "MEME"
    assert fuzzy_name_ratio("Doge Cat", "doge cat!") > 0.90


def test_canonical_disambiguation_requires_lead_and_min_score():
    t0 = 1_700_000_000.0
    real = NarrativeCandidate(
        mint="MintReal",
        symbol="CAT",
        name="Viral Cat",
        mint_created_ts=t0,
        liquidity_usd=120_000,
        volume_1h_usd=300_000,
        unique_buyers_ratio=0.9,
        link_direction="bidirectional",
    )
    copycat = NarrativeCandidate(
        mint="MintCopy",
        symbol="CAT",
        name="Viral Cat",
        mint_created_ts=t0 + 7200,
        liquidity_usd=50_000,
        volume_1h_usd=80_000,
        unique_buyers_ratio=0.4,
        link_direction="one_way",
    )
    res = disambiguate_canonical_tokens([copycat, real])
    assert res[0]["mint"] == "MintReal"
    assert res[0]["is_canonical"] is True
    assert res[1]["is_canonical"] is False
