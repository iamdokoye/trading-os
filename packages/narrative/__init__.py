"""Narrative Engine package per docs/NARRATIVE_SPEC.md."""
from .analyzer import (
    NarrativeCandidate,
    disambiguate_canonical_tokens,
    fuzzy_name_ratio,
    normalize_symbol,
    normalize_text,
)

__all__ = [
    "NarrativeCandidate",
    "disambiguate_canonical_tokens",
    "fuzzy_name_ratio",
    "normalize_symbol",
    "normalize_text",
]
