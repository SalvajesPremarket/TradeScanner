"""Bounded in-process watchlist for dynamic Schwab Level One subscriptions.

The REST scanner refreshes this list as it sweeps the symbol universe. Symbols
remain eligible for a grace period after their last qualifying observation so
a single missed REST cycle does not churn the streaming subscription.
"""
from __future__ import annotations

import math
import os
import threading
import time
from typing import Any

_LOCK = threading.RLock()
_CANDIDATES: dict[str, dict[str, Any]] = {}


def _float_env(name: str, default: float, minimum: float, maximum: float) -> float:
    try:
        value = float(os.getenv(name, str(default)))
        if not math.isfinite(value):
            raise ValueError
        return min(maximum, max(minimum, value))
    except (TypeError, ValueError):
        return default


def _int_env(name: str, default: int, minimum: int, maximum: int) -> int:
    try:
        return min(maximum, max(minimum, int(os.getenv(name, str(default)))))
    except (TypeError, ValueError):
        return default


def candidate_reasons(row: dict[str, Any]) -> list[str]:
    """Return disqualifying reasons using conservative small-cap radar defaults."""
    reasons: list[str] = []
    if row.get("quote_is_fresh") is not True:
        reasons.append("stale_quote")
    values: dict[str, float] = {}
    for key in ("price", "gap_pct", "change_pct", "volume", "float_shares"):
        value = row.get(key)
        if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(float(value)):
            reasons.append("missing_" + key)
        else:
            values[key] = float(value)

    if "price" in values and not (
        _float_env("TRADESCANNER_WATCH_PRICE_MIN", 1.0, 0.01, 100000.0)
        <= values["price"]
        <= _float_env("TRADESCANNER_WATCH_PRICE_MAX", 20.0, 0.01, 100000.0)
    ):
        reasons.append("price_outside_range")
    if "gap_pct" in values and values["gap_pct"] < _float_env("TRADESCANNER_WATCH_GAP_MIN_PCT", 2.0, -100.0, 1000.0):
        reasons.append("gap_below_minimum")
    if "change_pct" in values and values["change_pct"] < _float_env("TRADESCANNER_WATCH_CHANGE_MIN_PCT", 0.0, -100.0, 1000.0):
        reasons.append("change_below_minimum")
    if "volume" in values and values["volume"] < _float_env("TRADESCANNER_WATCH_VOLUME_MIN", 750000.0, 0.0, 1e12):
        reasons.append("volume_below_minimum")
    if "float_shares" in values and not (
        0 < values["float_shares"] <= _float_env("TRADESCANNER_WATCH_FLOAT_MAX", 50000000.0, 1.0, 1e13)
    ):
        reasons.append("float_outside_range")
    return reasons


def _rank(row: dict[str, Any]) -> tuple[float, float, float, float]:
    def number(key: str) -> float:
        value = row.get(key)
        return float(value) if isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(float(value)) else float("-inf")
    return (number("change_pct"), number("gap_pct"), number("volume"), number("rvol"))


def refresh_stream_candidates(rows: list[dict[str, Any]], now: float | None = None) -> dict[str, int]:
    """Refresh passing candidates and expire names that have been out for 15 minutes."""
    current = time.time() if now is None else float(now)
    grace = _int_env("TRADESCANNER_WATCH_GRACE_SECONDS", 900, 60, 7200)
    updated = 0
    with _LOCK:
        for row in rows:
            if not isinstance(row, dict):
                continue
            symbol = row.get("symbol")
            if not isinstance(symbol, str) or not symbol.strip():
                continue
            symbol = symbol.strip().upper()
            if candidate_reasons(row):
                continue
            _CANDIDATES[symbol] = {"row": dict(row), "qualified_at": current, "rank": _rank(row)}
            updated += 1
        expired = [
            symbol for symbol, item in _CANDIDATES.items()
            if current - float(item["qualified_at"]) > grace
        ]
        for symbol in expired:
            _CANDIDATES.pop(symbol, None)
        maximum = _int_env("TRADESCANNER_STREAM_MAX_SYMBOLS", 500, 1, 500)
        ordered = sorted(_CANDIDATES.items(), key=lambda item: (item[1]["rank"], item[1]["qualified_at"]), reverse=True)
        overflow = [symbol for symbol, _item in ordered[maximum:]]
        # Keep overflow candidates in the pool for later promotion, but never
        # return more than the provider subscription cap.
        return {
            "qualified": updated,
            "active_candidates": min(len(_CANDIDATES), maximum),
            "candidate_pool": len(_CANDIDATES),
            "expired": len(expired),
        }


def get_stream_watchlist(now: float | None = None) -> list[str]:
    """Return the highest-ranked, unexpired symbols, capped at Schwab's 500-symbol limit."""
    current = time.time() if now is None else float(now)
    grace = _int_env("TRADESCANNER_WATCH_GRACE_SECONDS", 900, 60, 7200)
    maximum = _int_env("TRADESCANNER_STREAM_MAX_SYMBOLS", 500, 1, 500)
    with _LOCK:
        expired = [
            symbol for symbol, item in _CANDIDATES.items()
            if current - float(item["qualified_at"]) > grace
        ]
        for symbol in expired:
            _CANDIDATES.pop(symbol, None)
        ordered = sorted(_CANDIDATES.items(), key=lambda item: (item[1]["rank"], item[1]["qualified_at"]), reverse=True)
        return [symbol for symbol, _item in ordered[:maximum]]


def reset_stream_candidates() -> None:
    """Test helper; never called by application startup."""
    with _LOCK:
        _CANDIDATES.clear()
