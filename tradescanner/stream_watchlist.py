"""User-configured interface filters for dynamic Schwab Level One subscriptions.

No discovery thresholds are imposed here. The browser's active radar filters are
the only criteria used to decide which symbols enter the live watchlist.
"""
from __future__ import annotations

import math
import os
import threading
import time
from typing import Any

_LOCK = threading.RLock()
_CANDIDATES: dict[str, dict[str, Any]] = {}


def _number(value: Any) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    result = float(value)
    return result if math.isfinite(result) else None


def normalize_interface_filters(raw: Any) -> dict[str, Any]:
    """Keep only supported, finite user-selected filter values; never add defaults."""
    source = raw if isinstance(raw, dict) else {}
    result: dict[str, Any] = {}
    for key in (
        "price_min", "price_max", "gap_min", "gap_max", "float_min", "float_max",
        "rvol_min", "volume_min", "volume_max", "change_min", "change_max",
    ):
        value = _number(source.get(key))
        if value is not None:
            result[key] = value
    result["gap_enabled"] = source.get("gap_enabled") is True
    result["float_enabled"] = source.get("float_enabled") is True
    macd_filter = source.get("macd_filter")
    ema_filter = source.get("ema_filter")
    result["macd_filter"] = macd_filter if isinstance(macd_filter, str) and macd_filter in {"any", "positive", "negative"} else "any"
    result["ema_filter"] = ema_filter if isinstance(ema_filter, str) and ema_filter in {"any", "above", "below"} else "any"
    return result


def has_active_filters(filters: Any) -> bool:
    f = normalize_interface_filters(filters)
    numeric = any(f.get(key) is not None for key in (
        "price_min", "price_max", "rvol_min", "volume_min", "volume_max",
        "change_min", "change_max",
    ))
    gap = f["gap_enabled"] and (f.get("gap_min") is not None or f.get("gap_max") is not None)
    floating = f["float_enabled"]
    return bool(numeric or gap or floating or f["macd_filter"] != "any" or f["ema_filter"] != "any")


def candidate_reasons(
    row: dict[str, Any],
    filters: Any = None,
    *,
    skip_float: bool = False,
    skip_indicators: bool = False,
) -> list[str]:
    """Return reasons a quote does not pass the explicitly selected UI filters."""
    f = normalize_interface_filters(filters)
    reasons: list[str] = []
    if not has_active_filters(f):
        return ["no_interface_filters"]
    if row.get("quote_is_fresh") is not True:
        reasons.append("stale_quote")

    def check_range(key: str, minimum: str, maximum: str, label: str) -> None:
        value = _number(row.get(key))
        low, high = f.get(minimum), f.get(maximum)
        if low is None and high is None:
            return
        if value is None:
            reasons.append("missing_" + label)
            return
        if low is not None and value < low:
            reasons.append(label + "_below_minimum")
        if high is not None and value > high:
            reasons.append(label + "_above_maximum")

    check_range("price", "price_min", "price_max", "price")
    if f["gap_enabled"]:
        check_range("gap_pct", "gap_min", "gap_max", "gap")
    volume = row.get("premarket_volume")
    if not skip_indicators and (f.get("volume_min") is not None or f.get("volume_max") is not None):
        value = _number(volume)
        if value is None:
            reasons.append("missing_volume")
        else:
            if f.get("volume_min") is not None and value < f["volume_min"]:
                reasons.append("volume_below_minimum")
            if f.get("volume_max") is not None and value > f["volume_max"]:
                reasons.append("volume_above_maximum")
    check_range("change_pct", "change_min", "change_max", "change")
    if f["float_enabled"] and not skip_float:
        value = _number(row.get("float_shares"))
        if value is None:
            reasons.append("missing_float")
        else:
            if f.get("float_min") is not None and value < f["float_min"]:
                reasons.append("float_below_minimum")
            if f.get("float_max") is not None and value > f["float_max"]:
                reasons.append("float_above_maximum")
    if not skip_indicators:
        if f["macd_filter"] != "any":
            value = _number(row.get("macd"))
            if value is None or (f["macd_filter"] == "positive" and value <= 0) or (f["macd_filter"] == "negative" and value >= 0):
                reasons.append("macd_filter")
        if f["ema_filter"] != "any":
            price, ema = _number(row.get("price")), _number(row.get("ema20"))
            if price is None or ema is None or (f["ema_filter"] == "above" and price <= ema) or (f["ema_filter"] == "below" and price >= ema):
                reasons.append("ema_filter")
    if not skip_indicators and f.get("rvol_min") is not None:
        value = _number(row.get("rvol"))
        if value is None or value < f["rvol_min"]:
            reasons.append("rvol_below_minimum_or_missing")
    return reasons


def _rank(row: dict[str, Any]) -> tuple[float, float, float, float]:
    def number(key: str) -> float:
        value = _number(row.get(key))
        return value if value is not None else float("-inf")
    return (number("change_pct"), number("gap_pct"), number("volume"), number("rvol"))


def refresh_stream_candidates(
    rows: list[dict[str, Any]],
    filters: Any = None,
    now: float | None = None,
) -> dict[str, int]:
    """Refresh only symbols passing the browser's active filters; empty filters mean no stream list."""
    current = time.time() if now is None else float(now)
    f = normalize_interface_filters(filters)
    if not has_active_filters(f):
        with _LOCK:
            removed = len(_CANDIDATES)
            _CANDIDATES.clear()
        return {"qualified": 0, "active_candidates": 0, "candidate_pool": 0, "expired": removed}

    grace = 300
    try:
        grace = min(300, max(60, int(os.getenv("TRADESCANNER_WATCH_GRACE_SECONDS", "300")))))
    except (TypeError, ValueError):
        pass
    updated = 0
    with _LOCK:
        for row in rows:
            if not isinstance(row, dict):
                continue
            symbol = row.get("symbol")
            if not isinstance(symbol, str) or not symbol.strip():
                continue
            symbol = symbol.strip().upper()
            if candidate_reasons(row, f):
                _CANDIDATES.pop(symbol, None)
                continue
            _CANDIDATES[symbol] = {"row": dict(row), "qualified_at": current, "rank": _rank(row)}
            updated += 1
        expired = [symbol for symbol, item in _CANDIDATES.items() if current - float(item["qualified_at"]) > grace]
        for symbol in expired:
            _CANDIDATES.pop(symbol, None)
        maximum = 500
        try:
            maximum = min(500, max(1, int(os.getenv("TRADESCANNER_STREAM_MAX_SYMBOLS", "500"))))
        except (TypeError, ValueError):
            pass
        return {
            "qualified": updated,
            "active_candidates": min(len(_CANDIDATES), maximum),
            "candidate_pool": len(_CANDIDATES),
            "expired": len(expired),
        }


def get_stream_watchlist(now: float | None = None) -> list[str]:
    current = time.time() if now is None else float(now)
    grace = 300
    try:
        grace = min(7200, max(60, int(os.getenv("TRADESCANNER_WATCH_GRACE_SECONDS", "300")))))
    except (TypeError, ValueError):
        pass
    maximum = 500
    try:
        maximum = min(500, max(1, int(os.getenv("TRADESCANNER_STREAM_MAX_SYMBOLS", "500"))))
    except (TypeError, ValueError):
        pass
    with _LOCK:
        expired = [symbol for symbol, item in _CANDIDATES.items() if current - float(item["qualified_at"]) > grace]
        for symbol in expired:
            _CANDIDATES.pop(symbol, None)
        ordered = sorted(_CANDIDATES.items(), key=lambda item: (item[1]["rank"], item[1]["qualified_at"]), reverse=True)
        return [symbol for symbol, _item in ordered[:maximum]]


def reset_stream_candidates() -> None:
    with _LOCK:
        _CANDIDATES.clear()
