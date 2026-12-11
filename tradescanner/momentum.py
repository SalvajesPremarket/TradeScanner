"""Safe, provider-agnostic implementation of the user's Momentum premarket scan.

This module never invents missing market context. It returns explicit rejection reasons
when average daily volume, float, or fresh headlines are unavailable.
"""
from __future__ import annotations

from datetime import datetime, timedelta, time as dtime
from math import isfinite
from zoneinfo import ZoneInfo
from typing import Any

STRATEGY_NAME = "Momentum"
ET = ZoneInfo("America/New_York")
CONFIG: dict[str, Any] = {
    "timezone": "America/New_York",
    "session_start": dtime(4, 0),
    "session_end": dtime(9, 30),
    "price_min": 1.0,
    "price_max": 20.0,
    "gap_min_pct": 5.0,
    "rvol_min": 5.0,
    "float_max": 20_000_000,
    "volume_min": 60_000,
    "ema_period": 20,
    "max_first_candles": 1,
    "macd_fast": 12,
    "macd_slow": 26,
    "macd_signal": 9,
    "macd_require_above_signal": False,
    "macd_require_positive_histogram": False,
    "timeframe": "1m",
    "news_required": True,
    "news_max_age_hours": 16,
    "news_require_keyword": False,
    "min_bars": 35,
}
CATALYSTS = {
    "earnings": ("earnings", "quarter", "q1", "q2", "q3", "q4", "revenue", "eps", "guidance", "resultados", "ganancias", "trimestre"),
    "fda": ("fda", "phase", "trial", "approval", "approves", "clearance", "nda", "bla", "aprobacion", "aprobación", "ensayo"),
    "contrato": ("contract", "award", "government", "department of", "pentagon", "dod", "contrato", "gobierno"),
    "fusion": ("merger", "acquisition", "acquire", "acquires", "buyout", "takeover", "fusion", "fusión", "adquisicion", "adquisición"),
    "alianza": ("partnership", "partners", "collaboration", "agreement", "alliance", "alianza", "acuerdo", "asociacion", "asociación"),
}


def _ema(values: list[float], period: int) -> list[float]:
    alpha = 2.0 / (period + 1)
    result: list[float] = []
    for value in values:
        result.append(value if not result else alpha * value + (1 - alpha) * result[-1])
    return result


def _classify_news(headline: str) -> str | None:
    lowered = headline.lower()
    return next((category for category, words in CATALYSTS.items() if any(word in lowered for word in words)), None)


def quote_only_checks(
    ctx: dict[str, Any],
    cfg: dict[str, Any] | None = None,
) -> dict[str, tuple[bool, Any, str]]:
    """Cheap quote-side JeanLong checks; lets the engine avoid needless OHLCV reads."""
    config = {**CONFIG, **(cfg or {})}
    stamp = ctx.get("quote_time_ms")
    quote_time = None
    if isinstance(stamp, (int, float)) and not isinstance(stamp, bool) and isfinite(float(stamp)) and stamp > 0:
        quote_time = datetime.fromtimestamp(float(stamp) / 1000, ET)

    checks: dict[str, tuple[bool, Any, str]] = {}
    if quote_time is None:
        checks["hora"] = (False, None, "sin timestamp válido de cotización")
    else:
        local_time = quote_time.timetz().replace(tzinfo=None)
        checks["hora"] = (
            config["session_start"] <= local_time < config["session_end"],
            local_time.strftime("%H:%M"),
            f"fuera de {config['session_start'].strftime('%H:%M')}-{config['session_end'].strftime('%H:%M')} ET",
        )

    price_value = ctx.get("quote_price")
    price = (
        float(price_value)
        if isinstance(price_value, (int, float))
        and not isinstance(price_value, bool)
        and isfinite(float(price_value))
        and float(price_value) > 0
        else None
    )
    checks["precio"] = (
        price is not None and config["price_min"] <= price <= config["price_max"],
        round(price, 4) if price is not None else None,
        f"precio fuera de ${config['price_min']}-${config['price_max']}",
    )

    previous_close = ctx.get("prev_close")
    gap = (
        (price - float(previous_close)) / float(previous_close) * 100
        if price is not None
        and isinstance(previous_close, (int, float))
        and not isinstance(previous_close, bool)
        and isfinite(float(previous_close))
        and previous_close > 0
        else None
    )
    checks["gap_pct"] = (
        gap is not None and gap >= config["gap_min_pct"],
        round(gap, 2) if gap is not None else None,
        "sin cierre anterior" if gap is None else f"gap < {config['gap_min_pct']}%",
    )

    volume = ctx.get("current_volume")
    if isinstance(volume, (int, float)) and not isinstance(volume, bool) and isfinite(float(volume)) and volume >= 0:
        checks["volumen_minimo"] = (
            float(volume) >= config["volume_min"],
            int(volume),
            f"volumen < {config['volume_min']:,}",
        )

    float_shares = ctx.get("float_shares")
    float_ok = (
        isinstance(float_shares, (int, float))
        and not isinstance(float_shares, bool)
        and isfinite(float(float_shares))
        and 0 < float_shares < config["float_max"]
    )
    checks["float"] = (
        float_ok,
        int(float_shares) if float_ok else None,
        "float desconocido"
        if not isinstance(float_shares, (int, float)) or not float_shares
        else f"float >= {config['float_max']:,}",
    )
    return checks


def scan(candles: list[dict[str, Any]] | None, ctx: dict[str, Any], cfg: dict[str, Any] | None = None) -> dict[str, Any]:
    config = {**CONFIG, **(cfg or {})}
    out: dict[str, Any] = {"passed": False, "strategy": STRATEGY_NAME, "symbol": ctx.get("symbol"), "metrics": {}, "reasons": []}
    try:
        if not isinstance(candles, list) or len(candles) < int(config["min_bars"]):
            out["reasons"].append("velas: pocas velas OHLCV para EMA20/MACD")
            return out
        valid = []
        for candle in candles:
            try:
                stamp = candle.get("candle_time_ms")
                candle_open = float(candle["open"])
                close = float(candle["close"])
                volume = float(candle["volume"])
                if stamp is None or not isfinite(candle_open) or candle_open <= 0 or not isfinite(close) or close <= 0 or not isfinite(volume) or volume < 0:
                    continue
                ts = datetime.fromtimestamp(float(stamp) / 1000, ET)
                valid.append((ts, candle_open, close, volume))
            except (KeyError, TypeError, ValueError, OverflowError, OSError):
                continue
        valid.sort(key=lambda item: item[0])
        # Current quote fields are authoritative. Never calculate an entry from
        # yesterday's last candle or from a candle later than the observed quote.
        quote_time_ms = ctx.get("quote_time_ms")
        quote_time = valid[-1][0]
        premarket_quote = False
        if isinstance(quote_time_ms, (int, float)) and not isinstance(quote_time_ms, bool) and isfinite(float(quote_time_ms)) and quote_time_ms > 0:
            quote_time = datetime.fromtimestamp(float(quote_time_ms) / 1000, ET)
            quote_minute = int(float(quote_time_ms) // 60000)
            premarket_quote = quote_time.hour * 60 + quote_time.minute < 9 * 60 + 30
            # Only use completed candles. Before the opening bell, the live Schwab
            # quote is the current observation; a same-minute OHLCV candle may not
            # exist yet and must not be fabricated.
            if premarket_quote:
                valid = [item for item in valid if int(item[0].timestamp() * 1000 // 60000) < quote_minute]
                if not valid:
                    out["metrics"]["quote_time"] = quote_time.isoformat()
                    out["reasons"].append("velas: no hay histórico completo anterior a la cotización premarket")
                    return out
                if quote_time - valid[-1][0] > timedelta(days=4):
                    out["metrics"]["vela_ultimo_timestamp"] = valid[-1][0].isoformat()
                    out["metrics"]["quote_time"] = quote_time.isoformat()
                    out["reasons"].append("velas: histórico intradía demasiado antiguo para evaluar premarket")
                    return out
            else:
                valid = [item for item in valid if int(item[0].timestamp() * 1000 // 60000) <= quote_minute]
                if not valid or int(valid[-1][0].timestamp() * 1000 // 60000) != quote_minute:
                    out["metrics"]["vela_ultimo_timestamp"] = valid[-1][0].isoformat() if valid else None
                    out["metrics"]["quote_time"] = quote_time.isoformat()
                    out["reasons"].append("velas: falta la vela de 1 minuto correspondiente a la cotización actual")
                    return out
        if len(valid) < int(config["min_bars"]):
            out["reasons"].append("velas: historial válido insuficiente")
            return out
        last_ts, candle_open, candle_price, _ = valid[-1]
        quote_price = ctx.get("quote_price")
        price = float(quote_price) if isinstance(quote_price, (int, float)) and not isinstance(quote_price, bool) and isfinite(float(quote_price)) and float(quote_price) > 0 else candle_price
        local_today = quote_time.date()
        current_volume = ctx.get("current_volume")
        if isinstance(current_volume, (int, float)) and not isinstance(current_volume, bool) and isfinite(float(current_volume)) and float(current_volume) >= 0:
            today_volume = float(current_volume)
        else:
            today_volume = sum(volume for ts, _, _, volume in valid if ts.date() == local_today)
        closes = [close for _, _, close, _ in valid]
        ema20 = _ema(closes, int(config["ema_period"]))
        macd_line = [a - b for a, b in zip(_ema(closes, int(config["macd_fast"])), _ema(closes, int(config["macd_slow"])))]
        macd_signal = _ema(macd_line, int(config["macd_signal"]))
        # Session eligibility must use the timestamp of the current observed quote,
        # not the timestamp of the newest historical candle (which may be stale).
        quote_context = {
            **ctx,
            "quote_time_ms": int(quote_time.timestamp() * 1000),
            "quote_price": price,
            "current_volume": today_volume,
        }
        checks = quote_only_checks(quote_context, config)
        # Use true time-of-day relative volume, not today's volume divided by a
        # full-session daily average (misleading during premarket).
        rvol_value = ctx.get("rvol")
        rvol = (
            float(rvol_value)
            if isinstance(rvol_value, (int, float))
            and not isinstance(rvol_value, bool)
            and isfinite(float(rvol_value))
            and float(rvol_value) >= 0
            else None
        )
        checks["rvol"] = (
            rvol is not None and rvol >= config["rvol_min"],
            round(rvol, 2) if rvol is not None else None,
            "sin sesiones intradía comparables para calcular RVol"
            if rvol is None else f"RVol < {config['rvol_min']}x",
        )
        # The latest completed 1-minute candle must be the first candle
        # closing above EMA20 after the previous candle was at/below EMA20.
        # A second consecutive candle above EMA20 is already too late.
        # During premarket, Schwab's live quote is the current observation;
        # the latest completed candle can be from the prior minute or session.
        # Use that real quote against the latest EMA instead of requiring a
        # not-yet-published OHLCV candle for the current minute.
        reference_price = price if premarket_quote else candle_price
        above_ema20 = [close > ema_value for close, ema_value in zip(closes, ema20)]
        if premarket_quote:
            first_candle_above = reference_price > ema20[-1]
            streak = 1 if first_candle_above else 0
        else:
            streak = 0
            for is_above in reversed(above_ema20):
                if not is_above:
                    break
                streak += 1
            first_candle_above = (
                len(above_ema20) >= 2
                and streak == int(config.get("max_first_candles", 1))
                and not above_ema20[-2]
            )
        checks["primera_vela_sobre_ema20"] = (
            first_candle_above,
            streak,
            "la última vela no es la primera vela cerrando por encima de EMA20"
            if not first_candle_above else "",
        )
        macd = macd_line[-1]
        macd_histogram = macd - macd_signal[-1]
        histogram_required = bool(config.get("macd_require_positive_histogram", False))
        macd_ok = (
            macd_histogram > 0 if histogram_required
            else macd > 0 and (not config["macd_require_above_signal"] or macd > macd_signal[-1])
        )
        checks["macd"] = (
            macd_ok,
            round(macd_histogram if histogram_required else macd, 5),
            "histograma MACD no positivo" if histogram_required else "MACD no positivo",
        )
        news = ctx.get("news")
        now = quote_time
        fresh_news = []
        if isinstance(news, list):
            for item in news:
                if not isinstance(item, dict) or not item.get("published_at") or not isinstance(item.get("headline"), str):
                    continue
                try:
                    published = datetime.fromisoformat(str(item["published_at"]).replace("Z", "+00:00"))
                    if published.tzinfo is None: published = published.replace(tzinfo=ET)
                    published = published.astimezone(ET)
                    if published >= now - timedelta(hours=float(config["news_max_age_hours"])):
                        category = _classify_news(item["headline"])
                        if not config["news_require_keyword"] or category:
                            fresh_news.append((published, category or "otro", item["headline"]))
                except (TypeError, ValueError, OverflowError):
                    continue
        fresh_news.sort(key=lambda item: item[0], reverse=True)
        news_value = {"categoria": fresh_news[0][1], "titular": fresh_news[0][2][:120], "published_at": fresh_news[0][0].isoformat()} if fresh_news else None
        checks["noticia"] = (bool(fresh_news) or not config["news_required"], news_value, "sin noticia fresca verificable")
        for name, (passed, value, reason) in checks.items():
            out["metrics"][name] = value
            if not passed: out["reasons"].append(f"{name}: {reason}")
        out["metrics"]["ema20"] = round(ema20[-1], 4)
        out["metrics"]["premarket_history_mode"] = premarket_quote
        out["metrics"]["ema20_reference_price"] = round(reference_price, 4)
        out["metrics"]["macd_histogram"] = round(macd_histogram, 6)
        out["metrics"]["timeframe"] = str(config.get("timeframe", "1m"))
        out["metrics"]["volumen_hoy"] = int(today_volume)
        out["metrics"]["vela_ultimo_timestamp"] = last_ts.isoformat()
        out["passed"] = not out["reasons"]
    except Exception as exc:
        out["reasons"].append("error de evaluación: " + type(exc).__name__)
    return out
