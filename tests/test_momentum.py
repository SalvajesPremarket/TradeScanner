import tempfile
import unittest
from datetime import datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

from tradescanner.candles import CandleStore
from tradescanner.momentum import _ema, quote_only_checks, scan


ET = ZoneInfo("America/New_York")


def candle_stamp(day, hour, minute):
    return int(datetime(2026, 10, day, hour, minute, tzinfo=ET).timestamp() * 1000)


class MomentumScanTests(unittest.TestCase):
    def test_quote_only_checks_keep_unchanged_jeanlong_thresholds(self):
        checks = quote_only_checks({
            "quote_time_ms": candle_stamp(30, 7, 0),
            "quote_price": 10.0,
            "prev_close": 9.0,
            "current_volume": 700_000,
            "float_shares": 50_000_000,
        }, {
            "session_start": datetime(2026, 10, 30, 4, 0, tzinfo=ET).time(),
            "session_end": datetime(2026, 10, 30, 16, 0, tzinfo=ET).time(),
            "price_min": 1.0,
            "price_max": 20.0,
            "gap_min_pct": 2.0,
            "volume_min": 750_000,
            "float_max": 50_000_000,
        })
        self.assertTrue(checks["hora"][0])
        self.assertTrue(checks["precio"][0])
        self.assertTrue(checks["gap_pct"][0])
        self.assertFalse(checks["volumen_minimo"][0])
        self.assertFalse(checks["float"][0])

    def test_candles_rvol_ema_and_macd_form_a_complete_valid_signal(self):
        with tempfile.TemporaryDirectory() as directory:
            store = CandleStore(Path(directory) / "candles.sqlite3")
            start_by_day = {
                28: datetime(2026, 10, 28, 4, 0, tzinfo=ET),
                29: datetime(2026, 10, 29, 4, 0, tzinfo=ET),
                30: datetime(2026, 10, 30, 4, 0, tzinfo=ET),
            }
            closes = [10.0 for _ in range(49)]
            closes[-1] = 10.1
            ema_before = _ema(closes[:-1], 20)[-1]
            rows = []
            for day, start in start_by_day.items():
                for index, close in enumerate(closes):
                    stamp = start + timedelta(minutes=index)
                    candle_open = close - 0.005
                    if day == 30 and index == 48:
                        candle_open = ema_before * 1.005
                    rows.append({
                        "symbol": "TEST",
                        "candle_time_ms": int(stamp.timestamp() * 1000),
                        "open": candle_open,
                        "high": max(candle_open, close) + 0.01,
                        "low": min(candle_open, close) - 0.01,
                        "close": close,
                        "volume": 2_000 if day == 30 else 1_000,
                    })
            store.save(rows)
            quote_time = start_by_day[30] + timedelta(minutes=48, seconds=30)
            quote_time_ms = int(quote_time.timestamp() * 1000)
            rvol = store.rvol("TEST", as_of_ms=quote_time_ms)
            self.assertEqual(rvol["sessions_used"], 2)
            self.assertEqual(rvol["rvol"], 2.0)
            result = scan(store.latest("TEST", limit=6000), {
                "symbol": "TEST",
                "quote_time_ms": quote_time_ms,
                "quote_price": ema_before * 1.005,
                "current_volume": 1_000_000,
                "prev_close": 9.5,
                "rvol": rvol["rvol"],
                "float_shares": 10_000_000,
                "news": [],
            }, {
                "news_required": False,
                "macd_require_positive_histogram": True,
                "timeframe": "1m",
                "rvol_min": 2.0,
                "gap_min_pct": 5.0,
            })
            self.assertTrue(result["passed"], result["reasons"])
            self.assertGreater(result["metrics"]["macd_histogram"], 0)
            self.assertEqual(result["metrics"]["primera_vela_sobre_ema20"], 1)

    def test_premarket_uses_completed_prior_session_candles_with_live_quote(self):
        candles = []
        start = datetime(2026, 10, 29, 4, 0, tzinfo=ET)
        closes = [10.0 for _ in range(40)]
        closes[-1] = 10.1
        for index, close in enumerate(closes):
            candles.append({
                "candle_time_ms": int((start + timedelta(minutes=index)).timestamp() * 1000),
                "open": close - 0.005, "high": close + 0.01,
                "low": close - 0.01, "close": close, "volume": 1000,
            })
        ema20 = _ema(closes[:-1], 20)[-1]
        result = scan(candles, {
            "symbol": "TEST",
            "quote_time_ms": candle_stamp(30, 4, 40),
            "quote_price": 10.05,
            "current_volume": 1_000_000,
            "prev_close": 9.5,
            "rvol": 5.0,
            "float_shares": 10_000_000,
            "news": [],
        }, {"news_required": False, "macd_require_positive_histogram": True, "timeframe": "1m"})
        self.assertTrue(result["passed"], result["reasons"])
        self.assertTrue(result["metrics"]["premarket_history_mode"])
        self.assertEqual(result["metrics"]["primera_vela_sobre_ema20"], 1)

    def test_regular_session_still_requires_quote_minute_candle(self):
        candles = []
        start = datetime(2026, 10, 29, 4, 0, tzinfo=ET)
        for index in range(40):
            close = 10.0 + index * 0.01
            candles.append({
                "candle_time_ms": int((start + timedelta(minutes=index)).timestamp() * 1000),
                "open": close - 0.005, "high": close + 0.01,
                "low": close - 0.01, "close": close, "volume": 1000,
            })
        result = scan(candles, {
            "symbol": "TEST",
            "quote_time_ms": candle_stamp(30, 9, 30),
            "quote_price": 10.5,
            "current_volume": 1_000_000,
            "prev_close": 9.5,
            "rvol": 5.0,
            "float_shares": 10_000_000,
            "news": [],
        }, {"news_required": False})
        self.assertFalse(result["passed"])
        self.assertIn(
            "velas: falta la vela de 1 minuto correspondiente a la cotización actual",
            result["reasons"],
        )

    def test_premarket_uses_live_quote_with_completed_candles_for_ema_macd(self):
        start = datetime(2026, 10, 30, 4, 0, tzinfo=ET)
        candles = []
        closes = [10.0 for _ in range(49)]
        closes[-1] = 10.1
        ema_before = _ema(closes[:-1], 20)[-1]
        for index, close in enumerate(closes):
            stamp = start + timedelta(minutes=index)
            candle_open = close - 0.005
            candle_close = close
            if index == 48:
                candle_open = ema_before * 1.005
            candles.append({
                "candle_time_ms": int(stamp.timestamp() * 1000),
                "open": candle_open,
                "high": max(candle_open, candle_close) + 0.01,
                "low": min(candle_open, candle_close) - 0.01,
                "close": candle_close,
                "volume": 20_000,
            })
        quote_minute = start + timedelta(minutes=49)
        result = scan(candles, {
            "symbol": "TEST",
            "quote_time_ms": int((quote_minute + timedelta(seconds=30)).timestamp() * 1000),
            "quote_price": ema_before * 1.005,
            "current_volume": 1_000_000,
            "prev_close": 10.0,
            "rvol": 3.0,
            "float_shares": 10_000_000,
            "news": [],
        }, {
            "news_required": False,
            "macd_require_positive_histogram": True,
            "timeframe": "1m",
            "gap_min_pct": 0.0,
            "rvol_min": 0.0,
        })
        self.assertEqual(result["metrics"]["timeframe"], "1m")
        self.assertGreater(result["metrics"]["macd_histogram"], 0)
        self.assertEqual(result["metrics"]["primera_vela_sobre_ema20"], 1)
        self.assertTrue(result["passed"], result["reasons"])
        self.assertFalse(any("falta la vela de 1 minuto" in reason for reason in result["reasons"]))


if __name__ == "__main__":
    unittest.main()
