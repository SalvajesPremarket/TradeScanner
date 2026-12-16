import os
import unittest
from unittest.mock import patch

from tradescanner.stream_watchlist import (
    candidate_reasons,
    get_stream_watchlist,
    refresh_stream_candidates,
    reset_stream_candidates,
)


def row(symbol, *, change=4.0, gap=3.0, volume=900_000, float_shares=20_000_000,
        price=5.0, fresh=True):
    return {
        "symbol": symbol,
        "price": price,
        "gap_pct": gap,
        "change_pct": change,
        "volume": volume,
        "float_shares": float_shares,
        "quote_is_fresh": fresh,
    }


class StreamWatchlistTests(unittest.TestCase):
    def setUp(self):
        reset_stream_candidates()

    def tearDown(self):
        reset_stream_candidates()

    def test_candidate_requires_fresh_quote_and_float(self):
        self.assertEqual(candidate_reasons(row("GOOD")), [])
        self.assertIn("stale_quote", candidate_reasons(row("STALE", fresh=False)))
        self.assertIn("missing_float_shares", candidate_reasons(row("NOFLOAT", float_shares=None)))

    def test_candidate_filters_apply_price_gap_volume_and_float(self):
        with patch.dict(os.environ, {
            "TRADESCANNER_WATCH_PRICE_MIN": "1",
            "TRADESCANNER_WATCH_PRICE_MAX": "20",
            "TRADESCANNER_WATCH_GAP_MIN_PCT": "2",
            "TRADESCANNER_WATCH_CHANGE_MIN_PCT": "1",
            "TRADESCANNER_WATCH_VOLUME_MIN": "750000",
            "TRADESCANNER_WATCH_FLOAT_MAX": "50000000",
        }, clear=False):
            self.assertEqual(candidate_reasons(row("PASS")), [])
            self.assertIn("price_outside_range", candidate_reasons(row("PRICE", price=25)))
            self.assertIn("gap_below_minimum", candidate_reasons(row("GAP", gap=1)))
            self.assertIn("volume_below_minimum", candidate_reasons(row("VOL", volume=1000)))
            self.assertIn("float_outside_range", candidate_reasons(row("FLOAT", float_shares=80_000_000)))

    def test_watchlist_is_ranked_and_capped(self):
        with patch.dict(os.environ, {"TRADESCANNER_STREAM_MAX_SYMBOLS": "2"}, clear=False):
            refresh_stream_candidates([
                row("LOW", change=2),
                row("HIGH", change=8),
                row("MID", change=5),
            ], now=1000)
            self.assertEqual(get_stream_watchlist(now=1000), ["HIGH", "MID"])

    def test_candidate_expires_after_grace_period(self):
        with patch.dict(os.environ, {"TRADESCANNER_WATCH_GRACE_SECONDS": "60"}, clear=False):
            refresh_stream_candidates([row("KEEP")], now=1000)
            self.assertEqual(get_stream_watchlist(now=1059), ["KEEP"])
            self.assertEqual(get_stream_watchlist(now=1061), [])

    def test_nonqualifying_refresh_does_not_extend_grace(self):
        with patch.dict(os.environ, {"TRADESCANNER_WATCH_GRACE_SECONDS": "60"}, clear=False):
            refresh_stream_candidates([row("DROP")], now=1000)
            refresh_stream_candidates([row("DROP", volume=1)], now=1050)
            self.assertEqual(get_stream_watchlist(now=1061), [])


if __name__ == "__main__":
    unittest.main()
