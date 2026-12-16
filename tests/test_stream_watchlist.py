import unittest
from unittest.mock import patch

from tradescanner.stream_watchlist import (
    candidate_reasons,
    get_stream_watchlist,
    has_active_filters,
    normalize_interface_filters,
    refresh_stream_candidates,
    reset_stream_candidates,
)


def row(symbol, *, price=25.0, gap=-8.0, change=-4.0, volume=1000,
        float_shares=200_000_000, fresh=True, rvol=0.5, macd=-1.0, ema20=24.0):
    return {
        "symbol": symbol,
        "price": price,
        "gap_pct": gap,
        "change_pct": change,
        "volume": volume,
        "premarket_volume": volume,
        "float_shares": float_shares,
        "quote_is_fresh": fresh,
        "rvol": rvol,
        "macd": macd,
        "ema20": ema20,
    }


class StreamWatchlistTests(unittest.TestCase):
    def setUp(self):
        reset_stream_candidates()

    def tearDown(self):
        reset_stream_candidates()

    def test_no_interface_filters_means_no_hidden_criteria_and_no_live_watchlist(self):
        self.assertFalse(has_active_filters({}))
        self.assertEqual(candidate_reasons(row("ANY")), ["no_interface_filters"])
        state = refresh_stream_candidates([row("ANY")], {}, now=1000)
        self.assertEqual(state["candidate_pool"], 0)
        self.assertEqual(get_stream_watchlist(now=1000), [])

    def test_only_explicit_price_filter_is_applied(self):
        filters = normalize_interface_filters({"price_min": 20})
        self.assertEqual(candidate_reasons(row("WIDE"), filters), [])
        self.assertEqual(candidate_reasons(row("LOW", price=19), filters), ["price_below_minimum"])
        # No hidden GAP, price ceiling, volume floor, change floor or FLOAT ceiling.
        self.assertEqual(candidate_reasons(row("WIDE"), filters), [])

    def test_gap_and_float_are_opt_in_and_use_only_user_values(self):
        row_without_float = row("GAP", float_shares=None)
        self.assertEqual(candidate_reasons(row_without_float, {"gap_enabled": True, "gap_min": 2}), ["gap_below_minimum"])
        self.assertIn("missing_float", candidate_reasons(
            row_without_float, {"float_enabled": True, "float_min": 1_000_000}
        ))
        self.assertEqual(candidate_reasons(
            row("FLOAT", float_shares=250_000_000),
            {"float_enabled": True, "float_max": 300_000_000},
        ), [])

    def test_volume_filter_uses_only_user_selected_bounds(self):
        filters = {"volume_min": 900}
        self.assertEqual(candidate_reasons(row("PASS", volume=1000), filters), [])
        self.assertEqual(candidate_reasons(row("FAIL", volume=899), filters), ["volume_below_minimum"])

    def test_indicator_filters_apply_only_when_selected(self):
        self.assertEqual(candidate_reasons(row("ANY"), {"price_min": 1}), [])
        self.assertIn("macd_filter", candidate_reasons(
            row("MACD"), {"price_min": 1, "macd_filter": "positive"}
        ))
        self.assertIn("ema_filter", candidate_reasons(
            row("EMA", ema20=26.0), {"price_min": 1, "ema_filter": "above"}
        ))

    def test_float_prefilter_can_find_symbols_without_float_before_targeted_lookup(self):
        filters = {"float_enabled": True, "float_min": 1_000_000}
        self.assertEqual(candidate_reasons(row("FLOAT", float_shares=None), filters, skip_float=True), [])
        self.assertIn("missing_float", candidate_reasons(row("FLOAT", float_shares=None), filters))

    def test_watchlist_is_ranked_and_capped(self):
        with patch.dict("os.environ", {"TRADESCANNER_STREAM_MAX_SYMBOLS": "2"}, clear=False):
            filters = {"price_min": 1}
            refresh_stream_candidates([
                row("LOW", change=2),
                row("HIGH", change=8),
                row("MID", change=5),
            ], filters, now=1000)
            self.assertEqual(get_stream_watchlist(now=1000), ["HIGH", "MID"])

    def test_candidate_expires_after_grace_period(self):
        with patch.dict("os.environ", {"TRADESCANNER_WATCH_GRACE_SECONDS": "60"}, clear=False):
            refresh_stream_candidates([row("KEEP")], {"price_min": 1}, now=1000)
            self.assertEqual(get_stream_watchlist(now=1059), ["KEEP"])
            self.assertEqual(get_stream_watchlist(now=1061), [])

    def test_nonqualifying_refresh_removes_symbol_immediately(self):
        filters = {"price_min": 10}
        refresh_stream_candidates([row("DROP")], filters, now=1000)
        refresh_stream_candidates([row("DROP", price=5)], filters, now=1050)
        self.assertEqual(get_stream_watchlist(now=1051), [])


if __name__ == "__main__":
    unittest.main()
