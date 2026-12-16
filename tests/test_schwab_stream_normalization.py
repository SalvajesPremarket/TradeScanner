import time
import unittest

from tradescanner.schwab_stream import _merge_stream_fields, _normalise_stream_item


class SchwabStreamNormalizationTests(unittest.TestCase):
    def test_uses_correct_level_one_equity_field_ids(self):
        stamp = int(time.time() * 1000)
        row = _normalise_stream_item({
            "key": "ABCD",
            "1": {
                "3": 5.50,       # last price
                "8": 900000,     # total volume
                "12": 5.00,      # previous close
                "15": "Company", # description, not close
                "18": 0.50,      # net change
                "34": stamp,     # quote time
                "47": 0.0,       # hard-to-borrow rate, not timestamp
            },
        })
        self.assertIsNotNone(row)
        self.assertEqual(row["symbol"], "ABCD")
        self.assertEqual(row["price"], 5.50)
        self.assertEqual(row["previous_close"], 5.00)
        self.assertEqual(row["change"], 0.50)
        self.assertAlmostEqual(row["gap_pct"], 10.0)
        self.assertTrue(row["quote_is_fresh"])

    def test_merges_change_only_frames_before_normalizing(self):
        cache = {}
        stamp = int(time.time() * 1000)
        first = _merge_stream_fields({
            "key": "ABCD", "3": 5.0, "8": 1000000, "12": 4.8, "34": stamp,
        }, cache)
        second = _merge_stream_fields({"key": "ABCD", "3": 5.2}, cache)
        self.assertEqual(second["1"]["3"], 5.2)
        self.assertEqual(second["1"]["8"], 1000000)
        self.assertEqual(second["1"]["12"], 4.8)
        self.assertEqual(_normalise_stream_item(second)["price"], 5.2)
        self.assertEqual(first["key"], "ABCD")

    def test_rejects_frames_without_required_price_close_or_timestamp(self):
        self.assertIsNone(_normalise_stream_item({
            "key": "ABCD", "1": {"3": 5.0, "15": "description", "47": 0.5},
        }))


if __name__ == "__main__":
    unittest.main()
