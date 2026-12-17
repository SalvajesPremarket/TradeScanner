import tempfile
import threading
import time
import unittest
from pathlib import Path

from tradescanner.snapshots import SnapshotStore, collect_snapshots, select_radar_candidates


class SnapshotStoreTests(unittest.TestCase):
    def test_saves_and_reads_real_normalized_observations(self):
        with tempfile.TemporaryDirectory() as directory:
            store = SnapshotStore(Path(directory) / "snapshots.sqlite3")
            rows = [{
                "symbol": "AAPL",
                "price": 100.0,
                "data_source": "schwab",
                "sector": None,
            }]
            self.assertEqual(store.save(rows), 1)
            self.assertEqual(store.stats()["snapshot_count"], 1)
            self.assertEqual(store.stats()["symbols_seen"], 1)
            self.assertEqual(store.latest()[0]["price"], 100.0)

    def test_latest_radar_index_is_created_for_global_time_order(self):
        with tempfile.TemporaryDirectory() as directory:
            store = SnapshotStore(Path(directory) / "snapshots.sqlite3")
            with store._connect() as connection:
                indexes = {
                    row[1] for row in connection.execute("PRAGMA index_list(quote_snapshots)")
                }
        self.assertIn("idx_quote_snapshots_captured_symbol", indexes)

    def test_latest_universe_is_loaded_from_database_once_and_reused(self):
        from unittest.mock import patch

        with tempfile.TemporaryDirectory() as directory:
            store = SnapshotStore(Path(directory) / "snapshots.sqlite3")
            store.save([{"symbol": "AAPL", "price": 10.0}, {"symbol": "MSFT", "price": 20.0}])
            with patch.object(store, "_connect", wraps=store._connect) as connect:
                first = store.latest()
                second = store.latest()
                selected = store.latest_for_symbols(["MSFT", "AAPL"])
                self.assertEqual(connect.call_count, 1)

        self.assertEqual([row["symbol"] for row in first], ["AAPL", "MSFT"])
        self.assertEqual([row["symbol"] for row in second], ["AAPL", "MSFT"])
        self.assertEqual([row["symbol"] for row in selected], ["AAPL", "MSFT"])

    def test_latest_universe_cache_tracks_committed_quote_updates(self):
        from unittest.mock import patch

        with tempfile.TemporaryDirectory() as directory:
            store = SnapshotStore(Path(directory) / "snapshots.sqlite3")
            store.save([{"symbol": "AAPL", "price": 10.0}])
            store.latest()  # Seed the complete in-process cache.
            with patch.object(store, "_connect", wraps=store._connect) as connect:
                store.save([{"symbol": "AAPL", "price": 11.0}])
                rows = store.latest()
                self.assertEqual(connect.call_count, 1)  # The save only; latest is memory-only.

        self.assertEqual(rows[0]["price"], 11.0)

    def test_latest_quote_updates_every_cycle_but_history_is_sampled(self):
        with tempfile.TemporaryDirectory() as directory:
            store = SnapshotStore(Path(directory) / "snapshots.sqlite3")
            self.assertEqual(store.save([{"symbol": "AAPL", "price": 10.0}]), 1)
            self.assertEqual(store.save([{"symbol": "AAPL", "price": 11.0}]), 1)

            self.assertEqual(store.stats()["snapshot_count"], 1)
            self.assertEqual(store.stats()["current_quote_count"], 1)
            self.assertEqual(store.latest()[0]["price"], 11.0)
            self.assertEqual(store.latest_for_symbols(["AAPL"])[0]["price"], 11.0)

    def test_collection_batches_deduplicates_and_does_not_invent_missing_quotes(self):
        calls = []
        def fetch(batch):
            calls.append(batch)
            return {
                symbol: {"quote": {"lastPrice": 12.5}, "reference": {}}
                for symbol in batch[:1]
            }

        with tempfile.TemporaryDirectory() as directory:
            store = SnapshotStore(Path(directory) / "snapshots.sqlite3")
            result = collect_snapshots(["aapl", "MSFT", "AAPL"], store, fetch)

        self.assertEqual(result["requested_count"], 2)
        self.assertEqual(result["received_count"], 1)
        self.assertEqual(result["snapshots_saved"], 1)
        self.assertEqual(calls, [["AAPL", "MSFT"]])

    def test_scanner_lease_allows_only_one_owner_until_release(self):
        with tempfile.TemporaryDirectory() as directory:
            store = SnapshotStore(Path(directory) / "snapshots.sqlite3")
            self.assertTrue(store.acquire_lease("worker", "owner-a", ttl_seconds=30))
            self.assertFalse(store.acquire_lease("worker", "owner-b", ttl_seconds=30))
            store.release_lease("worker", "owner-a")
            self.assertTrue(store.acquire_lease("worker", "owner-b", ttl_seconds=30))
            store.release_lease("worker", "owner-b")

    def test_quote_freshness_is_recomputed_when_snapshots_are_read(self):
        with tempfile.TemporaryDirectory() as directory:
            store = SnapshotStore(Path(directory) / "snapshots.sqlite3")
            now_ms = int(time.time() * 1000)
            store.save([
                {"symbol": "FRESH", "price": 10.0, "quote_time_ms": now_ms, "quote_is_fresh": True},
                {"symbol": "STALE", "price": 11.0, "quote_time_ms": now_ms - 10 * 60 * 1000, "quote_is_fresh": True},
                {"symbol": "UNKNOWN", "price": 12.0, "quote_is_fresh": True},
            ])
            rows = {row["symbol"]: row for row in store.latest()}

        self.assertTrue(rows["FRESH"]["quote_is_fresh"])
        self.assertFalse(rows["STALE"]["quote_is_fresh"])
        self.assertGreater(rows["STALE"]["quote_age_seconds"], 300)
        self.assertFalse(rows["UNKNOWN"]["quote_is_fresh"])
        self.assertIsNone(rows["UNKNOWN"]["quote_age_seconds"])

    def test_collection_persists_fast_quote_batches_before_slowest_batch_finishes(self):
        second_batch_started = threading.Event()
        release_second_batch = threading.Event()
        outcome = {}

        def fetch(batch):
            if batch[0] == "SYM100":
                second_batch_started.set()
                release_second_batch.wait(4)
            return {
                symbol: {"quote": {"lastPrice": 12.5}, "reference": {}}
                for symbol in batch
            }

        with tempfile.TemporaryDirectory() as directory:
            store = SnapshotStore(Path(directory) / "snapshots.sqlite3")
            def collect():
                outcome["result"] = collect_snapshots(
                    [f"SYM{i:03d}" for i in range(101)], store, fetch
                )
            worker = threading.Thread(target=collect)
            worker.start()
            self.assertTrue(second_batch_started.wait(2))
            deadline = time.monotonic() + 2
            while time.monotonic() < deadline and store.stats()["current_quote_count"] < 100:
                time.sleep(0.01)
            # The first 100 symbols must be visible while the last batch is still blocked.
            self.assertEqual(store.stats()["current_quote_count"], 100)
            release_second_batch.set()
            worker.join(5)
            self.assertFalse(worker.is_alive())
            self.assertEqual(outcome["result"]["received_count"], 101)

    def test_collection_requires_symbols(self):
        with tempfile.TemporaryDirectory() as directory:
            store = SnapshotStore(Path(directory) / "snapshots.sqlite3")
            with self.assertRaisesRegex(ValueError, "at least one"):
                collect_snapshots([], store, lambda batch: {})


if __name__ == "__main__":
    unittest.main()


class RadarCandidateSelectionTests(unittest.TestCase):
    def test_prefers_fresh_quotes_and_known_float_before_ranking(self):
        rows = [
            {"symbol": "STALE_FLOAT", "quote_is_fresh": False, "float_shares": 10, "change_pct": 90, "volume": 999},
            {"symbol": "FRESH_UNKNOWN", "quote_is_fresh": True, "float_shares": None, "change_pct": 99, "volume": 999},
            {"symbol": "FRESH_FLOAT_LOW", "quote_is_fresh": True, "float_shares": 100, "change_pct": 2, "volume": 100},
            {"symbol": "FRESH_FLOAT_HIGH", "quote_is_fresh": True, "float_shares": 200, "change_pct": 8, "volume": 200},
        ]
        selected = select_radar_candidates(rows, limit=3)
        self.assertEqual([row["symbol"] for row in selected],
                         ["FRESH_FLOAT_HIGH", "FRESH_FLOAT_LOW", "FRESH_UNKNOWN"])

    def test_candidate_limit_is_bounded(self):
        rows = [{"symbol": str(i), "quote_is_fresh": True} for i in range(1200)]
        self.assertEqual(len(select_radar_candidates(rows, limit=5000)), 1000)

    def test_radar_excludes_legacy_units_warrants_and_preferred_rows(self):
        rows = [
            {"symbol": "AAPL", "company": "Apple Inc. Common Stock", "quote_is_fresh": True},
            {"symbol": "PFBC", "company": "Preferred Bank Common Stock", "quote_is_fresh": True},
            {"symbol": "HVMCU", "company": "Example Holdings Units", "quote_is_fresh": True},
            {"symbol": "HVMCW", "company": "Example Holdings Warrants", "quote_is_fresh": True},
            {"symbol": "HWCPZ", "company": "Example 5.5% Senior Notes", "quote_is_fresh": True},
            {"symbol": "PREF", "company": "Example Series A Preferred Shares", "quote_is_fresh": True},
        ]
        selected = select_radar_candidates(rows, limit=100)
        self.assertEqual([row["symbol"] for row in selected], ["AAPL", "PFBC"])
