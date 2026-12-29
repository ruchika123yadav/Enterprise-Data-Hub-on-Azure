import sqlite3
import tempfile
import unittest
from pathlib import Path
from src.incremental import run

class TestIncremental(unittest.TestCase):
    def test_upsert_replay_and_failed_batch(self):
        with tempfile.TemporaryDirectory() as t:
            db=Path(t)/"hub.db"
            self.assertEqual(run("sample_data/orders_initial.csv",db)["target_rows"],2)
            r=run("sample_data/orders_incremental.csv",db)
            self.assertEqual((r["applied_changes"],r["target_rows"]),(2,3))
            self.assertEqual(run("sample_data/orders_incremental.csv",db)["applied_changes"],0)
            broken=Path(t)/"broken.csv"
            broken.write_text("order_id,customer_id,amount,updated_at\nO103,C1,1,2025-01-03T01:00:00Z\nO104,C2,-1,2025-01-03T02:00:00Z\n")
            with self.assertRaises(ValueError):
                run(broken,db)
            with sqlite3.connect(db) as conn:
                self.assertEqual(conn.execute("SELECT COUNT(*) FROM orders").fetchone()[0],3)
                self.assertEqual(conn.execute("SELECT last_timestamp FROM watermark").fetchone()[0],r["watermark"])

