"""Local reference implementation of transactional watermark-based ingestion."""
import argparse
import csv
import json
import sqlite3
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

def timestamp(value):
    dt = datetime.fromisoformat(value.replace("Z","+00:00"))
    if dt.tzinfo is None:
        raise ValueError("updated_at must be timezone-aware")
    return dt.astimezone(timezone.utc).isoformat(timespec="microseconds")

def run(source, database):
    database = Path(database)
    database.parent.mkdir(parents=True, exist_ok=True)
    with sqlite3.connect(database) as db:
        db.executescript("""
        CREATE TABLE IF NOT EXISTS orders(order_id TEXT PRIMARY KEY, customer_id TEXT NOT NULL,
            amount_cents INTEGER CHECK(amount_cents>=0), updated_at TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS watermark(stream TEXT PRIMARY KEY, last_timestamp TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS run_log(run_id INTEGER PRIMARY KEY, ingested INTEGER, high_watermark TEXT);
        """)
        db.execute("BEGIN IMMEDIATE")
        row = db.execute("SELECT last_timestamp FROM watermark WHERE stream='orders'").fetchone()
        low = row[0] if row else ""
        high = low
        ingested = 0
        with open(source, encoding="utf-8-sig", newline="") as f:
            reader = csv.DictReader(f)
            if not {"order_id","customer_id","amount","updated_at"}.issubset(reader.fieldnames or []):
                raise ValueError("Missing source columns")
            for r in reader:
                updated = timestamp(r["updated_at"])
                if updated <= low:
                    continue
                amount = Decimal(r["amount"])
                if not amount.is_finite() or amount < 0 or amount*100 != (amount*100).to_integral_value():
                    raise ValueError("Invalid monetary amount")
                if not r["order_id"].strip() or not r["customer_id"].strip():
                    raise ValueError("Missing business key")
                existing = db.execute("SELECT updated_at,customer_id,amount_cents FROM orders WHERE order_id=?", (r["order_id"],)).fetchone()
                values = (r["order_id"],r["customer_id"],int(amount*100),updated)
                if existing and updated == existing[0] and (values[1],values[2]) != existing[1:]:
                    raise ValueError("Conflicting source version")
                cursor = db.execute("""INSERT INTO orders VALUES (?,?,?,?)
                    ON CONFLICT(order_id) DO UPDATE SET customer_id=excluded.customer_id,
                    amount_cents=excluded.amount_cents,updated_at=excluded.updated_at
                    WHERE excluded.updated_at>orders.updated_at""",values)
                ingested += cursor.rowcount
                high = max(high,updated)
        db.execute("INSERT INTO watermark VALUES ('orders',?) ON CONFLICT(stream) DO UPDATE SET last_timestamp=excluded.last_timestamp",(high,))
        db.execute("INSERT INTO run_log(ingested,high_watermark) VALUES (?,?)",(ingested,high))
        return {"applied_changes":ingested,"watermark":high,
                "target_rows":db.execute("SELECT COUNT(*) FROM orders").fetchone()[0]}

if __name__ == "__main__":
    p=argparse.ArgumentParser()
    p.add_argument("source")
    p.add_argument("--database",default="output/hub.db")
    args=p.parse_args()
    print(json.dumps(run(args.source,args.database),indent=2))

