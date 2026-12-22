import json
import os
from datetime import timezone
from pathlib import Path

import duckdb

SQL_DIR = Path(__file__).parent / "sql"
DEFAULT_PATH = os.environ.get("WAREHOUSE_PATH", "data/warehouse.duckdb")  # env override is for tests
POSTAGE_CODES = {"POST", "C2", "DOT"}
MANUAL_CODES = {"M", "D", "BANK CHARGES", "AMAZONFEE"}


def line_type(product_id):
    if product_id in POSTAGE_CODES:
        return "postage"
    if product_id in MANUAL_CODES:
        return "manual"
    return "product"


def utc(value):
    return value.astimezone(timezone.utc).replace(tzinfo=None)


def run_sql_file(con, name):
    return con.execute((SQL_DIR / name).read_text())


class Warehouse:
    def __init__(self, path=DEFAULT_PATH):
        self.con = duckdb.connect(path)
        run_sql_file(self.con, "schema.sql")

    def _add_raw(self, event_id, status, payload, reason=None):
        raw_id = self.con.execute(
            "INSERT INTO raw_events (event_id, status, payload) VALUES (?, ?, ?) RETURNING raw_id",
            [event_id, status, payload],
        ).fetchone()[0]
        if status in ("duplicate", "quarantined"):
            self.con.execute(
                "INSERT INTO pipeline_issues (issue_type, event_id, raw_id, reason) VALUES (?, ?, ?, ?)",
                [status, event_id, raw_id, reason],
            )
        return raw_id

    def load_valid(self, event):
        """Takes a validated OrderEvent. Keeps the first copy of each event_id."""
        payload = event.model_dump_json()
        already_loaded = self.con.execute(
            "SELECT count(*) FROM raw_events WHERE event_id = ? AND status IN ('accepted', 'non_order')",
            [event.event_id],
        ).fetchone()[0]
        if already_loaded:
            self._add_raw(event.event_id, "duplicate", payload, "event_id already loaded")
            return None
        if event.order_id is None:  # customer_updated: valid, but not an order
            return self._add_raw(event.event_id, "non_order", payload)

        raw_id = self._add_raw(event.event_id, "accepted", payload)
        self.con.execute(
            "INSERT INTO clean_orders VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            [
                event.event_id,
                raw_id,
                event.event_type,
                event.order_id,
                event.customer_id,
                event.product_id,
                event.quantity,
                event.price,
                line_type(event.product_id),
                event.quantity * event.price,
                utc(event.event_time),
                utc(event.event_time).date(),
                utc(event.created_at),
            ],
        )
        return raw_id

    def record_rejected(self, raw, reason):
        """Takes the raw bytes of a quarantined message. Stored in raw_events only."""
        text = raw.decode("utf-8", errors="replace")
        try:
            event_id = json.loads(text).get("event_id")
        except (ValueError, AttributeError):
            event_id = None
        return self._add_raw(event_id, "quarantined", text, reason)

    def build_summary(self):
        run_sql_file(self.con, "build_daily_summary.sql")

    def run_checks(self):
        """Returns the names of failed checks (empty list = all passed)."""
        rows = run_sql_file(self.con, "checks.sql").fetchall()
        return [name for name, violations in rows if violations]

    def close(self):
        self.con.close()
