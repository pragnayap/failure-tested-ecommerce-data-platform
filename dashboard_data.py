"""Queries for the dashboard. Everything is read from DuckDB; nothing is written."""
import os

import duckdb

from report import LATE_AFTER
from warehouse import DEFAULT_PATH

NEEDED_TABLES = {"raw_events", "clean_orders", "daily_order_summary", "pipeline_issues", "pipeline_runs"}


class WarehouseUnavailable(Exception):
    """The database file is missing or locked. The message is safe to show to the user."""


def connect(path=DEFAULT_PATH):
    if not os.path.exists(path):
        raise WarehouseUnavailable(f"No database found at {path}. Run the pipeline first (consumer.py or the Airflow DAG).")
    try:
        return duckdb.connect(path, read_only=True)
    except duckdb.IOException:
        raise WarehouseUnavailable("The database is locked, probably by a pipeline run. Try again in a moment.")


def load(con):
    """Returns a dict of everything the dashboard shows. Missing tables count as empty."""
    existing = {row[0] for row in con.execute("SELECT table_name FROM information_schema.tables").fetchall()}
    missing = NEEDED_TABLES - existing
    if missing:
        raise WarehouseUnavailable(f"The database exists but has no {', '.join(sorted(missing))} table yet. Run the pipeline first.")

    one = lambda sql: con.execute(sql).fetchone()[0]  # noqa: E731
    late_seconds = int(LATE_AFTER.total_seconds())
    data = {
        "daily": con.execute(
            "SELECT order_date, order_count, product_revenue, postage_revenue, manual_charges, "
            "cancelled_order_count FROM daily_order_summary ORDER BY order_date"
        ).df(),
        "quarantined": one("SELECT count(*) FROM pipeline_issues WHERE issue_type = 'quarantined'"),
        "duplicates": one("SELECT count(*) FROM pipeline_issues WHERE issue_type = 'duplicate'"),
        # Late = created more than LATE_AFTER after the event happened (same rule as report.py).
        "late": one(
            f"SELECT count(*) FROM clean_orders WHERE created_at - event_time > INTERVAL {late_seconds} SECOND"
        ),
        "raw_total": one("SELECT count(*) FROM raw_events"),
        "last_success": con.execute(
            "SELECT run_id, recorded_at FROM pipeline_runs WHERE status = 'success' "
            "ORDER BY recorded_at DESC LIMIT 1"
        ).fetchone(),
        "last_failure": con.execute(
            "SELECT run_id, recorded_at, failed_tasks FROM pipeline_runs WHERE status = 'failed' "
            "ORDER BY recorded_at DESC LIMIT 1"
        ).fetchone(),
    }
    failure = data["last_failure"]
    # Recovered = a successful run was recorded after the latest failure.
    data["recovery"] = (
        con.execute(
            "SELECT run_id, recorded_at FROM pipeline_runs WHERE status = 'success' AND recorded_at > ? "
            "ORDER BY recorded_at LIMIT 1",
            [failure[1]],
        ).fetchone()
        if failure
        else None
    )
    return data
