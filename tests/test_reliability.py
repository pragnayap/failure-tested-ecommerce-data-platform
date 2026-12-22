"""End-to-end reliability scenarios: Kafka -> consumer -> RustFS -> DuckDB -> dbt, run by Airflow.

Each scenario publishes events to its own topic, runs the real `ecommerce_pipeline` DAG with
`airflow dags test` against its own DuckDB file, then checks the warehouse, RustFS and the log.

Needs `docker compose up -d`, `.venv-airflow` and `airflow db migrate` (see the README).
Skipped automatically if any of these is missing. Takes about a minute per scenario.
"""
import json
import os
import re
import socket
import subprocess
import uuid
from decimal import Decimal
from pathlib import Path

import duckdb
import pytest

from consumer import BUCKET, make_rustfs_client
from generator import create_event, make_late
from producer import make_producer
from tests.test_orders import ROW

PROJECT = Path(__file__).resolve().parents[1]
AIRFLOW = PROJECT / ".venv-airflow" / "bin" / "airflow"
AIRFLOW_HOME = PROJECT / ".airflow"
TASKS = [
    "process_kafka_events",
    "build_daily_summary",
    "dbt_run",
    "dbt_test",
    "warehouse_checks",
    "record_pipeline_status",
]


def reachable(port):
    try:
        socket.create_connection(("localhost", port), timeout=1).close()
        return True
    except OSError:
        return False


pytestmark = pytest.mark.skipif(
    not (reachable(9092) and reachable(9000) and AIRFLOW.exists() and AIRFLOW_HOME.exists()),
    reason="needs Kafka, RustFS, .venv-airflow and an initialised .airflow",
)

DAY1 = "2009-12-01 07:45:00"
DAY2 = "2009-12-02 09:00:00"


def order(number, invoice, quantity, price, when=DAY1):
    row = {**ROW, "Invoice": invoice, "Quantity": str(quantity), "Price": price, "InvoiceDate": when}
    return create_event("order_created", number, row)


class Run:
    """Everything a scenario can look at after the DAG has run."""

    def __init__(self, topic, warehouse, log):
        self.topic, self.warehouse, self.log = topic, warehouse, log
        self.succeeded = re.findall(r"Marking task as SUCCESS\. dag_id=ecommerce_pipeline, task_id=(\w+)", log)
        self.retried = re.findall(r"Marking task as UP_FOR_RETRY\. dag_id=ecommerce_pipeline, task_id=(\w+)", log)
        client = make_rustfs_client()
        self.report = json.loads(client.get_object(Bucket="reports", Key="summary.json")["Body"].read())
        listing = client.list_objects_v2(Bucket=BUCKET, Prefix=f"{topic}/").get("Contents", [])
        self.quarantined = [
            json.loads(client.get_object(Bucket=BUCKET, Key=o["Key"])["Body"].read()) for o in listing
        ]

    def query(self, sql):
        con = duckdb.connect(self.warehouse, read_only=True)
        try:
            return con.execute(sql).fetchall()
        finally:
            con.close()

    def statuses(self):
        return dict(self.query("SELECT status, count(*) FROM raw_events GROUP BY status"))

    def summary(self):
        return {
            str(date): (orders, revenue, cancelled)
            for date, orders, revenue, cancelled in self.query(
                "SELECT order_date, order_count, product_revenue, cancelled_order_count "
                "FROM daily_order_summary ORDER BY 1"
            )
        }

    def dbt_summary(self):
        return {
            str(date): (orders, revenue, cancelled)
            for date, orders, revenue, cancelled in self.query(
                "SELECT order_date, order_count, product_revenue, cancelled_order_count "
                "FROM dbt.daily_order_summary ORDER BY 1"
            )
        }

    def pipeline_runs(self):
        return self.query("SELECT status, failed_tasks FROM pipeline_runs")


def run_pipeline(tmp_path, payloads, conf=None):
    """Publish payloads (dicts, or raw strings for non-JSON) and run the DAG once."""
    topic = f"rel_{uuid.uuid4().hex[:8]}"
    producer = make_producer()
    for payload in payloads:
        producer.produce(topic, value=payload if isinstance(payload, str) else json.dumps(payload))
    assert producer.flush(10) == 0

    warehouse = str(tmp_path / "warehouse.duckdb")
    env = {
        **os.environ,
        "AIRFLOW_HOME": str(AIRFLOW_HOME),
        "AIRFLOW__CORE__DAGS_FOLDER": str(PROJECT / "dags"),
        "AIRFLOW__CORE__LOAD_EXAMPLES": "False",
        "WAREHOUSE_PATH": warehouse,
        "PIPELINE_TOPIC": topic,
        "PIPELINE_GROUP_ID": topic,
    }
    result = subprocess.run(
        [str(AIRFLOW), "dags", "test", "ecommerce_pipeline", "--conf", json.dumps(conf or {})],
        cwd=PROJECT,
        env=env,
        capture_output=True,
        text=True,
        timeout=300,
    )
    log = result.stdout + result.stderr
    assert result.returncode == 0, log[-3000:]
    return Run(topic, warehouse, log)


def assert_pipeline_completed(run):
    """Every task ran to success, in order, and the run was recorded as a success."""
    assert [t for t in TASKS if t in run.succeeded] == TASKS
    assert run.pipeline_runs() == [("success", "")]
    assert "PASS=3" in run.log and "PASS=10" in run.log  # dbt models and dbt tests
    assert "Warehouse checks passed" in run.log


def test_duplicate_event_is_counted_once(tmp_path):
    a, b = order(1, "1001", 2, "2.55"), order(2, "1002", 1, "10.00")
    run = run_pipeline(tmp_path, [a, b, a])  # `a` is delivered twice

    # detected
    assert run.report["duplicate_events"] == 1
    assert run.report["unique_events"] == 2
    # accepted / duplicated / quarantined
    assert run.statuses() == {"accepted": 2, "duplicate": 1}
    assert run.query("SELECT issue_type, event_id FROM pipeline_issues") == [("duplicate", a["event_id"])]
    assert run.quarantined == []
    # pipeline continued, no retry, status recorded
    assert_pipeline_completed(run)
    assert run.retried == []
    # totals: the duplicate adds nothing, in the pipeline and in dbt
    assert run.summary() == {"2009-12-01": (2, Decimal("15.10"), 0)}
    assert run.dbt_summary() == run.summary()
    assert run.query("SELECT count(*) FROM dbt.clean_orders") == [(2,)]


def test_late_event_lands_on_its_event_date(tmp_path):
    a = order(1, "1001", 2, "2.55")
    c = order(3, "1003", 3, "1.00", when=DAY2)
    late = make_late(order(2, "1002", 1, "10.00"))  # happened on 1 Dec, created a day later
    run = run_pipeline(tmp_path, [a, c, late])  # arrives last

    assert run.report["late_events"] == 1
    assert run.statuses() == {"accepted": 3}
    assert run.quarantined == []
    assert_pipeline_completed(run)
    assert run.retried == []
    # the late order is in 1 Dec (its event_time), not 2 Dec (when it arrived)
    assert run.summary() == {
        "2009-12-01": (2, Decimal("15.10"), 0),
        "2009-12-02": (1, Decimal("3.00"), 0),
    }
    assert run.dbt_summary() == run.summary()


def test_malformed_events_are_quarantined_and_valid_ones_continue(tmp_path):
    a, b, c = order(1, "1001", 2, "2.55"), order(2, "1002", 1, "10.00"), order(3, "1003", 3, "1.00")
    negative = {**order(4, "1004", 1, "5.00"), "quantity": -1}
    unknown_type = {**order(5, "1005", 1, "5.00"), "event_type": "order_teleported"}
    run = run_pipeline(tmp_path, [a, negative, b, "this is not json", unknown_type, c])

    # detected, with a reason for each
    reasons = sorted(q["reason"] for q in run.quarantined)
    assert len(reasons) == 3
    assert any("quantity" in r for r in reasons)
    assert any("event_type" in r for r in reasons)
    assert any("JSON" in r for r in reasons)
    assert sorted(q["offset"] for q in run.quarantined) == [1, 3, 4]
    # accepted vs quarantined
    assert run.statuses() == {"accepted": 3, "quarantined": 3}
    assert run.query("SELECT count(*) FROM pipeline_issues WHERE issue_type = 'quarantined'") == [(3,)]
    assert run.query("SELECT count(*) FROM clean_orders") == [(3,)]
    # continued: `b` and `c` came after bad events and were still loaded
    assert_pipeline_completed(run)
    assert run.retried == []
    assert run.summary() == {"2009-12-01": (3, Decimal("18.10"), 0)}
    assert run.dbt_summary() == run.summary()


def test_forced_processing_failure_is_retried_by_airflow(tmp_path):
    a, b = order(1, "1001", 2, "2.55"), order(2, "1002", 1, "10.00")
    run = run_pipeline(tmp_path, [a, b], conf={"fail_first_attempts": 1})

    # detected: attempt 1 failed on purpose, Airflow scheduled a retry
    assert "Controlled failure on attempt 1" in run.log
    assert run.retried == ["process_kafka_events"]
    assert run.succeeded.count("process_kafka_events") == 1
    # the retry processed the events exactly once (the failed attempt read nothing)
    assert run.statuses() == {"accepted": 2}
    assert run.query("SELECT count(*) FROM pipeline_issues") == [(0,)]
    assert run.report["unique_events"] == 2
    # the pipeline continued after the retry and the status was recorded
    assert_pipeline_completed(run)
    assert run.summary() == {"2009-12-01": (2, Decimal("15.10"), 0)}
    assert run.dbt_summary() == run.summary()
