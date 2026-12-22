import pytest

import pipeline_steps
from warehouse import Warehouse


def test_controlled_failure_on_early_attempts_only(monkeypatch):
    calls = []

    class Tracker:
        def summary(self):
            return {"unique_events": 0, "duplicate_events": 0, "late_events": 0}

    monkeypatch.setattr(
        pipeline_steps, "consume_batch", lambda *args: calls.append(args) or (0, 0, Tracker())
    )
    with pytest.raises(RuntimeError, match="Controlled failure"):
        pipeline_steps.process(attempt=1, fail_first_attempts=1, max_idle_seconds=1)
    assert calls == []  # failed before touching Kafka
    pipeline_steps.process(attempt=2, fail_first_attempts=1, max_idle_seconds=1)
    assert len(calls) == 1


def test_no_failure_by_default(monkeypatch):
    class Tracker:
        def summary(self):
            return {"unique_events": 0, "duplicate_events": 0, "late_events": 0}

    monkeypatch.setattr(pipeline_steps, "consume_batch", lambda *args: (0, 0, Tracker()))
    pipeline_steps.process(attempt=1, fail_first_attempts=0, max_idle_seconds=1)


def test_record_status_replaces_previous_run(tmp_path):
    path = str(tmp_path / "wh.duckdb")
    pipeline_steps.record_status("run-1", "failed", "dbt_test", path)
    pipeline_steps.record_status("run-1", "success", "", path)
    pipeline_steps.record_status("run-2", "failed", "process_kafka_events", path)
    warehouse = Warehouse(path)
    rows = warehouse.con.execute("SELECT run_id, status, failed_tasks FROM pipeline_runs ORDER BY 1").fetchall()
    warehouse.close()
    assert rows == [("run-1", "success", ""), ("run-2", "failed", "process_kafka_events")]


def test_checks_step_fails_when_a_check_fails(tmp_path):
    path = str(tmp_path / "wh.duckdb")
    warehouse = Warehouse(path)
    # a clean row with no accepted raw event behind it breaks a warehouse check
    warehouse.con.execute(
        "INSERT INTO clean_orders VALUES ('e1', 999, 'order_created', 'o1', 'c1', 'p1', 1, 1.00, "
        "'product', 1.00, now(), current_date, now())"
    )
    warehouse.close()
    with pytest.raises(RuntimeError, match="Warehouse checks failed"):
        pipeline_steps.run_checks(path)


def test_checks_step_passes_on_empty_warehouse(tmp_path):
    path = str(tmp_path / "wh.duckdb")
    pipeline_steps.build_summary(path)
    pipeline_steps.run_checks(path)
