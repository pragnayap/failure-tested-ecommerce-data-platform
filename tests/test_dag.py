"""Checks the DAG structure. Needs Airflow, which lives in .venv-airflow:

    .venv-airflow/bin/python -m pytest tests/test_dag.py
"""
import os
from pathlib import Path

import pytest

PROJECT = Path(__file__).resolve().parents[1]
DAGS = PROJECT / "dags"

# Airflow reads its configuration when it is first imported, so the environment must be
# set before that. Force the project's own Airflow home: a shell that points AIRFLOW_HOME
# at another Airflow install makes the import fail halfway, and the retry then fails with
# "Table 'xcom' is already defined".
os.environ["AIRFLOW_HOME"] = str(PROJECT / ".airflow")
os.environ["AIRFLOW__CORE__DAGS_FOLDER"] = str(DAGS)
os.environ["AIRFLOW__CORE__LOAD_EXAMPLES"] = "False"

pytest.importorskip("airflow")

from airflow.models import DagBag  # noqa: E402
from airflow.utils.trigger_rule import TriggerRule  # noqa: E402


@pytest.fixture(scope="module")
def dag():
    bag = DagBag(dag_folder=str(DAGS), include_examples=False)  # parsed once for the module
    assert bag.import_errors == {}
    return bag.dags["ecommerce_pipeline"]  # in memory, so no metadata database is needed


def test_tasks_run_in_pipeline_order(dag):
    order = [
        "process_kafka_events",
        "build_daily_summary",
        "dbt_run",
        "dbt_test",
        "warehouse_checks",
        "record_pipeline_status",
    ]
    assert [t.task_id for t in dag.topological_sort()] == order
    for first, second in zip(order, order[1:]):
        assert dag.get_task(second).upstream_task_ids == {first}


def test_processing_task_retries(dag):
    task = dag.get_task("process_kafka_events")
    assert task.retries >= 1
    assert task.retry_delay.total_seconds() > 0


def test_status_is_recorded_even_when_tasks_fail(dag):
    assert dag.get_task("record_pipeline_status").trigger_rule == TriggerRule.ALL_DONE


def test_scheduled_one_run_at_a_time_without_backfill(dag):
    assert dag.schedule_interval is not None
    assert dag.max_active_runs == 1
    assert dag.catchup is False


def test_airflow_does_not_run_the_consumer_forever(dag):
    command = dag.get_task("process_kafka_events").bash_command
    assert "pipeline_steps.py process" in command
    assert "consumer.py" not in command
