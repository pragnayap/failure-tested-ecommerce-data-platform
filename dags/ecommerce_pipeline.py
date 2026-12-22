"""Scheduled batch run of the local pipeline. Airflow only coordinates:
the steps are plain commands in this repo, and Kafka and RustFS keep running in Docker.

    process_kafka_events -> build_daily_summary -> dbt_run -> dbt_test
                         -> warehouse_checks -> record_pipeline_status

Controlled failure to see retries work:
    airflow dags test ecommerce_pipeline --conf '{"fail_first_attempts": 1}'
"""
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.exceptions import AirflowException
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.utils.state import TaskInstanceState
from airflow.utils.trigger_rule import TriggerRule

PROJECT = Path(__file__).resolve().parents[1]
PYTHON = PROJECT / ".venv" / "bin" / "python"  # the project env, kept separate from Airflow's
DBT = PROJECT / ".venv" / "bin" / "dbt"
STEPS = f"cd {PROJECT} && {PYTHON} pipeline_steps.py"
DBT_CMD = f"cd {PROJECT}/ecommerce_dbt && {DBT}"


def record_status(**context):
    """Runs even when earlier tasks failed, saves the outcome, then fails the run if needed."""
    run = context["dag_run"]
    failed = [
        ti.task_id
        for ti in run.get_task_instances()
        if ti.task_id != "record_pipeline_status"
        and ti.state in (TaskInstanceState.FAILED, TaskInstanceState.UPSTREAM_FAILED)
    ]
    status = "failed" if failed else "success"
    import subprocess

    subprocess.run(
        [
            str(PYTHON), "pipeline_steps.py", "status",
            "--run-id", run.run_id, "--status", status, "--failed-tasks", ",".join(failed),
        ],
        cwd=PROJECT,
        check=True,
    )
    if failed:
        raise AirflowException(f"Pipeline failed in: {', '.join(failed)}")


with DAG(
    dag_id="ecommerce_pipeline",
    description="Process Kafka events, load DuckDB, run dbt models and tests, record status",
    schedule="@hourly",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,  # DuckDB allows one writer at a time
    default_args={"retries": 0},
    tags=["ecommerce"],
) as dag:
    process_kafka_events = BashOperator(
        task_id="process_kafka_events",
        # Reads new events, quarantines bad ones, loads accepted ones into DuckDB, then stops.
        bash_command=(
            f"{STEPS} process --attempt {{{{ ti.try_number }}}} "
            "--fail-first-attempts {{ dag_run.conf.get('fail_first_attempts', 0) if dag_run.conf else 0 }}"
        ),
        retries=2,
        retry_delay=timedelta(seconds=10),
    )

    build_daily_summary = BashOperator(
        task_id="build_daily_summary", bash_command=f"{STEPS} summary"
    )

    dbt_run = BashOperator(
        task_id="dbt_run", bash_command=f"{DBT_CMD} run --profiles-dir ."
    )

    dbt_test = BashOperator(
        task_id="dbt_test", bash_command=f"{DBT_CMD} test --profiles-dir ."
    )

    warehouse_checks = BashOperator(
        task_id="warehouse_checks", bash_command=f"{STEPS} checks"
    )

    record_pipeline_status = PythonOperator(
        task_id="record_pipeline_status",
        python_callable=record_status,
        trigger_rule=TriggerRule.ALL_DONE,
    )

    (
        process_kafka_events
        >> build_daily_summary
        >> dbt_run
        >> dbt_test
        >> warehouse_checks
        >> record_pipeline_status
    )
