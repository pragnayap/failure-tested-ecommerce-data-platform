"""Command-line steps run by the Airflow DAG. Each step exits non-zero on failure.

    python pipeline_steps.py process [--attempt N --fail-first-attempts M]
    python pipeline_steps.py summary
    python pipeline_steps.py checks
    python pipeline_steps.py status --run-id ID --status success|failed [--failed-tasks a,b]
"""
import argparse
import os
import sys

from consumer import RUSTFS_URL, consume_batch
from producer import BOOTSTRAP_SERVERS, TOPIC as DEFAULT_TOPIC
from warehouse import DEFAULT_PATH, Warehouse


# The environment overrides let the end-to-end tests use their own topic and consumer group.
TOPIC = os.environ.get("PIPELINE_TOPIC", DEFAULT_TOPIC)
GROUP_ID = os.environ.get("PIPELINE_GROUP_ID", "event-validator")


def process(attempt, fail_first_attempts, max_idle_seconds, warehouse_path=DEFAULT_PATH):
    """Consume what is on the topic, then stop. Airflow schedules this; it never runs forever."""
    if attempt <= fail_first_attempts:
        raise RuntimeError(f"Controlled failure on attempt {attempt} (fail_first_attempts={fail_first_attempts})")
    accepted, rejected, tracker = consume_batch(
        BOOTSTRAP_SERVERS, TOPIC, RUSTFS_URL, GROUP_ID, warehouse_path, max_idle_seconds
    )
    summary = tracker.summary()
    print(
        f"Accepted {accepted}, rejected {rejected}, unique {summary['unique_events']}, "
        f"duplicates {summary['duplicate_events']}, late {summary['late_events']}"
    )


def build_summary(warehouse_path=DEFAULT_PATH):
    warehouse = Warehouse(warehouse_path)
    try:
        warehouse.build_summary()
    finally:
        warehouse.close()


def run_checks(warehouse_path=DEFAULT_PATH):
    warehouse = Warehouse(warehouse_path)
    try:
        failed = warehouse.run_checks()
    finally:
        warehouse.close()
    if failed:
        raise RuntimeError(f"Warehouse checks failed: {failed}")
    print("Warehouse checks passed")


def record_status(run_id, status, failed_tasks="", warehouse_path=DEFAULT_PATH):
    warehouse = Warehouse(warehouse_path)
    try:
        warehouse.con.execute("DELETE FROM pipeline_runs WHERE run_id = ?", [run_id])  # reruns replace
        warehouse.con.execute(
            "INSERT INTO pipeline_runs (run_id, status, failed_tasks) VALUES (?, ?, ?)",
            [run_id, status, failed_tasks],
        )
    finally:
        warehouse.close()
    print(f"Recorded run {run_id}: {status}")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("step", choices=["process", "summary", "checks", "status"])
    parser.add_argument("--attempt", type=int, default=1)
    parser.add_argument("--fail-first-attempts", type=int, default=0)
    parser.add_argument("--max-idle-seconds", type=float, default=10)
    parser.add_argument("--run-id")
    parser.add_argument("--status", choices=["success", "failed"])
    parser.add_argument("--failed-tasks", default="")
    parser.add_argument("--warehouse", default=DEFAULT_PATH)
    args = parser.parse_args()

    try:
        if args.step == "process":
            process(args.attempt, args.fail_first_attempts, args.max_idle_seconds, args.warehouse)
        elif args.step == "summary":
            build_summary(args.warehouse)
        elif args.step == "checks":
            run_checks(args.warehouse)
        else:
            if not (args.run_id and args.status):
                parser.error("status needs --run-id and --status")
            record_status(args.run_id, args.status, args.failed_tasks, args.warehouse)
    except Exception as error:
        sys.exit(f"Error: {error}")


if __name__ == "__main__":
    main()
