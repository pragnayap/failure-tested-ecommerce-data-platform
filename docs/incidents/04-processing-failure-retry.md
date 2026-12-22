# Incident 04: Processing failure with Airflow retry

Scenario from `tests/test_reliability.py::test_forced_processing_failure_is_retried_by_airflow`. The failure is forced by running the DAG with `{"fail_first_attempts": 1}`, and the figures below come from the test run.

## Summary
The first attempt of `process_kafka_events` failed on purpose (`Controlled failure on attempt 1`). Airflow marked it `UP_FOR_RETRY`, waited 10 seconds, and the second attempt succeeded.

## Impact
About 10 seconds of delay. No data was lost or counted twice: 2 events accepted, 0 duplicates, 0 issues. The summary shows 2 orders and 15.10 revenue.

## Detection
- The Airflow log shows the failure message and the `UP_FOR_RETRY` state for `process_kafka_events` only.
- The task later shows `SUCCESS` exactly once.
- `pipeline_runs` has one row for the run with status `success`.

## Root cause
Injected by the test. The same behaviour would handle a short outage of Kafka or RustFS, which also makes the processing task fail.

## Recovery
Automatic. The task is set to retry twice with a 10-second delay. The failed attempt stopped before reading Kafka, and the consumer commits offsets only after each message is handled, so the retry read every event once. The later tasks (`build_daily_summary`, `dbt_run`, `dbt_test`, `warehouse_checks`, `record_pipeline_status`) then ran normally, with dbt and the warehouse checks passing.

## Prevention and follow-up
- Not tested end to end: a failure that outlasts all retries, which should record a `failed` status and fail the run. Only the status-writing code is unit-tested.
- Not tested: a failure halfway through a batch. Re-read events would be recorded as duplicates, but this has not been run live.
- The retry settings (2 retries, 10 seconds) suit a local setup. A real deployment would likely want a longer delay.
