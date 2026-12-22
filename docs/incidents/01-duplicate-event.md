# Incident 01: Duplicate event

Scenario from `tests/test_reliability.py::test_duplicate_event_is_counted_once`. The incident is simulated, and the figures below come from the test run.

## Summary
An order event was delivered to the `ecommerce_events` topic twice with the same `event_id`. Three messages arrived (A, B, A again) for two real events.

## Impact
None on reporting. The duplicate was not loaded, so the daily summary shows 2 orders and 15.10 product revenue on 2009-12-01. Counting the duplicate would have raised revenue to 20.20. The order count would still read 2, because it counts distinct orders. One extra row exists in `raw_events` and `pipeline_issues` for traceability.

## Detection
- The warehouse found the `event_id` already loaded and marked the second copy `duplicate` (`raw_events`: 2 accepted, 1 duplicate).
- `pipeline_issues` has one `duplicate` row with the event id.
- The RustFS report `reports/summary.json` shows `duplicate_events: 1` and `unique_events: 2`.

## Root cause
Kafka delivery is at-least-once, and a producer retry or replay can send the same event twice. Nothing upstream prevents it, so the pipeline has to. In this scenario the cause was injected by the test.

## Recovery
Automatic. The first valid copy was kept and the duplicate was skipped. All six DAG tasks succeeded, no retry happened, dbt (3 models, 10 tests) and the warehouse checks passed, and `pipeline_runs` recorded `success`. dbt's summary matches the pipeline's.

## Prevention and follow-up
- Keep `event_id` deterministic and unique per business event, as the generator does.
- Deduplication is stored in the warehouse, so it survives restarts. The per-run duplicate count in the RustFS report does not.
- Consider an alert if the duplicate rate rises sharply, since that points to an upstream retry problem.
