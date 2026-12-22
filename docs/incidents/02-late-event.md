# Incident 02: Late event

Scenario from `tests/test_reliability.py::test_late_event_lands_on_its_event_date`. The incident is simulated, and the figures below come from the test run.

## Summary
An order that happened on 2009-12-01 was created and delivered one day later, after an order from 2009-12-02 had already been processed.

## Impact
None on correctness. The late order is counted on 2009-12-01 (its `event_time`), not 2009-12-02 (when it arrived). The summary shows 2 orders and 15.10 revenue on 12-01, and 1 order and 3.00 revenue on 12-02. Any report for 12-01 produced before the late event arrived would have been 1 order and 10.00 short, and a rebuild corrects it.

## Detection
The event's `created_at` was more than one hour after its `event_time`, so it was counted as late. The RustFS report shows `late_events: 1`. All three events were accepted and none were quarantined.

## Root cause
Delayed delivery between the store and Kafka, such as a producer or network backlog. In this scenario the cause was injected by the test.

## Recovery
Automatic. Business dates come from `event_time` and the summary is rebuilt from `clean_orders` on every run, so the late event lands in the right day with no manual step. All six tasks succeeded, there was no retry, dbt matched the pipeline's summary, and `pipeline_runs` recorded `success`.

## Prevention and follow-up
- Previously published summaries for an earlier date can change when a late event arrives. Anyone reading them should treat recent dates as provisional.
- The late threshold is a one-hour constant (`LATE_AFTER` in `report.py`).
- The late-event count lives only in the RustFS report, which is overwritten on each run. Storing it in the warehouse would keep a history.
