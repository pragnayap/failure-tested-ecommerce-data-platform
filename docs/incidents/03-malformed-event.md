# Incident 03: Malformed events

Scenario from `tests/test_reliability.py::test_malformed_events_are_quarantined_and_valid_ones_continue`. The incident is simulated, and the figures below come from the test run.

## Summary
Three bad messages were mixed in with three valid ones: an event with `quantity: -1`, an event with the unknown type `order_teleported`, and a message that was not JSON at all. Valid events came both before and after them.

## Impact
The three bad events are not in the warehouse, so their orders are missing from the totals until someone fixes and resends them. The summary shows 3 orders and 18.10 revenue, from the three valid events only. Nothing was lost: each bad message is kept in RustFS.

## Detection
- Validation against `OrderEvent` rejected each message. Each got a quarantine object in the `quarantine` bucket holding the raw message, the reason (the field and rule, or invalid JSON), and its Kafka offset (1, 3 and 4).
- `raw_events` shows 3 accepted and 3 quarantined. `pipeline_issues` has 3 `quarantined` rows.

## Root cause
Bad data reached the topic. The producer in this repo validates before publishing, so these messages came from something that bypasses it, which the test simulates by writing straight to Kafka.

## Recovery
The pipeline kept going. The valid events after the bad ones were loaded, all six tasks succeeded, dbt matched, and `pipeline_runs` recorded `success`. Bad events are not a pipeline failure, since quarantining them is the expected handling. To recover the lost orders, fix the source and publish corrected events. A quarantined event does not block a valid one with the same `event_id`.

## Prevention and follow-up
- There is no replay tool for quarantined events yet. Resending is manual.
- Nothing alerts on quarantine counts. A rising count should be reviewed.
- Find and fix whatever writes to the topic without validation.
