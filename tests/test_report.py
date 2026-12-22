import json
from datetime import datetime, timedelta, timezone

from consumer import process
from generator import create_event, make_late
from order_event import OrderEvent
from report import EventTracker, write_report
from tests.test_consumer import FakeConsumer, FakeMessage, FakeRustFS, as_message
from tests.test_orders import ROW


def event(number=1, event_type="order_created"):
    return OrderEvent.model_validate(create_event(event_type, number, ROW))


def test_same_event_id_is_counted_once():
    tracker = EventTracker()
    first = event(1)
    assert tracker.add(first) == "new"
    assert tracker.add(first) == "duplicate"
    assert tracker.add(first.model_copy()) == "duplicate"
    summary = tracker.summary()
    assert summary["unique_events"] == 1
    assert summary["duplicate_events"] == 2
    assert summary["daily_counts"] == {"2009-12-01": {"order_created": 1}}


def test_first_copy_is_kept():
    tracker = EventTracker()
    tracker.add(event(1))
    changed = event(1).model_copy(update={"event_time": datetime(2010, 1, 5, tzinfo=timezone.utc)})
    assert tracker.add(changed) == "duplicate"
    assert list(tracker.summary()["daily_counts"]) == ["2009-12-01"]


def test_late_event_goes_into_its_event_date_and_is_counted_late():
    tracker = EventTracker()
    late = OrderEvent.model_validate(make_late(create_event("order_created", 1, ROW)))
    assert late.created_at - late.event_time == timedelta(days=1)
    tracker.add(late)
    tracker.add(event(2))
    summary = tracker.summary()
    assert summary["late_events"] == 1
    assert summary["daily_counts"] == {"2009-12-01": {"order_created": 2}}  # not 2009-12-02


def test_business_date_uses_utc_event_time():
    tracker = EventTracker()
    # 23:30 on 1 Dec in UTC-5 is 04:30 on 2 Dec in UTC
    moved = event(1).model_copy(
        update={"event_time": datetime(2009, 12, 1, 23, 30, tzinfo=timezone(timedelta(hours=-5)))}
    )
    tracker.add(moved)
    assert list(tracker.summary()["daily_counts"]) == ["2009-12-02"]


def test_duplicates_and_late_events_do_not_stop_processing():
    late = make_late(create_event("order_created", 2, ROW))
    normal = create_event("order_created", 1, ROW)
    messages = [
        as_message(normal, 0),
        as_message(normal, 1),  # duplicate
        FakeMessage(b"garbage", 2),  # invalid
        as_message(late, 3),
        as_message(create_event("order_updated", 4, ROW), 4),
    ]
    tracker = EventTracker()
    result = process(FakeConsumer(messages), FakeRustFS(), max_idle_seconds=0, on_valid=tracker.add)
    assert result == (4, 1)
    summary = tracker.summary()
    assert (summary["unique_events"], summary["duplicate_events"], summary["late_events"]) == (3, 1, 1)
    assert summary["daily_counts"]["2009-12-01"] == {"order_created": 2, "order_updated": 1}


def test_report_is_written():
    tracker, client = EventTracker(), FakeRustFS()
    tracker.add(event(1))
    write_report(client, tracker)
    assert json.loads(client.objects[("reports", "summary.json")])["unique_events"] == 1
