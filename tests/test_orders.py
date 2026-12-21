from collections import Counter
from datetime import datetime, timedelta

import pytest
from pydantic import ValidationError

from generator import MALFORMED_CHANGES, build_stream, create_event, load_events
from order_event import OrderEvent

ROW = {
    "Invoice": "1001",
    "StockCode": "A1",
    "Description": "Mug",
    "Quantity": "2",
    "InvoiceDate": "2009-12-01 07:45:00",
    "Price": "2.55",
    "Customer ID": "13085",
    "Country": "United Kingdom",
}
ORDER_FIELDS = ["order_id", "product_id", "quantity", "price", "currency"]


@pytest.fixture
def events():
    return [create_event("order_created", number, ROW) for number in range(1, 21)]


def delay(event):
    created_at = datetime.fromisoformat(event["created_at"].replace("Z", "+00:00"))
    return created_at - datetime.fromisoformat(event["event_time"].replace("Z", "+00:00"))


def test_order_created_event():
    event = create_event("order_created", 1, ROW)
    assert set(event) == set(OrderEvent.model_fields)
    assert event["order_id"] == "1001"
    assert event["quantity"] == 2
    assert event["price"] == "2.55"
    assert event["event_time"] == "2009-12-01T07:45:00Z"


def test_order_updated_changes_quantity():
    assert create_event("order_updated", 1, ROW)["quantity"] == 3


def test_order_cancelled_keeps_order_line():
    event = create_event("order_cancelled", 1, ROW)
    assert (event["order_id"], event["product_id"]) == ("1001", "A1")


def test_customer_updated_has_no_order_fields():
    event = create_event("customer_updated", 1, ROW)
    assert event["customer_id"] == "13085"
    assert all(event[field] is None for field in ORDER_FIELDS)


def test_event_id_is_repeatable_and_unique():
    first = create_event("order_created", 1, ROW)["event_id"]
    assert create_event("order_created", 1, ROW)["event_id"] == first
    assert create_event("order_created", 2, ROW)["event_id"] != first
    assert create_event("order_updated", 1, ROW)["event_id"] != first


def test_duplicate_is_an_exact_copy(events):
    stream = build_stream(events, normal=10, duplicate=2)
    unique = {event["event_id"]: event for event in stream}
    assert len(stream) == 12
    assert len(unique) == 10
    assert all(event == unique[event["event_id"]] for event in stream)


def test_late_event_arrives_last_and_keeps_event_time(events):
    stream = build_stream(events, normal=10, late=1)
    assert delay(stream[-1]) == timedelta(days=1)
    assert stream[-1]["event_time"] == events[10]["event_time"]
    assert all(delay(event) == timedelta(seconds=1) for event in stream[:-1])


def test_only_malformed_events_fail_validation(events):
    count = len(MALFORMED_CHANGES)
    rejected = 0
    for event in build_stream(events, normal=10, malformed=count):
        try:
            OrderEvent.model_validate(event)
        except ValidationError:
            rejected += 1
    assert rejected == count


@pytest.mark.parametrize("change", MALFORMED_CHANGES)
def test_each_malformed_change_is_rejected(change):
    event = create_event("order_created", 1, ROW)
    with pytest.raises(ValidationError):
        OrderEvent.model_validate({**event, **change})


@pytest.mark.parametrize("field", ORDER_FIELDS)
def test_order_event_requires_order_fields(field):
    event = create_event("order_created", 1, ROW)
    with pytest.raises(ValidationError):
        OrderEvent.model_validate({**event, field: None})


def test_too_many_events_are_rejected(events):
    with pytest.raises(ValueError):
        build_stream(events, normal=21)


def test_seed_file_creates_all_event_types():
    events = load_events("data/seed_orders.csv")
    assert len({event["event_id"] for event in events}) == len(events)
    assert {event["event_type"] for event in events} == {
        "order_created",
        "order_updated",
        "order_cancelled",
        "customer_updated",
    }


def test_updates_and_cancellations_match_one_order_line():
    events = load_events("data/seed_orders.csv")
    created = Counter(
        (event["order_id"], event["product_id"])
        for event in events
        if event["event_type"] == "order_created"
    )
    for event in events:
        if event["event_type"] in ["order_updated", "order_cancelled"]:
            assert created[event["order_id"], event["product_id"]] == 1
