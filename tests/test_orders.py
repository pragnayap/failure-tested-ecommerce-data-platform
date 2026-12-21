from decimal import Decimal

import pytest
from pydantic import ValidationError

from generator import build_event, load_events
from order_event import OrderEvent

ROWS = [
    {
        "Invoice": "1001",
        "StockCode": "A1",
        "Description": "Mug",
        "Quantity": "2",
        "InvoiceDate": "2009-12-01 07:45:00",
        "Price": "2.55",
        "Customer ID": "13085",
        "Country": "United Kingdom",
    },
    {
        "Invoice": "1001",
        "StockCode": "B2",
        "Description": "Lamp",
        "Quantity": "1",
        "InvoiceDate": "2009-12-01 07:45:00",
        "Price": "10.10",
        "Customer ID": "13085",
        "Country": "United Kingdom",
    },
]


def test_rows_become_one_order_with_exact_total():
    event = build_event("1001", ROWS)
    assert len(event.items) == 2
    assert event.total() == Decimal("15.20")


def test_same_order_always_has_same_event_id():
    assert build_event("1001", ROWS).event_id == build_event("1001", ROWS).event_id


def test_event_survives_json():
    event = build_event("1001", ROWS)
    assert OrderEvent.model_validate_json(event.model_dump_json()) == event


@pytest.mark.parametrize(
    "change",
    [
        {"customer_id": None},
        {"ordered_at": "not a date"},
        {"ordered_at": "2009-12-01T07:45:00"},
        {"items": []},
        {"event_type": "unknown"},
        {"unexpected_field": 1},
    ],
)
def test_broken_order_is_rejected(change):
    data = build_event("1001", ROWS).model_dump()
    with pytest.raises(ValidationError):
        OrderEvent.model_validate({**data, **change})


@pytest.mark.parametrize("change", [{"quantity": 0}, {"unit_price": "-1"}])
def test_broken_item_is_rejected(change):
    data = build_event("1001", ROWS).model_dump()
    data["items"][0].update(change)
    with pytest.raises(ValidationError):
        OrderEvent.model_validate(data)


def test_seed_file_has_unique_orders_in_time_order():
    events = load_events("data/seed_orders.csv")
    assert events
    assert len({event.order_id for event in events}) == len(events)
    assert events == sorted(events, key=lambda event: event.ordered_at)
