import json
from datetime import datetime, timezone
from decimal import Decimal

import pytest

from generator import create_event, make_late
from order_event import OrderEvent
from tests.test_orders import ROW
from warehouse import Warehouse, line_type


@pytest.fixture
def wh():
    warehouse = Warehouse(":memory:")
    yield warehouse
    warehouse.close()


def make(event_type="order_created", number=1, **row_changes):
    return OrderEvent.model_validate(create_event(event_type, number, {**ROW, **row_changes}))


def rows(wh, sql):
    return wh.con.execute(sql).fetchall()


def test_tables_exist(wh):
    names = {r[0] for r in rows(wh, "SHOW TABLES")}
    assert {"raw_events", "clean_orders", "daily_order_summary", "pipeline_issues"} <= names


def test_valid_event_goes_to_raw_and_clean(wh):
    wh.load_valid(make())
    assert rows(wh, "SELECT status FROM raw_events") == [("accepted",)]
    assert rows(wh, "SELECT order_id, line_amount, line_type FROM clean_orders") == [
        ("1001", Decimal("5.10"), "product")
    ]


def test_duplicate_is_excluded_from_clean_and_logged(wh):
    event = make()
    wh.load_valid(event)
    wh.load_valid(event)
    assert rows(wh, "SELECT count(*) FROM clean_orders") == [(1,)]
    assert rows(wh, "SELECT status FROM raw_events ORDER BY raw_id") == [("accepted",), ("duplicate",)]
    assert rows(wh, "SELECT issue_type FROM pipeline_issues") == [("duplicate",)]
    wh.build_summary()
    assert wh.run_checks() == []


def test_quarantined_event_is_excluded_from_clean_and_logged(wh):
    bad = {**create_event("order_created", 1, ROW), "quantity": -1}
    wh.record_rejected(json.dumps(bad).encode(), "quantity: too small")
    wh.record_rejected(b"not json", "invalid JSON")
    assert rows(wh, "SELECT count(*) FROM clean_orders") == [(0,)]
    assert rows(wh, "SELECT status FROM raw_events") == [("quarantined",), ("quarantined",)]
    assert rows(wh, "SELECT reason FROM pipeline_issues ORDER BY raw_id")[0] == ("quantity: too small",)
    assert rows(wh, "SELECT count(*) FROM pipeline_issues WHERE issue_type = 'quarantined'") == [(2,)]
    wh.build_summary()
    assert wh.run_checks() == []


def test_quarantined_copy_does_not_block_valid_event_with_same_id(wh):
    good = create_event("order_created", 1, ROW)
    wh.record_rejected(json.dumps({**good, "quantity": -1}).encode(), "bad")
    wh.load_valid(OrderEvent.model_validate(good))
    assert rows(wh, "SELECT count(*) FROM clean_orders") == [(1,)]
    wh.build_summary()
    assert wh.run_checks() == []


def test_customer_updated_is_not_an_order(wh):
    wh.load_valid(make("customer_updated"))
    wh.load_valid(make("customer_updated"))
    assert rows(wh, "SELECT count(*) FROM clean_orders") == [(0,)]
    assert rows(wh, "SELECT status FROM raw_events ORDER BY raw_id") == [("non_order",), ("duplicate",)]


@pytest.mark.parametrize(
    "code, expected",
    [("85048", "product"), ("POST", "postage"), ("C2", "postage"), ("M", "manual")],
)
def test_line_type(code, expected):
    assert line_type(code) == expected


def test_summary_keeps_postage_and_manual_out_of_product_revenue(wh):
    wh.load_valid(make(number=1, Invoice="A", StockCode="P1", Quantity="2", Price="3.00"))
    wh.load_valid(make(number=2, Invoice="A", StockCode="POST", Quantity="1", Price="4.50"))
    wh.load_valid(make(number=3, Invoice="A", StockCode="M", Quantity="1", Price="10.00"))
    wh.build_summary()
    assert rows(wh, "SELECT * FROM daily_order_summary") == [
        (datetime(2009, 12, 1).date(), 1, Decimal("6.00"), Decimal("4.50"), Decimal("10.00"), 0)
    ]
    wh.build_summary()
    assert wh.run_checks() == []


def test_summary_counts_cancelled_orders_on_their_event_date(wh):
    wh.load_valid(make("order_created", 1, Invoice="A"))
    wh.load_valid(make("order_created", 2, Invoice="B"))
    wh.load_valid(make("order_cancelled", 2, Invoice="B", InvoiceDate="2009-12-02 09:00:00"))
    wh.build_summary()
    result = rows(wh, "SELECT order_date::VARCHAR, order_count, cancelled_order_count FROM daily_order_summary ORDER BY 1")
    assert result == [("2009-12-01", 2, 0), ("2009-12-02", 0, 1)]


def test_late_event_lands_on_event_date_and_duplicates_are_not_double_counted(wh):
    late = OrderEvent.model_validate(make_late(create_event("order_created", 1, ROW)))
    wh.load_valid(late)
    wh.load_valid(late)
    wh.build_summary()
    assert rows(wh, "SELECT order_date::VARCHAR, order_count, product_revenue FROM daily_order_summary") == [
        ("2009-12-01", 1, Decimal("5.10"))
    ]


def test_summary_rebuild_is_repeatable(wh):
    wh.load_valid(make())
    wh.build_summary()
    wh.build_summary()
    assert rows(wh, "SELECT count(*) FROM daily_order_summary") == [(1,)]


def test_checks_detect_a_bad_clean_row(wh):
    wh.load_valid(make())
    wh.con.execute("UPDATE raw_events SET status = 'duplicate'")
    assert wh.run_checks() != []
