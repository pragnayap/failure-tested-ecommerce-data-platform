import json
from decimal import Decimal

import pytest
from streamlit.testing.v1 import AppTest

import warehouse
from dashboard_data import WarehouseUnavailable, connect, load
from generator import create_event, make_late
from order_event import OrderEvent
from pipeline_steps import record_status
from tests.test_orders import ROW
from warehouse import Warehouse


def order(number, invoice, event_type="order_created", **row):
    return OrderEvent.model_validate(create_event(event_type, number, {**ROW, "Invoice": invoice, **row}))


@pytest.fixture
def populated(tmp_path):
    path = str(tmp_path / "wh.duckdb")
    wh = Warehouse(path)
    first = order(1, "1001", Quantity="2", Price="2.55")
    wh.load_valid(first)
    wh.load_valid(first)  # duplicate
    wh.load_valid(OrderEvent.model_validate(make_late(create_event("order_created", 2, {**ROW, "Invoice": "1002"}))))
    wh.load_valid(order(3, "1003", "order_cancelled"))
    wh.record_rejected(json.dumps({**create_event("order_created", 4, ROW), "quantity": -1}).encode(), "quantity: bad")
    wh.record_rejected(b"not json", "invalid JSON")
    wh.build_summary()
    wh.close()
    return path


def read(path):
    con = connect(path)
    try:
        return load(con)
    finally:
        con.close()


def test_missing_database_is_reported(tmp_path):
    with pytest.raises(WarehouseUnavailable, match="No database found"):
        connect(str(tmp_path / "nope.duckdb"))


def test_empty_warehouse_loads_with_zeros(tmp_path):
    path = str(tmp_path / "wh.duckdb")
    Warehouse(path).close()
    data = read(path)
    assert data["daily"].empty
    assert (data["quarantined"], data["duplicates"], data["late"], data["raw_total"]) == (0, 0, 0, 0)
    assert data["last_success"] is None and data["last_failure"] is None


def test_database_without_tables_is_reported(tmp_path):
    import duckdb

    path = str(tmp_path / "other.duckdb")
    duckdb.connect(path).close()
    with pytest.raises(WarehouseUnavailable, match="no .* table"):
        read(path)


def test_counts_and_daily_totals(populated):
    data = read(populated)
    assert data["quarantined"] == 2
    assert data["duplicates"] == 1
    assert data["late"] == 1
    daily = data["daily"]
    assert len(daily) == 1
    row = daily.iloc[0]
    assert (row["order_count"], row["cancelled_order_count"]) == (2, 1)
    assert Decimal(str(row["product_revenue"])) == Decimal("10.20")  # two order_created lines of 2 x 2.55


def test_latest_success_failure_and_recovery(populated):
    record_status("run-1", "success", "", populated)
    record_status("run-2", "failed", "dbt_test", populated)
    data = read(populated)
    assert data["last_success"][0] == "run-1"
    assert data["last_failure"][0] == "run-2" and data["last_failure"][2] == "dbt_test"
    assert data["recovery"] is None  # nothing has succeeded since the failure

    record_status("run-3", "success", "", populated)
    data = read(populated)
    assert data["last_success"][0] == "run-3"
    assert data["recovery"][0] == "run-3"


def run_app(monkeypatch, path):
    monkeypatch.setattr(warehouse, "DEFAULT_PATH", path)
    app = AppTest.from_file("dashboard.py", default_timeout=30)
    app.run()
    assert not app.exception
    return app


def test_page_explains_a_missing_database(monkeypatch, tmp_path):
    app = run_app(monkeypatch, str(tmp_path / "nope.duckdb"))
    assert "No database found" in app.warning[0].value


def test_page_explains_an_empty_database(monkeypatch, tmp_path):
    path = str(tmp_path / "wh.duckdb")
    Warehouse(path).close()
    app = run_app(monkeypatch, path)
    assert any("database is empty" in info.value for info in app.info)
    assert [m.label for m in app.metric] == ["Quarantined events", "Duplicate events", "Late events"]


def test_page_shows_the_numbers(monkeypatch, populated):
    record_status("run-1", "failed", "dbt_run", populated)
    record_status("run-2", "success", "", populated)
    app = run_app(monkeypatch, populated)
    assert {m.label: m.value for m in app.metric} == {
        "Quarantined events": "2",
        "Duplicate events": "1",
        "Late events": "1",
    }
    page = " ".join(el.value for el in list(app.markdown) + list(app.success))
    assert "run-2" in page and "run-1" in page and "Recovered" in page
