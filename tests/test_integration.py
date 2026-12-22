"""Needs `docker compose up -d`. Skipped automatically if Kafka or RustFS is down."""
import json
import socket
import uuid

import pytest

from consumer import BUCKET, make_consumer, make_rustfs_client, process
from generator import create_event
from producer import make_producer
from tests.test_orders import ROW


def reachable(port):
    try:
        socket.create_connection(("localhost", port), timeout=1).close()
        return True
    except OSError:
        return False


pytestmark = pytest.mark.skipif(
    not (reachable(9092) and reachable(9000)), reason="local Kafka/RustFS not running"
)


def test_bad_events_are_quarantined_and_good_ones_accepted():
    topic = f"it_events_{uuid.uuid4().hex[:8]}"
    good = create_event("order_created", 1, ROW)
    payloads = [
        json.dumps(good),
        json.dumps({**good, "quantity": -1}),
        "not json",
        json.dumps({**create_event("order_created", 2, ROW)}),
    ]
    producer = make_producer()
    for payload in payloads:
        producer.produce(topic, value=payload)
    assert producer.flush(10) == 0

    client = make_rustfs_client()
    consumer = make_consumer(topic=topic, group_id=topic)
    try:
        result = process(consumer, client, max_idle_seconds=10)
    finally:
        consumer.close()

    assert result == (2, 2)
    objects = client.list_objects_v2(Bucket=BUCKET, Prefix=f"{topic}/")["Contents"]
    assert len(objects) == 2
    reasons = [
        json.loads(client.get_object(Bucket=BUCKET, Key=o["Key"])["Body"].read())["reason"]
        for o in objects
    ]
    assert any("quantity" in reason for reason in reasons)
    assert any("JSON" in reason for reason in reasons)


def test_duplicates_and_late_events_are_reported():
    from consumer import ensure_bucket
    from generator import make_late
    from report import EventTracker, write_report

    topic = f"it_events_{uuid.uuid4().hex[:8]}"
    normal = create_event("order_created", 1, ROW)
    payloads = [
        normal,
        normal,  # duplicate
        make_late(create_event("order_created", 2, ROW)),  # created a day after event_time
        {**normal, "quantity": -1, "event_id": "bad"},  # invalid
    ]
    producer = make_producer()
    for payload in payloads:
        producer.produce(topic, value=json.dumps(payload))
    assert producer.flush(10) == 0

    client = make_rustfs_client()
    ensure_bucket(client, "reports")
    tracker = EventTracker()
    consumer = make_consumer(topic=topic, group_id=topic)
    try:
        result = process(consumer, client, max_idle_seconds=10, on_valid=tracker.add)
    finally:
        consumer.close()
    write_report(client, tracker, key=f"{topic}.json")

    assert result == (3, 1)
    report = json.loads(client.get_object(Bucket="reports", Key=f"{topic}.json")["Body"].read())
    assert report["unique_events"] == 2
    assert report["duplicate_events"] == 1
    assert report["late_events"] == 1
    assert report["daily_counts"] == {"2009-12-01": {"order_created": 2}}


def test_warehouse_loads_only_clean_non_duplicate_events():
    from generator import make_late
    from report import EventTracker
    from warehouse import Warehouse

    topic = f"it_events_{uuid.uuid4().hex[:8]}"
    normal = create_event("order_created", 1, ROW)
    payloads = [
        json.dumps(normal),
        json.dumps(normal),  # duplicate
        json.dumps(make_late(create_event("order_created", 2, {**ROW, "Invoice": "1002"}))),  # late, still 2009-12-01
        json.dumps({**normal, "quantity": -1}),  # quarantined
        "not json",  # quarantined
    ]
    producer = make_producer()
    for payload in payloads:
        producer.produce(topic, value=payload)
    assert producer.flush(10) == 0

    warehouse = Warehouse(":memory:")
    consumer = make_consumer(topic=topic, group_id=topic)
    try:
        process(
            consumer,
            make_rustfs_client(),
            max_idle_seconds=10,
            on_valid=warehouse.load_valid,
            on_reject=warehouse.record_rejected,
        )
    finally:
        consumer.close()
    warehouse.build_summary()

    con = warehouse.con
    statuses = dict(con.execute("SELECT status, count(*) FROM raw_events GROUP BY status").fetchall())
    assert statuses == {"accepted": 2, "duplicate": 1, "quarantined": 2}
    assert con.execute("SELECT count(*) FROM clean_orders").fetchone()[0] == 2
    assert con.execute("SELECT count(*) FROM pipeline_issues").fetchone()[0] == 3
    assert con.execute(
        "SELECT order_date::VARCHAR, order_count FROM daily_order_summary"
    ).fetchall() == [("2009-12-01", 2)]
    assert warehouse.run_checks() == []
    warehouse.close()
