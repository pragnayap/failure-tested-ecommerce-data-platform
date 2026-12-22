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
