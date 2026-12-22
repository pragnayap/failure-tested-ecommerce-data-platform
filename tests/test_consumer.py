import json

import pytest

from consumer import BUCKET, process, quarantine, validate
from generator import create_event
from tests.test_orders import ROW


class FakeMessage:
    def __init__(self, value, offset=0, error=None):
        self._value, self._offset, self._error = value, offset, error

    def value(self):
        return self._value

    def error(self):
        return self._error

    def topic(self):
        return "ecommerce_events"

    def partition(self):
        return 0

    def offset(self):
        return self._offset


class FakeConsumer:
    def __init__(self, messages):
        self.messages = list(messages)
        self.committed = []

    def poll(self, timeout):
        return self.messages.pop(0) if self.messages else None

    def commit(self, message):
        self.committed.append(message.offset())


class FakeRustFS:
    def __init__(self, fail=False):
        self.objects = {}
        self.fail = fail

    def put_object(self, Bucket, Key, Body):
        if self.fail:
            raise ConnectionError("RustFS down")
        self.objects[(Bucket, Key)] = Body


def as_message(event, offset):
    return FakeMessage(json.dumps(event).encode(), offset)


def good(number):
    return create_event("order_created", number, ROW)


def test_valid_event_is_accepted():
    event, reason = validate(json.dumps(good(1)).encode())
    assert reason is None and event.order_id == "1001"


@pytest.mark.parametrize(
    "raw, expected",
    [
        (json.dumps({**good(1), "quantity": -1}).encode(), "quantity"),
        (json.dumps({**good(1), "event_type": "unknown"}).encode(), "event_type"),
        (json.dumps({**good(1), "customer_id": None}).encode(), "customer_id"),
        (b"not json at all", "JSON"),
        (b"\xff\xfe", "JSON"),
    ],
)
def test_malformed_event_is_rejected_with_reason(raw, expected):
    event, reason = validate(raw)
    assert event is None
    assert expected in reason


def test_rejected_event_is_written_to_quarantine_with_reason():
    client = FakeRustFS()
    bad = {**good(1), "quantity": -1}
    key = quarantine(client, as_message(bad, 7), "quantity: too small")
    record = json.loads(client.objects[(BUCKET, key)])
    assert key == "ecommerce_events/partition-0/offset-7.json"
    assert record["reason"] == "quantity: too small"
    assert json.loads(record["raw_event"]) == bad
    assert record["offset"] == 7


def test_invalid_events_do_not_stop_valid_ones():
    messages = [
        as_message(good(1), 0),
        FakeMessage(b"garbage", 1),
        as_message({**good(2), "price": "abc"}, 2),
        as_message(good(3), 3),
    ]
    consumer, client, seen = FakeConsumer(messages), FakeRustFS(), []
    result = process(consumer, client, max_idle_seconds=0, on_valid=seen.append)
    assert result == (2, 2)
    assert [event.order_id for event in seen] == ["1001", "1001"]
    assert len(client.objects) == 2
    assert consumer.committed == [0, 1, 2, 3]


def test_kafka_error_messages_are_skipped():
    consumer = FakeConsumer([FakeMessage(None, 0, error="broker error"), as_message(good(1), 1)])
    assert process(consumer, FakeRustFS(), max_idle_seconds=0) == (1, 0)


def test_failed_quarantine_write_does_not_commit():
    consumer = FakeConsumer([FakeMessage(b"garbage", 0)])
    with pytest.raises(ConnectionError):
        process(consumer, FakeRustFS(fail=True), max_idle_seconds=0)
    assert consumer.committed == []
