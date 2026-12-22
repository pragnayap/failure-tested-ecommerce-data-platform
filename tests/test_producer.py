import json

import pytest

from generator import create_event
from producer import TOPIC, KafkaConnectionError, publish_events
from tests.test_orders import ROW


class FakeProducer:
    def __init__(self, fail_delivery=False, unflushed=0):
        self.messages = []
        self.fail_delivery = fail_delivery
        self.unflushed = unflushed

    def produce(self, topic, key, value, on_delivery):
        self.messages.append((topic, key, value))
        on_delivery("broker down" if self.fail_delivery else None, None)

    def poll(self, timeout):
        pass

    def flush(self, timeout):
        return self.unflushed


def test_valid_events_are_published_as_json():
    event = create_event("order_created", 1, ROW)
    producer = FakeProducer()
    assert publish_events(producer, [event]) == (1, 0)
    topic, key, value = producer.messages[0]
    assert topic == TOPIC == "ecommerce_events"
    assert key == "1001"
    assert json.loads(value)["event_id"] == event["event_id"]


def test_invalid_events_are_not_published():
    good = create_event("order_created", 1, ROW)
    bad = {**good, "quantity": -1}
    producer = FakeProducer()
    assert publish_events(producer, [good, bad]) == (1, 1)
    assert len(producer.messages) == 1


def test_customer_event_uses_customer_id_as_key():
    producer = FakeProducer()
    publish_events(producer, [create_event("customer_updated", 1, ROW)])
    assert producer.messages[0][1] == "13085"


def test_delivery_failure_raises():
    with pytest.raises(KafkaConnectionError):
        publish_events(FakeProducer(fail_delivery=True), [create_event("order_created", 1, ROW)])


def test_undelivered_messages_raise():
    with pytest.raises(KafkaConnectionError):
        publish_events(FakeProducer(unflushed=1), [create_event("order_created", 1, ROW)])
