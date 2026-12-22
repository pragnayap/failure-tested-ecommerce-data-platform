import argparse
import json
import sys

from pydantic import ValidationError

from generator import SEED_FILE, build_stream, load_events
from order_event import OrderEvent

TOPIC = "ecommerce_events"
BOOTSTRAP_SERVERS = "localhost:9092"


class KafkaConnectionError(Exception):
    pass


def make_producer(bootstrap_servers=BOOTSTRAP_SERVERS):
    from confluent_kafka import KafkaException, Producer

    producer = Producer({"bootstrap.servers": bootstrap_servers, "log_level": 0})
    try:
        producer.list_topics(timeout=5)  # fails fast if Kafka is unreachable
    except KafkaException as error:
        raise KafkaConnectionError(f"Cannot reach Kafka at {bootstrap_servers}: {error}")
    return producer


def publish_events(producer, events, topic=TOPIC):
    """Validate each event, then publish it as JSON. Returns (published, rejected)."""
    failures = []

    def on_delivery(error, message):
        if error is not None:
            failures.append(str(error))

    published = rejected = 0
    for event in events:
        try:
            valid = OrderEvent.model_validate(event)
        except ValidationError as error:
            print(f"Skipping invalid event: {error.errors()[0]['msg']}", file=sys.stderr)
            rejected += 1
            continue
        producer.produce(
            topic,
            key=valid.order_id or valid.customer_id,
            value=valid.model_dump_json(),
            on_delivery=on_delivery,
        )
        producer.poll(0)
        published += 1

    remaining = producer.flush(10)
    if remaining:
        raise KafkaConnectionError(f"{remaining} messages were not delivered")
    if failures:
        raise KafkaConnectionError(f"Delivery failed: {failures[0]}")
    return published, rejected


def main():
    parser = argparse.ArgumentParser(description="Publish test order events to Kafka")
    parser.add_argument("--count", type=int, default=5)
    parser.add_argument("--bootstrap-servers", default=BOOTSTRAP_SERVERS)
    parser.add_argument("--topic", default=TOPIC)
    args = parser.parse_args()
    if args.count < 1:
        parser.error("--count must be at least 1")

    try:
        events = build_stream(load_events(SEED_FILE), args.count)
        producer = make_producer(args.bootstrap_servers)
        published, rejected = publish_events(producer, events, args.topic)
    except (KafkaConnectionError, ValueError, OSError) as error:
        sys.exit(f"Error: {error}")

    print(f"Published {published} events to {args.topic} ({rejected} rejected)")


if __name__ == "__main__":
    main()
