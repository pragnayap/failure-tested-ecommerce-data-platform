import argparse
import json
import sys
import time
from datetime import datetime, timezone

from pydantic import ValidationError

from order_event import OrderEvent
from producer import BOOTSTRAP_SERVERS, TOPIC
from report import EventTracker, write_report
from warehouse import DEFAULT_PATH, Warehouse

BUCKET = "quarantine"
RUSTFS_URL = "http://localhost:9000"


def make_consumer(bootstrap_servers=BOOTSTRAP_SERVERS, topic=TOPIC, group_id="event-validator"):
    from confluent_kafka import Consumer

    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap_servers,
            "group.id": group_id,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
            "log_level": 0,
        }
    )
    consumer.subscribe([topic])
    return consumer


def make_rustfs_client(endpoint_url=RUSTFS_URL, bucket=BUCKET):
    """RustFS speaks the S3 API, so a plain boto3 client works."""
    import boto3

    client = boto3.client(
        "s3",
        endpoint_url=endpoint_url,
        aws_access_key_id="rustfsadmin",
        aws_secret_access_key="rustfsadmin",
        region_name="us-east-1",
    )
    ensure_bucket(client, bucket)
    return client


def ensure_bucket(client, bucket):
    try:
        client.head_bucket(Bucket=bucket)
    except Exception:
        client.create_bucket(Bucket=bucket)


def validate(raw):
    """Return (event, None) if valid, or (None, reason) if not."""
    try:
        return OrderEvent.model_validate_json(raw), None
    except ValidationError as error:
        problems = [f"{'.'.join(map(str, e['loc'])) or 'event'}: {e['msg']}" for e in error.errors()]
        return None, "; ".join(problems)


def quarantine(client, message, reason, bucket=BUCKET):
    """Write the raw rejected message and the reason to RustFS."""
    raw = message.value()
    record = {
        "reason": reason,
        "raw_event": raw.decode("utf-8", errors="replace"),
        "topic": message.topic(),
        "partition": message.partition(),
        "offset": message.offset(),
        "rejected_at": datetime.now(timezone.utc).isoformat(),
    }
    key = f"{message.topic()}/partition-{message.partition()}/offset-{message.offset()}.json"
    client.put_object(Bucket=bucket, Key=key, Body=json.dumps(record).encode("utf-8"))
    return key


def process(consumer, client, max_idle_seconds=10, max_messages=None, on_valid=None, on_reject=None):
    """Read until the topic is idle (or max_messages). Returns (accepted, rejected)."""
    accepted = rejected = 0
    last_message = time.monotonic()
    while max_messages is None or accepted + rejected < max_messages:
        message = consumer.poll(1.0)
        if message is None:
            if time.monotonic() - last_message > max_idle_seconds:
                break
            continue
        if message.error():
            print(f"Kafka error: {message.error()}", file=sys.stderr)
            continue
        last_message = time.monotonic()

        event, reason = validate(message.value())
        if event is not None:
            accepted += 1
            if on_valid:
                on_valid(event)
        else:
            quarantine(client, message, reason)  # if this fails, we stop uncommitted
            if on_reject:
                on_reject(message.value(), reason)
            rejected += 1
            print(f"Rejected offset {message.offset()}: {reason}", file=sys.stderr)
        consumer.commit(message=message)
    return accepted, rejected


def consume_batch(bootstrap_servers, topic, rustfs_url, group_id, warehouse_path, max_idle_seconds):
    """Read the topic until idle: validate, quarantine, load into DuckDB, write the report.
    Returns (accepted, rejected, tracker)."""
    consumer = None
    warehouse = None
    try:
        client = make_rustfs_client(rustfs_url)
        consumer = make_consumer(bootstrap_servers, topic, group_id)
        tracker = EventTracker()
        warehouse = Warehouse(warehouse_path)

        def on_valid(event):
            tracker.add(event)
            warehouse.load_valid(event)

        accepted, rejected = process(
            consumer, client, max_idle_seconds, on_valid=on_valid, on_reject=warehouse.record_rejected
        )
        ensure_bucket(client, "reports")
        write_report(client, tracker)
        return accepted, rejected, tracker
    finally:
        if warehouse:
            warehouse.close()
        if consumer:
            consumer.close()


def main():
    parser = argparse.ArgumentParser(description="Validate events from Kafka and quarantine bad ones")
    parser.add_argument("--bootstrap-servers", default=BOOTSTRAP_SERVERS)
    parser.add_argument("--topic", default=TOPIC)
    parser.add_argument("--rustfs-url", default=RUSTFS_URL)
    parser.add_argument("--group-id", default="event-validator")
    parser.add_argument("--warehouse", default=DEFAULT_PATH, help="DuckDB file")
    parser.add_argument("--max-idle-seconds", type=float, default=10)
    args = parser.parse_args()

    try:
        accepted, rejected, tracker = consume_batch(
            args.bootstrap_servers,
            args.topic,
            args.rustfs_url,
            args.group_id,
            args.warehouse,
            args.max_idle_seconds,
        )
        warehouse = Warehouse(args.warehouse)
        warehouse.build_summary()
        failed_checks = warehouse.run_checks()
        warehouse.close()
    except KeyboardInterrupt:
        sys.exit("Stopped")
    except Exception as error:  # connection problems to RustFS or Kafka
        sys.exit(f"Error: {error}")

    print(f"Accepted {accepted} events, rejected {rejected} (quarantined in {BUCKET})")
    print(json.dumps(tracker.summary(), indent=2))
    if failed_checks:
        sys.exit(f"Warehouse checks failed: {failed_checks}")
    print("Warehouse checks passed")


if __name__ == "__main__":
    main()
