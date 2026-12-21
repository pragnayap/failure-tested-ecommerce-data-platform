import argparse
import csv
import time
from datetime import datetime, timezone
from uuid import NAMESPACE_URL, uuid5

from confluent_kafka import Producer

from order_event import OrderEvent

SEED_FILE = "data/seed_orders.csv"
BROKER = "localhost:9092"
TOPIC = "orders"


def load_events(path):
    orders = {}
    with open(path, newline="", encoding="utf-8") as file:
        for row in csv.DictReader(file):
            orders.setdefault(row["Invoice"], []).append(row)

    events = [build_event(order_id, rows) for order_id, rows in orders.items()]
    return sorted(events, key=lambda event: event.ordered_at)


def build_event(order_id, rows):
    first = rows[0]
    ordered_at = datetime.fromisoformat(first["InvoiceDate"])
    return OrderEvent(
        event_id=str(uuid5(NAMESPACE_URL, f"order_placed/{order_id}")),
        event_type="order_placed",
        order_id=order_id,
        customer_id=first["Customer ID"],
        country=first["Country"],
        ordered_at=ordered_at.replace(tzinfo=timezone.utc),
        items=[
            {
                "product_id": row["StockCode"],
                "description": row["Description"],
                "quantity": row["Quantity"],
                "unit_price": row["Price"],
            }
            for row in rows
        ],
    )


def publish(events, delay):
    failures = []

    def on_delivery(error, message):
        if error:
            failures.append(error)

    producer = Producer({"bootstrap.servers": BROKER, "message.timeout.ms": 15000})
    for event in events:
        producer.produce(
            TOPIC,
            key=event.order_id,
            value=event.model_dump_json(),
            on_delivery=on_delivery,
        )
        producer.poll(0)
        time.sleep(delay)
    producer.flush()

    if failures:
        raise SystemExit(f"{len(failures)} events were not delivered: {failures[0]}")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--limit", type=int)
    parser.add_argument("--delay", type=float, default=0.1)
    args = parser.parse_args()

    events = load_events(SEED_FILE)[: args.limit]
    publish(events, args.delay)
    total = sum(event.total() for event in events)
    print(f"Sent {len(events)} orders worth {total:.2f} GBP to topic {TOPIC}")


if __name__ == "__main__":
    main()
