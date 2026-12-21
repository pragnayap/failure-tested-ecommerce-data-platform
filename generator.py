import argparse
import csv
import json
import random
import sys
import time
from collections import Counter
from datetime import datetime, timedelta, timezone
from uuid import NAMESPACE_URL, uuid5

from order_event import OrderEvent

SEED_FILE = "data/seed_orders.csv"
MALFORMED_CHANGES = [
    {"customer_id": None},
    {"quantity": -1},
    {"price": "not a price"},
    {"event_type": "unknown"},
    {"event_time": "not a date"},
]


def create_event(event_type, line_number, row):
    event_time = datetime.fromisoformat(row["InvoiceDate"]).replace(tzinfo=timezone.utc)
    quantity = int(row["Quantity"])

    if event_type != "order_created":
        event_time += timedelta(minutes=10)
    if event_type == "order_updated":
        quantity += 1

    event = {
        "event_id": str(uuid5(NAMESPACE_URL, f"{event_type}/{line_number}")),
        "event_type": event_type,
        "order_id": row["Invoice"],
        "customer_id": row["Customer ID"],
        "product_id": row["StockCode"],
        "quantity": quantity,
        "price": row["Price"],
        "currency": "GBP",
        "event_time": event_time,
        "created_at": event_time + timedelta(seconds=1),
    }
    if event_type == "customer_updated":
        for field in ["order_id", "product_id", "quantity", "price", "currency"]:
            event[field] = None

    return OrderEvent.model_validate(event).model_dump(mode="json")


def load_events(path):
    with open(path, newline="", encoding="utf-8") as file:
        rows = list(csv.DictReader(file))
    product_counts = Counter((row["Invoice"], row["StockCode"]) for row in rows)
    follow_ups = {3: "order_updated", 6: "order_cancelled", 9: "customer_updated"}

    events = []
    for line_number, row in enumerate(rows, start=1):
        events.append(create_event("order_created", line_number, row))
        follow_up = follow_ups.get(line_number % 10)
        if follow_up and product_counts[row["Invoice"], row["StockCode"]] == 1:
            events.append(create_event(follow_up, line_number, row))
    return events


def make_late(event):
    created_at = datetime.fromisoformat(event["event_time"].replace("Z", "+00:00")) + timedelta(days=1)
    late = {**event, "created_at": created_at}
    return OrderEvent.model_validate(late).model_dump(mode="json")


def make_malformed(event, number):
    return {**event, **MALFORMED_CHANGES[number % len(MALFORMED_CHANGES)]}


def build_stream(events, normal, duplicate=0, late=0, malformed=0):
    if min(normal, duplicate, late, malformed) < 0:
        raise ValueError("Event counts cannot be negative")
    if normal + late + malformed > len(events):
        raise ValueError(f"Only {len(events)} events are available")
    if duplicate > normal:
        raise ValueError("Duplicate events cannot exceed normal events")

    normal_events = events[:normal]
    late_events = events[normal : normal + late]
    malformed_events = events[normal + late : normal + late + malformed]

    stream = (
        normal_events
        + random.Random(42).sample(normal_events, duplicate)
        + [make_late(event) for event in late_events]
        + [make_malformed(event, i) for i, event in enumerate(malformed_events)]
    )
    return sorted(stream, key=lambda event: event["created_at"])


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--normal", type=int, default=20)
    parser.add_argument("--duplicate", type=int, default=0)
    parser.add_argument("--late", type=int, default=0)
    parser.add_argument("--malformed", type=int, default=0)
    parser.add_argument("--rate", type=float, default=5, help="events per second")
    args = parser.parse_args()
    if args.rate <= 0:
        parser.error("--rate must be greater than 0")

    try:
        stream = build_stream(
            load_events(SEED_FILE),
            args.normal,
            args.duplicate,
            args.late,
            args.malformed,
        )
    except ValueError as error:
        parser.error(str(error))

    for event in stream:
        print(json.dumps(event), flush=True)
        time.sleep(1 / args.rate)

    print(
        f"Generated {len(stream)} events: {args.normal} normal, "
        f"{args.duplicate} duplicate, {args.late} late, {args.malformed} malformed",
        file=sys.stderr,
    )


if __name__ == "__main__":
    main()
