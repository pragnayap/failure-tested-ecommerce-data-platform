import json
from collections import Counter, defaultdict
from datetime import timedelta, timezone

LATE_AFTER = timedelta(hours=1)  # created_at this long after event_time = late


class EventTracker:
    """Counts unique events per business date (from event_time, in UTC)."""

    def __init__(self):
        self.seen_ids = set()
        self.daily_counts = defaultdict(Counter)  # date -> event_type -> count
        self.duplicates = 0
        self.late_events = 0

    def add(self, event):
        """Returns 'new' or 'duplicate'. The first valid copy of an event_id wins."""
        if event.event_id in self.seen_ids:
            self.duplicates += 1
            return "duplicate"
        self.seen_ids.add(event.event_id)

        if event.created_at - event.event_time > LATE_AFTER:
            self.late_events += 1
        # Business date comes from event_time, never from when the event arrived.
        date = event.event_time.astimezone(timezone.utc).date().isoformat()
        self.daily_counts[date][event.event_type] += 1
        return "new"

    def summary(self):
        return {
            "unique_events": len(self.seen_ids),
            "duplicate_events": self.duplicates,
            "late_events": self.late_events,
            "daily_counts": {date: dict(c) for date, c in sorted(self.daily_counts.items())},
        }


def write_report(client, tracker, bucket="reports", key="summary.json"):
    client.put_object(Bucket=bucket, Key=key, Body=json.dumps(tracker.summary()).encode("utf-8"))
