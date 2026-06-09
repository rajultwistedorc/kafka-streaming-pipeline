from collections import defaultdict
from datetime import datetime, timezone


class EventProcessor:
    def __init__(self):
        self.counts = defaultdict(int)
        self.errors = 0

    def process(self, event: dict) -> dict:
        if not event.get("event_id") or not event.get("user_id"):
            self.errors += 1
            raise ValueError("Invalid event: missing required fields")

        event_type = event.get("event_type", "unknown")
        self.counts[event_type] += 1

        return {
            "processed_at": datetime.now(timezone.utc).isoformat(),
            "event_id": event["event_id"],
            "event_type": event_type,
            "user_id": event["user_id"],
            "enriched": True,
        }

    def stats(self) -> dict:
        return {"counts": dict(self.counts), "errors": self.errors}
