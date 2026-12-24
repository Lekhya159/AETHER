"""The event envelope stored on Kafka, shared by ingestion and processing."""

import json
import re
from datetime import datetime
from uuid import UUID, uuid4

from shared.schemas.models import MAX_PAYLOAD_BYTES, NAME_PATTERN

NAME = re.compile(NAME_PATTERN)


def partition_key_for(event: dict, strategy: str) -> str:
    """Pure function of the event, so a retry reaches the same partition and shard."""
    if strategy in ("source", "event_type", "event_id"):
        return event[strategy]
    return event.get("partition_key") or event["source"]


def validate(event: dict) -> dict:
    """Raise ValueError unless the envelope is complete and well formed."""
    try:
        UUID(event["event_id"])
        for field in ("event_type", "source", "partition_key"):
            if not NAME.fullmatch(event[field]):
                raise ValueError(f"{field} is invalid")
        for field in ("occurred_at", "ingested_at"):
            if datetime.fromisoformat(event[field]).tzinfo is None:
                raise ValueError(f"{field} needs a timezone")
        if not isinstance(event["payload"], dict):
            raise ValueError("payload must be a JSON object")
        if len(json.dumps(event["payload"]).encode()) > MAX_PAYLOAD_BYTES:
            raise ValueError("payload is too large")
    except (KeyError, TypeError, AttributeError) as exc:
        raise ValueError(f"missing or mistyped field: {exc}") from exc
    return event


def build(*, event_id: str, event_type: str, source: str, partition_key: str, occurred_at: str,
          payload_json: str, strategy: str, now: datetime) -> dict:
    event = {
        "event_id": event_id or str(uuid4()),
        "event_type": event_type,
        "source": source,
        "partition_key": partition_key,
        "occurred_at": occurred_at or now.isoformat(),
        "ingested_at": now.isoformat(),
        "payload": json.loads(payload_json or "{}"),
    }
    event["partition_key"] = partition_key_for(event, strategy)
    return validate(event)
