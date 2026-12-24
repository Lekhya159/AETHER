"""Public request models. The ingestion service re-validates every event."""

from datetime import datetime
from typing import Any
from uuid import UUID, uuid4
import json

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, field_validator

NAME_PATTERN = r"^[A-Za-z0-9_.:-]{1,128}$"
MAX_PAYLOAD_BYTES = 64 * 1024
MAX_BATCH = 500


class EventIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    event_id: UUID = Field(default_factory=uuid4, description="Reuse it to retry safely.")
    event_type: str = Field(pattern=NAME_PATTERN)
    source: str = Field(pattern=NAME_PATTERN)
    partition_key: str | None = Field(default=None, pattern=NAME_PATTERN)
    occurred_at: AwareDatetime | None = None
    payload: dict[str, Any] = Field(default_factory=dict)

    @field_validator("payload")
    @classmethod
    def payload_size(cls, value: dict[str, Any]) -> dict[str, Any]:
        if len(json.dumps(value, allow_nan=False).encode()) > MAX_PAYLOAD_BYTES:
            raise ValueError(f"payload exceeds {MAX_PAYLOAD_BYTES} bytes")
        return value


class BatchIn(BaseModel):
    events: list[EventIn] = Field(min_length=1, max_length=MAX_BATCH)


class EventOut(BaseModel):
    event_id: UUID
    event_type: str
    source: str
    partition_key: str
    occurred_at: datetime
    ingested_at: datetime
    processed_at: datetime
    payload: dict[str, Any]
