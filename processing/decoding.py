"""Turns rows from the Kafka source table back into market events.

These are pure functions with no PyFlink import, so they are tested without a JDK.
"""

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

from streaming.serialization import MarketEventEnvelope, from_avro_record

# The source reads these as epoch microseconds (see processing.source). Naive
# datetimes, as Flink gives TIMESTAMP columns, are taken to hold UTC.
_TIMESTAMP_FIELDS = ("event_time", "ingested_at")
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


@dataclass(frozen=True, slots=True)
class RejectedRow:
    """A source row that could not be turned into an event.

    Attributes:
        fields: The row's values as read from Kafka.
        reason: Why it was rejected.
    """

    fields: dict[str, Any]
    reason: str

    @property
    def event_id(self) -> str | None:
        """The row's event_id, if it has one, for tracing rejected events."""
        return self.fields.get("event_id")


def _as_utc(value: Any) -> Any:
    if isinstance(value, int) and not isinstance(value, bool):
        return _EPOCH + timedelta(microseconds=value)
    if isinstance(value, datetime) and value.tzinfo is None:
        return value.replace(tzinfo=UTC)
    return value


def decode_row(fields: Mapping[str, Any]) -> MarketEventEnvelope | RejectedRow:
    """Decode one source row, or say why it cannot be decoded.

    Never raises for bad data, so one bad record cannot fail the Flink job.
    """
    record = dict(fields)
    for name in _TIMESTAMP_FIELDS:
        record[name] = _as_utc(record.get(name))
    try:
        return from_avro_record(record)
    except (KeyError, TypeError, ValueError) as error:
        return RejectedRow(
            fields=dict(fields), reason=f"{type(error).__name__}: {error}"
        )
