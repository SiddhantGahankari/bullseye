"""Event-time settings and helpers for the Flink job. No PyFlink import.

Watermarks are generated in the Kafka source rather than after it, so Flink tracks
one watermark per partition and takes the minimum. A watermark generated after
the source would see partitions interleaved and misjudge their skew as lateness.
"""

from datetime import UTC, datetime, timedelta

from ingestion.models import QuoteEvent, TradeEvent
from streaming.partitioning import build_record_key
from streaming.serialization import MarketEventEnvelope

# Starting values until MOD-NFR-TARGETS fixes the freshness budget. Events wait
# this long for stragglers before being emitted, so it adds directly to latency.
MAX_OUT_OF_ORDERNESS_MS = 2_000
# A partition that sends nothing for this long stops holding the watermark back.
# Needed because most of the 12 partitions are empty when few symbols trade.
SOURCE_IDLE_TIMEOUT_MS = 5_000

# Flink's watermark column must be TIMESTAMP(3), so it is derived from event_time.
ROWTIME_COLUMN = "rowtime"

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_ONE_MILLISECOND = timedelta(milliseconds=1)


def interval_literal(milliseconds: int) -> str:
    """Return a Flink SQL interval for a whole number of milliseconds."""
    if milliseconds < 0:
        raise ValueError("milliseconds must not be negative")
    return f"INTERVAL '{milliseconds / 1000:.3f}' SECOND"


def rowtime_column_ddl() -> str:
    """Return the computed column that carries event time at millisecond precision."""
    return f"`{ROWTIME_COLUMN}` AS CAST(`event_time` AS TIMESTAMP(3))"


def watermark_ddl(max_out_of_orderness_ms: int = MAX_OUT_OF_ORDERNESS_MS) -> str:
    """Return the WATERMARK clause for the source table."""
    return (
        f"WATERMARK FOR `{ROWTIME_COLUMN}` AS `{ROWTIME_COLUMN}` - "
        f"{interval_literal(max_out_of_orderness_ms)}"
    )


def symbol_key(envelope: MarketEventEnvelope) -> str:
    """Return the key Flink partitions state by: the same symbol Kafka keys on."""
    return build_record_key(envelope.event).decode("utf-8")


def event_time_millis(event: TradeEvent | QuoteEvent) -> int:
    """Return the event's time as whole epoch milliseconds, as Flink timestamps are.

    Uses integer arithmetic, because float timestamps can round across a
    millisecond boundary.
    """
    return (event.event_time - _EPOCH) // _ONE_MILLISECOND


def is_late(timestamp_ms: int, watermark_ms: int) -> bool:
    """Check whether an event arrived after the watermark passed its time.

    Such an event can no longer be placed in order, because everything up to the
    watermark has already been emitted.
    """
    return timestamp_ms <= watermark_ms
