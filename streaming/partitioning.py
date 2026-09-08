"""Record keys and partitioner settings that keep each symbol on one partition."""

from ingestion.models import QuoteEvent, TradeEvent

# librdkafka defaults to CRC32; this matches the Java clients Flink uses.
RECORD_PARTITIONER = "murmur2_random"


def build_record_key(event: TradeEvent | QuoteEvent) -> bytes:
    """Return the Kafka record key for an event: its upper-cased symbol."""
    return event.symbol.upper().encode("utf-8")
