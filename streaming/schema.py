"""Versioned Avro schema shared by the Kafka producer and the Flink source."""

import json
from functools import cache
from pathlib import Path
from typing import Any

from fastavro import parse_schema

SCHEMA_VERSION = 1
SCHEMA_PATH = Path(__file__).resolve().parent / "schemas" / "market_event.v1.avsc"

EVENT_TYPE_TRADE = "TRADE"
EVENT_TYPE_QUOTE = "QUOTE"

# Fields the serializer adds around a TradeEvent or QuoteEvent.
ENVELOPE_FIELDS = frozenset({"schema_version", "event_id", "event_type", "ingested_at"})


@cache
def load_raw_schema() -> dict[str, Any]:
    """Return the market event schema as plain JSON, as stored in SCHEMA_PATH."""
    return json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))


@cache
def load_market_event_schema() -> dict[str, Any]:
    """Return the market event schema parsed for fastavro reads and writes."""
    return parse_schema(load_raw_schema())
