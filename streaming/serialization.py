"""Avro encoding of market events, using the versioned schema in streaming.schema.

Records are schemaless Avro binary with no Schema Registry framing, which is what
Flink's ``avro`` format reads. Readers use the schema version stored in each record
to tell which schema wrote it.
"""

import io
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation
from typing import Any

from fastavro import schemaless_reader, schemaless_writer

from ingestion.models import QuoteEvent, TradeEvent
from streaming.schema import (
    EVENT_TYPE_QUOTE,
    EVENT_TYPE_TRADE,
    SCHEMA_VERSION,
    load_market_event_schema,
)

# Must match the decimal logical type of the price fields in the schema.
PRICE_PRECISION = 18
PRICE_SCALE = 8
_PRICE_QUANTUM = Decimal(1).scaleb(-PRICE_SCALE)

Clock = Callable[[], datetime]
IdFactory = Callable[[], str]


@dataclass(frozen=True, slots=True)
class MarketEventEnvelope:
    """A decoded market event together with the fields added at serialization.

    Attributes:
        event: The trade or quote.
        event_id: UUID assigned when the event was serialized.
        ingested_at: When the event was serialized, in UTC.
        schema_version: Version of the schema the record was written with.
    """

    event: TradeEvent | QuoteEvent
    event_id: str
    ingested_at: datetime
    schema_version: int


def _utc_now() -> datetime:
    return datetime.now(UTC)


def _new_event_id() -> str:
    return str(uuid.uuid4())


def _to_schema_decimal(name: str, value: Decimal) -> Decimal:
    """Return value at the schema's scale, or raise if that would change it."""
    try:
        scaled = value.quantize(_PRICE_QUANTUM)
    except InvalidOperation as error:
        raise ValueError(
            f"{name} {value} does not fit decimal({PRICE_PRECISION},{PRICE_SCALE})"
        ) from error
    if scaled != value:
        raise ValueError(f"{name} {value} has more than {PRICE_SCALE} decimal places")
    if len(scaled.as_tuple().digits) > PRICE_PRECISION:
        raise ValueError(f"{name} {value} has more than {PRICE_PRECISION} digits")
    return scaled


def to_avro_record(
    event: TradeEvent | QuoteEvent, *, event_id: str, ingested_at: datetime
) -> dict[str, Any]:
    """Build the Avro record for an event; fields of the other event type are null.

    Raises:
        ValueError: If a price does not fit the schema's decimal type.
        TypeError: If the event is neither a TradeEvent nor a QuoteEvent.
    """
    if not isinstance(event, TradeEvent | QuoteEvent):
        raise TypeError(f"Cannot serialize {type(event).__name__}")
    record: dict[str, Any] = {
        "schema_version": SCHEMA_VERSION,
        "event_id": event_id,
        "symbol": event.symbol,
        "provider": event.provider,
        "event_time": event.event_time,
        "ingested_at": ingested_at,
        "price": None,
        "size": None,
        "bid_price": None,
        "ask_price": None,
        "bid_size": None,
        "ask_size": None,
    }
    if isinstance(event, TradeEvent):
        record["event_type"] = EVENT_TYPE_TRADE
        record["price"] = _to_schema_decimal("price", event.price)
        record["size"] = event.size
    else:
        record["event_type"] = EVENT_TYPE_QUOTE
        record["bid_price"] = _to_schema_decimal("bid_price", event.bid_price)
        record["ask_price"] = _to_schema_decimal("ask_price", event.ask_price)
        record["bid_size"] = event.bid_size
        record["ask_size"] = event.ask_size
    return record


def from_avro_record(record: dict[str, Any]) -> MarketEventEnvelope:
    """Rebuild the event and envelope from a decoded Avro record.

    Raises:
        ValueError: If the record has an unknown schema version or event type.
    """
    version = record["schema_version"]
    if version != SCHEMA_VERSION:
        raise ValueError(f"Unsupported market event schema version {version}")

    common = {
        "symbol": record["symbol"],
        "event_time": record["event_time"],
        "provider": record["provider"],
    }
    event_type = record["event_type"]
    if event_type == EVENT_TYPE_TRADE:
        event: TradeEvent | QuoteEvent = TradeEvent(
            price=record["price"], size=record["size"], **common
        )
    elif event_type == EVENT_TYPE_QUOTE:
        event = QuoteEvent(
            bid_price=record["bid_price"],
            ask_price=record["ask_price"],
            bid_size=record["bid_size"],
            ask_size=record["ask_size"],
            **common,
        )
    else:
        raise ValueError(f"Unknown event_type {event_type!r}")

    return MarketEventEnvelope(
        event=event,
        event_id=record["event_id"],
        ingested_at=record["ingested_at"],
        schema_version=version,
    )


class AvroEventSerializer:
    """Encodes events as schemaless Avro, adding an event_id and ingested_at."""

    def __init__(
        self, clock: Clock = _utc_now, id_factory: IdFactory = _new_event_id
    ) -> None:
        self._schema = load_market_event_schema()
        self._clock = clock
        self._id_factory = id_factory

    def serialize(self, event: TradeEvent | QuoteEvent) -> bytes:
        """Return the Avro record value for an event.

        Raises:
            ValueError: If a price does not fit the schema's decimal type.
        """
        record = to_avro_record(
            event, event_id=self._id_factory(), ingested_at=self._clock()
        )
        buffer = io.BytesIO()
        schemaless_writer(buffer, self._schema, record)
        return buffer.getvalue()


class AvroEventDeserializer:
    """Decodes record values written by AvroEventSerializer."""

    def __init__(self) -> None:
        self._schema = load_market_event_schema()

    def deserialize(self, value: bytes) -> MarketEventEnvelope:
        """Return the event and envelope stored in a record value."""
        record = schemaless_reader(io.BytesIO(value), self._schema, None)
        return from_avro_record(record)
