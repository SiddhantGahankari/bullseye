"""Tests for Avro serialization of market events."""

import random
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest

from ingestion.models import QuoteEvent, TradeEvent
from streaming.schema import SCHEMA_VERSION
from streaming.serialization import (
    AvroEventDeserializer,
    AvroEventSerializer,
    from_avro_record,
    to_avro_record,
)

EVENT_TIME = datetime(2026, 8, 31, 14, 30, 0, 123456, tzinfo=UTC)
INGESTED_AT = EVENT_TIME + timedelta(milliseconds=3)
SYMBOLS = ("AAPL", "MSFT", "NVDA", "TSLA", "BRK.B")


def make_trade(price: str = "185.10", size: int = 100) -> TradeEvent:
    return TradeEvent(
        symbol="AAPL",
        price=Decimal(price),
        size=size,
        event_time=EVENT_TIME,
        provider="alpaca",
    )


def make_quote() -> QuoteEvent:
    return QuoteEvent(
        symbol="AAPL",
        bid_price=Decimal("185.10"),
        ask_price=Decimal("185.20"),
        bid_size=1,
        ask_size=2,
        event_time=EVENT_TIME,
        provider="alpaca",
    )


def random_events(count: int, seed: int = 7) -> list[TradeEvent | QuoteEvent]:
    """Build a reproducible mix of trades and quotes with varied values."""
    rng = random.Random(seed)
    events: list[TradeEvent | QuoteEvent] = []
    for i in range(count):
        symbol = rng.choice(SYMBOLS)
        event_time = EVENT_TIME + timedelta(microseconds=rng.randrange(10**9))
        # decimal(18,8) leaves 10 digits before the point.
        price = Decimal(rng.randrange(1, 10**10)).scaleb(-rng.randrange(0, 9))
        if i % 2:
            events.append(
                TradeEvent(
                    symbol=symbol,
                    price=price,
                    size=rng.randrange(1, 10**6),
                    event_time=event_time,
                    provider="alpaca",
                )
            )
        else:
            events.append(
                QuoteEvent(
                    symbol=symbol,
                    bid_price=price,
                    ask_price=price + Decimal("0.01"),
                    bid_size=rng.randrange(0, 10**4),
                    ask_size=rng.randrange(0, 10**4),
                    event_time=event_time,
                    provider="alpaca",
                )
            )
    return events


class TestRoundTrip:
    def test_thousand_events_round_trip_unchanged(self):
        serializer = AvroEventSerializer()
        deserializer = AvroEventDeserializer()
        events = random_events(1000)

        decoded = [
            deserializer.deserialize(serializer.serialize(event)).event
            for event in events
        ]

        assert decoded == events

    def test_decoded_values_keep_types_and_timezone(self):
        trade = (
            AvroEventDeserializer()
            .deserialize(AvroEventSerializer().serialize(make_trade()))
            .event
        )

        assert isinstance(trade.price, Decimal)
        assert trade.has_utc_timezone()

    def test_envelope_fields_come_from_clock_and_id_factory(self):
        serializer = AvroEventSerializer(
            clock=lambda: INGESTED_AT, id_factory=lambda: "event-1"
        )

        envelope = AvroEventDeserializer().deserialize(
            serializer.serialize(make_quote())
        )

        assert envelope.event_id == "event-1"
        assert envelope.ingested_at == INGESTED_AT
        assert envelope.schema_version == SCHEMA_VERSION

    def test_each_event_gets_a_new_id(self):
        serializer = AvroEventSerializer()
        deserializer = AvroEventDeserializer()

        ids = {
            deserializer.deserialize(serializer.serialize(make_trade())).event_id
            for _ in range(100)
        }

        assert len(ids) == 100


class TestRecordMapping:
    def test_trade_leaves_quote_fields_null(self):
        record = to_avro_record(make_trade(), event_id="e", ingested_at=INGESTED_AT)

        assert record["event_type"] == "TRADE"
        assert record["price"] == Decimal("185.10")
        assert [
            record[f] for f in ("bid_price", "ask_price", "bid_size", "ask_size")
        ] == [None] * 4

    def test_quote_leaves_trade_fields_null(self):
        record = to_avro_record(make_quote(), event_id="e", ingested_at=INGESTED_AT)

        assert record["event_type"] == "QUOTE"
        assert record["price"] is None
        assert record["size"] is None

    def test_rejects_price_with_too_many_decimal_places(self):
        with pytest.raises(ValueError, match="more than 8 decimal places"):
            to_avro_record(
                make_trade(price="1.123456789"), event_id="e", ingested_at=INGESTED_AT
            )

    def test_rejects_price_with_too_many_digits(self):
        with pytest.raises(ValueError, match="price"):
            to_avro_record(
                make_trade(price="12345678901"), event_id="e", ingested_at=INGESTED_AT
            )

    def test_rejects_unknown_event_object(self):
        with pytest.raises(TypeError):
            to_avro_record(object(), event_id="e", ingested_at=INGESTED_AT)

    def test_rejects_unknown_schema_version(self):
        record = to_avro_record(make_trade(), event_id="e", ingested_at=INGESTED_AT)

        with pytest.raises(ValueError, match="schema version 99"):
            from_avro_record({**record, "schema_version": 99})

    def test_rejects_unknown_event_type(self):
        record = to_avro_record(make_trade(), event_id="e", ingested_at=INGESTED_AT)

        with pytest.raises(ValueError, match="event_type"):
            from_avro_record({**record, "event_type": "BAR"})
