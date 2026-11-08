"""Tests for decoding Kafka source rows back into market events."""

from datetime import UTC, datetime, timedelta
from decimal import Decimal

from ingestion.models import QuoteEvent, TradeEvent
from processing.decoding import RejectedRow, decode_row
from streaming.serialization import MarketEventEnvelope, to_avro_record

EVENT_TIME = datetime(2026, 8, 31, 14, 30, 0, 123456, tzinfo=UTC)
INGESTED_AT = EVENT_TIME + timedelta(milliseconds=3)
EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
TRADE = TradeEvent(
    symbol="AAPL",
    price=Decimal("185.10"),
    size=100,
    event_time=EVENT_TIME,
    provider="alpaca",
)
QUOTE = QuoteEvent(
    symbol="MSFT",
    bid_price=Decimal("410.01"),
    ask_price=Decimal("410.05"),
    bid_size=3,
    ask_size=4,
    event_time=EVENT_TIME,
    provider="alpaca",
)


def flink_row(event, event_id: str = "event-1") -> dict:
    """Mimic a source row: timestamps arrive as BIGINT epoch microseconds."""
    record = to_avro_record(event, event_id=event_id, ingested_at=INGESTED_AT)
    for name in ("event_time", "ingested_at"):
        record[name] = (record[name] - EPOCH) // timedelta(microseconds=1)
    return record


def test_trade_row_decodes_to_original_event():
    result = decode_row(flink_row(TRADE))

    assert isinstance(result, MarketEventEnvelope)
    assert result.event == TRADE
    assert result.event_id == "event-1"
    assert result.ingested_at == INGESTED_AT


def test_computed_rowtime_column_is_ignored():
    row = {**flink_row(TRADE), "rowtime": EVENT_TIME.replace(tzinfo=None)}

    assert decode_row(row).event == TRADE


def test_quote_row_decodes_to_original_event():
    result = decode_row(flink_row(QUOTE))

    assert result.event == QUOTE


def test_decoded_timestamps_are_utc():
    result = decode_row(flink_row(TRADE))

    assert result.event.has_utc_timezone()
    assert result.ingested_at.tzinfo is UTC


def test_unknown_schema_version_is_rejected_not_raised():
    row = {**flink_row(TRADE, event_id="bad-1"), "schema_version": 2}

    result = decode_row(row)

    assert isinstance(result, RejectedRow)
    assert result.event_id == "bad-1"
    assert "schema version 2" in result.reason


def test_row_with_wrong_types_is_rejected():
    row = {**flink_row(TRADE), "size": "100"}

    result = decode_row(row)

    assert isinstance(result, RejectedRow)
    assert result.reason.startswith("TypeError")


def test_row_missing_a_field_is_rejected():
    row = flink_row(TRADE)
    del row["symbol"]

    assert isinstance(decode_row(row), RejectedRow)


def test_rejected_row_keeps_original_values():
    row = {**flink_row(TRADE), "event_type": "BAR"}

    result = decode_row(row)

    assert result.fields == row
    assert isinstance(result.fields["event_time"], int)  # as read, not converted
