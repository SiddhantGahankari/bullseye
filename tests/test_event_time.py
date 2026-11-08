"""Tests for the event-time helpers, which need no PyFlink."""

from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest

from ingestion.models import TradeEvent
from processing.event_time import (
    MAX_OUT_OF_ORDERNESS_MS,
    ROWTIME_COLUMN,
    event_time_millis,
    interval_literal,
    is_late,
    rowtime_column_ddl,
    symbol_key,
    watermark_ddl,
)
from streaming.partitioning import build_record_key
from streaming.serialization import MarketEventEnvelope

EVENT_TIME = datetime(2026, 8, 31, 14, 30, 0, 123456, tzinfo=UTC)


def envelope(symbol: str = "AAPL") -> MarketEventEnvelope:
    trade = TradeEvent(
        symbol=symbol,
        price=Decimal("1"),
        size=1,
        event_time=EVENT_TIME,
        provider="alpaca",
    )
    return MarketEventEnvelope(
        event=trade,
        event_id="e",
        ingested_at=EVENT_TIME + timedelta(milliseconds=1),
        schema_version=1,
    )


class TestIntervalLiteral:
    @pytest.mark.parametrize(
        ("milliseconds", "expected"),
        [
            (2_000, "INTERVAL '2.000' SECOND"),
            (1, "INTERVAL '0.001' SECOND"),
            (0, "INTERVAL '0.000' SECOND"),
            (1_250, "INTERVAL '1.250' SECOND"),
        ],
    )
    def test_formats_milliseconds_as_seconds(self, milliseconds, expected):
        assert interval_literal(milliseconds) == expected

    def test_rejects_negative(self):
        with pytest.raises(ValueError):
            interval_literal(-1)


class TestDdlFragments:
    def test_rowtime_is_millisecond_cast_of_event_time(self):
        assert rowtime_column_ddl() == (
            f"`{ROWTIME_COLUMN}` AS TO_TIMESTAMP_LTZ(`event_time` / 1000, 3)"
        )

    def test_watermark_trails_rowtime_by_bound(self):
        assert watermark_ddl(500) == (
            f"WATERMARK FOR `{ROWTIME_COLUMN}` AS `{ROWTIME_COLUMN}` - "
            "INTERVAL '0.500' SECOND"
        )

    def test_default_bound(self):
        assert interval_literal(MAX_OUT_OF_ORDERNESS_MS) in watermark_ddl()


class TestSymbolKey:
    def test_matches_kafka_record_key(self):
        value = envelope("brk.b")

        assert symbol_key(value).encode("utf-8") == build_record_key(value.event)

    def test_is_upper_case(self):
        assert symbol_key(envelope("aapl")) == "AAPL"


def test_event_time_millis_truncates_microseconds():
    expected = int(datetime(2026, 8, 31, 14, 30, tzinfo=UTC).timestamp()) * 1000 + 123

    assert event_time_millis(envelope().event) == expected


def test_event_time_millis_is_exact_just_below_a_millisecond():
    trade = TradeEvent(
        symbol="AAPL",
        price=Decimal("1"),
        size=1,
        event_time=datetime(2026, 8, 31, 14, 30, 0, 999999, tzinfo=UTC),
        provider="alpaca",
    )

    assert event_time_millis(trade) % 1000 == 999


class TestIsLate:
    def test_event_at_watermark_is_late(self):
        assert is_late(1_000, 1_000)

    def test_event_behind_watermark_is_late(self):
        assert is_late(999, 1_000)

    def test_event_ahead_of_watermark_is_on_time(self):
        assert not is_late(1_001, 1_000)

    def test_nothing_is_late_before_first_watermark(self):
        assert not is_late(0, -(2**63))
