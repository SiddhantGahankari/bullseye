"""Tests for symbol-based record keys, using librdkafka's real partitioner."""

from datetime import UTC, datetime
from decimal import Decimal

from confluent_kafka import Producer

from ingestion.models import QuoteEvent, TradeEvent
from streaming.partitioning import RECORD_PARTITIONER, build_record_key

SYMBOLS = ["AAPL", "MSFT", "NVDA", "GOOG", "TSLA", "AMZN"]


def make_trade(symbol: str) -> TradeEvent:
    return TradeEvent(
        symbol=symbol,
        price=Decimal("100.00"),
        size=10,
        event_time=datetime.now(UTC),
        provider="alpaca",
    )


def make_quote(symbol: str) -> QuoteEvent:
    return QuoteEvent(
        symbol=symbol,
        bid_price=Decimal("100.00"),
        ask_price=Decimal("101.00"),
        bid_size=10,
        ask_size=10,
        event_time=datetime.now(UTC),
        provider="alpaca",
    )


def delivered_partitions(keys: list[bytes]) -> list[int]:
    """Produce each key to librdkafka's in-process mock broker and report partitions."""
    producer = Producer(
        {
            "test.mock.num.brokers": 1,
            "partitioner": RECORD_PARTITIONER,
            "log_level": 0,
        }
    )
    partitions: dict[int, int] = {}
    for index, key in enumerate(keys):
        producer.produce(
            "market-events",
            key=key,
            value=str(index).encode(),
            on_delivery=lambda _, message: partitions.update(
                {int(message.value()): message.partition()}
            ),
        )
    assert producer.flush(10) == 0
    return [partitions[index] for index in range(len(keys))]


class TestBuildRecordKey:
    """Tests for the bytes used as Kafka record keys."""

    def test_key_is_upper_cased_symbol_bytes(self):
        assert build_record_key(make_trade("aapl")) == b"AAPL"

    def test_trades_and_quotes_share_a_key(self):
        assert build_record_key(make_trade("AAPL")) == build_record_key(
            make_quote("AAPL")
        )


class TestSymbolPartitioning:
    """Tests that keys route through the real partitioner as intended."""

    def test_same_symbol_always_reaches_one_partition(self):
        events = [
            make_trade("AAPL"),
            make_quote("AAPL"),
            make_trade("aapl"),
            make_trade("AAPL"),
        ]

        partitions = delivered_partitions([build_record_key(e) for e in events])

        assert len(set(partitions)) == 1

    def test_different_symbols_spread_across_partitions(self):
        keys = [build_record_key(make_trade(symbol)) for symbol in SYMBOLS]

        assert len(set(delivered_partitions(keys))) > 1
