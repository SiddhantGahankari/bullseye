"""Tests for the market event producer, using mocks and librdkafka's mock broker."""

import json
import logging
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

import pytest
from confluent_kafka import Producer

from ingestion.models import QuoteEvent, TradeEvent
from streaming import producer as producer_module
from streaming.partitioning import RECORD_PARTITIONER
from streaming.producer import JsonEventSerializer, MarketEventProducer
from streaming.serialization import AvroEventDeserializer

TOPIC = "market-events"
EVENT_TIME = datetime(2026, 8, 31, 14, 30, 0, 123456, tzinfo=UTC)
TRADE = TradeEvent(
    symbol="AAPL",
    price=Decimal("185.10"),
    size=100,
    event_time=EVENT_TIME,
    provider="alpaca",
)
QUOTE = QuoteEvent(
    symbol="AAPL",
    bid_price=Decimal("185.10"),
    ask_price=Decimal("185.20"),
    bid_size=1,
    ask_size=2,
    event_time=EVENT_TIME,
    provider="alpaca",
)


class FakeProducer:
    """Records calls, and raises BufferError for the scripted number of produces."""

    def __init__(self, config: dict[str, Any]) -> None:
        self.config = config
        self.produced: list[dict[str, Any]] = []
        self.polls: list[float] = []
        self.full_queue_errors = 0
        self.flush_result = 0

    def produce(self, topic: str, **kwargs: Any) -> None:
        if self.full_queue_errors:
            self.full_queue_errors -= 1
            raise BufferError
        self.produced.append({"topic": topic, **kwargs})

    def poll(self, timeout: float) -> int:
        self.polls.append(timeout)
        return 0

    def flush(self, timeout: float) -> int:
        return self.flush_result


@pytest.fixture
def fake_client(monkeypatch: pytest.MonkeyPatch) -> MarketEventProducer:
    monkeypatch.setattr(producer_module, "Producer", FakeProducer)
    return MarketEventProducer("broker:9092", TOPIC)


def use_real_client(monkeypatch: pytest.MonkeyPatch, **extra: Any) -> None:
    """Build real librdkafka producers with the given extra settings."""
    monkeypatch.setattr(
        producer_module,
        "Producer",
        lambda config: Producer({**config, "log_level": 0, **extra}),
    )


class TestJsonEventSerializer:
    """Tests for the JSON record format."""

    def test_trade_round_trips_with_exact_price(self):
        record = json.loads(JsonEventSerializer().serialize(TRADE))

        assert record == {
            "event_type": "TradeEvent",
            "symbol": "AAPL",
            "price": "185.10",
            "size": 100,
            "event_time": "2026-08-31T14:30:00.123456+00:00",
            "provider": "alpaca",
        }

    def test_quote_is_tagged_with_its_type(self):
        record = json.loads(JsonEventSerializer().serialize(QUOTE))

        assert record["event_type"] == "QuoteEvent"
        assert record["ask_price"] == "185.20"


class TestMarketEventProducer:
    """Tests for producer settings, sending, backpressure and shutdown."""

    def test_uses_reliable_settings(self, fake_client):
        config = fake_client._producer.config

        assert config["bootstrap.servers"] == "broker:9092"
        assert config["acks"] == "all"
        assert config["enable.idempotence"] is True
        assert config["partitioner"] == RECORD_PARTITIONER

    def test_tuning_overrides_batching_settings(self, monkeypatch):
        monkeypatch.setattr(producer_module, "Producer", FakeProducer)

        client = MarketEventProducer(
            "b:9092", TOPIC, tuning={"linger.ms": 20, "compression.type": "lz4"}
        )

        assert client._producer.config["linger.ms"] == 20
        assert client._producer.config["compression.type"] == "lz4"
        assert client._producer.config["acks"] == "all"

    @pytest.mark.parametrize(
        "setting", ["acks", "enable.idempotence", "retries", "partitioner"]
    )
    def test_tuning_cannot_weaken_delivery_guarantees(self, monkeypatch, setting):
        monkeypatch.setattr(producer_module, "Producer", FakeProducer)

        with pytest.raises(ValueError, match=setting):
            MarketEventProducer("b:9092", TOPIC, tuning={setting: "0"})

    def test_send_keys_by_symbol(self, fake_client):
        fake_client.send(TRADE)

        record = fake_client._producer.produced[0]
        assert record["topic"] == TOPIC
        assert record["key"] == b"AAPL"
        assert AvroEventDeserializer().deserialize(record["value"]).event == TRADE

    def test_unserializable_event_goes_to_failure_callback(self, monkeypatch):
        monkeypatch.setattr(producer_module, "Producer", FakeProducer)
        failures: list[tuple[bytes, str]] = []
        client = MarketEventProducer(
            "b:9092",
            TOPIC,
            on_delivery_failure=lambda value, reason: failures.append((value, reason)),
        )
        too_precise = TradeEvent(
            symbol="AAPL",
            price=Decimal("1.123456789"),
            size=1,
            event_time=EVENT_TIME,
            provider="alpaca",
        )

        client.send(too_precise)

        assert client._producer.produced == []
        assert len(failures) == 1
        assert json.loads(failures[0][0])["price"] == "1.123456789"
        assert failures[0][1].startswith("Serialization failed")

    def test_unserializable_event_without_callback_is_logged(self, fake_client, caplog):
        bad = TradeEvent(
            symbol="AAPL",
            price=Decimal("1e20"),
            size=1,
            event_time=EVENT_TIME,
            provider="alpaca",
        )

        fake_client.send(bad)

        assert fake_client._producer.produced == []
        assert "Could not serialize event for AAPL" in caplog.text

    def test_send_uses_given_serializer(self, monkeypatch):
        class FixedSerializer:
            def serialize(self, event):
                return b"fixed"

        monkeypatch.setattr(producer_module, "Producer", FakeProducer)
        client = MarketEventProducer("b:9092", TOPIC, serializer=FixedSerializer())

        client.send(TRADE)

        assert client._producer.produced[0]["value"] == b"fixed"

    def test_full_queue_waits_instead_of_dropping(self, fake_client):
        fake_client._producer.full_queue_errors = 2

        fake_client.send(TRADE)

        assert len(fake_client._producer.produced) == 1
        assert fake_client._producer.polls.count(0.1) == 2

    def test_flush_reports_undelivered_events(self, fake_client, caplog):
        fake_client._producer.flush_result = 3

        assert fake_client.flush() == 3
        assert "3 events were not delivered" in caplog.text

    def test_real_client_delivers_to_mock_broker(self, monkeypatch, caplog):
        use_real_client(monkeypatch, **{"test.mock.num.brokers": 1})
        client = MarketEventProducer("unused:9092", TOPIC)

        client.send(TRADE)
        client.send(QUOTE)

        assert client.flush(timeout_seconds=10) == 0
        assert "Failed to deliver" not in caplog.text

    def test_real_client_reports_failed_delivery_to_callback(self, monkeypatch):
        use_real_client(monkeypatch, **{"message.timeout.ms": 100})
        failures: list[tuple[bytes, str]] = []
        client = MarketEventProducer(
            "127.0.0.1:1",
            TOPIC,
            on_delivery_failure=lambda value, reason: failures.append((value, reason)),
        )

        client.send(TRADE)
        assert client.flush(timeout_seconds=10) == 0

        assert len(failures) == 1
        assert AvroEventDeserializer().deserialize(failures[0][0]).event == TRADE
        assert failures[0][1]

    def test_failing_delivery_callback_is_contained(self, monkeypatch, caplog):
        def _raise(value: bytes, reason: str) -> None:
            raise RuntimeError("dead-letter publish failed")

        use_real_client(monkeypatch, **{"message.timeout.ms": 100})
        client = MarketEventProducer("127.0.0.1:1", TOPIC, on_delivery_failure=_raise)

        client.send(TRADE)
        assert client.flush(timeout_seconds=10) == 0

        assert "Error in on_delivery_failure callback" in caplog.text

    def test_real_client_logs_failed_delivery(self, monkeypatch, caplog):
        use_real_client(monkeypatch, **{"message.timeout.ms": 100})
        client = MarketEventProducer("127.0.0.1:1", TOPIC)

        with caplog.at_level(logging.ERROR):
            client.send(TRADE)
            assert client.flush(timeout_seconds=10) == 0

        assert "Failed to deliver event for b'AAPL'" in caplog.text
