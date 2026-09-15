"""Tests for dead-letter publishing, using a fake and librdkafka's mock broker."""

import json
from datetime import UTC, datetime
from typing import Any

import pytest
from confluent_kafka import Producer

from streaming import producer as producer_module
from streaming.dead_letter import DeadLetterPublisher

TOPIC = "market-events-dlt"


class FakeProducer:
    """Records produced messages."""

    def __init__(self, config: dict[str, Any]) -> None:
        self.config = config
        self.produced: list[dict[str, Any]] = []

    def produce(self, topic: str, **kwargs: Any) -> None:
        self.produced.append({"topic": topic, **kwargs})

    def poll(self, timeout: float) -> int:
        return 0


@pytest.fixture
def publisher(monkeypatch: pytest.MonkeyPatch) -> DeadLetterPublisher:
    monkeypatch.setattr(producer_module, "Producer", FakeProducer)
    return DeadLetterPublisher("broker:9092", TOPIC)


def use_real_client(monkeypatch: pytest.MonkeyPatch, **extra: Any) -> None:
    monkeypatch.setattr(
        producer_module,
        "Producer",
        lambda config: Producer({**config, "log_level": 0, **extra}),
    )


def published_record(publisher: DeadLetterPublisher) -> dict[str, Any]:
    return json.loads(publisher._producer.produced[0]["value"])


class TestDeadLetterPublisher:
    """Tests for the dead-letter record format and delivery."""

    def test_record_holds_payload_reason_provider_and_time(self, publisher):
        before = datetime.now(UTC)

        publisher.publish({"T": "t", "S": "AAPL"}, reason="bad", provider="alpaca")

        record = published_record(publisher)
        assert publisher._producer.produced[0]["topic"] == TOPIC
        assert record["raw_payload"] == {"T": "t", "S": "AAPL"}
        assert record["reason"] == "bad"
        assert record["provider"] == "alpaca"
        assert before <= datetime.fromisoformat(record["failed_at"])

    def test_text_payload_is_stored_as_is(self, publisher):
        publisher.publish("{not json", reason="bad", provider="alpaca")

        assert published_record(publisher)["raw_payload"] == "{not json"

    def test_bytes_payload_is_decoded_even_when_invalid(self, publisher):
        publisher.publish(b'{"a": 1}\xff', reason="bad", provider="alpaca")

        assert published_record(publisher)["raw_payload"] == '{"a": 1}\ufffd'

    def test_real_client_delivers_to_mock_broker(self, monkeypatch, caplog):
        use_real_client(monkeypatch, **{"test.mock.num.brokers": 1})
        publisher = DeadLetterPublisher("unused:9092", TOPIC)

        publisher.publish({"T": "t"}, reason="bad", provider="alpaca")

        assert publisher.flush(timeout_seconds=10) == 0
        assert "Dead letter lost" not in caplog.text

    def test_lost_dead_letter_is_logged_in_full(self, monkeypatch, caplog):
        use_real_client(monkeypatch, **{"message.timeout.ms": 100})
        publisher = DeadLetterPublisher("127.0.0.1:1", TOPIC)

        publisher.publish({"T": "t", "S": "AAPL"}, reason="bad", provider="alpaca")
        assert publisher.flush(timeout_seconds=10) == 0

        assert "Dead letter lost" in caplog.text
        assert "AAPL" in caplog.text
