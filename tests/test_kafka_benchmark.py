"""Tests for the Kafka throughput benchmark, using librdkafka's mock broker."""

from typing import Any

import pytest
from confluent_kafka import Producer

from benchmarks.kafka_throughput import (
    run_kafka_benchmark,
    sweep,
    synthetic_events,
)
from ingestion.models import QuoteEvent, TradeEvent
from streaming import producer as producer_module

TOPIC = "benchmark-market-events"


@pytest.fixture(autouse=True)
def mock_broker(monkeypatch: pytest.MonkeyPatch) -> None:
    """Point every producer at an in-process mock broker."""
    monkeypatch.setattr(
        producer_module,
        "Producer",
        lambda config: Producer({**config, "test.mock.num.brokers": 1, "log_level": 0}),
    )


def test_synthetic_events_alternate_and_cycle_symbols():
    events = synthetic_events(4, symbols=("AAPL", "MSFT"))

    assert [type(e) for e in events] == [QuoteEvent, TradeEvent, QuoteEvent, TradeEvent]
    assert [e.symbol for e in events] == ["AAPL", "MSFT", "AAPL", "MSFT"]


def test_run_records_throughput_and_latency_for_every_event():
    metrics = run_kafka_benchmark(
        "unused:9092",
        TOPIC,
        synthetic_events(300),
        tuning={"linger.ms": 5, "batch.size": 16_384},
    )

    assert metrics["events_delivered"] == 300
    assert metrics["delivery_failures"] == 0
    assert metrics["undelivered_at_flush"] == 0
    assert metrics["events_per_second"] > 0
    assert metrics["publish_latency"]["count"] == 300
    assert metrics["linger.ms"] == 5


def test_sweep_runs_every_combination_and_picks_a_complete_run():
    result = sweep(
        "unused:9092",
        TOPIC,
        synthetic_events(200),
        linger_values=[0, 5],
        batch_sizes=[16_384],
    )

    assert [(r["linger.ms"], r["batch.size"]) for r in result["runs"]] == [
        (0, 16_384),
        (5, 16_384),
    ]
    assert result["best"] in result["runs"]
    assert result["best"]["events_delivered"] == 200


def test_sweep_never_picks_a_run_that_lost_events(monkeypatch):
    def lossy(*args: Any, **kwargs: Any) -> dict[str, Any]:
        return {
            "events_delivered": 0,
            "events_per_second": 1e9,
            **kwargs["tuning"],
        }

    monkeypatch.setattr("benchmarks.kafka_throughput.run_kafka_benchmark", lossy)

    result = sweep(
        "unused:9092", TOPIC, synthetic_events(10), linger_values=[0], batch_sizes=[1]
    )

    assert result["best"] is None
