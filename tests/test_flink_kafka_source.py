"""End-to-end test: producer -> Kafka -> Flink source (MOD-FLINK-SOURCE).

Needs PyFlink, a JDK, the connector jars and a broker:

    BULLSEYE_TEST_KAFKA_BOOTSTRAP=localhost:9092 uv run --group flink pytest -m kafka
"""

import os
import uuid

import pytest

from processing.environment import create_environment
from processing.job import build_market_event_stream, configure_checkpointing
from processing.settings import FlinkSettings
from processing.source import STARTUP_EARLIEST
from streaming.producer import MarketEventProducer
from streaming.serialization import AvroEventSerializer
from streaming.topics import ensure_topics
from tests.test_serialization import random_events

pytestmark = [pytest.mark.flink, pytest.mark.kafka]

# Read by tests/conftest.py to decide whether `kafka` tests run.
KAFKA_TEST_BOOTSTRAP_ENV = "BULLSEYE_TEST_KAFKA_BOOTSTRAP"

EVENT_COUNT = 200


@pytest.fixture
def settings() -> FlinkSettings:
    """Settings for a fresh topic and consumer group, so runs never interfere."""
    run_id = uuid.uuid4().hex[:8]
    bootstrap = os.environ[KAFKA_TEST_BOOTSTRAP_ENV]
    topic = f"test-market-events-{run_id}"
    ensure_topics(bootstrap, topics=[topic], partitions=3)
    return FlinkSettings(
        kafka_bootstrap_servers=bootstrap,
        kafka_market_events_topic=topic,
        consumer_group=f"test-flink-{run_id}",
        checkpoint_interval_ms=500,
    )


def publish(settings: FlinkSettings, events: list) -> list[str]:
    """Publish events and return the event_ids they were given, in order."""
    ids = [str(uuid.uuid4()) for _ in events]
    id_iter = iter(ids)
    producer = MarketEventProducer(
        settings.kafka_bootstrap_servers,
        settings.kafka_market_events_topic,
        serializer=AvroEventSerializer(id_factory=lambda: next(id_iter)),
    )
    for event in events:
        producer.send(event)
    assert producer.flush(timeout_seconds=30) == 0
    return ids


def run_bounded(settings: FlinkSettings, startup_mode: str | None = None) -> list:
    """Read the topic up to its current end and return the decoded envelopes."""
    env, table_env = create_environment(settings)
    configure_checkpointing(env, settings)
    events, _ = build_market_event_stream(
        env, table_env, settings, is_bounded=True, startup_mode=startup_mode
    )
    with events.execute_and_collect() as results:
        return list(results)


def test_record_count_and_values_match_producer(settings):
    sent = random_events(EVENT_COUNT)
    ids = publish(settings, sent)

    received = run_bounded(settings, startup_mode=STARTUP_EARLIEST)

    by_id = {envelope.event_id: envelope.event for envelope in received}
    assert len(received) == EVENT_COUNT
    assert by_id == dict(zip(ids, sent, strict=True))


def test_resumes_from_committed_offsets_after_restart(settings):
    first_ids = publish(settings, random_events(50, seed=1))
    first_run = run_bounded(settings)

    second_ids = publish(settings, random_events(30, seed=2))
    second_run = run_bounded(settings)

    assert {e.event_id for e in first_run} == set(first_ids)
    assert {e.event_id for e in second_run} == set(second_ids)
