"""Tests for the Kafka topic bootstrap helper."""

from concurrent.futures import Future

import pytest
from confluent_kafka import KafkaError, KafkaException

from streaming import topics
from streaming.topics import DEFAULT_PARTITIONS, ensure_topics

TOPICS = ["market-events", "market-events-dlt"]


def finished(error_code: int | None = None) -> Future:
    """Build a completed create_topics future, failed if error_code is given."""
    future: Future = Future()
    if error_code is None:
        future.set_result(None)
    else:
        future.set_exception(KafkaException(KafkaError(error_code)))
    return future


class FakeAdminClient:
    """Records created topics and reports the scripted error for each one."""

    errors: dict[str, int] = {}
    created: list = []
    config: dict = {}

    def __init__(self, config: dict) -> None:
        FakeAdminClient.config = config

    def create_topics(self, new_topics: list, request_timeout: float) -> dict:
        FakeAdminClient.created = new_topics
        return {
            topic.topic: finished(FakeAdminClient.errors.get(topic.topic))
            for topic in new_topics
        }


@pytest.fixture(autouse=True)
def fake_admin(monkeypatch: pytest.MonkeyPatch) -> None:
    FakeAdminClient.errors = {}
    monkeypatch.setattr(topics, "AdminClient", FakeAdminClient)


class TestEnsureTopics:
    """Tests for creating topics idempotently."""

    def test_creates_given_topics_with_default_sizing(self):
        ensure_topics("broker:9092", topics=TOPICS)

        assert FakeAdminClient.config == {"bootstrap.servers": "broker:9092"}
        assert [topic.topic for topic in FakeAdminClient.created] == TOPICS
        assert FakeAdminClient.created[0].num_partitions == DEFAULT_PARTITIONS

    def test_passes_custom_sizing(self):
        ensure_topics("broker:9092", topics=TOPICS, partitions=6, replication_factor=3)

        assert FakeAdminClient.created[0].num_partitions == 6
        assert FakeAdminClient.created[0].replication_factor == 3

    def test_existing_topics_are_not_an_error(self):
        FakeAdminClient.errors = {TOPICS[0]: KafkaError.TOPIC_ALREADY_EXISTS}

        ensure_topics("broker:9092", topics=TOPICS)

    def test_other_errors_are_raised(self):
        FakeAdminClient.errors = {TOPICS[1]: KafkaError.INVALID_REPLICATION_FACTOR}

        with pytest.raises(KafkaException):
            ensure_topics("broker:9092", topics=TOPICS)
