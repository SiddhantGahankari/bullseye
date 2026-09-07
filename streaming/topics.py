"""Kafka topic sizing defaults and an idempotent topic bootstrap helper."""

import logging
from collections.abc import Iterable

from confluent_kafka import KafkaError, KafkaException
from confluent_kafka.admin import AdminClient, NewTopic

logger = logging.getLogger(__name__)

DEFAULT_PARTITIONS = 12
# One replica suits a local single broker; production clusters should pass 3.
DEFAULT_REPLICATION_FACTOR = 1
REQUEST_TIMEOUT_SECONDS = 30.0


def ensure_topics(
    bootstrap_servers: str,
    topics: Iterable[str],
    partitions: int = DEFAULT_PARTITIONS,
    replication_factor: int = DEFAULT_REPLICATION_FACTOR,
) -> None:
    """Create any of the given topics that do not exist yet.

    Existing topics are left untouched, even if their sizing differs from the
    arguments, because changing a partition count would move symbols between
    partitions and break per-symbol ordering.

    Args:
        bootstrap_servers: Comma-separated Kafka broker addresses.
        topics: Names of the topics to create, normally from Settings.
        partitions: Partition count for newly created topics.
        replication_factor: Replica count for newly created topics.

    Raises:
        KafkaException: If a topic cannot be created, such as when no broker is
            reachable or the replication factor exceeds the broker count.
    """
    admin = AdminClient({"bootstrap.servers": bootstrap_servers})
    new_topics = [
        NewTopic(
            topic,
            num_partitions=partitions,
            replication_factor=replication_factor,
        )
        for topic in topics
    ]
    results = admin.create_topics(new_topics, request_timeout=REQUEST_TIMEOUT_SECONDS)

    for topic, result in results.items():
        try:
            result.result()
            logger.info("Created Kafka topic %s", topic)
        except KafkaException as e:
            if e.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                raise
            logger.debug("Kafka topic %s already exists", topic)
