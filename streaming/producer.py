"""Reliable Kafka producer for normalized market events."""

import json
import logging
from dataclasses import asdict
from datetime import datetime
from typing import Any, Protocol

from confluent_kafka import KafkaError, Message, Producer

from ingestion.models import QuoteEvent, TradeEvent
from streaming.partitioning import RECORD_PARTITIONER, build_record_key

logger = logging.getLogger(__name__)

# Starting values until the throughput benchmark gives measured ones.
LINGER_MS = 5
BATCH_SIZE_BYTES = 64 * 1024
FULL_QUEUE_POLL_SECONDS = 0.1
DEFAULT_FLUSH_TIMEOUT_SECONDS = 30.0


class EventSerializer(Protocol):
    """Turns an event into the bytes stored as a Kafka record value."""

    def serialize(self, event: TradeEvent | QuoteEvent) -> bytes:
        """Return the record value for an event."""
        ...


class JsonEventSerializer:
    """Stopgap JSON serializer until the shared Avro schema is available."""

    def serialize(self, event: TradeEvent | QuoteEvent) -> bytes:
        """Return the event as JSON, tagged with its type for consumers."""
        record = {"event_type": type(event).__name__, **asdict(event)}
        return json.dumps(record, default=self._encode_value).encode("utf-8")

    @staticmethod
    def _encode_value(value: Any) -> str:
        """Encode datetimes as ISO 8601, and Decimals as strings to keep precision."""
        return value.isoformat() if isinstance(value, datetime) else str(value)


class MarketEventProducer:
    """Publishes market events to Kafka, keyed by symbol, without duplicates."""

    def __init__(
        self,
        bootstrap_servers: str,
        topic: str,
        serializer: EventSerializer | None = None,
    ) -> None:
        self._topic = topic
        self._serializer = serializer or JsonEventSerializer()
        self._producer = Producer(
            {
                "bootstrap.servers": bootstrap_servers,
                "acks": "all",
                "enable.idempotence": True,
                "retries": 2147483647,
                "linger.ms": LINGER_MS,
                "batch.size": BATCH_SIZE_BYTES,
                "partitioner": RECORD_PARTITIONER,
            }
        )

    def send(self, event: TradeEvent | QuoteEvent) -> None:
        """Queue an event for delivery; delivery results arrive asynchronously.

        If the local queue is full this blocks until there is room, because dropping
        the event would lose data. Undelivered messages expire from the queue after
        librdkafka's message.timeout.ms, so a broker outage cannot block forever.
        """
        key = build_record_key(event)
        value = self._serializer.serialize(event)
        while True:
            try:
                self._producer.produce(
                    self._topic, key=key, value=value, on_delivery=self._on_delivery
                )
                break
            except BufferError:
                logger.warning("Kafka producer queue is full; waiting for room")
                self._producer.poll(FULL_QUEUE_POLL_SECONDS)
        self._producer.poll(0)

    def flush(self, timeout_seconds: float = DEFAULT_FLUSH_TIMEOUT_SECONDS) -> int:
        """Wait for queued events to be delivered, as on shutdown.

        Returns:
            The number of events still undelivered when the timeout ended.
        """
        remaining = self._producer.flush(timeout_seconds)
        if remaining:
            logger.error("%d events were not delivered to Kafka", remaining)
        return remaining

    @staticmethod
    def _on_delivery(error: KafkaError | None, message: Message) -> None:
        """Report the final delivery result for one event."""
        if error is not None:
            logger.error(
                "Failed to deliver event for %r to %s: %s",
                message.key(),
                message.topic(),
                error,
            )
