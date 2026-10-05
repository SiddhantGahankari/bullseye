"""Reliable Kafka producer for normalized market events."""

import json
import logging
from collections.abc import Callable, Mapping
from dataclasses import asdict
from datetime import datetime
from typing import Any, Protocol

from confluent_kafka import KafkaError, Message, Producer

from ingestion.models import QuoteEvent, TradeEvent
from streaming.partitioning import RECORD_PARTITIONER, build_record_key
from streaming.serialization import AvroEventSerializer

logger = logging.getLogger(__name__)

# Starting values until the throughput benchmark gives measured ones.
LINGER_MS = 5
BATCH_SIZE_BYTES = 64 * 1024
FULL_QUEUE_POLL_SECONDS = 0.1
DEFAULT_FLUSH_TIMEOUT_SECONDS = 30.0

# Batching settings callers may tune. Delivery guarantees (acks, idempotence,
# retries, partitioner) are deliberately not on this list.
TUNABLE_SETTINGS = frozenset({"linger.ms", "batch.size", "compression.type"})

# Receives the undelivered record value and the reason it failed.
DeliveryFailureCallback = Callable[[bytes, str], Any]


class EventSerializer(Protocol):
    """Turns an event into the bytes stored as a Kafka record value."""

    def serialize(self, event: TradeEvent | QuoteEvent) -> bytes:
        """Return the record value for an event."""
        ...


class JsonEventSerializer:
    """Human-readable JSON format, for debugging and dead-letter payloads.

    Production records use AvroEventSerializer, which Flink reads.
    """

    def serialize(self, event: TradeEvent | QuoteEvent) -> bytes:
        """Return the event as JSON, tagged with its type for consumers."""
        record = {"event_type": type(event).__name__, **asdict(event)}
        return json.dumps(record, default=self._encode_value).encode("utf-8")

    @staticmethod
    def _encode_value(value: Any) -> str:
        """Encode datetimes as ISO 8601, and Decimals as strings to keep precision."""
        return value.isoformat() if isinstance(value, datetime) else str(value)


class ReliableProducer:
    """Publishes records to one Kafka topic with no duplicates and no silent drops."""

    def __init__(
        self,
        bootstrap_servers: str,
        topic: str,
        tuning: Mapping[str, Any] | None = None,
    ) -> None:
        """Create the producer.

        Args:
            bootstrap_servers: Comma-separated Kafka broker addresses.
            topic: Topic every record goes to.
            tuning: Optional overrides for TUNABLE_SETTINGS, such as from the
                throughput benchmark. Delivery guarantees cannot be overridden.

        Raises:
            ValueError: If tuning names a setting outside TUNABLE_SETTINGS.
        """
        tuning = dict(tuning or {})
        unsupported = sorted(set(tuning) - TUNABLE_SETTINGS)
        if unsupported:
            raise ValueError(f"Cannot tune producer settings: {', '.join(unsupported)}")
        self._topic = topic
        self._producer = Producer(
            {
                "bootstrap.servers": bootstrap_servers,
                "linger.ms": LINGER_MS,
                "batch.size": BATCH_SIZE_BYTES,
                **tuning,
                "acks": "all",
                "enable.idempotence": True,
                "retries": 2147483647,
                "partitioner": RECORD_PARTITIONER,
            }
        )

    def flush(self, timeout_seconds: float = DEFAULT_FLUSH_TIMEOUT_SECONDS) -> int:
        """Wait for queued records to be delivered, as on shutdown.

        Returns:
            The number of records still undelivered when the timeout ended.
        """
        remaining = self._producer.flush(timeout_seconds)
        if remaining:
            logger.error("%d events were not delivered to Kafka", remaining)
        return remaining

    def _produce(self, key: bytes | None, value: bytes) -> None:
        """Queue a record for delivery; delivery results arrive asynchronously.

        If the local queue is full this blocks until there is room, because dropping
        the record would lose data. Undelivered messages expire from the queue after
        librdkafka's message.timeout.ms, so a broker outage cannot block forever.
        """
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

    def _on_delivery(self, error: KafkaError | None, message: Message) -> None:
        """Report the final delivery result for one record."""
        if error is None:
            return
        logger.error(
            "Failed to deliver event for %r to %s: %s",
            message.key(),
            message.topic(),
            error,
        )
        self._handle_delivery_failure(message, error)

    def _handle_delivery_failure(self, message: Message, error: KafkaError) -> None:
        """Respond to a record that Kafka could not accept; override as needed."""


class MarketEventProducer(ReliableProducer):
    """Publishes market events to Kafka, keyed by symbol."""

    def __init__(
        self,
        bootstrap_servers: str,
        topic: str,
        serializer: EventSerializer | None = None,
        on_delivery_failure: DeliveryFailureCallback | None = None,
        tuning: Mapping[str, Any] | None = None,
    ) -> None:
        super().__init__(bootstrap_servers, topic, tuning=tuning)
        self._serializer = serializer or AvroEventSerializer()
        self._on_delivery_failure = on_delivery_failure

    def send(self, event: TradeEvent | QuoteEvent) -> None:
        """Queue an event for delivery; see _produce for behaviour on a full queue.

        An event that cannot be serialized is not published. It goes to the failure
        callback as JSON, so the dead-letter topic holds a readable copy.
        """
        try:
            value = self._serializer.serialize(event)
        except (ValueError, TypeError) as error:
            reason = f"Serialization failed: {error}"
            logger.error("Could not serialize event for %s: %s", event.symbol, error)
            self._report_failure(JsonEventSerializer().serialize(event), reason)
            return
        self._produce(build_record_key(event), value)

    def _handle_delivery_failure(self, message: Message, error: KafkaError) -> None:
        """Pass the undelivered record to the failure callback, if there is one."""
        self._report_failure(message.value(), str(error))

    def _report_failure(self, value: bytes, reason: str) -> None:
        """Call the failure callback without letting its errors escape."""
        if self._on_delivery_failure is None:
            return
        try:
            self._on_delivery_failure(value, reason)
        except Exception:
            # Raising here would surface inside an unrelated send() call.
            logger.exception("Error in on_delivery_failure callback")
