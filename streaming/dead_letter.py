"""Dead-letter topic publishing for events that cannot be processed or delivered."""

import json
import logging
from datetime import UTC, datetime
from typing import Any

from confluent_kafka import KafkaError, Message

from streaming.producer import ReliableProducer

logger = logging.getLogger(__name__)


class DeadLetterPublisher(ReliableProducer):
    """Publishes failed payloads to the dead-letter topic with why they failed."""

    def publish(self, raw_payload: Any, reason: str, provider: str) -> None:
        """Queue a failed payload for delivery to the dead-letter topic.

        Args:
            raw_payload: The original payload. Bytes are decoded to text, replacing
                invalid characters; other values are stored as JSON.
            reason: Why the payload failed.
            provider: Identifier of the market data provider it came from.
        """
        if isinstance(raw_payload, bytes):
            raw_payload = raw_payload.decode("utf-8", errors="replace")
        record = {
            "raw_payload": raw_payload,
            "reason": reason,
            "provider": provider,
            "failed_at": datetime.now(UTC).isoformat(),
        }
        self._produce(None, json.dumps(record, default=str).encode("utf-8"))

    def _handle_delivery_failure(self, message: Message, error: KafkaError) -> None:
        """Log the whole record, because this is the last place it exists."""
        logger.critical(
            "Dead letter lost, could not deliver it to %s (%s): %r",
            message.topic(),
            error,
            message.value(),
        )
