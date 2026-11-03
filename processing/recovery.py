"""Dead-letter sink and routing functions for Flink side-outputs."""

import json
import logging
from typing import Any

from processing.decoding import RejectedRow

logger = logging.getLogger(__name__)


def format_dlt_payload(
    value: Any, source_label: str = "flink"
) -> tuple[Any, str, str]:
    """Format any stream record into (raw_payload, reason, provider) for DLT.

    Pure function with no PyFlink dependency so it can be tested without a JDK.
    """
    reason = f"Flink {source_label}"
    provider = "flink"
    raw_payload = value

    if isinstance(value, RejectedRow):
        reason = f"Flink decoding rejected: {value.reason}"
        provider = "flink"
        raw_payload = value.fields
    elif hasattr(value, "event"):
        # MarketEventEnvelope
        envelope = value
        provider = envelope.event.provider
        reason = f"Flink {source_label}: arrived behind watermark"
        raw_payload = {
            "event_id": envelope.event_id,
            "symbol": envelope.event.symbol,
            "event_time": envelope.event.event_time.isoformat(),
            "ingested_at": envelope.ingested_at.isoformat(),
            "schema_version": envelope.schema_version,
        }

    return raw_payload, reason, provider


class DeadLetterSinkLogic:
    """Core dead-letter sink invocation logic decoupled from PyFlink SinkFunction."""

    def __init__(
        self,
        bootstrap_servers: str,
        dlt_topic: str,
        source_label: str = "flink",
        publisher: Any = None,
    ) -> None:
        self.bootstrap_servers = bootstrap_servers
        self.dlt_topic = dlt_topic
        self.source_label = source_label
        self._publisher = publisher

    def _ensure_publisher(self) -> Any:
        if self._publisher is None:
            from streaming.dead_letter import DeadLetterPublisher

            self._publisher = DeadLetterPublisher(
                bootstrap_servers=self.bootstrap_servers,
                dlt_topic=self.dlt_topic,
            )
        return self._publisher

    def handle_record(self, value: Any) -> None:
        raw_payload, reason, provider = format_dlt_payload(value, self.source_label)
        try:
            publisher = self._ensure_publisher()
            publisher.publish(
                raw_payload=raw_payload,
                reason=reason,
                provider=provider,
            )
            logger.info("Routed failed record to DLT (%s): %s", self.dlt_topic, reason)
        except Exception as error:
            logger.error("Failed to route item to DLT: %s", error, exc_info=True)

    def close(self) -> None:
        if self._publisher is not None:
            try:
                self._publisher.flush()
            finally:
                self._publisher = None
