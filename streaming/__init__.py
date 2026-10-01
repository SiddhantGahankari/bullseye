"""Kafka topic management, partitioning and producer integration."""

from streaming.dead_letter import DeadLetterPublisher
from streaming.partitioning import RECORD_PARTITIONER, build_record_key
from streaming.producer import (
    DeliveryFailureCallback,
    EventSerializer,
    JsonEventSerializer,
    MarketEventProducer,
    ReliableProducer,
)
from streaming.serialization import (
    AvroEventDeserializer,
    AvroEventSerializer,
    MarketEventEnvelope,
)
from streaming.topics import ensure_topics

__all__ = [
    "RECORD_PARTITIONER",
    "AvroEventDeserializer",
    "AvroEventSerializer",
    "DeadLetterPublisher",
    "DeliveryFailureCallback",
    "EventSerializer",
    "JsonEventSerializer",
    "MarketEventEnvelope",
    "MarketEventProducer",
    "ReliableProducer",
    "build_record_key",
    "ensure_topics",
]
