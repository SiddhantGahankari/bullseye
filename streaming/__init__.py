"""Kafka topic management, partitioning and producer integration."""

from streaming.partitioning import RECORD_PARTITIONER, build_record_key
from streaming.producer import (
    EventSerializer,
    JsonEventSerializer,
    MarketEventProducer,
)
from streaming.topics import ensure_topics

__all__ = [
    "RECORD_PARTITIONER",
    "EventSerializer",
    "JsonEventSerializer",
    "MarketEventProducer",
    "build_record_key",
    "ensure_topics",
]
