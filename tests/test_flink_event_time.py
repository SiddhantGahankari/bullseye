"""Flink tests for event time, watermarks and symbol keying (MOD-FLINK-EVENTTIME).

These run on a local Flink with an in-memory source, so they need PyFlink and a
JDK but no Kafka.
"""

import random
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest

from ingestion.models import TradeEvent
from processing.event_time import MAX_OUT_OF_ORDERNESS_MS
from streaming.serialization import MarketEventEnvelope

pytestmark = pytest.mark.flink

START = datetime(2026, 8, 31, 14, 30, tzinfo=UTC)
SYMBOLS = ("AAPL", "MSFT", "NVDA")
EVENTS_PER_SYMBOL = 60


def make_envelope(symbol: str, offset_ms: int, sequence: int) -> MarketEventEnvelope:
    trade = TradeEvent(
        symbol=symbol,
        price=Decimal("100"),
        size=sequence + 1,
        event_time=START + timedelta(milliseconds=offset_ms),
        provider="alpaca",
    )
    return MarketEventEnvelope(
        event=trade,
        event_id=f"{symbol}-{sequence}",
        ingested_at=START,
        schema_version=1,
    )


def shuffled_within_bound(seed: int = 3) -> list[MarketEventEnvelope]:
    """Events 100 ms apart per symbol, each delayed by less than the bound."""
    rng = random.Random(seed)
    timed = [
        (i * 100 + rng.randrange(MAX_OUT_OF_ORDERNESS_MS), make_envelope(s, i * 100, i))
        for s in SYMBOLS
        for i in range(EVENTS_PER_SYMBOL)
    ]
    timed.sort(key=lambda pair: pair[0])
    return [envelope for _, envelope in timed]


def run_ordering(envelopes: list[MarketEventEnvelope]) -> list[MarketEventEnvelope]:
    from pyflink.common import Duration, WatermarkStrategy
    from pyflink.datastream import StreamExecutionEnvironment

    from processing.job import order_by_event_time
    from processing.operators import EnvelopeTimestampAssigner

    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(2)
    strategy = WatermarkStrategy.for_bounded_out_of_orderness(
        Duration.of_millis(MAX_OUT_OF_ORDERNESS_MS)
    ).with_timestamp_assigner(EnvelopeTimestampAssigner())
    # Untyped, so elements stay pickled bytes: Flink 2.x's Java unpickler cannot
    # rebuild datetime.timezone.
    stream = env.from_collection(envelopes).assign_timestamps_and_watermarks(strategy)

    ordered, _ = order_by_event_time(stream)
    with ordered.execute_and_collect() as results:
        return list(results)


def by_symbol(envelopes: list[MarketEventEnvelope]) -> dict[str, list[str]]:
    grouped: dict[str, list[str]] = {}
    for envelope in envelopes:
        grouped.setdefault(envelope.event.symbol, []).append(envelope.event_id)
    return grouped


def test_out_of_order_events_within_bound_come_out_in_event_time_order():
    output = run_ordering(shuffled_within_bound())

    for symbol, ids in by_symbol(output).items():
        assert ids == [f"{symbol}-{i}" for i in range(EVENTS_PER_SYMBOL)]


def test_no_event_is_lost_or_duplicated():
    events = shuffled_within_bound()

    output = run_ordering(events)

    assert sorted(e.event_id for e in output) == sorted(e.event_id for e in events)


def test_each_symbol_is_handled_by_its_own_key():
    output = run_ordering(shuffled_within_bound())

    grouped = by_symbol(output)
    assert set(grouped) == set(SYMBOLS)
    assert all(len(ids) == EVENTS_PER_SYMBOL for ids in grouped.values())
    assert all(
        envelope.event_id.startswith(envelope.event.symbol) for envelope in output
    )
