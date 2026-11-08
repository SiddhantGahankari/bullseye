"""Flink tests for tumbling and sliding windows (MOD-WINDOW-CALC).

These run on a local Flink with an in-memory source, so they need PyFlink and a
JDK but no Kafka. Expected values are worked out by hand from the data below.
"""

from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest

from features.calculations.windows import WindowResult, WindowSpec
from ingestion.models import TradeEvent
from streaming.serialization import MarketEventEnvelope

pytestmark = pytest.mark.flink

# On a whole second, so windows of whole seconds start exactly here.
START = datetime(2026, 8, 31, 14, 30, tzinfo=UTC)
TUMBLING_1S = WindowSpec(name="tumbling_1s", size_ms=1_000, slide_ms=1_000)
SLIDING_2S_1S = WindowSpec(name="sliding_2s_1s", size_ms=2_000, slide_ms=1_000)
# Time for watermarks to reach the window operator before a late event is sent.
WATERMARK_SETTLE_SECONDS = 2


def make_envelope(
    symbol: str, offset_ms: int, price: str, size: int, event_id: str
) -> MarketEventEnvelope:
    trade = TradeEvent(
        symbol=symbol,
        price=Decimal(price),
        size=size,
        event_time=START + timedelta(milliseconds=offset_ms),
        provider="alpaca",
    )
    return MarketEventEnvelope(
        event=trade, event_id=event_id, ingested_at=START, schema_version=1
    )


KNOWN_DATASET = [
    make_envelope("AAPL", 100, "10", 100, "a"),
    make_envelope("MSFT", 500, "100", 1, "b"),
    make_envelope("AAPL", 900, "12", 50, "c"),
    make_envelope("AAPL", 1_100, "11", 10, "d"),
]

ON_TIME_THEN_STRAGGLER = [
    make_envelope("AAPL", 100, "10", 100, "on-time"),
    # Moves the watermark past the end of the first window, so that window fires.
    make_envelope("AAPL", 1_500, "11", 10, "next-window"),
    make_envelope("AAPL", 200, "5", 5, "straggler"),
]


def build_stream(envelopes: list[MarketEventEnvelope], *, pause_before: str | None):
    """Return an in-memory stream with a watermark following the newest event.

    Python operators send records in bundles and watermarks are periodic, so both
    are set to their smallest. pause_before names an event to hold back until the
    watermark from the events before it has been seen downstream.
    """
    from pyflink.common import Configuration, Duration, Types, WatermarkStrategy
    from pyflink.datastream import StreamExecutionEnvironment

    from processing.operators import EnvelopeTimestampAssigner

    config = Configuration()
    config.set_integer("python.fn-execution.bundle.size", 1)
    env = StreamExecutionEnvironment.get_execution_environment(config)
    env.set_parallelism(1)
    # Separate tasks, so the assigner can emit watermarks while pause() sleeps.
    env.disable_operator_chaining()
    env.get_config().set_auto_watermark_interval(10)

    def pause(envelope: MarketEventEnvelope) -> MarketEventEnvelope:
        import time

        if envelope.event_id == pause_before:
            time.sleep(WATERMARK_SETTLE_SECONDS)
        return envelope

    strategy = WatermarkStrategy.for_bounded_out_of_orderness(
        Duration.of_millis(0)
    ).with_timestamp_assigner(EnvelopeTimestampAssigner())
    return (
        # Untyped, so elements stay pickled bytes: Flink 2.x's Java unpickler cannot
        # rebuild datetime.timezone.
        env.from_collection(envelopes)
        .map(pause, output_type=Types.PICKLED_BYTE_ARRAY())
        .assign_timestamps_and_watermarks(strategy)
    )


def run_windows(
    envelopes: list[MarketEventEnvelope],
    spec: WindowSpec,
    *,
    allowed_lateness_ms: int = 0,
    pause_before: str | None = None,
) -> tuple[list[WindowResult], list[MarketEventEnvelope]]:
    """Return window results, then in a second run the events too late for them."""
    from processing.job import compute_window_aggregates

    def run(output_index: int) -> list:
        stream = build_stream(envelopes, pause_before=pause_before)
        outputs = compute_window_aggregates(
            stream, spec, allowed_lateness_ms=allowed_lateness_ms
        )
        with outputs[output_index].execute_and_collect() as collected:
            return list(collected)

    return run(0), run(1)


def window_of(
    results: list[WindowResult], symbol: str, start_offset_ms: int
) -> list[WindowResult]:
    start = START + timedelta(milliseconds=start_offset_ms)
    return [r for r in results if r.symbol == symbol and r.window_start == start]


def test_tumbling_windows_match_hand_computed_aggregates():
    results, too_late = run_windows(KNOWN_DATASET, TUMBLING_1S)

    assert len(results) == 3
    assert too_late == []
    [first] = window_of(results, "AAPL", 0)
    assert first.window_name == "tumbling_1s"
    assert first.window_end == START + timedelta(seconds=1)
    assert first.aggregate.trade_count == 2
    assert first.aggregate.volume == 150
    assert first.aggregate.notional == Decimal(1600)  # 10 * 100 + 12 * 50
    assert first.aggregate.open_price == Decimal(10)
    assert first.aggregate.close_price == Decimal(12)
    [second] = window_of(results, "AAPL", 1_000)
    assert second.aggregate.volume == 10
    assert second.aggregate.notional == Decimal(110)
    [other_symbol] = window_of(results, "MSFT", 0)
    assert other_symbol.aggregate.volume == 1
    assert other_symbol.aggregate.notional == Decimal(100)


def test_sliding_windows_count_an_event_in_every_window_it_overlaps():
    results, _ = run_windows(KNOWN_DATASET, SLIDING_2S_1S)

    volumes = {
        r.window_start - START: r.aggregate.volume
        for r in results
        if r.symbol == "AAPL"
    }
    assert volumes == {
        timedelta(seconds=-1): 150,  # the events at 100 and 900 ms
        timedelta(seconds=0): 160,  # all three
        timedelta(seconds=1): 10,  # the event at 1100 ms
    }
    [overlap] = window_of(results, "AAPL", 0)
    assert overlap.aggregate.notional == Decimal(1710)
    assert overlap.window_end == START + timedelta(seconds=2)
    assert len(window_of(results, "MSFT", -1_000)) == 1
    assert len(window_of(results, "MSFT", 0)) == 1


def test_event_within_allowed_lateness_updates_the_result_once():
    results, too_late = run_windows(
        ON_TIME_THEN_STRAGGLER,
        TUMBLING_1S,
        allowed_lateness_ms=5_000,
        pause_before="straggler",
    )

    firings = window_of(results, "AAPL", 0)
    assert [r.aggregate.volume for r in firings] == [100, 105]
    assert firings[-1].aggregate.open_price == Decimal(10)
    assert firings[-1].aggregate.low_price == Decimal(5)
    assert len(window_of(results, "AAPL", 1_000)) == 1
    assert too_late == []


def test_event_beyond_allowed_lateness_goes_to_the_side_output():
    results, too_late = run_windows(
        ON_TIME_THEN_STRAGGLER,
        TUMBLING_1S,
        allowed_lateness_ms=0,
        pause_before="straggler",
    )

    assert [r.aggregate.volume for r in window_of(results, "AAPL", 0)] == [100]
    assert [envelope.event_id for envelope in too_late] == ["straggler"]
