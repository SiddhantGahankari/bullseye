"""Tests for the window aggregates (MOD-WINDOW-CALC). These need no JDK."""

import pickle
import random
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from functools import reduce

import pytest

from features.calculations.windows import (
    SLIDING_1M_5S,
    SLIDING_5M_1M,
    TUMBLING_1M,
    WindowAggregate,
    WindowSpec,
    add_event,
    build_window_result,
    merge_aggregates,
)
from ingestion.models import QuoteEvent, TradeEvent

START = datetime(2026, 8, 31, 14, 30, tzinfo=UTC)


def trade(offset_ms: int, price: str, size: int) -> TradeEvent:
    return TradeEvent(
        symbol="AAPL",
        price=Decimal(price),
        size=size,
        event_time=START + timedelta(milliseconds=offset_ms),
        provider="alpaca",
    )


def quote(offset_ms: int, bid: str, ask: str) -> QuoteEvent:
    return QuoteEvent(
        symbol="AAPL",
        bid_price=Decimal(bid),
        ask_price=Decimal(ask),
        bid_size=1,
        ask_size=1,
        event_time=START + timedelta(milliseconds=offset_ms),
        provider="alpaca",
    )


def aggregate_of(*events: TradeEvent | QuoteEvent) -> WindowAggregate:
    return reduce(add_event, events, WindowAggregate())


class TestWindowSpec:
    def test_equal_size_and_slide_is_tumbling(self):
        assert TUMBLING_1M.is_tumbling()

    def test_overlapping_windows_are_not_tumbling(self):
        assert not SLIDING_5M_1M.is_tumbling()

    def test_store_window_refreshes_every_five_seconds(self):
        assert SLIDING_1M_5S.size_ms == 60_000
        assert SLIDING_1M_5S.slide_ms == 5_000
        assert not SLIDING_1M_5S.is_tumbling()

    @pytest.mark.parametrize(
        ("size_ms", "slide_ms"), [(0, 1), (1, 0), (-1, -1), (1000, 2000)]
    )
    def test_rejects_invalid_shapes(self, size_ms, slide_ms):
        with pytest.raises(ValueError):
            WindowSpec(name="bad", size_ms=size_ms, slide_ms=slide_ms)

    def test_rejects_empty_name(self):
        with pytest.raises(ValueError, match="name"):
            WindowSpec(name="", size_ms=1, slide_ms=1)


class TestTradeAggregates:
    def test_known_dataset_matches_hand_computed_values(self):
        aggregate = aggregate_of(
            trade(100, "10.00", 100), trade(900, "12.00", 50), trade(500, "9.50", 10)
        )

        assert aggregate.trade_count == 3
        assert aggregate.volume == 160
        # 10 * 100 + 12 * 50 + 9.5 * 10
        assert aggregate.notional == Decimal("1695.00")
        assert aggregate.high_price == Decimal("12.00")
        assert aggregate.low_price == Decimal("9.50")

    def test_open_and_close_follow_event_time_not_arrival(self):
        aggregate = aggregate_of(
            trade(500, "11", 1), trade(900, "12", 1), trade(100, "10", 1)
        )

        assert aggregate.open_price == Decimal("10")
        assert aggregate.close_price == Decimal("12")

    def test_notional_stays_exact(self):
        aggregate = aggregate_of(trade(0, "0.1", 1), trade(1, "0.2", 1))

        assert aggregate.notional == Decimal("0.3")

    def test_trades_do_not_touch_quote_fields(self):
        aggregate = aggregate_of(trade(0, "10", 1))

        assert aggregate.quote_count == 0
        assert aggregate.last_quote is None


class TestQuoteAggregates:
    def test_keeps_the_latest_quote_by_event_time(self):
        newest = quote(900, "10", "11")

        aggregate = aggregate_of(newest, quote(100, "8", "9"))

        assert aggregate.quote_count == 2
        assert aggregate.last_quote == newest

    def test_quotes_do_not_touch_trade_fields(self):
        aggregate = aggregate_of(quote(0, "10", "11"))

        assert aggregate.trade_count == 0
        assert aggregate.volume == 0
        assert aggregate.notional == 0
        assert aggregate.high_price is None
        assert aggregate.low_price is None
        assert aggregate.open_price is None
        assert aggregate.close_price is None

    def test_one_sided_quote_is_kept_for_consumers_to_check(self):
        one_sided = quote(0, "0", "11")

        assert aggregate_of(one_sided).last_quote == one_sided


class TestLateEvents:
    def test_any_arrival_order_gives_the_same_result(self):
        events = [trade(i, str(10 + i % 7), i + 1) for i in range(50)]
        events += [quote(1000 + i, "9", "10") for i in range(10)]
        expected = aggregate_of(*events)

        shuffled = events.copy()
        random.Random(7).shuffle(shuffled)

        assert aggregate_of(*shuffled) == expected

    def test_late_event_updates_a_result_already_produced(self):
        before = aggregate_of(trade(500, "11", 10), trade(900, "12", 10))

        after = add_event(before, trade(100, "5", 2))

        assert before.volume == 20
        assert before.open_price == Decimal("11")
        assert after.volume == 22
        assert after.open_price == Decimal("5")
        assert after.low_price == Decimal("5")
        assert after.close_price == Decimal("12")


class TestEqualTimestamps:
    def test_arrival_order_decides_open_and_close(self):
        aggregate = aggregate_of(
            trade(100, "10", 1), trade(100, "11", 1), trade(100, "12", 1)
        )

        assert aggregate.open_price == Decimal("10")
        assert aggregate.close_price == Decimal("12")

    def test_the_later_quote_wins(self):
        later = quote(100, "10", "11")

        assert aggregate_of(quote(100, "8", "9"), later).last_quote == later


class TestMerge:
    def test_matches_adding_every_event_to_one_aggregate(self):
        first = (trade(100, "10", 5), quote(150, "9", "10"))
        second = (trade(50, "8", 2), trade(200, "12", 1), quote(120, "7", "8"))

        merged = merge_aggregates(
            earlier=aggregate_of(*first), later=aggregate_of(*second)
        )

        assert merged == aggregate_of(*first, *second)

    def test_empty_aggregates_change_nothing(self):
        aggregate = aggregate_of(trade(100, "10", 5), quote(150, "9", "10"))

        assert merge_aggregates(WindowAggregate(), aggregate) == aggregate
        assert merge_aggregates(aggregate, WindowAggregate()) == aggregate


class TestWindowResult:
    def test_converts_flink_window_bounds_to_utc(self):
        result = build_window_result(
            symbol="AAPL",
            spec=TUMBLING_1M,
            start_ms=0,
            end_ms=60_000,
            aggregate=WindowAggregate(),
        )

        assert result.window_name == "tumbling_1m"
        assert result.window_start == datetime(1970, 1, 1, tzinfo=UTC)
        assert result.window_end == datetime(1970, 1, 1, 0, 1, tzinfo=UTC)

    def test_survives_pickling_because_flink_pickles_records(self):
        result = build_window_result(
            symbol="AAPL",
            spec=TUMBLING_1M,
            start_ms=0,
            end_ms=60_000,
            aggregate=aggregate_of(trade(100, "10", 5), quote(150, "9", "10")),
        )

        assert pickle.loads(pickle.dumps(result)) == result
