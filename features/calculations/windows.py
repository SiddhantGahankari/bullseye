"""Per-symbol window aggregates that the feature calculations are built from.

These are pure functions with no PyFlink import, so they are tested without a JDK.
Flink decides which window an event belongs to and when a window fires. This module
decides what a window holds.

Events reach a window in arrival order, which is not always event-time order, so
open and close prices are chosen by event_time. A late event therefore gives the
same result as if it had arrived on time.
"""

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import TypeVar

from ingestion.models import QuoteEvent, TradeEvent

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_Event = TypeVar("_Event", TradeEvent, QuoteEvent)


@dataclass(frozen=True, slots=True)
class WindowSpec:
    """The shape of a window. A slide equal to the size makes it tumbling.

    Attributes:
        name: Identifies the window in results, such as tumbling_1m.
        size_ms: How much event time each window covers.
        slide_ms: How often a new window starts.
    """

    name: str
    size_ms: int
    slide_ms: int

    def __post_init__(self) -> None:
        if not self.name:
            raise ValueError("name must not be empty")
        if self.size_ms < 1 or self.slide_ms < 1:
            raise ValueError("size_ms and slide_ms must be positive")
        if self.slide_ms > self.size_ms:
            raise ValueError("slide_ms must not exceed size_ms, or events are skipped")

    def is_tumbling(self) -> bool:
        """Check whether windows follow each other without overlapping."""
        return self.slide_ms == self.size_ms


# Starting values until MOD-NFR-TARGETS fixes the freshness budget.
TUMBLING_1M = WindowSpec(name="tumbling_1m", size_ms=60_000, slide_ms=60_000)
SLIDING_5M_1M = WindowSpec(name="sliding_5m_1m", size_ms=300_000, slide_ms=60_000)
# Feeds the online store: one minute of data, refreshed every 2 seconds.
SLIDING_1M_2S = WindowSpec(name="sliding_1m_2s", size_ms=60_000, slide_ms=2_000)
# A window keeps accepting events for this long after it first fires. Each such
# event emits a corrected result, so this adds to state size, not to latency.
ALLOWED_LATENESS_MS = 5_000


@dataclass(frozen=True, slots=True)
class WindowAggregate:
    """What one symbol's window has seen so far. Also the Flink accumulator.

    Attributes:
        trade_count: Number of trades.
        volume: Total size traded.
        notional: Sum of price times size, so that VWAP is notional / volume.
        high_price: Highest trade price, or None without trades.
        low_price: Lowest trade price, or None without trades.
        first_trade: Earliest trade by event time, or None without trades.
        last_trade: Latest trade by event time, or None without trades.
        quote_count: Number of quotes.
        last_quote: Latest quote by event time, or None without quotes. It may be
            one-sided, crossed or locked; consumers check with its is_* methods.
    """

    trade_count: int = 0
    volume: int = 0
    notional: Decimal = Decimal(0)
    high_price: Decimal | None = None
    low_price: Decimal | None = None
    first_trade: TradeEvent | None = None
    last_trade: TradeEvent | None = None
    quote_count: int = 0
    last_quote: QuoteEvent | None = None

    @property
    def open_price(self) -> Decimal | None:
        """The earliest trade's price, or None without trades."""
        return self.first_trade.price if self.first_trade else None

    @property
    def close_price(self) -> Decimal | None:
        """The latest trade's price, or None without trades."""
        return self.last_trade.price if self.last_trade else None


@dataclass(frozen=True, slots=True)
class WindowResult:
    """One firing of one symbol's window.

    A window fires when the watermark passes its end, then once more for each event
    that arrives within the allowed lateness. A later result for the same symbol,
    window_name and window_start replaces the earlier one.

    Attributes:
        symbol: Upper-case ticker.
        window_name: The name of the WindowSpec that produced the result.
        window_start: Start of the window, inclusive.
        window_end: End of the window, exclusive. This is the feature_timestamp of
            features built from the window.
        aggregate: The window's contents.
    """

    symbol: str
    window_name: str
    window_start: datetime
    window_end: datetime
    aggregate: WindowAggregate


def _earliest(first: _Event | None, second: _Event | None) -> _Event | None:
    """Return the event with the lower event_time. A tie keeps the first argument."""
    if first is None or second is None:
        return first or second
    return second if second.event_time < first.event_time else first


def _latest(first: _Event | None, second: _Event | None) -> _Event | None:
    """Return the event with the higher event_time. A tie takes the second argument."""
    if first is None or second is None:
        return second or first
    return first if first.event_time > second.event_time else second


def _highest(first: Decimal | None, second: Decimal | None) -> Decimal | None:
    if first is None or second is None:
        return second if first is None else first
    return max(first, second)


def _lowest(first: Decimal | None, second: Decimal | None) -> Decimal | None:
    if first is None or second is None:
        return second if first is None else first
    return min(first, second)


def merge_aggregates(
    earlier: WindowAggregate, later: WindowAggregate
) -> WindowAggregate:
    """Combine two aggregates, the second having arrived after the first.

    Arrival order only matters between events with the same event_time. Those keep
    arrival order, as EventTimeSorter does.
    """
    return WindowAggregate(
        trade_count=earlier.trade_count + later.trade_count,
        volume=earlier.volume + later.volume,
        notional=earlier.notional + later.notional,
        high_price=_highest(earlier.high_price, later.high_price),
        low_price=_lowest(earlier.low_price, later.low_price),
        first_trade=_earliest(earlier.first_trade, later.first_trade),
        last_trade=_latest(earlier.last_trade, later.last_trade),
        quote_count=earlier.quote_count + later.quote_count,
        last_quote=_latest(earlier.last_quote, later.last_quote),
    )


def add_event(
    aggregate: WindowAggregate, event: TradeEvent | QuoteEvent
) -> WindowAggregate:
    """Return the aggregate with one more event counted."""
    if isinstance(event, QuoteEvent):
        single = WindowAggregate(quote_count=1, last_quote=event)
    else:
        single = WindowAggregate(
            trade_count=1,
            volume=event.size,
            notional=event.price * event.size,
            high_price=event.price,
            low_price=event.price,
            first_trade=event,
            last_trade=event,
        )
    return merge_aggregates(earlier=aggregate, later=single)


def build_window_result(
    *,
    symbol: str,
    spec: WindowSpec,
    start_ms: int,
    end_ms: int,
    aggregate: WindowAggregate,
) -> WindowResult:
    """Wrap an aggregate with the identity of the window it came from.

    Args:
        symbol: The key the window was computed for.
        spec: The window's shape.
        start_ms: Window start as Flink reports it, in epoch milliseconds.
        end_ms: Window end as Flink reports it, in epoch milliseconds, exclusive.
        aggregate: The window's contents.
    """
    return WindowResult(
        symbol=symbol,
        window_name=spec.name,
        window_start=_EPOCH + timedelta(milliseconds=start_ms),
        window_end=_EPOCH + timedelta(milliseconds=end_ms),
        aggregate=aggregate,
    )
