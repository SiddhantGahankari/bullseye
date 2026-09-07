"""Internal normalized market data models for trades and quotes.

The models only guarantee field types. Value rules, such as positive prices, live
in EventValidator so that bad events can be reported with every reason they failed.
"""

from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal


def _check_decimal(name: str, value: object) -> None:
    if not isinstance(value, Decimal):
        raise TypeError(f"{name} must be a Decimal")


def _check_int(name: str, value: object) -> None:
    if not isinstance(value, int) or isinstance(value, bool):
        raise TypeError(f"{name} must be an integer")


class _MarketEvent:
    """Type checks and time helpers shared by the event models."""

    __slots__ = ()

    symbol: str
    event_time: datetime
    provider: str

    def _check_common_types(self) -> None:
        if not isinstance(self.symbol, str):
            raise TypeError("symbol must be a string")
        if not isinstance(self.event_time, datetime):
            raise TypeError("event_time must be a datetime")
        if not isinstance(self.provider, str):
            raise TypeError("provider must be a string")

    def has_utc_timezone(self) -> bool:
        """Check whether event_time is timezone-aware and set to UTC."""
        tz = self.event_time.tzinfo
        if tz is None:
            return False
        return self.event_time.utcoffset() == UTC.utcoffset(None)


@dataclass(frozen=True, slots=True)
class TradeEvent(_MarketEvent):
    """Represents a normalized market trade event.

    Attributes:
        symbol: Ticker symbol of the traded asset.
        price: Transaction price.
        size: Number of shares or units executed.
        event_time: Timestamp of the execution.
        provider: Identifier of the source market data provider.
    """

    symbol: str
    price: Decimal
    size: int
    event_time: datetime
    provider: str

    def __post_init__(self) -> None:
        self._check_common_types()
        _check_decimal("price", self.price)
        _check_int("size", self.size)


@dataclass(frozen=True, slots=True)
class QuoteEvent(_MarketEvent):
    """Represents a normalized market quote event containing top-of-book bid and ask.

    Attributes:
        symbol: Ticker symbol of the quoted asset.
        bid_price: Best bid price, or zero if there is no bid.
        ask_price: Best ask price, or zero if there is no ask.
        bid_size: Size available at best bid.
        ask_size: Size available at best ask.
        event_time: Timestamp of the quote.
        provider: Identifier of the source market data provider.
    """

    symbol: str
    bid_price: Decimal
    ask_price: Decimal
    bid_size: int
    ask_size: int
    event_time: datetime
    provider: str

    def __post_init__(self) -> None:
        self._check_common_types()
        _check_decimal("bid_price", self.bid_price)
        _check_decimal("ask_price", self.ask_price)
        _check_int("bid_size", self.bid_size)
        _check_int("ask_size", self.ask_size)

    def is_two_sided(self) -> bool:
        """Check whether the quote has both a bid and an ask."""
        return self.bid_price > 0 and self.ask_price > 0

    def is_crossed(self) -> bool:
        """Check whether a two-sided quote's bid exceeds its ask (crossed market)."""
        return self.is_two_sided() and self.bid_price > self.ask_price

    def is_locked(self) -> bool:
        """Check whether a two-sided quote's bid equals its ask (locked market)."""
        return self.is_two_sided() and self.bid_price == self.ask_price
