"""Internal normalized market data models for trades and quotes."""

from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal


@dataclass(frozen=True, slots=True)
class TradeEvent:
    """Represents a normalized market trade event.

    Attributes:
        symbol: Ticker symbol of the traded asset (non-empty uppercase string).
        price: Transaction price as a positive Decimal.
        size: Number of shares or units executed as a positive integer.
        event_time: Timestamp of the execution (must be timezone-aware UTC datetime).
        provider: Identifier of the source market data provider (non-empty string).
    """

    symbol: str
    price: Decimal
    size: int
    event_time: datetime
    provider: str

    def __post_init__(self) -> None:
        if not isinstance(self.symbol, str) or not self.symbol.strip():
            raise ValueError("symbol must be a non-empty string")
        if not isinstance(self.price, Decimal):
            raise TypeError("price must be a Decimal")
        if self.price <= Decimal(0):
            raise ValueError("price must be positive")
        if not isinstance(self.size, int) or isinstance(self.size, bool):
            raise TypeError("size must be an integer")
        if self.size <= 0:
            raise ValueError("size must be positive")
        if not isinstance(self.event_time, datetime):
            raise TypeError("event_time must be a datetime")
        if not self.has_utc_timezone():
            raise ValueError("event_time must be a timezone-aware UTC datetime")
        if not isinstance(self.provider, str) or not self.provider.strip():
            raise ValueError("provider must be a non-empty string")

    def has_utc_timezone(self) -> bool:
        """Check whether event_time is timezone-aware and set to UTC."""
        tz = self.event_time.tzinfo
        if tz is None:
            return False
        return self.event_time.utcoffset() == timezone.utc.utcoffset(None)


@dataclass(frozen=True, slots=True)
class QuoteEvent:
    """Represents a normalized market quote event containing top-of-book bid and ask.

    Attributes:
        symbol: Ticker symbol of the quoted asset (non-empty uppercase string).
        bid_price: Best bid price as a positive Decimal.
        ask_price: Best ask price as a positive Decimal.
        bid_size: Size available at best bid as a non-negative integer.
        ask_size: Size available at best ask as a non-negative integer.
        event_time: Timestamp of the quote (must be timezone-aware UTC datetime).
        provider: Identifier of the source market data provider (non-empty string).
    """

    symbol: str
    bid_price: Decimal
    ask_price: Decimal
    bid_size: int
    ask_size: int
    event_time: datetime
    provider: str

    def __post_init__(self) -> None:
        if not isinstance(self.symbol, str) or not self.symbol.strip():
            raise ValueError("symbol must be a non-empty string")
        if not isinstance(self.bid_price, Decimal):
            raise TypeError("bid_price must be a Decimal")
        if self.bid_price <= Decimal(0):
            raise ValueError("bid_price must be positive")
        if not isinstance(self.ask_price, Decimal):
            raise TypeError("ask_price must be a Decimal")
        if self.ask_price <= Decimal(0):
            raise ValueError("ask_price must be positive")
        if self.bid_price > self.ask_price:
            raise ValueError("bid_price cannot be greater than ask_price")
        if not isinstance(self.bid_size, int) or isinstance(self.bid_size, bool):
            raise TypeError("bid_size must be an integer")
        if self.bid_size < 0:
            raise ValueError("bid_size must be non-negative")
        if not isinstance(self.ask_size, int) or isinstance(self.ask_size, bool):
            raise TypeError("ask_size must be an integer")
        if self.ask_size < 0:
            raise ValueError("ask_size must be non-negative")
        if not isinstance(self.event_time, datetime):
            raise TypeError("event_time must be a datetime")
        if not self.has_utc_timezone():
            raise ValueError("event_time must be a timezone-aware UTC datetime")
        if not isinstance(self.provider, str) or not self.provider.strip():
            raise ValueError("provider must be a non-empty string")

    def has_utc_timezone(self) -> bool:
        """Check whether event_time is timezone-aware and set to UTC."""
        tz = self.event_time.tzinfo
        if tz is None:
            return False
        return self.event_time.utcoffset() == timezone.utc.utcoffset(None)

    def is_crossed(self) -> bool:
        """Check whether the bid price exceeds the ask price (crossed market)."""
        return self.bid_price > self.ask_price

    def is_locked(self) -> bool:
        """Check whether the bid price equals the ask price (locked market)."""
        return self.bid_price == self.ask_price
