"""Provider-independent market data client interface."""

from abc import ABC, abstractmethod
from collections.abc import Callable
from typing import Any

from ingestion.models.events import QuoteEvent, TradeEvent

# Callback signatures for market data event handlers
TradeCallback = Callable[[TradeEvent], Any]
QuoteCallback = Callable[[QuoteEvent], Any]
ErrorCallback = Callable[[Exception], Any]
# Receives the raw payload that could not become a valid event, and why.
InvalidEventCallback = Callable[[Any, Exception], Any]


class BaseMarketDataClient(ABC):
    """Abstract base class defining the provider-independent client interface."""

    @abstractmethod
    async def connect(self) -> None:
        """Establish connection and authenticate with the market data provider."""

    @abstractmethod
    async def disconnect(self) -> None:
        """Gracefully disconnect from the market data provider."""

    @abstractmethod
    async def subscribe_trades(self, symbols: list[str] | set[str]) -> None:
        """Subscribe to trade events for the specified stock symbols."""

    @abstractmethod
    async def subscribe_quotes(self, symbols: list[str] | set[str]) -> None:
        """Subscribe to quote events for the specified stock symbols."""

    @abstractmethod
    async def unsubscribe_trades(self, symbols: list[str] | set[str]) -> None:
        """Unsubscribe from trade events for the specified stock symbols."""

    @abstractmethod
    async def unsubscribe_quotes(self, symbols: list[str] | set[str]) -> None:
        """Unsubscribe from quote events for the specified stock symbols."""

    @abstractmethod
    async def listen(self) -> None:
        """Listen for incoming messages and dispatch parsed events."""

    @abstractmethod
    async def run(
        self,
        trades: list[str] | set[str] | None = None,
        quotes: list[str] | set[str] | None = None,
    ) -> None:
        """Stream the given symbols until disconnected, recovering from failures."""
