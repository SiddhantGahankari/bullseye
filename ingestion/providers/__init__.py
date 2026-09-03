"""Market data client and provider integrations."""

from ingestion.providers.alpaca import AlpacaWebSocketClient
from ingestion.providers.base import (
    BaseMarketDataClient,
    ErrorCallback,
    QuoteCallback,
    TradeCallback,
)
from ingestion.providers.exceptions import (
    MalformedMessageError,
    MarketDataError,
    ProviderAuthenticationError,
    ProviderConnectionError,
    ProviderSubscriptionError,
)

__all__ = [
    "AlpacaWebSocketClient",
    "BaseMarketDataClient",
    "ErrorCallback",
    "MalformedMessageError",
    "MarketDataError",
    "ProviderAuthenticationError",
    "ProviderConnectionError",
    "ProviderSubscriptionError",
    "QuoteCallback",
    "TradeCallback",
]
