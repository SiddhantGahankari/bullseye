"""Market data client and provider integrations."""

from ingestion.providers.alpaca import AlpacaWebSocketClient
from ingestion.providers.base import (
    BaseMarketDataClient,
    ErrorCallback,
    InvalidEventCallback,
    QuoteCallback,
    TradeCallback,
)
from ingestion.providers.exceptions import (
    MalformedMessageError,
    MarketDataError,
    ProviderAuthenticationError,
    ProviderConnectionError,
    ProviderRateLimitError,
    ProviderSubscriptionError,
)
from ingestion.providers.recovery import RetryPolicy

__all__ = [
    "AlpacaWebSocketClient",
    "BaseMarketDataClient",
    "ErrorCallback",
    "InvalidEventCallback",
    "MalformedMessageError",
    "MarketDataError",
    "ProviderAuthenticationError",
    "ProviderConnectionError",
    "ProviderRateLimitError",
    "ProviderSubscriptionError",
    "QuoteCallback",
    "RetryPolicy",
    "TradeCallback",
]
