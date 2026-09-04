"""Custom exceptions for market data ingestion and provider clients."""


class MarketDataError(Exception):
    """Base exception for all market data ingestion errors."""


class ProviderConnectionError(MarketDataError):
    """Raised when establishing or maintaining a provider connection fails."""


class ProviderRateLimitError(ProviderConnectionError):
    """Raised when a provider refuses a connection due to rate or connection limits."""


class ProviderAuthenticationError(MarketDataError):
    """Raised when authentication with a provider fails (fatal)."""


class ProviderSubscriptionError(MarketDataError):
    """Raised when a subscription request is rejected by the provider."""


class MalformedMessageError(MarketDataError):
    """Raised when an incoming provider message is corrupted or unparseable."""
