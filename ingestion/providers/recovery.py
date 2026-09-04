"""Retry policy for recovering provider connections after transient failures."""

import random
from dataclasses import dataclass

from ingestion.providers.exceptions import ProviderConnectionError

# Keeps the float exponent in range however high the attempt count gets.
MAX_BACKOFF_EXPONENT = 1000


@dataclass(frozen=True)
class RetryPolicy:
    """Exponential backoff with jitter and a cap on total attempts.

    Attributes:
        base_delay_seconds: Delay before the first retry, before jitter.
        max_delay_seconds: Upper limit on any delay.
        max_attempts: Total attempts allowed, including the first one.
        jitter: Fraction of each delay to randomize, from 0 (none) to 1 (full).
    """

    base_delay_seconds: float = 1.0
    max_delay_seconds: float = 60.0
    max_attempts: int = 10
    jitter: float = 0.5

    def __post_init__(self) -> None:
        if self.base_delay_seconds <= 0:
            raise ValueError("base_delay_seconds must be positive")
        if self.max_delay_seconds < self.base_delay_seconds:
            raise ValueError("max_delay_seconds must be at least base_delay_seconds")
        if self.max_attempts < 1:
            raise ValueError("max_attempts must be at least 1")
        if not 0 <= self.jitter <= 1:
            raise ValueError("jitter must be between 0 and 1")

    def should_retry(self, exc: Exception, attempt: int) -> bool:
        """Return whether to try again after `exc` ended attempt number `attempt`.

        Only connection failures, which include rate limits, are transient.
        Authentication and subscription errors will fail the same way again.
        """
        return isinstance(exc, ProviderConnectionError) and attempt < self.max_attempts

    def delay_for(self, attempt: int) -> float:
        """Return the seconds to wait after attempt number `attempt` (from 1)."""
        exponent = min(attempt - 1, MAX_BACKOFF_EXPONENT)
        delay = min(self.base_delay_seconds * 2.0**exponent, self.max_delay_seconds)
        return delay * random.uniform(1 - self.jitter, 1)
