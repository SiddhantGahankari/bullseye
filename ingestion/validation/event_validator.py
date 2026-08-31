"""Event validation layer for incoming market data events."""

from dataclasses import dataclass
from typing import Any

from ingestion.models.events import QuoteEvent, TradeEvent


@dataclass(frozen=True, slots=True)
class ValidationResult:
    """Result of validating an event.

    Attributes:
        is_valid: True if event passed all validation checks, False otherwise.
        errors: Tuple of human-readable error messages explaining failures.
    """

    is_valid: bool
    errors: tuple[str, ...] = ()

    @classmethod
    def success(cls) -> "ValidationResult":
        """Construct a successful validation result."""
        return cls(is_valid=True, errors=())

    @classmethod
    def failure(cls, *errors: str) -> "ValidationResult":
        """Construct a failed validation result with one or more errors."""
        return cls(is_valid=False, errors=errors)


class EventValidator:
    """Validates incoming trade and quote events without terminating execution."""

    @staticmethod
    def validate_trade(event: Any) -> ValidationResult:
        """Validate a trade event instance against business rules.

        Rules:
            - Must be an instance of TradeEvent.
            - Symbol must not be empty or whitespace.
            - Price must be greater than zero.
            - Size must be greater than zero.
            - Event timestamp must be a valid timezone-aware UTC datetime.
            - Provider must not be empty or whitespace.

        Returns:
            ValidationResult with success status and any collected error messages.
        """
        if not isinstance(event, TradeEvent):
            return ValidationResult.failure(
                f"Expected TradeEvent instance, got {type(event).__name__}"
            )

        errors: list[str] = []

        if not event.symbol or not event.symbol.strip():
            errors.append("Trade symbol must not be empty")

        if event.price <= 0:
            errors.append(f"Trade price must be greater than zero, got {event.price}")

        if event.size <= 0:
            errors.append(f"Trade size must be greater than zero, got {event.size}")

        if not event.has_utc_timezone():
            errors.append("Trade event_time must be a timezone-aware UTC datetime")

        if not event.provider or not event.provider.strip():
            errors.append("Trade provider must not be empty")

        if errors:
            return ValidationResult.failure(*errors)
        return ValidationResult.success()

    @staticmethod
    def validate_quote(event: Any) -> ValidationResult:
        """Validate a quote event instance against business rules.

        Rules:
            - Must be an instance of QuoteEvent.
            - Symbol must not be empty or whitespace.
            - Bid price and ask price must be positive (> 0).
            - Bid size and ask size must be non-negative (>= 0).
            - Bid price must not exceed ask price.
            - Event timestamp must be a valid timezone-aware UTC datetime.
            - Provider must not be empty or whitespace.

        Returns:
            ValidationResult with success status and any collected error messages.
        """
        if not isinstance(event, QuoteEvent):
            return ValidationResult.failure(
                f"Expected QuoteEvent instance, got {type(event).__name__}"
            )

        errors: list[str] = []

        if not event.symbol or not event.symbol.strip():
            errors.append("Quote symbol must not be empty")

        if event.bid_price <= 0:
            errors.append(
                f"Quote bid_price must be greater than zero, got {event.bid_price}"
            )

        if event.ask_price <= 0:
            errors.append(
                f"Quote ask_price must be greater than zero, got {event.ask_price}"
            )

        if event.bid_price > event.ask_price:
            errors.append(
                f"Quote bid_price ({event.bid_price}) cannot exceed "
                f"ask_price ({event.ask_price})"
            )

        if event.bid_size < 0:
            errors.append(f"Quote bid_size must be non-negative, got {event.bid_size}")

        if event.ask_size < 0:
            errors.append(f"Quote ask_size must be non-negative, got {event.ask_size}")

        if not event.has_utc_timezone():
            errors.append("Quote event_time must be a timezone-aware UTC datetime")

        if not event.provider or not event.provider.strip():
            errors.append("Quote provider must not be empty")

        if errors:
            return ValidationResult.failure(*errors)
        return ValidationResult.success()
