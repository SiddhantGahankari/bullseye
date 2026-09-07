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


def _common_errors(event: TradeEvent | QuoteEvent, label: str) -> list[str]:
    """Collect the errors for the rules that trades and quotes share."""
    errors: list[str] = []
    if not event.symbol.strip():
        errors.append(f"{label} symbol must not be empty")
    if not event.has_utc_timezone():
        errors.append(f"{label} event_time must be a timezone-aware UTC datetime")
    if not event.provider.strip():
        errors.append(f"{label} provider must not be empty")
    return errors


class EventValidator:
    """Applies business rules to events and reports failures without raising."""

    @staticmethod
    def validate_trade(event: Any) -> ValidationResult:
        """Validate a trade event instance against business rules.

        Rules:
            - Must be an instance of TradeEvent.
            - Symbol and provider must not be empty or whitespace.
            - Price and size must be greater than zero.
            - Event timestamp must be a valid timezone-aware UTC datetime.

        Returns:
            ValidationResult with success status and any collected error messages.
        """
        if not isinstance(event, TradeEvent):
            return ValidationResult.failure(
                f"Expected TradeEvent instance, got {type(event).__name__}"
            )

        errors = _common_errors(event, "Trade")

        if event.price <= 0:
            errors.append(f"Trade price must be greater than zero, got {event.price}")

        if event.size <= 0:
            errors.append(f"Trade size must be greater than zero, got {event.size}")

        if errors:
            return ValidationResult.failure(*errors)
        return ValidationResult.success()

    @staticmethod
    def validate_quote(event: Any) -> ValidationResult:
        """Validate a quote event instance against business rules.

        Crossed and locked quotes are real market states, and one side of a quote
        can be empty, so all of these pass. Check is_two_sided(), is_crossed() and
        is_locked() on the event where they matter.

        Rules:
            - Must be an instance of QuoteEvent.
            - Symbol and provider must not be empty or whitespace.
            - Prices and sizes must be non-negative.
            - At least one side must have a price.
            - A side with a zero price must also have a zero size.
            - Event timestamp must be a valid timezone-aware UTC datetime.

        Returns:
            ValidationResult with success status and any collected error messages.
        """
        if not isinstance(event, QuoteEvent):
            return ValidationResult.failure(
                f"Expected QuoteEvent instance, got {type(event).__name__}"
            )

        errors = _common_errors(event, "Quote")

        sides = (
            ("bid", event.bid_price, event.bid_size),
            ("ask", event.ask_price, event.ask_size),
        )
        for side, price, size in sides:
            if price < 0:
                errors.append(f"Quote {side}_price must be non-negative, got {price}")
            if size < 0:
                errors.append(f"Quote {side}_size must be non-negative, got {size}")
            if price == 0 and size > 0:
                errors.append(f"Quote {side}_size is {size} but {side}_price is zero")

        if event.bid_price == 0 and event.ask_price == 0:
            errors.append("Quote must have a bid_price or an ask_price")

        if errors:
            return ValidationResult.failure(*errors)
        return ValidationResult.success()
