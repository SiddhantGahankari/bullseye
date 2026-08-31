"""Unit tests for EventValidator."""

from datetime import datetime, timezone
from decimal import Decimal

import pytest

from ingestion.models.events import QuoteEvent, TradeEvent
from ingestion.validation import EventValidator, ValidationResult


class TestValidationResult:
    """Tests for ValidationResult dataclass."""

    def test_success_result(self):
        res = ValidationResult.success()
        assert res.is_valid is True
        assert res.errors == ()

    def test_failure_result(self):
        res = ValidationResult.failure("Error 1", "Error 2")
        assert res.is_valid is False
        assert res.errors == ("Error 1", "Error 2")


class TestTradeValidation:
    """Tests for EventValidator.validate_trade."""

    @pytest.fixture
    def valid_trade(self) -> TradeEvent:
        return TradeEvent(
            symbol="NVDA",
            price=Decimal("120.50"),
            size=50,
            event_time=datetime.now(timezone.utc),
            provider="alpaca",
        )

    def test_valid_trade_returns_success(self, valid_trade):
        result = EventValidator.validate_trade(valid_trade)
        assert result.is_valid is True
        assert len(result.errors) == 0

    def test_non_trade_event_returns_failure(self):
        result = EventValidator.validate_trade({"symbol": "NVDA", "price": 100})
        assert result.is_valid is False
        assert "Expected TradeEvent instance" in result.errors[0]

    def test_object_with_bypassed_invalid_values(self):
        # Test validator catches malformed fields even if model checks were bypassed
        obj = object.__new__(TradeEvent)
        object.__setattr__(obj, "symbol", "")
        object.__setattr__(obj, "price", Decimal("0"))
        object.__setattr__(obj, "size", -10)
        object.__setattr__(obj, "event_time", datetime.now())  # naive
        object.__setattr__(obj, "provider", "")

        result = EventValidator.validate_trade(obj)
        assert result.is_valid is False
        assert len(result.errors) == 5
        assert any("symbol" in err for err in result.errors)
        assert any("price" in err for err in result.errors)
        assert any("size" in err for err in result.errors)
        assert any("event_time" in err for err in result.errors)
        assert any("provider" in err for err in result.errors)


class TestQuoteValidation:
    """Tests for EventValidator.validate_quote."""

    @pytest.fixture
    def valid_quote(self) -> QuoteEvent:
        return QuoteEvent(
            symbol="NVDA",
            bid_price=Decimal("120.40"),
            ask_price=Decimal("120.50"),
            bid_size=100,
            ask_size=200,
            event_time=datetime.now(timezone.utc),
            provider="finnhub",
        )

    def test_valid_quote_returns_success(self, valid_quote):
        result = EventValidator.validate_quote(valid_quote)
        assert result.is_valid is True
        assert len(result.errors) == 0

    def test_non_quote_event_returns_failure(self):
        result = EventValidator.validate_quote(12345)
        assert result.is_valid is False
        assert "Expected QuoteEvent instance" in result.errors[0]

    def test_object_with_bypassed_invalid_quote_values(self):
        obj = object.__new__(QuoteEvent)
        object.__setattr__(obj, "symbol", "   ")
        object.__setattr__(obj, "bid_price", Decimal("-1.0"))
        object.__setattr__(obj, "ask_price", Decimal("-2.0"))
        object.__setattr__(obj, "bid_size", -5)
        object.__setattr__(obj, "ask_size", -10)
        object.__setattr__(obj, "event_time", datetime.now())  # naive
        object.__setattr__(obj, "provider", "   ")

        result = EventValidator.validate_quote(obj)
        assert result.is_valid is False
        assert any("symbol" in err for err in result.errors)
        assert any("bid_price" in err for err in result.errors)
        assert any("ask_price" in err for err in result.errors)
        assert any("bid_size" in err for err in result.errors)
        assert any("ask_size" in err for err in result.errors)
        assert any("event_time" in err for err in result.errors)
        assert any("provider" in err for err in result.errors)

    def test_crossed_quote_validation(self):
        obj = object.__new__(QuoteEvent)
        object.__setattr__(obj, "symbol", "NVDA")
        object.__setattr__(obj, "bid_price", Decimal("121.00"))
        object.__setattr__(obj, "ask_price", Decimal("120.00"))
        object.__setattr__(obj, "bid_size", 100)
        object.__setattr__(obj, "ask_size", 100)
        object.__setattr__(obj, "event_time", datetime.now(timezone.utc))
        object.__setattr__(obj, "provider", "finnhub")

        result = EventValidator.validate_quote(obj)
        assert result.is_valid is False
        assert any("cannot exceed ask_price" in err for err in result.errors)
