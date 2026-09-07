"""Unit tests for EventValidator."""

from datetime import UTC, datetime
from decimal import Decimal

import pytest

from ingestion.models.events import QuoteEvent, TradeEvent
from ingestion.validation import EventValidator, ValidationResult


def make_quote(
    symbol: str = "NVDA",
    bid_price: str = "120.40",
    ask_price: str = "120.50",
    bid_size: int = 100,
    ask_size: int = 200,
    event_time: datetime | None = None,
    provider: str = "finnhub",
) -> QuoteEvent:
    return QuoteEvent(
        symbol=symbol,
        bid_price=Decimal(bid_price),
        ask_price=Decimal(ask_price),
        bid_size=bid_size,
        ask_size=ask_size,
        event_time=event_time or datetime.now(UTC),
        provider=provider,
    )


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
            event_time=datetime.now(UTC),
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

    def test_collects_every_failed_rule(self):
        trade = TradeEvent(
            symbol="",
            price=Decimal("0"),
            size=-10,
            event_time=datetime.now(),  # naive
            provider="",
        )

        result = EventValidator.validate_trade(trade)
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
        return make_quote()

    def test_valid_quote_returns_success(self, valid_quote):
        result = EventValidator.validate_quote(valid_quote)
        assert result.is_valid is True
        assert len(result.errors) == 0

    def test_non_quote_event_returns_failure(self):
        result = EventValidator.validate_quote(12345)
        assert result.is_valid is False
        assert "Expected QuoteEvent instance" in result.errors[0]

    def test_collects_every_failed_rule(self):
        quote = make_quote(
            symbol="   ",
            bid_price="-1.0",
            ask_price="-2.0",
            bid_size=-5,
            ask_size=-10,
            event_time=datetime.now(),  # naive
            provider="   ",
        )

        result = EventValidator.validate_quote(quote)
        assert result.is_valid is False
        assert any("symbol" in err for err in result.errors)
        assert any("bid_price" in err for err in result.errors)
        assert any("ask_price" in err for err in result.errors)
        assert any("bid_size" in err for err in result.errors)
        assert any("ask_size" in err for err in result.errors)
        assert any("event_time" in err for err in result.errors)
        assert any("provider" in err for err in result.errors)

    @pytest.mark.parametrize(
        "kwargs",
        [
            {"bid_price": "121.00", "ask_price": "120.00"},
            {"bid_price": "120.00", "ask_price": "120.00"},
            {"bid_price": "120.00", "ask_price": "0", "ask_size": 0},
            {"bid_price": "0", "ask_price": "120.00", "bid_size": 0},
            {"bid_size": 0, "ask_size": 0},
        ],
        ids=["crossed", "locked", "no_ask", "no_bid", "zero_sizes"],
    )
    def test_real_market_states_pass(self, kwargs):
        assert EventValidator.validate_quote(make_quote(**kwargs)).is_valid is True

    def test_quote_needs_at_least_one_side(self):
        quote = make_quote(bid_price="0", ask_price="0", bid_size=0, ask_size=0)

        result = EventValidator.validate_quote(quote)
        assert result.errors == ("Quote must have a bid_price or an ask_price",)

    def test_zero_price_with_size_fails(self):
        result = EventValidator.validate_quote(make_quote(ask_price="0", ask_size=5))
        assert result.errors == ("Quote ask_size is 5 but ask_price is zero",)
