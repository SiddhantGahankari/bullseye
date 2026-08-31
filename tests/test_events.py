"""Unit tests for TradeEvent and QuoteEvent data models."""

from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pytest

from ingestion.models.events import QuoteEvent, TradeEvent


class TestTradeEvent:
    """Test suite for TradeEvent creation and model validation."""

    def test_valid_trade_event_creation(self):
        utc_now = datetime.now(timezone.utc)
        trade = TradeEvent(
            symbol="AAPL",
            price=Decimal("150.25"),
            size=100,
            event_time=utc_now,
            provider="alpaca",
        )
        assert trade.symbol == "AAPL"
        assert trade.price == Decimal("150.25")
        assert trade.size == 100
        assert trade.event_time == utc_now
        assert trade.provider == "alpaca"
        assert trade.has_utc_timezone() is True

    @pytest.mark.parametrize(
        ("symbol", "expected_err"),
        [
            ("", ValueError),
            ("   ", ValueError),
            (123, ValueError),
            (None, ValueError),
        ],
    )
    def test_invalid_symbol(self, symbol, expected_err):
        with pytest.raises(expected_err):
            TradeEvent(
                symbol=symbol,
                price=Decimal("100.00"),
                size=10,
                event_time=datetime.now(timezone.utc),
                provider="alpaca",
            )

    @pytest.mark.parametrize(
        ("price", "expected_err"),
        [
            (100.5, TypeError),  # float is forbidden, Decimal required
            ("100.5", TypeError),  # string is forbidden
            (Decimal("0"), ValueError),
            (Decimal("-10.50"), ValueError),
        ],
    )
    def test_invalid_price(self, price, expected_err):
        with pytest.raises(expected_err):
            TradeEvent(
                symbol="AAPL",
                price=price,
                size=10,
                event_time=datetime.now(timezone.utc),
                provider="alpaca",
            )

    @pytest.mark.parametrize(
        ("size", "expected_err"),
        [
            (0, ValueError),
            (-5, ValueError),
            (10.5, TypeError),
            ("100", TypeError),
            (True, TypeError),  # bool is an int subclass in python
        ],
    )
    def test_invalid_size(self, size, expected_err):
        with pytest.raises(expected_err):
            TradeEvent(
                symbol="AAPL",
                price=Decimal("150.00"),
                size=size,
                event_time=datetime.now(timezone.utc),
                provider="alpaca",
            )

    def test_naive_datetime_raises_value_error(self):
        naive_dt = datetime.now()  # timezone-naive local datetime
        with pytest.raises(ValueError, match="timezone-aware UTC"):
            TradeEvent(
                symbol="AAPL",
                price=Decimal("150.00"),
                size=10,
                event_time=naive_dt,
                provider="alpaca",
            )

    def test_non_utc_timezone_raises_value_error(self):
        est_tz = timezone(timedelta(hours=-5))
        non_utc_dt = datetime.now(est_tz)
        with pytest.raises(ValueError, match="timezone-aware UTC"):
            TradeEvent(
                symbol="AAPL",
                price=Decimal("150.00"),
                size=10,
                event_time=non_utc_dt,
                provider="alpaca",
            )

    @pytest.mark.parametrize(
        ("provider", "expected_err"),
        [
            ("", ValueError),
            ("   ", ValueError),
            (None, ValueError),
            (123, ValueError),
        ],
    )
    def test_invalid_provider(self, provider, expected_err):
        with pytest.raises(expected_err):
            TradeEvent(
                symbol="AAPL",
                price=Decimal("150.00"),
                size=10,
                event_time=datetime.now(timezone.utc),
                provider=provider,
            )


class TestQuoteEvent:
    """Test suite for QuoteEvent creation and model validation."""

    def test_valid_quote_event_creation(self):
        utc_now = datetime.now(timezone.utc)
        quote = QuoteEvent(
            symbol="MSFT",
            bid_price=Decimal("310.10"),
            ask_price=Decimal("310.20"),
            bid_size=200,
            ask_size=500,
            event_time=utc_now,
            provider="finnhub",
        )
        assert quote.symbol == "MSFT"
        assert quote.bid_price == Decimal("310.10")
        assert quote.ask_price == Decimal("310.20")
        assert quote.bid_size == 200
        assert quote.ask_size == 500
        assert quote.event_time == utc_now
        assert quote.provider == "finnhub"
        assert quote.has_utc_timezone() is True
        assert quote.is_crossed() is False
        assert quote.is_locked() is False

    def test_locked_quote(self):
        utc_now = datetime.now(timezone.utc)
        quote = QuoteEvent(
            symbol="MSFT",
            bid_price=Decimal("310.00"),
            ask_price=Decimal("310.00"),
            bid_size=100,
            ask_size=100,
            event_time=utc_now,
            provider="finnhub",
        )
        assert quote.is_locked() is True
        assert quote.is_crossed() is False

    def test_bid_greater_than_ask_raises_value_error(self):
        with pytest.raises(
            ValueError, match="bid_price cannot be greater than ask_price"
        ):
            QuoteEvent(
                symbol="MSFT",
                bid_price=Decimal("310.50"),
                ask_price=Decimal("310.00"),
                bid_size=100,
                ask_size=100,
                event_time=datetime.now(timezone.utc),
                provider="finnhub",
            )

    @pytest.mark.parametrize(
        ("bid_price", "ask_price", "expected_err"),
        [
            (Decimal("0"), Decimal("100"), ValueError),
            (Decimal("-5"), Decimal("100"), ValueError),
            (Decimal("100"), Decimal("0"), ValueError),
            (100.5, Decimal("101.0"), TypeError),
            (Decimal("100.0"), 101.5, TypeError),
        ],
    )
    def test_invalid_quote_prices(self, bid_price, ask_price, expected_err):
        with pytest.raises(expected_err):
            QuoteEvent(
                symbol="MSFT",
                bid_price=bid_price,
                ask_price=ask_price,
                bid_size=100,
                ask_size=100,
                event_time=datetime.now(timezone.utc),
                provider="finnhub",
            )

    @pytest.mark.parametrize(
        ("bid_size", "ask_size", "expected_err"),
        [
            (-1, 100, ValueError),
            (100, -1, ValueError),
            (10.5, 100, TypeError),
            (100, "50", TypeError),
            (False, 100, TypeError),
        ],
    )
    def test_invalid_quote_sizes(self, bid_size, ask_size, expected_err):
        with pytest.raises(expected_err):
            QuoteEvent(
                symbol="MSFT",
                bid_price=Decimal("100.00"),
                ask_price=Decimal("101.00"),
                bid_size=bid_size,
                ask_size=ask_size,
                event_time=datetime.now(timezone.utc),
                provider="finnhub",
            )

    def test_zero_sizes_allowed_for_quotes(self):
        utc_now = datetime.now(timezone.utc)
        quote = QuoteEvent(
            symbol="MSFT",
            bid_price=Decimal("100.00"),
            ask_price=Decimal("101.00"),
            bid_size=0,
            ask_size=0,
            event_time=utc_now,
            provider="finnhub",
        )
        assert quote.bid_size == 0
        assert quote.ask_size == 0

    def test_quote_naive_datetime_raises_value_error(self):
        naive_dt = datetime.now()  # timezone-naive local datetime
        with pytest.raises(ValueError, match="timezone-aware UTC"):
            QuoteEvent(
                symbol="MSFT",
                bid_price=Decimal("100.00"),
                ask_price=Decimal("101.00"),
                bid_size=10,
                ask_size=10,
                event_time=naive_dt,
                provider="finnhub",
            )
