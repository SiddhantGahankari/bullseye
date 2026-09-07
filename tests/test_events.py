"""Unit tests for TradeEvent and QuoteEvent data models."""

from datetime import UTC, datetime, timedelta, timezone
from decimal import Decimal

import pytest

from ingestion.models.events import QuoteEvent, TradeEvent


def make_quote(bid_price: str, ask_price: str) -> QuoteEvent:
    return QuoteEvent(
        symbol="MSFT",
        bid_price=Decimal(bid_price),
        ask_price=Decimal(ask_price),
        bid_size=100,
        ask_size=100,
        event_time=datetime.now(UTC),
        provider="finnhub",
    )


class TestTradeEvent:
    """Test suite for TradeEvent creation and model validation."""

    def test_valid_trade_event_creation(self):
        utc_now = datetime.now(UTC)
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

    @pytest.mark.parametrize("symbol", [123, None])
    def test_invalid_symbol_type(self, symbol):
        with pytest.raises(TypeError):
            TradeEvent(
                symbol=symbol,
                price=Decimal("100.00"),
                size=10,
                event_time=datetime.now(UTC),
                provider="alpaca",
            )

    @pytest.mark.parametrize("price", [100.5, "100.5"])
    def test_invalid_price_type(self, price):
        with pytest.raises(TypeError):
            TradeEvent(
                symbol="AAPL",
                price=price,
                size=10,
                event_time=datetime.now(UTC),
                provider="alpaca",
            )

    @pytest.mark.parametrize("size", [10.5, "100", True])
    def test_invalid_size_type(self, size):
        with pytest.raises(TypeError):
            TradeEvent(
                symbol="AAPL",
                price=Decimal("150.00"),
                size=size,
                event_time=datetime.now(UTC),
                provider="alpaca",
            )

    def test_invalid_event_time_type(self):
        with pytest.raises(TypeError):
            TradeEvent(
                symbol="AAPL",
                price=Decimal("150.00"),
                size=10,
                event_time="2026-08-31",
                provider="alpaca",
            )

    @pytest.mark.parametrize("provider", [None, 123])
    def test_invalid_provider_type(self, provider):
        with pytest.raises(TypeError):
            TradeEvent(
                symbol="AAPL",
                price=Decimal("150.00"),
                size=10,
                event_time=datetime.now(UTC),
                provider=provider,
            )

    @pytest.mark.parametrize(
        "event_time",
        [datetime.now(), datetime.now(timezone(timedelta(hours=-5)))],
        ids=["naive", "non_utc"],
    )
    def test_has_utc_timezone_is_false_for_other_times(self, event_time):
        trade = TradeEvent(
            symbol="AAPL",
            price=Decimal("150.00"),
            size=10,
            event_time=event_time,
            provider="alpaca",
        )
        assert trade.has_utc_timezone() is False


class TestQuoteEvent:
    """Test suite for QuoteEvent creation and model validation."""

    def test_valid_quote_event_creation(self):
        utc_now = datetime.now(UTC)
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
        utc_now = datetime.now(UTC)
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

    def test_crossed_quote(self):
        quote = make_quote(bid_price="310.50", ask_price="310.00")
        assert quote.is_two_sided() is True
        assert quote.is_crossed() is True
        assert quote.is_locked() is False

    @pytest.mark.parametrize(
        ("bid_price", "ask_price"),
        [("0", "100"), ("100", "0"), ("0", "0")],
    )
    def test_quote_with_empty_side_is_not_crossed_or_locked(self, bid_price, ask_price):
        quote = make_quote(bid_price=bid_price, ask_price=ask_price)
        assert quote.is_two_sided() is False
        assert quote.is_crossed() is False
        assert quote.is_locked() is False

    @pytest.mark.parametrize(
        ("bid_price", "ask_price"),
        [(100.5, Decimal("101.0")), (Decimal("100.0"), 101.5)],
    )
    def test_invalid_quote_price_type(self, bid_price, ask_price):
        with pytest.raises(TypeError):
            QuoteEvent(
                symbol="MSFT",
                bid_price=bid_price,
                ask_price=ask_price,
                bid_size=100,
                ask_size=100,
                event_time=datetime.now(UTC),
                provider="finnhub",
            )

    @pytest.mark.parametrize(
        ("bid_size", "ask_size"),
        [(10.5, 100), (100, "50"), (False, 100)],
    )
    def test_invalid_quote_size_type(self, bid_size, ask_size):
        with pytest.raises(TypeError):
            QuoteEvent(
                symbol="MSFT",
                bid_price=Decimal("100.00"),
                ask_price=Decimal("101.00"),
                bid_size=bid_size,
                ask_size=ask_size,
                event_time=datetime.now(UTC),
                provider="finnhub",
            )
