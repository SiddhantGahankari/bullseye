"""Tests for feature calculations: VWAP, spread, mid-price, intensity, volatility."""

from datetime import UTC, datetime
from decimal import Decimal

import pytest

from features.calculations.metrics import (
    calculate_bid_ask_spread,
    calculate_mid_price,
    calculate_quote_count,
    calculate_rolling_volatility,
    calculate_trade_count,
    calculate_trade_intensity,
    calculate_volume,
    calculate_volume_intensity,
    calculate_vwap,
)
from features.calculations.windows import WindowAggregate
from ingestion.models.events import QuoteEvent, TradeEvent

TIMESTAMP = datetime(2026, 8, 31, 14, 30, tzinfo=UTC)


def make_trade(price: str, size: int) -> TradeEvent:
    return TradeEvent(
        symbol="AAPL",
        price=Decimal(price),
        size=size,
        event_time=TIMESTAMP,
        provider="alpaca",
    )


def make_quote(
    bid_price: str, ask_price: str, bid_size: int = 100, ask_size: int = 200
) -> QuoteEvent:
    return QuoteEvent(
        symbol="AAPL",
        bid_price=Decimal(bid_price),
        ask_price=Decimal(ask_price),
        bid_size=bid_size,
        ask_size=ask_size,
        event_time=TIMESTAMP,
        provider="alpaca",
    )


class TestVwap:
    def test_vwap_with_trades(self):
        agg = WindowAggregate(
            trade_count=2,
            volume=300,
            notional=Decimal("150.00") * 100 + Decimal("151.50") * 200,
        )
        expected = (Decimal("15000.00") + Decimal("30300.00")) / Decimal(300)
        assert calculate_vwap(agg) == expected

    def test_vwap_zero_volume_returns_none(self):
        agg = WindowAggregate(trade_count=0, volume=0, notional=Decimal(0))
        assert calculate_vwap(agg) is None


class TestMidPriceAndSpread:
    def test_valid_two_sided_quote(self):
        quote = make_quote("100.00", "100.50")
        assert calculate_mid_price(quote) == Decimal("100.25")
        assert calculate_bid_ask_spread(quote) == Decimal("0.50")

    def test_none_quote_returns_none(self):
        assert calculate_mid_price(None) is None
        assert calculate_bid_ask_spread(None) is None

    def test_missing_bid_one_sided_returns_none(self):
        quote = make_quote("0", "100.50", bid_size=0, ask_size=100)
        assert calculate_mid_price(quote) is None
        assert calculate_bid_ask_spread(quote) is None

    def test_missing_ask_one_sided_returns_none(self):
        quote = make_quote("100.00", "0", bid_size=100, ask_size=0)
        assert calculate_mid_price(quote) is None
        assert calculate_bid_ask_spread(quote) is None

    def test_locked_quote_returns_none(self):
        quote = make_quote("100.00", "100.00")
        assert quote.is_locked()
        assert calculate_mid_price(quote) is None
        assert calculate_bid_ask_spread(quote) is None

    def test_crossed_quote_returns_none(self):
        quote = make_quote("101.00", "100.00")
        assert quote.is_crossed()
        assert calculate_mid_price(quote) is None
        assert calculate_bid_ask_spread(quote) is None


class TestIntensityAndCounts:
    def test_counts_and_intensity(self):
        agg = WindowAggregate(
            trade_count=120,
            volume=6000,
            quote_count=300,
        )
        assert calculate_volume(agg) == 6000
        assert calculate_trade_count(agg) == 120
        assert calculate_quote_count(agg) == 300
        # 60 second window
        assert calculate_trade_intensity(agg, 60.0) == 2.0
        assert calculate_volume_intensity(agg, 60.0) == 100.0

    def test_non_positive_window_duration_returns_none(self):
        agg = WindowAggregate(trade_count=10, volume=100)
        assert calculate_trade_intensity(agg, 0) is None
        assert calculate_trade_intensity(agg, -10.0) is None
        assert calculate_volume_intensity(agg, 0) is None


class TestRollingVolatility:
    def test_empty_or_too_few_prices_returns_none(self):
        assert calculate_rolling_volatility(None) is None
        assert calculate_rolling_volatility([]) is None
        assert calculate_rolling_volatility([Decimal("100.0")]) is None
        assert (
            calculate_rolling_volatility([Decimal("100.0"), Decimal("102.0")]) is None
        )

    def test_constant_prices_zero_volatility(self):
        prices = [
            Decimal("100.0"),
            Decimal("100.0"),
            Decimal("100.0"),
            Decimal("100.0"),
        ]
        vol = calculate_rolling_volatility(prices)
        assert vol is not None
        assert vol == pytest.approx(0.0)

    def test_positive_volatility_calculation(self):
        prices = [
            Decimal("100.0"),
            Decimal("105.0"),
            Decimal("102.0"),
            Decimal("108.0"),
        ]
        vol = calculate_rolling_volatility(prices)
        assert vol is not None
        assert vol > 0.0

    def test_non_positive_prices_returns_none(self):
        assert (
            calculate_rolling_volatility(
                [Decimal("100.0"), Decimal("0"), Decimal("102.0")]
            )
            is None
        )
