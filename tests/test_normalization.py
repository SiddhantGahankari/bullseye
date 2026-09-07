"""Unit tests for event normalization with Alpaca-style and Finnhub-style payloads."""

from datetime import UTC, datetime
from decimal import Decimal

import pytest

from ingestion.normalization import normalize_quote, normalize_trade
from ingestion.validation import EventValidator


class TestTradeNormalization:
    """Tests for normalize_trade across providers."""

    def test_alpaca_style_trade_normalization(self):
        # Alpaca WebSocket trade format: T="t", S="AAPL", p=175.25, s=100
        alpaca_payload = {
            "T": "t",
            "S": "AAPL",
            "p": 175.25,
            "s": 100,
            "t": "2026-08-31T14:30:00Z",
            "c": ["@"],
            "z": "C",
        }

        trade = normalize_trade(alpaca_payload, provider="alpaca")

        assert trade.symbol == "AAPL"
        assert trade.price == Decimal("175.25")
        assert trade.size == 100
        assert trade.event_time == datetime(2026, 8, 31, 14, 30, 0, tzinfo=UTC)
        assert trade.provider == "alpaca"

        # Validate with existing validation layer
        val_result = EventValidator.validate_trade(trade)
        assert val_result.is_valid is True

    def test_finnhub_style_trade_normalization(self):
        # Finnhub trade entry format: s="AAPL", p=175.25, v=100, t=epoch_ms
        finnhub_payload = {
            "s": "AAPL",
            "p": 175.25,
            "v": 100,
            "t": 1788186600000,
        }

        trade = normalize_trade(finnhub_payload, provider="finnhub")

        assert trade.symbol == "AAPL"
        assert trade.price == Decimal("175.25")
        assert trade.size == 100
        assert trade.event_time == datetime(2026, 8, 31, 14, 30, 0, tzinfo=UTC)
        assert trade.provider == "finnhub"

        val_result = EventValidator.validate_trade(trade)
        assert val_result.is_valid is True

    def test_both_providers_produce_identical_normalized_attributes(self):
        alpaca_payload = {
            "S": "TSLA",
            "p": 250.50,
            "s": 50,
            "t": "2026-08-31T15:00:00Z",
        }
        finnhub_payload = {
            "s": "TSLA",
            "p": "250.50",
            "v": 50,
            "t": 1788188400000,
        }

        trade_alpaca = normalize_trade(alpaca_payload, provider="alpaca")
        trade_finnhub = normalize_trade(finnhub_payload, provider="finnhub")

        assert trade_alpaca.symbol == trade_finnhub.symbol == "TSLA"
        assert trade_alpaca.price == trade_finnhub.price == Decimal("250.50")
        assert trade_alpaca.size == trade_finnhub.size == 50
        assert trade_alpaca.event_time == trade_finnhub.event_time

    def test_missing_trade_fields_raise_keyerror(self):
        with pytest.raises(KeyError, match="Missing symbol"):
            normalize_trade({"p": 100, "s": 10, "t": 1788188400000}, provider="alpaca")

        with pytest.raises(KeyError, match="Missing price"):
            normalize_trade(
                {"S": "AAPL", "s": 10, "t": 1788188400000}, provider="alpaca"
            )

        with pytest.raises(KeyError, match="Missing size/volume"):
            normalize_trade(
                {"S": "AAPL", "p": 100, "t": 1788188400000}, provider="alpaca"
            )

        with pytest.raises(KeyError, match="Missing timestamp"):
            normalize_trade({"S": "AAPL", "p": 100, "s": 10}, provider="alpaca")


class TestTimestampParsing:
    """Tests for provider timestamp formats."""

    def test_nanosecond_timestamp_is_truncated_to_microseconds(self):
        trade = normalize_trade(
            {"S": "AAPL", "p": 1, "s": 1, "t": "2026-08-31T14:30:00.123456789Z"},
            provider="alpaca",
        )
        assert trade.event_time == datetime(2026, 8, 31, 14, 30, 0, 123456, tzinfo=UTC)


class TestQuoteNormalization:
    """Tests for normalize_quote across providers."""

    def test_alpaca_style_quote_normalization(self):
        # Alpaca WebSocket quote format:
        # T="q", S="MSFT", bp=315.10, bs=200, ap=315.20, as=500
        alpaca_payload = {
            "T": "q",
            "S": "MSFT",
            "bp": 315.10,
            "bs": 200,
            "ap": 315.20,
            "as": 500,
            "t": "2026-08-31T14:30:00Z",
        }

        quote = normalize_quote(alpaca_payload, provider="alpaca")

        assert quote.symbol == "MSFT"
        assert quote.bid_price == Decimal("315.10")
        assert quote.ask_price == Decimal("315.20")
        assert quote.bid_size == 200
        assert quote.ask_size == 500
        assert quote.event_time == datetime(2026, 8, 31, 14, 30, 0, tzinfo=UTC)
        assert quote.provider == "alpaca"

        val_result = EventValidator.validate_quote(quote)
        assert val_result.is_valid is True

    def test_finnhub_style_quote_normalization(self):
        # Finnhub/generic quote format:
        # s="MSFT", b=315.10, a=315.20, bid_size=200, ask_size=500
        finnhub_payload = {
            "s": "MSFT",
            "b": 315.10,
            "a": 315.20,
            "bid_size": 200,
            "ask_size": 500,
            "t": 1788186600000,
        }

        quote = normalize_quote(finnhub_payload, provider="finnhub")

        assert quote.symbol == "MSFT"
        assert quote.bid_price == Decimal("315.10")
        assert quote.ask_price == Decimal("315.20")
        assert quote.bid_size == 200
        assert quote.ask_size == 500
        assert quote.event_time == datetime(2026, 8, 31, 14, 30, 0, tzinfo=UTC)
        assert quote.provider == "finnhub"

        val_result = EventValidator.validate_quote(quote)
        assert val_result.is_valid is True

    def test_both_quote_providers_produce_identical_normalized_attributes(self):
        alpaca_payload = {
            "S": "GOOG",
            "bp": "140.00",
            "ap": "140.05",
            "bs": 100,
            "as": 300,
            "t": "2026-08-31T16:00:00Z",
        }
        finnhub_payload = {
            "symbol": "GOOG",
            "bid_price": 140.00,
            "ask_price": 140.05,
            "bid_size": 100,
            "ask_size": 300,
            "t": 1788192000000,
        }

        quote_alpaca = normalize_quote(alpaca_payload, provider="alpaca")
        quote_finnhub = normalize_quote(finnhub_payload, provider="finnhub")

        assert quote_alpaca.symbol == quote_finnhub.symbol == "GOOG"
        assert quote_alpaca.bid_price == quote_finnhub.bid_price == Decimal("140.00")
        assert quote_alpaca.ask_price == quote_finnhub.ask_price == Decimal("140.05")
        assert quote_alpaca.bid_size == quote_finnhub.bid_size == 100
        assert quote_alpaca.ask_size == quote_finnhub.ask_size == 300
        assert quote_alpaca.event_time == quote_finnhub.event_time

    def test_missing_quote_fields_raise_keyerror(self):
        with pytest.raises(KeyError, match="Missing symbol"):
            normalize_quote(
                {"bp": 100, "ap": 101, "t": 1788192000000}, provider="alpaca"
            )

        with pytest.raises(KeyError, match="Missing bid price"):
            normalize_quote(
                {"S": "GOOG", "ap": 101, "t": 1788192000000}, provider="alpaca"
            )

        with pytest.raises(KeyError, match="Missing ask price"):
            normalize_quote(
                {"S": "GOOG", "bp": 100, "t": 1788192000000}, provider="alpaca"
            )

        with pytest.raises(KeyError, match="Missing timestamp"):
            normalize_quote({"S": "GOOG", "bp": 100, "ap": 101}, provider="alpaca")
