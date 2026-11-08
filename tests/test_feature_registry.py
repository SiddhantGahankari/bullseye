"""Tests for WindowResult to FeatureRecord transformation and registry."""

from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest

from features.calculations.transform import compute_window_features
from features.calculations.windows import WindowAggregate, WindowResult
from features.registry.catalog import (
    MARKET_MICROSTRUCTURE_V1,
    FeatureDefinition,
    FeatureGroupDefinition,
    FeatureRegistry,
)
from features.registry.records import (
    FEATURE_GROUP_MARKET_MICROSTRUCTURE,
    FEATURE_VERSION,
)
from ingestion.models.events import QuoteEvent, TradeEvent

START = datetime(2026, 8, 31, 14, 30, tzinfo=UTC)
END = datetime(2026, 8, 31, 14, 31, tzinfo=UTC)
COMPUTED_AT = END + timedelta(milliseconds=150)


def sample_window_result() -> WindowResult:
    trade1 = TradeEvent(
        "AAPL", Decimal("150.00"), 100, START + timedelta(seconds=10), "alpaca"
    )
    trade2 = TradeEvent(
        "AAPL", Decimal("152.00"), 200, START + timedelta(seconds=40), "alpaca"
    )
    quote = QuoteEvent(
        "AAPL",
        Decimal("151.80"),
        Decimal("152.20"),
        100,
        200,
        START + timedelta(seconds=55),
        "alpaca",
    )
    agg = WindowAggregate(
        trade_count=2,
        volume=300,
        notional=Decimal("150.00") * 100 + Decimal("152.00") * 200,
        high_price=Decimal("152.00"),
        low_price=Decimal("150.00"),
        first_trade=trade1,
        last_trade=trade2,
        quote_count=1,
        last_quote=quote,
    )
    return WindowResult(
        symbol="AAPL",
        window_name="tumbling_1m",
        window_start=START,
        window_end=END,
        aggregate=agg,
    )


class TestTransform:
    def test_window_result_to_feature_record(self):
        result = sample_window_result()
        record = compute_window_features(result, clock=lambda: COMPUTED_AT)

        assert record.symbol == "AAPL"
        assert record.feature_group == FEATURE_GROUP_MARKET_MICROSTRUCTURE
        assert record.feature_version == FEATURE_VERSION
        assert record.feature_timestamp == END
        assert record.computed_at == COMPUTED_AT
        # available_at MUST NOT be falsely populated before online store confirms
        assert record.available_at == COMPUTED_AT

        # Verify computed values
        assert record.values["volume"] == 300
        assert record.values["trade_count"] == 2
        assert record.values["quote_count"] == 1
        assert record.values["open_price"] == Decimal("150.00")
        assert record.values["close_price"] == Decimal("152.00")
        assert record.values["high_price"] == Decimal("152.00")
        assert record.values["low_price"] == Decimal("150.00")
        assert record.values["vwap"] == (
            Decimal("15000.00") + Decimal("30400.00")
        ) / Decimal(300)
        assert record.values["mid_price"] == Decimal("152.00")
        assert record.values["spread"] == Decimal("0.40")
        assert record.values["trade_intensity"] == 2 / 60.0
        assert record.values["volume_intensity"] == 300 / 60.0

    def test_empty_window_result_to_feature_record(self):
        result = WindowResult(
            symbol="msft",
            window_name="tumbling_1m",
            window_start=START,
            window_end=END,
            aggregate=WindowAggregate(),
        )
        record = compute_window_features(result, clock=lambda: COMPUTED_AT)

        assert record.symbol == "MSFT"  # Uppercased
        assert record.values["volume"] == 0
        assert record.values["trade_count"] == 0
        assert record.values["quote_count"] == 0
        assert record.values["vwap"] is None
        assert record.values["open_price"] is None
        assert record.values["mid_price"] is None
        assert record.values["spread"] is None


class TestRegistry:
    def test_feature_definition_validation(self):
        feat = FeatureDefinition("test_feat", "decimal", "A test feature")
        assert feat.name == "test_feat"
        assert feat.data_type == "decimal"

        with pytest.raises(ValueError, match="data_type"):
            FeatureDefinition("invalid", "unsupported_type", "desc")  # type: ignore

        with pytest.raises(ValueError, match="name"):
            FeatureDefinition("", "int", "desc")

    def test_group_definition_validation(self):
        group = FeatureGroupDefinition(
            name="custom_group",
            version=1,
            description="desc",
            features={"f1": FeatureDefinition("f1", "int", "f1 desc")},
        )
        assert group.name == "custom_group"
        assert group.version == 1
        assert group.feature_names() == ["f1"]

        with pytest.raises(ValueError, match="version"):
            FeatureGroupDefinition("custom_group", 0, "desc", {})

    def test_registry_registration_and_lookup(self):
        reg = FeatureRegistry()
        reg.register(MARKET_MICROSTRUCTURE_V1)

        assert ("market_microstructure", 1) in reg
        retrieved = reg.get("market_microstructure", 1)
        assert retrieved == MARKET_MICROSTRUCTURE_V1

        # Prevent duplicate registration
        with pytest.raises(ValueError, match="already registered"):
            reg.register(MARKET_MICROSTRUCTURE_V1)

        # Non-existent
        assert reg.get("market_microstructure", 2) is None
        assert reg.get_latest("non_existent") is None

        # Version progression
        v2 = FeatureGroupDefinition(
            name="market_microstructure",
            version=2,
            description="Version 2",
            features={},
        )
        reg.register(v2)
        assert reg.get_latest("market_microstructure") == v2
        assert len(reg.list_groups()) == 2
