"""Unit tests for Serving API models, serialization, and logic."""

from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest

from features.registry.records import build_feature_record
from serving.models import (
    BatchFeatureRequest,
    BatchFeatureResponse,
    FeatureRecordResponse,
    HealthResponse,
    ReadinessResponse,
)

NOW = datetime(2026, 8, 31, 14, 30, 10, tzinfo=UTC)
WINDOW_END = datetime(2026, 8, 31, 14, 30, 0, tzinfo=UTC)


def make_test_record(symbol: str = "AAPL", is_empty: bool = False):
    if is_empty:
        values = {"vwap": None, "volume": 0}
    else:
        values = {
            "vwap": Decimal("150.25"),
            "volume": 1000,
            "mid_price": Decimal("150.20"),
            "spread": Decimal("0.10"),
        }
    return build_feature_record(
        symbol=symbol,
        values=values,
        feature_timestamp=WINDOW_END,
        computed_at=WINDOW_END + timedelta(milliseconds=500),
    )


class TestServingModels:
    def test_health_response(self):
        resp = HealthResponse()
        assert resp.status == "ok"
        assert resp.service == "bullseye-serving-api"

    def test_readiness_response(self):
        resp = ReadinessResponse(status="ready", bigtable_connected=True)
        assert resp.status == "ready"
        assert resp.bigtable_connected is True

    def test_feature_record_response_serialization(self):
        rec = make_test_record("AAPL")
        resp = FeatureRecordResponse.from_feature_record(rec, now=NOW)

        assert resp.symbol == "AAPL"
        assert resp.feature_group == "market_microstructure"
        assert resp.feature_version == 1
        assert resp.feature_timestamp == WINDOW_END
        assert resp.freshness_seconds == 10.0
        assert not resp.is_stale

        # Decimal converted to float
        assert resp.values["vwap"] == 150.25
        assert resp.values["volume"] == 1000
        assert resp.values["mid_price"] == 150.20
        assert resp.values["spread"] == 0.10

    def test_staleness_flagging(self):
        rec = make_test_record("AAPL")
        # Freshness is 10s, max_staleness is 5s -> should be stale
        resp = FeatureRecordResponse.from_feature_record(
            rec, now=NOW, max_staleness_seconds=5.0
        )
        assert resp.is_stale is True

        # Freshness is 10s, max_staleness is 20s -> should NOT be stale
        resp_fresh = FeatureRecordResponse.from_feature_record(
            rec, now=NOW, max_staleness_seconds=20.0
        )
        assert resp_fresh.is_stale is False

    def test_batch_request_validation(self):
        req = BatchFeatureRequest(symbols=["AAPL", "msft"])
        assert req.symbols == ["AAPL", "msft"]
        assert req.feature_group == "market_microstructure"
        assert req.feature_version == 1

        with pytest.raises(ValueError):
            BatchFeatureRequest(symbols=[])  # Empty list rejected

    def test_batch_response(self):
        rec_aapl = make_test_record("AAPL")
        resp_aapl = FeatureRecordResponse.from_feature_record(rec_aapl, now=NOW)

        batch_resp = BatchFeatureResponse(
            results={"AAPL": resp_aapl, "GOOG": None},
            found_count=1,
            missing_count=1,
        )
        assert batch_resp.found_count == 1
        assert batch_resp.missing_count == 1
        assert batch_resp.results["AAPL"] is not None
        assert batch_resp.results["GOOG"] is None
