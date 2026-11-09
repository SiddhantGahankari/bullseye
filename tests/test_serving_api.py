"""Tests for the serving endpoints with a mocked OnlineFeatureStore and TestClient."""

from datetime import UTC, datetime, timedelta
from decimal import Decimal
from unittest.mock import MagicMock

import pytest

from features.registry.records import build_feature_record
from storage.bigtable_store import OnlineFeatureStore

NOW = datetime(2026, 8, 31, 14, 30, 10, tzinfo=UTC)
WINDOW_END = datetime(2026, 8, 31, 14, 30, 0, tzinfo=UTC)


def make_record(symbol: str = "AAPL"):
    values = {
        "vwap": Decimal("150.25"),
        "volume": 5000,
        "mid_price": Decimal("150.20"),
        "spread": Decimal("0.10"),
    }
    return build_feature_record(
        symbol=symbol,
        values=values,
        feature_timestamp=WINDOW_END,
        computed_at=WINDOW_END + timedelta(milliseconds=100),
    )


@pytest.fixture
def mock_store() -> MagicMock:
    return MagicMock(spec=OnlineFeatureStore)


def test_api_health_endpoint(mock_store):
    try:
        from fastapi.testclient import TestClient
    except ImportError:
        pytest.skip("fastapi or starlette not installed")

    from serving.app import create_app

    app = create_app(store=mock_store, clock=lambda: NOW)
    client = TestClient(app)

    response = client.get("/health")
    assert response.status_code == 200
    assert response.json() == {"status": "ok", "service": "bullseye-serving-api"}


def test_api_readiness_endpoint_success(mock_store):
    try:
        from fastapi.testclient import TestClient
    except ImportError:
        pytest.skip("fastapi or starlette not installed")

    from serving.app import create_app

    mock_store.read_latest.return_value = None

    app = create_app(store=mock_store, clock=lambda: NOW)
    client = TestClient(app)

    response = client.get("/ready")
    assert response.status_code == 200
    data = response.json()
    assert data["status"] == "ready"
    assert data["bigtable_connected"] is True


def test_api_readiness_endpoint_failure_when_bigtable_unreachable(mock_store):
    try:
        from fastapi.testclient import TestClient
    except ImportError:
        pytest.skip("fastapi or starlette not installed")

    from serving.app import create_app

    mock_store.read_latest.side_effect = ConnectionError(
        "Could not reach Bigtable endpoint"
    )

    app = create_app(store=mock_store, clock=lambda: NOW)
    client = TestClient(app)

    response = client.get("/ready")
    assert response.status_code == 503
    data = response.json()
    assert data["status"] == "not_ready"
    assert data["bigtable_connected"] is False
    assert "Could not reach Bigtable endpoint" in data["details"]


def test_api_get_features_success(mock_store):
    try:
        from fastapi.testclient import TestClient
    except ImportError:
        pytest.skip("fastapi or starlette not installed")

    from serving.app import create_app

    rec = make_record("AAPL")
    mock_store.read_latest.return_value = rec

    app = create_app(store=mock_store, clock=lambda: NOW)
    client = TestClient(app)

    response = client.get("/features/AAPL?max_staleness=30.0")
    assert response.status_code == 200
    data = response.json()

    assert data["symbol"] == "AAPL"
    assert data["feature_group"] == "market_microstructure"
    assert data["feature_version"] == 1
    assert data["freshness_seconds"] == 10.0
    assert not data["is_stale"]
    assert data["values"]["vwap"] == 150.25
    assert data["values"]["volume"] == 5000


def test_api_get_features_stale_flagging(mock_store):
    try:
        from fastapi.testclient import TestClient
    except ImportError:
        pytest.skip("fastapi or starlette not installed")

    from serving.app import create_app

    rec = make_record("AAPL")
    mock_store.read_latest.return_value = rec

    app = create_app(store=mock_store, clock=lambda: NOW)
    client = TestClient(app)

    # Max staleness 5s, actual freshness is 10s -> is_stale=True
    response = client.get("/features/AAPL?max_staleness=5.0")
    assert response.status_code == 200
    assert response.json()["is_stale"] is True


def test_api_get_features_missing_returns_404(mock_store):
    try:
        from fastapi.testclient import TestClient
    except ImportError:
        pytest.skip("fastapi or starlette not installed")

    from serving.app import create_app

    mock_store.read_latest.return_value = None

    app = create_app(store=mock_store, clock=lambda: NOW)
    client = TestClient(app)

    response = client.get("/features/NOSUCH")  # within the 10-char limit
    assert response.status_code == 404
    assert "No features found" in response.json()["detail"]


def test_api_get_features_bigtable_error_returns_503(mock_store):
    try:
        from fastapi.testclient import TestClient
    except ImportError:
        pytest.skip("fastapi or starlette not installed")

    from serving.app import create_app

    mock_store.read_latest.side_effect = RuntimeError("Bigtable network timeout")

    app = create_app(store=mock_store, clock=lambda: NOW)
    client = TestClient(app)

    response = client.get("/features/AAPL")
    assert response.status_code == 503
    assert "Bigtable service error" in response.json()["detail"]


def test_api_get_features_batch(mock_store):
    try:
        from fastapi.testclient import TestClient
    except ImportError:
        pytest.skip("fastapi or starlette not installed")

    from serving.app import create_app

    rec_aapl = make_record("AAPL")
    mock_store.read_latest_many.return_value = {"AAPL": rec_aapl, "MSFT": None}

    app = create_app(store=mock_store, clock=lambda: NOW)
    client = TestClient(app)

    payload = {"symbols": ["AAPL", "MSFT"], "max_staleness_seconds": 60.0}
    response = client.post("/features/batch", json=payload)
    assert response.status_code == 200
    data = response.json()

    assert data["found_count"] == 1
    assert data["missing_count"] == 1
    assert data["results"]["AAPL"]["symbol"] == "AAPL"
    assert data["results"]["MSFT"] is None


def test_api_get_features_batch_uses_one_read(mock_store):
    try:
        from fastapi.testclient import TestClient
    except ImportError:
        pytest.skip("fastapi or starlette not installed")

    from serving.app import create_app

    mock_store.read_latest_many.return_value = {"AAPL": None, "MSFT": None}
    client = TestClient(create_app(store=mock_store, clock=lambda: NOW))

    client.post("/features/batch", json={"symbols": ["AAPL", "MSFT"]})
    mock_store.read_latest_many.assert_called_once()
    mock_store.read_latest.assert_not_called()


def test_api_get_features_batch_falls_back_per_symbol(mock_store):
    try:
        from fastapi.testclient import TestClient
    except ImportError:
        pytest.skip("fastapi or starlette not installed")

    from serving.app import create_app

    rec_aapl = make_record("AAPL")
    mock_store.read_latest_many.side_effect = ValueError("unreadable row")

    def read_latest(symbol, **kw):
        if symbol == "MSFT":
            raise ValueError("unreadable row")
        return rec_aapl

    mock_store.read_latest.side_effect = read_latest
    client = TestClient(create_app(store=mock_store, clock=lambda: NOW))

    data = client.post("/features/batch", json={"symbols": ["AAPL", "MSFT"]}).json()
    assert data["results"]["AAPL"]["symbol"] == "AAPL"
    assert data["results"]["MSFT"] is None
    assert data["missing_count"] == 1
