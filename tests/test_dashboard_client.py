"""Tests for the ServingApiClient consuming the Feature Serving API."""

from unittest.mock import MagicMock, patch

import pytest

from dashboard.client import ServingApiClient, ServingClientConfig


@pytest.fixture
def client() -> ServingApiClient:
    return ServingApiClient(ServingClientConfig(base_url="http://testserver:8000"))


def test_client_health_check(client):
    with patch.object(client.session, "get") as mock_get:
        mock_resp = MagicMock()
        mock_resp.status_code = 200
        mock_resp.json.return_value = {
            "status": "ok",
            "service": "bullseye-serving-api",
        }
        mock_get.return_value = mock_resp

        data = client.check_health()
        assert data["status"] == "ok"
        mock_get.assert_called_once_with("http://testserver:8000/health", timeout=3.0)


def test_client_ready_check(client):
    with patch.object(client.session, "get") as mock_get:
        mock_resp = MagicMock()
        mock_resp.status_code = 200
        mock_resp.json.return_value = {"status": "ready", "bigtable_connected": True}
        mock_get.return_value = mock_resp

        data = client.check_ready()
        assert data["bigtable_connected"] is True


def test_client_get_features_success(client):
    with patch.object(client.session, "get") as mock_get:
        mock_resp = MagicMock()
        mock_resp.status_code = 200
        mock_resp.json.return_value = {
            "symbol": "AAPL",
            "feature_group": "market_microstructure",
            "feature_version": 1,
            "values": {"vwap": 150.25, "volume": 500},
        }
        mock_get.return_value = mock_resp

        data = client.get_features("aapl", max_staleness=30.0)
        assert data is not None
        assert data["symbol"] == "AAPL"
        assert data["values"]["vwap"] == 150.25
        mock_get.assert_called_once_with(
            "http://testserver:8000/features/AAPL",
            params={
                "feature_group": "market_microstructure",
                "feature_version": 1,
                "max_staleness": 30.0,
            },
            timeout=3.0,
        )


def test_client_get_features_missing_returns_none(client):
    with patch.object(client.session, "get") as mock_get:
        mock_resp = MagicMock()
        mock_resp.status_code = 404
        mock_get.return_value = mock_resp

        data = client.get_features("UNKNOWN")
        assert data is None


def test_client_get_features_batch(client):
    with patch.object(client.session, "post") as mock_post:
        mock_resp = MagicMock()
        mock_resp.status_code = 200
        mock_resp.json.return_value = {
            "results": {
                "AAPL": {"symbol": "AAPL", "values": {"vwap": 150.0}},
                "MSFT": None,
            },
            "found_count": 1,
            "missing_count": 1,
        }
        mock_post.return_value = mock_resp

        data = client.get_features_batch(["AAPL", "MSFT"])
        assert data["found_count"] == 1
        assert data["missing_count"] == 1
        assert data["results"]["AAPL"]["values"]["vwap"] == 150.0
        assert data["results"]["MSFT"] is None
