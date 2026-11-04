"""HTTP client for consuming the Bullseye Feature Serving API."""

import logging
from dataclasses import dataclass
from typing import Any

import requests

logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class ServingClientConfig:
    """Configuration for connecting to the Serving API."""

    base_url: str = "http://localhost:8000"
    timeout_seconds: float = 3.0


class ServingApiClient:
    """Client for querying the Bullseye Feature Serving API."""

    def __init__(self, config: ServingClientConfig | None = None) -> None:
        self.config = config or ServingClientConfig()
        self.base_url = self.config.base_url.rstrip("/")
        self.session = requests.Session()

    def check_health(self) -> dict[str, Any]:
        """Check API liveness."""
        url = f"{self.base_url}/health"
        resp = self.session.get(url, timeout=self.config.timeout_seconds)
        resp.raise_for_status()
        return resp.json()

    def check_ready(self) -> dict[str, Any]:
        """Check API readiness and Bigtable storage status."""
        url = f"{self.base_url}/ready"
        resp = self.session.get(url, timeout=self.config.timeout_seconds)
        resp.raise_for_status()
        return resp.json()

    def get_features(
        self,
        symbol: str,
        feature_group: str = "market_microstructure",
        feature_version: int = 1,
        max_staleness: float | None = None,
    ) -> dict[str, Any] | None:
        """Fetch latest features for a single symbol.

        Returns:
            Feature dictionary if found, or None if 404 (missing).
        Raises:
            requests.RequestException on connection or 5xx server errors.
        """
        clean_symbol = symbol.strip().upper()
        url = f"{self.base_url}/features/{clean_symbol}"
        params: dict[str, Any] = {
            "feature_group": feature_group,
            "feature_version": feature_version,
        }
        if max_staleness is not None:
            params["max_staleness"] = max_staleness

        resp = self.session.get(url, params=params, timeout=self.config.timeout_seconds)
        if resp.status_code == 404:
            return None
        resp.raise_for_status()
        return resp.json()

    def get_features_batch(
        self,
        symbols: list[str],
        feature_group: str = "market_microstructure",
        feature_version: int = 1,
        max_staleness_seconds: float | None = None,
    ) -> dict[str, Any]:
        """Fetch latest features for multiple symbols in a single request.

        Returns:
            Dict containing 'results', 'found_count', and 'missing_count'.
        """
        url = f"{self.base_url}/features/batch"
        payload = {
            "symbols": symbols,
            "feature_group": feature_group,
            "feature_version": feature_version,
            "max_staleness_seconds": max_staleness_seconds,
        }
        resp = self.session.post(url, json=payload, timeout=self.config.timeout_seconds)
        resp.raise_for_status()
        return resp.json()
