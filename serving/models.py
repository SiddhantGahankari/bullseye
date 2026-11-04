"""Data models and response formatting for the Feature Serving API.

Implemented using standard library dataclasses so it has no mandatory third-party
runtime dependency, with clean JSON serialization and validation.
"""

from collections.abc import Mapping
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

from features.registry.records import FeatureRecord, FeatureValue


@dataclass(frozen=True, slots=True)
class HealthResponse:
    """Liveness probe response."""

    status: str = "ok"
    service: str = "bullseye-serving-api"

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True, slots=True)
class ReadinessResponse:
    """Readiness probe response checking downstream storage dependencies."""

    status: str
    bigtable_connected: bool
    details: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True, slots=True)
class BatchFeatureRequest:
    """Request payload for multi-symbol feature lookups."""

    symbols: list[str]
    feature_group: str = "market_microstructure"
    feature_version: int = 1
    max_staleness_seconds: float | None = None

    def __post_init__(self) -> None:
        if not self.symbols:
            raise ValueError("symbols must contain at least one symbol")
        if len(self.symbols) > 100:
            raise ValueError("symbols must contain at most 100 symbols")
        if self.feature_version < 1:
            raise ValueError("feature_version must be positive")
        if self.max_staleness_seconds is not None and self.max_staleness_seconds <= 0:
            raise ValueError("max_staleness_seconds must be positive")


@dataclass(frozen=True, slots=True)
class FeatureRecordResponse:
    """Response representing a single symbol's features and metadata."""

    symbol: str
    feature_group: str
    feature_version: int
    feature_timestamp: datetime
    computed_at: datetime
    available_at: datetime
    freshness_seconds: float
    is_stale: bool
    values: dict[str, Any]

    @classmethod
    def from_feature_record(
        cls,
        record: FeatureRecord,
        *,
        now: datetime | None = None,
        max_staleness_seconds: float | None = None,
    ) -> "FeatureRecordResponse":
        """Convert an internal FeatureRecord to response object."""
        current_time = now or datetime.now(UTC)
        freshness = max(0.0, (current_time - record.feature_timestamp).total_seconds())
        is_stale = (
            max_staleness_seconds is not None and freshness > max_staleness_seconds
        )

        serialized_values: dict[str, Any] = {}
        for k, v in record.values.items():
            if isinstance(v, Decimal):
                serialized_values[k] = float(v)
            else:
                serialized_values[k] = v

        return cls(
            symbol=record.symbol,
            feature_group=record.feature_group,
            feature_version=record.feature_version,
            feature_timestamp=record.feature_timestamp,
            computed_at=record.computed_at,
            available_at=record.available_at,
            freshness_seconds=round(freshness, 3),
            is_stale=is_stale,
            values=serialized_values,
        )

    def to_dict(self) -> dict[str, Any]:
        data = asdict(self)
        data["feature_timestamp"] = self.feature_timestamp.isoformat()
        data["computed_at"] = self.computed_at.isoformat()
        data["available_at"] = self.available_at.isoformat()
        return data


@dataclass(frozen=True, slots=True)
class BatchFeatureResponse:
    """Response containing batch feature results."""

    results: dict[str, FeatureRecordResponse | None]
    found_count: int
    missing_count: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "results": {
                k: v.to_dict() if v is not None else None
                for k, v in self.results.items()
            },
            "found_count": self.found_count,
            "missing_count": self.missing_count,
        }
