"""Versioned feature records: computed values plus the metadata to serve them safely.

Every feature value Bullseye stores or serves is wrapped in a FeatureRecord. The
three timestamps answer different questions:

- feature_timestamp: what moment of the market the values describe (the window
  end, in exchange time).
- computed_at: when Bullseye computed them (wall clock).
- available_at: when they could first be read from the online store (wall
  clock). Point-in-time retrieval filters on this, so a training row never sees
  a value that was not yet readable at that moment.
"""

import math
from collections.abc import Mapping
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from decimal import Decimal
from types import MappingProxyType

FEATURE_GROUP_MARKET_MICROSTRUCTURE = "market_microstructure"
FEATURE_VERSION = 1

# Column names a feature may not use, because rows put values beside them.
FEATURE_METADATA_FIELDS = (
    "symbol",
    "feature_group",
    "feature_version",
    "feature_timestamp",
    "computed_at",
    "available_at",
)

FeatureValue = int | float | Decimal | None


def _check_utc(name: str, value: object) -> None:
    if not isinstance(value, datetime):
        raise TypeError(f"{name} must be a datetime")
    if value.tzinfo is None or value.utcoffset() != UTC.utcoffset(None):
        raise ValueError(f"{name} must be timezone-aware UTC")


def _check_value(name: str, value: object) -> None:
    if value is None:
        return
    if isinstance(value, bool) or not isinstance(value, int | float | Decimal):
        raise TypeError(f"Feature {name!r} must be a number or None")
    if isinstance(value, float) and not math.isfinite(value):
        raise ValueError(f"Feature {name!r} must be finite, got {value}")


@dataclass(frozen=True, slots=True)
class FeatureRecord:
    """One symbol's feature values for one moment, with versioning metadata.

    Attributes:
        symbol: Upper-case ticker the values describe.
        feature_group: Name of the group the features belong to.
        feature_version: Version of the group's definitions; bump it whenever a
            calculation changes, so old and new values are never mixed.
        feature_timestamp: The market moment the values describe (window end).
        computed_at: When the values were computed.
        available_at: When the values became readable for serving.
        values: Feature name to value. None means undefined, such as a spread for
            a one-sided quote.
    """

    symbol: str
    feature_group: str
    feature_version: int
    feature_timestamp: datetime
    computed_at: datetime
    available_at: datetime
    values: Mapping[str, FeatureValue]

    def __post_init__(self) -> None:
        if not isinstance(self.symbol, str) or not self.symbol:
            raise ValueError("symbol must be a non-empty string")
        if self.symbol != self.symbol.upper():
            raise ValueError("symbol must be upper-case")
        if not isinstance(self.feature_group, str) or not self.feature_group:
            raise ValueError("feature_group must be a non-empty string")
        if (
            not isinstance(self.feature_version, int)
            or isinstance(self.feature_version, bool)
            or self.feature_version < 1
        ):
            raise ValueError("feature_version must be a positive integer")

        for name in ("feature_timestamp", "computed_at", "available_at"):
            _check_utc(name, getattr(self, name))
        if self.available_at < self.computed_at:
            raise ValueError("available_at must not be before computed_at")

        if not self.values:
            raise ValueError("values must contain at least one feature")
        for name, value in self.values.items():
            if not isinstance(name, str) or not name:
                raise ValueError("feature names must be non-empty strings")
            if name in FEATURE_METADATA_FIELDS:
                raise ValueError(f"Feature name {name!r} clashes with metadata")
            _check_value(name, value)
        # A read-only copy, so a caller's dict cannot change a frozen record.
        object.__setattr__(self, "values", MappingProxyType(dict(self.values)))

    def __reduce__(self):
        """Pickle via the constructor, because MappingProxyType cannot be pickled
        and Flink pickles every record it passes between operators."""
        return (
            FeatureRecord,
            (
                self.symbol,
                self.feature_group,
                self.feature_version,
                self.feature_timestamp,
                self.computed_at,
                self.available_at,
                dict(self.values),
            ),
        )

    def is_clock_skewed(self) -> bool:
        """Check whether the values were computed before the moment they describe.

        feature_timestamp is exchange time and computed_at is our clock, so this
        only happens when the clocks disagree. It is reported, not rejected, so
        that skew cannot stop the pipeline.
        """
        return self.computed_at < self.feature_timestamp

    def is_available_at(self, as_of: datetime) -> bool:
        """Check whether the record could have been read at as_of."""
        return self.available_at <= as_of


def build_feature_record(
    *,
    symbol: str,
    values: Mapping[str, FeatureValue],
    feature_timestamp: datetime,
    computed_at: datetime,
    feature_group: str = FEATURE_GROUP_MARKET_MICROSTRUCTURE,
    feature_version: int = FEATURE_VERSION,
) -> FeatureRecord:
    """Build a record for freshly computed values.

    available_at starts equal to computed_at. The stage that writes the online
    store moves it forward with with_available_at once the write is visible.
    The symbol is upper-cased to match Kafka and Flink keys.
    """
    return FeatureRecord(
        symbol=symbol.upper(),
        feature_group=feature_group,
        feature_version=feature_version,
        feature_timestamp=feature_timestamp,
        computed_at=computed_at,
        available_at=computed_at,
        values=values,
    )


def with_available_at(record: FeatureRecord, available_at: datetime) -> FeatureRecord:
    """Return a copy of the record that became readable at available_at."""
    return replace(record, available_at=available_at)


def to_row(record: FeatureRecord) -> dict[str, object]:
    """Flatten a record into one row: metadata columns, then one per feature."""
    row: dict[str, object] = {
        field: getattr(record, field) for field in FEATURE_METADATA_FIELDS
    }
    row.update(record.values)
    return row
