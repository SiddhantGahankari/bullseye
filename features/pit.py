"""Point-in-time feature retrieval (MOD-PIT).

For each request (symbol, as_of) the answer is the newest record that someone
could actually have read at as_of:

- available_at <= as_of: the value had reached the online store. Filtering on
  available_at rather than feature_timestamp is what stops training data from
  seeing values before they existed (look-ahead leakage).
- feature_timestamp <= as_of: the value does not describe the future, which can
  otherwise happen when exchange and local clocks disagree.

Among those, the newest feature_timestamp wins; a tie goes to the later
available_at, so a recomputed value replaces the one it corrects.

Two implementations share these rules: point_in_time_lookup runs in memory and
is the reference for tests, and build_pit_query produces the BigQuery SQL used
against the historical feature table.
"""

import re
from collections import defaultdict
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

from features.registry.records import (
    FEATURE_GROUP_MARKET_MICROSTRUCTURE,
    FEATURE_METADATA_FIELDS,
    FEATURE_VERSION,
    FeatureRecord,
)

_IDENTIFIER = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
# project.dataset.table; BigQuery project ids may also contain hyphens.
_TABLE = re.compile(r"[A-Za-z0-9-]+\.[A-Za-z_][A-Za-z0-9_]*\.[A-Za-z_][A-Za-z0-9_]*")


@dataclass(frozen=True, slots=True)
class PitRequest:
    """Ask for a symbol's features as they could be read at as_of.

    Attributes:
        symbol: Ticker, compared upper-case.
        as_of: The moment to look from, in UTC.
    """

    symbol: str
    as_of: datetime

    def __post_init__(self) -> None:
        if not isinstance(self.symbol, str) or not self.symbol:
            raise ValueError("symbol must be a non-empty string")
        if not isinstance(self.as_of, datetime) or self.as_of.utcoffset() != (
            UTC.utcoffset(None)
        ):
            raise ValueError("as_of must be a timezone-aware UTC datetime")


@dataclass(frozen=True, slots=True)
class PitResult:
    """The answer to one PitRequest; record is None when nothing qualified."""

    request: PitRequest
    record: FeatureRecord | None

    def has_features(self) -> bool:
        """Check whether a record qualified for the request."""
        return self.record is not None


def _check_staleness(max_staleness: timedelta | None) -> None:
    if max_staleness is not None and max_staleness < timedelta(0):
        raise ValueError("max_staleness must not be negative")


def _is_visible(
    record: FeatureRecord, as_of: datetime, max_staleness: timedelta | None
) -> bool:
    if record.available_at > as_of or record.feature_timestamp > as_of:
        return False
    return max_staleness is None or as_of - record.feature_timestamp <= max_staleness


def point_in_time_lookup(
    records: Iterable[FeatureRecord],
    requests: Sequence[PitRequest],
    *,
    feature_group: str = FEATURE_GROUP_MARKET_MICROSTRUCTURE,
    feature_version: int = FEATURE_VERSION,
    max_staleness: timedelta | None = None,
) -> list[PitResult]:
    """Answer each request from in-memory records, in request order.

    Args:
        records: Candidate records, in any order. Records of other groups or
            versions are ignored.
        requests: What to look up. Duplicates are answered independently.
        feature_group: Group to read.
        feature_version: Version to read; versions are never mixed.
        max_staleness: If given, a record whose feature_timestamp is more than
            this before as_of counts as missing.

    Raises:
        ValueError: If max_staleness is negative.
    """
    _check_staleness(max_staleness)
    by_symbol: dict[str, list[FeatureRecord]] = defaultdict(list)
    for record in records:
        if (
            record.feature_group == feature_group
            and record.feature_version == feature_version
        ):
            by_symbol[record.symbol].append(record)
    for candidates in by_symbol.values():
        candidates.sort(
            key=lambda r: (r.feature_timestamp, r.available_at), reverse=True
        )

    results = []
    for request in requests:
        candidates = by_symbol.get(request.symbol.upper(), [])
        match = next(
            (r for r in candidates if _is_visible(r, request.as_of, max_staleness)),
            None,
        )
        results.append(PitResult(request=request, record=match))
    return results


@dataclass(frozen=True, slots=True)
class PitQuery:
    """BigQuery SQL plus its named parameters, in plain Python values.

    Attributes:
        sql: Standard SQL using @requests, @feature_group, @feature_version and,
            when staleness is bounded, @max_staleness_us.
        parameters: Parameter name to value. "requests" is a list of
            {"symbol": str, "as_of": datetime} for an
            ARRAY<STRUCT<symbol STRING, as_of TIMESTAMP>> parameter.
    """

    sql: str
    parameters: dict[str, Any]


def _check_identifier(kind: str, name: str) -> None:
    if not _IDENTIFIER.fullmatch(name):
        raise ValueError(f"Invalid {kind} {name!r}")


def build_pit_query(
    *,
    table: str,
    requests: Sequence[PitRequest],
    feature_names: Sequence[str],
    feature_group: str = FEATURE_GROUP_MARKET_MICROSTRUCTURE,
    feature_version: int = FEATURE_VERSION,
    max_staleness: timedelta | None = None,
) -> PitQuery:
    """Build the BigQuery point-in-time join for a historical feature table.

    The table needs the FeatureRecord metadata columns plus one column per
    feature, as features.registry.to_row lays them out. Results come back one row
    per request, ordered by request_index (its position in requests), with NULL
    features where nothing qualified.

    Table and column names cannot be query parameters, so they are checked
    against a strict pattern before they are written into the SQL.

    Raises:
        ValueError: If the table or a feature name is not a plain identifier, a
            feature name clashes with metadata, or there are no requests or
            feature names, or max_staleness is negative.
    """
    _check_staleness(max_staleness)
    if not _TABLE.fullmatch(table):
        raise ValueError(f"Invalid table {table!r}; expected project.dataset.table")
    if not requests:
        raise ValueError("At least one request is required")
    if not feature_names:
        raise ValueError("At least one feature name is required")
    for name in feature_names:
        _check_identifier("feature name", name)
        if name in FEATURE_METADATA_FIELDS:
            raise ValueError(f"Feature name {name!r} clashes with metadata")

    staleness_filter = ""
    parameters: dict[str, Any] = {
        "requests": [
            {"symbol": request.symbol.upper(), "as_of": request.as_of}
            for request in requests
        ],
        "feature_group": feature_group,
        "feature_version": feature_version,
    }
    if max_staleness is not None:
        staleness_filter = (
            "\n    AND f.feature_timestamp >= "
            "TIMESTAMP_SUB(spine.as_of, INTERVAL @max_staleness_us MICROSECOND)"
        )
        parameters["max_staleness_us"] = max_staleness // timedelta(microseconds=1)

    feature_columns = ",\n  ".join(f"f.`{name}`" for name in feature_names)
    sql = f"""WITH spine AS (
  SELECT request.symbol, request.as_of, request_index
  FROM UNNEST(@requests) AS request WITH OFFSET AS request_index
)
SELECT
  spine.request_index,
  spine.symbol,
  spine.as_of,
  f.feature_group,
  f.feature_version,
  f.feature_timestamp,
  f.computed_at,
  f.available_at,
  {feature_columns}
FROM spine
LEFT JOIN `{table}` AS f
  ON f.symbol = spine.symbol
    AND f.feature_group = @feature_group
    AND f.feature_version = @feature_version
    AND f.available_at <= spine.as_of
    AND f.feature_timestamp <= spine.as_of{staleness_filter}
-- BigQuery has required a WHERE, GROUP BY or HAVING alongside QUALIFY.
WHERE TRUE
QUALIFY ROW_NUMBER() OVER (
  PARTITION BY spine.request_index
  ORDER BY f.feature_timestamp DESC, f.available_at DESC
) = 1
ORDER BY spine.request_index"""
    return PitQuery(sql=sql, parameters=parameters)
