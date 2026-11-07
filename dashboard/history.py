"""Reads feature history from BigQuery for the dashboard's Live Monitor.

The dashboard queries BigQuery itself, with the viewer's own Google credentials
(Application Default Credentials), so the serving API stays Bigtable-only. Needs
``uv sync --group bigquery`` and BIGQUERY_PROJECT / BIGQUERY_DATASET.
"""

from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from typing import Any

from features.registry.records import (
    FEATURE_GROUP_MARKET_MICROSTRUCTURE,
    FEATURE_VERSION,
)
from storage.bigquery_tables import table_path

# Caps what one chart can pull, and so what one query can cost.
MAX_ROWS = 5000

_PARAMETER_TYPES = {
    "feature_group": "STRING",
    "feature_version": "INT64",
    "start": "TIMESTAMP",
    "end": "TIMESTAMP",
    "limit": "INT64",
}


@dataclass(frozen=True, slots=True)
class HistoryQuery:
    """BigQuery SQL plus its named parameters, in plain Python values."""

    sql: str
    parameters: dict[str, Any]


def build_history_query(
    *,
    project: str,
    dataset: str,
    symbols: list[str],
    start: datetime,
    end: datetime,
    feature_group: str = FEATURE_GROUP_MARKET_MICROSTRUCTURE,
    feature_version: int = FEATURE_VERSION,
    limit: int = MAX_ROWS,
) -> HistoryQuery:
    """Build the query for symbols' feature rows with start <= feature_timestamp < end.

    Each feature group has its own table, named after the group. A recomputed
    value is a new row with a later available_at, so only the newest row per
    (symbol, feature_timestamp) is kept. The newest `limit` rows are returned,
    newest first.

    Raises:
        ValueError: If there are no symbols, the range is empty, limit is not
            positive, or the project, dataset or group is not a plain identifier.
    """
    if not symbols:
        raise ValueError("At least one symbol is required")
    if start >= end:
        raise ValueError("start must be before end")
    if limit < 1:
        raise ValueError("limit must be positive")
    table = table_path(project=project, dataset=dataset, table=feature_group)
    sql = f"""SELECT *
FROM `{table}`
WHERE symbol IN UNNEST(@symbols)
  AND feature_group = @feature_group
  AND feature_version = @feature_version
  AND feature_timestamp >= @start
  AND feature_timestamp < @end
QUALIFY ROW_NUMBER() OVER (
  PARTITION BY symbol, feature_timestamp
  ORDER BY available_at DESC
) = 1
ORDER BY feature_timestamp DESC
LIMIT @limit"""
    return HistoryQuery(
        sql=sql,
        parameters={
            "symbols": sorted({s.strip().upper() for s in symbols if s.strip()}),
            "feature_group": feature_group,
            "feature_version": feature_version,
            "start": start,
            "end": end,
            "limit": limit,
        },
    )


def run_history_query(client: Any, query: HistoryQuery) -> list[dict[str, Any]]:
    """Run the query on a google.cloud.bigquery.Client and return plain rows.

    BIGNUMERIC features come back as Decimal; they become float so they chart.
    """
    from google.cloud import bigquery

    params: list[Any] = [
        bigquery.ArrayQueryParameter("symbols", "STRING", query.parameters["symbols"])
    ]
    params += [
        bigquery.ScalarQueryParameter(name, sql_type, query.parameters[name])
        for name, sql_type in _PARAMETER_TYPES.items()
    ]
    job = client.query(
        query.sql, job_config=bigquery.QueryJobConfig(query_parameters=params)
    )
    return [
        {k: float(v) if isinstance(v, Decimal) else v for k, v in row.items()}
        for row in job.result()
    ]
