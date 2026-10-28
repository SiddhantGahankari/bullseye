"""BigQuery tables for history, and the rows that go into them (MOD-HISTORY-BQ).

These are pure functions with no BigQuery import, so they are tested without one.
Both kinds of table are append-only. A recomputed feature is a new row with a later
available_at, which is what point-in-time retrieval relies on.

Table and column names cannot be query parameters, so they are checked against a
strict pattern before they are written into SQL.
"""

import re
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from typing import Any

from features.registry.records import FeatureRecord, to_row
from streaming.schema import load_raw_schema
from streaming.serialization import MarketEventEnvelope, to_avro_record

RAW_EVENTS_TABLE = "market_events"

_IDENTIFIER = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
_PROJECT = re.compile(r"[A-Za-z0-9-]+")

_PRIMITIVE_TYPES = {"int": "INT64", "long": "INT64", "string": "STRING"}
# NUMERIC holds 29 digits before the decimal point and 9 after.
_NUMERIC_MAX_SCALE = 9
_NUMERIC_MAX_INTEGER_DIGITS = 29

# Column types for the FeatureRecord metadata, in FEATURE_METADATA_FIELDS order.
_FEATURE_METADATA_COLUMNS = {
    "symbol": "STRING NOT NULL",
    "feature_group": "STRING NOT NULL",
    "feature_version": "INT64 NOT NULL",
    "feature_timestamp": "TIMESTAMP NOT NULL",
    "computed_at": "TIMESTAMP NOT NULL",
    "available_at": "TIMESTAMP NOT NULL",
}
# BIGNUMERIC rather than NUMERIC, because a division such as VWAP gives a Decimal
# with more decimal places than NUMERIC's nine.
FEATURE_COLUMN_TYPES = frozenset({"INT64", "FLOAT64", "BIGNUMERIC"})


@dataclass(frozen=True, slots=True)
class FeatureColumn:
    """One feature's column in a feature table. Features are always nullable.

    Attributes:
        name: Feature name, as used in FeatureRecord.values.
        sql_type: One of FEATURE_COLUMN_TYPES.
    """

    name: str
    sql_type: str

    def __post_init__(self) -> None:
        _check_identifier("feature column", self.name)
        if self.name in _FEATURE_METADATA_COLUMNS:
            raise ValueError(f"Feature column {self.name!r} clashes with metadata")
        if self.sql_type not in FEATURE_COLUMN_TYPES:
            raise ValueError(
                f"Feature column {self.name!r} has unsupported type {self.sql_type!r}"
            )


@dataclass(frozen=True, slots=True)
class HistoryRow:
    """A row ready for a streaming insert.

    Attributes:
        row_id: Same for every attempt to write this row, so that BigQuery can drop
            duplicates from a retry. It does so on a best-effort basis, for about a
            minute.
        values: Column name to JSON-compatible value.
    """

    row_id: str
    values: dict[str, Any]


def _check_identifier(kind: str, name: str) -> None:
    if not _IDENTIFIER.fullmatch(name):
        raise ValueError(f"Invalid {kind} {name!r}")


def table_path(*, project: str, dataset: str, table: str) -> str:
    """Return project.dataset.table, as DDL and build_pit_query expect it.

    Raises:
        ValueError: If any part is not a plain identifier.
    """
    if not _PROJECT.fullmatch(project):
        raise ValueError(f"Invalid project {project!r}")
    _check_identifier("dataset", dataset)
    _check_identifier("table", table)
    return f"{project}.{dataset}.{table}"


def avro_type_to_bigquery(avro_type: Any) -> str:
    """Return the BigQuery column type for an Avro field type.

    Raises:
        ValueError: If the type has no mapping here, such as a union with more than
            one non-null branch or a decimal that NUMERIC cannot hold.
    """
    if isinstance(avro_type, list):
        if len(avro_type) != 2 or avro_type[0] != "null":
            raise ValueError(f"Only ['null', T] unions are supported: {avro_type}")
        return avro_type_to_bigquery(avro_type[1]).removesuffix(" NOT NULL")

    if isinstance(avro_type, str):
        if avro_type not in _PRIMITIVE_TYPES:
            raise ValueError(f"Unsupported Avro type {avro_type!r}")
        return f"{_PRIMITIVE_TYPES[avro_type]} NOT NULL"

    logical = avro_type.get("logicalType")
    if logical == "timestamp-micros":
        return "TIMESTAMP NOT NULL"
    if logical == "decimal":
        scale = avro_type["scale"]
        integer_digits = avro_type["precision"] - scale
        if scale > _NUMERIC_MAX_SCALE or integer_digits > _NUMERIC_MAX_INTEGER_DIGITS:
            raise ValueError(f"Decimal does not fit NUMERIC: {avro_type}")
        return "NUMERIC NOT NULL"
    raise ValueError(f"Unsupported Avro type {avro_type!r}")


def _build_table_ddl(
    *, table: str, columns: list[str], partition_column: str, cluster_columns: str
) -> str:
    column_lines = ",\n  ".join(columns)
    return f"""CREATE TABLE IF NOT EXISTS `{table}` (
  {column_lines}
)
PARTITION BY DATE({partition_column})
CLUSTER BY {cluster_columns}"""


def build_raw_events_ddl(table: str) -> str:
    """Return the DDL for raw events. Columns are generated from the Avro schema.

    Generating them means a new schema version cannot silently drift from the
    table. Partitioning on event_time lets replays read one trading day at a time.
    """
    columns = [
        f"`{field['name']}` {avro_type_to_bigquery(field['type'])}"
        for field in load_raw_schema()["fields"]
    ]
    return _build_table_ddl(
        table=table,
        columns=columns,
        partition_column="event_time",
        cluster_columns="symbol, event_type",
    )


def build_feature_table_ddl(table: str, columns: list[FeatureColumn]) -> str:
    """Return the DDL for one feature group's table, with to_row's columns.

    Raises:
        ValueError: If there are no feature columns.
    """
    if not columns:
        raise ValueError("At least one feature column is required")
    definitions = [
        f"`{name}` {sql_type}" for name, sql_type in _FEATURE_METADATA_COLUMNS.items()
    ]
    definitions += [f"`{column.name}` {column.sql_type}" for column in columns]
    return _build_table_ddl(
        table=table,
        columns=definitions,
        partition_column="feature_timestamp",
        cluster_columns="symbol, feature_version",
    )


def _to_json_value(value: Any) -> Any:
    """Convert a value for the JSON insert API, which has no datetime or Decimal.

    A Decimal becomes a string, because a JSON number could lose digits on the way.
    """
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, Decimal):
        return str(value)
    return value


def to_raw_event_row(envelope: MarketEventEnvelope) -> HistoryRow:
    """Return the row for a decoded event, identified by its event_id."""
    record = to_avro_record(
        envelope.event, event_id=envelope.event_id, ingested_at=envelope.ingested_at
    )
    return HistoryRow(
        row_id=envelope.event_id,
        values={name: _to_json_value(value) for name, value in record.items()},
    )


def to_feature_row(record: FeatureRecord) -> HistoryRow:
    """Return the row for a feature record.

    The row_id includes available_at, so a recompute is a new row but a retried
    write of the same record is not.
    """
    row_id = "#".join(
        (
            record.symbol,
            record.feature_group,
            f"v{record.feature_version}",
            record.feature_timestamp.isoformat(),
            record.available_at.isoformat(),
        )
    )
    return HistoryRow(
        row_id=row_id,
        values={name: _to_json_value(value) for name, value in to_row(record).items()},
    )
