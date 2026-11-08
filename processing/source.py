"""Kafka source table for market events, generated from the Avro schema.

Flink's ``avro`` format does not read a schema file. It derives an Avro schema
from the table's columns and decodes every record with it, so the columns must
match the writer schema exactly: same order, same types, and NOT NULL wherever
the Avro field is not a ``["null", ...]`` union. Generating the DDL from the
schema file keeps the two from drifting.
"""

from typing import Any

from processing.event_time import rowtime_column_ddl, watermark_ddl
from processing.settings import FlinkSettings
from streaming.schema import load_raw_schema

MARKET_EVENTS_TABLE = "market_events"

STARTUP_GROUP_OFFSETS = "group-offsets"
STARTUP_EARLIEST = "earliest-offset"

_PRIMITIVE_SQL_TYPES = {
    "int": "INT",
    "long": "BIGINT",
    "string": "STRING",
    "boolean": "BOOLEAN",
    "double": "DOUBLE",
    "float": "FLOAT",
}


def avro_type_to_sql(avro_type: Any) -> str:
    """Return the Flink SQL column type for an Avro field type.

    Raises:
        ValueError: If the type has no mapping here, such as a union with more
            than one non-null branch.
    """
    if isinstance(avro_type, list):
        branches = [branch for branch in avro_type if branch != "null"]
        if len(branches) != 1 or len(avro_type) != 2 or avro_type[0] != "null":
            raise ValueError(f"Only ['null', T] unions are supported: {avro_type}")
        return avro_type_to_sql(branches[0]).removesuffix(" NOT NULL")

    if isinstance(avro_type, str):
        if avro_type not in _PRIMITIVE_SQL_TYPES:
            raise ValueError(f"Unsupported Avro type {avro_type!r}")
        return f"{_PRIMITIVE_SQL_TYPES[avro_type]} NOT NULL"

    logical = avro_type.get("logicalType")
    if logical == "timestamp-micros":
        # Flink 2.2's avro format reads a raw long as epoch millis whatever the
        # declared precision, so micros are read as plain BIGINT and converted in
        # decode_row; rowtime_column_ddl derives event time from them.
        return "BIGINT NOT NULL"
    if logical == "timestamp-millis":
        return "TIMESTAMP(3) NOT NULL"
    if logical == "decimal":
        return f"DECIMAL({avro_type['precision']}, {avro_type['scale']}) NOT NULL"
    raise ValueError(f"Unsupported Avro type {avro_type!r}")


def build_columns(schema: dict[str, Any] | None = None) -> list[str]:
    """Return the column definitions for the schema's fields, in schema order."""
    schema = schema or load_raw_schema()
    return [
        f"`{field['name']}` {avro_type_to_sql(field['type'])}"
        for field in schema["fields"]
    ]


def _quote(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def build_source_ddl(
    settings: FlinkSettings,
    *,
    table_name: str = MARKET_EVENTS_TABLE,
    startup_mode: str = STARTUP_GROUP_OFFSETS,
    is_bounded: bool = False,
) -> str:
    """Return the CREATE TABLE statement for the market events Kafka source.

    The table carries event time in a TIMESTAMP(3) rowtime column, with a
    watermark max_out_of_orderness_ms behind it.

    Args:
        settings: Supplies the brokers, topic, consumer group, and watermark lag.
        table_name: Name to register the table under.
        startup_mode: Where to start reading. The default resumes from the
            consumer group's committed offsets, and from the earliest offset when
            the group has none yet.
        is_bounded: Stop at the offsets that were latest when the job started,
            for tests and backfills.
    """
    options = {
        "connector": "kafka",
        "topic": settings.kafka_market_events_topic,
        "properties.bootstrap.servers": settings.kafka_bootstrap_servers,
        "properties.group.id": settings.consumer_group,
        "properties.auto.offset.reset": "earliest",
        "scan.startup.mode": startup_mode,
        "format": "avro",
    }
    if is_bounded:
        options["scan.bounded.mode"] = "latest-offset"

    # The computed column and watermark are not physical, so the avro format
    # ignores them and still decodes with the schema's fields only.
    watermark_clause = watermark_ddl(settings.max_out_of_orderness_ms)
    definitions = [*build_columns(), rowtime_column_ddl(), watermark_clause]
    columns = ",\n".join(f"  {definition}" for definition in definitions)
    with_clause = ",\n".join(f"  {_quote(k)} = {_quote(v)}" for k, v in options.items())
    return f"CREATE TABLE `{table_name}` (\n{columns}\n) WITH (\n{with_clause}\n)"
