"""Tests for the Kafka source DDL generated from the Avro schema."""

import pytest

from processing.event_time import rowtime_column_ddl, watermark_ddl
from processing.settings import FlinkSettings
from processing.source import (
    MARKET_EVENTS_TABLE,
    STARTUP_EARLIEST,
    avro_type_to_sql,
    build_columns,
    build_source_ddl,
)
from streaming.schema import load_raw_schema

SETTINGS = FlinkSettings(
    kafka_bootstrap_servers="localhost:9092",
    kafka_market_events_topic="market-events",
    consumer_group="bullseye-flink",
)


class TestAvroTypeToSql:
    @pytest.mark.parametrize(
        ("avro_type", "expected"),
        [
            ("int", "INT NOT NULL"),
            ("long", "BIGINT NOT NULL"),
            ("string", "STRING NOT NULL"),
            (
                {"type": "long", "logicalType": "timestamp-micros"},
                "BIGINT NOT NULL",
            ),
            (
                {"type": "long", "logicalType": "timestamp-millis"},
                "TIMESTAMP(3) NOT NULL",
            ),
            (
                {
                    "type": "bytes",
                    "logicalType": "decimal",
                    "precision": 18,
                    "scale": 8,
                },
                "DECIMAL(18, 8) NOT NULL",
            ),
            (["null", "long"], "BIGINT"),
            (
                [
                    "null",
                    {
                        "type": "bytes",
                        "logicalType": "decimal",
                        "precision": 18,
                        "scale": 8,
                    },
                ],
                "DECIMAL(18, 8)",
            ),
        ],
    )
    def test_maps_supported_types(self, avro_type, expected):
        assert avro_type_to_sql(avro_type) == expected

    @pytest.mark.parametrize(
        "avro_type",
        [
            "bytes",
            ["long", "null"],
            ["null", "long", "string"],
            {"type": "int", "logicalType": "date"},
        ],
    )
    def test_rejects_unsupported_types(self, avro_type):
        with pytest.raises(ValueError):
            avro_type_to_sql(avro_type)


class TestBuildColumns:
    def test_has_one_column_per_schema_field_in_order(self):
        names = [column.split("`")[1] for column in build_columns()]

        assert names == [field["name"] for field in load_raw_schema()["fields"]]

    def test_only_union_fields_are_nullable(self):
        for field, column in zip(
            load_raw_schema()["fields"], build_columns(), strict=True
        ):
            is_union = isinstance(field["type"], list)
            assert column.endswith("NOT NULL") is not is_union, column

    def test_prices_and_timestamps_keep_their_precision(self):
        columns = build_columns()

        assert "`price` DECIMAL(18, 8)" in columns
        # Micros stay exact as BIGINT; decode_row turns them into datetimes.
        assert "`event_time` BIGINT NOT NULL" in columns


class TestBuildSourceDdl:
    def test_reads_topic_with_group_offsets_and_avro(self):
        ddl = build_source_ddl(SETTINGS)

        assert ddl.startswith(f"CREATE TABLE `{MARKET_EVENTS_TABLE}` (")
        assert "'topic' = 'market-events'" in ddl
        assert "'properties.bootstrap.servers' = 'localhost:9092'" in ddl
        assert "'properties.group.id' = 'bullseye-flink'" in ddl
        assert "'scan.startup.mode' = 'group-offsets'" in ddl
        assert "'properties.auto.offset.reset' = 'earliest'" in ddl
        assert "'format' = 'avro'" in ddl
        assert "scan.bounded.mode" not in ddl

    def test_declares_rowtime_and_watermark_after_physical_columns(self):
        ddl = build_source_ddl(SETTINGS)
        body = ddl[ddl.index("(") + 1 : ddl.index(") WITH")]
        definitions = [line.strip().rstrip(",") for line in body.strip().splitlines()]

        assert definitions[: len(build_columns())] == build_columns()
        assert definitions[-2] == rowtime_column_ddl()
        assert definitions[-1] == watermark_ddl()

    def test_bounded_and_startup_options(self):
        ddl = build_source_ddl(
            SETTINGS, table_name="t", startup_mode=STARTUP_EARLIEST, is_bounded=True
        )

        assert ddl.startswith("CREATE TABLE `t` (")
        assert "'scan.startup.mode' = 'earliest-offset'" in ddl
        assert "'scan.bounded.mode' = 'latest-offset'" in ddl

    def test_quotes_are_escaped_in_option_values(self):
        settings = FlinkSettings(
            kafka_bootstrap_servers="b:9092", kafka_market_events_topic="it's"
        )

        assert "'topic' = 'it''s'" in build_source_ddl(settings)
