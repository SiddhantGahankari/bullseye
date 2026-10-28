"""Tests for the BigQuery table definitions and row conversion. No BigQuery needed."""

import json
import re
from datetime import UTC, datetime
from decimal import Decimal

import pytest

from features.pit import PitRequest, build_pit_query
from features.registry import build_feature_record, with_available_at
from features.registry.records import FEATURE_METADATA_FIELDS
from ingestion.models import QuoteEvent, TradeEvent
from storage.bigquery_tables import (
    FeatureColumn,
    avro_type_to_bigquery,
    build_feature_table_ddl,
    build_raw_events_ddl,
    table_path,
    to_feature_row,
    to_raw_event_row,
)
from streaming.schema import load_raw_schema
from streaming.serialization import MarketEventEnvelope

T0 = datetime(2026, 8, 31, 14, 30, tzinfo=UTC)
TABLE = "my-project.bullseye.market_microstructure"
COLUMNS = [FeatureColumn("vwap", "BIGNUMERIC"), FeatureColumn("volume", "INT64")]


def envelope(event: TradeEvent | QuoteEvent) -> MarketEventEnvelope:
    return MarketEventEnvelope(
        event=event, event_id="event-1", ingested_at=T0, schema_version=1
    )


def trade_envelope() -> MarketEventEnvelope:
    return envelope(
        TradeEvent(
            symbol="AAPL",
            price=Decimal("187.25"),
            size=100,
            event_time=T0,
            provider="alpaca",
        )
    )


def quote_envelope() -> MarketEventEnvelope:
    return envelope(
        QuoteEvent(
            symbol="AAPL",
            bid_price=Decimal("187.20"),
            ask_price=Decimal("187.30"),
            bid_size=5,
            ask_size=7,
            event_time=T0,
            provider="alpaca",
        )
    )


def feature_record(**values):
    return build_feature_record(
        symbol="AAPL",
        values=values or {"vwap": Decimal("187.123456789012345"), "volume": 100},
        feature_timestamp=T0,
        computed_at=T0,
    )


def ddl_column_names(ddl: str) -> list[str]:
    return re.findall(r"^  `(\w+)`", ddl, flags=re.MULTILINE)


class TestTablePath:
    def test_joins_the_parts(self):
        path = table_path(project="my-project", dataset="bullseye", table="events")

        assert path == "my-project.bullseye.events"

    @pytest.mark.parametrize(
        "parts",
        [
            {"project": "bad`project", "dataset": "d", "table": "t"},
            {"project": "p", "dataset": "bad-dataset", "table": "t"},
            {"project": "p", "dataset": "d", "table": "t`; DROP TABLE x"},
            {"project": "", "dataset": "d", "table": "t"},
        ],
    )
    def test_rejects_anything_that_could_break_out_of_sql(self, parts):
        with pytest.raises(ValueError, match="Invalid"):
            table_path(**parts)

    def test_is_accepted_by_point_in_time_retrieval(self):
        path = table_path(project="my-project", dataset="bullseye", table="features")

        query = build_pit_query(
            table=path,
            requests=[PitRequest(symbol="AAPL", as_of=T0)],
            feature_names=["vwap"],
        )

        assert f"`{path}`" in query.sql


class TestAvroTypeToBigQuery:
    @pytest.mark.parametrize(
        ("avro_type", "expected"),
        [
            ("int", "INT64 NOT NULL"),
            ("long", "INT64 NOT NULL"),
            ("string", "STRING NOT NULL"),
            (["null", "long"], "INT64"),
            ({"type": "long", "logicalType": "timestamp-micros"}, "TIMESTAMP NOT NULL"),
            (
                {
                    "type": "bytes",
                    "logicalType": "decimal",
                    "precision": 18,
                    "scale": 8,
                },
                "NUMERIC NOT NULL",
            ),
        ],
    )
    def test_maps_types(self, avro_type, expected):
        assert avro_type_to_bigquery(avro_type) == expected

    @pytest.mark.parametrize(
        "avro_type",
        [
            "boolean",
            ["null", "long", "string"],
            ["long", "null"],
            {"type": "long", "logicalType": "date"},
            {"type": "bytes", "logicalType": "decimal", "precision": 18, "scale": 10},
            {"type": "bytes", "logicalType": "decimal", "precision": 38, "scale": 8},
        ],
    )
    def test_rejects_types_it_cannot_store_exactly(self, avro_type):
        with pytest.raises(ValueError):
            avro_type_to_bigquery(avro_type)


class TestRawEventsDdl:
    def test_has_one_column_per_avro_field_in_schema_order(self):
        names = [field["name"] for field in load_raw_schema()["fields"]]

        assert ddl_column_names(build_raw_events_ddl(TABLE)) == names

    def test_trade_only_and_quote_only_columns_are_nullable(self):
        ddl = build_raw_events_ddl(TABLE)

        assert "`price` NUMERIC,\n" in ddl
        assert "`bid_size` INT64,\n" in ddl
        assert "`event_id` STRING NOT NULL" in ddl
        assert "`event_time` TIMESTAMP NOT NULL" in ddl

    def test_is_safe_to_rerun_and_partitioned_by_event_time(self):
        ddl = build_raw_events_ddl(TABLE)

        assert ddl.startswith(f"CREATE TABLE IF NOT EXISTS `{TABLE}`")
        assert "PARTITION BY DATE(event_time)" in ddl
        assert "CLUSTER BY symbol, event_type" in ddl


class TestFeatureTableDdl:
    def test_columns_match_the_feature_row(self):
        row = to_feature_row(feature_record())

        names = ddl_column_names(build_feature_table_ddl(TABLE, COLUMNS))

        assert names == list(row.values)

    def test_metadata_is_required_and_features_are_nullable(self):
        ddl = build_feature_table_ddl(TABLE, COLUMNS)

        for name in FEATURE_METADATA_FIELDS:
            assert re.search(rf"`{name}` \w+ NOT NULL", ddl)
        assert "`vwap` BIGNUMERIC,\n" in ddl
        assert "`volume` INT64\n" in ddl

    def test_uses_the_documented_partitioning_and_clustering(self):
        ddl = build_feature_table_ddl(TABLE, COLUMNS)

        assert "PARTITION BY DATE(feature_timestamp)" in ddl
        assert "CLUSTER BY symbol, feature_version" in ddl

    def test_requires_a_feature_column(self):
        with pytest.raises(ValueError, match="At least one"):
            build_feature_table_ddl(TABLE, [])


class TestFeatureColumn:
    @pytest.mark.parametrize("name", ["bad name", "1vwap", "vwap`", ""])
    def test_rejects_unsafe_names(self, name):
        with pytest.raises(ValueError, match="Invalid"):
            FeatureColumn(name, "FLOAT64")

    @pytest.mark.parametrize("name", FEATURE_METADATA_FIELDS)
    def test_rejects_metadata_names(self, name):
        with pytest.raises(ValueError, match="clashes"):
            FeatureColumn(name, "FLOAT64")

    def test_rejects_unsupported_types(self):
        with pytest.raises(ValueError, match="unsupported"):
            FeatureColumn("vwap", "STRING")


class TestRawEventRow:
    def test_trade_row_fills_trade_fields_only(self):
        values = to_raw_event_row(trade_envelope()).values

        assert values["event_type"] == "TRADE"
        assert values["price"] == "187.25000000"
        assert values["size"] == 100
        assert values["bid_price"] is None
        assert values["ask_size"] is None

    def test_quote_row_fills_quote_fields_only(self):
        values = to_raw_event_row(quote_envelope()).values

        assert values["event_type"] == "QUOTE"
        assert values["bid_price"] == "187.20000000"
        assert values["ask_size"] == 7
        assert values["price"] is None
        assert values["size"] is None

    def test_timestamps_are_utc_iso_strings(self):
        values = to_raw_event_row(trade_envelope()).values

        assert values["event_time"] == "2026-08-31T14:30:00+00:00"
        assert values["ingested_at"] == "2026-08-31T14:30:00+00:00"

    def test_row_id_is_the_event_id(self):
        assert to_raw_event_row(trade_envelope()).row_id == "event-1"

    def test_columns_match_the_table(self):
        row = to_raw_event_row(trade_envelope())

        names = ddl_column_names(build_raw_events_ddl(TABLE))

        assert sorted(row.values) == sorted(names)

    def test_is_json_serializable(self):
        json.dumps(to_raw_event_row(trade_envelope()).values)


class TestFeatureRow:
    def test_keeps_decimals_exact_as_strings(self):
        values = to_feature_row(feature_record()).values

        assert values["vwap"] == "187.123456789012345"
        assert values["volume"] == 100

    def test_undefined_feature_is_null(self):
        values = to_feature_row(feature_record(spread=None, volume=1)).values

        assert values["spread"] is None

    def test_is_json_serializable(self):
        json.dumps(to_feature_row(feature_record()).values)

    def test_a_retried_write_keeps_its_row_id(self):
        record = feature_record()

        assert to_feature_row(record).row_id == to_feature_row(record).row_id

    def test_a_recompute_gets_a_new_row_id(self):
        record = feature_record()
        recomputed = with_available_at(record, datetime(2026, 8, 31, 15, tzinfo=UTC))

        assert to_feature_row(record).row_id != to_feature_row(recomputed).row_id
