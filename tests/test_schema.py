"""Tests that the Avro schema parses and stays in step with the event models."""

from dataclasses import fields

from ingestion.models import QuoteEvent, TradeEvent
from streaming.schema import (
    ENVELOPE_FIELDS,
    SCHEMA_VERSION,
    load_market_event_schema,
    load_raw_schema,
)


def schema_field_names() -> set[str]:
    return {field["name"] for field in load_raw_schema()["fields"]}


def model_field_names() -> set[str]:
    return {field.name for model in (TradeEvent, QuoteEvent) for field in fields(model)}


def test_schema_parses():
    assert load_market_event_schema()["name"] == "bullseye.market.v1.MarketEvent"


def test_schema_version_matches_namespace():
    assert load_raw_schema()["namespace"].endswith(f".v{SCHEMA_VERSION}")


def test_every_model_field_is_in_schema():
    assert model_field_names() <= schema_field_names()


def test_schema_has_only_model_and_envelope_fields():
    assert schema_field_names() - model_field_names() == ENVELOPE_FIELDS


def test_type_specific_fields_are_nullable():
    shared = {"symbol", "event_time", "provider"}
    by_name = {field["name"]: field for field in load_raw_schema()["fields"]}
    for name in model_field_names() - shared:
        assert by_name[name]["type"][0] == "null", name
        assert by_name[name]["default"] is None, name
