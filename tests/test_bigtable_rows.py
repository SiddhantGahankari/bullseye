"""Tests for the Bigtable row layout. No Bigtable needed."""

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest

from features.registry import build_feature_record
from storage.bigtable_rows import (
    FEATURES_FAMILY,
    METADATA_FAMILY,
    build_row_key,
    decode_value,
    encode_value,
    from_online_cells,
    to_online_row,
)

T0 = datetime(2026, 8, 31, 14, 30, tzinfo=UTC)
ONE_MINUTE_MICROS = 60_000_000


@dataclass
class Cell:
    value: bytes
    timestamp_micros: int


def make_record(minute: int = 0, **values):
    return build_feature_record(
        symbol="AAPL",
        values=values or {"vwap": Decimal("187.25"), "volume": 100, "spread": None},
        feature_timestamp=T0 + timedelta(minutes=minute),
        computed_at=T0 + timedelta(minutes=minute, seconds=1),
    )


def cells_of(*records, micros_offset: int = 0) -> dict:
    """Lay records out as Bigtable returns them, oldest record first."""
    stored: dict = {}
    for index, record in enumerate(records):
        for cell in to_online_row(record).cells:
            stored.setdefault(cell.family, {}).setdefault(
                cell.column.encode(), []
            ).insert(0, Cell(cell.value, index * ONE_MINUTE_MICROS + micros_offset))
    return stored


def read_back(cells: dict):
    return from_online_cells(
        symbol="AAPL",
        feature_group="market_microstructure",
        feature_version=1,
        cells=cells,
    )


class TestRowKey:
    def test_follows_the_documented_layout(self):
        key = build_row_key(symbol="AAPL", feature_group="group", feature_version=2)

        assert key == b"AAPL#group#v2"

    def test_versions_get_separate_rows(self):
        first = build_row_key(symbol="AAPL", feature_group="g", feature_version=1)
        second = build_row_key(symbol="AAPL", feature_group="g", feature_version=2)

        assert first != second

    @pytest.mark.parametrize(
        ("symbol", "group"), [("AA#PL", "group"), ("AAPL", "gro#up")]
    )
    def test_rejects_the_separator_so_keys_cannot_collide(self, symbol, group):
        with pytest.raises(ValueError, match="must not contain"):
            build_row_key(symbol=symbol, feature_group=group, feature_version=1)

    def test_a_symbol_with_a_dot_is_allowed(self):
        key = build_row_key(symbol="BRK.B", feature_group="g", feature_version=1)

        assert key == b"BRK.B#g#v1"


class TestValueEncoding:
    @pytest.mark.parametrize(
        "value",
        [
            None,
            0,
            -5,
            2**62,
            0.0,
            1.5,
            0.1 + 0.2,
            -1e-300,
            Decimal("0"),
            Decimal("187.123456789012345678901234"),
        ],
    )
    def test_round_trips_value_and_type(self, value):
        decoded = decode_value(encode_value(value))

        assert decoded == value
        assert type(decoded) is type(value)

    def test_keeps_decimal_scale(self):
        decoded = decode_value(encode_value(Decimal("1.50")))

        assert str(decoded) == "1.50"

    @pytest.mark.parametrize("encoded", [b"", b"5", b"x:5", b"n:5", b"i", b"d"])
    def test_rejects_bytes_it_did_not_write(self, encoded):
        with pytest.raises(ValueError, match="Not an encoded"):
            decode_value(encoded)


class TestToOnlineRow:
    def test_stamps_the_row_with_the_feature_timestamp(self):
        row = to_online_row(make_record(minute=3))

        assert row.row_key == b"AAPL#market_microstructure#v1"
        assert row.timestamp == T0 + timedelta(minutes=3)

    def test_puts_features_and_metadata_in_their_families(self):
        cells = to_online_row(make_record()).cells

        assert {c.column for c in cells if c.family == FEATURES_FAMILY} == {
            "vwap",
            "volume",
            "spread",
        }
        assert {c.column for c in cells if c.family == METADATA_FAMILY} == {
            "feature_timestamp",
            "computed_at",
            "available_at",
        }

    def test_undefined_feature_is_written_rather_than_left_out(self):
        cells = to_online_row(make_record()).cells

        [spread] = [c for c in cells if c.column == "spread"]
        assert spread.value == b"n:"


class TestFromOnlineCells:
    def test_round_trips_a_record(self):
        record = make_record()

        assert read_back(cells_of(record)) == record

    def test_reads_the_newest_record(self):
        newest = make_record(minute=1, vwap=Decimal("2"))

        result = read_back(cells_of(make_record(vwap=Decimal("1")), newest))

        assert result == newest

    def test_does_not_mix_in_an_older_records_columns(self):
        older = make_record(vwap=Decimal("1"), retired_feature=5)
        newest = make_record(minute=1, vwap=Decimal("2"))

        result = read_back(cells_of(older, newest))

        assert dict(result.values) == {"vwap": Decimal("2")}

    def test_an_undefined_value_hides_the_older_value(self):
        older = make_record(spread=Decimal("0.1"))
        newest = make_record(minute=1, spread=None)

        assert read_back(cells_of(older, newest)).values["spread"] is None

    def test_rejects_an_empty_row(self):
        with pytest.raises(ValueError, match="no cells"):
            read_back({})

    def test_rejects_a_row_without_metadata(self):
        cells = {FEATURES_FAMILY: {b"vwap": [Cell(b"i:1", 0)]}}

        with pytest.raises(ValueError, match="missing feature_timestamp"):
            read_back(cells)

    def test_rejects_a_row_without_features(self):
        cells = cells_of(make_record())
        del cells[FEATURES_FAMILY]

        with pytest.raises(ValueError, match="at least one feature"):
            read_back(cells)
