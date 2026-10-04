"""Tests for versioned feature records and their metadata fields."""

import pickle
from datetime import UTC, datetime, timedelta, timezone
from decimal import Decimal

import pytest

from features.registry import (
    FEATURE_GROUP_MARKET_MICROSTRUCTURE,
    FEATURE_METADATA_FIELDS,
    FEATURE_VERSION,
    FeatureRecord,
    build_feature_record,
    to_row,
    with_available_at,
)

WINDOW_END = datetime(2026, 8, 31, 14, 31, tzinfo=UTC)
COMPUTED_AT = WINDOW_END + timedelta(seconds=2, milliseconds=40)
VALUES = {"vwap_1m": Decimal("185.1234"), "volume_1m": 12_500, "spread_1m": None}


def make_record(**overrides) -> FeatureRecord:
    arguments = {
        "symbol": "AAPL",
        "values": VALUES,
        "feature_timestamp": WINDOW_END,
        "computed_at": COMPUTED_AT,
    }
    return build_feature_record(**{**arguments, **overrides})


class TestMetadataFields:
    """Tracker case: every output record carries all the metadata fields."""

    def test_row_has_every_metadata_field(self):
        row = to_row(make_record())

        assert set(FEATURE_METADATA_FIELDS) <= set(row)
        assert all(row[field] is not None for field in FEATURE_METADATA_FIELDS)

    def test_defaults_to_current_group_and_version(self):
        record = make_record()

        assert record.feature_group == FEATURE_GROUP_MARKET_MICROSTRUCTURE
        assert record.feature_version == FEATURE_VERSION

    def test_new_record_is_available_when_computed(self):
        assert make_record().available_at == COMPUTED_AT

    def test_row_puts_feature_values_beside_metadata(self):
        row = to_row(make_record())

        assert row["vwap_1m"] == Decimal("185.1234")
        assert row["spread_1m"] is None
        assert list(row)[: len(FEATURE_METADATA_FIELDS)] == list(
            FEATURE_METADATA_FIELDS
        )

    def test_symbol_is_upper_cased(self):
        assert make_record(symbol="aapl").symbol == "AAPL"


class TestAvailability:
    def test_with_available_at_moves_availability_only(self):
        later = COMPUTED_AT + timedelta(milliseconds=15)

        record = with_available_at(make_record(), later)

        assert record.available_at == later
        assert record.computed_at == COMPUTED_AT
        assert record.values == VALUES

    def test_available_before_computed_is_rejected(self):
        with pytest.raises(ValueError, match="available_at"):
            with_available_at(make_record(), COMPUTED_AT - timedelta(microseconds=1))

    def test_is_available_at_boundary(self):
        record = make_record()

        assert record.is_available_at(COMPUTED_AT)
        assert not record.is_available_at(COMPUTED_AT - timedelta(microseconds=1))


class TestClockSkew:
    def test_normal_record_is_not_skewed(self):
        assert not make_record().is_clock_skewed()

    def test_skewed_record_is_kept_but_reported(self):
        record = make_record(computed_at=WINDOW_END - timedelta(milliseconds=5))

        assert record.is_clock_skewed()


class TestValidation:
    @pytest.mark.parametrize("field", ["feature_timestamp", "computed_at"])
    def test_naive_timestamps_are_rejected(self, field):
        with pytest.raises(ValueError, match=field):
            make_record(**{field: WINDOW_END.replace(tzinfo=None)})

    def test_non_utc_timestamps_are_rejected(self):
        ist = timezone(timedelta(hours=5, minutes=30))

        with pytest.raises(ValueError, match="UTC"):
            make_record(feature_timestamp=WINDOW_END.astimezone(ist))

    @pytest.mark.parametrize("version", [0, -1, True, "1"])
    def test_invalid_versions_are_rejected(self, version):
        with pytest.raises(ValueError, match="feature_version"):
            make_record(feature_version=version)

    def test_empty_group_is_rejected(self):
        with pytest.raises(ValueError, match="feature_group"):
            make_record(feature_group="")

    def test_empty_values_are_rejected(self):
        with pytest.raises(ValueError, match="at least one"):
            make_record(values={})

    def test_feature_named_like_metadata_is_rejected(self):
        with pytest.raises(ValueError, match="clashes"):
            make_record(values={"computed_at": 1.0})

    @pytest.mark.parametrize("value", [True, "1.0", [1]])
    def test_non_numeric_values_are_rejected(self, value):
        with pytest.raises(TypeError):
            make_record(values={"vwap_1m": value})

    @pytest.mark.parametrize("value", [float("nan"), float("inf")])
    def test_non_finite_floats_are_rejected(self, value):
        with pytest.raises(ValueError, match="finite"):
            make_record(values={"vwap_1m": value})


class TestImmutability:
    def test_callers_dict_cannot_change_record(self):
        values = dict(VALUES)
        record = make_record(values=values)

        values["volume_1m"] = 0

        assert record.values["volume_1m"] == 12_500

    def test_values_are_read_only(self):
        with pytest.raises(TypeError):
            make_record().values["volume_1m"] = 0

    def test_survives_pickling_as_flink_does(self):
        record = make_record()

        assert pickle.loads(pickle.dumps(record)) == record
