"""Tests for point-in-time feature retrieval."""

from datetime import UTC, datetime, timedelta

import pytest

from features.pit import PitRequest, build_pit_query, point_in_time_lookup
from features.registry import build_feature_record, with_available_at

T0 = datetime(2026, 8, 31, 14, 30, tzinfo=UTC)
LAG = timedelta(seconds=2)


def record(
    symbol: str = "AAPL",
    *,
    minute: int,
    vwap: float,
    available_after: timedelta = LAG,
    version: int = 1,
):
    """A record for the window ending T0 + minute, readable available_after later."""
    window_end = T0 + timedelta(minutes=minute)
    built = build_feature_record(
        symbol=symbol,
        values={"vwap_1m": vwap},
        feature_timestamp=window_end,
        computed_at=window_end + LAG,
        feature_version=version,
    )
    return with_available_at(built, window_end + available_after)


def request(symbol: str = "AAPL", *, at: timedelta) -> PitRequest:
    return PitRequest(symbol=symbol, as_of=T0 + at)


def vwaps(results) -> list[float | None]:
    return [r.record.values["vwap_1m"] if r.record else None for r in results]


HISTORY = [
    record(minute=0, vwap=100.0),
    record(minute=1, vwap=101.0),
    record(minute=2, vwap=102.0),
]


class TestLookup:
    def test_returns_latest_available_record(self):
        results = point_in_time_lookup(
            HISTORY, [request(at=timedelta(minutes=2, seconds=30))]
        )

        assert vwaps(results) == [102.0]

    def test_record_is_visible_exactly_at_available_at(self):
        results = point_in_time_lookup(
            HISTORY, [request(at=timedelta(minutes=1) + LAG)]
        )

        assert vwaps(results) == [101.0]

    def test_computed_but_not_yet_available_is_not_used(self):
        late = record(minute=1, vwap=999.0, available_after=timedelta(minutes=5))

        results = point_in_time_lookup(
            [HISTORY[0], late], [request(at=timedelta(minutes=3))]
        )

        assert vwaps(results) == [100.0]

    def test_no_earlier_record_returns_none(self):
        results = point_in_time_lookup(HISTORY, [request(at=timedelta(seconds=1))])

        assert results[0].record is None
        assert not results[0].has_features()

    def test_unknown_symbol_returns_none(self):
        results = point_in_time_lookup(
            HISTORY, [request("TSLA", at=timedelta(hours=1))]
        )

        assert vwaps(results) == [None]

    def test_record_describing_the_future_is_excluded(self):
        # Clock skew: computed and readable at T0 + 2 s but describing T0 + 1 min.
        skewed = build_feature_record(
            symbol="AAPL",
            values={"vwap_1m": 555.0},
            feature_timestamp=T0 + timedelta(minutes=1),
            computed_at=T0 + LAG,
        )

        results = point_in_time_lookup([skewed], [request(at=timedelta(seconds=30))])

        assert skewed.is_clock_skewed()
        assert vwaps(results) == [None]

    def test_recomputed_value_replaces_original_once_available(self):
        original = record(minute=1, vwap=101.0)
        corrected = record(minute=1, vwap=101.5, available_after=timedelta(seconds=40))

        before, after = point_in_time_lookup(
            [corrected, original],
            [
                request(at=timedelta(minutes=1, seconds=10)),
                request(at=timedelta(minutes=1, seconds=50)),
            ],
        )

        assert vwaps([before, after]) == [101.0, 101.5]


class TestScoping:
    def test_many_symbols_and_times_answered_in_request_order(self):
        records = [*HISTORY, record("MSFT", minute=0, vwap=400.0)]
        requests = [
            request("MSFT", at=timedelta(minutes=5)),
            request(at=timedelta(minutes=1, seconds=30)),
            request(at=timedelta(seconds=5)),
            request("MSFT", at=timedelta(seconds=1)),
        ]

        results = point_in_time_lookup(records, requests)

        assert vwaps(results) == [400.0, 101.0, 100.0, None]
        assert [r.request for r in results] == requests

    def test_versions_are_never_mixed(self):
        records = [*HISTORY, record(minute=3, vwap=999.0, version=2)]

        v1, v2 = (
            point_in_time_lookup(
                records, [request(at=timedelta(hours=1))], feature_version=version
            )[0]
            for version in (1, 2)
        )

        assert vwaps([v1, v2]) == [102.0, 999.0]

    def test_other_groups_are_ignored(self):
        results = point_in_time_lookup(
            HISTORY, [request(at=timedelta(hours=1))], feature_group="other"
        )

        assert vwaps(results) == [None]

    def test_symbol_is_compared_upper_case(self):
        results = point_in_time_lookup(
            HISTORY, [request("aapl", at=timedelta(hours=1))]
        )

        assert vwaps(results) == [102.0]

    def test_duplicate_requests_each_get_an_answer(self):
        same = request(at=timedelta(hours=1))

        assert vwaps(point_in_time_lookup(HISTORY, [same, same])) == [102.0, 102.0]


class TestStaleness:
    def test_record_within_staleness_is_returned(self):
        results = point_in_time_lookup(
            HISTORY,
            [request(at=timedelta(minutes=2, seconds=30))],
            max_staleness=timedelta(minutes=1),
        )

        assert vwaps(results) == [102.0]

    def test_record_older_than_staleness_counts_as_missing(self):
        results = point_in_time_lookup(
            HISTORY,
            [request(at=timedelta(minutes=10))],
            max_staleness=timedelta(minutes=1),
        )

        assert vwaps(results) == [None]

    def test_negative_staleness_is_rejected(self):
        with pytest.raises(ValueError, match="max_staleness"):
            point_in_time_lookup(HISTORY, [], max_staleness=timedelta(seconds=-1))


class TestPitRequest:
    def test_naive_as_of_is_rejected(self):
        with pytest.raises(ValueError, match="UTC"):
            PitRequest(symbol="AAPL", as_of=T0.replace(tzinfo=None))

    def test_empty_symbol_is_rejected(self):
        with pytest.raises(ValueError, match="symbol"):
            PitRequest(symbol="", as_of=T0)


class TestBuildPitQuery:
    TABLE = "bullseye-dev.features.market_microstructure"

    def build(self, **overrides):
        arguments = {
            "table": self.TABLE,
            "requests": [request("aapl", at=timedelta(minutes=1))],
            "feature_names": ["vwap_1m", "spread_1m"],
        }
        return build_pit_query(**{**arguments, **overrides})

    def test_filters_on_availability_and_feature_time(self):
        sql = self.build().sql

        assert "f.available_at <= spine.as_of" in sql
        assert "f.feature_timestamp <= spine.as_of" in sql
        assert "f.feature_group = @feature_group" in sql
        assert "f.feature_version = @feature_version" in sql

    def test_keeps_one_row_per_request_with_matching_tie_break(self):
        sql = self.build().sql

        assert f"LEFT JOIN `{self.TABLE}` AS f" in sql
        assert "PARTITION BY spine.request_index" in sql
        assert "ORDER BY f.feature_timestamp DESC, f.available_at DESC" in sql
        assert sql.rstrip().endswith("ORDER BY spine.request_index")

    def test_selects_requested_features(self):
        sql = self.build().sql

        assert "f.`vwap_1m`" in sql
        assert "f.`spread_1m`" in sql

    def test_parameters_carry_requests_upper_cased(self):
        query = self.build()

        assert query.parameters == {
            "requests": [{"symbol": "AAPL", "as_of": T0 + timedelta(minutes=1)}],
            "feature_group": "market_microstructure",
            "feature_version": 1,
        }
        assert "@max_staleness_us" not in query.sql

    def test_staleness_adds_filter_and_parameter(self):
        query = self.build(max_staleness=timedelta(minutes=5))

        assert "INTERVAL @max_staleness_us MICROSECOND" in query.sql
        assert query.parameters["max_staleness_us"] == 300_000_000

    @pytest.mark.parametrize(
        "table",
        ["features", "dataset.table", "p.d.t; DROP TABLE x", "p.d.`t`", "p.d.t-1"],
    )
    def test_rejects_unsafe_table_names(self, table):
        with pytest.raises(ValueError, match="table"):
            self.build(table=table)

    @pytest.mark.parametrize("name", ["vwap 1m", "x`y", "1vwap", ""])
    def test_rejects_unsafe_feature_names(self, name):
        with pytest.raises(ValueError, match="feature name"):
            self.build(feature_names=[name])

    def test_rejects_metadata_as_feature_name(self):
        with pytest.raises(ValueError, match="clashes"):
            self.build(feature_names=["available_at"])

    def test_rejects_empty_requests_and_features(self):
        with pytest.raises(ValueError, match="request"):
            self.build(requests=[])
        with pytest.raises(ValueError, match="feature name"):
            self.build(feature_names=[])
