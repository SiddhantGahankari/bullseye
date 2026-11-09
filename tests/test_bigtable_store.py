"""Tests for the online store and its settings, using a fake Bigtable table.

The fake follows Bigtable's rules that matter here: a cell with the same timestamp
replaces the old one, and microseconds are truncated to milliseconds.
"""

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from types import SimpleNamespace

import pytest

from features.registry import build_feature_record
from storage.bigtable_store import (
    WRITE_BATCH_ROWS,
    BigtableWriteError,
    OnlineFeatureStore,
)
from storage.settings import BigtableSettings, load_bigtable_settings

T0 = datetime(2026, 8, 31, 14, 30, tzinfo=UTC)
NOW = T0 + timedelta(hours=1)
EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
SETTINGS = BigtableSettings(
    project="my-project", instance="bullseye-online", table="online_features"
)
OK = SimpleNamespace(code=0, message="")
UNAVAILABLE = SimpleNamespace(code=14, message="unavailable")


@dataclass
class FakeCell:
    value: bytes
    timestamp_micros: int


class FakeRow:
    def __init__(self, row_key: bytes) -> None:
        self.row_key = row_key
        self.sets: list[tuple] = []

    def set_cell(self, family, column, value, timestamp=None) -> None:
        self.sets.append((family, column, value, timestamp))


class FakeTable:
    def __init__(self, *, statuses=None) -> None:
        self.stored: dict[bytes, dict] = {}
        self.batch_sizes: list[int] = []
        self.filters: list = []
        self.read_rows_calls = 0
        # One list of statuses per call; calls beyond these succeed.
        self._statuses = list(statuses or [])

    def direct_row(self, row_key: bytes) -> FakeRow:
        return FakeRow(row_key)

    def mutate_rows(self, rows: list[FakeRow]) -> list:
        self.batch_sizes.append(len(rows))
        statuses = self._statuses.pop(0) if self._statuses else [OK] * len(rows)
        for row, status in zip(rows, statuses, strict=True):
            if status.code == 0:
                self._apply(row)
        return statuses

    def _apply(self, row: FakeRow) -> None:
        for family, column, value, timestamp in row.sets:
            micros = (timestamp - EPOCH) // timedelta(microseconds=1)
            micros -= micros % 1000
            cells = (
                self.stored.setdefault(row.row_key, {})
                .setdefault(family, {})
                .setdefault(column.encode(), [])
            )
            cells[:] = [c for c in cells if c.timestamp_micros != micros]
            cells.append(FakeCell(value, micros))
            cells.sort(key=lambda c: c.timestamp_micros, reverse=True)

    def read_row(self, row_key: bytes, filter_=None):
        self.filters.append(filter_)
        if row_key not in self.stored:
            return None
        return SimpleNamespace(cells=self.stored[row_key])

    def read_rows(self, *, row_set=None, filter_=None):
        self.filters.append(filter_)
        self.read_rows_calls += 1
        for key in row_set.keys:
            if key in self.stored:
                yield SimpleNamespace(row_key=key, cells=self.stored[key])


class FakeRowSet:
    def __init__(self) -> None:
        self.keys: list[bytes] = []

    def add_row_key(self, key: bytes) -> None:
        self.keys.append(key)


def make_record(
    symbol: str = "AAPL", *, minute: int = 0, vwap: str = "100", version: int = 1
):
    moment = T0 + timedelta(minutes=minute)
    return build_feature_record(
        symbol=symbol,
        values={"vwap": Decimal(vwap), "spread": None},
        feature_timestamp=moment,
        computed_at=moment + timedelta(seconds=1),
        feature_version=version,
    )


def make_store(table: FakeTable, *, now: datetime = NOW) -> OnlineFeatureStore:
    return OnlineFeatureStore(table, clock=lambda: now)


class TestWrite:
    def test_written_record_can_be_read_back(self):
        store = make_store(FakeTable())

        [written] = store.write([make_record()])

        assert store.read_latest("AAPL") == written

    def test_available_at_is_when_the_write_was_confirmed(self):
        times = iter([NOW, NOW + timedelta(seconds=1)])
        store = OnlineFeatureStore(FakeTable(), clock=lambda: next(times))
        record = make_record()

        [written] = store.write([record])

        assert written.available_at == NOW + timedelta(seconds=1)
        assert store.read_latest("AAPL").available_at == NOW
        assert written.values == record.values

    def test_a_clock_behind_computed_at_does_not_invalidate_the_record(self):
        store = make_store(FakeTable(), now=T0 - timedelta(days=1))
        record = make_record()

        [written] = store.write([record])

        assert written.available_at == record.computed_at

    def test_splits_large_writes_into_batches(self):
        table = FakeTable()
        count = WRITE_BATCH_ROWS + 1
        records = [make_record(minute=i) for i in range(count)]

        written = make_store(table).write(records)

        assert len(written) == count
        assert table.batch_sizes == [WRITE_BATCH_ROWS, 1]

    def test_nothing_to_write_makes_no_call(self):
        table = FakeTable()

        assert make_store(table).write([]) == []
        assert table.batch_sizes == []

    def test_a_failed_row_is_reported_and_the_others_are_kept(self):
        table = FakeTable(statuses=[[OK, UNAVAILABLE]])
        store = make_store(table)
        good, bad = make_record("AAPL"), make_record("MSFT")

        with pytest.raises(BigtableWriteError, match="MSFT: unavailable") as caught:
            store.write([good, bad])

        assert caught.value.failed == [(bad, "unavailable")]
        assert [r.symbol for r in caught.value.written] == ["AAPL"]
        assert store.read_latest("AAPL") is not None
        assert store.read_latest("MSFT") is None

    def test_a_failure_stops_later_batches(self):
        statuses = [[UNAVAILABLE] * WRITE_BATCH_ROWS]
        table = FakeTable(statuses=statuses)
        records = [make_record(minute=i) for i in range(WRITE_BATCH_ROWS + 1)]

        with pytest.raises(BigtableWriteError):
            make_store(table).write(records)

        assert table.batch_sizes == [WRITE_BATCH_ROWS]


class TestReadLatest:
    def test_unknown_symbol_is_none(self):
        assert make_store(FakeTable()).read_latest("AAPL") is None

    def test_symbol_is_case_insensitive(self):
        store = make_store(FakeTable())
        store.write([make_record()])

        assert store.read_latest("aapl").symbol == "AAPL"

    def test_returns_the_newest_window(self):
        store = make_store(FakeTable())

        store.write([make_record(minute=0, vwap="1"), make_record(minute=1, vwap="2")])

        assert store.read_latest("AAPL").values["vwap"] == Decimal("2")

    def test_a_late_correction_to_an_old_window_keeps_the_newer_value(self):
        store = make_store(FakeTable())
        store.write([make_record(minute=5, vwap="5")])

        store.write([make_record(minute=1, vwap="1")])

        latest = store.read_latest("AAPL")
        assert latest.values["vwap"] == Decimal("5")
        assert latest.feature_timestamp == T0 + timedelta(minutes=5)

    def test_a_recompute_of_the_same_window_replaces_the_value(self):
        store = make_store(FakeTable())
        store.write([make_record(vwap="1")])

        store.write([make_record(vwap="2")])

        assert store.read_latest("AAPL").values["vwap"] == Decimal("2")

    def test_retrying_a_write_changes_nothing(self):
        table = FakeTable()
        store = make_store(table)
        record = make_record()

        store.write([record])
        store.write([record])

        key = b"AAPL#market_microstructure#v1"
        assert len(table.stored[key]["f"][b"vwap"]) == 1

    def test_versions_are_never_mixed(self):
        store = make_store(FakeTable())
        store.write(
            [
                make_record(minute=0, vwap="1"),
                make_record(minute=9, vwap="2", version=2),
            ]
        )

        assert store.read_latest("AAPL").values["vwap"] == Decimal("1")
        latest_v2 = store.read_latest("AAPL", feature_version=2)
        assert latest_v2.values["vwap"] == Decimal("2")

    def test_symbols_are_separate(self):
        store = make_store(FakeTable())
        store.write([make_record("AAPL", vwap="1"), make_record("MSFT", vwap="2")])

        assert store.read_latest("MSFT").values["vwap"] == Decimal("2")

    def test_exact_feature_timestamp_survives_millisecond_truncation(self):
        store = make_store(FakeTable())
        moment = T0 + timedelta(microseconds=1_500)
        record = build_feature_record(
            symbol="AAPL",
            values={"volume": 1},
            feature_timestamp=moment,
            computed_at=moment,
        )

        store.write([record])

        assert store.read_latest("AAPL").feature_timestamp == moment

    def test_passes_the_latest_filter(self):
        table = FakeTable()
        marker = object()

        OnlineFeatureStore(table, latest_filter=marker).read_latest("AAPL")

        assert table.filters == [marker]


class TestReadLatestMany:
    def test_reads_every_symbol_in_one_request(self):
        table = FakeTable()
        store = OnlineFeatureStore(table, clock=lambda: NOW, row_set_factory=FakeRowSet)
        aapl, msft = store.write([make_record("AAPL"), make_record("MSFT", vwap="7")])
        result = store.read_latest_many(["AAPL", "msft", "NVDA"])
        assert table.read_rows_calls == 1
        assert result == {"AAPL": aapl, "MSFT": msft, "NVDA": None}

    def test_duplicates_are_read_once(self):
        store = OnlineFeatureStore(FakeTable(), row_set_factory=FakeRowSet)
        assert list(store.read_latest_many(["AAPL", "aapl"])) == ["AAPL"]

    def test_without_a_row_set_factory_reads_rows_one_by_one(self):
        table = FakeTable()
        store = make_store(table)
        (written,) = store.write([make_record("AAPL")])
        result = store.read_latest_many(["AAPL", "MSFT"])
        assert result == {"AAPL": written, "MSFT": None}
        assert table.read_rows_calls == 0


class TestSettings:
    NAMES = ("BIGTABLE_PROJECT", "BIGTABLE_INSTANCE", "BIGTABLE_TABLE")

    def test_reads_every_variable(self, tmp_path, monkeypatch):
        monkeypatch.setenv("BIGTABLE_PROJECT", " my-project ")
        monkeypatch.setenv("BIGTABLE_INSTANCE", "bullseye-online")
        monkeypatch.setenv("BIGTABLE_TABLE", "online_features")

        assert load_bigtable_settings(tmp_path / "missing.env") == SETTINGS

    def test_names_every_missing_variable(self, tmp_path, monkeypatch):
        for name in self.NAMES:
            monkeypatch.delenv(name, raising=False)

        with pytest.raises(ValueError) as caught:
            load_bigtable_settings(tmp_path / "missing.env")

        for name in self.NAMES:
            assert name in str(caught.value)
