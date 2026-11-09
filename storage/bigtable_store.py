"""Writes feature records to Bigtable and reads each symbol's latest values.

google-cloud-bigtable is an optional dependency (``uv sync --group bigtable``), so it
is imported inside create_online_store. The store takes any table with the same
methods, which is how the tests run without Bigtable.

Terraform creates the table, because the services' Bigtable roles cannot.
"""

from collections.abc import Callable, Iterable
from datetime import UTC, datetime
from itertools import islice
from typing import Any, Protocol

from features.registry.records import (
    FEATURE_GROUP_MARKET_MICROSTRUCTURE,
    FEATURE_VERSION,
    FeatureRecord,
    with_available_at,
)
from storage.bigtable_rows import build_row_key, from_online_cells, to_online_row
from storage.settings import BigtableSettings

# One request may hold at most 100,000 cell changes; this leaves room for 100 features.
WRITE_BATCH_ROWS = 1_000
_STATUS_OK = 0

Clock = Callable[[], datetime]


class BigtableTable(Protocol):
    """The parts of google.cloud.bigtable.table.Table that the store uses."""

    def direct_row(self, row_key: bytes) -> Any: ...

    def mutate_rows(self, rows: list[Any]) -> list[Any]: ...

    def read_row(self, row_key: bytes, filter_: Any = None) -> Any: ...

    def read_rows(
        self, *, row_set: Any = None, filter_: Any = None
    ) -> Iterable[Any]: ...


class BigtableWriteError(Exception):
    """Bigtable did not accept some rows.

    Writing the same records again is safe, because cells with the same timestamp are
    replaced rather than added.

    Attributes:
        failed: The records that were not written, with Bigtable's message for each.
        written: The records in earlier or partly accepted batches that were written,
            stamped with when that became known. They still need recording in history.
    """

    def __init__(
        self,
        failed: list[tuple[FeatureRecord, str]],
        written: list[FeatureRecord],
    ) -> None:
        details = "; ".join(f"{record.symbol}: {error}" for record, error in failed)
        super().__init__(f"Bigtable refused {len(failed)} row(s): {details}")
        self.failed = failed
        self.written = written


def create_online_store(settings: BigtableSettings) -> "OnlineFeatureStore":
    """Create a store using Application Default Credentials.

    Raises:
        ImportError: If google-cloud-bigtable is not installed.
    """
    from google.cloud.bigtable import Client
    from google.cloud.bigtable.row_filters import CellsColumnLimitFilter
    from google.cloud.bigtable.row_set import RowSet

    table = (
        Client(project=settings.project)
        .instance(settings.instance)
        .table(settings.table)
    )
    return OnlineFeatureStore(
        table, latest_filter=CellsColumnLimitFilter(1), row_set_factory=RowSet
    )


def _utc_now() -> datetime:
    return datetime.now(UTC)


class OnlineFeatureStore:
    """Keeps the latest feature values, one row per symbol, group and version."""

    def __init__(
        self,
        table: BigtableTable,
        *,
        latest_filter: Any = None,
        clock: Clock = _utc_now,
        row_set_factory: Callable[[], Any] | None = None,
    ) -> None:
        """Create a store.

        Args:
            table: The Bigtable table.
            latest_filter: Limits a read to each column's newest cell. Results are the
                same without it, but reads return more data.
            clock: Returns the current UTC time.
            row_set_factory: Makes an empty google.cloud.bigtable RowSet, so that
                read_latest_many fetches every row in one request. Without it,
                read_latest_many reads the rows one by one.
        """
        self._table = table
        self._latest_filter = latest_filter
        self._clock = clock
        self._row_set_factory = row_set_factory

    def _stamp_available(self, record: FeatureRecord) -> FeatureRecord:
        # max() because a clock that stepped back must not make the record invalid.
        return with_available_at(record, max(self._clock(), record.computed_at))

    def _to_direct_row(self, record: FeatureRecord) -> Any:
        online_row = to_online_row(record)
        row = self._table.direct_row(online_row.row_key)
        for cell in online_row.cells:
            row.set_cell(
                cell.family, cell.column, cell.value, timestamp=online_row.timestamp
            )
        return row

    def write(self, records: Iterable[FeatureRecord]) -> list[FeatureRecord]:
        """Write records and return them with available_at set for history.

        A row cannot hold the moment it became visible, so the stored available_at is
        when the write was sent. The returned records carry the later time Bigtable
        confirmed it, which is what history must store. Point-in-time retrieval then
        never sees a value before it could have been read.

        Raises:
            BigtableWriteError: If Bigtable does not accept every row. Later batches
                are not attempted.
        """
        written: list[FeatureRecord] = []
        remaining = iter(records)
        while batch := list(islice(remaining, WRITE_BATCH_ROWS)):
            statuses = self._table.mutate_rows(
                [self._to_direct_row(self._stamp_available(r)) for r in batch]
            )
            failed = []
            for record, status in zip(batch, statuses, strict=True):
                if status.code == _STATUS_OK:
                    written.append(self._stamp_available(record))
                else:
                    failed.append((record, status.message))
            if failed:
                raise BigtableWriteError(failed, written)
        return written

    def read_latest(
        self,
        symbol: str,
        *,
        feature_group: str = FEATURE_GROUP_MARKET_MICROSTRUCTURE,
        feature_version: int = FEATURE_VERSION,
    ) -> FeatureRecord | None:
        """Return a symbol's newest record, or None if nothing has been written.

        Raises:
            ValueError: If the symbol or group contains "#", or the row was not
                written by this store.
        """
        symbol = symbol.upper()
        row = self._table.read_row(
            build_row_key(
                symbol=symbol,
                feature_group=feature_group,
                feature_version=feature_version,
            ),
            filter_=self._latest_filter,
        )
        if row is None:
            return None
        return from_online_cells(
            symbol=symbol,
            feature_group=feature_group,
            feature_version=feature_version,
            cells=row.cells,
        )

    def read_latest_many(
        self,
        symbols: Iterable[str],
        *,
        feature_group: str = FEATURE_GROUP_MARKET_MICROSTRUCTURE,
        feature_version: int = FEATURE_VERSION,
    ) -> dict[str, FeatureRecord | None]:
        """Return each symbol's newest record (None if nothing was written).

        All rows come back in one Bigtable request, so a watchlist costs one round
        trip instead of one per symbol.

        Raises:
            ValueError: If a symbol or the group contains "#", or a row was not
                written by this store.
        """
        wanted = list(dict.fromkeys(symbol.upper() for symbol in symbols))
        if self._row_set_factory is None:
            return {
                symbol: self.read_latest(
                    symbol, feature_group=feature_group, feature_version=feature_version
                )
                for symbol in wanted
            }
        keys = {
            build_row_key(
                symbol=symbol,
                feature_group=feature_group,
                feature_version=feature_version,
            ): symbol
            for symbol in wanted
        }
        row_set = self._row_set_factory()
        for key in keys:
            row_set.add_row_key(key)
        results: dict[str, FeatureRecord | None] = dict.fromkeys(wanted)
        for row in self._table.read_rows(row_set=row_set, filter_=self._latest_filter):
            symbol = keys[row.row_key]
            results[symbol] = from_online_cells(
                symbol=symbol,
                feature_group=feature_group,
                feature_version=feature_version,
                cells=row.cells,
            )
        return results
