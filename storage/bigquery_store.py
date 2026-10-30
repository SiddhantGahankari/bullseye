"""Creates the history tables and appends raw events and features to them.

google-cloud-bigquery is an optional dependency (``uv sync --group bigquery``), so it
is imported inside create_bigquery_client. The store takes any client with the same
two methods, which is how the tests run without BigQuery.
"""

from collections.abc import Iterable, Sequence
from itertools import islice
from typing import TYPE_CHECKING, Any, Protocol

from features.registry.records import FeatureRecord
from storage.bigquery_tables import (
    RAW_EVENTS_TABLE,
    FeatureColumn,
    HistoryRow,
    build_feature_table_ddl,
    build_raw_events_ddl,
    table_path,
    to_feature_row,
    to_raw_event_row,
)
from storage.settings import BigQuerySettings
from streaming.serialization import MarketEventEnvelope

if TYPE_CHECKING:
    from google.cloud.bigquery import Client

# Google's recommended starting batch size for streaming inserts.
INSERT_BATCH_ROWS = 500


class BigQueryClient(Protocol):
    """The parts of google.cloud.bigquery.Client that the store uses."""

    def query(self, query: str) -> Any: ...

    def insert_rows_json(
        self, table: str, json_rows: Sequence[dict[str, Any]], *, row_ids: list[str]
    ) -> Sequence[dict[str, Any]]: ...


class BigQueryInsertError(Exception):
    """BigQuery refused rows, such as for a column the table does not have.

    Batches before the failed one have already been written. Writing the same rows
    again is safe for transient causes, because their row_ids stay the same.

    Attributes:
        table: The table being written.
        errors: BigQuery's description of each refused row.
    """

    def __init__(self, table: str, errors: Sequence[dict[str, Any]]) -> None:
        super().__init__(f"BigQuery refused {len(errors)} row(s) for {table}: {errors}")
        self.table = table
        self.errors = errors


def create_bigquery_client(settings: BigQuerySettings) -> "Client":
    """Create a client using Application Default Credentials.

    Raises:
        ImportError: If google-cloud-bigquery is not installed.
    """
    from google.cloud.bigquery import Client

    return Client(project=settings.project)


class BigQueryHistoryStore:
    """Appends raw events and feature records to their partitioned tables."""

    def __init__(self, client: BigQueryClient, settings: BigQuerySettings) -> None:
        self._client = client
        self._settings = settings

    def _table(self, name: str) -> str:
        return table_path(
            project=self._settings.project, dataset=self._settings.dataset, table=name
        )

    def _run_ddl(self, ddl: str) -> None:
        # result() waits for the job and raises if it failed.
        self._client.query(ddl).result()

    def _append(self, table: str, rows: Iterable[HistoryRow]) -> int:
        written = 0
        remaining = iter(rows)
        while batch := list(islice(remaining, INSERT_BATCH_ROWS)):
            errors = self._client.insert_rows_json(
                table,
                [row.values for row in batch],
                row_ids=[row.row_id for row in batch],
            )
            if errors:
                raise BigQueryInsertError(table, errors)
            written += len(batch)
        return written

    def ensure_raw_events_table(self) -> None:
        """Create the raw events table if it does not exist."""
        self._run_ddl(build_raw_events_ddl(self._table(RAW_EVENTS_TABLE)))

    def ensure_feature_table(
        self, feature_group: str, columns: list[FeatureColumn]
    ) -> None:
        """Create a feature group's table if it does not exist.

        Raises:
            ValueError: If there are no columns or the group is not a valid name.
        """
        self._run_ddl(build_feature_table_ddl(self._table(feature_group), columns))

    def write_raw_events(self, envelopes: Iterable[MarketEventEnvelope]) -> int:
        """Append decoded events and return how many were written.

        Raises:
            BigQueryInsertError: If BigQuery refuses a batch.
        """
        table = self._table(RAW_EVENTS_TABLE)
        return self._append(table, map(to_raw_event_row, envelopes))

    def write_features(
        self, feature_group: str, records: Iterable[FeatureRecord]
    ) -> int:
        """Append one group's feature records and return how many were written.

        Raises:
            BigQueryInsertError: If BigQuery refuses a batch.
            ValueError: If a record belongs to another group, which would otherwise
                put its values in the wrong table.
        """

        def to_checked_row(record: FeatureRecord) -> HistoryRow:
            if record.feature_group != feature_group:
                raise ValueError(
                    f"Record of group {record.feature_group!r} "
                    f"written to {feature_group!r}"
                )
            return to_feature_row(record)

        return self._append(self._table(feature_group), map(to_checked_row, records))
