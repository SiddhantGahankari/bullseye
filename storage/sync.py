"""Synchronous and asynchronous dual-store writing to Bigtable and BigQuery.

Semantics and Failure Handling:
1. Writes to Bigtable (OnlineFeatureStore) first. Bigtable confirms the write and the
   store stamps each record with `available_at` (the moment confirmation was received).
2. The exact confirmed records carrying `available_at` are then written to BigQuery
   (BigQueryHistoryStore). This ensures historical/PIT queries never see a value
   before it became visible in online serving.
3. Dual-writes are NOT atomic:
   - If Bigtable fails: BigtableWriteError is raised with partial successes/failures.
     Any records Bigtable did confirm are still forwarded to BigQuery so history remains
     consistent with what became readable. Unconfirmed records are not written to BigQuery.
   - If BigQuery fails after Bigtable succeeded: BigQueryInsertError is raised. Bigtable
     already has the newest values. BigQuery streaming inserts use deterministic
     `row_id`s, so retrying the write is idempotent and will not create duplicate rows.
"""

import asyncio
import logging
from collections.abc import Callable, Iterable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from typing import Any

from features.registry.records import FeatureRecord
from storage.bigquery_store import BigQueryHistoryStore, BigQueryInsertError
from storage.bigtable_store import BigtableWriteError, OnlineFeatureStore

logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class SyncResult:
    """Result of writing features to Bigtable and BigQuery.

    Attributes:
        written_records: Records confirmed by Bigtable with available_at set.
        bigtable_count: Number of records successfully written to Bigtable.
        bigquery_count: Number of records successfully appended to BigQuery.
        failed_records: Any records rejected by Bigtable with the reason.
    """

    written_records: list[FeatureRecord]
    bigtable_count: int
    bigquery_count: int
    failed_records: list[tuple[FeatureRecord, str]]


class DualFeatureStoreWriter:
    """Coordinates writing FeatureRecords to both online (Bigtable) and historical (BigQuery) stores."""

    def __init__(
        self,
        online_store: OnlineFeatureStore,
        history_store: BigQueryHistoryStore,
        *,
        max_retries: int = 3,
        retry_delay_seconds: float = 0.5,
        executor: ThreadPoolExecutor | None = None,
    ) -> None:
        self._online_store = online_store
        self._history_store = history_store
        self._max_retries = max_retries
        self._retry_delay_seconds = retry_delay_seconds
        self._executor = executor or ThreadPoolExecutor(max_workers=4, thread_name_prefix="bullseye-sync")

    def write_sync(
        self,
        records: Iterable[FeatureRecord],
        feature_group: str = "market_microstructure",
    ) -> SyncResult:
        """Synchronously write records to Bigtable, stamp available_at, and write to BigQuery.

        Uses retries for transient BigQuery failures with deterministic row deduplication.
        """
        record_list = list(records)
        if not record_list:
            return SyncResult(
                written_records=[],
                bigtable_count=0,
                bigquery_count=0,
                failed_records=[],
            )

        # 1. Write to Bigtable
        confirmed_records: list[FeatureRecord] = []
        failed_records: list[tuple[FeatureRecord, str]] = []
        try:
            confirmed_records = self._online_store.write(record_list)
        except BigtableWriteError as bt_err:
            logger.warning(
                "Partial failure writing to Bigtable: %d succeeded, %d failed",
                len(bt_err.written),
                len(bt_err.failed),
            )
            confirmed_records = bt_err.written
            failed_records = bt_err.failed

        if not confirmed_records:
            if failed_records:
                raise BigtableWriteError(failed_records, written=[])
            return SyncResult([], 0, 0, [])

        # 2. Write confirmed records to BigQuery with retry
        bq_written = 0
        last_bq_error: Exception | None = None
        for attempt in range(1, self._max_retries + 1):
            try:
                bq_written = self._history_store.write_features(
                    feature_group, confirmed_records
                )
                last_bq_error = None
                break
            except BigQueryInsertError as err:
                last_bq_error = err
                logger.warning(
                    "BigQuery streaming insert failed on attempt %d/%d: %s",
                    attempt,
                    self._max_retries,
                    err,
                )
            except Exception as err:
                last_bq_error = err
                logger.error("Unexpected error writing to BigQuery: %s", err)
                break

        if last_bq_error is not None:
            # Documented partial failure: Bigtable succeeded, BigQuery failed.
            logger.error(
                "Bigtable write succeeded for %d records, but BigQuery write failed after %d retries: %s",
                len(confirmed_records),
                self._max_retries,
                last_bq_error,
            )
            raise last_bq_error

        if failed_records:
            # Re-raise to alert caller of partial Bigtable failure, while records confirmed
            # by Bigtable were safely saved to BigQuery.
            raise BigtableWriteError(failed_records, confirmed_records)

        return SyncResult(
            written_records=confirmed_records,
            bigtable_count=len(confirmed_records),
            bigquery_count=bq_written,
            failed_records=[],
        )

    async def write_async(
        self,
        records: Iterable[FeatureRecord],
        feature_group: str = "market_microstructure",
    ) -> SyncResult:
        """Asynchronously offload dual-store writing to a worker pool, avoiding blocking Flink threads."""
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(
            self._executor,
            self.write_sync,
            records,
            feature_group,
        )

    def close(self) -> None:
        """Shut down the thread executor."""
        self._executor.shutdown(wait=True)
