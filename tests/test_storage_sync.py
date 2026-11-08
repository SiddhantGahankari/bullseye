"""Tests for dual-store writing and reconciliation between Bigtable and BigQuery."""

import asyncio
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from unittest.mock import MagicMock

import pytest

from features.registry.records import (
    FEATURE_GROUP_MARKET_MICROSTRUCTURE,
    FeatureRecord,
    build_feature_record,
    with_available_at,
)
from storage.bigquery_store import BigQueryHistoryStore, BigQueryInsertError
from storage.bigtable_store import BigtableWriteError, OnlineFeatureStore
from storage.reconciliation import (
    StorageReconciler,
    compare_records,
)
from storage.sync import DualFeatureStoreWriter

WINDOW_END = datetime(2026, 8, 31, 14, 30, tzinfo=UTC)
COMPUTED_AT = WINDOW_END + timedelta(seconds=2)
BT_CONFIRM_TIME = COMPUTED_AT + timedelta(milliseconds=45)


def make_record(symbol: str = "AAPL", **overrides) -> FeatureRecord:
    values = {"vwap": Decimal("150.25"), "volume": 500, "spread": Decimal("0.05")}
    return build_feature_record(
        symbol=symbol,
        values={**values, **overrides.get("values", {})},
        feature_timestamp=overrides.get("feature_timestamp", WINDOW_END),
        computed_at=overrides.get("computed_at", COMPUTED_AT),
    )


class TestDualFeatureStoreWriter:
    def test_successful_dual_write(self):
        record = make_record("AAPL")
        confirmed_record = with_available_at(record, BT_CONFIRM_TIME)

        mock_bt = MagicMock(spec=OnlineFeatureStore)
        mock_bt.write.return_value = [confirmed_record]

        mock_bq = MagicMock(spec=BigQueryHistoryStore)
        mock_bq.write_features.return_value = 1

        writer = DualFeatureStoreWriter(mock_bt, mock_bq)
        result = writer.write_sync([record])

        # 1. Assert Bigtable called first
        mock_bt.write.assert_called_once_with([record])

        # 2. Assert BigQuery called with exact confirmed record carrying available_at
        mock_bq.write_features.assert_called_once_with(
            FEATURE_GROUP_MARKET_MICROSTRUCTURE, [confirmed_record]
        )
        assert result.written_records == [confirmed_record]
        assert result.written_records[0].available_at == BT_CONFIRM_TIME
        assert result.bigtable_count == 1
        assert result.bigquery_count == 1
        writer.close()

    def test_bigtable_failure_stops_bigquery_write(self):
        record = make_record("AAPL")
        mock_bt = MagicMock(spec=OnlineFeatureStore)
        mock_bt.write.side_effect = BigtableWriteError(
            failed=[(record, "Bigtable timeout")],
            written=[],
        )
        mock_bq = MagicMock(spec=BigQueryHistoryStore)

        writer = DualFeatureStoreWriter(mock_bt, mock_bq)

        with pytest.raises(BigtableWriteError) as exc_info:
            writer.write_sync([record])

        assert len(exc_info.value.failed) == 1
        # BigQuery must NOT be called if Bigtable confirmed nothing
        mock_bq.write_features.assert_not_called()
        writer.close()

    def test_partial_bigtable_success_writes_confirmed_to_bigquery(self):
        rec1 = make_record("AAPL")
        rec2 = make_record("MSFT")
        confirmed_rec1 = with_available_at(rec1, BT_CONFIRM_TIME)

        mock_bt = MagicMock(spec=OnlineFeatureStore)
        # AAPL succeeded, MSFT failed
        mock_bt.write.side_effect = BigtableWriteError(
            failed=[(rec2, "Quota exceeded")],
            written=[confirmed_rec1],
        )

        mock_bq = MagicMock(spec=BigQueryHistoryStore)
        mock_bq.write_features.return_value = 1

        writer = DualFeatureStoreWriter(mock_bt, mock_bq)

        # Still raises BigtableWriteError so caller knows of partial failure,
        # but confirmed_rec1 MUST have been written to BigQuery
        with pytest.raises(BigtableWriteError) as exc_info:
            writer.write_sync([rec1, rec2])

        assert exc_info.value.written == [confirmed_rec1]
        assert exc_info.value.failed == [(rec2, "Quota exceeded")]
        mock_bq.write_features.assert_called_once_with(
            FEATURE_GROUP_MARKET_MICROSTRUCTURE, [confirmed_rec1]
        )
        writer.close()

    def test_bigquery_retry_and_eventual_success(self):
        record = make_record("AAPL")
        confirmed = with_available_at(record, BT_CONFIRM_TIME)

        mock_bt = MagicMock(spec=OnlineFeatureStore)
        mock_bt.write.return_value = [confirmed]

        mock_bq = MagicMock(spec=BigQueryHistoryStore)
        # Fail first attempt with BigQueryInsertError, succeed on second
        mock_bq.write_features.side_effect = [
            BigQueryInsertError(
                "market_microstructure", [{"message": "rateLimitExceeded"}]
            ),
            1,
        ]

        writer = DualFeatureStoreWriter(mock_bt, mock_bq, max_retries=2)
        result = writer.write_sync([record])

        assert mock_bq.write_features.call_count == 2
        assert result.bigquery_count == 1
        writer.close()

    def test_bigquery_exhausted_retries_raises_insert_error(self):
        record = make_record("AAPL")
        confirmed = with_available_at(record, BT_CONFIRM_TIME)

        mock_bt = MagicMock(spec=OnlineFeatureStore)
        mock_bt.write.return_value = [confirmed]

        mock_bq = MagicMock(spec=BigQueryHistoryStore)
        mock_bq.write_features.side_effect = BigQueryInsertError(
            "market_microstructure", [{"message": "persistent error"}]
        )

        writer = DualFeatureStoreWriter(mock_bt, mock_bq, max_retries=3)

        with pytest.raises(BigQueryInsertError):
            writer.write_sync([record])

        assert mock_bq.write_features.call_count == 3
        writer.close()

    def test_async_writer_does_not_block_event_loop(self):
        record = make_record("AAPL")
        confirmed = with_available_at(record, BT_CONFIRM_TIME)

        mock_bt = MagicMock(spec=OnlineFeatureStore)
        mock_bt.write.return_value = [confirmed]

        mock_bq = MagicMock(spec=BigQueryHistoryStore)
        mock_bq.write_features.return_value = 1

        writer = DualFeatureStoreWriter(mock_bt, mock_bq)

        result = asyncio.run(writer.write_async([record]))

        assert result.bigtable_count == 1
        assert result.bigquery_count == 1
        assert result.written_records == [confirmed]
        writer.close()


class TestReconciliation:
    def test_consistent_records_report_no_discrepancies(self):
        rec = with_available_at(make_record("AAPL"), BT_CONFIRM_TIME)
        diffs = compare_records("AAPL", rec, rec)
        assert len(diffs) == 0

    def test_missing_in_bigquery(self):
        rec = with_available_at(make_record("AAPL"), BT_CONFIRM_TIME)
        diffs = compare_records("AAPL", rec, None)
        assert len(diffs) == 1
        assert diffs[0].kind == "missing_in_bigquery"
        assert diffs[0].symbol == "AAPL"

    def test_missing_in_bigtable(self):
        rec = with_available_at(make_record("MSFT"), BT_CONFIRM_TIME)
        diffs = compare_records("MSFT", None, rec)
        assert len(diffs) == 1
        assert diffs[0].kind == "missing_in_bigtable"
        assert diffs[0].symbol == "MSFT"

    def test_value_and_timestamp_discrepancies(self):
        rec_bt = with_available_at(
            make_record("AAPL", values={"vwap": Decimal("150.00")}), BT_CONFIRM_TIME
        )
        rec_bq = with_available_at(
            make_record("AAPL", values={"vwap": Decimal("155.00")}),
            BT_CONFIRM_TIME + timedelta(seconds=1),
        )

        diffs = compare_records("AAPL", rec_bt, rec_bq)
        assert len(diffs) == 2
        kinds = {d.kind for d in diffs}
        assert kinds == {"timestamp_mismatch", "value_mismatch"}

    def test_storage_reconciler_batch(self):
        rec_aapl = with_available_at(make_record("AAPL"), BT_CONFIRM_TIME)
        rec_msft = with_available_at(make_record("MSFT"), BT_CONFIRM_TIME)

        mock_bt = MagicMock(spec=OnlineFeatureStore)
        # Bigtable has AAPL and MSFT
        mock_bt.read_latest.side_effect = lambda symbol, **kw: (
            rec_aapl if symbol == "AAPL" else rec_msft
        )

        mock_bq = MagicMock(spec=BigQueryHistoryStore)
        reconciler = StorageReconciler(mock_bt, mock_bq)

        # BigQuery has AAPL matched, but MSFT is missing in BQ
        report = reconciler.reconcile_symbols(
            {
                "AAPL": rec_aapl,
                "MSFT": None,
            }
        )

        assert report.symbols_checked == 2
        assert report.matched_count == 1
        assert len(report.discrepancies) == 1
        assert report.discrepancies[0].symbol == "MSFT"
        assert report.discrepancies[0].kind == "missing_in_bigquery"
        assert not report.is_consistent
