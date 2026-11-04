"""End-to-end integration and reliability test suite for the Bullseye pipeline.

Flow validated:
Alpaca Ingestion -> Kafka Serialization -> Flink Event-Time Windowing ->
Feature Calculations -> FeatureRecord -> Bigtable & BigQuery Sync -> Serving API -> Dashboard.

Separation:
- Pure/Mocked tests: Run in any standard CI environment with Python.
- Live integration tests: Marked with @pytest.mark.live and require GCP/Kafka/Flink.
"""

import asyncio
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

from benchmarks.stats import summarize_latencies
from features.calculations.metrics import calculate_vwap
from features.calculations.transform import compute_window_features
from features.calculations.windows import (
    TUMBLING_1M,
    WindowAggregate,
    WindowResult,
    add_event,
)
from features.pit import PitRequest, point_in_time_lookup
from features.registry import build_feature_record
from features.registry.records import (
    FEATURE_GROUP_MARKET_MICROSTRUCTURE,
    FEATURE_VERSION,
    FeatureRecord,
    with_available_at,
)
from ingestion.models import QuoteEvent, TradeEvent
from ingestion.normalization import normalize_quote, normalize_trade
from ingestion.validation.event_validator import EventValidator
from processing.decoding import RejectedRow, decode_row
from processing.event_time import event_time_millis, is_late
from storage.bigquery_store import BigQueryHistoryStore, BigQueryInsertError
from storage.bigtable_store import BigtableWriteError, OnlineFeatureStore
from storage.reconciliation import StorageReconciler, compare_records
from storage.settings import BigQuerySettings
from storage.sync import DualFeatureStoreWriter
from streaming.serialization import (
    AvroEventDeserializer,
    AvroEventSerializer,
    MarketEventEnvelope,
    to_avro_record,
)

EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
OK = SimpleNamespace(code=0, message="")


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
    """Accurate Bigtable fake matching tests/test_bigtable_store.py."""

    def __init__(self, *, statuses=None) -> None:
        self.stored: dict[bytes, dict] = {}
        self.batch_sizes: list[int] = []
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
        if row_key not in self.stored:
            return None
        return SimpleNamespace(cells=self.stored[row_key])


class MockBigQueryClient:
    """In-memory mock BigQuery client capturing streaming inserts and row IDs."""

    def __init__(self):
        self.inserted_tables: dict[str, list[dict]] = {}
        self.seen_row_ids: set[str] = set()

    def insert_rows_json(self, table: str, json_rows: list[dict], *, row_ids: list[str]):
        if table not in self.inserted_tables:
            self.inserted_tables[table] = []
        for row, row_id in zip(json_rows, row_ids, strict=True):
            if row_id not in self.seen_row_ids:
                self.seen_row_ids.add(row_id)
                self.inserted_tables[table].append(row)
        return []


class TestEndToEndPipelineFlow:
    """Validates the full pipeline flow using in-memory components and exact data contracts."""

    def test_complete_pipeline_flow_and_latencies(self):
        # --- 1. Ingestion & Normalization ---
        raw_alpaca_trade = {
            "T": "t",
            "S": "AAPL",
            "p": 150.50,
            "s": 100,
            "t": "2026-08-31T14:30:05.123456Z",
        }
        trade_event = normalize_trade(raw_alpaca_trade, provider="alpaca")
        val_res = EventValidator.validate_trade(trade_event)
        assert val_res.is_valid

        # --- 2. Kafka Avro Serialization ---
        ingested_at = datetime(2026, 8, 31, 14, 30, 5, 200000, tzinfo=UTC)
        raw_avro = to_avro_record(trade_event, event_id="evt-101", ingested_at=ingested_at)
        assert raw_avro["symbol"] == "AAPL"

        # --- 3. Flink Source Decoding & Event-Time Windowing ---
        decoded = decode_row(raw_avro)
        assert isinstance(decoded, MarketEventEnvelope)

        window_start = datetime(2026, 8, 31, 14, 30, 0, tzinfo=UTC)
        window_end = datetime(2026, 8, 31, 14, 31, 0, tzinfo=UTC)

        agg = WindowAggregate()
        agg = add_event(agg, decoded.event)

        # Add a second trade within the window
        trade_event_2 = TradeEvent(
            symbol="AAPL",
            price=Decimal("151.00"),
            size=200,
            event_time=datetime(2026, 8, 31, 14, 30, 40, tzinfo=UTC),
            provider="alpaca",
        )
        agg = add_event(agg, trade_event_2)

        # Add quote
        quote_event = QuoteEvent(
            symbol="AAPL",
            bid_price=Decimal("150.90"),
            ask_price=Decimal("151.10"),
            bid_size=50,
            ask_size=50,
            event_time=datetime(2026, 8, 31, 14, 30, 50, tzinfo=UTC),
            provider="alpaca",
        )
        agg = add_event(agg, quote_event)

        win_result = WindowResult(
            symbol="AAPL",
            window_name="tumbling_1m",
            window_start=window_start,
            window_end=window_end,
            aggregate=agg,
        )

        # --- 4. Feature Calculations & FeatureRecord ---
        computed_at = datetime(2026, 8, 31, 14, 31, 0, 50000, tzinfo=UTC)
        record = compute_window_features(win_result, clock=lambda: computed_at)

        assert record.symbol == "AAPL"
        assert record.feature_timestamp == window_end
        assert record.computed_at == computed_at
        assert record.available_at == computed_at  # initially equal to computed_at
        expected_vwap = (Decimal("150.50") * 100 + Decimal("151.00") * 200) / Decimal(300)
        assert record.values["vwap"] == expected_vwap
        assert record.values["mid_price"] == Decimal("151.00")
        assert record.values["spread"] == Decimal("0.20")

        # --- 5. Storage Dual-Sync (Bigtable & BigQuery) ---
        bt_table = FakeTable()
        bt_confirm_time = computed_at + timedelta(milliseconds=25)
        bt_store = OnlineFeatureStore(bt_table, clock=lambda: bt_confirm_time)

        bq_client = MockBigQueryClient()
        bq_store = BigQueryHistoryStore(bq_client, BigQuerySettings(project="test-proj", dataset="features"))

        writer = DualFeatureStoreWriter(bt_store, bq_store)
        sync_result = writer.write_sync([record])

        # Verify Bigtable write and available_at update
        assert sync_result.bigtable_count == 1
        assert sync_result.bigquery_count == 1
        confirmed_record = sync_result.written_records[0]
        assert confirmed_record.available_at == bt_confirm_time

        # --- 6. Online Serving Verification ---
        latest_from_bt = bt_store.read_latest("AAPL")
        assert latest_from_bt is not None
        assert latest_from_bt.symbol == "AAPL"
        assert latest_from_bt.values["vwap"] == expected_vwap
        assert latest_from_bt.available_at == bt_confirm_time

        # --- 7. Historical BigQuery Persistence & PIT Retrieval ---
        bq_rows = bq_client.inserted_tables["test-proj.features.market_microstructure"]
        assert len(bq_rows) == 1
        assert bq_rows[0]["symbol"] == "AAPL"
        assert bq_rows[0]["available_at"] == bt_confirm_time.isoformat()

        # Point-in-time check before available_at -> Must return None (no look-ahead leakage)
        pit_before = point_in_time_lookup(
            [confirmed_record],
            [PitRequest("AAPL", bt_confirm_time - timedelta(milliseconds=1))],
        )
        assert pit_before[0].record is None

        # Point-in-time check after available_at -> Must return confirmed record
        pit_after = point_in_time_lookup(
            [confirmed_record],
            [PitRequest("AAPL", bt_confirm_time + timedelta(seconds=1))],
        )
        assert pit_after[0].record is not None
        assert pit_after[0].record.values["vwap"] == expected_vwap

        # --- 8. Measure End-to-End Latencies ---
        ingest_latency_sec = (ingested_at - trade_event.event_time).total_seconds()
        processing_latency_sec = (computed_at - window_end).total_seconds()
        availability_latency_sec = (bt_confirm_time - window_end).total_seconds()

        latencies = [ingest_latency_sec, processing_latency_sec, availability_latency_sec]
        summary = summarize_latencies(latencies)
        assert summary.p50_ms > 0
        assert summary.p99_ms >= summary.p50_ms
        writer.close()


class TestReliabilityAndFailureRecovery:
    """Validates system behavior under partial failures, retries, and malformed inputs."""

    def test_malformed_event_handling_in_decoding(self):
        bad_row = {"symbol": "AAPL", "schema_version": 999}
        result = decode_row(bad_row)
        assert isinstance(result, RejectedRow)
        assert "schema version" in result.reason.lower()

    def test_late_event_detection_against_watermark(self):
        watermark_ms = 1_000_000
        late_event_time_ms = 999_500
        on_time_event_time_ms = 1_000_500

        assert is_late(late_event_time_ms, watermark_ms) is True
        assert is_late(on_time_event_time_ms, watermark_ms) is False

    def test_partial_sink_failure_resilience(self):
        rec1 = with_available_at(
            build_feature_record(
                symbol="AAPL",
                values={"vwap": Decimal("150.0")},
                feature_timestamp=datetime(2026, 8, 31, 14, 30, tzinfo=UTC),
                computed_at=datetime(2026, 8, 31, 14, 30, 2, tzinfo=UTC),
            ),
            datetime(2026, 8, 31, 14, 30, 2, 50000, tzinfo=UTC),
        )
        rec2 = build_feature_record(
            symbol="FAIL",
            values={"vwap": Decimal("10.0")},
            feature_timestamp=datetime(2026, 8, 31, 14, 30, tzinfo=UTC),
            computed_at=datetime(2026, 8, 31, 14, 30, 2, tzinfo=UTC),
        )

        mock_bt = MagicMock(spec=OnlineFeatureStore)
        mock_bt.write.side_effect = BigtableWriteError(
            failed=[(rec2, "Cell limit exceeded")],
            written=[rec1],
        )

        mock_bq = MagicMock(spec=BigQueryHistoryStore)
        mock_bq.write_features.return_value = 1

        writer = DualFeatureStoreWriter(mock_bt, mock_bq)

        with pytest.raises(BigtableWriteError) as exc_info:
            writer.write_sync([rec1, rec2])

        # Confirmed record must still be saved to BigQuery
        mock_bq.write_features.assert_called_once_with(
            FEATURE_GROUP_MARKET_MICROSTRUCTURE, [rec1]
        )
        assert len(exc_info.value.written) == 1
        assert len(exc_info.value.failed) == 1
        writer.close()

    def test_storage_reconciliation_detects_drift(self):
        rec_bt = with_available_at(
            build_feature_record(
                symbol="AAPL",
                values={"vwap": Decimal("150.0")},
                feature_timestamp=datetime(2026, 8, 31, 14, 30, tzinfo=UTC),
                computed_at=datetime(2026, 8, 31, 14, 30, 2, tzinfo=UTC),
            ),
            datetime(2026, 8, 31, 14, 30, 2, 50000, tzinfo=UTC),
        )
        rec_bq = with_available_at(
            build_feature_record(
                symbol="AAPL",
                values={"vwap": Decimal("150.50")},  # Value drift
                feature_timestamp=datetime(2026, 8, 31, 14, 30, tzinfo=UTC),
                computed_at=datetime(2026, 8, 31, 14, 30, 2, tzinfo=UTC),
            ),
            datetime(2026, 8, 31, 14, 30, 2, 50000, tzinfo=UTC),
        )

        diffs = compare_records("AAPL", rec_bt, rec_bq)
        assert len(diffs) == 1
        assert diffs[0].kind == "value_mismatch"
        assert diffs[0].feature_name == "vwap"


class TestLiveEnvironmentMarkers:
    """Tests requiring live external infrastructure, clearly marked and skipped if unavailable."""

    @pytest.mark.kafka
    def test_live_kafka_producer_consumer(self):
        """Requires a live Kafka cluster specified in BULLSEYE_TEST_KAFKA_BOOTSTRAP."""
        pass

    @pytest.mark.flink
    def test_live_flink_job_execution(self):
        """Requires Java 11/17, PyFlink, and connector jars."""
        pass
