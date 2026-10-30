"""Tests for the history store and its settings, using a fake BigQuery client."""

from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest

from features.registry import build_feature_record
from ingestion.models import TradeEvent
from storage.bigquery_store import (
    INSERT_BATCH_ROWS,
    BigQueryHistoryStore,
    BigQueryInsertError,
)
from storage.bigquery_tables import FeatureColumn
from storage.settings import BigQuerySettings, load_bigquery_settings
from streaming.serialization import MarketEventEnvelope

T0 = datetime(2026, 8, 31, 14, 30, tzinfo=UTC)
SETTINGS = BigQuerySettings(project="my-project", dataset="bullseye")
RAW_TABLE = "my-project.bullseye.market_events"
FEATURE_TABLE = "my-project.bullseye.market_microstructure"
GROUP = "market_microstructure"


class FakeJob:
    def __init__(self, error: Exception | None) -> None:
        self._error = error

    def result(self) -> None:
        if self._error:
            raise self._error


class FakeClient:
    def __init__(self, *, insert_errors=None, query_error=None) -> None:
        self.queries: list[str] = []
        self.inserts: list[tuple[str, list[dict], list[str]]] = []
        # One response per insert call; calls beyond these succeed.
        self._insert_errors = list(insert_errors or [])
        self._query_error = query_error

    def query(self, query: str) -> FakeJob:
        self.queries.append(query)
        return FakeJob(self._query_error)

    def insert_rows_json(self, table, json_rows, *, row_ids):
        self.inserts.append((table, list(json_rows), list(row_ids)))
        return self._insert_errors.pop(0) if self._insert_errors else []


def make_envelopes(count: int) -> list[MarketEventEnvelope]:
    return [
        MarketEventEnvelope(
            event=TradeEvent(
                symbol="AAPL",
                price=Decimal("100"),
                size=1,
                event_time=T0 + timedelta(seconds=i),
                provider="alpaca",
            ),
            event_id=f"event-{i}",
            ingested_at=T0,
            schema_version=1,
        )
        for i in range(count)
    ]


def make_record(group: str = GROUP):
    return build_feature_record(
        symbol="AAPL",
        values={"volume": 5},
        feature_timestamp=T0,
        computed_at=T0,
        feature_group=group,
    )


class TestEnsureTables:
    def test_creates_the_raw_events_table_in_the_configured_dataset(self):
        client = FakeClient()

        BigQueryHistoryStore(client, SETTINGS).ensure_raw_events_table()

        [ddl] = client.queries
        assert f"CREATE TABLE IF NOT EXISTS `{RAW_TABLE}`" in ddl

    def test_creates_one_table_per_feature_group(self):
        client = FakeClient()

        BigQueryHistoryStore(client, SETTINGS).ensure_feature_table(
            GROUP, [FeatureColumn("volume", "INT64")]
        )

        [ddl] = client.queries
        assert f"CREATE TABLE IF NOT EXISTS `{FEATURE_TABLE}`" in ddl
        assert "`volume` INT64" in ddl

    def test_a_failed_job_is_raised(self):
        client = FakeClient(query_error=RuntimeError("dataset not found"))

        with pytest.raises(RuntimeError, match="dataset not found"):
            BigQueryHistoryStore(client, SETTINGS).ensure_raw_events_table()

    def test_rejects_a_feature_group_that_is_not_a_plain_name(self):
        store = BigQueryHistoryStore(FakeClient(), SETTINGS)

        with pytest.raises(ValueError, match="Invalid table"):
            store.ensure_feature_table("bad`name", [FeatureColumn("v", "INT64")])


class TestWriteRawEvents:
    def test_writes_rows_with_their_event_ids(self):
        client = FakeClient()

        written = BigQueryHistoryStore(client, SETTINGS).write_raw_events(
            make_envelopes(2)
        )

        assert written == 2
        [(table, rows, row_ids)] = client.inserts
        assert table == RAW_TABLE
        assert row_ids == ["event-0", "event-1"]
        assert [row["event_id"] for row in rows] == row_ids

    def test_splits_large_writes_into_batches(self):
        client = FakeClient()
        count = INSERT_BATCH_ROWS * 2 + 1

        written = BigQueryHistoryStore(client, SETTINGS).write_raw_events(
            make_envelopes(count)
        )

        assert written == count
        sizes = [len(rows) for _, rows, _ in client.inserts]
        assert sizes == [INSERT_BATCH_ROWS, INSERT_BATCH_ROWS, 1]

    def test_nothing_to_write_makes_no_call(self):
        client = FakeClient()

        assert BigQueryHistoryStore(client, SETTINGS).write_raw_events([]) == 0
        assert client.inserts == []

    def test_refused_rows_raise_and_stop_later_batches(self):
        errors = [{"index": 0, "errors": [{"reason": "invalid"}]}]
        client = FakeClient(insert_errors=[[], errors])
        store = BigQueryHistoryStore(client, SETTINGS)

        with pytest.raises(BigQueryInsertError) as caught:
            store.write_raw_events(make_envelopes(INSERT_BATCH_ROWS * 3))

        assert caught.value.table == RAW_TABLE
        assert caught.value.errors == errors
        assert len(client.inserts) == 2

    def test_a_retry_reuses_the_same_row_ids(self):
        client = FakeClient()
        store = BigQueryHistoryStore(client, SETTINGS)
        envelopes = make_envelopes(3)

        store.write_raw_events(envelopes)
        store.write_raw_events(envelopes)

        assert client.inserts[0][2] == client.inserts[1][2]


class TestWriteFeatures:
    def test_writes_to_the_group_table(self):
        client = FakeClient()

        written = BigQueryHistoryStore(client, SETTINGS).write_features(
            GROUP, [make_record()]
        )

        assert written == 1
        [(table, [row], _)] = client.inserts
        assert table == FEATURE_TABLE
        assert row["symbol"] == "AAPL"
        assert row["volume"] == 5

    def test_refuses_a_record_of_another_group_without_writing_it(self):
        client = FakeClient()
        store = BigQueryHistoryStore(client, SETTINGS)

        with pytest.raises(ValueError, match="other_group"):
            store.write_features(GROUP, [make_record(group="other_group")])

        assert client.inserts == []


class TestSettings:
    def test_reads_both_variables(self, tmp_path, monkeypatch):
        monkeypatch.setenv("BIGQUERY_PROJECT", " my-project ")
        monkeypatch.setenv("BIGQUERY_DATASET", "bullseye")

        settings = load_bigquery_settings(tmp_path / "missing.env")

        assert settings == SETTINGS

    def test_reads_a_env_file(self, tmp_path, monkeypatch):
        monkeypatch.delenv("BIGQUERY_PROJECT", raising=False)
        monkeypatch.delenv("BIGQUERY_DATASET", raising=False)
        env_file = tmp_path / ".env"
        env_file.write_text("BIGQUERY_PROJECT=my-project\nBIGQUERY_DATASET=bullseye\n")

        assert load_bigquery_settings(env_file) == SETTINGS

    def test_names_every_missing_variable(self, tmp_path, monkeypatch):
        monkeypatch.delenv("BIGQUERY_PROJECT", raising=False)
        monkeypatch.setenv("BIGQUERY_DATASET", "  ")

        with pytest.raises(ValueError) as caught:
            load_bigquery_settings(tmp_path / "missing.env")

        assert "BIGQUERY_PROJECT" in str(caught.value)
        assert "BIGQUERY_DATASET" in str(caught.value)
