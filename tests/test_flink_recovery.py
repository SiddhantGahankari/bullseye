"""Tests for Flink dead-letter routing of late and rejected events (no PyFlink)."""

from datetime import UTC, datetime, timedelta
from decimal import Decimal
from unittest.mock import MagicMock

from ingestion.models import TradeEvent
from processing.decoding import RejectedRow
from processing.recovery import DeadLetterSinkLogic, format_dlt_payload
from streaming.serialization import MarketEventEnvelope

EVENT_TIME = datetime(2026, 8, 31, 14, 30, 0, 123456, tzinfo=UTC)


def make_envelope(symbol: str = "AAPL") -> MarketEventEnvelope:
    trade = TradeEvent(
        symbol=symbol,
        price=Decimal("150.00"),
        size=100,
        event_time=EVENT_TIME,
        provider="alpaca",
    )
    return MarketEventEnvelope(
        event=trade,
        event_id="test-event-uuid-123",
        ingested_at=EVENT_TIME + timedelta(milliseconds=1),
        schema_version=1,
    )


class TestFormatDltPayload:
    def test_format_rejected_row(self):
        rejected = RejectedRow(
            fields={"symbol": "BAD", "event_id": "err-1"},
            reason="Invalid schema_version: 99",
        )
        payload, reason, provider = format_dlt_payload(
            rejected, source_label="rejected"
        )

        assert payload == {"symbol": "BAD", "event_id": "err-1"}
        assert "Invalid schema_version: 99" in reason
        assert provider == "flink"

    def test_format_late_envelope(self):
        envelope = make_envelope("AAPL")
        payload, reason, provider = format_dlt_payload(
            envelope, source_label="late-sorter"
        )

        assert payload["symbol"] == "AAPL"
        assert payload["event_id"] == "test-event-uuid-123"
        assert "late-sorter: arrived behind watermark" in reason
        assert provider == "alpaca"


class TestDeadLetterSinkLogic:
    def test_routes_rejected_row_to_publisher(self):
        rejected = RejectedRow(
            fields={"symbol": "BAD", "event_id": "err-1"},
            reason="Corrupted payload",
        )
        mock_publisher = MagicMock()
        logic = DeadLetterSinkLogic(
            bootstrap_servers="localhost:9092",
            dlt_topic="market-events-dlt",
            source_label="rejected",
            publisher=mock_publisher,
        )

        logic.handle_record(rejected)

        mock_publisher.publish.assert_called_once()
        _, kwargs = mock_publisher.publish.call_args
        assert kwargs["raw_payload"] == {"symbol": "BAD", "event_id": "err-1"}
        assert "Corrupted payload" in kwargs["reason"]
        assert kwargs["provider"] == "flink"

    def test_routes_late_envelope_to_publisher(self):
        envelope = make_envelope("MSFT")
        mock_publisher = MagicMock()
        logic = DeadLetterSinkLogic(
            bootstrap_servers="localhost:9092",
            dlt_topic="market-events-dlt",
            source_label="too-late-tumbling_1m",
            publisher=mock_publisher,
        )

        logic.handle_record(envelope)

        mock_publisher.publish.assert_called_once()
        _, kwargs = mock_publisher.publish.call_args
        assert kwargs["raw_payload"]["symbol"] == "MSFT"
        assert "too-late-tumbling_1m" in kwargs["reason"]
        assert kwargs["provider"] == "alpaca"

    def test_handles_publish_failure_gracefully_with_logging(self, caplog):
        envelope = make_envelope("AAPL")
        mock_publisher = MagicMock()
        mock_publisher.publish.side_effect = RuntimeError("Kafka broker unavailable")
        logic = DeadLetterSinkLogic(
            bootstrap_servers="localhost:9092",
            dlt_topic="market-events-dlt",
            source_label="late",
            publisher=mock_publisher,
        )

        # Must not raise and must log the failure
        logic.handle_record(envelope)
        assert any(
            "Failed to route item to DLT" in record.message for record in caplog.records
        )

    def test_flushes_publisher_on_close(self):
        mock_publisher = MagicMock()
        logic = DeadLetterSinkLogic(
            bootstrap_servers="localhost:9092",
            dlt_topic="market-events-dlt",
            publisher=mock_publisher,
        )

        logic.close()
        mock_publisher.flush.assert_called_once()
        assert logic._publisher is None
