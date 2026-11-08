"""Flink operators. Importing this module needs PyFlink."""

import logging
from typing import Any

from pyflink.common import Row, Types
from pyflink.common.watermark_strategy import TimestampAssigner
from pyflink.datastream import KeyedProcessFunction, OutputTag, ProcessFunction
from pyflink.datastream.functions import AggregateFunction, ProcessWindowFunction
from pyflink.datastream.state import MapStateDescriptor

from features.calculations.transform import compute_window_features
from features.calculations.windows import (
    WindowAggregate,
    WindowSpec,
    add_event,
    build_window_result,
    merge_aggregates,
)
from processing.decoding import RejectedRow, decode_row
from processing.event_time import event_time_millis, is_late
from processing.recovery import DeadLetterSinkLogic

logger = logging.getLogger(__name__)

REJECTED_TAG = OutputTag("rejected-market-events", Types.PICKLED_BYTE_ARRAY())
LATE_TAG = OutputTag("late-market-events", Types.PICKLED_BYTE_ARRAY())
TOO_LATE_FOR_WINDOW_TAG = OutputTag(
    "too-late-for-window-market-events", Types.PICKLED_BYTE_ARRAY()
)


class DecodeMarketEvents(ProcessFunction):
    """Emits a MarketEventEnvelope per row, and sends bad rows to REJECTED_TAG."""

    def process_element(self, value: Row, ctx: ProcessFunction.Context):
        result = decode_row(value.as_dict())
        if isinstance(result, RejectedRow):
            logger.warning(
                "Decoded rejected row: event_id=%s, reason=%s",
                result.event_id,
                result.reason,
            )
            yield REJECTED_TAG, result
        else:
            yield result


class EnvelopeTimestampAssigner(TimestampAssigner):
    """Uses an envelope's event_time, for streams that do not come from the source
    table, such as tests and replays."""

    def extract_timestamp(self, value, record_timestamp: int) -> int:
        return event_time_millis(value.event)


class EventTimeSorter(KeyedProcessFunction):
    """Emits each symbol's events in event-time order once the watermark passes.

    Events are buffered in keyed state by timestamp, which checkpoints include, and
    released by an event-time timer. Events with the same timestamp keep their
    arrival order. An event at or behind the watermark goes to LATE_TAG, because
    everything up to the watermark has already been emitted.
    """

    def open(self, runtime_context) -> None:
        self._buffer = runtime_context.get_map_state(
            MapStateDescriptor(
                "events-by-timestamp", Types.LONG(), Types.PICKLED_BYTE_ARRAY()
            )
        )

    def process_element(self, value, ctx: KeyedProcessFunction.Context):
        timestamp = ctx.timestamp()
        if is_late(timestamp, ctx.timer_service().current_watermark()):
            logger.warning(
                "Late event received behind watermark: symbol=%s, "
                "event_time_ms=%s, watermark_ms=%s",
                value.event.symbol,
                timestamp,
                ctx.timer_service().current_watermark(),
            )
            yield LATE_TAG, value
            return
        pending = self._buffer.get(timestamp) or []
        pending.append(value)
        self._buffer.put(timestamp, pending)
        ctx.timer_service().register_event_time_timer(timestamp)

    def on_timer(self, timestamp: int, ctx: KeyedProcessFunction.OnTimerContext):
        pending = self._buffer.get(timestamp)
        if pending:
            self._buffer.remove(timestamp)
            yield from pending


class MarketEventAggregate(AggregateFunction):
    """Folds a window's MarketEventEnvelopes into a WindowAggregate as they arrive.

    Keeping one small aggregate per window, rather than every event, is what makes
    overlapping sliding windows affordable.
    """

    def create_accumulator(self) -> WindowAggregate:
        return WindowAggregate()

    def add(self, value, accumulator: WindowAggregate) -> WindowAggregate:
        return add_event(accumulator, value.event)

    def get_result(self, accumulator: WindowAggregate) -> WindowAggregate:
        return accumulator

    def merge(self, acc_a: WindowAggregate, acc_b: WindowAggregate) -> WindowAggregate:
        return merge_aggregates(earlier=acc_a, later=acc_b)


class EmitWindowResult(ProcessWindowFunction):
    """Labels a window's aggregate with its symbol and bounds as a WindowResult."""

    def __init__(self, spec: WindowSpec) -> None:
        self._spec = spec

    def process(self, key: str, context: ProcessWindowFunction.Context, elements):
        window = context.window()
        for aggregate in elements:
            yield build_window_result(
                symbol=key,
                spec=self._spec,
                start_ms=window.start,
                end_ms=window.end,
                aggregate=aggregate,
            )


class DeadLetterSink(ProcessFunction):
    """Publishes late or rejected records to the Kafka dead-letter topic.

    A ProcessFunction rather than a SinkFunction: PyFlink's SinkFunction wraps a
    Java class and cannot be subclassed in Python. It emits nothing.
    """

    def __init__(
        self,
        bootstrap_servers: str,
        dlt_topic: str,
        source_label: str = "flink",
    ) -> None:
        self._bootstrap_servers = bootstrap_servers
        self._dlt_topic = dlt_topic
        self._source_label = source_label
        self._logic: DeadLetterSinkLogic | None = None

    def open(self, runtime_context) -> None:
        self._logic = DeadLetterSinkLogic(
            bootstrap_servers=self._bootstrap_servers,
            dlt_topic=self._dlt_topic,
            source_label=self._source_label,
        )

    def process_element(self, value: Any, ctx: ProcessFunction.Context):
        self._logic.handle_record(value)
        return iter(())

    def close(self) -> None:
        if self._logic is not None:
            self._logic.close()


class WriteFeatures(ProcessFunction):
    """Turns each WindowResult into a FeatureRecord and writes it to Bigtable, and
    to BigQuery history when that is configured. Emits each written record.

    Clients are created in open(), on the task, because they cannot be pickled.
    A write error fails the task, so Flink restarts from the last checkpoint and
    replays the window rather than dropping it; rewriting the same window is safe.
    """

    def __init__(self, bigtable_settings, bigquery_settings=None) -> None:
        self._bigtable_settings = bigtable_settings
        self._bigquery_settings = bigquery_settings
        self._write = None

    def open(self, runtime_context) -> None:
        from storage.bigtable_store import create_online_store

        online = create_online_store(self._bigtable_settings)
        if self._bigquery_settings is None:
            self._write = online.write
            return
        from storage.bigquery_store import BigQueryHistoryStore, create_bigquery_client
        from storage.sync import DualFeatureStoreWriter

        history = BigQueryHistoryStore(
            create_bigquery_client(self._bigquery_settings), self._bigquery_settings
        )
        writer = DualFeatureStoreWriter(online, history)
        self._write = lambda records: writer.write_sync(records).written_records

    def process_element(self, value, ctx: ProcessFunction.Context):
        yield from self._write([compute_window_features(value)])
