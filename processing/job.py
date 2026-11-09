"""Bullseye Flink job: reads market events from Kafka, decodes them, orders each
symbol's events by event time and aggregates them over event-time windows.

Configures durable checkpointing, bounded restart with backoff, configurable
event-time semantics, and dead-letter sink routing for late and rejected events.
"""

import logging
from pathlib import Path
from typing import TYPE_CHECKING, Any

from features.calculations.windows import (
    SLIDING_1M_2S,
    SLIDING_5M_1M,
    TUMBLING_1M,
    WindowSpec,
)
from processing.environment import create_environment
from processing.event_time import symbol_key
from processing.settings import FlinkSettings, load_flink_settings
from processing.source import MARKET_EVENTS_TABLE, build_source_ddl

if TYPE_CHECKING:
    from pyflink.datastream import DataStream, StreamExecutionEnvironment
    from pyflink.table import StreamTableEnvironment

logger = logging.getLogger(__name__)

JOB_NAME = "bullseye-market-features"


def configure_checkpointing(
    env: "StreamExecutionEnvironment", settings: FlinkSettings
) -> None:
    """Turn on checkpointing so Kafka offsets are committed and survive restarts.

    The Kafka source commits offsets only when a checkpoint completes.
    Configures checkpoint interval, timeout, min pause, durable storage path,
    and state backend (hashmap or embedded rocksdb).
    """
    from pyflink.common import Configuration
    from pyflink.datastream import CheckpointingMode

    # Kafka source -> windows is exactly-once in state; sinks are at-least-once.
    env.enable_checkpointing(
        settings.checkpoint_interval_ms, CheckpointingMode.EXACTLY_ONCE
    )

    checkpoint_config = env.get_checkpoint_config()
    checkpoint_config.set_checkpoint_timeout(settings.checkpoint_timeout_ms)
    checkpoint_config.set_min_pause_between_checkpoints(
        settings.min_pause_between_checkpoints_ms
    )
    checkpoint_config.set_max_concurrent_checkpoints(1)

    # Flink 2.x dropped env.set_state_backend and set_checkpoint_storage_dir.
    config = Configuration()
    config.set_string("state.backend.type", settings.state_backend)
    if storage_dir := settings.checkpoint_storage_dir:
        if "://" not in storage_dir:  # Flink needs a scheme; plain paths are local
            storage_dir = Path(storage_dir).resolve().as_uri()
        config.set_string("execution.checkpointing.dir", storage_dir)
    env.configure(config)

    logger.info(
        "Checkpointing configured: interval=%sms, timeout=%sms, min_pause=%sms, "
        "storage=%s, backend=%s",
        settings.checkpoint_interval_ms,
        settings.checkpoint_timeout_ms,
        settings.min_pause_between_checkpoints_ms,
        settings.checkpoint_storage_dir,
        settings.state_backend,
    )


def configure_restart_strategy(
    env: "StreamExecutionEnvironment", settings: FlinkSettings
) -> None:
    """Configure bounded restart strategy with fixed backoff delay."""
    from pyflink.common import Configuration

    # Flink 2.x dropped env.set_restart_strategy; it is plain configuration now.
    config = Configuration()
    config.set_string("restart-strategy.type", "fixed-delay")
    config.set_string(
        "restart-strategy.fixed-delay.attempts", str(settings.restart_attempts)
    )
    config.set_string(
        "restart-strategy.fixed-delay.delay", f"{settings.restart_delay_ms} ms"
    )
    env.configure(config)
    logger.info(
        "Restart strategy configured: fixed-delay, attempts=%s, delay=%sms",
        settings.restart_attempts,
        settings.restart_delay_ms,
    )


def build_market_event_stream(
    env: "StreamExecutionEnvironment",
    table_env: "StreamTableEnvironment",
    settings: FlinkSettings,
    *,
    is_bounded: bool = False,
    startup_mode: str | None = None,
) -> tuple["DataStream", "DataStream"]:
    """Register the Kafka source and return decoded events and rejected rows.

    Returns:
        A stream of MarketEventEnvelope, and a stream of RejectedRow for records
        that decoded as Avro but are not valid events.
    """
    from processing.operators import REJECTED_TAG, DecodeMarketEvents

    table_env.get_config().set(
        "table.exec.source.idle-timeout", f"{settings.source_idle_timeout_ms} ms"
    )
    ddl_options = {"is_bounded": is_bounded}
    if startup_mode is not None:
        ddl_options["startup_mode"] = startup_mode
    table_env.execute_sql(build_source_ddl(settings, **ddl_options))

    rows = table_env.to_data_stream(table_env.from_path(MARKET_EVENTS_TABLE))
    events = rows.process(DecodeMarketEvents()).name("decode-market-events")
    return events, events.get_side_output(REJECTED_TAG)


def order_by_event_time(events: "DataStream") -> tuple["DataStream", "DataStream"]:
    """Key events by symbol and emit each symbol's events in event-time order.

    Args:
        events: MarketEventEnvelopes carrying event-time timestamps and watermarks,
            as build_market_event_stream returns them.

    Returns:
        The ordered stream, keyed by symbol, and a stream of events that arrived
        after the watermark had passed them.
    """
    from pyflink.common import Types

    from processing.operators import LATE_TAG, EventTimeSorter

    ordered = (
        events.key_by(symbol_key, key_type=Types.STRING())
        .process(EventTimeSorter())
        .name("order-by-event-time")
    )
    return ordered, ordered.get_side_output(LATE_TAG)


def build_window_assigner(spec: WindowSpec):
    """Return the Flink event-time window assigner for a WindowSpec."""
    from pyflink.common import Time
    from pyflink.datastream.window import (
        SlidingEventTimeWindows,
        TumblingEventTimeWindows,
    )

    size = Time.milliseconds(spec.size_ms)
    if spec.is_tumbling():
        return TumblingEventTimeWindows.of(size)
    return SlidingEventTimeWindows.of(size, Time.milliseconds(spec.slide_ms))


def compute_window_aggregates(
    events: "DataStream",
    spec: WindowSpec,
    *,
    allowed_lateness_ms: int | None = None,
) -> tuple["DataStream", "DataStream"]:
    """Aggregate each symbol's events over event-time windows.

    Windows take events as build_market_event_stream returns them, not from
    order_by_event_time, because the sorter diverts anything behind the watermark
    and windows must still see events within the allowed lateness. Aggregates do
    not depend on arrival order, so they need no sorted input.

    Args:
        events: MarketEventEnvelopes carrying event-time timestamps and watermarks.
        spec: The window's shape.
        allowed_lateness_ms: How long after the watermark passes a window's end it
            still accepts events. Each one emits a corrected WindowResult.

    Returns:
        A stream of WindowResult, and a stream of events too late for every window
        they belong to.
    """
    from pyflink.common import Types

    from processing.operators import (
        TOO_LATE_FOR_WINDOW_TAG,
        EmitWindowResult,
        MarketEventAggregate,
    )

    lateness = allowed_lateness_ms if allowed_lateness_ms is not None else spec.size_ms

    results = (
        events.key_by(symbol_key, key_type=Types.STRING())
        .window(build_window_assigner(spec))
        .allowed_lateness(lateness)
        .side_output_late_data(TOO_LATE_FOR_WINDOW_TAG)
        .aggregate(
            MarketEventAggregate(),
            window_function=EmitWindowResult(spec),
            accumulator_type=Types.PICKLED_BYTE_ARRAY(),
            output_type=Types.PICKLED_BYTE_ARRAY(),
        )
        .name(f"window-{spec.name}")
    )
    return results, results.get_side_output(TOO_LATE_FOR_WINDOW_TAG)


def route_to_dead_letter_sink(
    stream: "DataStream",
    settings: FlinkSettings,
    stream_name: str,
) -> None:
    """Route a side output (rejected, late, too-late) to the dead-letter topic."""
    from processing.operators import DeadLetterSink

    sink = DeadLetterSink(
        bootstrap_servers=settings.kafka_bootstrap_servers,
        dlt_topic=settings.kafka_dlt_topic,
        source_label=stream_name,
    )
    stream.process(sink).name(f"dlt-sink-{stream_name}")


def load_storage_settings() -> tuple[Any, Any]:
    """Return (BigtableSettings or None, BigQuerySettings or None).

    Each store is used only when all of its variables are set, so the job runs
    locally with the Bigtable emulator and no BigQuery.
    """
    from storage.settings import load_bigquery_settings, load_bigtable_settings

    def optional(load):
        try:
            return load()
        except ValueError as error:
            logger.warning("%s; that store is disabled", error)
            return None

    return optional(load_bigtable_settings), optional(load_bigquery_settings)


def write_features(results: "DataStream", bigtable_settings, bigquery_settings) -> None:
    """Write each window's features to the online store (and history, if set)."""
    from processing.operators import WriteFeatures

    (
        results.process(WriteFeatures(bigtable_settings, bigquery_settings))
        .name("write-features")
        .map(lambda record: f"stored {record.symbol} @ {record.feature_timestamp}")
        .print()
    )


def main() -> None:
    """Run the job against the brokers in the environment or .env file."""
    logging.basicConfig(level=logging.INFO)
    settings = load_flink_settings()
    env, table_env = create_environment(settings)
    configure_checkpointing(env, settings)
    configure_restart_strategy(env, settings)

    events, rejected = build_market_event_stream(env, table_env, settings)
    ordered, late = order_by_event_time(events)

    # Route rejected rows and late events to dead-letter queue
    route_to_dead_letter_sink(rejected, settings, "rejected")
    route_to_dead_letter_sink(late, settings, "late-sorter")

    ordered.map(repr).print()

    bigtable_settings, bigquery_settings = load_storage_settings()
    if bigtable_settings is None and bigquery_settings is not None:
        logger.warning("BigQuery history needs Bigtable too; features are not stored")

    for spec in (SLIDING_1M_2S, TUMBLING_1M, SLIDING_5M_1M):
        results, too_late = compute_window_aggregates(
            events, spec, allowed_lateness_ms=settings.allowed_lateness_ms
        )
        results.map(repr).print()
        route_to_dead_letter_sink(too_late, settings, f"too-late-{spec.name}")
        # Only one spec feeds the store: windows ending at the same time would
        # overwrite each other, since cells are stamped with the window end.
        # SLIDING_1M_2S gives a fresh one-minute feature every 2 seconds.
        if spec is SLIDING_1M_2S and bigtable_settings is not None:
            write_features(results, bigtable_settings, bigquery_settings)

    env.execute(JOB_NAME)


if __name__ == "__main__":
    main()
