"""Bullseye Flink job: reads market events from Kafka, decodes them and orders
each symbol's events by event time.

Run with ``uv run --group flink python -m processing.job``. Later modules add
event time, windows and feature sinks onto build_market_event_stream's output.
"""

import logging
from typing import TYPE_CHECKING

from processing.environment import create_environment
from processing.event_time import SOURCE_IDLE_TIMEOUT_MS, symbol_key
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

    The Kafka source only commits offsets when a checkpoint completes. State
    backend, storage and restart strategy belong to MOD-FLINK-RECOVERY.
    """
    env.enable_checkpointing(settings.checkpoint_interval_ms)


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
        "table.exec.source.idle-timeout", f"{SOURCE_IDLE_TIMEOUT_MS} ms"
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


def main() -> None:
    """Run the job against the brokers in the environment or .env file."""
    logging.basicConfig(level=logging.INFO)
    settings = load_flink_settings()
    env, table_env = create_environment(settings)
    configure_checkpointing(env, settings)

    events, rejected = build_market_event_stream(env, table_env, settings)
    ordered, late = order_by_event_time(events)
    ordered.map(repr).print()
    late.map(lambda envelope: f"LATE {envelope!r}").print()
    rejected.map(lambda row: f"REJECTED {row!r}").print()
    env.execute(JOB_NAME)


if __name__ == "__main__":
    main()
