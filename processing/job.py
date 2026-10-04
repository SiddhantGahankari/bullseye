"""Bullseye Flink job: reads market events from Kafka and decodes them.

Run with ``uv run --group flink python -m processing.job``. Later modules add
event time, windows and feature sinks onto build_market_event_stream's output.
"""

import logging
from typing import TYPE_CHECKING

from processing.environment import create_environment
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

    ddl_options = {"is_bounded": is_bounded}
    if startup_mode is not None:
        ddl_options["startup_mode"] = startup_mode
    table_env.execute_sql(build_source_ddl(settings, **ddl_options))

    rows = table_env.to_data_stream(table_env.from_path(MARKET_EVENTS_TABLE))
    events = rows.process(DecodeMarketEvents()).name("decode-market-events")
    return events, events.get_side_output(REJECTED_TAG)


def main() -> None:
    """Run the job against the brokers in the environment or .env file."""
    logging.basicConfig(level=logging.INFO)
    settings = load_flink_settings()
    env, table_env = create_environment(settings)
    configure_checkpointing(env, settings)

    events, rejected = build_market_event_stream(env, table_env, settings)
    events.map(repr).print()
    rejected.map(lambda row: f"REJECTED {row!r}").print()
    env.execute(JOB_NAME)


if __name__ == "__main__":
    main()
