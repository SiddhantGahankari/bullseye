"""Settings for the Flink job, kept apart from the ingestion Settings.

The ingestion process requires every one of its variables, so Flink-only values
live here instead. That way a teammate who only runs ingestion needs no Flink
variables, and the Flink job needs no Alpaca credentials (NFR-SECRET).
"""

import os
from dataclasses import dataclass
from pathlib import Path

from dotenv import dotenv_values

from config.settings import DEFAULT_ENV_FILE

PROJECT_ROOT = DEFAULT_ENV_FILE.parent
DEFAULT_CONSUMER_GROUP = "bullseye-flink"
DEFAULT_PARALLELISM = 1
DEFAULT_CHECKPOINT_INTERVAL_MS = 10_000
DEFAULT_CHECKPOINT_TIMEOUT_MS = 60_000
DEFAULT_MIN_PAUSE_BETWEEN_CHECKPOINTS_MS = 5_000
DEFAULT_CHECKPOINT_STORAGE_DIR = "checkpoints"
DEFAULT_STATE_BACKEND = "hashmap"  # hashmap or rocksdb
DEFAULT_RESTART_ATTEMPTS = 3
DEFAULT_RESTART_DELAY_MS = 10_000
DEFAULT_MAX_OUT_OF_ORDERNESS_MS = 2_000
DEFAULT_ALLOWED_LATENESS_MS = 5_000
DEFAULT_SOURCE_IDLE_TIMEOUT_MS = 5_000
DEFAULT_DLT_TOPIC = "market-events-dlt"
DEFAULT_JARS_DIR = PROJECT_ROOT / "jars"

REQUIRED_VARIABLES = ("KAFKA_BOOTSTRAP_SERVERS", "KAFKA_MARKET_EVENTS_TOPIC")


@dataclass(frozen=True)
class FlinkSettings:
    """Runtime settings for the Flink feature job.

    Attributes:
        kafka_bootstrap_servers: Comma-separated Kafka broker addresses.
        kafka_market_events_topic: Topic the job reads market events from.
        kafka_dlt_topic: Dead-letter topic for late and rejected events.
        consumer_group: Kafka consumer group, which owns the committed offsets.
        parallelism: Default operator parallelism.
        checkpoint_interval_ms: How often to checkpoint, which is also how often
            Kafka offsets are committed.
        checkpoint_timeout_ms: How long a checkpoint may take before it is discarded.
        min_pause_between_checkpoints_ms: Minimal pause between checkpoint attempts.
        checkpoint_storage_dir: Durable storage directory URI or path for checkpoints.
        state_backend: Flink state backend ('hashmap' or 'rocksdb').
        restart_attempts: Maximum consecutive restart attempts before failing.
        restart_delay_ms: Backoff delay between restart attempts in milliseconds.
        max_out_of_orderness_ms: Event-time watermark lag behind the newest timestamp.
        allowed_lateness_ms: How long a window keeps accepting events after the
            watermark passes it.
        source_idle_timeout_ms: After this long idle, a Kafka partition stops
            holding back the watermark.
        jars_dir: Folder holding the connector jars from fetch_flink_jars.sh.
    """

    kafka_bootstrap_servers: str
    kafka_market_events_topic: str
    kafka_dlt_topic: str = DEFAULT_DLT_TOPIC
    consumer_group: str = DEFAULT_CONSUMER_GROUP
    parallelism: int = DEFAULT_PARALLELISM
    checkpoint_interval_ms: int = DEFAULT_CHECKPOINT_INTERVAL_MS
    checkpoint_timeout_ms: int = DEFAULT_CHECKPOINT_TIMEOUT_MS
    min_pause_between_checkpoints_ms: int = DEFAULT_MIN_PAUSE_BETWEEN_CHECKPOINTS_MS
    checkpoint_storage_dir: str = DEFAULT_CHECKPOINT_STORAGE_DIR
    state_backend: str = DEFAULT_STATE_BACKEND
    restart_attempts: int = DEFAULT_RESTART_ATTEMPTS
    restart_delay_ms: int = DEFAULT_RESTART_DELAY_MS
    max_out_of_orderness_ms: int = DEFAULT_MAX_OUT_OF_ORDERNESS_MS
    allowed_lateness_ms: int = DEFAULT_ALLOWED_LATENESS_MS
    source_idle_timeout_ms: int = DEFAULT_SOURCE_IDLE_TIMEOUT_MS
    jars_dir: Path = DEFAULT_JARS_DIR


def load_flink_settings(env_file: str | Path = DEFAULT_ENV_FILE) -> FlinkSettings:
    """Build FlinkSettings from the process environment, then a .env file.

    Kafka variables are shared with ingestion and required. The FLINK_* variables
    are optional and have defaults.

    Raises:
        ValueError: If a required variable is missing or blank, or numeric settings
            are not positive integers, or state_backend is unknown.
    """
    env = {**dotenv_values(dotenv_path=env_file), **os.environ}

    def read(name: str) -> str:
        return (env.get(name) or "").strip()

    def read_positive_int(name: str, default: int) -> int:
        raw = read(name) or str(default)
        if not raw.isdigit() or int(raw) < 1:
            raise ValueError(f"{name} must be a positive integer")
        return int(raw)

    def read_non_negative_int(name: str, default: int) -> int:
        raw = read(name) or str(default)
        if not raw.isdigit():
            raise ValueError(f"{name} must be a non-negative integer")
        return int(raw)

    missing = [name for name in REQUIRED_VARIABLES if not read(name)]
    if missing:
        raise ValueError(f"Missing required settings: {', '.join(missing)}")

    raw_jars_dir = read("FLINK_JARS_DIR")
    jars_dir = Path(raw_jars_dir) if raw_jars_dir else DEFAULT_JARS_DIR
    if not jars_dir.is_absolute():
        jars_dir = PROJECT_ROOT / jars_dir

    state_backend = read("FLINK_STATE_BACKEND") or DEFAULT_STATE_BACKEND
    if state_backend not in ("hashmap", "rocksdb"):
        raise ValueError(
            f"FLINK_STATE_BACKEND must be 'hashmap' or 'rocksdb', got {state_backend!r}"
        )

    # Resolve durable checkpoint storage dir (if relative, make it absolute or URI)
    raw_storage_dir = (
        read("FLINK_CHECKPOINT_STORAGE_DIR") or DEFAULT_CHECKPOINT_STORAGE_DIR
    )
    if not raw_storage_dir.startswith(("file://", "hdfs://", "s3://", "gs://")):
        path = Path(raw_storage_dir)
        if not path.is_absolute():
            path = (PROJECT_ROOT / path).resolve()
        checkpoint_storage_dir = path.as_uri()
    else:
        checkpoint_storage_dir = raw_storage_dir

    return FlinkSettings(
        kafka_bootstrap_servers=read("KAFKA_BOOTSTRAP_SERVERS"),
        kafka_market_events_topic=read("KAFKA_MARKET_EVENTS_TOPIC"),
        kafka_dlt_topic=read("KAFKA_MARKET_EVENTS_DLT_TOPIC") or DEFAULT_DLT_TOPIC,
        consumer_group=read("FLINK_CONSUMER_GROUP") or DEFAULT_CONSUMER_GROUP,
        parallelism=read_positive_int("FLINK_PARALLELISM", DEFAULT_PARALLELISM),
        checkpoint_interval_ms=read_positive_int(
            "FLINK_CHECKPOINT_INTERVAL_MS", DEFAULT_CHECKPOINT_INTERVAL_MS
        ),
        checkpoint_timeout_ms=read_positive_int(
            "FLINK_CHECKPOINT_TIMEOUT_MS", DEFAULT_CHECKPOINT_TIMEOUT_MS
        ),
        min_pause_between_checkpoints_ms=read_non_negative_int(
            "FLINK_MIN_PAUSE_BETWEEN_CHECKPOINTS_MS",
            DEFAULT_MIN_PAUSE_BETWEEN_CHECKPOINTS_MS,
        ),
        checkpoint_storage_dir=checkpoint_storage_dir,
        state_backend=state_backend,
        restart_attempts=read_positive_int(
            "FLINK_RESTART_ATTEMPTS", DEFAULT_RESTART_ATTEMPTS
        ),
        restart_delay_ms=read_non_negative_int(
            "FLINK_RESTART_DELAY_MS", DEFAULT_RESTART_DELAY_MS
        ),
        max_out_of_orderness_ms=read_non_negative_int(
            "FLINK_MAX_OUT_OF_ORDERNESS_MS", DEFAULT_MAX_OUT_OF_ORDERNESS_MS
        ),
        allowed_lateness_ms=read_non_negative_int(
            "FLINK_ALLOWED_LATENESS_MS", DEFAULT_ALLOWED_LATENESS_MS
        ),
        source_idle_timeout_ms=read_positive_int(
            "FLINK_SOURCE_IDLE_TIMEOUT_MS", DEFAULT_SOURCE_IDLE_TIMEOUT_MS
        ),
        jars_dir=jars_dir,
    )
