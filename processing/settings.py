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
DEFAULT_JARS_DIR = PROJECT_ROOT / "jars"

REQUIRED_VARIABLES = ("KAFKA_BOOTSTRAP_SERVERS", "KAFKA_MARKET_EVENTS_TOPIC")


@dataclass(frozen=True)
class FlinkSettings:
    """Runtime settings for the Flink feature job.

    Attributes:
        kafka_bootstrap_servers: Comma-separated Kafka broker addresses.
        kafka_market_events_topic: Topic the job reads market events from.
        consumer_group: Kafka consumer group, which owns the committed offsets.
        parallelism: Default operator parallelism.
        checkpoint_interval_ms: How often to checkpoint, which is also how often
            Kafka offsets are committed.
        jars_dir: Folder holding the connector jars from fetch_flink_jars.sh.
    """

    kafka_bootstrap_servers: str
    kafka_market_events_topic: str
    consumer_group: str = DEFAULT_CONSUMER_GROUP
    parallelism: int = DEFAULT_PARALLELISM
    checkpoint_interval_ms: int = DEFAULT_CHECKPOINT_INTERVAL_MS
    jars_dir: Path = DEFAULT_JARS_DIR


def load_flink_settings(env_file: str | Path = DEFAULT_ENV_FILE) -> FlinkSettings:
    """Build FlinkSettings from the process environment, then a .env file.

    Kafka variables are shared with ingestion and required. The FLINK_* variables
    are optional and have defaults.

    Raises:
        ValueError: If a required variable is missing or blank, or
            FLINK_PARALLELISM or FLINK_CHECKPOINT_INTERVAL_MS is not a positive
            integer.
    """
    env = {**dotenv_values(dotenv_path=env_file), **os.environ}

    def read(name: str) -> str:
        return (env.get(name) or "").strip()

    def read_positive_int(name: str, default: int) -> int:
        raw = read(name) or str(default)
        if not raw.isdigit() or int(raw) < 1:
            raise ValueError(f"{name} must be a positive integer")
        return int(raw)

    missing = [name for name in REQUIRED_VARIABLES if not read(name)]
    if missing:
        raise ValueError(f"Missing required settings: {', '.join(missing)}")

    raw_jars_dir = read("FLINK_JARS_DIR")
    jars_dir = Path(raw_jars_dir) if raw_jars_dir else DEFAULT_JARS_DIR
    if not jars_dir.is_absolute():
        jars_dir = PROJECT_ROOT / jars_dir

    return FlinkSettings(
        kafka_bootstrap_servers=read("KAFKA_BOOTSTRAP_SERVERS"),
        kafka_market_events_topic=read("KAFKA_MARKET_EVENTS_TOPIC"),
        consumer_group=read("FLINK_CONSUMER_GROUP") or DEFAULT_CONSUMER_GROUP,
        parallelism=read_positive_int("FLINK_PARALLELISM", DEFAULT_PARALLELISM),
        checkpoint_interval_ms=read_positive_int(
            "FLINK_CHECKPOINT_INTERVAL_MS", DEFAULT_CHECKPOINT_INTERVAL_MS
        ),
        jars_dir=jars_dir,
    )
