"""Tests for the Flink job's settings loader, checkpointing and recovery config."""

from pathlib import Path

import pytest

from processing.settings import (
    DEFAULT_ALLOWED_LATENESS_MS,
    DEFAULT_CHECKPOINT_INTERVAL_MS,
    DEFAULT_CHECKPOINT_TIMEOUT_MS,
    DEFAULT_CONSUMER_GROUP,
    DEFAULT_DLT_TOPIC,
    DEFAULT_JARS_DIR,
    DEFAULT_MAX_OUT_OF_ORDERNESS_MS,
    DEFAULT_MIN_PAUSE_BETWEEN_CHECKPOINTS_MS,
    DEFAULT_PARALLELISM,
    DEFAULT_RESTART_ATTEMPTS,
    DEFAULT_RESTART_DELAY_MS,
    DEFAULT_SOURCE_IDLE_TIMEOUT_MS,
    DEFAULT_STATE_BACKEND,
    PROJECT_ROOT,
    load_flink_settings,
)

ENV_NAMES = (
    "KAFKA_BOOTSTRAP_SERVERS",
    "KAFKA_MARKET_EVENTS_TOPIC",
    "KAFKA_MARKET_EVENTS_DLT_TOPIC",
    "FLINK_CONSUMER_GROUP",
    "FLINK_PARALLELISM",
    "FLINK_CHECKPOINT_INTERVAL_MS",
    "FLINK_CHECKPOINT_TIMEOUT_MS",
    "FLINK_MIN_PAUSE_BETWEEN_CHECKPOINTS_MS",
    "FLINK_CHECKPOINT_STORAGE_DIR",
    "FLINK_STATE_BACKEND",
    "FLINK_RESTART_ATTEMPTS",
    "FLINK_RESTART_DELAY_MS",
    "FLINK_MAX_OUT_OF_ORDERNESS_MS",
    "FLINK_ALLOWED_LATENESS_MS",
    "FLINK_SOURCE_IDLE_TIMEOUT_MS",
    "FLINK_JARS_DIR",
)


@pytest.fixture(autouse=True)
def clear_flink_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """Keep the developer's shell variables out of every test."""
    for name in ENV_NAMES:
        monkeypatch.delenv(name, raising=False)


def write_env(tmp_path: Path, **values: str) -> Path:
    path = tmp_path / ".env"
    path.write_text(
        "\n".join(f"{name}={value}" for name, value in values.items()),
        encoding="utf-8",
    )
    return path


def kafka_env(tmp_path: Path, **extra: str) -> Path:
    return write_env(
        tmp_path,
        KAFKA_BOOTSTRAP_SERVERS="localhost:9092",
        KAFKA_MARKET_EVENTS_TOPIC="market-events",
        **extra,
    )


def test_defaults_apply_when_flink_variables_are_unset(tmp_path):
    settings = load_flink_settings(env_file=kafka_env(tmp_path))

    assert settings.kafka_bootstrap_servers == "localhost:9092"
    assert settings.kafka_market_events_topic == "market-events"
    assert settings.kafka_dlt_topic == DEFAULT_DLT_TOPIC
    assert settings.consumer_group == DEFAULT_CONSUMER_GROUP
    assert settings.parallelism == DEFAULT_PARALLELISM
    assert settings.checkpoint_interval_ms == DEFAULT_CHECKPOINT_INTERVAL_MS
    assert settings.checkpoint_timeout_ms == DEFAULT_CHECKPOINT_TIMEOUT_MS
    assert (
        settings.min_pause_between_checkpoints_ms
        == DEFAULT_MIN_PAUSE_BETWEEN_CHECKPOINTS_MS
    )
    assert settings.state_backend == DEFAULT_STATE_BACKEND
    assert settings.restart_attempts == DEFAULT_RESTART_ATTEMPTS
    assert settings.restart_delay_ms == DEFAULT_RESTART_DELAY_MS
    assert settings.max_out_of_orderness_ms == DEFAULT_MAX_OUT_OF_ORDERNESS_MS
    assert settings.allowed_lateness_ms == DEFAULT_ALLOWED_LATENESS_MS
    assert settings.source_idle_timeout_ms == DEFAULT_SOURCE_IDLE_TIMEOUT_MS
    assert settings.jars_dir == DEFAULT_JARS_DIR


def test_does_not_need_alpaca_credentials(tmp_path):
    settings = load_flink_settings(env_file=kafka_env(tmp_path))

    assert not hasattr(settings, "alpaca_api_key")


def test_reads_flink_overrides(tmp_path):
    env_file = kafka_env(
        tmp_path,
        FLINK_CONSUMER_GROUP="features-dev",
        FLINK_PARALLELISM="4",
        FLINK_CHECKPOINT_INTERVAL_MS="2500",
        FLINK_CHECKPOINT_TIMEOUT_MS="45000",
        FLINK_MIN_PAUSE_BETWEEN_CHECKPOINTS_MS="2000",
        FLINK_CHECKPOINT_STORAGE_DIR="gs://my-bucket/checkpoints",
        FLINK_STATE_BACKEND="rocksdb",
        FLINK_RESTART_ATTEMPTS="5",
        FLINK_RESTART_DELAY_MS="3000",
        FLINK_MAX_OUT_OF_ORDERNESS_MS="1000",
        FLINK_ALLOWED_LATENESS_MS="8000",
        FLINK_SOURCE_IDLE_TIMEOUT_MS="3000",
        KAFKA_MARKET_EVENTS_DLT_TOPIC="custom-dlt",
        FLINK_JARS_DIR="/opt/flink/jars",
    )

    settings = load_flink_settings(env_file=env_file)

    assert settings.consumer_group == "features-dev"
    assert settings.parallelism == 4
    assert settings.checkpoint_interval_ms == 2500
    assert settings.checkpoint_timeout_ms == 45000
    assert settings.min_pause_between_checkpoints_ms == 2000
    assert settings.checkpoint_storage_dir == "gs://my-bucket/checkpoints"
    assert settings.state_backend == "rocksdb"
    assert settings.restart_attempts == 5
    assert settings.restart_delay_ms == 3000
    assert settings.max_out_of_orderness_ms == 1000
    assert settings.allowed_lateness_ms == 8000
    assert settings.source_idle_timeout_ms == 3000
    assert settings.kafka_dlt_topic == "custom-dlt"
    assert settings.jars_dir == Path("/opt/flink/jars")


def test_relative_jars_dir_is_resolved_from_project_root(tmp_path):
    settings = load_flink_settings(
        env_file=kafka_env(tmp_path, FLINK_JARS_DIR="vendor/jars")
    )

    assert settings.jars_dir == PROJECT_ROOT / "vendor" / "jars"


def test_environment_overrides_env_file(tmp_path, monkeypatch):
    monkeypatch.setenv("KAFKA_MARKET_EVENTS_TOPIC", "from-shell")

    settings = load_flink_settings(env_file=kafka_env(tmp_path))

    assert settings.kafka_market_events_topic == "from-shell"


def test_missing_kafka_variables_are_named(tmp_path):
    with pytest.raises(ValueError) as exc_info:
        load_flink_settings(env_file=write_env(tmp_path))

    assert str(exc_info.value) == (
        "Missing required settings: KAFKA_BOOTSTRAP_SERVERS, KAFKA_MARKET_EVENTS_TOPIC"
    )


@pytest.mark.parametrize(
    "name",
    [
        "FLINK_PARALLELISM",
        "FLINK_CHECKPOINT_INTERVAL_MS",
        "FLINK_CHECKPOINT_TIMEOUT_MS",
    ],
)
@pytest.mark.parametrize("value", ["0", "-2", "two", "1.5"])
def test_rejects_non_positive_integers(tmp_path, name, value):
    with pytest.raises(ValueError, match=name):
        load_flink_settings(env_file=kafka_env(tmp_path, **{name: value}))


def test_rejects_unknown_state_backend(tmp_path):
    with pytest.raises(ValueError, match="FLINK_STATE_BACKEND"):
        load_flink_settings(
            env_file=kafka_env(tmp_path, FLINK_STATE_BACKEND="invalid_backend")
        )
