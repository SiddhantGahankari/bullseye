"""Tests for the Flink environment factory and its pinned versions."""

import tomllib
from pathlib import Path

import pytest

from processing.environment import (
    FETCH_SCRIPT,
    FLINK_VERSION,
    KAFKA_CONNECTOR_VERSION,
    REQUIRED_JARS,
    create_environment,
    required_jar_paths,
)
from processing.settings import DEFAULT_JARS_DIR, PROJECT_ROOT, FlinkSettings


def make_jars(jars_dir: Path) -> None:
    jars_dir.mkdir(parents=True, exist_ok=True)
    for name in REQUIRED_JARS:
        (jars_dir / name).write_bytes(b"")


class TestRequiredJarPaths:
    def test_returns_every_jar_when_present(self, tmp_path):
        make_jars(tmp_path)

        assert [p.name for p in required_jar_paths(tmp_path)] == list(REQUIRED_JARS)

    def test_missing_jars_are_named_with_fetch_script(self, tmp_path):
        with pytest.raises(FileNotFoundError) as exc_info:
            required_jar_paths(tmp_path)

        message = str(exc_info.value)
        assert all(name in message for name in REQUIRED_JARS)
        assert FETCH_SCRIPT in message


class TestVersionPins:
    def test_fetch_script_uses_same_versions(self):
        script = (PROJECT_ROOT / FETCH_SCRIPT).read_text(encoding="utf-8")

        assert f'FLINK_VERSION="{FLINK_VERSION}"' in script
        assert f'KAFKA_CONNECTOR_VERSION="{KAFKA_CONNECTOR_VERSION}"' in script

    def test_pyproject_pins_same_flink_version(self):
        pyproject = tomllib.loads(
            (PROJECT_ROOT / "pyproject.toml").read_text(encoding="utf-8")
        )

        assert (
            f"apache-flink=={FLINK_VERSION}" in pyproject["dependency-groups"]["flink"]
        )

    def test_connector_is_built_for_flink_minor_version(self):
        flink_minor = ".".join(FLINK_VERSION.split(".")[:2])

        assert KAFKA_CONNECTOR_VERSION.endswith(f"-{flink_minor}")


@pytest.mark.flink
def test_create_environment_sets_parallelism():
    if not all((DEFAULT_JARS_DIR / name).is_file() for name in REQUIRED_JARS):
        pytest.skip(f"Connector jars not downloaded; run {FETCH_SCRIPT}")
    settings = FlinkSettings(
        kafka_bootstrap_servers="localhost:9092",
        kafka_market_events_topic="market-events",
        parallelism=2,
    )

    env, table_env = create_environment(settings)

    assert env.get_parallelism() == 2
    assert "flink-sql-avro" in table_env.get_config().get("pipeline.jars", "")
