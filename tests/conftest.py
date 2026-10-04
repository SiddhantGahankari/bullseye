"""Shared pytest configuration."""

import importlib.util
import os
import shutil

import pytest

# Broker for tests marked `kafka`, e.g. localhost:9092 from docker-compose.
KAFKA_TEST_BOOTSTRAP_ENV = "BULLSEYE_TEST_KAFKA_BOOTSTRAP"


def _flink_unavailable_reason() -> str | None:
    """Say why Flink tests cannot run here, or return None if they can."""
    if importlib.util.find_spec("pyflink") is None:
        return "PyFlink is not installed; run `uv sync --group flink`"
    if shutil.which("java") is None:
        return "No JDK on PATH; PyFlink needs Java 11 or 17"
    return None


def pytest_collection_modifyitems(
    config: pytest.Config, items: list[pytest.Item]
) -> None:
    """Skip `flink` tests without PyFlink or a JDK, `kafka` tests without a broker."""
    reasons = {
        "flink": _flink_unavailable_reason(),
        "kafka": None
        if os.environ.get(KAFKA_TEST_BOOTSTRAP_ENV)
        else f"Set {KAFKA_TEST_BOOTSTRAP_ENV} to a Kafka broker to run",
    }
    for item in items:
        for marker, reason in reasons.items():
            if reason is not None and marker in item.keywords:
                item.add_marker(pytest.mark.skip(reason=reason))
                break
