"""Shared pytest configuration."""

import importlib.util
import shutil

import pytest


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
    """Skip tests marked `flink` when PyFlink or a JDK is missing."""
    reason = _flink_unavailable_reason()
    if reason is None:
        return
    skip = pytest.mark.skip(reason=reason)
    for item in items:
        if "flink" in item.keywords:
            item.add_marker(skip)
