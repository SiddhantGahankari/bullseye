"""Tests for the shared benchmark statistics and result files."""

import json
from datetime import UTC, datetime

import pytest

from benchmarks.stats import (
    BenchmarkResult,
    percentile,
    summarize_latencies,
    write_result,
)


class TestPercentile:
    def test_interpolates_between_ranks(self):
        assert percentile([1, 2, 3, 4], 0.5) == 2.5

    def test_extremes_are_min_and_max(self):
        samples = [5.0, 1.0, 9.0, 3.0]

        assert percentile(samples, 0) == 1.0
        assert percentile(samples, 1) == 9.0

    def test_p99_of_hundred_values(self):
        assert percentile(list(range(1, 101)), 0.99) == pytest.approx(99.01)

    def test_single_sample(self):
        assert percentile([7.0], 0.95) == 7.0

    def test_rejects_empty_and_out_of_range(self):
        with pytest.raises(ValueError):
            percentile([], 0.5)
        with pytest.raises(ValueError):
            percentile([1.0], 1.5)


def test_summarize_converts_seconds_to_milliseconds():
    summary = summarize_latencies([0.001, 0.002, 0.003])

    assert summary.count == 3
    assert summary.mean_ms == pytest.approx(2.0)
    assert summary.p50_ms == pytest.approx(2.0)
    assert summary.max_ms == pytest.approx(3.0)


def test_summarize_nothing_is_none():
    assert summarize_latencies([]) is None


def test_write_result_saves_json_named_by_benchmark_and_time(tmp_path):
    started = datetime(2026, 11, 5, 9, 30, 15, tzinfo=UTC)
    result = BenchmarkResult(
        name="ingest_load",
        parameters={"events": 10},
        metrics={"events_per_second": 1234.5},
        started_at=started,
        environment={"git_commit": "abc1234"},
    )

    path = write_result(result, results_dir=tmp_path / "results")

    assert path.name == "ingest_load-20261105T093015Z.json"
    saved = json.loads(path.read_text(encoding="utf-8"))
    assert saved["metrics"] == {"events_per_second": 1234.5}
    assert saved["started_at"] == started.isoformat()
    assert saved["environment"] == {"git_commit": "abc1234"}


def test_default_environment_records_python_version():
    result = BenchmarkResult("x", {}, {}, datetime.now(UTC))

    assert {"git_commit", "python", "machine", "system"} <= set(result.environment)
