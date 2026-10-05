"""Latency statistics and result files shared by the Bullseye benchmarks."""

import json
import math
import platform
import subprocess
from collections.abc import Sequence
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

RESULTS_DIR = Path(__file__).resolve().parent / "results"


def percentile(samples: Sequence[float], fraction: float) -> float:
    """Return the fraction-th percentile by linear interpolation between ranks.

    Args:
        samples: Values in any order.
        fraction: From 0 to 1, e.g. 0.99 for P99.

    Raises:
        ValueError: If samples is empty or fraction is outside 0..1.
    """
    if not samples:
        raise ValueError("percentile of no samples")
    if not 0 <= fraction <= 1:
        raise ValueError("fraction must be between 0 and 1")
    ordered = sorted(samples)
    position = (len(ordered) - 1) * fraction
    lower = math.floor(position)
    upper = math.ceil(position)
    weight = position - lower
    return ordered[lower] * (1 - weight) + ordered[upper] * weight


@dataclass(frozen=True)
class LatencySummary:
    """Latency distribution in milliseconds."""

    count: int
    mean_ms: float
    p50_ms: float
    p95_ms: float
    p99_ms: float
    max_ms: float


def summarize_latencies(seconds: Sequence[float]) -> LatencySummary | None:
    """Summarize latencies given in seconds, or return None if there are none."""
    if not seconds:
        return None
    millis = [value * 1000 for value in seconds]
    return LatencySummary(
        count=len(millis),
        mean_ms=sum(millis) / len(millis),
        p50_ms=percentile(millis, 0.50),
        p95_ms=percentile(millis, 0.95),
        p99_ms=percentile(millis, 0.99),
        max_ms=max(millis),
    )


def _git_commit() -> str | None:
    try:
        completed = subprocess.run(
            ["git", "rev-parse", "--short", "HEAD"],
            capture_output=True,
            text=True,
            check=True,
            cwd=Path(__file__).resolve().parent,
        )
    except (OSError, subprocess.CalledProcessError):
        return None
    return completed.stdout.strip() or None


@dataclass
class BenchmarkResult:
    """One benchmark run, with what is needed to compare it with later runs.

    Attributes:
        name: Benchmark name, used in the file name.
        parameters: The settings the run used.
        metrics: What the run measured.
        started_at: When the run started, in UTC.
        environment: Where it ran: git commit, Python version and machine.
    """

    name: str
    parameters: dict[str, Any]
    metrics: dict[str, Any]
    started_at: datetime
    environment: dict[str, Any] = field(
        default_factory=lambda: {
            "git_commit": _git_commit(),
            "python": platform.python_version(),
            "machine": platform.machine(),
            "system": platform.system(),
        }
    )

    def to_dict(self) -> dict[str, Any]:
        """Return the result as JSON-ready data."""
        data = asdict(self)
        data["started_at"] = self.started_at.isoformat()
        return data


def write_result(result: BenchmarkResult, results_dir: Path = RESULTS_DIR) -> Path:
    """Save a result as JSON named after the benchmark and start time.

    Returns:
        The path written.
    """
    results_dir.mkdir(parents=True, exist_ok=True)
    stamp = result.started_at.astimezone(UTC).strftime("%Y%m%dT%H%M%SZ")
    path = results_dir / f"{result.name}-{stamp}.json"
    path.write_text(
        json.dumps(result.to_dict(), indent=2, default=str) + "\n", encoding="utf-8"
    )
    return path
