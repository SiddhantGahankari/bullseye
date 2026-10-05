"""Tests for the ingestion load benchmark and its simulated feed."""

import asyncio
import json

import pytest

from benchmarks.ingest_load import (
    IngestScenario,
    generate_batches,
    main,
    run_ingest_benchmark,
)
from ingestion.providers import ProviderConnectionError, RetryPolicy


def run(scenario: IngestScenario, **kwargs):
    return asyncio.run(
        asyncio.wait_for(run_ingest_benchmark(scenario, **kwargs), timeout=20)
    )


class TestGenerateBatches:
    def test_splits_events_into_frames(self):
        frames = generate_batches(IngestScenario(events=120, batch_size=50))

        assert [frame.messages for frame in frames] == [50, 50, 20]
        assert all(len(json.loads(frame.text)) == frame.messages for frame in frames)

    def test_alternates_trades_and_quotes(self):
        frame = generate_batches(IngestScenario(events=4, batch_size=4))[0]

        assert [m["T"] for m in json.loads(frame.text)] == ["t", "q", "t", "q"]

    def test_invalid_trades_have_negative_prices(self):
        frames = generate_batches(
            IngestScenario(events=100, batch_size=100, invalid_fraction=1.0)
        )

        trades = [m for m in json.loads(frames[0].text) if m["T"] == "t"]
        assert frames[0].invalid == 50
        assert all(trade["p"] < 0 for trade in trades)

    def test_same_seed_gives_same_feed(self):
        def symbols(seed):
            frames = generate_batches(IngestScenario(events=50, seed=seed))
            return [m["S"] for m in json.loads(frames[0].text)]

        assert symbols(1) == symbols(1)


class TestRunIngestBenchmark:
    def test_every_delivered_message_is_accounted_for(self):
        metrics = run(IngestScenario(events=2_000, invalid_fraction=0.1))

        assert metrics["messages_delivered"] == 2_000
        assert metrics["unaccounted"] == 0
        assert metrics["invalid_reported"] == metrics["invalid_delivered"]
        assert metrics["events_received"] + metrics["invalid_reported"] == 2_000
        assert metrics["ingest_latency"]["count"] == metrics["events_received"]

    def test_error_rate_reflects_invalid_messages(self):
        metrics = run(IngestScenario(events=1_000, invalid_fraction=0.0))

        assert metrics["error_rate"] == 0.0
        assert metrics["events_per_second"] > 0

    def test_disconnects_reconnect_and_lose_only_the_gap(self):
        metrics = run(
            IngestScenario(
                events=2_000,
                batch_size=50,
                disconnects=2,
                batches_lost_per_disconnect=3,
                invalid_fraction=0.0,
            )
        )

        assert metrics["disconnects"] == 2
        assert metrics["messages_lost_while_disconnected"] == 2 * 3 * 50
        assert metrics["events_received"] == 2_000 - 300
        assert metrics["loss_rate"] == pytest.approx(0.15)
        assert metrics["reconnect"]["count"] == 2

    def test_rate_limits_delivery_speed(self):
        metrics = run(IngestScenario(events=500, batch_size=50, rate_per_second=5_000))

        # 500 messages at 5,000/s take at least ~90 ms (the first frame is free).
        assert metrics["elapsed_seconds"] >= 0.08

    def test_raises_when_client_gives_up(self):
        policy = RetryPolicy(
            base_delay_seconds=0.001, max_delay_seconds=0.01, max_attempts=2
        )

        with pytest.raises(ProviderConnectionError):
            run(
                IngestScenario(events=200, batch_size=50, disconnects=3),
                retry_policy=policy,
            )

    def test_sink_receives_every_valid_event(self):
        sunk = []

        metrics = run(
            IngestScenario(events=300, invalid_fraction=0.0), sink=sunk.append
        )

        assert len(sunk) == metrics["events_received"] == 300


class TestScenarioValidation:
    @pytest.mark.parametrize(
        "kwargs",
        [
            {"events": 0},
            {"batch_size": 0},
            {"rate_per_second": -1},
            {"invalid_fraction": 1.5},
            {"disconnects": -1},
        ],
    )
    def test_rejects_invalid_settings(self, kwargs):
        with pytest.raises(ValueError):
            IngestScenario(**kwargs)


def test_cli_prints_summary_and_saves_result(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr("benchmarks.ingest_load.write_result", lambda r: tmp_path / "x")

    main(["--events", "200", "--disconnects", "1"])

    output = capsys.readouterr().out
    assert "events/sec" in output
    assert "reconnect ms" in output
    assert "saved" in output
