"""Tests for the dashboard's BigQuery history query and its alert rules."""

from datetime import UTC, datetime, timedelta
from decimal import Decimal
from unittest.mock import MagicMock

import pandas as pd
import pytest

from dashboard.app import alert_reasons, parse_symbols
from dashboard.history import build_history_query, run_history_query

END = datetime(2026, 11, 13, 12, 0, tzinfo=UTC)
START = END - timedelta(hours=1)
ARGS = {"project": "my-proj", "dataset": "history", "symbols": ["aapl", " MSFT", "AAPL"]}


def test_history_query_uses_parameters_and_group_table():
    query = build_history_query(**ARGS, start=START, end=END)

    assert "FROM `my-proj.history.market_microstructure`" in query.sql
    assert "symbol IN UNNEST(@symbols)" in query.sql
    assert "ORDER BY available_at DESC" in query.sql  # recomputes replace older rows
    assert query.parameters["symbols"] == ["AAPL", "MSFT"]
    assert query.parameters["start"] == START and query.parameters["end"] == END
    # Symbols travel as parameters, never as SQL text.
    assert "AAPL" not in query.sql


@pytest.mark.parametrize(
    "overrides",
    [
        {"symbols": []},
        {"start": END},
        {"limit": 0},
        {"feature_group": "x; DROP TABLE t"},
        {"dataset": "bad-name"},
    ],
)
def test_history_query_rejects_bad_input(overrides):
    with pytest.raises(ValueError):
        build_history_query(**{**ARGS, "start": START, "end": END, **overrides})


def test_run_history_query_sends_typed_parameters_and_floats_decimals():
    pytest.importorskip("google.cloud.bigquery")
    client = MagicMock()
    client.query.return_value.result.return_value = [
        {"symbol": "AAPL", "vwap": Decimal("189.123456789"), "volume": 10}
    ]
    query = build_history_query(**ARGS, start=START, end=END)

    rows = run_history_query(client, query)

    assert rows == [{"symbol": "AAPL", "vwap": pytest.approx(189.123456789), "volume": 10}]
    assert isinstance(rows[0]["vwap"], float)
    config = client.query.call_args.kwargs["job_config"]
    names = {p.name for p in config.query_parameters}
    assert names == {"symbols", "feature_group", "feature_version", "start", "end", "limit"}


def test_alert_reasons_flags_each_limit_and_zero_turns_it_off():
    df = pd.DataFrame(
        [
            {"symbol": "OK", "status": "FRESH", "spread_bps": 1.0, "freshness_s": 5.0, "volume": 5000},
            {"symbol": "WIDE", "status": "FRESH", "spread_bps": 9.0, "freshness_s": 5.0, "volume": 5000},
            {"symbol": "OLD", "status": "STALE", "spread_bps": 1.0, "freshness_s": 99.0, "volume": 10},
            {"symbol": "GONE", "status": "MISSING"},
        ]
    )

    reasons = alert_reasons(df, max_spread_bps=5, min_volume=100)
    assert list(reasons) == ["", "spread 9.0 bps", "volume 10", "no data"]

    off = alert_reasons(df, max_spread_bps=0, min_volume=0)
    assert list(off) == ["", "", "", "no data"]


def test_parse_symbols_dedupes_and_caps():
    assert parse_symbols(" aapl, MSFT ,,aapl") == ["AAPL", "MSFT"]
    assert len(parse_symbols(",".join(f"S{i}" for i in range(150)))) == 100
