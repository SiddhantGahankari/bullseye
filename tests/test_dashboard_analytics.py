"""Tests for the dashboard's market analytics."""

import math
from datetime import UTC, datetime, timedelta

import numpy as np
import pandas as pd
import pytest

from dashboard.analytics import (
    TRADING_SECONDS_PER_YEAR,
    add_metrics,
    max_drawdown,
    risk_summary,
)

T0 = datetime(2026, 11, 13, 14, 30, tzinfo=UTC)


def test_add_metrics_ratios_and_zero_denominators():
    df = add_metrics(
        pd.DataFrame(
            [
                {"open_price": 100.0, "high_price": 102.0, "low_price": 98.0, "close_price": 101.0,
                 "mid_price": 100.0, "spread": 0.05, "vwap": 100.0, "volume": 1000, "trade_count": 10,
                 "quote_count": 40},
                # flat window, no trades: ratios must be NaN, not inf or an error
                {"open_price": 50.0, "high_price": 50.0, "low_price": 50.0, "close_price": 50.0,
                 "mid_price": 50.0, "spread": 0.0, "vwap": 50.0, "volume": 0, "trade_count": 0,
                 "quote_count": 3},
            ]
        )
    )
    first = df.iloc[0]
    assert first["spread_bps"] == pytest.approx(5.0)
    assert first["change_pct"] == pytest.approx(1.0)
    assert first["range_bps"] == pytest.approx(400.0)
    assert first["range_position"] == pytest.approx(75.0)
    assert first["vwap_dev_bps"] == pytest.approx(100.0)
    assert first["dollar_volume"] == pytest.approx(100_000.0)
    assert first["avg_trade_size"] == pytest.approx(100.0)
    assert first["quote_trade_ratio"] == pytest.approx(4.0)
    flat = df.iloc[1]
    assert math.isnan(flat["range_position"])
    assert math.isnan(flat["avg_trade_size"]) and math.isnan(flat["quote_trade_ratio"])


def test_max_drawdown():
    assert max_drawdown(pd.Series([100, 120, 90, 130, 117])) == pytest.approx(-0.25)
    assert max_drawdown(pd.Series([1, 2, 3])) == 0
    assert math.isnan(max_drawdown(pd.Series([], dtype=float)))


def test_risk_summary_beta_correlation_and_annualized_vol():
    rng = np.random.default_rng(1)
    r = rng.normal(0, 0.001, 200)
    times = [T0 + timedelta(minutes=i) for i in range(201)]
    bench = 100 * np.exp(np.concatenate([[0], np.cumsum(r)]))
    levered = 50 * np.exp(np.concatenate([[0], np.cumsum(2 * r)]))  # exactly 2x the log returns
    df = pd.DataFrame(
        [{"symbol": "SPY", "feature_timestamp": t, "close_price": p} for t, p in zip(times, bench)]
        + [{"symbol": "LEV", "feature_timestamp": t, "close_price": p} for t, p in zip(times, levered)]
    )

    out = risk_summary(df, benchmark="SPY").set_index("symbol")

    assert out.loc["LEV", "beta"] == pytest.approx(2.0)
    assert out.loc["LEV", "corr"] == pytest.approx(1.0)
    assert out.loc["SPY", "beta"] == 1.0
    one_minute_windows_per_year = TRADING_SECONDS_PER_YEAR / 60
    assert out.loc["SPY", "vol_annual_pct"] == pytest.approx(
        np.std(r, ddof=1) * math.sqrt(one_minute_windows_per_year) * 100
    )
    assert out.loc["LEV", "return_pct"] == pytest.approx((levered[-1] / levered[0] - 1) * 100)
    assert out.loc["SPY", "windows"] == 201
