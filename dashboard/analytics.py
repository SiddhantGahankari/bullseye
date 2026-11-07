"""Market analytics derived from feature windows, for the dashboard.

Every feature row describes one time window (open/high/low/close, VWAP, volume,
spread, ...). These functions add per-window ratios and compute risk statistics
over a series of windows. Pure pandas, so they are tested without Streamlit.
"""

import math

import numpy as np
import pandas as pd

# US equities: 252 sessions of 6.5 hours. Used to annualize volatility.
TRADING_SECONDS_PER_YEAR = 252 * 6.5 * 3600


def _ratio(num: pd.Series, den: pd.Series) -> pd.Series:
    return num / den.replace(0, np.nan)


def add_metrics(df: pd.DataFrame) -> pd.DataFrame:
    """Add the derived per-window metrics whose inputs exist in df. Returns df.

    spread_bps        spread / mid, in basis points
    change_pct        close vs open of the window, in %
    range             high - low
    range_bps         (high - low) / mid, in basis points
    range_position    where close sits in the window range, 0 = low, 100 = high
    vwap_dev_bps      close vs VWAP, in basis points (+ = trading above VWAP)
    dollar_volume     VWAP x volume, the traded notional
    avg_trade_size    shares per trade
    quote_trade_ratio quotes per trade, a rough measure of quoting activity
    """
    cols = set(df.columns)
    if {"spread", "mid_price"} <= cols:
        df["spread_bps"] = _ratio(df["spread"], df["mid_price"]) * 10_000
    if {"open_price", "close_price"} <= cols:
        df["change_pct"] = (_ratio(df["close_price"], df["open_price"]) - 1) * 100
    if {"high_price", "low_price"} <= cols:
        df["range"] = df["high_price"] - df["low_price"]
        if "mid_price" in cols:
            df["range_bps"] = _ratio(df["range"], df["mid_price"]) * 10_000
        if "close_price" in cols:
            df["range_position"] = _ratio(df["close_price"] - df["low_price"], df["range"]) * 100
    if {"close_price", "vwap"} <= cols:
        df["vwap_dev_bps"] = (_ratio(df["close_price"], df["vwap"]) - 1) * 10_000
    if {"vwap", "volume"} <= cols:
        df["dollar_volume"] = df["vwap"] * df["volume"]
    if {"volume", "trade_count"} <= cols:
        df["avg_trade_size"] = _ratio(df["volume"], df["trade_count"])
    if {"quote_count", "trade_count"} <= cols:
        df["quote_trade_ratio"] = _ratio(df["quote_count"], df["trade_count"])
    return df


def price_matrix(df: pd.DataFrame, price: str = "close_price") -> pd.DataFrame:
    """One column per symbol, one row per window timestamp."""
    return df.pivot_table(
        index="feature_timestamp", columns="symbol", values=price, aggfunc="last"
    ).sort_index()


def log_returns(prices: pd.DataFrame) -> pd.DataFrame:
    """Window-to-window log returns; the first window of each symbol is NaN."""
    return np.log(prices).diff()


def periods_per_year(index: pd.Index) -> float:
    """Trading windows per year, from the median spacing between windows."""
    gaps = pd.Series(index).diff().dt.total_seconds().dropna()
    step = gaps.median() if not gaps.empty else 0
    return TRADING_SECONDS_PER_YEAR / step if step and step > 0 else math.nan


def max_drawdown(prices: pd.Series) -> float:
    """Largest fall from a running peak, as a fraction (-0.05 = -5%)."""
    prices = prices.dropna()
    if prices.empty:
        return math.nan
    return float((prices / prices.cummax() - 1).min())


def drawdown_series(prices: pd.DataFrame) -> pd.DataFrame:
    """Per-symbol distance below the running peak, in %."""
    return (prices / prices.cummax() - 1) * 100


def risk_summary(
    df: pd.DataFrame, benchmark: str | None = None, price: str = "close_price"
) -> pd.DataFrame:
    """Return, volatility, drawdown, beta and liquidity per symbol over the period.

    Beta and correlation are against `benchmark`, on returns of the windows both
    symbols have. Annualized volatility assumes US trading hours (see
    TRADING_SECONDS_PER_YEAR), so it is an estimate.
    """
    prices = price_matrix(df, price)
    rets = log_returns(prices)
    ppy = periods_per_year(prices.index)
    bench = rets[benchmark] if benchmark in rets else None
    rows = []
    for sym in prices.columns:
        p, r = prices[sym].dropna(), rets[sym].dropna()
        if p.empty:
            continue
        group = df[df["symbol"] == sym]
        row = {
            "symbol": sym,
            "first": p.iloc[0],
            "last": p.iloc[-1],
            "return_pct": (p.iloc[-1] / p.iloc[0] - 1) * 100,
            "high": group["high_price"].max() if "high_price" in group else p.max(),
            "low": group["low_price"].min() if "low_price" in group else p.min(),
            "vol_window_pct": r.std() * 100 if len(r) > 1 else math.nan,
            "vol_annual_pct": r.std() * math.sqrt(ppy) * 100 if len(r) > 1 else math.nan,
            "max_drawdown_pct": max_drawdown(p) * 100,
            "beta": math.nan,
            "corr": math.nan,
            "avg_spread_bps": group["spread_bps"].mean() if "spread_bps" in group else math.nan,
            "dollar_volume": group["dollar_volume"].sum() if "dollar_volume" in group else math.nan,
            "windows": len(p),
        }
        if bench is not None:
            if sym == benchmark:
                row["beta"], row["corr"] = 1.0, 1.0
            else:
                pair = pd.concat([r.rename("s"), bench.rename("b")], axis=1, join="inner").dropna()
                if len(pair) > 2 and pair["b"].var() > 0:
                    row["beta"] = pair["s"].cov(pair["b"]) / pair["b"].var()
                    row["corr"] = pair["s"].corr(pair["b"])
        rows.append(row)
    return pd.DataFrame(rows)


def intraday_profile(df: pd.DataFrame, tz: str = "America/New_York") -> pd.DataFrame:
    """Average volume, spread and trade count per hour of day, in exchange time."""
    hours = df["feature_timestamp"].dt.tz_convert(tz).dt.hour
    cols = [c for c in ["volume", "spread_bps", "trade_count", "dollar_volume"] if c in df]
    return df.assign(hour=hours).groupby(["symbol", "hour"])[cols].mean().reset_index()
