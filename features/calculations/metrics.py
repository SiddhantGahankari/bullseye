"""Pure feature calculation functions derived from WindowAggregate and QuoteEvent."""

from decimal import Decimal

from features.calculations.windows import WindowAggregate
from ingestion.models.events import QuoteEvent


def calculate_vwap(aggregate: WindowAggregate) -> Decimal | None:
    """Calculate Volume-Weighted Average Price (VWAP = notional / volume).

    Returns None if volume is zero or no trades occurred.
    """
    if aggregate.volume <= 0:
        return None
    return aggregate.notional / Decimal(aggregate.volume)


def calculate_mid_price(quote: QuoteEvent | None) -> Decimal | None:
    """Calculate the midpoint price from the latest quote.

    Returns:
        (bid_price + ask_price) / 2 for valid two-sided quotes.
        None if quote is missing, not two-sided, crossed, or locked.
    """
    if quote is None:
        return None
    if not quote.is_two_sided() or quote.is_crossed() or quote.is_locked():
        return None
    return (quote.bid_price + quote.ask_price) / Decimal(2)


def calculate_bid_ask_spread(quote: QuoteEvent | None) -> Decimal | None:
    """Calculate the quoted bid-ask spread (ask_price - bid_price).

    Returns:
        ask_price - bid_price for valid two-sided quotes.
        None if quote is missing, not two-sided, crossed, or locked.
    """
    if quote is None:
        return None
    if not quote.is_two_sided() or quote.is_crossed() or quote.is_locked():
        return None
    return quote.ask_price - quote.bid_price


def calculate_volume(aggregate: WindowAggregate) -> int:
    """Return total trade volume across the window."""
    return aggregate.volume


def calculate_trade_count(aggregate: WindowAggregate) -> int:
    """Return total number of trades executed in the window."""
    return aggregate.trade_count


def calculate_quote_count(aggregate: WindowAggregate) -> int:
    """Return total number of quotes observed in the window."""
    return aggregate.quote_count


def calculate_trade_intensity(
    aggregate: WindowAggregate, window_duration_seconds: float
) -> float | None:
    """Calculate trade arrival intensity (trades per second).

    Returns:
        trade_count / window_duration_seconds.
        None if window_duration_seconds <= 0.
    """
    if window_duration_seconds <= 0:
        return None
    return aggregate.trade_count / window_duration_seconds


def calculate_volume_intensity(
    aggregate: WindowAggregate, window_duration_seconds: float
) -> float | None:
    """Calculate volume arrival intensity (shares/units traded per second).

    Returns:
        volume / window_duration_seconds.
        None if window_duration_seconds <= 0.
    """
    if window_duration_seconds <= 0:
        return None
    return aggregate.volume / window_duration_seconds


def calculate_rolling_volatility(
    close_prices: list[Decimal | float] | None,
) -> float | None:
    """Calculate rolling sample volatility (standard deviation of log returns).

    Only computable when a sequence of closing prices across windows is supplied.
    A single WindowAggregate does not contain sub-window price trajectories.

    Returns:
        Sample standard deviation of log returns if len(close_prices) >= 3.
        None if fewer than 3 prices are provided or data is insufficient.
    """
    if not close_prices or len(close_prices) < 3:
        return None

    import math

    # Calculate log returns: ln(p_t / p_{t-1})
    returns: list[float] = []
    for prev, curr in zip(close_prices[:-1], close_prices[1:], strict=True):
        p_prev = float(prev)
        p_curr = float(curr)
        if p_prev <= 0 or p_curr <= 0:
            return None
        returns.append(math.log(p_curr / p_prev))

    n = len(returns)
    if n < 2:
        return None
    mean_ret = sum(returns) / n
    var = sum((r - mean_ret) ** 2 for r in returns) / (n - 1)
    return math.sqrt(var)
