"""Converts WindowResult objects into versioned FeatureRecord instances."""

from collections.abc import Callable
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

from features.calculations.metrics import (
    calculate_bid_ask_spread,
    calculate_mid_price,
    calculate_quote_count,
    calculate_trade_count,
    calculate_trade_intensity,
    calculate_volume,
    calculate_volume_intensity,
    calculate_vwap,
)
from features.calculations.windows import WindowResult
from features.registry.records import (
    FEATURE_GROUP_MARKET_MICROSTRUCTURE,
    FEATURE_VERSION,
    FeatureRecord,
    FeatureValue,
    build_feature_record,
)

Clock = Callable[[], datetime]


def compute_window_features(
    result: WindowResult,
    *,
    feature_group: str = FEATURE_GROUP_MARKET_MICROSTRUCTURE,
    feature_version: int = FEATURE_VERSION,
    clock: Clock | None = None,
) -> FeatureRecord:
    """Transform a WindowResult into a versioned FeatureRecord.

    Metadata guarantees:
    - symbol: result.symbol (canonical uppercase)
    - feature_group: e.g. 'market_microstructure'
    - feature_version: version integer
    - feature_timestamp: result.window_end (exchange time moment)
    - computed_at: current UTC wall-clock time
    - available_at: set equal to computed_at at initialization. It is NOT
      falsely set ahead of online storage confirmation. Online storage confirms
      and moves it forward via with_available_at.

    Computed feature values:
    - vwap: Volume-weighted average price (Decimal or None)
    - open_price: Earliest trade price in window (Decimal or None)
    - high_price: Highest trade price in window (Decimal or None)
    - low_price: Lowest trade price in window (Decimal or None)
    - close_price: Latest trade price in window (Decimal or None)
    - volume: Total volume traded (int)
    - trade_count: Total trade count (int)
    - quote_count: Total quote count (int)
    - mid_price: Midpoint of latest quote (Decimal or None)
    - spread: Quoted bid-ask spread of latest quote (Decimal or None)
    - trade_intensity: Trades per second (float or None)
    - volume_intensity: Volume per second (float or None)
    """
    agg = result.aggregate
    window_duration_seconds = (result.window_end - result.window_start).total_seconds()

    values: dict[str, FeatureValue] = {
        "vwap": calculate_vwap(agg),
        "open_price": agg.open_price,
        "high_price": agg.high_price,
        "low_price": agg.low_price,
        "close_price": agg.close_price,
        "volume": calculate_volume(agg),
        "trade_count": calculate_trade_count(agg),
        "quote_count": calculate_quote_count(agg),
        "mid_price": calculate_mid_price(agg.last_quote),
        "spread": calculate_bid_ask_spread(agg.last_quote),
        "trade_intensity": calculate_trade_intensity(agg, window_duration_seconds),
        "volume_intensity": calculate_volume_intensity(agg, window_duration_seconds),
    }

    computed_at = clock() if clock else datetime.now(tz=UTC)

    return build_feature_record(
        symbol=result.symbol,
        values=values,
        feature_timestamp=result.window_end,
        computed_at=computed_at,
        feature_group=feature_group,
        feature_version=feature_version,
    )
