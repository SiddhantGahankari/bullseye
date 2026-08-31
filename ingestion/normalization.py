"""Provider-neutral event normalization layer."""

from collections.abc import Mapping
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any

from ingestion.models.events import QuoteEvent, TradeEvent


def _parse_timestamp(value: Any) -> datetime:
    """Parse various timestamp representations into timezone-aware UTC datetime.

    Supported formats:
        - datetime: Converted to UTC if timezone-aware, or assumed UTC if naive.
        - int / float: Epoch timestamp in seconds (<= 1e11) or milliseconds (> 1e11).
        - str: ISO 8601 string or numeric epoch string.
    """
    if isinstance(value, datetime):
        if value.tzinfo is None:
            return value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc)

    if isinstance(value, (int, float)):
        # Timestamps greater than 1e11 are in milliseconds (e.g., 1700000000000)
        timestamp_sec = value / 1000.0 if value > 1e11 else float(value)
        return datetime.fromtimestamp(timestamp_sec, tz=timezone.utc)

    if isinstance(value, str):
        val = value.strip()
        # Check if it's a numeric string
        try:
            num = float(val)
            return _parse_timestamp(num)
        except ValueError:
            pass

        # Parse ISO 8601 format (e.g., '2026-08-31T10:00:00Z')
        normalized_str = val.replace("Z", "+00:00")
        dt = datetime.fromisoformat(normalized_str)
        if dt.tzinfo is None:
            return dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)

    raise ValueError(f"Unsupported timestamp format: {type(value).__name__} ({value})")


def _to_decimal(value: Any) -> Decimal:
    """Convert float, int, str, or Decimal to Decimal preserving exact precision."""
    if isinstance(value, Decimal):
        return value
    if isinstance(value, (int, str)):
        return Decimal(str(value).strip())
    if isinstance(value, float):
        return Decimal(str(value))
    raise TypeError(f"Cannot convert {type(value).__name__} to Decimal: {value}")


def normalize_trade(payload: Mapping[str, Any], provider: str) -> TradeEvent:
    """Normalize a provider trade payload dictionary into a TradeEvent.

    Supports provider field mappings:
        - symbol: 'symbol', 'S', 's', 'sym'
        - price: 'price', 'p'
        - size: 'size', 's', 'v', 'vol', 'volume'
        - timestamp: 'event_time', 't', 'timestamp'

    Args:
        payload: Raw provider dictionary.
        provider: Provider identifier (e.g. 'alpaca', 'finnhub').

    Returns:
        A strongly-typed, immutable TradeEvent instance.
    """
    if not isinstance(payload, Mapping):
        type_name = type(payload).__name__
        raise TypeError(f"Payload must be a dictionary/mapping, got {type_name}")
    if not isinstance(provider, str) or not provider.strip():
        raise ValueError("Provider must be a non-empty string")

    p = dict(payload)

    # Symbol extraction
    symbol = p.get("symbol") or p.get("S")
    if symbol is None:
        # Fallback for finnhub style where 's' is symbol (when not used as size)
        symbol = p.get("s") if "p" in p and "v" in p else p.get("sym")
    if symbol is None:
        raise KeyError("Missing symbol field in trade payload")

    # Price extraction
    price_val = p.get("price") if "price" in p else p.get("p")
    if price_val is None:
        raise KeyError("Missing price field in trade payload")
    price = _to_decimal(price_val)

    # Size extraction:
    # Alpaca uses 's' (with 'S' as symbol), Finnhub uses 'v' (with 's' as symbol),
    # generic payloads use 'size' or 'volume'.
    size_val = None
    if "size" in p:
        size_val = p["size"]
    elif "v" in p:
        size_val = p["v"]
    elif "volume" in p:
        size_val = p["volume"]
    elif "s" in p and any(k in p for k in ("S", "symbol", "sym")):
        size_val = p["s"]

    if size_val is None:
        raise KeyError("Missing size/volume field in trade payload")
    size = int(size_val)

    # Timestamp extraction: Alpaca uses 't' (RFC3339), Finnhub uses 't' (epoch ms)
    time_val = (
        p.get("event_time") if "event_time" in p else p.get("t", p.get("timestamp"))
    )
    if time_val is None:
        raise KeyError("Missing timestamp field in trade payload")
    event_time = _parse_timestamp(time_val)

    return TradeEvent(
        symbol=str(symbol).strip().upper(),
        price=price,
        size=size,
        event_time=event_time,
        provider=provider.strip().lower(),
    )


def normalize_quote(payload: Mapping[str, Any], provider: str) -> QuoteEvent:
    """Normalize a provider quote payload dictionary into a QuoteEvent.

    Supports provider field mappings:
        - symbol: 'symbol', 'S', 's', 'sym'
        - bid_price: 'bid_price', 'bp', 'b'
        - ask_price: 'ask_price', 'ap', 'a'
        - bid_size: 'bid_size', 'bs'
        - ask_size: 'ask_size', 'as'
        - timestamp: 'event_time', 't', 'timestamp'

    Args:
        payload: Raw provider dictionary.
        provider: Provider identifier (e.g. 'alpaca', 'finnhub').

    Returns:
        A strongly-typed, immutable QuoteEvent instance.
    """
    if not isinstance(payload, Mapping):
        type_name = type(payload).__name__
        raise TypeError(f"Payload must be a dictionary/mapping, got {type_name}")
    if not isinstance(provider, str) or not provider.strip():
        raise ValueError("Provider must be a non-empty string")

    p = dict(payload)

    # Symbol extraction
    symbol = p.get("symbol") or p.get("S") or p.get("s") or p.get("sym")
    if symbol is None:
        raise KeyError("Missing symbol field in quote payload")

    # Bid price extraction: Alpaca uses 'bp', Finnhub / generic uses 'bid_price' or 'b'
    bid_price_val = None
    for k in ("bid_price", "bp", "b"):
        if k in p:
            bid_price_val = p[k]
            break
    if bid_price_val is None:
        raise KeyError("Missing bid price field in quote payload")
    bid_price = _to_decimal(bid_price_val)

    # Ask price extraction: Alpaca uses 'ap', Finnhub / generic uses 'ask_price' or 'a'
    ask_price_val = None
    for k in ("ask_price", "ap", "a"):
        if k in p:
            ask_price_val = p[k]
            break
    if ask_price_val is None:
        raise KeyError("Missing ask price field in quote payload")
    ask_price = _to_decimal(ask_price_val)

    # Bid size extraction: Alpaca uses 'bs', Finnhub / generic uses 'bid_size'
    bid_size_val = p.get("bid_size") if "bid_size" in p else p.get("bs", 0)
    bid_size = int(bid_size_val)

    # Ask size extraction: Alpaca uses 'as', Finnhub / generic uses 'ask_size'
    ask_size_val = p.get("ask_size") if "ask_size" in p else p.get("as", 0)
    ask_size = int(ask_size_val)

    # Timestamp extraction
    time_val = (
        p.get("event_time") if "event_time" in p else p.get("t", p.get("timestamp"))
    )
    if time_val is None:
        raise KeyError("Missing timestamp field in quote payload")
    event_time = _parse_timestamp(time_val)

    return QuoteEvent(
        symbol=str(symbol).strip().upper(),
        bid_price=bid_price,
        ask_price=ask_price,
        bid_size=bid_size,
        ask_size=ask_size,
        event_time=event_time,
        provider=provider.strip().lower(),
    )
