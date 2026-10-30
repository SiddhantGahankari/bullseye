"""Bigtable row layout for the online feature store (MOD-ONLINE-BT).

These are pure functions with no Bigtable import, so they are tested without one.

Each symbol, feature group and version has one row. Every write adds cells stamped
with the record's feature_timestamp, so:

- The latest value is a single-row read, however often features are written.
- A late correction to an old window cannot replace a newer value, because its cells
  have an older timestamp.
- A recompute of the same window replaces the earlier value, because its cells have
  the same timestamp. This also makes retried writes safe.
"""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from typing import Protocol

from features.registry.records import FeatureRecord, FeatureValue

# Must match the column families in infra/terraform/bigtable.tf;
# tests/test_access_policy.py checks that they agree.
FEATURES_FAMILY = "f"
METADATA_FAMILY = "m"

_KEY_SEPARATOR = "#"
_METADATA_COLUMNS = ("feature_timestamp", "computed_at", "available_at")


class StoredCell(Protocol):
    """The parts of a cell read back from Bigtable that this module uses."""

    value: bytes
    timestamp_micros: int


@dataclass(frozen=True, slots=True)
class OnlineCell:
    """One value to write.

    Attributes:
        family: Column family.
        column: Column qualifier.
        value: Encoded value.
    """

    family: str
    column: str
    value: bytes


@dataclass(frozen=True, slots=True)
class OnlineRow:
    """A record laid out for Bigtable. A row is written atomically.

    Attributes:
        row_key: The row to write.
        timestamp: Cell timestamp for every cell, the record's feature_timestamp.
        cells: The values to write.
    """

    row_key: bytes
    timestamp: datetime
    cells: tuple[OnlineCell, ...]


def build_row_key(*, symbol: str, feature_group: str, feature_version: int) -> bytes:
    """Return the key of the row holding a symbol's features.

    Raises:
        ValueError: If a part contains the separator, which could make two different
            rows share a key.
    """
    for part in (symbol, feature_group):
        if _KEY_SEPARATOR in part:
            raise ValueError(f"{part!r} must not contain {_KEY_SEPARATOR!r}")
    return f"{symbol}#{feature_group}#v{feature_version}".encode()


def encode_value(value: FeatureValue) -> bytes:
    """Encode a feature value with a type tag, so that it reads back unchanged.

    None is stored rather than left out. Otherwise reading the latest cells would
    show the value of an older window for that feature.
    """
    if value is None:
        return b"n:"
    if isinstance(value, Decimal):
        return f"d:{value}".encode()
    if isinstance(value, float):
        return f"f:{value!r}".encode()
    return f"i:{value}".encode()


def decode_value(encoded: bytes) -> FeatureValue:
    """Return the feature value that encode_value encoded.

    Raises:
        ValueError: If the bytes were not written by encode_value.
    """
    tag, separator, text = encoded.decode("utf-8").partition(":")
    if separator and tag == "n" and not text:
        return None
    if separator and tag == "d":
        return Decimal(text)
    if separator and tag == "f":
        return float(text)
    if separator and tag == "i":
        return int(text)
    raise ValueError(f"Not an encoded feature value: {encoded!r}")


def to_online_row(record: FeatureRecord) -> OnlineRow:
    """Lay out a record as one row of cells stamped with its feature_timestamp."""
    metadata = [
        OnlineCell(
            family=METADATA_FAMILY,
            column=name,
            value=getattr(record, name).isoformat().encode(),
        )
        for name in _METADATA_COLUMNS
    ]
    features = [
        OnlineCell(family=FEATURES_FAMILY, column=name, value=encode_value(value))
        for name, value in record.values.items()
    ]
    return OnlineRow(
        row_key=build_row_key(
            symbol=record.symbol,
            feature_group=record.feature_group,
            feature_version=record.feature_version,
        ),
        timestamp=record.feature_timestamp,
        cells=(*metadata, *features),
    )


def _newest_cells(
    family: Mapping[bytes, Sequence[StoredCell]], newest_micros: int
) -> dict[str, bytes]:
    """Return each column's value at the newest timestamp, skipping older columns."""
    return {
        column.decode("utf-8"): cell.value
        for column, cells in family.items()
        for cell in cells
        if cell.timestamp_micros == newest_micros
    }


def from_online_cells(
    *,
    symbol: str,
    feature_group: str,
    feature_version: int,
    cells: Mapping[str, Mapping[bytes, Sequence[StoredCell]]],
) -> FeatureRecord:
    """Rebuild the newest record from a row's cells, in Bigtable's two-level layout.

    Only cells at the newest timestamp are used, so one record's values are never
    mixed with an older record's.

    Raises:
        ValueError: If the row has no feature or metadata cells at that timestamp, so
            it was not written by to_online_row.
    """
    features = cells.get(FEATURES_FAMILY, {})
    metadata = cells.get(METADATA_FAMILY, {})
    timestamps = [
        cell.timestamp_micros
        for family in (features, metadata)
        for column_cells in family.values()
        for cell in column_cells
    ]
    if not timestamps:
        raise ValueError(f"Row for {symbol} holds no cells")
    newest_micros = max(timestamps)

    times = _newest_cells(metadata, newest_micros)
    missing = [name for name in _METADATA_COLUMNS if name not in times]
    if missing:
        raise ValueError(f"Row for {symbol} is missing {', '.join(missing)}")

    return FeatureRecord(
        symbol=symbol,
        feature_group=feature_group,
        feature_version=feature_version,
        feature_timestamp=datetime.fromisoformat(times["feature_timestamp"].decode()),
        computed_at=datetime.fromisoformat(times["computed_at"].decode()),
        available_at=datetime.fromisoformat(times["available_at"].decode()),
        values={
            name: decode_value(value)
            for name, value in _newest_cells(features, newest_micros).items()
        },
    )
