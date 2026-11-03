"""Reconciliation utility comparing Bigtable latest values with BigQuery historical records."""

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from typing import Any

from features.registry.records import (
    FEATURE_GROUP_MARKET_MICROSTRUCTURE,
    FEATURE_METADATA_FIELDS,
    FEATURE_VERSION,
    FeatureRecord,
)
from storage.bigquery_store import BigQueryHistoryStore
from storage.bigtable_store import OnlineFeatureStore


@dataclass(frozen=True, slots=True)
class Discrepancy:
    """A detected mismatch between Bigtable latest state and BigQuery records.

    Attributes:
        symbol: Ticker symbol.
        kind: 'missing_in_bigquery', 'missing_in_bigtable', 'timestamp_mismatch', or 'value_mismatch'.
        feature_name: Name of the feature if discrepancy is value-specific, or None.
        bigtable_value: The value or timestamp observed in Bigtable.
        bigquery_value: The value or timestamp observed in BigQuery.
        description: Readable details.
    """

    symbol: str
    kind: str
    feature_name: str | None
    bigtable_value: Any
    bigquery_value: Any
    description: str


@dataclass(frozen=True, slots=True)
class ReconciliationReport:
    """Summary report produced by comparing Bigtable and BigQuery records.

    Attributes:
        symbols_checked: Total tickers audited.
        matched_count: Number of tickers perfectly consistent between stores.
        discrepancies: List of detected Discrepancies.
    """

    symbols_checked: int
    matched_count: int
    discrepancies: list[Discrepancy]

    @property
    def is_consistent(self) -> bool:
        """True if no discrepancies were found across all checked symbols."""
        return len(self.discrepancies) == 0


def compare_records(
    symbol: str,
    bt_record: FeatureRecord | None,
    bq_record: FeatureRecord | None,
) -> list[Discrepancy]:
    """Compare a symbol's record from Bigtable with its newest counterpart in BigQuery."""
    discrepancies: list[Discrepancy] = []

    if bt_record is None and bq_record is None:
        return []

    if bt_record is not None and bq_record is None:
        discrepancies.append(
            Discrepancy(
                symbol=symbol,
                kind="missing_in_bigquery",
                feature_name=None,
                bigtable_value=bt_record.feature_timestamp,
                bigquery_value=None,
                description=f"{symbol} present in Bigtable but absent in BigQuery",
            )
        )
        return discrepancies

    if bt_record is None and bq_record is not None:
        discrepancies.append(
            Discrepancy(
                symbol=symbol,
                kind="missing_in_bigtable",
                feature_name=None,
                bigtable_value=None,
                bigquery_value=bq_record.feature_timestamp,
                description=f"{symbol} present in BigQuery but absent in Bigtable",
            )
        )
        return discrepancies

    assert bt_record is not None and bq_record is not None

    # Check timestamps: feature_timestamp, available_at
    if bt_record.feature_timestamp != bq_record.feature_timestamp:
        discrepancies.append(
            Discrepancy(
                symbol=symbol,
                kind="timestamp_mismatch",
                feature_name="feature_timestamp",
                bigtable_value=bt_record.feature_timestamp,
                bigquery_value=bq_record.feature_timestamp,
                description=(
                    f"Timestamp mismatch for {symbol}: "
                    f"Bigtable={bt_record.feature_timestamp.isoformat()}, "
                    f"BigQuery={bq_record.feature_timestamp.isoformat()}"
                ),
            )
        )

    if bt_record.available_at != bq_record.available_at:
        discrepancies.append(
            Discrepancy(
                symbol=symbol,
                kind="timestamp_mismatch",
                feature_name="available_at",
                bigtable_value=bt_record.available_at,
                bigquery_value=bq_record.available_at,
                description=(
                    f"available_at mismatch for {symbol}: "
                    f"Bigtable={bt_record.available_at.isoformat()}, "
                    f"BigQuery={bq_record.available_at.isoformat()}"
                ),
            )
        )

    # Check values
    all_feature_names = set(bt_record.values.keys()) | set(bq_record.values.keys())
    for feat in all_feature_names:
        bt_val = bt_record.values.get(feat)
        bq_val = bq_record.values.get(feat)
        if bt_val != bq_val:
            discrepancies.append(
                Discrepancy(
                    symbol=symbol,
                    kind="value_mismatch",
                    feature_name=feat,
                    bigtable_value=bt_val,
                    bigquery_value=bq_val,
                    description=f"Value mismatch for {symbol}.{feat}: BT={bt_val!r} != BQ={bq_val!r}",
                )
            )

    return discrepancies


class StorageReconciler:
    """Audits consistency between Bigtable online values and BigQuery historical snapshots."""

    def __init__(
        self,
        online_store: OnlineFeatureStore,
        history_store: BigQueryHistoryStore,
    ) -> None:
        self._online_store = online_store
        self._history_store = history_store

    def reconcile_symbol(
        self,
        symbol: str,
        bq_latest_record: FeatureRecord | None,
        feature_group: str = FEATURE_GROUP_MARKET_MICROSTRUCTURE,
        feature_version: int = FEATURE_VERSION,
    ) -> list[Discrepancy]:
        """Audit a single symbol by reading Bigtable and comparing with supplied BigQuery record."""
        bt_record = self._online_store.read_latest(
            symbol,
            feature_group=feature_group,
            feature_version=feature_version,
        )
        return compare_records(symbol, bt_record, bq_latest_record)

    def reconcile_symbols(
        self,
        symbols_with_bq_records: dict[str, FeatureRecord | None],
        feature_group: str = FEATURE_GROUP_MARKET_MICROSTRUCTURE,
        feature_version: int = FEATURE_VERSION,
    ) -> ReconciliationReport:
        """Audit a batch of symbols, generating a ReconciliationReport."""
        all_discrepancies: list[Discrepancy] = []
        matched_count = 0

        for symbol, bq_rec in symbols_with_bq_records.items():
            diffs = self.reconcile_symbol(
                symbol,
                bq_rec,
                feature_group=feature_group,
                feature_version=feature_version,
            )
            if diffs:
                all_discrepancies.extend(diffs)
            else:
                matched_count += 1

        return ReconciliationReport(
            symbols_checked=len(symbols_with_bq_records),
            matched_count=matched_count,
            discrepancies=all_discrepancies,
        )
