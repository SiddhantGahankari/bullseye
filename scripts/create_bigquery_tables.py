"""Create the BigQuery history tables if they do not exist.

Run once after Terraform has created the dataset, and again after adding a feature
group. Safe to rerun: every statement is CREATE TABLE IF NOT EXISTS.

    uv run python -m scripts.create_bigquery_tables
"""

from features.registry.catalog import FeatureGroupDefinition, default_registry
from storage.bigquery_store import BigQueryHistoryStore, create_bigquery_client
from storage.bigquery_tables import FeatureColumn
from storage.settings import load_bigquery_settings

# Registry types to BigQuery column types. Decimals use BIGNUMERIC because a
# division such as VWAP has more decimal places than NUMERIC holds.
_SQL_TYPES = {"int": "INT64", "float": "FLOAT64", "decimal": "BIGNUMERIC"}


def feature_columns(group: FeatureGroupDefinition) -> list[FeatureColumn]:
    """Return a feature group's columns.

    Raises:
        ValueError: If a feature has a type a feature table cannot hold.
    """
    columns = []
    for feature in group.features.values():
        sql_type = _SQL_TYPES.get(feature.data_type)
        if sql_type is None:
            raise ValueError(
                f"{group.name}.{feature.name} has type {feature.data_type!r}, "
                "which a feature table cannot hold"
            )
        columns.append(FeatureColumn(feature.name, sql_type))
    return columns


def main() -> None:
    settings = load_bigquery_settings()
    store = BigQueryHistoryStore(create_bigquery_client(settings), settings)

    store.ensure_raw_events_table()
    print(f"ok  {settings.project}.{settings.dataset}.market_events")

    # One table per group name; the newest version defines its columns.
    for name in sorted({group.name for group in default_registry}):
        group = default_registry.get_latest(name)
        store.ensure_feature_table(group.name, feature_columns(group))
        print(f"ok  {settings.project}.{settings.dataset}.{group.name}")


if __name__ == "__main__":
    main()
