"""Settings for BigQuery and Bigtable, kept apart from ingestion and Flink settings.

Credentials are deliberately not settings. The clients find them through Google's
Application Default Credentials, so no key is ever kept in .env (NFR-SECRET).
"""

import os
from dataclasses import dataclass
from pathlib import Path

from dotenv import dotenv_values

from config.settings import DEFAULT_ENV_FILE


@dataclass(frozen=True)
class BigQuerySettings:
    """Where history is stored.

    Attributes:
        project: Google Cloud project that holds the dataset.
        dataset: Dataset that holds the tables. It must already exist.
    """

    project: str
    dataset: str


@dataclass(frozen=True)
class BigtableSettings:
    """Where online features are stored.

    Attributes:
        project: Google Cloud project that holds the instance.
        instance: Bigtable instance. It must already exist.
        table: Table in the instance. It must already exist.
    """

    project: str
    instance: str
    table: str


def _read_required(names: tuple[str, ...], env_file: str | Path) -> list[str]:
    """Return the variables' values from the environment, then a .env file.

    Raises:
        ValueError: If a variable is missing or blank.
    """
    env = {**dotenv_values(dotenv_path=env_file), **os.environ}
    values = [(env.get(name) or "").strip() for name in names]

    missing = [name for name, value in zip(names, values, strict=True) if not value]
    if missing:
        raise ValueError(f"Missing required settings: {', '.join(missing)}")
    return values


def load_bigquery_settings(env_file: str | Path = DEFAULT_ENV_FILE) -> BigQuerySettings:
    """Build BigQuerySettings from the process environment, then a .env file.

    Raises:
        ValueError: If a variable is missing or blank.
    """
    project, dataset = _read_required(
        ("BIGQUERY_PROJECT", "BIGQUERY_DATASET"), env_file
    )
    return BigQuerySettings(project=project, dataset=dataset)


def load_bigtable_settings(env_file: str | Path = DEFAULT_ENV_FILE) -> BigtableSettings:
    """Build BigtableSettings from the process environment, then a .env file.

    Raises:
        ValueError: If a variable is missing or blank.
    """
    project, instance, table = _read_required(
        ("BIGTABLE_PROJECT", "BIGTABLE_INSTANCE", "BIGTABLE_TABLE"), env_file
    )
    return BigtableSettings(project=project, instance=instance, table=table)
