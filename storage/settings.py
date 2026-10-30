"""Settings for BigQuery, kept apart from ingestion and Flink settings.

Credentials are deliberately not settings. The client finds them through Google's
Application Default Credentials, so no key is ever kept in .env (NFR-SECRET).
"""

import os
from dataclasses import dataclass
from pathlib import Path

from dotenv import dotenv_values

from config.settings import DEFAULT_ENV_FILE

REQUIRED_VARIABLES = ("BIGQUERY_PROJECT", "BIGQUERY_DATASET")


@dataclass(frozen=True)
class BigQuerySettings:
    """Where history is stored.

    Attributes:
        project: Google Cloud project that holds the dataset.
        dataset: Dataset that holds the tables. It must already exist.
    """

    project: str
    dataset: str


def load_bigquery_settings(env_file: str | Path = DEFAULT_ENV_FILE) -> BigQuerySettings:
    """Build BigQuerySettings from the process environment, then a .env file.

    Raises:
        ValueError: If a variable is missing or blank.
    """
    env = {**dotenv_values(dotenv_path=env_file), **os.environ}
    values = {name: (env.get(name) or "").strip() for name in REQUIRED_VARIABLES}

    missing = [name for name, value in values.items() if not value]
    if missing:
        raise ValueError(f"Missing required settings: {', '.join(missing)}")

    return BigQuerySettings(
        project=values["BIGQUERY_PROJECT"], dataset=values["BIGQUERY_DATASET"]
    )
