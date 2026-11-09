"""Typed application settings loaded from the environment and a local .env file."""

import os
from dataclasses import dataclass, field, fields
from pathlib import Path

from dotenv import dotenv_values

from config.secrets import ALPACA_SECRET_IDS, SecretReader, read_secret_manager

DEFAULT_ENV_FILE = Path(__file__).resolve().parent.parent / ".env"
# Streamed by run_ingestion.py and shown in the dashboard when no symbols are given.
DEFAULT_SYMBOLS = ("AAPL", "MSFT", "NVDA", "TSLA", "AMZN", "GOOGL", "META", "AMD")


@dataclass(frozen=True)
class Settings:
    """Runtime settings; each field is read from its upper-cased env variable."""

    # repr=False keeps credentials out of logs and tracebacks (NFR-SECRET).
    alpaca_api_key: str = field(repr=False)
    alpaca_api_secret: str = field(repr=False)
    alpaca_feed_url: str
    kafka_bootstrap_servers: str
    kafka_market_events_topic: str
    kafka_market_events_dlt_topic: str


def load_settings(
    env_file: str | Path = DEFAULT_ENV_FILE,
    *,
    secret_reader: SecretReader = read_secret_manager,
) -> Settings:
    """Build Settings from the process environment, falling back to a .env file.

    When SECRET_MANAGER_PROJECT is set, the Alpaca credentials come from that
    project's Secret Manager and any credentials in the environment are ignored.

    Args:
        env_file: Path to a .env file. Defaults to the one in the project root.
            A missing file is not an error.
        secret_reader: Reads a secret, given a project and a secret id.

    Returns:
        The populated, immutable settings.

    Raises:
        ValueError: If any variable is missing or blank. The message names the
            variables but never includes their values.
    """
    env = {**dotenv_values(dotenv_path=env_file), **os.environ}
    values = {
        setting.name: (env.get(setting.name.upper()) or "").strip()
        for setting in fields(Settings)
    }

    secret_project = (env.get("SECRET_MANAGER_PROJECT") or "").strip()
    if secret_project:
        for name, secret_id in ALPACA_SECRET_IDS.items():
            values[name] = secret_reader(secret_project, secret_id)

    missing = [name.upper() for name, value in values.items() if not value]
    if missing:
        raise ValueError(f"Missing required settings: {', '.join(missing)}")

    return Settings(**values)
