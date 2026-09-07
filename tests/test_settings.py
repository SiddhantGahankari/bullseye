"""Tests for the environment-backed settings loader."""

from dataclasses import FrozenInstanceError, fields
from pathlib import Path

import pytest

from config.settings import DEFAULT_ENV_FILE, Settings, load_settings

ENV_NAMES = [setting.name.upper() for setting in fields(Settings)]
PROJECT_ROOT = Path(__file__).resolve().parent.parent
EXAMPLE_ENV_FILE = PROJECT_ROOT / ".env.example"


@pytest.fixture(autouse=True)
def clear_settings_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """Keep the developer's shell variables out of every test."""
    for name in ENV_NAMES:
        monkeypatch.delenv(name, raising=False)


@pytest.fixture
def env_file(tmp_path: Path) -> Path:
    """Write a .env file with every setting filled in."""
    path = tmp_path / ".env"
    path.write_text(
        "\n".join(f"{name}=file-{name.lower()}" for name in ENV_NAMES),
        encoding="utf-8",
    )
    return path


class TestLoadSettings:
    """Tests for building Settings from a .env file and the environment."""

    def test_loads_every_setting_from_env_file(self, env_file: Path) -> None:
        settings = load_settings(env_file=env_file)

        assert settings.alpaca_api_key == "file-alpaca_api_key"
        assert settings.kafka_market_events_dlt_topic == (
            "file-kafka_market_events_dlt_topic"
        )

    def test_default_env_file_is_in_project_root(self) -> None:
        assert DEFAULT_ENV_FILE == PROJECT_ROOT / ".env"

    def test_process_environment_overrides_env_file(
        self, env_file: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "broker:9092")

        settings = load_settings(env_file=env_file)

        assert settings.kafka_bootstrap_servers == "broker:9092"

    def test_loads_without_env_file(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        for name in ENV_NAMES:
            monkeypatch.setenv(name, "value")

        settings = load_settings(env_file=tmp_path / "missing.env")

        assert settings.alpaca_feed_url == "value"

    def test_missing_and_blank_settings_are_all_reported(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("ALPACA_API_SECRET", "   ")

        with pytest.raises(ValueError) as exc_info:
            load_settings(env_file=tmp_path / "missing.env")

        for name in ENV_NAMES:
            assert name in str(exc_info.value)

    def test_error_never_includes_secret_values(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("ALPACA_API_SECRET", "super-secret")

        with pytest.raises(ValueError) as exc_info:
            load_settings(env_file=tmp_path / "missing.env")

        assert "super-secret" not in str(exc_info.value)

    def test_repr_hides_credentials(self, env_file: Path) -> None:
        settings_repr = repr(load_settings(env_file=env_file))

        assert "file-alpaca_api_key" not in settings_repr
        assert "file-alpaca_api_secret" not in settings_repr
        assert "file-alpaca_feed_url" in settings_repr

    def test_settings_are_immutable(self, env_file: Path) -> None:
        settings = load_settings(env_file=env_file)

        with pytest.raises(FrozenInstanceError):
            settings.alpaca_api_key = "changed"

    def test_example_file_lists_every_setting_and_only_credentials_are_blank(
        self,
    ) -> None:
        with pytest.raises(ValueError) as exc_info:
            load_settings(env_file=EXAMPLE_ENV_FILE)

        assert str(exc_info.value) == (
            "Missing required settings: ALPACA_API_KEY, ALPACA_API_SECRET"
        )
