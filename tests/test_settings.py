"""Tests for the environment-backed settings loader."""

import sys
from dataclasses import FrozenInstanceError, fields
from pathlib import Path
from types import ModuleType, SimpleNamespace

import pytest

from config.secrets import read_secret_manager
from config.settings import DEFAULT_ENV_FILE, Settings, load_settings

ENV_NAMES = [setting.name.upper() for setting in fields(Settings)]
PROJECT_ROOT = Path(__file__).resolve().parent.parent
EXAMPLE_ENV_FILE = PROJECT_ROOT / ".env.example"


@pytest.fixture(autouse=True)
def clear_settings_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """Keep the developer's shell variables out of every test."""
    for name in [*ENV_NAMES, "SECRET_MANAGER_PROJECT"]:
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


class TestSecretManagerCredentials:
    """Tests for reading the Alpaca credentials from Secret Manager."""

    @staticmethod
    def fake_reader(project: str, secret_id: str) -> str:
        return f"{project}/{secret_id}"

    def test_credentials_come_from_the_named_project(
        self, env_file: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("SECRET_MANAGER_PROJECT", " my-project ")

        settings = load_settings(env_file=env_file, secret_reader=self.fake_reader)

        assert settings.alpaca_api_key == "my-project/alpaca-api-key"
        assert settings.alpaca_api_secret == "my-project/alpaca-api-secret"

    def test_other_settings_still_come_from_the_environment(
        self, env_file: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("SECRET_MANAGER_PROJECT", "my-project")

        settings = load_settings(env_file=env_file, secret_reader=self.fake_reader)

        assert settings.alpaca_feed_url == "file-alpaca_feed_url"

    def test_no_env_credentials_are_needed(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("SECRET_MANAGER_PROJECT", "my-project")

        settings = load_settings(
            env_file=EXAMPLE_ENV_FILE, secret_reader=self.fake_reader
        )

        assert settings.alpaca_api_key == "my-project/alpaca-api-key"

    @pytest.mark.parametrize("project", [None, "", "   "])
    def test_without_a_project_secret_manager_is_not_called(
        self, env_file: Path, monkeypatch: pytest.MonkeyPatch, project: str | None
    ) -> None:
        if project is not None:
            monkeypatch.setenv("SECRET_MANAGER_PROJECT", project)

        def fail(_project: str, _secret_id: str) -> str:
            raise AssertionError("Secret Manager must not be called")

        settings = load_settings(env_file=env_file, secret_reader=fail)

        assert settings.alpaca_api_key == "file-alpaca_api_key"

    def test_an_empty_secret_is_reported_without_its_project(
        self, env_file: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("SECRET_MANAGER_PROJECT", "my-project")

        with pytest.raises(ValueError, match="ALPACA_API_KEY"):
            load_settings(env_file=env_file, secret_reader=lambda _p, _s: "")

    def test_repr_hides_secret_manager_values(
        self, env_file: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("SECRET_MANAGER_PROJECT", "my-project")

        settings = load_settings(env_file=env_file, secret_reader=self.fake_reader)

        assert "alpaca-api-key" not in repr(settings)
        assert "alpaca-api-secret" not in repr(settings)


def test_read_secret_manager_asks_for_the_latest_version(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    requested = []

    class FakeClient:
        def access_secret_version(self, *, name: str) -> SimpleNamespace:
            requested.append(name)
            return SimpleNamespace(payload=SimpleNamespace(data=b" value\n"))

    module = ModuleType("google.cloud.secretmanager")
    module.SecretManagerServiceClient = FakeClient
    monkeypatch.setitem(sys.modules, "google.cloud.secretmanager", module)
    monkeypatch.setitem(sys.modules, "google", ModuleType("google"))
    monkeypatch.setitem(sys.modules, "google.cloud", ModuleType("google.cloud"))

    assert read_secret_manager("my-project", "alpaca-api-key") == "value"
    assert requested == ["projects/my-project/secrets/alpaca-api-key/versions/latest"]
