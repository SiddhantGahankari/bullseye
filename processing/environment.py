"""Builds the Flink execution environment with the connector jars it needs.

PyFlink is an optional dependency (``uv sync --group flink``) and needs a JDK, so
it is imported inside create_environment. The rest of this module, and of the
processing package, imports without it.
"""

from pathlib import Path
from typing import TYPE_CHECKING

from processing.settings import FlinkSettings

if TYPE_CHECKING:
    from pyflink.datastream import StreamExecutionEnvironment
    from pyflink.table import StreamTableEnvironment

# Keep in step with the apache-flink pin in pyproject.toml and with
# scripts/fetch_flink_jars.sh; tests/test_flink_environment.py checks both.
FLINK_VERSION = "2.2.1"
KAFKA_CONNECTOR_VERSION = "5.0.0-2.2"

REQUIRED_JARS = (
    f"flink-sql-connector-kafka-{KAFKA_CONNECTOR_VERSION}.jar",
    f"flink-sql-avro-{FLINK_VERSION}.jar",
)
FETCH_SCRIPT = "scripts/fetch_flink_jars.sh"


def required_jar_paths(jars_dir: Path) -> list[Path]:
    """Return the connector jar paths, raising if any has not been downloaded.

    Raises:
        FileNotFoundError: If a jar is missing. The message names each one and the
            script that downloads them.
    """
    paths = [jars_dir / name for name in REQUIRED_JARS]
    missing = [path.name for path in paths if not path.is_file()]
    if missing:
        raise FileNotFoundError(
            f"Missing Flink jars in {jars_dir}: {', '.join(missing)}. "
            f"Run {FETCH_SCRIPT} to download them."
        )
    return paths


def create_environment(
    settings: FlinkSettings,
) -> tuple["StreamExecutionEnvironment", "StreamTableEnvironment"]:
    """Create streaming and table environments that share one job.

    Raises:
        FileNotFoundError: If a connector jar is missing.
        ImportError: If PyFlink is not installed.
    """
    from pyflink.datastream import StreamExecutionEnvironment
    from pyflink.table import EnvironmentSettings, StreamTableEnvironment

    jar_urls = [
        path.resolve().as_uri() for path in required_jar_paths(settings.jars_dir)
    ]

    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(settings.parallelism)
    env.add_jars(*jar_urls)

    table_env = StreamTableEnvironment.create(
        env, environment_settings=EnvironmentSettings.in_streaming_mode()
    )
    # The table planner loads connectors through its own class loader.
    table_env.get_config().set("pipeline.jars", ";".join(jar_urls))
    return env, table_env
