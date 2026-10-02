#!/usr/bin/env bash
# Downloads the Flink connector jars into jars/ (or $FLINK_JARS_DIR) and checks
# each against the SHA-1 published next to it on Maven Central.
#
# Keep the versions in step with processing/environment.py.
set -euo pipefail

FLINK_VERSION="2.2.1"
KAFKA_CONNECTOR_VERSION="5.0.0-2.2"

MAVEN="https://repo1.maven.org/maven2/org/apache/flink"
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
JARS_DIR="${FLINK_JARS_DIR:-$ROOT/jars}"

JARS=(
  "flink-sql-connector-kafka/${KAFKA_CONNECTOR_VERSION}/flink-sql-connector-kafka-${KAFKA_CONNECTOR_VERSION}.jar"
  "flink-sql-avro/${FLINK_VERSION}/flink-sql-avro-${FLINK_VERSION}.jar"
)

mkdir -p "$JARS_DIR"
for jar in "${JARS[@]}"; do
  name="$(basename "$jar")"
  target="$JARS_DIR/$name"
  if [[ -f "$target" ]]; then
    echo "Already present: $name"
    continue
  fi
  echo "Downloading $name"
  curl -fsSL -o "$target.part" "$MAVEN/$jar"
  expected="$(curl -fsSL "$MAVEN/$jar.sha1" | cut -d' ' -f1)"
  actual="$(sha1sum "$target.part" | cut -d' ' -f1)"
  if [[ "$expected" != "$actual" ]]; then
    rm -f "$target.part"
    echo "Checksum mismatch for $name (expected $expected, got $actual)" >&2
    exit 1
  fi
  mv "$target.part" "$target"
done
echo "Flink jars are in $JARS_DIR"
