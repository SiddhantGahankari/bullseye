# Running the whole pipeline locally

Alpaca test feed (FAKEPACA) → `scripts/run_ingestion.py` → Kafka → Flink job →
Bigtable emulator → serving API (:8000) → Streamlit dashboard (:8501).

BigQuery has no emulator. When `BIGQUERY_PROJECT` is empty (as in `.env.example`),
the Flink job logs `... that store is disabled` and writes features to Bigtable
only. To also write history, set `BIGQUERY_PROJECT`/`BIGQUERY_DATASET` and
Application Default Credentials for a real project.

## Prerequisites (Arch Linux)

```bash
sudo pacman -S --needed docker jdk17-openjdk
```

```bash
sudo systemctl enable --now docker
```

PyFlink 2.2.1 needs JDK 11 or 17 (`java -version`). `JAVA_HOME` is optional
when `java` is on `PATH`. Install uv as described in the README.

`.env` needs `ALPACA_API_KEY`, `ALPACA_API_SECRET`, an empty
`SECRET_MANAGER_PROJECT`, and non-empty `BIGTABLE_PROJECT`, `BIGTABLE_INSTANCE`
and `BIGTABLE_TABLE` (any names work against the emulator, e.g. `local`,
`bullseye-online`, `online_features`). Copy `.env.example` and fill these in.

## One-time setup

From the `bullseye/` folder:

```bash
uv sync --group flink --group bigtable --group serving
```

```bash
bash scripts/fetch_flink_jars.sh
```

## Start the containers

```bash
docker run -d --name bullseye-kafka -p 9092:9092 apache/kafka:4.1.0
```

```bash
docker run -d --name bullseye-bigtable -p 8086:8086 gcr.io/google.com/cloudsdktool/google-cloud-cli:emulators gcloud beta emulators bigtable start --host-port=0.0.0.0:8086
```

If they already exist, use `docker start bullseye-kafka bullseye-bigtable`.
The Bigtable emulator keeps data in memory only, so after it restarts, create the table again:

```bash
BIGTABLE_EMULATOR_HOST=localhost:8086 uv run --group bigtable python scripts/init_bigtable_emulator.py
```

It prints `Created online_features ...` or `online_features is ready`, and refuses to run
without `BIGTABLE_EMULATOR_HOST`, so it cannot touch real Bigtable.

## Run it: four terminals, all in `bullseye/`

Terminals 2-4 need the emulator variable. Without it, the Google client goes to real Bigtable:

```bash
export BIGTABLE_EMULATOR_HOST=localhost:8086
```

**Terminal 1: ingestion**

```bash
ALPACA_FEED_URL=wss://stream.data.alpaca.markets/v2/test uv run python scripts/run_ingestion.py
```

With no symbols on the test feed it subscribes to FAKEPACA. Pass symbols to
override (`... run_ingestion.py AAPL MSFT` on a real feed). Ctrl+C flushes the
producer, then the dead-letter publisher.

Check: the log shows `Alpaca stream handshake confirmed`, with no repeated
`connection limit exceeded`. Offsets grow by about 2 events every 5 s:

```bash
docker exec bullseye-kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic market-events
```

**Terminal 2: Flink job**

```bash
uv run --group flink --group bigtable python -m processing.job
```

Check: it prints `MarketEventEnvelope(...)` per event. About a minute after start
(the window end plus the 2 s out-of-orderness), it prints `WindowResult(...)` lines and then
`stored FAKEPACA @ <minute>` once per minute. Checkpoints go to `checkpoints/`
(git-ignored).

**Terminal 3: serving API**

```bash
uv run --group serving --group bigtable uvicorn --factory serving.app:create_app --port 8000
```

Check:

```bash
curl -s localhost:8000/ready
```

```bash
curl -s localhost:8000/features/FAKEPACA
```

`/ready` returns `"status":"ready"`. `/features/FAKEPACA` returns `vwap`, `volume`,
`trade_count`, `quote_count`, `open/high/low/close_price`, `mid_price`, `spread`,
`trade_intensity`, `volume_intensity`, and `is_stale: false`.

**Terminal 4: dashboard**

```bash
uv run --group serving streamlit run dashboard/app.py --server.headless true --server.port 8501
```

Open http://localhost:8501 and look up FAKEPACA.

## Tests

```bash
uv run ruff check . && uv run pytest
```

```bash
BULLSEYE_TEST_KAFKA_BOOTSTRAP=localhost:9092 uv run --group flink pytest -m "flink or kafka"
```

## Troubleshooting

- **`Rate limited [406]: connection limit exceeded`**: Alpaca allows one stream
  connection per account. Another `run_ingestion.py` is still running
  (`pgrep -af run_ingestion`); stop it.
- **No `stored ...` lines**: windows fire only when the watermark passes the window
  end, and the watermark advances only while events arrive. FAKEPACA sends one
  trade and one quote every ~5 s, which is enough. Idle Kafka partitions stop holding the watermark back after
  `FLINK_SOURCE_IDLE_TIMEOUT_MS` (5 s). If ingestion stops, the last window
  never closes. Also check that `BIGTABLE_*` are set; otherwise the job logs that
  the store is disabled.
- **`/ready` is 503 or `/features` is 404**: the serving API was started without
  `BIGTABLE_EMULATOR_HOST`, or the emulator restarted and lost the table. Run
  `init_bigtable_emulator.py`, then restart the Flink job, because the client's
  writes fail without the table.
- **`Attribute "app" not found`**: start uvicorn with
  `--factory serving.app:create_app`.
- **The job re-reads from the last committed offset**: the consumer group
  (`FLINK_CONSUMER_GROUP`) commits on checkpoints. A restart resumes there, so old windows
  are rewritten. That is harmless, because the cell is the same window.
- **Java errors at startup**: check `java -version` reports 11 or 17 and that
  `jars/` holds the two jars from `fetch_flink_jars.sh`.
