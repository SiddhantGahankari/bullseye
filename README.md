# Bullseye

Bullseye is a low-latency stock-market feature pipeline designed for real-time market data ingestion, stream processing, feature computation, and serving.

## Architecture

```text
Market Data Provider → Kafka → Apache Flink → BigQuery / Bigtable → Serving API → Dashboard
```

See [docs/architecture.md](docs/architecture.md) for the components, data model, time semantics and failure handling.

## Project Structure

```text
bullseye/
├── config/                  # Typed settings loaded from the environment & .env
├── ingestion/               # Market data client and ingestion pipeline
│   ├── models/              # Normalized event data models (field types only)
│   ├── providers/           # Provider clients, reconnect & retry policy
│   └── validation/          # Business rules for events
├── streaming/               # Kafka topics, partitioning, producer & Avro schema
│   └── schemas/             # Versioned Avro schemas (market_event.v1.avsc)
├── processing/              # Flink job: Kafka source, decoding, event time, windows
├── features/                # Real-time feature pipeline components
│   ├── calculations/        # Window aggregates and feature math (VWAP, volume, spread, etc.)
│   ├── registry/            # Versioned feature records & metadata
│   └── pit.py               # Point-in-time feature retrieval
├── storage/                 # BigQuery history store and Bigtable online store
├── infra/terraform/         # Service accounts, roles, secrets and data stores
├── benchmarks/              # Ingestion & Kafka throughput benchmarks
├── scripts/                 # Helper scripts (Flink connector jar download)
├── docs/                    # Architecture & logical data model
├── tests/                   # Unit and integration tests
├── .env.example             # Template for local settings
├── pyproject.toml           # Project packaging & tool configuration
└── uv.lock                  # Locked dependency versions
```

## Getting Started

### Prerequisites

- Python `>= 3.11`
- [uv](https://docs.astral.sh/uv/) (fast Python package and project manager)

#### Installing uv

- **Linux / macOS**:
  ```bash
  curl -LsSf https://astral.sh/uv/install.sh | sh
  ```

- **Windows**:
  ```powershell
  powershell -ExecutionPolicy ByPass -c "irm https://astral.sh/uv/install.ps1 | iex"
  ```

- **Or via pip**:
  ```bash
  pip install uv
  ```

### Setup Environment & Sync Dependencies

1. Synchronize dependencies and create the virtual environment automatically:

   ```bash
   uv sync
   ```

   This creates the local `.venv`, installs Bullseye in editable mode, and installs the runtime and development dependencies locked by `uv.lock`.

2. Configure local environment variables:

   Copy `.env.example` to `.env` and configure your local credentials:

   ```bash
   cp .env.example .env
   ```

   > **Note**: `.env` is ignored by git to protect credentials. Never commit secrets or hardcode sensitive values into source files.

### Code Quality & Testing

- **Run linter**:
  ```bash
  uv run ruff check .
  ```

- **Run code formatter check**:
  ```bash
  uv run ruff format --check .
  ```

- **Format code**:
  ```bash
  uv run ruff format .
  ```

- **Run tests**:
  ```bash
  uv run pytest
  ```

## Configuration

`load_settings()` reads these variables from the process environment, then from `.env`. Every variable is required, and a missing or blank one raises an error naming it.

| Variable | Purpose |
| --- | --- |
| `ALPACA_API_KEY` | Alpaca API key |
| `ALPACA_API_SECRET` | Alpaca API secret |
| `ALPACA_FEED_URL` | Alpaca market data WebSocket URL |
| `KAFKA_BOOTSTRAP_SERVERS` | Comma-separated Kafka broker addresses |
| `KAFKA_MARKET_EVENTS_TOPIC` | Topic for valid market events |
| `KAFKA_MARKET_EVENTS_DLT_TOPIC` | Dead-letter topic for events that can't be processed |

## Usage

Create the Kafka topics. `ensure_topics` skips any that already exist and defaults to one replica for a local broker, so pass `replication_factor=3` on a real cluster:

```python
from config import load_settings
from streaming import ensure_topics

settings = load_settings()
ensure_topics(
    settings.kafka_bootstrap_servers,
    topics=[
        settings.kafka_market_events_topic,
        settings.kafka_market_events_dlt_topic,
    ],
)
```

Stream market data. `run()` reconnects and resubscribes after dropped connections using exponential backoff. It raises on fatal errors such as rejected credentials, or after 10 failed attempts in a row, and stops when you call `disconnect()`:

```python
import asyncio

from config import load_settings
from ingestion.providers import AlpacaWebSocketClient

settings = load_settings()
client = AlpacaWebSocketClient(
    api_key=settings.alpaca_api_key,
    api_secret=settings.alpaca_api_secret,
    feed_url=settings.alpaca_feed_url,
    on_trade=print,
    on_quote=print,
    on_error=print,
)
asyncio.run(client.run(trades=["AAPL"], quotes=["AAPL"]))
```

### Event validation

Event models only check field types. `EventValidator` applies the business rules, and events that fail go to `on_error` and `on_invalid` with every reason they failed.

Quotes can be crossed, locked or missing one side (a price of zero) in real market data, so they pass validation. Consumers should check `is_two_sided()`, `is_crossed()` and `is_locked()` before using a quote's spread or midpoint.

### Record format

`MarketEventProducer` writes each event as schemaless Avro (no Schema Registry framing) using the versioned schema in `streaming/schemas/market_event.v1.avsc`. Trades and quotes share one flat record, with the other type's fields set to null. The serializer adds:

- `schema_version`: the version of the schema the record was written with.
- `event_id`: a UUID for tracing an event through Kafka and Flink.
- `ingested_at`: when the event was serialized, used to measure end-to-end latency.

Prices are `decimal(18,8)`. An event whose price has more than 8 decimal places, or more than 10 digits before the point, is not published. It goes to `on_delivery_failure` as JSON, with a reason starting `Serialization failed`.

Read records back with `AvroEventDeserializer().deserialize(value)`, which returns a `MarketEventEnvelope` holding the event and the added fields. `JsonEventSerializer` is still available for debugging.

When the schema changes, add a new `market_event.vN.avsc` and bump `SCHEMA_VERSION`. Never edit a published version, because Flink reads records with a schema generated from it.

### Dead letters

`DeadLetterPublisher` writes failed payloads to the dead-letter topic with the reason, provider and `failed_at`. Connect it to the client's `on_invalid` for events that can't be processed, and to `MarketEventProducer`'s `on_delivery_failure` for events Kafka didn't accept.

Both share one Kafka cluster, so an outage can stop dead letters too. A dead letter that can't be delivered is logged in full at `CRITICAL`, which is its last copy. On shutdown, flush `MarketEventProducer` first and then `DeadLetterPublisher`, because the first flush can create new dead letters.

## Flink job

The `processing/` package holds the Flink job that reads `market-events`. It uses PyFlink, which is an optional dependency group because it is large and needs Java.

1. Install a JDK 17 (or 11), for example `sudo apt install openjdk-17-jdk`.
2. Install PyFlink with `uv sync --group flink`.
3. Download the Kafka connector and Avro jars into `jars/` with `scripts/fetch_flink_jars.sh`. Each jar is checked against its Maven Central SHA-1.

The job reads its settings with `load_flink_settings()`, separately from `load_settings()`, so it needs no Alpaca credentials:

| Variable | Default | Purpose |
| --- | --- | --- |
| `KAFKA_BOOTSTRAP_SERVERS` | required | Kafka broker addresses |
| `KAFKA_MARKET_EVENTS_TOPIC` | required | Topic to read market events from |
| `FLINK_CONSUMER_GROUP` | `bullseye-flink` | Consumer group that owns the committed offsets |
| `FLINK_PARALLELISM` | `1` | Default operator parallelism |
| `FLINK_CHECKPOINT_INTERVAL_MS` | `10000` | Checkpoint interval, which is also how often Kafka offsets are committed |
| `FLINK_JARS_DIR` | `jars` | Folder with the connector jars, relative to the project root |

Run the job with `uv run --group flink python -m processing.job`. For now it prints each decoded event and window result.

The source table's columns are generated from `market_event.v1.avsc`, because Flink's `avro` format decodes records with a schema derived from the columns rather than from the schema file. On first start the job reads from the earliest offset. After that it resumes from the offsets its consumer group committed at the last checkpoint.

`build_market_event_stream()` returns two streams: decoded `MarketEventEnvelope`s, and `RejectedRow`s for records that are valid Avro but not valid events, such as an unknown schema version. Every event ID therefore ends up in one stream or the other.

### Event time

Events are timed by their exchange `event_time`, not by when they arrive. The source table adds a `rowtime` column (`event_time` at millisecond precision) and a watermark 2 s behind it (`MAX_OUT_OF_ORDERNESS_MS` in `processing/event_time.py`). Watermarks are generated in the Kafka source, so each partition has its own watermark. A partition that is quiet for 5 s (`SOURCE_IDLE_TIMEOUT_MS`) stops holding the watermark back. Without that, the many empty partitions would stall it whenever few symbols trade.

`order_by_event_time()` keys events by symbol, using the same key as the Kafka records, and emits each symbol's events in event-time order once the watermark passes them. Events are buffered in keyed state, so checkpoints include them. An event that arrives after the watermark has passed it goes to a separate `late` stream.

Both values are starting points until MOD-NFR-TARGETS sets the freshness budget. The out-of-orderness bound adds directly to latency, because each event waits that long for stragglers.

### Windows

`compute_window_aggregates()` turns each symbol's events into a `WindowResult` per event-time window, using a `WindowSpec` from `features/calculations/windows.py`. The job runs `TUMBLING_1M` and `SLIDING_5M_1M`, both starting values. Each result holds the trade count, volume, notional, open, high, low and close prices, the quote count and the last quote. Feature calculations build on these, for example VWAP as `notional / volume`.

A window fires when the watermark passes its end. It then accepts events for another 5 s (`ALLOWED_LATENESS_MS`), and each one emits a corrected result that replaces the earlier one for that symbol and window. An event too late for every window it belongs to goes to a separate stream.

Tests marked `flink` need PyFlink and a JDK, and tests marked `kafka` also need a broker. Both skip automatically, so `uv run pytest` passes either way. To run them against the local Kafka:

```bash
BULLSEYE_TEST_KAFKA_BOOTSTRAP=localhost:9092 uv run --group flink pytest -m "flink or kafka"
```

Flink, the Kafka connector and the Avro jar are pinned together in `pyproject.toml`, `processing/environment.py` and `scripts/fetch_flink_jars.sh`. A test fails if the three disagree.

## Feature records

Every computed feature value is wrapped in a `FeatureRecord` (`features/registry`), which carries versioning metadata alongside the values:

| Field | Meaning |
| --- | --- |
| `feature_group`, `feature_version` | Which definitions produced the values. Bump `FEATURE_VERSION` whenever a calculation changes, so old and new values are never mixed. |
| `feature_timestamp` | The market moment the values describe (the window end, in exchange time) |
| `computed_at` | When Bullseye computed the values |
| `available_at` | When the values could first be read for serving. Point-in-time retrieval filters on this. |

Build records with `build_feature_record()`, which sets `available_at` to `computed_at`. The stage that writes the online store moves it forward with `with_available_at()` once the write is visible. `to_row()` flattens a record into metadata columns followed by one column per feature.

Records are immutable and check their own fields: UTC timestamps, `available_at` not before `computed_at`, numeric or `None` values, and no feature named like a metadata field. A record computed before its `feature_timestamp` (exchange and local clocks disagreeing) is kept, but `is_clock_skewed()` reports it.

## Historical storage

`storage/` keeps raw events and feature records in BigQuery. It uses `google-cloud-bigquery`, an optional dependency group, so install it with `uv sync --group bigquery`. Create the dataset first, then set these variables:

| Variable | Meaning |
| --- | --- |
| `BIGQUERY_PROJECT` | Google Cloud project that holds the dataset |
| `BIGQUERY_DATASET` | Dataset that holds the tables |

Credentials come from Application Default Credentials (`gcloud auth application-default login` on a laptop), so no key goes in `.env`.

```python
settings = load_bigquery_settings()
store = BigQueryHistoryStore(create_bigquery_client(settings), settings)
store.ensure_raw_events_table()
store.ensure_feature_table("market_microstructure", [FeatureColumn("vwap", "BIGNUMERIC")])
store.write_raw_events(envelopes)
store.write_features("market_microstructure", records)
```

Tables are append-only and partitioned by day. Retried writes reuse their row IDs, so BigQuery can drop the duplicates, but it only does so on a best-effort basis for about a minute. Point-in-time retrieval reads the feature tables by passing `table_path(...)` to `build_pit_query()`.

The Flink job does not call the store yet; MOD-SYNC connects it.

## Online storage

`OnlineFeatureStore` (`storage/bigtable_store.py`) keeps each symbol's latest features in Bigtable for serving. Install its client with `uv sync --group bigtable`, and set `BIGTABLE_PROJECT`, `BIGTABLE_INSTANCE` and `BIGTABLE_TABLE`. Terraform creates the instance and table, because the services' roles can't.

```python
store = create_online_store(load_bigtable_settings())
written = store.write(records)
latest = store.read_latest("AAPL")
```

`write()` returns the records with `available_at` set to when Bigtable confirmed them. Those are the records to store in history, so that point-in-time retrieval never sees a value before it could have been read. Retrying a write is safe. The Flink job does not call the store yet; MOD-SYNC connects it.

## Access and secrets

Locally, credentials stay in `.env`, which git ignores. Deployed services set `SECRET_MANAGER_PROJECT`, and `load_settings()` then reads the Alpaca credentials from that project's Secret Manager. That needs `uv sync --group secrets`.

`infra/terraform/` creates the BigQuery dataset, the empty secrets, one service account per service and the roles for each. A project owner applies it, because `admin_members` deliberately can't create accounts or grant roles:

```bash
cd infra/terraform
cp terraform.tfvars.example terraform.tfvars   # then fill it in
terraform init
terraform plan
terraform apply
```

Then add the secret values by hand, so they never reach Terraform's state file:

```bash
printf '%s' "$KEY" | gcloud secrets versions add alpaca-api-key --data-file=-
printf '%s' "$SECRET" | gcloud secrets versions add alpaca-api-secret --data-file=-
```

Bigtable bills per node-hour, so `create_bigtable_instance` stays `false` until it's needed. Terraform state is also ignored by git, but it isn't shared either; keep one copy, or move it to a remote backend, so that only one person applies at a time. `docs/architecture.md` lists what each account can do.

## Point-in-time retrieval

`features.pit` answers "what features could have been read for this symbol at this moment?", which is what training data needs to avoid look-ahead leakage. For each `PitRequest(symbol, as_of)` the answer is the newest record with `available_at <= as_of` and `feature_timestamp <= as_of`. A tie goes to the later `available_at`, so a recomputed value replaces the one it corrects. Feature versions are never mixed. Pass `max_staleness` to treat old values as missing.

- `point_in_time_lookup(records, requests)` runs in memory and is the reference implementation.
- `build_pit_query(table=..., requests=..., feature_names=...)` returns BigQuery SQL plus named parameters for the historical feature table, one row per request in request order. Table and feature names are checked against a strict pattern, because they can't be query parameters.

```python
from datetime import UTC, datetime
from features.pit import PitRequest, build_pit_query

query = build_pit_query(
    table="my-project.features.market_microstructure",
    requests=[PitRequest("AAPL", datetime(2026, 8, 31, 15, 0, tzinfo=UTC))],
    feature_names=["vwap_1m", "spread_1m"],
)
# query.sql, and query.parameters["requests"] as ARRAY<STRUCT<symbol STRING, as_of TIMESTAMP>>
```

## Benchmarks

Both benchmarks print a summary and save a JSON result, which includes the git commit and machine, to `benchmarks/results/`. Commit the results you want to cite in the tracker. Pass `--no-save` for a quick check.

**Ingestion (MOD-THR-INGEST).** Runs the real `AlpacaWebSocketClient`, including its reconnect logic, against a simulated feed of generated trades and quotes. It reports events/sec, error rate and ingestion latency (P50/P95/P99, from receiving a frame to the event callback). With `--disconnects`, it also reports reconnect time and how many messages were lost while disconnected (`--lost-batches` frames per drop). It needs no network:

```bash
uv run python -m benchmarks.ingest_load --events 50000 --rate 5000 --invalid-fraction 0.01
uv run python -m benchmarks.ingest_load --events 50000 --disconnects 3 --lost-batches 2
```

Add `--kafka-bootstrap localhost:9092` to also publish every event through `MarketEventProducer`.

**Kafka publication (MOD-THR-KAFKA).** Publishes symbol-keyed events, the same partitioning as production, for each `linger.ms` × `batch.size` combination. It records events/sec and publish latency (`produce()` to acknowledgement with `acks=all`), then names the fastest setting that delivered every event. It writes to its own `benchmark-market-events` topic:

```bash
uv run python -m benchmarks.kafka_throughput --bootstrap localhost:9092 \
    --events 100000 --linger-ms 0,5,20 --batch-size 16384,65536,262144
```

The setting it finds can be passed to producers as `MarketEventProducer(..., tuning={"linger.ms": 5, "batch.size": 65536})`. `tuning` only accepts `linger.ms`, `batch.size` and `compression.type`, so it can't weaken the delivery guarantees.

## Feature Serving API & Dashboard

The Serving API and Dashboard provide real-time feature access and visualization without querying Bigtable or BigQuery directly.

Install their dependencies with:

```bash
uv sync --group serving
```

For the whole local pipeline (Alpaca test feed to dashboard), see [docs/local-run.md](docs/local-run.md).

### Running the Serving API

Start the FastAPI serving service (default: `http://localhost:8000`):

```bash
uv run --group serving --group bigtable python -m uvicorn --factory serving.app:create_app --host 0.0.0.0 --port 8000 --reload
```

- `GET /health` — Liveness health check.
- `GET /ready` — Readiness probe verifying Bigtable connectivity.
- `GET /features/{symbol}` — Return the latest online features for a single symbol with freshness and staleness flags.
- `POST /features/batch` — Batch lookup of features for up to 100 symbols.

### Running the Dashboard

Start the Streamlit dashboard UI (default: `http://localhost:8501`):

```bash
uv run --group serving python -m streamlit run dashboard/app.py
```

The dashboard queries the Serving API (`BULLSEYE_SERVING_API_URL`, default: `http://localhost:8000`) and displays:
- Real-time VWAP, volume, trade count, quote count, mid-price, and spread.
- Timestamps, feature versioning, and freshness indicators.
- Single-ticker inspection and portfolio batch monitoring.

## License

This project is licensed under the terms specified in the [LICENSE](LICENSE) file.
