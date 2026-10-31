# Bullseye architecture and logical data model

Bullseye turns live market data into low-latency, versioned features that can be served online and replayed point-in-time for training. This document covers the components, the data that flows between them, how time is handled, and where failures go.

Status as of 05/11/26. Parts that are built are linked to their code. Parts that are planned are marked **planned**, and their designs are proposals for the module owners.

## Components

```mermaid
flowchart LR
    A[Alpaca WebSocket] -->|JSON trades and quotes| B[Ingestion<br/>normalize and validate]
    B -->|Avro, key = symbol| K[(Kafka<br/>market-events)]
    B -.->|invalid or undeliverable| D[(Kafka<br/>market-events-dlt)]
    K --> F[Flink job<br/>decode, event time,<br/>per-symbol order]
    F -.->|rejected / late| X[Side outputs]
    F --> W[Window aggregates]
    W --> FC[Features<br/>planned]
    FC --> BQ[(BigQuery<br/>history)]
    FC --> BT[(Bigtable<br/>online)]
    BQ --> PIT[Point-in-time retrieval]
    BT --> API[Serving API<br/>planned]
    API --> DASH[Dashboard<br/>planned]
```

| Component | Code | Status | Tracker module |
| --- | --- | --- | --- |
| Market data client | `ingestion/providers/alpaca.py` | Built | MOD-API-CLIENT |
| Reconnect and retry | `ingestion/providers/recovery.py` | Built | MOD-API-RECOVERY |
| Normalization and validation | `ingestion/normalization.py`, `ingestion/validation/` | Built | MOD-API-CLIENT, MOD-KAFKA-SCHEMA |
| Avro schema and serializer | `streaming/schemas/`, `streaming/serialization.py` | Built | MOD-KAFKA-SCHEMA |
| Producer, topics, partitioning | `streaming/producer.py`, `topics.py`, `partitioning.py` | Built | MOD-KAFKA-PRODUCER, MOD-KAFKA-PARTITION |
| Dead-letter topic | `streaming/dead_letter.py` | Built | NFR-REL |
| Flink source and decoding | `processing/source.py`, `decoding.py` | Built, runtime tests pending a JDK | MOD-FLINK-SOURCE |
| Event time and per-symbol order | `processing/event_time.py`, `operators.py`, `job.py` | Built, runtime tests pending a JDK | MOD-FLINK-EVENTTIME |
| Checkpoint tuning and late events | `processing/job.py` hooks | Planned | MOD-FLINK-RECOVERY |
| Window aggregates | `features/calculations/windows.py`, `processing/operators.py`, `job.py` | Built, runtime tests pending a JDK | MOD-WINDOW-CALC |
| Feature math | `features/calculations/` | Planned | MOD-FEATURE-CALC |
| Feature record | `features/registry/records.py` | Built | MOD-FEATURE-CALC |
| Point-in-time retrieval | `features/pit.py` | Built, SQL not yet run on BigQuery | MOD-PIT |
| Historical store | `storage/bigquery_tables.py`, `bigquery_store.py` | Built, not yet run on BigQuery or called by the job | MOD-HISTORY-BQ |
| Online store | `storage/bigtable_rows.py`, `bigtable_store.py` | Built, not yet run on Bigtable or called by the job | MOD-ONLINE-BT |
| Sync | — | Planned | MOD-SYNC |
| Secrets and service permissions | `config/secrets.py`, `infra/terraform/` | Built, not yet applied to a project | MOD-ACCESS |
| Serving API, dashboard | — | Planned | MOD-SERVING-API, MOD-DASH |
| Benchmarks | `benchmarks/` | Built | MOD-THR-INGEST, MOD-THR-KAFKA |

## Ingestion

`AlpacaWebSocketClient` connects, authenticates and subscribes, then turns each `t` (trade) and `q` (quote) message into a `TradeEvent` or `QuoteEvent`:

1. **Normalize** (`ingestion/normalization.py`): canonical upper-case symbol, `Decimal` prices, UTC timestamps.
2. **Validate** (`EventValidator`): positive trade price and size, non-negative quote prices and sizes, a non-empty symbol and provider, and a UTC `event_time`. Future timestamps are not checked yet, although the tracker's "implausible value rejection" case expects it. Quotes that are crossed, locked or one-sided pass validation, because real markets produce them. Consumers check `is_two_sided()`, `is_crossed()` and `is_locked()`.
3. **Dispatch**: valid events go to `on_trade`/`on_quote`, and invalid ones to `on_invalid` with every reason they failed.

When a connection drops, `run()` reconnects with exponential backoff and jitter (`RetryPolicy`), re-authenticates and resubscribes every remembered symbol. Rejected credentials are fatal. Rate limits (codes 406 and 429) are treated as connection failures and retried.

## Kafka

| Topic | Key | Value | Partitions |
| --- | --- | --- | --- |
| `market-events` | upper-case symbol | Avro `MarketEvent` v1 | 12 |
| `market-events-dlt` | none | JSON: `raw_payload`, `reason`, `provider`, `failed_at` | 12 |

- **Ordering:** records are keyed by symbol and partitioned with `murmur2_random`, the same hash the Java clients and Flink use. So each symbol stays on one partition, in publish order. Partition counts are never changed on an existing topic, because that would move symbols between partitions.
- **Delivery:** the producer uses `acks=all`, idempotence and unlimited retries, and blocks rather than drops when its local queue is full. A record that still can't be delivered goes to `on_delivery_failure`, which is normally connected to the dead-letter publisher.
- **Tuning:** `linger.ms`, `batch.size` and `compression.type` can be tuned per producer. Measured values come from `benchmarks/kafka_throughput.py`. Delivery settings can't be overridden.

## Logical data model

### Market event (Kafka record)

Defined in `streaming/schemas/market_event.v1.avsc`. This is one flat record for trades and quotes, because Flink maps a flat record cleanly to table columns.

| Field | Type | Trade | Quote | Meaning |
| --- | --- | :-: | :-: | --- |
| `schema_version` | int | ✓ | ✓ | Schema version the record was written with |
| `event_id` | string (UUID) | ✓ | ✓ | Set at serialization; traces the event end to end |
| `event_type` | string | `TRADE` | `QUOTE` | Which fields below are set |
| `symbol` | string | ✓ | ✓ | Upper-case ticker; also the Kafka key |
| `provider` | string | ✓ | ✓ | Data source, e.g. `alpaca` |
| `event_time` | timestamp-micros (UTC) | ✓ | ✓ | Exchange time; drives all event-time processing |
| `ingested_at` | timestamp-micros (UTC) | ✓ | ✓ | When Bullseye serialized it; used for latency |
| `price` | decimal(18,8), nullable | ✓ | null | Trade price |
| `size` | long, nullable | ✓ | null | Trade size |
| `bid_price`, `ask_price` | decimal(18,8), nullable | null | ✓ | Top of book; 0 means that side is empty |
| `bid_size`, `ask_size` | long, nullable | null | ✓ | Sizes at the top of book |

**How the schema evolves:** never edit a published version. Add `market_event.vN.avsc`, bump `SCHEMA_VERSION`, and teach readers the new version first. Flink's `avro` format decodes with a schema derived from the table columns, so `processing/source.py` generates the columns from the schema file. A test fails if the schema and the event models drift apart.

### Feature record

Defined in `features/registry/records.py`. Every stored or served feature value is wrapped in one.

| Field | Meaning |
| --- | --- |
| `symbol` | Upper-case ticker |
| `feature_group`, `feature_version` | Which definitions produced the values; versions are never mixed |
| `feature_timestamp` | The market moment described: the window end, in exchange time |
| `computed_at` | When Bullseye computed the values (our clock) |
| `available_at` | When the values became readable for serving (our clock) |
| values | One column per feature; `None` where undefined, e.g. the spread of a one-sided quote |

`to_row()` lays a record out as the six metadata columns followed by one column per feature. That is the row shape for both stores.

**Storage layouts:**

- **BigQuery features (`storage/bigquery_tables.py`):** one table per feature group with the `to_row()` columns, partitioned by `DATE(feature_timestamp)` and clustered by `symbol, feature_version`. Rows are appended, never updated. A recomputed value is a new row with a later `available_at`. A feature column is `INT64`, `FLOAT64` or `BIGNUMERIC`, because a calculated `Decimal` can have more decimal places than `NUMERIC` holds.
- **BigQuery raw events (`storage/bigquery_tables.py`):** one `market_events` table whose columns are generated from the Avro schema, partitioned by `DATE(event_time)` and clustered by `symbol, event_type`. Prices are `NUMERIC`, which holds `decimal(18,8)` exactly.
- **Bigtable (`storage/bigtable_rows.py`):** row key `{symbol}#{feature_group}#v{feature_version}`, one column per feature in family `f`, the three timestamps in family `m`, cell timestamp = `feature_timestamp`, and garbage collection keeping 3 versions. The latest-value read is then a single-row lookup. A late correction to an old window can't replace a newer value, because its cells are older, while a recompute of the same window replaces the earlier value. An undefined feature is stored explicitly, and a read uses only cells at the newest timestamp, so one record's values are never mixed with another's.
- **`available_at`:** a row can't hold the moment it became visible, so the online value is when the write was sent. `OnlineFeatureStore.write()` returns records stamped with when Bigtable confirmed the write, and those are what history must store.

## Time semantics

Bullseye uses event time, the exchange `event_time`, so results don't depend on network delay or on when a job happens to run.

```mermaid
sequenceDiagram
    participant Ex as Exchange
    participant Ing as Ingestion
    participant Fl as Flink
    participant St as Online store
    Ex->>Ing: event_time
    Ing->>Fl: ingested_at (serialization)
    Note over Fl: waits up to MAX_OUT_OF_ORDERNESS_MS<br/>for out-of-order events
    Fl->>St: computed_at (window closes)
    Note over St: available_at (write visible)
```

- **Watermarks** are generated in the Kafka source, so there is one per partition, `MAX_OUT_OF_ORDERNESS_MS` (2 s) behind the newest `rowtime`. A partition that is idle for `SOURCE_IDLE_TIMEOUT_MS` (5 s) stops holding the watermark back. Without that, the many partitions with no data would stall it whenever few symbols trade.
- **Ordering:** `order_by_event_time()` keys events by symbol and releases each symbol's events in event-time order once the watermark passes them. The buffer lives in keyed state, so checkpoints include it.
- **Windows:** `compute_window_aggregates()` keeps one `WindowAggregate` per symbol and window: trade count, volume, notional, open, high, low, close, quote count and the last quote. It starts with `TUMBLING_1M` and `SLIDING_5M_1M`. A window with no events for a symbol emits nothing.
- **Lateness:** the sorter sends an event behind the watermark to its `late` side output, but windows read the decoded stream and can still use that event. A window accepts events for `ALLOWED_LATENESS_MS` (5 s) after it first fires, and each one emits a corrected `WindowResult` that replaces the earlier result for that window. An event too late for every window it belongs to goes to the window's `too_late` side output. What else happens to such events, and checkpoint tuning, belong to MOD-FLINK-RECOVERY.
- **Clock skew:** `feature_timestamp` is exchange time while `computed_at` is our clock. A record computed "before" the moment it describes is kept, but `is_clock_skewed()` reports it.

These time constants and window sizes are placeholders until MOD-NFR-TARGETS sets the freshness budget. The out-of-orderness bound is the largest fixed delay in the pipeline, because each event waits that long before it is released.

### Point-in-time retrieval

For a request `(symbol, as_of)`, `features/pit.py` returns the newest record with `available_at <= as_of` and `feature_timestamp <= as_of`. A tie goes to the later `available_at`, so a recompute replaces the value it corrects. Filtering on `available_at` is what keeps training data free of look-ahead leakage: a row only ever sees values that had actually been readable at that moment. `point_in_time_lookup()` is the in-memory reference; `build_pit_query()` produces the equivalent BigQuery join.

## Failure handling

| Failure | Where it goes | Code |
| --- | --- | --- |
| Socket drop, rate limit | Reconnect with backoff, resubscribe | `ingestion/providers/alpaca.py` |
| Rejected credentials | Fatal; `run()` raises | `ingestion/providers/alpaca.py` |
| Malformed or invalid message | `on_invalid` → dead-letter topic | `ingestion/providers/alpaca.py`, `streaming/dead_letter.py` |
| Event that can't be serialized (e.g. price precision) | `on_delivery_failure` as JSON → dead-letter topic | `streaming/producer.py` |
| Kafka undeliverable after retries | `on_delivery_failure` → dead-letter topic | `streaming/producer.py` |
| Dead letter itself undeliverable | Logged in full at `CRITICAL` | `streaming/dead_letter.py` |
| Valid Avro but not a valid event | `rejected` side output, with `event_id` | `processing/decoding.py`, `operators.py` |
| Event behind the watermark | `late` side output of the sorter; windows can still use it | `processing/operators.py` |
| Event too late for all its windows | `too_late` side output | `processing/job.py` |
| BigQuery refuses a batch | `BigQueryInsertError`; earlier batches stay written, and a retry reuses the row IDs | `storage/bigquery_store.py` |
| Bigtable refuses a row | `BigtableWriteError` lists failed and written records; a retry replaces the same cells | `storage/bigtable_store.py` |
| Flink task failure | Restart from checkpoint; offsets committed on checkpoint | `processing/job.py` (tuning planned in MOD-FLINK-RECOVERY) |

Every `event_id` therefore ends up in exactly one place: the processed stream, the `rejected` output, the `late` output or the dead-letter topic. That is what the end-to-end traceability test checks. This holds for the sorter's output. Windows are a separate consumer of the decoded stream, so an event reported as `late` by the sorter can still be counted in a window.

## Access and secrets

`infra/terraform/` defines the Google Cloud access below. It has not yet been applied to a project. Every account gets only what it needs, and most grants are on the one dataset, instance or secret rather than the project.

| Account | Secrets | BigQuery | Bigtable |
| --- | --- | --- | --- |
| `bullseye-ingestion` | Reads the two Alpaca secrets | None | None |
| `bullseye-flink` | None | Writes in the dataset, runs jobs | Reads and writes |
| `bullseye-serving` | None | None | Reads |
| `reader_members` (people) | None | Reads the dataset, runs jobs | Reads |
| `admin_members` (people) | Administers | Administers | Administers |

- **Secrets:** deployed services set `SECRET_MANAGER_PROJECT`, and `load_settings()` reads the credentials from Secret Manager. Local development keeps them in `.env`, which git ignores. Terraform creates only the empty secrets, because any value it sets would be stored in plain text in its state file.
- **Accounts:** a person is an admin or a reader, not both, and a service never shares an account with another. Services use no downloaded keys, so they must get credentials from where they run.
- **Not covered:** Kafka has no authentication or ACLs yet, and no deployment target is chosen, so nothing attaches these accounts to a running service.

`tests/test_access_policy.py` checks these rules against the Terraform files as text.

## Measuring performance

| Metric | Source |
| --- | --- |
| Ingestion events/sec, error rate, P95/P99 ingest latency, reconnect time, loss on disconnect | `benchmarks/ingest_load.py` |
| Kafka events/sec and publish latency per batching setting | `benchmarks/kafka_throughput.py` |
| End-to-end latency | `ingested_at` → Flink output time (planned in MOD-PERF-TEST) |
| Freshness | `available_at − feature_timestamp` per feature record |

All benchmark results use `benchmarks/stats.py`, so result files share one format and record the git commit and machine.
