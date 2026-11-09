# Running the whole pipeline

```
Alpaca WebSocket → run_ingestion.py → Kafka (market-events) → Flink job
    → Bigtable (latest features) + BigQuery (history)
    → serving API (:8000) → Streamlit dashboard (:8501)
```

The Flink job computes features over a 1-minute window that slides every 2 seconds,
so each symbol gets a fresh feature every 2 s, covering the last minute of trades.
A window is written once the watermark passes its end, so a feature lands about
2 s after its window closes.

There are two ways to run it. Pick one:

| | Storage | Needs |
| --- | --- | --- |
| **A. GCP** | Real Bigtable and BigQuery | A GCP project, `gcloud`, billing on |
| **B. Fully local** | Bigtable emulator in Docker, no BigQuery | Docker only |

Everything else (Kafka, ingestion, Flink, API, dashboard) runs on your machine
in both cases. Every command below runs inside the `bullseye/` folder unless it
says otherwise.

## 1. Prerequisites (both options)

- **JDK 11 or 17** for PyFlink 2.2.1. Check with `java -version`. On Arch:
  `sudo pacman -S --needed jdk17-openjdk`.
- **uv**, as described in the README.
- **Alpaca API keys** (the free plan is enough for the IEX feed).
- **Kafka 4.1.0**, either as a binary or in Docker (see step 4).
- Option A only: the **`gcloud` CLI**. Option B only: **Docker**
  (`sudo systemctl enable --now docker`).

## 2. One-time setup (both options)

```bash
uv sync --group flink --group bigtable --group bigquery --group serving
bash scripts/fetch_flink_jars.sh
cp .env.example .env
```

Fill in `.env`:

| Variable | Value |
| --- | --- |
| `ALPACA_API_KEY`, `ALPACA_API_SECRET` | Your Alpaca keys |
| `SECRET_MANAGER_PROJECT` | Leave empty when running locally |
| `ALPACA_FEED_URL` | `wss://stream.data.alpaca.markets/v2/iex` (can be overridden per run) |
| `BIGTABLE_PROJECT` | Option A: your GCP project ID. Option B: any name, e.g. `local` |
| `BIGTABLE_INSTANCE`, `BIGTABLE_TABLE` | `bullseye-online`, `online_features` |
| `BIGQUERY_PROJECT` | Option A: your GCP project ID. Option B: leave empty |
| `BIGQUERY_DATASET` | `bullseye` |

## 3a. Option A: GCP setup (once)

Sign in. Credentials come from Application Default Credentials, so no key goes
in `.env`:

```bash
gcloud auth login
gcloud auth application-default login
gcloud config set project <your-project-id>
```

Create the BigQuery dataset, Bigtable instance and table with Terraform. Someone
with project-owner rights runs this. Set `create_bigtable_instance = true` in
`terraform.tfvars`.

```bash
cd infra/terraform
cp terraform.tfvars.example terraform.tfvars   # fill in project_id and members
terraform init && terraform apply
cd ../..
```

Create the BigQuery history tables (safe to rerun):

```bash
uv run --group bigquery python -m scripts.create_bigquery_tables
```

> **Cost:** the Bigtable instance bills per node-hour for as long as it exists,
> even when nothing is running. Delete it (or set `create_bigtable_instance = false`
> and `terraform apply`) when you are done for a while.

**In every terminal for option A, make sure the emulator variable is not set**,
or the Google client goes to the emulator instead of real Bigtable:

```bash
unset BIGTABLE_EMULATOR_HOST
```

## 3b. Option B: local emulator setup

Start the Bigtable emulator:

```bash
docker run -d --name bullseye-bigtable -p 8086:8086 gcr.io/google.com/cloudsdktool/google-cloud-cli:emulators gcloud beta emulators bigtable start --host-port=0.0.0.0:8086
```

If it already exists, use `docker start bullseye-bigtable`. The emulator keeps
data in memory only, so **after every emulator start**, create the table again:

```bash
BIGTABLE_EMULATOR_HOST=localhost:8086 uv run --group bigtable python scripts/init_bigtable_emulator.py
```

It prints `Created online_features ...` or `online_features is ready`.

**In every terminal for option B (except Kafka), set the emulator variable.**
Without it, the client goes to real Bigtable:

```bash
export BIGTABLE_EMULATOR_HOST=localhost:8086
```

With `BIGQUERY_PROJECT` empty, the Flink job logs `... that store is disabled`
for BigQuery and writes to Bigtable only. The dashboard's History tab then says
stored history is not configured. That is expected.

## 4. Kafka (both options)

**Binary.** Download and unpack `kafka_2.13-4.1.0` into your home folder. The
first time only, format its storage:

```bash
cd ~/kafka_2.13-4.1.0
bin/kafka-storage.sh format --standalone -t "$(bin/kafka-storage.sh random-uuid)" -c config/server.properties
```

**Or Docker:**

```bash
docker run -d --name bullseye-kafka -p 9092:9092 apache/kafka:4.1.0
```

(`docker start bullseye-kafka` if it already exists.) With Docker you can skip
terminal 1 below.

## 5. Run it: five terminals

Run the `unset` (option A) or `export` (option B) line from step 3 first in
terminals 2–5.

**Terminal 1: Kafka** (binary only). Leave it running.

```bash
cd ~/kafka_2.13-4.1.0 && bin/kafka-server-start.sh config/server.properties
```

**Terminal 2: ingestion.** Choose the feed:

| When | Command | What you get |
| --- | --- | --- |
| US market open (9:30–16:00 ET, Mon–Fri) | `ALPACA_FEED_URL=wss://stream.data.alpaca.markets/v2/iex uv run python scripts/run_ingestion.py` | Real trades for the 8 default stocks. Numbers move. |
| Market closed / testing | `ALPACA_FEED_URL=wss://stream.data.alpaca.markets/v2/test uv run python scripts/run_ingestion.py` | FAKEPACA only. See note below. |

With no symbols, it subscribes to FAKEPACA on the test feed and otherwise to the
8 default stocks: AAPL, MSFT, NVDA, TSLA, AMZN, GOOGL, META and AMD (`DEFAULT_SYMBOLS`
in `config/settings.py`). Pass symbols to choose others, e.g.
`... run_ingestion.py AAPL SPY`. Check that the log shows `Alpaca stream handshake confirmed`.

> **The test feed sends the same fake trade (FAKEPACA, $134.56, size 3) every
> ~5 s.** Windows only close when a new event arrives, so on this feed features
> are written in small bursts about every 5 s rather than steadily every 2 s. Price,
> VWAP, spread, volume and trade count stay the same every time. Use the IEX feed to see real changes.
> IEX carries only a small share of US trading, so pick busy symbols (AAPL,
> NVDA, TSLA) for visible movement.

**Terminal 3: Flink job**

```bash
uv run --group flink --group bigtable --group bigquery python -m processing.job
```

Check:

- No `that store is disabled` line for Bigtable at startup (for BigQuery it is
  expected in option B).
- It prints `MarketEventEnvelope(...)` per event, then `WindowResult(...)` lines.
- A few seconds after start, it prints `stored <SYMBOL> @ <time>` **every 2
  seconds** per symbol (`…:02`, `…:04`, `…:06`, …). Each stored feature covers the
  last minute.

Checkpoints go to `checkpoints/` (git-ignored). **Restart this job after any
code change** under `processing/` or `features/`. A running job keeps the
old code.

**Terminal 4: serving API**

```bash
uv run --group serving --group bigtable uvicorn --factory serving.app:create_app --port 8000
```

Check:

```bash
curl -s localhost:8000/ready
curl -s localhost:8000/features/AAPL      # or FAKEPACA on the test feed
```

`/ready` returns `"status":"ready"`. `/features/<SYMBOL>` returns `vwap`,
`volume`, `trade_count`, `quote_count`, `open/high/low/close_price`, `mid_price`,
`spread`, `trade_intensity`, `volume_intensity`, `freshness_seconds` and
`is_stale`. Run it twice a few seconds apart: `feature_timestamp` should move in 2 s steps.

**Terminal 5: dashboard**

```bash
uv run --group serving --group bigquery streamlit run dashboard/app.py --server.headless true --server.port 8501
```

Open http://localhost:8501. In the sidebar:

1. The watchlist starts with the same 8 default stocks. If you passed other
   symbols to ingestion, put those in the watchlist instead.
2. **Auto-refresh** is on by default at **2s**, matching the window slide. Turn
   it off to freeze the page; then it only updates when you click **Refresh now**.
3. **Mark STALE after** defaults to 15 s. A feature older than that means the
   pipeline has stopped writing for that symbol.

Only the open tab refreshes. The Symbol detail tab's "Last hour" chart and the
History tab read BigQuery, so they refresh at most once a minute.

The serving API URL is under **Advanced**. It defaults to `http://localhost:8000`,
or `BULLSEYE_SERVING_API_URL` if set.

## Stopping

Ctrl+C each terminal, ingestion first (it flushes Kafka on exit). For option A,
remember the Bigtable cost note in step 3a. For Docker:
`docker stop bullseye-kafka bullseye-bigtable`.

## Tests

```bash
uv run ruff check . && uv run pytest
```

With Kafka running:

```bash
BULLSEYE_TEST_KAFKA_BOOTSTRAP=localhost:9092 uv run --group flink pytest -m "flink or kafka"
```

## Troubleshooting

- **Dashboard values don't change.** On the test feed, this is expected (see the
  note in terminal 2). Otherwise check that Auto-refresh is on, and that terminal 3
  prints `stored …` every 2 s. If it prints less often, it is running old code.
  Restart it.
- **Dashboard says "Data feed offline" but `curl localhost:8000/ready` works.**
  Check the Serving API URL under **Advanced** in the sidebar.
- **`Rate limited [406]: connection limit exceeded`.** Alpaca allows one stream
  connection per account. Another `run_ingestion.py` is still running
  (`pgrep -af run_ingestion`). Stop it.
- **No `stored …` lines.** Windows fire only when the watermark passes the window
  end, and the watermark moves only while events arrive. If ingestion stops (or
  the market closes on the IEX feed), the last window never closes. Also check
  that the `BIGTABLE_*` variables are set; otherwise the job logs that the store
  is disabled.
- **`/ready` is 503 or `/features` is 404.**
  - Option A: `BIGTABLE_EMULATOR_HOST` is still set in that terminal, or ADC is
    missing (`gcloud auth application-default login`), or the Bigtable instance
    or table does not exist.
  - Option B: the API was started without `BIGTABLE_EMULATOR_HOST`, or the
    emulator restarted and lost the table. Run `init_bigtable_emulator.py`, then
    restart the Flink job.
- **History tab: "Stored history is not configured".** Set `BIGQUERY_PROJECT`
  and `BIGQUERY_DATASET`, run `gcloud auth application-default login`, and
  restart the dashboard. Not available in option B.
- **`Attribute "app" not found`.** Start uvicorn with
  `--factory serving.app:create_app`.
- **After a restart, the job re-reads old events.** The consumer group
  (`FLINK_CONSUMER_GROUP`) commits offsets on checkpoints, so a restart resumes
  there and old windows are written again. That is harmless: they overwrite the
  same cells.
- **Java errors at startup.** Check that `java -version` reports 11 or 17 and
  that `jars/` holds the two jars from `fetch_flink_jars.sh`.
