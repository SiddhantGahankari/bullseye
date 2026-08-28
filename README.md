# Bullseye

Bullseye is a low-latency stock-market feature pipeline designed for real-time market data ingestion, stream processing, feature computation, and serving.

## Architecture

```text
Market Data Provider → Kafka → Apache Flink → BigQuery / Bigtable → Serving API → Dashboard
```

## Project Structure

```text
bullseye/
├── config/                  # Configuration management & environment settings
├── ingestion/               # Market data client and ingestion pipeline
│   ├── models/              # Normalized event data models
│   ├── providers/           # Provider-specific market data clients
│   └── validation/          # Event validation & schema conformance
├── kafka/                   # Kafka producer integration & partitioning
├── features/                # Real-time feature pipeline components
│   ├── calculations/        # Feature math (VWAP, volume, spread, etc.)
│   └── registry/            # Feature registration & metadata definitions
├── tests/                   # Unit, integration, and performance benchmarks
├── pyproject.toml           # Project packaging & tool configuration
└── requirements.txt         # Development dependency link
```

## Getting Started

### Prerequisites

- Python `>= 3.10`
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

   This creates the local `.venv`, installs Bullseye in editable mode, and installs all development dependencies (`pytest`, `ruff`) locked by `uv.lock`.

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

## License

This project is licensed under the terms specified in the [LICENSE](LICENSE) file.
