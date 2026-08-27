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

### Setup Environment

1. Create and activate a virtual environment:

   ```bash
   python3 -m venv .venv
   source .venv/bin/activate
   ```

2. Install Bullseye in editable mode with development dependencies:

   ```bash
   pip install --upgrade pip setuptools
   pip install -r requirements.txt
   ```

3. Configure local environment variables:

   Copy `.env.example` to `.env` and set your local credentials:

   ```bash
   cp .env.example .env
   ```

   > **Note**: `.env` is ignored by git to protect credentials. Never commit secrets or hardcode sensitive values into source files.

### Code Quality & Testing

- **Run linter**:
  ```bash
  ruff check .
  ```

- **Run code formatter**:
  ```bash
  ruff format --check .
  ```

- **Run tests**:
  ```bash
  pytest
  ```

## License

This project is licensed under the terms specified in the [LICENSE](LICENSE) file.
