"""Kafka producer throughput benchmark and batching sweep (MOD-THR-KAFKA).

Publishes synthetic market events through MarketEventProducer, keyed by symbol
as in production, and records for each linger.ms / batch.size combination:

- events_per_second: from the first send until flush() returns.
- publish latency: librdkafka's time from produce() to broker acknowledgement
  (acks=all), as P50/P95/P99.

It writes to its own topic (default benchmark-market-events) so real data is
never mixed with benchmark events. Example:

    uv run python -m benchmarks.kafka_throughput --bootstrap localhost:9092 \\
        --events 100000 --linger-ms 0,5,20 --batch-size 16384,65536,262144
"""

import argparse
import itertools
import random
import time
from collections.abc import Callable, Sequence
from dataclasses import asdict
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any

from confluent_kafka import KafkaError, Message

from benchmarks.stats import BenchmarkResult, summarize_latencies, write_result
from ingestion.models import QuoteEvent, TradeEvent
from streaming.producer import MarketEventProducer
from streaming.topics import ensure_topics

DEFAULT_TOPIC = "benchmark-market-events"
DEFAULT_SYMBOLS = ("AAPL", "MSFT", "NVDA", "TSLA", "AMZN", "GOOGL", "META", "AMD")
FLUSH_TIMEOUT_SECONDS = 120.0


class TimedMarketEventProducer(MarketEventProducer):
    """MarketEventProducer that records each delivered record's latency."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.latencies: list[float] = []
        self.failures = 0

    def _on_delivery(self, error: KafkaError | None, message: Message) -> None:
        if error is None:
            latency = message.latency()
            if latency is not None:
                self.latencies.append(latency)
        else:
            self.failures += 1
        super()._on_delivery(error, message)


def synthetic_events(
    count: int, symbols: Sequence[str] = DEFAULT_SYMBOLS, seed: int = 11
) -> list[TradeEvent | QuoteEvent]:
    """Build alternating trades and quotes with realistic prices and sizes."""
    rng = random.Random(seed)
    start = datetime.now(UTC)
    events: list[TradeEvent | QuoteEvent] = []
    for index in range(count):
        symbol = symbols[index % len(symbols)]
        price = Decimal(rng.randrange(5_000, 50_000)) / 100
        event_time = start + timedelta(microseconds=index)
        if index % 2:
            events.append(
                TradeEvent(
                    symbol=symbol,
                    price=price,
                    size=rng.randrange(1, 500),
                    event_time=event_time,
                    provider="benchmark",
                )
            )
        else:
            events.append(
                QuoteEvent(
                    symbol=symbol,
                    bid_price=price,
                    ask_price=price + Decimal("0.01"),
                    bid_size=rng.randrange(1, 50) * 100,
                    ask_size=rng.randrange(1, 50) * 100,
                    event_time=event_time,
                    provider="benchmark",
                )
            )
    return events


def run_kafka_benchmark(
    bootstrap_servers: str,
    topic: str,
    events: Sequence[TradeEvent | QuoteEvent],
    *,
    tuning: dict[str, Any],
    producer_factory: Callable[
        ..., TimedMarketEventProducer
    ] = TimedMarketEventProducer,
) -> dict[str, Any]:
    """Publish the events with one producer setting and return the metrics."""
    producer = producer_factory(bootstrap_servers, topic, tuning=tuning)
    started = time.perf_counter()
    for event in events:
        producer.send(event)
    undelivered = producer.flush(timeout_seconds=FLUSH_TIMEOUT_SECONDS)
    elapsed = time.perf_counter() - started

    latency = summarize_latencies(producer.latencies)
    delivered = len(producer.latencies)
    return {
        **tuning,
        "events_sent": len(events),
        "events_delivered": delivered,
        "delivery_failures": producer.failures,
        "undelivered_at_flush": undelivered,
        "elapsed_seconds": elapsed,
        "events_per_second": delivered / elapsed if elapsed else 0.0,
        "publish_latency": asdict(latency) if latency else None,
    }


def sweep(
    bootstrap_servers: str,
    topic: str,
    events: Sequence[TradeEvent | QuoteEvent],
    *,
    linger_values: Sequence[int],
    batch_sizes: Sequence[int],
    compression: str = "none",
    producer_factory: Callable[
        ..., TimedMarketEventProducer
    ] = TimedMarketEventProducer,
) -> dict[str, Any]:
    """Run every linger.ms x batch.size combination and pick the fastest.

    The best run is the highest events_per_second among runs that delivered
    every event; a run that lost events is never chosen.
    """
    runs = [
        run_kafka_benchmark(
            bootstrap_servers,
            topic,
            events,
            tuning={
                "linger.ms": linger,
                "batch.size": batch,
                "compression.type": compression,
            },
            producer_factory=producer_factory,
        )
        for linger, batch in itertools.product(linger_values, batch_sizes)
    ]
    complete = [run for run in runs if run["events_delivered"] == len(events)]
    best = max(complete, key=lambda run: run["events_per_second"], default=None)
    return {"runs": runs, "best": best}


def _int_list(text: str) -> list[int]:
    return [int(part) for part in text.split(",") if part.strip()]


def _print_table(result: dict[str, Any]) -> None:
    print(
        f"{'linger.ms':>9} {'batch.size':>10} {'events/s':>10} {'p95 ms':>8} "
        f"{'p99 ms':>8} {'lost':>5}"
    )
    for run in result["runs"]:
        latency = run["publish_latency"] or {}
        lost = run["events_sent"] - run["events_delivered"]
        print(
            f"{run['linger.ms']:>9} {run['batch.size']:>10} "
            f"{run['events_per_second']:>10,.0f} {latency.get('p95_ms', 0):>8.2f} "
            f"{latency.get('p99_ms', 0):>8.2f} {lost:>5}"
        )
    best = result["best"]
    if best:
        print(f"best: linger.ms={best['linger.ms']} batch.size={best['batch.size']}")
    else:
        print("best: none; every run lost events")


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--bootstrap", required=True, help="Kafka broker addresses")
    parser.add_argument("--topic", default=DEFAULT_TOPIC)
    parser.add_argument("--partitions", type=int, default=12)
    parser.add_argument("--events", type=int, default=50_000)
    parser.add_argument("--linger-ms", type=_int_list, default=[0, 5, 20])
    parser.add_argument("--batch-size", type=_int_list, default=[16_384, 65_536])
    parser.add_argument("--compression", default="none")
    parser.add_argument("--no-save", action="store_true", help="do not write JSON")
    args = parser.parse_args(argv)

    ensure_topics(args.bootstrap, topics=[args.topic], partitions=args.partitions)
    events = synthetic_events(args.events)
    started_at = datetime.now(UTC)
    result = sweep(
        args.bootstrap,
        args.topic,
        events,
        linger_values=args.linger_ms,
        batch_sizes=args.batch_size,
        compression=args.compression,
    )

    _print_table(result)
    if not args.no_save:
        parameters = {
            "topic": args.topic,
            "partitions": args.partitions,
            "events": args.events,
            "linger_ms": args.linger_ms,
            "batch_size": args.batch_size,
            "compression": args.compression,
        }
        path = write_result(
            BenchmarkResult("kafka_throughput", parameters, result, started_at)
        )
        print(f"saved {path}")


if __name__ == "__main__":
    main()
