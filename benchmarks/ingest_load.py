"""Ingestion load benchmark (MOD-THR-INGEST).

Drives the real AlpacaWebSocketClient, including its reconnect and retry logic,
against a simulated feed that replays generated Alpaca trade and quote messages.
It measures:

- events_per_second: messages the client processed per second.
- error_rate: share of delivered messages reported invalid.
- ingest latency: from the socket handing over a batch to the event reaching
  on_trade/on_quote (parse, normalize and validate), as P50/P95/P99.
- reconnect time and data lost while the connection was down, for runs with
  forced disconnects.

The feed is simulated, so this measures Bullseye's ingestion code, not the
network or Alpaca. With --kafka-bootstrap, each event is also sent to Kafka, and
the latency then includes MarketEventProducer.send.

Example:

    uv run python -m benchmarks.ingest_load --events 50000 --rate 5000 --disconnects 2
"""

import argparse
import asyncio
import json
import logging
import random
import time
from collections.abc import Callable
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from typing import Any

from benchmarks.stats import BenchmarkResult, summarize_latencies, write_result
from ingestion.models import QuoteEvent, TradeEvent
from ingestion.providers import AlpacaWebSocketClient, RetryPolicy

DEFAULT_SYMBOLS = ("AAPL", "MSFT", "NVDA", "TSLA", "AMZN", "GOOGL", "META", "AMD")
# Fast retries, so a simulated disconnect measures recovery, not backoff waits.
BENCHMARK_RETRY_POLICY = RetryPolicy(
    base_delay_seconds=0.01, max_delay_seconds=0.1, max_attempts=10, jitter=0
)

EventSink = Callable[[TradeEvent | QuoteEvent], Any]


@dataclass(frozen=True)
class IngestScenario:
    """What the simulated feed sends.

    Attributes:
        events: Messages to generate, valid and invalid together.
        batch_size: Messages per WebSocket frame, as Alpaca batches them.
        rate_per_second: Target messages per second; 0 sends as fast as possible.
        invalid_fraction: Share of trades sent with a negative price.
        disconnects: Forced connection drops, spread evenly through the run.
        batches_lost_per_disconnect: Frames the feed sends while the client is
            disconnected, which the client never sees.
        symbols: Symbols to generate messages for.
        seed: Random seed, so runs are repeatable.
    """

    events: int = 10_000
    batch_size: int = 50
    rate_per_second: float = 0
    invalid_fraction: float = 0.01
    disconnects: int = 0
    batches_lost_per_disconnect: int = 0
    symbols: tuple[str, ...] = DEFAULT_SYMBOLS
    seed: int = 7

    def __post_init__(self) -> None:
        if self.events < 1 or self.batch_size < 1:
            raise ValueError("events and batch_size must be positive")
        if self.rate_per_second < 0:
            raise ValueError("rate_per_second must not be negative")
        if not 0 <= self.invalid_fraction <= 1:
            raise ValueError("invalid_fraction must be between 0 and 1")
        if self.disconnects < 0 or self.batches_lost_per_disconnect < 0:
            raise ValueError("disconnect settings must not be negative")


@dataclass(frozen=True)
class Frame:
    """One WebSocket frame of the simulated feed."""

    text: str
    messages: int
    invalid: int


def generate_batches(scenario: IngestScenario) -> list[Frame]:
    """Build the feed's frames, each a JSON list of Alpaca messages."""
    rng = random.Random(scenario.seed)
    prices = {symbol: rng.uniform(50, 500) for symbol in scenario.symbols}
    batches: list[Frame] = []
    pending: list[dict[str, Any]] = []
    invalid_in_batch = 0

    for index in range(scenario.events):
        symbol = rng.choice(scenario.symbols)
        prices[symbol] *= 1 + rng.uniform(-0.0005, 0.0005)
        price = round(prices[symbol], 2)
        timestamp = datetime.now(UTC).isoformat().replace("+00:00", "Z")
        if index % 2 == 0:
            is_invalid = rng.random() < scenario.invalid_fraction
            pending.append(
                {
                    "T": "t",
                    "S": symbol,
                    "p": -price if is_invalid else price,
                    "s": rng.randrange(1, 500),
                    "t": timestamp,
                }
            )
            invalid_in_batch += is_invalid
        else:
            pending.append(
                {
                    "T": "q",
                    "S": symbol,
                    "bp": price,
                    "ap": round(price + 0.01, 2),
                    "bs": rng.randrange(1, 50) * 100,
                    "as": rng.randrange(1, 50) * 100,
                    "t": timestamp,
                }
            )
        if len(pending) == scenario.batch_size:
            batches.append(Frame(json.dumps(pending), len(pending), invalid_in_batch))
            pending, invalid_in_batch = [], 0
    if pending:
        batches.append(Frame(json.dumps(pending), len(pending), invalid_in_batch))
    return batches


class SimulatedFeed:
    """The server side: paces frames and drops connections on schedule."""

    def __init__(self, scenario: IngestScenario) -> None:
        self.scenario = scenario
        self._batches = generate_batches(scenario)
        self._position = 0
        spacing = len(self._batches) // (scenario.disconnects + 1)
        self._drop_at = {spacing * (i + 1) for i in range(scenario.disconnects)}
        self._paced_from: float | None = None
        self._dropped_at: float | None = None

        self.messages_delivered = 0
        self.invalid_delivered = 0
        self.messages_lost = 0
        self.reconnect_seconds: list[float] = []
        self.last_delivered_at = 0.0
        self.exhausted = asyncio.Event()

    @property
    def batches(self) -> int:
        """Number of frames in the run."""
        return len(self._batches)

    async def next_frame(self) -> str | None:
        """Return the next frame, None at the end, or raise to drop the connection.

        Raises:
            ConnectionError: When a scheduled disconnect is due.
        """
        if self._position in self._drop_at:
            self._drop_at.discard(self._position)
            self._skip_lost_frames()
            self._dropped_at = time.perf_counter()
            raise ConnectionError("Simulated connection drop")
        if self._position >= len(self._batches):
            self.exhausted.set()
            return None

        await self._wait_for_slot()
        frame = self._batches[self._position]
        self._position += 1
        now = time.perf_counter()
        if self._dropped_at is not None:
            self.reconnect_seconds.append(now - self._dropped_at)
            self._dropped_at = None
        self.messages_delivered += frame.messages
        self.invalid_delivered += frame.invalid
        self.last_delivered_at = now
        return frame.text

    def _skip_lost_frames(self) -> None:
        end = min(
            self._position + self.scenario.batches_lost_per_disconnect,
            len(self._batches),
        )
        for frame in self._batches[self._position : end]:
            self.messages_lost += frame.messages
        self._position = end

    async def _wait_for_slot(self) -> None:
        if not self.scenario.rate_per_second:
            return
        if self._paced_from is None:
            self._paced_from = time.perf_counter()
        sent = self._position * self.scenario.batch_size
        due = self._paced_from + sent / self.scenario.rate_per_second
        delay = due - time.perf_counter()
        if delay > 0:
            await asyncio.sleep(delay)


class ReplayWebSocket:
    """A client-side socket on the SimulatedFeed, speaking Alpaca's handshake."""

    def __init__(self, feed: SimulatedFeed) -> None:
        self._feed = feed
        self._handshake = [
            json.dumps([{"T": "connected", "msg": "connected"}]),
            json.dumps([{"T": "success", "msg": "authenticated"}]),
        ]
        self._closed = asyncio.Event()

    async def recv(self) -> str:
        if self._handshake:
            return self._handshake.pop(0)
        if self._closed.is_set():
            raise ConnectionError("Socket closed")
        frame = await self._feed.next_frame()
        if frame is None:
            await self._closed.wait()
            raise ConnectionError("Socket closed")
        return frame

    async def send(self, data: str) -> None:
        """Accept auth and subscribe requests; the feed sends everything anyway."""

    async def close(self) -> None:
        self._closed.set()


async def run_ingest_benchmark(
    scenario: IngestScenario,
    *,
    sink: EventSink | None = None,
    retry_policy: RetryPolicy = BENCHMARK_RETRY_POLICY,
) -> dict[str, Any]:
    """Stream the scenario through AlpacaWebSocketClient and return the metrics.

    Raises:
        MarketDataError: If the client gives up, e.g. after too many disconnects.
    """
    feed = SimulatedFeed(scenario)
    latencies: list[float] = []
    counts = {"received": 0, "invalid": 0}

    def on_event(event: TradeEvent | QuoteEvent) -> None:
        if sink is not None:
            sink(event)
        latencies.append(time.perf_counter() - feed.last_delivered_at)
        counts["received"] += 1

    def on_invalid(payload: Any, error: Exception) -> None:
        counts["invalid"] += 1

    async def connect() -> ReplayWebSocket:
        return ReplayWebSocket(feed)

    client = AlpacaWebSocketClient(
        api_key="benchmark",
        api_secret="benchmark",
        connection_factory=connect,
        on_trade=on_event,
        on_quote=on_event,
        on_invalid=on_invalid,
        retry_policy=retry_policy,
    )

    started = time.perf_counter()
    run_task = asyncio.create_task(
        client.run(trades=scenario.symbols, quotes=scenario.symbols)
    )
    exhausted = asyncio.create_task(feed.exhausted.wait())
    await asyncio.wait({run_task, exhausted}, return_when=asyncio.FIRST_COMPLETED)
    elapsed = time.perf_counter() - started
    await client.disconnect()
    exhausted.cancel()
    await run_task  # re-raises if the client gave up

    processed = counts["received"] + counts["invalid"]
    latency = summarize_latencies(latencies)
    reconnect = summarize_latencies(feed.reconnect_seconds)
    return {
        "messages_generated": scenario.events,
        "messages_delivered": feed.messages_delivered,
        "messages_lost_while_disconnected": feed.messages_lost,
        "events_received": counts["received"],
        "invalid_reported": counts["invalid"],
        "invalid_delivered": feed.invalid_delivered,
        "unaccounted": feed.messages_delivered - processed,
        "error_rate": counts["invalid"] / processed if processed else 0.0,
        "loss_rate": feed.messages_lost / scenario.events,
        "elapsed_seconds": elapsed,
        "events_per_second": processed / elapsed if elapsed else 0.0,
        "disconnects": len(feed.reconnect_seconds),
        "reconnect": asdict(reconnect) if reconnect else None,
        "ingest_latency": asdict(latency) if latency else None,
    }


def _kafka_sink(bootstrap: str, topic: str):
    from streaming.producer import MarketEventProducer

    producer = MarketEventProducer(bootstrap, topic)
    return producer.send, producer.flush


def _print_summary(metrics: dict[str, Any]) -> None:
    print(f"events/sec          {metrics['events_per_second']:,.0f}")
    print(f"error rate          {metrics['error_rate']:.2%}")
    print(f"lost (disconnected) {metrics['messages_lost_while_disconnected']}")
    print(f"unaccounted         {metrics['unaccounted']}")
    latency = metrics["ingest_latency"]
    if latency:
        print(
            "ingest latency ms   "
            f"p50 {latency['p50_ms']:.3f}  p95 {latency['p95_ms']:.3f}  "
            f"p99 {latency['p99_ms']:.3f}  max {latency['max_ms']:.3f}"
        )
    reconnect = metrics["reconnect"]
    if reconnect:
        print(f"reconnect ms        max {reconnect['max_ms']:.1f}")


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--events", type=int, default=10_000)
    parser.add_argument("--batch-size", type=int, default=50)
    parser.add_argument("--rate", type=float, default=0, help="msgs/sec; 0 = max")
    parser.add_argument("--invalid-fraction", type=float, default=0.01)
    parser.add_argument("--disconnects", type=int, default=0)
    parser.add_argument("--lost-batches", type=int, default=0)
    parser.add_argument("--kafka-bootstrap", help="also publish each event to Kafka")
    parser.add_argument("--topic", default="benchmark-market-events")
    parser.add_argument("--no-save", action="store_true", help="do not write JSON")
    args = parser.parse_args(argv)

    # Per-message warnings for the injected invalid trades would skew timing.
    logging.basicConfig(level=logging.ERROR)
    logging.getLogger("ingestion").setLevel(logging.CRITICAL)

    scenario = IngestScenario(
        events=args.events,
        batch_size=args.batch_size,
        rate_per_second=args.rate,
        invalid_fraction=args.invalid_fraction,
        disconnects=args.disconnects,
        batches_lost_per_disconnect=args.lost_batches,
    )
    sink, flush = (None, None)
    if args.kafka_bootstrap:
        sink, flush = _kafka_sink(args.kafka_bootstrap, args.topic)

    started_at = datetime.now(UTC)
    metrics = asyncio.run(run_ingest_benchmark(scenario, sink=sink))
    if flush is not None:
        metrics["kafka_undelivered"] = flush()

    _print_summary(metrics)
    if not args.no_save:
        parameters = {**asdict(scenario), "kafka": bool(args.kafka_bootstrap)}
        path = write_result(
            BenchmarkResult("ingest_load", parameters, metrics, started_at)
        )
        print(f"saved               {path}")


if __name__ == "__main__":
    main()
