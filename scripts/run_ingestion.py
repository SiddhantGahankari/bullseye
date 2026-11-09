"""Stream Alpaca trades and quotes into Kafka.

Usage: python scripts/run_ingestion.py [SYMBOL ...]

Without symbols it subscribes to FAKEPACA on Alpaca's test feed (.../v2/test),
and otherwise to the eight DEFAULT_SYMBOLS in config/settings.py.
Ctrl+C flushes Kafka before exiting.
"""

import asyncio
import logging
import sys

from config import load_settings
from config.settings import DEFAULT_SYMBOLS
from ingestion.providers import AlpacaWebSocketClient
from streaming import DeadLetterPublisher, MarketEventProducer, ensure_topics

PROVIDER = "alpaca"


def default_symbols(feed_url: str | None) -> list[str]:
    if (feed_url or "").rstrip("/").endswith("/v2/test"):
        return ["FAKEPACA"]
    return list(DEFAULT_SYMBOLS)


async def main(symbols: list[str]) -> None:
    settings = load_settings()
    symbols = symbols or default_symbols(settings.alpaca_feed_url)
    logging.info("Subscribing to %s on %s", symbols, settings.alpaca_feed_url)
    ensure_topics(
        settings.kafka_bootstrap_servers,
        topics=[
            settings.kafka_market_events_topic,
            settings.kafka_market_events_dlt_topic,
        ],
    )
    dead_letters = DeadLetterPublisher(
        settings.kafka_bootstrap_servers, settings.kafka_market_events_dlt_topic
    )
    producer = MarketEventProducer(
        settings.kafka_bootstrap_servers,
        settings.kafka_market_events_topic,
        on_delivery_failure=lambda value, reason: dead_letters.publish(
            value, reason, PROVIDER
        ),
    )
    client = AlpacaWebSocketClient(
        api_key=settings.alpaca_api_key,
        api_secret=settings.alpaca_api_secret,
        feed_url=settings.alpaca_feed_url,
        on_trade=producer.send,
        on_quote=producer.send,
        on_invalid=lambda raw, err: dead_letters.publish(raw, str(err), PROVIDER),
        on_error=lambda err: logging.warning("provider error: %s", err),
    )
    try:
        await client.run(trades=symbols, quotes=symbols)
    finally:
        await client.disconnect()
        # Producer first: its flush can create new dead letters.
        producer.flush()
        dead_letters.flush()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    try:
        asyncio.run(main(sys.argv[1:]))
    except KeyboardInterrupt:
        # asyncio.run has already run main's finally block, which flushed Kafka.
        logging.info("Stopped")
