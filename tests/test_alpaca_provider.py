"""Unit tests for AlpacaWebSocketClient using mocked WebSocket connections."""

import asyncio
import json
from decimal import Decimal
from typing import Any

import pytest

from ingestion.models.events import QuoteEvent, TradeEvent
from ingestion.providers import (
    AlpacaWebSocketClient,
    MalformedMessageError,
    ProviderAuthenticationError,
    ProviderConnectionError,
    ProviderSubscriptionError,
)


def run_async(coro):
    """Run an async coroutine synchronously using standard library asyncio."""
    return asyncio.run(coro)


class MockWebSocket:
    """Mock WebSocket for simulating Alpaca stream server interactions."""

    def __init__(self, incoming_messages: list[Any] | None = None) -> None:
        self.incoming_messages = list(incoming_messages or [])
        self.sent_messages: list[str] = []
        self.closed: bool = False

    async def recv(self) -> Any:
        if not self.incoming_messages:
            await asyncio.sleep(0.001)
            raise StopAsyncIteration("End of mock stream")
        return self.incoming_messages.pop(0)

    async def send(self, data: str) -> None:
        self.sent_messages.append(data)

    async def close(self) -> None:
        self.closed = True


@pytest.fixture
def mock_ws() -> MockWebSocket:
    return MockWebSocket()


class TestAlpacaConnectionAndAuth:
    """Tests covering connection establishment and authentication handshake."""

    def test_successful_connect_and_auth(self):
        async def _test():
            ws = MockWebSocket(
                incoming_messages=[
                    json.dumps([{"T": "connected", "msg": "connected"}]),
                    json.dumps([{"T": "success", "msg": "authenticated"}]),
                ]
            )
            client = AlpacaWebSocketClient(
                api_key="TEST_KEY",
                api_secret="TEST_SECRET",
                websocket_client=ws,
            )

            await client.connect()

            assert client.is_authenticated is True
            assert len(ws.sent_messages) == 1
            auth_sent = json.loads(ws.sent_messages[0])
            assert auth_sent == {
                "action": "auth",
                "key": "TEST_KEY",
                "secret": "TEST_SECRET",
            }

        run_async(_test())

    def test_auth_failure_raises_exception(self):
        async def _test():
            ws = MockWebSocket(
                incoming_messages=[
                    json.dumps([{"T": "connected", "msg": "connected"}]),
                    json.dumps([{"T": "error", "code": 402, "msg": "auth failed"}]),
                ]
            )
            client = AlpacaWebSocketClient(
                api_key="BAD_KEY",
                api_secret="BAD_SECRET",
                websocket_client=ws,
            )

            with pytest.raises(ProviderAuthenticationError, match="auth failed"):
                await client.connect()

            assert client.is_authenticated is False

        run_async(_test())

    def test_missing_ws_raises_connection_error(self):
        async def _test():
            client = AlpacaWebSocketClient(
                api_key="KEY",
                api_secret="SECRET",
                websocket_client=None,
            )
            with pytest.raises(ProviderConnectionError):
                await client.connect()

        run_async(_test())

    def test_connection_error_on_recv_failure(self):
        async def _test():
            class BrokenWS:
                async def recv(self):
                    raise OSError("Socket dropped")

            client = AlpacaWebSocketClient(
                api_key="KEY",
                api_secret="SECRET",
                websocket_client=BrokenWS(),
            )
            with pytest.raises(ProviderConnectionError, match="Connection failed"):
                await client.connect()

        run_async(_test())


class TestAlpacaSubscriptions:
    """Tests covering trade and quote symbol subscriptions."""

    def test_trade_subscriptions_and_deduplication(self, mock_ws):
        async def _test():
            client = AlpacaWebSocketClient(
                api_key="KEY",
                api_secret="SECRET",
                websocket_client=mock_ws,
            )

            # First subscription: AAPL, MSFT
            await client.subscribe_trades(["AAPL", "msft", ""])
            assert client.subscribed_trades == frozenset({"AAPL", "MSFT"})
            assert len(mock_ws.sent_messages) == 1
            payload1 = json.loads(mock_ws.sent_messages[0])
            assert payload1 == {"action": "subscribe", "trades": ["AAPL", "MSFT"]}

            # Second subscription with duplicate AAPL and new GOOG
            await client.subscribe_trades(["AAPL", "GOOG"])
            assert client.subscribed_trades == frozenset({"AAPL", "MSFT", "GOOG"})
            assert len(mock_ws.sent_messages) == 2
            payload2 = json.loads(mock_ws.sent_messages[1])
            assert payload2 == {"action": "subscribe", "trades": ["GOOG"]}

            # Third subscription with only duplicates: no new send
            await client.subscribe_trades(["GOOG", "MSFT"])
            assert len(mock_ws.sent_messages) == 2

        run_async(_test())

    def test_quote_subscriptions_and_deduplication(self, mock_ws):
        async def _test():
            client = AlpacaWebSocketClient(
                api_key="KEY",
                api_secret="SECRET",
                websocket_client=mock_ws,
            )

            await client.subscribe_quotes(["TSLA", "NVDA"])
            assert client.subscribed_quotes == frozenset({"TSLA", "NVDA"})
            assert len(mock_ws.sent_messages) == 1
            payload = json.loads(mock_ws.sent_messages[0])
            assert payload == {"action": "subscribe", "quotes": ["NVDA", "TSLA"]}

            # Duplicate subscription avoids sending
            await client.subscribe_quotes(["NVDA"])
            assert len(mock_ws.sent_messages) == 1

        run_async(_test())

    def test_unsubscribe_trades_and_quotes(self, mock_ws):
        async def _test():
            client = AlpacaWebSocketClient(
                api_key="KEY",
                api_secret="SECRET",
                websocket_client=mock_ws,
            )
            await client.subscribe_trades(["AAPL", "TSLA"])
            await client.subscribe_quotes(["AAPL", "TSLA"])

            await client.unsubscribe_trades(["AAPL"])
            assert client.subscribed_trades == frozenset({"TSLA"})

            await client.unsubscribe_quotes(["TSLA"])
            assert client.subscribed_quotes == frozenset({"AAPL"})

        run_async(_test())

    def test_subscription_acknowledgement_handling(self, mock_ws):
        async def _test():
            client = AlpacaWebSocketClient(
                api_key="KEY",
                api_secret="SECRET",
                websocket_client=mock_ws,
            )

            sub_ack = {
                "T": "subscription",
                "trades": ["AAPL", "AMZN"],
                "quotes": ["MSFT"],
            }
            await client.process_message(sub_ack)

            assert client.subscribed_trades == frozenset({"AAPL", "AMZN"})
            assert client.subscribed_quotes == frozenset({"MSFT"})

        run_async(_test())


class TestAlpacaMessageProcessing:
    """Tests for receiving and processing trade, quote, and malformed messages."""

    def test_process_valid_trade_message(self, mock_ws):
        async def _test():
            received_trades: list[TradeEvent] = []

            client = AlpacaWebSocketClient(
                api_key="KEY",
                api_secret="SECRET",
                websocket_client=mock_ws,
                on_trade=received_trades.append,
            )

            trade_payload = [
                {
                    "T": "t",
                    "S": "AAPL",
                    "p": 185.50,
                    "s": 100,
                    "t": "2026-08-31T14:30:00Z",
                }
            ]
            await client.process_message(json.dumps(trade_payload))

            assert len(received_trades) == 1
            trade = received_trades[0]
            assert trade.symbol == "AAPL"
            assert trade.price == Decimal("185.50")
            assert trade.size == 100
            assert trade.provider == "alpaca"

        run_async(_test())

    def test_process_valid_quote_message(self, mock_ws):
        async def _test():
            received_quotes: list[QuoteEvent] = []

            client = AlpacaWebSocketClient(
                api_key="KEY",
                api_secret="SECRET",
                websocket_client=mock_ws,
                on_quote=received_quotes.append,
            )

            quote_payload = [
                {
                    "T": "q",
                    "S": "MSFT",
                    "bp": 410.10,
                    "ap": 410.20,
                    "bs": 100,
                    "as": 200,
                    "t": "2026-08-31T14:30:00Z",
                }
            ]
            await client.process_message(json.dumps(quote_payload))

            assert len(received_quotes) == 1
            quote = received_quotes[0]
            assert quote.symbol == "MSFT"
            assert quote.bid_price == Decimal("410.10")
            assert quote.ask_price == Decimal("410.20")
            assert quote.bid_size == 100
            assert quote.ask_size == 200

        run_async(_test())

    def test_malformed_json_handled_without_termination(self, mock_ws):
        async def _test():
            received_errors: list[Exception] = []

            client = AlpacaWebSocketClient(
                api_key="KEY",
                api_secret="SECRET",
                websocket_client=mock_ws,
                on_error=received_errors.append,
            )

            await client.process_message("{invalid_json:")

            assert len(received_errors) == 1
            assert isinstance(received_errors[0], MalformedMessageError)

        run_async(_test())

    def test_batch_continues_processing_after_invalid_message(self, mock_ws):
        async def _test():
            received_trades: list[TradeEvent] = []
            received_errors: list[Exception] = []

            client = AlpacaWebSocketClient(
                api_key="KEY",
                api_secret="SECRET",
                websocket_client=mock_ws,
                on_trade=received_trades.append,
                on_error=received_errors.append,
            )

            batch = [
                {
                    "T": "t",
                    "S": "AAPL",
                    "p": 150.00,
                    "s": 10,
                    "t": "2026-08-31T14:30:00Z",
                },
                {
                    "T": "t",
                    "S": "BAD",
                    "p": -50.00,  # Invalid negative price
                    "s": 10,
                    "t": "2026-08-31T14:30:00Z",
                },
                {
                    "T": "t",
                    "S": "MSFT",
                    "p": 300.00,
                    "s": 20,
                    "t": "2026-08-31T14:30:01Z",
                },
            ]

            await client.process_message(batch)

            assert len(received_trades) == 2
            assert received_trades[0].symbol == "AAPL"
            assert received_trades[1].symbol == "MSFT"

            assert len(received_errors) == 1
            assert "price must be positive" in str(received_errors[0])

        run_async(_test())

    def test_provider_subscription_error_handling(self, mock_ws):
        async def _test():
            received_errors: list[Exception] = []

            client = AlpacaWebSocketClient(
                api_key="KEY",
                api_secret="SECRET",
                websocket_client=mock_ws,
                on_error=received_errors.append,
            )

            sub_error = {"T": "error", "code": 405, "msg": "symbol limit exceeded"}
            await client.process_message(sub_error)

            assert len(received_errors) == 1
            assert isinstance(received_errors[0], ProviderSubscriptionError)

        run_async(_test())
