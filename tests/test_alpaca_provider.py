"""Unit tests for AlpacaWebSocketClient using mocked WebSocket connections."""

import asyncio
import json
from decimal import Decimal
from typing import Any

import pytest
import websockets

from ingestion.models.events import QuoteEvent, TradeEvent
from ingestion.providers import (
    AlpacaWebSocketClient,
    MalformedMessageError,
    ProviderAuthenticationError,
    ProviderConnectionError,
    ProviderRateLimitError,
    ProviderSubscriptionError,
    RetryPolicy,
)


def run_async(coro):
    """Run a coroutine synchronously, failing instead of hanging if it never ends."""
    return asyncio.run(asyncio.wait_for(coro, timeout=5))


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

    def test_missing_connection_source_raises_connection_error(self):
        async def _test():
            client = AlpacaWebSocketClient(api_key="KEY", api_secret="SECRET")
            with pytest.raises(ProviderConnectionError, match="No connection source"):
                await client.connect()

        run_async(_test())

    def test_feed_url_connection_failure_raises_connection_error(self, monkeypatch):
        async def _refuse(url):
            raise OSError("Connection refused")

        monkeypatch.setattr("ingestion.providers.alpaca.websockets.connect", _refuse)

        async def _test():
            client = AlpacaWebSocketClient(
                api_key="KEY",
                api_secret="SECRET",
                feed_url="wss://example.test/stream",
            )
            with pytest.raises(ProviderConnectionError, match="Connection refused"):
                await client.connect()

        run_async(_test())

    def test_injected_socket_cannot_be_reopened(self, mock_ws):
        async def _test():
            client = AlpacaWebSocketClient(
                api_key="KEY",
                api_secret="SECRET",
                websocket_client=mock_ws,
            )
            await client.disconnect()

            with pytest.raises(ProviderConnectionError, match="No connection source"):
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
            assert "price must be greater than zero" in str(received_errors[0])

        run_async(_test())

    @pytest.mark.parametrize(
        ("bid_price", "ask_price", "bid_size", "ask_size"),
        [(185.5, 0, 100, 0), (0, 185.5, 0, 100), (186, 185, 100, 100)],
        ids=["no_ask", "no_bid", "crossed"],
    )
    def test_real_market_quotes_are_delivered(
        self, mock_ws, bid_price, ask_price, bid_size, ask_size
    ):
        async def _test():
            quotes: list[QuoteEvent] = []
            errors: list[Exception] = []
            client = AlpacaWebSocketClient(
                api_key="KEY",
                api_secret="SECRET",
                websocket_client=mock_ws,
                on_quote=quotes.append,
                on_error=errors.append,
            )

            await client.process_message(
                {
                    "T": "q",
                    "S": "AAPL",
                    "bp": bid_price,
                    "ap": ask_price,
                    "bs": bid_size,
                    "as": ask_size,
                    "t": "2026-08-31T14:30:00.123456789Z",
                }
            )

            assert errors == []
            assert len(quotes) == 1

        run_async(_test())

    def test_invalid_values_reach_on_error_with_reasons(self, mock_ws):
        async def _test():
            trades: list[TradeEvent] = []
            errors: list[Exception] = []
            client = AlpacaWebSocketClient(
                api_key="KEY",
                api_secret="SECRET",
                websocket_client=mock_ws,
                on_trade=trades.append,
                on_error=errors.append,
            )

            await client.process_message(
                {"T": "t", "S": "AAPL", "p": -1, "s": 0, "t": "2026-08-31T14:30:00Z"}
            )

            assert trades == []
            assert isinstance(errors[0], MalformedMessageError)
            assert "price" in str(errors[0])
            assert "size" in str(errors[0])

        run_async(_test())

    @pytest.mark.parametrize(
        ("raw_message", "expected_raw"),
        [
            (
                {"T": "t", "S": "AAPL", "p": -1, "s": 1, "t": "2026-08-31T14:30:00Z"},
                {"T": "t", "S": "AAPL", "p": -1, "s": 1, "t": "2026-08-31T14:30:00Z"},
            ),
            ({"T": "q", "S": "AAPL"}, {"T": "q", "S": "AAPL"}),
            ("{not json", "{not json"),
            ([42], 42),
            (42, 42),
        ],
        ids=["bad_value", "missing_fields", "bad_json", "non_dict_item", "bad_type"],
    )
    def test_invalid_payloads_reach_on_invalid(
        self, mock_ws, raw_message, expected_raw
    ):
        async def _test():
            invalid: list[tuple[Any, Exception]] = []
            client = AlpacaWebSocketClient(
                api_key="KEY",
                api_secret="SECRET",
                websocket_client=mock_ws,
                on_invalid=lambda raw, error: invalid.append((raw, error)),
            )

            await client.process_message(raw_message)

            assert len(invalid) == 1
            assert invalid[0][0] == expected_raw
            assert isinstance(invalid[0][1], Exception)

        run_async(_test())

    def test_failing_event_callback_keeps_the_payload(self, mock_ws):
        async def _test():
            invalid: list[Any] = []

            def _failing_on_trade(trade: TradeEvent) -> None:
                raise RuntimeError("producer failed")

            client = AlpacaWebSocketClient(
                api_key="KEY",
                api_secret="SECRET",
                websocket_client=mock_ws,
                on_trade=_failing_on_trade,
                on_invalid=lambda raw, error: invalid.append(raw),
            )

            await client.process_message(TRADE)

            assert invalid == json.loads(TRADE)

        run_async(_test())

    def test_provider_errors_do_not_reach_on_invalid(self, mock_ws):
        async def _test():
            invalid: list[Any] = []
            client = AlpacaWebSocketClient(
                api_key="KEY",
                api_secret="SECRET",
                websocket_client=mock_ws,
                on_invalid=lambda raw, error: invalid.append(raw),
            )

            await client.process_message(
                {"T": "error", "code": 405, "msg": "symbol limit exceeded"}
            )

            assert invalid == []

        run_async(_test())

    def test_on_invalid_can_be_async_and_failures_do_not_stop_the_batch(self, mock_ws):
        async def _test():
            seen: list[Any] = []

            async def _on_invalid(raw: Any, error: Exception) -> None:
                seen.append(raw)
                raise RuntimeError("dead-letter publish failed")

            trades: list[TradeEvent] = []
            client = AlpacaWebSocketClient(
                api_key="KEY",
                api_secret="SECRET",
                websocket_client=mock_ws,
                on_trade=trades.append,
                on_invalid=_on_invalid,
            )

            bad_trade = {"T": "t", "S": "AAPL"}
            await client.process_message([bad_trade, *json.loads(TRADE)])

            assert seen == [bad_trade]
            assert len(trades) == 1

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


CONNECTED = json.dumps([{"T": "connected", "msg": "connected"}])
AUTHENTICATED = json.dumps([{"T": "success", "msg": "authenticated"}])
HANDSHAKE = [CONNECTED, AUTHENTICATED]
TRADE = json.dumps(
    [{"T": "t", "S": "AAPL", "p": 185.5, "s": 100, "t": "2026-08-31T14:30:00Z"}]
)
FAST_RETRY = RetryPolicy(
    base_delay_seconds=0.001, max_delay_seconds=0.001, max_attempts=3, jitter=0
)


def provider_error(code: int, msg: str) -> str:
    return json.dumps([{"T": "error", "code": code, "msg": msg}])


class SlowDropWebSocket(MockWebSocket):
    """Socket that stays up briefly after its messages run out, then drops."""

    async def recv(self) -> Any:
        if not self.incoming_messages:
            await asyncio.sleep(0.01)
            raise OSError("Socket dropped")
        return self.incoming_messages.pop(0)


class BlockingWebSocket(MockWebSocket):
    """Socket that waits for traffic after its messages run out, until closed."""

    def __init__(self, incoming_messages: list[Any]) -> None:
        super().__init__(incoming_messages)
        self.close_requested = asyncio.Event()

    async def recv(self) -> Any:
        if not self.incoming_messages:
            await self.close_requested.wait()
            raise OSError("Socket closed")
        return self.incoming_messages.pop(0)

    async def close(self) -> None:
        self.closed = True
        self.close_requested.set()


class ScriptedFactory:
    """Connection factory returning (or raising) each scripted item in turn."""

    def __init__(self, *connections: Any) -> None:
        self.connections = list(connections)
        self.calls = 0

    async def __call__(self) -> Any:
        self.calls += 1
        connection = self.connections.pop(0)
        if isinstance(connection, Exception):
            raise connection
        return connection


def make_stopping_client(
    factory: ScriptedFactory, retry_policy: RetryPolicy = FAST_RETRY
) -> tuple[AlpacaWebSocketClient, list[TradeEvent]]:
    """Build a client that stops its run() loop on the first trade it receives."""
    trades: list[TradeEvent] = []

    async def _on_trade(trade: TradeEvent) -> None:
        trades.append(trade)
        await client.disconnect()

    client = AlpacaWebSocketClient(
        api_key="KEY",
        api_secret="SECRET",
        connection_factory=factory,
        retry_policy=retry_policy,
        on_trade=_on_trade,
    )
    return client, trades


class TestAlpacaReconnect:
    """Tests covering recovery after disconnects and provider errors."""

    def test_listen_raises_when_socket_drops(self):
        async def _test():
            client = AlpacaWebSocketClient(
                api_key="KEY",
                api_secret="SECRET",
                websocket_client=MockWebSocket(),
            )
            with pytest.raises(ProviderConnectionError):
                await client.listen()

        run_async(_test())

    def test_run_reauthenticates_and_resubscribes_after_drop(self):
        async def _test():
            first = MockWebSocket(list(HANDSHAKE))
            second = MockWebSocket([*HANDSHAKE, TRADE])
            client, trades = make_stopping_client(ScriptedFactory(first, second))

            await client.run(trades=["aapl"], quotes={"MSFT"})

            assert first.closed is True
            assert [json.loads(m)["action"] for m in second.sent_messages] == [
                "auth",
                "subscribe",
            ]
            assert json.loads(second.sent_messages[1]) == {
                "action": "subscribe",
                "trades": ["AAPL"],
                "quotes": ["MSFT"],
            }
            assert len(trades) == 1

        run_async(_test())

    def test_run_retries_failed_first_connection(self):
        async def _test():
            factory = ScriptedFactory(
                OSError("refused"), MockWebSocket([*HANDSHAKE, TRADE])
            )
            client, trades = make_stopping_client(factory)

            await client.run(trades=["AAPL"])

            assert factory.calls == 2
            assert len(trades) == 1

        run_async(_test())

    def test_run_gives_up_when_attempts_run_out(self):
        async def _test():
            factory = ScriptedFactory(*[OSError("refused") for _ in range(5)])
            client, _ = make_stopping_client(factory)

            with pytest.raises(ProviderConnectionError):
                await client.run(trades=["AAPL"])

            assert factory.calls == FAST_RETRY.max_attempts

        run_async(_test())

    @pytest.mark.parametrize(
        "messages",
        [
            [CONNECTED, provider_error(402, "auth failed")],
            [*HANDSHAKE, provider_error(402, "auth failed")],
        ],
        ids=["during_handshake", "mid_stream"],
    )
    def test_auth_failure_is_fatal_and_closes_socket(self, messages):
        async def _test():
            ws = MockWebSocket(messages)
            factory = ScriptedFactory(ws)
            client, _ = make_stopping_client(factory)

            with pytest.raises(ProviderAuthenticationError):
                await client.run(trades=["AAPL"])

            assert factory.calls == 1
            assert ws.closed is True
            assert client.is_connected is False

        run_async(_test())

    @pytest.mark.parametrize("code", [406, 429])
    @pytest.mark.parametrize(
        "prefix",
        [[], [CONNECTED], HANDSHAKE],
        ids=["on_connect", "on_auth", "mid_stream"],
    )
    def test_rate_limit_errors_back_off_and_retry(self, code, prefix):
        async def _test():
            limited = MockWebSocket([*prefix, provider_error(code, "limit exceeded")])
            factory = ScriptedFactory(limited, MockWebSocket([*HANDSHAKE, TRADE]))
            client, trades = make_stopping_client(factory)

            await client.run(trades=["AAPL"])

            assert factory.calls == 2
            assert len(trades) == 1

        run_async(_test())

    def test_rate_limit_error_is_raised_when_attempts_run_out(self):
        async def _test():
            sockets = [
                MockWebSocket([CONNECTED, provider_error(406, "limit exceeded")])
                for _ in range(FAST_RETRY.max_attempts)
            ]
            client, _ = make_stopping_client(ScriptedFactory(*sockets))

            with pytest.raises(ProviderRateLimitError):
                await client.run(trades=["AAPL"])

        run_async(_test())

    def test_stable_connections_reset_attempts(self):
        async def _test():
            policy = RetryPolicy(
                base_delay_seconds=0.001,
                max_delay_seconds=0.001,
                max_attempts=2,
                jitter=0,
            )
            drops = [SlowDropWebSocket(list(HANDSHAKE)) for _ in range(3)]
            factory = ScriptedFactory(*drops, MockWebSocket([*HANDSHAKE, TRADE]))
            client, trades = make_stopping_client(factory, retry_policy=policy)

            await client.run(trades=["AAPL"])

            assert factory.calls == 4
            assert len(trades) == 1

        run_async(_test())

    def test_connections_that_drop_right_away_run_out_of_attempts(self):
        async def _test():
            policy = RetryPolicy(
                base_delay_seconds=0.001,
                max_delay_seconds=1.0,
                max_attempts=3,
                jitter=0,
            )
            factory = ScriptedFactory(
                *[MockWebSocket(list(HANDSHAKE)) for _ in range(5)]
            )
            client, _ = make_stopping_client(factory, retry_policy=policy)

            with pytest.raises(ProviderConnectionError):
                await client.run(trades=["AAPL"])

            assert factory.calls == 3

        run_async(_test())

    def test_disconnect_stops_run_without_reconnecting(self):
        async def _test():
            ws = BlockingWebSocket(list(HANDSHAKE))
            factory = ScriptedFactory(ws)
            client, _ = make_stopping_client(factory)

            task = asyncio.create_task(client.run(trades=["AAPL"]))
            while not client.is_authenticated:
                await asyncio.sleep(0.001)
            await client.disconnect()
            await task

            assert factory.calls == 1
            assert ws.closed is True

        run_async(_test())

    def test_disconnect_during_handshake_stops_run_cleanly(self):
        async def _test():
            policy = RetryPolicy(max_attempts=1)
            client, _ = make_stopping_client(
                ScriptedFactory(BlockingWebSocket([])), retry_policy=policy
            )

            task = asyncio.create_task(client.run(trades=["AAPL"]))
            while not client.is_connected:
                await asyncio.sleep(0.001)
            await client.disconnect()
            await task

        run_async(_test())

    def test_cancelling_run_closes_socket(self):
        async def _test():
            ws = BlockingWebSocket(list(HANDSHAKE))
            client, _ = make_stopping_client(ScriptedFactory(ws))

            task = asyncio.create_task(client.run(trades=["AAPL"]))
            while not client.is_authenticated:
                await asyncio.sleep(0.001)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task

            assert ws.closed is True

        run_async(_test())

    def test_run_recovers_from_real_websocket_drop(self):
        """Use the real websockets library, whose errors the mocks only imitate."""

        async def _test():
            subscribes: list[dict[str, Any]] = []

            async def _server(connection):
                await connection.send(CONNECTED)
                await connection.recv()
                await connection.send(AUTHENTICATED)
                subscribes.append(json.loads(await connection.recv()))
                if len(subscribes) == 2:
                    await connection.send(TRADE)
                    await connection.wait_closed()

            async with websockets.serve(_server, "127.0.0.1", 0) as server:
                port = server.sockets[0].getsockname()[1]
                trades: list[TradeEvent] = []

                async def _on_trade(trade: TradeEvent) -> None:
                    trades.append(trade)
                    await client.disconnect()

                client = AlpacaWebSocketClient(
                    api_key="KEY",
                    api_secret="SECRET",
                    feed_url=f"ws://127.0.0.1:{port}",
                    retry_policy=FAST_RETRY,
                    on_trade=_on_trade,
                )
                await client.run(trades=["AAPL"])

            assert len(subscribes) == 2
            assert subscribes[1]["trades"] == ["AAPL"]
            assert len(trades) == 1

        run_async(_test())
