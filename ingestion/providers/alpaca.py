"""Alpaca market data WebSocket client implementation."""

import asyncio
import json
import logging
from collections.abc import AsyncIterator, Awaitable, Callable
from typing import Any

import websockets

from ingestion.normalization import normalize_quote, normalize_trade
from ingestion.providers.base import (
    BaseMarketDataClient,
    ErrorCallback,
    InvalidEventCallback,
    QuoteCallback,
    TradeCallback,
)
from ingestion.providers.exceptions import (
    MalformedMessageError,
    ProviderAuthenticationError,
    ProviderConnectionError,
    ProviderRateLimitError,
    ProviderSubscriptionError,
)
from ingestion.providers.recovery import RetryPolicy
from ingestion.validation import EventValidator

logger = logging.getLogger(__name__)

# Alpaca stream codes for "connection limit exceeded" and "too many requests".
RATE_LIMIT_ERROR_CODES = frozenset({406, 429})

MARKET_EVENT_TYPES = frozenset({"t", "q"})

ConnectionFactory = Callable[[], Awaitable[Any]]


class AlpacaWebSocketClient(BaseMarketDataClient):
    """Alpaca market data WebSocket client supporting subscriptions and processing.

    Follows the Alpaca v2 Market Data WebSocket protocol:
    1. Connect to WebSocket URL.
    2. Receive initial 'connected' message.
    3. Send 'auth' action with key and secret.
    4. Receive 'authenticated' message (or 'error' on invalid credentials).
    5. Send 'subscribe' action with 'trades' and/or 'quotes' symbol lists.
    6. Process incoming 't' (trades), 'q' (quotes), updates, and errors.
    """

    def __init__(
        self,
        api_key: str,
        api_secret: str,
        feed_url: str | None = None,
        websocket_client: Any | None = None,
        on_trade: TradeCallback | None = None,
        on_quote: QuoteCallback | None = None,
        on_error: ErrorCallback | None = None,
        connection_factory: ConnectionFactory | None = None,
        retry_policy: RetryPolicy | None = None,
        on_invalid: InvalidEventCallback | None = None,
    ) -> None:
        if not api_key or not api_key.strip():
            raise ValueError("api_key must be a non-empty string")
        if not api_secret or not api_secret.strip():
            raise ValueError("api_secret must be a non-empty string")

        self._api_key = api_key.strip()
        self._api_secret = api_secret.strip()
        self.feed_url = feed_url
        self._ws = websocket_client
        if connection_factory is None and feed_url is not None:
            connection_factory = self._open_websocket
        self._connection_factory = connection_factory
        self._retry_policy = retry_policy or RetryPolicy()

        self.on_trade = on_trade
        self.on_quote = on_quote
        self.on_error = on_error
        self.on_invalid = on_invalid

        # Track active subscriptions avoiding duplicates
        self._subscribed_trades: set[str] = set()
        self._subscribed_quotes: set[str] = set()
        self._is_authenticated: bool = False
        self._is_running: bool = False
        self._is_stop_requested: bool = False

    @property
    def subscribed_trades(self) -> frozenset[str]:
        """Set of stock symbols currently subscribed for trade events."""
        return frozenset(self._subscribed_trades)

    @property
    def subscribed_quotes(self) -> frozenset[str]:
        """Set of stock symbols currently subscribed for quote events."""
        return frozenset(self._subscribed_quotes)

    @property
    def is_authenticated(self) -> bool:
        """True if the client has successfully authenticated with Alpaca."""
        return self._is_authenticated

    @property
    def is_connected(self) -> bool:
        """True if the client has an active WebSocket session."""
        return self._ws is not None

    async def connect(self) -> None:
        """Establish WebSocket connection and authenticate with Alpaca."""
        if self._ws is None and self._connection_factory is None:
            raise ProviderConnectionError(
                "No connection source: provide feed_url, connection_factory, "
                "or websocket_client."
            )

        logger.info("Connecting to Alpaca market data stream...")
        try:
            if self._ws is None:
                self._ws = await self._connection_factory()

            # First message from Alpaca: [{"T": "connected", "msg": "connected"}]
            init_msg = await self._receive_raw_message()
            self._handle_initial_message(init_msg)

            # Send authentication request (never log api_key or api_secret)
            auth_payload = {
                "action": "auth",
                "key": self._api_key,
                "secret": self._api_secret,
            }
            logger.info("Authenticating with Alpaca market data provider...")
            await self._send_json(auth_payload)

            # Wait for auth confirmation
            auth_resp = await self._receive_raw_message()
            self._handle_auth_response(auth_resp)
        except (ProviderAuthenticationError, ProviderConnectionError):
            raise
        except Exception as e:
            err_name = type(e).__name__
            logger.error("Failed to connect to Alpaca market data stream: %s", err_name)
            raise ProviderConnectionError(f"Connection failed: {e}") from e

    async def disconnect(self) -> None:
        """Gracefully close the WebSocket session and stop any run() loop."""
        self._is_stop_requested = True
        await self._close_websocket()

    async def run(
        self,
        trades: list[str] | set[str] | None = None,
        quotes: list[str] | set[str] | None = None,
    ) -> None:
        """Stream until disconnect() is called, reconnecting after failures.

        Each connection re-authenticates and resubscribes every remembered symbol.
        Attempts count consecutive failures, and reset once a connection has stayed
        up for max_delay_seconds, so a connection that keeps dropping right after
        connecting still runs out of attempts.

        Args:
            trades: Symbols to add to the trade subscriptions before connecting.
            quotes: Symbols to add to the quote subscriptions before connecting.

        Raises:
            MarketDataError: On a fatal error such as rejected credentials, or the
                last connection error once the retry policy runs out of attempts.
        """
        self._subscribed_trades.update(self._clean_symbols(trades or ()))
        self._subscribed_quotes.update(self._clean_symbols(quotes or ()))
        self._is_stop_requested = False

        policy = self._retry_policy
        loop = asyncio.get_running_loop()
        attempt = 0
        try:
            while not self._is_stop_requested:
                connected_at = None
                try:
                    if not self._is_authenticated:
                        await self.connect()
                    await self._resubscribe()
                    connected_at = loop.time()
                    await self.listen()
                except Exception as exc:
                    if self._is_stop_requested:
                        return
                    is_stable = (
                        connected_at is not None
                        and loop.time() - connected_at >= policy.max_delay_seconds
                    )
                    attempt = 1 if is_stable else attempt + 1
                    if not policy.should_retry(exc, attempt=attempt):
                        raise
                    delay = policy.delay_for(attempt=attempt)
                    logger.warning(
                        "Alpaca stream failed on attempt %d (%s); retrying in %.1fs",
                        attempt,
                        exc,
                        delay,
                    )
                    await self._close_websocket()
                    # shortcut: disconnect() during this sleep only takes effect
                    # when it ends, cancel the run() task for an immediate stop.
                    await asyncio.sleep(delay)
        finally:
            await self._close_websocket()

    async def _close_websocket(self) -> None:
        """Close the current socket, if any, and clear session state."""
        self._is_running = False
        self._is_authenticated = False
        if self._ws is not None:
            try:
                if hasattr(self._ws, "close"):
                    res = self._ws.close()
                    if asyncio.iscoroutine(res):
                        await res
            except Exception as e:
                logger.warning("Error while closing WebSocket: %s", type(e).__name__)
            finally:
                self._ws = None
                logger.info("Disconnected from Alpaca stream.")

    async def subscribe_trades(self, symbols: list[str] | set[str]) -> None:
        """Subscribe to trade events for the specified symbols."""
        clean = self._clean_symbols(symbols)
        new_symbols = clean - self._subscribed_trades
        if not new_symbols:
            logger.debug("Trade symbols already subscribed: %s", clean)
            return

        payload = {"action": "subscribe", "trades": sorted(new_symbols)}
        logger.info("Subscribing to trades for symbols: %s", sorted(new_symbols))
        await self._send_json(payload)
        self._subscribed_trades.update(new_symbols)

    async def subscribe_quotes(self, symbols: list[str] | set[str]) -> None:
        """Subscribe to quote events for the specified symbols."""
        clean = self._clean_symbols(symbols)
        new_symbols = clean - self._subscribed_quotes
        if not new_symbols:
            logger.debug("Quote symbols already subscribed: %s", clean)
            return

        payload = {"action": "subscribe", "quotes": sorted(new_symbols)}
        logger.info("Subscribing to quotes for symbols: %s", sorted(new_symbols))
        await self._send_json(payload)
        self._subscribed_quotes.update(new_symbols)

    async def unsubscribe_trades(self, symbols: list[str] | set[str]) -> None:
        """Unsubscribe from trade events for the specified symbols."""
        clean = self._clean_symbols(symbols)
        to_remove = clean & self._subscribed_trades
        if not to_remove:
            return

        payload = {"action": "unsubscribe", "trades": sorted(to_remove)}
        logger.info("Unsubscribing trades for: %s", sorted(to_remove))
        await self._send_json(payload)
        self._subscribed_trades.difference_update(to_remove)

    async def unsubscribe_quotes(self, symbols: list[str] | set[str]) -> None:
        """Unsubscribe from quote events for the specified symbols."""
        clean = self._clean_symbols(symbols)
        to_remove = clean & self._subscribed_quotes
        if not to_remove:
            return

        payload = {"action": "unsubscribe", "quotes": sorted(to_remove)}
        logger.info("Unsubscribing quotes for: %s", sorted(to_remove))
        await self._send_json(payload)
        self._subscribed_quotes.difference_update(to_remove)

    async def listen(self) -> None:
        """Continuously receive and process messages from the WebSocket."""
        self._is_running = True
        logger.info("Started listening for Alpaca market data messages.")

        try:
            while self._is_running and self._ws is not None:
                try:
                    raw_data = await self._receive_raw_message()
                    await self.process_message(raw_data)
                except (ProviderConnectionError, ProviderAuthenticationError):
                    # disconnect() closing the socket mid-receive is a clean stop.
                    if not self._is_running:
                        break
                    raise
                except Exception as e:
                    # Non-fatal message processing errors do not kill loop
                    logger.warning("Error encountered in listen iteration: %s", e)
                    if self.on_error:
                        try:
                            self.on_error(e)
                        except Exception as cb_err:
                            logger.error("Error in on_error callback: %s", cb_err)
        finally:
            self._is_running = False

    async def process_message(
        self,
        raw_data: str | bytes | list[dict[str, Any]] | dict[str, Any],
    ) -> None:
        """Parse, normalize, validate, and dispatch incoming message payloads."""
        items: list[Any]
        if isinstance(raw_data, (str, bytes)):
            try:
                parsed = json.loads(raw_data)
            except Exception as json_err:
                logger.error("Failed to parse JSON payload: %s", json_err)
                err = MalformedMessageError(f"Invalid JSON format: {json_err}")
                if self.on_error:
                    self.on_error(err)
                await self._report_invalid(raw_data, err)
                return
            items = parsed if isinstance(parsed, list) else [parsed]
        elif isinstance(raw_data, list):
            items = raw_data
        elif isinstance(raw_data, dict):
            items = [raw_data]
        else:
            t_name = type(raw_data).__name__
            logger.error("Unsupported payload type: %s", t_name)
            err = MalformedMessageError(f"Unsupported payload type: {t_name}")
            await self._report_invalid(raw_data, err)
            return

        for item in items:
            if not isinstance(item, dict):
                t_name = type(item).__name__
                logger.warning("Ignoring non-dict item in batch: %s", t_name)
                err = MalformedMessageError(f"Non-dict item in batch: {t_name}")
                await self._report_invalid(item, err)
                continue

            try:
                await self._process_single_item(item)
            except (ProviderConnectionError, ProviderAuthenticationError):
                # These end the connection, so they must reach run() to be handled.
                raise
            except Exception as item_err:
                # Do not let one malformed item crash batch processing
                m_type = item.get("T", "unknown")
                logger.error("Error processing item of type '%s': %s", m_type, item_err)
                if self.on_error:
                    try:
                        self.on_error(item_err)
                    except Exception as cb_err:
                        logger.error("Error in on_error callback: %s", cb_err)
                # Provider notices such as subscription errors are not market data.
                if m_type in MARKET_EVENT_TYPES:
                    await self._report_invalid(item, item_err)

    async def _report_invalid(self, raw_payload: Any, error: Exception) -> None:
        """Hand a payload that produced no event to the on_invalid callback."""
        if not self.on_invalid:
            return
        try:
            res = self.on_invalid(raw_payload, error)
            if asyncio.iscoroutine(res):
                await res
        except Exception as cb_err:
            logger.error("Error in on_invalid callback: %s", cb_err)

    async def _process_single_item(self, item: dict[str, Any]) -> None:
        """Process a single Alpaca message item based on message type 'T'."""
        msg_type = item.get("T")

        # Handle trade events
        if msg_type == "t":
            normalized_trade = normalize_trade(item, provider="alpaca")
            val_res = EventValidator.validate_trade(normalized_trade)
            if not val_res.is_valid:
                logger.warning(
                    "Trade validation failed for %s: %s",
                    normalized_trade.symbol,
                    val_res.errors,
                )
                raise MalformedMessageError(
                    f"Trade validation failed: {val_res.errors}"
                )
            if self.on_trade:
                res = self.on_trade(normalized_trade)
                if asyncio.iscoroutine(res):
                    await res
            return

        # Handle quote events
        if msg_type == "q":
            normalized_quote = normalize_quote(item, provider="alpaca")
            val_res = EventValidator.validate_quote(normalized_quote)
            if not val_res.is_valid:
                logger.warning(
                    "Quote validation failed for %s: %s",
                    normalized_quote.symbol,
                    val_res.errors,
                )
                raise MalformedMessageError(
                    f"Quote validation failed: {val_res.errors}"
                )
            if self.on_quote:
                res = self.on_quote(normalized_quote)
                if asyncio.iscoroutine(res):
                    await res
            return

        # Handle subscription acknowledgements
        if msg_type == "subscription":
            trades = item.get("trades", [])
            quotes = item.get("quotes", [])
            logger.info(
                "Subscription acknowledged: trades=%s, quotes=%s",
                trades,
                quotes,
            )
            self._subscribed_trades = set(trades)
            self._subscribed_quotes = set(quotes)
            return

        # Handle provider error messages
        if msg_type == "error":
            code = item.get("code")
            msg = item.get("msg", "Alpaca provider error")
            logger.error("Alpaca error received [code %s]: %s", code, msg)
            self._raise_if_rate_limited(item)
            if code == 402 or "auth" in msg.lower():
                raise ProviderAuthenticationError(f"Authentication failed: {msg}")
            if code == 405 or "symbol" in msg.lower():
                raise ProviderSubscriptionError(f"Subscription error: {msg}")
            raise MalformedMessageError(f"Provider error [{code}]: {msg}")

        # Handle connected / success notices
        if msg_type == "success":
            logger.debug("Alpaca success message: %s", item.get("msg"))
            return

        logger.debug("Received unhandled message type: '%s'", msg_type)

    def _handle_initial_message(self, raw_msg: Any) -> None:
        """Handle initial connection handshake."""
        items = self._coerce_to_dict_list(raw_msg)
        for it in items:
            # Alpaca sends {"T": "success", "msg": "connected"}.
            if it.get("T") == "connected" or it.get("msg") == "connected":
                logger.info("Alpaca stream handshake confirmed: %s", it.get("msg"))
                return
            if it.get("T") == "error":
                self._raise_if_rate_limited(it)
                raise ProviderConnectionError(f"Connection rejected: {it.get('msg')}")
        logger.warning("Handshake without 'connected' tag: %s", items)

    def _handle_auth_response(self, raw_msg: Any) -> None:
        """Handle authentication response."""
        items = self._coerce_to_dict_list(raw_msg)
        for it in items:
            msg_type = it.get("T")
            if msg_type == "success" and it.get("msg") == "authenticated":
                self._is_authenticated = True
                logger.info("Authenticated with Alpaca market data stream.")
                return
            if msg_type == "error":
                self._raise_if_rate_limited(it)
                err_msg = it.get("msg", "Authentication failed")
                logger.error("Authentication failed: %s", err_msg)
                raise ProviderAuthenticationError(f"Authentication failed: {err_msg}")
        raise ProviderAuthenticationError(
            "Did not receive authenticated confirmation from Alpaca."
        )

    async def _send_json(self, payload: dict[str, Any]) -> None:
        """Send a JSON payload across the WebSocket connection."""
        if self._ws is None:
            raise ProviderConnectionError(
                "Cannot send payload: WebSocket connection is None."
            )
        data = json.dumps(payload)
        send_fn = getattr(self._ws, "send", None) or getattr(self._ws, "send_str", None)
        if send_fn is None:
            raise ProviderConnectionError("WebSocket client lacks a send method.")
        try:
            res = send_fn(data)
            if asyncio.iscoroutine(res):
                await res
        except Exception as e:
            raise ProviderConnectionError(f"Connection failed: {e}") from e

    async def _receive_raw_message(self) -> Any:
        """Receive the next raw message from the WebSocket."""
        if self._ws is None:
            raise ProviderConnectionError(
                "Cannot receive message: WebSocket connection is None."
            )

        recv_fn = getattr(self._ws, "recv", None) or getattr(self._ws, "receive", None)
        try:
            if recv_fn is not None:
                res = recv_fn()
                return await res if asyncio.iscoroutine(res) else res

            if isinstance(self._ws, AsyncIterator):
                return await self._ws.__anext__()
        except Exception as e:
            raise ProviderConnectionError(f"Connection failed: {e}") from e

        raise ProviderConnectionError("WebSocket client lacks a recv/receive method.")

    def _open_websocket(self) -> Awaitable[Any]:
        """Open a real WebSocket connection to the configured feed."""
        return websockets.connect(self.feed_url)

    async def _resubscribe(self) -> None:
        """Send one subscribe request covering every remembered symbol."""
        channels = {
            "trades": self._subscribed_trades,
            "quotes": self._subscribed_quotes,
        }
        payload = {
            name: sorted(symbols) for name, symbols in channels.items() if symbols
        }
        if payload:
            logger.info("Subscribing to remembered symbols: %s", payload)
            await self._send_json({"action": "subscribe", **payload})

    @staticmethod
    def _raise_if_rate_limited(item: dict[str, Any]) -> None:
        """Raise ProviderRateLimitError if an error item carries a rate-limit code."""
        code = item.get("code")
        if code in RATE_LIMIT_ERROR_CODES:
            raise ProviderRateLimitError(f"Rate limited [{code}]: {item.get('msg')}")

    @staticmethod
    def _clean_symbols(symbols: list[str] | set[str] | tuple[str, ...]) -> set[str]:
        """Return the symbols stripped, upper-cased, and without blanks."""
        return {s.strip().upper() for s in symbols if s and s.strip()}

    @staticmethod
    def _coerce_to_dict_list(data: Any) -> list[dict[str, Any]]:
        """Safely coerce raw message strings or objects into a list of dicts."""
        if isinstance(data, (str, bytes)):
            parsed = json.loads(data)
            return parsed if isinstance(parsed, list) else [parsed]
        if isinstance(data, list):
            return data
        if isinstance(data, dict):
            return [data]
        return []
