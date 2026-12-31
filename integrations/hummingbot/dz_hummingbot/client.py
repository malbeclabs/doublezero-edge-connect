"""A client for edge-connect's normalized WebSocket (PROTOCOL.md)."""

import asyncio
import logging
import re
import time
import traceback
from typing import Awaitable, Callable, Optional

import aiohttp

from hummingbot.core.web_assistant.connections.data_types import WSJSONRequest
from hummingbot.core.web_assistant.web_assistants_factory import WebAssistantsFactory
from hummingbot.core.web_assistant.ws_assistant import WSAssistant

from . import _redacted_url

HEARTBEAT_SECONDS = 20.0
# An order-level re-baseline of a deep market is one frame of several MB; Hummingbot's default cap is 4 MB.
MAX_FRAME_BYTES = 64 * 1024 * 1024
BACKOFF_MIN_SECONDS = 0.5
BACKOFF_MAX_SECONDS = 30.0
STABLE_SESSION_SECONDS = 30.0
TRANSPORT_ERRORS = (OSError, asyncio.TimeoutError, aiohttp.ClientError, aiohttp.WebSocketError)
# What a send on a closing connection raises; Hummingbot's raises RuntimeError once it has read the close.
SEND_ERRORS = (*TRANSPORT_ERRORS, RuntimeError)
# Leave trailing log punctuation outside the URL match.
_WS_URL = re.compile(r"""wss?://[^\s<>]+(?<!['"),:])""", re.IGNORECASE)

# Hummingbot's logging resets disable every logger outside the names its config covers.
logger = logging.getLogger("hummingbot.connector.dz_hummingbot.client")


class EdgeConnectClient:
    """One connection to edge-connect, reconnected with back-off for as long as `run` runs."""

    def __init__(self, url: str, api_factory: WebAssistantsFactory):
        self.url = url
        self._safe_url = _redacted_url(url)
        self._api_factory = api_factory
        self._ws: Optional[WSAssistant] = None

    @property
    def safe_url(self) -> str:
        return self._safe_url

    @property
    def connected(self) -> bool:
        return self._ws is not None

    @staticmethod
    def _error_detail(error: Exception) -> str:
        detail = type(error).__name__
        if isinstance(error, aiohttp.WSServerHandshakeError):
            detail += f": HTTP {error.status}"
        elif isinstance(error, OSError):
            if error.errno is not None:
                detail += f": errno {error.errno}"
            if error.strerror:
                detail += f": {error.strerror}"
        return detail

    def _scrub(self, message: str) -> str:
        if self.url:
            message = message.replace(self.url, self._safe_url)
        return _WS_URL.sub(lambda match: _redacted_url(match.group()), message)

    async def run(self, on_connect: Callable[[], Awaitable[None]], on_message: Callable[[dict], None],
                  on_disconnect: Callable[[bool], None]):
        """Calls `on_disconnect(stopping)` when a session ends, `stopping` when `run` itself is cancelled."""
        delay = BACKOFF_MIN_SECONDS
        while True:
            started = time.monotonic()
            ws = await self._api_factory.get_ws_assistant()
            stopping = False
            try:
                await ws.connect(ws_url=self.url, ping_timeout=HEARTBEAT_SECONDS, max_msg_size=MAX_FRAME_BYTES)
                self._ws = ws
                await on_connect()
                async for response in ws.iter_messages():
                    if response is not None and isinstance(response.data, dict):
                        on_message(response.data)
                logger.warning(f"edge-connect at {self._safe_url} closed the connection")
            except asyncio.CancelledError:
                stopping = True
                raise
            except Exception as e:
                message = f"edge-connect at {self._safe_url}: {self._error_detail(e)}"
                if not isinstance(e, TRANSPORT_ERRORS):
                    message += "\n" + "".join(traceback.format_exception(type(e), e, e.__traceback__)).rstrip()
                logger.warning(self._scrub(message))
            finally:
                if self._ws is ws:  # a restarted run may already hold the next connection
                    self._ws = None
                    on_disconnect(stopping)
                await ws.disconnect()
            if time.monotonic() - started >= STABLE_SESSION_SECONDS:
                delay = BACKOFF_MIN_SECONDS
            await asyncio.sleep(delay)
            delay = min(delay * 2, BACKOFF_MAX_SECONDS)

    async def send(self, method: str, subscription: dict):
        if self._ws is not None:
            try:
                await self._ws.send(WSJSONRequest(payload={"method": method, "subscription": subscription}))
            except SEND_ERRORS as e:
                # The next connection resubscribes everything.
                message = f"edge-connect at {self._safe_url}: {method} {subscription} not sent: {self._error_detail(e)}"
                logger.warning(self._scrub(message))
