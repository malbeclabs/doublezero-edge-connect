import asyncio
import shutil
import subprocess
import sys
import tempfile
import textwrap
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

import aiohttp
import hummingbot

from dz_hummingbot import _redacted_url, data_source
from dz_hummingbot.client import EdgeConnectClient

ADAPTER_DIR = Path(__file__).resolve().parent.parent
LOGS_TEMPLATE = Path(hummingbot.__file__).parent / "templates" / "hummingbot_logs_TEMPLATE.yml"


class LoggingTest(unittest.TestCase):
    def test_warnings_survive_hummingbot_reapplying_its_logging_config(self):
        """The interactive client reapplies its logging config on every `start`, disabling loggers it does not name."""
        with tempfile.TemporaryDirectory() as root:
            Path(root, "logs").mkdir()
            Path(root, "conf").mkdir()
            shutil.copy(LOGS_TEMPLATE, Path(root, "conf", "hummingbot_logs.yml"))
            # In a subprocess, since the config replaces the logging setup of the whole process.
            code = textwrap.dedent(f"""
                import hummingbot
                from hummingbot.client.config.client_config_map import ClientConfigMap
                from hummingbot.client.config.config_helpers import ClientConfigAdapter

                hummingbot.prefix_path = lambda: {root!r}
                config = ClientConfigAdapter(ClientConfigMap())
                hummingbot.init_logging("hummingbot_logs.yml", config)

                from dz_hummingbot import logger as install_logger
                from dz_hummingbot.client import logger
                from dz_hummingbot.data_source import DoubleZeroPerpetualDataSource

                loggers = (install_logger, logger, DoubleZeroPerpetualDataSource.logger())
                hummingbot.init_logging("hummingbot_logs.yml", config)
                for each in loggers:
                    each.warning("still logging")
            """)
            run = subprocess.run([sys.executable, "-c", code], cwd=ADAPTER_DIR, capture_output=True, text=True)
            self.assertEqual(run.returncode, 0, run.stderr)
            log = Path(root, "logs", "logs_hummingbot.log").read_text()
        self.assertEqual(log.count("still logging"), 3, log)


class RedactedUrlTest(unittest.IsolatedAsyncioTestCase):
    url = "wss://unique-user:unique-password@feed.example/private-path?token=secret#frag-value"

    def setUp(self):
        self.factory = AsyncMock()
        self.ws = self.factory.get_ws_assistant.return_value
        self.ws.disconnect.side_effect = asyncio.CancelledError()
        self.client = EdgeConnectClient(self.url, self.factory)

    def assert_redacted(self, logs):
        warnings = "\n".join(logs.output)
        for secret in (self.url, "unique-user", "unique-password", "private-path", "token=secret", "frag-value"):
            self.assertNotIn(secret, warnings)

    def test_only_scheme_host_and_port_are_logged(self):
        for url, expected in (
            ("wss://user:password@feed.example/private?token=secret#fragment", "wss://feed.example"),
            ("ws://user@[::1]:8081/subscriptions", "ws://[::1]:8081"),
            ("ws://127.0.0.1:8081", "ws://127.0.0.1:8081"),
            ("ws://127.0.0.1:/path", "ws://127.0.0.1"),
            ("ws://[::1]:/path", "ws://[::1]"),
            ("http://feed.example/private", "<invalid WebSocket URL>"),
            ("https://feed.example/private", "<invalid WebSocket URL>"),
            ("ws://feed.example:invalid/path?secret", "<invalid WebSocket URL>"),
        ):
            with self.subTest(url=url):
                self.assertEqual(_redacted_url(url), expected)

    async def test_failed_connection_logs_only_the_origin_and_exception_type(self):
        for error in (RuntimeError, OSError):
            with self.subTest(error=error):
                self.ws.connect.side_effect = error(self.url)
                with self.assertLogs("hummingbot.connector.dz_hummingbot.client", "WARNING") as logs:
                    with self.assertRaises(asyncio.CancelledError):
                        await self.client.run(AsyncMock(), None, None)
                warning = logs.records[0].getMessage()
                prefix = f"edge-connect at wss://feed.example: {error.__name__}"
                if error is OSError:
                    self.assertEqual(warning, prefix)
                else:
                    self.assertTrue(warning.startswith(prefix + "\n"))
                self.assert_redacted(logs)
                self.assertEqual(self.ws.connect.call_args.kwargs["ws_url"], self.url)

    async def test_failed_connection_scrubs_normalized_urls_in_tracebacks(self):
        for configured, reported in [
            (self.url, self.url.split("#")[0]),
            (self.url.replace("feed.example", "FEED.example:443"), self.url.split("#")[0]),
        ]:
            with self.subTest(configured=configured):
                client = EdgeConnectClient(configured, self.factory)
                self.ws.connect.side_effect = ValueError(f"Could not open {reported!r}")
                with self.assertLogs("hummingbot.connector.dz_hummingbot.client", "WARNING") as logs:
                    with self.assertRaises(asyncio.CancelledError):
                        await client.run(AsyncMock(), None, None)
                self.assertIn("ValueError: Could not open 'wss://feed.example'", logs.output[0])
                self.assert_redacted(logs)

    async def test_on_message_error_logs_the_failing_frame(self):
        def handle_message(message):
            try:
                raise ValueError(self.url)
            except ValueError as error:
                raise KeyError("BTC") from error

        self.ws.iter_messages = MagicMock()
        self.ws.iter_messages.return_value.__aiter__.return_value = [MagicMock(data={})]
        with self.assertLogs("hummingbot.connector.dz_hummingbot.client", "WARNING") as logs:
            with self.assertRaises(asyncio.CancelledError):
                await self.client.run(AsyncMock(), handle_message, MagicMock())
        warning = logs.records[0].getMessage()
        self.assertTrue(warning.startswith("edge-connect at wss://feed.example: KeyError\n"))
        self.assertIn("in handle_message", warning)
        self.assertIn("KeyError: 'BTC'", warning)
        self.assertIn("ValueError: wss://feed.example", warning)
        self.assert_redacted(logs)

    async def test_transport_errors_keep_status_and_os_details_for_run_and_send(self):
        refused = OSError(61, f"Connection refused at {self.url}")
        for error, expected in [
            (aiohttp.WSServerHandshakeError(None, (), status=403, message=self.url), "HTTP 403"),
            (aiohttp.ClientConnectorError(MagicMock(), refused), "errno 61: Connection refused at wss://feed.example"),
            (refused, "errno 61: Connection refused at wss://feed.example"),
        ]:
            with self.subTest(error=type(error).__name__):
                self.ws.connect.side_effect = error
                with self.assertLogs("hummingbot.connector.dz_hummingbot.client", "WARNING") as logs:
                    with self.assertRaises(asyncio.CancelledError):
                        await self.client.run(AsyncMock(), None, None)
                self.assertIn(expected, logs.records[0].getMessage())
                self.assert_redacted(logs)

                self.client._ws = self.ws
                self.ws.send.side_effect = error
                with self.assertLogs("hummingbot.connector.dz_hummingbot.client", "WARNING") as logs:
                    await self.client.send("subscribe", {})
                self.assertIn(expected, logs.records[0].getMessage())
                self.assert_redacted(logs)
                self.client._ws = None

    async def test_send_error_logs_the_origin_and_exception_type(self):
        self.client._ws = self.ws
        self.ws.send.side_effect = RuntimeError(self.url)
        with self.assertLogs("hummingbot.connector.dz_hummingbot.client", "WARNING") as logs:
            await self.client.send("subscribe", {})
        self.assertEqual(logs.records[0].getMessage(),
                         "edge-connect at wss://feed.example: subscribe {} not sent: RuntimeError")
        self.assert_redacted(logs)


class DataSourceRedactionTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        connector = AsyncMock()
        connector.exchange_symbol_associated_to_pair.return_value = "BTC"
        self.source = data_source.DoubleZeroOrderBookDataSource(
            [], connector, MagicMock(), "wss://user:password@feed.example/private?token=secret#fragment",
            "HYPERLIQUID", MagicMock(),
        )

    async def test_subscription_refusal_logs_and_raises_only_the_origin(self):
        await self.source.subscribe_to_trading_pair("BTC-USD")
        self.source._requests.append(("subscribe", {"symbol": "BTC"}))
        with self.assertLogs(self.source.logger(), "ERROR") as logs:
            self.source._on_control({"channel": "error", "error": "subscription limit"})
        self.assertEqual([r.getMessage() for r in logs.records], [
            "edge-connect at wss://feed.example refused subscribe {'symbol': 'BTC'}: subscription limit",
        ])
        with self.assertRaises(ValueError) as caught:
            await self.source._order_book_snapshot("BTC-USD")
        self.assertEqual(str(caught.exception), "edge-connect at wss://feed.example refused BTC-USD: subscription limit")

    async def test_disconnected_snapshot_warning_logs_only_the_origin(self):
        with patch.object(data_source, "WAIT_WARNING_SECONDS", 0), \
                patch.object(self.source, "_sleep", AsyncMock(side_effect=asyncio.CancelledError)):
            with self.assertLogs(self.source.logger(), "WARNING") as logs, self.assertRaises(asyncio.CancelledError):
                await self.source._order_book_snapshot("BTC-USD")
        self.assertEqual([r.getMessage() for r in logs.records], [
            "Still waiting for edge-connect's 'BTC' book for BTC-USD: not connected to wss://feed.example",
        ])

    async def test_added_pair_timeout_raises_only_the_origin(self):
        await self.source.subscribe_to_trading_pair("BTC-USD")
        self.source._on_control({"channel": "subscription_response"})
        with patch.object(data_source, "ADDED_PAIR_TIMEOUT_SECONDS", 0), self.assertRaises(ValueError) as caught:
            await self.source._order_book_snapshot("BTC-USD")
        self.assertEqual(str(caught.exception), "edge-connect at wss://feed.example served no book for BTC-USD "
                                               "within 0 s: not connected to wss://feed.example")
