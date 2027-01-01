"""Private listener policy and command isolation using in-memory fixtures only."""

import asyncio
import importlib
import sys
import unittest
from collections import deque
from pathlib import Path
from types import ModuleType, SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

SERIAL = "02A0B1C2D3E4"
PREFIX = f"emblyx/{SERIAL}/"
LOGIN = "fixture-only-pass"
SETTINGS = {
    "embedded_bind": "192.168.20.10",
    "embedded_password": LOGIN,
    "embedded_device_ip": "192.168.20.40",
}


def load():
    package = ModuleType("_emblyx_listener_tests")
    package.__path__ = [
        str(Path(__file__).resolve().parents[1] / "custom_components" / "emblyx_native")
    ]
    with patch.dict(
        sys.modules,
        {
            package.__name__: package,
            "homeassistant.core": SimpleNamespace(callback=lambda func: func),
            "homeassistant.const": SimpleNamespace(EVENT_HOMEASSISTANT_STOP="stop"),
        },
    ):
        return tuple(
            importlib.import_module(f"{package.__name__}.{n}")
            for n in ("embedded", "embedded_settings", "mqtt_wire", "api")
        )


server, settings, wire, api = load()
SAVED = settings.validate_embedded(SETTINGS, {})


def field(name):
    value = name.encode()
    return len(value).to_bytes(2, "big") + value


def connect(*, will=None):
    flags = 0xC2 if will is None else 0xC6
    header = field("MQTT") + bytes((4, flags, 0, 30))
    body = field("client-private")
    if will:
        body += field(will) + field("offline")
    return wire.packet(0x10, header + body + field("fixture-account") + field(LOGIN))


class Policy(unittest.TestCase):
    def test_password_is_non_reversible_and_salted(self):
        value = SAVED["embedded_password"]
        self.assertNotIn(LOGIN, value)
        self.assertNotEqual(value, settings.encode_password(LOGIN))
        self.assertTrue(settings.verify_password(value, LOGIN.encode()))
        self.assertFalse(settings.verify_password(value, b"different-fixture"))
        self.assertFalse(settings.verify_password(value, None))
        self.assertFalse(settings.verify_password(LOGIN, LOGIN.encode()))
        self.assertFalse(
            settings.verify_password(value.replace("600000", "0"), LOGIN.encode())
        )

    def test_bind_recheck(self):
        self.assertEqual(settings.checked_listener(SAVED)["embedded_port"], 1884)
        for key, bad in [
            ("embedded_enabled", False),
            ("embedded_bind", "0.0.0.0"),
            ("embedded_bind", "::"),
            ("embedded_bind", "localhost"),
            ("embedded_bind", "203.0.113.1"),
            ("embedded_username", ""),
            ("embedded_password", LOGIN),
            ("embedded_port", 80),
            ("embedded_port", True),
            ("embedded_port", 65536),
            ("embedded_device_ip", "203.0.113.1"),
        ]:
            with self.subTest(key=key, bad=bad), self.assertRaises(ValueError):
                settings.checked_listener({**SAVED, key: bad})

    def test_form_accepts_only_private_addresses(self):
        for addr in (
            "127.0.0.1",
            "169.254.1.1",
            "224.0.0.1",
            "172.32.0.4",
            "192.168.20.40",
        ):
            with self.subTest(addr=addr), self.assertRaises(ValueError):
                settings.validate_embedded({**SETTINGS, "embedded_bind": addr}, SAVED)
        for addr in ("172.16.0.5", "172.31.10.2", "192.168.20.10", "10.20.30.40"):
            self.assertTrue(settings.private_ip(addr))


class Listener(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.events = Mock()
        self.status = Mock()
        self.writer = Mock()
        self.writer.drain = AsyncMock()
        self.writer.wait_closed = AsyncMock()
        self.writer.is_closing.return_value = False
        self.writer.get_extra_info.return_value = (SETTINGS["embedded_device_ip"], 3050)
        self.broker = server.EmbeddedBroker(
            SimpleNamespace(
                loop=asyncio.get_running_loop(),
                async_add_executor_job=AsyncMock(return_value=True),
                async_create_background_task=lambda coroutine, name: (
                    asyncio.create_task(coroutine, name=name)
                ),
            ),
            {**SAVED, "embedded_username": "fixture-account"},
            SERIAL,
            self.events,
            self.status,
        )
        self.addCleanup(self.broker.close)

    async def session(self, packet):
        stream = asyncio.StreamReader()
        stream.feed_data(packet)
        stream.feed_eof()
        self.broker._accept(stream, self.writer)
        await asyncio.gather(*self.broker._tasks)

    def assert_private(self, logs):
        text = repr(logs.output) + repr(self.broker.diagnostics)
        for value in (
            "fixture-account",
            "client-private",
            "private-payload",
            "private-topic",
            SERIAL,
            LOGIN,
            SAVED["embedded_password"],
            SETTINGS["embedded_bind"],
            SETTINGS["embedded_device_ip"],
            "192.168.20.99",
        ):
            self.assertNotIn(value, text)

    async def test_device_address_filter_before_authentication(self):
        self.writer.get_extra_info.return_value = ("192.168.20.99", 1025)
        with self.assertLogs(server._LOGGER, "WARNING") as logs:
            self.broker._accept(None, self.writer)
        self.assert_private(logs)
        self.writer.close.assert_called_once()
        self.assertEqual(self.broker.status, "device_ip_rejected")
        self.assertFalse(self.broker._tasks)

    async def test_log_cooldown_does_not_hide_attempts_or_reasons(self):
        self.writer.get_extra_info.return_value = ("192.168.20.99", 1025)
        with (
            self.assertLogs(server._LOGGER, "DEBUG") as logs,
            patch.object(server, "monotonic", return_value=100) as tick,
        ):
            for _ in range(10):
                self.broker._accept(None, self.writer)
            self.assertEqual(len(logs.records), 1)
            tick.return_value += server._LOG_INTERVAL
            self.broker._accept(None, self.writer)
        self.assertEqual(len(logs.records), 2)
        report = self.broker.diagnostics
        self.assertEqual(report["connection_attempts"], 11)
        self.assertEqual(report["rejected_connections"], 11)
        self.assertEqual(report["last_rejection"], "device_ip_rejected")
        self.assertIsNotNone(report["last_rejection_at"])
        self.assert_private(logs)

    async def test_login_refusal_and_immediate_peer_close_count_once(self):
        self.broker.hass.async_add_executor_job.return_value = False
        self.writer.drain.side_effect = ConnectionResetError(LOGIN)
        with self.assertLogs(server._LOGGER, "DEBUG") as logs:
            await self.session(connect())
        self.assertEqual(self.broker.status, "authentication_failed")
        self.assertEqual(self.broker.diagnostics["rejected_connections"], 1)
        self.assertEqual(
            self.broker.diagnostics["last_rejection"], "authentication_failed"
        )
        self.assertIsNone(self.broker.diagnostics["last_disconnect_reason"])
        self.assertIn("password", logs.output[0])
        self.assert_private(logs)

    async def test_incomplete_handshakes_and_login_rate_limit(self):
        with self.assertLogs(server._LOGGER, "DEBUG") as logs:
            for _ in range(server._MAX_AUTH):
                await self.session(b"")
            self.assertEqual(
                self.broker.diagnostics["last_rejection"], "handshake_aborted"
            )
            await self.session(connect())
        report = self.broker.diagnostics
        self.assertEqual(report["rejected_connections"], server._MAX_AUTH + 1)
        self.assertEqual(report["last_rejection"], "rate_limited")
        self.assertEqual(len(logs.records), 2)
        self.broker.hass.async_add_executor_job.assert_not_called()
        self.assert_private(logs)

    async def test_rejection_details_survive_successful_login(self):
        with self.assertLogs(server._LOGGER, "DEBUG") as logs:
            await self.session(connect(will="private-topic"))
            self.assertEqual(self.broker.status, "subscription_error")
            await self.session(connect() + wire.packet(0xE0))
        report = self.broker.diagnostics
        self.assertEqual(report["connection_attempts"], 2)
        self.assertEqual(report["rejected_connections"], 1)
        self.assertEqual(report["last_rejection"], "will_rejected")
        self.assertEqual(report["authenticated_sessions"], 1)
        self.assertEqual(report["last_disconnect_reason"], "clean_disconnect")
        self.assertIsNotNone(report["last_connection_at"])
        self.assertIsNotNone(report["last_disconnect_at"])
        self.assertEqual(self.broker.status, "listening")
        self.assert_private(logs)

    async def test_handshake_failure_malformed_publish_and_timeout_are_distinct(self):
        with self.assertLogs(server._LOGGER, "DEBUG") as logs:
            await self.session(b"invalid")
            self.assertEqual(
                self.broker.diagnostics["last_rejection"], "invalid_connect"
            )
            with patch.object(wire, "read_packet", side_effect=TimeoutError(LOGIN)):
                await self.session(connect())
            self.assertEqual(
                self.broker.diagnostics["last_rejection"], "handshake_timeout"
            )
            await self.session(connect() + b"invalid")
            self.assertEqual(
                self.broker.diagnostics["last_disconnect_reason"], "protocol_error"
            )
            await self.session(
                connect() + wire.publish("private-topic", b"private-payload")
            )
        report = self.broker.diagnostics
        self.assertEqual(report["last_disconnect_reason"], "publish_rejected")
        self.assertEqual(report["authenticated_sessions"], 2)
        self.assertEqual(report["rejected_connections"], 2)
        self.assert_private(logs)

    async def test_refused_connection_does_not_interrupt_existing_client(self):
        self.broker._writer = self.writer
        self.broker._status("connected")
        extra = Mock()
        extra.get_extra_info.return_value = ("192.168.20.99", 3060)
        with self.assertLogs(server._LOGGER, "DEBUG") as logs:
            self.broker._accept(None, extra)
        self.assertEqual(self.broker.diagnostics["last_rejection"], "client_conflict")
        self.assertEqual(self.broker.status, "connected")
        self.assertTrue(self.broker.diagnostics["device_authenticated"])
        self.writer.close.assert_not_called()
        extra.close.assert_called_once()
        self.assert_private(logs)

    async def test_expired_command_keeps_healthy_broker_session(self):
        self.broker._writer = self.writer
        self.broker._subscribe(
            self.writer, b"\x00\x01" + field(PREFIX + "open/set") + b"\x00"
        )
        self.writer.write.reset_mock()
        with self.assertRaises(api.CommandExpired):
            await self.broker.async_publish(PREFIX + "open/set", "PRESS", deadline=0.0)
        self.writer.write.assert_not_called()
        self.writer.transport.abort.assert_not_called()
        self.assertTrue(self.broker.subscribed("open"))

    async def test_only_subscribed_serial_can_receive(self):
        self.broker._writer = self.writer
        with self.assertLogs(server._LOGGER, "WARNING") as logs:
            self.broker._subscribe(
                self.writer,
                b"\x00\x01"
                + field("#")
                + b"\x00"
                + field("emblyx/001122334455/#")
                + b"\x01"
                + field(PREFIX + "open/set")
                + b"\x01",
            )
        self.assert_private(logs)
        self.assertEqual(self.broker.diagnostics["rejected_subscriptions"], 2)
        self.assertEqual(self.broker.diagnostics["rejected_connections"], 0)
        self.assertEqual(
            self.broker.diagnostics["last_rejection"], "subscription_rejected"
        )
        self.writer.write.assert_called_once_with(
            wire.packet(0x90, b"\x00\x01\x80\x80\x00")
        )
        self.writer.write.reset_mock()
        for topic in (
            PREFIX + "restart/set",
            "emblyx/001122334455/open/set",
            PREFIX + "state",
        ):
            with self.assertRaises(ConnectionError):
                await self.broker.async_publish(topic, "PRESS")
        self.writer.write.assert_not_called()
        await self.broker.async_publish(PREFIX + "open/set", "PRESS")
        self.writer.write.assert_called_once_with(
            wire.publish(PREFIX + "open/set", b"PRESS")
        )

    async def test_telemetry_never_injects_a_command(self):
        for topic in (
            PREFIX + "open/set",
            "emblyx/001122334455/state",
            "homeassistant/status",
        ):
            with self.assertRaises(wire.ProtocolError):
                self.broker._receive(
                    self.writer, 0x30, field(topic) + b"sample", deque()
                )
        self.events.assert_not_called()
        self.writer.write.assert_not_called()

    async def test_acknowledgement_and_duplicate_event(self):
        ring = field(PREFIX + "event/ring") + b'\x00\x05{"event_type":"ring"}'
        recent = deque()
        for header in (0x32, 0x3A):
            self.broker._receive(self.writer, header, ring, recent)
        self.events.assert_called_once_with(
            PREFIX + "event/ring", '{"event_type":"ring"}', False
        )
        self.assertEqual(self.writer.write.call_count, 2)
        self.writer.write.assert_called_with(wire.packet(0x40, b"\x00\x05"))

    async def test_subscribe_ping_unsubscribe_disconnect(self):
        self.broker._writer = self.writer
        stream = asyncio.StreamReader()
        filt = field(PREFIX + "+/set")
        stream.feed_data(
            wire.packet(0x82, b"\x00\x05" + filt + b"\x01")
            + wire.packet(0xC0)
            + wire.packet(0xA2, b"\x00\x06" + filt)
            + wire.packet(0xE0)
        )
        self.writer.wait_closed = AsyncMock()
        with patch.object(self.broker, "_authenticate", AsyncMock(return_value=30)):
            await self.broker._session(stream, self.writer)
        self.assertEqual(
            [x.args[0] for x in self.writer.write.call_args_list],
            [
                wire.packet(0x90, b"\x00\x05\x00"),
                wire.packet(0xD0),
                wire.packet(0xB0, b"\x00\x06"),
            ],
        )
        self.assertEqual(self.broker.status, "listening")
        self.assertFalse(self.broker.subscribed("open"))
        self.writer.close.assert_called_once()


if __name__ == "__main__":
    unittest.main()
