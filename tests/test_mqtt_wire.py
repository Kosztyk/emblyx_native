"""MQTT 3.1.1 wire conformance for the Emblyx listener using local buffers."""

import asyncio
import importlib.util
import sys
import unittest
from pathlib import Path
from unittest.mock import patch

PATH = (
    Path(__file__).resolve().parents[1] / "custom_components/emblyx_native/mqtt_wire.py"
)
spec = importlib.util.spec_from_file_location("_emblyx_test_wire", PATH)
wire = importlib.util.module_from_spec(spec)
with patch.dict(sys.modules, {spec.name: wire}):
    spec.loader.exec_module(wire)

BASE = b"emblyx/02A0B1C2D3E4/"
VERSION = b"\x00\x04MQTT\x04"
IDENTIFIER = b"\x00\x0f"
KEEPALIVE = b"\x00\x3c"


def field(data):
    return len(data).to_bytes(2, "big") + data


def connect(flags, client=b"device", rest=b""):
    return VERSION + bytes([flags]) + KEEPALIVE + field(client) + rest


def stream(data):
    reader = asyncio.StreamReader()
    reader.feed_data(data)
    reader.feed_eof()
    return reader


class Framing(unittest.IsolatedAsyncioTestCase):
    async def test_canonical_lengths(self):
        for size, encoded in (
            (3, b"\x03"),
            (127, b"\x7f"),
            (128, b"\x80\x01"),
            (16383, b"\xff\x7f"),
            (16384, b"\x80\x80\x01"),
            (65536, b"\x80\x80\x04"),
        ):
            body = field(b"x") + b"." * (size - 3)
            msg = wire.packet(0x30, body)
            self.assertEqual(msg, b"\x30" + encoded + body)
            self.assertEqual(await wire.read_packet(stream(msg)), (0x30, body))

    async def test_fragmented_and_consecutive_packets(self):
        reader = asyncio.StreamReader()
        task = asyncio.create_task(wire.read_packet(reader))
        frame = wire.packet(0x10, connect(2))
        for fragment in (frame[:1], frame[1:3], frame[3:], b"\xc0\x00\xe0\x00"):
            reader.feed_data(fragment)
            await asyncio.sleep(0)
        self.assertEqual(await task, (0x10, connect(2)))
        self.assertEqual(await wire.read_packet(reader), (0xC0, b""))
        self.assertEqual(await wire.read_packet(reader), (0xE0, b""))

    async def test_unsupported_flags_and_bad_lengths(self):
        for data in (
            b"\x11",
            b"\x38",
            b"\x34",
            b"\x80",
            b"\xa0",
            b"\xcd",
            b"\xe1",
            b"\x10\x00",
            b"\x30\x00",
            b"\x32\x03",
            b"\xc0\x01",
            b"\xe0\x80\x00",
            b"\x30\x83\x00",
            b"\x30\x80\x80\x80\x80",
            b"\x30\xff\xff\x7f",
        ):
            with self.subTest(data=data), self.assertRaises(wire.ProtocolError):
                await wire.read_packet(stream(data))
        with self.assertRaises(wire.ProtocolError):
            wire.packet(0x30, b"x" * 70001)

    async def test_incomplete_stream(self):
        for data in (b"", b"\x10", b"\x30\x80", b"\x30\x04\x00\x01x"):
            with self.assertRaises(asyncio.IncompleteReadError):
                await wire.read_packet(stream(data))


class Connect(unittest.TestCase):
    def test_authenticated_clean_session(self):
        rest = (
            field(BASE + b"status")
            + field(b"offline")
            + field(b"fixture")
            + field(b"test-token")
        )
        parsed = wire.parse_connect(connect(0xEE, rest=rest))
        self.assertEqual(parsed.client_id, "device")
        self.assertEqual(parsed.keepalive, 60)
        self.assertTrue(parsed.clean_session)
        self.assertEqual(parsed.will_topic, (BASE + b"status").decode())
        self.assertEqual(parsed.will_payload, b"offline")
        self.assertTrue(parsed.will_retain)
        self.assertEqual(parsed.username, "fixture")
        self.assertEqual(parsed.password, b"test-token")
        self.assertNotIn("test-token", repr(parsed))
        self.assertNotIn("fixture", repr(parsed))

    def test_missing_credentials_forwarded_for_policy(self):
        parsed = wire.parse_connect(connect(2, client=b""))
        self.assertEqual(parsed.client_id, "")
        self.assertIsNone(parsed.username)
        self.assertIsNone(parsed.password)
        self.assertIsNone(parsed.will_topic)
        self.assertIsNone(parsed.will_payload)
        self.assertFalse(parsed.will_retain)
        self.assertFalse(wire.parse_connect(connect(0)).clean_session)

    def test_flags_field_lengths_and_text(self):
        for body in (
            connect(2).replace(VERSION, VERSION[:-1] + b"\x05"),
            connect(3),
            connect(0, client=b""),
            connect(2, rest=b" "),
            connect(0x42, rest=field(b"test")),
            connect(0x22),
            connect(0x0A),
            connect(0x16, rest=field(b"will") + field(b"offline")),
            connect(
                0x86, rest=field(b"will/#") + field(b"offline") + field(b"fixture")
            ),
            connect(0xC2, rest=field(b"name")),
            connect(0x82, rest=field(b"fixture\n")),
            connect(2, client=b"x" * 257),
            connect(2, client=b"\x00"),
            connect(2, client=b"\xff"),
            connect(2, client=b"\xed\xa0\x80"),
        ):
            with self.assertRaises(wire.ProtocolError) as caught:
                wire.parse_connect(body)
            self.assertFalse(str(caught.exception))

    def test_binary_password_and_will(self):
        parsed = wire.parse_connect(
            connect(
                0xC6,
                rest=field(b"status")
                + field(b"\xff")
                + field(b"user")
                + field(b"\x00\xff"),
            )
        )
        self.assertEqual(parsed.will_payload, b"\xff")
        self.assertEqual(parsed.password, b"\x00\xff")


class Publish(unittest.TestCase):
    def test_client_payloads(self):
        topic = BASE + b"state"
        for first in (0x30, 0x31, 0x32, 0x33, 0x3A, 0x3B):
            identifier = IDENTIFIER if first & 2 else b""
            result = wire.parse_publish(first, field(topic) + identifier + b"{}")
            self.assertEqual(
                result, (topic.decode(), b"{}", 15 if identifier else None)
            )
        self.assertEqual(
            wire.parse_publish(0x31, field(topic)), (topic.decode(), b"", None)
        )

    def test_server_encodes_qos_zero_utf8(self):
        self.assertEqual(wire.publish("a", b"X"), b"\x30\x04\x00\x01aX")
        self.assertEqual(
            wire.publish("ă", b"", retain=True), b"\x31\x04\x00\x02\xc4\x83"
        )
        for topic in ("", "#", "a/+/set", "line\r", "x" * 513):
            with self.assertRaises(wire.ProtocolError):
                wire.publish(topic, b"X")

    def test_invalid_publish(self):
        for header, body in (
            (0x30, b""),
            (0x30, field(b"")),
            (0x30, field(b"a/#")),
            (0x32, field(b"a") + b"\x00\x00"),
            (0x33, field(b"a") + b"\x00"),
            (0x36, field(b"a") + IDENTIFIER),
            (0x30, field(b"t") + b"." * 65537),
        ):
            with self.assertRaises(wire.ProtocolError):
                wire.parse_publish(header, body)


class Filters(unittest.TestCase):
    def test_subscription_lists(self):
        first = BASE + b"+/set"
        second = b"homeassistant/status"
        body = IDENTIFIER + field(first) + b"\x01" + field(second) + b"\x00"
        self.assertEqual(
            wire.parse_subscribe(body),
            (15, [(first.decode(), 1), (second.decode(), 0)]),
        )
        unsub = IDENTIFIER + field(first) + field(second)
        self.assertEqual(
            wire.parse_unsubscribe(unsub), (15, [first.decode(), second.decode()])
        )

    def test_malformed_filters(self):
        for part in (b"", b"a+", b"#/b", b"a/#/b", b"a/++", b"bad\x00", b"." * 513):
            with self.assertRaises(wire.ProtocolError):
                wire.parse_unsubscribe(IDENTIFIER + field(part))
            with self.assertRaises(wire.ProtocolError):
                wire.parse_subscribe(IDENTIFIER + field(part) + b"\x00")
        for body in (
            IDENTIFIER,
            b"\x00\x00" + field(b"ok") + b"\x01",
            IDENTIFIER + field(b"ok"),
            IDENTIFIER + field(b"ok") + b"\x03",
            IDENTIFIER + (field(b"ok") + b"\x00") * 33,
        ):
            with self.assertRaises(wire.ProtocolError):
                wire.parse_subscribe(body)

    def test_topic_matching_with_empty_levels(self):
        for pattern, topic, expected in (
            ("emblyx/+/+/set", "emblyx/0123/open/set", True),
            ("emblyx/#", "emblyx", True),
            ("emblyx/+", "emblyx", False),
            ("emblyx/+", "emblyx/", True),
            ("emblyx/+", "Emblyx/test", False),
            ("a/+/c", "a//c", True),
            ("a/+/c", "a/b/d/c", False),
            ("#", "$SYS/status", False),
            ("+/status", "$SYS/status", False),
            ("$SYS/#", "$SYS/status", True),
            ("a/#/extra", "a/b", False),
        ):
            self.assertEqual(wire.matches(pattern, topic), expected)
