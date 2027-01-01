"""Bounded MQTT 3.1.1 wire format for the Emblyx listener.

The device publishes at QoS 0 or 1. Server publications always use QoS 0,
so no client-side PUBACK or QoS 2 exchange is expected.
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass

_MAX_BODY = 70_000
_MAX_PAYLOAD = 65_536
_MAX_TOPIC = 512
_MAX_FILTERS = 32
_PUBLISH = (0x30, 0x31, 0x32, 0x33, 0x3A, 0x3B)
# The fixed header is the entire first byte, including its reserved bits.
_LENGTHS = {
    0x10: (12, 4096),
    0x82: (6, 2 + _MAX_FILTERS * (_MAX_TOPIC + 3)),
    0xA2: (5, 2 + _MAX_FILTERS * (_MAX_TOPIC + 2)),
    0xC0: (0, 0),
    0xE0: (0, 0),
}


class ProtocolError(ValueError):
    """Stop processing this connection without logging any packet data."""


@dataclass(frozen=True, slots=True, repr=False)
class Connect:
    """Credentials and session settings from a structurally valid CONNECT."""

    username: str | None
    password: bytes | None
    will_topic: str | None
    will_payload: bytes | None
    will_retain: bool
    client_id: str
    keepalive: int
    clean_session: bool


async def read_packet(reader: asyncio.StreamReader) -> tuple[int, bytes]:
    """Read one client packet, checking size before buffering the body."""
    first = (await reader.readexactly(1))[0]
    if first in _PUBLISH:
        minimum, maximum = (5 if first & 2 else 3), _MAX_BODY
    elif first in _LENGTHS:
        minimum, maximum = _LENGTHS[first]
    else:
        raise ProtocolError
    size = 0
    for shift in range(0, 28, 7):
        digit = (await reader.readexactly(1))[0]
        size |= (digit & 0x7F) << shift
        if size > maximum:
            raise ProtocolError
        if digit < 128:
            if size < minimum or (shift and not digit):
                raise ProtocolError
            return first, await reader.readexactly(size)
    raise ProtocolError


class _Reader:
    """A bounds-checked cursor for the fields of a single MQTT packet."""

    def __init__(self, data: bytes):
        self.data = data
        self.pos = 0

    def take(self, length: int) -> bytes:
        start = self.pos
        self.pos += length
        if self.pos > len(self.data):
            raise ProtocolError
        return self.data[start : self.pos]

    def uint16(self) -> int:
        return int.from_bytes(self.take(2), "big")

    def identifier(self) -> int:
        value = self.uint16()
        if not value:
            raise ProtocolError
        return value

    def binary(self, limit: int) -> bytes:
        length = self.uint16()
        if length > limit:
            raise ProtocolError
        return self.take(length)

    def text(self, limit: int) -> str:
        try:
            value = self.binary(limit).decode("utf-8")
        except UnicodeDecodeError:
            raise ProtocolError from None
        if not value.isprintable():
            raise ProtocolError
        return value

    def topic(self) -> str:
        value = self.text(_MAX_TOPIC)
        if not _topic_ok(value):
            raise ProtocolError
        return value


def _topic_ok(topic: str) -> bool:
    return bool(topic) and "#" not in topic and "+" not in topic


def parse_connect(body: bytes) -> Connect:
    """Decode MQTT level 4, leaving authentication and will ACLs to the listener."""
    reader = _Reader(body)
    if reader.take(7) != b"\x00\x04MQTT\x04":
        raise ProtocolError
    flags = reader.take(1)[0]
    if flags & 1 or flags & 0xC0 == 0x40:
        raise ProtocolError
    if (not flags & 4 and flags & 0x38) or flags & 0x10:
        # Without a will, QoS and RETAIN flags must be zero. No QoS 2 wills.
        raise ProtocolError
    keepalive = reader.uint16()
    client_id = reader.text(256)
    clean = bool(flags & 2)
    if not client_id and not clean:
        raise ProtocolError
    will_topic = reader.topic() if flags & 4 else None
    will_payload = reader.binary(1024) if flags & 4 else None
    user = reader.text(256) if flags & 0x80 else None
    password = reader.binary(512) if flags & 0x40 else None
    if reader.pos != len(body):
        raise ProtocolError
    return Connect(
        user,
        password,
        will_topic,
        will_payload,
        bool(flags & 0x20),
        client_id,
        keepalive,
        clean,
    )


def parse_publish(first: int, body: bytes) -> tuple[str, bytes, int | None]:
    """Return a concrete topic, binary payload and optional QoS 1 identifier."""
    if first not in _PUBLISH:
        raise ProtocolError
    reader = _Reader(body)
    topic = reader.topic()
    identifier = reader.identifier() if first & 2 else None
    if len(body) - reader.pos > _MAX_PAYLOAD:
        raise ProtocolError
    return topic, body[reader.pos :], identifier


def _filter_ok(value: str) -> bool:
    if not value:
        return False
    levels = value.split("/")
    return all(
        ("+" not in level or level == "+")
        and ("#" not in level or (level == "#" and i == len(levels) - 1))
        for i, level in enumerate(levels)
    )


def _filters(reader: _Reader):
    if reader.pos == len(reader.data):
        raise ProtocolError
    count = 0
    while reader.pos < len(reader.data):
        count += 1
        value = reader.text(_MAX_TOPIC)
        if count > _MAX_FILTERS or not _filter_ok(value):
            raise ProtocolError
        yield value


def parse_subscribe(body: bytes) -> tuple[int, list[tuple[str, int]]]:
    """Parse the complete request before applying any subscriptions."""
    reader = _Reader(body)
    identifier = reader.identifier()
    subscriptions = []
    for value in _filters(reader):
        qos = reader.take(1)[0]
        if qos > 2:
            raise ProtocolError
        subscriptions.append((value, qos))
    return identifier, subscriptions


def parse_unsubscribe(body: bytes) -> tuple[int, list[str]]:
    """Parse the complete list of filters to remove."""
    reader = _Reader(body)
    return reader.identifier(), list(_filters(reader))


def matches(topic_filter: str, topic: str) -> bool:
    """Match MQTT topic levels exactly, including empty levels and parent/#."""
    if not _topic_ok(topic) or not _filter_ok(topic_filter):
        return False
    if topic.startswith("$") and topic_filter.startswith(("+", "#")):
        return False
    parts = topic.split("/")
    levels = topic_filter.split("/")
    for index, level in enumerate(levels):
        if level == "#":
            return True
        if index >= len(parts) or level not in ("+", parts[index]):
            return False
    return len(levels) == len(parts)


def packet(header: int, body: bytes = b"") -> bytes:
    """Encode the fixed header with the shortest MQTT remaining length."""
    size = len(body)
    if not 0 <= header <= 255 or size > _MAX_BODY:
        raise ProtocolError
    prefix = bytearray([header])
    while size >= 128:
        prefix.append(128 | (size & 0x7F))
        size >>= 7
    prefix.append(size)
    return bytes(prefix) + body


def publish(topic: str, payload: bytes, retain: bool = False) -> bytes:
    """Encode one QoS 0 server publication."""
    if not _topic_ok(topic) or not topic.isprintable():
        raise ProtocolError
    name = topic.encode("utf-8")
    if len(name) > _MAX_TOPIC or len(payload) > _MAX_PAYLOAD:
        raise ProtocolError
    return packet(
        0x31 if retain else 0x30, len(name).to_bytes(2, "big") + name + payload
    )
