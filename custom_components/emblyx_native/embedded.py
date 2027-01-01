"""One-device MQTT 3.1.1 broker with a permanently attached in-process consumer.

Only Emblyx telemetry flows in. Only the matching device's subscribed commands
and the Home Assistant birth message flow out. No arbitrary client forwarding,
relay into Home Assistant MQTT, persistent sessions or offline actuator queues.
"""

from __future__ import annotations

import asyncio
import errno
import logging
import socket
from collections import deque
from contextlib import suppress
from datetime import UTC, datetime
from time import monotonic

from homeassistant.const import EVENT_HOMEASSISTANT_STOP
from homeassistant.core import callback

from . import mqtt_wire as wire
from .api import check_deadline
from .const import (
    CONF_EMBEDDED_BIND,
    CONF_EMBEDDED_DEVICE_IP,
    CONF_EMBEDDED_PASSWORD,
    CONF_EMBEDDED_PORT,
    CONF_EMBEDDED_USER,
)
from .embedded_settings import checked_listener, private_ip, verify_password
from .mqtt_bridge import _COMMANDS, normalize_serial

_LOGGER = logging.getLogger(__name__)
_RETRY_SECONDS = 30
_BIRTH = "homeassistant/status"
_HANDSHAKE = 8
_MAX_AUTH = 5
_AUTH_WINDOW = 30
_LOG_INTERVAL = 60

# Only fixed reason codes cross the logging/diagnostics boundary. In particular,
# socket exceptions can contain addresses, and MQTT packets can contain secrets.
_EVENTS = {
    "listening": (logging.INFO, "Listening for the intercom."),
    "connected": (logging.INFO, "Intercom authenticated."),
    "session_replaced": (
        logging.DEBUG,
        "Intercom reconnected and replaced its previous session.",
    ),
    "clean_disconnect": (logging.DEBUG, "Intercom disconnected normally."),
    "peer_closed": (logging.INFO, "The connection closed without an MQTT disconnect."),
    "connection_busy": (
        logging.DEBUG,
        "Declined a connection while a login was in progress.",
    ),
    "client_conflict": (
        logging.INFO,
        "Declined a second client. The paired intercom is already connected.",
    ),
    "device_ip_rejected": (
        logging.WARNING,
        "Rejected the source address. Check the allowed intercom IP and its DHCP reservation.",
    ),
    "rate_limited": (
        logging.INFO,
        "Temporarily declined login attempts. Wait 30 seconds before retrying.",
    ),
    "authentication_failed": (
        logging.WARNING,
        "Login rejected. Check that the MQTT username and password match on the intercom and in Emblyx Native.",
    ),
    "will_rejected": (
        logging.WARNING,
        "Rejected the MQTT offline message. Check the paired intercom serial and firmware.",
    ),
    "subscription_rejected": (
        logging.WARNING,
        "Rejected a subscription outside the allowed command topics or subscription limit.",
    ),
    "publish_rejected": (
        logging.WARNING,
        "Closed the session after an unexpected publish topic. Check the paired intercom serial and firmware.",
    ),
    "invalid_connect": (
        logging.WARNING,
        "Invalid MQTT handshake. Use plain MQTT 3.1.1 on the trusted local network.",
    ),
    "handshake_timeout": (
        logging.WARNING,
        "The intercom did not finish the MQTT handshake in time.",
    ),
    "handshake_aborted": (
        logging.DEBUG,
        "The connection closed before MQTT login completed.",
    ),
    "keepalive_timeout": (
        logging.INFO,
        "MQTT keepalive expired. Waiting for the intercom to reconnect.",
    ),
    "write_timeout": (logging.INFO, "Sending an MQTT response timed out."),
    "traffic_limit": (
        logging.WARNING,
        "Closed a session that exceeded the MQTT message rate limit.",
    ),
    "protocol_error": (
        logging.WARNING,
        "Closed the session after an invalid or unsupported MQTT packet.",
    ),
    "internal_error": (
        logging.WARNING,
        "An unexpected error interrupted the MQTT session.",
    ),
}


class _UnexpectedTopic(wire.ProtocolError):
    """A valid MQTT publish used a topic outside this intercom's scope."""


def _mid(number):
    return number.to_bytes(2, "big")


class EmbeddedBroker:
    """Own a single address, login and serial for the config entry's lifetime."""

    def __init__(self, hass, settings, serial, on_message, on_status):
        if not (serial := normalize_serial(serial)):
            raise ValueError("invalid_mqtt_serial")
        self.hass = hass
        self._settings = checked_listener(settings)
        self._on_message = on_message
        self._on_status = on_status
        self._prefix = f"emblyx/{serial}/"
        self._status_topic = self._prefix + "status"
        self._metadata = f"homeassistant/device/emblyx_{serial}/config"
        self._incoming = {
            self._status_topic,
            self._prefix + "state",
            self._prefix + "event/ring",
            self._prefix + "event/door",
            self._metadata,
        }
        self._outgoing = {self._prefix + role + "/set" for role in _COMMANDS}
        self._server = None
        self._retry = None
        self._writer = None
        self._client_id = None
        self._pending = None
        self._tasks = set()
        self._subscriptions = set()
        self._attempts = deque(maxlen=_MAX_AUTH)
        self._connection_attempts = 0
        self._authenticated_sessions = 0
        self._rejected_connections = 0
        self._rejected_subscriptions = 0
        self._last_connection_at = None
        self._last_rejection = self._last_rejection_at = None
        self._last_disconnect_reason = self._last_disconnect_at = None
        self._next_log = {}
        self._closed = False
        self._unsub = None
        self.status = "connecting"

    @property
    def diagnostics(self):
        return {
            "broker_source": "embedded",
            "listener_running": bool(self._server and self._server.is_serving()),
            "listener_port": self._settings[CONF_EMBEDDED_PORT],
            "device_ip_filter": bool(self._settings[CONF_EMBEDDED_DEVICE_IP]),
            "device_authenticated": self._writer is not None,
            "unlock_subscribed": self.subscribed("open"),
            "connection_attempts": self._connection_attempts,
            "authenticated_sessions": self._authenticated_sessions,
            "rejected_connections": self._rejected_connections,
            "rejected_subscriptions": self._rejected_subscriptions,
            "last_connection_at": self._last_connection_at,
            "last_rejection": self._last_rejection,
            "last_rejection_at": self._last_rejection_at,
            "last_disconnect_reason": self._last_disconnect_reason,
            "last_disconnect_at": self._last_disconnect_at,
        }

    def _log(self, reason):
        """Bound repeat messages per listener and reason, never the counts."""
        now = monotonic()
        if now < self._next_log.get(reason, 0):
            return False
        level, message = _EVENTS[reason]
        self._next_log[reason] = now + _LOG_INTERVAL
        _LOGGER.log(
            level,
            "Emblyx MQTT on port %d. %s",
            self._settings[CONF_EMBEDDED_PORT],
            message,
        )
        return True

    def _reject(self, reason, *, status=None, subscriptions=0):
        """A rejected extra client must never invalidate the working session."""
        if subscriptions:
            self._rejected_subscriptions += subscriptions
        else:
            self._rejected_connections += 1
        self._last_rejection = reason
        self._last_rejection_at = datetime.now(UTC).isoformat()
        notify = self._log(reason)
        if not subscriptions:  # SUBACK already triggers an entity update.
            value = status if status and self._writer is None else self.status
            self._status(value, changed=notify)

    def _disconnect(self, reason):
        self._last_disconnect_reason = reason
        self._last_disconnect_at = datetime.now(UTC).isoformat()
        self._log(reason)

    def _status(self, value, *, changed=False):
        if not self._closed and (value != self.status or changed):
            self.status = value
            self._on_status(value)

    async def async_start(self):
        if self._closed or self._unsub:
            return

        @callback
        def stop(_event):
            self._unsub = None
            self.close()

        self._unsub = self.hass.bus.async_listen_once(EVENT_HOMEASSISTANT_STOP, stop)
        await self._listen()

    async def _listen(self):
        if self._closed or self._server is not None:
            return
        try:
            server = await asyncio.start_server(
                self._accept,
                host=self._settings[CONF_EMBEDDED_BIND],
                port=self._settings[CONF_EMBEDDED_PORT],
                family=socket.AF_INET,
                flags=socket.AI_NUMERICHOST,
                backlog=4,
                limit=73728,
            )
        except OSError as err:
            if self._closed:
                return
            reason = "port_in_use" if err.errno == errno.EADDRINUSE else "bind_failed"
            if self.status != reason:
                _LOGGER.warning(
                    "Emblyx MQTT cannot listen on port %d. %s Retrying in %d seconds.",
                    self._settings[CONF_EMBEDDED_PORT],
                    "Another service is already using this port."
                    if reason == "port_in_use"
                    else "Check the selected Home Assistant IPv4 address.",
                    _RETRY_SECONDS,
                )
            self._status(reason)
            self._retry = self.hass.loop.call_later(_RETRY_SECONDS, self._retry_listen)
            return
        if self._closed:
            server.close()
            return
        self._server = server
        self._log("listening")
        if self._writer is None:
            self._status("listening")

    def _retry_listen(self):
        self._retry = None
        if not self._closed:
            self._spawn(self._listen(), "Emblyx MQTT listener retry")

    def _spawn(self, coro, name):
        task = self.hass.async_create_background_task(coro, name)
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    def _accept(self, reader, writer):
        """Limit connections before reading credentials or doing expensive work."""
        peer = writer.get_extra_info("peername")
        addr = peer[0] if peer else None
        if self._closed:
            writer.close()
            return
        self._connection_attempts += 1
        if self._pending:
            writer.close()
            self._reject("connection_busy")
            return
        if (
            self._writer
            and addr != (self._writer.get_extra_info("peername") or (None,))[0]
        ):
            writer.close()
            self._reject("client_conflict")
            return
        pin = self._settings[CONF_EMBEDDED_DEVICE_IP]
        if not private_ip(
            addr, loopback=self._settings[CONF_EMBEDDED_BIND] == "127.0.0.1"
        ) or (pin and pin != addr):
            writer.close()
            self._reject("device_ip_rejected", status="device_ip_rejected")
            return
        now = monotonic()
        if len(self._attempts) >= _MAX_AUTH and now - self._attempts[0] < _AUTH_WINDOW:
            writer.close()
            self._reject("rate_limited")
            return
        self._attempts.append(now)
        self._pending = writer
        self._spawn(self._session(reader, writer), "Emblyx MQTT device")

    async def _refuse_login(self, writer, code, reason, status=None):
        """Retain the actual refusal reason even if the peer closes immediately."""
        try:
            writer.write(wire.packet(0x20, bytes((0, code))))
            await writer.drain()
        finally:
            if self._pending is writer:
                self._pending = None
                self._reject(reason, status=status)

    async def _authenticate(self, reader, writer):
        header, body = await wire.read_packet(reader)
        if header != 0x10:
            raise wire.ProtocolError
        request = wire.parse_connect(body)
        valid = request.username == self._settings[CONF_EMBEDDED_USER] and (
            await self.hass.async_add_executor_job(
                verify_password,
                self._settings[CONF_EMBEDDED_PASSWORD],
                request.password,
            )
        )
        permitted_will = request.will_topic is None or (
            request.will_topic == self._status_topic
            and request.will_payload == b"offline"
        )
        if self._closed or self._pending is not writer:
            return None
        if not valid:
            await self._refuse_login(
                writer, 4, "authentication_failed", "authentication_failed"
            )
            return None
        if not permitted_will:
            await self._refuse_login(writer, 5, "will_rejected", "subscription_error")
            return None
        if self._writer:
            # Wi-Fi can drop before the old TCP session times out. Accept a
            # freshly authenticated reconnect from the same IP and client ID.
            if not request.client_id or request.client_id != self._client_id:
                await self._refuse_login(writer, 5, "client_conflict")
                return None
            self._writer.transport.abort()
            self._disconnect("session_replaced")
            self._writer = None
            self._subscriptions.clear()
            self._status("listening")
        self._client_id = request.client_id
        self._attempts.clear()
        self._pending = None
        self._writer = writer
        self._subscriptions.clear()
        self._authenticated_sessions += 1
        self._last_connection_at = datetime.now(UTC).isoformat()
        self._log("connected")
        # Always acknowledge a new session. Never replay a previous command.
        writer.write(wire.packet(0x20, b"\x00\x00"))
        await writer.drain()
        self._status("connected")
        # No password or raw CONNECT body survives this stack frame.
        return request.keepalive

    async def _session(self, reader, writer):
        reason = "peer_closed"
        timeout_reason = "handshake_timeout"
        try:
            async with asyncio.timeout(_HANDSHAKE):
                keepalive = await self._authenticate(reader, writer)
            if keepalive is None:
                return
            # The broker has one permanent internal subscriber. On socket loss,
            # invalidate the route even for clean disconnects without a will.
            timeout = 1.5 * keepalive if keepalive else 900
            recent = deque(maxlen=64)
            window, count = monotonic(), 0
            while self._writer is writer and not self._closed:
                timeout_reason = "keepalive_timeout"
                async with asyncio.timeout(timeout):
                    header, body = await wire.read_packet(reader)
                if self._writer is not writer or self._closed:
                    return
                now = monotonic()
                if now - window >= 1:
                    window, count = now, 0
                count += 1
                if count > 96:
                    reason = "traffic_limit"
                    return
                if header == 0xE0:
                    reason = "clean_disconnect"
                    return
                if header == 0xC0:
                    writer.write(wire.packet(0xD0))
                elif header == 0x82:
                    self._subscribe(writer, body)
                elif header == 0xA2:
                    mid, filters = wire.parse_unsubscribe(body)
                    self._subscriptions.difference_update(filters)
                    writer.write(wire.packet(0xB0, _mid(mid)))
                    self._status("connected", changed=True)
                elif header >> 4 == 3:
                    self._receive(writer, header, body, recent)
                else:
                    raise wire.ProtocolError
                timeout_reason = "write_timeout"
                async with asyncio.timeout(4):
                    await writer.drain()
        except TimeoutError:
            reason = timeout_reason
        except (asyncio.IncompleteReadError, OSError):
            if self._pending is writer:
                reason = "handshake_aborted"
        except _UnexpectedTopic:
            reason = "publish_rejected"
        except (wire.ProtocolError, UnicodeError):
            reason = "invalid_connect" if self._pending is writer else "protocol_error"
        except Exception:  # noqa: BLE001 - never include a payload in a log
            reason = "internal_error"
        finally:
            if self._pending is writer:
                self._pending = None
                self._reject(reason)
            if self._writer is writer:
                self._disconnect(reason)
                self._client_id = None
                self._writer = None
                self._subscriptions.clear()
                self._status("listening")
            writer.close()
            with suppress(OSError, TimeoutError):
                async with asyncio.timeout(2):
                    await writer.wait_closed()

    def _receive(self, writer, header, body, recent):
        topic, payload, mid = wire.parse_publish(header, body)
        if topic not in self._incoming:
            # A device may clean up obsolete discovery topics. Never forward
            # these, accept command injection or deliver another serial's data.
            if not (
                topic.startswith("homeassistant/")
                and topic.endswith("/config")
                and not payload
            ):
                raise _UnexpectedTopic
        elif not (mid is not None and header & 8 and mid in recent):
            is_event = topic.endswith(("/event/ring", "/event/door"))
            # A publication received now is live, even when the publisher
            # requests retention. Never process a retained/replayed event.
            if not is_event or not header & 9:
                self._on_message(topic, payload.decode("utf-8"), False)
        if mid is not None:
            recent.append(mid)
            writer.write(wire.packet(0x40, _mid(mid)))

    def _subscribe(self, writer, body):
        mid, entries = wire.parse_subscribe(body)
        codes = []
        birth = False
        for pattern, _ in entries:
            allowed = pattern == _BIRTH or (
                (pattern.startswith(self._prefix) or pattern == "emblyx/+/+/set")
                and any(wire.matches(pattern, topic) for topic in self._outgoing)
            )
            if allowed and (
                pattern in self._subscriptions or len(self._subscriptions) < 32
            ):
                self._subscriptions.add(pattern)
                codes.append(0)
                birth |= pattern == _BIRTH
            else:
                codes.append(0x80)
        writer.write(wire.packet(0x90, _mid(mid) + bytes(codes)))
        if denied := codes.count(0x80):
            self._reject("subscription_rejected", subscriptions=denied)
        if birth:
            writer.write(wire.publish(_BIRTH, b"online", retain=True))
        self._status("connected", changed=True)

    def subscribed(self, role):
        topic = self._prefix + role + "/set"
        return (
            not self._closed
            and self._writer is not None
            and not self._writer.is_closing()
            and topic in self._outgoing
            and any(wire.matches(f, topic) for f in self._subscriptions)
        )

    async def async_publish(self, topic, payload, *, deadline: float | None = None):
        """Only Native can originate a one-shot, non-retained device command."""
        writer = self._writer
        if (
            not writer
            or topic not in self._outgoing
            or not self.subscribed(topic.split("/")[2])
        ):
            raise ConnectionError
        packet = wire.publish(topic, payload.encode("utf-8"))
        check_deadline(deadline)
        try:
            writer.write(packet)
            async with asyncio.timeout(3):
                await writer.drain()
            if writer is not self._writer or writer.is_closing():
                raise ConnectionError
        except (OSError, TimeoutError, asyncio.CancelledError):
            writer.transport.abort()
            raise

    def close(self):
        """Stop accepting synchronously so the same port can be rebound on reload."""
        if self._closed:
            return
        self._closed = True
        if self._unsub:
            self._unsub()
            self._unsub = None
        if self._retry:
            self._retry.cancel()
            self._retry = None
        if self._server:
            self._server.close()
            self._server = None
        for writer in (self._pending, self._writer):
            if writer:
                writer.transport.abort()
        self._client_id = None
        self._writer = self._pending = None
        self._subscriptions.clear()
        for task in tuple(self._tasks):
            task.cancel()
