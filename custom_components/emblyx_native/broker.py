"""Private, clean-session MQTT client for Emblyx. No HA MQTT dependency."""

from __future__ import annotations

import asyncio
import ipaddress
import re
import ssl
import threading
from contextlib import suppress

from .api import CommandExpired, check_deadline

_STATE = re.compile(r"emblyx/([0-9A-F]{12})/state")
_DEVICE = re.compile(r"emblyx/([0-9A-F]{12})/(?:status|state|event/(?:door|ring))")
_METADATA = re.compile(r"homeassistant/device/emblyx_([0-9A-F]{12})/config")
_DISCOVERY = ("emblyx/+/state", "homeassistant/device/+/config")
_COMMAND = re.compile(
    r"emblyx/([0-9A-F]{12})/"
    r"(?:open|light|restart|mode|alert|active|chatbot|config|open_config|reset|backup|phone)/set"
)
_LABEL = re.compile(r"[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?")
_CONNECT_TIMEOUT = 10
_PUBLISH_TIMEOUT = 4
_RETRY = 2


class BrokerError(Exception):
    """Only propagate a fixed, non-sensitive failure category."""

    def __init__(self, code):
        super().__init__(code)
        self.code = code


def valid_host(host):
    """Accept a plain DNS name or unbracketed IP, never a URL or credentials."""
    if not isinstance(host, str) or not 1 <= len(host) <= 253 or "%" in host:
        return False
    try:
        ipaddress.ip_address(host)
    except ValueError:
        return not re.fullmatch(r"[0-9.]+", host) and all(
            _LABEL.fullmatch(part) for part in host.removesuffix(".").split(".")
        )
    return True


async def _endpoint(hass, settings):
    """Resolve each attempt afresh. Supervisor credentials live only in memory."""
    host = settings.get("mqtt_host", "")
    if host:
        port = settings.get("mqtt_port", 1883)
        username = settings.get("mqtt_username", "")
        password = settings.get("mqtt_password", "")
        tls = settings.get("mqtt_tls", False)
    else:
        try:
            if "hassio" not in hass.config.components:
                raise BrokerError("broker_unavailable")
            from homeassistant.components.hassio import get_supervisor_client

            services = await get_supervisor_client(hass).discovery.list()
            mqtt = [entry for entry in services if entry.service == "mqtt"]
            official = [entry for entry in mqtt if entry.addon == "core_mosquitto"]
            # Never guess between competing brokers.
            (entry,) = official or mqtt
            config = entry.config
            host = config["host"]
            port = config["port"]
            username = config.get("username", "")
            password = config.get("password", "")
            tls = config.get("ssl", False)
        except Exception:  # noqa: BLE001 - never include Supervisor response bodies
            raise BrokerError("broker_unavailable") from None
    if (
        not valid_host(host)
        or type(port) is not int
        or not 1 <= port <= 65535
        or not isinstance(tls, bool)
        or not isinstance(username, str)
        or not isinstance(password, str)
        or (password and not username)
    ):
        raise BrokerError("broker_unavailable")
    return host, port, username, password, tls


def _shutdown(client):
    """Stop paho outside the HA loop, even if the socket already failed."""
    with suppress(Exception):
        client.disconnect()
    with suppress(Exception):
        client.loop_stop()


class _Session:
    """One connection attempt. Never reuse a paho client across failures."""

    def __init__(self, owner):
        self.owner = owner
        self.client = None
        self._lock = threading.Lock()
        self._retired = False
        self._running = False
        self._mid = None
        self._early = []
        self._retained = {}
        self._accepted_topics = None
        self.ready = asyncio.Event()
        self.failed = asyncio.Event()

    def open(self, endpoint):
        """DNS, TLS setup, TCP connection and paho startup run off the HA loop."""
        import paho.mqtt.client as paho

        host, port, username, password, tls = endpoint
        client = paho.Client(
            paho.CallbackAPIVersion.VERSION2,
            protocol=paho.MQTTv311,
            clean_session=True,
            reconnect_on_failure=False,
        )
        client.connect_timeout = 5
        if username:
            client.username_pw_set(username, password or None)
        if tls:
            client.tls_set_context(ssl.create_default_context())
        client.on_connect = self._connect
        client.on_subscribe = self._subscribed
        client.on_message = self._message
        client.on_disconnect = self._disconnect
        if self._retired:
            return
        try:
            if client.connect(host, port, keepalive=60) != 0:
                raise BrokerError("disconnected")
            if not self._retired:
                self.client = client
                if client.loop_start() != 0:
                    raise BrokerError("disconnected")
                # Transfer cleanup responsibility after all blocking operations.
                with self._lock:
                    if not self._retired:
                        self._running = True
                        return
        except Exception:
            _shutdown(client)
            raise
        _shutdown(client)

    def retire(self):
        with self._lock:
            self._retired = True
            if self._running:
                self._running = False
                self.owner.hass.async_add_executor_job(_shutdown, self.client)
                self.client = None

    def _post(self, callback, *args):
        """Forward paho's thread callbacks only to the current HA session."""

        def deliver():
            if self.owner._session is self and not self.failed.is_set():
                callback(*args)

        with suppress(RuntimeError):
            self.owner.hass.loop.call_soon_threadsafe(deliver)

    def fail(self, reason):
        if not self.failed.is_set():
            self.failed.set()
            self.ready.set()
            self.owner._status(reason)

    def _connect(self, client, userdata, flags, reason, properties):
        if reason.is_failure:
            code = (
                "authentication_failed"
                if reason.value in (4, 5, 134, 135)
                else "disconnected"
            )
            self._post(self.fail, code)
            return
        with suppress(ValueError, OSError, RuntimeError):
            rc, self._mid = client.subscribe([(t, 0) for t in self.owner._topics])
            if rc == 0:
                return
        self._post(self.fail, "subscription_error")

    def _subscribed(self, client, userdata, mid, reasons, properties):
        topics = self.owner._topics
        if mid != self._mid or len(reasons) != len(topics):
            self._post(self.fail, "subscription_error")
            return
        denied = {
            topic
            for topic, reason in zip(topics, reasons, strict=True)
            if reason.is_failure
        }
        # Either discovery wildcard suffices. For a bound device only the
        # manufacturer's optional metadata may be denied.
        if len(denied) == len(topics) or (
            not self.owner._discovery
            and any(not _METADATA.fullmatch(topic) for topic in denied)
        ):
            self._post(self.fail, "subscription_error")
            return
        self._accepted_topics = set(topics) - denied
        self._post(self._accepted)
        for subscription, args in self._early:
            if subscription in self._accepted_topics:
                self._post(self.owner._on_message, *args)
        self._early.clear()

    def _accepted(self):
        self.ready.set()
        self.owner._status("connected")

    def _message(self, client, userdata, message):
        if len(message.payload) > 65536:
            return
        try:
            topic = message.topic
            subscription = topic
            if self.owner._discovery:
                if _STATE.fullmatch(topic):
                    subscription = _DISCOVERY[0]
                elif _METADATA.fullmatch(topic):
                    subscription = _DISCOVERY[1]
                else:
                    return
            if subscription not in self.owner._topics:
                return
            payload = message.payload.decode("utf-8")
        except UnicodeError:
            return
        # Some brokers deliver the same retained snapshot around SUBACK twice.
        # Remember only a transient fingerprint. Never deduplicate live events.
        if message.retain:
            fingerprint = hash(payload)
            if self._retained.get(topic) == fingerprint:
                return
            if len(self._retained) < 256:
                self._retained[topic] = fingerprint
        else:
            self._retained.pop(topic, None)
        args = (topic, payload, bool(message.retain))
        # MQTT 3.1.1 permits a PUBLISH before SUBACK. Bound the early buffer.
        if self._accepted_topics is None:
            if len(self._early) < 32:
                self._early.append((subscription, args))
        elif subscription in self._accepted_topics:
            self._post(self.owner._on_message, *args)

    def _disconnect(self, client, userdata, flags, reason, properties):
        self._post(self.fail, "disconnected")


class NativeBroker:
    """Persistent read connection with bounded retries and one-shot writes."""

    def __init__(self, hass, settings, topics, on_message, on_status):
        self.hass = hass
        self._settings = settings
        self._topics = tuple(dict.fromkeys(topics))
        self._discovery = set(self._topics).issubset(_DISCOVERY)
        if not self._topics:
            raise BrokerError("subscription_error")
        if not self._discovery:
            serial = None
            for topic in self._topics:
                match = _DEVICE.fullmatch(topic) or _METADATA.fullmatch(topic)
                if not match or serial is not None and serial != match[1]:
                    raise BrokerError("subscription_error")
                serial = match[1]
        self._on_message = on_message
        self._on_status = on_status
        self._session = None
        self._task = None
        self._closed = False
        self.status = "disconnected"

    def _status(self, status):
        if not self._closed and status != self.status:
            self.status = status
            self._on_status(status)

    async def async_start(self):
        """Never hold up entry setup while a broker is unavailable."""
        if not self._closed and self._task is None:
            self._task = self.hass.async_create_background_task(
                self._run(), "Emblyx MQTT connection"
            )

    async def _run(self):
        delay = _RETRY
        while not self._closed:
            self._session = session = _Session(self)
            self._status("connecting")
            try:
                async with asyncio.timeout(_CONNECT_TIMEOUT):
                    endpoint = await _endpoint(self.hass, self._settings)
                    await self.hass.async_add_executor_job(session.open, endpoint)
                    await session.ready.wait()
                if not session.failed.is_set():
                    delay = _RETRY
                    await session.failed.wait()
            except BrokerError as err:
                session.fail(err.code)
            except ssl.SSLError:
                session.fail("tls_error")
            except Exception:  # noqa: BLE001 - contain client-specific errors and retry
                session.fail("disconnected")
            finally:
                self._session = None
                session.retire()
            await asyncio.sleep(delay)
            delay = min(delay * 2, 60)

    async def async_publish(self, topic, payload, *, deadline: float | None = None):
        """One QoS 0 write. Completion indicates socket write, never device ACK."""
        match = _COMMAND.fullmatch(topic)
        if not match or f"emblyx/{match[1]}/state" not in self._topics:
            raise BrokerError("subscription_error")
        session = self._session
        if self.status != "connected" or not session or not session.client:
            raise BrokerError("disconnected")
        client = session.client
        try:
            if not client.is_connected():
                raise BrokerError("disconnected")
            check_deadline(deadline)
            info = client.publish(topic, payload, qos=0, retain=False)
            if info.rc != 0:
                raise BrokerError("disconnected")
            async with asyncio.timeout(_PUBLISH_TIMEOUT):
                while not info.is_published():
                    if self._session is not session or session.failed.is_set():
                        raise BrokerError("disconnected")
                    await asyncio.sleep(0.01)
        except CommandExpired:
            # Nothing was published. Keep the healthy broker session.
            raise
        except asyncio.CancelledError:
            if self._session is session:
                session.fail("disconnected")
            raise
        except Exception:  # noqa: BLE001 - never leak a sensitive command or replay it
            if self._session is session:
                session.fail("disconnected")
            raise BrokerError("disconnected") from None

    def close(self):
        """Detach callbacks immediately, including any queued from old threads."""
        self._closed = True
        self.status = "disconnected"
        session = self._session
        self._session = None
        if session:
            session.retire()
        if self._task:
            self._task.cancel()
            self._task = None


def _candidate(topic, raw):
    from .mqtt_bridge import _object, _snapshot, normalize_serial

    if match := _STATE.fullmatch(topic):
        return match[1] if _snapshot(raw) else None
    if not (match := _METADATA.fullmatch(topic)):
        return None
    serial = match[1]
    expected = f"emblyx_{serial}"
    data = _object(raw, limit=65536)
    device = data.get("device", data.get("dev"))
    if not isinstance(device, dict):
        return None
    model_id = device.get("model_id", device.get("mdl_id"))
    if (
        device.get("identifiers", device.get("ids")) in (expected, [expected])
        and device.get("manufacturer", device.get("mf")) == "Emblyx"
        and (
            model_id == "EBLX-SI"
            if model_id
            else device.get("model", device.get("mdl")) == "Smart Intercom"
        )
        and normalize_serial(device.get("serial_number", device.get("sn", serial)))
        == serial
        and data.get("state_topic", data.get("stat_t", f"emblyx/{serial}/state"))
        == f"emblyx/{serial}/state"
        and isinstance(data.get("components", data.get("cmps")), dict)
    ):
        return serial
    return None


async def async_discover(hass, settings, timeout=5):
    """Short read-only scan. Keep only validated IDs and local safe labels."""
    result = {}
    failed = asyncio.Event()

    def receive(topic, raw, retained):
        if len(result) < 128 and (serial := _candidate(topic, raw)):
            result[serial] = f"Emblyx Intercom ({serial[-6:]})"

    def status(value):
        if value not in ("connecting", "connected"):
            failed.set()

    broker = NativeBroker(hass, settings, _DISCOVERY, receive, status)
    try:
        await broker.async_start()
        with suppress(TimeoutError):
            await asyncio.wait_for(failed.wait(), timeout=timeout)
        if broker.status != "connected":
            raise BrokerError(
                "disconnected" if broker.status == "connecting" else broker.status
            )
        return result
    finally:
        broker.close()
