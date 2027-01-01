"""Speak to the paired intercom directly via a private MQTT connection."""

from __future__ import annotations

import asyncio
import json
import re
from contextlib import suppress
from datetime import UTC, datetime
from urllib.parse import urlsplit

from .api import ApiError, CommandExpired, Unconfirmed, check_deadline, local_host
from .standby import MAX_SNAPSHOT_AGE, StandbyWindow
from .traffic import TrafficCounter

# The intercom can sleep between reports. A passive deadline expires old
# measurements even if other MQTT messages keep arriving.
# Normal standby reports can be slightly more than ten minutes apart.
_SILENCE_SECONDS = 720
_BUTTONS = {"open", "light", "restart"}
_SELECTS = {
    "mode",
    "alert",
    "active",
    "chatbot",
    "config",
    "open_config",
    "backup",
    "reset",
}
_COMMANDS = _BUTTONS | _SELECTS | {"phone"}
_EVENTS = {"event/ring": "ring", "event/door": "open"}
_BITS = {"charging", "ring_sensor", "door_sensor"}
_FIELDS = (
    _SELECTS | _BITS | {"system_status", "battery", "voltage", "uptime", "dashboard"}
)


def normalize_serial(value):
    """Only allow exact identifiers. Never guess from a host, name or area."""
    if not isinstance(value, str):
        return ""
    value = value.strip()
    if re.fullmatch(r"(?:[a-fA-F0-9]{2}:){5}[a-fA-F0-9]{2}", value):
        value = value.replace(":", "")
    return value.upper() if re.fullmatch(r"[a-fA-F0-9]{12}", value) else ""


def _unique(pairs):
    data = {}
    for key, value in pairs:
        if key in data:
            raise ValueError
        data[key] = value
    return data


def _object(raw, limit=8192):
    if not isinstance(raw, (str, bytes)) or len(raw) > limit:
        return {}
    try:
        data = json.loads(raw, object_pairs_hook=_unique)
    except (ValueError, RecursionError):
        return {}
    return data if isinstance(data, dict) else {}


def _text(value):
    return isinstance(value, str) and 0 < len(value) <= 255 and value.isprintable()


def _snapshot(raw):
    """Accept a complete state, never merge partial updates with stale values."""
    source = _object(raw)
    # No phone number, arbitrary fields, or 'event' strings enter the snapshot.
    data = {k: source[k] for k in _FIELDS if _text(source.get(k))}
    if not {"mode", "system_status", "alert"}.issubset(data):
        return {}
    if any(data.get(k) not in ("ON", "OFF") for k in _BITS):
        return {}
    for key, limit in (("battery", 100), ("voltage", 10)):
        value = source.get(key)
        if not re.fullmatch(r"[0-9]{1,3}(?:\.[0-9]{1,6})?", str(value)):
            return {}
        if float(value) > limit:
            return {}
        data[key] = str(value)
    display = source.get("display")
    if not isinstance(display, dict) or any(
        display.get(k) not in ("online", "offline") for k in ("mode", "light", "phone")
    ):
        return {}
    data["display"] = {
        k: "online" if display[k] == "online" else "offline"
        for k in _COMMANDS
        if k in display
    }
    if dashboard := data.pop("dashboard", None):
        with suppress(ValueError):
            url = urlsplit(dashboard)
            if url.scheme in ("http", "https") and url.hostname:
                host = local_host(url.hostname)
                if url.netloc in (host, f"[{host}]"):
                    data["dashboard"] = f"{url.scheme}://{url.netloc}"
    if uptime := data.pop("uptime", None):
        with suppress(ValueError):
            if datetime.fromisoformat(uptime).tzinfo is not None:
                data["uptime"] = uptime
    return data


# These are wire values in the 3.9.19 protocol, independent of HA select entities.
# Never guess backup names, clear-calibration choices or reset targets.
_CHOICES = {
    "mode": ("Manual Unlock", "Auto Unlock", "Disabled"),
    "alert": ("Disabled", "Emblyx Only", "Phone Only", "Emblyx + Phone"),
    "active": ("More Active", "Balanced", "More Battery"),
    "chatbot": ("Disabled", "WhatsApp", "Telegram", "SMS"),
}
_ADMIN_CHOICES = {
    "config": ("✅ Configured", "➜ Clear Data"),
    "open_config": ("✅ Configured", "➜ Clear Data"),
    "reset": (
        "Select Data",
        "➜ Main Settings",
        "➜ Calibration Data",
        "➜ WiFi Settings",
        "➜ Apple HomeKit",
        "➜ Home Assistant",
        "➜ Usage History",
        "➜ Factory Reset",
    ),
}


def _metadata(raw, serial):
    """Optional device hints. This can never change our binding or command topics."""
    data = _object(raw, limit=65536)
    device = data.get("device", data.get("dev"))
    if not isinstance(device, dict):
        return None, {}
    ids = device.get("identifiers", device.get("ids"))
    expected = f"emblyx_{serial}"
    if (
        ids not in (expected, [expected])
        or device.get("manufacturer", device.get("mf")) != "Emblyx"
    ):
        return None, {}
    model = device.get("model_id", device.get("mdl_id"))
    if (
        model != "EBLX-SI"
        if model
        else device.get("model", device.get("mdl")) != "Smart Intercom"
    ):
        return None, {}
    if (
        normalize_serial(device.get("serial_number", device.get("sn", serial)))
        != serial
    ):
        return None, {}
    version = device.get("sw_version", device.get("sw"))
    if not _text(version) or not re.fullmatch(
        r"[0-9]+(?:[.][0-9]+){1,3}(?:[-+._a-zA-Z0-9]{0,28})", version
    ):
        version = None
    components = data.get("components", data.get("cmps"))
    if not isinstance(components, dict):
        return version, {}
    choices = {}
    seen = set()
    for entry in components.values():
        if (
            not isinstance(entry, dict)
            or entry.get("platform", entry.get("p")) != "select"
        ):
            continue
        uid = entry.get("unique_id", entry.get("uniq_id"))
        topic = entry.get("command_topic", entry.get("cmd_t"))
        if isinstance(topic, str) and topic.startswith("~/"):
            base = entry.get("~", data.get("~"))
            if base == f"emblyx/{serial}":
                topic = base + topic[1:]
        if not _text(uid) or not uid.startswith(expected + "_"):
            continue
        key = uid[len(expected) + 1 :]
        # Core choices are defined by the intercom protocol and never sourced
        # from a second component. Only enrich optional administrative controls.
        if key not in _ADMIN_CHOICES and key != "backup":
            continue
        if key in seen:
            choices[key] = ()
            continue
        seen.add(key)
        options = entry.get("options", entry.get("ops"))
        choices[key] = ()
        if (
            topic != f"emblyx/{serial}/{key}/set"
            or not isinstance(options, list)
            or not 1 <= len(options) <= 64
            or not all(_text(v) for v in options)
            or len(options) != len(set(options))
        ):
            continue
        allowed = _ADMIN_CHOICES.get(key)
        if allowed:
            choices[key] = tuple(v for v in options if v in allowed)
        elif key == "backup" and options[0] == "Select Backup" and len(options) > 1:
            choices[key] = tuple(options)
    return version, choices


class MQTTBridge:
    """Bind an independent MQTT session to the paired intercom."""

    def __init__(self, hass, serial, on_change, on_event, settings=None):
        self.hass = hass
        self.serial = normalize_serial(serial)
        self._identifier = f"emblyx_{self.serial}"
        self._prefix = f"emblyx/{self.serial}/"
        self._on_change = on_change
        self._on_event = on_event
        self._embedded = (settings or {}).get("embedded_enabled") is True
        keys = (
            {
                "embedded_enabled",
                "embedded_bind",
                "embedded_port",
                "embedded_username",
                "embedded_password",
                "embedded_device_ip",
            }
            if self._embedded
            else {
                "mqtt_host",
                "mqtt_port",
                "mqtt_tls",
                "mqtt_username",
                "mqtt_password",
            }
        )
        self._settings = {k: v for k, v in (settings or {}).items() if k in keys}
        self._last_live = None
        self._last_complete_update = None
        self._standby = StandbyWindow()
        self._timer_at: float | None = None
        self._silence_timer: asyncio.TimerHandle | None = None
        self._live_until: float | None = None
        self._connection = "connecting"
        self._metadata_topic = f"homeassistant/device/{self._identifier}/config"
        self._mqtt = None
        self._generation = 0
        self.live_sequence = 0
        self.traffic = TrafficCounter()
        self._closed = False
        self._clear()

    def _clear(self):
        self._cancel_liveness()
        self._seen = False
        self.firmware = None
        self._choices = {}
        self.state = {}
        self._online = None
        self._invalid = False

    def _cancel_liveness(self):
        self._standby.reset()
        self._timer_at = self._live_until = None
        if self._silence_timer is not None:
            self._silence_timer.cancel()
            self._silence_timer = None

    def _schedule_check(self, deadline):
        # Keep one timer. A return to active mode can shorten the deadline.
        if self._silence_timer is not None:
            if self._timer_at <= deadline:
                return
            self._silence_timer.cancel()
        self._timer_at = deadline
        self._silence_timer = self.hass.loop.call_at(deadline, self._check_silence)

    def _mark_snapshot(self, snapshot):
        """Only a live, validated full state starts a new measurement window."""
        self._last_live = datetime.now(UTC).isoformat()
        self._last_complete_update = self._last_live
        now = self.hass.loop.time()
        self._standby.snapshot(snapshot, now, _SILENCE_SECONDS)
        self._live_until = self._standby.snapshot_deadline or now + _SILENCE_SECONDS
        self._schedule_check(self._live_until)

    def _mark_heartbeat(self):
        self._last_live = datetime.now(UTC).isoformat()
        if self._standby.deadline is None:
            return
        now = self.hass.loop.time()
        self._standby.heartbeat(now, _SILENCE_SECONDS)
        if now < self._live_until:
            self._live_until = self._standby.snapshot_deadline
            self._schedule_check(self._live_until)
        elif now < self._standby.deadline:
            # Beyond the full-state limit, watch only the lower-rate backup.
            self._schedule_check(self._standby.deadline)

    def _check_silence(self):
        if self._silence_timer is None or self._live_until is None:
            return
        already_expired = self._timer_at > self._live_until
        self._silence_timer = self._timer_at = None
        now = self.hass.loop.time()
        if now < self._live_until:
            self._schedule_check(self._live_until)
            return
        if self._standby.deadline is not None and now < self._standby.deadline:
            # Every full report has a hard age limit, even with live heartbeats.
            self._schedule_check(self._standby.deadline)
            if already_expired:
                return
        else:
            self._standby.reset()
        # Leave subscriptions open for live events and eventual recovery.
        self._generation += 1
        self._on_change()

    @property
    def standby_responsive(self):
        """The paired intercom still reports online, independently of data age."""
        return (
            self.link_connected
            and self._standby.deadline is not None
            and self.hass.loop.time() < self._standby.deadline
            and (
                not self._embedded or bool(self._mqtt and self._mqtt.subscribed("open"))
            )
        )

    @property
    def embedded(self):
        return self._embedded

    @property
    def link_connected(self):
        """The broker link is up and the intercom reports online."""
        return (
            not self._closed
            and self._connection == "connected"
            and self._online is True
        )

    @property
    def can_receive_events(self):
        """A live inbound event does not require the outgoing command subscription."""
        # The embedded broker authenticates the intercom before publication.
        # An external broker can deliver a live ring for a previously matched
        # intercom while its online status is still being restored. An explicit
        # offline message always blocks events, even within that same session.
        return (
            not self._closed
            and self._connection == "connected"
            and self._online is not False
            and (self._embedded or self._seen or self._online is True)
        )

    @property
    def telemetry_fresh(self):
        """Check the deadline directly even if a timer is delayed."""
        return self._live_until is not None and self.hass.loop.time() < self._live_until

    @property
    def last_complete_update(self):
        """UTC timestamp of the most recent validated live state across reconnects."""
        return self._last_complete_update

    @property
    def staircase_light_status(self):
        """Explain the device and command-channel checks without sending a command."""
        if not self.link_connected or not self.telemetry_fresh:
            return "unknown"
        if self.state["display"].get("light") == "offline":
            return "offline"
        if self._embedded and (not self._mqtt or not self._mqtt.subscribed("light")):
            return "missing_subscription"
        return "available" if self.available("light") else "unknown"

    @property
    def diagnostics(self):
        """Keep connection, device availability and retained metadata distinct."""
        return {
            "broker_source": "embedded"
            if self._embedded
            else ("manual" if self._settings.get("mqtt_host") else "supervisor"),
            "broker_connected": not self._closed and self._connection == "connected",
            **(self._mqtt.diagnostics if self._embedded and self._mqtt else {}),
            "device_online": self._online,
            "state_received": "mode" in self.state,
            "device_metadata": bool(self.firmware or self._choices),
            "last_live_message": self._last_live,
            "link_connected": self.link_connected,
            "last_complete_update": self.last_complete_update,
            "telemetry_fresh": self.telemetry_fresh,
            "silence_timeout_seconds": self._standby.timeout(_SILENCE_SECONDS),
            "standby_responsive": self.standby_responsive,
            "heartbeat_interval_seconds": self._standby.interval,
            "max_snapshot_age_seconds": MAX_SNAPSHOT_AGE
            if self._standby.deadline is not None
            else _SILENCE_SECONDS,
            "telemetry_stale": self._live_until is not None
            and not self.telemetry_fresh,
        }

    def _drop_readings(self):
        """A lost connection must not re-enable a known unsupported light."""
        unsupported = self.state.get("display", {}).get("light") == "offline"
        self.state = {"display": {"light": "offline"}} if unsupported else {}

    @property
    def matched(self):
        return not self._closed and self._seen

    @property
    def status(self):
        if self._closed:
            return "disabled"
        if not self.serial:
            return "invalid_serial"
        if self._connection != "connected":
            return self._connection
        if self._online is None:
            return "awaiting_status"
        if not self._online:
            return "offline"
        if "mode" not in self.state:
            return "invalid_state" if self._invalid else "awaiting_state"
        if self._embedded and (not self._mqtt or not self._mqtt.subscribed("open")):
            return "awaiting_subscription"
        if self._live_until is None:
            return "awaiting_live"
        return "connected" if self.telemetry_fresh else "stale"

    @property
    def ready(self):
        return self.status == "connected"

    def options(self, key):
        """Support everyday settings on the wire, even without any metadata."""
        if key not in _SELECTS or not self.ready:
            return []
        values = self._choices.get(key, _CHOICES.get(key, ()))
        if self.state.get(key) not in values:
            return []
        return list(values)

    def available(self, key):
        if not self.ready or self.state["display"].get(key, "online") != "online":
            return False
        if self._embedded and key in _COMMANDS and not self._mqtt.subscribed(key):
            return False
        if key in _SELECTS:
            return key in self.state and bool(self.options(key))
        return (
            key in _COMMANDS or key in self.state or key in ("ring_event", "door_event")
        )

    async def async_send(self, key, value, *, deadline: float | None = None):
        """Submit once. Success means published, never proof the door opened."""
        if key not in _COMMANDS or not self.available(key) or not _text(value):
            raise ApiError("MQTT command unavailable")
        if key in _BUTTONS:
            valid = value == "PRESS"
        elif key == "phone":
            valid = re.fullmatch(r"\+[1-9][0-9]{6,14}", value)
        else:
            valid = value in self.options(key)
        if not valid:
            raise ApiError("Invalid MQTT option")
        generation = self._generation
        kwargs = {"deadline": deadline} if deadline is not None else {}
        try:
            async with asyncio.timeout(5):
                check_deadline(deadline)
                await self._mqtt.async_publish(
                    f"{self._prefix}{key}/set", value, **kwargs
                )
        except CommandExpired:
            raise
        except Exception:  # noqa: BLE001 - never expose broker payloads or replay uncertain writes
            raise Unconfirmed("MQTT publish unconfirmed") from None
        if generation != self._generation or not self.ready:
            raise Unconfirmed("MQTT connection changed during submission")

    def _status_changed(self, status):
        if self._closed:
            return
        self._connection = status
        if status != "connected":
            self._generation += 1
            self._cancel_liveness()
            self._drop_readings()
            self.firmware = self._online = None
            self._choices = {}
            self._invalid = False
        self._on_change()

    def _message(self, topic, payload, retain):
        if self._closed or self._connection != "connected":
            return
        if topic == self._metadata_topic:
            self.traffic.record()
            # Optional enrichment only. Missing discovery is a normal setup.
            self.firmware, self._choices = _metadata(payload, self.serial)
            self._on_change()
            return
        if not topic.startswith(self._prefix):
            return
        key = topic[len(self._prefix) :]
        if key in ("status", "state") or key in _EVENTS:
            # One per inbound publication delivered to this paired bridge.
            self.traffic.record()
        if key == "status":
            self._online = payload == "online"
            if not self._online:
                self._generation += 1
                if not retain and payload == "offline":
                    self._last_live = datetime.now(UTC).isoformat()
                self._cancel_liveness()
                self._drop_readings()
            elif not retain:
                self._mark_heartbeat()
            self._on_change()
        elif key == "state":
            # A delayed retained replay must never replace a live sample or
            # resurrect stale readings. It can still seed initial discovery.
            if retain and self._live_until is not None:
                return
            snapshot = _snapshot(payload)
            self._invalid = not snapshot
            if snapshot:
                self._seen = True
                if not retain:
                    self._mark_snapshot(snapshot)
                    self.live_sequence += 1
                self.state = snapshot
            else:
                self._generation += 1
                self._cancel_liveness()
                self._drop_readings()
            self._on_change()
        elif (
            key in _EVENTS
            and not retain
            and self.can_receive_events
            and _object(payload).get("event_type") == _EVENTS[key]
        ):
            self._last_live = datetime.now(UTC).isoformat()
            # Let HA discover the paired event entity even on a cold start.
            # The coordinator buffers a recent event until the listener joins.
            self._seen = True
            self._on_change()
            self._on_event(_EVENTS[key])

    async def async_start(self):
        if self._closed or self._mqtt is not None or not self.serial:
            return
        if self._embedded:
            from .embedded import EmbeddedBroker

            try:
                self._mqtt = EmbeddedBroker(
                    self.hass,
                    self._settings,
                    self.serial,
                    self._message,
                    self._status_changed,
                )
            except ValueError:
                self._status_changed("bind_failed")
                return
            await self._mqtt.async_start()
            return
        from .broker import NativeBroker

        topics = [self._prefix + suffix for suffix in ("status", "state", *_EVENTS)]
        topics.append(self._metadata_topic)
        self._mqtt = NativeBroker(
            self.hass, self._settings, topics, self._message, self._status_changed
        )
        await self._mqtt.async_start()

    def close(self):
        self._closed = True
        self._generation += 1
        self._clear()
        if self._mqtt:
            self._mqtt.close()
            self._mqtt = None
