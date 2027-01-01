"""Coordinate MQTT push, RainMaker and LAN refreshes for one intercom."""

from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from time import monotonic

from homeassistant.exceptions import ConfigEntryAuthFailed, HomeAssistantError
from homeassistant.helpers.update_coordinator import DataUpdateCoordinator, UpdateFailed

from . import model
from .api import (
    ApiError,
    AuthError,
    CommandExpired,
    HttpError,
    TransientReadError,
    Unconfirmed,
    Unreachable,
)
from .connection import describe
from .const import (
    CONF_NODE,
    CONF_PAUSE_CLOUD,
    CONF_PROFILE,
    DEFAULT_PROFILE,
    DOMAIN,
    LOCAL_GRACE_SECONDS,
    LOCAL_RETRY_DELAY,
    MAX_ACTION_AGE,
    MQTT_KEYS,
    MQTT_SETTINGS,
    PROFILE_INTERVALS,
)
from .standby import is_standby


class _CloudOffline(ApiError):
    """No write was submitted. An authorized LAN route can still be used."""


_LOGGER = logging.getLogger(__name__)
# Never send an old button activation after a slow discovery, login or reconnect.
_MAX_ACTION_AGE = MAX_ACTION_AGE
_UNLOCK_DEBOUNCE = 2.0
_ACTIONS = {"unlock": "unlockdoor", "light": "staircaselight", "restart": "restart"}
_SETTINGS = {"operation": "operationmode", "alert": "alertlevel"}
_READBACK_DELAYS = (1.0, 4.0)
# Let a slow startup or a short wireless reconnect finish without waking the LAN.
_FALLBACK_STARTUP = 20
_FALLBACK_DELAY = 5
_FALLBACK_INTERVALS = {"eco": 300, "balanced": 120, "performance": 60}
_CLOUD_TIMEOUT = 15
_HANDOFF_SECONDS = 3
_IP_REFRESH = 3600
_CLOUD_RETRY_CAP = 300
_HTTP_RETRY_CAP = 1800


def _retry_delay(base, failures, cap):
    """Retry once at the usual rate before doubling each additional wait."""
    return min(cap, base * (2 ** max(0, min(failures - 1, 8))))


@dataclass(frozen=True)
class LocalReading:
    """Keep actual probe results separate from history and UI grace."""

    ok: bool | None = None
    level: float | None = None
    voltage: float | None = None
    ip: str | None = None
    error: str | None = None
    failure_kind: str | None = None
    failures: int = 0
    last_success: str | None = None
    cached_level: float | None = None
    cached_voltage: float | None = None


@dataclass(frozen=True)
class Snapshot:
    node: dict | None = None
    local_ok: bool | None = None
    level: float | None = None
    voltage: float | None = None
    local_level: float | None = None
    local_voltage: float | None = None
    local_ip: str | None = None
    local_error: str | None = None
    local_connected: bool | None = None
    local_state: str | None = None
    local_stale: bool = False
    local_failures: int = 0
    local_last_success: str | None = None
    local_power_saving: bool = False
    level_stale: bool = False
    voltage_stale: bool = False

    @property
    def cloud_ok(self):
        return self.node is not None

    @property
    def grace_active(self):
        return self.local_connected is True and self.local_ok is False


class EmblyxCoordinator:
    """Expose a consistent snapshot, without sharing one poll timer or success flag."""

    def __init__(self, hass, entry, cloud, local):
        self.hass = hass
        self.config_entry = entry
        self.cloud = cloud
        self.local = local
        self.node_id = entry.data.get(CONF_NODE, "")
        self.data = Snapshot()
        self.cloud_auth_failed = False
        self._closed = False
        self.mqtt = None
        self._mqtt_listeners = {}
        self._event_listeners = {"ring": set(), "open": set()}
        self._last_event = {}
        self._startup_events = {}
        self._previous_signals = {"ring": None, "open": None}
        self._mqtt_readbacks = {}
        options = getattr(entry, "options", {})
        self.profile = options.get(CONF_PROFILE, DEFAULT_PROFILE)
        if self.profile not in PROFILE_INTERVALS:
            self.profile = DEFAULT_PROFILE
        self._started = False
        self._cloud_idle, interval, self.lan_interval = PROFILE_INTERVALS[self.profile]
        self._mqtt_was_ready = False
        self.last_fallback_reason = "none"
        self.last_command_role = None
        self.last_command_at = None
        self.last_complete_cloud = None
        self._cloud_problem = None
        self._cloud_failures = 0
        self._http_failures = 0
        self._backup_ip = None
        self._ip_checked = -float("inf")
        self.local_ip_cached = False
        self._probe_result = None
        self._force_ip_read = False
        self._startup_until = 0.0
        self._http_fallback = False
        self._fallback_timer: asyncio.TimerHandle | None = None
        self._fallback_task: asyncio.Task | None = None
        self._last_lan_check = -float("inf")
        self._cloud_expiry: asyncio.TimerHandle | None = None
        self._cloud_interval = interval
        self._quiet_backup = False
        self._handoff_timer: asyncio.TimerHandle | None = None
        self._battery_handoff: asyncio.TimerHandle | None = None
        self._pause_cloud = options.get(CONF_PAUSE_CLOUD) is True
        self._cloud_paused = False
        self._cloud_attempted = False
        self._cloud_reading = False
        self._cloud_resume_task = None
        self._cloud_seen = -float("inf")
        self.cloud_last_success_at = None
        self._fresh_for = max(30, interval + 15)
        self._last_unlock = -float("inf")
        self._command_lock = asyncio.Lock()
        self.last_commands: dict[str, dict[str, str]] = {}
        self._pending_settings = {}
        self._readback_task = None
        self._probe_finished = asyncio.Event()
        self._probe_finished.set()
        self._manual_expiry: asyncio.TimerHandle | None = None
        self._grace_until: float | None = None
        self._grace_timer: asyncio.TimerHandle | None = None
        self._cloud_poll = (
            self._poller(
                "cloud", interval if self._polling_allowed else None, self._read_cloud
            )
            if cloud
            else None
        )
        self._lan_poll = (
            self._poller("LAN", self.http_interval, self._read_local) if local else None
        )
        entry.async_on_unload(self._close)

    async def async_attach_mqtt(self, serial):
        """Start our own connection. No HA MQTT component is required."""
        from .mqtt_bridge import MQTTBridge

        self.mqtt = MQTTBridge(
            self.hass,
            serial,
            self._mqtt_changed,
            self._mqtt_event,
            self.config_entry.options,
        )
        try:
            await self.mqtt.async_start()
        except (
            HomeAssistantError,
            AttributeError,
            ImportError,
            KeyError,
            RuntimeError,
            OSError,
        ) as exc:
            self.mqtt.close()
            self.mqtt = None
            _LOGGER.warning(
                "MQTT attachment failed (%s), using existing routes", type(exc).__name__
            )

    @property
    def mqtt_ready(self):
        return bool(not self._closed and self.mqtt and self.mqtt.ready)

    @property
    def mqtt_link_connected(self):
        return bool(
            self.mqtt
            and not self._closed
            and getattr(self.mqtt, "link_connected", self.mqtt_ready)
        )

    @property
    def mqtt_state_fresh(self):
        return bool(
            self.mqtt_link_connected
            and getattr(self.mqtt, "telemetry_fresh", self.mqtt_ready)
        )

    @property
    def mqtt_event_ready(self):
        return bool(
            self.mqtt
            and not self._closed
            and getattr(self.mqtt, "can_receive_events", self.mqtt_ready)
        )

    @property
    def live_node(self):
        """Keep parameter definitions for discovery, but never trust stale cloud values."""
        node = self.node
        return node if not self.cloud_paused and self._cloud_is_current(node) else None

    @property
    def connection_diagnostics(self):
        return describe(self)

    @property
    def _polling_allowed(self):
        return not getattr(self.config_entry, "pref_disable_polling", False)

    @property
    def cloud_polling_status(self):
        if not self.cloud or not self._polling_allowed:
            return "disabled"
        if self.cloud_auth_failed:
            return "authentication_failed"
        return "paused" if self.cloud_paused else "scheduled"

    @property
    def mqtt_matched(self):
        return bool(not self._closed and self.mqtt and self.mqtt.matched)

    @property
    def mqtt_status(self):
        return self.mqtt.status if self.mqtt and not self._closed else "disabled"

    @property
    def preferred_route(self):
        """Best route currently available to the unlock button."""
        if self.mqtt_ready:
            return "mqtt" if self.mqtt.available("open") else "unavailable_route"
        if self.cloud_param("unlock"):
            return "cloud"
        return "lan" if self.local_ready else "unavailable_route"

    def mqtt_value(self, role):
        if not self.mqtt_state_fresh:
            return None
        if role == "firmware":
            return self.mqtt.firmware
        return self.mqtt.state.get(MQTT_KEYS.get(role, role))

    def action_available(self, role):
        if self.mqtt_ready:
            return self.mqtt.available(MQTT_KEYS.get(role, role))
        if (
            role == "light"
            and self.mqtt_matched
            and self.mqtt.state.get("display", {}).get("light") == "offline"
        ):
            return False
        return self.local_ready or self.cloud_param(role) is not None

    @property
    def cloud_paused(self):
        return self._cloud_paused

    @property
    def polling(self):
        return {
            "poll_profile": self.profile,
            CONF_PAUSE_CLOUD: self._pause_cloud,
            "cloud_polling_paused": self._cloud_paused,
            "cloud_interval_seconds": (
                self._cloud_interval
                if self.cloud_polling_status == "scheduled"
                else None
            ),
            "http_interval_seconds": self.http_interval,
            "http_fallback_active": self._http_fallback,
            "http_fallback_interval_seconds": (
                _FALLBACK_INTERVALS[self.profile] if self._auto_http_allowed else None
            ),
        }

    @property
    def _auto_http_allowed(self):
        return bool(
            self.local
            and getattr(self.local, "reads_allowed", True)
            and self._polling_allowed
        )

    @property
    def http_interval(self):
        """Actual automatic read interval without changing command permissions."""
        if not self._auto_http_allowed:
            return None
        return (
            _retry_delay(
                _FALLBACK_INTERVALS[self.profile], self._http_failures, _HTTP_RETRY_CAP
            )
            if self._http_fallback
            else self.lan_interval
        )

    def _cancel_cloud_expiry(self):
        if self._cloud_expiry is not None:
            self._cloud_expiry.cancel()
            self._cloud_expiry = None

    def _expire_cloud(self):
        self._cloud_expiry = None
        if not self._closed and not self.mqtt_ready:
            # Recompute availability even if the poller has stalled entirely.
            self._cloud_poll.async_update_listeners()

    def _stop_fallback(self):
        if self._fallback_timer is not None:
            self._fallback_timer.cancel()
            self._fallback_timer = None
        if task := self._fallback_task:
            self._fallback_task = None
            if task is not asyncio.current_task():
                task.cancel()
        was_active = self._http_fallback
        self._http_fallback = False
        self._http_failures = 0
        if (
            was_active
            and not self._closed
            and self.lan_interval
            and self._auto_http_allowed
        ):
            # Hand scheduling back to HA. The backup timer owns all reads during an outage.
            poll = self._lan_poll
            poll.update_interval = timedelta(seconds=self.lan_interval)
            if poll.last_update_success:
                poll.async_set_updated_data(poll.data)
        if was_active and not self._closed and not self.lan_interval:
            # Eco becomes on demand again. Keep the last reading as history,
            # never as a permanent connection or an active failure.
            self._cancel_grace()
            reading = self._lan_poll.data or LocalReading()
            self._lan_poll.async_set_updated_data(
                LocalReading(
                    last_success=reading.last_success,
                    cached_level=reading.cached_level,
                    cached_voltage=reading.cached_voltage,
                )
            )

    def _update_fallback(self, cloud_current):
        if not self._started or self._closed:
            return
        self._cancel_cloud_expiry()
        if self.mqtt_ready or cloud_current:
            self._startup_until = 0.0
        if (
            cloud_current
            and self.mqtt
            and not self.mqtt_ready
            and self.last_fallback_reason == "none"
        ):
            self.last_fallback_reason = "mqtt_waiting"
        if self.mqtt_ready:
            self._stop_fallback()
            return
        if cloud_current:
            self._stop_fallback()
            # Returning Eco to on-demand can itself notify the listeners.
            self._cancel_cloud_expiry()
            self._cloud_expiry = self.hass.loop.call_later(
                max(0.01, self._cloud_seen + self._fresh_for - monotonic() + 0.01),
                self._expire_cloud,
            )
            return
        if not self._auto_http_allowed:
            self._stop_fallback()
            return
        if self._fallback_timer is not None or self._fallback_task is not None:
            return
        now = monotonic()
        delay = max(_FALLBACK_DELAY, self._startup_until - now)
        if self._http_fallback:
            delay = max(0, self._last_lan_check + self.http_interval - now)
        self._fallback_timer = self.hass.loop.call_later(delay, self._fallback_due)

    def _fallback_due(self):
        self._fallback_timer = None
        if self._closed:
            return
        if (
            self.mqtt_ready
            or self._cloud_is_current(self.node)
            or not self._auto_http_allowed
        ):
            self._update_fallback(self._cloud_is_current(self.node))
            return
        if (
            (self._cloud_reading and not self._http_fallback)
            or self._command_lock.locked()
            or not self._probe_finished.is_set()
        ):
            # Wait for the bounded RainMaker check, command or local read
            # already in progress before sending a backup request.
            self._fallback_timer = self.hass.loop.call_later(0.5, self._fallback_due)
            return
        if not self._http_fallback:
            self._http_fallback = True
            if self.cloud:
                self.last_fallback_reason = self._cloud_problem or "cloud_expired"
            elif self.mqtt and self.last_fallback_reason == "none":
                self.last_fallback_reason = self._mqtt_reason()
            self._cancel_manual_expiry()
            # Suspend the ordinary poller so it cannot bypass outage backoff.
            if self._lan_poll.update_interval is not None:
                self._lan_poll.update_interval = None
                if self._lan_poll.last_update_success:
                    self._lan_poll.async_set_updated_data(self._lan_poll.data)
                # The synchronous merge above can schedule a replacement timer.
                if self._fallback_timer is not None:
                    self._fallback_timer.cancel()
                    self._fallback_timer = None
        remaining = self._last_lan_check + self.http_interval - monotonic()
        if remaining > 0 and self._lan_poll.data and self._lan_poll.data.ok:
            # A normal profile read may already have covered this interval.
            self._fallback_timer = self.hass.loop.call_later(
                remaining, self._fallback_due
            )
            self._lan_poll.async_update_listeners()
            return
        self._fallback_task = self.config_entry.async_create_background_task(
            self.hass,
            self._fallback_read(),
            "Emblyx automatic HTTP checks",
            eager_start=False,
        )
        self._lan_poll.async_update_listeners()

    async def _fallback_read(self):
        """Read only. Recovery cancels this task without interrupting commands."""
        try:
            if (
                self._closed
                or self.mqtt_ready
                or self._cloud_is_current(self.node)
                or not self._auto_http_allowed
            ):
                return
            result = await self._read_local(backup=True)
            if self._http_fallback and not self._closed:
                # Also re-arm the longer normal HA timer from this reading.
                self._lan_poll.async_set_updated_data(result)
        finally:
            if self._fallback_task is asyncio.current_task():
                self._fallback_task = None
                self._update_fallback(self._cloud_is_current(self.node))

    def _mqtt_reason(self):
        if self.mqtt_status == "stale":
            return "mqtt_stale"
        if self.mqtt_status == "offline":
            return "mqtt_offline"
        if self.mqtt_status == "awaiting_subscription":
            return "mqtt_subscription"
        return "mqtt_disconnected"

    @property
    def handoff_pending(self):
        """Only defer display updates, never route commands using old data."""
        return self._handoff_timer is not None

    def _finish_handoff(self):
        if self._handoff_timer is not None:
            self._handoff_timer.cancel()
            self._handoff_timer = None

    def _handoff_expired(self):
        self._handoff_timer = None
        self._notify_entities()

    @property
    def battery_handoff_pending(self):
        return self._battery_handoff is not None

    def _finish_battery_handoff(self):
        if self._battery_handoff is not None:
            self._battery_handoff.cancel()
            self._battery_handoff = None

    def _battery_handoff_expired(self):
        self._battery_handoff = None
        self._notify_entities()

    def _bridge_battery_gap(self, previous, cloud_current):
        """Bridge a lost primary reading to the first automatic HTTP check."""
        if (
            self._closed
            or cloud_current
            or self.mqtt_state_fresh
            or self.data.local_ok is not None
            or not self._auto_http_allowed
        ):
            self._finish_battery_handoff()
        elif (
            self._started
            and not self._http_fallback
            # A manual local check expiring is not a switch between routes.
            and previous.local_ok is None
            and (self.cloud or self.mqtt)
            and not self.battery_handoff_pending
            and (previous.level is not None or previous.voltage is not None)
        ):
            self._battery_handoff = self.hass.loop.call_later(
                _FALLBACK_DELAY + _HANDOFF_SECONDS, self._battery_handoff_expired
            )

    def _adapt_cloud(self):
        """Schedule one immediate takeover, regardless of the previous profile."""
        ready = self.mqtt_ready
        # A standby link can outlast the maximum age of a full reading.
        # Lose the slower backup rate immediately if its heartbeats stop.
        lost = not ready and (
            self._mqtt_was_ready
            or (
                self._quiet_backup
                and not getattr(self.mqtt, "standby_responsive", False)
            )
        )
        self._mqtt_was_ready = ready
        if lost:
            self.last_fallback_reason = self._mqtt_reason()
        if not self._cloud_poll:
            return
        if lost:
            self._fresh_for = max(30, PROFILE_INTERVALS[self.profile][1] + 15)
        if ready:
            self._finish_handoff()
        elif (
            lost
            and self._started
            and self._polling_allowed
            and not self.cloud_auth_failed
            and not self._cloud_is_current(self.node)
            and not self.handoff_pending
        ):
            self._handoff_timer = self.hass.loop.call_later(
                _HANDOFF_SECONDS, self._handoff_expired
            )
        previous = self._cloud_interval
        if ready or lost:
            self._quiet_backup = False
            self._cloud_failures = 0
            self._cloud_interval = (
                self._cloud_idle
                if ready and not self._pause_cloud
                else PROFILE_INTERVALS[self.profile][1]
            )
        if self._pause_cloud:
            if lost and not self._cloud_paused and self._polling_allowed:
                self._cloud_poll.update_interval = timedelta(
                    seconds=self._cloud_interval
                )
                self._request_cloud_recovery()
            self._set_cloud_paused(ready and self._polling_allowed)
            return
        if not self._polling_allowed:
            return
        if previous == self._cloud_interval and not lost:
            return
        self._cloud_poll.update_interval = timedelta(seconds=self._cloud_interval)
        if lost:
            self._request_cloud_recovery()
        elif ready:
            self._fresh_for = max(30, self._cloud_interval + 15)
            if (
                self._started
                and self._cloud_poll.last_update_success
                and self._cloud_poll.data is not None
                and not self.cloud_auth_failed
            ):
                self._cloud_poll.async_set_updated_data(self._cloud_poll.data)

    def _set_cloud_paused(self, paused):
        """Stop the RainMaker timer only after a live, validated MQTT session."""
        if self._cloud_paused == paused:
            return
        self._cloud_paused = paused
        poll = self._cloud_poll
        if paused:
            poll.update_interval = None
            # Changing the interval alone leaves HA's old timer armed. Reset it
            # through the public API without reviving a failed cloud snapshot.
            if self._started and poll.last_update_success and poll.data is not None:
                poll.async_set_updated_data(poll.data)
            return

        poll.update_interval = timedelta(seconds=self._cloud_interval)
        self._request_cloud_recovery()

    def _request_cloud_recovery(self):
        if (
            self._started
            and self._cloud_attempted
            and not self._cloud_reading
            and not self.cloud_auth_failed
            and self._polling_allowed
            and (self._cloud_resume_task is None or self._cloud_resume_task.done())
        ):
            # The first schema read, or any in-flight read, will already arm
            # the restored interval when it finishes. Otherwise refresh now.
            self._cloud_resume_task = self.config_entry.async_create_background_task(
                self.hass,
                self._resume_cloud(),
                "Emblyx resume RainMaker after MQTT loss",
            )

    async def _resume_cloud(self):
        """Ignore a disconnect if MQTT recovered before this task could run."""
        if (
            not self._closed
            and not self.mqtt_ready
            and not self.cloud_auth_failed
            and not self._cloud_reading
        ):
            await self._cloud_poll.async_refresh()

    def _mqtt_changed(self):
        if self._closed:
            return
        self._adapt_cloud()
        self._merge()
        self._check_mqtt_readbacks()
        self._notify_entities()

    def _notify_entities(self):
        """Publish a change without touching HA timers or sending requests."""
        if self._closed:
            return
        for callback in list(self._mqtt_listeners):
            try:
                callback()
            except Exception:
                _LOGGER.exception("Emblyx state listener failed")

    def _cancel_mqtt_readback(self, role):
        if request := self._mqtt_readbacks.pop(role, None):
            request[2].cancel()

    def _expire_mqtt_readback(self, role):
        if self._mqtt_readbacks.pop(role, None) and not self._closed:
            self._record(role, "mqtt", "readback_unconfirmed")

    def _check_mqtt_readbacks(self):
        # A retained replay or a select registry change cannot confirm a write.
        for role, (expected, sequence, _) in tuple(self._mqtt_readbacks.items()):
            if not self.mqtt_ready:
                self._cancel_mqtt_readback(role)
                self._record(role, "mqtt", "readback_unconfirmed")
            elif (
                self.mqtt.live_sequence > sequence and self.mqtt_value(role) == expected
            ):
                self._cancel_mqtt_readback(role)
                self._record(role, "mqtt", "reported_match")

    def async_add_event_listener(self, kind, callback):
        listeners = self._event_listeners[kind]
        listeners.add(callback)
        if (pending := self._startup_events.pop(kind, None)) is not None:
            # First setup or late discovery may still be adding the event entity.
            # Deliver only a very recent live packet, only after it joins HA.
            def deliver():
                if (
                    callback in listeners
                    and not self._closed
                    and monotonic() - pending < 3
                    and self._last_event.get(kind, (-float("inf"), None))[0] < pending
                ):
                    self._last_event[kind] = (pending, "mqtt")
                    callback("mqtt")

            self.hass.loop.call_soon(deliver)
        return lambda: listeners.discard(callback)

    def _mqtt_event(self, kind):
        if self.mqtt_event_ready and kind in self._event_listeners:
            self._emit_event(kind, "mqtt")

    def _emit_event(self, kind, source):
        """Never create an event from retained state or from our own button press."""
        now = monotonic()
        last, origin = self._last_event.get(kind, (-float("inf"), None))
        # One delayed RainMaker poll may repeat a live MQTT event after failover.
        if origin == "mqtt" and source == "rainmaker_poll":
            window = min(60, self._cloud_interval + 2)
        elif origin == source:
            window = 0.75
        else:
            window = 2.0
        if now - last < window:
            return
        if not self._event_listeners[kind]:
            if source == "mqtt":
                self._startup_events[kind] = now
            return
        self._last_event[kind] = (now, source)
        for callback in tuple(self._event_listeners[kind]):
            callback(source)

    def _poller(self, name, interval, read):
        return DataUpdateCoordinator(
            self.hass,
            _LOGGER,
            config_entry=self.config_entry,
            name=f"{DOMAIN} {name}",
            update_interval=timedelta(seconds=interval) if interval else None,
            update_method=read,
            # The first fresh cloud sample after a long pause can be identical
            # to the expired snapshot. Restore availability in that case too.
            always_update=name == "cloud",
        )

    def _close(self):
        self._closed = True
        self._finish_handoff()
        self._finish_battery_handoff()
        self._stop_fallback()
        self._cancel_cloud_expiry()
        if self.mqtt:
            self.mqtt.close()
        self._mqtt_listeners.clear()
        self._startup_events.clear()
        for role in tuple(self._mqtt_readbacks):
            self._cancel_mqtt_readback(role)
        for listeners in self._event_listeners.values():
            listeners.clear()
        self._cancel_grace()
        self._cancel_manual_expiry()
        self._pending_settings.clear()

    def _cancel_manual_expiry(self):
        if self._manual_expiry:
            self._manual_expiry.cancel()
            self._manual_expiry = None

    def _expire_manual_probe(self):
        """Do not show a single manual probe as a permanent connection."""
        self._manual_expiry = None
        if self._closed or not self._lan_poll or self.lan_interval:
            return
        if (reading := self._lan_poll.data) and reading.ok:
            self._lan_poll.async_set_updated_data(
                LocalReading(
                    last_success=reading.last_success,
                    cached_level=reading.cached_level,
                    cached_voltage=reading.cached_voltage,
                )
            )

    def _cancel_grace(self):
        if self._grace_timer is not None:
            self._grace_timer.cancel()
            self._grace_timer = None
        self._grace_until = None

    def _expire_grace(self):
        """Publish loss even between polls, without starting another request."""
        self._grace_timer = None
        self._grace_until = None
        if not self._closed and self._lan_poll:
            self._lan_poll.async_update_listeners()

    def _cloud_is_current(self, node):
        return (
            node is not None
            and model.connectivity(node) is True
            and monotonic() - self._cloud_seen <= self._fresh_for
        )

    @staticmethod
    def _power_saving(node):
        """Only a recent, online RainMaker status can identify power saving."""
        status = model.value(node, model.resolve(node, "status"))
        return model.norm(status) in (
            "activeoptimizingbatterylife",
            "activeoptimisingbatterylife",
            "standbyoptimizingbatterylife",
            "standbyoptimisingbatterylife",
        )

    @property
    def _pollers(self):
        return tuple(p for p in (self._cloud_poll, self._lan_poll) if p is not None)

    async def async_config_entry_first_refresh(self):
        # Subscribe before entities so each listener observes the merged result.
        # Entry-owned coordinators and background tasks are stopped on unload.
        for poll in self._pollers:
            self.config_entry.async_on_unload(poll.async_add_listener(self._merge))
        self._startup_until = monotonic() + _FALLBACK_STARTUP
        self._started = True
        self._adapt_cloud()
        self._merge()
        if self._lan_poll and self.http_interval:
            if self._cloud_poll or self.mqtt:
                self.config_entry.async_create_background_task(
                    self.hass,
                    self._lan_poll.async_refresh(),
                    "Emblyx initial LAN probe",
                )
            else:
                await self._lan_poll.async_refresh()
        if self._cloud_poll:
            if self.mqtt:
                # A cloud outage must never hold up discovery or ring delivery.
                self.config_entry.async_create_background_task(
                    self.hass,
                    self._cloud_poll.async_refresh(),
                    "Emblyx initial cloud read",
                )
            elif self._lan_poll:
                await self._cloud_poll.async_refresh()
            else:
                await self._cloud_poll.async_config_entry_first_refresh()
        elif not self._lan_poll and not self.mqtt:
            raise UpdateFailed("No intercom connection configured")

    def async_add_listener(self, callback, context=None):
        """Listen to polling and MQTT without rescheduling either poll."""
        self._mqtt_listeners[callback] = None
        remove = [p.async_add_listener(callback, context) for p in self._pollers]

        def unsubscribe():
            self._mqtt_listeners.pop(callback, None)
            for unsub in remove:
                unsub()

        return unsubscribe

    async def async_refresh(self):
        """Refresh the primary transport. LAN has its own timer and test button."""
        if poll := self._cloud_poll or self._lan_poll:
            await poll.async_refresh()

    async def async_request_refresh(self):
        if poll := self._cloud_poll or self._lan_poll:
            await poll.async_request_refresh()

    def _merge(self):
        """Never reuse a failed poller's retained previous result."""
        node = None
        if (
            self._cloud_poll
            and self._cloud_poll.last_update_success
            and not self.cloud_auth_failed
        ):
            node = self._cloud_poll.data
            if (
                not self.mqtt_ready
                and self._started
                and monotonic() - self._cloud_seen > self._fresh_for
            ):
                node = None
        lan = LocalReading()
        if self._lan_poll:
            if not self._lan_poll.last_update_success:
                self._cancel_grace()
                lan = LocalReading(
                    False, error="LAN probe failed", failure_kind="error"
                )
            elif self._lan_poll.data is not None:
                lan = self._lan_poll.data

        current = self._cloud_is_current(node)
        power_saving = bool(self.local and current and self._power_saving(node))
        if self.local and self.mqtt_state_fresh and self.mqtt_value("status"):
            saving = model.norm(self.mqtt_value("status"))
            power_saving = saving.endswith(
                ("optimizingbatterylife", "optimisingbatterylife")
            )
        within_grace = (
            lan.failure_kind == "transient"
            and self._grace_until is not None
            and monotonic() < self._grace_until
        )
        connected = True if within_grace else lan.ok
        if lan.ok is None:
            if self._http_fallback:
                state = "checking"
            else:
                state = "on_demand" if self.local and not self.http_interval else None
        elif lan.ok:
            state = "connected"
        elif within_grace:
            state = "sleeping" if power_saving else "retrying"
        elif lan.failure_kind == "transient":
            state = "disconnected"
        else:
            state = lan.failure_kind or "error"

        cloud_level, cloud_voltage = (
            model.cloud_battery(node) if current else (None, None)
        )
        # A fresh cloud value takes precedence over a cached LAN value. Keep
        # cached readings only on LAN diagnostic sensors after grace.
        level = cloud_level if cloud_level is not None else lan.level
        voltage = cloud_voltage if cloud_voltage is not None else lan.voltage
        if self.mqtt_state_fresh:
            mqtt_level = model.mqtt_number(self.mqtt_value("battery"), 0, 100)
            mqtt_voltage = model.mqtt_number(self.mqtt_value("voltage"), 0, 10)
            if mqtt_level is not None:
                level = mqtt_level
            if mqtt_voltage is not None:
                voltage = mqtt_voltage
        level_stale = within_grace and level is None and lan.cached_level is not None
        voltage_stale = (
            within_grace and voltage is None and lan.cached_voltage is not None
        )
        previous = self.data
        self.data = Snapshot(
            node=node,
            local_ok=lan.ok,
            local_connected=connected,
            local_state=state,
            local_stale=lan.ok is not True and lan.last_success is not None,
            local_last_success=lan.last_success,
            local_failures=lan.failures,
            local_power_saving=power_saving,
            local_level=lan.level if lan.ok else lan.cached_level,
            local_voltage=lan.voltage if lan.ok else lan.cached_voltage,
            local_ip=lan.ip,
            local_error=lan.error,
            level=lan.cached_level if level_stale else level,
            voltage=lan.cached_voltage if voltage_stale else voltage,
            level_stale=level_stale,
            voltage_stale=voltage_stale,
        )
        self._bridge_battery_gap(previous, current)
        self._update_fallback(current)
        # Always track cloud baselines. Ignore the first sample, recovery
        # while high, and cloud echoes while MQTT owns live event delivery.
        for kind, role in (("ring", "ring"), ("open", "door")):
            value = model.boolean_status(node, role) if current else None
            before, self._previous_signals[kind] = self._previous_signals[kind], value
            if (
                not self._closed
                and not self.mqtt_ready
                and before is False
                and value is True
            ):
                self._emit_event(kind, "rainmaker_poll")
        if connected is False and (
            previous.local_connected is not False or previous.local_state != state
        ):
            _LOGGER.warning("Emblyx LAN probe: %s (%s)", lan.error, state)
        elif lan.ok and previous.local_connected is False:
            _LOGGER.info("Emblyx LAN probe recovered")
        elif lan.error and previous.local_error != lan.error:
            _LOGGER.debug("Emblyx LAN probe: %s (%s)", lan.error, state)

    @property
    def last_update_success(self):
        return bool(
            self.mqtt_state_fresh or self.node is not None or self.data.local_ok
        )

    @property
    def node(self):
        return (
            self.data.node if not self.cloud_auth_failed and not self._closed else None
        )

    @property
    def initial_node(self):
        """The current verified schema for entity metadata and diagnostics."""
        return self.node

    @property
    def local_writes_allowed(self):
        return bool(self.local and self.local.writes_allowed and not self._closed)

    @property
    def local_ready(self):
        return self.local_writes_allowed and (
            self.data.local_ok is True
            or (not self.lan_interval and self.data.local_ok is None)
        )

    def _after_cloud_read(self, problem, *, standby=False):
        """Use bounded backoff only on an unavailable device or failed service."""
        self._finish_handoff()
        self._cloud_problem = problem
        if problem and not self.mqtt_ready:
            self._cloud_failures += 1
        else:
            self._cloud_failures = 0
        self._quiet_backup = bool(
            not problem
            and standby
            and not self.mqtt_ready
            and self.mqtt_status == "stale"
            and getattr(self.mqtt, "standby_responsive", False)
        )
        base = (
            self._cloud_idle
            if self._quiet_backup or (self.mqtt_ready and not self._cloud_paused)
            else PROFILE_INTERVALS[self.profile][1]
        )
        self._cloud_interval = _retry_delay(
            base, self._cloud_failures, _CLOUD_RETRY_CAP
        )
        self._cloud_poll.update_interval = (
            timedelta(seconds=self._cloud_interval)
            if self.cloud_polling_status == "scheduled"
            else None
        )
        # HA suppresses consecutive failed updates. Publish the retry time
        # without asking the network for another reading.
        if problem and self._started and not self._cloud_poll.last_update_success:
            self._notify_entities()

    async def _read_cloud(self):
        if self.cloud_auth_failed:
            raise ConfigEntryAuthFailed("RainMaker session expired")
        if self._closed:
            raise UpdateFailed("Intercom unloading")
        if self._cloud_paused and self._cloud_attempted:
            # A timer might already be queued, especially after a failed poll.
            # Never refresh the timestamp or report recovery from cached data.
            if not self._cloud_poll.last_update_success:
                raise UpdateFailed("RainMaker polling paused")
            return self._cloud_poll.data
        self._cloud_attempted = True
        self._cloud_reading = True
        try:
            # Bound the entire read, including token refresh and pagination.
            # Individual HTTP timeouts alone can leave recovery blocked.
            async with asyncio.timeout(_CLOUD_TIMEOUT):
                node = await self.cloud.node(self.node_id)
        except TimeoutError as err:
            self._after_cloud_read("cloud_timeout")
            raise UpdateFailed("RainMaker read timed out") from err
        except AuthError as err:
            self.cloud_auth_failed = True
            self._after_cloud_read("cloud_auth")
            raise ConfigEntryAuthFailed("RainMaker session expired") from err
        except ApiError as err:
            self._after_cloud_read("cloud_error")
            raise UpdateFailed(str(err)) from err
        finally:
            self._cloud_reading = False
        if (
            not isinstance(node, dict)
            or model.node_id(node) != self.node_id
            or not model.is_emblyx(node)
        ):
            self._after_cloud_read("cloud_error")
            raise UpdateFailed("Selected node is no longer identifiable as Emblyx")
        # A concurrent command may have invalidated this session mid-read.
        if self.cloud_auth_failed:
            raise ConfigEntryAuthFailed("RainMaker session expired")
        self._cloud_seen = monotonic()
        self.cloud_last_success_at = datetime.now(UTC).isoformat(timespec="seconds")
        online = model.connectivity(node) is True
        self._after_cloud_read(
            None if online else "cloud_offline",
            standby=online
            and is_standby(model.value(node, model.resolve(node, "status")))
            and not any(model.boolean_status(node, key) for key in ("ring", "door")),
        )
        if online:
            self.last_complete_cloud = self.cloud_last_success_at
        self._fresh_for = max(30, self._cloud_interval + 15)
        return node

    async def _read_local(self, *, backup=False):
        """Count whole polls, never cloud merges or individual retry attempts."""
        # A manual read or the normal profile timer can coincide with a
        # fallback check. Join it instead of launching another request.
        if not self._probe_finished.is_set():
            result = await asyncio.shield(self._probe_result)
            return (
                result if result is not None else self._lan_poll.data or LocalReading()
            )
        self._probe_finished.clear()
        self._force_ip_read = not backup
        completion = self._probe_result = asyncio.get_running_loop().create_future()
        completed = None
        try:
            completed = await self._perform_local_read(backup)
            self._last_lan_check = monotonic()
            if self._http_fallback:
                self._http_failures = 0 if completed.ok else self._http_failures + 1
                if self._fallback_timer is not None:
                    self._fallback_timer.cancel()
                    self._fallback_timer = None
                    self._update_fallback(self._cloud_is_current(self.node))
            return completed
        finally:
            # Joiners can distinguish cancellation from a fresh measurement.
            completion.set_result(completed)
            self._probe_finished.set()

    async def _perform_local_read(self, backup):
        result = await self._local_reading(
            retry=not backup or not self._http_failures, backup=backup
        )
        previous = self._lan_poll.data or LocalReading()
        self._cancel_manual_expiry()
        if result.ok:
            self._cancel_grace()
            if (
                self._started
                and not self._closed
                and not self.lan_interval
                and not self._http_fallback
            ):
                self._manual_expiry = self.hass.loop.call_later(
                    LOCAL_GRACE_SECONDS, self._expire_manual_probe
                )
            return replace(
                result,
                last_success=datetime.now(UTC).isoformat(timespec="seconds"),
                cached_level=result.level,
                cached_voltage=result.voltage,
            )
        if result.failure_kind != "transient":
            self._cancel_grace()
        elif previous.ok and self._lan_poll.last_update_success and not self._closed:
            # Only a verified success can start a window. Later failures
            # cannot extend it or revive a connection after a hard error.
            self._grace_until = monotonic() + LOCAL_GRACE_SECONDS
            self._grace_timer = self.hass.loop.call_later(
                LOCAL_GRACE_SECONDS, self._expire_grace
            )
        return replace(
            result,
            failures=previous.failures + 1,
            last_success=previous.last_success,
            cached_level=previous.cached_level,
            cached_voltage=previous.cached_voltage,
        )

    async def _read_endpoint(self, endpoint, retry):
        """At most one delayed retry, exclusively for idempotent LAN reads."""
        if endpoint not in ("battery", "ipaddress"):
            raise ValueError("Expected a LAN diagnostic endpoint")
        try:
            return await self.local.call(endpoint)
        except (TransientReadError, Unreachable):
            if not retry or self._closed or self._command_lock.locked():
                raise
            # Delay outside the HTTP lock so an explicit command has priority.
            await asyncio.sleep(LOCAL_RETRY_DELAY)
            if self._closed or self._command_lock.locked():
                raise
            return await self.local.call(endpoint)

    async def _local_reading(self, *, retry=False, backup=False):
        try:
            level, voltage = model.battery(await self._read_endpoint("battery", retry))
        except ApiError as err:
            if isinstance(err, (TransientReadError, Unreachable)):
                kind = "transient"
            elif isinstance(err, AuthError) or (
                isinstance(err, HttpError) and err.status in (401, 403)
            ):
                kind = "authentication_failed"
            else:
                kind = "error"
            return LocalReading(False, error=str(err), failure_kind=kind)
        if level is None and voltage is None:
            return LocalReading(
                False, error="Unrecognized battery response", failure_kind="error"
            )
        # Only backup checks reuse a recently verified address. Never use a
        # reported IP as the destination for credentials or commands.
        if (
            backup
            and not self._force_ip_read
            and monotonic() - self._ip_checked < _IP_REFRESH
        ):
            self.local_ip_cached = self._backup_ip is not None
            return LocalReading(True, level, voltage, self._backup_ip)
        try:
            ip = model.ip_address(await self._read_endpoint("ipaddress", retry))
        except ApiError as err:
            self._ip_checked = monotonic()
            self._backup_ip = None
            self.local_ip_cached = False
            return LocalReading(True, level, voltage, error=str(err))
        self._ip_checked = monotonic()
        self._backup_ip = ip
        self.local_ip_cached = False
        return LocalReading(
            True, level, voltage, ip, None if ip else "Unrecognized IP address response"
        )

    async def async_probe_local(self):
        if not self._lan_poll or self._closed:
            raise HomeAssistantError("Local API is not configured")
        if self._probe_finished.is_set():
            previous = self._probe_result
            await self._lan_poll.async_refresh()
            completion = self._probe_result
            if completion is previous or not self._lan_poll.last_update_success:
                return False, None, None, None, "LAN probe failed"
        else:
            # Upgrade a still-running battery-only check to include IP as well.
            self._force_ip_read = True
            completion = self._probe_result
        # Cancellation and an old poller's cached result are different outcomes.
        d = await asyncio.shield(completion)
        if d is None or self._closed:
            return False, None, None, None, "LAN probe failed"
        return d.ok, d.level, d.voltage, d.ip, d.error

    def cloud_param(self, role):
        """Require one unambiguous, online and recent target for every cloud write."""
        node = self.node
        if (
            not self.cloud
            or not node
            or role == "restart"
            or model.connectivity(node) is not True
            or monotonic() - self._cloud_seen > self._fresh_for
        ):
            return None
        if role in _SETTINGS:
            return model.select_param(node, role)
        return model.command_param(node, role)

    async def _send_cloud(self, role, value, started):
        expected = self.cloud_param(role)
        if expected is None:
            raise ApiError("No current, connected cloud target for this action")
        # The refresh is read-only. Distinguish an unavailable route from
        # an unexpected identity, a denied option, or an uncertain write.
        await self._cloud_poll.async_refresh()
        if self._closed:
            raise ApiError("Intercom unloading")
        if self.mqtt_ready:
            raise ApiError("MQTT reconnected during cloud preflight")
        if self.node is None or model.connectivity(self.node) is not True:
            raise _CloudOffline("Cloud preflight unavailable")
        param = self.cloud_param(role)
        if param != expected or (role in _SETTINGS and value not in param.options):
            raise ApiError("Cloud target is offline, unavailable or changed")

        def check_target():
            if monotonic() >= started + _MAX_ACTION_AGE:
                raise CommandExpired("Command expired before submission")
            if self._closed or self.mqtt_ready or self.cloud_param(role) != param:
                raise ApiError("Cloud target changed before submission")

        check_target()
        try:
            await self.cloud.set_param(
                self.node_id, param.device, param.name, value, before_send=check_target
            )
        except AuthError:
            self.cloud_auth_failed = True
            self._cloud_poll.async_set_update_error(
                ConfigEntryAuthFailed("RainMaker session expired")
            )
            self.config_entry.async_start_reauth(self.hass)
            raise

    async def _dispatch(self, role, value, endpoint, local_value=None):
        """Refuse overlapping commands and never replay uncertain results."""
        if self._closed or self._command_lock.locked():
            raise HomeAssistantError("Intercom is busy or unloading. Command not sent")
        async with self._command_lock:
            started = monotonic()
            deadline = started + _MAX_ACTION_AGE
            if role == "unlock" and started - self._last_unlock < _UNLOCK_DEBOUNCE:
                raise HomeAssistantError("Duplicate unlock ignored")
            route = "cloud" if self.cloud else "lan"
            self._pending_settings.pop(role, None)
            self._cancel_mqtt_readback(role)
            try:
                if self.mqtt_ready:
                    route = "mqtt"
                    key = MQTT_KEYS.get(role, role)
                    if not self.mqtt.available(key):
                        raise ApiError("Control unavailable on this device")
                    payload = "PRESS" if role in _ACTIONS else value
                    if role in _SETTINGS:
                        options = [
                            v
                            for v in self.mqtt.options(key)
                            if model.norm(v) == model.norm(value)
                        ]
                        if len(options) != 1:
                            raise ApiError("Option unavailable on this device")
                        payload = options[0]
                    # Commit to one path before publish. Even a timeout can mean
                    # the door command reached the broker. Never retry a write.
                    sequence = self.mqtt.live_sequence
                    try:
                        await self.mqtt.async_send(key, payload, deadline=deadline)
                    except ApiError:
                        raise
                    except (HomeAssistantError, TimeoutError, OSError, RuntimeError):
                        raise Unconfirmed("MQTT publish outcome unknown") from None
                    self._record(role, route, "published")
                    if not self._closed and (
                        role in _SETTINGS or role in ("active", "chatbot")
                    ):
                        timer = self.hass.loop.call_later(
                            30, self._expire_mqtt_readback, role
                        )
                        self._mqtt_readbacks[role] = (payload, sequence, timer)
                        self._check_mqtt_readbacks()
                    return
                if role in MQTT_SETTINGS or role == "phone":
                    route = "mqtt"
                    raise ApiError("MQTT required for this control")
                if (
                    role == "light"
                    and self.mqtt_matched
                    and self.mqtt.state.get("display", {}).get("light") == "offline"
                ):
                    raise ApiError("Staircase light unavailable")
                if self.cloud_param(role) is not None:
                    try:
                        await self._send_cloud(role, value, started)
                    except _CloudOffline:
                        if not endpoint or not self.local_writes_allowed:
                            raise
                    else:
                        self._record(role, route, "accepted")
                        return
                if not endpoint or not self.local_writes_allowed:
                    raise ApiError("No current cloud target or authorized LAN route")
                route = "lan"
                if self._closed or monotonic() >= deadline:
                    raise CommandExpired("Command expired before submission")
                if local_value is None:
                    await self.local.call(endpoint, deadline=deadline)
                else:
                    await self.local.call(endpoint, local_value, deadline=deadline)
                self._record(role, route, "accepted")
            except ApiError as err:
                uncertain = isinstance(err, Unconfirmed)
                self._record(
                    role,
                    route,
                    "unconfirmed"
                    if uncertain
                    else "expired"
                    if isinstance(err, CommandExpired)
                    else "error",
                )
                name = {"lan": "LAN", "cloud": "RainMaker", "mqtt": "MQTT"}[route]
                hint = (
                    ". Check the door before trying again"
                    if uncertain and role == "unlock"
                    else ""
                )
                raise HomeAssistantError(f"{name} {role} — {err}{hint}") from None
            finally:
                if role == "unlock":
                    self._last_unlock = monotonic()

    async def async_command(self, role):
        await self._dispatch(role, True, _ACTIONS[role])

    def _record(self, role, route, result):
        """Store only fixed labels in diagnostics. Acknowledgement is not actuation."""
        self.last_commands[role] = {"transport": route, "result": result}
        # A late settings readback must not replace a more recent unlock.
        if result not in ("reported_match", "readback_unconfirmed"):
            self.last_command_role = role
            self.last_command_at = datetime.now(UTC).isoformat(timespec="seconds")
        self._notify_entities()
        _LOGGER.debug("Emblyx %s via %s — %s", role, route, result)

    async def async_mqtt_setting(self, key, value):
        if key not in (*MQTT_SETTINGS, "phone"):
            raise HomeAssistantError("Unknown MQTT setting")
        await self._dispatch(key, value, None)

    async def async_select(self, role, option):
        local_value = model.local_setting_value(role, option)
        endpoint = _SETTINGS[role] if local_value is not None else None
        await self._dispatch(role, option, endpoint, local_value)
        if self.last_commands.get(role, {}).get("transport") == "mqtt":
            return
        # The cloud offers readback after LAN and cloud writes. Wait for its
        # new value before polling. These reads never replay a write.
        if self._closed or not self._cloud_poll or self.cloud_auth_failed:
            return
        param = self.cloud_param(role)
        if param is None:
            return
        self._pending_settings[role] = (param, option, 0)
        if self._readback_task is None or self._readback_task.done():
            self._readback_task = self.config_entry.async_create_background_task(
                self.hass, self._read_settings(), "Emblyx setting readback"
            )

    async def _read_settings(self):
        """Share fresh reads across both selects. A newer write supersedes an old one."""
        while self._pending_settings and not self._closed:
            attempt = min(item[2] for item in self._pending_settings.values())
            await asyncio.sleep(_READBACK_DELAYS[attempt])
            if self._closed or self.cloud_auth_failed or not self._pending_settings:
                self._pending_settings.clear()
                return
            batch = self._pending_settings.copy()
            await self._cloud_poll.async_refresh()
            for role, item in batch.items():
                if self._pending_settings.get(role) is not item:
                    continue
                param, option, attempt = item
                route = self.last_commands[role]["transport"]
                fresh = self.cloud_param(role)
                if fresh == param and model.value(self.node, fresh) == option:
                    self._record(role, route, "reported_match")
                elif fresh == param and attempt + 1 < len(_READBACK_DELAYS):
                    self._pending_settings[role] = (param, option, attempt + 1)
                    continue
                else:
                    self._record(role, route, "readback_unconfirmed")
                self._pending_settings.pop(role)
