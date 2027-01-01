"""Battery and read-only device status sensors."""

from datetime import UTC, datetime, timedelta
from typing import ClassVar

from homeassistant.components.sensor import (
    SensorDeviceClass,
    SensorEntity,
    SensorStateClass,
)
from homeassistant.const import PERCENTAGE, EntityCategory, UnitOfElectricPotential
from homeassistant.core import callback
from homeassistant.helpers.event import async_track_time_interval

from . import model
from .const import LOCAL_STATES, MQTT_STATES
from .entity import EmblyxEntity, discover_entities
from .intercom_ip import current_intercom_ip
from .traffic import counters

# Retain only descriptive values. Live status, IP addresses, backup selections
# and action targets must never be reconstructed from a previous session.
_CONFIGURATION = frozenset({"firmware", "intercom", "unlock_status", "chatbot"})


def _track_elapsed_minutes(entity):
    """Redraw elapsed times locally without asking the coordinator to refresh."""

    @callback
    def tick(_now):
        if entity._key == "uptime" and not entity.coordinator.mqtt_value("uptime"):
            return
        entity.async_write_ha_state()

    entity.async_on_remove(
        async_track_time_interval(entity.hass, tick, timedelta(minutes=1))
    )


async def async_setup_entry(hass, entry, async_add_entities):
    c = entry.runtime_data
    entities = [
        Battery(c, entry, "battery_level"),
        Battery(c, entry, "battery_voltage"),
        Route(c, entry, "preferred_route"),
        MQTTStatus(c, entry, "mqtt_status"),
    ]
    entities.extend(
        CommunicationTotal(c, entry, name, counter) for name, counter in counters(c)
    )
    if c.local:
        entities.append(LocalStatus(c, entry, "local_api_status"))
        entities.extend(
            LocalInfo(c, entry, k)
            for k in ("local_ip", "local_battery_level", "local_battery_voltage")
        )
    async_add_entities(entities)

    def statuses(node):
        if not c.local and c.mqtt_matched:
            yield LocalInfo(c, entry, "local_ip")
        for role in (
            "status",
            "intercom",
            "unlock_status",
            "dashboard",
            "firmware",
            "uptime",
            "chatbot",
            "restore_backup",
            "reset_options",
        ):
            if c.mqtt_matched or model.resolve(node, role):
                yield Status(c, entry, role)

    discover_entities(entry, async_add_entities, statuses)


class CommunicationTotal(EmblyxEntity, SensorEntity):
    """Count traffic without starting a separate poll or waiting for a retry."""

    _attr_entity_category = EntityCategory.DIAGNOSTIC
    _attr_state_class = SensorStateClass.TOTAL_INCREASING
    _attr_icon = "mdi:counter"

    def __init__(self, coordinator, entry, key, counter):
        super().__init__(coordinator, entry, key)
        self._counter = counter

    async def async_added_to_hass(self):
        await super().async_added_to_hass()
        self.async_on_remove(self._counter.listen(self.async_write_ha_state))

    @property
    def available(self):
        return True

    @property
    def native_value(self):
        return self._counter.total

    @property
    def extra_state_attributes(self):
        return {"counting_since": self._counter.since.isoformat()}


class Battery(EmblyxEntity, SensorEntity):
    _attr_state_class = SensorStateClass.MEASUREMENT

    def __init__(self, coordinator, entry, key):
        super().__init__(coordinator, entry, key)
        self._level = key == "battery_level"
        self._attr_device_class = (
            SensorDeviceClass.BATTERY if self._level else SensorDeviceClass.VOLTAGE
        )
        self._attr_native_unit_of_measurement = (
            PERCENTAGE if self._level else UnitOfElectricPotential.VOLT
        )
        self._attr_entity_category = EntityCategory.DIAGNOSTIC
        self._attr_suggested_display_precision = 0 if self._level else 2

    @property
    def native_value(self):
        data = self.coordinator.data
        return (data.level if self._level else data.voltage) if data else None

    @property
    def available(self):
        return self.native_value is not None and (
            super().available or self.coordinator.data.grace_active
        )

    @property
    def extra_state_attributes(self):
        data = self.coordinator.data
        return {"stale": data.level_stale if self._level else data.voltage_stale}


class LocalStatus(EmblyxEntity, SensorEntity):
    """Explain the binary indicator even while the intercom is unreachable."""

    _attr_entity_category = EntityCategory.DIAGNOSTIC
    _attr_icon = "mdi:lan-connect"
    _attr_device_class = SensorDeviceClass.ENUM
    _attr_options: ClassVar[list[str]] = list(LOCAL_STATES)

    @property
    def available(self):
        return self.native_value is not None

    @property
    def native_value(self):
        return self.coordinator.data.local_state

    @property
    def extra_state_attributes(self):
        data = self.coordinator.data
        interval = self.coordinator.http_interval
        polling = self.coordinator.polling
        if polling["http_fallback_interval_seconds"] is None:
            mode = "disabled"
        elif polling["http_fallback_active"]:
            mode = "fallback"
        else:
            mode = "scheduled" if interval else "on_demand"
        attrs = {
            "http_polling": mode,
            "http_fallback_interval_seconds": polling["http_fallback_interval_seconds"],
            "http_interval_seconds": interval,
            "last_success": data.local_last_success,
            "consecutive_failures": data.local_failures,
            "stale": data.local_stale,
        }
        return {key: value for key, value in attrs.items() if value is not None}


class MQTTStatus(EmblyxEntity, SensorEntity):
    """Distinguish a missing broker, a retained snapshot and live traffic."""

    _attr_entity_category = EntityCategory.DIAGNOSTIC
    _attr_icon = "mdi:access-point"
    _attr_device_class = SensorDeviceClass.ENUM
    _attr_options: ClassVar[list[str]] = list(MQTT_STATES)

    @property
    def available(self):
        return True

    @property
    def native_value(self):
        return self.coordinator.mqtt_status

    @property
    def extra_state_attributes(self):
        mqtt = self.coordinator.mqtt
        return (
            {key: value for key, value in mqtt.diagnostics.items() if value is not None}
            if mqtt
            else {}
        )


class Route(EmblyxEntity, SensorEntity):
    """Expose the current first choice separately from individual link health."""

    _attr_entity_category = EntityCategory.DIAGNOSTIC
    _attr_icon = "mdi:routes"
    _attr_device_class = SensorDeviceClass.ENUM
    _attr_options: ClassVar[list[str]] = ["mqtt", "lan", "cloud", "unavailable_route"]
    _unrecorded_attributes = frozenset({"last_update_minutes_ago"})

    async def async_added_to_hass(self):
        await super().async_added_to_hass()
        _track_elapsed_minutes(self)

    @property
    def available(self):
        return True

    @property
    def native_value(self):
        return self.coordinator.preferred_route

    @property
    def extra_state_attributes(self):
        c = self.coordinator
        previous = c.last_commands.get("unlock", {})
        attrs = {
            **c.polling,
            **c.connection_diagnostics,
            "mqtt_status": c.mqtt_status,
            "local_api_ready": c.local_ready,
            "cloud_configured": bool(c.cloud),
            "last_unlock_route": previous.get("transport"),
            "last_unlock_result": previous.get("result"),
        }
        return {key: value for key, value in attrs.items() if value is not None}


def _live_status(coordinator, role):
    """Read only verified MQTT telemetry or a current online cloud node."""
    mqtt_val = coordinator.mqtt_value(role)
    if isinstance(mqtt_val, str) and mqtt_val.strip():
        return "mqtt", mqtt_val[:255]
    node = coordinator.live_node
    if node:
        val = model.value(node, model.resolve(node, role))
        if isinstance(val, str) and val.strip():
            return "cloud", val[:255]
        if type(val) in (float, int, bool):
            return "cloud", val
    return None


class Status(EmblyxEntity, SensorEntity):
    _attr_entity_category = EntityCategory.DIAGNOSTIC
    _last_reading: tuple[str, str] | None = None

    async def async_added_to_hass(self):
        await super().async_added_to_hass()
        self._remember_configuration()
        if self._key == "uptime" and self.coordinator.mqtt:
            _track_elapsed_minutes(self)

    @callback
    def _handle_coordinator_update(self):
        self._remember_configuration()
        super()._handle_coordinator_update()

    def _remember_configuration(self):
        """Only this read-only entity can see the cache, until entry unload."""
        if self._key in _CONFIGURATION and (
            reading := _live_status(self.coordinator, self._key)
        ):
            source, value = reading
            if isinstance(value, str):
                self._last_reading = source, value

    @property
    def extra_state_attributes(self):
        if self._key == "uptime" and (boot := self.coordinator.mqtt_value("uptime")):
            return {"boot_time": boot}
        if self._last_reading is not None:
            live = _live_status(self.coordinator, self._key)
            return {
                "source": (live or self._last_reading)[0],
                "last_known": live is None,
                "stale": live is None,
            }
        return {}

    @property
    def native_value(self):
        reading = _live_status(self.coordinator, self._key)
        if reading is None and self._key in _CONFIGURATION:
            reading = self._last_reading
        if reading is None:
            return None
        source, value = reading
        if self._key == "uptime" and source == "mqtt":
            # Emblyx publishes its boot timestamp. Preserve the existing
            # Native entity's duration format between telemetry reports.
            boot = datetime.fromisoformat(value)
            minutes = max(0, int((datetime.now(UTC) - boot).total_seconds() // 60))
            days, remainder = divmod(minutes, 1440)
            hours, minutes = divmod(remainder, 60)
            return " ".join(
                f"{v} {unit}" + ("s" if v != 1 else "")
                for v, unit in ((days, "day"), (hours, "hour"), (minutes, "minute"))
                if v or unit == "minute"
            )
        return value

    @property
    def available(self):
        return self._last_reading is not None or (
            super().available and self.native_value is not None
        )


class LocalInfo(EmblyxEntity, SensorEntity):
    _attr_entity_category = EntityCategory.DIAGNOSTIC

    def __init__(self, coordinator, entry, key):
        super().__init__(coordinator, entry, key)
        if key == "local_battery_level":
            self._attr_device_class = SensorDeviceClass.BATTERY
            self._attr_native_unit_of_measurement = PERCENTAGE
        elif key == "local_battery_voltage":
            self._attr_device_class = SensorDeviceClass.VOLTAGE
            self._attr_native_unit_of_measurement = UnitOfElectricPotential.VOLT

    @property
    def native_value(self):
        if self._key == "local_ip":
            return current_intercom_ip(self.coordinator)[0]
        data = self.coordinator.data
        if not data:
            return None
        return getattr(
            data,
            {
                "local_battery_level": "local_level",
                "local_battery_voltage": "local_voltage",
            }[self._key],
        )

    @property
    def available(self):
        # These diagnostic readings may outlive LAN availability. A cached
        # value is explicitly flagged, and IP addresses are never cached.
        return self.native_value is not None

    @property
    def extra_state_attributes(self):
        if self._key == "local_ip":
            return {"source": current_intercom_ip(self.coordinator)[1]}
        data = self.coordinator.data
        attrs = {"stale": data.local_stale}
        if data.local_stale:
            attrs["last_success"] = data.local_last_success
        return attrs
