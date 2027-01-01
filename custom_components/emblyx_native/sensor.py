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


class Status(EmblyxEntity, SensorEntity):
    async def async_added_to_hass(self):
        await super().async_added_to_hass()
        if self._key == "uptime" and self.coordinator.mqtt:
            _track_elapsed_minutes(self)

    @property
    def extra_state_attributes(self):
        if self._key == "uptime" and (boot := self.coordinator.mqtt_value("uptime")):
            return {"boot_time": boot}
        return {}

    _attr_entity_category = EntityCategory.DIAGNOSTIC

    @property
    def native_value(self):
        mqtt_val = self.coordinator.mqtt_value(self._key)
        if self._key == "uptime" and mqtt_val:
            # Emblyx publishes its boot timestamp. Preserve the existing
            # Native entity's duration format between telemetry reports.
            boot = datetime.fromisoformat(mqtt_val)
            minutes = max(0, int((datetime.now(UTC) - boot).total_seconds() // 60))
            days, remainder = divmod(minutes, 1440)
            hours, minutes = divmod(remainder, 60)
            return " ".join(
                f"{v} {unit}" + ("s" if v != 1 else "")
                for v, unit in ((days, "day"), (hours, "hour"), (minutes, "minute"))
                if v or unit == "minute"
            )
        if isinstance(mqtt_val, str):
            return mqtt_val[:255]
        node = self.coordinator.live_node
        if not node:
            return None
        val = model.value(node, model.resolve(node, self._key))
        return (
            val[:255]
            if isinstance(val, str)
            else val
            if type(val) in (float, int, bool)
            else None
        )

    @property
    def available(self):
        return super().available and self.native_value is not None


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
