"""Intercom signals and independent connectivity indicators."""

from homeassistant.components.binary_sensor import (
    BinarySensorDeviceClass,
    BinarySensorEntity,
)
from homeassistant.const import EntityCategory

from . import model
from .entity import EmblyxEntity, discover_entities


async def async_setup_entry(hass, entry, async_add_entities):
    c = entry.runtime_data
    entities = [Connectivity(c, entry, "connectivity")] if c.cloud else []
    if c.local:
        entities.append(LocalConnectivity(c, entry, "local_connectivity"))
    if c.mqtt:
        entities.append(MQTTConnectivity(c, entry, "mqtt_connectivity"))
        if c.mqtt.embedded:
            entities.append(BrokerRunning(c, entry, "embedded_broker"))
    async_add_entities(entities)

    def signals(node):
        if c.mqtt_matched:
            yield Charging(c, entry, "battery_charging")
        if c.mqtt_matched or model.resolve(node, "ring"):
            yield Ring(c, entry, "ring_status")
        if c.mqtt_matched or model.resolve(node, "door"):
            yield DoorSignal(c, entry, "door_signal")

    discover_entities(entry, async_add_entities, signals)


class BrokerRunning(EmblyxEntity, BinarySensorEntity):
    """Distinguish a working listener from the intercom's connection state."""

    _attr_device_class = BinarySensorDeviceClass.RUNNING
    _attr_entity_category = EntityCategory.DIAGNOSTIC
    _attr_icon = "mdi:server-network"

    @property
    def available(self):
        return True

    @property
    def is_on(self):
        return self.coordinator.mqtt.diagnostics.get("listener_running", False)

    @property
    def extra_state_attributes(self):
        diag = self.coordinator.mqtt.diagnostics
        return {
            key: diag.get(key)
            for key in (
                "listener_port",
                "device_authenticated",
                "device_ip_filter",
                "unlock_subscribed",
            )
        }


class Connectivity(EmblyxEntity, BinarySensorEntity):
    _attr_device_class = BinarySensorDeviceClass.CONNECTIVITY
    _attr_entity_category = EntityCategory.DIAGNOSTIC

    @property
    def extra_state_attributes(self):
        status = self.coordinator.cloud_polling_status
        attrs = {
            "polling_status": status,
            "last_success": self.coordinator.cloud_last_success_at,
            "last_known": status in ("disabled", "paused"),
        }
        return {key: value for key, value in attrs.items() if value is not None}

    @property
    def is_on(self):
        # A paused cloud check intentionally retains its last reading. Never
        # present an expired positive response as a live connection.
        if not self.node:
            return None
        value = model.connectivity(self.node)
        if (
            value is True
            and not self.coordinator.live_node
            and (self.coordinator.cloud_polling_status not in ("paused", "disabled"))
        ):
            return None
        return value

    @property
    def available(self):
        return super().available and self.is_on is not None


class Ring(EmblyxEntity, BinarySensorEntity):
    @property
    def is_on(self):
        if self.coordinator.mqtt_state_fresh:
            return self.coordinator.mqtt_value(self._key) == "ON"
        node = self.coordinator.live_node
        return model.ring(node) if node else None

    @property
    def available(self):
        return super().available and self.is_on is not None


class LocalConnectivity(EmblyxEntity, BinarySensorEntity):
    @property
    def available(self):
        # An idle Eco connection has no recent probe. Report unknown until tested.
        return (
            self.is_on is not None or self.coordinator.data.local_state == "on_demand"
        )

    _attr_device_class = BinarySensorDeviceClass.CONNECTIVITY
    _attr_entity_category = EntityCategory.DIAGNOSTIC

    @property
    def is_on(self):
        return self.coordinator.data.local_connected if self.coordinator.data else None

    @property
    def extra_state_attributes(self):
        data = self.coordinator.data
        attrs = {"local_writes_allowed": self.coordinator.local_writes_allowed}
        if not data:
            return attrs
        attrs.update(
            local_state=data.local_state,
            last_probe_success=data.local_ok,
            last_success=data.local_last_success,
            consecutive_failures=data.local_failures,
            grace_active=data.grace_active,
            power_saving=data.local_power_saving,
            stale=data.local_stale,
        )
        if data.local_error:
            attrs["last_probe_error"] = data.local_error
        return {key: value for key, value in attrs.items() if value is not None}


class DoorSignal(EmblyxEntity, BinarySensorEntity):
    """Raw vendor automation signal, not verified physical door position."""

    _attr_icon = "mdi:door"

    @property
    def is_on(self):
        if self.coordinator.mqtt_state_fresh:
            return self.coordinator.mqtt_value(self._key) == "ON"
        node = self.coordinator.live_node
        return model.boolean_status(node, "door") if node else None

    @property
    def available(self):
        return super().available and self.is_on is not None


class MQTTConnectivity(EmblyxEntity, BinarySensorEntity):
    _attr_device_class = BinarySensorDeviceClass.CONNECTIVITY
    _attr_entity_category = EntityCategory.DIAGNOSTIC
    _attr_icon = "mdi:access-point-network"

    @property
    def available(self):
        return True

    @property
    def is_on(self):
        return self.coordinator.mqtt_link_connected

    @property
    def extra_state_attributes(self):
        return {
            "status": self.coordinator.mqtt_status,
            "matched": self.coordinator.mqtt_matched,
            "telemetry_fresh": self.coordinator.mqtt_state_fresh,
            "command_ready": self.coordinator.mqtt_ready,
        }


class Charging(EmblyxEntity, BinarySensorEntity):
    _attr_device_class = BinarySensorDeviceClass.BATTERY_CHARGING

    @property
    def available(self):
        return self.coordinator.mqtt_state_fresh

    @property
    def is_on(self):
        return self.coordinator.mqtt_value(self._key) == "ON"
