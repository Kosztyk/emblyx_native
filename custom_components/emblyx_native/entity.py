"""Shared Home Assistant entity identity."""

from homeassistant.core import callback
from homeassistant.helpers.device_registry import DeviceInfo
from homeassistant.helpers.update_coordinator import CoordinatorEntity

from .const import DOMAIN
from .model import as_dict
from .visibility import apply_visibility, track_visibility

# Keep the last published value while the first cloud read is in flight.
# MQTT health, events and MQTT-only commands must update immediately.
_SHARED_READINGS = frozenset(
    {
        "battery_level",
        "battery_voltage",
        "connectivity",
        "ring_status",
        "door_signal",
        "status",
        "uptime",
        "dashboard",
        "reset_options",
        "restore_backup",
    }
)


class EmblyxEntity(CoordinatorEntity):
    _attr_has_entity_name = True

    def __init__(self, coordinator, entry, key):
        super().__init__(coordinator)
        self._key = key
        uid = entry.unique_id or entry.entry_id
        self._attr_unique_id = f"{uid}_{key}"
        self._attr_translation_key = key
        info = as_dict(
            as_dict((coordinator.initial_node or {}).get("config")).get("info")
        )
        kwargs = {}
        if coordinator.local:
            kwargs["configuration_url"] = coordinator.local.url
        if coordinator.mqtt_matched and coordinator.mqtt.firmware:
            kwargs["sw_version"] = coordinator.mqtt.firmware
        elif isinstance(info.get("fw_version"), str):
            kwargs["sw_version"] = info["fw_version"]
        self._attr_device_info = DeviceInfo(
            identifiers={(DOMAIN, uid)},
            name="Emblyx" if entry.title == "Emblyx Node ID" else entry.title,
            manufacturer="Emblyx",
            model="Smart Intercom (EBLX-SI)",
            **kwargs,
        )

    async def async_added_to_hass(self):
        await super().async_added_to_hass()
        apply_visibility(self.hass, self.coordinator, self._key)
        track_visibility(self)

    @callback
    def _handle_coordinator_update(self):
        if self.coordinator.handoff_pending:
            if self._key in _SHARED_READINGS and not self.available:
                return
            if self._key in ("operation", "alert") and not self.coordinator.live_node:
                return
        if (
            self._key in ("battery_level", "battery_voltage")
            and self.coordinator.battery_handoff_pending
            and not self.available
        ):
            return
        super()._handle_coordinator_update()

    @property
    def node(self):
        return self.coordinator.node


def discover_entities(entry, async_add_entities, factory):
    """Discover once per unique ID, including late MQTT and RainMaker arrivals."""
    coordinator = entry.runtime_data
    registered = set()
    previous = None

    def discover():
        nonlocal previous
        node = coordinator.node or {}
        signature = (
            as_dict(node.get("config")).get("devices"),
            coordinator.mqtt_matched,
        )
        if previous == signature:
            return
        previous = signature
        new = [entity for entity in factory(node) if entity.unique_id not in registered]
        if new:
            registered.update(entity.unique_id for entity in new)
            async_add_entities(new)

    discover()
    if coordinator.cloud or coordinator.mqtt:
        entry.async_on_unload(coordinator.async_add_listener(discover))
