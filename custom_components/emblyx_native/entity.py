"""Shared Home Assistant entity identity."""

from homeassistant.helpers.device_registry import DeviceInfo
from homeassistant.helpers.update_coordinator import CoordinatorEntity

from .const import DOMAIN
from .model import as_dict
from .visibility import apply_visibility, track_visibility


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
