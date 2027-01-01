"""Explicit, momentary commands. Never infer unlock state from an acknowledgement."""

from typing import ClassVar

from homeassistant.components.button import ButtonDeviceClass, ButtonEntity
from homeassistant.components.persistent_notification import async_create
from homeassistant.const import EntityCategory
from homeassistant.exceptions import HomeAssistantError

from . import model
from .const import ATTR_EMBLYX_ACTION
from .entity import EmblyxEntity, discover_entities
from .probe import format_probe_result


async def async_setup_entry(hass, entry, async_add_entities):
    c = entry.runtime_data
    if c.local:
        async_add_entities(
            [Action(c, entry, key) for key in ("unlock", "light", "restart")]
            + [LocalProbe(c, entry, "local_probe")]
        )
        return

    def buttons(node):
        for key in ("unlock", "light"):
            param = model.resolve(node, key, write=True)
            if c.mqtt_matched or (param and param.data_type in ("bool", "boolean")):
                yield Action(c, entry, key)

        if c.mqtt_matched:
            yield Action(c, entry, "restart")

    discover_entities(entry, async_add_entities, buttons)


class Action(EmblyxEntity, ButtonEntity):
    def __init__(self, coordinator, entry, key):
        super().__init__(coordinator, entry, key)
        self._attr_capability_attributes = {ATTR_EMBLYX_ACTION: key}
        if key == "restart":
            self._attr_has_entity_name = False
            self._attr_translation_key = None
            self._attr_name = "Emblyx restart"
            self._attr_device_class = ButtonDeviceClass.RESTART
            self._attr_icon = "mdi:power"
            self._attr_entity_category = EntityCategory.CONFIG
        elif key == "light":
            self._attr_icon = "mdi:lightbulb"
        else:
            self._attr_icon = "mdi:lock-open-outline"

    @property
    def available(self):
        c = self.coordinator
        return c.action_available(self._key)

    @property
    def extra_state_attributes(self):
        if self._key == "unlock":
            attrs = {
                **self.coordinator.polling,
                "mqtt_ready": self.coordinator.mqtt_ready,
                "preferred_route": self.coordinator.preferred_route,
            }
            return {key: value for key, value in attrs.items() if value is not None}
        return {}

    async def async_press(self):
        await self.coordinator.async_command(self._key)


class LocalProbe(EmblyxEntity, ButtonEntity):
    _attr_entity_category = EntityCategory.DIAGNOSTIC
    _attr_icon = "mdi:lan-connect"
    _attr_capability_attributes: ClassVar[dict[str, str]] = {
        ATTR_EMBLYX_ACTION: "local_probe"
    }

    @property
    def available(self):
        return self.coordinator.local is not None

    async def async_press(self):
        ok, level, voltage, ip, error = await self.coordinator.async_probe_local()
        success, title, message = format_probe_result(ok, level, voltage, ip, error)
        async_create(
            self.hass,
            message,
            title=title,
            notification_id=f"emblyx_local_probe_{self.unique_id}",
        )
        if not success:
            raise HomeAssistantError("Local API test incomplete; see notification")
