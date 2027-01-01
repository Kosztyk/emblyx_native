"""Optional write-only phone setting. Never expose the saved number in Native."""

from homeassistant.components.text import TextEntity, TextMode
from homeassistant.const import EntityCategory

from .entity import EmblyxEntity, discover_entities


async def async_setup_entry(hass, entry, async_add_entities):
    c = entry.runtime_data

    def texts(_node):
        if c.mqtt_matched:
            yield Phone(c, entry, "mqtt_phone")

    discover_entities(entry, async_add_entities, texts)


class Phone(EmblyxEntity, TextEntity):
    _attr_entity_category = EntityCategory.CONFIG
    _attr_icon = "mdi:phone"
    _attr_mode = TextMode.PASSWORD
    _attr_native_min = 8
    _attr_native_max = 16
    _attr_pattern = r"^\+[1-9][0-9]{6,14}$"
    _attr_native_value = None

    @property
    def available(self):
        return self.coordinator.mqtt.available("phone")

    async def async_set_value(self, value):
        await self.coordinator.async_mqtt_setting("phone", value)
