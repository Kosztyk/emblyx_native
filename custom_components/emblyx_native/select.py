"""Existing mode and alert controls plus direct intercom settings."""

from homeassistant.components.select import SelectEntity
from homeassistant.const import EntityCategory

from . import model
from .const import MQTT_KEYS, MQTT_SETTINGS
from .entity import EmblyxEntity, discover_entities


async def async_setup_entry(hass, entry, async_add_entities):
    c = entry.runtime_data

    def settings(node):
        for role in ("operation", "alert"):
            if c.local or c.mqtt_matched or model.select_param(node, role):
                yield Setting(c, entry, role)
        if c.mqtt_matched:
            for key in MQTT_SETTINGS:
                yield MQTTSetting(c, entry, key)

    discover_entities(entry, async_add_entities, settings)


class Setting(EmblyxEntity, SelectEntity):
    _attr_entity_category = EntityCategory.CONFIG

    def _param(self):
        return model.select_param(self.node, self._key) if self.node else None

    @property
    def options(self):
        p = self._param()
        if self.coordinator.mqtt_ready:
            options = self.coordinator.mqtt.options(MQTT_KEYS.get(self._key, self._key))
            # Some RainMaker labels include padding. Preserve existing exact
            # select values used by HA automations if the meaning is identical.
            if p:
                old = {model.norm(v): v for v in p.options}
                return [old.get(model.norm(v), v) for v in options]
            return options
        if p:
            return list(p.options)
        return list(model.LOCAL_OPTIONS[self._key]) if self.coordinator.local else []

    @property
    def current_option(self):
        val = self.coordinator.mqtt_value(self._key)
        # Offline metadata still defines valid choices, never the active choice.
        node = self.coordinator.live_node
        if val is None and node:
            val = model.value(node, self._param())
        if not isinstance(val, str):
            return None
        return next((v for v in self.options if model.norm(v) == model.norm(val)), None)

    @property
    def available(self):
        return self.coordinator.action_available(self._key)

    async def async_select_option(self, option):
        await self.coordinator.async_select(self._key, option)


class MQTTSetting(EmblyxEntity, SelectEntity):
    """Use the verified intercom’s protocol values and optional administrative choices."""

    _attr_entity_category = EntityCategory.CONFIG

    def __init__(self, coordinator, entry, key):
        super().__init__(coordinator, entry, f"mqtt_{key}")
        self._vendor_key = key

    @property
    def options(self):
        return self.coordinator.mqtt.options(self._vendor_key)

    @property
    def current_option(self):
        val = self.coordinator.mqtt_value(self._vendor_key)
        return val if val in self.options else None

    @property
    def available(self):
        return self.coordinator.mqtt.available(self._vendor_key)

    async def async_select_option(self, option):
        await self.coordinator.async_mqtt_setting(self._vendor_key, option)
