"""Receive live MQTT events, with a rising edge fallback for the two cloud signals."""

from typing import ClassVar

from homeassistant.components.event import EventDeviceClass, EventEntity
from homeassistant.core import callback

from . import model
from .entity import EmblyxEntity, discover_entities


async def async_setup_entry(hass, entry, async_add_entities):
    c = entry.runtime_data

    def events(node):
        if c.mqtt_matched or model.resolve(node, "ring"):
            yield RingEvent(c, entry, "ring_event")
        if c.mqtt_matched or model.resolve(node, "door"):
            yield DoorEvent(c, entry, "door_event")

    discover_entities(entry, async_add_entities, events)


class IntercomEvent(EmblyxEntity, EventEntity):
    async def async_added_to_hass(self):
        await super().async_added_to_hass()
        self.async_on_remove(
            self.coordinator.async_add_event_listener(
                self._attr_event_types[0], self._receive
            )
        )

    @callback
    def _receive(self, source):
        self._trigger_event(self._attr_event_types[0], {"source": source})
        self.async_write_ha_state()


class RingEvent(IntercomEvent):
    _attr_device_class = EventDeviceClass.DOORBELL
    _attr_event_types: ClassVar[list[str]] = ["ring"]

    @property
    def available(self):
        node = self.coordinator.live_node
        return self.coordinator.mqtt_event_ready or bool(
            node and model.ring(node) is not None
        )


class DoorEvent(IntercomEvent):
    """The device reported an unlock. This is not a physical position sensor."""

    _attr_event_types: ClassVar[list[str]] = ["open"]
    _attr_icon = "mdi:door-open"

    @property
    def available(self):
        node = self.coordinator.live_node
        return self.coordinator.mqtt_event_ready or bool(
            node and model.boolean_status(node, "door") is not None
        )
