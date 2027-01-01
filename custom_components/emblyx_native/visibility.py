"""Manage display defaults on upgrades and late MQTT discovery without disabling rows."""

from homeassistant.core import callback
from homeassistant.helpers import entity_registry as er
from homeassistant.helpers.event import async_track_entity_registry_updated_event

from .const import DOMAIN
from .intercom_ip import current_intercom_ip

# sensor key -> matching editable MQTT entity key
_MIRRORS = {
    "chatbot": "mqtt_chatbot",
    "intercom": "mqtt_config",
    "unlock_status": "mqtt_open_config",
    "restore_backup": "mqtt_backup",
    "reset_options": "mqtt_reset",
}
_CONTROLS = {value: key for key, value in _MIRRORS.items()}
_PROBES = {
    "local_ip",
    "local_battery_level",
    "local_battery_voltage",
    "local_connectivity",
}
_MARKER = "default_hidden"


def _set_default(registry, item, hide):
    """Apply a default once. An explicit unhide always survives future reloads."""
    if item is None or item.disabled or item.hidden_by is er.RegistryEntryHider.USER:
        return
    opts = dict(item.options.get(DOMAIN, {}))
    if hide:
        if item.hidden_by is None and not opts.get(_MARKER):
            registry.async_update_entity(
                item.entity_id, hidden_by=er.RegistryEntryHider.INTEGRATION
            )
            opts[_MARKER] = True
            registry.async_update_entity_options(item.entity_id, DOMAIN, opts)
    elif opts.get(_MARKER) and item.hidden_by is er.RegistryEntryHider.INTEGRATION:
        registry.async_update_entity(item.entity_id, hidden_by=None)
        opts.pop(_MARKER)
        registry.async_update_entity_options(item.entity_id, DOMAIN, opts or None)


def apply_visibility(hass, coordinator, key):
    """Run on both halves of a pair so platform ordering does not matter."""
    sensor = _CONTROLS.get(key, key)
    if sensor not in _MIRRORS and sensor not in _PROBES:
        return
    entry = coordinator.config_entry
    prefix = f"{entry.unique_id or entry.entry_id}_"
    registry = er.async_get(hass)

    def lookup(domain, suffix):
        eid = registry.async_get_entity_id(domain, DOMAIN, prefix + suffix)
        item = registry.async_get(eid) if eid else None
        return item if item and item.config_entry_id == entry.entry_id else None

    if sensor in _PROBES:
        domain = "binary_sensor" if sensor == "local_connectivity" else "sensor"
        idle = coordinator.lan_interval is None
        if sensor == "local_ip":
            idle = idle and current_intercom_ip(coordinator)[0] is None
        _set_default(registry, lookup(domain, sensor), idle)
        return
    control = lookup("select", _MIRRORS[sensor])
    visible_control = bool(
        coordinator.mqtt_ready
        and control
        and not control.disabled
        and not control.hidden
        and coordinator.mqtt.available(_MIRRORS[sensor].removeprefix("mqtt_"))
    )
    _set_default(registry, lookup("sensor", sensor), visible_control)


def track_visibility(entity):
    """Refresh a mirror on availability changes and explicit visibility edits."""
    key = entity._key
    if key not in _CONTROLS and key != "local_ip":
        return
    last = entity.available

    @callback
    def changed():
        nonlocal last
        ready = entity.available
        if ready != last:
            last = ready
            apply_visibility(entity.hass, entity.coordinator, key)

    @callback
    def edited(event):
        if event.data.get("action") == "update":
            apply_visibility(entity.hass, entity.coordinator, key)

    entity.async_on_remove(entity.coordinator.async_add_listener(changed))
    if key == "local_ip":
        return
    entity.async_on_remove(
        async_track_entity_registry_updated_event(entity.hass, entity.entity_id, edited)
    )
