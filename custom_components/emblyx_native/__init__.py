"""Emblyx Native integration."""

import logging

from homeassistant.exceptions import ConfigEntryError
from homeassistant.helpers import config_validation as cv
from homeassistant.helpers.aiohttp_client import async_get_clientsession

from .api import LocalClient, RainMakerClient
from .const import (
    CONF_ALLOW_INSECURE,
    CONF_CLOUD_ENABLED,
    CONF_EMBEDDED_PASSWORD,
    CONF_LOCAL_HOST,
    CONF_LOCAL_HTTPS,
    CONF_LOCAL_PASSWORD,
    CONF_LOCAL_USER,
    CONF_MODE,
    CONF_MQTT_ENABLED,
    CONF_MQTT_PASSWORD,
    CONF_REFRESH,
    DOMAIN,
    MODE_CLOUD,
    PLATFORMS,
)
from .coordinator import EmblyxCoordinator
from .frontend import async_register_frontend, async_unregister_frontend

CONFIG_SCHEMA = cv.config_entry_only_config_schema(DOMAIN)

_LOGGER = logging.getLogger(__name__)

_LAN_KEYS = (
    CONF_LOCAL_HOST,
    CONF_LOCAL_USER,
    CONF_LOCAL_PASSWORD,
    CONF_LOCAL_HTTPS,
    CONF_ALLOW_INSECURE,
)


def resolved_options(entry):
    """Resolve b5 overrides consistently during setup and options editing."""
    old = {k: entry.data[k] for k in _LAN_KEYS if k in entry.data}
    options = dict(entry.options)
    if not old:
        return options
    # An options host may have changed since setup. Do not copy a secret
    # from the original host to the current one, even for partial old options.
    if all(
        k not in options or options[k] == old.get(k, default)
        for k, default in (
            (CONF_LOCAL_HOST, ""),
            (CONF_LOCAL_USER, ""),
            (CONF_LOCAL_HTTPS, False),
        )
    ):
        options = {**old, **options}
    else:
        for key in (CONF_LOCAL_HOST, CONF_LOCAL_HTTPS):
            if key in old:
                options.setdefault(key, old[key])
        options.pop(CONF_ALLOW_INSECURE, None)
        # b5 prefilled its password field. The same saved value under a
        # different identity is ambiguous, even if copied into both places.
        if options.get(CONF_LOCAL_PASSWORD) == old.get(CONF_LOCAL_PASSWORD):
            options.pop(CONF_LOCAL_PASSWORD, None)
    if not options.get(CONF_LOCAL_HOST):
        for key in _LAN_KEYS:
            options.pop(key, None)
    if bool(options.get(CONF_LOCAL_PASSWORD)) != bool(options.get(CONF_LOCAL_USER)):
        options.pop(CONF_LOCAL_PASSWORD, None)
        options.pop(CONF_LOCAL_USER, None)
        options.pop(CONF_ALLOW_INSECURE, None)
    return options


def _consolidate_lan_settings(hass, entry):
    """Move legacy LAN fields to options once. Explicitly cleared values win."""
    if not any(k in entry.data for k in _LAN_KEYS):
        return
    data = {k: v for k, v in entry.data.items() if k not in _LAN_KEYS}
    options = resolved_options(entry)
    hass.config_entries.async_update_entry(entry, data=data, options=options)


def _enable_native_controls(hass, entry):
    """Expose former opt-ins on upgrades without changing user-disabled entities."""
    from homeassistant.helpers import entity_registry as er

    registry = er.async_get(hass)
    prefix = f"{entry.unique_id or entry.entry_id}_"
    controls = {
        prefix + key
        for key in (
            "light",
            "restart",
            "mqtt_config",
            "mqtt_open_config",
            "mqtt_reset",
            "mqtt_backup",
            "mqtt_phone",
        )
    }
    for item in er.async_entries_for_config_entry(registry, entry.entry_id):
        if (
            item.platform == DOMAIN
            and item.unique_id in controls
            and item.disabled_by is er.RegistryEntryDisabler.INTEGRATION
        ):
            registry.async_update_entity(item.entity_id, disabled_by=None)


async def async_setup(hass, config):
    """Refresh this integration's translations once after a Core restart."""
    from homeassistant.helpers import translation

    if invalidate := getattr(translation, "async_invalidate_translations", None):
        invalidate(hass, {DOMAIN})
        await translation.async_load_integrations(hass, {DOMAIN})
    return True


async def async_setup_entry(hass, entry):
    """Set up one entry without changing its identity or enabling insecure access."""
    _consolidate_lan_settings(hass, entry)
    for key in (CONF_MQTT_PASSWORD, CONF_EMBEDDED_PASSWORD):
        if key in entry.data:
            data = dict(entry.data)
            secret = data.pop(key)
            hass.config_entries.async_update_entry(
                entry, data=data, options={key: secret, **entry.options}
            )
    session = async_get_clientsession(hass)
    settings = {**entry.data, **entry.options}
    cloud = None
    if entry.data[CONF_MODE] == MODE_CLOUD and settings.get(CONF_CLOUD_ENABLED, True):

        def save_token(token):
            if token != entry.data.get(CONF_REFRESH):
                hass.config_entries.async_update_entry(
                    entry, data={**entry.data, CONF_REFRESH: token}
                )

        cloud = RainMakerClient(
            session, refresh_token=entry.data[CONF_REFRESH], on_token=save_token
        )
    local = None
    if settings.get(CONF_LOCAL_HOST):
        try:
            local = LocalClient(
                session,
                settings[CONF_LOCAL_HOST],
                settings.get(CONF_LOCAL_USER, ""),
                settings.get(CONF_LOCAL_PASSWORD, ""),
                https=settings.get(CONF_LOCAL_HTTPS) is True,
                allow_insecure=settings.get(CONF_ALLOW_INSECURE) is True,
            )
        except ValueError:
            if not cloud:
                raise ConfigEntryError(
                    "Check the Emblyx LAN address and credentials"
                ) from None
            _LOGGER.warning(
                "Emblyx LAN disabled. Check the address and credentials in Configure"
            )
        else:
            entry.async_on_unload(local.close)
    coordinator = EmblyxCoordinator(hass, entry, cloud, local)
    if settings.get(CONF_MQTT_ENABLED, True):
        from .config_flow import mqtt_serial_for_entry

        if serial := mqtt_serial_for_entry(entry):
            await coordinator.async_attach_mqtt(serial)
    await coordinator.async_config_entry_first_refresh()
    if entry.title == "Emblyx Node ID":
        hass.config_entries.async_update_entry(entry, title="Emblyx")
    entry.runtime_data = coordinator
    if coordinator.mqtt:
        _enable_native_controls(hass, entry)
    await hass.config_entries.async_forward_entry_setups(entry, PLATFORMS)
    await async_register_frontend(hass, entry.entry_id)
    return True


async def async_unload_entry(hass, entry):
    """Release MQTT, both pollers and the shared frontend registration."""
    unloaded = await hass.config_entries.async_unload_platforms(entry, PLATFORMS)
    if unloaded:
        await async_unregister_frontend(hass, entry.entry_id)
    return unloaded
