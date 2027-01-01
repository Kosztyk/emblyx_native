"""Load Emblyx's device-page button presentation as a global frontend module.

A Lovelace resource alone does not load on the standard Devices page. The
frontend module API loads this file for the whole UI; the JavaScript itself
limits its changes to Emblyx buttons inside the device detail page.
"""

from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING

from .const import DOMAIN, VERSION

if TYPE_CHECKING:
    from homeassistant.core import HomeAssistant

_LOGGER = logging.getLogger(__name__)
DATA_FRONTEND = f"{DOMAIN}_frontend"
FRONTEND_URL = f"/{DOMAIN}/emblyx-device-buttons-{VERSION}.js"
FRONTEND_PATH = Path(__file__).parent / "frontend" / "emblyx-device-buttons.js"


@dataclass
class FrontendRegistration:
    """One static route and module registration shared by all config entries."""

    lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    entries: set[str] = field(default_factory=set)
    static_registered: bool = False
    module_registered: bool = False


async def async_register_frontend(hass: HomeAssistant, entry_id: str) -> None:
    """Register the UI once, without making it a requirement for device control."""
    # after_dependencies orders this after frontend when it is configured. A
    # headless installation can keep using the entities without loading a UI.
    if "frontend" not in hass.config.components:
        return

    state = hass.data.setdefault(DATA_FRONTEND, FrontendRegistration())
    async with state.lock:
        if entry_id in state.entries:
            return
        try:
            from homeassistant.components import frontend
            from homeassistant.components.http import StaticPathConfig

            if not state.static_registered:
                await hass.http.async_register_static_paths(
                    [StaticPathConfig(FRONTEND_URL, str(FRONTEND_PATH), True)]
                )
                state.static_registered = True
            if not state.module_registered:
                frontend.add_extra_js_url(hass, FRONTEND_URL)
                state.module_registered = True
        except Exception:
            # A frontend compatibility problem must not disable the intercom
            # entities. Keep the error visible and allow a later reload to retry.
            _LOGGER.warning(
                "Could not load Emblyx device-page buttons; standard button "
                "controls remain available. Reload the integration after "
                "resolving the frontend error",
                exc_info=True,
            )
            return
        state.entries.add(entry_id)


async def async_unregister_frontend(hass: HomeAssistant, entry_id: str) -> None:
    """Remove the module when the final Emblyx entry has unloaded successfully."""
    state = hass.data.get(DATA_FRONTEND)
    if state is None:
        return
    async with state.lock:
        state.entries.discard(entry_id)
        if state.entries or not state.module_registered:
            return
        try:
            from homeassistant.components import frontend

            frontend.remove_extra_js_url(hass, FRONTEND_URL)
        except Exception:
            _LOGGER.warning(
                "Could not unregister Emblyx frontend module", exc_info=True
            )
            return
        state.module_registered = False
        # HA does not unregister static routes on entry unload. Retain the
        # registration state so a reload never attempts to add that route twice.
