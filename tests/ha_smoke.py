"""Run directly with Home Assistant 2026.12.4. Fake clients, real HA and entities."""

import asyncio
import sys
import tempfile
from pathlib import Path
from types import MappingProxyType
from unittest.mock import AsyncMock, patch

from homeassistant import bootstrap, config_entries, core, loader
from homeassistant.helpers import entity_registry as er
from test_lan_health import BATTERY, IP, node


async def run(directory):
    root = Path(__file__).resolve().parents[1]
    (directory / "custom_components").symlink_to(root / "custom_components")
    sys.path.insert(0, str(directory))
    hass = core.HomeAssistant(str(directory))
    loader.async_setup(hass)
    hass.config.skip_pip = True
    try:
        hass.config_entries = config_entries.ConfigEntries(hass, {})
        await loader.async_get_custom_components(hass)
        assert await bootstrap.async_load_base_functionality(hass)
        await hass.async_start()
        from custom_components.emblyx_native import api, coordinator

        with (
            patch(
                "custom_components.emblyx_native.async_get_clientsession",
                return_value=None,
            ),
            patch.object(api.LocalClient, "call", new_callable=AsyncMock) as local,
            patch.object(
                api.RainMakerClient, "node", new_callable=AsyncMock, return_value=node()
            ),
            patch.object(
                api.RainMakerClient, "set_param", new_callable=AsyncMock
            ) as send,
            patch.object(coordinator, "LOCAL_GRACE_SECONDS", 0.1),
            patch.object(coordinator, "LOCAL_RETRY_DELAY", 0.001),
        ):
            for mode in ("hybrid", "local", "cloud"):
                data = (
                    {"mode": "local"}
                    if mode == "local"
                    else {
                        "mode": "cloud",
                        "node_id": "test-node",
                        "refresh_token": "fixture",
                    }
                )
                options = {} if mode == "cloud" else {"local_host": IP}
                options["poll_profile"] = "performance"
                local.reset_mock()
                local.side_effect = [BATTERY, IP]
                entry = config_entries.ConfigEntry(
                    domain="emblyx_native",
                    title="Emblyx " + mode,
                    version=1,
                    minor_version=1,
                    unique_id="test-" + mode,
                    source="user",
                    subentries_data=(),
                    discovery_keys=MappingProxyType({}),
                    data=data,
                    options=options,
                )
                await hass.config_entries.async_add(entry)
                await hass.async_block_till_done()
                assert entry.state == config_entries.ConfigEntryState.LOADED, (
                    entry.state,
                    entry.reason,
                )
                c = entry.runtime_data
                registry = er.async_get(hass)

                def state(key, domain="sensor", registry=registry, uid=entry.unique_id):
                    entity_id = registry.async_get_entity_id(
                        domain, "emblyx_native", f"{uid}_{key}"
                    )
                    assert entity_id, key
                    return hass.states.get(entity_id)

                if mode == "cloud":
                    assert c._lan_poll is None
                    assert float(state("battery_level").state) == 47
                    assert not local.called
                else:

                    def check(binary, status):
                        result = state("local_connectivity", "binary_sensor")
                        assert result.state == binary, result
                        assert result.attributes["local_state"] == status
                        assert state("local_api_status").state == status
                        return result.attributes

                    assert check("on", "connected")["last_probe_success"]
                    assert float(state("local_battery_level").state) == 53
                    missed = [api.TransientReadError("Communication timed out")] * 2
                    local.side_effect = missed
                    assert not (await c.async_probe_local())[0]
                    attributes = check(
                        "on", "sleeping" if mode == "hybrid" else "retrying"
                    )
                    assert (
                        attributes["grace_active"]
                        and attributes["consecutive_failures"] == 1
                    )
                    assert not attributes["last_probe_success"]
                    assert state("local_battery_level").attributes["stale"]
                    assert state("local_battery_voltage").attributes["stale"]
                    assert float(state("battery_level").state) == (
                        47 if mode == "hybrid" else 53
                    )
                    assert state("battery_level").attributes["stale"] == (
                        mode == "local"
                    )
                    await asyncio.sleep(0.15)
                    assert not check("off", "disconnected")["grace_active"]
                    assert float(state("local_battery_level").state) == 53
                    if mode == "local":
                        assert state("battery_level").state == "unavailable"
                    local.side_effect = [BATTERY, IP]
                    assert (await c.async_probe_local())[0]
                    assert check("on", "connected")["consecutive_failures"] == 0
                    assert not state("local_battery_level").attributes["stale"]
                    local.side_effect = [api.AuthError("Authentication rejected")]
                    assert not (await c.async_probe_local())[0]
                    assert not check("off", "authentication_failed")["grace_active"]
                    local.side_effect = [BATTERY, IP, *missed]
                    assert (await c.async_probe_local())[0]
                    assert not (await c.async_probe_local())[0]
                    timer = c._grace_timer
                    assert timer and not timer.cancelled()
                    assert all(
                        args.args[0] in ("ipaddress", "battery")
                        for args in local.await_args_list
                    )
                assert await hass.config_entries.async_unload(entry.entry_id)
                if mode != "cloud":
                    assert timer.cancelled()
                await hass.config_entries.async_remove(entry.entry_id)
                send.assert_not_awaited()
                print(mode, "PASS")
    finally:
        await hass.async_stop(force=True)


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as temp:
        asyncio.run(run(Path(temp)))
