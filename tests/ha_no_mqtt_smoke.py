"""Start HA 2026.12.4 with no MQTT integration or broker.

Run with Python 3.14 and Home Assistant installed. Every HTTP and RainMaker
operation is simulated, including the button service and its failure cases.
"""

import asyncio
import sys
import tempfile
from pathlib import Path
from unittest.mock import ANY, patch

from ha_broker_smoke import config_entry
from ha_upgrade import DOMAIN, HOST, SERIAL, snapshot
from homeassistant import bootstrap, config_entries, core, loader
from homeassistant.exceptions import HomeAssistantError
from homeassistant.helpers import entity_registry as er


async def exercise(hass):
    from custom_components.emblyx_native import api, coordinator

    registry = er.async_get(hass)
    entry = config_entry(
        DOMAIN,
        {"mode": "cloud", "node_id": SERIAL, "refresh_token": "fixture"},
        {"local_host": HOST, "allow_insecure_local": True},
        SERIAL,
    )
    integrations = hass.config_entries

    def state(key, domain="sensor"):
        entity_id = registry.async_get_entity_id(domain, DOMAIN, f"{SERIAL}_{key}")
        assert entity_id, key
        entity = hass.states.get(entity_id)
        assert entity is not None, entity_id
        return entity

    def identities():
        return {
            e.unique_id: (e.id, e.entity_id, e.device_id, e.disabled_by)
            for e in er.async_entries_for_config_entry(registry, entry.entry_id)
        }

    async def press():
        await hass.services.async_call(
            "button",
            "press",
            {"entity_id": state("unlock", "button").entity_id},
            blocking=True,
        )

    async def read_only(role):
        return {"battery": "3.75V • 53%", "ipaddress": HOST}[role]

    async def check_startup():
        await hass.async_block_till_done()
        assert entry.state == config_entries.ConfigEntryState.LOADED, entry.reason
        assert not integrations.async_entries("mqtt")
        assert "mqtt" not in hass.config.components
        assert not entry.runtime_data.mqtt_ready
        assert state("mqtt_status").state == (
            "broker_unavailable"
            if entry.options.get("mqtt_enabled", True)
            else "disabled"
        )
        assert state("local_api_status").state == "on_demand"
        if entry.runtime_data.cloud:
            assert state("preferred_route").state == "cloud"
            assert float(state("battery_level").state) == 46
        else:
            assert state("preferred_route").state == "lan"
        local.assert_not_awaited()
        send.assert_not_awaited()

    async def restart(**options):
        assert await integrations.async_unload(entry.entry_id)
        integrations.async_update_entry(entry, options={**entry.options, **options})
        local.reset_mock()
        local.side_effect = read_only
        cloud.reset_mock()
        send.reset_mock()
        assert await integrations.async_setup(entry.entry_id)
        await check_startup()
        if options.get("mqtt_enabled") is False:
            assert entry.runtime_data.mqtt is None
        assert entry.data["refresh_token"] == "fixture"
        for uid, row in original.items():
            assert identities().get(uid) == row, uid

    with (
        patch(
            "custom_components.emblyx_native.async_get_clientsession", return_value=None
        ),
        patch.object(api.LocalClient, "call", side_effect=read_only) as local,
        patch.object(api.RainMakerClient, "node", return_value=snapshot()) as cloud,
        patch.object(api.RainMakerClient, "set_param") as send,
    ):
        await integrations.async_add(entry)
        await check_startup()
        assert state("connectivity", "binary_sensor").state == "on"
        assert state("operation", "select").state == "Manual Unlock"
        assert state("alert", "select").state == "Emblyx + Phone  "
        assert state("ring_event", "event").state == "unknown"
        assert state("ring_status", "binary_sensor").state == "off"
        assert state("door_signal", "binary_sensor").state == "off"
        registry.async_update_entity(
            state("unlock", "button").entity_id,
            new_entity_id="button.hall_simulated_intercom",
        )
        await hass.async_block_till_done()
        original = identities()
        assert len(original) >= 24
        print("PASS  Legacy entry loads without MQTT, no startup commands")

        ringing = snapshot()
        ringing["params"]["Emblyx"]["Ring Sensor"] = True
        cloud.return_value = ringing
        await entry.runtime_data.async_refresh()
        event = state("ring_event", "event")
        assert event.state not in ("unknown", "unavailable")
        assert event.attributes["source"] == "rainmaker_poll"
        assert event.attributes["event_type"] == "ring"
        assert state("ring_status", "binary_sensor").state == "on"
        for status in ("Ringing", "Active"):
            # Change a separate value to force a real coordinator update.
            changed = snapshot()
            changed["params"]["Emblyx"].update(
                {"Ring Sensor": True, "System Status": status}
            )
            cloud.return_value = changed
            await entry.runtime_data.async_refresh()
            assert state("ring_event", "event").state == event.state
        cloud.return_value = snapshot()
        await entry.runtime_data.async_refresh()
        assert state("ring_status", "binary_sensor").state == "off"
        assert state("ring_event", "event").state == event.state
        print("PASS  One RainMaker ring event per observed rising edge")

        local.reset_mock()
        local.side_effect = ["Request sent"]
        await press()
        local.assert_not_awaited()
        send.assert_awaited_once()
        assert entry.runtime_data.last_commands["unlock"]["transport"] == "cloud"
        assert state("door_event", "event").state == "unknown"
        print("PASS  One simulated cloud command via renamed Native button")

        opened = snapshot()
        opened["params"]["Emblyx"]["Door Sensor"] = True
        cloud.return_value = opened
        await entry.runtime_data.async_refresh()
        report = state("door_event", "event")
        assert report.attributes["source"] == "rainmaker_poll"
        assert report.attributes["event_type"] == "open"
        assert state("door_signal", "binary_sensor").state == "on"
        await entry.runtime_data.async_refresh()
        assert state("door_event", "event").state == report.state
        cloud.return_value = snapshot()
        await entry.runtime_data.async_refresh()
        print(
            "PASS  Only an observed RainMaker unlock signal produces the fallback door event"
        )

        await restart(mqtt_enabled=False)
        local.reset_mock()
        local.side_effect = api.Unreachable("Simulated connection failure")
        cloud.reset_mock()
        await press()
        local.assert_not_awaited()
        cloud.assert_awaited_once_with(SERIAL)
        send.assert_awaited_once()
        assert send.await_args.args == (SERIAL, "Emblyx", "Unlock Door", True)
        send.await_args.kwargs["before_send"]()
        assert entry.runtime_data.last_commands["unlock"]["transport"] == "cloud"
        print(
            "PASS  With MQTT disabled, one verified RainMaker write precedes any HTTP"
        )

        await restart(mqtt_enabled=False)
        send.side_effect = api.Unconfirmed("Simulated lost response")
        try:
            await press()
        except HomeAssistantError:
            pass
        else:
            raise AssertionError("An uncertain cloud write must be reported")
        send.assert_awaited_once()
        local.assert_not_awaited()
        send.side_effect = None
        await restart(mqtt_enabled=False, cloud_enabled=False)
        local.reset_mock()
        local.side_effect = api.Unconfirmed("Simulated lost response")
        try:
            await press()
        except HomeAssistantError:
            pass
        else:
            raise AssertionError("An uncertain LAN write must be reported")
        local.assert_awaited_once_with("unlockdoor", deadline=ANY)
        send.assert_not_awaited()
        assert entry.runtime_data.last_commands["unlock"]["result"] == "unconfirmed"
        print("PASS  An uncertain LAN command is never repeated via cloud")

        await restart(mqtt_enabled=False, cloud_enabled=False)
        assert entry.runtime_data.cloud is None
        assert state("unlock", "button").entity_id == "button.hall_simulated_intercom"
        local.reset_mock()
        local.side_effect = ["Request sent"]
        await press()
        local.assert_awaited_once_with("unlockdoor", deadline=ANY)
        cloud.assert_not_awaited()
        send.assert_not_awaited()
        local.reset_mock()
        local.side_effect = read_only
        with patch.object(coordinator, "LOCAL_GRACE_SECONDS", 0.15):
            assert (await entry.runtime_data.async_probe_local())[0]
            assert state("local_api_status").state == "connected"
            await asyncio.sleep(0.2)
            assert state("local_api_status").state == "on_demand"
            assert state("local_connectivity", "binary_sensor").state == "unknown"
            assert state("local_battery_level").attributes["stale"]
            assert state("battery_level").state == "unavailable"
            assert local.await_count == 2
        print("PASS  Eco manual test expires without another HTTP request")
        assert await integrations.async_unload(entry.entry_id)
        print("PASS  LAN alone works without MQTT or cloud, preserving registry IDs")


async def run(directory):
    (directory / "custom_components").symlink_to(
        Path(__file__).resolve().parents[1] / "custom_components"
    )
    sys.path.insert(0, str(directory))
    hass = core.HomeAssistant(str(directory))
    loader.async_setup(hass)
    hass.config.skip_pip = True
    try:
        hass.config_entries = config_entries.ConfigEntries(hass, {})
        await loader.async_get_custom_components(hass)
        assert await bootstrap.async_load_base_functionality(hass)
        await hass.async_start()
        await exercise(hass)
    finally:
        await hass.async_stop(force=True)


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as work:
        asyncio.run(run(Path(work)))
