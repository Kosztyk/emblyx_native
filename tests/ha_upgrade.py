"""Install the 0.1.0b9, 0.2.0 beta or 0.2.0 archive in a temporary HA, then restart it with this build.

Pass the path to a trusted 0.1.0b9, 0.2.0 beta or 0.2.0 install ZIP as the only argument.
All credentials, nodes, HTTP endpoints and registered entity names are synthetic.
"""

import asyncio
import json
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path
from types import MappingProxyType
from unittest.mock import AsyncMock, patch
from zipfile import ZipFile

SERIAL = "02A0B1C2D3E4"
DOMAIN = "emblyx_native"
HOST = "192.168.10.105"


def snapshot():
    values = {}
    params = []

    def add(name, value, *, write=False, options=()):
        values[name] = value
        params.append(
            {
                "name": name,
                "data_type": "bool" if type(value) is bool else "string",
                "properties": ["read", "write"] if write else ["read"],
                "ui_type": "esp.ui.dropdown" if options else "esp.ui.toggle",
                "valid_strs": list(options),
            }
        )

    add("Unlock Door", False, write=True)
    add("Staircase Light", False, write=True)
    add(
        "Operation Mode",
        "Manual Unlock",
        write=True,
        options=["Manual Unlock", "Auto Unlock", "Disabled"],
    )
    add(
        "Alert Level",
        "Emblyx + Phone  ",
        write=True,
        options=["Disabled", "Emblyx Only", "Phone Only", "Emblyx + Phone  "],
    )
    add("System Status", "Standby, optimizing battery life")
    add("Intercom Configuration", "Configured")
    add("Dashboard Link", f"http://{HOST}")
    add("Battery", "3.70V • 46%")
    add("ChatBot Platform", "WhatsApp")
    add("Restore Backup", "Select Backup")
    add("Reset Options", "Select Data")
    add("System Uptime", "1 hour")
    add("Ring Sensor", False)
    add("Door Sensor", False)
    return {
        "id": SERIAL,
        "status": {"connectivity": {"connected": True}},
        "config": {"devices": [{"name": "Emblyx", "params": params}]},
        "params": {"Emblyx": values},
    }


async def boot(directory, stage):
    sys.path.insert(0, str(directory))
    from homeassistant import bootstrap, config_entries, core, loader
    from homeassistant.helpers import entity_registry as er

    hass = core.HomeAssistant(str(directory))
    loader.async_setup(hass)
    hass.config.skip_pip = True
    store = directory / "ids.json"
    try:
        hass.config_entries = config_entries.ConfigEntries(hass, {})
        await loader.async_get_custom_components(hass)
        assert await bootstrap.async_load_base_functionality(hass)
        await hass.async_start()
        from custom_components.emblyx_native import api, const

        options = {
            "local_host": HOST,
            "allow_insecure_local": True,
            "poll_interval": 15,
            "local_username": "fixture",
            "local_password": "example",
        }
        data = {"mode": "cloud", "node_id": SERIAL, "refresh_token": "fixture"}
        with (
            patch(f"{DOMAIN_PATH}.async_get_clientsession", return_value=None),
            patch.object(
                api.LocalClient,
                "call",
                new_callable=AsyncMock,
                side_effect=["3.70V • 46%", HOST],
            ) as probe,
            patch.object(
                api.RainMakerClient,
                "node",
                new_callable=AsyncMock,
                return_value=snapshot(),
            ),
            patch.object(
                api.RainMakerClient, "set_param", new_callable=AsyncMock
            ) as send,
        ):
            if stage == "old":
                entry = config_entries.ConfigEntry(
                    domain=DOMAIN,
                    title="Emblyx",
                    version=1,
                    minor_version=1,
                    unique_id=SERIAL,
                    source="user",
                    subentries_data=(),
                    discovery_keys=MappingProxyType({}),
                    data=data,
                    options=options,
                )
                await hass.config_entries.async_add(entry)
            else:
                entries = hass.config_entries.async_entries(DOMAIN)
                assert len(entries) == 1
                entry = entries[0]
                assert await hass.config_entries.async_setup(entry.entry_id)
            await hass.async_block_till_done()
            assert entry.state == config_entries.ConfigEntryState.LOADED, entry.reason
            assert entry.options == options and entry.data == data
            reg = er.async_get(hass)
            if stage == "old":
                assert const.VERSION in (
                    "0.1.0b9",
                    "0.2.0b1",
                    "0.2.0b2",
                    "0.2.0b3",
                    "0.2.0b4",
                    "0.2.0b5",
                    "0.2.0b6",
                    "0.2.0b7",
                    "0.2.0b8",
                    "0.2.0",
                )
                for domain, key, suffix in (
                    ("button", "unlock", "unlock_door"),
                    ("event", "ring_event", "doorbell"),
                    ("binary_sensor", "ring_status", "ring_status"),
                    ("binary_sensor", "connectivity", "cloud_connectivity"),
                    ("binary_sensor", "local_connectivity", "local_api_connectivity"),
                ):
                    old = reg.async_get_entity_id(domain, DOMAIN, f"{SERIAL}_{key}")
                    reg.async_update_entity(
                        old, new_entity_id=f"{domain}.hall_test_{suffix}"
                    )
                await hass.async_block_till_done()
            rows = {
                e.unique_id: [e.entity_id, e.id, e.device_id, e.disabled_by]
                for e in er.async_entries_for_config_entry(reg, entry.entry_id)
            }
            if stage == "old":
                assert (
                    len(rows)
                    == {
                        "0.1.0b9": 24,
                        "0.2.0b1": 26,
                        "0.2.0b2": 28,
                        "0.2.0b3": 28,
                        "0.2.0b4": 28,
                        "0.2.0b5": 28,
                        "0.2.0b6": 31,
                        "0.2.0b7": 31,
                        "0.2.0b8": 31,
                        "0.2.0": 31,
                    }[const.VERSION]
                ), list(rows)
                store.write_text(json.dumps(rows))
            else:
                old = json.loads(store.read_text())
                for uid, row in old.items():
                    if (
                        uid in (f"{SERIAL}_light", f"{SERIAL}_restart")
                        and row[3] == "integration"
                    ):
                        row[3] = None
                    assert rows.get(uid) == row, (uid, row, rows.get(uid))
                assert (
                    hass.states.get("button.hall_test_unlock_door").state
                    != "unavailable"
                )
                assert (
                    hass.states.get("binary_sensor.hall_test_ring_status").state
                    == "off"
                )
                assert hass.states.get("event.hall_test_doorbell").state == "unknown"
                assert (
                    hass.states.get("binary_sensor.hall_test_cloud_connectivity").state
                    == "on"
                )
                for key in (
                    "local_battery_level",
                    "local_battery_voltage",
                    "local_connectivity",
                ):
                    row = reg.async_get(rows[f"{SERIAL}_{key}"][0])
                    assert (
                        row.hidden_by == er.RegistryEntryHider.INTEGRATION
                        and not row.disabled
                    ), key
                assert not entry.runtime_data.polling["pause_cloud_on_mqtt"]
                assert entry.runtime_data.profile == "eco"
                assert entry.runtime_data.data.local_state == "on_demand"
                assert entry.runtime_data.preferred_route == "cloud"
                assert not probe.called
                print(
                    f"PASS  All {len(old)} previous registry identities, device links, custom IDs and stored options survived restart"
                )
            print(const.VERSION, len(rows), "Native registry entries without a broker")
            send.assert_not_awaited()
    finally:
        await hass.async_stop(force=True)


DOMAIN_PATH = "custom_components.emblyx_native"

if __name__ == "__main__":
    if len(sys.argv) == 3:
        asyncio.run(boot(Path(sys.argv[1]), sys.argv[2]))
    else:
        with tempfile.TemporaryDirectory() as work:
            folder = Path(work)
            components = folder / "custom_components"
            (folder / "configuration.yaml").write_text("{}")
            with ZipFile(sys.argv[1]) as archive:
                for name in archive.namelist():
                    if name.startswith("custom_components/emblyx_native/"):
                        archive.extract(name, folder)
            subprocess.run([sys.executable, __file__, work, "old"], check=True)
            shutil.rmtree(components / DOMAIN)
            shutil.copytree(
                Path(__file__).resolve().parents[1] / "custom_components" / DOMAIN,
                components / DOMAIN,
                ignore=shutil.ignore_patterns("__pycache__"),
            )
            subprocess.run([sys.executable, __file__, work, "new"], check=True)
