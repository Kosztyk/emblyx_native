"""Upgrade an actual 0.2.0b5–b8 or 0.2.0 registry with all entities to the current release. Only a loopback intercom.

Pass the 0.2.0b5–b8 or 0.2.0 installation ZIP. Each phase boots a different Python process
against the same temporary Home Assistant configuration and entity registry.
"""

import asyncio
import json
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path
from unittest.mock import patch
from zipfile import ZipFile

from ha_broker_smoke import BASE, HOST, SERIAL, config_entry, discovery, until
from ha_embedded_smoke import CONFIG, PASSWORD, USER, device, occupied
from ha_upgrade import DOMAIN, snapshot
from homeassistant import bootstrap, config_entries, core, loader
from homeassistant.helpers import entity_registry as er
from homeassistant.helpers.event import async_track_state_change_event
from test_lan_health import IP
from test_mqtt_bridge import STATE


async def boot(directory, old):
    sys.path.insert(0, str(directory))
    hass = core.HomeAssistant(str(directory))
    loader.async_setup(hass)
    hass.config.skip_pip = True
    try:
        ce = hass.config_entries = config_entries.ConfigEntries(hass, {})
        await loader.async_get_custom_components(hass)
        assert await bootstrap.async_load_base_functionality(hass)
        await hass.async_start()
        from custom_components.emblyx_native import api, const
        from custom_components.emblyx_native.embedded_settings import encode_password

        assert const.VERSION in (
            ("0.2.0b5", "0.2.0b6", "0.2.0b7", "0.2.0b8", "0.2.0") if old else ("0.2.1",)
        )
        reg = er.async_get(hass)
        saved = directory / "before.json"
        with (
            patch(
                f"custom_components.{DOMAIN}.async_get_clientsession", return_value=None
            ),
            patch.object(
                api.LocalClient,
                "call",
                side_effect=AssertionError("unexpected LAN call"),
            ) as local,
            patch.object(api.RainMakerClient, "node", return_value=snapshot()),
            patch.object(
                api.RainMakerClient,
                "set_param",
                side_effect=AssertionError("cloud command"),
            ) as cloud,
        ):
            if old:
                async with occupied() as port:
                    pass
                options = {
                    "local_host": IP,
                    "allow_insecure_local": True,
                    "mqtt_enabled": True,
                    "embedded_enabled": True,
                    "embedded_bind": HOST,
                    "embedded_port": port,
                    "embedded_username": USER,
                    "embedded_device_ip": HOST,
                    "embedded_password": await hass.async_add_executor_job(
                        encode_password, PASSWORD
                    ),
                    "poll_profile": "eco",
                    "cloud_enabled": True,
                }
                entry = config_entry(
                    DOMAIN,
                    {"mode": "cloud", "node_id": SERIAL, "refresh_token": "fixture"},
                    options,
                    SERIAL,
                )
                await ce.async_add(entry)
            else:
                before = json.loads(saved.read_text())
                [entry] = ce.async_entries(DOMAIN)
                assert (
                    entry.entry_id == before["entry_id"]
                    and entry.options == before["options"]
                )
                assert entry.data == before["data"]
                port = entry.options["embedded_port"]
                assert await ce.async_setup(entry.entry_id)
            c = entry.runtime_data
            await until(
                lambda: c.mqtt_status == "listening" and c.node, "initial setup"
            )
            commands = []

            def record(key, domain="sensor"):
                eid = reg.async_get_entity_id(domain, DOMAIN, f"{SERIAL}_{key}")
                return reg.async_get(eid) if eid else None

            async with device(port, commands) as (publish, _):
                await publish(CONFIG, discovery())
                await publish(BASE + "status", "online")
                await publish(BASE + "state", STATE)
                await until(
                    lambda: (
                        c.mqtt_ready
                        and record("mqtt_chatbot", "select")
                        and record("door_event", "event")
                    ),
                    "full MQTT discovery",
                )
                await hass.async_block_till_done()
                if old:
                    reg.async_update_entity(
                        record("chatbot").entity_id, new_entity_id="sensor.hall_chatbot"
                    )
                    reg.async_update_entity(
                        record("local_battery_voltage").entity_id,
                        hidden_by=er.RegistryEntryHider.USER,
                    )
                    await hass.async_block_till_done()
                rows = {
                    i.unique_id: [i.id, i.entity_id, i.device_id, i.disabled_by]
                    for i in er.async_entries_for_config_entry(reg, entry.entry_id)
                }
                if old:
                    assert len(rows) == (39 if const.VERSION == "0.2.0b5" else 42), (
                        len(rows),
                        list(rows),
                    )
                    saved.write_text(
                        json.dumps(
                            {
                                "entry_id": entry.entry_id,
                                "options": dict(entry.options),
                                "data": dict(entry.data),
                                "rows": rows,
                            }
                        )
                    )
                    print(
                        f"PASS  {const.VERSION} registered all {len(rows)} simulated entities including the renamed sensor"
                    )
                else:
                    assert before["rows"].items() <= rows.items()
                    assert len(rows) == 42, len(rows)
                    assert {
                        uid.removeprefix(SERIAL + "_")
                        for uid in rows.keys() - before["rows"].keys()
                    } == (
                        {"mqtt_messages", "cloud_requests", "http_requests"}
                        if len(before["rows"]) == 39
                        else set()
                    )
                    assert (
                        record("local_battery_voltage").hidden_by
                        == er.RegistryEntryHider.USER
                    )
                    assert (
                        record("chatbot").hidden_by == er.RegistryEntryHider.INTEGRATION
                    )
                    assert record("chatbot").entity_id == "sensor.hall_chatbot"
                    assert not record("chatbot").disabled
                    changes = []

                    @core.callback
                    def changed(event):
                        changes.append(event.data["new_state"].state)

                    stop = async_track_state_change_event(
                        hass, ["sensor.hall_chatbot"], changed
                    )
                    try:
                        await publish(BASE + "state", {**STATE, "chatbot": "Telegram"})
                        await until(
                            lambda: "Telegram" in changes, "hidden state change trigger"
                        )
                    finally:
                        stop()
                    assert c.polling["cloud_interval_seconds"] == 300
                    assert c.polling["http_interval_seconds"] is None
                    assert not c.polling["pause_cloud_on_mqtt"]
                    assert (
                        entry.options == before["options"]
                        and entry.data == before["data"]
                    )
                    print(
                        f"""PASS  {const.VERSION} preserved {len(before["rows"])} IDs, options, user visibility, device links and state triggers on hidden entities"""
                    )
                assert not commands and not local.called and not cloud.called
                assert await ce.async_unload(entry.entry_id)
    finally:
        await hass.async_stop(force=True)


if __name__ == "__main__":
    if len(sys.argv) == 3:
        asyncio.run(boot(Path(sys.argv[1]), sys.argv[2] == "old"))
    else:
        with tempfile.TemporaryDirectory() as work:
            folder = Path(work)
            (folder / "configuration.yaml").write_text("{}")
            component = Path("custom_components") / DOMAIN
            with ZipFile(sys.argv[1]) as archive:
                for name in archive.namelist():
                    if name.startswith(f"{component}/"):
                        archive.extract(name, folder)
            subprocess.run([sys.executable, __file__, work, "old"], check=True)
            shutil.rmtree(folder / component)
            shutil.copytree(
                Path(__file__).resolve().parents[1] / component,
                folder / component,
                ignore=shutil.ignore_patterns("__pycache__"),
            )
            subprocess.run([sys.executable, __file__, work, "new"], check=True)
