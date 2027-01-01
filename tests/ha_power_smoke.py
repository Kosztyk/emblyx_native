"""Use actual HA timers and an authenticated loopback client. All web APIs are simulated."""

import asyncio
import tempfile
from pathlib import Path
from unittest.mock import patch

from ha_broker_smoke import BASE, HOST, SERIAL, config_entry, discovery, until
from ha_embedded_smoke import CONFIG, PASSWORD, USER, device, occupied, run
from ha_upgrade import DOMAIN, snapshot
from homeassistant.helpers import entity_registry as er
from test_lan_health import IP
from test_mqtt_bridge import STATE


async def exercise(hass):
    from custom_components.emblyx_native import api, diagnostics
    from custom_components.emblyx_native.embedded_settings import encode_password

    ce = hass.config_entries
    registry = er.async_get(hass)
    async with occupied() as port:
        pass
    entry = config_entry(
        DOMAIN,
        {"mode": "cloud", "node_id": SERIAL, "refresh_token": "fixture"},
        {
            "local_host": IP,
            "allow_insecure_local": True,
            "mqtt_enabled": True,
            "embedded_enabled": True,
            "embedded_bind": HOST,
            "embedded_device_ip": HOST,
            "embedded_port": port,
            "embedded_username": USER,
            "embedded_password": await hass.async_add_executor_job(
                encode_password, PASSWORD
            ),
            "cloud_enabled": True,
            "pause_cloud_on_mqtt": True,
            "poll_profile": "eco",
        },
        SERIAL,
    )
    commands = []
    cloud = []
    local = []

    async def simulated_request(_session, method, url, **kwargs):
        if url.startswith(api.CLOUD_URL + "/"):
            cloud.append(method)
            if url.endswith("/login2") and method == "POST":
                return {"accesstoken": "test-access", "refreshtoken": "fixture"}
            if url.endswith("/user/nodes") and method == "GET":
                return {"node_details": [snapshot()]}
        if method == "GET" and url.startswith(f"http://{IP}/api/"):
            route = url.rsplit("/", 1)[1]
            local.append(route)
            return {"getbattery": "3.70V • 46%", "getip": IP}[route]
        raise AssertionError("Unexpected simulated request")

    def state(key):
        eid = registry.async_get_entity_id("sensor", DOMAIN, f"{SERIAL}_{key}")
        return hass.states.get(eid)

    async def report(publish):
        await publish(CONFIG, discovery())
        await publish(BASE + "status", "online")
        await publish(BASE + "state", STATE)
        await until(
            lambda: c.mqtt_ready and c.polling["cloud_polling_paused"], "pause polling"
        )
        await hass.async_block_till_done()

    with (
        patch(
            "custom_components.emblyx_native.async_get_clientsession", return_value=None
        ),
        patch.object(api, "request", side_effect=simulated_request),
    ):
        await ce.async_add(entry)
        c = entry.runtime_data
        await until(lambda: c.node and c.mqtt_status == "listening", "bootstrap read")
        assert cloud == ["POST", "GET"] and not local, (cloud, local)
        assert state("cloud_requests").state == "2"
        assert registry.async_get(state("local_ip").entity_id).hidden
        cloud_id = registry.async_get_entity_id(
            "binary_sensor", DOMAIN, f"{SERIAL}_connectivity"
        )
        async with device(port, commands) as (publish, _):
            await report(publish)
            assert state("mqtt_messages").state == "3"
            assert not registry.async_get(state("local_ip").entity_id).hidden
            attrs = hass.states.get(cloud_id).attributes
            assert (
                attrs["polling_status"] == "paused"
                and attrs["last_known"]
                and attrs["last_success"]
            )
            assert state("http_requests").state == "0"
            assert state("preferred_route").attributes["cloud_polling_paused"]
            assert c.polling["cloud_interval_seconds"] is None
            # Cross a full disconnect-poll interval with the real HA timer.
            await asyncio.sleep(17)
            assert cloud == ["POST", "GET"] and not local
            assert c.mqtt_ready and c.preferred_route == "mqtt"
            assert state("local_api_status").state == "on_demand"
            print(
                "PASS  Live MQTT stopped the 15 s cloud timer, zero scheduled HTTP probes",
                flush=True,
            )
        await until(lambda: len(cloud) >= 3, "immediate RainMaker recovery")
        assert (
            not c.polling["cloud_polling_paused"]
            and c.polling["cloud_interval_seconds"] == 15
        )
        assert c.preferred_route == "cloud" and not local
        await asyncio.sleep(17)
        assert cloud == ["POST", "GET", "GET", "GET"] and not local, (cloud, local)
        assert state("cloud_requests").state == "4"
        assert registry.async_get(state("local_ip").entity_id).hidden
        assert hass.states.get(cloud_id).attributes["polling_status"] == "scheduled"
        print(
            "PASS  MQTT loss caused an immediate cloud check and the next scheduled check",
            flush=True,
        )
        async with device(port, commands) as (publish, _):
            await report(publish)
            assert state("mqtt_messages").state == "6"
            assert not local and c.polling["cloud_polling_paused"]
            ok, *_ = await c.async_probe_local()
            assert ok and local == ["getbattery", "getip"], local
            await hass.async_block_till_done()
            assert state("http_requests").state == "2"
            assert state("local_ip").attributes["source"] == "http"
            exported = await diagnostics.async_get_config_entry_diagnostics(hass, entry)
            assert {k: v["total"] for k, v in exported["communication"].items()} == {
                "cloud_requests": 4,
                "http_requests": 2,
                "mqtt_messages": 6,
            }
            assert not commands
            assert await ce.async_unload(entry.entry_id)
            print(
                "PASS  MQTT recovery paused polling again, all three counters matched simulated traffic",
                flush=True,
            )


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as work:
        asyncio.run(run(Path(work), exercise))
