"""Verify automatic MQTT, cloud and HTTP failover on real HA and loopback MQTT."""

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
    from custom_components.emblyx_native import api, coordinator, mqtt_bridge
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
    commands, unexpected, cloud, local = [], [], [], []
    cloud_mode = "online"
    timeout_cancelled = asyncio.Event()
    probe = ["getbattery", "getip"]

    async def simulated_request(_session, method, url, **kwargs):
        if url.startswith(api.CLOUD_URL + "/"):
            if url.endswith("/login2") and method == "POST":
                return {"accesstoken": "test-access", "refreshtoken": "fixture"}
            if url.endswith("/user/nodes") and method == "GET":
                cloud.append(cloud_mode)
                if cloud_mode == "hang":
                    try:
                        await asyncio.Event().wait()
                    finally:
                        timeout_cancelled.set()
                node = snapshot()
                node["status"]["connectivity"]["connected"] = cloud_mode == "online"
                return {"node_details": [node]}
        if method == "GET" and url.startswith(f"http://{IP}/api/"):
            route = url.rsplit("/", 1)[1]
            if route in probe:
                local.append(route)
                return {"getbattery": "3.73V • 52%", "getip": IP}[route]
        unexpected.append((method, url))
        raise AssertionError("Unexpected simulated request")

    def state(key):
        eid = registry.async_get_entity_id("sensor", DOMAIN, f"{SERIAL}_{key}")
        return hass.states.get(eid)

    # Shorten deadlines only. HA still schedules the retries and recovery reads.
    interval = 2
    with (
        patch(
            "custom_components.emblyx_native.async_get_clientsession", return_value=None
        ),
        patch.object(api, "request", side_effect=simulated_request),
        patch.object(api, "_LAN_SPACING", 0.0),
        patch.object(mqtt_bridge, "_SILENCE_SECONDS", 2),
        patch.object(coordinator, "_CLOUD_TIMEOUT", 0.25),
        patch.object(coordinator, "_FALLBACK_STARTUP", 0.25),
        patch.object(coordinator, "_FALLBACK_DELAY", 0.25),
        patch.dict(coordinator._FALLBACK_INTERVALS, {"eco": interval}),
        patch.dict(coordinator.PROFILE_INTERVALS, {"eco": (300, 6, None)}),
    ):
        await ce.async_add(entry)
        c = entry.runtime_data
        await until(lambda: c.node and c.mqtt_status == "listening", "bootstrap read")
        async with device(port, commands) as (publish, disconnected):
            await publish(CONFIG, discovery())
            await publish(BASE + "status", "online")
            await publish(BASE + "state", STATE)
            await until(lambda: c.mqtt_ready and c.cloud_paused, "healthy MQTT")
            # Cross the original silence deadline with one fresh telemetry update.
            await asyncio.sleep(1.2)
            await publish(BASE + "state", {**STATE, "battery": "48"})
            await asyncio.sleep(1.1)
            assert c.mqtt_ready and c.cloud_paused and c.data.level == 48
            assert cloud == ["online"] and not local
            route_attrs = state("preferred_route").attributes
            assert route_attrs["active_communication"] == "mqtt"
            assert route_attrs["connection_health"] == "healthy"
            assert route_attrs["cloud_backup"] == "paused"
            assert route_attrs["http_backup"] == "on_demand"
            assert route_attrs["last_command_result"] == "none"
            assert route_attrs["last_complete_update"]
            assert route_attrs["last_update_minutes_ago"] == 0
            assert route_attrs["staircase_light_availability"] == "offline"
            assert "cloud_interval_seconds" not in route_attrs
            assert "http_interval_seconds" not in route_attrs
            assert route_attrs["http_fallback_interval_seconds"] == interval
            assert "http_interval_seconds" not in state("local_api_status").attributes

            await until(
                lambda: c.mqtt_status == "stale" and len(cloud) == 2,
                "silent intercom triggering an immediate cloud read",
            )
            await asyncio.sleep(0.5)
            assert not disconnected.is_set() and c.mqtt.diagnostics["broker_connected"]
            assert not c.cloud_paused and c.preferred_route == "cloud"
            route_attrs = state("preferred_route").attributes
            assert route_attrs["active_communication"] == "cloud"
            assert route_attrs["last_fallback_reason"] == "mqtt_stale"
            assert route_attrs["connection_health"] == "fallback"
            assert c.mqtt_link_connected and not c.mqtt_state_fresh
            assert c.data.level == 46 and not local
            assert not c.polling["http_fallback_active"]
            print("PASS  Silent MQTT switched to cloud without waking HTTP", flush=True)

            cloud_mode = "hang"
            async with asyncio.timeout(2):
                await c._cloud_poll.async_refresh()
            assert timeout_cancelled.is_set() and not c._cloud_poll.last_update_success
            await until(
                lambda: c.data.local_ok and c.preferred_route == "lan",
                "first automatic HTTP check",
            )
            assert c.polling["http_fallback_active"]
            assert c.polling["http_interval_seconds"] == interval
            assert (
                state("preferred_route").attributes["http_interval_seconds"] == interval
            )
            assert state("local_api_status").attributes["http_polling"] == "fallback"
            route_attrs = state("preferred_route").attributes
            assert route_attrs["active_communication"] == "lan"
            assert route_attrs["http_backup"] == "active"
            assert route_attrs["last_fallback_reason"] == "cloud_timeout"
            assert c.data.level == 52 and local == probe
            await until(lambda: len(local) >= 3, "repeat automatic HTTP check")
            assert local == [*probe, "getbattery"] and not disconnected.is_set()
            assert state("local_ip").attributes["source"] == "http_cached"
            print("PASS  Cloud timeout started recurring HTTP checks", flush=True)

            cloud_mode = "online"
            await until(lambda: c.preferred_route == "cloud", "scheduled cloud retry")
            assert cloud == ["online", "online", "hang", "online"]
            assert c.mqtt_status == "stale" and c.data.level == 46
            assert not c.polling["http_fallback_active"]
            assert c.polling["http_interval_seconds"] is None
            checks = local.copy()
            await asyncio.sleep(interval + 0.5)
            assert local == checks
            print("PASS  Cloud recovered automatically and HTTP stopped", flush=True)

            # A successful cloud response can still report an offline intercom.
            cloud_mode = "offline"
            await c._cloud_poll.async_refresh()
            await until(lambda: len(local) >= len(checks) + 1, "offline cloud fallback")
            assert c.polling["http_fallback_active"] and c.data.level == 52
            await publish(BASE + "state", {**STATE, "battery": "49"})
            await until(lambda: c.mqtt_ready and c.cloud_paused, "fresh MQTT recovery")
            assert c.preferred_route == "mqtt" and c.data.level == 49
            route_attrs = state("preferred_route").attributes
            assert route_attrs["last_fallback_reason"] == "cloud_offline"
            assert route_attrs["cloud_backup"] == "paused"
            assert route_attrs["http_backup"] == "on_demand"
            assert route_attrs["active_communication"] == "mqtt"
            assert not c.polling["http_fallback_active"]
            assert not disconnected.is_set() and not commands and not unexpected
            assert await ce.async_unload(entry.entry_id)
            print(
                "PASS  Fresh MQTT cleared fallback without sending commands", flush=True
            )


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as work:
        asyncio.run(run(Path(work), exercise))
