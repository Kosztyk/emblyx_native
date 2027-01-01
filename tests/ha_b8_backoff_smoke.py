"""Actual HA timers, a simulated outage, recovery and no intercom writes."""

import asyncio
import tempfile
from pathlib import Path
from unittest.mock import patch

from ha_broker_smoke import SERIAL, config_entry, until
from ha_embedded_smoke import run
from ha_upgrade import DOMAIN, snapshot
from homeassistant.helpers import entity_registry as er
from test_lan_health import BATTERY, IP


async def exercise(hass):
    from custom_components.emblyx_native import api, coordinator

    ce = hass.config_entries
    registry = er.async_get(hass)
    entry = config_entry(
        DOMAIN,
        {"mode": "cloud", "node_id": SERIAL, "refresh_token": "fixture"},
        {
            "local_host": IP,
            "allow_insecure_local": True,
            "poll_profile": "performance",
            "mqtt_enabled": False,
        },
        SERIAL,
    )
    calls = []
    online = False
    local_ok = False

    def cloud(node_id):
        assert node_id == SERIAL
        data = snapshot()
        data["status"]["connectivity"]["connected"] = online
        return data

    def local(endpoint):
        assert endpoint in ("battery", "ipaddress")
        calls.append(endpoint)
        if not local_ok:
            raise api.ApiError("Simulated outage")
        return BATTERY if endpoint == "battery" else IP

    def state(key):
        eid = registry.async_get_entity_id("sensor", DOMAIN, f"{SERIAL}_{key}")
        return hass.states.get(eid)

    with (
        patch(
            "custom_components.emblyx_native.async_get_clientsession", return_value=None
        ),
        patch.object(api.LocalClient, "call", side_effect=local),
        patch.object(api.RainMakerClient, "node", side_effect=cloud),
        patch.object(api.RainMakerClient, "set_param") as send,
        # HA rounds to the second before staggering its ordinary poll. Keep
        # that poll at least 0.5 s away so the 0.15 s fallback runs first.
        patch("homeassistant.helpers.update_coordinator.randint", return_value=500_000),
        patch.object(coordinator, "_FALLBACK_STARTUP", 0.15),
        patch.object(coordinator, "_FALLBACK_DELAY", 0.1),
        patch.dict(coordinator.PROFILE_INTERVALS, {"performance": (15, 15, 1)}),
        patch.dict(coordinator._FALLBACK_INTERVALS, {"performance": 0.25}),
    ):
        await ce.async_add(entry)
        c = entry.runtime_data
        await until(lambda: c._http_failures == 4, "consecutive local failures")
        assert c._lan_poll.update_interval is None
        assert c.http_interval == 2
        assert calls == ["battery"] * 5, calls
        assert state("preferred_route").attributes["http_backup"] == "retrying"
        assert state("preferred_route").attributes["active_communication"] == "none"
        # Wait beyond the baseline performance interval. That timer must not
        # bypass the longer fallback delay.
        await asyncio.sleep(1.15)
        assert calls == ["battery"] * 5, calls
        for expected in [30, 60, 120, 240, 300, 300]:
            await c._cloud_poll.async_refresh()
            assert (
                state("preferred_route").attributes["cloud_interval_seconds"]
                == expected
            )
            assert c._cloud_poll.update_interval.total_seconds() == expected
        print("PASS  Backoff beats the normal HA schedule and caps cloud retries")
        local_ok = True
        await until(lambda: c.data.local_ok is True, "successful automatic retry")
        assert c.http_interval == 0.25
        assert state("preferred_route").attributes["active_communication"] == "lan"
        online = True
        await c._cloud_poll.async_refresh()
        assert c._fallback_timer is None and not c._http_fallback
        assert c._lan_poll.update_interval.total_seconds() == 1
        assert c._cloud_poll.update_interval.total_seconds() == 15
        attrs = state("preferred_route").attributes
        assert (
            attrs["active_communication"] == "cloud"
            and attrs["connection_health"] == "healthy"
        )
        assert attrs["last_fallback_reason"] == "cloud_offline"
        assert await ce.async_unload(entry.entry_id)
        send.assert_not_awaited()
        print("PASS  Success restores both normal timers and retains the reason")


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as work:
        asyncio.run(run(Path(work), exercise))
