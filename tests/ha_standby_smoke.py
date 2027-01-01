"""Replay standby, silence and recovery in real HA using a loopback intercom."""

import asyncio
import tempfile
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from ha_broker_smoke import BASE, HOST, SERIAL, config_entry, discovery, until
from ha_embedded_smoke import CONFIG, PASSWORD, USER, device, occupied, run
from ha_upgrade import DOMAIN, snapshot
from homeassistant.core import callback
from homeassistant.helpers import entity_registry as er
from homeassistant.helpers.event import async_track_state_change_event
from test_lan_health import IP
from test_mqtt_bridge import STATE

STANDBY = {
    **STATE,
    "system_status": "Standby, optimizing battery life",
    "battery": "44",
}


class Clock:
    """Advance just MQTT's timers and the coordinator's reading ages."""

    def __init__(self):
        self.elapsed = 0.0
        self.timers = []

    def time(self):
        return self.elapsed

    def call_at(self, when, fn, *args):
        handle = asyncio.TimerHandle(when, fn, args, asyncio.get_running_loop())
        self.timers.append((handle, fn, args))
        return handle

    def advance_to(self, seconds):
        assert self.elapsed < seconds
        self.elapsed = seconds
        pending, self.timers = self.timers, []
        for handle, fn, args in pending:
            if not handle.cancelled():
                if handle.when() <= seconds:
                    fn(*args)
                else:
                    self.timers.append((handle, fn, args))


async def exercise(hass):
    from custom_components.emblyx_native import api, coordinator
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
    clock = Clock()
    waiting = asyncio.Event()
    release = asyncio.Event()

    async def cloud(node_id):
        assert node_id == SERIAL
        result = snapshot()
        if clock.elapsed:
            waiting.set()
            await release.wait()
            result["params"]["Emblyx"]["Battery"] = "3.67V • 42%"
        return result

    def state(key, domain="sensor"):
        eid = registry.async_get_entity_id(domain, DOMAIN, f"{SERIAL}_{key}")
        return hass.states.get(eid)

    def check_readings(level):
        battery = state("battery_level").state
        assert battery not in ("unknown", "unavailable") and float(battery) == level, (
            battery
        )
        assert state("ring_status", "binary_sensor").state == "off"
        assert state("status").state == STANDBY["system_status"]

    def check_metadata(*, stale):
        for key, expected in (
            ("firmware", "3.9.19"),
            ("unlock_status", STANDBY["open_config"]),
        ):
            item = state(key)
            assert item.state == expected, item
            assert item.attributes["source"] == "mqtt"
            assert item.attributes["last_known"] is item.attributes["stale"] is stale
        if stale:
            assert state("mqtt_open_config", "select").state == "unavailable"

    async def check_takeover(deadline, previous_level, expected_reads, *, quiet=False):
        """Hold the cloud response so HA must bridge the gap between readings."""
        tracked = [
            state("battery_level").entity_id,
            state("ring_status", "binary_sensor").entity_id,
            state("status").entity_id,
        ]
        gaps = []

        @callback
        def changed(event):
            value = event.data["new_state"]
            if value is None or value.state in ("unavailable", "unknown"):
                gaps.append(event.data["entity_id"])

        waiting.clear()
        release.clear()
        cancel = async_track_state_change_event(hass, tracked, changed)
        try:
            clock.advance_to(deadline)
            await asyncio.wait_for(waiting.wait(), 3)
            assert not c.mqtt_ready and not c.cloud_paused
            assert not c.mqtt.available("open")
            assert c.mqtt_status == "stale"
            assert c.mqtt.standby_responsive is quiet
            check_readings(previous_level)
            release.set()
            await until(
                lambda: c.live_node and c.preferred_route == "cloud", "takeover"
            )
            await hass.async_block_till_done()
            check_readings(42)
            check_metadata(stale=True)
            assert not gaps, gaps
            assert reads.await_count == expected_reads
            assert c._cloud_poll.update_interval.total_seconds() == (
                300 if quiet else 15
            )
            assert state("http_requests").state == "0"
        finally:
            release.set()
            cancel()

    with (
        patch(
            "custom_components.emblyx_native.async_get_clientsession", return_value=None
        ),
        patch.object(coordinator, "monotonic", clock.time),
        patch.object(api.RainMakerClient, "node", side_effect=cloud) as reads,
        patch.object(api.LocalClient, "call", side_effect=AssertionError("LAN")) as lan,
        patch.object(api.RainMakerClient, "set_param") as writes,
    ):
        await ce.async_add(entry)
        c = entry.runtime_data
        await until(lambda: c.live_node and c.mqtt_status == "listening", "bootstrap")
        # Leave HA, the broker and TCP keepalives on their real event loop.
        with patch.object(c.mqtt, "hass", SimpleNamespace(loop=clock)):
            async with device(port, commands) as (publish, _):
                await publish(CONFIG, discovery())
                await publish(BASE + "status", "online")
                await publish(BASE + "state", STANDBY)
                await until(lambda: c.cloud_paused, "standby")
                await hass.async_block_till_done()
                complete = c.mqtt.last_complete_update
                assert complete
                check_readings(44)
                check_metadata(stale=False)
                # The observed 3.9.19 sequence has live messages at +7:07
                # and +17:11 without a second complete state report.
                for elapsed in (427, 1031):
                    clock.advance_to(elapsed)
                    await publish(BASE + "status", "online", retain=False)
                clock.advance_to(1200)
                await hass.async_block_till_done()
                assert c.mqtt_ready and c.preferred_route == "mqtt" and c.cloud_paused
                assert c.mqtt.last_complete_update == complete
                assert c._cloud_poll.update_interval is None
                reads.assert_awaited_once()
                check_readings(44)
                print(
                    "PASS  Live standby kept MQTT primary without refreshing readings"
                )

                # The socket is still open, but even heartbeats have stopped.
                await check_takeover(1800, 44, 2)
                print("PASS  Silence resumed RainMaker without a gap or HTTP probe")

            await until(lambda: c.mqtt_status == "listening", "disconnected socket")
            check_metadata(stale=True)
            async with device(port, commands) as (publish, _):
                await publish(BASE + "status", "online")
                assert not c.mqtt_ready and not c.cloud_paused
                check_metadata(stale=True)
                await publish(CONFIG, discovery())
                await publish(BASE + "state", STANDBY)
                await until(lambda: c.cloud_paused, "priority restored")
                assert c.preferred_route == "mqtt"
                check_readings(44)
                check_metadata(stale=False)
                assert reads.await_count == 2
                print("PASS  Reconnection needed a live state to pause polling again")

                # The next session reports every 10:04. Repeated heartbeats
                # allow some jitter but cannot keep a reading fresh forever.
                origin = clock.elapsed
                complete = c.mqtt.last_complete_update
                for elapsed in range(604, 3600, 604):
                    clock.advance_to(origin + elapsed)
                    await publish(BASE + "status", "online", retain=False)
                    assert c.cloud_paused
                attrs = state("mqtt_status").attributes
                assert attrs["heartbeat_interval_seconds"] == 604
                assert attrs["silence_timeout_seconds"] == 755
                assert c.mqtt.last_complete_update == complete
                assert reads.await_count == 2
                await check_takeover(origin + 3600, 44, 3, quiet=True)
                # The final heartbeat was at +3020s. Loss is detected at
                # +3775s, before the next five-minute cloud check is due.
                await check_takeover(origin + 3776, 42, 4)
                print("PASS  Eco resumed 15 s polling after the 300 s standby backup")
                assert not commands
                writes.assert_not_awaited()
                lan.assert_not_awaited()
                assert await ce.async_unload(entry.entry_id)
                assert all(handle.cancelled() for handle, *_ in clock.timers)


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as work:
        asyncio.run(run(Path(work), exercise))
