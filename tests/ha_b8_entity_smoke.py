"""HA lifecycle check with a local MQTT fixture and accelerated display timers."""

import asyncio
import tempfile
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import patch

from ha_broker_smoke import BASE, HOST, SERIAL, config_entry, discovery, until
from ha_embedded_smoke import CONFIG, PASSWORD, USER, device, occupied, run
from ha_upgrade import DOMAIN
from homeassistant.helpers import entity_registry as er
from homeassistant.helpers.event import async_track_time_interval
from test_mqtt_bridge import STATE


async def exercise(hass):
    from custom_components.emblyx_native import api, connection, sensor
    from custom_components.emblyx_native.embedded_settings import encode_password

    ce = hass.config_entries
    registry = er.async_get(hass)
    async with occupied() as port:
        pass
    entry = config_entry(
        DOMAIN,
        {"mode": "mqtt", "node_id": SERIAL},
        {
            "mqtt_enabled": True,
            "embedded_enabled": True,
            "embedded_bind": HOST,
            "embedded_port": port,
            "embedded_device_ip": HOST,
            "embedded_username": USER,
            "embedded_password": await hass.async_add_executor_job(
                encode_password, PASSWORD
            ),
            "poll_profile": "eco",
        },
        SERIAL,
    )
    commands = []
    activated = []
    cancel = []

    def state(key, domain="sensor"):
        eid = registry.async_get_entity_id(domain, DOMAIN, f"{SERIAL}_{key}")
        return hass.states.get(eid) if eid else None

    def track(h, fn, delta):
        """Shorten the timer only, while preserving Home Assistant bookkeeping."""
        assert delta == timedelta(minutes=1)
        activated.append(fn)
        stop = async_track_time_interval(h, fn, timedelta(seconds=0.07))

        def off():
            cancel.append(fn)
            stop()

        return off

    shift = 0

    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime.now(tz) + timedelta(minutes=shift)

    with (
        patch(
            "custom_components.emblyx_native.async_get_clientsession", return_value=None
        ),
        patch.object(api, "request", side_effect=AssertionError("web request")) as web,
        patch.object(sensor, "datetime", Clock),
        patch.object(connection, "datetime", Clock),
        patch.object(sensor, "async_track_time_interval", side_effect=track),
    ):
        await ce.async_add(entry)
        c = entry.runtime_data
        await until(lambda: c.mqtt_status == "listening", "listener")

        async def before(publish):
            # Deliver an event on a freshly authenticated connection before
            # the first state message and outgoing command subscription.
            await publish(BASE + "event/ring", {"event_type": "ring"}, retain=False)
            await until(
                lambda: (
                    state("ring_event", "event")
                    and state("ring_event", "event").attributes.get("source") == "mqtt"
                ),
                "first live event",
            )
            print(
                "PASS  early ring before status, state and command subscription",
                flush=True,
            )
            assert not c.mqtt_ready
            await publish(CONFIG, discovery())
            await publish(BASE + "status", "online")
            await publish(
                BASE + "state", {**STATE, "uptime": datetime.now(UTC).isoformat()}
            )
            await until(
                lambda: state("uptime") and state("uptime").state == "0 minutes",
                "early uptime",
            )
            assert state("mqtt_connectivity", "binary_sensor").state == "on"
            assert not state("mqtt_connectivity", "binary_sensor").attributes[
                "command_ready"
            ]
            assert state("mqtt_connectivity", "binary_sensor").attributes[
                "telemetry_fresh"
            ]
            print("PASS  full telemetry separately from command readiness", flush=True)

        async with device(port, commands, preload=before):
            await until(lambda: c.mqtt_ready, "commands")
            count = c.mqtt.traffic.total
            assert len(activated) == 2
            assert state("preferred_route").attributes["last_update_minutes_ago"] == 0
            shift = 2
            await until(
                lambda: (
                    state("uptime").state == "2 minutes"
                    and state("preferred_route").attributes["last_update_minutes_ago"]
                    == 2
                ),
                "timer",
            )
            assert c.mqtt.traffic.total == count
            assert not commands
            web.assert_not_awaited()
            print("PASS  scheduled age+uptime without network traffic", flush=True)
            assert await ce.async_unload(entry.entry_id)
            assert set(cancel) == set(activated)
            print("PASS  both timer callbacks unsubscribed", flush=True)


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as work:
        asyncio.run(run(Path(work), exercise))
