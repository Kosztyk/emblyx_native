"""HA end-to-end test of a fresh Native-only entry with its own MQTT client.

Use the environments described in ha_broker_smoke.py and run
    .ha/bin/python tests/ha_independent_smoke.py .broker/bin/python
The broker and simulated intercom are isolated on loopback. Home Assistant's
MQTT integration is never configured and there are no HTTP or cloud clients.
"""

import asyncio
import json
import sys
import tempfile
from pathlib import Path
from unittest.mock import patch

from ha_broker_smoke import BASE, HOST, SERIAL, UID, config_entry, discovery, run, until

# Every advertised capability must have a stable Native counterpart.
NATIVE_KEYS = {
    "open": "unlock",
    "light": "light",
    "restart": "restart",
    "mode": "operation",
    "config": "mqtt_config",
    "system_status": "status",
    "open_config": "mqtt_open_config",
    "dashboard": "dashboard",
    "charging": "battery_charging",
    "chatbot": "mqtt_chatbot",
    "battery": "battery_level",
    "ring_sensor": "ring_status",
    "alert": "alert",
    "voltage": "battery_voltage",
    "door_sensor": "door_signal",
    "active": "mqtt_active",
    "phone": "mqtt_phone",
    "uptime": "uptime",
    "backup": "mqtt_backup",
    "reset": "mqtt_reset",
    "ring_event": "ring_event",
    "door_event": "door_event",
}


async def assert_no_retained_commands(port, publish):
    """A late subscriber must never receive old commands, even after reload."""
    import paho.mqtt.client as paho

    loop = asyncio.get_running_loop()
    client = paho.Client(paho.CallbackAPIVersion.VERSION2, client_id="late-observer")
    subscribed = asyncio.Event()
    barrier = asyncio.Event()
    seen = []
    marker = "test/end"
    topics = [(BASE + key + "/set", 0) for key in ("open", "active", "mode")]
    client.on_connect = lambda c, *_: c.subscribe([*topics, (marker, 0)])
    client.on_subscribe = lambda *_: loop.call_soon_threadsafe(subscribed.set)

    def receive(_, __, message):
        if message.topic == marker:
            loop.call_soon_threadsafe(barrier.set)
        elif message.topic.endswith("/set"):
            loop.call_soon_threadsafe(seen.append, message.topic)

    client.on_message = receive
    await asyncio.to_thread(client.connect, HOST, port)
    client.loop_start()
    try:
        await asyncio.wait_for(subscribed.wait(), 5)
        await publish(marker, "done", False)
        await asyncio.wait_for(barrier.wait(), 5)
        assert not seen, seen
    finally:
        client.disconnect()
        await asyncio.to_thread(client.loop_stop)


async def exercise_independent(hass, port, publish, commands):
    from homeassistant import config_entries
    from homeassistant.helpers import device_registry as dr
    from homeassistant.helpers import entity_registry as er
    from test_mqtt_bridge import STATE

    from custom_components.emblyx_native import api, broker, diagnostics

    ce = hass.config_entries
    baseline = {entry.entry_id for entry in ce.async_entries()}
    settings = {
        "mqtt_host": HOST,
        "mqtt_port": port,
        "mqtt_tls": False,
        "mqtt_enabled": True,
        "poll_profile": "eco",
    }
    registry = er.async_get(hass)
    devices = dr.async_get(hass)
    other = "emblyx/AB12AB12AB12/"
    snapshot = dict(STATE)
    metadata = discovery()
    specs = metadata["components"]
    assert len(specs) == 22 and NATIVE_KEYS.keys() == specs.keys()

    def state(key, domain="sensor"):
        entity = registry.async_get_entity_id(
            domain, "emblyx_native", f"{SERIAL}_{key}"
        )
        return hass.states.get(entity) if entity else None

    def identities():
        assert not ce.async_entries("mqtt") and "mqtt" not in hass.config.components
        assert {entry.entry_id for entry in ce.async_entries()} == baseline | {
            native.entry_id
        }
        assert native.runtime_data.cloud is None and native.runtime_data.local is None
        registered = dr.async_entries_for_config_entry(devices, native.entry_id)
        assert len(registered) == 1
        assert registered[0].config_entry_id == native.entry_id
        rows = er.async_entries_for_config_entry(registry, native.entry_id)
        assert all(
            row.device_id == registered[0].id and row.platform == native.domain
            for row in rows
        )
        return {row.unique_id: (row.id, row.entity_id, row.device_id) for row in rows}

    async def await_retained(c):
        await until(
            lambda: c.mqtt_status == "awaiting_live",
            "retained data needs a fresh packet",
        )
        assert c.mqtt_matched and not c.mqtt_ready
        assert c.preferred_route != "mqtt" and not c.action_available("unlock")

    def verify_capabilities():
        for key, spec in specs.items():
            platform = spec["platform"]
            eid = registry.async_get_entity_id(
                platform, native.domain, f"{SERIAL}_{NATIVE_KEYS[key]}"
            )
            assert eid, key
            row = registry.async_get(eid)
            assert not row.disabled_by, key
            entity = hass.states.get(eid)
            assert entity, eid
            if key == "light":
                assert entity.state == "unavailable"
            elif key == "phone":
                assert entity.attributes["mode"] == "password"
                assert snapshot["phone"] not in str(entity.as_dict())
            elif platform == "select":
                assert entity.state == snapshot[key], (key, entity.state)
                assert list(entity.attributes["options"]) == spec["options"], key
            elif platform == "binary_sensor":
                assert entity.state == snapshot[key].lower()
            elif key in ("battery", "voltage"):
                assert float(entity.state) == float(snapshot[key])
            elif key in ("system_status", "dashboard"):
                assert entity.state == snapshot[key]
            elif key == "uptime":
                assert entity.attributes["boot_time"] == snapshot[key]
                assert entity.state not in ("unknown", "unavailable")
            elif platform == "event":
                assert entity.state == "unknown"
        assert state("firmware").state == "3.9.19"
        broker_attrs = state("mqtt_status").attributes
        assert broker_attrs["broker_source"] == "manual"
        assert broker_attrs["broker_connected"] and broker_attrs["device_metadata"]
        assert broker_attrs["last_live_message"] and broker_attrs["state_received"]
        assert state("mqtt_connectivity", "binary_sensor").state == "on"
        assert state("preferred_route").state == "mqtt"

    with (
        patch(
            "custom_components.emblyx_native.async_get_clientsession", return_value=None
        ),
        patch.object(
            api.LocalClient, "call", side_effect=AssertionError("HTTP request")
        ) as local,
        patch.object(
            api.RainMakerClient, "node", side_effect=AssertionError("cloud read")
        ) as read,
        patch.object(
            api.RainMakerClient, "set_param", side_effect=AssertionError("cloud write")
        ) as write,
    ):
        await publish(BASE + "status", "online")
        await publish(BASE + "state", snapshot)
        await publish(BASE + "event/ring", {"event_type": "ring"})
        found = await broker.async_discover(hass, settings, timeout=5)
        assert set(found) == {SERIAL} and found[SERIAL]
        await publish(f"homeassistant/device/{UID}/config", metadata)
        assert not ce.async_entries("mqtt") and not commands
        native = config_entry(
            "emblyx_native", {"mode": "mqtt", "node_id": SERIAL}, settings, SERIAL
        )
        await ce.async_add(native)
        assert native.state == config_entries.ConfigEntryState.LOADED, native.reason
        c = native.runtime_data
        await await_retained(c)
        await publish(other + "status", "online", False)
        await publish(other + "state", dict(snapshot, battery="98"), False)
        assert not c.mqtt_ready and not commands
        await publish(BASE + "status", "online", False)
        await publish(BASE + "state", snapshot, False)
        await until(
            lambda: c.mqtt_ready and c.mqtt.available("backup"),
            "standalone transport and metadata",
        )
        await until(
            lambda: state("mqtt_backup", "select") and state("door_event", "event"),
            "entity registration",
        )
        await hass.async_block_till_done()
        initial = identities()
        verify_capabilities()
        assert c.preferred_route == "mqtt" and not c.action_available("light")
        assert snapshot["phone"] not in json.dumps(
            await diagnostics.async_get_config_entry_diagnostics(hass, native)
        )
        assert not commands
        print(
            "PASS  Standalone discovery, one Native device, no HA MQTT entry, all 22 counterparts and masked phone"
        )

        await publish(other + "event/ring", {"event_type": "ring"}, False)
        await publish(other + "event/door", {"event_type": "open"}, False)
        await publish(other + "state", dict(snapshot, battery="99"))
        snapshot.update(battery="42", charging="ON")
        await publish(BASE + "state", snapshot)
        await until(
            lambda: state("battery_charging", "binary_sensor").state == "on",
            "charging push",
        )
        assert c.data.level == 42
        assert state("ring_event", "event").state == "unknown"
        assert state("door_event", "event").state == "unknown"
        for key, suffix, kind in (
            ("ring_event", "ring", "ring"),
            ("door_event", "door", "open"),
        ):
            await publish(BASE + "event/" + suffix, {"event_type": kind}, False)
            await until(
                lambda key=key, kind=kind: (
                    state(key, "event").attributes.get("event_type") == kind
                ),
                key,
            )
            assert state(key, "event").attributes["source"] == "mqtt"
        print(
            "PASS  Retained and wrong-serial events ignored, direct telemetry, ring and door reports delivered"
        )

        for idx, (key, topic, target) in enumerate(
            (
                ("mqtt_active", "active", "More Battery"),
                ("operation", "mode", "Disabled"),
            ),
            start=1,
        ):
            select = state(key, "select")
            assert select.state == snapshot[topic]
            assert target in select.attributes["options"]
            await hass.services.async_call(
                "select",
                "select_option",
                {"entity_id": select.entity_id, "option": target},
                blocking=True,
            )
            await until(lambda idx=idx: len(commands) == idx, "standalone select")
            assert commands[-1] == (BASE + topic + "/set", target.encode(), False, 0)
            assert state(key, "select").state == snapshot[topic]
            snapshot[topic] = target
            await publish(BASE + "state", snapshot)
            await until(
                lambda key=key, target=target: state(key, "select").state == target,
                "direct readback",
            )
        snapshot.update(mode="Manual Unlock")
        await publish(BASE + "state", snapshot)
        await until(
            lambda: state("operation", "select").state == "Manual Unlock",
            "device mode change",
        )
        unlock = state("unlock", "button").entity_id
        await hass.services.async_call(
            "button", "press", {"entity_id": unlock}, blocking=True
        )
        await until(lambda: len(commands) == 3, "one simulated direct unlock")
        assert commands[-1] == (BASE + "open/set", b"PRESS", False, 0)
        print(
            "PASS  Two explicit simulated settings and one unlock, with state readback and no unsolicited commands"
        )

        await publish(BASE + "status", "offline")
        await until(lambda: not c.mqtt_ready, "standalone offline")
        assert not c.action_available("unlock")
        await publish(BASE + "status", "online")
        await publish(BASE + "state", snapshot)
        await until(lambda: c.mqtt_ready, "standalone recovery")
        assert await ce.async_reload(native.entry_id)
        await await_retained(native.runtime_data)
        await until(lambda: state("ring_event", "event"), "ring entity after reload")
        previous_ring = state("ring_event", "event").state
        await publish(BASE + "event/ring", {"event_type": "ring"}, False)
        await until(
            lambda: (
                state("ring_event", "event").state != previous_ring
                and state("ring_event", "event").attributes.get("source") == "mqtt"
            ),
            "first live ring after reload",
        )
        assert not native.runtime_data.mqtt_ready
        assert not native.runtime_data.action_available("unlock")
        await publish(BASE + "state", snapshot, False)
        await until(lambda: native.runtime_data.mqtt_ready, "live data after reload")
        assert not c.mqtt_ready
        assert identities() == initial
        assert native.runtime_data.preferred_route == "mqtt"
        await assert_no_retained_commands(port, publish)
        assert len(commands) == 3, commands
        local.assert_not_awaited()
        read.assert_not_awaited()
        write.assert_not_awaited()
        assert await ce.async_unload(native.entry_id)
        print(
            "PASS  Offline handling, first ring after reload, stable identities, no retained commands, HTTP or cloud calls"
        )


if __name__ == "__main__":
    if len(sys.argv) != 2:
        raise SystemExit("Pass the path to Python with amqtt 0.11.4 installed")
    with tempfile.TemporaryDirectory() as temp:
        asyncio.run(run(Path(temp), sys.argv[1], exercise_independent))
