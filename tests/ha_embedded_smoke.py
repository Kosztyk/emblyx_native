"""HA end-to-end coverage of Native's embedded broker on loopback only.

Run with the Home Assistant environment from ha_broker_smoke.py:
    .ha/bin/python tests/ha_embedded_smoke.py

Paho represents the intercom. No other broker, add-on or HA MQTT entry runs.
All cloud and LAN APIs are replaced with fixtures.
"""

import asyncio
import json
import sys
import tempfile
from contextlib import asynccontextmanager
from pathlib import Path
from unittest.mock import patch

import paho.mqtt.client as paho
from ha_broker_smoke import BASE, HOST, SERIAL, UID, config_entry, discovery, until
from ha_independent_smoke import NATIVE_KEYS
from ha_upgrade import DOMAIN
from ha_upgrade import snapshot as cloud_snapshot
from homeassistant import bootstrap, config_entries, core, loader
from homeassistant.helpers import entity_registry as er
from test_lan_health import IP
from test_mqtt_bridge import STATE

PASSWORD = "valid-password-for-test"
USER = "emblyx"
CONFIG = f"homeassistant/device/{UID}/config"


@asynccontextmanager
async def occupied(port=0):
    """Own a loopback port for the collision test, or prove it is free."""
    server = await asyncio.start_server(lambda r, w: w.close(), HOST, port)
    async with server:
        yield server.sockets[0].getsockname()[1]


@asynccontextmanager
async def device(port, commands, *, rejected=False, preload=None, request_birth=False):
    """Simulate a battery intercom using an independent MQTT 3.1.1 client."""
    loop = asyncio.get_running_loop()
    client = paho.Client(
        paho.CallbackAPIVersion.VERSION2,
        client_id="emblyx_" + SERIAL,
        clean_session=True,
        protocol=paho.MQTTv311,
        reconnect_on_failure=False,
    )
    client.username_pw_set(USER, "fixture-incorrect" if rejected else PASSWORD)
    client.will_set(BASE + "status", "offline", qos=1, retain=True)
    connack = loop.create_future()
    suback = loop.create_future()
    disconnected = asyncio.Event()
    client.on_connect = lambda c, u, f, reason, p: loop.call_soon_threadsafe(
        connack.set_result, reason
    )
    client.on_subscribe = lambda c, u, m, codes, p: loop.call_soon_threadsafe(
        suback.set_result, codes
    )
    client.on_disconnect = lambda *_: loop.call_soon_threadsafe(disconnected.set)
    birth = asyncio.Queue()

    def received(_client, _userdata, message):
        if request_birth and message.topic == "homeassistant/status":
            loop.call_soon_threadsafe(
                birth.put_nowait, (message.payload, message.qos, message.retain)
            )
            return
        loop.call_soon_threadsafe(
            commands.append,
            (message.topic, message.payload, message.qos, message.retain),
        )

    client.on_message = received

    async def publish(topic, data, *, qos=1, retain=True):
        payload = data if isinstance(data, str) else json.dumps(data)
        info = client.publish(topic, payload, qos=qos, retain=retain)
        await asyncio.to_thread(info.wait_for_publish, 4)
        assert info.is_published(), topic

    await asyncio.to_thread(client.connect, HOST, port, keepalive=30)
    client.loop_start()
    try:
        reason = await asyncio.wait_for(connack, 5)
        if rejected:
            assert reason.is_failure and reason.value in (134, 135), reason
            await asyncio.wait_for(disconnected.wait(), 5)
            yield None
            return
        assert not reason.is_failure, reason
        if preload:
            await preload(publish)
        topics = [(BASE + "+/set", 0)]
        if request_birth:
            topics.append(("homeassistant/status", 1))
        rc, _ = client.subscribe(topics)
        assert rc == paho.MQTT_ERR_SUCCESS
        codes = await asyncio.wait_for(suback, 5)
        assert [code.value for code in codes] == [0] * len(topics), codes
        if request_birth:
            assert await asyncio.wait_for(birth.get(), 5) == (b"online", 0, True)
        yield publish, disconnected
        assert birth.empty(), "duplicate birth message"
    finally:
        client.disconnect()
        await asyncio.to_thread(client.loop_stop)


async def exercise(hass):
    from custom_components.emblyx_native import api, broker, diagnostics, embedded
    from custom_components.emblyx_native.embedded_settings import encode_password

    ce = hass.config_entries
    registry = er.async_get(hass)
    verifier = await hass.async_add_executor_job(encode_password, PASSWORD)
    settings = {
        "mqtt_enabled": True,
        "embedded_enabled": True,
        "embedded_bind": HOST,
        "embedded_username": USER,
        "embedded_password": verifier,
        "embedded_device_ip": HOST,
        "poll_profile": "eco",
    }
    legacy = {
        "local_host": IP,
        "allow_insecure_local": True,
        "mqtt_enabled": False,
        "poll_profile": "eco",
    }
    native = config_entry(
        DOMAIN,
        {"mode": "cloud", "node_id": SERIAL, "refresh_token": "fixture"},
        legacy,
        SERIAL,
    )
    metadata = discovery()
    specs = metadata["components"]
    assert len(specs) == 22 and specs.keys() == NATIVE_KEYS.keys()
    commands = []
    snapshot = dict(STATE)

    def state(key, domain="sensor"):
        eid = registry.async_get_entity_id(domain, DOMAIN, f"{SERIAL}_{key}")
        return hass.states.get(eid) if eid else None

    def identities():
        return {
            row.unique_id: (row.id, row.entity_id, row.device_id)
            for row in er.async_entries_for_config_entry(registry, native.entry_id)
        }

    async def send_state(publish):
        """Real retained publications are fresh on the embedded broker."""
        await publish(CONFIG, metadata)
        await publish(BASE + "status", "online")
        await publish(BASE + "state", snapshot)

    async def confirm_device():
        c = native.runtime_data
        await until(
            lambda: c.mqtt_ready and c.mqtt.available("backup"), "embedded state"
        )
        await until(
            lambda: state("mqtt_backup", "select") and state("door_event", "event"),
            "all platforms",
        )
        await hass.async_block_till_done()
        assert c.mqtt_status == "connected" and c.preferred_route == "mqtt"
        attributes = state("mqtt_status").attributes
        assert attributes["broker_source"] == "embedded"
        assert attributes["listener_running"] and attributes["listener_port"] == port
        assert attributes["device_authenticated"] and attributes["unlock_subscribed"]
        assert attributes["device_ip_filter"]
        assert state("firmware").state == "3.9.19"
        assert state("local_ip").state == snapshot["dashboard"].split("://")[1]
        assert state("local_ip").attributes["source"] == "mqtt"
        assert state("mqtt_status").attributes["authenticated_sessions"] >= 1
        assert int(state("mqtt_messages").state) >= 3
        assert int(state("mqtt_messages").state) == c.mqtt.traffic.total
        assert state("mqtt_connectivity", "binary_sensor").state == "on"
        assert state("preferred_route").state == "mqtt"
        assert not ce.async_entries("mqtt")
        assert (
            "mqtt" not in hass.config.components
            and "hassio" not in hass.config.components
        )
        for key, spec in specs.items():
            platform = spec["platform"]
            item = state(NATIVE_KEYS[key], platform)
            assert item is not None, key
            if key == "light":
                assert item.state == "unavailable"
            else:
                assert item.state != "unavailable", key
            if platform == "select":
                # RainMaker pads some options in hybrid mode.
                assert item.state.strip() == snapshot[key], key
                assert [v.strip() for v in item.attributes["options"]] == spec[
                    "options"
                ], key
            elif platform == "binary_sensor":
                assert item.state == snapshot[key].lower()
            elif key in ("battery", "voltage"):
                assert float(item.state) == float(snapshot[key]), key
            elif key == "phone":
                assert item.attributes["mode"] == "password"
            elif key == "uptime":
                assert item.attributes["boot_time"] == snapshot[key]
        report = await diagnostics.async_get_config_entry_diagnostics(hass, native)
        exported = json.dumps(report) + repr(hass.states.async_all())
        for secret in (PASSWORD, verifier, snapshot["phone"]):
            assert secret not in exported

    with (
        patch.object(embedded, "_RETRY_SECONDS", 1),
        patch(
            "custom_components.emblyx_native.async_get_clientsession", return_value=None
        ),
        patch.object(
            broker, "NativeBroker", side_effect=AssertionError("external MQTT")
        ) as external,
        patch.object(
            api.LocalClient, "call", side_effect=AssertionError("LAN API")
        ) as lan,
        patch.object(
            api.RainMakerClient, "node", return_value=cloud_snapshot()
        ) as cloud,
        patch.object(api.RainMakerClient, "set_param") as write,
    ):
        await ce.async_add(native)
        await hass.async_block_till_done()
        assert native.state == config_entries.ConfigEntryState.LOADED, native.reason
        assert native.runtime_data.preferred_route == "cloud"
        custom = "button.hall_simulated_intercom"
        registry.async_update_entity(
            state("unlock", "button").entity_id, new_entity_id=custom
        )
        await hass.async_block_till_done()
        previous = identities()
        assert await ce.async_unload(native.entry_id)

        async with occupied() as port:
            settings["embedded_port"] = port
            ce.async_update_entry(native, options={**legacy, **settings})
            assert await ce.async_setup(native.entry_id)
            c = native.runtime_data
            await until(
                lambda: c.mqtt_status == "port_in_use" and c.node,
                "busy port and cloud recovery",
            )
            assert c.preferred_route == "cloud" and not c.mqtt_ready
            assert state("mqtt_status").state == "port_in_use"
            assert state("embedded_broker", "binary_sensor").state == "off"
        await until(
            lambda: c.mqtt_status == "listening", "automatic retry after port released"
        )
        assert state("mqtt_status").attributes["listener_running"]
        assert state("embedded_broker", "binary_sensor").state == "on"
        assert not state("embedded_broker", "binary_sensor").attributes[
            "device_authenticated"
        ]
        async with device(port, commands, rejected=True):
            assert c.mqtt_status == "authentication_failed"
            assert c.preferred_route == "cloud" and not c.mqtt_ready
        print(
            "PASS  Port collision leaves cloud available, automatic retry succeeds and wrong password is refused"
        )

        async with device(port, commands) as (publish, _):
            await send_state(publish)
            await confirm_device()
            assert previous.items() <= identities().items()
            select_id = state("mqtt_reset", "select").entity_id
            registry.async_update_entity(
                select_id, hidden_by=er.RegistryEntryHider.USER
            )
            await hass.async_block_till_done()
            assert not registry.async_get(state("reset_options").entity_id).hidden
            registry.async_update_entity(select_id, hidden_by=None)
            await hass.async_block_till_done()
            assert registry.async_get(state("reset_options").entity_id).hidden
            assert state("unlock", "button").entity_id == custom
            assert c.polling["cloud_interval_seconds"] == 300
            assert not c.polling["cloud_polling_paused"]
            assert state("http_requests").state == "0"
            assert state("local_api_status").state == "on_demand"
            for key in (
                "chatbot",
                "intercom",
                "unlock_status",
                "reset_options",
                "restore_backup",
                "local_battery_level",
                "local_battery_voltage",
            ):
                item = registry.async_get(state(key).entity_id)
                assert (
                    item.hidden_by is er.RegistryEntryHider.INTEGRATION
                    and not item.disabled
                ), key
            assert not registry.async_get(state("local_ip").entity_id).hidden
            assert state("chatbot").state == state("mqtt_chatbot", "select").state
            registry.async_update_entity(state("chatbot").entity_id, hidden_by=None)
            registry.async_update_entity(
                state("intercom").entity_id, hidden_by=er.RegistryEntryHider.USER
            )
            print(
                "PASS  Five mirrored sensors and idle probes hidden, still readable by their existing IDs"
            )
            assert not commands
            await publish(BASE + "event/ring", {"event_type": "ring"}, retain=True)
            assert state("ring_event", "event").state == "unknown"
            await publish(
                BASE + "event/ring", {"event_type": "ring"}, qos=0, retain=False
            )
            await until(
                lambda: state("ring_event", "event").attributes.get("source") == "mqtt",
                "ring event",
            )
            assert state("ring_event", "event").attributes["event_type"] == "ring"
            print(
                "PASS  All 22 Native counterparts, custom entity ID and live ring via authenticated embedded MQTT"
            )
            await hass.services.async_call(
                "select",
                "select_option",
                {
                    "entity_id": state("mqtt_active", "select").entity_id,
                    "option": "More Battery",
                },
                blocking=True,
            )
            await until(lambda: commands, "single setting command")
            assert commands == [(BASE + "active/set", b"More Battery", 0, False)]
            assert state("mqtt_active", "select").state == "Balanced"
            snapshot["active"] = "More Battery"
            await publish(BASE + "state", snapshot)
            await until(
                lambda: c.last_commands["active"]["result"] == "reported_match",
                "setting readback",
            )
            assert state("mqtt_active", "select").state == "More Battery"
            await hass.services.async_call(
                "button", "press", {"entity_id": custom}, blocking=True
            )
            await until(lambda: len(commands) == 2, "one simulated unlock")
            assert commands[1] == (BASE + "open/set", b"PRESS", 0, False)
            assert state("door_event", "event").state == "unknown"
            write.assert_not_awaited()
            lan.assert_not_awaited()
            baseline = identities()

        await until(lambda: c.preferred_route == "cloud", "socket loss restores cloud")
        assert not c.mqtt_ready and c.polling["cloud_interval_seconds"] == 15
        assert state("local_ip").state == "unavailable"
        assert not registry.async_get(state("restore_backup").entity_id).hidden
        assert (
            registry.async_get(state("intercom").entity_id).hidden_by
            is er.RegistryEntryHider.USER
        )
        await c.async_select("operation", "Disabled")
        write.assert_awaited_once()
        assert c.last_commands["operation"]["transport"] == "cloud"
        async with device(port, commands) as (publish, _):
            await send_state(publish)
            await confirm_device()
            assert len(commands) == 2, "command replayed on device reconnect"
        await until(lambda: c.preferred_route == "cloud", "disconnect before reload")
        assert await ce.async_reload(native.entry_id)
        assert not c.mqtt_ready
        c = native.runtime_data
        await until(lambda: c.mqtt_status == "listening", "listener after reload")
        async with device(port, commands, request_birth=True) as (
            publish,
            disconnected,
        ):
            await send_state(publish)
            await confirm_device()
            assert len(commands) == 2
            assert identities() == baseline
            assert not registry.async_get(state("chatbot").entity_id).hidden
            assert (
                registry.async_get(state("intercom").entity_id).hidden_by
                is er.RegistryEntryHider.USER
            )
            print("PASS  User visibility overrides and MQTT IP source survive reload")
            assert await ce.async_unload(native.entry_id)
            await asyncio.wait_for(disconnected.wait(), 5)
        async with occupied(port):
            assert len(commands) == 2
        print(
            "PASS  QoS 0 commands, readback, fallback, reload, online birth message, no replay and listener release"
        )

        await ce.async_remove(native.entry_id)
        await hass.async_block_till_done()
        cloud.reset_mock()
        write.reset_mock()
        native = config_entry(
            DOMAIN, {"mode": "mqtt", "node_id": SERIAL}, settings, SERIAL
        )
        await ce.async_add(native)
        assert native.state == config_entries.ConfigEntryState.LOADED, native.reason
        c = native.runtime_data
        await until(lambda: c.mqtt_status == "listening", "standalone listener")
        assert c.local is None and c.cloud is None
        assert not c.mqtt_ready and not c.action_available("unlock")

        early_rings = []

        async def before_subscribing(publish):
            await send_state(publish)
            assert c.mqtt_status == "awaiting_subscription"
            assert not c.mqtt_ready
            assert not c.action_available("unlock"), (
                "no device command subscription yet"
            )
            # Telemetry and events arrive before the first command subscription.
            # Deliver the live ring at once, without enabling outgoing writes.
            assert c.mqtt.link_connected and c.mqtt.telemetry_fresh
            await until(lambda: state("ring_event", "event"), "event receiver")
            previous = state("ring_event", "event").state
            unsubscribe = c.async_add_event_listener("ring", early_rings.append)
            try:
                await publish(BASE + "event/ring", {"event_type": "ring"}, retain=True)
                assert not early_rings
                await publish(BASE + "event/ring", {"event_type": "ring"}, retain=False)
                await until(
                    lambda: (
                        state("ring_event", "event").state != previous
                        and state("ring_event", "event").attributes.get("source")
                        == "mqtt"
                    ),
                    "live ring before command subscription",
                )
                assert early_rings == ["mqtt"]
                assert not c.mqtt_ready and not c.action_available("unlock")
            finally:
                unsubscribe()
            print(
                "PASS  Live ring reached HA before command subscription, retained event ignored"
            )

        async with device(port, commands, preload=before_subscribing) as (
            _,
            old_closed,
        ):
            await confirm_device()
            assert state("embedded_broker", "binary_sensor").attributes[
                "device_authenticated"
            ]
            async with device(port, commands, rejected=True):
                assert c.mqtt_ready and not old_closed.is_set()
            async with device(port, commands) as (publish, _):
                await asyncio.wait_for(old_closed.wait(), 5)
                assert not c.mqtt_ready
                await send_state(publish)
                await confirm_device()
                assert len(commands) == 2
                await publish(BASE + "status", "offline")
                await until(lambda: not c.mqtt_ready, "explicit offline")
                assert not c.action_available("unlock")
            print(
                "PASS  Authenticated Wi-Fi reconnect replaces stale TCP session without replay"
            )
        assert await ce.async_unload(native.entry_id)
        async with occupied(port):
            pass
        cloud.assert_not_awaited()
        write.assert_not_awaited()
        external.assert_not_called()
        lan.assert_not_awaited()
        print(
            "PASS  Fresh embedded-only entry without Supervisor, external broker, HA MQTT, cloud or HTTP"
        )


async def run(directory, exercise_fn=exercise):
    (directory / "custom_components").symlink_to(
        Path(__file__).resolve().parents[1] / "custom_components"
    )
    (directory / "configuration.yaml").write_text("{}")
    sys.path.insert(0, str(directory))
    hass = core.HomeAssistant(str(directory))
    loader.async_setup(hass)
    hass.config.skip_pip = True
    try:
        hass.config_entries = config_entries.ConfigEntries(hass, {})
        await loader.async_get_custom_components(hass)
        assert await bootstrap.async_load_base_functionality(hass)
        await hass.async_start()
        await exercise_fn(hass)
    finally:
        await hass.async_stop(force=True)


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as work:
        asyncio.run(run(Path(work)))
