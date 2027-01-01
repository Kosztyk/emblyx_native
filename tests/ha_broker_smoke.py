"""HA 2026.12.4, real local MQTT broker, simulated Emblyx, HTTP and cloud.

Run in a disposable checkout, with Python 3.14.2+ for Home Assistant:
    uv venv --python 3.14 .ha
    uv pip install --python .ha/bin/python homeassistant==2026.12.4 \
        paho-mqtt==2.1.0 aiohasupervisor==0.11.0
    uv venv --python 3.13 .broker
    uv pip install --python .broker/bin/python amqtt==0.11.4
    .ha/bin/python tests/ha_broker_smoke.py .broker/bin/python

Only loopback is used. There is deliberately no broker-host or device override.
"""

import asyncio
import json
import sys
import tempfile
from contextlib import asynccontextmanager
from pathlib import Path
from types import MappingProxyType, SimpleNamespace
from unittest.mock import ANY, AsyncMock, patch

SERIAL = "02A0B1C2D3E4"
BASE = f"emblyx/{SERIAL}/"
UID = f"emblyx_{SERIAL}"
HOST = "127.0.0.1"


async def broker_child():
    """Bind the isolated test broker to a free port, without a port-selection race."""
    from amqtt.broker import Broker

    broker = Broker(
        {
            "listeners": {"default": {"type": "tcp", "bind": f"{HOST}:0"}},
            "plugins": {
                "amqtt.plugins.authentication.AnonymousAuthPlugin": {
                    "allow_anonymous": True,
                }
            },
        }
    )
    await broker.start()
    try:
        sock = broker._servers["default"].instance.sockets[0]
        address, port = sock.getsockname()
        assert address == HOST
        print(port, flush=True)
        await asyncio.to_thread(sys.stdin.readline)
    finally:
        await broker.shutdown()


@asynccontextmanager
async def local_broker(executable):
    proc = await asyncio.create_subprocess_exec(
        executable,
        str(Path(__file__).resolve()),
        "--child",
        stdout=asyncio.subprocess.PIPE,
        stdin=asyncio.subprocess.PIPE,
    )
    try:
        port = int(await asyncio.wait_for(proc.stdout.readline(), 10))
        yield port
    finally:
        proc.stdin.close()
        try:
            await asyncio.wait_for(proc.wait(), 5)
        except TimeoutError:
            proc.kill()
            await proc.wait()


async def until(check, label):
    try:
        async with asyncio.timeout(8):
            while not check():
                await asyncio.sleep(0.025)
    except TimeoutError as error:
        raise AssertionError(f"Timed out waiting for {label}") from error


def discovery():
    """Representative components using firmware 3.9.19's device discovery schema."""
    components = json.loads(
        Path(__file__).with_name("discovery_3_9_19.json").read_text()
    )
    assert len(components) == 22
    for key, component in components.items():
        component["unique_id"] = f"{UID}_{key}"
    return {
        "device": {
            "identifiers": UID,
            "model": "Smart Intercom",
            "model_id": "EBLX-SI",
            "manufacturer": "Emblyx",
            "serial_number": SERIAL,
            "sw_version": "3.9.19",
            "name": "Emblyx Intercom",
        },
        "origin": {"name": "Emblyx"},
        "availability": [{"topic": BASE + "status"}],
        "state_topic": BASE + "state",
        "components": components,
    }


@asynccontextmanager
async def fake_device(port):
    """Separate paho client representing the intercom."""
    import paho.mqtt.client as paho

    loop = asyncio.get_running_loop()
    client = paho.Client(paho.CallbackAPIVersion.VERSION2, client_id="fake-emblyx")
    commands = []
    subscribed = asyncio.Event()
    client.on_message = lambda _, __, msg: loop.call_soon_threadsafe(
        commands.append, (msg.topic, msg.payload, msg.retain, msg.qos)
    )
    client.on_subscribe = lambda *_: loop.call_soon_threadsafe(subscribed.set)
    client.on_connect = lambda c, *_: c.subscribe(BASE + "+/set")
    await asyncio.to_thread(client.connect, HOST, port)
    client.loop_start()

    async def publish(topic, data, retain=True):
        payload = data if isinstance(data, str) else json.dumps(data)
        info = client.publish(topic, payload, qos=1, retain=retain)
        await asyncio.to_thread(info.wait_for_publish, 3)
        assert info.is_published(), topic

    try:
        await asyncio.wait_for(subscribed.wait(), 5)
        yield publish, commands
    finally:
        client.disconnect()
        await asyncio.to_thread(client.loop_stop)


def config_entry(domain, data, options, unique_id, version=1):
    from homeassistant import config_entries

    return config_entries.ConfigEntry(
        domain=domain,
        title="Offline " + domain,
        version=version,
        minor_version=1,
        unique_id=unique_id,
        source="user",
        subentries_data=(),
        discovery_keys=MappingProxyType({}),
        data=data,
        options=options,
    )


async def exercise(hass, port, publish, commands):
    """Test a b2-like hybrid entry with simulated Supervisor broker discovery."""
    from ha_upgrade import snapshot as cloud_snapshot
    from homeassistant import config_entries
    from homeassistant.components import hassio
    from homeassistant.helpers import entity_registry as er
    from test_lan_health import BATTERY, IP
    from test_mqtt_bridge import STATE

    from custom_components.emblyx_native import api

    ce = hass.config_entries
    native = config_entry(
        "emblyx_native",
        {"mode": "cloud", "node_id": SERIAL, "refresh_token": "fixture"},
        {"local_host": IP, "allow_insecure_local": True, "poll_interval": 15},
        SERIAL,
    )
    registry = er.async_get(hass)
    snapshot = dict(STATE)
    service = SimpleNamespace(
        service="mqtt", addon="core_mosquitto", config={"host": HOST, "port": port}
    )
    services = AsyncMock(return_value=[service])
    supervisor = SimpleNamespace(discovery=SimpleNamespace(list=services))

    def state(key, domain="sensor"):
        eid = registry.async_get_entity_id(domain, native.domain, f"{SERIAL}_{key}")
        return hass.states.get(eid) if eid else None

    def identities():
        return {
            row.unique_id: (row.id, row.entity_id, row.device_id)
            for row in er.async_entries_for_config_entry(registry, native.entry_id)
        }

    async def lan_call(route, *args, **kwargs):
        return {"battery": BATTERY, "ipaddress": IP, "operationmode": "OK"}[route]

    async def confirm_live():
        c = native.runtime_data
        await until(lambda: c.mqtt_status == "awaiting_live", "retained state")
        assert not c.mqtt_ready and c.preferred_route != "mqtt"
        await publish(BASE + "state", snapshot, False)
        await until(
            lambda: c.mqtt_ready and c.mqtt.available("backup"),
            "live state and command choices",
        )
        await hass.async_block_till_done()
        assert c.mqtt.firmware == "3.9.19" and c.preferred_route == "mqtt"
        assert not ce.async_entries("mqtt") and "mqtt" not in hass.config.components
        return c

    with (
        patch.object(hassio, "get_supervisor_client", return_value=supervisor),
        patch(
            "custom_components.emblyx_native.async_get_clientsession", return_value=None
        ),
        patch.object(api.LocalClient, "call", side_effect=lan_call) as local,
        patch.object(
            api.RainMakerClient, "node", return_value=cloud_snapshot()
        ) as cloud,
        patch.object(api.RainMakerClient, "set_param", new_callable=AsyncMock) as send,
    ):
        hass.config.components.add("hassio")
        await publish(BASE + "status", "online")
        await publish(BASE + "state", snapshot)
        await publish(f"homeassistant/device/{UID}/config", discovery())
        await ce.async_add(native)
        assert native.state == config_entries.ConfigEntryState.LOADED, native.reason
        c = await confirm_live()
        await until(lambda: c.node, "initial cloud read")
        services.assert_awaited_once()
        assert c.polling == {
            "pause_cloud_on_mqtt": False,
            "cloud_polling_paused": False,
            "poll_profile": "eco",
            "cloud_interval_seconds": 300,
            "http_interval_seconds": None,
            "http_fallback_active": False,
            "http_fallback_interval_seconds": 300,
        }
        assert state("alert", "select").state == "Emblyx + Phone  "
        assert c.local_ready and not commands
        send.assert_not_awaited()
        local.assert_not_awaited()
        print(
            "PASS  Supervisor broker discovery, live MQTT, Eco cloud standby and no startup LAN probe"
        )

        select = state("mqtt_active", "select")
        assert select.state == "Balanced", select
        await hass.services.async_call(
            "select",
            "select_option",
            {"entity_id": select.entity_id, "option": "More Battery"},
            blocking=True,
        )
        await until(lambda: commands, "MQTT select command")
        assert commands == [(BASE + "active/set", b"More Battery", False, 0)]
        assert state("mqtt_active", "select").state == "Balanced"
        snapshot.update(active="More Battery")
        await publish(BASE + "state", snapshot)
        await until(
            lambda: state("mqtt_active", "select").state == "More Battery",
            "select readback",
        )
        assert c.last_commands["active"] == {
            "transport": "mqtt",
            "result": "reported_match",
        }
        send.assert_not_awaited()
        local.assert_not_awaited()

        await publish(BASE + "status", "offline")
        await until(lambda: c.preferred_route == "cloud", "cloud fallback")
        assert c.polling["cloud_interval_seconds"] == 15
        button = state("unlock", "button")
        await hass.services.async_call(
            "button", "press", {"entity_id": button.entity_id}, blocking=True
        )
        send.assert_awaited_once()
        assert c.last_commands["unlock"]["transport"] == "cloud"
        local.assert_not_awaited()
        offline = cloud_snapshot()
        offline["status"]["connectivity"]["connected"] = False
        cloud.return_value = offline
        await c.async_refresh()
        assert c.preferred_route == "lan", c.preferred_route
        await c.async_select("operation", "Disabled")
        local.assert_awaited_once_with("operationmode", "disabled", deadline=ANY)
        assert c.last_commands["operation"]["transport"] == "lan"
        assert len(commands) == 1
        send.assert_awaited_once()
        cloud.return_value = cloud_snapshot()
        await c.async_refresh()
        await publish(BASE + "status", "online")
        await publish(BASE + "state", snapshot)
        await until(lambda: c.mqtt_ready, "MQTT recovery")
        assert c.polling["cloud_interval_seconds"] == 300
        print(
            "PASS  MQTT readback, cloud and LAN fallback, recovery, one simulated command per transport"
        )

        # Reproduce b2 disabled-by-integration registry rows, plus one explicit user choice.
        custom_id = "button.hall_simulated_intercom"
        registry.async_update_entity(button.entity_id, new_entity_id=custom_id)
        await hass.async_block_till_done()
        before = identities()
        assert await ce.async_unload(native.entry_id)
        migrated = (
            "light",
            "mqtt_config",
            "mqtt_open_config",
            "mqtt_reset",
            "mqtt_backup",
            "mqtt_phone",
        )
        for key in (*migrated, "restart"):
            eid = before[f"{SERIAL}_{key}"][1]
            reason = (
                er.RegistryEntryDisabler.USER
                if key == "restart"
                else er.RegistryEntryDisabler.INTEGRATION
            )
            registry.async_update_entity(eid, disabled_by=reason)
        await hass.async_block_till_done()
        assert await ce.async_setup(native.entry_id)
        c = await confirm_live()
        assert identities() == before
        assert state("unlock", "button").entity_id == custom_id
        for key in migrated:
            eid = before[f"{SERIAL}_{key}"][1]
            assert registry.async_get(eid).disabled_by is None and hass.states.get(
                eid
            ), key
        disabled = before[f"{SERIAL}_restart"][1]
        assert registry.async_get(disabled).disabled_by == er.RegistryEntryDisabler.USER
        assert not hass.states.get(disabled)
        assert state("mqtt_backup", "select").state == "Select Backup"
        print(
            "PASS  Six former opt-ins enabled, user-disabled restart, custom entity ID and all registry identities preserved"
        )

        assert await ce.async_unload(native.entry_id)
        ce.async_update_entry(
            native,
            options={
                **native.options,
                "cloud_enabled": False,
                "poll_profile": "balanced",
            },
        )
        cloud.reset_mock()
        local.reset_mock()
        assert await ce.async_setup(native.entry_id)
        c = await confirm_live()
        await until(lambda: c.local_ready, "initial Balanced LAN probe")
        assert c.polling == {
            "pause_cloud_on_mqtt": False,
            "cloud_polling_paused": False,
            "poll_profile": "balanced",
            "cloud_interval_seconds": None,
            "http_interval_seconds": 1800,
            "http_fallback_active": False,
            "http_fallback_interval_seconds": 120,
        }
        assert c.cloud is None and native.data["refresh_token"] == "fixture"
        await publish(f"homeassistant/device/{UID}/config", "")
        await until(lambda: c.mqtt.firmware is None, "optional metadata cleared")
        assert c.mqtt_ready and c.mqtt.available("mode")
        snapshot.update(battery="51")
        await publish(BASE + "state", snapshot, False)
        await until(
            lambda: state("battery_level").state in ("51", "51.0"),
            "state without discovery metadata",
        )
        assert state("unlock", "button").entity_id == custom_id
        await publish(BASE + "status", "offline")
        await until(
            lambda: c.preferred_route == "lan", "direct LAN fallback without cloud"
        )
        cloud.assert_not_awaited()
        send.assert_awaited_once()
        assert len(commands) == 1, commands
        assert local.await_args_list and all(
            args.args[0] in ("battery", "ipaddress") for args in local.await_args_list
        )
        assert await ce.async_unload(native.entry_id)
        hass.config.components.remove("hassio")
        print(
            "PASS  Direct MQTT without metadata, Balanced local-only polling, direct LAN fallback and zero cloud reads"
        )


async def run(directory, executable, scenario=exercise):
    from homeassistant import bootstrap, config_entries, core, loader
    from homeassistant.components import http

    root = Path(__file__).resolve().parents[1]
    (directory / "custom_components").symlink_to(root / "custom_components")
    (directory / "configuration.yaml").write_text("{}")
    sys.path.insert(0, str(directory))
    hass = core.HomeAssistant(str(directory))
    loader.async_setup(hass)
    hass.config.skip_pip = True
    async with (
        local_broker(executable) as port,
        fake_device(port) as (publish, commands),
    ):
        with (
            patch.object(http.HomeAssistantHTTP, "async_bind", new_callable=AsyncMock),
            patch.object(
                http.HomeAssistantHTTP, "async_initialize", new_callable=AsyncMock
            ),
            patch.object(http.HomeAssistantHTTP, "start", new_callable=AsyncMock),
            patch.object(http.HomeAssistantHTTP, "stop", new_callable=AsyncMock),
            patch.object(http, "async_get_source_ip", return_value=HOST),
        ):
            try:
                hass.config_entries = config_entries.ConfigEntries(hass, {})
                await loader.async_get_custom_components(hass)
                assert await bootstrap.async_load_base_functionality(hass)
                await hass.async_start()
                await scenario(hass, port, publish, commands)
            finally:
                await hass.async_stop(force=True)


if __name__ == "__main__":
    if len(sys.argv) != 2:
        raise SystemExit("Pass the path to Python with amqtt 0.11.4 installed")
    if sys.argv[1] == "--child":
        asyncio.run(broker_child())
    else:
        with tempfile.TemporaryDirectory() as temp:
            asyncio.run(run(Path(temp), sys.argv[1]))
