"""Private MQTT transport tests using simulated Supervisor and paho callbacks."""

import asyncio
import importlib
import json
import ssl
import sys
import threading
import unittest
from pathlib import Path
from types import ModuleType
from types import SimpleNamespace as NS
from unittest.mock import AsyncMock, Mock, patch

from ha_broker_smoke import BASE, SERIAL, UID, discovery
from test_mqtt_bridge import STATE

STATE_TOPIC = BASE + "state"
META = f"homeassistant/device/{UID}/config"
OPEN = BASE + "open/set"
SETTINGS = {"mqtt_host": "mqtt.local"}
OK = NS(value=0, is_failure=False)
DENIED = NS(value=128, is_failure=True)


async def until(condition):
    async with asyncio.timeout(2):
        while not condition():
            await asyncio.sleep(0.005)


def message(client, topic=STATE_TOPIC, payload=b"{}", retain=True):
    client.on_message(client, None, NS(topic=topic, payload=payload, retain=retain))


class DirectBroker(unittest.IsolatedAsyncioTestCase):
    @classmethod
    def setUpClass(cls):
        package = ModuleType("_emblyx_broker_test")
        package.__path__ = [
            str(
                Path(__file__).resolve().parents[1]
                / "custom_components"
                / "emblyx_native"
            )
        ]
        cls.enterClassContext(patch.dict(sys.modules, {package.__name__: package}))
        cls.broker = importlib.import_module(f"{package.__name__}.broker")
        importlib.import_module(f"{package.__name__}.mqtt_bridge")

    async def asyncSetUp(self):
        self.clients = []
        self.pre_ack = None
        self.reason = OK
        self.codes = None
        self.during_connect = None
        self.messages = []
        self.statuses = []
        self.supervisor = NS(discovery=NS(list=AsyncMock(return_value=[])))
        self.lookup = Mock(return_value=self.supervisor)
        self.factory = Mock(side_effect=self.create_client)
        paho = NS(CallbackAPIVersion=NS(VERSION2=2), MQTTv311=4, Client=self.factory)
        self.enterContext(
            patch.dict(
                sys.modules,
                {
                    "homeassistant.components.hassio": NS(
                        get_supervisor_client=self.lookup
                    ),
                    "paho": NS(mqtt=NS(client=paho)),
                    "paho.mqtt": NS(client=paho),
                    "paho.mqtt.client": paho,
                },
            )
        )
        loop = asyncio.get_running_loop()
        self.hass = NS(
            loop=loop,
            config=NS(components={"hassio"}),
            async_add_executor_job=lambda fn, *args: loop.run_in_executor(
                None, fn, *args
            ),
            async_create_background_task=lambda coro, name: loop.create_task(coro),
        )
        self.enterContext(patch.object(self.broker, "_RETRY", 0.05))

    def create_client(self, *args, **kwargs):
        client = Mock()
        self.clients.append(client)
        client.connect.side_effect = self.during_connect
        client.connect.return_value = 0
        client.subscribe.return_value = (0, 42)
        client.is_connected.return_value = True
        client.publish.return_value = NS(rc=0, is_published=Mock(return_value=True))

        def start():
            client.on_connect(client, None, {}, self.reason, None)
            if not self.reason.is_failure:
                if self.pre_ack:
                    self.pre_ack(client)
                topics = client.subscribe.call_args.args[0]
                codes = self.codes if self.codes is not None else [OK] * len(topics)
                client.on_subscribe(client, None, 42, codes, None)
            return 0

        client.loop_start.side_effect = start
        return client

    async def start(self, settings=SETTINGS):
        def receive(*args):
            self.messages.append((asyncio.get_running_loop(), *args))

        native = self.broker.NativeBroker(
            self.hass,
            settings,
            [STATE_TOPIC, META, STATE_TOPIC],
            receive,
            self.statuses.append,
        )
        self.addCleanup(native.close)
        await native.async_start()
        await native.async_start()
        await until(lambda: native.status == "connected")
        return native

    async def test_supervisor_official_app_and_rotation(self):
        """Shape emitted by app-mosquitto's services.d/mosquitto/discovery."""
        config = {
            "host": "core-mosquitto",
            "port": 1883,
            "username": "homeassistant",
            "password": "simulated-discovery-secret",
            "ssl": False,
            "protocol": "3.1.1",
        }
        self.supervisor.discovery.list.return_value = [
            NS(service="unrelated"),
            NS(service="mqtt", addon="other", config={}),
            NS(service="mqtt", addon="core_mosquitto", config=config),
        ]
        settings = {}
        await self.start(settings)
        first = self.clients[0]
        first.connect.assert_called_once_with("core-mosquitto", 1883, keepalive=60)
        first.username_pw_set.assert_called_once_with(
            "homeassistant", config["password"]
        )
        first.tls_set_context.assert_not_called()
        config["password"] = "changed"
        first.on_disconnect(first, None, {}, OK, None)
        await until(lambda: self.statuses.count("connected") == 2)
        self.clients[1].username_pw_set.assert_called_once_with(
            "homeassistant", "changed"
        )
        self.assertEqual(self.supervisor.discovery.list.await_count, 2)
        self.assertEqual(settings, {})

    async def test_absent_or_ambiguous_service_is_not_guessed(self):
        entry = NS(
            service="mqtt", addon="custom", config={"host": "mqtt", "port": 1883}
        )
        for records in ([], [entry, entry]):
            self.supervisor.discovery.list.return_value = records
            with self.assertRaisesRegex(
                self.broker.BrokerError, "^broker_unavailable$"
            ):
                await self.broker.async_discover(self.hass, {})
        self.hass.config.components.clear()
        with self.assertRaisesRegex(self.broker.BrokerError, "^broker_unavailable$"):
            await self.broker.async_discover(self.hass, {})
        self.factory.assert_not_called()

    async def test_endpoint_and_tls(self):
        for host in ("::1", "127.0.0.1", "mqtt.local", "core-mosquitto"):
            self.assertTrue(self.broker.valid_host(host))
        for host in (
            "",
            "user@host",
            "mqtt://host",
            "host:1883",
            "+",
            "a#b",
            "999.1.2.3",
            "\n",
        ):
            self.assertFalse(self.broker.valid_host(host))
        for extra in (
            {"mqtt_port": 65536},
            {"mqtt_password": "ignored"},
            {"mqtt_tls": "false"},
        ):
            with self.assertRaises(self.broker.BrokerError):
                await self.broker._endpoint(self.hass, SETTINGS | extra)
        await self.start(
            SETTINGS | {"mqtt_tls": True, "mqtt_port": 8883, "mqtt_username": "test"}
        )
        self.lookup.assert_not_called()
        client = self.clients[0]
        context = client.tls_set_context.call_args.args[0]
        self.assertTrue(context.check_hostname)
        self.assertEqual(context.verify_mode, ssl.CERT_REQUIRED)
        client.username_pw_set.assert_called_once_with("test", None)

    async def test_failure_categories(self):
        self.reason = NS(value=135, is_failure=True)
        with self.assertRaisesRegex(self.broker.BrokerError, "^authentication_failed$"):
            await self.broker.async_discover(self.hass, SETTINGS)
        self.reason = OK
        self.codes = [DENIED, DENIED]
        with self.assertRaisesRegex(self.broker.BrokerError, "^subscription_error$"):
            await self.broker.async_discover(self.hass, SETTINGS)
        self.during_connect = ssl.SSLError("sensitive connection details")
        with self.assertRaisesRegex(self.broker.BrokerError, "^tls_error$"):
            await self.broker.async_discover(self.hass, SETTINGS | {"mqtt_tls": True})
        self.assertEqual(len(self.clients), 3)
        await until(lambda: all(c.loop_stop.called for c in self.clients))

    async def test_mixed_discovery_is_read_only(self):
        other = "0123456789AB"

        def early(client):
            good = discovery()
            good["device"]["name"] = "Do not propagate this name"
            message(client, META, json.dumps(good).encode())
            message(client, f"emblyx/{other}/state", json.dumps(STATE).encode())
            message(client, "emblyx/AAAAAAAAAAAA/state", b'{"mode":"partial"}')
            message(client, "emblyx/FFFFFFFFFFFF/state", b"\xff")
            message(client, "emblyx/+/state", json.dumps(STATE).encode())
            message(
                client, META.replace(SERIAL, "FFFFFFFFFFFF"), json.dumps(good).encode()
            )

        self.pre_ack = early
        found = await self.broker.async_discover(self.hass, SETTINGS, timeout=0.15)
        self.assertEqual(set(found), {SERIAL, other})
        self.assertNotIn("propagate", str(found))
        self.assertNotIn(STATE["phone"], str(found))
        client = self.clients[0]
        client.publish.assert_not_called()
        client.subscribe.assert_called_once_with(
            [("emblyx/+/state", 0), ("homeassistant/device/+/config", 0)]
        )
        await until(lambda: client.loop_stop.called)
        self.pre_ack = None
        self.codes = [OK, DENIED]
        self.assertEqual(
            await self.broker.async_discover(self.hass, SETTINGS, timeout=0.1), {}
        )

    async def test_expired_command_never_enters_paho_or_resets_session(self):
        native = await self.start()
        client = self.clients[0]
        with self.assertRaises(self.broker.CommandExpired):
            await native.async_publish(OPEN, "PRESS", deadline=0.0)
        client.publish.assert_not_called()
        self.assertEqual(native.status, "connected")
        await native.async_publish(OPEN, "PRESS")
        client.publish.assert_called_once_with(OPEN, "PRESS", qos=0, retain=False)

    async def test_one_write_outage_new_session_no_replay_or_late_callbacks(self):
        self.codes = [OK, DENIED]
        native = await self.start()
        self.factory.assert_called_once_with(
            2, protocol=4, clean_session=True, reconnect_on_failure=False
        )
        first = self.clients[0]
        first.subscribe.assert_called_once_with([(STATE_TOPIC, 0), (META, 0)])
        message(first, META)
        message(first, "emblyx/FFFFFFFFFFFF/state")
        message(first, payload=b"x" * 65537)
        message(first, payload=b"\xff")
        await asyncio.to_thread(message, first)
        await until(lambda: self.messages)
        self.assertEqual(self.messages, [(self.hass.loop, STATE_TOPIC, "{}", True)])
        with self.assertRaises(self.broker.BrokerError):
            await native.async_publish("emblyx/FFFFFFFFFFFF/open/set", "PRESS")
        await native.async_publish(OPEN, "PRESS")
        first.publish.assert_called_once_with(OPEN, "PRESS", qos=0, retain=False)
        first.on_disconnect(first, None, {}, OK, None)
        await until(lambda: native.status == "disconnected")
        with self.assertRaises(self.broker.BrokerError):
            await native.async_publish(OPEN, "PRESS")
        await until(lambda: self.statuses.count("connected") == 2)
        first.loop_stop.assert_called_once()
        first.disconnect.assert_called_once()
        first.publish.assert_called_once()
        second = self.clients[1]
        second.publish.assert_not_called()
        message(first)
        first.on_disconnect(first, None, {}, OK, None)
        await asyncio.sleep(0)
        self.assertEqual(native.status, "connected")
        message(second)
        native.close()
        await until(lambda: second.loop_stop.called)
        self.assertEqual(len(self.messages), 1)
        self.assertEqual(native.status, "disconnected")

    async def test_wildcards_are_read_only_and_bindings_are_isolated(self):
        for topics in (
            [STATE_TOPIC, "emblyx/FFFFFFFFFFFF/status"],
            [STATE_TOPIC, "emblyx/+/state"],
            [STATE_TOPIC, META.replace(SERIAL, "FFFFFFFFFFFF")],
            ["#"],
        ):
            with self.assertRaises(self.broker.BrokerError):
                self.broker.NativeBroker(self.hass, SETTINGS, topics, Mock(), Mock())
        scan = self.broker.NativeBroker(
            self.hass, SETTINGS, ["emblyx/+/state"], Mock(), Mock()
        )
        self.addCleanup(scan.close)
        await scan.async_start()
        await until(lambda: scan.status == "connected")
        with self.assertRaises(self.broker.BrokerError):
            await scan.async_publish(OPEN, "PRESS")
        self.clients[0].publish.assert_not_called()

    async def test_repeat_retained_packets_do_not_suppress_live_updates(self):
        self.pre_ack = message
        await self.start()
        client = self.clients[0]
        message(client)
        message(client, retain=False)
        message(client, retain=False)
        await until(lambda: len(self.messages) >= 3)
        self.assertEqual([msg[-1] for msg in self.messages], [True, False, False])

    async def test_uncertain_write_is_never_retried(self):
        native = await self.start()
        first = self.clients[0]
        first.publish.return_value.is_published.return_value = False
        with (
            patch.object(self.broker, "_PUBLISH_TIMEOUT", 0.02),
            self.assertRaises(self.broker.BrokerError),
        ):
            await native.async_publish(OPEN, "PRESS")
        await until(lambda: self.statuses.count("connected") == 2)
        first.publish.assert_called_once()
        self.clients[1].publish.assert_not_called()

    async def test_connection_finishing_after_scan_timeout_is_retired(self):
        release = threading.Event()
        self.during_connect = lambda *a, **k: int(not release.wait(1))
        try:
            with self.assertRaisesRegex(self.broker.BrokerError, "^disconnected$"):
                await self.broker.async_discover(self.hass, SETTINGS, timeout=0.05)
            await asyncio.sleep(0)
        finally:
            release.set()
        await until(lambda: self.clients and self.clients[0].disconnect.called)
        self.clients[0].loop_start.assert_not_called()
