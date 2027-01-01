"""Read-only device metadata through MQTT silence, fallback and reconnect."""

import asyncio
import json
import unittest
from time import monotonic
from types import SimpleNamespace
from unittest.mock import Mock, patch

from ha_broker_smoke import BASE, SERIAL, discovery
from ha_upgrade import snapshot
from test_mqtt_bridge import STATE

from custom_components.emblyx_native import entity, select, sensor
from custom_components.emblyx_native.coordinator import EmblyxCoordinator, Snapshot
from custom_components.emblyx_native.mqtt_bridge import MQTTBridge


class MetadataTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.entry = SimpleNamespace(
            data={"node_id": SERIAL},
            unique_id=SERIAL,
            title="Emblyx",
            async_on_unload=Mock(),
        )
        self.c = EmblyxCoordinator(
            SimpleNamespace(loop=asyncio.get_running_loop()), self.entry, None, None
        )
        self.addCleanup(self.c._close)
        self.mqtt = self.c.mqtt = MQTTBridge(
            self.c.hass, SERIAL, self.c._mqtt_changed, self.c._mqtt_event
        )
        self.mqtt._status_changed("connected")
        self.mqtt._message(BASE + "status", "online", False)
        self.enterContext(patch.object(entity, "apply_visibility"))
        self.enterContext(patch.object(entity, "track_visibility"))
        self.enterContext(patch.object(sensor, "async_track_time_interval"))

    def send(self, state=STATE, *, firmware="3.9.19", retain=False):
        meta = discovery()
        meta["device"]["sw_version"] = firmware
        self.mqtt._message(
            f"homeassistant/device/emblyx_{SERIAL}/config", json.dumps(meta), True
        )
        self.mqtt._message(BASE + "state", json.dumps(state), retain)

    async def view(self, role):
        view = sensor.Status(self.c, self.entry, role)
        view.hass = self.c.hass
        view.async_write_ha_state = Mock()
        await view.async_added_to_hass()
        return view

    def check(self, view, expected, source="mqtt", *, cached=False):
        self.assertTrue(view.available)
        self.assertEqual(view.native_value, expected)
        self.assertEqual(
            view.extra_state_attributes,
            {"source": source, "last_known": cached, "stale": cached},
        )

    async def test_stale_mqtt_then_disconnect_only_keeps_static_readings(self):
        self.send()
        config = await self.view("intercom")
        unlock = await self.view("unlock_status")
        firmware = await self.view("firmware")
        chatbot = await self.view("chatbot")
        control = select.MQTTSetting(self.c, self.entry, "open_config")
        dynamic = [
            await self.view(role)
            for role in (
                "status",
                "uptime",
                "dashboard",
                "reset_options",
                "restore_backup",
            )
        ]
        self.check(firmware, "3.9.19")
        self.assertTrue(control.available)
        self.assertTrue(all(item.available for item in dynamic))
        self.mqtt._live_until = self.c.hass.loop.time() - 1
        self.c._mqtt_changed()
        self.assertFalse(control.available)
        self.assertIsNone(control.current_option)
        self.assertIsNone(self.c.mqtt_value("unlock_status"))
        self.check(unlock, STATE["open_config"], cached=True)
        self.mqtt._status_changed("disconnected")
        self.assertFalse(self.c.last_update_success)
        self.check(config, STATE["config"], cached=True)
        self.check(unlock, STATE["open_config"], cached=True)
        self.check(firmware, "3.9.19", cached=True)
        self.check(chatbot, STATE["chatbot"], cached=True)
        for item in dynamic:
            self.assertFalse(item.available)
            self.assertIsNone(item.native_value)
        self.assertFalse((await self.view("firmware")).available)

    async def test_replays_do_not_seed_cache_and_live_recovery_updates_it(self):
        version = await self.view("firmware")
        config = await self.view("intercom")
        self.send(retain=True)
        self.mqtt._status_changed("disconnected")
        self.assertFalse(version.available)
        self.assertFalse(config.available)
        self.mqtt._status_changed("connected")
        self.mqtt._message(BASE + "status", "online", False)
        self.send()
        self.check(version, "3.9.19")
        self.check(config, STATE["config"])
        self.mqtt._message(BASE + "status", "offline", False)
        self.check(version, "3.9.19", cached=True)
        self.mqtt._message(BASE + "status", "online", False)
        self.send({**STATE, "config": "Changed"}, firmware="3.9.20")
        self.check(version, "3.9.20")
        self.check(config, "Changed")
        self.mqtt._status_changed("disconnected")
        self.check(version, "3.9.20", cached=True)
        self.check(config, "Changed", cached=True)

    async def test_fresh_rainmaker_reading_supersedes_cached_mqtt(self):
        self.send()
        config = await self.view("intercom")
        version = await self.view("firmware")
        self.mqtt._status_changed("disconnected")
        node = snapshot()
        self.c.data = Snapshot(node=node)
        self.c._cloud_seen = monotonic()
        self.c._notify_entities()
        self.check(config, "Configured", "cloud")
        self.check(version, "3.9.19", cached=True)
        node["status"]["connectivity"]["connected"] = False
        node["params"]["Emblyx"]["Intercom Configuration"] = "Unconfirmed"
        self.c._notify_entities()
        self.check(config, "Configured", "cloud", cached=True)
