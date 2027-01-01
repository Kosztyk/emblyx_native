"""Offline regression coverage for matching, discovery, MQTT I/O and unload."""

import asyncio
import importlib
import json
import sys
import unittest
from pathlib import Path
from time import monotonic
from types import ModuleType
from types import SimpleNamespace as NS
from unittest.mock import AsyncMock, Mock, patch


def _module():
    package = ModuleType("_emblyx_transport")
    package.__path__ = [
        str(Path(__file__).resolve().parents[1] / "custom_components" / "emblyx_native")
    ]
    with patch.dict(sys.modules, {package.__name__: package}):
        return importlib.import_module(f"{package.__name__}.mqtt_bridge")


bridge = _module()
SERIAL = "012345ABCDEF"
ROOT = f"emblyx/{SERIAL}/"
IDENTIFIER = f"emblyx_{SERIAL}"
META = f"homeassistant/device/{IDENTIFIER}/config"
STATE = {
    "display": {"mode": "online", "light": "offline", "phone": "online"},
    "mode": "Manual Unlock",
    "alert": "Emblyx + Phone",
    "active": "Balanced",
    "config": "✅ Configured",
    "chatbot": "WhatsApp",
    "open_config": "✅ Configured",
    "reset": "Select Data",
    "backup": "Select Backup",
    "phone": "+15550102030",
    "battery": "46",
    "voltage": "3.70",
    "system_status": "Active, always online",
    "charging": "OFF",
    "dashboard": "http://192.168.10.25",
    "uptime": "2026-03-01T10:00:00+02:00",
    "ring_sensor": "OFF",
    "door_sensor": "OFF",
    "ring_event": "",
    "door_event": "",
}


class Transport(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.events = []
        self.changed = Mock()
        self.mqtt = NS(async_publish=AsyncMock(), close=Mock())
        self.hass = NS(loop=asyncio.get_running_loop())

        def client(hass, settings, topics, message, status):
            self.subs = dict.fromkeys(topics, message)
            self.status = status
            self.mqtt.async_start = AsyncMock(side_effect=lambda: status("connected"))
            return self.mqtt

        self.factory = Mock(side_effect=client)
        modules = {"_emblyx_transport.broker": NS(NativeBroker=self.factory)}
        self.enterContext(patch.dict(sys.modules, modules))
        self.client = bridge.MQTTBridge(
            self.hass, SERIAL.lower(), self.changed, self.events.append
        )
        self.addCleanup(self.client.close)
        await self.client.async_start()

    def send(self, suffix, payload, retained=False):
        self.subs[ROOT + suffix](ROOT + suffix, payload, retained)

    def online(self):
        self.send("state", json.dumps(STATE))
        self.send("status", "online")
        self.assertTrue(self.client.ready)

    def metadata(self, payload):
        self.subs[META](META, json.dumps(payload), True)

    def clock(self):
        clock = NS(
            time=Mock(return_value=100.0), call_at=Mock(side_effect=lambda *_: Mock())
        )
        self.hass.loop = clock
        return clock

    async def test_passive_silence_timer_fires_once_and_keeps_subscription(self):
        expired = asyncio.Event()
        self.changed.side_effect = lambda: (
            expired.set() if self.client.status == "stale" else None
        )
        with patch.object(bridge, "_SILENCE_SECONDS", 0.02):
            self.online()
            self.changed.reset_mock()
            await asyncio.wait_for(expired.wait(), timeout=1)
            self.assertFalse(self.client.ready)
            self.assertTrue(self.client.diagnostics["broker_connected"])
            self.assertTrue(self.client.diagnostics["telemetry_stale"])
            self.assertIsNone(self.client._silence_timer)
            self.changed.assert_called_once_with()
            self.mqtt.close.assert_not_called()
            self.mqtt.async_publish.assert_not_awaited()
            self.send("state", json.dumps(STATE))
            self.assertTrue(self.client.ready)
            self.assertFalse(self.client.diagnostics["telemetry_stale"])
            self.assertIsNotNone(self.client._silence_timer)

    async def test_deadline_ignores_replays_and_blocks_late_writes(self):
        clock = self.clock()
        self.online()
        self.assertEqual(self.client.diagnostics["silence_timeout_seconds"], 720)
        deadline, expire = clock.call_at.call_args.args
        self.assertEqual(deadline, 820.0)
        last_live = self.client.diagnostics["last_live_message"]
        clock.time.return_value = deadline - 1
        self.metadata({})
        self.send("status", "online", True)
        self.send("state", json.dumps(STATE), True)
        self.send("event/ring", '{"event_type":"ring"}', True)
        self.send("event/door", '{"event_type":"ring"}')
        self.status("connected")
        self.assertTrue(self.client.ready)
        self.changed.reset_mock()
        clock.time.return_value = deadline
        with self.assertRaises(bridge.ApiError):
            await self.client.async_send("open", "PRESS")
        self.mqtt.async_publish.assert_not_awaited()
        expire()
        expire()
        self.changed.assert_called_once_with()
        self.send("status", "online", True)
        self.send("state", json.dumps(STATE), True)
        self.metadata({})
        self.assertEqual(self.client.status, "stale")
        self.assertEqual(self.client.diagnostics["last_live_message"], last_live)
        self.assertFalse(self.client.available("open"))
        self.assertEqual(self.events, [])
        self.send("event/ring", '{"event_type":"ring"}')
        self.assertFalse(self.client.ready)
        self.assertTrue(self.client.link_connected)
        self.assertFalse(self.client.telemetry_fresh)
        self.assertEqual(self.events, ["ring"])
        self.assertIsNone(self.client._silence_timer)
        self.send("state", json.dumps(STATE))
        self.assertTrue(self.client.ready)
        self.assertEqual(clock.call_at.call_args.args[0], deadline + 720)

    async def test_fresh_traffic_moves_one_deadline_and_restores_online(self):
        clock = self.clock()
        self.online()
        deadline, expire = clock.call_at.call_args.args
        clock.time.return_value = deadline - 10
        self.send("state", json.dumps(STATE))
        clock.call_at.assert_called_once()
        clock.time.return_value = deadline
        self.changed.reset_mock()
        expire()
        self.changed.assert_not_called()
        second, expire_again = clock.call_at.call_args.args
        self.assertEqual(second, deadline + 710)
        clock.time.return_value = second
        expire_again()
        self.changed.assert_called_once_with()
        self.assertEqual(self.client.status, "stale")
        self.send("status", "online")
        self.assertFalse(self.client.ready)
        self.send("state", json.dumps(STATE))
        self.assertTrue(self.client.ready)
        self.send("state", "{}")
        self.assertEqual(self.client.status, "invalid_state")
        self.assertIsNone(self.client._silence_timer)
        self.send("status", "online")
        self.assertFalse(self.client.ready)

    async def test_liveness_disarmed_on_offline_disconnect_and_unload(self):
        clock = self.clock()
        for action, expected in (
            (lambda: self.send("status", "offline"), "offline"),
            (lambda: self.status("disconnected"), "disconnected"),
            (self.client.close, "disabled"),
        ):
            self.status("connected")
            self.online()
            deadline, callback = clock.call_at.call_args.args
            handle = self.client._silence_timer
            action()
            handle.cancel.assert_called_once_with()
            self.changed.reset_mock()
            clock.time.return_value = deadline + 1
            callback()
            self.changed.assert_not_called()
            self.assertEqual(self.client.status, expected)
            self.assertFalse(self.client.diagnostics["telemetry_stale"])

    async def test_expiry_during_publish_is_never_replayed(self):
        clock = self.clock()
        self.online()
        deadline, expire = clock.call_at.call_args.args

        async def late_response(*_):
            clock.time.return_value = deadline
            expire()
            self.send("state", json.dumps(STATE))

        self.mqtt.async_publish.side_effect = late_response
        with self.assertRaises(bridge.Unconfirmed):
            await self.client.async_send("open", "PRESS")
        self.mqtt.async_publish.assert_awaited_once()
        self.assertTrue(self.client.ready)

    async def test_incoming_counter_tracks_only_paired_topics_across_reconnect(self):
        counter = self.client.traffic
        changes = []
        cancel = counter.listen(lambda: changes.append(counter.total))
        self.subs[ROOT + "state"]("emblyx/AAAAAAAAAAAA/state", "{}", False)
        self.subs[ROOT + "state"](ROOT + "unrelated", "{}", False)
        self.assertEqual(counter.total, 0)
        self.online()
        self.metadata({})
        self.send("event/ring", '{"event_type":"ring"}', True)
        await asyncio.sleep(0)
        self.assertEqual(changes, [4])
        self.assertEqual(self.events, [])
        await self.client.async_send("open", "PRESS")
        self.assertEqual(counter.total, 4)
        self.status("disconnected")
        self.send("status", "online")
        self.assertEqual(counter.total, 4)
        self.status("connected")
        self.send("status", "online")
        cancel()
        await asyncio.sleep(0)
        self.assertEqual(counter.total, 5)
        self.assertEqual(changes, [4])

    async def test_no_guessing_or_wildcard_topics(self):
        for serial in ("", "AABBCC", "012345ABCDEF/+", "012345ABCDEF/#", None):
            probe = bridge.MQTTBridge(
                self.hass, serial, self.changed, self.events.append
            )
            await probe.async_start()
            self.assertFalse(probe.matched)
            self.assertFalse(probe.ready)
            probe.close()
        self.assertEqual(len(self.subs), 5)
        for key, payload in (("status", "online"), ("state", json.dumps(STATE))):
            self.subs[ROOT + key]("emblyx/AABBCCDDEEFF/" + key, payload, False)
        self.assertFalse(self.client.matched)
        with self.assertRaises(bridge.ApiError):
            await self.client.async_send("open", "PRESS")

    async def test_retained_snapshot_requires_live_confirmation(self):
        self.send("status", "online", True)
        self.send("state", json.dumps(STATE), True)
        self.assertTrue(self.client.matched)
        self.assertEqual(self.client.status, "awaiting_live")
        self.assertFalse(self.client.ready)
        self.assertFalse(self.client.available("open"))
        with self.assertRaises(bridge.ApiError):
            await self.client.async_send("open", "PRESS")
        self.send("event/ring", '{"event_type":"ring"}', True)
        self.assertFalse(self.client.ready)
        self.send("event/ring", '{"event_type":"ring"}')
        self.assertFalse(self.client.ready)
        self.assertEqual(self.events, ["ring"])
        self.send("status", "online")
        self.assertIsNone(self.client.last_complete_update)
        self.assertFalse(self.client.telemetry_fresh)
        self.assertFalse(self.client.available("open"))
        self.send("state", json.dumps(STATE))
        self.assertTrue(self.client.ready)
        self.mqtt.async_publish.assert_not_awaited()

    async def test_status_and_events_do_not_extend_or_replace_full_snapshot(self):
        clock = self.clock()
        self.online()
        stamp = self.client.last_complete_update
        deadline, expire = clock.call_at.call_args.args
        self.assertTrue(stamp.endswith("+00:00"))
        self.assertTrue(self.client.diagnostics["telemetry_fresh"])
        clock.time.return_value = deadline - 1
        self.send("status", "online")
        self.send("event/door", '{"event_type":"open"}')
        self.metadata({})
        self.send("state", json.dumps(dict(STATE, battery="18")), True)
        self.assertEqual(self.client.state["battery"], "46")
        self.assertEqual(self.client.last_complete_update, stamp)
        self.assertEqual(self.client.live_sequence, 1)
        self.assertEqual(self.events, ["open"])
        clock.time.return_value = deadline
        expire()
        self.assertTrue(self.client.link_connected)
        self.assertFalse(self.client.ready)
        self.assertFalse(self.client.telemetry_fresh)
        self.assertTrue(self.client.diagnostics["telemetry_stale"])
        self.assertTrue(self.client.can_receive_events)
        self.assertIsNone(self.client._silence_timer)
        self.status("disconnected")
        self.assertFalse(self.client.link_connected)
        self.assertFalse(self.client.can_receive_events)
        self.assertEqual(self.client.last_complete_update, stamp)

    async def test_authenticated_event_before_status_and_state(self):
        self.client._embedded = True
        self.mqtt.subscribed = Mock(return_value=False)
        self.send("event/ring", '{"event_type":"ring"}', True)
        self.assertFalse(self.client.matched)
        self.send("event/ring", '{"event_type":"ring"}')
        self.assertEqual(self.events, ["ring"])
        self.assertTrue(self.client.matched)
        self.assertFalse(self.client.ready)
        self.assertFalse(self.client.telemetry_fresh)
        self.assertIsNone(self.client.last_complete_update)
        self.send("status", "offline")
        self.send("event/ring", '{"event_type":"ring"}')
        self.assertEqual(self.events, ["ring"])
        self.assertFalse(self.client.can_receive_events)
        self.mqtt.async_publish.assert_not_awaited()

    async def test_external_reconnect_receives_a_ring_before_birth(self):
        self.online()
        self.status("disconnected")
        self.send("event/ring", '{"event_type":"ring"}')
        self.assertEqual(self.events, [])
        self.status("connected")
        self.send("event/ring", '{"event_type":"ring"}', True)
        self.assertEqual(self.events, [])
        self.send("event/ring", '{"event_type":"ring"}')
        self.assertEqual(self.events, ["ring"])
        self.assertFalse(self.client.ready)
        self.assertFalse(self.client.telemetry_fresh)
        self.send("status", "offline")
        self.send("event/ring", '{"event_type":"ring"}')
        self.assertEqual(self.events, ["ring"])

    async def test_publish_cannot_cross_offline_transition(self):
        self.online()

        async def changed_session(*_):
            self.send("status", "offline")
            self.online()

        self.mqtt.async_publish.side_effect = changed_session
        with self.assertRaises(bridge.Unconfirmed):
            await self.client.async_send("open", "PRESS")
        self.mqtt.async_publish.assert_awaited_once()
        self.assertTrue(self.client.ready)

    async def test_staircase_light_reason_for_unavailable_control(self):
        self.client._embedded = True
        self.mqtt.subscribed = Mock(side_effect=lambda key: key == "open")
        self.assertEqual(self.client.staircase_light_status, "unknown")
        self.online()
        self.assertEqual(self.client.staircase_light_status, "offline")
        data = dict(STATE, display=dict(STATE["display"], light="online"))
        self.send("state", json.dumps(data))
        self.assertEqual(self.client.staircase_light_status, "missing_subscription")
        self.assertFalse(self.client.available("light"))
        self.mqtt.subscribed.side_effect = lambda _: True
        self.assertEqual(self.client.staircase_light_status, "available")
        self.assertTrue(self.client.available("light"))
        self.send("status", "offline")
        self.assertEqual(self.client.staircase_light_status, "unknown")
        self.mqtt.async_publish.assert_not_awaited()

    async def test_no_ha_mqtt_or_registry(self):
        self.online()
        self.assertTrue(self.client.ready)
        self.factory.assert_called_once()
        self.assertFalse(hasattr(self.hass, "config_entries"))
        self.assertEqual(
            set(self.subs),
            {ROOT + x for x in ("state", "status", "event/ring", "event/door")}
            | {META},
        )

    async def test_complete_state_and_privacy(self):
        self.send("status", "online")
        self.assertEqual(self.client.status, "awaiting_state")
        self.online()
        self.assertNotIn("phone", self.client.state)
        self.assertEqual(self.client.state["battery"], "46")
        self.assertEqual(self.client.state["uptime"], STATE["uptime"])
        self.assertEqual(self.client.state["dashboard"], STATE["dashboard"])
        self.assertFalse(self.client.available("light"))
        data = dict(STATE, dashboard="http://test@192.168.10.25", uptime="yesterday")
        self.send("state", json.dumps(data))
        self.assertNotIn("dashboard", self.client.state)
        self.assertNotIn("uptime", self.client.state)
        for bad in (
            "null",
            "[]",
            "{",
            "x" * 8193,
            '{"mode":"a","mode":"b"}',
            json.dumps({"mode": "Manual Unlock"}),
            json.dumps(dict(STATE, battery=101)),
            json.dumps(dict(STATE, charging="INVALID")),
            json.dumps(dict(STATE, display={})),
        ):
            self.send("state", bad)
            self.assertEqual(self.client.status, "invalid_state")
            self.assertFalse(self.client.available("open"))

    async def test_live_events_only(self):
        self.assertEqual(
            set(self.subs),
            {ROOT + s for s in ("state", "status", "event/ring", "event/door")}
            | {META},
        )
        ring = '{"event_type":"ring"}'
        self.send("event/ring", ring)
        self.online()
        self.send("event/ring", ring, True)
        self.send("event/door", ring)
        self.send("event/ring", "ring")
        self.send("event/ring", '{"event_type":"open","event_type":"ring"}')
        self.send(
            "state", json.dumps(dict(STATE, ring_event="ring", door_event="open")), True
        )
        self.assertFalse(self.events)
        self.send("event/ring", ring)
        self.send("event/door", '{"event_type":"open"}')
        self.send("status", "offline")
        self.send("event/ring", ring)
        self.assertEqual(self.events, ["ring", "open"])

    async def test_mqtt_disconnect_reconnect_revalidates_state(self):
        self.online()
        self.status("disconnected")
        self.assertFalse(self.client.ready)
        self.assertEqual(self.client.state["display"]["light"], "offline")
        self.status("connected")
        self.assertEqual(self.client.status, "awaiting_status")
        self.send("status", "online", True)
        self.assertFalse(self.client.ready)
        self.send("state", json.dumps(STATE), True)
        self.assertFalse(self.client.ready)
        self.send("state", json.dumps(STATE))
        self.assertTrue(self.client.ready)
        self.send("status", "offline")
        self.assertEqual(self.client.status, "offline")
        self.send("status", "online")
        self.assertFalse(self.client.ready)

    async def test_reload_late_broker_and_unload(self):
        self.online()
        old_callback = self.subs[ROOT + "event/ring"]
        self.status("broker_unavailable")
        self.assertFalse(self.client.ready)
        self.status("connected")
        self.online()
        await self.client.async_start()
        self.factory.assert_called_once()
        self.client.close()
        self.client.close()
        self.mqtt.close.assert_called_once()
        old_callback(ROOT + "event/ring", '{"event_type":"ring"}', False)
        self.status("connected")
        self.assertFalse(self.events)
        self.assertFalse(self.client.ready)

    async def test_exactly_one_publish_nonretained(self):
        self.online()
        for key, value in (
            ("open", "PRESS"),
            ("restart", "PRESS"),
            ("phone", STATE["phone"]),
        ):
            self.mqtt.async_publish.reset_mock()
            await self.client.async_send(key, value)
            self.mqtt.async_publish.assert_awaited_once_with(ROOT + key + "/set", value)
        self.mqtt.async_publish.reset_mock()
        for key, value in (
            ("open", "ON"),
            ("open/extra", "PRESS"),
            ("light", "PRESS"),
            ("phone", "invalid"),
            ("phone", "+0123456789"),
            ("backup", "unknown"),
        ):
            with self.assertRaises(bridge.ApiError):
                await self.client.async_send(key, value)
        self.mqtt.async_publish.assert_not_awaited()

    async def test_submission_deadline_applies_to_bridge_and_broker(self):
        self.online()
        with self.assertRaises(bridge.CommandExpired):
            await self.client.async_send("open", "PRESS", deadline=monotonic())
        self.mqtt.async_publish.assert_not_awaited()
        deadline = monotonic() + 10
        self.mqtt.async_publish.side_effect = bridge.CommandExpired("expired")
        with self.assertRaises(bridge.CommandExpired):
            await self.client.async_send("open", "PRESS", deadline=deadline)
        self.mqtt.async_publish.assert_awaited_once_with(
            ROOT + "open/set", "PRESS", deadline=deadline
        )

    async def test_unconfirmed_publish_never_retried_or_leaked(self):
        self.online()
        self.mqtt.async_publish.side_effect = TimeoutError(STATE["phone"])
        with self.assertRaises(bridge.Unconfirmed) as caught:
            await self.client.async_send("phone", STATE["phone"])
        self.assertNotIn(STATE["phone"], str(caught.exception))
        self.mqtt.async_publish.assert_awaited_once()

    async def test_selects_do_not_depend_on_registered_entities(self):
        self.online()
        self.assertEqual(self.client.serial, SERIAL)
        self.assertIsNone(self.client.firmware)
        for key, value in (
            ("mode", "Manual Unlock"),
            ("alert", "Emblyx + Phone"),
            ("active", "More Active"),
            ("chatbot", "Telegram"),
        ):
            with self.subTest(key=key):
                self.assertTrue(self.client.available(key))
                await self.client.async_send(key, value)
                self.mqtt.async_publish.assert_awaited_with(ROOT + key + "/set", value)
        for key in ("backup", "reset", "open_config", "config"):
            self.assertFalse(self.client.available(key))
        with self.assertRaises(bridge.ApiError):
            await self.client.async_send("active", "random")

    async def test_optional_metadata_cannot_activate_a_route_or_redirect(self):
        dev = {
            "ids": IDENTIFIER,
            "mf": "Emblyx",
            "mdl_id": "EBLX-SI",
            "sw": "3.9.19",
            "sn": SERIAL,
        }
        backup = {
            "p": "select",
            "cmd_t": ROOT + "backup/set",
            "uniq_id": IDENTIFIER + "_backup",
            "ops": ["Select Backup", "test-backup"],
        }
        record = {"dev": dev, "cmps": {"backup": backup}}
        self.metadata(record)
        self.assertFalse(self.client.ready)
        self.assertFalse(self.client.matched)
        self.online()
        self.assertEqual(self.client.firmware, "3.9.19")
        self.assertTrue(self.client.available("backup"))
        with self.assertRaises(bridge.ApiError):
            await self.client.async_send("backup", "untested")
        for field in ("mf", "sn", "ids", "mdl_id"):
            self.metadata(dict(record, dev={**dev, field: "wrong"}))
            self.assertIsNone(self.client.firmware)
            self.assertFalse(self.client.available("backup"))
            self.assertTrue(self.client.available("open"))
        backup["cmd_t"] = "emblyx/AABBCCDDEEFF/open/set"
        self.metadata(record)
        self.assertFalse(self.client.available("backup"))
        self.assertTrue(self.client.available("active"))
        self.metadata({})
        self.assertTrue(self.client.ready)
        self.assertFalse(self.client.available("backup"))
        self.mqtt.async_publish.assert_not_awaited()

    async def test_metadata_subscription_optional(self):
        self.subs.pop(META)
        self.online()
        self.assertTrue(self.client.ready)
        self.assertFalse(self.client.available("backup"))
        self.assertTrue(self.client.available("mode"))

    async def test_partial_subscription_failure_and_cleanup(self):
        self.online()
        for code in (
            "subscription_error",
            "authentication_failed",
            "tls_error",
            "broker_unavailable",
        ):
            self.status(code)
            self.send("status", "online")
            self.send("state", json.dumps(STATE))
            self.assertEqual(self.client.status, code)
            self.assertFalse(self.client.ready)
            with self.assertRaises(bridge.ApiError):
                await self.client.async_send("open", "PRESS")
        self.mqtt.async_publish.assert_not_awaited()


if __name__ == "__main__":
    unittest.main()
