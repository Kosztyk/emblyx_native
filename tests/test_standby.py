"""Simulated firmware cadence, expiry boundaries and display handoffs."""

import asyncio
import json
import unittest
from unittest.mock import Mock, patch

import test_battery_saver as power
import test_mqtt_bridge as mqtt
from test_lan_health import coordinator

from custom_components.emblyx_native import binary_sensor, sensor


class StandbyTiming(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.transport = f = mqtt.Transport()
        self.addCleanup(f.doCleanups)
        await f.asyncSetUp()
        self.bridge = f.client
        self.clock = f.clock()
        self.clock.time.return_value = 0.0
        self.send = f.send
        self.send("status", "online")
        self.report()

    def report(self, **fields):
        state = {**mqtt.STATE, "system_status": "Standby, optimizing battery life"}
        self.send("state", json.dumps({**state, **fields}))

    def advance(self, t):
        self.clock.time.return_value = t
        while self.bridge._timer_at is not None and self.bridge._timer_at <= t:
            self.bridge._check_silence()

    def heartbeat(self, t):
        self.advance(t)
        self.send("status", "online")

    async def test_gap_median_and_jitter_do_not_retimestamp_state(self):
        stamp = self.bridge.last_complete_update
        for t in (427, 1031, 1032, 1631, 2239):
            self.heartbeat(t)
        self.assertEqual(self.bridge.diagnostics["heartbeat_interval_seconds"], 604)
        self.assertEqual(self.bridge.diagnostics["silence_timeout_seconds"], 755)
        self.assertEqual(self.bridge.last_complete_update, stamp)
        self.assertEqual(self.bridge.live_sequence, 1)
        self.advance(2239 + 754)
        self.assertTrue(self.bridge.ready)
        self.advance(2239 + 755)
        self.assertFalse(self.bridge.ready)
        self.assertFalse(self.bridge.standby_responsive)
        self.assertEqual(self.bridge.status, "stale")
        self.heartbeat(3000)
        self.assertFalse(self.bridge.ready)
        self.report()
        self.assertTrue(self.bridge.ready)
        self.assertIsNone(self.bridge.diagnostics["heartbeat_interval_seconds"])

    async def test_heartbeat_cannot_resurrect_a_delayed_expiry(self):
        self.clock.time.return_value = 720
        self.send("status", "online")
        self.assertEqual(self.bridge.status, "stale")
        with self.assertRaises(mqtt.bridge.ApiError):
            await self.bridge.async_send("open", "PRESS")
        self.transport.mqtt.async_publish.assert_not_awaited()

    async def test_replays_events_and_unrelated_traffic_never_extend(self):
        self.advance(600)
        self.send("status", "online", True)
        self.send("state", json.dumps(mqtt.STATE), True)
        self.send("event/ring", '{"event_type":"ring"}')
        self.transport.metadata({})
        self.bridge._message("emblyx/AAAAAAAAAAAA/status", "online", False)
        self.advance(720)
        self.assertEqual(self.transport.events, ["ring"])
        self.assertFalse(self.bridge.ready)
        self.assertFalse(self.bridge.standby_responsive)
        self.assertEqual(self.bridge.live_sequence, 1)

    async def test_active_charging_and_high_signal_are_strict(self):
        for state in (
            {"charging": "ON"},
            {"ring_sensor": "ON"},
            {"door_sensor": "ON"},
            {"system_status": "Active, optimizing battery life"},
            {"system_status": "Unrecognized mode"},
        ):
            with self.subTest(state=state):
                start = self.clock.time.return_value
                self.report(**state)
                self.heartbeat(start + 600)
                self.advance(start + 720)
                self.assertFalse(self.bridge.ready)
                self.assertFalse(self.bridge.standby_responsive)

    async def test_active_report_can_shorten_a_learned_deadline(self):
        for t in (5, 697, 1390, 2080):
            self.heartbeat(t)
        self.assertGreater(self.bridge.diagnostics["silence_timeout_seconds"], 800)
        self.advance(2081)
        self.report(system_status="Active, always online")
        self.assertIsNone(self.bridge.diagnostics["heartbeat_interval_seconds"])
        self.heartbeat(2780)
        self.advance(2801)
        self.assertFalse(self.bridge.ready)

    async def test_hard_cap_and_watchdog_do_not_repeat_loss_or_replay(self):
        for t in range(600, 3600, 600):
            self.heartbeat(t)
        self.advance(3600)
        self.assertTrue(self.bridge.standby_responsive)
        self.assertEqual(self.bridge.status, "stale")
        self.assertFalse(self.bridge.available("open"))
        self.heartbeat(3601)
        self.transport.changed.reset_mock()
        self.advance(3751)
        self.transport.changed.assert_not_called()
        self.advance(4351)
        self.transport.changed.assert_called_once_with()
        self.assertFalse(self.bridge.standby_responsive)
        self.assertIsNone(self.bridge._silence_timer)
        self.transport.mqtt.async_publish.assert_not_awaited()

    async def test_invalid_state_offline_and_session_reset_clear_learning(self):
        for t in (400, 1005, 1610):
            self.heartbeat(t)
        self.assertEqual(self.bridge.diagnostics["heartbeat_interval_seconds"], 605)
        self.send("status", "offline")
        self.assertFalse(self.bridge.standby_responsive)
        self.assertIsNone(self.bridge.diagnostics["heartbeat_interval_seconds"])
        self.heartbeat(1650)
        self.assertFalse(self.bridge.ready)
        self.report()
        self.send("state", "{}")
        self.assertEqual(self.bridge.status, "invalid_state")
        self.assertFalse(self.bridge.standby_responsive)
        self.report()
        self.bridge._status_changed("disconnected")
        self.assertIsNone(self.bridge._silence_timer)
        self.assertFalse(self.bridge.standby_responsive)
        self.assertFalse(self.bridge.ready)


class HandoffTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.f = power.CloudSuspension()
        self.addCleanup(self.f.doCleanups)
        self.f.setUp()

    async def test_expired_cloud_when_pause_off_uses_same_grace(self):
        f = self.f
        c = f.make()
        c._pause_cloud = False
        await c.async_config_entry_first_refresh()
        await f.finish()
        self.assertEqual(c._fresh_for, 315)
        f.now += 120
        f.change(False)
        self.assertTrue(c.handoff_pending)
        self.assertIsNone(c.live_node)
        self.assertIsNone(c.cloud_param("unlock"))
        await f.finish()
        self.assertFalse(c.handoff_pending)
        self.assertFalse(c.battery_handoff_pending)
        self.assertEqual(c.data.level, 47)

    async def test_waiting_for_cloud_is_bounded_and_unload_cancels(self):
        f = self.f
        c = f.make()
        await c.async_config_entry_first_refresh()
        await f.finish()
        resume = asyncio.Event()

        async def hold(_):
            await resume.wait()
            return power.cloud_node()

        f.cloud.node.side_effect = hold
        f.now += 600
        with patch.object(coordinator, "_HANDOFF_SECONDS", 0.02):
            f.change(False)
        self.assertTrue(c.handoff_pending)
        self.assertFalse(c.mqtt_ready)
        self.assertIsNone(c.live_node)
        await asyncio.sleep(0.06)
        self.assertFalse(c.handoff_pending)
        self.assertTrue(c.battery_handoff_pending)
        timer = c._battery_handoff
        c._close()
        self.assertTrue(timer.cancelled())
        resume.set()
        await f.finish()

    async def test_http_handoff_defers_only_battery_never_authorizes_commands(self):
        f = self.f
        c = f.make(no_cloud=True)
        await c.async_config_entry_first_refresh()
        entry = Mock(unique_id="unit", title="synthetic")
        c.local.url = "http://example.local"
        c.mqtt.firmware = None
        battery = sensor.Battery(c, entry, "battery_level")
        ring = binary_sensor.Ring(c, entry, "ring_status")
        battery.async_write_ha_state = Mock()
        ring.async_write_ha_state = Mock()
        c.async_add_listener(battery._handle_coordinator_update)
        c.async_add_listener(ring._handle_coordinator_update)
        f.lan.call.side_effect = [power.health.BATTERY, power.health.IP]
        f.change(False)
        self.assertTrue(c.battery_handoff_pending)
        battery.async_write_ha_state.assert_not_called()
        ring.async_write_ha_state.assert_called_once()
        self.assertIsNone(c.data.level)
        self.assertIsNone(c.mqtt_value("battery"))
        f.fire_backup()
        await f.finish()
        self.assertFalse(c.battery_handoff_pending)
        self.assertEqual(battery.native_value, 53)
        battery.async_write_ha_state.assert_called_once()

    async def test_quiet_cloud_requires_two_idle_reports_and_respects_profiles(self):
        f = self.f
        for profile, expected in (("eco", 300), ("balanced", 60), ("performance", 15)):
            with self.subTest(profile=profile):
                c = f.make(profile=profile)
                f.lan.call.side_effect = lambda ep: (
                    power.health.BATTERY if ep == "battery" else power.health.IP
                )
                await c.async_config_entry_first_refresh()
                await f.finish()
                f.now += 3600
                standby = power.cloud_node()
                standby["params"]["Emblyx"]["System Status"] = (
                    "Standby, optimizing battery life"
                )
                f.cloud.node.return_value = standby
                c.mqtt.standby_responsive = True
                c.mqtt.status = "stale"
                c.mqtt.ready = False
                c._mqtt_changed()
                await f.finish()
                self.assertEqual(c.polling["cloud_interval_seconds"], expected)
                self.assertEqual(c.preferred_route, "cloud")
                standby["params"]["Emblyx"]["Ring Sensor"] = True
                await c._cloud_poll.async_refresh()
                self.assertEqual(c.polling["cloud_interval_seconds"], 15)
                f.cloud.node.return_value = power.cloud_node()
                await c._cloud_poll.async_refresh()
                self.assertEqual(c.polling["cloud_interval_seconds"], 15)
                c._close()

    async def test_quiet_cloud_failure_uses_normal_fallback(self):
        f = self.f
        c = f.make()
        await c.async_config_entry_first_refresh()
        await f.finish()
        f.now += 3700
        node = power.cloud_node()
        node["params"]["Emblyx"]["System Status"] = "Standby, optimising battery life"
        f.cloud.node.return_value = node
        c.mqtt.standby_responsive = True
        c.mqtt.ready = False
        c.mqtt.status = "stale"
        c._mqtt_changed()
        self.assertEqual(c.connection_diagnostics["connection_health"], "checking")
        await f.finish()
        self.assertEqual(c.polling["cloud_interval_seconds"], 300)
        f.cloud.node.side_effect = coordinator.ApiError("failed")
        await c._cloud_poll.async_refresh()
        self.assertEqual(c.polling["cloud_interval_seconds"], 15)
        self.assertIsNone(c.live_node)
        self.assertIsNotNone(c._fallback_timer)
        f.lan.call.side_effect = [power.health.BATTERY, power.health.IP]
        f.fire_backup()
        await f.finish()
        self.assertEqual(c.data.level, 53)
        self.assertEqual(c.preferred_route, "lan")
        self.assertFalse(c.battery_handoff_pending)
        self.assertFalse(c.handoff_pending)
