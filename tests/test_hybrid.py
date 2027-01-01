"""Simulate delivery boundaries without network access or live credentials."""

import asyncio
import json
import unittest
from types import SimpleNamespace
from unittest.mock import ANY, AsyncMock, Mock, patch

import test_lan_health as health
from test_lan_health import api, coordinator, diagnostics
from test_mqtt_bridge import STATE


def cloud_node(ring=False, online=True):
    data = health.node(connected=online)
    data["params"]["Emblyx"].update({"Ring Sensor": ring, "Unlock Door": False})
    data["config"]["devices"][0]["params"].extend(
        [
            {"name": "Ring Sensor", "data_type": "bool", "properties": ["read"]},
            {"name": "Unlock Door", "data_type": "bool", "properties": ["write"]},
        ]
    )
    return data


class Hybrid(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.now = 600.0
        self.enterContext(patch.object(coordinator, "monotonic", lambda: self.now))
        self.cloud = SimpleNamespace(
            node=AsyncMock(return_value=cloud_node()), set_param=AsyncMock()
        )
        self.local = SimpleNamespace(call=AsyncMock(), writes_allowed=True)
        self.entry = SimpleNamespace(
            data={"node_id": "test-node", "mode": "cloud"}, async_on_unload=Mock()
        )
        self.c = coordinator.EmblyxCoordinator(
            SimpleNamespace(loop=asyncio.get_running_loop()),
            self.entry,
            self.cloud,
            self.local,
        )
        self.addCleanup(self.c._close)
        self.entry.runtime_data = self.c
        for poll in self.c._pollers:
            poll.async_add_listener(self.c._merge)
        self.m = SimpleNamespace(
            ready=True,
            matched=True,
            live_sequence=1,
            state=STATE.copy(),
            status="connected",
            firmware="3.9.19",
            options=lambda key: (
                ["Emblyx + Phone", "Disabled"]
                if key == "alert"
                else ["Manual Unlock", "Auto Unlock"]
            ),
            available=lambda key: self.m.ready and key != "light",
            async_send=AsyncMock(),
            close=Mock(),
        )
        self.c.mqtt = self.m
        self.rings = []
        self.doors = []
        self.c.async_add_event_listener("ring", self.rings.append)
        self.c.async_add_event_listener("open", self.doors.append)
        await self.c._cloud_poll.async_refresh()
        self.local.call.side_effect = [health.BATTERY, health.IP]
        await self.c._lan_poll.async_refresh()
        self.local.call.side_effect = None
        self.local.call.reset_mock()

    def offline(self):
        self.m.ready = False
        self.m.status = "offline"
        self.c._mqtt_changed()

    async def test_mqtt_preferred_preserves_separate_battery_and_fallback(self):
        self.assertEqual(self.c.preferred_route, "mqtt")
        self.assertEqual(
            (self.c.data.level, self.c.data.voltage, self.c.data.local_level),
            (46, 3.7, 53),
        )
        self.offline()
        self.assertEqual(self.c.preferred_route, "cloud")
        self.assertEqual(self.c.data.level, 47)
        self.local.writes_allowed = False
        self.assertEqual(self.c.preferred_route, "cloud")
        self.cloud.node.return_value = cloud_node(online=False)
        await self.c._cloud_poll.async_refresh()
        self.assertEqual(self.c.preferred_route, "unavailable_route")
        self.m.ready = True
        self.c._mqtt_changed()
        self.assertEqual(self.c.data.level, 46)
        self.assertTrue(self.c.mqtt_ready)

    async def test_mqtt_command_single_path_even_after_disconnect(self):
        await self.c.async_command("unlock")
        self.m.async_send.assert_awaited_once_with("open", "PRESS", deadline=ANY)
        self.offline()
        with self.assertRaisesRegex(coordinator.HomeAssistantError, "Duplicate"):
            await self.c.async_command("unlock")
        self.local.call.assert_not_awaited()
        self.cloud.set_param.assert_not_awaited()
        self.assertFalse(self.doors)
        self.assertEqual(self.c.last_commands["unlock"]["result"], "published")

    async def test_publish_timeout_or_refusal_never_replayed(self):
        for error in (
            TimeoutError(),
            api.Unconfirmed("Outcome unknown"),
            api.ApiError("No control"),
        ):
            self.now += 3
            self.m.async_send.side_effect = error
            with self.assertRaises(coordinator.HomeAssistantError):
                await self.c.async_command("unlock")
        self.assertEqual(self.m.async_send.await_count, 3)
        self.local.call.assert_not_awaited()
        self.cloud.set_param.assert_not_awaited()

    async def test_offline_cloud_preflight_uses_lan_once(self):
        self.offline()
        self.cloud.node.return_value = cloud_node(online=False)
        await self.c.async_command("unlock")
        self.local.call.assert_awaited_once_with("unlockdoor", deadline=ANY)
        self.cloud.set_param.assert_not_awaited()
        self.m.async_send.assert_not_awaited()

    async def test_cloud_before_lan(self):
        self.offline()
        self.local.call.side_effect = api.Unreachable("No connection")
        await self.c.async_command("unlock")
        self.m.async_send.assert_not_awaited()
        self.local.call.assert_not_awaited()
        self.cloud.set_param.assert_awaited_once()
        self.assertEqual(
            self.cloud.set_param.await_args.args,
            ("test-node", "Emblyx", "Unlock Door", True),
        )
        self.cloud.set_param.await_args.kwargs["before_send"]()
        self.assertEqual(self.c.last_commands["unlock"]["transport"], "cloud")

    async def test_uncertain_cloud_write_never_replayed(self):
        self.offline()
        self.cloud.set_param.side_effect = api.Unconfirmed("timeout")
        with self.assertRaises(coordinator.HomeAssistantError):
            await self.c.async_command("unlock")
        self.cloud.set_param.assert_awaited_once()
        self.local.call.assert_not_awaited()

    async def test_profiles_and_eco_startup(self):
        for profile, slow, lan in (
            ("eco", 300, None),
            ("balanced", 60, 1800),
            ("performance", 15, 120),
        ):
            self.entry.options = {"poll_profile": profile}
            c = coordinator.EmblyxCoordinator(
                self.c.hass, self.entry, self.cloud, self.local
            )
            self.addCleanup(c._close)
            self.assertEqual(c.polling["http_interval_seconds"], lan)
            self.assertEqual(c.polling["cloud_interval_seconds"], 15)
            self.assertEqual(
                c._lan_poll.update_interval.total_seconds()
                if lan
                else c._lan_poll.update_interval,
                lan,
            )
            c.mqtt = self.m
            self.m.ready = True
            c._mqtt_changed()
            self.assertEqual(c._cloud_poll.update_interval.total_seconds(), slow)
            self.m.ready = False
            c._mqtt_changed()
            self.assertEqual(c._cloud_poll.update_interval.total_seconds(), 15)
            if profile == "eco":
                c.mqtt = None
                await c.async_config_entry_first_refresh()
                self.assertEqual(c.data.local_state, "on_demand")
                self.assertEqual(c.preferred_route, "cloud")
                self.local.call.assert_not_awaited()

    async def test_routing_lan_on_demand(self):
        c = coordinator.EmblyxCoordinator(self.c.hass, self.entry, None, self.local)
        self.addCleanup(c._close)
        await c.async_config_entry_first_refresh()
        self.assertEqual(c.profile, "eco")
        self.local.call.assert_not_awaited()
        self.assertTrue(c.action_available("unlock"))
        await c.async_command("unlock")
        self.local.call.assert_awaited_once_with("unlockdoor", deadline=ANY)

    async def test_cloud_target_stale_or_changed_no_write(self):
        self.offline()
        self.local.writes_allowed = False
        self.cloud.node.return_value = cloud_node(online=False)
        with self.assertRaises(coordinator.HomeAssistantError):
            await self.c.async_command("unlock")
        self.cloud.set_param.assert_not_awaited()
        self.now += 70
        self.cloud.node.return_value = cloud_node()
        with self.assertRaises(coordinator.HomeAssistantError):
            await self.c.async_command("unlock")
        self.cloud.set_param.assert_not_awaited()

    async def test_mqtt_only_admin_and_unsupported_light_blocked(self):
        with self.assertRaises(coordinator.HomeAssistantError):
            await self.c.async_command("light")
        self.offline()
        with self.assertRaises(coordinator.HomeAssistantError):
            await self.c.async_command("light")
        for key in (
            "active",
            "backup",
            "reset",
            "chatbot",
            "phone",
            "config",
            "open_config",
        ):
            with self.assertRaises(coordinator.HomeAssistantError):
                await self.c.async_mqtt_setting(key, "invalid")
        with self.assertRaises(coordinator.HomeAssistantError):
            await self.c.async_mqtt_setting("open", "PRESS")
        self.m.async_send.assert_not_awaited()
        self.local.call.assert_not_awaited()
        self.cloud.set_param.assert_not_awaited()

    async def test_select_whitespace_and_device_readback(self):
        await self.c.async_select("alert", "Emblyx + Phone     ")
        self.m.async_send.assert_awaited_once_with(
            "alert", "Emblyx + Phone", deadline=ANY
        )
        self.c._mqtt_changed()
        self.assertEqual(self.c.last_commands["alert"]["result"], "published")
        self.m.live_sequence += 1
        self.c._mqtt_changed()
        self.assertEqual(self.c.last_commands["alert"]["result"], "reported_match")
        await self.c.async_select("operation", "Auto Unlock")
        self.assertEqual(self.c.last_commands["operation"]["result"], "published")
        self.m.state["mode"] = "Auto Unlock"
        self.m.live_sequence += 1
        self.c._mqtt_changed()
        self.assertEqual(self.c.last_commands["operation"]["result"], "reported_match")
        with self.assertRaises(coordinator.HomeAssistantError):
            await self.c.async_select("operation", "bad")
        self.local.call.assert_not_awaited()
        self.cloud.set_param.assert_not_awaited()

    async def test_event_dedup_without_synthetic_door_events(self):
        self.m.state.update(ring_sensor="ON", door_sensor="ON")
        self.c._mqtt_changed()
        self.assertEqual((self.rings, self.doors), ([], []))
        for _ in range(2):
            self.c._mqtt_event("ring")
            self.c._mqtt_event("open")
        self.assertEqual(self.rings, ["mqtt"])
        self.assertEqual(self.doors, ["mqtt"])
        self.now += 3
        self.c._mqtt_event("ring")
        self.offline()
        self.now += 13
        self.cloud.node.return_value = cloud_node(ring=True)
        await self.c._cloud_poll.async_refresh()
        self.assertEqual(self.rings, ["mqtt", "mqtt"])
        for high in (False, True, True):
            self.now += 15
            self.cloud.node.return_value = cloud_node(ring=high)
            await self.c._cloud_poll.async_refresh()
        self.assertEqual(self.rings, ["mqtt", "mqtt", "rainmaker_poll"])
        self.assertEqual(self.doors, ["mqtt"])

    async def test_startup_or_offline_cloud_recovery_high_does_not_ring(self):
        self.offline()
        for online in (False, True):
            self.cloud.node.return_value = cloud_node(ring=True, online=online)
            await self.c._cloud_poll.async_refresh()
        self.assertFalse(self.rings)
        self.c._mqtt_event("open")
        self.assertFalse(self.doors)

    async def test_no_late_callbacks_or_sends_after_close(self):
        self.c._close()
        self.c._mqtt_event("ring")
        with self.assertRaises(coordinator.HomeAssistantError):
            await self.c.async_command("unlock")
        self.m.async_send.assert_not_awaited()
        self.assertFalse(self.rings)

    async def test_no_raw_values_in_diagnostics(self):
        await self.c.async_command("unlock")
        data = await diagnostics.async_get_config_entry_diagnostics(None, self.entry)
        self.assertEqual(data["mqtt"]["status"], "connected")
        self.assertEqual(data["last_commands"]["unlock"]["transport"], "mqtt")
        for secret in (
            STATE["phone"],
            STATE["dashboard"],
            "test-node",
            STATE["chatbot"],
        ):
            self.assertNotIn(secret, json.dumps(data))

    async def test_publish_readback_race_timeout_and_cleanup(self):
        async def change(key, value, *, deadline):
            self.m.live_sequence += 1
            self.m.state[key] = value
            self.c._mqtt_changed()

        self.m.async_send.side_effect = change
        await self.c.async_select("operation", "Auto Unlock")
        self.assertEqual(self.c.last_commands["operation"]["result"], "reported_match")
        self.m.async_send.side_effect = None
        await self.c.async_select("operation", "Manual Unlock")
        timer = self.c._mqtt_readbacks["operation"][2]
        timer.cancel()
        self.c._expire_mqtt_readback("operation")
        self.assertEqual(
            self.c.last_commands["operation"]["result"], "readback_unconfirmed"
        )
        await self.c.async_select("alert", "Disabled")
        timer = self.c._mqtt_readbacks["alert"][2]
        self.c._close()
        self.assertTrue(timer.cancelled())

    async def test_failed_lan_does_not_displace_current_cloud(self):
        self.offline()
        self.local.call.side_effect = health.timeout()
        with patch.object(coordinator, "LOCAL_RETRY_DELAY", 0):
            await self.c._lan_poll.async_refresh()
        self.assertTrue(self.c.data.grace_active)
        self.assertEqual(self.c.preferred_route, "cloud")
        self.local.call.reset_mock()
        await self.c.async_command("unlock")
        self.local.call.assert_not_awaited()
        self.cloud.set_param.assert_awaited_once()
        self.assertEqual(self.c.last_commands["unlock"]["transport"], "cloud")

    async def test_late_event_entity_only_gets_recent_live_mqtt_event(self):
        self.c._event_listeners["ring"].clear()
        received = []
        self.c._mqtt_event("ring")
        remove = self.c.async_add_event_listener("ring", received.append)
        await asyncio.sleep(0)
        self.assertEqual(received, ["mqtt"])
        self.c._mqtt_event("ring")
        self.assertEqual(received, ["mqtt"])
        remove()
        self.now += 3
        self.c._mqtt_event("ring")
        self.now += 6
        self.c.async_add_event_listener("ring", received.append)
        await asyncio.sleep(0)
        self.assertEqual(received, ["mqtt"])
