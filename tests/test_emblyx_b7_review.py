"""Offline regression expectations for Emblyx Native b7.

Copy this file into tests/ in the extracted b7 source bundle. From the
directory containing custom_components/ use the Home Assistant test environment:
    python -m unittest discover -s tests -p test_emblyx_b7_review.py -v

These are proposed requirements. They are expected to fail on unmodified b7.
All inputs are test fixtures. No network session, HA server or device is used.
"""

import asyncio
import json
import unittest
from types import SimpleNamespace
from unittest.mock import Mock, patch

import test_battery_saver as power
import test_hybrid as hybrid
import test_lan_health as health
import test_mqtt_bridge as mqtt

from custom_components.emblyx_native import button, sensor


class MessageTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        fixture = mqtt.Transport()
        self.addCleanup(fixture.doCleanups)
        await fixture.asyncSetUp()
        self.fixture = fixture
        self.clock = fixture.clock()
        self.client = fixture.client

    async def test_old_state_does_not_become_current_from_an_online_only_message(self):
        self.fixture.send("status", "online")
        self.fixture.send("state", json.dumps({**mqtt.STATE, "ring_sensor": "ON"}))
        self.assertTrue(self.client.ready)
        self.clock.time.return_value += (
            self.client.diagnostics["silence_timeout_seconds"] + 2
        )
        self.assertTrue(self.client.diagnostics["telemetry_stale"])
        self.fixture.send("status", "online")
        self.assertTrue(
            self.client.diagnostics["telemetry_stale"],
            "A new online status must not refresh the old full state",
        )

    async def test_one_live_ring_during_subscription_setup(self):
        self.client._embedded = True
        self.fixture.mqtt.subscribed = Mock(return_value=False)
        self.fixture.send("status", "online")
        self.fixture.send("state", json.dumps(mqtt.STATE))
        self.assertFalse(self.client.available("open"))
        self.fixture.send("event/ring", '{"event_type":"ring"}', True)
        self.assertEqual(self.fixture.events, [])
        self.fixture.send("event/ring", '{"event_type":"ring"}')
        self.fixture.mqtt.subscribed.return_value = True
        self.fixture.status("connected")
        await asyncio.sleep(0)
        self.assertTrue(self.client.ready)
        self.assertEqual(self.fixture.events, ["ring"])


class ActionTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        fixture = hybrid.Hybrid()
        self.addCleanup(fixture.doCleanups)
        await fixture.asyncSetUp()
        self.fixture = fixture
        self.c = fixture.c

    async def test_original_deadline_applies_after_lan_pacing(self):
        f = self.fixture
        f.offline()
        self.assertEqual(self.c.preferred_route, "cloud")
        started = f.now
        api = health.api
        lan = api.LocalClient(None, health.IP, allow_insecure=True)
        self.c.local = lan
        submissions = []

        async def offline_response(*args, **kwargs):
            f.now += 9.7
            # A concurrent local read just finished.
            lan._last_request = f.now
            return hybrid.cloud_node(online=False)

        async def elapse(seconds):
            f.now += seconds

        async def capture(*args, **kwargs):
            submissions.append(round(f.now - started, 3))
            return "Request sent"

        f.cloud.node.side_effect = offline_response
        with (
            patch.object(api, "request", side_effect=capture),
            patch.object(api, "time", SimpleNamespace(monotonic=lambda: f.now)),
            patch.object(api.asyncio, "sleep", side_effect=elapse),
        ):
            try:
                await self.c.async_command("unlock")
            except health.coordinator.HomeAssistantError:
                pass
        f.cloud.set_param.assert_not_awaited()
        self.assertEqual(submissions, [], "Late simulated HTTP submission in seconds")

    async def test_result_reaches_listener_without_telemetry(self):
        received = []
        self.c.async_add_listener(
            lambda: received.append(self.c.last_commands.get("unlock"))
        )
        await self.c.async_command("unlock")
        await asyncio.sleep(0)
        self.fixture.m.async_send.assert_awaited_once()
        expected = {"transport": "mqtt", "result": "published"}
        self.assertEqual(self.c.last_commands["unlock"], expected)
        self.assertIn(expected, received)

    async def test_offline_snapshot_cannot_report_live_system_status(self):
        self.fixture.offline()
        self.fixture.cloud.node.return_value = health.node(
            status=health.AWAKE, connected=False
        )
        await self.c._cloud_poll.async_refresh()
        view = SimpleNamespace(_key="status", coordinator=self.c, node=self.c.node)
        self.assertNotEqual(sensor.Status.native_value.fget(view), health.AWAKE)


class FallbackTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.f = power.CloudSuspension()
        self.addCleanup(self.f.doCleanups)
        self.f.setUp()

    async def test_takeover_with_unchanged_cloud_data_and_no_lan(self):
        f = self.f
        f.lan = None
        c = f.make()
        c._pause_cloud = False
        # Construct with pause off from the beginning so HA uses its real
        # equality policy for this configuration.
        c.config_entry.options["pause_cloud_on_mqtt"] = False
        replacement = health.coordinator.EmblyxCoordinator(
            c.hass, c.config_entry, f.cloud, None
        )
        replacement.mqtt = c.mqtt
        c.mqtt = None
        f.c = replacement
        self.addCleanup(replacement._close)
        await replacement.async_config_entry_first_refresh()
        await f.finish()
        self.assertTrue(replacement.mqtt_ready)
        f.now += 60
        f.change(False)
        await f.finish()
        self.assertTrue(replacement._cloud_poll.last_update_success)
        self.assertEqual(replacement._cloud_seen, f.now)
        self.assertEqual(replacement.preferred_route, "cloud")

    async def test_paused_unlock_button_hides_empty_intervals(self):
        c = self.f.make()
        self.f.change(True)
        view = SimpleNamespace(_key="unlock", coordinator=c)
        attrs = button.Action.extra_state_attributes.fget(view)
        self.assertTrue(attrs["cloud_polling_paused"])
        self.assertEqual(attrs["http_fallback_interval_seconds"], 300)
        self.assertEqual([k for k, v in attrs.items() if v is None], [])

    async def test_disabled_polling_does_not_advertise_cloud_timer(self):
        c = self.f.make(ready=False, disabled=True)
        await c.async_config_entry_first_refresh()
        await self.f.finish()
        self.assertTrue(c.config_entry.pref_disable_polling)
        self.assertIsNone(c.polling.get("cloud_interval_seconds"))

    async def test_cancelled_check_must_not_renew_a_cached_probe(self):
        f = self.f
        f.lan.call.side_effect = [health.BATTERY, health.IP]
        c = f.make(profile="balanced", no_cloud=True)
        await c.async_config_entry_first_refresh()
        await f.finish()
        self.assertTrue(c.data.local_ok)
        last_completed = c._last_lan_check
        f.now += 1200
        started = asyncio.Event()

        async def stalled_read(*args):
            started.set()
            await asyncio.Event().wait()

        f.lan.call.side_effect = stalled_read
        f.change(False)
        f.fire_backup()
        task = c._fallback_task
        await asyncio.wait_for(started.wait(), 1)
        manual = asyncio.create_task(c.async_probe_local())
        await asyncio.sleep(0)
        f.change(True)
        await asyncio.gather(task, return_exceptions=True)
        ok, *_ = await asyncio.wait_for(manual, 1)
        self.assertEqual((ok, c._last_lan_check), (False, last_completed))


if __name__ == "__main__":
    unittest.main()
