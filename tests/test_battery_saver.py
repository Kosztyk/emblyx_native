"""RainMaker suspension under MQTT, including setup and recovery races."""

import asyncio
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

import test_lan_health as health
from test_hybrid import cloud_node
from test_lan_health import coordinator
from test_mqtt_bridge import STATE


class Poller(health.Poller):
    """Match HA's success, timer reset and always_update behavior."""

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.always_update = kwargs["always_update"]
        self.scheduled = False

    def async_set_updated_data(self, data):
        self.data = data
        self.last_update_success = True
        self.scheduled = bool(self.update_interval)
        self.async_update_listeners()

    async def async_refresh(self):
        old = self.data
        previous = self.last_update_success
        try:
            self.data = await self.read()
        except coordinator.UpdateFailed:
            self.last_update_success = False
        else:
            self.last_update_success = True
        self.scheduled = bool(self.update_interval)
        if (
            self.always_update
            or previous != self.last_update_success
            or old != self.data
        ):
            self.async_update_listeners()


class CloudSuspension(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.now = 700.0
        self.enterContext(patch.object(coordinator, "monotonic", lambda: self.now))
        self.enterContext(patch.object(coordinator, "DataUpdateCoordinator", Poller))
        self.cloud = SimpleNamespace(
            node=AsyncMock(return_value=cloud_node()), set_param=AsyncMock()
        )
        self.lan = SimpleNamespace(call=AsyncMock(), writes_allowed=True)
        self.tasks = []

    def make(self, *, ready=True, profile="eco", disabled=False, no_cloud=False):
        def schedule(hass, coro, name, *, eager_start=True):
            task = asyncio.create_task(coro, name=name)
            self.tasks.append(task)
            return task

        entry = SimpleNamespace(
            data={"node_id": "test-node", "mode": "cloud"},
            options={"pause_cloud_on_mqtt": True, "poll_profile": profile},
            async_on_unload=Mock(),
            pref_disable_polling=disabled,
            async_create_background_task=schedule,
        )
        self.c = coordinator.EmblyxCoordinator(
            SimpleNamespace(loop=asyncio.get_running_loop()),
            entry,
            None if no_cloud else self.cloud,
            self.lan,
        )
        self.addCleanup(self.c._close)
        self.c.mqtt = SimpleNamespace(
            ready=ready,
            matched=ready,
            state=STATE.copy(),
            status="connected" if ready else "listening",
            available=lambda key: self.c.mqtt.ready,
            close=Mock(),
        )
        return self.c

    def change(self, ready):
        self.c.mqtt.ready = ready
        self.c.mqtt.status = "connected" if ready else "disconnected"
        self.c._mqtt_changed()

    async def finish(self):
        await asyncio.gather(*self.tasks)
        self.tasks.clear()

    async def test_ready_at_start_keeps_one_schema_read_and_skips_queued_polls(self):
        c = self.make()
        await c.async_config_entry_first_refresh()
        await self.finish()
        self.assertTrue(c.polling["pause_cloud_on_mqtt"])
        self.assertTrue(c.polling["cloud_polling_paused"])
        self.assertIsNone(c.polling["cloud_interval_seconds"])
        self.assertIsNone(c._cloud_poll.update_interval)
        self.assertIsNotNone(c.node)
        self.assertEqual(c.preferred_route, "mqtt")
        self.assertEqual(c.data.level, 46)
        self.now += 3600
        await c._cloud_poll.async_refresh()
        self.change(True)
        self.assertEqual(c._cloud_seen, 700.0)
        self.assertFalse(c._cloud_poll.scheduled)
        self.cloud.node.assert_awaited_once()
        self.lan.call.assert_not_awaited()

    async def test_disconnect_refreshes_even_unchanged_data_and_recovers(self):
        c = self.make(ready=False)
        await c.async_config_entry_first_refresh()
        await self.finish()
        self.assertEqual(c.preferred_route, "cloud")
        self.assertTrue(c._cloud_poll.scheduled)
        self.change(True)
        self.assertFalse(c._cloud_poll.scheduled)
        self.now += 3600
        self.change(False)
        self.change(False)
        self.assertIsNone(c.cloud_param("unlock"))
        self.assertIsNone(c.data.level)
        self.assertEqual(c.polling["cloud_interval_seconds"], 15)
        self.assertFalse(c.polling["cloud_polling_paused"])
        self.assertEqual(len(self.tasks), 1)
        await self.finish()
        self.assertTrue(c._cloud_poll.scheduled)
        self.assertEqual(c.preferred_route, "cloud")
        self.assertEqual(c.data.level, 47)
        self.assertEqual(self.cloud.node.await_count, 2)
        self.change(True)
        self.assertFalse(c._cloud_poll.scheduled)
        self.assertEqual(c.preferred_route, "mqtt")
        self.lan.call.assert_not_awaited()
        self.cloud.set_param.assert_not_awaited()

    async def test_loss_before_or_during_initial_read_does_not_duplicate(self):
        started = asyncio.Event()
        release = asyncio.Event()

        async def read(_):
            started.set()
            await release.wait()
            return cloud_node()

        self.cloud.node.side_effect = read
        c = self.make()
        await c.async_config_entry_first_refresh()
        self.change(False)
        await asyncio.wait_for(started.wait(), 1)
        self.change(True)
        self.change(False)
        self.assertEqual(len(self.tasks), 1)
        release.set()
        await self.finish()
        self.cloud.node.assert_awaited_once()
        self.assertTrue(c._cloud_poll.scheduled)
        self.assertEqual(c.preferred_route, "cloud")
        self.lan.call.assert_not_awaited()

    async def test_reconnect_before_or_during_fallback_leaves_no_timer(self):
        c = self.make()
        await c.async_config_entry_first_refresh()
        await self.finish()
        self.change(False)
        self.change(True)
        await self.finish()
        self.cloud.node.assert_awaited_once()

        async def reconnect(_):
            self.change(True)
            return cloud_node()

        self.cloud.node.side_effect = reconnect
        self.change(False)
        await self.finish()
        self.assertEqual(self.cloud.node.await_count, 2)
        self.assertFalse(c._cloud_poll.scheduled)
        self.assertTrue(c.polling["cloud_polling_paused"])
        self.lan.call.assert_not_awaited()

    async def test_paused_after_failure_does_not_manufacture_recovery(self):
        c = self.make(ready=False)
        self.cloud.node.side_effect = health.timeout()
        await c.async_config_entry_first_refresh()
        await self.finish()
        self.change(True)
        await c._cloud_poll.async_refresh()
        self.cloud.node.assert_awaited_once()
        self.assertFalse(c._cloud_poll.last_update_success)
        self.assertFalse(c._cloud_poll.scheduled)
        self.assertIsNone(c.node)
        self.cloud.node.side_effect = None
        self.change(False)
        await self.finish()
        self.assertEqual(c.preferred_route, "cloud")
        self.lan.call.assert_not_awaited()

    async def test_reconnect_during_cloud_preflight_aborts_before_any_write(self):
        c = self.make(ready=False)
        await c.async_config_entry_first_refresh()
        await self.finish()

        async def reconnect(_):
            self.change(True)
            return cloud_node()

        self.cloud.node.side_effect = reconnect
        with self.assertRaisesRegex(coordinator.HomeAssistantError, "MQTT reconnected"):
            await c.async_command("unlock")
        self.cloud.set_param.assert_not_awaited()
        self.lan.call.assert_not_awaited()
        self.assertTrue(c.polling["cloud_polling_paused"])
        self.assertFalse(c._cloud_poll.scheduled)

    async def test_disconnect_does_not_retry_rejected_credentials(self):
        c = self.make()
        await c.async_config_entry_first_refresh()
        await self.finish()
        c.cloud_auth_failed = True
        self.change(False)
        self.assertFalse(self.tasks)
        self.assertIsNone(c.node)
        self.cloud.node.assert_awaited_once()
        self.lan.call.assert_not_awaited()

    async def test_no_resume_when_disabled_or_unloading(self):
        for disabled in (True, False):
            c = self.make(disabled=disabled)
            await c.async_config_entry_first_refresh()
            await self.finish()
            self.cloud.node.reset_mock()
            self.change(False)
            if disabled:
                self.assertFalse(self.tasks)
            c._close()
            await self.finish()
            self.cloud.node.assert_not_awaited()

    async def test_all_profiles_keep_their_own_lan_interval(self):
        for profile, seconds in (
            ("eco", None),
            ("balanced", 1800),
            ("performance", 120),
        ):
            c = self.make(profile=profile)
            self.change(True)
            self.assertTrue(c.polling["cloud_polling_paused"])
            self.assertEqual(c.polling["http_interval_seconds"], seconds)
            self.change(False)
            self.assertEqual(c._cloud_poll.update_interval.total_seconds(), 15)
        c = self.make(no_cloud=True)
        self.change(True)
        self.assertFalse(c.polling["cloud_polling_paused"])
        self.assertIsNone(c.polling["cloud_interval_seconds"])
        self.cloud.node.assert_not_awaited()
        self.lan.call.assert_not_awaited()

    def fire_backup(self):
        timer = self.c._fallback_timer
        self.assertIsNotNone(timer)
        timer.cancel()
        self.c._fallback_due()

    async def test_cold_start_all_profiles_and_no_duplicate_reads(self):
        self.lan.call.side_effect = lambda endpoint: (
            "3.72V • 54%" if endpoint == "battery" else "192.168.1.3"
        )
        for profile, normal, emergency in (
            ("eco", None, 300),
            ("balanced", 1800, 120),
            ("performance", 120, 60),
        ):
            with self.subTest(profile=profile):
                self.lan.call.reset_mock()
                c = self.make(profile=profile, no_cloud=True, ready=False)
                c.mqtt = None
                await c.async_config_entry_first_refresh()
                self.assertEqual(self.lan.call.await_count, 2 if normal else 0)
                self.assertAlmostEqual(
                    c._fallback_timer.when() - c.hass.loop.time(), 20, delta=1
                )
                self.now += 20
                self.fire_backup()
                await self.finish()
                self.assertEqual(self.lan.call.await_count, 2)
                self.assertEqual(c.data.level, 54)
                self.assertEqual(c.http_interval, emergency)
                self.assertEqual(c.lan_interval, normal)
                self.assertTrue(c.polling["http_fallback_active"])
                expected = emergency - (20 if normal else 0)
                self.assertAlmostEqual(
                    c._fallback_timer.when() - c.hass.loop.time(), expected, delta=1
                )
                self.now += expected
                self.fire_backup()
                await self.finish()
                self.assertEqual(self.lan.call.await_count, 3)
                self.lan.call.assert_awaited_with("battery")
                self.assertTrue(c.local_ip_cached)
                c._close()
                self.assertIsNone(c._fallback_timer)
        self.cloud.node.assert_not_awaited()

    async def test_no_backup_if_disabled_or_read_permission_missing(self):
        for disabled in (True, False):
            for profile in ("eco", "performance"):
                self.lan.reads_allowed = disabled
                c = self.make(
                    profile=profile, ready=False, disabled=disabled, no_cloud=True
                )
                await c.async_config_entry_first_refresh()
                await self.finish()
                self.assertIsNone(c.http_interval)
                self.assertIsNone(c._lan_poll.update_interval)
                self.assertIsNone(c._fallback_timer)
                self.assertIsNone(c.polling["http_fallback_interval_seconds"])
                c._close()
        self.lan.call.assert_not_awaited()

    async def test_cloud_expiry_without_next_poll_and_recovery_before_http(self):
        c = self.make(ready=False)
        await c.async_config_entry_first_refresh()
        await self.finish()
        self.assertIsNone(c._fallback_timer)
        self.assertIsNotNone(c._cloud_expiry)
        self.now += 31
        c._cloud_expiry.cancel()
        c._expire_cloud()
        self.assertIsNone(c.node)
        self.assertIsNone(c.data.level)
        timer = c._fallback_timer
        self.assertAlmostEqual(timer.when() - c.hass.loop.time(), 5, delta=1)
        self.change(False)
        self.assertIs(c._fallback_timer, timer)
        await c._cloud_poll.async_refresh()
        self.assertTrue(timer.cancelled())
        self.assertIsNone(c._fallback_timer)
        self.assertEqual(c.preferred_route, "cloud")
        self.lan.call.assert_not_awaited()

    async def test_slow_takeover_gets_priority_over_first_http_check(self):
        c = self.make()
        await c.async_config_entry_first_refresh()
        await self.finish()
        self.now += 1000
        started = asyncio.Event()
        release = asyncio.Event()

        async def slower_read(node):
            started.set()
            await release.wait()
            return cloud_node()

        self.cloud.node.side_effect = slower_read
        self.change(False)
        await asyncio.wait_for(started.wait(), timeout=1)
        self.fire_backup()
        self.assertFalse(c.polling["http_fallback_active"])
        self.assertIsNotNone(c._fallback_timer)
        release.set()
        await self.finish()
        self.assertIsNone(c._fallback_timer)
        self.lan.call.assert_not_awaited()

    async def test_recovery_during_first_get_cancels_only_automatic_read(self):
        c = self.make(no_cloud=True)
        await c.async_config_entry_first_refresh()
        self.change(False)
        started = asyncio.Event()

        async def hang(endpoint):
            started.set()
            await asyncio.Event().wait()

        self.lan.call.side_effect = hang
        self.fire_backup()
        task = c._fallback_task
        self.assertEqual(c.data.local_state, "checking")
        await asyncio.wait_for(started.wait(), timeout=1)
        self.change(True)
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertTrue(c._probe_finished.is_set())
        self.assertIsNone(c._fallback_timer)
        self.assertFalse(c.polling["http_fallback_active"])
        self.assertEqual(c.data.local_state, "on_demand")
        self.lan.call.assert_awaited_once_with("battery")
        self.cloud.set_param.assert_not_awaited()

    async def test_cloud_immediate_takeover_even_with_pause_off(self):
        for profile in ("eco", "balanced", "performance"):
            self.lan.call.side_effect = lambda endpoint: (
                "3.73V • 50%" if endpoint == "battery" else "192.168.1.3"
            )
            c = self.make(profile=profile)
            c._pause_cloud = False
            await c.async_config_entry_first_refresh()
            await self.finish()
            self.cloud.node.reset_mock()
            self.lan.call.reset_mock()
            self.now += 600
            self.change(False)
            self.change(False)
            await self.finish()
            self.cloud.node.assert_awaited_once()
            self.assertEqual(c.preferred_route, "cloud")
            self.assertIsNone(c._fallback_timer)
            self.lan.call.assert_not_awaited()
            c._close()

    async def test_http_failure_retries_without_command_or_request_storm(self):
        c = self.make(no_cloud=True)
        await c.async_config_entry_first_refresh()
        self.change(False)
        self.lan.call.side_effect = coordinator.ApiError("failed")
        async with c._command_lock:
            self.fire_backup()
            self.lan.call.assert_not_awaited()
        self.fire_backup()
        await self.finish()
        timer = c._fallback_timer
        self.assertAlmostEqual(timer.when() - c.hass.loop.time(), 300, delta=1)
        self.change(False)
        self.assertIs(c._fallback_timer, timer)
        self.lan.call.assert_awaited_once_with("battery")
        self.assertEqual(c.data.local_state, "error")
        self.change(True)
        self.assertTrue(timer.cancelled())
        self.assertEqual(c.data.local_state, "on_demand")
        self.assertIsNone(c.lan_interval)
        self.cloud.set_param.assert_not_awaited()

    async def test_capped_cloud_backoff_and_unchanged_recovery(self):
        c = self.make(ready=False)
        await c.async_config_entry_first_refresh()
        await self.finish()
        good = self.cloud.node.return_value
        self.cloud.node.side_effect = coordinator.ApiError("Service unavailable")
        for wait in [15, 30, 60, 120, 240, 300, 300]:
            await c._cloud_poll.async_refresh()
            self.assertEqual(c._cloud_poll.update_interval.total_seconds(), wait)
            self.assertEqual(c.polling["cloud_interval_seconds"], wait)
            self.assertIsNone(c.live_node)
        self.cloud.node.side_effect = None
        self.cloud.node.return_value = good
        await c._cloud_poll.async_refresh()
        self.assertEqual(c.polling["cloud_interval_seconds"], 15)
        self.assertEqual(c.connection_diagnostics["active_communication"], "cloud")
        self.assertIsNone(c._fallback_timer)
        self.change(True)
        self.assertTrue(c.cloud_paused)
        self.lan.call.assert_not_awaited()

    async def test_capped_http_backoff_all_profiles_and_profile_recovery(self):
        for profile, base, normal in (
            ("eco", 300, None),
            ("balanced", 120, 1800),
            ("performance", 60, 120),
        ):
            with self.subTest(profile=profile):
                c = self.make(profile=profile, no_cloud=True)
                self.lan.call.side_effect = coordinator.ApiError("LAN failed")
                await c.async_config_entry_first_refresh()
                await self.finish()
                self.change(False)
                self.now += 400
                for run in range(8):
                    self.fire_backup()
                    await self.finish()
                    wait = min(base * 2**run, 1800)
                    self.assertIsNone(c._lan_poll.update_interval)
                    self.assertEqual(c.http_interval, wait)
                    self.assertAlmostEqual(
                        c._fallback_timer.when() - c.hass.loop.time(), wait, delta=1
                    )
                    self.now += wait
                self.lan.call.side_effect = [health.BATTERY, health.IP]
                self.fire_backup()
                await self.finish()
                self.assertEqual(c.http_interval, base)
                self.assertTrue(c.data.local_ok)
                self.change(True)
                self.assertIsNone(c._fallback_timer)
                self.assertEqual(c.http_interval, normal)
                self.assertEqual(
                    c._lan_poll.update_interval,
                    coordinator.timedelta(seconds=normal) if normal else None,
                )
                c._close()

    async def test_backup_caches_ip_hourly_while_explicit_checks_stay_fresh(self):
        c = self.make(no_cloud=True)
        await c.async_config_entry_first_refresh()
        self.change(False)

        def read(endpoint):
            return health.BATTERY if endpoint == "battery" else health.IP

        self.lan.call.side_effect = read
        for offset in (0, 300, 600, 3300, 3600):
            self.now = 700 + offset
            self.fire_backup()
            await self.finish()
            self.assertEqual(c.local_ip_cached, offset not in (0, 3600))
            self.assertEqual(c.data.local_ip, health.IP)
        self.assertEqual(
            [r.args[0] for r in self.lan.call.await_args_list],
            [
                "battery",
                "ipaddress",
                "battery",
                "battery",
                "battery",
                "battery",
                "ipaddress",
            ],
        )
        self.assertTrue((await c.async_probe_local())[0])
        self.assertEqual(self.lan.call.await_count, 9)
        self.assertFalse(c.local_ip_cached)
        self.now += 300
        began = asyncio.Event()
        resume = asyncio.Event()

        async def hold(endpoint):
            if endpoint == "battery":
                began.set()
                await resume.wait()
            return read(endpoint)

        self.lan.call.side_effect = hold
        self.fire_backup()
        await asyncio.wait_for(began.wait(), 1)
        manual = asyncio.create_task(c.async_probe_local())
        await asyncio.sleep(0)
        resume.set()
        self.assertEqual((await manual)[3], health.IP)
        await self.finish()
        self.assertEqual(self.lan.call.await_count, 11)
        self.assertFalse(c.local_ip_cached)

    async def test_disabled_polling_expires_cloud_without_http(self):
        self.lan = None
        c = self.make(ready=False, disabled=True)
        await c.async_config_entry_first_refresh()
        await self.finish()
        self.assertEqual(c.cloud_polling_status, "disabled")
        self.assertIsNotNone(c.live_node)
        self.now += 31
        c._cloud_expiry.cancel()
        c._expire_cloud()
        self.assertIsNone(c.live_node)
        self.assertEqual(c.preferred_route, "unavailable_route")
        self.assertIsNone(c._fallback_timer)
        self.cloud.node.assert_awaited_once()

    async def test_command_diagnostics_do_not_wait_for_network_or_expose_values(self):
        c = self.make()
        c.mqtt.async_send = AsyncMock()
        c.mqtt.live_sequence = 1
        await c.async_config_entry_first_refresh()
        await self.finish()
        self.cloud.node.reset_mock()
        events = []
        c.async_add_listener(lambda: events.append(c.connection_diagnostics))
        await c.async_command("unlock")
        self.assertEqual(events[-1]["last_command_result"], "published")
        self.assertEqual(events[-1]["last_command_route"], "mqtt")
        self.assertEqual(c.mqtt.async_send.await_args.kwargs["deadline"], 710)
        with self.assertRaisesRegex(coordinator.HomeAssistantError, "Duplicate"):
            await c.async_command("unlock")
        c.mqtt.async_send.assert_awaited_once()
        self.now += 3
        c.mqtt.async_send.side_effect = coordinator.Unconfirmed("No response")
        with self.assertRaises(coordinator.HomeAssistantError):
            await c.async_command("unlock")
        self.assertEqual(events[-1]["last_command_result"], "unconfirmed")
        self.assertNotIn(STATE["phone"], str(events))
        self.cloud.node.assert_not_awaited()
        self.lan.call.assert_not_awaited()
