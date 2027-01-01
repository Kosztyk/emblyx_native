"""Offline LAN polling, grace timer and command isolation regressions."""

from __future__ import annotations

import asyncio
import importlib
import json
import sys
import unittest
from datetime import datetime
from pathlib import Path
from types import ModuleType, SimpleNamespace
from unittest.mock import ANY, AsyncMock, Mock, call, patch


class Poller:
    """Only notify listeners if data changed, as in always_update=False."""

    def __init__(self, *args, update_method, **kwargs):
        self.read = update_method
        self.update_interval = kwargs.get("update_interval")
        self.listeners = []
        self.last_update_success = True
        self.data = None

    def async_add_listener(self, callback, context=None):
        self.listeners.append(callback)
        return lambda: self.listeners.remove(callback)

    def async_update_listeners(self):
        for callback in list(self.listeners):
            callback()

    async def async_refresh(self):
        previous = self.data
        self.data = await self.read()
        if self.data != previous:
            self.async_update_listeners()


def load_modules():
    """Import the real integration modules with isolated HA dependencies."""
    name = "_emblyx_health_tests"
    package = ModuleType(name)
    root = Path(__file__).resolve().parents[1]
    package.__path__ = [
        str(root / "custom_components" / "emblyx_native"),
        str(root / "emblyx_native"),
    ]
    modules = {
        name: package,
        "homeassistant": ModuleType("homeassistant"),
        "homeassistant.exceptions": SimpleNamespace(
            HomeAssistantError=type("HomeAssistantError", (Exception,), {}),
            ConfigEntryAuthFailed=type("ConfigEntryAuthFailed", (Exception,), {}),
        ),
        "homeassistant.helpers": ModuleType("homeassistant.helpers"),
        "homeassistant.helpers.update_coordinator": SimpleNamespace(
            DataUpdateCoordinator=Poller,
            UpdateFailed=type("UpdateFailed", (Exception,), {}),
        ),
    }
    with patch.dict(sys.modules, modules):
        return tuple(
            importlib.import_module(f"{name}.{module}")
            for module in ("api", "coordinator", "diagnostics")
        )


api, coordinator, diagnostics = load_modules()
IP = "192.168.10.20"
BATTERY = "3.75V • 53%"
SAVING = "Active, optimizing battery life"
AWAKE = "Active, always online"


def node(status=SAVING, connected=True):
    """Use actual RainMaker field resolution, including a distinct cloud battery."""
    values = {"System Status": status, "Battery Voltage and Level": "3.69V • 47%"}
    params = [
        {"name": name, "data_type": "string", "properties": ["read"]} for name in values
    ]
    return {
        "id": "test-node",
        "status": {"connectivity": {"connected": connected}},
        "config": {"devices": [{"name": "Emblyx", "params": params}]},
        "params": {"Emblyx": values},
    }


def timeout():
    return api.TransientReadError("Communication timed out")


class LocalHealthTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.now = 1000.0
        self.loop = SimpleNamespace(call_later=Mock())
        self.enterContext(patch.object(coordinator, "monotonic", lambda: self.now))
        # The real event loop must remain untouched, even during cancellation.
        clock = SimpleNamespace(**vars(asyncio))
        clock.sleep = AsyncMock()
        self.enterContext(patch.object(coordinator, "asyncio", clock))
        self.local = SimpleNamespace(call=AsyncMock(), writes_allowed=True)
        self.cloud = SimpleNamespace(node=AsyncMock(), set_param=AsyncMock())
        self.entry = SimpleNamespace(
            data={"node_id": "test-node", "mode": "cloud"},
            async_on_unload=Mock(),
        )

    def make_coordinator(self, *, cloud=True):
        c = coordinator.EmblyxCoordinator(
            SimpleNamespace(loop=self.loop),
            self.entry,
            self.cloud if cloud else None,
            self.local,
        )
        self.entry.runtime_data = c
        for poll in c._pollers:
            poll.async_add_listener(c._merge)
        self.addCleanup(c._close)
        self.c = c
        return c

    async def poll(self, *replies):
        self.local.call.reset_mock()
        self.local.call.side_effect = replies
        await self.c._lan_poll.async_refresh()
        return self.c.data

    async def cloud_report(self, status=SAVING, *, connected=True):
        self.cloud.node.return_value = node(status, connected)
        await self.c._cloud_poll.async_refresh()

    async def test_transient_retry_recovers_each_read_independently(self):
        c = self.make_coordinator()
        with self.assertNoLogs(coordinator._LOGGER, "WARNING"):
            result = await self.poll(
                timeout(),
                BATTERY,
                api.Unreachable("Connection could not be established"),
                IP,
            )
        self.assertEqual(
            self.local.call.await_args_list,
            [call("battery"), call("battery"), call("ipaddress"), call("ipaddress")],
        )
        self.assertTrue(result.local_ok)
        self.assertTrue(result.local_connected)
        self.assertTrue(c.local_ready)
        self.assertEqual(result.local_state, "connected")
        self.assertEqual(result.local_failures, 0)
        self.assertEqual(result.local_ip, IP)
        self.assertFalse(result.local_stale)
        self.assertIsNotNone(datetime.fromisoformat(result.local_last_success).tzinfo)

    async def test_http_timeout_is_retried_on_the_same_read_only_route(self):
        c = self.make_coordinator()
        await self.cloud_report()
        await self.poll(BATTERY, IP)
        session = SimpleNamespace(request=Mock(side_effect=TimeoutError()))
        c.local = api.LocalClient(session, IP)
        with patch.object(api, "_LAN_SPACING", 0):
            await c._lan_poll.async_refresh()
        self.assertEqual(
            [request.args for request in session.request.call_args_list],
            [("GET", f"http://{IP}/api/getbattery")] * 2,
        )
        self.assertEqual(c.data.local_failures, 1)
        self.assertEqual(c.data.local_state, "sleeping")

    async def test_sleeping_holds_indicator_but_not_raw_health_or_cloud_battery(self):
        c = self.make_coordinator()
        await self.cloud_report()
        good = await self.poll(BATTERY, IP)
        self.assertEqual((good.level, good.voltage), (47, 3.69))
        self.assertEqual((good.local_level, good.local_voltage), (53, 3.75))
        self.now += 120
        await self.cloud_report()
        with self.assertNoLogs(coordinator._LOGGER, "WARNING"):
            missed = await self.poll(timeout(), timeout())
        self.assertEqual(self.local.call.await_args_list, [call("battery")] * 2)
        self.assertTrue(missed.local_connected)
        self.assertFalse(missed.local_ok)
        self.assertFalse(c.local_ready)
        self.assertEqual(missed.local_state, "sleeping")
        self.assertEqual(missed.local_last_success, good.local_last_success)
        self.assertTrue(missed.local_stale)
        self.assertEqual((missed.local_level, missed.local_voltage), (53, 3.75))
        self.assertEqual((missed.level, missed.voltage), (47, 3.69))
        self.assertFalse(missed.level_stale)
        self.assertFalse(missed.voltage_stale)
        self.assertEqual(missed.local_failures, 1)
        # Cloud-only updates must not count as additional LAN failures.
        await self.cloud_report(AWAKE)
        await self.cloud_report(SAVING)
        self.assertEqual(c.data.local_failures, 1)
        self.assertTrue(c.data.local_connected)
        details = await diagnostics.async_get_config_entry_diagnostics(None, self.entry)
        probe = details["local_probe"]
        self.assertFalse(probe["reachable"])
        self.assertTrue(probe["connected"])
        self.assertTrue(probe["grace_active"])
        self.assertTrue(probe["stale"])
        self.assertFalse(probe["battery_level_parsed"])
        self.assertFalse(probe["battery_voltage_parsed"])
        self.assertEqual(probe["error"], "timeout")
        self.assertEqual(probe["status"], "sleeping")
        self.assertEqual(probe["consecutive_failures"], 1)
        self.assertEqual(probe["last_success"], good.local_last_success)
        self.assertNotIn(IP, json.dumps(details))
        self.assertNotIn("test-node", json.dumps(details))

    async def test_startup_has_no_fabricated_connection_or_reading(self):
        self.make_coordinator()
        await self.cloud_report()
        with self.assertLogs(coordinator._LOGGER, "WARNING"):
            missed = await self.poll(timeout(), timeout())
        self.assertFalse(missed.local_connected)
        self.assertFalse(missed.local_ok)
        self.assertIsNone(missed.local_last_success)
        self.assertIsNone(missed.local_level)
        self.assertIsNone(missed.local_voltage)
        self.loop.call_later.assert_not_called()
        self.assertEqual((missed.level, missed.voltage), (47, 3.69))

    async def test_old_or_offline_cloud_status_cannot_claim_sleep(self):
        self.make_coordinator()
        await self.cloud_report()
        await self.poll(BATTERY, IP)
        self.now += 120
        missed = await self.poll(timeout(), timeout())
        self.assertFalse(missed.local_power_saving)
        self.assertEqual(missed.local_state, "retrying")
        self.assertEqual((missed.level, missed.voltage), (53, 3.75))
        self.assertTrue(missed.level_stale)
        self.assertTrue(missed.voltage_stale)
        await self.cloud_report(connected=False)
        self.assertFalse(self.c.data.local_power_saving)
        self.assertNotEqual(self.c.data.local_state, "sleeping")
        self.assertEqual(self.c.data.level, 53)
        self.assertTrue(self.c.data.level_stale)
        await self.cloud_report()
        self.assertEqual(self.c.data.level, 47)
        self.assertFalse(self.c.data.level_stale)

    async def test_local_only_grace_expires_without_a_new_poll(self):
        c = self.make_coordinator(cloud=False)
        await self.poll(BATTERY, IP)
        self.now += 120
        first = await self.poll(timeout(), timeout())
        self.assertEqual(first.local_state, "retrying")
        self.assertTrue(first.local_connected)
        self.assertEqual((first.level, first.voltage), (53, 3.75))
        self.assertTrue(first.level_stale)
        self.assertTrue(first.voltage_stale)
        seconds, expire, *args = self.loop.call_later.call_args.args
        self.assertEqual(seconds, 300)
        self.now += 120
        again = await self.poll(timeout(), timeout())
        self.assertEqual(again.local_failures, 2)
        self.assertTrue(again.local_connected)
        self.now += 179
        c._merge()
        self.assertTrue(c.data.local_connected)
        observed = []
        c.async_add_listener(lambda: observed.append(c.data.local_connected))
        self.now += 1
        with self.assertLogs(coordinator._LOGGER, "WARNING") as messages:
            expire(*args)
        self.assertEqual(len(messages.records), 1)
        self.assertEqual(observed, [False])
        self.assertEqual(c.data.local_state, "disconnected")
        self.assertTrue(c.data.local_stale)
        self.assertEqual((c.data.local_level, c.data.local_voltage), (53, 3.75))
        self.assertEqual((c.data.level, c.data.voltage), (None, None))
        self.assertFalse(c.local_ready)
        self.assertEqual(self.local.call.await_count, 2)
        with self.assertNoLogs(coordinator._LOGGER, "WARNING"):
            still_down = await self.poll(timeout(), timeout())
        self.assertFalse(still_down.local_connected)
        self.assertEqual(still_down.local_failures, 3)
        self.loop.call_later.assert_called_once()
        recovered = await self.poll("3.72V • 51%", IP)
        self.assertTrue(recovered.local_connected)
        self.assertFalse(recovered.local_stale)
        self.assertEqual(recovered.local_failures, 0)
        self.assertEqual((recovered.level, recovered.voltage), (51, 3.72))

    async def test_recovery_cancels_expiry_even_when_values_are_unchanged(self):
        self.make_coordinator()
        await self.cloud_report(AWAKE)
        await self.poll(BATTERY, IP)
        missed = await self.poll(timeout(), timeout())
        self.assertEqual(missed.local_state, "retrying")
        self.now += 120
        recovered = await self.poll(BATTERY, IP)
        self.loop.call_later.return_value.cancel.assert_called()
        self.assertEqual(recovered.local_state, "connected")
        self.assertIsNone(recovered.local_error)
        self.assertEqual(recovered.local_failures, 0)

    async def test_unload_cancels_pending_expiry(self):
        c = self.make_coordinator(cloud=False)
        await self.poll(BATTERY, IP)
        await self.poll(timeout(), timeout())
        c._close()
        self.loop.call_later.return_value.cancel.assert_called()

    async def test_hard_errors_end_grace_without_retry(self):
        self.make_coordinator()
        await self.cloud_report()
        for failure, expected in (
            (api.AuthError("Authentication rejected"), "authentication_failed"),
            (api.HttpError(403), "authentication_failed"),
            (api.ApiError("Secure connection verification failed"), "error"),
            (api.LocalEndpointNotFound(("getbattery", "battery")), "error"),
            ("unparseable", "error"),
        ):
            with self.subTest(failure=str(failure)):
                await self.poll(BATTERY, IP)
                await self.poll(timeout(), timeout())
                with self.assertLogs(coordinator._LOGGER, "WARNING"):
                    failed = await self.poll(failure)
                self.local.call.assert_awaited_once_with("battery")
                self.assertEqual(failed.local_state, expected)
                self.assertFalse(failed.local_connected)
                self.assertFalse(failed.local_ok)
                # Another timeout cannot undo a hard failure without a success.
                with self.assertLogs(coordinator._LOGGER, "WARNING"):
                    missed = await self.poll(timeout(), timeout())
                self.assertFalse(missed.local_connected)

    async def test_manual_test_cannot_succeed_using_cached_values(self):
        c = self.make_coordinator()
        await self.cloud_report()
        await self.poll(BATTERY, IP)
        self.local.call.side_effect = [timeout(), timeout()]
        ok, level, voltage, ip, error = await c.async_probe_local()
        self.assertFalse(ok)
        self.assertEqual((level, voltage, ip), (None, None, None))
        self.assertEqual(error, "Communication timed out")
        self.assertTrue(c.data.local_connected)
        self.assertTrue(c.data.local_stale)

    async def test_ip_timeout_does_not_repeat_or_lose_the_battery_read(self):
        self.make_coordinator()
        await self.poll(BATTERY, IP)
        current = await self.poll("3.74V • 52%", timeout(), timeout())
        self.assertEqual(
            self.local.call.await_args_list,
            [call("battery"), call("ipaddress"), call("ipaddress")],
        )
        self.assertTrue(current.local_ok)
        self.assertTrue(current.local_connected)
        self.assertFalse(current.local_stale)
        self.assertEqual(current.local_level, 52)
        self.assertEqual(current.local_failures, 0)
        self.assertEqual(current.local_error, "Communication timed out")

    async def test_cancelled_read_releases_probe_without_reporting_failure(self):
        c = self.make_coordinator(cloud=False)
        original = await self.poll(BATTERY, IP)
        with self.assertRaises(asyncio.CancelledError):
            await self.poll(asyncio.CancelledError())
        self.assertTrue(c._probe_finished.is_set())
        self.assertEqual(c.data, original)
        self.local.call.assert_awaited_once_with("battery")

    async def test_retry_yields_to_command_during_backoff(self):
        c = self.make_coordinator(cloud=False)
        await self.poll(BATTERY, IP)

        async def command_started(delay):
            self.assertGreater(delay, 0)
            await c._command_lock.acquire()

        coordinator.asyncio.sleep.side_effect = command_started
        try:
            result = await self.poll(timeout())
            self.assertFalse(result.local_ok)
            self.assertTrue(result.local_connected)
            self.local.call.assert_awaited_once_with("battery")
            coordinator.asyncio.sleep.assert_awaited_once()
        finally:
            if c._command_lock.locked():
                c._command_lock.release()

    async def test_manual_test_joins_inflight_probe_without_duplicate_requests(self):
        c = self.make_coordinator()
        started = asyncio.Event()
        resume = asyncio.Event()

        async def read(endpoint):
            if endpoint == "battery":
                started.set()
                await resume.wait()
                return BATTERY
            return IP

        self.local.call.side_effect = read
        async with asyncio.timeout(1):
            pending = asyncio.create_task(c._lan_poll.async_refresh())
            await started.wait()
            asyncio.get_running_loop().call_soon(resume.set)
            result = await c.async_probe_local()
            await pending
        self.assertEqual(result, (True, 53, 3.75, IP, None))
        self.assertEqual(
            self.local.call.await_args_list, [call("battery"), call("ipaddress")]
        )

    async def test_unconfirmed_unlock_during_grace_never_replayed_or_fallback(self):
        c = self.make_coordinator()
        await self.cloud_report()
        await self.poll(BATTERY, IP)
        await self.poll(timeout(), timeout())
        self.local.call.reset_mock()
        self.local.call.side_effect = api.Unconfirmed(
            "Command timed out, outcome unknown"
        )
        c._send_cloud = AsyncMock()
        with self.assertRaisesRegex(coordinator.HomeAssistantError, "Check the door"):
            await c.async_command("unlock")
        with self.assertRaisesRegex(coordinator.HomeAssistantError, "Duplicate"):
            await c.async_command("unlock")
        self.local.call.assert_awaited_once_with("unlockdoor", deadline=ANY)
        c._send_cloud.assert_not_awaited()
        self.cloud.set_param.assert_not_awaited()
        self.assertEqual(
            c.last_commands["unlock"], {"transport": "lan", "result": "unconfirmed"}
        )


if __name__ == "__main__":
    unittest.main()
