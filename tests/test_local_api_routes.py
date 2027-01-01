"""Offline behavior tests; no Home Assistant instance or network is required.

Run: python -m unittest discover -s tests -v
"""

from __future__ import annotations

import asyncio
import importlib
import json
import sys
import unittest
from pathlib import Path
from types import ModuleType, SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

import aiohttp

ROOT = Path(__file__).resolve().parents[1]
PACKAGE = "_emblyx_local_route_tests"
package = ModuleType(PACKAGE)
integration_path = ROOT / "custom_components" / "emblyx_native"
if not integration_path.is_dir():
    integration_path = ROOT / "emblyx_native"
package.__path__ = [str(integration_path)]
sys.modules[PACKAGE] = package
api = importlib.import_module(PACKAGE + ".api")
model = importlib.import_module(PACKAGE + ".model")
probe = importlib.import_module(PACKAGE + ".probe")
diagnostics = importlib.import_module(PACKAGE + ".diagnostics")

# Only the HA imports are stubbed. Tests call the real _local_reading method,
# with the real LocalClient, HTTP-response handling and battery/IP parsers.
ha = ModuleType("homeassistant")
ha_exceptions = ModuleType("homeassistant.exceptions")
ha_exceptions.ConfigEntryAuthFailed = type("ConfigEntryAuthFailed", (Exception,), {})
ha_exceptions.HomeAssistantError = type("HomeAssistantError", (Exception,), {})
ha_helpers = ModuleType("homeassistant.helpers")
ha_update = ModuleType("homeassistant.helpers.update_coordinator")
ha_update.DataUpdateCoordinator = object
ha_update.UpdateFailed = type("UpdateFailed", (Exception,), {})
with patch.dict(
    sys.modules,
    {
        "homeassistant": ha,
        "homeassistant.exceptions": ha_exceptions,
        "homeassistant.helpers": ha_helpers,
        "homeassistant.helpers.update_coordinator": ha_update,
    },
):
    coordinator = importlib.import_module(PACKAGE + ".coordinator")


class Clock:
    def __init__(self):
        self.value = 100.0
        self.sleeps = []

    def monotonic(self):
        return self.value

    async def sleep(self, seconds):
        self.sleeps.append(seconds)
        self.value += seconds


class Reply:
    def __init__(self, status=200, body="Request sent", *, elapsed=0, error=None):
        self.status = status
        self.body = body
        self.elapsed = elapsed
        self.error = error


class Response:
    def __init__(self, reply, clock):
        self.reply = reply
        self.clock = clock
        self.status = reply.status

    async def __aenter__(self):
        self.clock.value += self.reply.elapsed
        if self.reply.error is not None:
            raise self.reply.error
        return self

    async def __aexit__(self, *args):
        return False

    async def text(self):
        if isinstance(self.reply.body, str):
            return self.reply.body
        return json.dumps(self.reply.body)


class Session:
    def __init__(self, clock, *replies):
        self.clock = clock
        self.replies = list(replies)
        self.calls = []

    def request(self, method, url, **kwargs):
        self.calls.append((method, url, kwargs, self.clock.monotonic()))
        if not self.replies:
            raise AssertionError("Unexpected HTTP attempt")
        return Response(self.replies.pop(0), self.clock)

    @property
    def paths(self):
        return [call[1].split("/api/", 1)[1] for call in self.calls]


class LocalRoutesTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.clock = Clock()
        # A local facade keeps fake timing out of asyncio's real timeout clock.
        self.time_patch = patch.object(
            api, "time", SimpleNamespace(monotonic=self.clock.monotonic)
        )
        self.asyncio_patch = patch.object(
            api,
            "asyncio",
            SimpleNamespace(
                Lock=asyncio.Lock,
                timeout=asyncio.timeout,
                get_running_loop=asyncio.get_running_loop,
                sleep=self.clock.sleep,
            ),
        )
        self.time_patch.start()
        self.asyncio_patch.start()
        self.addCleanup(self.time_patch.stop)
        self.addCleanup(self.asyncio_patch.stop)

    def client(self, *replies, **kwargs):
        session = Session(self.clock, *replies)
        return api.LocalClient(session, "192.168.10.20", **kwargs), session

    async def reading(self, client):
        instance = object.__new__(coordinator.EmblyxCoordinator)
        instance.local = client
        return await instance._local_reading()

    async def test_request_counters_track_failed_calls_and_skip_local_guards(self):
        client, session = self.client(Reply(404), Reply(404))
        with self.assertRaises(api.LocalEndpointNotFound):
            await client.call("battery")
        self.assertEqual(client.traffic.total, 2)
        with self.assertRaises(api.InsecureTransport):
            await client.call("unlockdoor")
        self.assertEqual(client.traffic.total, len(session.calls))
        self.assertEqual(len(session.calls), 2)
        cloud = api.RainMakerClient(
            Session(self.clock, Reply(429)), refresh_token="fixture"
        )
        for _ in range(2):
            with self.assertRaises(api.RateLimited):
                await cloud.nodes()
        self.assertEqual(cloud.traffic.total, 1)
        self.assertEqual(len(cloud.session.calls), 1)

    async def test_modern_probe_connected_and_read_only(self):
        client, session = self.client(
            Reply(body={"voltage": 3.8, "level": 72}),
            Reply(body="192.168.10.20"),
        )
        result = await self.reading(client)
        self.assertTrue(result.ok)
        self.assertEqual((result.level, result.voltage), (72, 3.8))
        self.assertEqual(result.ip, "192.168.10.20")
        self.assertIsNone(result.error)
        self.assertFalse(client.writes_allowed)
        self.assertEqual(session.paths, ["getbattery", "getip"])
        self.assertEqual(client.traffic.total, 2)
        for _, _, options, _ in session.calls:
            self.assertNotIn("middlewares", options)
            self.assertFalse(options["allow_redirects"])
            self.assertTrue(options["ssl"])
        self.assertGreaterEqual(session.calls[1][3] - session.calls[0][3], 1.1 - 1e-8)

    async def test_legacy_probe_fallback_and_cache(self):
        client, session = self.client(
            Reply(404),
            Reply(body="3.8V - 72%"),
            Reply(404),
            Reply(body={"ip": "192.168.10.20"}),
            Reply(body="3.8V - 72%"),
            Reply(body="192.168.10.20"),
        )
        self.assertTrue((await self.reading(client)).ok)
        self.assertTrue((await self.reading(client)).ok)
        self.assertEqual(
            session.paths,
            ["getbattery", "battery", "getip", "ipaddress", "battery", "ipaddress"],
        )
        self.assertEqual(client.traffic.total, 6)
        for previous, current in zip(session.calls, session.calls[1:]):
            self.assertGreaterEqual(current[3] - previous[3], 1.1 - 1e-8)

    async def test_cached_legacy_recovers_after_firmware_route_change(self):
        client, session = self.client(
            Reply(404),
            Reply(body="3.8V - 72%"),
            Reply(404),
            Reply(body="3.8V - 72%"),
            Reply(body="3.8V - 72%"),
        )
        for _ in range(3):
            await client.call("battery")
        self.assertEqual(
            session.paths,
            ["getbattery", "battery", "battery", "getbattery", "getbattery"],
        )

    async def test_both_battery_routes_missing_stays_disconnected(self):
        client, session = self.client(Reply(404), Reply(404))
        result = await self.reading(client)
        self.assertFalse(result.ok)
        self.assertEqual(session.paths, ["getbattery", "battery"])
        self.assertIn("/api/getbattery", result.error)
        self.assertIn("/api/battery", result.error)
        self.assertNotIn("192.168.10.20", result.error)
        success, _, message = probe.format_probe_result(
            result.ok, result.level, result.voltage, result.ip, result.error
        )
        self.assertFalse(success)
        self.assertIn("server replied HTTP 404", message)
        self.assertNotIn("Wake the device", message)

    async def test_ip_error_does_not_hide_verified_battery_connection(self):
        client, session = self.client(Reply(body="3.8V - 72%"), Reply(404), Reply(404))
        result = await self.reading(client)
        self.assertTrue(result.ok)
        self.assertIsNone(result.ip)
        self.assertIn("/api/getip", result.error)
        self.assertEqual(session.paths, ["getbattery", "getip", "ipaddress"])

    async def test_unrecognized_battery_is_not_treated_as_connected(self):
        client, session = self.client(Reply(body={"unknown_wrapper": {"level": 72}}))
        result = await self.reading(client)
        self.assertFalse(result.ok)
        self.assertEqual(result.error, "Unrecognized battery response")
        self.assertEqual(session.paths, ["getbattery"])

    async def test_user_reported_getbattery_body_and_normal_bullet(self):
        # The first body is exactly what the user observed on /api/getbattery.
        # The existing parser must tolerate the separator without weakening
        # its validation of voltage/percentage labels or accepted ranges.
        for body in ["3.73V â€¢ 50%", "3.73V • 50%"]:
            with self.subTest(body=body):
                client, session = self.client(
                    Reply(body=body), Reply(body="192.168.10.20")
                )
                result = await self.reading(client)
                self.assertTrue(result.ok)
                self.assertEqual((result.level, result.voltage), (50.0, 3.73))
                self.assertIsNone(result.error)
                self.assertEqual(session.paths, ["getbattery", "getip"])

    async def test_read_failures_other_than_404_never_try_alias(self):
        cases = [
            (Reply(401), api.AuthError),
            (Reply(403), api.HttpError),
            (Reply(409), api.NotConfigured),
            (Reply(429), api.RateLimited),
            (Reply(500), api.HttpError),
            (Reply(error=TimeoutError()), api.ApiError),
            (Reply(error=aiohttp.ClientConnectionError()), api.ApiError),
            (
                Reply(error=aiohttp.ServerFingerprintMismatch(b"a", b"b", "test", 443)),
                api.ApiError,
            ),
        ]
        for reply, error in cases:
            with self.subTest(error=error.__name__, status=reply.status):
                client, session = self.client(reply)
                with self.assertRaises(error):
                    await client.call("battery")
                self.assertEqual(session.paths, ["getbattery"])

    async def test_modern_setters_keep_parameters_and_command_protection(self):
        client, session = self.client(Reply(), Reply(), allow_insecure=True)
        await client.call("operationmode", "manual")
        await client.call("alertlevel", "phoneonly")
        self.assertEqual(session.paths, ["setoperationmode", "setalertlevel"])
        for call, value in zip(session.calls, ["manual", "phoneonly"]):
            self.assertEqual(call[2]["params"], {"value": value})
            self.assertEqual(len(call[2]["middlewares"]), 1)

    async def test_legacy_setter_fallback_only_after_404_and_cached(self):
        client, session = self.client(Reply(404), Reply(), Reply(), allow_insecure=True)
        await client.call("operationmode", "manual")
        await client.call("operationmode", "auto")
        self.assertEqual(
            session.paths, ["setoperationmode", "operationmode", "operationmode"]
        )
        self.assertEqual(session.calls[0][2]["params"], session.calls[1][2]["params"])
        for previous, current in zip(session.calls, session.calls[1:]):
            self.assertGreaterEqual(current[3] - previous[3], 1.1 - 1e-8)

    async def test_setter_timeout_auth_throttle_or_uncertain_ack_never_replayed(self):
        cases = [
            (Reply(401), api.AuthError),
            (Reply(409), api.NotConfigured),
            (Reply(429), api.RateLimited),
            (Reply(error=TimeoutError()), api.Unconfirmed),
            (Reply(error=aiohttp.ClientConnectionError()), api.Unconfirmed),
            (
                Reply(error=aiohttp.ServerFingerprintMismatch(b"a", b"b", "test", 443)),
                api.ApiError,
            ),
            (Reply(body={"success": True, "error": "failed"}), api.Unconfirmed),
            (Reply(body="unexpected acknowledgement"), api.Unconfirmed),
        ]
        for reply, error in cases:
            with self.subTest(error=error.__name__, status=reply.status):
                client, session = self.client(reply, allow_insecure=True)
                with self.assertRaises(error):
                    await client.call("operationmode", "manual")
                self.assertEqual(session.paths, ["setoperationmode"])

    async def test_unlock_light_restart_have_no_alias_or_duplicate(self):
        for endpoint in ["unlockdoor", "staircaselight", "restart"]:
            for reply, error in [
                (Reply(404), api.LocalEndpointNotFound),
                (Reply(error=TimeoutError()), api.Unconfirmed),
            ]:
                with self.subTest(endpoint=endpoint, error=error.__name__):
                    client, session = self.client(reply, allow_insecure=True)
                    with self.assertRaises(error):
                        await client.call(endpoint)
                    self.assertEqual(session.paths, [endpoint])

    async def test_security_rules_unchanged(self):
        client, session = self.client()
        with self.assertRaises(api.InsecureTransport):
            await client.call("operationmode", "manual")
        self.assertEqual(session.calls, [])
        client, session = self.client(username="user", password="test-password")
        with self.assertRaises(api.InsecureTransport):
            await client.call("battery")
        self.assertEqual(session.calls, [])
        client, session = self.client(
            Reply(), username="user", password="test-password", https=True
        )
        await client.call("alertlevel", "disabled")
        self.assertTrue(session.calls[0][1].startswith("https://"))
        self.assertIn("Authorization", session.calls[0][2]["headers"])
        self.assertTrue(session.calls[0][2]["ssl"])

    async def test_slow_404_does_not_send_stale_setter_fallback(self):
        client, session = self.client(
            Reply(404, elapsed=9.5), Reply(), allow_insecure=True
        )
        with self.assertRaisesRegex(api.ApiError, "fallback expired"):
            await client.call("operationmode", "manual")
        self.assertEqual(session.paths, ["setoperationmode"])
        # A new explicit action may use the discovered legacy route.
        await client.call("operationmode", "manual")
        self.assertEqual(session.paths, ["setoperationmode", "operationmode"])

    async def test_command_queue_budget_still_applies(self):
        client, session = self.client(allow_insecure=True)
        await client._lock.acquire()
        try:
            with (
                patch.object(api, "_MAX_COMMAND_WAIT", 0.01),
                self.assertRaises(api.RateLimited),
            ):
                await client.call("operationmode", "manual")
        finally:
            client._lock.release()
        self.assertEqual(session.calls, [])

    async def test_queued_action_obeys_original_deadline_after_lock(self):
        client, session = self.client(allow_insecure=True)
        async with client._lock:
            waiting = asyncio.create_task(client.call("unlockdoor", deadline=101.0))
            await asyncio.sleep(0)
            self.clock.value = 101.0
        with self.assertRaises(api.CommandExpired):
            await waiting
        self.assertEqual(session.calls, [])
        self.assertEqual(client.traffic.total, 0)

    async def test_legacy_route_inherits_original_deadline(self):
        client, session = self.client(Reply(404), allow_insecure=True)
        with self.assertRaises(api.CommandExpired):
            await client.call("operationmode", "manual", deadline=101.0)
        self.assertEqual(session.paths, ["setoperationmode"])

    async def test_scheduler_oversleep_during_pacing_drops_expired_action(self):
        client, session = self.client(Reply(body="3.8V • 72%"), allow_insecure=True)
        await client.call("battery")

        async def late_resume(seconds):
            self.clock.value += seconds + 0.1

        with (
            patch.object(api.asyncio, "sleep", side_effect=late_resume),
            self.assertRaises(api.CommandExpired),
        ):
            await client.call("unlockdoor", deadline=101.15)
        self.assertEqual(session.paths, ["getbattery"])
        self.assertEqual(client.traffic.total, 1)

    async def test_late_reply_to_timely_submission_is_still_accepted(self):
        client, session = self.client(Reply(elapsed=4), allow_insecure=True)
        self.assertEqual(
            await client.call("unlockdoor", deadline=100.1), "Request sent"
        )
        self.assertEqual(session.paths, ["unlockdoor"])
        self.assertEqual(self.clock.value, 104)

    async def test_refreshing_cloud_credentials_must_not_renew_action(self):
        session = Session(
            self.clock,
            Reply(body={"accesstoken": "fixture"}, elapsed=api.MAX_ACTION_AGE),
        )
        client = api.RainMakerClient(session, refresh_token="fixture")
        with self.assertRaises(api.CommandExpired):
            await client.set_param("test", "Emblyx", "Unlock Door", True)
        self.assertEqual([call[0] for call in session.calls], ["POST"])

    async def test_pool_wait_cannot_extend_local_or_cloud_deadline(self):
        # A real aiohttp request stack with a fake connector. No network I/O.
        async def late_connect(*args, **kwargs):
            self.clock.value += 1
            return Mock()

        async with aiohttp.ClientSession() as session:
            with (
                patch.object(session.connector, "connect", side_effect=late_connect),
                patch.object(
                    aiohttp.ClientRequest, "send", new_callable=AsyncMock
                ) as send,
            ):
                lan = api.LocalClient(session, "192.168.10.20", allow_insecure=True)
                with self.assertRaises(api.CommandExpired):
                    await lan.call("unlockdoor", deadline=101)
                cloud = api.RainMakerClient(session, refresh_token="fixture")
                cloud.access_token = "test"
                cloud._expires = 200
                with self.assertRaises(api.CommandExpired):
                    await cloud.set_param(
                        "test",
                        "Emblyx",
                        "Unlock Door",
                        True,
                        before_send=lambda: api.check_deadline(102),
                    )
                send.assert_not_awaited()

    async def test_disconnect_after_http_submission_never_replays(self):
        async with aiohttp.ClientSession() as session:
            with (
                patch.object(
                    session.connector, "connect", new=AsyncMock(return_value=Mock())
                ),
                patch.object(
                    aiohttp.ClientRequest,
                    "send",
                    side_effect=aiohttp.ServerDisconnectedError(),
                ) as send,
            ):
                client = api.LocalClient(session, "192.168.10.20", allow_insecure=True)
                with self.assertRaises(api.Unconfirmed):
                    await client.call("unlockdoor")
                send.assert_awaited_once()

    async def test_diagnostics_keep_404_category_without_endpoint_or_address(self):
        client, _ = self.client(Reply(404), Reply(404))
        result = await self.reading(client)
        runtime = SimpleNamespace(
            node=None,
            local=client,
            data=SimpleNamespace(
                local_ok=result.ok,
                local_level=None,
                local_voltage=None,
                local_ip=None,
                local_error=result.error,
            ),
        )
        result = await diagnostics.async_get_config_entry_diagnostics(
            None, SimpleNamespace(runtime_data=runtime, data={"mode": "cloud"})
        )
        self.assertEqual(result["local_probe"]["error"], "endpoint_not_found")
        serialized = json.dumps(result)
        self.assertNotIn("192.168.10.20", serialized)
        self.assertNotIn("/api/", serialized)


if __name__ == "__main__":
    unittest.main()
