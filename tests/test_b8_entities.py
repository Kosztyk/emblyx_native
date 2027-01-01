"""b8 entity state boundaries and minute updates, using synthetic data only."""

import unittest
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

from ha_upgrade import snapshot

from custom_components.emblyx_native import binary_sensor, event, select, sensor
from custom_components.emblyx_native.intercom_ip import current_intercom_ip


class ViewTests(unittest.TestCase):
    def setUp(self):
        node = snapshot()
        self.c = SimpleNamespace(
            node=node,
            initial_node=node,
            live_node=node,
            cloud_paused=False,
            cloud_polling_status="scheduled",
            cloud_last_success_at="2027-01-01T10:00:00+00:00",
            last_update_success=True,
            local=None,
            mqtt_value=Mock(return_value=None),
            mqtt_matched=False,
            mqtt_ready=False,
            mqtt_link_connected=False,
            mqtt_state_fresh=False,
            mqtt_event_ready=False,
            mqtt_status="disconnected",
        )
        self.entry = SimpleNamespace(unique_id="scenario", title="Intercom")

    def test_expired_cloud_readings_do_not_leak_through_metadata(self):
        c = self.c
        c.node["params"]["Emblyx"].update({"Ring Sensor": True, "Door Sensor": True})
        ring = binary_sensor.Ring(c, self.entry, "ring_status")
        signal = binary_sensor.DoorSignal(c, self.entry, "door_signal")
        mode = select.Setting(c, self.entry, "operation")
        alert = select.Setting(c, self.entry, "alert")
        status = sensor.Status(c, self.entry, "status")
        uptime = sensor.Status(c, self.entry, "uptime")
        self.assertTrue(ring.is_on)
        self.assertTrue(signal.is_on)
        self.assertEqual(mode.current_option, "Manual Unlock")
        self.assertEqual(alert.current_option, "Emblyx + Phone  ")
        self.assertEqual(uptime.native_value, "1 hour")
        self.assertTrue(status.available)
        c.live_node = None
        self.assertIsNone(ring.is_on)
        self.assertIsNone(signal.is_on)
        self.assertIsNone(mode.current_option)
        self.assertIsNone(alert.current_option)
        self.assertFalse(status.available)
        self.assertFalse(uptime.available)
        self.assertIn("Manual Unlock", mode.options)

    def test_paused_cloud_keeps_only_last_known_connectivity(self):
        c = self.c
        connection = binary_sensor.Connectivity(c, self.entry, "connectivity")
        self.assertTrue(connection.is_on)
        c.live_node = None
        self.assertIsNone(connection.is_on)
        c.cloud_paused = True
        c.cloud_polling_status = "paused"
        self.assertTrue(connection.is_on)
        self.assertTrue(connection.extra_state_attributes["last_known"])
        self.assertEqual(connection.extra_state_attributes["polling_status"], "paused")
        c.cloud_paused = False
        c.cloud_polling_status = "disabled"
        self.assertEqual(
            connection.extra_state_attributes["polling_status"], "disabled"
        )
        c.cloud_polling_status = "scheduled"
        c.node["status"]["connectivity"]["connected"] = False
        self.assertFalse(connection.is_on)

    def test_receive_path_is_separate_from_subscription_and_sensor_freshness(self):
        c = self.c
        c.live_node = None
        c.mqtt_link_connected = c.mqtt_event_ready = True
        c.mqtt_status = "awaiting_subscription"
        link = binary_sensor.MQTTConnectivity(c, self.entry, "mqtt_connectivity")
        self.assertTrue(link.is_on)
        self.assertFalse(link.extra_state_attributes["command_ready"])
        self.assertFalse(link.extra_state_attributes["telemetry_fresh"])
        self.assertTrue(event.RingEvent(c, self.entry, "ring_event").available)
        self.assertTrue(event.DoorEvent(c, self.entry, "door_event").available)
        ring = binary_sensor.Ring(c, self.entry, "ring_status")
        self.assertFalse(ring.available)
        c.mqtt_state_fresh = True
        c.mqtt_value.return_value = "ON"
        self.assertTrue(ring.is_on)
        self.assertTrue(ring.available)

    def test_passive_ip_reports_saved_source_truthfully(self):
        c = self.c
        c.data = SimpleNamespace(local_ok=True, local_ip="192.168.10.2")
        c.local_ip_cached = True
        self.assertEqual(current_intercom_ip(c), ("192.168.10.2", "http_cached"))
        c.mqtt_state_fresh = True
        c.mqtt_value.return_value = "http://192.168.10.3"
        self.assertEqual(current_intercom_ip(c), ("192.168.10.3", "mqtt"))
        c.local_ip_cached = False
        self.assertEqual(current_intercom_ip(c), ("192.168.10.2", "http"))


class TimeTests(unittest.IsolatedAsyncioTestCase):
    async def test_minute_callbacks_update_only_local_views_and_unsubscribe(self):
        base = datetime(2027, 1, 1, tzinfo=UTC)
        now = base

        class Clock(datetime):
            @classmethod
            def now(cls, tz=None):
                return now

        c = SimpleNamespace(
            mqtt=True,
            mqtt_matched=False,
            local=None,
            initial_node=None,
            mqtt_value=Mock(return_value=base.isoformat()),
            async_refresh=AsyncMock(),
            async_request_refresh=AsyncMock(),
        )

        def fixture(key):
            entry = SimpleNamespace(unique_id="scenario", title="Intercom")
            cls = sensor.Route if key == "preferred_route" else sensor.Status
            view = cls(c, entry, key)
            view.hass = object()
            view.async_on_remove = Mock()
            view.async_write_ha_state = Mock()
            return view

        with (
            patch.object(sensor, "datetime", Clock),
            patch.object(
                sensor.EmblyxEntity, "async_added_to_hass", new_callable=AsyncMock
            ),
            patch.object(sensor, "async_track_time_interval") as track,
        ):
            uptime = fixture("uptime")
            route = fixture("preferred_route")
            other = fixture("status")
            await other.async_added_to_hass()
            track.assert_not_called()
            self.assertEqual(uptime.native_value, "0 minutes")
            await uptime.async_added_to_hass()
            await route.async_added_to_hass()
            self.assertEqual(track.call_count, 2)
            now += timedelta(minutes=1)
            for view, registration in zip(
                (uptime, route), track.call_args_list, strict=True
            ):
                hass, tick, interval = registration.args
                self.assertIs(hass, view.hass)
                self.assertEqual(interval, timedelta(minutes=1))
                tick(now)
                view.async_write_ha_state.assert_called_once_with()
                view.async_on_remove.assert_called_once_with(track.return_value)
            self.assertEqual(uptime.native_value, "1 minute")
            c.mqtt_value.return_value = None
            track.call_args_list[0].args[1](now)
            uptime.async_write_ha_state.assert_called_once_with()
            c.async_refresh.assert_not_awaited()
            c.async_request_refresh.assert_not_awaited()
