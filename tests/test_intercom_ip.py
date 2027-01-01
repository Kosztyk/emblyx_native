"""Verify passive intercom IP selection using only synthetic device data."""

import importlib
import sys
import unittest
from pathlib import Path
from types import ModuleType, SimpleNamespace
from unittest.mock import Mock, patch


def _load():
    package = ModuleType("_emblyx_intercom_ip")
    package.__path__ = [
        str(Path(__file__).resolve().parents[1] / "custom_components" / "emblyx_native")
    ]
    with patch.dict(sys.modules, {package.__name__: package}):
        return importlib.import_module(f"{package.__name__}.intercom_ip")


current_intercom_ip = _load().current_intercom_ip


class IntercomIPTest(unittest.TestCase):
    def setUp(self):
        self.c = SimpleNamespace(
            data=SimpleNamespace(local_ok=None, local_ip=None),
            mqtt_ready=True,
            mqtt_value=Mock(return_value="http://192.168.10.25"),
        )

    def test_live_mqtt_without_http_or_dns(self):
        self.c.data = None
        with patch("socket.getaddrinfo", side_effect=AssertionError):
            for url, ip in (
                ("http://192.168.10.25", "192.168.10.25"),
                ("https://10.1.1.1/", "10.1.1.1"),
                ("http://172.31.9.153", "172.31.9.153"),
            ):
                self.c.mqtt_value.return_value = url
                self.assertEqual(current_intercom_ip(self.c), (ip, "mqtt"))
                self.c.mqtt_value.assert_called_with("dashboard")

    def test_fresh_http_takes_priority_but_stale_does_not(self):
        self.c.data.local_ok = True
        self.c.data.local_ip = "192.168.10.37"
        self.assertEqual(current_intercom_ip(self.c), ("192.168.10.37", "http"))
        self.c.mqtt_value.assert_not_called()
        self.c.data.local_ok = False
        self.assertEqual(current_intercom_ip(self.c), ("192.168.10.25", "mqtt"))
        self.c.data.local_ok = True
        self.c.data.local_ip = None
        self.assertEqual(current_intercom_ip(self.c), ("192.168.10.25", "mqtt"))

    def test_disconnect_and_missing_dashboard_do_not_reuse_the_address(self):
        self.assertEqual(current_intercom_ip(self.c), ("192.168.10.25", "mqtt"))
        self.c.mqtt_value.reset_mock()
        self.c.mqtt_ready = False
        self.assertEqual(current_intercom_ip(self.c), (None, None))
        self.c.mqtt_value.assert_not_called()
        self.c.mqtt_ready = True
        self.c.mqtt_value.return_value = None
        self.assertEqual(current_intercom_ip(self.c), (None, None))

    def test_invalid_or_non_lan_dashboard_does_not_supply_an_ip(self):
        with patch("socket.getaddrinfo", side_effect=AssertionError):
            for value in (
                None,
                17,
                {},
                "http://intercom.local",
                "http://0.0.0.0",
                "http://127.0.0.1",
                "http://169.254.1.10",
                "http://203.0.113.1",
                "https://[fd00::1]",
                "http://192.168.10.25.example.org",
                "https://test:password@192.168.10.25",
                "http://192.168.10.25@other.example.org",
                "http://192.168.10.25:bad",
                "http://192.168.10.25\\other",
                "http://192.168.10.25\n",
                "http://192.168.010.25",
                "http://192.168.10.256",
                "mqtt://192.168.10.25",
                "192.168.10.25",
            ):
                with self.subTest(value=value):
                    self.c.mqtt_value.return_value = value
                    self.assertEqual(current_intercom_ip(self.c), (None, None))


if __name__ == "__main__":
    unittest.main()
