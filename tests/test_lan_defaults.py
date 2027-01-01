"""Exercise the built-in broker address suggestion with synthetic adapters."""

import importlib
import sys
import unittest
from pathlib import Path
from types import ModuleType, SimpleNamespace
from unittest.mock import Mock, patch


def _load():
    package = ModuleType("_emblyx_lan_defaults")
    package.__path__ = [
        str(Path(__file__).resolve().parents[1] / "custom_components" / "emblyx_native")
    ]
    with patch.dict(sys.modules, {package.__name__: package}):
        return importlib.import_module(f"{package.__name__}.lan_defaults")


defaults = _load()


def adapter(address, prefix=24, *, name="eth0", enabled=True):
    return {
        "name": name,
        "enabled": enabled,
        "ipv4": [{"address": address, "network_prefix": prefix}],
    }


class LanDefaults(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.hass = object()
        self.snapshot = Mock(return_value=[])
        self.enterContext(
            patch.dict(
                sys.modules,
                {
                    "homeassistant.components.network": SimpleNamespace(
                        async_get_loaded_adapters=self.snapshot
                    )
                },
            )
        )

    async def test_unavailable_network_leaves_field_empty(self):
        self.assertEqual(await defaults.async_suggest_bind(self.hass), "")
        self.snapshot.side_effect = KeyError("network")
        self.assertEqual(await defaults.async_suggest_bind(self.hass), "")

    async def test_unique_local_ip_without_dns(self):
        self.snapshot.return_value = [
            adapter("192.168.10.3"),
            adapter("192.168.10.3"),
            adapter("192.168.10.4", enabled=False),
        ]
        for host in ("", "emblyx-intercom.local", "192.168.10.40"):
            self.assertEqual(
                await defaults.async_suggest_bind(self.hass, host), "192.168.10.3"
            )
        self.snapshot.assert_called_with(self.hass)

    async def test_intercom_subnet_uses_actual_prefix(self):
        self.snapshot.return_value = [
            adapter("10.13.4.20", 23),
            adapter("10.13.6.1", 23, name="wlan0"),
        ]
        self.assertEqual(await defaults.async_suggest_bind(self.hass), "")
        self.assertEqual(
            await defaults.async_suggest_bind(self.hass, "10.13.5.10"), "10.13.4.20"
        )
        self.assertEqual(await defaults.async_suggest_bind(self.hass, "10.13.9.10"), "")
        self.assertEqual(await defaults.async_suggest_bind(self.hass, "10.13.4.20"), "")

    async def test_multiple_candidates_on_same_subnet_are_ambiguous(self):
        self.snapshot.return_value = [
            {**adapter("172.18.11.3"), "default": True},
            adapter("172.18.11.4", name="wlan0"),
        ]
        self.assertEqual(
            await defaults.async_suggest_bind(self.hass, "172.18.11.30"), ""
        )
        self.assertEqual(await defaults.async_suggest_bind(self.hass), "")

    async def test_tunnel_and_container_addresses_are_filtered(self):
        for name in (
            "docker0",
            "br-container",
            "veth78",
            "hassio",
            "lo",
            "wg0",
            "tun0",
            "Tailscale0",
            "vpn0",
        ):
            with self.subTest(name=name):
                self.snapshot.return_value = [adapter("10.14.4.2", name=name)]
                self.assertEqual(await defaults.async_suggest_bind(self.hass), "")

    async def test_invalid_or_non_private_addresses_are_filtered(self):
        self.snapshot.return_value = [
            adapter("127.0.0.1"),
            adapter("198.51.100.5"),
            adapter("169.254.2.1"),
            adapter("192.168.10.255"),
            adapter("192.168.10.0"),
            adapter("::1"),
            adapter("10.0.0.2", 32),
            adapter("10.0.0.3", None),
            {},
            {"ipv4": None},
        ]
        self.assertEqual(await defaults.async_suggest_bind(self.hass), "")


if __name__ == "__main__":
    unittest.main()
