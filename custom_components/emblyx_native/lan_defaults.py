"""Suggest a listener address from Home Assistant's existing network data."""

from __future__ import annotations

from ipaddress import IPv4Address, IPv4Interface

from .embedded_settings import private_ip

# Ignore common loopback, container bridge and tunnel interfaces, including
# the Supervisor bridge. A normal LAN bridge such as br0 remains eligible.
_SKIP = (
    "lo",
    "docker",
    "br-",
    "hassio",
    "veth",
    "virbr",
    "podman",
    "cni",
    "tun",
    "utun",
    "tap",
    "wg",
    "vpn",
    "wireguard",
    "tailscale",
    "zt",
    "zerotier",
    "openvpn",
    "ppp",
    "ipsec",
    "nordlynx",
)


async def async_suggest_bind(hass, device_host: str = "") -> str:
    """Offer one local IPv4, avoiding probes, DNS, and ambiguous choices."""
    try:
        # Loading adapters afresh can perform a route probe. Only use the
        # cached snapshot and leave the field blank if it isn't available.
        from homeassistant.components.network import async_get_loaded_adapters

        adapters = async_get_loaded_adapters(hass)
    except (ImportError, AttributeError, KeyError, RuntimeError, TypeError):
        return ""

    if not isinstance(adapters, (list, tuple)):
        return ""
    device = IPv4Address(device_host) if private_ip(device_host) else None
    candidates = set()
    for adapter in adapters:
        if not isinstance(adapter, dict) or adapter.get("enabled") is not True:
            continue
        name = adapter.get("name")
        if not isinstance(name, str) or not name or name.lower().startswith(_SKIP):
            continue
        addresses = adapter.get("ipv4")
        if not isinstance(addresses, (list, tuple)):
            continue
        for row in addresses:
            if not isinstance(row, dict):
                continue
            address = row.get("address")
            prefix = row.get("network_prefix")
            if (
                not private_ip(address)
                or type(prefix) is not int
                or not 1 <= prefix <= 30
            ):
                continue
            interface = IPv4Interface((address, prefix))
            if device == interface.ip:
                return ""
            network = interface.network
            if interface.ip in (network.network_address, network.broadcast_address):
                continue
            if (
                device
                and not network.network_address < device < network.broadcast_address
            ):
                continue
            candidates.add(address)

    return candidates.pop() if len(candidates) == 1 else ""
