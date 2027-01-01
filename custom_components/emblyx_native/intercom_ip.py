"""Resolve the displayed intercom address without network or configuration changes."""

import re

from .embedded_settings import private_ip


def current_intercom_ip(coordinator) -> tuple[str | None, str | None]:
    """Prefer current readings and explicitly label any saved fallback IP."""
    data = coordinator.data
    http_ip = data.local_ip if data and data.local_ok else None
    if http_ip and not getattr(coordinator, "local_ip_cached", False):
        return http_ip, "http"
    if getattr(coordinator, "mqtt_state_fresh", coordinator.mqtt_ready):
        # mqtt_bridge supplies a normalized dashboard origin. Do not resolve
        # names, accept credentials or turn this display value into an endpoint.
        dashboard = coordinator.mqtt_value("dashboard")
        if isinstance(dashboard, str):
            match = re.fullmatch(r"https?://([0-9.]{7,15})/?", dashboard, re.IGNORECASE)
            if match and private_ip(match[1]):
                return match[1], "mqtt"
    if http_ip:
        return http_ip, "http_cached"
    return None, None
