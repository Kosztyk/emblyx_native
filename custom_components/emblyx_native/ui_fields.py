"""Readable HA form fields. Only the original internal keys reach entry storage.

Home Assistant displays the serialized form field name if the open browser tab
still has translations from an older release. Keep that fallback usable too.
"""

from __future__ import annotations

FIELDS = {
    "mqtt_mode": "MQTT connection",
    "poll_profile": "Battery and updates",
    "pause_cloud_on_mqtt": "Pause cloud checks while MQTT is connected",
    "cloud_enabled": "Use RainMaker cloud as a backup",
    "edit_mqtt": "Change settings for the current MQTT connection",
    "edit_local": "Change the local web connection",
    "mqtt_serial": "Intercom serial number (MQTT)",
    "embedded_bind": "Home Assistant IP address",
    "embedded_port": "MQTT port",
    "embedded_username": "MQTT username",
    "embedded_password": "MQTT password (12–64 chars)",
    "embedded_device_ip": "Allowed intercom IP (optional)",
    "confirm_embedded": "Start the built-in broker on this private network",
    "mqtt_host": "External MQTT broker address",
    "mqtt_port": "External MQTT broker port",
    "mqtt_tls": "Use an encrypted connection to the external broker",
    "mqtt_username": "External broker username",
    "mqtt_password": "External broker password",
    "clear_mqtt_broker": "Forget this broker and use automatic detection",
    "discover_mqtt": "Find the intercom on this external broker",
    "local_host": "Intercom IP or hostname",
    "local_username": "Dashboard username",
    "local_password": "Dashboard password",
    "local_https": "Use HTTPS for the intercom web dashboard",
    "clear_local_password": "Remove saved dashboard login",
    "allow_insecure_local": "Allow unencrypted or unauthenticated local access",
    "node_id": "Intercom serial number",
    "username": "RainMaker email address",
    "password": "RainMaker password",
}

_REVERSE = {label: key for key, label in FIELDS.items()}


def form_values(data):
    """Translate only top-level form keys. Never alter submitted values."""
    if data is None:
        return None
    return {_REVERSE.get(key, key): value for key, value in data.items()}
