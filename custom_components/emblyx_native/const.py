"""Constants for Emblyx Native."""

DOMAIN = "emblyx_native"
VERSION = "0.2.1"
MAX_ACTION_AGE = 10.0
LOCAL_ENDPOINT_NOT_FOUND = "Local API endpoint not found (HTTP 404)"
ATTR_EMBLYX_ACTION = "emblyx_native_action"
CLOUD_URL = "https://api.rainmaker.espressif.com/v1"
PLATFORMS = ["sensor", "binary_sensor", "event", "button", "select", "text"]
CONF_MODE = "mode"
CONF_NODE = "node_id"
CONF_REFRESH = "refresh_token"
CONF_LOCAL_HOST = "local_host"
CONF_LOCAL_USER = "local_username"
CONF_LOCAL_PASSWORD = "local_password"
CONF_LOCAL_HTTPS = "local_https"
CONF_ALLOW_INSECURE = "allow_insecure_local"
CONF_CLEAR_LOCAL_PASSWORD = "clear_local_password"
CONF_INTERVAL = "poll_interval"
MODE_CLOUD = "cloud"
MODE_LOCAL = "local"
LOCAL_GRACE_SECONDS = 300
LOCAL_RETRY_DELAY = 2.0
LOCAL_STATES = (
    "on_demand",
    "checking",
    "connected",
    "sleeping",
    "retrying",
    "disconnected",
    "authentication_failed",
    "error",
)

CONF_MQTT_ENABLED = "mqtt_enabled"
CONF_MQTT_SERIAL = "mqtt_serial"
CONF_CLOUD_ENABLED = "cloud_enabled"
CONF_PAUSE_CLOUD = "pause_cloud_on_mqtt"

# Direct device keys. Keep the existing Native role names and unique IDs.
MQTT_KEYS = {
    "unlock": "open",
    "operation": "mode",
    "status": "system_status",
    "intercom": "config",
    "unlock_status": "open_config",
    "restore_backup": "backup",
    "reset_options": "reset",
    "ring_status": "ring_sensor",
    "door_signal": "door_sensor",
    "battery_charging": "charging",
}
MQTT_SETTINGS = ("active", "chatbot", "config", "open_config", "backup", "reset")

MQTT_STATES = (
    "listening",
    "port_in_use",
    "bind_failed",
    "awaiting_subscription",
    "device_ip_rejected",
    "connecting",
    "authentication_failed",
    "tls_error",
    "disabled",
    "broker_unavailable",
    "disconnected",
    "invalid_serial",
    "subscription_error",
    "awaiting_status",
    "offline",
    "awaiting_state",
    "invalid_state",
    "awaiting_live",
    "stale",
    "connected",
)

CONF_PROFILE = "poll_profile"
PROFILES = ("eco", "balanced", "performance")
DEFAULT_PROFILE = "eco"
CONF_MQTT_HOST = "mqtt_host"
CONF_MQTT_PORT = "mqtt_port"
CONF_MQTT_USER = "mqtt_username"
CONF_MQTT_PASSWORD = "mqtt_password"
CONF_MQTT_TLS = "mqtt_tls"
MODE_MQTT = "mqtt"
# Seconds between cloud reads with and without live MQTT, then LAN reads.
PROFILE_INTERVALS = {
    "eco": (300, 15, None),
    "balanced": (60, 15, 1800),
    "performance": (15, 15, 120),
}

CONF_EMBEDDED_ENABLED = "embedded_enabled"
CONF_EMBEDDED_BIND = "embedded_bind"
CONF_EMBEDDED_PORT = "embedded_port"
CONF_EMBEDDED_USER = "embedded_username"
CONF_EMBEDDED_PASSWORD = "embedded_password"
CONF_EMBEDDED_DEVICE_IP = "embedded_device_ip"
DEFAULT_EMBEDDED_PORT = 1884
