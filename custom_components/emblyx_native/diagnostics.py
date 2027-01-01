"""Diagnostics without credentials, addresses, identifiers or raw parameter values."""

from . import const, model, traffic

# Firmware labels can contain user text or complete dashboard URLs.
# Only these locally defined labels may appear in an export.
_LABELS = {
    "ring": "Ring Sensor",
    "door": "Door Sensor",
    "uptime": "System Uptime",
    "chatbot": "ChatBot Platform",
    "reset_options": "Reset Options",
    "battery": "Battery",
    "status": "System Status",
    "intercom": "Intercom Configuration",
    "unlock_status": "Door Unlock Command Status",
    "unlock": "Unlock Door",
    "light": "Staircase Light",
    "operation": "Operation Mode",
    "alert": "Alert Level",
    "operation_status": "Operation Mode Status",
    "firmware": "Firmware Version",
    "restore_backup": "Restore Backup",
    "dashboard": "Dashboard Link",
}
_DATA_TYPES = {
    "bool",
    "boolean",
    "string",
    "int",
    "integer",
    "float",
    "double",
    "object",
    "array",
}
_UI_TYPES = {
    "espuitrigger",
    "espuibutton",
    "espuipushbtnbig",
    "espuitoggle",
    "espuidropdown",
    "trigger",
    "button",
    "toggle",
    "dropdown",
}
_PROBE_ERRORS = {
    "Unrecognized battery response": "invalid_battery",
    "Unrecognized IP address response": "invalid_ip",
    "Authentication rejected": "authentication_failed",
    "HTTP 401": "authentication_failed",
    "HTTP 403": "authentication_failed",
    "Request rate limit reached": "rate_limited",
    "Connection could not be established": "unreachable",
    "Communication failed": "communication_failed",
    "Communication timed out": "timeout",
    "Secure connection verification failed": "tls_verification_failed",
    "Local credentials require verified HTTPS or explicit insecure LAN consent": "insecure_transport",
}


def safe_label(label):
    """Use a fixed display name even when a recognized label contains a URL."""
    return next(
        (name for role, name in _LABELS.items() if model.matches_role(label, role)),
        "[redacted]",
    )


def _schema(node):
    """Parse once and apply the same duplicate and permission rules as entities."""
    grouped = {role: [] for role in model.ALIASES}
    schema = []
    for param in model.param_list(node):
        roles = [role for role in grouped if model.matches_role(param.name, role)]
        for role in roles:
            grouped[role].append(param)
        schema.append(
            {
                "schema_label": safe_label(param.name),
                "matched_roles": roles,
                "data_type": param.data_type
                if param.data_type in _DATA_TYPES
                else "[unknown]",
                "readable": param.readable,
                "writable": param.writable,
                "momentary": param.momentary,
                "ui_type": param.ui_type if param.ui_type in _UI_TYPES else "[unknown]",
                "option_count": len(param.options),
            }
        )

    capabilities = {
        role: {
            "read": model.resolve_params(params, role) is not None,
            "write": model.resolve_params(params, role, write=True) is not None,
            "momentary": model.resolve_params(params, role, write=True, trigger=True)
            is not None,
        }
        for role, params in grouped.items()
    }
    return capabilities, schema


async def async_get_config_entry_diagnostics(hass, entry):
    c = entry.runtime_data
    node = getattr(c, "node", None)
    capabilities, schema = _schema(getattr(c, "initial_node", None) or node or {})
    mode = entry.data.get(const.CONF_MODE)
    local = bool(getattr(c, "local", None))
    data = getattr(c, "data", None)
    probe = None
    if local and data is not None:
        error = getattr(data, "local_error", None)
        probe = {
            "reachable": getattr(data, "local_ok", None),
            "connected": getattr(data, "local_connected", None),
            "status": getattr(data, "local_state", None),
            "last_success": getattr(data, "local_last_success", None),
            "consecutive_failures": getattr(data, "local_failures", 0),
            "power_saving": getattr(data, "local_power_saving", False),
            "grace_active": getattr(data, "grace_active", False),
            "stale": getattr(data, "local_stale", False),
            "battery_level_parsed": bool(
                data.local_ok and getattr(data, "local_level", None) is not None
            ),
            "battery_voltage_parsed": bool(
                data.local_ok and getattr(data, "local_voltage", None) is not None
            ),
            "ip_parsed": getattr(data, "local_ip", None) is not None,
            "ip_cached": bool(
                getattr(c, "local_ip_cached", False) and getattr(data, "local_ip", None)
            ),
            "retry_failures": getattr(c, "_http_failures", 0),
            "error": (
                "endpoint_not_found"
                if error and error.startswith(const.LOCAL_ENDPOINT_NOT_FOUND + ":")
                else _PROBE_ERRORS.get(error, "probe_failed")
                if error
                else None
            ),
        }

    return {
        "version": const.VERSION,
        "communication": traffic.snapshot(c),
        "polling": getattr(c, "polling", {}),
        "connection": {
            k: v
            for k, v in getattr(c, "connection_diagnostics", {}).items()
            if v is not None
        },
        "cloud_enabled": bool(getattr(c, "cloud", None)),
        "mqtt": {
            **getattr(getattr(c, "mqtt", None), "diagnostics", {}),
            "matched": bool(getattr(c, "mqtt_matched", False)),
            "ready": bool(getattr(c, "mqtt_ready", False)),
            "status": getattr(c, "mqtt_status", "disabled"),
        },
        "preferred_unlock_route": getattr(c, "preferred_route", None),
        "last_commands": {
            role: {"transport": row["transport"], "result": row["result"]}
            for role, row in getattr(c, "last_commands", {}).items()
            if role
            in (
                "unlock",
                "light",
                "restart",
                "operation",
                "alert",
                *const.MQTT_SETTINGS,
            )
            and row.get("transport") in ("cloud", "lan", "mqtt")
            and row.get("result")
            in (
                "accepted",
                "published",
                "unconfirmed",
                "expired",
                "error",
                "reported_match",
                "readback_unconfirmed",
            )
        },
        "mode": mode
        if mode in (const.MODE_LOCAL, const.MODE_CLOUD, const.MODE_MQTT)
        else None,
        "local_configured": local,
        "local_writes_allowed": bool(getattr(c, "local_writes_allowed", False)),
        "last_update_success": bool(getattr(c, "last_update_success", False)),
        "cloud_snapshot_present": node is not None,
        "cloud_auth_failed": bool(getattr(c, "cloud_auth_failed", False)),
        "cloud_connectivity": model.connectivity(node) if node else None,
        "cloud_connectivity_last_known": bool(
            getattr(c, "cloud_paused", False)
            or (node and getattr(c, "cloud_polling_status", None) == "disabled")
        ),
        "cloud_retry_failures": getattr(c, "_cloud_failures", 0),
        "cloud_last_success": getattr(c, "cloud_last_success_at", None),
        "local_probe": probe,
        "capabilities": capabilities,
        "parameter_schema": schema,
    }
