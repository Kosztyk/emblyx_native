"""Read-only link diagnostics for the existing route entity and diagnostics export."""

from datetime import UTC, datetime


def _cloud_status(c):
    if not c.cloud:
        return "not_configured"
    status = c.cloud_polling_status
    if status != "scheduled":
        return status
    if c.live_node:
        return "standby" if c.mqtt_ready else "active"
    if c._cloud_problem == "cloud_offline":
        return "offline"
    if c._cloud_problem:
        return "retrying"
    return "checking" if c._cloud_reading else "waiting"


def _http_status(c):
    if not c.local:
        return "not_configured"
    if not c._auto_http_allowed:
        return "disabled"
    if c.data.local_state == "authentication_failed":
        return "authentication_failed"
    if c.polling["http_fallback_active"]:
        if c.data.local_ok is True:
            return "active"
        return "retrying" if c.data.local_ok is False else "checking"
    if not c.http_interval:
        return "on_demand"
    return "scheduled" if c.data.local_ok is not False else "retrying"


def _active(c):
    """Report confirmed communication, independently of command permission."""
    if c.mqtt_state_fresh:
        return "mqtt"
    if c.live_node:
        return "cloud"
    if c.data.local_ok is True:
        return "lan"
    return "none"


def _health(c, active):
    if active == "none":
        return (
            "checking"
            if c.handoff_pending
            or c.battery_handoff_pending
            or c._cloud_reading
            or not c._probe_finished.is_set()
            else "unavailable"
        )
    if active == "mqtt":
        return "healthy" if c.mqtt_ready else "limited"
    if c.mqtt or (active == "lan" and c.cloud):
        return "fallback"
    return "healthy"


def describe(c):
    """Use only local memory. Never treat a link heartbeat as a full snapshot."""
    active = _active(c)
    last = max(
        (
            s
            for s in (
                getattr(c.mqtt, "last_complete_update", None),
                c.last_complete_cloud,
            )
            if isinstance(s, str)
        ),
        default=None,
    )
    age = None
    if last:
        age = max(
            0,
            int(
                (datetime.now(UTC) - datetime.fromisoformat(last)).total_seconds() // 60
            ),
        )
    cmd = c.last_commands.get(c.last_command_role, {})
    light = getattr(c.mqtt, "staircase_light_status", "unknown")
    if (
        light == "unknown"
        and c.mqtt_matched
        and c.mqtt.state.get("display", {}).get("light") == "offline"
    ):
        light = "offline"
    if light == "unknown" and c.cloud_param("light"):
        light = "cloud"
    return {
        "active_communication": active,
        "connection_health": _health(c, active),
        "last_complete_update": last,
        "last_update_minutes_ago": age,
        "cloud_backup": _cloud_status(c),
        "http_backup": _http_status(c),
        "last_fallback_reason": c.last_fallback_reason,
        "last_command": c.last_command_role,
        "last_command_route": cmd.get("transport"),
        "last_command_result": cmd.get("result", "none"),
        "last_command_at": c.last_command_at,
        "staircase_light_availability": light,
    }
