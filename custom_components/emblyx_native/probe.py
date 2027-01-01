"""Pure formatting for explicit LAN diagnostics."""

from .const import LOCAL_ENDPOINT_NOT_FOUND


def format_probe_result(ok, level, voltage, ip, error):
    hint = "Wake the device and check its LAN address and dashboard credentials."
    if error and error.startswith(LOCAL_ENDPOINT_NOT_FOUND + ":"):
        hint = (
            "The configured server replied HTTP 404. Check that the LAN address "
            "belongs to Emblyx and that its firmware provides the documented "
            "local Web API routes. Current and legacy route names were checked "
            "where available."
        )
    success = bool(
        ok
        and ip is not None
        and level is not None
        and voltage is not None
        and not error
    )
    title = "Emblyx — Local API " + (
        "OK" if success else "incomplete" if ok else "unavailable"
    )
    message = "\n\n".join(
        [
            "LAN battery endpoint: " + ("responding" if ok else "not validated"),
            "Battery level: " + (f"{level:g}%" if level is not None else "unavailable"),
            "Battery voltage: "
            + (f"{voltage:g} V" if voltage is not None else "unavailable"),
            "IP address: " + (ip or "unavailable"),
            "Result: " + ("All local checks passed." if success else hint),
        ]
    )
    if error:
        message += f"\n\nError: {error}"
    return success, title, message
