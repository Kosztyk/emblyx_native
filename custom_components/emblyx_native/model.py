"""Strict schema-based Emblyx mapping; no guessed parameter writes."""

from __future__ import annotations

import math
import re
from dataclasses import dataclass
from typing import Any


def norm(value: Any) -> str:
    return re.sub(r"[^a-z0-9]", "", str(value).lower())


def as_dict(value):
    return value if isinstance(value, dict) else {}


def as_list(value):
    return value if isinstance(value, list) else []


@dataclass(frozen=True)
class Param:
    device: str
    name: str
    data_type: str
    ui_type: str
    properties: tuple[str, ...]
    options: tuple[str, ...]

    @property
    def writable(self):
        return "write" in self.properties

    @property
    def readable(self):
        return "read" in self.properties

    @property
    def momentary(self):
        return (
            self.writable
            and self.data_type in ("bool", "boolean")
            and (
                self.ui_type
                in (
                    "trigger",
                    "button",
                    "espuitrigger",
                    "espuibutton",
                    "espuipushbtnbig",
                )
                or not self.readable
            )
        )


def param_list(node: dict) -> list[Param]:
    out = []
    for device in as_list(as_dict(node.get("config")).get("devices")):
        if not isinstance(device, dict) or not isinstance(device.get("name"), str):
            continue
        for p in as_list(device.get("params")):
            if not isinstance(p, dict) or not isinstance(p.get("name"), str):
                continue
            options = p.get(
                "valid_strs", as_dict(p.get("bounds")).get("valid_strs", [])
            )
            out.append(
                Param(
                    device["name"],
                    p["name"],
                    norm(p.get("data_type", "")),
                    norm(p.get("ui_type", "")),
                    tuple(str(s).lower() for s in as_list(p.get("properties"))),
                    tuple(s for s in as_list(options) if isinstance(s, str)),
                )
            )
    return out


ALIASES = {
    "ring": {
        "ringsensor",
        "ringsensorusedforautomations",
        "ringstatus",
        "ringstatususedforautomations",
        "ringstatusforautomations",
        "ringstatususedforautomation",
        "ringstatusforautomation",
        "intercomringstatus",
        "ring",
        "ringstate",
        "ringstateusedforautomations",
        "ringstateforautomations",
        "ringstatusautomation",
        "ringstatusautomations",
        "ringstatusreadonly",
        "ringstatususedinautomations",
        "ringstatusforhaautomations",
    },
    "door": {"doorsensor", "doorsensorusedforautomations"},
    "uptime": {"systemuptime"},
    "chatbot": {"chatbotplatform"},
    "reset_options": {"resetoptions"},
    "battery": {"battery", "batterylevel", "batteryvoltageandlevel", "batteryvoltage"},
    "status": {"systemstatus"},
    "intercom": {"intercomconfiguration"},
    "unlock_status": {
        "doorunlockcommand",
        "doorunlockconfiguration",
        "doorunlockcommandstatus",
        "doorunlockcommandconfiguration",
        "unlockdoorcommand",
        "doorunlockcommanddetection",
        "unlockcommand",
        "unlockcommandstatus",
    },
    "unlock": {"unlockdoor", "doorunlock", "unlockthedoor"},
    "light": {"staircaselight"},
    "operation": {"operationmode"},
    "alert": {"alertlevel"},
    "operation_status": {"operationmodestatus"},
    "firmware": {"firmwareversion", "firmware"},
    "restore_backup": {"restorebackup"},
    "dashboard": {
        "dashboardlink",
        "webdashboard",
        "webdashboardlink",
        "dashboardurl",
        "dashboard",
        "localdashboardlink",
        "dashboardlinklocal",
        "dashboardaddress",
        "webdashboardurl",
    },
}


def matches_role(name, role):
    if role == "dashboard" and isinstance(name, str):
        # Some firmware decorates the label and appends the local URL,
        # sometimes omitting the colon in http://. Only match the title.
        name = re.split(r"[(\[]\s*https?[:/]", name, maxsplit=1, flags=re.IGNORECASE)[0]
    return norm(name) in ALIASES[role]


def resolve(node: dict, role: str, *, write=False, trigger=False) -> Param | None:
    return resolve_params(param_list(node), role, write=write, trigger=trigger)


def resolve_params(
    params: list[Param], role: str, *, write=False, trigger=False
) -> Param | None:
    """Apply the same ambiguity and permission checks to a parsed schema."""
    matches = []
    for p in params:
        if not matches_role(p.name, role):
            continue
        if role in ("ring", "door") and (
            p.data_type not in ("bool", "boolean", "int", "integer", "string")
            or p.writable
        ):
            continue
        if write and not p.writable:
            continue
        if not write and not p.readable:
            continue
        if trigger and not p.momentary:
            continue
        matches.append(p)
    return matches[0] if len(matches) == 1 else None


def value(node: dict, p: Param | None):
    if p is None:
        return None
    return as_dict(as_dict(node.get("params")).get(p.device)).get(p.name)


def is_emblyx(node: dict) -> bool:
    config = as_dict(node.get("config"))
    info = as_dict(config.get("info"))
    names = [info.get(k, "") for k in ("name", "type", "model", "manufacturer")]
    names += [
        p.get("name", "") for p in as_list(config.get("devices")) if isinstance(p, dict)
    ]
    names += [
        p.get("type", "") for p in as_list(config.get("devices")) if isinstance(p, dict)
    ]
    return any("emblyx" in norm(n) for n in names) or all(
        resolve(node, r) is not None for r in ("ring", "dashboard", "status")
    )


def node_id(node: dict) -> str:
    val = node.get("id", node.get("node_id"))
    return val if isinstance(val, str) and val else ""


def node_name(node: dict) -> str:
    val = as_dict(as_dict(node.get("config")).get("info")).get("name")
    return (
        "Emblyx"
        if not isinstance(val, str) or not val.strip() or norm(val) == "emblyxnodeid"
        else val
    )


def connectivity(node: dict) -> bool | None:
    val = as_dict(as_dict(node.get("status")).get("connectivity")).get("connected")
    return val if isinstance(val, bool) else None


def boolean_status(node: dict, role: str) -> bool | None:
    val = value(node, resolve(node, role))
    if isinstance(val, bool):
        return val
    if type(val) is int and val in (0, 1):
        return bool(val)
    if isinstance(val, str):
        return {
            "on": True,
            "off": False,
            "true": True,
            "false": False,
            "1": True,
            "0": False,
        }.get(val.strip().lower())
    return None


def ring(node: dict) -> bool | None:
    return boolean_status(node, "ring")


_DECIMAL = r"[0-9]+(?:[.,][0-9]+)?"
_BATTERY_READING = re.compile(
    rf"(?<![\w.,+−–—-])((?:[+−–—-]\s*)?{_DECIMAL})\s*([V%])(?![\w%]|[.,][0-9])",
    re.IGNORECASE,
)
_BATTERY_SEPARATOR = re.compile(rf"(?<=[Vv%])(?:\s+[–—-]\s+|,(?={_DECIMAL}\s*[Vv%]))")


def mqtt_number(val, low, high):
    """Validate bounded scalar MQTT numbers independently of formatted LAN text."""
    return _number(val, low, high)


def _number(val, low, high):
    if isinstance(val, str):
        val = val.strip()
        if not re.fullmatch(rf"\+?{_DECIMAL}", val):
            return None
        val = val.replace(",", ".")
    elif type(val) not in (int, float):
        return None
    try:
        n = float(val)
    except (ValueError, TypeError, OverflowError):
        return None
    return n if math.isfinite(n) and low <= n <= high else None


def battery(raw: Any, *, role_name: str = "") -> tuple[float | None, float | None]:
    """Parse labeled voltage and percent. Reject ambiguous unlabeled strings."""
    level = voltage = None
    if isinstance(raw, dict):
        for k, v in raw.items():
            if norm(k) in (
                "level",
                "batterylevel",
                "percentage",
                "percent",
                "batterypercent",
                "batterypercentage",
                "batterypercentagelevel",
            ):
                level = _number(v, 0, 100)
            elif norm(k) in (
                "voltage",
                "batteryvoltage",
                "voltagev",
                "batteryvoltagev",
            ):
                voltage = _number(v, 0, 6)
            elif norm(k) in ("battery", "batteryvoltageandlevel"):
                l, u = battery(v)
                level = l if l is not None else level
                voltage = u if u is not None else voltage
    elif isinstance(raw, str):
        # A spaced dash between units is a separator, e.g. "3.68V - 60%".
        # Keep other signs attached so a negative reading cannot be parsed
        # from just the unsigned fractional digits after a decimal comma.
        text = _BATTERY_SEPARATOR.sub(" ", raw)
        for match in _BATTERY_READING.finditer(text):
            if match[2] == "%" and level is None:
                level = _number(match[1], 0, 100)
            elif match[2].lower() == "v" and voltage is None:
                voltage = _number(match[1], 0, 6)
    if level is None and norm(role_name) == "batterylevel":
        level = _number(raw, 0, 100)
    if voltage is None and norm(role_name) == "batteryvoltage":
        voltage = _number(raw, 0, 6)
    return level, voltage


def cloud_battery(node: dict) -> tuple[float | None, float | None]:
    level = voltage = None
    for p in param_list(node):
        if p.readable and norm(p.name) in ALIASES["battery"]:
            l, u = battery(value(node, p), role_name=p.name)
            level = l if l is not None else level
            voltage = u if u is not None else voltage
    return level, voltage


# Only documented setting values, in the exact spelling returned by metadata.
SAFE_OPTIONS = {
    "operation": {
        "manual",
        "manualunlock",
        "auto",
        "autounlock",
        "disabled",
        "poweroff",
        "powerofffor20h",
    },
    "alert": {"disabled", "emblyxonly", "phoneonly", "emblyxphone", "emblyxandphone"},
}


def select_param(node: dict, role: str) -> Param | None:
    p = resolve(node, role, write=True)
    if not p or not p.readable or p.data_type != "string" or not p.options:
        return None
    if not all(norm(v) in SAFE_OPTIONS[role] for v in p.options):
        return None
    return p


LOCAL_OPTIONS = {
    "operation": {
        "Manual Unlock": "manual",
        "Auto Unlock": "auto",
        "Disabled": "disabled",
    },
    "alert": {
        "Disabled": "disabled",
        "Emblyx Only": "emblyxonly",
        "Phone Only": "phoneonly",
        "Emblyx + Phone": "emblyxphone",
    },
}


def local_setting_value(role, option):
    return next(
        (v for k, v in LOCAL_OPTIONS[role].items() if norm(k) == norm(option)), None
    )


def ip_address(raw):
    import ipaddress

    if isinstance(raw, dict):
        raw = next((v for k, v in raw.items() if norm(k) in ("ip", "ipaddress")), None)
    if not isinstance(raw, str):
        return None
    try:
        return str(ipaddress.ip_address(raw.strip()))
    except ValueError:
        return None


def command_param(node, role):
    p = resolve(node, role, write=True)
    if not p or p.data_type not in ("bool", "boolean"):
        return None
    if p.momentary:
        return p
    if (
        role in ("unlock", "light")
        and p.ui_type in ("espuitoggle", "toggle")
        and value(node, p) is False
    ):
        return p
    return None
