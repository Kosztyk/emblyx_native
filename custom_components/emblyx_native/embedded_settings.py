"""Private LAN listener settings and a dedicated, one-way device password."""

from __future__ import annotations

import hashlib
import hmac
import ipaddress
import re
import secrets

from .const import CONF_EMBEDDED_BIND as BIND
from .const import CONF_EMBEDDED_DEVICE_IP as PEER
from .const import CONF_EMBEDDED_ENABLED as ENABLED
from .const import CONF_EMBEDDED_PASSWORD as PASSWORD
from .const import CONF_EMBEDDED_PORT as PORT
from .const import CONF_EMBEDDED_USER as USER
from .const import DEFAULT_EMBEDDED_PORT

_NETWORKS = tuple(
    ipaddress.IPv4Network(prefix)
    for prefix in ("10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16")
)
_SCHEME = "pbkdf2_sha256"
_ITERATIONS = 600_000
_VERIFIER = re.compile(r"pbkdf2_sha256\$600000\$([a-f0-9]{32})\$([a-f0-9]{64})")


def private_ip(value, *, loopback=False):
    """Only numeric private LAN unicast addresses, never listen on all interfaces."""
    if not isinstance(value, str):
        return False
    if loopback and value == "127.0.0.1":
        return True
    try:
        addr = ipaddress.IPv4Address(value)
    except ValueError:
        return False
    return any(
        net.network_address < addr < net.broadcast_address and addr in net
        for net in _NETWORKS
    )


def _digest(password: bytes, salt: bytes) -> bytes:
    return hashlib.pbkdf2_hmac("sha256", password, salt, _ITERATIONS)


def encode_password(value: str) -> str:
    """Run only on an executor thread. No plaintext in the config entry."""
    if not isinstance(value, str) or not re.fullmatch(r"[!-~]{12,64}", value):
        raise ValueError("embedded_password")
    salt = secrets.token_bytes(16)
    return f"{_SCHEME}${_ITERATIONS}${salt.hex()}${_digest(value.encode('ascii'), salt).hex()}"


def verify_password(verifier: str, supplied: bytes) -> bool:
    """Use a fixed work factor even when stored settings are corrupt."""
    match = _VERIFIER.fullmatch(verifier) if isinstance(verifier, str) else None
    if not match or not isinstance(supplied, bytes) or not 12 <= len(supplied) <= 64:
        return False
    actual = _digest(supplied, bytes.fromhex(match[1]))
    return hmac.compare_digest(actual, bytes.fromhex(match[2]))


def _fields(data, *, loopback=False):
    bind = data.get(BIND, "")
    user = data.get(USER, "emblyx")
    port = data.get(PORT, DEFAULT_EMBEDDED_PORT)
    peer = data.get(PEER, "")
    if not private_ip(bind, loopback=loopback):
        raise ValueError("embedded_address")
    if type(port) is not int or not 1024 <= port <= 65535:
        raise ValueError("embedded_port")
    if not isinstance(user, str) or not re.fullmatch(r"[a-zA-Z0-9._-]{1,32}", user):
        raise ValueError("embedded_username")
    if peer != "" and not private_ip(peer, loopback=loopback):
        raise ValueError("embedded_device_ip")
    if peer and peer == bind and not (loopback and peer == "127.0.0.1"):
        raise ValueError("embedded_device_ip")
    return {ENABLED: True, BIND: bind, PORT: port, USER: user, PEER: peer}


def validate_embedded(data, previous):
    """Validate form input. Never reuse a secret for a changed broker identity."""
    options = _fields(data)
    password = data.get(PASSWORD, "")
    previous = previous or {}
    saved = previous.get(PASSWORD)
    if password:
        options[PASSWORD] = encode_password(password)
    elif (
        isinstance(saved, str)
        and _VERIFIER.fullmatch(saved)
        and all(previous.get(k) == options[k] for k in (BIND, PORT, USER))
    ):
        options[PASSWORD] = saved
    else:
        raise ValueError("embedded_password")
    return options


def checked_listener(settings):
    """Revalidate loaded options before binding. Loopback is for isolated tests."""
    options = _fields(settings, loopback=True)
    secret = settings.get(PASSWORD)
    if (
        settings.get(ENABLED) is not True
        or not isinstance(secret, str)
        or not _VERIFIER.fullmatch(secret)
    ):
        raise ValueError("embedded_password")
    options[PASSWORD] = secret
    return options
