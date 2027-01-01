"""Async RainMaker Classic and documented Emblyx HTTP clients."""

from __future__ import annotations

import asyncio
import ipaddress
import json
import re
import time
from collections.abc import AsyncIterator, Callable
from typing import Any

import aiohttp

from .const import CLOUD_URL, LOCAL_ENDPOINT_NOT_FOUND, MAX_ACTION_AGE
from .traffic import TrafficCounter

_LAN_NETWORKS = tuple(
    ipaddress.ip_network(cidr)
    for cidr in ("10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16", "fc00::/7")
)
_LAN_SPACING = 1.1
_MAX_COMMAND_WAIT = 2.5
# Current user manual (v2.3) route names first; older firmware used the second.
# Logical operation names keep read/write policy independent of URL spelling.
_LOCAL_ROUTES = {
    "battery": ("getbattery", "battery"),
    "ipaddress": ("getip", "ipaddress"),
    "operationmode": ("setoperationmode", "operationmode"),
    "alertlevel": ("setalertlevel", "alertlevel"),
}
_KNOWN_ACK_TEXT = re.compile(
    r"(?:ok|success(?:ful)?|accepted|"
    r"(?:successfully )?(?:updated|set) (?:node )?param(?:eter)?s?|"
    r"(?:(?:node )?param(?:eter)?s? (?:updated|set)|(?:command|request) (?:accepted|sent))"
    r"(?: successfully)?)[.!]?",
    re.IGNORECASE,
)
# The RainMaker OpenAPI schema has a free-form description next to status.
# It is never a success indicator. Fail closed on explicit contradictions.
_NEGATIVE_DESCRIPTION = re.compile(
    r"\b(?:not|no|never|false|cannot|can't|unable|unsuccessful\w*|fail\w*|error\w*|"
    r"invalid\w*|reject\w*|denied|forbidden|unauthori[sz]ed|offline|disconnect\w*|"
    r"unreachable|unavailable|unknown|unconfirmed|unsupported|unconfigured|"
    r"timeout\w*|timed\s+out|expired|pending|cancel\w*|missing|"
    r"refused|blocked|aborted|disabled|undelivered|incomplete|unsent|"
    r"unexpected|throttled|rate\s+limit\w*|[45]\d\d|102001)\b",
    re.IGNORECASE,
)


class ApiError(Exception):
    """A sanitized API error (never includes request bodies or credentials)."""


class CommandExpired(ApiError):
    """The command timed out before it was submitted."""


def check_deadline(deadline: float | None) -> None:
    """Apply one monotonic submission cutoff, including time spent queued."""
    if deadline is not None and not time.monotonic() < deadline:
        raise CommandExpired("Command expired before submission")


class AuthError(ApiError):
    """Credentials were rejected."""


class InsecureTransport(ApiError):
    """Local configuration does not permit this request."""


class Unreachable(ApiError):
    """Connection could not be established; no command sent."""


class TransientReadError(ApiError):
    """A read timed out or the connection broke. Never raised for a command."""


class Unconfirmed(ApiError):
    """A command may have been submitted; never repeat automatically."""


class NotConfigured(ApiError):
    """Device explicitly says the command has not been configured."""


class RateLimited(ApiError):
    """The service is throttling requests."""


class HttpError(ApiError):
    """HTTP request rejected."""

    def __init__(self, status: int):
        self.status = status
        super().__init__(f"HTTP {status}")


class LocalEndpointNotFound(HttpError):
    """Only fixed, locally defined paths are included in this error."""

    def __init__(self, routes: tuple[str, ...]):
        super().__init__(404)
        self.args = (
            f"{LOCAL_ENDPOINT_NOT_FOUND}: "
            + ", ".join(f"/api/{route}" for route in routes),
        )


def local_host(value: str) -> str:
    """Accept only LAN IP literals and the documented mDNS name."""
    value = value.strip().lower()
    if value.removesuffix(".") == "emblyx-intercom.local":
        return "emblyx-intercom.local"
    try:
        addr = ipaddress.ip_address(value)
    except ValueError:
        raise ValueError("Enter a private LAN IP or emblyx-intercom.local") from None
    # is_private includes special-purpose and link-local ranges outside a LAN.
    if not any(addr in network for network in _LAN_NETWORKS):
        raise ValueError("Enter a private LAN IP")
    if getattr(addr, "scope_id", None):
        raise ValueError("Scoped IPv6 is not supported")
    return str(addr)


def local_url(host: str, *, https: bool = False) -> str:
    host = local_host(host)
    scheme = "https" if https else "http"
    return f"{scheme}://[{host}]" if ":" in host else f"{scheme}://{host}"


def _unique_fields(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    """Do not let a second acknowledgement field overwrite the first."""
    data = {}
    for key, value in pairs:
        if key in data:
            raise Unconfirmed("Duplicate command acknowledgement field")
        data[key] = value
    return data


def _check_acknowledgement(row: Any, *, node_id: str | None = None) -> None:
    """Require one success indicator and reject contradictory or nested results."""
    if not isinstance(row, dict):
        raise Unconfirmed("Unexpected command acknowledgement")
    # The status field normally appears before the diagnostic code.
    if node_id is not None and str(row.get("error_code")) == "102001":
        raise Unconfirmed("RainMaker reported the device offline")
    statuses = (
        ("success", "accepted") if node_id is not None else ("success", "request sent")
    )
    acknowledged = False
    fields = set()
    for name, value in row.items():
        key = re.sub(r"[ _-]", "", name.casefold())
        if key in fields:
            raise Unconfirmed("Duplicate command acknowledgement field")
        fields.add(key)
        if key in ("nodeid", "id"):
            if node_id is None or value != node_id:
                raise Unconfirmed("Unexpected command target")
        elif key == "status":
            if not isinstance(value, str) or value.strip().lower() not in statuses:
                raise Unconfirmed("Command status not confirmed")
            acknowledged = True
        elif key in ("success", "ok", "accepted"):
            if value is not True:
                raise Unconfirmed("Command success not confirmed")
            if key == "success":
                acknowledged = True
        elif key in (
            "error",
            "errors",
            "errorcode",
            "errormessage",
            "failed",
            "failure",
            "rejected",
        ):
            if value not in (False, None, "", "0", [], {}):
                raise Unconfirmed("The command reply contains an error field")
        elif key in ("code", "statuscode"):
            if not re.fullmatch(r"0|2[0-9]{2}", str(value)):
                raise Unconfirmed("Unexpected command result code")
        elif key in ("description", "message", "reason"):
            if value in (None, ""):
                continue
            if not isinstance(value, str):
                raise Unconfirmed("Invalid command reply text")
            # Only the Classic API status/description pair allows arbitrary
            # prose. Keep LAN replies and other result fields strict.
            if node_id is not None and key == "description" and "status" in row:
                if _NEGATIVE_DESCRIPTION.search(value.replace("_", " ")):
                    raise Unconfirmed(
                        "RainMaker reported a failed or uncertain outcome"
                    )
            elif not _KNOWN_ACK_TEXT.fullmatch(value.strip()):
                raise Unconfirmed("Unrecognized command reply text")
        elif key in ("requestid", "timestamp"):
            if type(value) not in (int, float, str):
                raise Unconfirmed("Unexpected acknowledgement metadata")
        else:
            # Unknown fields could contain additional command outcomes.
            raise Unconfirmed("Unexpected command acknowledgement field")
    if not acknowledged:
        raise Unconfirmed("No explicit command acknowledgement")


async def request(
    session: aiohttp.ClientSession,
    method: str,
    url: str,
    *,
    command: bool = False,
    before_send: Callable[[], None] | None = None,
    **kwargs: Any,
) -> Any:
    """Use a per-command middleware to prevent aiohttp's internal replay."""
    attempts = 0

    async def once(req, handler):
        nonlocal attempts
        attempts += 1
        if attempts > 1:
            raise Unconfirmed("Automatic HTTP replay prevented; command status unknown")
        if before_send is None:
            return await handler(req)

        # aiohttp acquires a connection *inside* the middleware handler. Check
        # again after waiting for the pool, DNS and TLS. Restrict the guard
        # to this request and never time out a reply at the submission cutoff.
        send = req.send

        async def guarded_send(conn):
            before_send()
            return await send(conn)

        req.send = guarded_send
        try:
            return await handler(req)
        finally:
            del req.send

    if command:
        kwargs["middlewares"] = (once,)
    try:
        async with session.request(
            method,
            url,
            allow_redirects=False,
            timeout=aiohttp.ClientTimeout(total=12),
            **kwargs,
        ) as resp:
            if resp.status == 401:
                raise AuthError("Authentication rejected")
            if resp.status == 429:
                raise RateLimited("Request rate limit reached")
            if not 200 <= resp.status < 300:
                raise HttpError(resp.status)
            raw = await resp.text()
            try:
                return json.loads(
                    raw, object_pairs_hook=_unique_fields if command else None
                )
            except (ValueError, TypeError, RecursionError):
                return raw.strip()
    except (aiohttp.ClientSSLError, aiohttp.ServerFingerprintMismatch):
        # A certificate error must never cause a plaintext retry or cloud fallback.
        raise ApiError("Secure connection verification failed") from None
    except aiohttp.ClientConnectorError:
        raise Unreachable("Connection could not be established") from None
    except TimeoutError:
        if command:
            raise Unconfirmed("Command timed out, outcome unknown") from None
        raise TransientReadError("Communication timed out") from None
    except (aiohttp.ClientError, UnicodeError) as err:
        if command:
            raise Unconfirmed(
                "No reliable command response; do not retry automatically"
            ) from None
        if isinstance(err, (aiohttp.ClientConnectionError, aiohttp.ClientPayloadError)):
            raise TransientReadError("Communication failed") from None
        raise ApiError("Communication failed") from None


def checked_object(value: Any) -> dict:
    if not isinstance(value, dict):
        raise ApiError("Unexpected RainMaker response")
    if (
        str(value.get("status", "")).lower() in ("failure", "failed", "error")
        or value.get("success") is False
    ):
        raise ApiError("RainMaker rejected request")
    return value


class RainMakerClient:
    """Global public Classic API; no passwords retained after initial login."""

    def __init__(
        self,
        session,
        username: str = "",
        refresh_token: str = "",
        on_token: Callable[[str], None] | None = None,
    ):
        self.traffic = TrafficCounter()
        self.session = session
        self.username = username
        self.refresh_token = refresh_token
        self.access_token = ""
        self._expires = 0.0
        self._auth_lock = asyncio.Lock()
        self._on_token = on_token
        self._cooldown = 0.0

    async def _request(self, method, path, **kwargs):
        if time.monotonic() < self._cooldown:
            raise RateLimited("RainMaker rate-limit cooldown")
        try:
            self.traffic.record()
            return await request(self.session, method, CLOUD_URL + path, **kwargs)
        except RateLimited:
            self._cooldown = time.monotonic() + 60
            raise

    async def _authenticate(self, payload: dict):
        try:
            data = checked_object(await self._request("POST", "/login2", json=payload))
        except HttpError as err:
            if err.status in (400, 403):
                raise AuthError("RainMaker login rejected") from None
            raise
        token = data.get("accesstoken")
        refresh = data.get("refreshtoken") or self.refresh_token
        if (
            not isinstance(token, str)
            or not token
            or not isinstance(refresh, str)
            or not refresh
        ):
            raise AuthError("RainMaker login did not return usable tokens")
        self.access_token = token
        self.refresh_token = refresh
        self._expires = time.monotonic() + 50 * 60
        if self._on_token:
            self._on_token(refresh)

    async def login(self, password: str):
        async with self._auth_lock:
            await self._authenticate({"user_name": self.username, "password": password})

    async def _token(self, rejected: str | None = None) -> str:
        async with self._auth_lock:
            if (
                self.access_token
                and self._expires > time.monotonic()
                and self.access_token != rejected
            ):
                return self.access_token
            if not self.refresh_token:
                raise AuthError("No RainMaker refresh token")
            await self._authenticate({"refreshtoken": self.refresh_token})
            return self.access_token

    async def _authorized(
        self,
        method,
        path,
        *,
        command=False,
        before_send: Callable[[], None] | None = None,
        **kwargs,
    ):
        token = await self._token()
        if command and before_send is not None:
            # Refreshing a token can take long enough to invalidate an action.
            before_send()
            kwargs["before_send"] = before_send
        try:
            return await self._request(
                method,
                path,
                command=command,
                headers={"Authorization": token},
                **kwargs,
            )
        except AuthError:
            # Refresh on an explicit auth rejection, but never replay a write.
            new_token = await self._token(rejected=token)
            if command:
                raise ApiError("Authorization refreshed; command not retried") from None
            return await self._request(
                method, path, headers={"Authorization": new_token}, **kwargs
            )

    async def _node_pages(self) -> AsyncIterator[list[dict]]:
        seen = set()
        cursor = None
        for _ in range(50):
            params = {"node_details": "true"}
            if cursor:
                params["start_id"] = cursor
            data = checked_object(
                await self._authorized("GET", "/user/nodes", params=params)
            )
            details = data.get("node_details", [])
            if not isinstance(details, list):
                raise ApiError("Unexpected node list")
            if data.get("nodes") and not details:
                raise ApiError("RainMaker returned node IDs without details")
            yield [item for item in details if isinstance(item, dict)]
            cursor = data.get("next_id")
            if not cursor:
                return
            if not isinstance(cursor, str) or cursor in seen:
                raise ApiError("Invalid node pagination")
            seen.add(cursor)
        raise ApiError("Node pagination limit exceeded")

    async def nodes(self) -> list[dict]:
        """Account discovery requires every page."""
        return [item async for page in self._node_pages() for item in page]

    async def node(self, node_id: str) -> dict:
        """Stop a routine poll once the selected node has been found."""
        async for page in self._node_pages():
            matches = [
                item
                for item in page
                if node_id in (item.get("id"), item.get("node_id"))
            ]
            if not matches:
                continue
            item = matches[0]
            if len(matches) != 1 or any(
                item.get(k, node_id) != node_id for k in ("id", "node_id")
            ):
                raise ApiError("Ambiguous RainMaker node identity")
            return item
        raise ApiError("Selected node is no longer visible to this account")

    async def set_param(
        self,
        node_id: str,
        device: str,
        param: str,
        value: Any,
        *,
        before_send: Callable[[], None] | None = None,
    ):
        deadline = time.monotonic() + MAX_ACTION_AGE

        def verify_submission():
            check_deadline(deadline)
            if before_send:
                # The caller also checks the original deadline, which includes
                # the cloud preflight, and verifies that the target is current.
                before_send()

        data = await self._authorized(
            "PUT",
            "/user/nodes/params",
            command=True,
            before_send=verify_submission,
            json=[{"node_id": node_id, "payload": {device: {param: value}}}],
        )
        rows = data if isinstance(data, list) else [data]
        if len(rows) != 1:
            raise Unconfirmed("Expected a single RainMaker acknowledgement")
        _check_acknowledgement(rows[0], node_id=node_id)


class LocalClient:
    """Documented Emblyx LAN endpoints, no private firmware API access."""

    COMMANDS = frozenset(
        {
            "unlockdoor",
            "staircaselight",
            "operationmode",
            "alertlevel",
            "battery",
            "ipaddress",
            "restart",
        }
    )

    def __init__(
        self,
        session,
        host: str,
        username: str = "",
        password: str = "",
        *,
        https: bool = False,
        allow_insecure: bool = False,
    ):
        if not isinstance(https, bool) or not isinstance(allow_insecure, bool):
            # Entry setup handles invalid settings uniformly as ValueError.
            raise ValueError("Invalid local security settings")  # noqa: TRY004
        if (
            bool(username) != bool(password)
            or ":" in username
            or re.search(r"[\x00-\x1f\x7f]", username + password)
        ):
            raise ValueError("Invalid local credentials")
        self.traffic = TrafficCounter()
        self.session = session
        self.host = local_host(host)
        self.url = local_url(host, https=https)
        self._reads_allowed = not username or https or allow_insecure
        self._writes_allowed = allow_insecure or (https and bool(username))
        self._headers = {}
        if username and self._reads_allowed:
            if hasattr(aiohttp, "encode_basic_auth"):
                auth = aiohttp.encode_basic_auth(username, password)
            else:
                auth = aiohttp.BasicAuth(username, password, encoding="utf-8").encode()
            self._headers["Authorization"] = auth
        self._lock = asyncio.Lock()
        self._closed = False
        self._last_request = -float("inf")
        self._preferred_routes: dict[str, str] = {}

    def close(self):
        """Invalidate requests still waiting for a slot. HA owns the HTTP session."""
        self._closed = True
        self._headers = {}
        self._preferred_routes.clear()

    @property
    def writes_allowed(self) -> bool:
        return self._writes_allowed

    @property
    def reads_allowed(self) -> bool:
        return self._reads_allowed

    async def call(
        self, endpoint: str, value: str | None = None, *, deadline: float | None = None
    ):
        if endpoint not in self.COMMANDS:
            raise ValueError("Unsupported Emblyx endpoint")
        if endpoint == "operationmode" and value not in (
            "manual",
            "auto",
            "disabled",
            "poweroff",
        ):
            raise ValueError("Unsupported operation mode")
        if endpoint == "alertlevel" and value not in (
            "disabled",
            "emblyxonly",
            "phoneonly",
            "emblyxphone",
        ):
            raise ValueError("Unsupported alert level")
        if endpoint not in ("operationmode", "alertlevel") and value is not None:
            raise ValueError("Unexpected value")
        command = endpoint not in ("battery", "ipaddress")
        if not self.reads_allowed:
            raise InsecureTransport(
                "Local credentials require verified HTTPS or explicit insecure LAN consent"
            )
        if command and not self.writes_allowed:
            raise InsecureTransport(
                "Local actions require authenticated HTTPS or explicit insecure LAN consent"
            )
        queue_budget = None
        if command:
            now = time.monotonic()
            if deadline is None:
                deadline = now + MAX_ACTION_AGE
            check_deadline(deadline)
            queue_budget = min(_MAX_COMMAND_WAIT, deadline - now)

        def verify_submission():
            if self._closed:
                raise ApiError("LAN client closed")
            check_deadline(deadline)

        # Bound time spent waiting for probes or rate limits. The actual HTTP
        # exchange has a separate timeout and must never be treated as unsent.
        try:
            async with (
                asyncio.timeout(queue_budget) as queue,
                self._lock,
            ):
                if self._closed:
                    raise ApiError("LAN client closed")
                routes = _LOCAL_ROUTES.get(endpoint, (endpoint,))
                preferred = self._preferred_routes.get(endpoint)
                if preferred in routes:
                    routes = (preferred,) + tuple(r for r in routes if r != preferred)
                for index, route in enumerate(routes):
                    earliest = self._last_request + _LAN_SPACING
                    if command and earliest >= deadline:
                        if index:
                            raise CommandExpired(
                                "Local endpoint fallback expired; command not sent"
                            )
                        raise CommandExpired("Command expired before submission")
                    delay = earliest - time.monotonic()
                    if delay > 0:
                        await asyncio.sleep(delay)
                    verify_submission()
                    if index == 0:
                        if (
                            command
                            and asyncio.get_running_loop().time() >= queue.when()
                        ):
                            raise RateLimited("LAN busy, command not sent")
                        queue.reschedule(None)
                    try:
                        self.traffic.record()
                        result = await request(
                            self.session,
                            "GET",
                            f"{self.url}/api/{route}",
                            command=command,
                            before_send=verify_submission if command else None,
                            headers=self._headers,
                            ssl=True,
                            params={"value": value} if value is not None else None,
                        )
                    except HttpError as err:
                        if err.status == 404:
                            if index + 1 < len(routes):
                                self._preferred_routes[endpoint] = routes[index + 1]
                                continue
                            self._preferred_routes.pop(endpoint, None)
                            raise LocalEndpointNotFound(routes) from None
                        if err.status == 409:
                            raise NotConfigured(
                                "Emblyx command not configured"
                            ) from None
                        raise
                    finally:
                        self._last_request = time.monotonic()
                    self._preferred_routes[endpoint] = route
                    break
        except TimeoutError:
            if queue.expired():
                check_deadline(deadline)
                raise RateLimited("LAN busy, command not sent") from None
            raise
        if command:
            if (
                isinstance(result, str)
                and result.lower().strip().removesuffix(".") == "request sent"
            ):
                return result
            _check_acknowledgement(result)
        return result
