"""Per-connection counters. No payloads, endpoints or network timers."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from datetime import UTC, datetime


class TrafficCounter:
    """Count client operations even when the response is empty or fails."""

    def __init__(self) -> None:
        self.total = 0
        self.since = datetime.now(UTC)
        self._callbacks: set[Callable[[], None]] = set()
        self._pending = False

    def record(self) -> None:
        self.total += 1
        if self._callbacks and not self._pending:
            self._pending = True
            asyncio.get_running_loop().call_soon(self._notify)

    def _notify(self) -> None:
        self._pending = False
        for callback in tuple(self._callbacks):
            callback()

    def listen(self, callback: Callable[[], None]) -> Callable[[], None]:
        self._callbacks.add(callback)
        return lambda: self._callbacks.discard(callback)


def counters(coordinator):
    """Return only transports configured for this intercom."""
    for name, source in (
        ("mqtt_messages", "mqtt"),
        ("cloud_requests", "cloud"),
        ("http_requests", "local"),
    ):
        counter = getattr(getattr(coordinator, source, None), "traffic", None)
        if isinstance(counter, TrafficCounter):
            yield name, counter


def snapshot(coordinator):
    return {
        name: {"total": counter.total, "since": counter.since.isoformat()}
        for name, counter in counters(coordinator)
    }
