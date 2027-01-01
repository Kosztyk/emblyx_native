"""Measure the intercom's standby heartbeat cadence without sending probes."""

from __future__ import annotations

from collections import deque
from statistics import median

# A heartbeat supports a quiet session, never an unlimited lease on old state.
MAX_SNAPSHOT_AGE = 3600
_MIN_INTERVAL = 120
_MAX_TIMEOUT = 1200


def is_standby(status):
    """Recognize the two known spellings. Unknown firmware states stay strict."""
    return isinstance(status, str) and status.strip().casefold() in (
        "standby, optimizing battery life",
        "standby, optimising battery life",
    )


class StandbyWindow:
    """A session-local watchdog separate from the last full reading."""

    def __init__(self):
        self._intervals = deque(maxlen=5)
        self._heartbeat = None
        self._limit = None
        self.deadline = None

    @property
    def interval(self):
        # A single gap, especially the first one after waking, is not a pattern.
        return round(median(self._intervals)) if len(self._intervals) >= 2 else None

    def timeout(self, default):
        interval = self.interval
        if interval is None:
            return default
        # Allow 25% scheduling jitter, with a conservative lower bound so a
        # burst of reports cannot force more frequent fallback than before.
        return min(_MAX_TIMEOUT, max(default, round(interval * 1.25)))

    def snapshot(self, state, now, default):
        """Only extend the allowance for idle, non-charging devices."""
        if not is_standby(state["system_status"]) or any(
            state[key] != "OFF" for key in ("ring_sensor", "door_sensor", "charging")
        ):
            self.reset()
            return
        if self.deadline is not None and now >= self.deadline:
            self.reset()
        self._limit = now + MAX_SNAPSHOT_AGE
        self.deadline = now + self.timeout(default)

    def heartbeat(self, now, default):
        """Ignore late or unpaired reports. They cannot recover expired state."""
        if self.deadline is None or now >= self.deadline:
            return
        if self._heartbeat is not None:
            gap = now - self._heartbeat
            if gap < _MIN_INTERVAL:
                return
            self._intervals.append(gap)
        self._heartbeat = now
        self.deadline = now + self.timeout(default)

    @property
    def snapshot_deadline(self):
        if self.deadline is None:
            return None
        return min(self.deadline, self._limit)

    def reset(self):
        self._heartbeat = None
        self._limit = self.deadline = None
        self._intervals.clear()
