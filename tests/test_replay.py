"""Replay anonymised durations, keeping each original recovery time fixed."""

import unittest
from unittest.mock import patch

import test_lan_health as health
from test_lan_health import BATTERY, IP, coordinator, timeout

# Seconds, rounded to the nearest second. No device IDs or absolute timestamps.
DURATIONS = [
    140,
    123,
    130,
    143,
    123,
    123,
    127,
    125,
    267,
    399,
    125,
    129,
    267,
    134,
    262,
    1423,
    132,
    125,
    131,
    134,
    262,
    143,
    132,
    124,
    131,
    132,
    378,
    122,
    125,
    133,
    390,
    125,
    123,
    133,
    124,
    133,
    132,
    133,
    132,
    123,
    134,
    256,
    394,
    123,
    122,
    134,
    142,
    132,
    123,
    132,
    133,
    268,
    368,
    124,
    124,
    125,
    126,
    130,
    134,
    123,
    132,
    135,
    132,
    122,
    124,
    266,
    125,
    257,
    146,
    133,
    256,
    133,
    132,
    122,
    124,
    133,
    123,
    134,
    123,
]


class ReplayTest(unittest.IsolatedAsyncioTestCase):
    async def test_fixed_recoveries(self):
        harness = health.LocalHealthTest()
        self.addCleanup(harness.doCleanups)
        harness.setUp()
        c = harness.make_coordinator()
        suppressed = 0
        with patch.object(coordinator._LOGGER, "warning") as warn:
            for seconds in DURATIONS:
                await harness.cloud_report()
                await harness.poll(BATTERY, IP)
                harness.now += 120
                await harness.cloud_report()
                failed = await harness.poll(timeout(), timeout())
                self.assertEqual(failed.local_state, "sleeping")
                self.assertTrue(failed.local_connected)
                delay, expire, *args = harness.loop.call_later.call_args.args
                self.assertEqual(delay, 300)
                if seconds > delay:
                    harness.now += delay
                    expire(*args)
                    self.assertFalse(c.data.local_connected)
                    harness.now += seconds - delay
                else:
                    harness.now += seconds
                    c._merge()
                    self.assertTrue(c.data.local_connected)
                    suppressed += 1
                await harness.poll(BATTERY, IP)
                self.assertTrue(c.data.local_connected)
                self.assertFalse(c.data.local_stale)
            self.assertEqual((len(DURATIONS), suppressed, warn.call_count), (79, 73, 6))


if __name__ == "__main__":
    unittest.main()
