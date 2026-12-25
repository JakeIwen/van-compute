"""A broker harness whose job hangs with a descendant, for stop and cleanup tests."""

import os
from pathlib import Path
import secrets
import subprocess
import sys
import time
from unittest import mock

from van_compute import broker
from van_compute.can_activity import CanProbe
from van_compute.pi_health_monitor import HealthMonitor

from pi.tests.compute.test_van_compute_pi_health import FixedRates
from pi.tests.compute.van_compute_test_fixtures import BrokerHarness, GOOD_HEALTH

QUIET = CanProbe(False, (), None)
# Sleeps the non-blocking first cleanup attempt makes on the fake clock.
FIRST = 21
HELD = CanProbe(True, ("active-diagnostics-can0.lock",), None)
_REAL_KILLPG = os.killpg


def pi_killpg(group, sig):
    """`os.killpg` with the Pi's answer for a group that is only zombies.

    A killed descendant stays in the group until init reaps it.  Linux accepts
    signals to it meanwhile, so the broker polls until the group is gone; macOS
    says EPERM, which the broker rightly reports as a failed inspection.
    """
    try:
        _REAL_KILLPG(group, sig)
    except PermissionError:
        if sys.platform != "darwin":
            raise


class HangingJobHarness(BrokerHarness):
    def setUp(self):
        super().setUp()
        self.token = f"--hang={secrets.token_hex(8)}"
        self.seen_pids = []

    def monitor(self, probe):
        return HealthMonitor(
            Path("/unused"), probe=probe, sampler=FixedRates()
        )

    def run_with(self, probe, **keywords):
        monitor = self.monitor(probe)
        health_reader = keywords.pop("health_reader", lambda: GOOD_HEALTH)
        with mock.patch.object(
            broker, "bubblewrap_self_test", return_value=(True, "test")
        ), mock.patch.object(
            broker, "bubblewrap_command", side_effect=self.no_sandbox
        ), mock.patch.object(os, "killpg", pi_killpg):
            return broker.run_once(
                self.args,
                health_reader=health_reader,
                monitor=monitor,
                **keywords,
            )

    def submit_hanging(self):
        return self.submit(arguments=[self.token])

    def hang_pids(self):
        """Pids of the job and its descendant (both carry the token)."""
        listing = subprocess.run(
            ["ps", "-axo", "pid=,command="], capture_output=True, text=True
        ).stdout
        return [
            int(line.split(None, 1)[0])
            for line in listing.splitlines()
            if self.token in line and "ps -axo" not in line
        ]

    def assert_gone(self, pids):
        deadline = time.monotonic() + 3
        for pid in pids:
            while True:
                try:
                    os.kill(pid, 0)
                except ProcessLookupError:
                    break
                if time.monotonic() > deadline:
                    os.kill(pid, 9)
                    self.fail(f"process {pid} survived")
                time.sleep(0.05)

    @staticmethod
    def kill_group(group):
        try:
            os.killpg(group, 9)
        except ProcessLookupError:
            pass
