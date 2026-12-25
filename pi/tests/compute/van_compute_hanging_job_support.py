"""A broker harness whose job hangs with a descendant, for stop and cleanup tests."""

import errno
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


def group_states(group):
    """The process states `ps` reports for the group's members."""
    listing = subprocess.run(
        ["ps", "-axo", "pgid=,stat="], capture_output=True, text=True, check=True
    ).stdout
    rows = (line.split() for line in listing.splitlines())
    return [row[1] for row in rows if int(row[0]) == group]


class TokenProcesses:
    """Find and always clean up the processes whose command carries a test's token."""

    def track_processes(self):
        self.token = f"--hang={secrets.token_hex(8)}"
        self.job_groups = set()  # recorded by hang_pids
        self.addCleanup(self.kill_survivors)

    def hang_pids(self):
        """Pids of the job and its descendant (both carry the token)."""
        listing = subprocess.run(
            ["ps", "-axo", "pid=,pgid=,command="], capture_output=True, text=True
        ).stdout
        rows = [
            line.split(None, 2)
            for line in listing.splitlines()
            if self.token in line and "ps -axo" not in line
        ]
        self.job_groups.update(int(group) for _pid, group, _command in rows)
        return [int(pid) for pid, _group, _command in rows]

    def kill_survivors(self):
        """However the test ended, leave none of this job's processes running."""
        deadline = time.monotonic() + 5
        while pids := self.hang_pids():  # only processes carrying this test's token
            if time.monotonic() > deadline:
                self.fail(f"could not kill {pids}")
            for pid in pids:
                try:
                    os.kill(pid, 9)
                except ProcessLookupError:
                    pass
            time.sleep(0.05)


class HangingJobHarness(TokenProcesses, BrokerHarness):
    def setUp(self):
        super().setUp()
        self.track_processes()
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
        ), mock.patch.object(os, "killpg", self.pi_killpg):
            return broker.run_once(
                self.args,
                health_reader=health_reader,
                monitor=monitor,
                **keywords,
            )

    def pi_killpg(self, group, sig):
        """`os.killpg` with the Pi's answer for this job's group of zombies.

        A killed descendant stays in the group until init reaps it.  Linux
        accepts signals to it meanwhile, so the broker polls until the group is
        gone; macOS says EPERM, which the broker rightly reports as a failed
        inspection.  Any other refusal is real and propagates.
        """
        try:
            _REAL_KILLPG(group, sig)
        except PermissionError as error:
            if (
                sys.platform != "darwin"
                or error.errno != errno.EPERM
                or group not in self.job_groups
            ):
                raise
            # macOS also refuses a killed member that ps still shows as exiting
            # (E): wait until it is a zombie.  Any other member is live.
            deadline = time.monotonic() + 2
            states = group_states(group)
            while not all(state.startswith("Z") for state in states):
                live = any(state[0] != "Z" and "E" not in state for state in states)
                if live or time.monotonic() > deadline:
                    raise
                states = group_states(group)
            if not states:  # reaped since the refusal: get the current answer
                _REAL_KILLPG(group, sig)

    def submit_hanging(self):
        return self.submit(arguments=[self.token])

    def assert_gone(self, pids):
        deadline = time.monotonic() + 3
        for pid in pids:
            while True:
                try:
                    os.kill(pid, 0)
                except ProcessLookupError:
                    break
                if time.monotonic() > deadline:
                    self.fail(f"process {pid} survived")
                time.sleep(0.05)

    @staticmethod
    def kill_group(group):
        try:
            os.killpg(group, 9)
        except ProcessLookupError:
            pass
