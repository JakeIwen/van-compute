"""Unloading the previous worker during an install, against a fake launchctl."""
from __future__ import annotations

import plistlib
import tempfile
import unittest

from macbook.scripts.van_compute_installer.models import DeploymentError
from macbook.scripts.van_compute_installer.worker_unload import (
    REMOVAL_MARGIN_SECONDS, unload_bound_seconds,
)
from pi.tests.compute.van_compute_deployment_support import (
    DeploymentFixtureMixin, FakeCompleted, FakeLocal, FakeRemote,
)

LOADED = "\tstate = running\n\tpid = 4321\n\t--serve\n"
STOPPING = "\tstate = SIGTERMed\n\tpid = 4321\n"


class StoppingLaunchd(FakeLocal):
    """A service launchd keeps listing for a while after `bootout`.

    `polls_after_bootout` is how many `print` calls still find it (None: all).
    Its pid goes with the drain signal, so the drain window itself never sleeps.
    """

    def __init__(self, bootout_code, polls_after_bootout):
        super().__init__()
        self.bootout_code = bootout_code
        self.remaining = polls_after_bootout
        self.booted_out = False

    def run(self, arguments, **options):
        verb = arguments[1]
        self.calls.append((list(arguments),))
        if verb == "print":
            if not self.booted_out:
                drained = any(call[0][1] == "kill" for call in self.calls)
                return FakeCompleted(0, "\t--serve\n" if drained else LOADED)
            if self.remaining is None:
                return FakeCompleted(0, STOPPING)
            if self.remaining == 0:
                return FakeCompleted(113, "", "not found")
            self.remaining -= 1
            return FakeCompleted(0, STOPPING)
        if verb == "bootout":
            self.booted_out = True
            return FakeCompleted(self.bootout_code)
        if verb == "bootstrap" and self.remaining != 0:
            return FakeCompleted(5, "", "Bootstrap failed: 5: Input/output error")
        return FakeCompleted()

    def verbs(self):
        return [call[0][1] for call in self.calls]


class WorkerUnloadTests(DeploymentFixtureMixin, unittest.TestCase):
    def installer_with(self, local, *, exit_timeout=7):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.now = 0.0
        self.sleeps = []

        def sleep(seconds):
            self.sleeps.append(seconds)
            self.now += seconds

        installer = self.make_installer(
            directory.name, local=local,
            remote=FakeRemote(responses={"active-queue-jobs": "0\n"}),
            sleep=sleep, monotonic=lambda: self.now,
        )
        self.point_launchagent_at(installer, installer.paths.release_parent / "old")
        payload = plistlib.loads(installer.paths.target_plist.read_bytes())
        payload["ExitTimeOut"] = exit_timeout
        installer.paths.target_plist.write_bytes(plistlib.dumps(payload))
        return installer

    def test_a_worker_gone_at_once_costs_no_wait(self):
        local = StoppingLaunchd(0, 0)
        installer = self.installer_with(local)
        installer.drain_worker()
        self.assertEqual(self.sleeps, [])
        self.assertEqual(local.verbs()[-1], "enable")

    def test_the_install_waits_out_a_worker_that_is_still_stopping(self):
        for code in (0, 36):  # launchctl may report either while it stops
            with self.subTest(code=code):
                local = StoppingLaunchd(code, 3)
                installer = self.installer_with(local)
                installer.drain_worker()
                self.assertEqual(len(self.sleeps), 3)
                self.assertEqual(local.verbs().count("bootout"), 1)
                self.assertEqual(local.verbs()[-1], "enable")
                self.assertFalse(installer.state.previous_agent_disabled)

    def test_a_worker_that_never_leaves_fails_after_its_own_exit_timeout(self):
        installer = self.installer_with(StoppingLaunchd(36, None))
        bound = 7 + REMOVAL_MARGIN_SECONDS
        with self.assertRaisesRegex(
            DeploymentError,
            rf"did not exit in {bound} seconds; launchd still lists it \(pid 4321\)",
        ):
            installer.drain_worker()
        self.assertEqual(self.now, bound)

    def test_any_other_bootout_failure_is_not_waited_on(self):
        installer = self.installer_with(StoppingLaunchd(5, None))
        with self.assertRaisesRegex(DeploymentError, "could not be unloaded safely"):
            installer.drain_worker()
        self.assertEqual(self.sleeps, [])

    def test_the_bound_falls_back_to_the_template_for_an_older_plist(self):
        template = {"ExitTimeOut": 40}
        self.assertEqual(
            unload_bound_seconds({"ExitTimeOut": 7}, template), 7 + REMOVAL_MARGIN_SECONDS
        )
        # Zero means "wait for ever" to launchd, which is no bound either.
        for installed in ({}, {"ExitTimeOut": 0}):
            self.assertEqual(
                unload_bound_seconds(installed, template), 40 + REMOVAL_MARGIN_SECONDS
            )

    def test_a_refused_restore_says_the_worker_was_not_loaded(self):
        for remaining, expected in ((None, "still lists it"), (1, "NOT loaded")):
            with self.subTest(expected=expected):
                local = StoppingLaunchd(36, remaining)
                installer = self.installer_with(local)
                installer.state.previous_agent_disabled = True
                installer.state.restore_previous_agent = True
                local.booted_out = True
                if remaining:  # it exits between the refusal and the look
                    run = local.run

                    def exits_after_refusal(arguments, **options):
                        result = run(arguments, **options)
                        if arguments[1] == "bootstrap":
                            local.remaining = 0
                        return result

                    local.run = exits_after_refusal
                installer.cleanup()
                warning = installer.stderr.getvalue()
                self.assertIn("previous Mac worker was not loaded again", warning)
                self.assertIn("Bootstrap failed: 5", warning)
                self.assertIn(expected, warning)
                self.assertIn("/bin/launchctl bootstrap gui/", warning)
                self.assertIn(str(installer.paths.target_plist), warning)

    def test_a_successful_restore_is_silent(self):
        local = StoppingLaunchd(0, 0)
        installer = self.installer_with(local)
        installer.state.restore_previous_agent = True
        installer.cleanup()
        self.assertIn("bootstrap", local.verbs())
        self.assertEqual(installer.stderr.getvalue(), "")


if __name__ == "__main__":
    unittest.main()
