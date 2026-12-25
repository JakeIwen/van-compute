"""Unloading the previous worker during an install, against a fake launchctl."""
from __future__ import annotations

import plistlib
import tempfile
import unittest

from macbook.scripts.van_compute_installer.models import DeploymentError
from macbook.scripts.van_compute_installer.worker_unload import (
    LAUNCHD_DEFAULT_EXIT_SECONDS, REMOVAL_MARGIN_SECONDS, unload_bound_seconds,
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
    `print_errors` are answered first after bootout, `early_print` before it, and
    `refused` holds the answer of a verb that fails; an exception is raised.
    """

    def __init__(self, bootout_code, polls_after_bootout):
        super().__init__()
        self.bootout_code = bootout_code
        self.remaining = polls_after_bootout
        self.booted_out = False
        self.early_print = None
        self.print_errors = []
        self.refused = {}

    @staticmethod
    def answer(result):
        if isinstance(result, Exception):
            raise result
        return result

    def run(self, arguments, **options):
        verb = arguments[1]
        self.calls.append((list(arguments),))
        if verb == "print":
            if not self.booted_out and self.early_print is not None:
                return self.answer(self.early_print)
            if not self.booted_out:
                drained = any(call[0][1] == "kill" for call in self.calls)
                return FakeCompleted(0, "\t--serve\n" if drained else LOADED)
            if self.print_errors:
                return self.answer(self.print_errors.pop(0))
            if self.remaining is None:
                return FakeCompleted(0, STOPPING)
            if self.remaining == 0:
                return FakeCompleted(113, "", "not found")
            self.remaining -= 1
            return FakeCompleted(0, STOPPING)
        if verb == "bootout":
            self.booted_out = True
            return FakeCompleted(self.bootout_code)
        return self.answer(self.refused.get(verb, FakeCompleted()))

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
            rf"did not exit in {bound} seconds; launchd still lists it \(pid 4321\) "
            "and its removal is unconfirmed",
        ):
            installer.drain_worker()
        self.assertEqual(self.now, bound)

    def test_any_other_bootout_failure_is_not_waited_on(self):
        installer = self.installer_with(StoppingLaunchd(5, None))
        with self.assertRaisesRegex(DeploymentError, "could not be unloaded safely"):
            installer.drain_worker()
        self.assertEqual(self.sleeps, [])

    def test_a_failed_inspection_is_never_taken_for_an_absent_service(self):
        for code in (0, 36):
            with self.subTest(code=code):
                local = StoppingLaunchd(code, 2)
                local.print_errors = [FakeCompleted(5, "", "Input/output error")]
                installer = self.installer_with(local)
                installer.drain_worker()
                self.assertEqual(local.remaining, 0)
                self.assertEqual(len(self.sleeps), 3)

    def test_a_refused_unload_stays_refused_after_a_failed_inspection(self):
        local = StoppingLaunchd(5, None)
        local.print_errors = [FakeCompleted(5, "", "Input/output error")]
        installer = self.installer_with(local)
        with self.assertRaisesRegex(DeploymentError, "could not be unloaded safely"):
            installer.drain_worker()

    def test_an_inspection_that_keeps_failing_reports_an_unknown_state(self):
        local = StoppingLaunchd(36, 0)
        local.print_errors = [DeploymentError("timed out")] * 99
        installer = self.installer_with(local)
        with self.assertRaisesRegex(DeploymentError, "still loaded is unknown .*timed out"):
            installer.drain_worker()

    def test_a_failed_first_inspection_changes_nothing(self):
        # Read as "nothing is loaded", it would send the install to cutover
        # with the old worker still running.
        local = StoppingLaunchd(0, 0)
        local.early_print = FakeCompleted(5, "", "Input/output error")
        installer = self.installer_with(local)
        with self.assertRaisesRegex(DeploymentError, "launchctl print exited 5"):
            installer.drain_worker()
        self.assertEqual(local.verbs(), ["print"])

    def test_time_spent_inside_launchctl_counts_against_the_bound(self):
        bound = 7 + REMOVAL_MARGIN_SECONDS
        for slow, seconds in (("print", 40), ("bootout", 40), ("print", 4)):
            with self.subTest(slow=slow, seconds=seconds):
                local = StoppingLaunchd(36, 0 if seconds == 40 else None)
                installer = self.installer_with(local)
                timeouts = []
                run = local.run

                def slow_run(arguments, **options):
                    if local.booted_out or arguments[1] == "bootout":
                        timeouts.append((bound - self.now, options["timeout"]))
                        if arguments[1] == slow:
                            self.now += seconds
                    return run(arguments, **options)

                local.run = slow_run
                with self.assertRaisesRegex(DeploymentError, f"did not exit in {bound} seconds"):
                    installer.drain_worker()
                for remaining, timeout in timeouts:
                    self.assertLessEqual(timeout, remaining)
                if seconds == 4:
                    self.assertLess(self.now, bound + seconds)

    def test_the_bound_falls_back_for_a_plist_without_an_exit_timeout(self):
        template = {"ExitTimeOut": 40}
        self.assertEqual(
            unload_bound_seconds({"ExitTimeOut": 7}, template), 7 + REMOVAL_MARGIN_SECONDS
        )
        # Zero means "wait for ever" to launchd, which is no bound either.
        for installed in ({}, {"ExitTimeOut": 0}):
            self.assertEqual(
                unload_bound_seconds(installed, template), 40 + REMOVAL_MARGIN_SECONDS
            )
        # A rolled-back worker, deployed again from the same old tree.
        self.assertEqual(
            unload_bound_seconds({}, {}),
            LAUNCHD_DEFAULT_EXIT_SECONDS + REMOVAL_MARGIN_SECONDS,
        )

    def restore_warning(self, local, *, enable=True):
        installer = self.installer_with(local)
        installer.state.previous_agent_disabled = enable
        installer.state.restore_previous_agent = True
        local.booted_out = True
        installer.cleanup()
        return installer, installer.stderr.getvalue()

    def assert_commands(self, warning, *verbs):
        printed = [
            line.split()[1] for line in warning.splitlines()
            if line.startswith("  /bin/launchctl ")
        ]
        self.assertEqual(printed, list(verbs))

    def test_a_refused_restore_says_what_launchd_still_lists(self):
        unknown = FakeCompleted(5, "", "Input/output error")
        for remaining, errors, expected in (
            (None, [], "still lists it"),
            (0, [], "NOT loaded"),
            (None, [unknown], "still lists it is unknown"),
            (None, [DeploymentError("timed out")], "still lists it is unknown"),
        ):
            with self.subTest(expected=expected, errors=errors):
                local = StoppingLaunchd(36, remaining)
                local.print_errors = list(errors)
                local.refused["bootstrap"] = FakeCompleted(5, "", "Bootstrap failed: 5")
                installer, warning = self.restore_warning(local)
                self.assertIn("was not loaded again (Bootstrap failed: 5)", warning)
                self.assertIn(expected, warning)
                self.assert_commands(warning, "bootstrap")
                self.assertIn(str(installer.paths.target_plist), warning)

    def test_a_failed_enable_is_reported_and_leads_the_commands(self):
        local = StoppingLaunchd(0, 0)
        local.refused["enable"] = DeploymentError("launchctl timed out")
        local.refused["bootstrap"] = FakeCompleted(5, "", "Bootstrap failed: 5")
        _installer, warning = self.restore_warning(local)
        self.assertIn("still disabled (launchctl timed out)", warning)
        self.assert_commands(warning, "enable", "bootstrap")

    def test_a_successful_restore_is_silent(self):
        local = StoppingLaunchd(0, 0)
        _installer, warning = self.restore_warning(local)
        self.assertEqual(local.verbs(), ["enable", "bootstrap"])
        self.assertEqual(warning, "")


if __name__ == "__main__":
    unittest.main()
