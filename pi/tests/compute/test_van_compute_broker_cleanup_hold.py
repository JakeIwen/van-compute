import contextlib
import dataclasses
import fcntl
import functools
from io import StringIO
import os
from pathlib import Path
import signal
import subprocess
import sys
import time
import unittest
from unittest import mock

from van_compute import (
    broker, engine_process, job_cleanup_marker, pi_cleanup_hold, queue,
)
from van_compute.pi_can_stop import StopLatch
from van_compute.pi_health_monitor import HealthMonitor

from pi.tests.compute.test_van_compute_pi_health import (
    FakeClock, FixedRates, host_readers,
)
from pi.tests.compute.van_compute_hanging_job_support import (
    FIRST, QUIET, HangingJobHarness,
)


class CleanupHoldBrokerTests(HangingJobHarness, unittest.TestCase):
    def failing_wait_with_scope_events(self, events):
        """Patch the wait to crash once the job runs, and record cache-scope exit."""
        real_job_cache = broker.task_cache.job_cache

        class Scope:
            def __enter__(self):
                return self

            def __exit__(self, *_exc):
                events.append("scope-exit")

        def recording_job_cache(*arguments, **keywords):
            directory, _scope = real_job_cache(*arguments, **keywords)
            return directory, Scope()

        def failing_wait(process, **_keywords):
            deadline = time.monotonic() + 5
            while len(self.hang_pids()) < 2 and time.monotonic() < deadline:
                time.sleep(0.02)
            self.seen_pids = self.hang_pids()
            raise broker.BrokerError("watchdog crashed")

        return (
            mock.patch.object(broker.task_cache, "job_cache", recording_job_cache),
            mock.patch.object(broker, "_wait_for_process", failing_wait),
        )

    def test_cleanup_confirms_the_group_is_gone_before_the_cache_is_released(self):
        self.submit_hanging()
        events = []
        answers = iter([True, True, False])

        def group_exists(group):
            answer = next(answers, False)
            events.append(f"exists:{answer}")
            return answer

        cache, wait = self.failing_wait_with_scope_events(events)
        with cache, wait, mock.patch.object(
            broker, "_process_group_exists", group_exists
        ):
            result = self.run_with(lambda _dir=None: QUIET)
        self.assertEqual(result["action"], "executed")
        self.assertFalse(result["ok"])
        self.assertEqual(
            events, ["exists:True", "exists:True", "exists:False", "scope-exit"]
        )
        self.assert_gone(self.seen_pids)

    def hold_scenario(
        self, group_alive_for_sleeps, stop_at_sleep=None, **hold_overrides
    ):
        """Run a job whose wait crashes, with a cleanup the group survives for a
        while.  Returns (result_or_exception, observations taken during holds)."""
        submitted = self.submit_hanging()
        lock_path = Path(self.temporary.name) / "cache.lock"
        events, seen = [], []
        sleeps = {"count": 0}
        stopping = {"on": False}

        class LockScope:
            def __enter__(inner):
                inner.handle = lock_path.open("w")
                fcntl.flock(inner.handle, fcntl.LOCK_SH)

            def __exit__(inner, *_exc):
                events.append("scope-exit")
                inner.handle.close()

        real_job_cache = broker.task_cache.job_cache

        def locking_job_cache(*arguments, **keywords):
            directory, _scope = real_job_cache(*arguments, **keywords)
            return directory, LockScope()

        def failing_wait(process, **_keywords):
            deadline = time.monotonic() + 5
            while len(self.hang_pids()) < 2 and time.monotonic() < deadline:
                time.sleep(0.02)
            self.seen_pids = self.hang_pids()
            raise broker.BrokerError("watchdog crashed")

        fake_time = {"now": 0.0}

        def hold_sleep(seconds):
            fake_time["now"] += seconds
            sleeps["count"] += 1
            probe = lock_path.open("w")
            try:
                fcntl.flock(probe, fcntl.LOCK_EX | fcntl.LOCK_NB)
                other_holder_got_the_lock = True
            except BlockingIOError:
                other_holder_got_the_lock = False
            finally:
                probe.close()
            running = self.root / "running" / submitted["id"]
            recorded = queue.load_json(running / "manifest.json")
            seen.append({
                "sleep": sleeps["count"],
                "group": recorded.get("cleanup_group"),
                "boot": recorded.get("cleanup_boot_id"),
                "other_holder_got_the_lock": other_holder_got_the_lock,
                "work_dirs": len(list(self.work.iterdir())),
                "marker": queue.load_json(running / "manifest.json").get(
                    "cleanup_unconfirmed"
                ),
                "failed": (self.root / "failed" / submitted["id"]).exists(),
            })
            if stop_at_sleep is not None and sleeps["count"] >= stop_at_sleep:
                stopping["on"] = True

        def group_exists(_group):
            if stop_at_sleep is not None:
                return True
            return sleeps["count"] < group_alive_for_sleeps

        hold_options = {
            "sleep": hold_sleep, "log": lambda _line: None,
            "clock": lambda: fake_time["now"],
        }
        hold_options.update(hold_overrides)
        hold = functools.partial(pi_cleanup_hold.CleanupHold, **hold_options)
        patches = [
            mock.patch.object(broker.task_cache, "job_cache", locking_job_cache),
            mock.patch.object(broker, "_wait_for_process", failing_wait),
            mock.patch.object(broker, "_process_group_exists", group_exists),
            mock.patch.object(broker, "CleanupHold", hold),
            mock.patch.object(broker, "read_boot_id", lambda: "boot-1"),
        ]
        with contextlib.ExitStack() as stack:
            for patch in patches:
                stack.enter_context(patch)
            try:
                outcome = self.run_with(
                    lambda _dir=None: QUIET, should_stop=lambda: stopping["on"]
                )
            except broker.TerminationUnconfirmed as exc:
                outcome = exc
        return submitted, outcome, seen, events

    def test_a_group_that_will_not_die_is_held_with_cache_lock_and_work_dir(self):
        submitted, result, seen, events = self.hold_scenario(group_alive_for_sleeps=FIRST + 3)
        self.assertGreaterEqual(len(seen), FIRST + 3)
        for observation in seen:
            self.assertFalse(observation["other_holder_got_the_lock"])
            self.assertEqual(observation["work_dirs"], 1)
            self.assertFalse(observation["failed"])
            if observation["sleep"] > FIRST:  # past the non-blocking first attempt
                self.assertIsNotNone(observation["marker"])
                self.assertEqual(observation["boot"], "boot-1")
                self.assertIsInstance(observation["group"], int)
        # Once confirmed gone, the original error takes the normal failure path.
        self.assertEqual(result["action"], "executed")
        self.assertFalse(result["ok"])
        self.assertEqual(events, ["scope-exit"])
        self.assertTrue((self.root / "failed" / submitted["id"]).is_dir())
        self.assertNotIn(
            "cleanup_unconfirmed",
            queue.load_json(self.root / "failed" / submitted["id"] / "manifest.json"),
        )
        self.assertNotIn(
            job_cleanup_marker.REASON,
            [
                entry.get("reason")
                for entry in queue.load_json(
                    self.root / "failed" / submitted["id"] / "manifest.json"
                ).get("attempt_history", [])
            ],
        )
        self.assert_gone(self.seen_pids)

    def test_a_failing_kill_and_reap_goes_to_the_hold_not_to_publication(self):
        def failing_reap(_process):
            raise PermissionError("denied")

        submitted, result, seen, _events = self.hold_scenario(
            group_alive_for_sleeps=FIRST + 2, reap=failing_reap
        )
        self.assertGreaterEqual(len(seen), FIRST + 2)
        self.assertFalse(any(item["failed"] for item in seen))
        self.assertFalse(any(item["other_holder_got_the_lock"] for item in seen))
        self.assertEqual(result["action"], "executed")
        self.assertTrue((self.root / "failed" / submitted["id"]).is_dir())
        # The faked "gone" answer ended the hold before the kill landed, so the
        # unreaped leader is still a zombie; reap it before checking.
        for pid in self.seen_pids:
            try:
                os.waitpid(pid, 0)
            except ChildProcessError:
                pass
        self.assert_gone(self.seen_pids)

    def test_a_stop_during_the_hold_publishes_and_requeues_nothing(self):
        submitted, error, seen, events = self.hold_scenario(
            group_alive_for_sleeps=0, stop_at_sleep=FIRST + 2
        )
        self.assertIsInstance(error, broker.TerminationUnconfirmed)
        self.assertEqual(events, ["scope-exit"])
        running = self.root / "running" / submitted["id"]
        self.assertTrue(running.is_dir())
        self.assertFalse((self.root / "queued" / submitted["id"]).exists())
        self.assertFalse((self.root / "failed" / submitted["id"]).exists())
        manifest = queue.load_json(running / "manifest.json")
        self.assertIsNotNone(manifest.get("cleanup_unconfirmed"))
        self.assertEqual(
            manifest["attempt_history"][-1]["reason"], job_cleanup_marker.REASON
        )

    def test_a_logger_that_raises_does_not_end_the_hold(self):
        def broken(_line):
            raise BrokenPipeError("stdout closed")

        submitted, result, seen, events = self.hold_scenario(
            group_alive_for_sleeps=FIRST + 3, log=broken
        )
        self.assertGreaterEqual(len(seen), FIRST + 3)
        self.assertFalse(any(item["other_holder_got_the_lock"] for item in seen))
        self.assertEqual(result["action"], "executed")
        self.assertEqual(events, ["scope-exit"])
        self.assert_gone(self.seen_pids)

    def test_sigint_through_once_during_a_hold_leaves_a_marker_and_publishes_nothing(self):
        submitted = self.submit_hanging()
        lock_path = Path(self.temporary.name) / "cache.lock"
        events, seen = [], []
        sleeps = {"count": 0}
        real_job_cache = broker.task_cache.job_cache

        class LockScope:
            def __enter__(inner):
                inner.handle = lock_path.open("w")
                fcntl.flock(inner.handle, fcntl.LOCK_SH)

            def __exit__(inner, *_exc):
                events.append("scope-exit")
                inner.handle.close()

        def failing_wait(process, **_keywords):
            deadline = time.monotonic() + 5
            while len(self.hang_pids()) < 2 and time.monotonic() < deadline:
                time.sleep(0.02)
            self.seen_pids = self.hang_pids()
            raise broker.BrokerError("watchdog crashed")

        def sleep(_seconds):
            sleeps["count"] += 1
            if sleeps["count"] == FIRST + 2:
                os.kill(os.getpid(), signal.SIGINT)
            probe = lock_path.open("w")
            try:
                fcntl.flock(probe, fcntl.LOCK_EX | fcntl.LOCK_NB)
                seen.append("lock-free")
            except BlockingIOError:
                seen.append("locked")
            finally:
                probe.close()

        fake = {"now": 0.0}

        def advance(seconds):
            fake["now"] += seconds
            sleep(seconds)

        self.addCleanup(self.kill_job_processes)
        clock = FakeClock()
        factory = lambda lock_dir, **startup: HealthMonitor(
            lock_dir, probe=lambda _d=None: QUIET, sampler=FixedRates(),
            clock=clock, sleep=clock.sleep, **startup,
        )
        config = dataclasses.replace(
            self.args, once=True, can_quiet_seconds=0.0,
            health_thresholds=dataclasses.replace(
                self.args.health_thresholds, can_quiet_seconds=0.0
            ),
        )
        before = signal.getsignal(signal.SIGINT)
        error = StringIO()
        with host_readers(), mock.patch.object(
            broker, "_validate_args", return_value=config
        ), mock.patch.object(broker, "HealthMonitor", factory), mock.patch.object(
            broker, "bubblewrap_self_test", return_value=(True, "test")
        ), mock.patch.object(
            broker, "bubblewrap_command", side_effect=self.no_sandbox
        ), mock.patch.object(
            broker.task_cache, "job_cache",
            lambda *a, **k: (real_job_cache(*a, **k)[0], LockScope()),
        ), mock.patch.object(
            broker, "_wait_for_process", failing_wait
        ), mock.patch.object(
            broker, "_process_group_exists", lambda _g: True
        ), mock.patch.object(
            broker, "CleanupHold",
            functools.partial(
                pi_cleanup_hold.CleanupHold, sleep=advance,
                clock=lambda: fake["now"], log=lambda _line: None,
            ),
        ), contextlib.redirect_stderr(error):
            code = broker.main(["--root", str(self.root)])
        self.assertEqual(code, 2)
        self.assertIn("next broker run", error.getvalue())
        self.assertEqual(signal.getsignal(signal.SIGINT), before)
        self.assertTrue(seen and all(item == "locked" for item in seen))
        self.assertEqual(events, ["scope-exit"], "released only at the stop")
        running = self.root / "running" / submitted["id"]
        self.assertIsNotNone(
            queue.load_json(running / "manifest.json").get("cleanup_unconfirmed")
        )
        self.assertFalse((self.root / "failed" / submitted["id"]).exists())
        self.assertFalse((self.root / "queued" / submitted["id"]).exists())

    def test_an_already_reaped_leader_with_running_descendants_is_still_cleaned_up(self):
        leader = subprocess.Popen(
            [
                sys.executable, "-c",
                "import subprocess; subprocess.Popen(['sleep', '30'])",
            ],
            start_new_session=True,
        )
        leader.wait()  # reaped, so kill_and_reap_group has no child to wait for
        group = leader.pid
        self.addCleanup(self.kill_group, group)
        self.assertTrue(engine_process.process_group_exists(
            group, host=engine_process.Host.PI, error_type=broker.BrokerError
        ))
        with mock.patch.object(
            broker, "_wait_for_process", side_effect=broker.BrokerError("crash")
        ), self.assertRaises(broker.BrokerError):
            broker._supervise_child(
                leader, self.args, self.work, StopLatch(lambda: False, None),
                pi_cleanup_hold.CleanupHold(
                    job="job",
                    group_exists=broker._process_group_exists,
                    service_stopping=lambda: False,
                    mark=lambda _group: None,
                    unmark=lambda: None,
                    unconfirmed_error=broker.TerminationUnconfirmed,
                ),
            )
        # Gone for good: not even a zombie answers (macOS says EPERM for those).
        with self.assertRaises(ProcessLookupError):
            os.killpg(group, 0)

    def kill_job_processes(self):
        for pid in self.seen_pids:
            try:
                os.kill(pid, 9)
                os.waitpid(pid, 0)
            except (ProcessLookupError, ChildProcessError):
                pass


if __name__ == "__main__":
    unittest.main()
