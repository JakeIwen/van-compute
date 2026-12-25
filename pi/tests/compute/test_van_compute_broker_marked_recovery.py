import collections
import contextlib
import dataclasses
import datetime as dt
import errno
import functools
from io import StringIO
import json
import os
from pathlib import Path
import secrets
import subprocess
import sys
import time
import unittest
from unittest import mock

from van_compute import (
    broker, job_cleanup_marker, pi_cleanup_hold, pi_marked_recovery, queue,
    task_cache,
)
from van_compute.can_activity import CanProbe
from van_compute.pi_health_monitor import HealthMonitor

from pi.tests.compute.test_van_compute_pi_health import (
    FakeClock, FixedRates, host_readers,
)
from pi.tests.compute.van_compute_hanging_job_support import (
    QUIET, HangingJobHarness,
)


class MarkedRecoveryTests(HangingJobHarness, unittest.TestCase):
    # -- a marked job found by a restarted broker -------------------------------

    def previous_group(self):
        leader = subprocess.Popen(
            [sys.executable, "-c",
             "import subprocess; subprocess.Popen(['sleep', '30'])"],
            start_new_session=True,
        )
        leader.wait()
        self.addCleanup(self.kill_group, leader.pid)
        return leader.pid

    def marked_job_with_cache(self, group, boot_id="boot-1", group_start=None):
        self.args.task_cache_root = Path(self.temporary.name) / "caches"
        request = task_cache.CacheRequest("ns", "entry")
        store = task_cache.TaskCacheStore(self.args.task_cache_root, 10**9)
        with store.use(request) as path:
            (path / "late-write").write_text("x")
        submitted = self.submit()
        manifest, reason = broker.claim_local_job(
            self.root, grace_seconds=0, remote_max_age=45,
            eligibility=broker.local_eligibility,
        )
        self.assertIsNotNone(manifest, reason)
        job_cleanup_marker.mark_cleanup_unconfirmed(
            self.root, submitted["id"], manifest["lease_token"],
            worker=broker.LOCAL_WORKER, now=dt.datetime.now(dt.timezone.utc),
            group=group, boot_id=boot_id, group_start=group_start,
        )
        later = self.submit()
        return submitted, later, store, request

    def restart(self, request, hold_overrides=None, **keywords):
        options = {"log": self.hold_log.append}
        options.update(hold_overrides or {})
        with mock.patch.object(
            broker.task_cache, "request_for_manifest", lambda _m: request
        ), mock.patch.object(broker, "read_boot_id", lambda: "boot-1"), mock.patch.object(
            broker, "CleanupHold",
            functools.partial(pi_cleanup_hold.CleanupHold, **options),
        ):
            return self.run_with(lambda _dir=None: QUIET, **keywords)

    def test_a_restart_holds_the_old_group_discards_its_cache_then_fails_the_job(self):
        self.hold_log = []
        group = self.previous_group()
        submitted, later, store, request = self.marked_job_with_cache(group)
        self.assertTrue(store.path(request).is_dir())
        result = self.restart(request)
        self.assertEqual(result["action"], "executed")
        self.assertFalse(result["ok"])
        self.assertTrue(any(l.get("group") == group for l in self.hold_log))
        with self.assertRaises(ProcessLookupError):
            os.killpg(group, 0)
        self.assertFalse(store.path(request).exists(), "cache entry discarded")
        self.assertTrue((self.root / "failed" / submitted["id"]).is_dir())
        # The next job was not claimed in the same run.
        self.assertTrue((self.root / "queued" / later["id"]).is_dir())

    def test_a_marked_job_is_handled_even_when_the_health_gate_would_defer(self):
        self.hold_log = []
        group = self.previous_group()
        submitted, later, store, request = self.marked_job_with_cache(group)

        def unreadable():
            raise broker.HealthProbeError("no counters")

        result = self.restart(request, health_reader=unreadable)
        self.assertEqual(result["action"], "executed")
        self.assertTrue((self.root / "failed" / submitted["id"]).is_dir())

    def test_a_marked_job_is_recovered_before_the_staging_capacity_check(self):
        self.hold_log = []
        group = self.previous_group()
        submitted, later, store, request = self.marked_job_with_cache(group)
        Usage = collections.namedtuple("Usage", "total used free")
        space = {"free": 0}
        observed = []

        def sleep(_seconds):
            # While waiting for space the old group is already gone and the
            # cache entry discarded; nothing is published yet.
            if not any(l.get("phase") == "failure-publication" for l in self.hold_log):
                time.sleep(0.05)  # still holding the old group
                return
            observed.append((
                self.group_alive(group),
                store.path(request).exists(),
                (self.root / "failed" / submitted["id"]).exists(),
                (self.root / "queued" / later["id"]).is_dir(),
            ))
            space["free"] = 10**12

        with mock.patch.object(
            broker.shutil, "disk_usage",
            lambda _path: Usage(10**12, 0, space["free"]),
        ):
            result = self.restart(request, {"sleep": sleep})
        self.assertEqual(result["action"], "executed")
        self.assertFalse(result["ok"])
        self.assertTrue(observed)
        self.assertEqual(observed[0], (False, False, False, True))
        phases = [line.get("phase") for line in self.hold_log]
        self.assertIn("failure-publication", phases)
        self.assertTrue(any(line.get("group") == group for line in self.hold_log))
        self.assertTrue((self.root / "failed" / submitted["id"]).is_dir())
        self.assertTrue((self.root / "queued" / later["id"]).is_dir())

    @staticmethod
    def group_alive(group):
        try:
            os.killpg(group, 0)
            return True
        except ProcessLookupError:
            return False
        except PermissionError:
            return True

    def test_a_missing_boot_id_holds_the_old_group_instead_of_assuming_a_reboot(self):
        self.hold_log = []
        group = self.previous_group()
        submitted, later, store, request = self.marked_job_with_cache(
            group, boot_id=None
        )
        result = self.restart(request)
        self.assertEqual(result["action"], "executed")
        self.assertFalse(self.group_alive(group), "the group was held and killed")
        self.assertTrue(any(l.get("group") == group for l in self.hold_log))
        self.assertTrue((self.root / "failed" / submitted["id"]).is_dir())

    def test_an_unreadable_current_boot_id_holds_the_old_group(self):
        self.hold_log = []
        group = self.previous_group()
        submitted, later, store, request = self.marked_job_with_cache(group)
        with mock.patch.object(pi_marked_recovery, "read_group_start", lambda _g: None):
            with mock.patch.object(broker, "read_boot_id", lambda: None):
                result = self.restart(request)
        self.assertEqual(result["action"], "executed")
        self.assertFalse(self.group_alive(group))

    def test_a_group_id_reused_by_another_process_is_left_alone(self):
        self.hold_log = []
        stranger = self.previous_group()  # stands for someone else's group
        submitted, later, store, request = self.marked_job_with_cache(
            stranger, group_start="100"
        )
        with mock.patch.object(
            pi_marked_recovery, "read_group_start", lambda _g: "999"
        ):
            result = self.restart(request)
        self.assertEqual(result["action"], "executed")
        self.assertTrue(self.group_alive(stranger), "an unrelated group was killed")
        self.assertFalse(any(l.get("group") == stranger for l in self.hold_log))
        self.assertFalse(store.path(request).exists())
        self.assertTrue((self.root / "failed" / submitted["id"]).is_dir())

    def test_the_marker_records_the_leader_start_time_and_clear_removes_it(self):
        submitted = self.submit()
        manifest, _ = broker.claim_local_job(
            self.root, grace_seconds=0, remote_max_age=45,
            eligibility=broker.local_eligibility,
        )
        job_cleanup_marker.mark_cleanup_unconfirmed(
            self.root, submitted["id"], manifest["lease_token"],
            worker=broker.LOCAL_WORKER, now=dt.datetime.now(dt.timezone.utc),
            group=7, boot_id="boot-1", group_start="123",
        )
        running = self.root / "running" / submitted["id"] / "manifest.json"
        self.assertEqual(queue.load_json(running)["cleanup_group_start"], "123")
        job_cleanup_marker.clear_cleanup_unconfirmed(
            self.root, submitted["id"], manifest["lease_token"],
            worker=broker.LOCAL_WORKER,
        )
        self.assertNotIn("cleanup_group_start", queue.load_json(running))

    def test_a_full_disk_cannot_stop_a_marked_job_being_claimed_for_recovery(self):
        submitted = self.claim_and_mark(True)

        def enospc(path, payload, *args, **kwargs):
            raise OSError(errno.ENOSPC, "No space left on device")

        with mock.patch.object(queue, "atomic_json", enospc):
            manifest, reason = broker.claim_local_job(
                self.root, grace_seconds=0, remote_max_age=45,
                eligibility=broker.local_eligibility,
            )
        self.assertIsNotNone(manifest, reason)
        self.assertEqual(manifest["id"], submitted["id"])
        self.assertTrue(manifest["cleanup_unconfirmed"])

    def test_a_full_disk_does_not_stop_resuming_an_unmarked_running_job(self):
        self.claim_and_mark(False)

        def enospc(path, payload, *args, **kwargs):
            raise OSError(errno.ENOSPC, "No space left on device")

        with mock.patch.object(queue, "atomic_json", enospc):
            manifest, reason = broker.claim_local_job(
                self.root, grace_seconds=0, remote_max_age=45,
                eligibility=broker.local_eligibility,
            )
        self.assertIsNotNone(manifest, reason)

    def test_the_old_group_is_held_even_when_the_resume_write_fails(self):
        self.hold_log = []
        group = self.previous_group()
        submitted, later, store, request = self.marked_job_with_cache(group)

        def enospc(path, payload, *args, **kwargs):
            raise OSError(errno.ENOSPC, "No space left on device")

        with mock.patch.object(queue, "atomic_json", enospc):
            manifest, reason = broker.claim_local_job(
                self.root, grace_seconds=0, remote_max_age=45,
                eligibility=broker.local_eligibility,
            )
        self.assertIsNotNone(manifest, reason)
        self.restart(request)  # recovery proper, once writes work again
        self.assertFalse(self.group_alive(group))

    def test_a_reboot_skips_the_hold_but_still_discards_the_cache(self):
        self.hold_log = []

        def no_hold(_seconds):
            raise AssertionError("held a group from a previous boot")

        submitted, later, store, request = self.marked_job_with_cache(
            4242, boot_id="boot-0"
        )
        with mock.patch.object(broker, "_process_group_exists", lambda _g: True):
            result = self.restart(request, {"sleep": no_hold})
        self.assertEqual(result["action"], "executed")
        self.assertFalse(store.path(request).exists())
        self.assertTrue((self.root / "failed" / submitted["id"]).is_dir())

    def test_a_stop_while_holding_the_old_group_changes_nothing_else(self):
        self.hold_log = []
        submitted, later, store, request = self.marked_job_with_cache(4242)
        stopping = {"on": False}

        def sleep(_seconds):
            stopping["on"] = True

        with mock.patch.object(broker, "_process_group_exists", lambda _g: True):
            with self.assertRaises(broker.TerminationUnconfirmed):
                self.restart(
                    request, {"sleep": sleep}, should_stop=lambda: stopping["on"]
                )
        self.assertTrue((self.root / "running" / submitted["id"]).is_dir())
        self.assertTrue((self.root / "queued" / later["id"]).is_dir())
        self.assertFalse((self.root / "failed" / submitted["id"]).exists())
        self.assertTrue(store.path(request).is_dir(), "cache kept while unconfirmed")

    def test_once_recovers_a_marked_job_even_while_can_is_active(self):
        self.hold_log = []
        group = self.previous_group()
        submitted, later, store, request = self.marked_job_with_cache(group)
        held = CanProbe(True, ("active-diagnostics-can0.lock",), None)
        clock = FakeClock()
        factory = lambda lock_dir, **startup: HealthMonitor(
            lock_dir, probe=lambda _d=None: held, sampler=FixedRates(),
            clock=clock, sleep=clock.sleep, **startup,
        )
        config = dataclasses.replace(
            self.args, once=True, can_quiet_seconds=60.0,
            task_cache_root=self.args.task_cache_root,
        )
        output = StringIO()
        with host_readers(), mock.patch.object(
            broker, "_validate_args", return_value=config
        ), mock.patch.object(broker, "HealthMonitor", factory), mock.patch.object(
            broker.task_cache, "request_for_manifest", lambda _m: request
        ), mock.patch.object(
            broker, "read_boot_id", lambda: "boot-1"
        ), mock.patch.object(
            broker, "_start_task_cache"
        ), contextlib.redirect_stdout(output):
            code = broker.main(["--root", str(self.root), "--once"])
        self.assertEqual(code, 0, output.getvalue())
        self.assertFalse(self.group_alive(group))
        self.assertFalse(store.path(request).exists())
        self.assertTrue((self.root / "failed" / submitted["id"]).is_dir())
        self.assertEqual(clock.sleeps, [], "no quiet wait before recovery")
        self.assertTrue((self.root / "queued" / later["id"]).is_dir())

    def test_serve_exits_cleanly_when_a_stop_ends_a_cleanup_hold(self):
        with mock.patch.object(
            broker, "run_once", side_effect=broker.TerminationUnconfirmed("stopped")
        ):
            broker.serve(self.args, mock.Mock())  # returns instead of raising

    def claim_and_mark(self, marked):
        submitted = self.submit() if not marked else self.submit_hanging()
        manifest, reason = broker.claim_local_job(
            self.root, grace_seconds=0, remote_max_age=45,
            eligibility=broker.local_eligibility,
        )
        self.assertIsNotNone(manifest, reason)
        if marked:
            job_cleanup_marker.mark_cleanup_unconfirmed(
                self.root, submitted["id"], manifest["lease_token"],
                worker=broker.LOCAL_WORKER, now=dt.datetime.now(dt.timezone.utc),
                group=1, boot_id=None,
            )
        return submitted

    def test_a_marked_job_is_failed_on_resume_without_running_again(self):
        submitted = self.claim_and_mark(True)
        with mock.patch.object(broker, "_process_group_exists", lambda _g: False):
            result = self.run_with(lambda _dir=None: QUIET)
        self.assertEqual(result["action"], "executed")
        self.assertFalse(result["ok"])
        self.assertEqual(self.hang_pids(), [], "the job was run again")
        self.assertTrue((self.root / "failed" / submitted["id"]).is_dir())
        self.assertIn("previous broker instance", json.dumps(result))

    def test_an_unmarked_running_job_still_resumes(self):
        self.claim_and_mark(False)
        result = self.run_with(lambda _dir=None: QUIET)
        self.assertEqual(result["action"], "executed")
        self.assertTrue(result["ok"], result)

    def test_marker_needs_the_exact_lease_token(self):
        submitted = self.submit()
        broker.claim_local_job(
            self.root, grace_seconds=0, remote_max_age=45,
            eligibility=broker.local_eligibility,
        )
        with self.assertRaises(queue.QueueError):
            job_cleanup_marker.mark_cleanup_unconfirmed(
                self.root, submitted["id"], secrets.token_hex(16),
                worker=broker.LOCAL_WORKER, now=dt.datetime.now(dt.timezone.utc),
                group=1, boot_id=None,
            )


if __name__ == "__main__":
    unittest.main()
