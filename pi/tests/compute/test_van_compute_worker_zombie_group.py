"""The Mac worker's outcome when macOS refuses to signal a job that just exited.

macOS answers EPERM for a process group with only unreaped (zombie) members.
Each test holds that moment open with real processes.
"""
import contextlib
import functools
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from unittest import mock

from van_compute import engine, engine_process, worker
from pi.tests.compute.van_compute_hanging_job_support import (
    TokenProcesses, group_states,
)
from pi.tests.compute.van_compute_test_fixtures import worker_config

GRACE = 0.5  # SIGTERM to SIGKILL, instead of the usual 10 s

DESCENDANT = """
import pathlib, signal, sys, time
signal.signal(signal.SIGTERM, signal.SIG_IGN)
pathlib.Path(sys.argv[1]).touch()
time.sleep(60)
"""

# The descendant's parent.  It leaves the job's group, so the SIGKILL misses it
# and the killed descendant stays a zombie until this process exits, once the
# test reports that macOS refused a signal to the group.
KEEPER = f"""
import os, pathlib, subprocess, sys, time
leader = os.getppid()
os.setpgid(0, 0)
subprocess.Popen([sys.executable, '-c', {DESCENDANT!r}, *sys.argv[1:]],
                 process_group=leader)
deadline = time.monotonic() + 60
while not pathlib.Path(sys.argv[2]).exists() and time.monotonic() < deadline:
    time.sleep(0.01)
"""

ZOMBIE_DESCENDANT_JOB = f"""
import signal, subprocess, sys, time
signal.signal(signal.SIGTERM, signal.SIG_IGN)
subprocess.Popen([sys.executable, '-c', {KEEPER!r}, READY, REFUSED, TOKEN])
time.sleep(60)
"""

# Ignores SIGTERM and exits only when the test creates the file.
EXITS_ON_REQUEST_JOB = """
import pathlib, signal, sys, time
signal.signal(signal.SIGTERM, signal.SIG_IGN)
pathlib.Path(READY).touch()
deadline = time.monotonic() + 60
while not pathlib.Path(EXIT).exists() and time.monotonic() < deadline:
    time.sleep(0.005)
"""


class RecordingRemote:
    worker = "m4mac.00"

    def __init__(self):
        self.uploads = {}
        self.finished = []

    def put_result(self, _job_id, relative, path, **_keywords):
        self.uploads[relative] = Path(path).read_bytes()

    def finish(self, _job_id, exit_code, *_args, **_keywords):
        self.finished.append(exit_code)
        return {"state": "failed" if exit_code else "done"}


def wait_until(condition, seconds=20):
    deadline = time.monotonic() + seconds
    while not condition():
        if time.monotonic() > deadline:
            raise AssertionError("the test's processes did not reach the state")
        time.sleep(0.01)


@unittest.skipUnless(
    sys.platform == "darwin",
    "macOS refuses to signal a zombie-only process group; Linux accepts it",
)
class ZombieGroupTests(TokenProcesses, unittest.TestCase):
    def setUp(self):
        self.track_processes()
        temporary = tempfile.TemporaryDirectory(prefix=self.token)
        self.addCleanup(temporary.cleanup)
        # The token in this path puts it in the job's own command line too.
        self.base = Path(temporary.name).resolve()
        self.ready = self.base / "ready"
        self.exit_request = self.base / "exit"
        self.refused = self.base / "refused"
        self.stop = threading.Event()
        self.remote = RecordingRemote()
        short_grace = mock.patch.object(
            engine, "wait_for_process",
            functools.partial(engine.wait_for_process, terminate_grace=GRACE),
        )
        short_grace.start()
        self.addCleanup(short_grace.stop)

    def run_job(self, script, *, timeout=30, resource_reader=lambda _group: (0, 1)):
        tool = self.base / "source" / "tools" / "can_capture_summary.py"
        tool.parent.mkdir(parents=True)
        for name, value in (
            ("READY", self.ready), ("EXIT", self.exit_request),
            ("REFUSED", self.refused), ("TOKEN", self.token),
        ):
            script = script.replace(name, repr(str(value)))
        tool.write_text(script, encoding="utf-8")
        capture = self.base / "capture.log"
        capture.write_text("capture", encoding="utf-8")
        manifest = {
            "id": "20260722T120000Z-0000000a",
            "task": "can-capture-summary",
            "lease_token": "c" * 32,
            "sources": [],
            "inputs": [{"value": None}],
            "arguments": [],
        }
        with mock.patch.object(
            worker, "prepare_job",
            return_value=(self.base / "source", [capture], [None]),
        ), mock.patch.object(
            worker, "process_group_resources",
            lambda group, _should_stop: resource_reader(group),
        ), contextlib.redirect_stderr(io.StringIO()):
            worker.run_claimed_job(
                worker_config(work_root=self.base / "work", timeout=timeout),
                self.remote, manifest, self.stop,
            )

    @contextlib.contextmanager
    def zombie_held_until_refusal(self):
        """Release the zombie only once macOS has refused a real signal to it."""
        real_killpg = os.killpg

        def killpg(group, sent):
            try:
                real_killpg(group, sent)
            except PermissionError:
                if sent != 0:  # not just an existence probe
                    self.refused.touch()
                raise

        with mock.patch.object(os, "killpg", killpg):
            yield
        self.assertTrue(self.refused.exists(), "macOS never refused a signal")

    def stop_when_ready(self):
        def watch():
            wait_until(self.ready.exists)
            self.stop.set()

        thread = threading.Thread(target=watch)
        thread.start()
        self.addCleanup(thread.join)

    def exit_leader(self, group):
        """Let the job exit by itself and return once it is an unreaped zombie."""
        self.exit_request.touch()
        wait_until(
            lambda: all(state.startswith("Z") for state in group_states(group))
        )

    def assert_job_left_resumable(self):
        # Neither an upload nor a finish: the lease stays with this slot.
        self.assertEqual(self.remote.uploads, {})
        self.assertEqual(self.remote.finished, [])

    def published_execution(self):
        return json.loads(self.remote.uploads["execution.json"])

    def test_shutdown_with_a_zombie_descendant_leaves_the_job_resumable(self):
        self.stop_when_ready()
        with self.zombie_held_until_refusal(), self.assertRaises(
            worker.WorkerShutdown
        ):
            self.run_job(ZOMBIE_DESCENDANT_JOB)
        self.assert_job_left_resumable()

    def test_timeout_with_a_zombie_descendant_is_published_as_a_timeout(self):
        # The timeout starts once the descendant runs.
        real_wait = engine.wait_for_process

        def wait(process, **keywords):
            wait_until(self.ready.exists)
            return real_wait(process, **keywords)

        with self.zombie_held_until_refusal(), mock.patch.object(
            engine, "wait_for_process", wait
        ):
            self.run_job(ZOMBIE_DESCENDANT_JOB, timeout=1)
        self.assertEqual(self.remote.finished, [124])
        execution = self.published_execution()
        self.assertTrue(execution["timed_out"])
        self.assertNotIn("worker_error", execution)

    def test_shutdown_when_the_leader_exits_just_before_sigkill(self):
        self.stop_when_ready()
        real_poll = worker._wait4_nohang

        def poll(process):
            completed = real_poll(process)
            if completed is None and self.stop.is_set() and self.terminated:
                # The last poll of the grace saw a live leader; it exits now.
                self.exit_leader(process.pid)
                time.sleep(GRACE)
                self.terminated = False
            return completed

        self.terminated = False
        real_killpg = os.killpg

        def killpg(group, sent):
            real_killpg(group, sent)
            self.terminated = True

        with mock.patch.object(worker, "_wait4_nohang", poll), mock.patch.object(
            os, "killpg", killpg
        ), self.assertRaises(worker.WorkerShutdown):
            self.run_job(EXITS_ON_REQUEST_JOB)
        self.assert_job_left_resumable()

    def test_memory_limit_keeps_its_reason_when_the_leader_exits_meanwhile(self):
        def resource_reader(group):
            wait_until(self.ready.exists)
            self.exit_leader(group)  # while `ps` is sampling
            return 2**60, 1

        self.run_job(EXITS_ON_REQUEST_JOB, resource_reader=resource_reader)
        self.assertEqual(self.remote.finished, [137])
        execution = self.published_execution()
        self.assertIn("RSS exceeded", execution["resource_limit"])
        self.assertNotIn("worker_error", execution)

    def test_a_live_leader_that_cannot_be_signalled_raises_within_the_bound(self):
        for label, usage, grace in (("shutdown", 0, GRACE), ("limit", 2**60, 0)):
            with self.subTest(label):
                process = subprocess.Popen(
                    [sys.executable, "-c", "import time; time.sleep(30)", self.token],
                    start_new_session=True,
                )
                self.addCleanup(process.wait)
                self.addCleanup(process.kill)
                self.stop.set()
                if usage:
                    self.stop.clear()
                started = time.monotonic()
                with mock.patch.object(
                    os, "killpg", side_effect=PermissionError(1, "not permitted")
                ), self.assertRaisesRegex(worker.WorkerError, "cannot be killed"):
                    worker.wait_for_analysis_process(
                        process, timeout=30, stop_event=self.stop,
                        maximum_memory=1024, maximum_processes=10,
                        resource_reader=lambda _group, usage=usage: (usage, 1),
                    )
                elapsed = time.monotonic() - started
                self.assertIsNone(process.poll(), "the leader was not live")
                bound = grace + engine_process.DEFAULT_KILL_GRACE
                self.assertGreaterEqual(elapsed, bound)
                # Slack for a loaded machine, well short of the leader's 30 s.
                self.assertLess(elapsed, bound + 10)


if __name__ == "__main__":
    unittest.main()
