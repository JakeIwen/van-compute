"""Stopping the Mac worker: launchd kills it if its jobs take too long to stop."""
import contextlib
import io
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from unittest import mock

from van_compute import worker
from pi.tests.compute.test_van_compute_worker_zombie_group import (
    RecordingRemote, wait_until,
)
from pi.tests.compute.van_compute_test_fixtures import worker_config

# Only a safety net: nothing below waits this long unless a slot is stuck.
STUCK_SECONDS = 30


def clear_process_table():
    worker._PROCESS_TABLE_GROUPS = {}
    worker._PROCESS_TABLE_SAMPLED_AT = 0.0
    worker._PROCESS_TABLE_BLIND_SINCE = None
    worker._PROCESS_TABLE_TIMEOUTS = 0
    worker._PROCESS_TABLE_RETRY_AT = 0.0
    worker._PROCESS_TABLE_TIMEOUT_ERROR = ""


class CountedLock:
    """A lock that tells when a given number of callers hold or await it."""

    def __init__(self, expected):
        self.expected = expected
        self.arrivals = 0
        self.all_arrived = threading.Event()
        self._count = threading.Lock()
        self._lock = threading.Lock()

    def __enter__(self):
        with self._count:
            self.arrivals += 1
            if self.arrivals == self.expected:
                self.all_arrived.set()
        self._lock.acquire()

    def __exit__(self, *_exc):
        self._lock.release()


class StopDuringProcessTableSamplingTests(unittest.TestCase):
    def setUp(self):
        clear_process_table()
        self.addCleanup(clear_process_table)

    def start_job(self):
        process = subprocess.Popen(
            [sys.executable, "-c", "import time; time.sleep(60)"],
            start_new_session=True,
        )

        def discard():
            if process.returncode is None:
                process.kill()
                process.wait()

        self.addCleanup(discard)
        return process

    def test_no_sample_starts_once_a_stop_is_requested(self):
        # Every slot is past its own stop check and in the sampling queue when
        # the stop comes, during the first slot's `ps`.
        stop = threading.Event()
        queue = CountedLock(worker.SCHEDULER_SLOTS)
        samples = []

        def ps(*_args, **_kwargs):
            samples.append(stop.is_set())
            self.assertTrue(queue.all_arrived.wait(STUCK_SECONDS), "slots never queued")
            stop.set()
            return subprocess.CompletedProcess([], 0, "", "")

        def supervise(process):
            return worker.wait_for_analysis_process(
                process, timeout=STUCK_SECONDS, stop_event=stop,
                maximum_memory=1 << 40, maximum_processes=64,
            )

        jobs = [self.start_job() for _ in range(worker.SCHEDULER_SLOTS)]
        with mock.patch.object(worker, "_PROCESS_TABLE_LOCK", queue), \
                mock.patch.object(worker.subprocess, "run", side_effect=ps), \
                contextlib.redirect_stderr(io.StringIO()), \
                ThreadPoolExecutor(worker.SCHEDULER_SLOTS) as slots:
            outcomes = list(slots.map(supervise, jobs))

        self.assertEqual(samples, [False], "a sample started after the stop")
        for outcome in outcomes:
            # Anything but a plain interruption would be published as a failure.
            self.assertTrue(outcome.interrupted)
            self.assertIsNone(outcome.resource_limit)
            self.assertIsNone(outcome.resource_monitor_error)

    def test_a_stop_during_a_long_ps_outage_is_still_an_interruption(self):
        # Past the blind limit the reading itself raises, which fails the job.
        now = time.monotonic()
        worker._PROCESS_TABLE_BLIND_SINCE = now - worker.PROCESS_TABLE_BLIND_LIMIT - 1
        worker._PROCESS_TABLE_TIMEOUTS = 9
        worker._PROCESS_TABLE_RETRY_AT = now + STUCK_SECONDS
        with self.assertRaises(worker.WorkerError):
            worker.process_group_resources(101)
        self.assertEqual(worker.process_group_resources(101, lambda: True), (0, 0))


MAX_RESULT_BYTES = 64 * 1024

# Each stream fits the limit, which is also the per-file limit; both together
# do not.
OVER_LIMIT_JOB = f"""
import pathlib, sys, time
for stream in (sys.stdout, sys.stderr):
    stream.write("x" * {MAX_RESULT_BYTES * 3 // 4})
    stream.flush()
pathlib.Path(READY).touch()
time.sleep(SECONDS)
"""


class OverLimitOutputTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.base = Path(temporary.name).resolve()
        self.ready = self.base / "ready"
        self.remote = RecordingRemote()
        self.scrubbed_bytes = []  # size of the whole result at each scrub

    def scrub(self, result_root, **keywords):
        self.scrubbed_bytes.append(
            sum(path.stat().st_size for path in result_root.rglob("*") if path.is_file())
        )
        self.real_scrub(result_root, **keywords)

    real_scrub = staticmethod(worker.scrub_private_paths)

    def run_job(self, *, seconds, stop):
        tool = self.base / "source" / "tools" / "can_capture_summary.py"
        tool.parent.mkdir(parents=True)
        tool.write_text(
            OVER_LIMIT_JOB.replace("READY", repr(str(self.ready)))
            .replace("SECONDS", str(seconds)),
            encoding="utf-8",
        )
        capture = self.base / "capture.log"
        capture.write_text("capture", encoding="utf-8")
        manifest = {
            "id": "20260722T120000Z-0000000b",
            "task": "can-capture-summary",
            "lease_token": "d" * 32,
            "sources": [],
            "inputs": [{"value": None}],
            "arguments": [],
        }
        with mock.patch.object(
            worker, "prepare_job",
            return_value=(self.base / "source", [capture], [None]),
        ), mock.patch.object(
            worker, "process_group_resources", return_value=(0, 1)
        ), mock.patch.object(
            worker, "scrub_private_paths", self.scrub
        ), contextlib.redirect_stderr(io.StringIO()):
            worker.run_claimed_job(
                worker_config(
                    work_root=self.base / "work", max_result_bytes=MAX_RESULT_BYTES
                ),
                self.remote, manifest, stop,
            )

    def test_a_stopped_job_over_the_limit_stays_resumable(self):
        stop = threading.Event()

        def stop_when_ready():
            wait_until(self.ready.exists)
            stop.set()

        stopper = threading.Thread(target=stop_when_ready)
        stopper.start()
        self.addCleanup(stopper.join)
        with self.assertRaises(worker.WorkerShutdown):
            self.run_job(seconds=STUCK_SECONDS, stop=stop)
        # Neither an upload nor a finish: the lease stays with this slot.
        self.assertEqual((self.remote.uploads, self.remote.finished), ({}, []))
        # A scrub reads whole files, and nothing bounded this output.
        self.assertEqual(self.scrubbed_bytes, [])

    def test_a_finished_job_over_the_limit_is_published_as_failed(self):
        self.run_job(seconds=0, stop=threading.Event())
        self.assertEqual(self.remote.finished, [70])
        execution = json.loads(self.remote.uploads["execution.json"])
        self.assertIn("total result limit", execution["worker_error"])
        # Only the small failure record that replaced the output was read: a
        # later check also rejects the size, but after the scrub.
        self.assertTrue(self.scrubbed_bytes)
        self.assertLess(max(self.scrubbed_bytes), MAX_RESULT_BYTES)


if __name__ == "__main__":
    unittest.main()
