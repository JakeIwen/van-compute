"""Stopping the Mac worker: launchd kills it if its jobs take too long to stop."""
import contextlib
import io
import subprocess
import sys
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from unittest import mock

from van_compute import worker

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


if __name__ == "__main__":
    unittest.main()
