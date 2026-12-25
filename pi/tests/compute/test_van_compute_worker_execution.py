import json
from pathlib import Path
import tempfile
import unittest
from unittest import mock

from van_compute import worker
from pi.tests.compute.van_compute_test_fixtures import SUMMARY_STUB


class WorkerExecutionTests(unittest.TestCase):
    def test_executes_allowlisted_task_and_captures_results(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = root / "source"
            entrypoint = source / "tools" / "can_capture_summary.py"
            entrypoint.parent.mkdir(parents=True)
            entrypoint.write_text(SUMMARY_STUB, encoding="utf-8")
            capture = root / "inputs" / "capture.log"
            capture.parent.mkdir()
            capture.write_bytes(b"123456")
            result = root / "result"
            manifest = {
                "id": "20260721T120000Z-1234abcd",
                "task": "can-capture-summary",
                "arguments": ["--snapshot"],
                "inputs": [{"value": None}],
            }
            with mock.patch.object(
                worker, "process_group_resources", return_value=(0, 1)
            ):
                exit_code, execution = worker.execute_job(
                    manifest,
                    source_root=source,
                    input_paths=[capture],
                    input_values=[None],
                    result_root=result,
                    python=worker.sys.executable,
                    timeout=30,
                    nice=0,
                    maximum_file_size=1024 * 1024,
                )
            self.assertEqual(exit_code, 0)
            self.assertFalse(execution["timed_out"])
            self.assertGreaterEqual(execution["resource_usage"]["cpu_seconds"], 0)
            self.assertGreater(execution["resource_usage"]["peak_rss_bytes"], 0)
            self.assertEqual(execution["input_bytes"], 0)
            self.assertEqual(
                json.loads((result / "summary.json").read_text(encoding="utf-8")),
                {"bytes": 6, "snapshot": True},
            )
            self.assertIn("summarized 6 bytes", (result / "stdout.txt").read_text())


if __name__ == "__main__":
    unittest.main()
