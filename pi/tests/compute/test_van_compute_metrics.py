import json
from pathlib import Path
import tempfile
import unittest
from unittest import mock

from van_compute import metrics, protocol
from pi.tests.compute.van_compute_metrics_support import MetricsHarness


class ComputeMetricsTests(MetricsHarness, unittest.TestCase):
    def test_metrics_worker_protocol_version_matches_queue_protocol(self):
        self.assertEqual(
            metrics.WORKER_PROTOCOL_VERSION,
            protocol.WORKER_PROTOCOL_VERSION,
        )
        self.assertEqual(metrics.TASK_NAME_RE.pattern, protocol._NAME_RE.pattern)

    def test_aggregates_worker_resources_and_current_queue(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory) / "compute"
            self.write_json(
                root / "workers" / "m4mac.json",
                {
                    "worker": "m4mac",
                    "seen_at": "2026-07-22T01:59:50+00:00",
                    "protocol_version": protocol.WORKER_PROTOCOL_VERSION,
                    "slots_total": 10,
                    "slots_busy": 3,
                },
            )
            done = root / "done" / "20260722T015900Z-1234abcd"
            self.write_json(
                done / "manifest.json",
                {
                    "id": done.name,
                    "task": "can-capture-summary",
                    "state": "done",
                    "worker": "m4mac",
                    "exit_code": 0,
                    "submitted_at": "2026-07-22T01:58:50+00:00",
                    "started_at": "2026-07-22T01:59:00+00:00",
                    "finished_at": "2026-07-22T01:59:05+00:00",
                    "inputs": [{"size": 10_000}],
                    "sources": [{"size": 1_000}],
                    "results": [{"size": 2_000}],
                },
            )
            self.write_json(
                done / "result" / "execution.json",
                {
                    "duration_seconds": 4.0,
                    "resource_usage": {
                        "cpu_seconds": 6.0,
                        "average_cpu_percent": 150.0,
                        "peak_rss_bytes": 256 * 1024 * 1024,
                        "peak_process_group_rss_bytes": 300 * 1024 * 1024,
                    },
                },
            )
            queued = root / "queued" / "20260722T015950Z-8765abcd"
            self.write_json(
                queued / "manifest.json",
                {
                    "id": queued.name,
                    "task": "can-field-finder",
                    "state": "queued",
                    "submitted_at": "2026-07-22T01:59:50+00:00",
                    "inputs": [{"size": 20_000}],
                },
            )
            self.write_json(
                root / "missed" / "20260722T005200Z-tests.json",
                {
                    "id": "20260722T005200Z-tests",
                    "recorded_at": "2026-07-22T00:52:00+00:00",
                    "profile": "repo-test",
                    "label": "Full repository tests",
                    "reason": "unsupported",
                    "duration_seconds": 20.0,
                    "cpu_seconds": 32.5,
                    "peak_rss_bytes": 128 * 1024 * 1024,
                    "input_bytes": 3_000,
                },
            )
            self.write_json(
                root / "missed" / "20260722T005100Z-search.json",
                {
                    "id": "20260722T005100Z-search",
                    "recorded_at": "2026-07-22T00:51:00+00:00",
                    "profile": "corpus-search",
                    "label": "Search service documentation",
                    "reason": "worker-unavailable",
                    "duration_seconds": 5.5,
                    "cpu_seconds": 4.0,
                    "peak_rss_bytes": 32 * 1024 * 1024,
                    "input_bytes": 7_000,
                },
            )
            # Bad records and unsafe filesystem entries are ignored rather than
            # making the read-only dashboard endpoint unavailable.
            (root / "missed" / "bad.json").write_text("{", encoding="utf-8")
            (root / "missed" / "link.json").symlink_to(
                root / "missed" / "20260722T005200Z-tests.json"
            )

            report = metrics.ComputeMetricsReader(root, clock=lambda: self.NOW).report(168)

        self.assertTrue(report["status"]["available"])
        self.assertEqual(report["status"]["queued"], 1)
        self.assertEqual(report["status"]["slots_total"], 10)
        self.assertEqual(report["status"]["slots_busy"], 3)
        self.assertEqual(report["status"]["slots_available"], 7)
        self.assertEqual(report["status"]["workers"][0]["slots_total"], 10)
        self.assertEqual(
            report["status"]["workers"][0]["protocol_version"],
            protocol.WORKER_PROTOCOL_VERSION,
        )
        self.assertEqual(report["summary"]["jobs"], 1)
        self.assertEqual(report["summary"]["telemetry_jobs"], 1)
        self.assertEqual(report["summary"]["mac_cpu_seconds"], 6.0)
        self.assertEqual(report["summary"]["mac_wall_seconds"], 4.0)
        self.assertEqual(report["summary"]["aggregate_cpu_percent"], 150.0)
        self.assertEqual(report["summary"]["peak_rss_bytes"], 300 * 1024 * 1024)
        done_job = next(job for job in report["jobs"] if job["state"] == "done")
        self.assertEqual(
            done_job["sampled_process_group_peak_rss_bytes"],
            300 * 1024 * 1024,
        )
        self.assertEqual(report["summary"]["input_bytes"], 10_000)
        self.assertEqual(report["tasks"][0]["task"], "can-capture-summary")
        self.assertEqual(report["tasks"][0]["telemetry_jobs"], 1)
        self.assertEqual([job["state"] for job in report["jobs"]], ["queued", "done"])
        local = report["eligible_local_work"]
        self.assertEqual(local["events"], 2)
        self.assertEqual(local["cpu_seconds"], 36.5)
        self.assertEqual(local["wall_seconds"], 25.5)
        self.assertEqual(local["peak_rss_bytes"], 128 * 1024 * 1024)
        self.assertEqual(local["input_bytes"], 10_000)
        self.assertEqual(
            [category["command_category"] for category in local["categories"]],
            ["repo-test", "corpus-search"],
        )
        self.assertEqual(
            [reason["reason"] for reason in local["reasons"]],
            ["unsupported", "worker-unavailable"],
        )
        self.assertIn("process-group aggregate", report["measurement_note"])
        self.assertIn("not exhaustive", report["measurement_note"])

    def test_classifies_compute_failures_from_structured_markers(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory) / "compute"
            cases = (
                ("task", 1, {}),
                ("task-code-70", 70, {}),
                ("timeout", 124, {"timed_out": True}),
                (
                    "resource",
                    137,
                    {"resource_limit": "process-group RSS exceeded the limit"},
                ),
                (
                    "worker",
                    70,
                    {"worker_error": "dataset alias is unavailable"},
                ),
                (
                    "monitor",
                    125,
                    {"resource_monitor_error": "process inspection failed"},
                ),
                ("interrupted", 143, {"interrupted": True}),
                ("malformed-timeout", 1, {"timed_out": "false"}),
            )
            job_ids = {}
            for index, (label, exit_code, execution_changes) in enumerate(cases):
                job_id = f"20260722T0159{index:02d}Z-{index:08x}"
                job_ids[label] = job_id
                self.write_completed_metric_job(
                    root,
                    job_id,
                    placement="remote",
                    analysis_seconds=2,
                    cpu_seconds=1,
                    peak_rss_bytes=1024,
                    state="failed",
                    exit_code=exit_code,
                )
                execution_path = root / "failed" / job_id / "result" / "execution.json"
                execution = json.loads(execution_path.read_text(encoding="utf-8"))
                execution.update(execution_changes)
                self.write_json(execution_path, execution)

            unknown_id = "20260722T015908Z-00000008"
            self.write_completed_metric_job(
                root,
                unknown_id,
                placement="remote",
                analysis_seconds=2,
                cpu_seconds=1,
                peak_rss_bytes=1024,
                state="failed",
                exit_code=1,
            )
            (root / "failed" / unknown_id / "result" / "execution.json").unlink()

            report = metrics.ComputeMetricsReader(
                root, clock=lambda: self.NOW
            ).report(168)

        jobs = {job["id"]: job for job in report["jobs"]}
        self.assertEqual(jobs[job_ids["task"]]["failure_classification"], "task")
        self.assertEqual(
            jobs[job_ids["task-code-70"]]["failure_classification"], "task"
        )
        self.assertEqual(
            jobs[job_ids["timeout"]]["failure_classification"], "timeout"
        )
        self.assertEqual(
            jobs[job_ids["resource"]]["failure_classification"], "resource"
        )
        for label in ("worker", "monitor", "interrupted"):
            self.assertEqual(
                jobs[job_ids[label]]["failure_classification"],
                "infrastructure",
            )
        self.assertEqual(
            jobs[job_ids["malformed-timeout"]]["failure_classification"],
            "task",
        )
        self.assertFalse(jobs[job_ids["malformed-timeout"]]["timed_out"])
        self.assertEqual(jobs[unknown_id]["failure_classification"], "unknown")
        self.assertEqual(
            jobs[job_ids["task"]]["failure_summary"],
            "Task exited with status 1",
        )

    def test_jobs_for_task_is_exact_time_bounded_and_limited(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory) / "compute"
            for index in range(55):
                self.write_completed_metric_job(
                    root,
                    f"20260722T0159{index:02d}Z-{index:08x}",
                    placement="remote",
                    analysis_seconds=2,
                    cpu_seconds=1,
                    peak_rss_bytes=1024,
                    task="repo-tests",
                )
            self.write_completed_metric_job(
                root,
                "20260722T015855Z-aaaa0001",
                placement="remote",
                analysis_seconds=2,
                cpu_seconds=1,
                peak_rss_bytes=1024,
                task="repo-tests-extra",
            )
            self.write_completed_metric_job(
                root,
                "20260722T015856Z-aaaa0002",
                placement="pi-local",
                analysis_seconds=2,
                cpu_seconds=1,
                peak_rss_bytes=1024,
                task="repo-tests",
            )
            self.write_completed_metric_job(
                root,
                "20260601T000000Z-aaaa0003",
                placement="remote",
                analysis_seconds=2,
                cpu_seconds=1,
                peak_rss_bytes=1024,
                finished_at="2026-06-01T00:00:00+00:00",
                task="repo-tests",
            )
            queued = root / "queued" / "20260722T020000Z-deadbeef"
            self.write_json(
                queued / "manifest.json",
                {
                    "id": queued.name,
                    "task": "repo-tests",
                    "state": "queued",
                    "submitted_at": "2026-07-22T02:00:00+00:00",
                },
            )
            reader = metrics.ComputeMetricsReader(root, clock=lambda: self.NOW)

            result = reader.jobs_for_task(6, "repo-tests")

        self.assertEqual(result["task"], "repo-tests")
        self.assertEqual(result["matching_jobs"], 56)
        self.assertTrue(result["truncated"])
        self.assertEqual(len(result["jobs"]), metrics.MAX_RECENT_JOBS)
        self.assertTrue(all(job["task"] == "repo-tests" for job in result["jobs"]))
        self.assertEqual(result["jobs"][0]["state"], "queued")
        serialized = json.dumps(result)
        self.assertNotIn("private-analysis.py", serialized)
        self.assertNotIn("private-capture-name.log", serialized)
        with self.assertRaises(ValueError):
            reader.jobs_for_task(7, "repo-tests")
        for invalid_task in ("", "Repo-Tests", "repo_tests", "x" * 65):
            with self.assertRaises(ValueError):
                reader.jobs_for_task(6, invalid_task)

    def test_job_details_bounds_outputs_and_rejects_unsafe_paths(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory) / "compute"
            job_id = "20260722T015900Z-deadbeef"
            self.write_completed_metric_job(
                root,
                job_id,
                placement="remote",
                analysis_seconds=2,
                cpu_seconds=1,
                peak_rss_bytes=1024,
                state="failed",
                exit_code=70,
                arguments=["private query"],
            )
            result = root / "failed" / job_id / "result"
            execution_path = result / "execution.json"
            execution = json.loads(execution_path.read_text(encoding="utf-8"))
            execution["worker_error"] = "sandbox validation failed"
            self.write_json(execution_path, execution)
            manifest_path = root / "failed" / job_id / "manifest.json"
            manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
            manifest["id"] = "20260722T015901Z-feedface"
            manifest["state"] = "done"
            self.write_json(manifest_path, manifest)
            (result / "stderr.txt").write_text(
                "worker failed safely\n", encoding="utf-8"
            )
            stdout_prefix = "not returned\n"
            stdout_tail = "x" * metrics.MAX_JOB_DETAIL_TEXT_BYTES
            (result / "stdout.txt").write_text(
                stdout_prefix + stdout_tail, encoding="utf-8"
            )
            reader = metrics.ComputeMetricsReader(root, clock=lambda: self.NOW)

            details = reader.job_details(job_id)

            self.assertEqual(
                details["job"]["failure_classification"], "infrastructure"
            )
            self.assertEqual(details["job"]["id"], job_id)
            self.assertEqual(details["job"]["state"], "failed")
            self.assertEqual(
                details["diagnostics"]["worker_error"],
                "sandbox validation failed",
            )
            self.assertEqual(details["stderr"]["excerpt"], "worker failed safely\n")
            self.assertFalse(details["stderr"]["truncated"])
            self.assertTrue(details["stdout"]["truncated"])
            self.assertEqual(
                details["stdout"]["bytes"],
                len((stdout_prefix + stdout_tail).encode()),
            )
            self.assertEqual(details["stdout"]["excerpt"], stdout_tail)
            serialized = json.dumps(details)
            self.assertNotIn("private query", serialized)
            self.assertNotIn("tools/private-analysis.py", serialized)

            external = Path(directory) / "outside.txt"
            external.write_text("must not be exposed", encoding="utf-8")
            (result / "stderr.txt").unlink()
            (result / "stderr.txt").symlink_to(external)
            unsafe = reader.job_details(job_id)
            self.assertFalse(unsafe["stderr"]["available"])
            self.assertNotIn("must not be exposed", json.dumps(unsafe))

            execution["resource_monitor_error"] = (
                "m" * (metrics.MAX_DIAGNOSTIC_TEXT + 1)
            )
            self.write_json(execution_path, execution)
            truncated = reader.job_details(job_id)
            self.assertEqual(
                len(truncated["diagnostics"]["resource_monitor_error"]),
                metrics.MAX_DIAGNOSTIC_TEXT,
            )
            self.assertTrue(
                truncated["diagnostics"]["truncated"]["resource_monitor_error"]
            )

            external_result = Path(directory) / "outside-result"
            (result / "stderr.txt").unlink()
            result.rename(external_result)
            result.symlink_to(external_result, target_is_directory=True)
            with self.assertRaises(metrics.ComputeMetricsError):
                reader.job_details(job_id)

            with self.assertRaises(ValueError):
                reader.job_details("../not-a-job")
            with self.assertRaises(FileNotFoundError):
                reader.job_details("20260722T015901Z-feedface")

    def test_current_jobs_are_not_displaced_by_newer_completion_history(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory) / "compute"
            queued = root / "queued" / "20200101T000000Z-00000001"
            self.write_json(
                queued / "manifest.json",
                {
                    "id": queued.name,
                    "task": "old-queued-job",
                    "state": "queued",
                    "submitted_at": "2020-01-01T00:00:00+00:00",
                },
            )
            for index in range(4):
                job_id = f"20260722T0159{index:02d}Z-{index:08x}"
                done = root / "done" / job_id
                self.write_json(
                    done / "manifest.json",
                    {
                        "id": job_id,
                        "task": "completed-job",
                        "state": "done",
                        "worker": "m4mac",
                        "placement": "remote",
                        "submitted_at": "2026-07-22T01:58:00+00:00",
                        "started_at": "2026-07-22T01:58:30+00:00",
                        "finished_at": f"2026-07-22T01:59:{index:02d}+00:00",
                    },
                )

            with mock.patch.object(metrics, "MAX_SCANNED_JOBS", 3):
                report = metrics.ComputeMetricsReader(
                    root, clock=lambda: self.NOW
                ).report(6)

        self.assertEqual(report["status"]["queued"], 1)
        self.assertEqual(report["summary"]["jobs"], 2)
        self.assertIn(queued.name, {job["id"] for job in report["jobs"]})
        self.assertEqual(
            {job["id"] for job in report["jobs"] if job["state"] == "done"},
            {
                "20260722T015903Z-00000003",
                "20260722T015902Z-00000002",
            },
        )

    def test_excess_current_jobs_fail_visibly_instead_of_underreporting(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory) / "compute"
            for index, state in enumerate(("queued", "running", "queued")):
                job_id = f"20260722T0159{index:02d}Z-{index:08x}"
                job = root / state / job_id
                self.write_json(
                    job / "manifest.json",
                    {
                        "id": job_id,
                        "task": "current-job",
                        "state": state,
                        "submitted_at": "2026-07-22T01:59:00+00:00",
                    },
                )

            with mock.patch.object(metrics, "MAX_SCANNED_JOBS", 2):
                with self.assertRaisesRegex(
                    metrics.ComputeMetricsError, "current compute jobs exceed"
                ):
                    metrics.ComputeMetricsReader(
                        root, clock=lambda: self.NOW
                    ).report(6)

    def test_missed_events_are_bounded_by_time_and_sanitize_display_text(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory) / "compute"
            self.write_json(
                root / "missed" / "recent.json",
                {
                    "recorded_at": "2026-07-22T00:52:00+00:00",
                    "profile": "python\nscript",
                    "label": "python\nanalysis.py",
                    "reason": "agent-choice",
                    "duration_seconds": "not-a-number",
                },
            )
            self.write_json(
                root / "missed" / "old.json",
                {
                    "recorded_at": "2026-06-01T00:00:00+00:00",
                    "profile": "repo-test",
                },
            )

            report = metrics.ComputeMetricsReader(root, clock=lambda: self.NOW).report(6)

        local = report["eligible_local_work"]
        self.assertEqual(local["events"], 1)
        self.assertEqual(local["cpu_seconds"], 0)
        self.assertEqual(local["recent"][0]["command_category"], "python script")
        self.assertEqual(local["recent"][0]["reason"], "agent-choice")
        self.assertEqual(local["recent"][0]["label"], "python analysis.py")

    def test_detailed_worker_timing_reports_active_and_transfer_phases(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory) / "compute"
            done = root / "done" / "20260722T015900Z-feedface"
            self.write_json(
                done / "manifest.json",
                {
                    "id": done.name,
                    "task": "repo-tests",
                    "state": "done",
                    "worker": "m4mac.00",
                    "placement": "remote",
                    "submitted_at": "2026-07-22T01:58:00+00:00",
                    "started_at": "2026-07-22T01:59:00+00:00",
                    "finished_at": "2026-07-22T01:59:10+00:00",
                },
            )
            self.write_json(
                done / "result" / "execution.json",
                {
                    "duration_seconds": 4.0,
                    "timing": {
                        "source_input_preparation_seconds": 0.5,
                        "analysis_seconds": 4.0,
                        "packaging_seconds": 0.25,
                        "result_upload_seconds_excluding_execution_json": 0.1,
                        "worker_attempt_active_seconds": 5.0,
                    },
                    "resource_usage": {
                        "cpu_seconds": 6.0,
                        "peak_rss_bytes": 64 * 1024 * 1024,
                    },
                },
            )

            report = metrics.ComputeMetricsReader(root, clock=lambda: self.NOW).report(6)

        job = report["jobs"][0]
        self.assertTrue(job["detailed_timing"])
        self.assertEqual(job["wall_seconds"], 5.0)
        self.assertEqual(job["analysis_seconds"], 4.0)
        self.assertEqual(job["preparation_seconds"], 0.5)
        self.assertEqual(job["packaging_seconds"], 0.25)
        self.assertEqual(job["result_upload_seconds"], 0.1)
        summary = report["summary"]
        self.assertEqual(summary["timing_jobs"], 1)
        self.assertEqual(summary["mac_wall_seconds"], 5.0)
        self.assertEqual(summary["mac_analysis_seconds"], 4.0)
        self.assertEqual(summary["mac_preparation_seconds"], 0.5)
        self.assertEqual(summary["mac_packaging_seconds"], 0.25)
        self.assertEqual(summary["mac_result_upload_seconds"], 0.1)
        self.assertEqual(summary["aggregate_cpu_percent"], 120.0)

    def test_pi_local_fallback_never_counts_as_mac_capacity_or_offload(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory) / "compute"
            self.write_json(
                root / "workers" / "vanpi-local.00.json",
                {
                    "worker": "vanpi-local.00",
                    "seen_at": "2026-07-22T01:59:50+00:00",
                    "slots_total": 99,
                    "slots_busy": 99,
                },
            )
            done = root / "done" / "20260722T015900Z-deadbeef"
            self.write_json(
                done / "manifest.json",
                {
                    "id": done.name,
                    "task": "repo-tests",
                    "state": "done",
                    "worker": "vanpi-local.00",
                    "placement": "pi-local",
                    "submitted_at": "2026-07-22T01:58:00+00:00",
                    "started_at": "2026-07-22T01:59:00+00:00",
                    "finished_at": "2026-07-22T01:59:10+00:00",
                },
            )
            self.write_json(
                done / "result" / "execution.json",
                {
                    "placement": "pi-local",
                    "duration_seconds": 10,
                    "resource_usage": {
                        "cpu_seconds": 12,
                        "peak_rss_bytes": 64 * 1024 * 1024,
                    },
                },
            )

            report = metrics.ComputeMetricsReader(root, clock=lambda: self.NOW).report(6)

        self.assertFalse(report["status"]["available"])
        self.assertIsNone(report["status"]["slots_total"])
        self.assertEqual(report["summary"]["jobs"], 0)
        self.assertEqual(report["summary"]["mac_cpu_seconds"], 0)
        self.assertEqual(report["jobs"], [])
        self.assertEqual(report["status"]["workers"][0]["placement"], "pi-local")

    def test_slot_capacity_is_unknown_without_fresh_capacity_heartbeat(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory) / "compute"
            self.write_json(
                root / "workers" / "legacy.json",
                {"worker": "legacy", "seen_at": "2026-07-22T00:53:10+00:00"},
            )

            report = metrics.ComputeMetricsReader(root, clock=lambda: self.NOW).report(6)

        self.assertIsNone(report["status"]["slots_total"])
        self.assertIsNone(report["status"]["slots_busy"])
        self.assertIsNone(report["status"]["slots_available"])

    def test_metrics_rejects_unversioned_and_incompatible_heartbeats(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory) / "compute"
            self.write_json(
                root / "workers" / "unversioned.json",
                {
                    "worker": "unversioned",
                    "seen_at": "2026-07-22T00:53:10+00:00",
                    "slots_total": 10,
                    "slots_busy": 0,
                },
            )
            self.write_json(
                root / "workers" / "incompatible.json",
                {
                    "worker": "incompatible",
                    "seen_at": "2026-07-22T00:53:10+00:00",
                    "protocol_version": protocol.WORKER_PROTOCOL_VERSION + 1,
                    "slots_total": 10,
                    "slots_busy": 0,
                },
            )
            self.write_json(
                root / "workers" / "boolean.json",
                {
                    "worker": "boolean",
                    "seen_at": "2026-07-22T00:53:10+00:00",
                    "protocol_version": True,
                },
            )
            self.write_json(
                root / "workers" / "string.json",
                {
                    "worker": "string",
                    "seen_at": "2026-07-22T00:53:10+00:00",
                    "protocol_version": str(protocol.WORKER_PROTOCOL_VERSION),
                },
            )

            report = metrics.ComputeMetricsReader(root, clock=lambda: self.NOW).report(6)

        self.assertFalse(report["status"]["available"])
        self.assertIsNone(report["status"]["slots_total"])
        workers = {worker["worker"]: worker for worker in report["status"]["workers"]}
        self.assertFalse(workers["unversioned"]["available"])
        self.assertIsNone(workers["unversioned"]["protocol_version"])
        self.assertFalse(workers["incompatible"]["available"])
        self.assertEqual(
            workers["incompatible"]["protocol_version"],
            protocol.WORKER_PROTOCOL_VERSION + 1,
        )
        self.assertFalse(workers["boolean"]["available"])
        self.assertFalse(workers["string"]["available"])

    def test_similarly_named_worker_is_remote(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory) / "compute"
            self.write_json(
                root / "workers" / "vanpi-locality.json",
                {
                    "worker": "vanpi-locality",
                    "seen_at": "2026-07-22T00:53:10+00:00",
                    "protocol_version": protocol.WORKER_PROTOCOL_VERSION,
                },
            )

            report = metrics.ComputeMetricsReader(root, clock=lambda: self.NOW).report(6)

        worker = report["status"]["workers"][0]
        self.assertEqual(worker["placement"], "remote")
        self.assertTrue(worker["available"])
        self.assertTrue(report["status"]["available"])

    def test_rejects_unbounded_time_range(self):
        with tempfile.TemporaryDirectory() as directory:
            reader = metrics.ComputeMetricsReader(directory)
            with self.assertRaisesRegex(ValueError, "6, 24, 168, or 720"):
                reader.report(999)


if __name__ == "__main__":
    unittest.main()
