import argparse
from contextlib import redirect_stderr, redirect_stdout
from io import BytesIO
from io import StringIO
import json
from pathlib import Path
import re
import tarfile
import tempfile
import unittest
from unittest import mock

from van_compute import queue, config, protocol
from pi.tests.compute.van_compute_test_fixtures import SUMMARY_STUB


class QueueLifecycleTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        base = Path(self.temporary.name)
        self.source_root = base / "obd-things"
        self.queue_root = self.source_root / "tmp" / "compute"
        tools = self.source_root / "tools"
        tools.mkdir(parents=True)
        (tools / "can_capture_summary.py").write_text(SUMMARY_STUB, encoding="utf-8")
        self.capture = self.source_root / "tmp" / "captures" / "drive.log"
        self.capture.parent.mkdir(parents=True)
        self.capture.write_bytes(b"first capture bytes\n")

    def tearDown(self):
        self.temporary.cleanup()

    def submit(self):
        args = argparse.Namespace(
            root=self.queue_root,
            source_root=self.source_root,
            task="can-capture-summary",
            argument=["--snapshot"],
            input=[str(self.capture)],
            input_value=None,
        )
        return queue.submit_job(args)

    def test_submit_claim_stream_and_finish(self):
        submitted = self.submit()
        job_id = submitted["id"]
        self.assertEqual(submitted["state"], "queued")
        source_copy = self.queue_root / "queued" / job_id / "source" / "tools" / "can_capture_summary.py"
        self.assertEqual(source_copy.read_text(encoding="utf-8"), SUMMARY_STUB)

        claimed = queue.worker_claim(queue.safe_root(self.queue_root), "m4mac")
        self.assertEqual(claimed["id"], job_id)
        self.assertEqual(claimed["state"], "running")
        self.assertEqual(claimed["placement"], "remote")
        self.assertEqual(claimed["attempt"], 1)
        self.assertRegex(claimed["lease_token"], r"[0-9a-f]{32}")
        lease_token = claimed["lease_token"]

        # Appending after submission is safe: the stream remains bounded to the
        # original byte length recorded in the manifest.
        with self.capture.open("ab") as handle:
            handle.write(b"later bytes")
        streamed = BytesIO()
        queue.stream_bounded_input(claimed, 0, streamed, lease_token)
        self.assertEqual(streamed.getvalue(), b"first capture bytes\n")

        uploaded = queue.put_result(
            queue.safe_root(self.queue_root),
            job_id,
            "m4mac",
            "stdout.txt",
            BytesIO(b"ok\n"),
            lease_token,
        )
        self.assertEqual(uploaded["size"], 3)
        finished = queue.worker_finish(
            queue.safe_root(self.queue_root),
            job_id,
            "m4mac",
            0,
            ["stdout.txt"],
            lease_token,
        )
        self.assertEqual(finished["state"], "done")
        self.assertNotIn("lease_token", finished)
        self.assertFalse((self.queue_root / "running" / job_id).exists())
        self.assertEqual(
            (self.queue_root / "done" / job_id / "result" / "stdout.txt").read_bytes(),
            b"ok\n",
        )
        downloaded = BytesIO()
        queue.stream_result(queue.safe_root(self.queue_root), job_id, "stdout.txt", downloaded)
        self.assertEqual(downloaded.getvalue(), b"ok\n")

    def test_claim_resumes_worker_job_after_interruption(self):
        submitted = self.submit()
        root = queue.safe_root(self.queue_root)
        first = queue.worker_claim(root, "m4mac")
        second = queue.worker_claim(root, "m4mac")
        self.assertEqual(first["id"], submitted["id"])
        self.assertEqual(second["id"], submitted["id"])
        self.assertIn("resumed_at", second)
        self.assertEqual(second["lease_token"], first["lease_token"])
        self.assertEqual(second["attempt"], first["attempt"])

    def test_remote_claim_crash_before_move_leaves_job_reclaimable(self):
        submitted = self.submit()
        root = queue.safe_root(self.queue_root)
        source = root / "queued" / submitted["id"]
        destination = root / "running" / submitted["id"]
        original_replace = queue.os.replace

        def interrupt_job_move(old, new):
            if Path(old) == source and Path(new) == destination:
                raise OSError("simulated interruption before job move")
            return original_replace(old, new)

        with mock.patch.object(queue.os, "replace", side_effect=interrupt_job_move):
            with self.assertRaisesRegex(OSError, "simulated interruption"):
                queue.worker_claim(root, "m4mac.00")

        interrupted = queue.load_json(source / "manifest.json")
        self.assertEqual(interrupted["state"], "running")
        self.assertEqual(interrupted["worker"], "m4mac.00")
        self.assertFalse(destination.exists())

        reclaimed = queue.worker_claim(root, "m4mac.01")
        self.assertEqual(reclaimed["id"], submitted["id"])
        self.assertEqual(reclaimed["worker"], "m4mac.01")
        self.assertNotEqual(reclaimed["lease_token"], interrupted["lease_token"])
        self.assertTrue(destination.is_dir())

    def test_queue_maintenance_blocks_claims_until_owner_exits(self):
        submitted = self.submit()
        root = queue.safe_root(self.queue_root)
        entered = queue.set_maintenance(root, "m4mac-installer", True)

        self.assertTrue(entered["active"])
        self.assertIsNone(queue.worker_claim(root, "m4mac.00"))
        self.assertTrue((root / "queued" / submitted["id"]).is_dir())
        with self.assertRaisesRegex(queue.QueueError, "maintenance"):
            self.submit()
        with self.assertRaisesRegex(queue.QueueError, "belongs to"):
            queue.set_maintenance(root, "other-installer", False)

        queue.set_maintenance(root, "m4mac-installer", False)
        claimed = queue.worker_claim(root, "m4mac.00")
        self.assertEqual(claimed["id"], submitted["id"])

    def test_claim_lease_rejects_missing_wrong_or_stale_owners(self):
        submitted = self.submit()
        root = queue.safe_root(self.queue_root)
        claimed = queue.worker_claim(root, "m4mac.00")
        token = claimed["lease_token"]
        wrong = "0" * 32 if token != "0" * 32 else "1" * 32

        with self.assertRaisesRegex(queue.QueueError, "required"):
            queue.require_running_job(root, submitted["id"], "m4mac.00")
        with self.assertRaisesRegex(
            queue.QueueError, "does not own|different worker"
        ):
            queue.require_running_job(root, submitted["id"], "m4mac.00", wrong)
        with self.assertRaisesRegex(queue.QueueError, "required"):
            queue.stream_bounded_input(claimed, 0, BytesIO())
        running, manifest = queue.require_running_job(
            root, submitted["id"], "m4mac.00", token
        )
        self.assertEqual(running.name, submitted["id"])
        self.assertEqual(manifest["lease_token"], token)

    def test_consumer_cli_redacts_lease_but_worker_claim_keeps_it(self):
        submitted = self.submit()
        root = queue.safe_root(self.queue_root)
        claimed = queue.worker_claim(root, "m4mac.00")

        for command in (
            ["status", submitted["id"]],
            ["list"],
            ["wait", submitted["id"], "--timeout", "0"],
        ):
            with self.subTest(command=command), redirect_stdout(StringIO()) as output:
                result = queue.main(["--root", str(root), *command])
                self.assertEqual(result, 0)
                self.assertNotIn("lease_token", output.getvalue())

        with redirect_stdout(StringIO()) as output:
            result = queue.main(
                [
                    "--root",
                    str(root),
                    "worker",
                    "claim",
                    "--worker",
                    "m4mac.00",
                    "--protocol-version",
                    str(protocol.WORKER_PROTOCOL_VERSION),
                ]
            )
        self.assertEqual(result, 0)
        worker_payload = json.loads(output.getvalue())
        self.assertEqual(
            worker_payload["job"]["lease_token"], claimed["lease_token"]
        )

    def test_input_prefix_edit_after_submission_is_rejected(self):
        submitted = self.submit()
        root = queue.safe_root(self.queue_root)
        claimed = queue.worker_claim(root, "m4mac.00")
        original = self.capture.read_bytes()
        self.capture.write_bytes(b"X" * len(original))

        with self.assertRaisesRegex(queue.QueueError, "prefix changed"):
            queue.stream_bounded_input(
                claimed,
                0,
                BytesIO(),
                claimed["lease_token"],
            )

        self.assertEqual(submitted["id"], claimed["id"])

    def test_stale_upload_cannot_pollute_reassigned_attempt(self):
        submitted = self.submit()
        root = queue.safe_root(self.queue_root)
        claimed = queue.worker_claim(root, "m4mac.00")

        class ReassigningStream(BytesIO):
            reassigned = None

            def read(stream_self, size=-1):
                if stream_self.reassigned is None:
                    with queue.queue_lock(root):
                        running = root / "running" / submitted["id"]
                        manifest = queue.load_json(running / "manifest.json")
                        manifest.update({"state": "queued", "requeued_at": queue.utc_now()})
                        for field in ("worker", "lease_token", "placement", "started_at"):
                            manifest.pop(field, None)
                        queue.atomic_json(running / "manifest.json", manifest)
                        running.replace(root / "queued" / submitted["id"])
                    stream_self.reassigned = queue.worker_claim(root, "m4mac.01")
                return super().read(size)

        stream = ReassigningStream(b"stale result\n")
        with self.assertRaisesRegex(
            queue.QueueError, "does not own|different worker"
        ):
            queue.put_result(
                root,
                submitted["id"],
                "m4mac.00",
                "stdout.txt",
                stream,
                claimed["lease_token"],
            )

        destination = root / "running" / submitted["id"] / "result" / "stdout.txt"
        self.assertFalse(destination.exists())
        self.assertEqual(stream.reassigned["worker"], "m4mac.01")
        self.assertFalse(any((root / "uploads").iterdir()))

    def test_result_upload_rejects_symlinked_result_root(self):
        submitted = self.submit()
        root = queue.safe_root(self.queue_root)
        claimed = queue.worker_claim(root, "m4mac.00")
        victim = Path(self.temporary.name) / "victim-results"
        victim.mkdir()
        result_root = root / "running" / submitted["id"] / "result"
        result_root.symlink_to(victim, target_is_directory=True)

        with self.assertRaisesRegex(queue.QueueError, "not a real directory"):
            queue.put_result(
                root,
                submitted["id"],
                "m4mac.00",
                "stdout.txt",
                BytesIO(b"must not escape\n"),
                claimed["lease_token"],
            )

        self.assertEqual(list(victim.iterdir()), [])
        self.assertFalse(any((root / "uploads").iterdir()))

    def test_old_tokenless_running_jobs_remain_compatible(self):
        submitted = self.submit()
        root = queue.safe_root(self.queue_root)
        queue.worker_claim(root, "legacy-worker")
        running = root / "running" / submitted["id"]
        manifest = queue.load_json(running / "manifest.json")
        manifest.pop("lease_token")
        queue.atomic_json(running / "manifest.json", manifest)

        queue.require_running_job(root, submitted["id"], "legacy-worker")
        queue.put_result(
            root,
            submitted["id"],
            "legacy-worker",
            "stdout.txt",
            BytesIO(b"legacy\n"),
        )
        finished = queue.worker_finish(
            root,
            submitted["id"],
            "legacy-worker",
            0,
            ["stdout.txt"],
        )

        self.assertEqual(finished["state"], "done")
        self.assertNotIn("lease_token", finished)

    def test_resuming_old_tokenless_job_issues_new_lease(self):
        submitted = self.submit()
        root = queue.safe_root(self.queue_root)
        first = queue.worker_claim(root, "legacy-worker")
        running = root / "running" / submitted["id"]
        manifest = queue.load_json(running / "manifest.json")
        manifest.pop("lease_token")
        queue.atomic_json(running / "manifest.json", manifest)

        resumed = queue.worker_claim(root, "legacy-worker")

        self.assertRegex(resumed["lease_token"], r"[0-9a-f]{32}")
        self.assertEqual(resumed["attempt"], first["attempt"])

    def test_source_bundle_is_normalized_verified_uncompressed_tar(self):
        submitted = self.submit()
        root = queue.safe_root(self.queue_root)
        claimed = queue.worker_claim(root, "m4mac.00")
        archive = BytesIO()

        queue.stream_source_bundle(
            root / "running" / submitted["id"],
            claimed,
            archive,
            claimed["lease_token"],
        )

        self.assertNotEqual(archive.getvalue()[:2], b"\x1f\x8b")
        archive.seek(0)
        with tarfile.open(fileobj=archive, mode="r:") as bundle:
            members = bundle.getmembers()
            self.assertEqual(
                [member.name for member in members],
                ["tools/can_capture_summary.py"],
            )
            member = members[0]
            self.assertTrue(member.isfile())
            self.assertEqual(member.uid, 0)
            self.assertEqual(member.gid, 0)
            self.assertEqual(member.uname, "")
            self.assertEqual(member.gname, "")
            self.assertEqual(member.mtime, 0)
            self.assertEqual(member.mode, 0o600)
            extracted = bundle.extractfile(member)
            self.assertIsNotNone(extracted)
            self.assertEqual(extracted.read().decode(), SUMMARY_STUB)

    def test_source_bundle_refuses_replaced_symlink(self):
        submitted = self.submit()
        root = queue.safe_root(self.queue_root)
        claimed = queue.worker_claim(root, "m4mac.00")
        source = (
            root
            / "running"
            / submitted["id"]
            / "source"
            / "tools"
            / "can_capture_summary.py"
        )
        source.unlink()
        source.symlink_to(self.capture)

        with self.assertRaisesRegex(queue.QueueError, "declared regular file"):
            queue.stream_source_bundle(
                root / "running" / submitted["id"],
                claimed,
                BytesIO(),
                claimed["lease_token"],
            )

    def test_input_stream_refuses_symlink_replacement(self):
        self.submit()
        root = queue.safe_root(self.queue_root)
        claimed = queue.worker_claim(root, "m4mac.00")
        replacement = self.source_root / "tmp" / "captures" / "replacement.log"
        replacement.write_bytes(b"first capture bytes\n")
        self.capture.unlink()
        self.capture.symlink_to(replacement)

        with self.assertRaisesRegex(queue.QueueError, "safely open input"):
            queue.stream_bounded_input(
                claimed,
                0,
                BytesIO(),
                claimed["lease_token"],
            )

    def test_concurrent_slots_claim_distinct_jobs_and_resume_only_their_own(self):
        first_submitted = self.submit()
        second_submitted = self.submit()
        root = queue.safe_root(self.queue_root)

        slot_zero = queue.worker_claim(root, "m4mac.00")
        slot_one = queue.worker_claim(root, "m4mac.01")
        slot_zero_resumed = queue.worker_claim(root, "m4mac.00")

        self.assertEqual(
            {slot_zero["id"], slot_one["id"]},
            {first_submitted["id"], second_submitted["id"]},
        )
        self.assertNotEqual(slot_zero["id"], slot_one["id"])
        self.assertEqual(slot_zero_resumed["id"], slot_zero["id"])
        self.assertEqual(slot_zero_resumed["worker"], "m4mac.00")
        self.assertNotEqual(slot_zero["lease_token"], slot_one["lease_token"])

    def test_new_claim_increments_attempt_and_records_pi_local_placement(self):
        submitted = self.submit()
        root = queue.safe_root(self.queue_root)
        queued = root / "queued" / submitted["id"]
        manifest = queue.load_json(queued / "manifest.json")
        manifest["attempt"] = 4
        queue.atomic_json(queued / "manifest.json", manifest)

        claimed = queue.worker_claim(root, "vanpi-local.00", placement="pi-local")

        self.assertEqual(claimed["attempt"], 5)
        self.assertEqual(claimed["placement"], "pi-local")
        self.assertTrue(re.fullmatch(r"[0-9a-f]{32}", claimed["lease_token"]))

    def test_repo_task_submission_embeds_execution_and_snapshots_policy(self):
        tests = self.source_root / "tests"
        tests.mkdir()
        (tests / "test_offline.py").write_text("def test_ok(): assert True\n", encoding="utf-8")
        declaration = {
            "schema_version": 1,
            "tasks": [
                {
                    "name": "repo-tests",
                    "profile": "repo-test",
                    "source_paths": ["tests"],
                    "minimum_inputs": 0,
                    "maximum_inputs": 0,
                    "argv": ["-q", "tests", "{arguments}"],
                    "outputs": [],
                }
            ],
        }
        (self.source_root / protocol.REPO_MANIFEST).write_text(
            json.dumps(declaration), encoding="utf-8"
        )
        args = argparse.Namespace(
            root=self.queue_root,
            source_root=self.source_root,
            task="repo-tests",
            argument=["-k", "ok.{0,2}"],
            input=[],
            input_value=None,
        )

        submitted = queue.submit_job(args)
        queued = self.queue_root / "queued" / submitted["id"]

        self.assertEqual(submitted["execution"]["profile"], "repo-test")
        self.assertEqual(submitted["arguments"], ["-k", "ok.{0,2}"])
        self.assertEqual(
            json.loads((queued / "source" / protocol.REPO_MANIFEST).read_text()),
            declaration,
        )
        self.assertTrue((queued / "source" / "tests" / "test_offline.py").is_file())
        self.assertEqual(
            [
                item["path"]
                for item in submitted["sources"]
                if item["path"] == protocol.REPO_MANIFEST
            ],
            [protocol.REPO_MANIFEST],
        )

    def test_source_snapshot_file_limit_fails_atomically(self):
        (self.source_root / "tools" / "second.py").write_text(
            "print('second')\n", encoding="utf-8"
        )
        declaration = {
            "schema_version": 1,
            "tasks": [
                {
                    "name": "repo-tests",
                    "profile": "repo-test",
                    "source_paths": ["tools"],
                    "minimum_inputs": 0,
                    "maximum_inputs": 0,
                    "argv": ["-q"],
                    "outputs": [],
                }
            ],
        }
        (self.source_root / protocol.REPO_MANIFEST).write_text(
            json.dumps(declaration), encoding="utf-8"
        )
        args = argparse.Namespace(
            root=self.queue_root,
            source_root=self.source_root,
            task="repo-tests",
            argument=[],
            input=[],
            input_value=None,
        )
        original_limit = queue.MAX_SNAPSHOT_FILES
        queue.MAX_SNAPSHOT_FILES = 2
        try:
            with self.assertRaisesRegex(queue.QueueError, "file total limit"):
                queue.submit_job(args)
        finally:
            queue.MAX_SNAPSHOT_FILES = original_limit

        self.assertEqual(list((self.queue_root / "queued").iterdir()), [])

    def test_source_snapshot_byte_limit_fails_atomically(self):
        args = argparse.Namespace(
            root=self.queue_root,
            source_root=self.source_root,
            task="can-capture-summary",
            argument=[],
            input=[str(self.capture)],
            input_value=None,
        )
        original_limit = queue.MAX_SNAPSHOT_BYTES
        queue.MAX_SNAPSHOT_BYTES = len(SUMMARY_STUB.encode()) - 1
        try:
            with self.assertRaisesRegex(queue.QueueError, "byte total limit"):
                queue.submit_job(args)
        finally:
            queue.MAX_SNAPSHOT_BYTES = original_limit

        self.assertEqual(list((self.queue_root / "queued").iterdir()), [])

    def test_missed_offload_events_are_bounded_and_do_not_follow_symlinks(self):
        root = queue.safe_root(self.queue_root)
        original_limit = queue.MAX_MISSED_EVENTS
        queue.MAX_MISSED_EVENTS = 2
        try:
            for index in range(3):
                args = config.MissedOffloadRecord(
                    profile="repo-test",
                    label=f"test run {index}",
                    reason="worker-unavailable",
                    duration_seconds=10.0 + index,
                    cpu_seconds=20.0 + index,
                    peak_rss_bytes=1000 + index,
                    input_bytes=2000 + index,
                )
                queue.record_missed_offload(root, args)
            target = root / "missed" / "not-an-event.json"
            target.write_text("{}", encoding="utf-8")
            link = root / "missed" / "20200101T000000Z-deadbeef.json"
            link.symlink_to(target)
            queue.record_missed_offload(root, args)
        finally:
            queue.MAX_MISSED_EVENTS = original_limit

        events = [
            path
            for path in (root / "missed").glob("*.json")
            if path.name not in {target.name, link.name}
        ]
        self.assertEqual(len(events), 2)
        self.assertTrue(link.is_symlink())
        payload = json.loads(events[-1].read_text(encoding="utf-8"))
        self.assertEqual(payload["reason"], "worker-unavailable")
        self.assertIn("cpu_seconds", payload)

    def test_queue_refuses_symlinked_missed_event_directory(self):
        root = Path(self.temporary.name) / "unsafe-compute"
        outside = Path(self.temporary.name) / "outside-events"
        root.mkdir()
        outside.mkdir()
        (root / "missed").symlink_to(outside, target_is_directory=True)

        with self.assertRaisesRegex(queue.QueueError, "not a real directory"):
            queue.safe_root(root)

    def test_coordinator_heartbeat_reports_validated_slot_capacity(self):
        root = queue.safe_root(self.queue_root)

        heartbeat = queue.worker_heartbeat(root, "m4mac", slots_total=10, slots_busy=3)

        self.assertEqual(
            heartbeat["protocol_version"], protocol.WORKER_PROTOCOL_VERSION
        )
        self.assertEqual(heartbeat["slots_total"], 10)
        self.assertEqual(heartbeat["slots_busy"], 3)
        with self.assertRaisesRegex(queue.QueueError, "supplied together"):
            queue.worker_heartbeat(root, "m4mac", slots_total=10)
        with self.assertRaisesRegex(queue.QueueError, "0 <="):
            queue.worker_heartbeat(root, "m4mac", slots_total=10, slots_busy=11)

    def test_incompatible_worker_cannot_refresh_or_claim(self):
        submitted = self.submit()
        root = queue.safe_root(self.queue_root)
        heartbeat = queue.worker_heartbeat(root, "m4mac.00")
        heartbeat_path = root / "workers" / "m4mac.00.json"
        incompatible = protocol.WORKER_PROTOCOL_VERSION + 1

        with self.assertRaisesRegex(queue.QueueError, "incompatible worker protocol"):
            queue.worker_heartbeat(
                root,
                "m4mac.00",
                protocol_version=incompatible,
            )
        self.assertEqual(queue.load_json(heartbeat_path), heartbeat)

        with self.assertRaisesRegex(queue.QueueError, "incompatible worker protocol"):
            queue.worker_claim(
                root,
                "m4mac.00",
                protocol_version=incompatible,
            )
        self.assertTrue((root / "queued" / submitted["id"]).is_dir())
        self.assertFalse((root / "running" / submitted["id"]).exists())
        self.assertEqual(queue.load_json(heartbeat_path), heartbeat)

    def test_worker_cli_requires_protocol_version(self):
        root = queue.safe_root(self.queue_root)
        with redirect_stderr(StringIO()), self.assertRaises(SystemExit) as raised:
            queue.main(
                [
                    "--root",
                    str(root),
                    "worker",
                    "heartbeat",
                    "--worker",
                    "legacy-worker",
                ]
            )
        self.assertEqual(raised.exception.code, 2)
        self.assertFalse((root / "workers" / "legacy-worker.json").exists())

    def test_available_marks_incompatible_heartbeats_unavailable(self):
        root = queue.safe_root(self.queue_root)
        incompatible_versions = (
            None,
            True,
            str(protocol.WORKER_PROTOCOL_VERSION),
            protocol.WORKER_PROTOCOL_VERSION + 1,
        )
        for index, incompatible in enumerate(incompatible_versions):
            worker = f"legacy-worker-{index}"
            heartbeat = queue.worker_heartbeat(root, worker)
            if incompatible is None:
                heartbeat.pop("protocol_version")
            else:
                heartbeat["protocol_version"] = incompatible
            queue.atomic_json(root / "workers" / f"{worker}.json", heartbeat)

        workers = queue.workers_available(root, 60)

        self.assertEqual(len(workers), len(incompatible_versions))
        self.assertTrue(all(not worker["available"] for worker in workers))

    def test_queue_wait_and_worker_age_reject_nonfinite_floats(self):
        submitted = self.submit()
        root = queue.safe_root(self.queue_root)

        for value in (float("nan"), float("inf"), float("-inf")):
            with self.subTest(operation="available", value=value):
                with self.assertRaisesRegex(queue.QueueError, "finite positive"):
                    queue.workers_available(root, value)
            with self.subTest(operation="wait", value=value):
                with self.assertRaisesRegex(queue.QueueError, "finite non-negative"):
                    queue.wait_for_job(root, submitted["id"], value)

    def test_cli_rejects_nonfinite_wait_before_submitting(self):
        stdout = StringIO()
        stderr = StringIO()
        with redirect_stdout(stdout), redirect_stderr(stderr):
            result = queue.main(
                [
                    "--root",
                    str(self.queue_root),
                    "submit",
                    "can-capture-summary",
                    "--source-root",
                    str(self.source_root),
                    "--input",
                    str(self.capture),
                    "--arg=--snapshot",
                    "--wait",
                    "nan",
                ]
            )

        self.assertEqual(result, 2)
        self.assertIn("finite non-negative", stderr.getvalue())
        self.assertEqual(list((self.queue_root / "queued").iterdir()), [])

    def test_cli_rejects_nonfinite_worker_max_age(self):
        with redirect_stdout(StringIO()), redirect_stderr(StringIO()) as stderr:
            result = queue.main(
                [
                    "--root",
                    str(self.queue_root),
                    "available",
                    "--max-age",
                    "inf",
                ]
            )

        self.assertEqual(result, 2)
        self.assertIn("finite positive", stderr.getvalue())

    def test_submission_accepts_regular_input_outside_source_root(self):
        outside = Path(self.temporary.name) / "outside.log"
        outside.write_text("private", encoding="utf-8")
        args = argparse.Namespace(
            root=self.queue_root,
            source_root=self.source_root,
            task="can-capture-summary",
            argument=[],
            input=[str(outside)],
            input_value=None,
        )
        submitted = queue.submit_job(args)
        claimed = queue.worker_claim(queue.safe_root(self.queue_root), "m4mac.00")
        streamed = BytesIO()
        queue.stream_bounded_input(
            claimed,
            0,
            streamed,
            claimed["lease_token"],
        )

        self.assertEqual(submitted["inputs"][0]["remote_path"], str(outside.resolve()))
        self.assertEqual(streamed.getvalue(), b"private")

    def test_linux_opened_fd_verification_rejects_ancestor_escape(self):
        source_root = self.source_root.resolve()
        outside = Path(self.temporary.name) / "outside.log"
        outside.write_text("private", encoding="utf-8")
        original_readlink = queue.os.readlink

        def escaped_proc_target(path, *args, **kwargs):
            if str(path).startswith("/proc/self/fd/"):
                return str(outside)
            return original_readlink(path, *args, **kwargs)

        with mock.patch.object(queue.sys, "platform", "linux"), mock.patch.object(
            queue.os, "readlink", side_effect=escaped_proc_target
        ):
            with self.assertRaisesRegex(queue.QueueError, "does not match requested path"):
                queue.input_record(str(self.capture), None, 0)

            destination = Path(self.temporary.name) / "source-copy.py"
            with self.assertRaisesRegex(queue.QueueError, "escaped source root"):
                queue.copy_source_file(
                    self.source_root / "tools" / "can_capture_summary.py",
                    destination,
                    source_root=source_root,
                    maximum_bytes=queue.MAX_SNAPSHOT_BYTES,
                )
            self.assertFalse(destination.exists())

    def test_linux_opened_fd_verification_fails_closed_without_proc(self):
        original_readlink = queue.os.readlink

        def missing_proc(path, *args, **kwargs):
            if str(path).startswith("/proc/self/fd/"):
                raise OSError("proc unavailable")
            return original_readlink(path, *args, **kwargs)

        with mock.patch.object(queue.sys, "platform", "linux"), mock.patch.object(
            queue.os, "readlink", side_effect=missing_proc
        ):
            with self.assertRaisesRegex(queue.QueueError, "cannot verify opened input"):
                queue.input_record(str(self.capture), None, 0)


if __name__ == "__main__":
    unittest.main()
