import json
from pathlib import Path
import tempfile
import unittest

from van_compute import broker, protocol, queue, worker


class ProtocolTests(unittest.TestCase):
    def test_shared_result_limit_matches_queue_worker_and_broker(self):
        self.assertEqual(queue.DEFAULT_MAX_RESULT_BYTES, protocol.MAX_RESULT_BYTES)
        self.assertEqual(worker.DEFAULT_MAX_RESULT_BYTES, protocol.MAX_RESULT_BYTES)
        self.assertEqual(broker.DEFAULT_MAX_RESULT_BYTES, protocol.MAX_RESULT_BYTES)

    def test_signal_correlate_cannot_select_capture_mode(self):
        with self.assertRaisesRegex(protocol.ProtocolError, "not allowed"):
            protocol.validate_task_arguments("signal-correlate-analyze", ["capture"])

    def test_field_finder_requires_all_or_no_input_values(self):
        with self.assertRaisesRegex(protocol.ProtocolError, "every input"):
            protocol.validate_inputs(
                "can-field-finder", [{"value": "12.5"}, {"value": None}]
            )

    def test_summary_output_path_is_worker_controlled(self):
        command = protocol.build_command(
            "can-capture-summary",
            python="/python",
            source_root=Path("/source"),
            input_paths=[Path("/input/capture.log")],
            input_values=[None],
            result_root=Path("/result"),
            arguments=["--snapshot"],
        )
        self.assertEqual(command[-2:], ["--json", "/result/summary.json"])
        self.assertNotIn("capture", command[:3])

    def test_repo_manifest_builds_shell_free_dataset_command(self):
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory)
            (source / protocol.REPO_MANIFEST).write_text(
                json.dumps(
                    {
                        "schema_version": 1,
                        "tasks": [
                            {
                                "name": "oem-search",
                                "profile": "corpus-search",
                                "source_paths": [],
                                "minimum_inputs": 0,
                                "maximum_inputs": 0,
                                "datasets": ["oem-service-docs"],
                                "argv": [
                                    "--line-number",
                                    "{arguments}",
                                    "{dataset:oem-service-docs}",
                                ],
                                "outputs": [],
                            }
                        ],
                    }
                ),
                encoding="utf-8",
            )

            task = protocol.load_repo_tasks(source)["oem-search"]
            arguments = protocol.validate_task_arguments(
                task.name, ["ignition.{0,80}relay"], task
            )
            command = protocol.build_command(
                task.name,
                python="/python",
                source_root=source,
                input_paths=[],
                input_values=[],
                result_root=Path("/result"),
                arguments=arguments,
                execution=protocol.task_execution(task),
                executables={"rg": "/opt/bin/rg"},
                datasets={"oem-service-docs": "/private/oem-readonly"},
            )

        self.assertEqual(
            command,
            [
                "/opt/bin/rg",
                "--line-number",
                "ignition.{0,80}relay",
                "/private/oem-readonly",
            ],
        )

    def test_variadic_input_slice_expands_only_trailing_inputs(self):
        task = protocol._parse_repo_task(
            {
                "name": "correlate-many",
                "profile": "can-log-batch",
                "source_paths": ["tools/correlate.py"],
                "minimum_inputs": 2,
                "maximum_inputs": 513,
                "argv": [
                    "{source:tools/correlate.py}",
                    "--wire",
                    "{input:0}",
                    "{inputs:1}",
                ],
                "outputs": [],
            },
            0,
        )
        command = protocol.build_command(
            task.name,
            python="/python",
            source_root=Path("/source"),
            input_paths=[
                Path("/inputs/wire.jsonl"),
                Path("/inputs/chunk-1.zst"),
                Path("/inputs/chunk-2.zst"),
            ],
            input_values=[None, None, None],
            result_root=Path("/result"),
            arguments=[],
            execution=protocol.task_execution(task),
        )

        self.assertEqual(
            command,
            [
                "/python",
                "/source/tools/correlate.py",
                "--wire",
                "/inputs/wire.jsonl",
                "/inputs/chunk-1.zst",
                "/inputs/chunk-2.zst",
            ],
        )

    def test_variadic_input_slice_is_bounded_by_task_cardinality(self):
        base = {
            "name": "correlate-many",
            "profile": "can-log-batch",
            "source_paths": ["tools/correlate.py"],
            "minimum_inputs": 2,
            "maximum_inputs": 3,
            "outputs": [],
        }
        for argv, message in (
            (
                ["{source:tools/correlate.py}", "{inputs:3}"],
                "exceeds the task input range",
            ),
            (
                [
                    "{source:tools/correlate.py}",
                    "{inputs}",
                    "{inputs:1}",
                ],
                "at most once",
            ),
        ):
            with self.subTest(argv=argv), self.assertRaisesRegex(
                protocol.ProtocolError, message
            ):
                protocol._parse_repo_task(dict(base, argv=argv), 0)

    def test_repo_manifest_rejects_unknown_fields_and_family_substitution(self):
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory)
            (source / protocol.REPO_MANIFEST).write_text(
                json.dumps({"schema_version": 1, "tasks": [], "command": "adb shell"}),
                encoding="utf-8",
            )
            with self.assertRaisesRegex(protocol.ProtocolError, "unknown field"):
                protocol.load_repo_tasks(source)

        with self.assertRaisesRegex(protocol.ProtocolError, "does not match"):
            protocol.validate_execution(
                {
                    "profile": "corpus-search",
                    "family": "python",
                    "argv": ["needle"],
                    "outputs": [],
                    "datasets": [],
                    "minimum_inputs": 0,
                    "maximum_inputs": 0,
                    "input_values": False,
                }
            )

    def test_source_roots_reject_repository_root_overlap_and_manifest_duplication(self):
        base = {
            "name": "repo-tests",
            "profile": "repo-test",
            "source_paths": ["tests"],
            "minimum_inputs": 0,
            "maximum_inputs": 0,
            "argv": ["-q", "tests"],
            "outputs": [],
        }
        for source_paths, message in (
            (["."], "repository root"),
            (["tools", "tools/analyze.py"], "ancestor-overlapping"),
            ([protocol.REPO_MANIFEST], "snapshotted automatically"),
        ):
            with self.subTest(source_paths=source_paths):
                with self.assertRaisesRegex(protocol.ProtocolError, message):
                    protocol._parse_repo_task(
                        dict(base, source_paths=source_paths),
                        0,
                    )

    def test_embedded_python_execution_repeats_profile_shape_validation(self):
        with self.assertRaisesRegex(protocol.ProtocolError, "Python source placeholder"):
            protocol.validate_execution(
                {
                    "profile": "python-script",
                    "family": "python",
                    "argv": ["-c", "print('escaped source policy')"],
                    "outputs": [],
                    "datasets": [],
                    "minimum_inputs": 0,
                    "maximum_inputs": 0,
                    "input_values": False,
                }
            )

    def test_dynamic_profiles_reject_command_helpers_and_path_escapes(self):
        corpus = protocol.RepoTaskDefinition(
            name="search",
            description="search",
            profile="corpus-search",
            family="rg",
            source_paths=(),
            minimum_inputs=0,
            maximum_inputs=0,
            argv=("{arguments}",),
            outputs=(),
            datasets=(),
        )
        sqlite = protocol.RepoTaskDefinition(
            name="database",
            description="database",
            profile="sqlite-readonly",
            family="sqlite3",
            source_paths=(),
            minimum_inputs=1,
            maximum_inputs=1,
            argv=("{input:0}", "{arguments}"),
            outputs=(),
            datasets=(),
        )

        with self.assertRaisesRegex(protocol.ProtocolError, "command-execution"):
            protocol.validate_task_arguments("search", ["--pre=systemctl"], corpus)
        with self.assertRaisesRegex(protocol.ProtocolError, "SELECT, WITH, or EXPLAIN"):
            protocol.validate_task_arguments("database", ["ATTACH 'other.db' AS x"], sqlite)
        with self.assertRaisesRegex(protocol.ProtocolError, "outside the staged job"):
            protocol.validate_task_arguments("search", ["--config=/tmp/rg.conf"], corpus)

    def test_sqlite_readonly_has_safe_fixed_shape_and_one_query(self):
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory)
            declaration = {
                "schema_version": 1,
                "tasks": [
                    {
                        "name": "database-query",
                        "profile": "sqlite-readonly",
                        "source_paths": [],
                        "minimum_inputs": 1,
                        "maximum_inputs": 1,
                        "argv": ["-json", "{input:0}", "{arguments}"],
                        "outputs": [],
                    }
                ],
            }
            (source / protocol.REPO_MANIFEST).write_text(
                json.dumps(declaration), encoding="utf-8"
            )
            task = protocol.load_repo_tasks(source)["database-query"]
            query = "WITH ids AS (SELECT id FROM modules) SELECT * FROM ids"
            arguments = protocol.validate_task_arguments(task.name, [query], task)
            command = protocol.build_command(
                task.name,
                python="/python",
                source_root=source,
                input_paths=[Path("/inputs/alfa.db")],
                input_values=[None],
                result_root=Path("/result"),
                arguments=arguments,
                execution=protocol.task_execution(task),
                executables={"sqlite3": "/usr/bin/sqlite3"},
            )

        self.assertEqual(
            command,
            [
                "/usr/bin/sqlite3",
                "-safe",
                "-readonly",
                "-batch",
                "-json",
                "/inputs/alfa.db",
                query,
            ],
        )
        for arguments, message in (
            (["-cmd"], "option-like"),
            (["SELECT 1", "SELECT 2"], "exactly one"),
            (["DELETE FROM modules"], "SELECT, WITH, or EXPLAIN"),
            (["SELECT 1; SELECT 2"], "exactly one SQL statement"),
        ):
            with self.subTest(arguments=arguments):
                with self.assertRaisesRegex(protocol.ProtocolError, message):
                    protocol.validate_task_arguments(task.name, arguments, task)

    def test_sqlite_manifest_options_and_dynamic_output_roots_are_strict(self):
        base = {
            "name": "database-query",
            "profile": "sqlite-readonly",
            "source_paths": [],
            "minimum_inputs": 1,
            "maximum_inputs": 1,
            "argv": ["-json", "{input:0}", "{arguments}"],
            "outputs": [],
        }
        for argv, message in (
            (["-cmd", "{input:0}", "{arguments}"], "safe output-format"),
            (["{input:0}", "-json", "{arguments}"], "must end"),
            (["-unsafe-testing", "{input:0}", "{arguments}"], "safe output-format"),
        ):
            with self.subTest(argv=argv):
                payload = dict(base, argv=argv)
                with self.assertRaisesRegex(protocol.ProtocolError, message):
                    protocol._parse_repo_task(payload, 0)

        fixed = protocol._parse_repo_task(
            dict(base, argv=["-json", "{input:0}", "SELECT count(*) FROM modules"]),
            0,
        )
        self.assertEqual(protocol.validate_task_arguments(fixed.name, [], fixed), ())
        fixed_command = protocol.build_command(
            fixed.name,
            python="/python",
            source_root=Path("/source"),
            input_paths=[Path("/inputs/alfa.db")],
            input_values=[None],
            result_root=Path("/result"),
            arguments=[],
            execution=protocol.task_execution(fixed),
            executables={"sqlite3": "/sqlite3"},
        )
        self.assertEqual(fixed_command[-1], "SELECT count(*) FROM modules")

        apk = {
            "name": "apk-tree",
            "profile": "apk-analyze",
            "source_paths": [],
            "minimum_inputs": 1,
            "maximum_inputs": 1,
            "argv": ["-d", "{result:jadx}", "{input:0}"],
            "outputs": ["jadx", "jadx/report.json"],
        }
        with self.assertRaisesRegex(protocol.ProtocolError, "ancestor-overlapping"):
            protocol._parse_repo_task(apk, 0)
        with self.assertRaisesRegex(protocol.ProtocolError, "portable"):
            protocol._parse_repo_task(dict(apk, outputs=["bad output"]), 0)
        with self.assertRaisesRegex(protocol.ProtocolError, "implicit worker result"):
            protocol._parse_repo_task(dict(apk, outputs=["stdout.txt"]), 0)


if __name__ == "__main__":
    unittest.main()
