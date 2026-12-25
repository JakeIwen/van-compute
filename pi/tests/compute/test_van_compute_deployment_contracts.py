from __future__ import annotations

import inspect
import json
import os
from pathlib import Path
import plistlib
import shutil
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

from macbook.scripts.van_compute_installer import constants as installer_constants
from macbook.scripts.van_compute_installer import mac as installer_mac
from macbook.scripts.van_compute_installer import orchestrator as installer_orchestrator
from macbook.scripts.van_compute_installer.models import (
    DeploymentError, Options,
)
from pi.tests.compute.van_compute_deployment_support import (
    BROKER_SERVICE, COMPUTE_ROOT, EXAMPLE_TASKS, FRONTEND_CLI,
    QUEUE_CLI, UPGRADE_GATE,
    DeploymentFixtureMixin, FakeLocal, FakeRemote,
    WorkflowInstaller,
)
from pi.tests.unit_contract import command_arguments, parse_directives, parse_environment
from van_compute import engine_process, protocol, worker

# Slowest result scrub plus work-directory removal measured for ten jobs at the
# size limits under macOS background policy; no constant bounds that disk work.
# A stopped job skips the scrub, so this errs on the long side.
MEASURED_CLEANUP_SECONDS = 23

# launchd cuts longer positive ExitTimeOut values in this Mac's login (`gui`)
# domain to this. Measured 2026-12-25 on macOS 27.0.1 (26A434): `launchctl print`
# showed 59 and 60 as asked but 60 for 61, 90 and 112, and a script that never
# exits was killed at 60.0 s with 112 in its plist. It is a compiled default of 60
# that is configurable (`MaxExitTimeOut`, boot argument `launch_max_exit_timeout=`,
# not set here), not a fixed law. launchd.plist(5) does not mention it, and calls
# zero infinity; no other domain was measured.
LAUNCHD_MAX_EXIT_SECONDS = 60

# The worst case, without and with that clean-up. A change here needs "Stopping
# the worker" in VAN_COMPUTE.md and the comment in the plist changed with it.
DOCUMENTED_JOB_STOP_SECONDS = 21
DOCUMENTED_FULL_STOP_SECONDS = 44


def configured_job_stop_seconds() -> float:
    """The worker's configured waits between SIGTERM and the end of its last job.

    Slots stop their jobs concurrently. All of them may first have to wait for
    one process-table sample, the one under way when the stop comes: none starts
    after it, which test_van_compute_worker_stop.py checks with every slot busy.
    """
    group_grace = inspect.signature(
        worker.terminate_remaining_process_group
    ).parameters["grace_seconds"].default
    return (
        worker.PROCESS_TABLE_TIMEOUT
        + engine_process.DEFAULT_TERMINATE_GRACE
        + engine_process.DEFAULT_KILL_GRACE  # reaping a child macOS would not signal
        + 2 * group_grace  # SIGTERM, then SIGKILL, for what the child left behind
    )


class VanComputeDeploymentTests(DeploymentFixtureMixin, unittest.TestCase):

    @unittest.skipUnless(sys.version_info >= (3, 11), "Pi entrypoints require Python 3.11 -P")
    def test_package_entrypoints_resolve_only_the_installed_current_release(self):
        self.assertEqual(
            QUEUE_CLI.read_bytes().splitlines()[0], b"#!/usr/bin/python3 -P"
        )
        self.assertEqual(
            FRONTEND_CLI.read_bytes().splitlines()[0], b"#!/usr/bin/python3 -P"
        )
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            scripts = root / "scripts"
            release = root / "releases" / "r1"
            outside = root / "outside"
            scripts.mkdir(parents=True)
            outside.mkdir()
            shutil.copytree(COMPUTE_ROOT, release / "van_compute")
            (root / "current").symlink_to(
                Path("releases") / "r1", target_is_directory=True
            )
            shutil.copy2(QUEUE_CLI, scripts / "van_compute.py")
            shutil.copy2(FRONTEND_CLI, scripts / "pi_compute.py")
            environment = os.environ.copy()
            environment.pop("PYTHONPATH", None)
            for script in (scripts / "van_compute.py", scripts / "pi_compute.py"):
                result = subprocess.run(
                    [sys.executable, "-P", str(script), "--help"],
                    cwd=outside,
                    env=environment,
                    capture_output=True,
                    text=True,
                    timeout=10,
                    check=False,
                )
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertIn("usage:", result.stdout)

    @unittest.skipUnless(sys.version_info >= (3, 11), "Pi entrypoints require Python 3.11 -P")
    def test_upgrade_gate_blocks_both_public_entrypoints(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            scripts = root / "scripts"
            release = root / "releases" / "r1"
            scripts.mkdir(parents=True)
            shutil.copytree(COMPUTE_ROOT, release / "van_compute")
            (root / "current").symlink_to(
                Path("releases") / "r1", target_is_directory=True
            )
            shutil.copy2(UPGRADE_GATE, scripts / "van_compute.py")
            shutil.copy2(FRONTEND_CLI, scripts / "pi_compute.py")
            for command in (
                [scripts / "van_compute.py", "submit", "repo-tests"],
                [scripts / "pi_compute.py", "run", "repo-tests"],
            ):
                result = subprocess.run(
                    [sys.executable, "-P", *(str(item) for item in command)],
                    capture_output=True,
                    text=True,
                    timeout=10,
                    check=False,
                )
                self.assertEqual(result.returncode, 75, result.stderr)
                self.assertEqual(
                    result.stderr,
                    "van-compute is being upgraded; retry this command shortly\n",
                )

    def test_broker_unit_consumes_the_package_current_link(self):
        broker = parse_directives(BROKER_SERVICE.read_text(encoding="utf-8"))
        broker_environment = parse_environment(broker)
        self.assertEqual(
            broker_environment["PYTHONPATH"], "/home/pi/van_compute/current"
        )
        self.assertEqual(broker_environment["PYTHONDONTWRITEBYTECODE"], "1")
        inaccessible = broker["InaccessiblePaths"][0].split()
        self.assertNotIn("/run/systemd", inaccessible)
        self.assertEqual(broker["RestrictAddressFamilies"], ["AF_UNIX AF_NETLINK"])
        self.assertEqual(broker["TasksMax"], ["256"])
        pre_start = command_arguments(broker["ExecStartPre"][0])
        start = command_arguments(broker["ExecStart"][0])
        self.assertEqual(
            pre_start[:4],
            ["/usr/bin/python3", "-P", "-m", "van_compute.broker"],
        )
        self.assertIn("--self-test", pre_start)
        self.assertEqual(
            start[:4],
            ["/usr/bin/python3", "-P", "-m", "van_compute.broker"],
        )
        self.assertIn("/home/pi/van_compute/venv/bin/python3", pre_start)
        self.assertIn("/home/pi/van_compute/venv/bin/python3", start)

    def test_installed_venv_and_script_paths_are_the_pi_contract(self):
        # Literal on purpose: other tests compare their defaults with these two
        # constants, which alone would let both sides move together.
        venv = installer_constants.REMOTE_VENV
        scripts = installer_constants.REMOTE_SCRIPTS
        self.assertEqual(venv, "/home/pi/van_compute/venv")
        self.assertEqual(scripts, "/home/pi/van_compute/scripts")

        broker = parse_directives(BROKER_SERVICE.read_text(encoding="utf-8"))
        start = command_arguments(broker["ExecStart"][0])
        self.assertEqual(start[start.index("--python") + 1], f"{venv}/bin/python3")

        remote = FakeRemote()
        with tempfile.TemporaryDirectory() as directory:
            installer = self.make_installer(directory, remote=remote)
            installer.cutover_remote(self.source)
        root = next(args for name, args, *_ in remote.calls if name == "cutover")[1]
        self.assertEqual((f"{root}/venv", f"{root}/scripts"), (venv, scripts))
        # The cutover script spells both directories relative to that root.
        cutover = remote.scripts["cutover"]
        self.assertIn('"$root/venv/bin/python3"', cutover)
        self.assertIn('"$root/scripts/van_compute.py"', cutover)

    def test_example_tasks_remain_a_valid_repository_manifest(self):
        with tempfile.TemporaryDirectory() as directory:
            source_root = Path(directory)
            shutil.copy2(EXAMPLE_TASKS, source_root / protocol.REPO_MANIFEST)
            tasks = protocol.load_repo_tasks(source_root)
        self.assertIn("repo-tests", tasks)
        self.assertIn("oem-corpus-search", tasks)
        self.assertEqual(tasks["candump-diagnostic-wire-tcm"].maximum_inputs, 512)
        self.assertEqual(tasks["can-timeseries-correlate-tcm"].maximum_inputs, 513)

    def test_same_version_repair_retains_earlier_rollback_and_orphan(self):
        with tempfile.TemporaryDirectory() as directory:
            installer = self.make_installer(directory)
            prior = self.create_owned_release(installer, self.make_source("a"))
            current = self.create_owned_release(installer, self.make_source("b"))
            orphan = self.create_owned_release(installer, self.make_source("c"))
            self.point_launchagent_at(installer, current)
            installer.capture_prior_release()
            installer.prune_local_releases(current)
            self.assertTrue(all(path.exists() for path in (prior, current, orphan)))

    def test_retention_never_recurses_into_a_mount(self):
        for nested in (False, True):
            with self.subTest(
                nested=nested
            ), tempfile.TemporaryDirectory() as directory:
                installer = self.make_installer(directory)
                retired = self.create_owned_release(installer, self.make_source("a"))
                current = self.create_owned_release(installer, self.make_source("b"))
                mount = retired / "app" if nested else retired
                with mock.patch.object(
                    installer_orchestrator.os.path, "ismount", side_effect=lambda path: path == mount
                ):
                    installer.prune_local_releases(current)
                self.assertTrue(retired.exists())

    def test_reused_release_source_cannot_change_with_a_rewritten_manifest(self):
        with tempfile.TemporaryDirectory() as directory:
            installer = self.make_installer(directory)
            source = installer.build_source_release()
            release = self.create_owned_release(installer, source)
            installer._verify_release(release, source)
            (release / "app/van_compute/worker.py").write_text("# substituted\n")
            installer._write_manifest(release)
            with self.assertRaisesRegex(
                DeploymentError, "changed after planning"
            ):
                installer._verify_release(release, source)

    def launchagent_exit_timeout(self):
        with tempfile.TemporaryDirectory() as directory:
            installer = self.make_installer(directory)
            release = installer.paths.release_parent / self.source.mac_version
            payload = plistlib.loads(installer.build_launchagent(release, self.source))
        self.assertIn("ExitTimeOut", payload, "launchd's default is 5 seconds")
        self.assertIs(type(payload["ExitTimeOut"]), int, "launchd specifies an integer")
        return payload["ExitTimeOut"]

    def test_the_exit_timeout_is_launchds_cap_and_fits_the_worst_stop(self):
        # As far as configured waits go: with every slot busy, jobs that ignore
        # SIGTERM and the measured clean-up, every job is stopped and removed
        # within the time launchd really gives. A kill before that could leave a
        # job running beside the copy its restarted slot resumes. Transfers and
        # closing the SSH connections can keep the worker itself up for longer.
        allowed = self.launchagent_exit_timeout()
        self.assertEqual(
            allowed, LAUNCHD_MAX_EXIT_SECONDS,
            "ask for all launchd gives: it silently ignores any excess",
        )
        job_stop = configured_job_stop_seconds()
        self.assertEqual(
            (job_stop, job_stop + MEASURED_CLEANUP_SECONDS),
            (DOCUMENTED_JOB_STOP_SECONDS, DOCUMENTED_FULL_STOP_SECONDS),
            "the worst-case stop changed: update the documented values, "
            '"Stopping the worker" in VAN_COMPUTE.md and the plist comment',
        )
        self.assertLessEqual(DOCUMENTED_FULL_STOP_SECONDS, allowed)

    def test_launchagent_atomic_replace_stages_on_the_target_filesystem(self):
        with tempfile.TemporaryDirectory() as directory:
            installer = self.make_installer(directory)
            release = self.create_owned_release(installer, self.source)
            original = os.replace

            def replace_on_same_filesystem(source, target):
                self.assertEqual(Path(source).parent, Path(target).parent)
                original(source, target)

            with mock.patch.object(
                installer_mac.os, "replace", side_effect=replace_on_same_filesystem
            ):
                installer.install_launchagent(release, self.source)
            launchctl = [
                call[0]
                for call in installer.local.calls
                if call[0][:1] == ["/bin/launchctl"]
            ]
            self.assertEqual(
                [command[1] for command in launchctl],
                ["bootout", "enable", "bootstrap", "kickstart"],
            )
            self.assertEqual(launchctl[1][2], launchctl[2][2] + "/" + installer_constants.LABEL)
            self.assertEqual(
                plistlib.loads(installer.paths.target_plist.read_bytes())["Label"],
                installer_constants.LABEL,
            )
            self.assertEqual(installer.paths.target_plist.stat().st_mode & 0o777, 0o600)

    def test_heartbeat_requires_a_new_coordinator_before_completion(self):
        def heartbeat(seen):
            return json.dumps(
                {
                    "workers": [
                        {
                            "worker": "m4mac",
                            "available": True,
                            "seen_at": seen,
                            "slots_total": 10,
                            "slots_busy": 0,
                        }
                    ]
                }
            )

        remote = FakeRemote(
            responses={"heartbeat": [heartbeat("old"), heartbeat("fresh")]}
        )
        ticks = iter([0.0, 0.0])
        with tempfile.TemporaryDirectory() as directory:
            installer = self.make_installer(
                directory, remote=remote, monotonic=lambda: next(ticks)
            )
            result = installer.wait_for_heartbeat("old")
        self.assertEqual(result["workers"][0]["seen_at"], "fresh")
        self.assertEqual([call[0] for call in remote.calls], ["heartbeat", "heartbeat"])

    def test_heartbeat_timeout_cannot_release_maintenance(self):
        remote = FakeRemote(responses={"heartbeat": '{"workers": []}'})
        ticks = iter([0.0, 0.0, 1.0])
        with tempfile.TemporaryDirectory() as directory:
            installer = self.make_installer(
                directory,
                remote=remote,
                options=Options(heartbeat_timeout=1),
                monotonic=lambda: next(ticks),
            )
            installer.state.cutover_started = True
            installer.state.maintenance_active = True
            with self.assertRaisesRegex(DeploymentError, "fresh 10-slot"):
                installer.wait_for_heartbeat("old")
            self.assertTrue(installer.state.maintenance_active)
        self.assertNotIn("finalize", [call[0] for call in remote.calls])

    def test_foreign_maintenance_owner_stops_before_drain(self):
        installer = WorkflowInstaller(Options(), self.source)
        installer.maintenance_relation = lambda: "other"
        with self.assertRaisesRegex(DeploymentError, "different installer"):
            installer.execute()
        for phase in ("drain", "gate", "cutover", "install-agent", "finalize"):
            self.assertNotIn(phase, installer.events)

    def test_unknown_loaded_worker_is_never_disabled(self):
        local = FakeLocal(launch_states=["pid = 123\nunknown-program\n"])
        with tempfile.TemporaryDirectory() as directory:
            installer = self.make_installer(directory, local=local)
            release = self.create_owned_release(installer, self.source)
            self.point_launchagent_at(installer, release)
            with self.assertRaisesRegex(
                DeploymentError, "not the supported persistent"
            ):
                installer.drain_worker()
        self.assertEqual([call[0][1] for call in local.calls], ["print"])

    def test_dataset_changes_after_planning_cannot_replace_installed_config(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            supplied = root / "supplied.json"
            supplied.write_bytes(b'{"datasets": {}}\n')
            installer = self.make_installer(
                directory, environment={"VAN_COMPUTE_DATASET_CONFIG": str(supplied)}
            )
            installer.paths.support_root.mkdir(parents=True)
            installed = installer.paths.dataset_target
            installed.write_bytes(b'{"datasets":{}}\n')
            original = installed.read_bytes()
            planned = installer.build_source_release()
            supplied.write_bytes(b'{"datasets": {}}  \n')
            with self.assertRaisesRegex(
                DeploymentError, "changed after planning"
            ):
                installer.install_dataset(planned)
            self.assertEqual(installed.read_bytes(), original)

    def test_retained_dataset_must_still_match_the_planned_identity(self):
        with tempfile.TemporaryDirectory() as directory:
            installer = self.make_installer(directory)
            installer.paths.support_root.mkdir(parents=True)
            installed = installer.paths.dataset_target
            installed.write_bytes(b'{"datasets":{}}\n')
            with mock.patch.object(installer, "dataset_source", return_value=None):
                planned = installer.build_source_release()
            self.assertIsNone(planned.dataset_source)
            self.assertEqual(
                planned.dataset_fingerprint, installer._hash_file(installed)
            )
            installed.write_bytes(b'{"datasets": {}}  \n')
            with self.assertRaisesRegex(
                DeploymentError, "changed after planning"
            ):
                installer.install_dataset(planned)

    def test_existing_remote_stage_is_refused_before_install(self):
        remote = FakeRemote(failures={"create-stage": "capture-only"})
        with tempfile.TemporaryDirectory() as directory:
            installer = self.make_installer(directory, remote=remote)
            with self.assertRaisesRegex(DeploymentError, "capture-only"):
                installer.stage_remote_release(self.source, Path(directory))
            root = Path(directory)
            stage = root / "van-compute-install.fixture"
            stage.mkdir()
            marker = stage / "keep"
            marker.write_text("existing stage\n")
            log = root / "install-called"
            script = remote.scripts["create-stage"].replace(
                "/home/pi/.cache/van-compute-install.",
                str(root / "van-compute-install."),
            )
            fakes = 'log="$2"\ninstall() { printf attempted > "$log"; }\n'
            result = subprocess.run(
                ["/bin/sh", "-s", "--", str(stage), str(log)],
                input=fakes + script,
                text=True,
                capture_output=True,
                check=False,
            )
            self.assertEqual(result.returncode, 1, result.stderr)
            self.assertFalse(log.exists())
            self.assertEqual(marker.read_text(), "existing stage\n")


if __name__ == "__main__":
    unittest.main()
