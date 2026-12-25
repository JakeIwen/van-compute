#!/usr/bin/env python3
"""Pull and execute allowlisted vanpi analysis jobs on this Mac.

The worker initiates every connection.  It needs ordinary key-based SSH access
to vanpi, but the Mac does not need Remote Login enabled.  Commands are built as
argument vectors from the shared task catalog and never passed through a local
shell.  Service mode provides ten equal, persistent worker slots.  The job HOME,
temporary directory, and environment are isolated.  Repo-defined tasks also
fail closed unless the installer-validated ``sandbox-exec`` profile is active;
an explicitly named emergency escape hatch exists because that deprecated
macOS facility may not survive a future OS release.
"""

from __future__ import annotations

import argparse
from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import dataclass, replace
import fcntl
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import re
import shlex
import shutil
import signal
import socket
import subprocess
import sys
import tarfile
import tempfile
import threading
import time
from typing import BinaryIO, Callable, Mapping, Sequence


from van_compute import (
    config, engine, job_states, limited_child, mac_execution_record, mac_launch,
    protocol, registry_proxy, task_cache,
)
from van_compute.mac_lease_audit import LeaseAudit
from van_compute.backoff import HostRetryGate, RetryCancelled
from van_compute.config import WorkerConfig
from van_compute.path_replace import replace_paths_once

# Mac releases place this module at <release>/app/van_compute/worker.py.
WORKER_ROOT = Path(__file__).resolve().parents[2]


utc_now = job_states.utc_now

DEFAULT_HOST = "pi@vanpi.lan"
DEFAULT_REMOTE_CLI = "/home/pi/van_compute/scripts/van_compute.py"
DEFAULT_PRIVATE_ROOT = Path.home() / "Library" / "Caches" / "van-compute"
DEFAULT_WORK_ROOT = DEFAULT_PRIVATE_ROOT / "jobs"
DEFAULT_CONTROL_PATH = DEFAULT_PRIVATE_ROOT / "ssh" / "control.sock"
DEFAULT_TIMEOUT = 3600
CONTROL_RPC_TIMEOUT = 90.0
RECOVERY_PROBE_TIMEOUT = 10.0
BULK_TRANSFER_TIMEOUT = 3600.0
CONTROL_MASTER_CHECK_TIMEOUT = 5.0
TRANSPORT_CLEANUP_RESERVE = 1.0
RECOVERY_BACKOFF_CAP = 30.0
DEFAULT_MAX_RESULT_BYTES = protocol.MAX_RESULT_BYTES
DEFAULT_MAX_MEMORY_BYTES = 16 * 1024 * 1024 * 1024
DEFAULT_MAX_PROCESSES = 256
DEFAULT_MIN_FREE_BYTES = 5 * 1024 * 1024 * 1024
DEFAULT_HEARTBEAT_INTERVAL = 15.0
DEFAULT_POLL_INTERVAL = 15.0
SCHEDULER_SLOTS = 10
SSH_CONTROL_CONNECTIONS = 4
RESOURCE_POLL_INTERVAL = 1.0
PROCESS_TABLE_TIMEOUT = 5
# A busy Mac (Time Machine, several agent sessions) can stall `ps` past its
# timeout for long stretches; failing jobs after a 15-second gap still killed
# healthy suites. A timeout is an unknown reading, not a breach: callers reuse
# the last good table (or read an unseen group as empty), probes back off, and
# jobs fail only after this long with no fresh table. Other ps failures (a
# nonzero exit, OSError) still fail closed at once.
PROCESS_TABLE_BLIND_LIMIT = 180.0
PROCESS_TABLE_RETRY_MAX = 30.0
_PROCESS_TABLE_LOCK = threading.Lock()
_PROCESS_TABLE_SAMPLED_AT = 0.0
# Monotonic start of the first timed-out probe in the current outage; None
# while probes succeed.
_PROCESS_TABLE_BLIND_SINCE: float | None = None
_PROCESS_TABLE_TIMEOUTS = 0
_PROCESS_TABLE_RETRY_AT = 0.0
_PROCESS_TABLE_TIMEOUT_ERROR = ""
_PROCESS_TABLE_GROUPS: dict[int, tuple[int, int]] = {}
COPY_CHUNK = 1024 * 1024
DATASET_NAME_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,63}")
JOB_ID_RE = job_states.JOB_ID_RE
TEXT_RESULT_SUFFIXES = {
    ".csv",
    ".java",
    ".json",
    ".jsonl",
    ".kt",
    ".log",
    ".md",
    ".py",
    ".sql",
    ".tsv",
    ".txt",
    ".xml",
    ".yaml",
    ".yml",
}


class WorkerError(RuntimeError):
    pass


class TransportUnavailable(WorkerError):
    """SSH could not communicate with the broker; service mode backs off."""


class WorkerShutdown(RuntimeError):
    """Leave a claimed lease unfinished so the exact slot can resume it."""


@dataclass(frozen=True)
class AnalysisOutcome:
    exit_code: int
    usage: object
    timed_out: bool
    interrupted: bool
    resource_limit: str | None
    resource_monitor_error: str | None
    peak_process_group_rss_bytes: int
    peak_process_count: int
    minimum_filesystem_free_bytes: int | None = None


def bounded_seconds(started_monotonic: float) -> float:
    return round(min(7 * 24 * 60 * 60, max(0.0, time.monotonic() - started_monotonic)), 6)


def remaining_timeout(
    deadline: float, command: object, *, reserve: float = 0.0
) -> float:
    remaining = deadline - time.monotonic() - reserve
    if remaining <= 0:
        raise subprocess.TimeoutExpired(command, timeout=0)
    return remaining


def safe_filename(name: str, index: int) -> str:
    cleaned = re.sub(r"[^A-Za-z0-9_.-]+", "_", Path(name).name).strip("._")
    return f"{index:03d}-{cleaned or 'input'}"


def manifest_lease_token(manifest: Mapping[str, object]) -> str | None:
    token = manifest.get("lease_token")
    if token is None:
        return None
    if not isinstance(token, str) or not job_states.LEASE_TOKEN_RE.fullmatch(token):
        raise WorkerError("job manifest has an invalid lease token")
    return token


def add_lease_argument(arguments: list[str], lease_token: str | None) -> list[str]:
    if lease_token is not None:
        arguments.extend(("--lease-token", lease_token))
    return arguments


class SSHMultiplexer:
    """Own one SSH ControlMaster shared by every scheduler slot."""

    def __init__(
        self,
        host: str,
        control_path: Path,
        *,
        ssh: str = "/usr/bin/ssh",
        connect_timeout: int = 5,
    ) -> None:
        self.host = host
        self.control_path = control_path.expanduser().resolve()
        self.ssh = ssh
        self.connect_timeout = connect_timeout
        self._lock = threading.Lock()
        self._process: subprocess.Popen[bytes] | None = None

    def _master_arguments(self) -> list[str]:
        return [
            self.ssh,
            "-N",
            "-M",
            "-S",
            str(self.control_path),
            "-o",
            "BatchMode=yes",
            "-o",
            f"ConnectTimeout={self.connect_timeout}",
            "-o",
            "ServerAliveInterval=15",
            "-o",
            "ServerAliveCountMax=2",
            self.host,
        ]

    def _lock_for_deadline(self, deadline: float, operation: object) -> None:
        if not self._lock.acquire(timeout=remaining_timeout(deadline, operation)):
            raise subprocess.TimeoutExpired(operation, timeout=0)

    def _check_locked(self, deadline: float) -> bool:
        if self._process is None or self._process.poll() is not None:
            return False
        arguments = [
            self.ssh,
            "-S",
            str(self.control_path),
            "-O",
            "check",
            self.host,
        ]
        check = subprocess.run(
            arguments,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            timeout=min(
                CONTROL_MASTER_CHECK_TIMEOUT,
                remaining_timeout(
                    deadline,
                    arguments,
                    reserve=TRANSPORT_CLEANUP_RESERVE,
                ),
            ),
            check=False,
        )
        return check.returncode == 0

    def ensure(self, deadline: float | None = None) -> None:
        deadline = deadline or time.monotonic() + CONTROL_RPC_TIMEOUT
        self._lock_for_deadline(deadline, "SSH ControlMaster lock")
        try:
            if self._check_locked(deadline):
                return
            self._stop_locked(deadline)
            try:
                self.control_path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
                os.chmod(self.control_path.parent, 0o700)
                self.control_path.unlink(missing_ok=True)
                self._process = subprocess.Popen(
                    self._master_arguments(),
                    stdin=subprocess.DEVNULL,
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.PIPE,
                )
                startup_deadline = min(
                    deadline - TRANSPORT_CLEANUP_RESERVE,
                    time.monotonic() + self.connect_timeout + 5,
                )
                while time.monotonic() < startup_deadline:
                    if self._process.poll() is not None:
                        detail = b""
                        if self._process.stderr is not None:
                            detail = self._process.stderr.read()
                        raise TransportUnavailable(
                            detail.decode("utf-8", "replace").strip()
                            or "SSH ControlMaster exited before becoming ready"
                        )
                    if self.control_path.exists() and self._check_locked(deadline):
                        return
                    time.sleep(
                        min(0.05, max(0.0, startup_deadline - time.monotonic()))
                    )
                self._stop_locked(deadline)
                raise TransportUnavailable("timed out starting the SSH ControlMaster")
            except BaseException:
                self._stop_locked(deadline)
                raise
        finally:
            self._lock.release()

    def client_arguments(self, deadline: float | None = None) -> list[str]:
        self.ensure(deadline)
        return ["-S", str(self.control_path), "-o", "ControlMaster=no"]

    def invalidate(self, deadline: float | None = None) -> None:
        deadline = deadline or time.monotonic() + RECOVERY_PROBE_TIMEOUT
        self._lock_for_deadline(deadline, "SSH ControlMaster invalidation lock")
        try:
            self._stop_locked(deadline)
        finally:
            self._lock.release()

    def invalidate_if_unhealthy(self, deadline: float | None = None) -> bool:
        deadline = deadline or time.monotonic() + RECOVERY_PROBE_TIMEOUT
        self._lock_for_deadline(deadline, "SSH ControlMaster health-check lock")
        try:
            if self._check_locked(deadline):
                return False
            self._stop_locked(deadline)
            return True
        finally:
            self._lock.release()

    def _stop_locked(self, deadline: float) -> None:
        process = self._process
        if (
            process is not None
            and process.poll() is None
            and self.control_path.exists()
        ):
            arguments = [
                self.ssh,
                "-S",
                str(self.control_path),
                "-O",
                "exit",
                self.host,
            ]
            remaining = deadline - time.monotonic()
            if remaining > 0:
                try:
                    subprocess.run(
                        arguments,
                        stdin=subprocess.DEVNULL,
                        stdout=subprocess.DEVNULL,
                        stderr=subprocess.DEVNULL,
                        timeout=min(1.0, remaining),
                        check=False,
                    )
                except (OSError, subprocess.SubprocessError):
                    pass
        if process is not None and process.poll() is None:
            try:
                process.terminate()
            except OSError:
                pass
            remaining = deadline - time.monotonic()
            if process.poll() is None:
                try:
                    process.wait(timeout=min(1.0, max(0.0, remaining)))
                except subprocess.TimeoutExpired:
                    try:
                        process.kill()
                    except OSError:
                        pass
                    remaining = deadline - time.monotonic()
                    try:
                        process.wait(timeout=max(0.0, remaining))
                    except subprocess.TimeoutExpired:
                        process.poll()
        if process is not None and process.stderr is not None:
            process.stderr.close()
        self._process = None
        self.control_path.unlink(missing_ok=True)

    def close(self) -> None:
        deadline = time.monotonic() + RECOVERY_PROBE_TIMEOUT
        self._lock_for_deadline(deadline, "SSH ControlMaster close lock")
        try:
            self._stop_locked(deadline)
        finally:
            self._lock.release()

    def __enter__(self) -> "SSHMultiplexer":
        self.ensure()
        return self

    def __exit__(self, *_: object) -> None:
        self.close()


class RemoteQueue:
    def __init__(
        self,
        host: str,
        remote_cli: str,
        worker: str,
        *,
        ssh: str = "/usr/bin/ssh",
        remote_root: str | None = None,
        connect_timeout: int = 5,
        multiplexer: SSHMultiplexer | None = None,
    ) -> None:
        self.host = host
        self.remote_cli = remote_cli
        self.worker = worker
        self.ssh = ssh
        self.remote_root = remote_root
        self.connect_timeout = connect_timeout
        self.multiplexer = multiplexer
        self.retry_gate: HostRetryGate | None = None
        self.stop_event: threading.Event | None = None
        self.drain_event: threading.Event | None = None

    def _gate_stops(self, claim: bool) -> list[threading.Event]:
        return [
            event
            for event in (self.stop_event, self.drain_event if claim else None)
            if event is not None
        ]

    def _invalidate_transport(self, deadline: float) -> None:
        if self.multiplexer is None:
            return
        try:
            self.multiplexer.invalidate(deadline)
        except (OSError, subprocess.SubprocessError):
            pass

    def _invalidate_transport_if_unhealthy(self, deadline: float) -> None:
        if self.multiplexer is None:
            return
        try:
            self.multiplexer.invalidate_if_unhealthy(deadline)
        except (OSError, subprocess.SubprocessError):
            pass

    def _recovery_probe(self) -> None:
        deadline = time.monotonic() + RECOVERY_PROBE_TIMEOUT
        arguments = self._ssh_arguments("available", deadline=deadline)
        try:
            result = subprocess.run(
                arguments,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.PIPE,
                timeout=remaining_timeout(
                    deadline,
                    arguments,
                    reserve=TRANSPORT_CLEANUP_RESERVE,
                ),
                check=False,
            )
        except (OSError, subprocess.TimeoutExpired):
            self._invalidate_transport_if_unhealthy(deadline)
            raise
        if result.returncode == 255:
            self._notice_ssh_failure(result.returncode, deadline)
            detail = result.stderr.decode("utf-8", "replace").strip()
            raise TransportUnavailable(detail or "recovery probe failed with status 255")

    def _transport_generation(self, *, claim: bool) -> int | None:
        gate = self.retry_gate
        if gate is None:
            return None
        stops = self._gate_stops(claim)
        while True:
            try:
                generation, probe = gate.acquire_attempt(stops)
            except RetryCancelled as exc:
                raise WorkerShutdown(str(exc)) from None
            if not probe:
                return generation
            try:
                self._recovery_probe()
            except (TransportUnavailable, subprocess.TimeoutExpired, OSError) as exc:
                gate.failed(generation)
                if isinstance(exc, TransportUnavailable):
                    raise
                raise TransportUnavailable(str(exc)) from exc
            except BaseException:
                gate.abandoned(generation)
                raise
            else:
                # The exclusive permit protects only this short, nonmutating
                # reachability check. Long transfers use the new healthy
                # generation and cannot starve lease/capacity heartbeats.
                gate.reached(generation)

    @contextmanager
    def _transport_attempt(
        self, timeout: float = CONTROL_RPC_TIMEOUT, *, claim: bool = False
    ):
        gate = self.retry_gate
        generation = self._transport_generation(claim=claim)
        deadline = time.monotonic() + timeout
        try:
            yield deadline
        except TransportUnavailable:
            if gate is not None:
                gate.failed(generation)
            raise
        except (subprocess.TimeoutExpired, OSError) as exc:
            if gate is not None:
                gate.failed(generation)
            self._invalidate_transport_if_unhealthy(deadline)
            raise TransportUnavailable(str(exc)) from exc
        except BaseException:
            if gate is not None:
                gate.abandoned(generation)
            raise
        else:
            if gate is not None:
                gate.reached(generation)

    def _remote_arguments(self, *arguments: str) -> list[str]:
        result = [self.remote_cli]
        if self.remote_root:
            result.extend(("--root", self.remote_root))
        result.extend(arguments)
        return result

    def _ssh_arguments(
        self, *arguments: str, deadline: float | None = None
    ) -> list[str]:
        remote_command = shlex.join(self._remote_arguments(*arguments))
        result = [
            self.ssh,
        ]
        if self.multiplexer is not None:
            result.extend(self.multiplexer.client_arguments(deadline))
        result.extend(
            [
                "-o",
                "BatchMode=yes",
                "-o",
                f"ConnectTimeout={self.connect_timeout}",
                "-o",
                "ServerAliveInterval=15",
                "-o",
                "ServerAliveCountMax=2",
                self.host,
                remote_command,
            ]
        )
        return result

    def _notice_ssh_failure(self, returncode: int, deadline: float) -> None:
        if returncode == 255:
            self._invalidate_transport(deadline)

    def json_command(
        self, *arguments: str, input_file: BinaryIO | None = None
    ) -> dict[str, object]:
        timeout = BULK_TRANSFER_TIMEOUT if input_file is not None else CONTROL_RPC_TIMEOUT
        with self._transport_attempt(
            timeout,
            claim=arguments[:2] == ("worker", "claim"),
        ) as deadline:
            ssh_arguments = self._ssh_arguments(*arguments, deadline=deadline)
            result = subprocess.run(
                ssh_arguments,
                stdin=input_file,
                capture_output=True,
                text=input_file is None,
                timeout=remaining_timeout(
                    deadline,
                    ssh_arguments,
                    reserve=TRANSPORT_CLEANUP_RESERVE,
                ),
                check=False,
            )
            if result.returncode == 255:
                self._notice_ssh_failure(result.returncode, deadline)
                stderr = result.stderr
                if isinstance(stderr, bytes):
                    stderr = stderr.decode("utf-8", "replace")
                raise TransportUnavailable((stderr or "remote exit status 255").strip())
        if result.returncode != 0:
            stderr = result.stderr
            if isinstance(stderr, bytes):
                stderr = stderr.decode("utf-8", "replace")
            raise WorkerError(
                (stderr or f"remote exit status {result.returncode}").strip()
            )
        stdout = result.stdout
        if isinstance(stdout, bytes):
            stdout = stdout.decode("utf-8", "replace")
        try:
            payload = json.loads(stdout)
        except (TypeError, json.JSONDecodeError) as exc:
            raise WorkerError(f"remote command returned invalid JSON: {exc}") from None
        if not isinstance(payload, dict):
            raise WorkerError("remote command did not return a JSON object")
        return payload

    def heartbeat(
        self,
        *,
        slots_total: int | None = None,
        slots_busy: int | None = None,
    ) -> dict[str, object]:
        arguments = [
            "worker",
            "heartbeat",
            "--worker",
            self.worker,
            "--protocol-version",
            str(protocol.WORKER_PROTOCOL_VERSION),
        ]
        if slots_total is not None or slots_busy is not None:
            if slots_total is None or slots_busy is None:
                raise WorkerError("capacity heartbeat requires total and busy slots")
            arguments.extend(
                ("--slots-total", str(slots_total), "--slots-busy", str(slots_busy))
            )
        return self.json_command(*arguments)

    def claim(self) -> dict[str, object] | None:
        payload = self.json_command(
            "worker",
            "claim",
            "--worker",
            self.worker,
            "--protocol-version",
            str(protocol.WORKER_PROTOCOL_VERSION),
        )
        job = payload.get("job")
        if job is None:
            return None
        if not isinstance(job, dict):
            raise WorkerError("claim returned an invalid job")
        return job

    def stream_to_file(self, arguments: Sequence[str], destination: Path) -> None:
        destination.parent.mkdir(parents=True, exist_ok=True)
        temporary = destination.with_name(f".{destination.name}.partial")
        try:
            with temporary.open("wb") as output:
                with self._transport_attempt(BULK_TRANSFER_TIMEOUT) as deadline:
                    ssh_arguments = self._ssh_arguments(*arguments, deadline=deadline)
                    process = subprocess.run(
                        ssh_arguments,
                        stdout=output,
                        stderr=subprocess.PIPE,
                        timeout=remaining_timeout(
                            deadline,
                            ssh_arguments,
                            reserve=TRANSPORT_CLEANUP_RESERVE,
                        ),
                        check=False,
                    )
                    if process.returncode == 255:
                        self._notice_ssh_failure(process.returncode, deadline)
                        detail = process.stderr.decode("utf-8", "replace").strip()
                        raise TransportUnavailable(
                            detail or "stream failed with status 255"
                        )
            if process.returncode != 0:
                detail = process.stderr.decode("utf-8", "replace").strip()
                raise WorkerError(
                    detail or f"stream failed with status {process.returncode}"
                )
            os.replace(temporary, destination)
        finally:
            temporary.unlink(missing_ok=True)

    def stream_source_bundle(
        self,
        job_id: str,
        destination: Path,
        *,
        lease_token: str | None = None,
    ) -> None:
        self.stream_to_file(
            add_lease_argument(
                [
                    "worker",
                    "stream",
                    job_id,
                    "--worker",
                    self.worker,
                    "--kind",
                    "source-bundle",
                ],
                lease_token,
            ),
            destination,
        )

    def stream_input(
        self,
        job_id: str,
        index: int,
        destination: Path,
        *,
        lease_token: str | None = None,
    ) -> None:
        self.stream_to_file(
            add_lease_argument(
                [
                    "worker",
                    "stream",
                    job_id,
                    "--worker",
                    self.worker,
                    "--kind",
                    "input",
                    "--index",
                    str(index),
                ],
                lease_token,
            ),
            destination,
        )

    def put_result(
        self,
        job_id: str,
        relative: str,
        path: Path,
        *,
        lease_token: str | None = None,
    ) -> dict[str, object]:
        with path.open("rb") as handle:
            return self.json_command(
                *add_lease_argument(
                    [
                        "worker",
                        "put-result",
                        job_id,
                        "--worker",
                        self.worker,
                        "--path",
                        relative,
                    ],
                    lease_token,
                ),
                input_file=handle,
            )

    def finish(
        self,
        job_id: str,
        exit_code: int,
        result_files: Sequence[str],
        *,
        lease_token: str | None = None,
    ) -> dict[str, object]:
        arguments = [
            "worker",
            "finish",
            job_id,
            "--worker",
            self.worker,
            "--exit-code",
            str(exit_code),
        ]
        for relative in result_files:
            arguments.extend(("--result-file", relative))
        add_lease_argument(arguments, lease_token)
        return self.json_command(*arguments)


def safe_bundle_member_path(name: str) -> PurePosixPath:
    normalized_name = name.rstrip("/")
    relative = PurePosixPath(normalized_name)
    if (
        not normalized_name
        or normalized_name == "."
        or relative.is_absolute()
        or ".." in relative.parts
        or "." in relative.parts
        or relative.as_posix() != normalized_name
    ):
        raise WorkerError(f"source bundle has an unsafe member path: {name!r}")
    return relative


def extract_source_bundle(
    archive: Path,
    source_root: Path,
    sources: Sequence[dict[str, object]],
) -> None:
    expected: dict[str, dict[str, object]] = {}
    allowed_directories: set[str] = set()
    for record in sources:
        if not isinstance(record, dict):
            raise WorkerError("job has an invalid source record")
        relative_text = str(record.get("path", ""))
        relative = safe_bundle_member_path(relative_text)
        if relative_text in expected:
            raise WorkerError(f"job repeats source path: {relative_text}")
        expected[relative_text] = record
        allowed_directories.update(
            parent.as_posix()
            for parent in relative.parents
            if parent.as_posix() != "."
        )

    extracted: set[str] = set()
    seen_directories: set[str] = set()
    try:
        with tarfile.open(archive, mode="r:*") as bundle:
            for member in bundle:
                relative = safe_bundle_member_path(member.name)
                relative_text = relative.as_posix()
                if member.isdir():
                    normalized = relative_text.rstrip("/")
                    if normalized not in allowed_directories or normalized in seen_directories:
                        raise WorkerError(
                            f"source bundle has an extra member: {member.name}"
                        )
                    seen_directories.add(normalized)
                    continue
                if member.name.endswith("/"):
                    raise WorkerError(
                        f"source bundle member has an invalid file name: {member.name}"
                    )
                if not member.isfile():
                    raise WorkerError(
                        f"source bundle member is not a regular file: {member.name}"
                    )
                if relative_text not in expected or relative_text in extracted:
                    raise WorkerError(
                        f"source bundle has an extra or duplicate member: {member.name}"
                    )
                record = expected[relative_text]
                size = record.get("size")
                digest_text = record.get("sha256")
                if (
                    isinstance(size, bool)
                    or not isinstance(size, int)
                    or size < 0
                    or not isinstance(digest_text, str)
                    or not re.fullmatch(r"[0-9a-f]{64}", digest_text)
                    or member.size != size
                ):
                    raise WorkerError(
                        f"source bundle metadata mismatch: {relative_text}"
                    )
                input_stream = bundle.extractfile(member)
                if input_stream is None:
                    raise WorkerError(f"cannot read source bundle member: {relative_text}")
                destination = source_root.joinpath(*relative.parts)
                destination.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
                temporary = destination.with_name(f".{destination.name}.partial")
                digest = hashlib.sha256()
                written = 0
                try:
                    with input_stream, temporary.open("xb") as output:
                        while chunk := input_stream.read(COPY_CHUNK):
                            written += len(chunk)
                            if written > size:
                                raise WorkerError(
                                    f"source bundle member exceeds manifest size: {relative_text}"
                                )
                            digest.update(chunk)
                            output.write(chunk)
                    if written != size or digest.hexdigest() != digest_text:
                        raise WorkerError(
                            f"source verification failed: {relative_text}"
                        )
                    os.replace(temporary, destination)
                finally:
                    temporary.unlink(missing_ok=True)
                extracted.add(relative_text)
    except (tarfile.TarError, OSError) as exc:
        raise WorkerError(f"invalid source bundle: {exc}") from None
    missing = sorted(set(expected) - extracted)
    if missing:
        raise WorkerError("source bundle is missing member(s): " + ", ".join(missing))


def prepare_job(remote: RemoteQueue, manifest: dict[str, object], job_root: Path) -> tuple[Path, list[Path], list[object | None]]:
    job_id = str(manifest.get("id", ""))
    if not JOB_ID_RE.fullmatch(job_id):
        raise WorkerError("job manifest has an invalid id")
    lease_token = manifest_lease_token(manifest)
    source_root = job_root / "source"
    inputs_root = job_root / "inputs"
    # Several valid profiles (SQLite, corpus search, JADX) deliberately have
    # no snapshotted repository sources. Their execution cwd and input staging
    # roots must still exist.
    source_root.mkdir(parents=True, exist_ok=True, mode=0o700)
    inputs_root.mkdir(parents=True, exist_ok=True, mode=0o700)
    sources = manifest.get("sources")
    inputs = manifest.get("inputs")
    if not isinstance(sources, list) or not isinstance(inputs, list):
        raise WorkerError("job manifest is missing sources or inputs")

    if sources:
        archive = job_root / ".source-bundle.tar"
        remote.stream_source_bundle(job_id, archive, lease_token=lease_token)
        try:
            extract_source_bundle(archive, source_root, sources)
        finally:
            archive.unlink(missing_ok=True)

    input_paths: list[Path] = []
    values: list[object | None] = []
    for index, record in enumerate(inputs):
        if not isinstance(record, dict) or record.get("index") != index:
            raise WorkerError("job has an invalid input record")
        destination = inputs_root / safe_filename(str(record.get("name", "input")), index)
        remote.stream_input(job_id, index, destination, lease_token=lease_token)
        if destination.stat().st_size != record.get("size"):
            raise WorkerError(f"input size verification failed for index {index}")
        input_paths.append(destination)
        values.append(record.get("value"))
    return source_root, input_paths, values


def child_resource_usage(usage, wall_seconds: float) -> dict[str, object]:
    return {
        **engine.resource_usage(usage, wall_seconds),
        "scope": "wait4 resource usage for the analysis process",
        "peak_rss_note": (
            "wait4 maximum resident set; concurrent descendant RSS is not summed"
        ),
    }


def _wait4_nohang(process: subprocess.Popen[bytes]):
    return engine.wait4_nohang(process)


def process_group_exists(group_id: int) -> bool:
    return engine.process_group_exists(
        group_id, host=engine.Host.MAC, error_type=WorkerError
    )


def process_group_resources(
    group_id: int, should_stop: Callable[[], bool] = lambda: False
) -> tuple[int, int]:
    """Return aggregate RSS/count from one shared process-table sample.

    A ps timeout leaves the reading unknown: callers get the last good table
    (empty for groups it lacks) until PROCESS_TABLE_BLIND_LIMIT passes without
    a fresh one. After each timeout every caller shares that outcome without
    probing until an exponential backoff (capped at PROCESS_TABLE_RETRY_MAX)
    expires, so ten slots do not queue serial five-second probes on the lock
    of an already loaded Mac.

    A caller told to stop gets an empty reading and starts no probe.
    """
    global _PROCESS_TABLE_GROUPS, _PROCESS_TABLE_SAMPLED_AT
    global _PROCESS_TABLE_BLIND_SINCE, _PROCESS_TABLE_TIMEOUTS
    global _PROCESS_TABLE_RETRY_AT, _PROCESS_TABLE_TIMEOUT_ERROR
    with _PROCESS_TABLE_LOCK:
        # Checked under the lock: a stop usually arrives while the other slots
        # queue here, and a probe each would outlast launchd's exit timeout.
        # An empty reading, not an error, so the job counts as interrupted.
        if should_stop():
            return (0, 0)
        now = time.monotonic()
        if _PROCESS_TABLE_BLIND_SINCE is not None and now < _PROCESS_TABLE_RETRY_AT:
            return _process_table_tolerated(group_id, now)
        if (
            _PROCESS_TABLE_BLIND_SINCE is not None
            or group_id not in _PROCESS_TABLE_GROUPS
            or now - _PROCESS_TABLE_SAMPLED_AT >= RESOURCE_POLL_INTERVAL
        ):
            try:
                completed = subprocess.run(
                    ["/bin/ps", "-axo", "pgid=,rss="],
                    stdin=subprocess.DEVNULL,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    text=True,
                    timeout=PROCESS_TABLE_TIMEOUT,
                    check=False,
                )
            except subprocess.TimeoutExpired as exc:
                failed_at = time.monotonic()
                if _PROCESS_TABLE_BLIND_SINCE is None:
                    # The outage starts with this probe, not the last good
                    # sample: an idle worker may not have sampled for hours.
                    _PROCESS_TABLE_BLIND_SINCE = now
                _PROCESS_TABLE_TIMEOUTS += 1
                _PROCESS_TABLE_RETRY_AT = failed_at + min(
                    PROCESS_TABLE_RETRY_MAX,
                    RESOURCE_POLL_INTERVAL * 2 ** (_PROCESS_TABLE_TIMEOUTS - 1),
                )
                _PROCESS_TABLE_TIMEOUT_ERROR = (
                    f"resource watchdog could not run ps: {exc}"
                )
                return _process_table_tolerated(group_id, failed_at)
            except (OSError, subprocess.SubprocessError) as exc:
                raise WorkerError(
                    f"resource watchdog could not run ps: {exc}"
                ) from None
            if completed.returncode != 0:
                detail = completed.stderr.strip()
                raise WorkerError(
                    detail or f"resource watchdog ps exited {completed.returncode}"
                )
            _PROCESS_TABLE_GROUPS = _parse_process_table(completed.stdout)
            _PROCESS_TABLE_SAMPLED_AT = now
            _PROCESS_TABLE_BLIND_SINCE = None
            _PROCESS_TABLE_TIMEOUTS = 0
            _PROCESS_TABLE_RETRY_AT = 0.0
        return _PROCESS_TABLE_GROUPS.get(group_id, (0, 0))


def _parse_process_table(listing: str) -> dict[int, tuple[int, int]]:
    """Aggregate `ps` rows of group and RSS (KiB) into bytes and count by group."""
    groups: dict[int, tuple[int, int]] = {}
    for line in listing.splitlines():
        fields = line.split()
        if len(fields) != 2:
            continue
        try:
            process_group, resident_kib = map(int, fields)
        except ValueError:
            continue
        prior_rss, prior_count = groups.get(process_group, (0, 0))
        groups[process_group] = (
            prior_rss + max(0, resident_kib) * 1024,
            prior_count + 1,
        )
    return groups


def _process_table_tolerated(group_id: int, now: float) -> tuple[int, int]:
    """Reuse the last table during a ps outage, or fail once it ran too long."""
    assert _PROCESS_TABLE_BLIND_SINCE is not None
    blind = now - _PROCESS_TABLE_BLIND_SINCE
    if blind > PROCESS_TABLE_BLIND_LIMIT:
        raise WorkerError(
            f"{_PROCESS_TABLE_TIMEOUT_ERROR} (no process-table reading for "
            f"{blind:.0f} seconds across {_PROCESS_TABLE_TIMEOUTS} timed-out probes)"
        )
    return _PROCESS_TABLE_GROUPS.get(group_id, (0, 0))


def filesystem_free_bytes(path: Path) -> int:
    return max(0, shutil.disk_usage(path).free)


def manifest_record_bytes(records: object) -> int:
    if not isinstance(records, list):
        return 0
    return sum(
        value
        for item in records
        if isinstance(item, dict)
        and not isinstance((value := item.get("size")), bool)
        and isinstance(value, int)
        and value >= 0
    )


def job_disk_reservation_bytes(
    manifest: Mapping[str, object], maximum_result_bytes: int
) -> int:
    """Conservatively bound a job's peak private-workspace footprint."""
    sources = manifest_record_bytes(manifest.get("sources"))
    inputs = manifest_record_bytes(manifest.get("inputs"))
    # Preparation briefly stores both the normalized source tar and extracted
    # files. Packaging can briefly store a declared directory and its archive.
    return max(2 * sources + inputs, sources + inputs + 2 * maximum_result_bytes)


class ResourceReservation:
    def __init__(
        self,
        manager: "SchedulerResourceManager",
        disk_bytes: int,
    ) -> None:
        self._manager = manager
        self.disk_bytes = disk_bytes
        self._released = False

    def release(self) -> None:
        if self._released:
            return
        self._released = True
        self._manager.release(self)


class SchedulerResourceManager:
    """Coordinate staging and result disk reservations across all ten slots."""

    def __init__(
        self,
        work_root: Path,
        *,
        minimum_free_bytes: int,
        maximum_result_bytes: int,
        free_space_reader: Callable[[Path], int] = filesystem_free_bytes,
    ) -> None:
        self.work_root = work_root.expanduser().resolve()
        self.minimum_free_bytes = minimum_free_bytes
        self.maximum_result_bytes = maximum_result_bytes
        self.free_space_reader = free_space_reader
        self._condition = threading.Condition()
        self._reserved_disk_bytes = 0
        self._active_reservations = 0

    @property
    def reserved_disk_bytes(self) -> int:
        with self._condition:
            return self._reserved_disk_bytes

    def acquire(
        self,
        manifest: Mapping[str, object],
        stop_event: threading.Event | None,
        drain_event: threading.Event | None = None,
    ) -> ResourceReservation:
        disk_bytes = job_disk_reservation_bytes(
            manifest, self.maximum_result_bytes
        )
        with self._condition:
            while True:
                if stop_event is not None and stop_event.is_set():
                    raise WorkerShutdown(
                        "worker is shutting down while waiting for resource headroom"
                    )
                if drain_event is not None and drain_event.is_set():
                    raise WorkerShutdown(
                        "worker is draining while job waits for resource headroom"
                    )
                try:
                    free_bytes = self.free_space_reader(self.work_root)
                except OSError as exc:
                    raise WorkerError(
                        f"cannot inspect worker filesystem free space: {exc}"
                    ) from None
                disk_available = (
                    free_bytes
                    - self._reserved_disk_bytes
                    - disk_bytes
                    >= self.minimum_free_bytes
                )
                if disk_available:
                    self._reserved_disk_bytes += disk_bytes
                    self._active_reservations += 1
                    return ResourceReservation(self, disk_bytes)
                if self._active_reservations == 0 and not disk_available:
                    raise WorkerError(
                        "insufficient free space for job preparation and packaging "
                        f"while preserving the {self.minimum_free_bytes}-byte reserve"
                    )
                self._condition.wait(0.5)

    def release(self, reservation: ResourceReservation) -> None:
        with self._condition:
            self._reserved_disk_bytes -= reservation.disk_bytes
            self._active_reservations -= 1
            if (
                self._reserved_disk_bytes < 0
                or self._active_reservations < 0
            ):
                raise WorkerError("scheduler resource reservation accounting underflow")
            self._condition.notify_all()

    def require_free_reserve(self, path: Path, phase: str) -> None:
        try:
            free_bytes = self.free_space_reader(path)
        except OSError as exc:
            raise WorkerError(f"free-space check failed during {phase}: {exc}") from None
        if free_bytes < self.minimum_free_bytes:
            raise WorkerError(
                f"filesystem free space fell below reserve during {phase}"
            )


def terminate_remaining_process_group(
    group_id: int, grace_seconds: float = 2.0
) -> None:
    engine.terminate_group(
        group_id,
        exists=process_group_exists,
        error_type=WorkerError,
        host=engine.Host.MAC,
        terminate_grace=grace_seconds,
        kill_grace=grace_seconds,
        clock=time,
    )


def wait_for_analysis_process(
    process: subprocess.Popen[bytes],
    *,
    timeout: int,
    stop_event: threading.Event | None,
    maximum_memory: int,
    maximum_processes: int,
    resource_reader: Callable[[int], tuple[int, int]] | None = None,
    work_path: Path | None = None,
    minimum_free_bytes: int = DEFAULT_MIN_FREE_BYTES,
    free_space_reader: Callable[[Path], int] = filesystem_free_bytes,
) -> AnalysisOutcome:
    mac_launch.log_launched_group(process.pid, work_path)

    def should_stop() -> bool:
        return stop_event is not None and stop_event.is_set()

    outcome = engine.wait_for_process(
        process,
        host=engine.Host.MAC,
        error_type=WorkerError,
        timeout=timeout,
        should_stop=should_stop,
        work_path=work_path,
        minimum_free_bytes=minimum_free_bytes,
        free_space_reader=free_space_reader,
        maximum_memory=maximum_memory,
        maximum_processes=maximum_processes,
        resource_reader=resource_reader
        or (lambda group: process_group_resources(group, should_stop)),
        poll=_wait4_nohang,
        clock=time,
    )
    terminate_remaining_process_group(process.pid)
    return AnalysisOutcome(
        outcome.exit_code,
        outcome.usage,
        outcome.timed_out,
        outcome.interrupted,
        outcome.resource_limit,
        outcome.resource_monitor_error,
        outcome.peak_process_group_rss_bytes,
        outcome.peak_process_count,
        outcome.minimum_filesystem_free_bytes,
    )


def sandbox_command(
    command: Sequence[str],
    *,
    profile: Path | None,
    job_root: Path,
    source_root: Path,
    result_root: Path,
    environment: Mapping[str, str],
    datasets: Mapping[str, Path],
    cache_root: Path | None = None,
    proxy_port: int | None = None,
) -> list[str]:
    sandbox: engine.Sandbox = engine.MacSandbox(
        profile,
        job_root,
        source_root,
        result_root,
        environment,
        datasets,
        WORKER_ROOT,
        WorkerError,
        cache_root,
        proxy_port,
    )
    return sandbox.wrap(command)


def logical_command_record(
    task_name: str,
    embedded_execution: object | None,
    arguments: Sequence[str],
) -> dict[str, object]:
    """Describe execution without serializing private Mac paths."""
    if embedded_execution is None:
        return {
            "kind": "legacy-task",
            "task": task_name,
            "arguments": list(arguments),
        }
    specification = protocol.validate_execution(embedded_execution)
    return {
        "kind": "repo-task",
        "profile": specification["profile"],
        "family": specification["family"],
        "argv_template": list(specification["argv"]),
        "arguments": list(arguments),
        "datasets": list(specification["datasets"]),
    }


def scrub_private_paths(
    result_root: Path,
    *,
    datasets: Mapping[str, Path],
    job_root: Path,
    task_cache_root: Path | None = None,
) -> None:
    """Keep private Mac roots out of uploaded text results and diagnostics."""
    replacements: list[tuple[bytes, bytes]] = []
    if task_cache_root is not None:
        replacements.append((str(task_cache_root).encode(), b"{task-cache}"))
    for name, path in datasets.items():
        replacements.append(
            (str(path).encode(), f"{{dataset:{name}}}".encode())
        )
    replacements.extend(
        (
            (str(job_root).encode(), b"{job}"),
            (str(WORKER_ROOT).encode(), b"{worker-root}"),
            (str(Path.home()).encode(), b"{mac-home}"),
        )
    )
    for path in result_root.rglob("*"):
        if (
            path.is_symlink()
            or not path.is_file()
            or path.suffix.lower() not in TEXT_RESULT_SUFFIXES
        ):
            continue
        original = path.read_bytes()
        scrubbed = replace_paths_once(original, replacements)
        if scrubbed != original:
            path.write_bytes(scrubbed)


def validate_raw_result_bytes(result_root: Path, maximum_result_bytes: int) -> None:
    """Bound aggregate child output before reading, scrubbing, or archiving it."""
    total = 0
    for path in result_root.rglob("*"):
        if path.is_symlink():
            raise WorkerError(f"result contains a symlink: {path}")
        if not path.is_file():
            continue
        total += path.stat().st_size
        if total > maximum_result_bytes:
            raise WorkerError("job results exceed the total result limit")


def screen_raw_results(
    outcome: AnalysisOutcome,
    result_root: Path,
    maximum_result_bytes: int,
    *,
    datasets: Mapping[str, Path],
    job_root: Path,
    task_cache_root: Path | None,
) -> None:
    """Bound, then scrub, child output that may be published.

    An interrupted job's output is discarded and its lease left resumable. An
    error about that partial output would publish the job as failed instead.
    """
    if outcome.interrupted:
        return
    validate_raw_result_bytes(result_root, maximum_result_bytes)
    scrub_private_paths(
        result_root,
        datasets=datasets,
        job_root=job_root,
        task_cache_root=task_cache_root,
    )


def job_environment(
    manifest: Mapping[str, object],
    *,
    job_root: Path,
    source_root: Path,
    cache_root: Path,
    registry_proxy_port: int | None = None,
) -> dict[str, str]:
    """The complete child environment; nothing is inherited from the worker.

    Proxy variables appear only while the worker's registry proxy runs, which
    is only in sandboxed mode.
    """
    home_root = job_root / "home"
    return {
        "HOME": str(home_root),
        "TMPDIR": str(job_root / "tmp") + "/",
        "XDG_CACHE_HOME": str(cache_root),
        "XDG_CONFIG_HOME": str(home_root / ".config"),
        "LANG": "en_US.UTF-8",
        "LC_ALL": "en_US.UTF-8",
        "PATH": "/opt/homebrew/bin:/usr/bin:/bin:/usr/sbin:/sbin",
        "VAN_COMPUTE_CHILD_PYTHONPATH": str(source_root),
        "PYTHONNOUSERSITE": "1",
        "PYTHONDONTWRITEBYTECODE": "1",
        "VAN_COMPUTE_JOB_ID": str(manifest.get("id", "")),
        **registry_proxy.child_environment(registry_proxy_port),
    }


def execute_job(
    manifest: dict[str, object],
    *,
    source_root: Path,
    input_paths: Sequence[Path],
    input_values: Sequence[object | None],
    result_root: Path,
    python: str,
    timeout: int,
    nice: int,
    maximum_file_size: int,
    maximum_memory: int = DEFAULT_MAX_MEMORY_BYTES,
    maximum_processes: int = DEFAULT_MAX_PROCESSES,
    minimum_free_bytes: int = DEFAULT_MIN_FREE_BYTES,
    executables: Mapping[str, str] | None = None,
    datasets: Mapping[str, Path] | None = None,
    sandbox_profile: Path | None = None,
    stop_event: threading.Event | None = None,
    worker_id: str | None = None,
    allow_unsandboxed_dynamic: bool = False,
    task_cache_store: task_cache.TaskCacheStore | None = None,
    registry_proxy_port: int | None = None,
) -> tuple[int, dict[str, object]]:
    task_name = str(manifest.get("task", ""))
    arguments = manifest.get("arguments", [])
    inputs = manifest.get("inputs", [])
    if not isinstance(arguments, list) or not all(
        isinstance(item, str) for item in arguments
    ):
        raise WorkerError("job arguments are invalid")
    if not isinstance(inputs, list):
        raise WorkerError("job inputs are invalid")
    embedded_execution = manifest.get("execution")
    specification: dict[str, object] | None = None
    if embedded_execution is None:
        protocol.validate_inputs(task_name, inputs)
    else:
        specification = protocol.validate_execution(embedded_execution)
        if sandbox_profile is None and not allow_unsandboxed_dynamic:
            raise WorkerError(
                "repo-defined tasks require a validated sandbox profile; "
                "use the explicit unsandboxed escape hatch only after reviewing the risk"
            )
    configured_datasets = datasets or {}
    referenced_datasets = {
        match.group(1)
        for token in (() if specification is None else specification["argv"])
        if (match := re.fullmatch(r"\{dataset:([A-Za-z0-9_.-]+)\}", str(token)))
    }
    datasets = {
        name: configured_datasets[name]
        for name in referenced_datasets
        if name in configured_datasets
    }
    command = protocol.build_command(
        task_name,
        python=python,
        source_root=source_root,
        input_paths=input_paths,
        input_values=input_values,
        result_root=result_root,
        arguments=arguments,
        execution=embedded_execution,
        executables=executables,
        datasets=datasets,
    )
    job_root = source_root.parent.resolve()
    home_root = job_root / "home"
    temporary_root = job_root / "tmp"
    for path in (result_root, home_root, temporary_root):
        path.mkdir(parents=True, exist_ok=True, mode=0o700)
        os.chmod(path, 0o700)
    cache_request = (
        None if specification is None
        else task_cache.cache_request(manifest, specification)
    )
    cache_root, cache_scope = task_cache.job_cache(
        task_cache_store, cache_request, job_root / "cache"
    )
    environment = job_environment(
        manifest, job_root=job_root, source_root=source_root, cache_root=cache_root,
        registry_proxy_port=registry_proxy_port,
    )
    command = sandbox_command(
        command,
        profile=sandbox_profile,
        job_root=job_root,
        source_root=source_root,
        result_root=result_root,
        environment=environment,
        datasets=datasets,
        cache_root=cache_root,
        proxy_port=registry_proxy_port,
    )
    child_command = [
        sys.executable,
        str(Path(limited_child.__file__).resolve()),
        "worker",
        str(nice),
        str(timeout),
        str(maximum_file_size),
        str(maximum_memory),
        "--",
        *command,
    ]
    mac_launch.require_launch(stop_event, WorkerShutdown)
    started = utc_now()
    started_monotonic = time.monotonic()
    # The cache stays locked until the child and its process group are reaped.
    with cache_scope:
        mac_launch.require_launch(stop_event, WorkerShutdown)
        outcome = engine.run_child(
            child_command,
            cwd=source_root,
            environment=environment,
            result_root=result_root,
            supervise=lambda process: wait_for_analysis_process(
                process,
                timeout=timeout,
                stop_event=stop_event,
                maximum_memory=maximum_memory,
                maximum_processes=maximum_processes,
                work_path=job_root,
                minimum_free_bytes=minimum_free_bytes,
            ),
        )
    duration_seconds = time.monotonic() - started_monotonic
    execution = mac_execution_record.analysis_execution(
        manifest, outcome, task_name=task_name,
        worker=worker_id or socket.gethostname(), started=started,
        finished_at=utc_now(), duration_seconds=duration_seconds,
        resource_usage=child_resource_usage(outcome.usage, duration_seconds),
        watchdog_interval=RESOURCE_POLL_INTERVAL,
        command=logical_command_record(task_name, embedded_execution, arguments),
        inputs=inputs,
    )
    if cache_request is not None:
        execution["task_cache"] = cache_request.name
    (result_root / "execution.json").write_text(
        json.dumps(execution, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    screen_raw_results(
        outcome,
        result_root,
        maximum_file_size,
        datasets=datasets,
        job_root=job_root,
        task_cache_root=None if task_cache_store is None else task_cache_store.root,
    )
    return outcome.exit_code, execution


def real_declared_output(result_root: Path, relative: Path) -> Path | None:
    return engine.real_declared_output(result_root, relative, WorkerError)


def package_declared_output_directories(
    manifest: Mapping[str, object], result_root: Path, maximum_result_bytes: int
) -> dict[str, str]:
    return engine.package_output_directories(
        manifest,
        result_root,
        maximum_result_bytes,
        host=engine.Host.MAC,
        error_type=WorkerError,
    )


def validate_declared_outputs(
    manifest: Mapping[str, object], result_root: Path, *, require_all: bool
) -> None:
    engine.validate_declared_outputs(
        manifest,
        result_root,
        require_all=require_all,
        host=engine.Host.MAC,
        error_type=WorkerError,
    )


def expected_result_paths(
    manifest: dict[str, object], artifacts: Mapping[str, str]
) -> set[str] | None:
    embedded = manifest.get("execution")
    if embedded is None:
        return None
    specification = protocol.validate_execution(embedded)
    expected = {"stdout.txt", "stderr.txt", "execution.json"}
    for output in specification["outputs"]:
        output_text = str(output)
        expected.add(artifacts.get(output_text, output_text))
    return expected


def result_files(
    result_root: Path, maximum_file_size: int, *, expected: set[str] | None = None
) -> list[tuple[str, Path]]:
    return engine.result_files(
        result_root,
        maximum_file_size,
        expected=expected,
        host=engine.Host.MAC,
        error_type=WorkerError,
    )


def record_worker_failure(
    result_root: Path,
    manifest: dict[str, object],
    exc: Exception,
    *,
    worker_id: str | None = None,
) -> int:
    # The path is always the result child of our per-job TemporaryDirectory.
    # Drop untrusted or over-limit task output before publishing the failure.
    if result_root.exists():
        shutil.rmtree(result_root)
    result_root.mkdir(parents=True, exist_ok=True)
    if isinstance(exc, TransportUnavailable):
        # The retry signal is internal: preserve the old failure artifact's
        # exception class/message if an interrupted preparation is published.
        exc = (
            exc.__cause__
            if isinstance(exc.__cause__, Exception)
            else WorkerError(str(exc))
        )
    message = f"van-compute worker: {type(exc).__name__}: {exc}\n"
    (result_root / "stderr.txt").write_text(message, encoding="utf-8")
    (result_root / "stdout.txt").touch()
    execution = {
        "schema_version": protocol.SCHEMA_VERSION,
        "job_id": manifest.get("id"),
        "task": manifest.get("task"),
        "worker": worker_id or socket.gethostname(),
        "placement": "remote",
        "finished_at": utc_now(),
        "exit_code": 70,
        "worker_error": str(exc),
    }
    (result_root / "execution.json").write_text(
        json.dumps(execution, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    return 70


def make_remote(
    args: WorkerConfig,
    worker_id: str,
    multiplexer: SSHMultiplexer | None = None,
) -> RemoteQueue:
    return RemoteQueue(
        args.host,
        args.remote_cli,
        worker_id,
        remote_root=args.remote_root,
        connect_timeout=args.connect_timeout,
        multiplexer=multiplexer,
    )


def resource_manager_for_args(
    args: WorkerConfig, work_root: Path
) -> config.ResourceManager:
    configured = args.resource_manager
    if configured is not None:
        return configured
    return SchedulerResourceManager(
        work_root,
        minimum_free_bytes=args.min_free_bytes,
        maximum_result_bytes=args.max_result_bytes,
    )


def task_cache_store_for(args: WorkerConfig) -> task_cache.TaskCacheStore | None:
    if args.task_cache_root is None:
        return None
    return task_cache.TaskCacheStore(args.task_cache_root, args.task_cache_max_bytes)


def run_claimed_job(
    args: WorkerConfig,
    remote: RemoteQueue,
    manifest: dict[str, object],
    stop_event: threading.Event | None = None,
) -> dict[str, object]:
    work_root = args.work_root.expanduser().resolve()
    work_root.mkdir(parents=True, exist_ok=True)
    os.chmod(work_root, 0o700)
    job_id = str(manifest.get("id", ""))
    if not JOB_ID_RE.fullmatch(job_id):
        raise WorkerError("job manifest has an invalid id")
    lease_token = manifest_lease_token(manifest)
    resources = resource_manager_for_args(args, work_root)
    cache_store = task_cache_store_for(args)
    attempt_started = time.monotonic()
    with tempfile.TemporaryDirectory(prefix=f"{job_id}-", dir=work_root) as temporary:
        job_root = Path(temporary)
        os.chmod(job_root, 0o700)
        result_root = job_root / "result"
        artifacts: dict[str, str] = {}
        timing = {
            "resource_admission_seconds": 0.0,
            "source_input_preparation_seconds": 0.0,
            "analysis_seconds": 0.0,
            "packaging_seconds": 0.0,
            "result_upload_seconds_excluding_execution_json": 0.0,
        }
        phase = "preparation"
        phase_started = time.monotonic()
        reservation: config.Reservation | None = None
        try:
            if stop_event is not None and stop_event.is_set():
                raise WorkerShutdown("worker is shutting down before job start")
            admission_started = time.monotonic()
            admission_stop_event = args.resource_admission_stop_event
            reservation = resources.acquire(manifest, stop_event, admission_stop_event)
            if admission_stop_event is not None and admission_stop_event.is_set():
                raise WorkerShutdown(
                    "worker began draining before admitted job preparation"
                )
            timing["resource_admission_seconds"] = bounded_seconds(admission_started)
            source_root, input_paths, values = prepare_job(remote, manifest, job_root)
            resources.require_free_reserve(job_root, "job preparation")
            timing["source_input_preparation_seconds"] = bounded_seconds(phase_started)
            phase = "analysis"
            phase_started = time.monotonic()
            exit_code, execution = execute_job(
                manifest,
                source_root=source_root,
                input_paths=input_paths,
                input_values=values,
                result_root=result_root,
                python=args.python,
                timeout=args.timeout,
                nice=args.nice,
                maximum_file_size=args.max_result_bytes,
                maximum_memory=args.max_memory_bytes,
                maximum_processes=args.max_processes,
                minimum_free_bytes=args.min_free_bytes,
                executables=args.executables,
                datasets=args.datasets,
                sandbox_profile=args.sandbox_profile,
                stop_event=stop_event,
                worker_id=remote.worker,
                allow_unsandboxed_dynamic=args.allow_unsandboxed_dynamic,
                task_cache_store=cache_store,
                registry_proxy_port=args.registry_proxy_port,
            )
            if execution.get("interrupted"):
                raise WorkerShutdown(
                    "worker shutdown interrupted analysis; leaving lease resumable"
                )
            timing["analysis_seconds"] = float(
                execution.get("duration_seconds", bounded_seconds(phase_started))
            )
            phase = "packaging"
            phase_started = time.monotonic()
            resources.require_free_reserve(job_root, "result packaging")
            validate_declared_outputs(manifest, result_root, require_all=exit_code == 0)
            artifacts = package_declared_output_directories(
                manifest, result_root, args.max_result_bytes
            )
            resources.require_free_reserve(job_root, "result packaging")
            if artifacts:
                execution["output_artifacts"] = artifacts
                (result_root / "execution.json").write_text(
                    json.dumps(execution, indent=2, sort_keys=True) + "\n",
                    encoding="utf-8",
                )
            scrub_private_paths(
                result_root,
                datasets=args.datasets,
                job_root=job_root,
                task_cache_root=args.task_cache_root,
            )
            files = result_files(
                result_root,
                args.max_result_bytes,
                expected=expected_result_paths(manifest, artifacts),
            )
            timing["packaging_seconds"] = bounded_seconds(phase_started)
        except WorkerShutdown:
            raise
        except Exception as exc:
            timing[
                (
                    f"{phase}_seconds"
                    if phase != "preparation"
                    else "source_input_preparation_seconds"
                )
            ] = bounded_seconds(phase_started)
            print(
                f"van-compute-worker[{remote.worker}] local job error: "
                f"{type(exc).__name__}: {exc}",
                file=sys.stderr,
                flush=True,
            )
            exit_code = record_worker_failure(
                result_root, manifest, exc, worker_id=remote.worker
            )
            artifacts = {}
            failure_packaging_started = time.monotonic()
            scrub_private_paths(
                result_root,
                datasets=args.datasets,
                job_root=job_root,
                task_cache_root=args.task_cache_root,
            )
            files = result_files(
                result_root,
                args.max_result_bytes,
                expected=expected_result_paths(manifest, artifacts),
            )
            timing["packaging_seconds"] = round(
                timing["packaging_seconds"]
                + bounded_seconds(failure_packaging_started),
                6,
            )
            execution = json.loads(
                (result_root / "execution.json").read_text(encoding="utf-8")
            )
        finally:
            if reservation is not None:
                reservation.release()

        execution["timing"] = {
            **timing,
            "worker_attempt_active_seconds": None,
            "worker_attempt_active_note": (
                "from post-claim staging through non-telemetry result uploads; "
                "excludes final execution.json upload and queue finish"
            ),
            "packaging_note": (
                "validation, redaction, result enumeration, and directory archiving; "
                "excludes final telemetry serialization"
            ),
        }
        execution_path = result_root / "execution.json"
        execution_path.write_text(
            json.dumps(execution, indent=2, sort_keys=True) + "\n", encoding="utf-8"
        )
        scrub_private_paths(
            result_root,
            datasets=args.datasets,
            job_root=job_root,
            task_cache_root=args.task_cache_root,
        )
        files = result_files(
            result_root,
            args.max_result_bytes,
            expected=expected_result_paths(manifest, artifacts),
        )
        uploaded: list[str] = []
        upload_started = time.monotonic()
        for relative, path in files:
            if relative == "execution.json":
                continue
            remote.put_result(job_id, relative, path, lease_token=lease_token)
            uploaded.append(relative)
        timing["result_upload_seconds_excluding_execution_json"] = bounded_seconds(
            upload_started
        )
        execution["timing"].update(timing)
        execution["timing"]["worker_attempt_active_seconds"] = bounded_seconds(
            attempt_started
        )
        execution_path.write_text(
            json.dumps(execution, indent=2, sort_keys=True) + "\n", encoding="utf-8"
        )
        scrub_private_paths(
            result_root,
            datasets=args.datasets,
            job_root=job_root,
            task_cache_root=args.task_cache_root,
        )
        files = result_files(
            result_root,
            args.max_result_bytes,
            expected=expected_result_paths(manifest, artifacts),
        )
        remote.put_result(
            job_id, "execution.json", execution_path, lease_token=lease_token
        )
        uploaded.append("execution.json")
        completed = remote.finish(job_id, exit_code, uploaded, lease_token=lease_token)
        outcome = {
            "ok": exit_code == 0,
            "worker": remote.worker,
            "job": job_id,
            "execution": execution,
            "state": completed.get("state"),
            "results": uploaded,
        }
    # After every phase timing and upload: eviction never slows a job's result.
    task_cache.prune_quietly(
        cache_store, 2 * args.min_free_bytes, label=f"van-compute-worker[{remote.worker}]"
    )
    return outcome


def run_once(args: WorkerConfig) -> dict[str, object]:
    remote = make_remote(args, args.worker)
    remote.heartbeat()
    manifest = remote.claim()
    if manifest is None:
        return {"ok": True, "worker": args.worker, "job": None}
    heartbeat_stop = threading.Event()

    def heartbeat_loop() -> None:
        while not heartbeat_stop.wait(args.heartbeat_interval):
            try:
                remote.heartbeat()
            except Exception as exc:
                print(
                    f"van-compute-worker[{remote.worker}] heartbeat: {exc}",
                    file=sys.stderr,
                    flush=True,
                )

    heartbeat_thread = threading.Thread(
        target=heartbeat_loop,
        name=f"van-compute-heartbeat-{remote.worker}",
    )
    heartbeat_thread.start()
    audit = LeaseAudit(remote, args.heartbeat_interval, transport_errors=(TransportUnavailable,))
    try:
        return audit.wrap(run_claimed_job)(args, remote, manifest)
    finally:
        heartbeat_stop.set()
        heartbeat_thread.join()
        audit.close()


class PersistentScheduler:
    """Run exactly ten equal worker identities until asked to stop."""

    def __init__(
        self,
        args: WorkerConfig,
        *,
        stop_event: threading.Event,
        drain_event: threading.Event | None = None,
        multiplexer: SSHMultiplexer | None = None,
        multiplexers: Sequence[SSHMultiplexer] | None = None,
        remote_factory: Callable[[str], RemoteQueue] | None = None,
        job_runner: Callable[
            [WorkerConfig, RemoteQueue, dict[str, object], threading.Event],
            dict[str, object],
        ] = run_claimed_job,
    ) -> None:
        self.stop_event = stop_event
        self.drain_event = drain_event or threading.Event()
        self.args = replace(args, resource_admission_stop_event=self.drain_event)
        self.multiplexers = list(
            multiplexers or ([] if multiplexer is None else [multiplexer])
        )
        if remote_factory is not None:
            self.remotes = [
                remote_factory(f"{args.worker}.{index:02d}")
                for index in range(SCHEDULER_SLOTS)
            ]
            self.coordinator = remote_factory(args.worker)
        else:
            self.remotes = [
                make_remote(
                    args,
                    f"{args.worker}.{index:02d}",
                    (
                        self.multiplexers[index % len(self.multiplexers)]
                        if self.multiplexers
                        else None
                    ),
                )
                for index in range(SCHEDULER_SLOTS)
            ]
            self.coordinator = make_remote(
                args,
                args.worker,
                self.multiplexers[-1] if self.multiplexers else None,
            )
        retry_base = min(max(1.0, args.poll_interval), RECOVERY_BACKOFF_CAP)
        self.retry_gate = HostRetryGate(
            base=retry_base,
            cap=RECOVERY_BACKOFF_CAP,
        )
        self.lease_audit = LeaseAudit(self.coordinator, args.heartbeat_interval,
                                      stop_event=stop_event, transport_errors=(TransportUnavailable,))
        self.job_runner = self.lease_audit.wrap(job_runner)
        for remote in [*self.remotes, self.coordinator]:
            remote.retry_gate = self.retry_gate
            remote.stop_event = self.stop_event
            remote.drain_event = self.drain_event
        self._futures: dict[str, Future[dict[str, object]] | None] = {
            remote.worker: None for remote in self.remotes
        }
        self._needs_probe: set[str] = {remote.worker for remote in self.remotes}
        self._probe_retry_at: dict[str, float] = {}
        self._dispatch_index = 0
        self._slot_changed = threading.Event()
        self._busy: set[str] = set()
        self._busy_lock = threading.Lock()

    def busy_count(self) -> int:
        with self._busy_lock:
            return len(self._busy)

    def _set_busy(self, worker_id: str, busy: bool) -> None:
        with self._busy_lock:
            if busy:
                self._busy.add(worker_id)
            else:
                self._busy.discard(worker_id)

    def _run_slot_job(
        self, remote: RemoteQueue, manifest: dict[str, object]
    ) -> dict[str, object]:
        self._set_busy(remote.worker, True)
        try:
            return self.job_runner(self.args, remote, manifest, self.stop_event)
        finally:
            self._set_busy(remote.worker, False)
            self._slot_changed.set()

    def _reap_jobs(self) -> None:
        for remote in self.remotes:
            future = self._futures[remote.worker]
            if future is None or not future.done():
                continue
            try:
                future.result()
            except Exception as exc:
                # An interrupted upload/finish may have left this exact slot's
                # lease running. Probe it first so only that identity resumes.
                self._needs_probe.add(remote.worker)
                self._probe_retry_at.pop(remote.worker, None)
                print(
                    f"van-compute-worker[{remote.worker}]: {type(exc).__name__}: {exc}",
                    file=sys.stderr,
                    flush=True,
                )
            self._futures[remote.worker] = None

    def _next_free_remote(self) -> RemoteQueue | None:
        # Rotate recovery probes too: one corrupt/stuck exact-slot lease must
        # not starve the other nine identities indefinitely.
        now = time.monotonic()
        for offset in range(SCHEDULER_SLOTS):
            index = (self._dispatch_index + offset) % SCHEDULER_SLOTS
            remote = self.remotes[index]
            if (
                remote.worker in self._needs_probe
                and self._probe_retry_at.get(remote.worker, 0.0) <= now
                and self._futures[remote.worker] is None
            ):
                self._dispatch_index = (index + 1) % SCHEDULER_SLOTS
                return remote
        for offset in range(SCHEDULER_SLOTS):
            index = (self._dispatch_index + offset) % SCHEDULER_SLOTS
            remote = self.remotes[index]
            if (
                remote.worker not in self._needs_probe
                and self._futures[remote.worker] is None
            ):
                self._dispatch_index = (index + 1) % SCHEDULER_SLOTS
                return remote
        return None

    def _dispatch_loop(self, executor: ThreadPoolExecutor) -> None:
        while not self.stop_event.is_set():
            self._reap_jobs()
            if self.drain_event.is_set():
                if all(future is None for future in self._futures.values()):
                    self.stop_event.set()
                    return
                self._slot_changed.clear()
                self._slot_changed.wait(min(1.0, self.args.poll_interval))
                continue
            remote = self._next_free_remote()
            if remote is None:
                self._slot_changed.clear()
                self._slot_changed.wait(min(1.0, self.args.poll_interval))
                continue
            try:
                manifest = remote.claim()
            except Exception as exc:
                self._needs_probe.add(remote.worker)
                self._probe_retry_at[remote.worker] = time.monotonic() + max(
                    1.0, self.args.poll_interval
                )
                print(
                    f"van-compute-worker[{remote.worker}] claim: "
                    f"{type(exc).__name__}: {exc}",
                    file=sys.stderr,
                    flush=True,
                )
                continue
            self._needs_probe.discard(remote.worker)
            self._probe_retry_at.pop(remote.worker, None)
            if self.drain_event.is_set():
                # A claim RPC already in flight may complete after drain was
                # requested. Leave its exact-slot lease untouched; the
                # installer will detect it and restart this release to resume.
                if manifest is not None:
                    self._needs_probe.add(remote.worker)
                    self._probe_retry_at.pop(remote.worker, None)
                self.stop_event.set()
                return
            if manifest is None:
                # Complete every startup/recovery probe once so an older job
                # owned by a later slot cannot be stranded. Otherwise one
                # empty claim proves the global queued directory is empty.
                if self._needs_probe:
                    retry_at = min(
                        self._probe_retry_at.get(worker_id, 0.0)
                        for worker_id in self._needs_probe
                    )
                    retry_delay = max(0.0, retry_at - time.monotonic())
                    if retry_delay > 0:
                        self._slot_changed.clear()
                        self._slot_changed.wait(min(1.0, retry_delay))
                    continue
                self._slot_changed.clear()
                self._slot_changed.wait(self.args.poll_interval)
                continue
            future = executor.submit(self._run_slot_job, remote, manifest)
            future.add_done_callback(lambda _future: self._slot_changed.set())
            self._futures[remote.worker] = future
            # A claimed job means more may be queued. Immediately fill another
            # free slot instead of waiting for the poll interval.

    def _busy_heartbeat_loop(self, remote: RemoteQueue) -> None:
        while not self.stop_event.wait(self.args.heartbeat_interval):
            with self._busy_lock:
                busy = remote.worker in self._busy
            if not busy:
                continue
            try:
                remote.heartbeat()
            except Exception as exc:
                print(
                    f"van-compute-worker[{remote.worker}] heartbeat: {exc}",
                    file=sys.stderr,
                    flush=True,
                )

    def _coordinator_loop(self) -> None:
        while not self.stop_event.is_set():
            try:
                self.coordinator.heartbeat(
                    slots_total=SCHEDULER_SLOTS,
                    slots_busy=self.busy_count(),
                )
            except Exception as exc:
                print(
                    f"van-compute-worker[{self.args.worker}] capacity heartbeat: {exc}",
                    file=sys.stderr,
                    flush=True,
                )
            self.stop_event.wait(self.args.heartbeat_interval)

    def serve(self) -> None:
        threads: list[threading.Thread] = []
        for remote in self.remotes:
            threads.append(
                threading.Thread(
                    target=self._busy_heartbeat_loop,
                    args=(remote,),
                    name=f"van-compute-heartbeat-{remote.worker}",
                )
            )
        threads.append(
            threading.Thread(
                target=self._coordinator_loop,
                name="van-compute-capacity-heartbeat",
            )
        )
        for thread in threads:
            thread.start()
        try:
            with ThreadPoolExecutor(
                max_workers=SCHEDULER_SLOTS,
                thread_name_prefix="van-compute-job",
            ) as executor:
                self._dispatch_loop(executor)
        finally:
            self.stop_event.set()
            self._slot_changed.set()
            for thread in threads:
                thread.join()
            self.lease_audit.close()


def run_scheduler(
    args: WorkerConfig,
    *,
    stop_event: threading.Event | None = None,
    drain_event: threading.Event | None = None,
    multiplexer: SSHMultiplexer | None = None,
    multiplexers: Sequence[SSHMultiplexer] | None = None,
    remote_factory: Callable[[str], RemoteQueue] | None = None,
    job_runner: Callable[
        [WorkerConfig, RemoteQueue, dict[str, object], threading.Event],
        dict[str, object],
    ] = run_claimed_job,
) -> None:
    stop_event = stop_event or threading.Event()
    scheduler = PersistentScheduler(
        args,
        stop_event=stop_event,
        drain_event=drain_event,
        multiplexer=multiplexer,
        multiplexers=multiplexers,
        remote_factory=remote_factory,
        job_runner=job_runner,
    )
    scheduler.serve()


def parse_dataset_entry(entry: str) -> tuple[str, Path]:
    name, separator, raw_path = entry.partition("=")
    if not separator or not DATASET_NAME_RE.fullmatch(name) or not raw_path:
        raise WorkerError("--dataset must be NAME=/absolute/read-only/path")
    unresolved = Path(raw_path).expanduser()
    if not unresolved.is_absolute():
        raise WorkerError("--dataset must be NAME=/absolute/read-only/path")
    path = unresolved.resolve()
    if not path.exists():
        raise WorkerError(f"dataset {name!r} does not exist: {path}")
    return name, path


def load_datasets(config: Path | None, entries: Sequence[str]) -> dict[str, Path]:
    datasets: dict[str, Path] = {}
    if config is not None:
        config = config.expanduser().resolve()
        try:
            payload = json.loads(config.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            raise WorkerError(f"cannot read dataset config {config}: {exc}") from None
        if not isinstance(payload, dict) or set(payload) != {"datasets"}:
            raise WorkerError("dataset config must contain only a 'datasets' object")
        records = payload["datasets"]
        if not isinstance(records, dict):
            raise WorkerError("dataset config 'datasets' must be an object")
        for name, raw_path in records.items():
            if not isinstance(name, str) or not isinstance(raw_path, str):
                raise WorkerError("dataset config names and paths must be strings")
            parsed_name, path = parse_dataset_entry(f"{name}={raw_path}")
            datasets[parsed_name] = path
    for entry in entries:
        name, path = parse_dataset_entry(entry)
        datasets[name] = path
    if len(datasets) > 16:
        raise WorkerError("at most 16 datasets may be configured")
    return datasets


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument(
        "--serve",
        action="store_true",
        help=f"run the persistent {SCHEDULER_SLOTS}-slot scheduler",
    )
    mode.add_argument(
        "--run-once",
        action="store_true",
        help="claim at most one job and exit (the backward-compatible default)",
    )
    parser.add_argument("--host", default=os.environ.get("VAN_COMPUTE_HOST", DEFAULT_HOST))
    parser.add_argument("--remote-cli", default=os.environ.get("VAN_COMPUTE_REMOTE_CLI", DEFAULT_REMOTE_CLI))
    parser.add_argument("--remote-root", default=os.environ.get("VAN_COMPUTE_ROOT"))
    parser.add_argument("--worker", default=os.environ.get("VAN_COMPUTE_WORKER", socket.gethostname().split(".")[0]))
    parser.add_argument("--work-root", type=Path, default=DEFAULT_WORK_ROOT)
    parser.add_argument("--task-cache-root", type=Path, default=task_cache.MAC_DEFAULT_ROOT)
    parser.add_argument(
        "--task-cache-max-bytes", type=int, default=task_cache.MAC_DEFAULT_MAX_BYTES
    )
    parser.add_argument("--control-path", type=Path, default=DEFAULT_CONTROL_PATH)
    parser.add_argument("--python", default=os.environ.get("VAN_COMPUTE_PYTHON", "/opt/homebrew/bin/python3"))
    parser.add_argument("--sqlite3", default="/usr/bin/sqlite3")
    parser.add_argument("--rg", default="/opt/homebrew/bin/rg")
    parser.add_argument("--jadx", default="/opt/homebrew/bin/jadx")
    parser.add_argument("--timeout", type=int, default=DEFAULT_TIMEOUT)
    parser.add_argument("--connect-timeout", type=int, default=5)
    parser.add_argument("--nice", type=int, default=10)
    parser.add_argument("--max-result-bytes", type=int, default=DEFAULT_MAX_RESULT_BYTES)
    parser.add_argument("--max-memory-bytes", type=int, default=DEFAULT_MAX_MEMORY_BYTES)
    parser.add_argument("--max-processes", type=int, default=DEFAULT_MAX_PROCESSES)
    parser.add_argument("--min-free-bytes", type=int, default=DEFAULT_MIN_FREE_BYTES)
    parser.add_argument("--heartbeat-interval", type=float, default=DEFAULT_HEARTBEAT_INTERVAL)
    parser.add_argument("--poll-interval", type=float, default=DEFAULT_POLL_INTERVAL)
    parser.add_argument("--dataset-config", type=Path)
    parser.add_argument("--dataset", action="append", default=[], metavar="NAME=PATH")
    parser.add_argument(
        "--sandbox-profile",
        type=Path,
        help="experimental sandbox-exec profile; any profile error fails the job closed",
    )
    parser.add_argument(
        "--allow-unsandboxed-dynamic",
        action="store_true",
        help=argparse.SUPPRESS,
    )
    return parser


def _validated_runtime_config(args) -> WorkerConfig:
    if not 1 <= args.timeout <= 24 * 60 * 60:
        raise WorkerError("--timeout must be from 1 second through 24 hours")
    if not 0 <= args.nice <= 19:
        raise WorkerError("--nice must be from 0 through 19")
    if not 1024 <= args.max_result_bytes <= protocol.MAX_RESULT_BYTES:
        raise WorkerError("--max-result-bytes must be from 1 KiB through 128 MiB")
    if not 256 * 1024 * 1024 <= args.max_memory_bytes <= 64 * 1024 * 1024 * 1024:
        raise WorkerError("--max-memory-bytes must be from 256 MiB through 64 GiB")
    if not 1 <= args.max_processes <= 4096:
        raise WorkerError("--max-processes must be from 1 through 4096")
    if not 1024 * 1024 * 1024 <= args.min_free_bytes <= 10 * 1024**4:
        raise WorkerError("--min-free-bytes must be from 1 GiB through 10 TiB")
    if not 1 <= args.heartbeat_interval <= 40:
        raise WorkerError("--heartbeat-interval must be from 1 through 40 seconds")
    if not 1 <= args.poll_interval <= 300:
        raise WorkerError("--poll-interval must be from 1 through 300 seconds")
    if not DATASET_NAME_RE.fullmatch(args.worker) or len(args.worker) > 60:
        raise WorkerError(
            "--worker must be a safe name no longer than 60 characters"
        )
    executables = {
        "python": args.python,
        "sqlite3": args.sqlite3,
        "rg": args.rg,
        "jadx": args.jadx,
    }
    for family, executable in executables.items():
        path = Path(executable)
        if not path.is_file() or not os.access(path, os.X_OK):
            raise WorkerError(f"{family} executable does not exist: {executable}")
    datasets = load_datasets(args.dataset_config, args.dataset)
    if (
        args.sandbox_profile is not None
        and not args.sandbox_profile.expanduser().is_file()
    ):
        raise WorkerError(f"sandbox profile does not exist: {args.sandbox_profile}")
    work_root = args.work_root.expanduser().resolve()
    work_root.mkdir(parents=True, exist_ok=True, mode=0o700)
    os.chmod(work_root, 0o700)
    resource_manager = SchedulerResourceManager(
        work_root,
        minimum_free_bytes=args.min_free_bytes,
        maximum_result_bytes=args.max_result_bytes,
    )
    if args.task_cache_max_bytes < 1:
        raise WorkerError("--task-cache-max-bytes must be positive")
    try:
        args.task_cache_root = task_cache.start_store(
            args.task_cache_root,
            args.task_cache_max_bytes,
            work_root,
            2 * args.min_free_bytes,
            label="van-compute-worker",
        )
    except task_cache.TaskCacheError as exc:
        raise WorkerError(str(exc)) from None
    return WorkerConfig.from_namespace(
        args,
        work_root=work_root,
        executables=executables,
        datasets=datasets,
        resource_manager=resource_manager,
    )


def _scheduler_signal_handlers(stop_event, drain_event):
    def request_stop(signum: int, _frame: object) -> None:
        print(
            f"van-compute-worker: received signal {signum}; stopping jobs cleanly",
            file=sys.stderr,
            flush=True,
        )
        stop_event.set()

    def request_drain(signum: int, _frame: object) -> None:
        print(
            f"van-compute-worker: received signal {signum}; draining without new claims",
            file=sys.stderr,
            flush=True,
        )
        drain_event.set()

    return {
        signal.SIGTERM: signal.signal(signal.SIGTERM, request_stop),
        signal.SIGINT: signal.signal(signal.SIGINT, request_stop),
        signal.SIGUSR1: signal.signal(signal.SIGUSR1, request_drain),
    }


def _serve_persistent(runtime_config: WorkerConfig) -> None:
    """Run the scheduler under the host-wide lock until a stop signal."""
    private_root = runtime_config.work_root.expanduser().resolve().parent
    private_root.mkdir(parents=True, exist_ok=True, mode=0o700)
    os.chmod(private_root, 0o700)
    lock_path = private_root / "scheduler.lock"
    with lock_path.open("a+", encoding="utf-8") as lock:
        os.chmod(lock_path, 0o600)
        try:
            fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise WorkerError(
                "another persistent scheduler is already running"
            ) from None
        stop_event = threading.Event()
        drain_event = threading.Event()

        previous_handlers = _scheduler_signal_handlers(stop_event, drain_event)
        multiplexers = [
            SSHMultiplexer(
                runtime_config.host,
                runtime_config.control_path.with_name(
                    f"{runtime_config.control_path.name}.{index}"
                ),
                connect_timeout=runtime_config.connect_timeout,
            )
            for index in range(SSH_CONTROL_CONNECTIONS)
        ]
        try:
            # Establish lazily through the host-wide retry gate. Starting
            # offline must not turn into a launchd restart storm.
            print(
                json.dumps(
                    {
                        "ok": True,
                        "mode": "persistent",
                        "worker": runtime_config.worker,
                        "slots": SCHEDULER_SLOTS,
                        "ssh_control_connections": SSH_CONTROL_CONNECTIONS,
                    },
                    sort_keys=True,
                ),
                flush=True,
            )
            run_scheduler(
                runtime_config,
                stop_event=stop_event,
                drain_event=drain_event,
                multiplexers=multiplexers,
            )
        finally:
            stop_event.set()
            for multiplexer in multiplexers:
                multiplexer.close()
            for signum, handler in previous_handlers.items():
                signal.signal(signum, handler)


def main(argv: Sequence[str] | None = None) -> int:
    raw_arguments = list(argv) if argv is not None else sys.argv[1:]
    os.umask(0o077)
    parser = build_parser()
    args = parser.parse_args(raw_arguments)
    try:
        runtime_config = _validated_runtime_config(args)
        # Wraps both branches and outlives every job: the scheduler returns
        # only after its executor has reaped all children.
        with registry_proxy.sandbox_registry_proxy(
            runtime_config.sandbox_profile is not None
        ) as proxy_port:
            runtime_config = replace(runtime_config, registry_proxy_port=proxy_port)
            if not runtime_config.serve:
                payload = run_once(runtime_config)
                print(json.dumps(payload, indent=2, sort_keys=True))
                return 0 if payload.get("ok") else 1
            _serve_persistent(runtime_config)
        return 0
    except (
        OSError,
        subprocess.SubprocessError,
        WorkerError,
        protocol.ProtocolError,
    ) as exc:
        print(f"van-compute-worker: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
