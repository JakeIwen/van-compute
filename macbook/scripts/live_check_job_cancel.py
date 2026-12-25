#!/usr/bin/env python3
"""Post-deploy live check of job cancellation on the real Mac and Pi.

Run on the Mac after a deploy, never from the test suite.  It submits jobs of
its own sleeping task (from a private source root it writes on the Pi and
removes afterwards) and cancels them (1) while queued, (2) while running on a Mac
slot, and (3) while running on the Pi, for which it drains and stops the Mac
worker and always restores it.  It acts only on job ids it submitted and
reports every foreign job id it saw; other sessions' jobs falling back to the
Pi while the Mac is away is ordinary placement.  Process-group proof uses the
launch lines both hosts log (Mac worker stderr log, broker journal).

Prints one JSON report; exits 0 only if every stage it ran passed.
`--dry-run` prints the plan and touches nothing.
"""

from __future__ import annotations

import argparse
import base64
from dataclasses import dataclass, field
import json
import os
from pathlib import Path
import plistlib
import re
import signal
import subprocess
import sys
import time
from typing import Callable, Iterable, Sequence

from van_compute_installer.worker_unload import (
    service_state, unload_and_wait, unload_bound_seconds, wait_until_unloaded,
)

PI_HOST = "vanpi"
PI_COMPUTE = "/home/pi/van_compute/scripts/pi_compute.py"
QUEUE_CLI = "/home/pi/van_compute/scripts/van_compute.py"
QUEUE_ROOT = "/home/pi/dev/obd-things/tmp/compute"
LABEL = "com.jacobr.van-compute-worker"
PLIST = Path.home() / "Library/LaunchAgents" / f"{LABEL}.plist"
PLIST_TEMPLATE = Path(__file__).resolve().parents[1] / "launchagents" / f"{LABEL}.plist"
WORKER_LOG = Path.home() / "Library/Caches/van-compute/logs/worker.stderr.log"
MAC_BASE = "m4mac"
PI_WORKER = "vanpi-local.00"
# The check brings its own task: a repository task such as `repo-tests` is still
# staging its source when a Mac slot shows it running, and ends within a second
# on the Pi, so neither host would hold a process group to cancel.
LIVE_ROOT = "/home/pi/.cache/van-compute-cancel-live"
TASK = "cancel-live-sleeper"
LIVE_FILES = {
    "sleeper.py": (
        "import subprocess, sys, time\n"
        "if len(sys.argv) == 1:  # one descendant, so a cancel has more than the leader to clear\n"
        "    subprocess.Popen([sys.executable, sys.argv[0], 'descendant'])\n"
        "time.sleep(900)\n"
    ),
    ".van-compute.json": json.dumps({"schema_version": 1, "tasks": [{
        "name": TASK, "description": "Job-cancel live check: sleep until cancelled.",
        "profile": "python-script", "source_paths": ["sleeper.py"],
        "argv": ["{source:sleeper.py}"], "outputs": [],
        "minimum_inputs": 0, "maximum_inputs": 0,
    }]}) + "\n",
}
RUN_TASK = f"{PI_COMPUTE} run {TASK} --source-root {LIVE_ROOT}"
LAUNCH_WAIT_SECONDS = 120
OVERALL_SECONDS = 20 * 60
LEASE_AND_GRACE_SECONDS = 80
STALE_AGE_SECONDS = 300
FRESH_HEARTBEAT_SECONDS = 45

# Read-only: lists every queued/ and running/ entry with its worker.
PREFLIGHT = (
    "/usr/bin/python3 -I -c 'import json, pathlib, sys\n"
    "root = pathlib.Path(sys.argv[1])\n"
    "for state in (\"queued\", \"running\"):\n"
    "    for job in sorted((root / state).iterdir()):\n"
    "        try:\n"
    "            worker = json.loads((job / \"manifest.json\").read_text()).get(\"worker\")\n"
    "        except Exception:\n"
    "            worker = None\n"
    "        print(json.dumps({\"id\": job.name, \"state\": state, \"worker\": worker}))\n"
    f"' {QUEUE_ROOT}"
)
MAC_LAUNCH_RE = re.compile(r"launched process group (\d+) in (\S+)")


# -- pure helpers (unit tested) ---------------------------------------------------


@dataclass(frozen=True)
class Entry:
    id: str
    state: str
    worker: str | None


def parse_listing(text: str) -> list[Entry]:
    entries = []
    for line in text.splitlines():
        if line.strip():
            item = json.loads(line)
            entries.append(Entry(str(item["id"]), str(item["state"]), item.get("worker")))
    return entries


def mac_work(entries: Iterable[Entry], base: str = MAC_BASE) -> list[Entry]:
    return [
        entry for entry in entries
        if entry.worker is not None and (entry.worker == base or entry.worker.startswith(f"{base}."))
    ]


def unattributed_running(entries: Iterable[Entry]) -> list[Entry]:
    """Running jobs whose owner could not be read: they might be on the Mac."""
    return [entry for entry in entries if entry.state == "running" and not entry.worker]


def foreign_ids(entries: Iterable[Entry], own: Iterable[str]) -> list[str]:
    mine = set(own)
    return sorted({entry.id for entry in entries if entry.id not in mine and not entry.id.startswith(".")})


def mac_launch_group(log_text: str, job_id: str) -> int | None:
    """The last pgid the Mac worker logged launching for this job."""
    found = None
    for match in MAC_LAUNCH_RE.finditer(log_text):
        if match.group(2).startswith(f"{job_id}-"):
            found = int(match.group(1))
    return found


def pi_launch(journal_text: str, job_id: str) -> tuple[int, str | None] | None:
    """(pgid, leader start) from the broker's job-launched journal line."""
    found = None
    for line in journal_text.splitlines():
        try:
            payload = json.loads(line)
        except json.JSONDecodeError:
            continue
        if payload.get("action") == "job-launched" and payload.get("job") == job_id:
            found = (int(payload["group"]), payload.get("leader_start"))
    return found


def lease_lost_logged(log_text: str, job_id: str) -> bool:
    return f"job {job_id} attempt" in log_text and "no longer leased" in log_text


def coordinator_fresh(available: dict, base: str = MAC_BASE,
                      max_age: float = FRESH_HEARTBEAT_SECONDS) -> bool:
    """A heartbeat younger than max_age; restoration passes the time since it began."""
    for item in available.get("workers", []):
        if item.get("worker") == base and float(item.get("age_seconds", 1e9)) <= min(max_age, FRESH_HEARTBEAT_SECONDS):
            return True
    return False


class Deadline:
    def __init__(self, seconds: float, clock: Callable[[], float] = time.monotonic) -> None:
        self.clock = clock
        self.end = clock() + seconds

    def remaining(self) -> float:
        return max(0.0, self.end - self.clock())

    def expired(self) -> bool:
        return self.remaining() <= 0


# -- host access --------------------------------------------------------------------


def run(command: Sequence[str], timeout: float = 60) -> subprocess.CompletedProcess:
    return subprocess.run(list(command), capture_output=True, text=True, timeout=timeout, check=False)


def pi(command: str, timeout: float = 60) -> subprocess.CompletedProcess:
    return run(["ssh", PI_HOST, command], timeout)


def pi_json(command: str) -> tuple[int, dict | None]:
    result = pi(command)
    try:
        return result.returncode, json.loads(result.stdout)
    except json.JSONDecodeError:
        return result.returncode, None


def listing() -> list[Entry]:
    result = pi(PREFLIGHT)
    if result.returncode != 0:
        raise RuntimeError(f"queue listing failed: {result.stderr.strip()}")
    return parse_listing(result.stdout)


def status(job_id: str) -> dict:
    _code, payload = pi_json(f"{PI_COMPUTE} status {job_id}")
    return payload or {}


def wait_until(predicate: Callable[[], bool], seconds: float, deadline: Deadline) -> bool:
    end = time.monotonic() + min(seconds, deadline.remaining())
    while time.monotonic() < end:
        if predicate():
            return True
        time.sleep(1)
    return predicate()


def install_live_task() -> None:
    for name, text in LIVE_FILES.items():
        encoded = base64.b64encode(text.encode()).decode()  # shell-safe on the ssh command line
        result = pi(f"mkdir -p -m 700 {LIVE_ROOT} && echo {encoded} | base64 -d > {LIVE_ROOT}/{name}")
        if result.returncode != 0:
            raise RuntimeError(f"could not write {LIVE_ROOT}/{name}: {result.stderr.strip()}")


def remove_live_task() -> None:
    """Best effort: jobs carry their own source snapshot, so a leftover root harms nothing."""
    try:
        result = pi(f"rm -f {' '.join(f'{LIVE_ROOT}/{name}' for name in LIVE_FILES)}; rmdir {LIVE_ROOT}")
        failure = result.stderr.strip() if result.returncode != 0 else None
    except Exception as exc:
        failure = f"{type(exc).__name__}: {exc}"
    if failure is not None:
        print(f"could not remove {LIVE_ROOT} on {PI_HOST}: {failure}", file=sys.stderr)


def submit() -> str:
    code, payload = pi_json(RUN_TASK)
    if code != 0 or not payload:
        raise RuntimeError(f"submission failed with {code}")
    return str(payload["id"])


def wait_for_launch(read: Callable[[], object | None], deadline: Deadline) -> object | None:
    """A slot shows a job running before its child exists; wait for the logged launch."""
    found: list[object] = []

    def launched() -> bool:
        value = read()
        if value is not None:
            found.append(value)
        return bool(found)

    wait_until(launched, LAUNCH_WAIT_SECONDS, deadline)
    return found[-1] if found else None


def group_alive_locally(group: int) -> bool:
    return run(["/usr/bin/pgrep", "-g", str(group)]).returncode == 0


GONE, ALIVE, INCONCLUSIVE = "gone", "alive", "inconclusive"


def group_state_on_pi(group: int, leader_start: str | None) -> str:
    """GONE only on positive proof; a transport or inspection error never certifies it."""
    try:
        members = pi(f"/usr/bin/pgrep -g {group}")
        if members.returncode == 1:  # pgrep: no match
            return GONE
        if members.returncode != 0:
            return INCONCLUSIVE
        if leader_start is None:
            return ALIVE
        leader = pi(f"cat /proc/{group}/stat")
    except Exception:
        return INCONCLUSIVE
    if leader.returncode == 1:  # cat: leader reaped but descendants remain
        return ALIVE
    if leader.returncode != 0:
        return INCONCLUSIVE
    fields = leader.stdout.rpartition(")")[2].split()
    if len(fields) <= 19:
        return INCONCLUSIVE
    return ALIVE if fields[19] == leader_start else GONE


# -- stages ---------------------------------------------------------------------------


@dataclass
class Report:
    own: list[str] = field(default_factory=list)
    foreign: set[str] = field(default_factory=set)
    stages: dict[str, dict] = field(default_factory=dict)

    def saw(self, entries: Iterable[Entry]) -> None:
        self.foreign.update(foreign_ids(entries, self.own))


def stage_queued(report: Report, deadline: Deadline) -> dict:
    for _attempt in range(2):
        code, payload = pi_json(f"{RUN_TASK} --wait 0 --cancel-on-timeout")
        if payload:
            report.own.append(str(payload["id"]))
        if code == 4 and payload and payload.get("cancelled_from") == "queued":
            return {"ok": True, "job": payload["id"]}
    return {"ok": False, "reason": "no attempt was cancelled while still queued", "exit": code}


def stage_mac(report: Report, deadline: Deadline) -> dict:
    job = submit()
    report.own.append(job)
    if not wait_until(lambda: str(status(job).get("worker", "")).startswith(f"{MAC_BASE}."), 120, deadline):
        pi(f"{PI_COMPUTE} cancel {job}")
        return {"ok": False, "job": job, "reason": "never ran on a Mac slot"}
    group = wait_for_launch(
        lambda: mac_launch_group(WORKER_LOG.read_text(errors="replace"), job), deadline)
    if group is None:
        pi(f"{PI_COMPUTE} cancel {job}")
        return {"ok": False, "job": job, "reason": "a Mac slot claimed it but launched no process group"}
    alive_before = group_alive_locally(group)
    _code, cancelled = pi_json(f"{PI_COMPUTE} cancel {job}")
    gone = wait_until(lambda: not group_alive_locally(group), 30, deadline)
    logged = lease_lost_logged(WORKER_LOG.read_text(errors="replace"), job)
    time.sleep(min(STALE_AGE_SECONDS + 60, deadline.remaining()))
    final = status(job)
    ok = bool(cancelled and cancelled.get("cancel_result") == "cancelled" and alive_before
              and gone and logged and final.get("state") == "cancelled")
    return {"ok": ok, "job": job, "group": group, "alive_before": alive_before, "gone": gone,
            "lease_lost_logged": logged, "final_state": final.get("state")}


def stage_pi(report: Report, deadline: Deadline) -> dict:
    job = submit()
    report.own.append(job)
    if not wait_until(lambda: status(job).get("worker") == PI_WORKER, 360, deadline):
        pi(f"{PI_COMPUTE} cancel {job}")
        return {"ok": None, "job": job, "reason": "not exercised: the Pi did not run it in time"}
    launch = wait_for_launch(
        lambda: pi_launch(pi("journalctl -u van-compute-broker -o cat --since -15min").stdout, job),
        deadline)
    before = group_state_on_pi(*launch) if launch else None
    _code, cancelled = pi_json(f"{PI_COMPUTE} cancel {job}")
    waited = pi(f"{PI_COMPUTE} wait {job} --timeout 60", timeout=90)
    after = group_state_on_pi(*launch) if launch else None
    ok = bool(cancelled and cancelled.get("cancel_result") == "requested" and before == ALIVE
              and waited.returncode == 4 and after == GONE)
    return {"ok": ok, "job": job, "launch": launch, "group_before": before,
            "wait_exit": waited.returncode, "group_after": after}


# -- the Mac worker transaction ------------------------------------------------------


def unload_bound() -> int:
    return unload_bound_seconds(
        *(plistlib.loads(path.read_bytes()) for path in (PLIST, PLIST_TEMPLATE)))


def launchctl(command: Sequence[str], timeout: float) -> subprocess.CompletedProcess:
    return run(command, timeout)


class MacWorkerOutage:
    """Stop the Mac worker the way the installer drains it; always restore it."""

    def __init__(self, report: Report, heartbeat_seconds: float = 120) -> None:
        self.report = report
        self.uid = os.getuid()
        self.domain = f"gui/{self.uid}/{LABEL}"
        self.heartbeat_seconds = heartbeat_seconds
        # Stays True until restoration has succeeded, so a failed attempt can be retried.
        self.stopped = False
        # Seconds the service may still take to go, from just before bootout is
        # asked for until launchd confirms it gone.
        self.unloading: int | None = None
        self.unknown: list[str] = []

    def manual_restore_commands(self) -> list[str]:
        return [
            f"launchctl print {self.domain}   # if it was being stopped, wait until it could not find the service",
            f"launchctl enable {self.domain}",
            f"launchctl bootstrap gui/{self.uid} {PLIST}",
            f"ssh {PI_HOST} {QUEUE_CLI} available   # expect a {MAC_BASE} entry with a small age_seconds",
        ]

    def _loaded(self) -> bool:
        return service_state(launchctl, self.domain) is not None

    def _mac_busy(self) -> bool:
        entries = listing()
        self.report.saw(entries)
        # An unreadable manifest hides its owner; killing the worker could kill that job.
        self.unknown = [entry.id for entry in unattributed_running(entries)]
        return bool(self.unknown) or any(entry.state == "running" for entry in mac_work(entries))

    def stop(self) -> bool:
        """False when Mac work appeared: restored, and the stage is skipped."""
        if self._mac_busy():
            return False
        bound = unload_bound()  # an unreadable plist must stop this before the worker is
        self.stopped = True
        run(["/bin/launchctl", "disable", self.domain])
        run(["/bin/launchctl", "kill", "SIGUSR1", self.domain])
        end = time.monotonic() + 15
        while time.monotonic() < end and self._loaded():
            if self._mac_busy():
                return False
            time.sleep(0.5)
        if self._mac_busy():
            return False
        self.unloading = bound
        unload_and_wait(
            launchctl, self.domain, bound, sleep=time.sleep, monotonic=time.monotonic)
        self.unloading = None
        return not self._mac_busy()

    def _finish_unload(self) -> None:
        """Let an unload that was interrupted or ran late end: launchd lists the
        service until then, and would drop it after `_reload` found it loaded."""
        if self.unloading is None:
            return
        try:
            wait_until_unloaded(
                launchctl, self.domain, self.unloading,
                sleep=time.sleep, monotonic=time.monotonic)
        except Exception as exc:
            # Refused, or never asked for: it is still loaded, and only a new
            # heartbeat shows whether it runs.
            print(f"unload unconfirmed: {exc}", file=sys.stderr)
        self.unloading = None

    def _launchctl(self, failures: list[str], *args: str) -> bool:
        try:
            result = run(["/bin/launchctl", *args])
        except Exception as exc:
            failures.append(f"launchctl {args[0]}: {type(exc).__name__}: {exc}")
            return False
        if result.returncode != 0:
            failures.append(f"launchctl {args[0]} exited {result.returncode}: {result.stderr.strip()}")
            return False
        return True

    def _reload(self, failures: list[str]) -> bool:
        ok = self._launchctl(failures, "enable", self.domain)
        try:
            loaded = self._loaded()
        except Exception as exc:  # a transient inspection failure must not skip the retries
            failures.append(f"launchctl print: {type(exc).__name__}: {exc}")
            return False
        if not loaded:
            ok = self._launchctl(failures, "bootstrap", f"gui/{self.uid}", str(PLIST)) and ok
        return ok

    def restore(self) -> dict:
        if not self.stopped:
            return {"restored": "not stopped"}
        self._finish_unload()
        began = time.monotonic()  # after the wait: a stopping worker's last heartbeat is not proof
        failures: list[str] = []
        for attempt in range(3):
            failures.clear()
            if self._reload(failures):
                break
            time.sleep(2)
        fresh = False
        end = began + self.heartbeat_seconds
        while not failures and time.monotonic() < end:
            # Taken before the RPC: the Pi computes the age before replying, so a slow reply
            # may only make the check stricter, never let a pre-restoration heartbeat pass.
            allowed = time.monotonic() - began
            try:
                _code, available = pi_json(f"{QUEUE_CLI} available")
            except Exception:
                available = None
            if available and coordinator_fresh(available, max_age=allowed):
                fresh = True
                break
            time.sleep(5)
        if not fresh and not failures:
            failures.append("no heartbeat from the Mac worker written after restoration began")
        if not failures:
            self.stopped = False
            return {"restored": True, "fresh_heartbeat": True}
        manual = self.manual_restore_commands()
        print("MAC WORKER NOT RESTORED (" + "; ".join(failures) + "). Run by hand:\n  "
              + "\n  ".join(manual), file=sys.stderr)
        return {"restored": False, "fresh_heartbeat": fresh, "restore_failures": failures,
                "manual_restore": manual}


class SignalLatch:
    """Raise on the first signal, then only latch: cleanup must never be interrupted."""

    SIGNALS = (signal.SIGINT, signal.SIGTERM, signal.SIGHUP)

    def __init__(self) -> None:
        self.cleaning = False
        self.raised = False
        self.latched: list[int] = []
        self.previous: dict[int, object] = {}

    def _handle(self, signum, _frame) -> None:
        if self.cleaning or self.raised:
            self.latched.append(signum)
            return
        self.raised = True
        raise KeyboardInterrupt(f"signal {signum}")

    def __enter__(self) -> "SignalLatch":
        self.previous = {number: signal.getsignal(number) for number in self.SIGNALS}
        for number in self.SIGNALS:
            signal.signal(number, self._handle)
        return self

    def __exit__(self, *_exc) -> None:
        for number, handler in self.previous.items():
            signal.signal(number, handler)


TERMINAL_STATES = ("cancelled", "done", "failed")


def cancel_own_jobs(report: Report) -> None:
    for job in report.own:
        try:
            if status(job).get("state") not in TERMINAL_STATES:
                pi(f"{PI_COMPUTE} cancel {job}")
        except Exception as exc:  # keep going: restoration and other jobs still matter
            print(f"could not cancel {job}: {exc}", file=sys.stderr)


def stage_pi_transaction(report: Report, deadline: Deadline, outage: MacWorkerOutage | None = None) -> dict:
    outage = outage or MacWorkerOutage(report)
    with SignalLatch() as latch:
        try:
            if outage.stop():
                time.sleep(min(LEASE_AND_GRACE_SECONDS, deadline.remaining()))
                result = stage_pi(report, deadline)
            elif outage.unknown:
                result = {"ok": False, "reason": "aborted before stopping the worker: running job "
                          f"owner unreadable: {', '.join(outage.unknown)}"}
            else:
                result = {"ok": None, "reason": "skipped: Mac work appeared while draining"}
        finally:
            latch.cleaning = True
            cancel_own_jobs(report)
            restored = outage.restore()
    result.update(restored)
    if restored.get("restored") is False or latch.latched:
        result["ok"] = False  # also when the Pi stage was skipped or aborted
        if latch.latched:
            result["signals_during_cleanup"] = latch.latched
    try:
        result["final_state"] = status(result["job"]).get("state") if "job" in result else None
    except Exception:
        result["final_state"] = None
    return result


PLAN = (
    f"setup: write a private source root with one sleeping task at {LIVE_ROOT} on the Pi; "
    "removed at the end",
    "queued: run --wait 0 --cancel-on-timeout; expect exit 4, cancelled_from queued",
    "mac: submit, wait for an m4mac slot and its launch line, check its pgid, cancel, expect the group gone, "
    "LeaseLost logged, still cancelled after the 300 s stale age",
    "pi: exhaustive read-only queue listing; drain (disable, SIGUSR1, poll), bootout, wait until launchd has dropped it; "
    "submit, wait for vanpi-local.00, check pgid and leader start, cancel, wait exits 4, "
    "group gone; restore the worker and require a fresh heartbeat on every exit",
)


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--skip-pi", action="store_true", help="do not stop the Mac worker")
    args = parser.parse_args(argv)
    if args.dry_run:
        print(json.dumps({"plan": PLAN}, indent=2))
        return 0
    report = Report()
    deadline = Deadline(OVERALL_SECONDS)
    report.saw(listing())
    stages = [("queued", stage_queued), ("mac", stage_mac)]
    if not args.skip_pi:
        stages.append(("pi", stage_pi_transaction))
    try:
        install_live_task()
        for name, stage in stages:
            if deadline.expired():
                report.stages[name] = {"ok": None, "reason": "not run: overall deadline"}
                continue
            try:
                report.stages[name] = stage(report, deadline)
            except Exception as exc:  # report and move on; the outage restores itself
                report.stages[name] = {"ok": False, "error": f"{type(exc).__name__}: {exc}"}
    finally:
        cancel_own_jobs(report)
        remove_live_task()
    report.saw(listing())
    print(json.dumps({
        "own_jobs": report.own, "foreign_jobs_seen": sorted(report.foreign),
        "stages": report.stages,
    }, indent=2, sort_keys=True))
    return 0 if all(stage.get("ok") is not False for stage in report.stages.values()) else 1


if __name__ == "__main__":
    raise SystemExit(main())
