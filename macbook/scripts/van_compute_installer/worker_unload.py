"""Unload the worker's LaunchAgent and wait until launchd confirms it is gone.

`launchctl bootout` can return while the service is still stopping, and the
worker may use all of its `ExitTimeOut`. Going on before then would bootstrap
over a service launchd is about to remove. The installer and
`live_check_job_cancel.py` share this wait; each passes its own launchctl runner.
"""

from __future__ import annotations

import re
import subprocess
from typing import Callable, Mapping, Sequence

from .models import DeploymentError

# launchctl's exit statuses, as `launchctl error N` names them. 36 is macOS's
# EINPROGRESS, a literal because the tests also run on Linux, which numbers it
# differently.
BOOTOUT_IN_PROGRESS = 36  # "Operation now in progress"
SERVICE_NOT_FOUND = 113  # "Could not find specified service"
# What launchd allows a job whose plist sets no ExitTimeOut, as `launchctl print`
# reported it for this worker on macOS 27.
LAUNCHD_DEFAULT_EXIT_SECONDS = 5
POLL_SECONDS = 0.5
# One launchctl query or restoring command; a stalled one must not use up a wait.
COMMAND_SECONDS = 10
# For launchd to reap the worker and drop the service after its SIGKILL.
REMOVAL_MARGIN_SECONDS = 10

# Runs one command within that many seconds, capturing text output. It may raise.
Launchctl = Callable[[Sequence[str], float], "subprocess.CompletedProcess[str]"]
RUN_ERRORS = (DeploymentError, OSError, subprocess.SubprocessError)


class InspectionError(DeploymentError):
    """launchctl did not say whether the service is loaded."""


def unload_bound_seconds(
    installed: Mapping[str, object], template: Mapping[str, object]
) -> int:
    """How long launchd may take to end the worker loaded from `installed`.

    A plist installed before the template set `ExitTimeOut` ran on launchd's
    shorter default, so the template's value still covers it. A rollback tree's
    template may predate the setting too. launchd may cut a large value short (at
    60 s, measured on macOS 27.0.1); that only makes this bound longer than needed.
    """
    for payload in (installed, template):
        seconds = payload.get("ExitTimeOut")
        if type(seconds) is int and seconds > 0:
            return seconds + REMOVAL_MARGIN_SECONDS
    return LAUNCHD_DEFAULT_EXIT_SECONDS + REMOVAL_MARGIN_SECONDS


def service_state(
    launchctl: Launchctl, domain: str, timeout: float = COMMAND_SECONDS
) -> str | None:
    """launchd's record of the service, or None once it says there is none.

    Any other answer raises: a failed query is no proof the service is gone.
    """
    try:
        completed = launchctl(["/bin/launchctl", "print", domain], timeout)
    except RUN_ERRORS as exc:
        raise InspectionError(f"launchctl print failed: {exc}") from None
    if completed.returncode == 0:
        return completed.stdout
    if completed.returncode == SERVICE_NOT_FOUND:
        return None
    detail = (completed.stderr or "").strip()
    raise InspectionError(
        f"launchctl print exited {completed.returncode}" + (f": {detail}" if detail else "")
    )


def unload_and_wait(
    launchctl: Launchctl,
    domain: str,
    bound_seconds: float,
    *,
    sleep: Callable[[float], None],
    monotonic: Callable[[], float],
) -> None:
    """Return once launchd confirms the service is gone; raise if it does not."""
    began = monotonic()
    try:
        bootout = launchctl(["/bin/launchctl", "bootout", domain], bound_seconds)
        refused = bootout.returncode not in (0, BOOTOUT_IN_PROGRESS)
    except RUN_ERRORS:
        refused = False  # it may still have reached launchd, so look
    wait_until_unloaded(
        launchctl, domain, bound_seconds, sleep=sleep, monotonic=monotonic,
        spent=monotonic() - began, refused=refused,
    )


def wait_until_unloaded(
    launchctl: Launchctl,
    domain: str,
    bound_seconds: float,
    *,
    sleep: Callable[[float], None],
    monotonic: Callable[[], float],
    spent: float = 0.0,
    refused: bool = False,
) -> None:
    """The wait alone, for an unload already asked for (`spent` seconds ago)."""
    deadline = monotonic() + bound_seconds - spent
    outcome = "launchctl did not answer in that time"
    while (remaining := deadline - monotonic()) > 0:
        try:
            state = service_state(launchctl, domain, min(COMMAND_SECONDS, remaining))
        except InspectionError as exc:
            outcome = f"whether it is still loaded is unknown ({exc})"
        else:
            if state is None:
                if monotonic() <= deadline:
                    return
                outcome = "launchd confirmed it gone only after that"
            elif refused:
                raise DeploymentError("the previous worker could not be unloaded safely")
            else:
                pid = re.search(r"^\s*pid = ([0-9]+)\s*$", state, re.MULTILINE)
                outcome = (
                    f"launchd still lists it ({f'pid {pid[1]}' if pid else 'no pid'}) "
                    "and its removal is unconfirmed; check the service before intervening"
                )
        sleep(min(POLL_SECONDS, max(0.0, deadline - monotonic())))
    raise DeploymentError(
        f"the previous worker did not exit in {bound_seconds:g} seconds; {outcome}"
    )
