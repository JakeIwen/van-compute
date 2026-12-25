"""Unload the previous worker's LaunchAgent and wait until launchd lets go of it.

`launchctl bootout` can return while the service is still stopping, and the
worker may use all of its `ExitTimeOut`. Going on before then would bootstrap
over a service launchd is about to remove.
"""

from __future__ import annotations

import re
from typing import Callable, Mapping

from .models import DeploymentError
from .runners import LocalRunner

# launchctl exits with the errno, "Operation now in progress". A literal because
# the installer tests also run on Linux, which numbers EINPROGRESS differently.
BOOTOUT_IN_PROGRESS = 36
POLL_SECONDS = 0.5
# For launchd to reap the worker and drop the service after its SIGKILL.
REMOVAL_MARGIN_SECONDS = 10


def unload_bound_seconds(
    installed: Mapping[str, object], template: Mapping[str, object]
) -> int:
    """How long launchd may take to end the worker loaded from `installed`.

    A plist installed before the template set `ExitTimeOut` ran on launchd's
    shorter default, so the template's value still covers it.
    """
    for payload in (installed, template):
        seconds = payload.get("ExitTimeOut")
        if type(seconds) is int and seconds > 0:
            return seconds + REMOVAL_MARGIN_SECONDS
    raise DeploymentError("the LaunchAgent template has no usable ExitTimeOut")


def unload_and_wait(
    local: LocalRunner,
    domain: str,
    launch_state: Callable[[], str | None],
    bound_seconds: int,
    *,
    sleep: Callable[[float], None],
    monotonic: Callable[[], float],
) -> None:
    """Return once launchd no longer lists the service; raise if it stays."""
    deadline = monotonic() + bound_seconds
    bootout = local.run(
        ["/bin/launchctl", "bootout", domain], capture_output=True, check=False
    )
    while (state := launch_state()) is not None:
        if bootout.returncode not in (0, BOOTOUT_IN_PROGRESS):
            raise DeploymentError("the previous worker could not be unloaded safely")
        if monotonic() >= deadline:
            pid = re.search(r"^\s*pid = ([0-9]+)\s*$", state, re.MULTILINE)
            raise DeploymentError(
                f"the previous worker did not exit in {bound_seconds} seconds; "
                f"launchd still lists it ({f'pid {pid[1]}' if pid else 'no pid'}) "
                "and unloads it when it exits"
            )
        sleep(POLL_SECONDS)
