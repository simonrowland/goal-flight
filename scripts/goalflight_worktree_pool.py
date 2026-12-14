#!/usr/bin/env python3
"""Fixed, kernel-leased pool of reusable local Git worktrees."""

from __future__ import annotations

import contextlib
import ctypes
import datetime as dt
import errno
import fcntl
import functools
import hashlib
import json
import logging
import math
import os
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from pathlib import Path
import re
import shlex
import shutil
import signal
import sqlite3
import stat
import subprocess
import sys
import tempfile
import threading
import time
from collections.abc import Sequence
from typing import Callable, TextIO

import goalflight_compat
import goalflight_dispatch_paths
import goalflight_dispatch_states
from goalflight_dispatch_paths import (
    WORKTREE_LOCK_FD_ENV,
    OCCUPANCY_LOCK_FD_ENV,
    READ_ONLY_ALLOCATION_LOCK_FD_ENV,
    inherited_worktree_lock_fds,
    pass_worktree_lock_fds,
)
import goalflight_ledger
import goalflight_journal
from goalflight_seat_cow import _POPULATION_GIT_CONFIG
import goalflight_subprocess
import goalflight_task


WORKTREES_PER_REPO_ENV = "GOALFLIGHT_WORKTREES_PER_REPO"
# Deprecated compatibility alias. Keep the symbol and on-disk lock names for
# mixed-version controllers during ``goalflight update`` windows.
WORKTREE_SEATS_ENV = "GOALFLIGHT_WORKTREE_SEATS"
OCCUPANCY_LOCK_NAME = "goalflight-worktree.lock"
SEAT_PREPARATION_SLOT_COUNT = 12
SEAT_PREPARATION_LOCK_ROOT = Path.home() / ".goal-flight" / "locks"
# Documented fallback when no --controller-label and no live lease label is
# available. Stable across dispatches; do not invent a per-launch name.
UNLABELED_CONTROLLER_RING = "unlabeled"
SEAT_NOTES_NAMESPACE = ".goal-flight/seat"
# Per-repository checkout ceiling, NOT a per-controller worker cap. There is no
# such cap in this codebase and none is wanted. The old default of 4 became a
# de-facto fan-out limit and pushed every extra dispatch onto ad-hoc
# `git worktree add`, which is how the bypass (SC-06) became the main road:
# 358 worktrees fleet-wide, 210 of one repo's 211 ad-hoc, 202GB, and a machine
# at 100% disk. Worktrees are REUSED, so N worktrees sustains N CONCURRENT workers per
# project indefinitely rather than N total dispatches. Several controllers
# share one project root, so four worktrees starved the whole project between them.
#
# Derivation. The binding constraints are RAM and the machine concurrency cap,
# not disk: a worktree is one git checkout, ~40MB here, so 15 worktrees is
# under 1GB per project. The machine cap is 120 concurrent workers across ~5
# active projects. Fifteen worktrees leaves room for provider capacity to govern
# concurrency without allowing checkout sprawl. Sanity check: the busiest
# project observed ~12 concurrent workers, so 15 leaves operational headroom.
#
# Raise via GOALFLIGHT_WORKTREES_PER_REPO when one repo needs more concurrent
# worktrees. GOALFLIGHT_WORKTREE_SEATS remains a deprecated alias.
# NEVER lower this default to "shape" concurrency -- that is what made 4 behave
# as a worker cap.
DEFAULT_WORKTREE_SEATS = 15
POOL_SEAT_RETIREMENT_AGE_SECONDS = 6 * 60 * 60
WORKTREE_SEAT_PREFIX = "wt-"
CAPTIVE_SEAT_PREFIX = "s-"
SEAT_BRANCH_PREFIX = "seat"  # legacy branch prefix, retained for readers
WORKTREE_BRANCH_PREFIX = "worktree"
QUARANTINE_REF_PREFIX = "goalflight/quarantine"
KEEP_REF_PREFIX = "goalflight/keep"

def _keep_ref_under(repo: Path, dispatch_id: str, leaf: str, *, deadline: float | None = None) -> str:
    """Name a keep ref for <dispatch_id> without a directory/file ref collision.

    Pins live at refs/<prefix>/<id>/<leaf>. Older code also wrote a PLAIN ref at refs/<prefix>/<id>, and git cannot
    create a ref *under* an existing ref ("'.../<id>' exists; cannot create '.../<id>/head-...'"), which failed every
    seat recycle for that dispatch id (project-a s-210, 2026-12-13; thousands of plain keep refs exist). When the plain
    ref exists, use the sibling name refs/<prefix>/<id>.<leaf>. Both forms sit under refs/<prefix>/, which is what
    readers scan; resume uses the recorded full ref name. The probe is bounded by the caller's deadline.
    """
    plain = f"refs/{KEEP_REF_PREFIX}/{dispatch_id}"
    probe = _git_proc(
        repo, "show-ref", "--verify", "--quiet", plain,
        timeout=_deadline_timeout(deadline, cap=10.0), deadline=deadline,
    )
    if probe is not None and probe.returncode == 0:
        return f"{plain}.{leaf}"
    return f"{plain}/{leaf}"


def _keep_head_ref(repo: Path, dispatch_id: str, stamp: str, head: str) -> str:
    return _keep_ref_under(repo, dispatch_id, f"head-{stamp}-{head[:12]}")

READ_ONLY_WORKTREE_DIR = ".goalflight-readonly"
READ_ONLY_WORKTREE_QUARANTINE_DIR = ".goalflight-readonly-quarantine"
READ_ONLY_WORKTREE_KEEP = 4
READ_ONLY_WORKTREE_GRACE_S = 60 * 60
READ_ONLY_REAP_MAX_CHECKS = 8
READ_ONLY_REAP_LEDGER_WAIT_S = 2.0
WORKTREE_COMPLETE_RETENTION_GRACE_S_ENV = (
    "GOALFLIGHT_WORKTREE_COMPLETE_RETENTION_GRACE_S"
)
DEFAULT_WORKTREE_COMPLETE_RETENTION_GRACE_S = 2 * 60 * 60
READ_ONLY_GIT_TIMEOUT_S = 30.0
# A clean sample-sim seat at load ~48-51 took 39.5 s wall for 4.5 s USER +
# 5.3 s SYS; the wall/CPU ratio is 4.03, mostly filesystem wait. Use that
# measured ratio for the one status retry instead of relying on the 60 s first
# attempt's 1.5x margin at this load.
READ_ONLY_GIT_STATUS_RETRY_RATIO = 39.5 / (4.5 + 5.3)
# A full detached checkout can touch thousands of files (ex2 is about 5,100
# files / 213 MB); allow five minutes for population under host load while
# keeping metadata probes on READ_ONLY_GIT_TIMEOUT_S.
READ_ONLY_POPULATION_TIMEOUT_S = 300.0
# A forced checkout from sample-loop 6e5dfdc to 44630f5d in a scratch CoW copy with
# 21,065 tracked paths took 0.383 s wall / 1.004 s aggregate child CPU at load
# 57.69/63.83/57.79. A 60x wall margin is 22.98 s, rounded up to this 30 s
# reset-step budget.
SEAT_RESET_GIT_TIMEOUT_S = 30.0
PIN_RESERVE_S = 10.0
# On sample-kb s-24 at load 35, identity and HEAD probes took 15-20 ms; 3 s gives
# them over 150x margin. The sample-kb status walk took 25.7-26.8 s at load 42;
# about 2.2x the maximum is 59 s, rounded to a 60 s status allowance. A refresh
# One refresh can reserve three 60 s status scans, 20 metadata probes at 3 s,
# and one retry per status at 60 s * 4.03 = 241.8 s. The shared per-seat probe
# allowance is therefore 965.4 s, rounded to 966 s; the new 3 s identity
# preflight raises it to 968.4 s, rounded to 969 s. Retries draw from it rather
# than chaining fresh budgets. The sample-sim walk took 0.4 s at load 45.
SEAT_PREPARATION_PROBE_TIMEOUT_S = 3.0
SEAT_PREPARATION_STATUS_PROBE_TIMEOUT_S = 60.0
SEAT_PREPARATION_PROBE_TOTAL_TIMEOUT_S = 969.0
# The subprocess ceiling for one reset pass is 969 s of reserved probes +
# 240 s population + 30 s reset + 33 s for index-lock resolution/census + 30 s
# callback rollback = 1302 s. One remint can add another 30 s mutation and
# 240 s population phase, for a stated ceiling of 1572 s (26m12s). These
# bounded phases do not share one aggregate wall deadline; synchronous
# filesystem syscalls also cannot be preempted by subprocess deadlines.
READ_ONLY_REAP_TIMEOUT_S = 30.0
# The host-wide cwd census was measured at roughly one second for thousands of
# process rows under heavy load. Keep a 30x margin while bounding seat recovery;
# recursive directory scans have different costs and do not inform this budget.
PROCESS_CWD_SNAPSHOT_TIMEOUT_S = 30.0
# After ssh -O exit or TERM, a cwd census can still see the mux until it
# reaps. A survivor past this bound stays a refusal.
SSH_MUX_EXIT_CONFIRM_S = 1.0
_PROCESS_CWD_SNAPSHOT_DIAGNOSTIC = threading.local()


def _worktree_complete_retention_grace_s() -> float:
    raw = os.environ.get(WORKTREE_COMPLETE_RETENTION_GRACE_S_ENV)
    if raw is None:
        return DEFAULT_WORKTREE_COMPLETE_RETENTION_GRACE_S
    try:
        value = float(raw)
    except ValueError:
        return DEFAULT_WORKTREE_COMPLETE_RETENTION_GRACE_S
    if not math.isfinite(value) or value < 0:
        return DEFAULT_WORKTREE_COMPLETE_RETENTION_GRACE_S
    return value


def _read_only_allocation_wait_s(default: float = 540.0) -> float:
    raw = os.environ.get("GOALFLIGHT_READONLY_ALLOCATION_WAIT_S")
    if raw is None:
        return default
    try:
        value = float(raw)
    except ValueError:
        return default
    # inf would wait forever and NaN compares false everywhere; neither is a budget.
    return value if math.isfinite(value) and value >= 0 else default


# Wait budget for the read-only allocation mutex itself, separate from the work
# done while holding it. The mutex serialises allocation so two dispatches can
# never be handed the same checkout, so it cannot be widened to N holders. A
# holder was measured at 80-140 s of CPU under fleet load (b-473), so a 30 s
# wait made concurrent dispatches fail instead of queueing; waiters now queue.
# The default stays under the ACP parent's 620 s launch watch, so a parent
# never reports failure while its child is still queued for this lock.
READ_ONLY_ALLOCATION_WAIT_S = _read_only_allocation_wait_s()
_LOCK_REGISTRY_NAME = "goalflight-worktree-lock-registry.json"
_LOCK_REGISTRY_MUTEX_NAME = "goalflight-worktree-lock-registry.mutex"
_LOCK_IDENTITY_XATTR = (
    "com.goalflight.lock-identity"
    if sys.platform == "darwin"
    else "user.goalflight.lock-identity"
)
_SAFE_RING_LABEL = re.compile(r"[A-Za-z0-9._-]+")


def _deadline_timeout(deadline: float | None, *, cap: float = READ_ONLY_GIT_TIMEOUT_S) -> float | None:
    """Return the Git timeout, or None for an explicitly unbounded deadline."""
    if deadline == float("inf"):
        return None
    if deadline is None:
        return cap
    return max(0.0, min(cap, deadline - time.monotonic()))

# Three-state verdicts, same shape as goalflight_worktree_gc.py. UNKNOWN always
# retains (refuses reset). Do not collapse "could not tell" into a green light.
YES = "yes"
NO = "no"
UNKNOWN = "unknown"

_GIT_MUTATING_COMMANDS = frozenset(
    {
        "add",
        "apply",
        "checkout",
        "clean",
        "commit",
        "cherry-pick",
        "merge",
        "mv",
        "read-tree",
        "rebase",
        "reset",
        "restore",
        "revert",
        "rm",
        "sparse-checkout",
        "switch",
        "update-ref",
        "update-index",
    }
)
_GIT_WORKTREE_TARGET_COMMANDS = frozenset({"add", "lock", "move", "remove", "unlock"})


class WorktreeSeatError(RuntimeError):
    """Base error for managed worktree acquisition (legacy class name)."""


class SeatPreparationDeadlineExceeded(WorktreeSeatError):
    """Preparation exhausted its retries before creating a worker."""

    prefix = "seat preparation deadline exhausted: "


def _is_seat_preparation_timeout(error: BaseException) -> bool:
    if isinstance(error, goalflight_subprocess.ProcessGroupTerminationUncertain):
        return False
    if isinstance(error, subprocess.TimeoutExpired):
        return True
    if isinstance(error, TimeoutError) and str(error) == "copy-on-write deadline expired":
        return True
    if not isinstance(error, WorktreeSeatError):
        return False
    detail = str(error)
    if isinstance(error, WorktreeSeatUnavailable) or detail.startswith((
        "cannot remint worktree ", "sparse setup failed and full-seat rollback failed:"
    )):
        return error.__cause__ is not None and _is_seat_preparation_timeout(error.__cause__)
    return (
        detail.endswith(("git command timed out", "worktree Git metadata check timed out"))
        or "not started: its shared deadline expired" in detail
        or ("not started: the shared " in detail and "deadline expired because" in detail)
        or ("not started:" in detail and "consumed the shared budget below" in detail)
        or "probe skipped: shared seat-preparation probe budget" in detail
    )


# Leave room for rollback and for the launchers to publish and relay the refusal.
_SEAT_CLEANUP_RESERVE_S = 15.0
_SEAT_MIN_ATTEMPT_S = 1.0
_seat_operation_deadline: ContextVar[float | None] = ContextVar(
    "seat_operation_deadline", default=None
)


def _cap_seat_deadline(deadline: float | None = None) -> float | None:
    outer = _seat_operation_deadline.get()
    if outer is None:
        return deadline
    return outer if deadline is None else min(deadline, outer)


@contextmanager
def _seat_deadline_scope(deadline: float | None):
    token = _seat_operation_deadline.set(deadline)
    try:
        yield
    finally:
        _seat_operation_deadline.reset(token)


@contextmanager
def _seat_cleanup_budget():
    deadline = _seat_operation_deadline.get()
    with _seat_deadline_scope(
        None if deadline is None else deadline + _SEAT_CLEANUP_RESERVE_S - 2.0
    ):
        yield


def _seat_attempt_fits(delay: float = 0.0) -> bool:
    deadline = _seat_operation_deadline.get()
    return deadline is None or time.monotonic() + delay + _SEAT_MIN_ATTEMPT_S < deadline


def _retry_seat_preparation(prepare, *, cleanup=None):
    if not _seat_attempt_fits():
        raise SeatPreparationDeadlineExceeded(
            SeatPreparationDeadlineExceeded.prefix + "too little time before launch deadline"
        )
    for attempt, backoff in enumerate((1, 3, None)):
        try:
            return prepare(attempt)
        except Exception as exc:
            if not _is_seat_preparation_timeout(exc):
                raise
            if cleanup is not None:
                with _seat_cleanup_budget():
                    cleanup()
            if backoff is None or not _seat_attempt_fits(backoff):
                raise SeatPreparationDeadlineExceeded(
                    SeatPreparationDeadlineExceeded.prefix + str(exc)
                ) from exc
            time.sleep(backoff)


@contextmanager
def _seat_preparation_slot():
    """Hold one machine-wide slot while preparing a worktree seat."""
    lock_root = SEAT_PREPARATION_LOCK_ROOT
    lock_root.mkdir(parents=True, exist_ok=True)
    if lock_root.is_symlink() or not lock_root.is_dir():
        raise WorktreeSeatError(
            f"seat-preparation lock root is not a directory: {lock_root}"
        )

    reported_ahead: int | None = None
    reported_at = 0.0
    while True:
        ahead = 0
        for slot in range(SEAT_PREPARATION_SLOT_COUNT):
            lock_path = lock_root / f"seat-prep-slot-{slot}.lock"
            fd = os.open(lock_path, _lock_open_flags(), 0o600)
            try:
                if not stat.S_ISREG(os.fstat(fd).st_mode):
                    raise WorktreeSeatError(
                        f"seat-preparation lock is not a regular file: {lock_path}"
                    )
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                os.close(fd)
                ahead += 1
                continue
            except BaseException:
                os.close(fd)
                raise
            try:
                yield
            finally:
                os.close(fd)
            return

        now = time.monotonic()
        if ahead != reported_ahead or now - reported_at >= 10.0:
            print(
                f"waiting for seat-preparation slot ({ahead} ahead)",
                file=sys.stderr,
                flush=True,
            )
            reported_ahead = ahead
            reported_at = now
        if not _seat_attempt_fits():
            raise SeatPreparationDeadlineExceeded(
                SeatPreparationDeadlineExceeded.prefix + "waiting for a seat-preparation slot"
            )
        time.sleep(0.25)


def _seat_preparation_guard(*deadline_names: str):
    """Exclude slot wait time from any preparation deadlines supplied by callers."""

    def decorate(function):
        @functools.wraps(function)
        def guarded(*args, **kwargs):
            launch_deadline = kwargs.pop("_launch_deadline", None)
            operation_deadline = (
                None if launch_deadline is None else launch_deadline - _SEAT_CLEANUP_RESERVE_S
            )
            with _seat_deadline_scope(operation_deadline):
                waiting_started = time.monotonic()
                with _seat_preparation_slot():
                    if not _seat_attempt_fits():
                        raise SeatPreparationDeadlineExceeded(
                            SeatPreparationDeadlineExceeded.prefix
                            + "too little time after waiting for a seat-preparation slot"
                        )
                    waited = time.monotonic() - waiting_started
                    if waited:
                        for name in deadline_names:
                            deadline = kwargs.get(name)
                            if deadline is not None and deadline > 0:
                                kwargs[name] = deadline + waited
                    if operation_deadline is not None and kwargs.get("capacity_deadline") != 0:
                        kwargs["capacity_deadline"] = _cap_seat_deadline(
                            kwargs.get("capacity_deadline")
                        )
                    return function(*args, **kwargs)

        return guarded

    return decorate


class _SeatPreparationProbeBudget:
    """Reserve independent probe time from one per-seat preparation cap."""

    def __init__(self) -> None:
        self.remaining = SEAT_PREPARATION_PROBE_TOTAL_TIMEOUT_S
        self.last_step = "seat preparation"
        self.full_seat_rollback_verified = False

    def reserve(self, step: str, timeout: float) -> float:
        available = min(self.remaining, timeout)
        if available <= 0.0:
            raise WorktreeSeatError(
                f"{step} probe skipped: shared seat-preparation probe budget "
                f"was exhausted by {self.last_step}"
            )
        self.remaining -= available
        self.last_step = step
        return available


class WorktreeSeatUnavailable(WorktreeSeatError):
    """Raised when every configured worktree is held."""

    def __init__(
        self,
        message: str,
        *,
        seat_name: str | None = None,
        current_holder: str | None = None,
        flock_held: bool = False,
        reason: str | None = None,
        skipped_slots: tuple[tuple[str, str], ...] | list[tuple[str, str]] = (),
    ) -> None:
        super().__init__(message)
        self.seat_name = seat_name
        self.current_holder = current_holder
        self.flock_held = flock_held
        self.reason = reason
        self.skipped_slots = tuple(skipped_slots)


class WorktreeReadOnlyLockTimeout(WorktreeSeatUnavailable):
    """Raised when the detached-checkout allocation lock cannot be acquired."""


class WorktreeSeatReclaimed(WorktreeSeatUnavailable):
    """Raised when a resume's recorded seat belongs to another dispatch."""

    def __init__(
        self,
        message: str,
        *,
        seat_name: str | None = None,
        current_holder: str | None = None,
        expected_holder: str | None = None,
        terminal_reclaimed: bool = False,
        flock_held: bool = False,
    ) -> None:
        super().__init__(
            message,
            seat_name=seat_name,
            current_holder=current_holder,
            flock_held=flock_held,
        )
        self.expected_holder = expected_holder
        self.terminal_reclaimed = terminal_reclaimed


class WorktreeSeatResetRefused(WorktreeSeatError):
    """Raised when resetting a free worktree would lose unique or undetermined work."""

    def __init__(
        self,
        message: str,
        *,
        skipped_slots: tuple[tuple[str, str], ...] | list[tuple[str, str]] = (),
    ) -> None:
        super().__init__(message)
        self.skipped_slots = tuple(skipped_slots)


class WorktreeSeatPayloadMoveRefused(WorktreeSeatResetRefused):
    """Raised when an all-or-nothing seat payload move cannot complete."""

    def __init__(self, message: str, *, rollback_errors: Sequence[str] = ()) -> None:
        super().__init__(message)
        self.rollback_errors = tuple(rollback_errors)


def _reset_checkout_kwargs(
    deadline: float | None,
    *,
    consumed_step: str,
    population: bool = False,
) -> dict[str, float | bool]:
    remaining = None if deadline is None else deadline - time.monotonic()
    if (
        remaining is not None and remaining < SEAT_RESET_GIT_TIMEOUT_S
        and deadline != _seat_operation_deadline.get()
    ):
        raise WorktreeSeatResetRefused(
            f"reset checkout not started: {consumed_step} consumed the shared "
            f"budget below its {SEAT_RESET_GIT_TIMEOUT_S:.1f}s floor "
            f"({max(0.0, remaining):.3f}s remained)"
        )
    reset_deadline = time.monotonic() + SEAT_RESET_GIT_TIMEOUT_S
    if deadline is not None:
        reset_deadline = min(reset_deadline, deadline)
    kwargs: dict[str, float | bool] = {
        "timeout": SEAT_RESET_GIT_TIMEOUT_S,
        "deadline": reset_deadline,
    }
    if population:
        kwargs["population"] = True
    return kwargs


class WorktreePathLockBusy(WorktreeSeatError):
    """Raised when the exclusive worktree-path lock is already held."""

    def __init__(self, message: str, *, occupant_id: str | None = None) -> None:
        super().__init__(message)
        self.occupant_id = occupant_id


class WorktreePathLockUnknown(WorktreeSeatError):
    """Raised when the worktree-path lock cannot be evaluated."""


class WorktreeCwdRefused(WorktreeSeatError):
    """Raised when ``--cwd`` names a path the controller is not allowed to mint."""


class WorktreePathLock:
    """Kernel lock on an arbitrary worktree path.

    Ownership is the open file description: close the descriptor (or die) and
    the kernel releases the claim. Do not LOCK_UN while a worker may still
    hold an inherited descriptor for the same description.
    """

    def __init__(self, *, path: Path, lock_file: TextIO, dispatch_id: str) -> None:
        self.path = path
        self.dispatch_id = dispatch_id
        self._lock_file: TextIO | None = lock_file

    def fileno(self) -> int:
        if self._lock_file is None:
            raise WorktreeSeatError(
                f"worktree path lock already released: {self.path}"
            )
        return self._lock_file.fileno()

    def release(self) -> None:
        lock_file = self._lock_file
        if lock_file is None:
            return
        self._lock_file = None
        lock_file.close()

    def __enter__(self) -> "WorktreePathLock":
        return self

    def __exit__(self, _exc_type, _exc, _tb) -> None:
        self.release()


class WorktreeSeatLease:
    """A worktree whose ownership is exactly one kernel lock."""

    def __init__(
        self,
        *,
        path: Path,
        seat_name: str,
        dispatch_id: str,
        lock_file: TextIO,
        quarantine_branch: str | None,
        branch: str,
        keep_ref: str | None = None,
        reclaimed_dispatch_id: str | None = None,
        controller_label: str | None = None,
        created: bool = False,
        skipped_slots: tuple[tuple[str, str], ...] | list[tuple[str, str]] = (),
        previous_lock_contents: str | None = "",
    ) -> None:
        self.path = path
        self.seat_name = seat_name
        self.dispatch_id = dispatch_id
        self.quarantine_branch = quarantine_branch
        self.branch = branch
        self.keep_ref = keep_ref
        self.reclaimed_dispatch_id = reclaimed_dispatch_id
        self.controller_label = controller_label
        self.created = created
        self.skipped_slots = tuple(skipped_slots)
        self._previous_lock_contents = previous_lock_contents
        self._lock_file: TextIO | None = lock_file

    def fileno(self) -> int:
        if self._lock_file is None:
            raise WorktreeSeatError(f"worktree lease already released: {self.seat_name}")
        return self._lock_file.fileno()

    def release(self) -> None:
        """Drop this process's descriptor; the kernel unlocks after the last holder."""
        lock_file = self._lock_file
        if lock_file is None:
            return
        self._lock_file = None
        # Do not call LOCK_UN: the worker may hold an inherited descriptor for
        # this same open file description after the runner exits.
        lock_file.close()

    def release_unlaunched(self) -> None:
        """Restore old lock text only when the checkout still has its old branch."""
        lock_file = self._lock_file
        if lock_file is None:
            return
        try:
            if _known_lock_dispatch_id(lock_file) != self.dispatch_id:
                raise WorktreeSeatError(
                    f"cannot restore prelaunch occupant for {self.seat_name}; "
                    "the lock no longer names this dispatch"
                )
            if self._previous_lock_contents is not None:
                lock_file.seek(0)
                lock_file.write(self._previous_lock_contents)
                lock_file.truncate()
                lock_file.flush()
                os.fsync(lock_file.fileno())
        finally:
            self.release()

    def __enter__(self) -> "WorktreeSeatLease":
        return self

    def __exit__(self, _exc_type, _exc, _tb) -> None:
        self.release()


class WorktreeReadOnlySeatLease:
    """A shared kernel lock held for a read-only review's lifetime."""

    def __init__(
        self,
        *,
        path: Path,
        seat_name: str,
        dispatch_id: str,
        lock_file: TextIO,
        path_lock: WorktreePathLock | None = None,
    ) -> None:
        self.path = path
        self.seat_name = seat_name
        self.dispatch_id = dispatch_id
        self._lock_file: TextIO | None = lock_file
        self._path_lock = path_lock

    def fileno(self) -> int:
        if self._lock_file is None:
            raise WorktreeSeatError(
                f"read-only worktree lease already released: {self.seat_name}"
            )
        return self._lock_file.fileno()

    def release(self) -> None:
        """Drop this process's descriptor; the shared lock then disappears."""
        lock_file = self._lock_file
        if lock_file is None:
            return
        self._lock_file = None
        path_lock = self._path_lock
        self._path_lock = None
        if path_lock is not None:
            path_lock.release()
        lock_file.close()

    def __enter__(self) -> "WorktreeReadOnlySeatLease":
        return self

    def __exit__(self, _exc_type, _exc, _tb) -> None:
        self.release()


def _load_local_overrides() -> tuple[Path, dict]:
    raw_conf_path = os.environ.get("GOALFLIGHT_CAPACITY_CONF", "").strip()
    conf_path = (
        Path(raw_conf_path).expanduser()
        if raw_conf_path
        else Path.home() / ".goal-flight" / "capacity.local.json"
    )
    if conf_path == Path(os.devnull):
        local_overrides = {}
    else:
        try:
            local_overrides = json.loads(conf_path.read_text(encoding="utf-8"))
        except FileNotFoundError:
            local_overrides = {}
        except (OSError, UnicodeError, ValueError) as exc:
            raise WorktreeSeatError(
                f"capacity override {conf_path} is unreadable or invalid JSON: {exc}"
            ) from exc
        if not isinstance(local_overrides, dict):
            raise WorktreeSeatError(
                f"capacity override {conf_path} must contain a JSON object"
            )
    return conf_path, local_overrides


def configured_worktree_seats() -> int:
    conf_path, local_overrides = _load_local_overrides()
    if "worktrees_per_repo" in local_overrides:
        configured = local_overrides["worktrees_per_repo"]
        if isinstance(configured, int) and not isinstance(configured, bool) and configured > 0:
            return configured
        raise WorktreeSeatError(
            f"{conf_path}: worktrees_per_repo must be a positive integer, "
            f"got {configured!r}"
        )
    raw = os.environ.get(WORKTREES_PER_REPO_ENV)
    env_name = WORKTREES_PER_REPO_ENV
    if raw is None or not raw.strip():
        raw = os.environ.get(WORKTREE_SEATS_ENV)
        env_name = WORKTREE_SEATS_ENV
    if raw is None or not raw.strip():
        return DEFAULT_WORKTREE_SEATS
    try:
        value = int(raw)
    except ValueError as exc:
        raise WorktreeSeatError(
            f"{env_name} must be a positive integer, got {raw!r}"
        ) from exc
    if value < 1:
        raise WorktreeSeatError(
            f"{env_name} must be a positive integer, got {raw!r}"
        )
    return value


def _configured_seat_sparse_pattern(project_root: Path) -> str | None:
    _, local_overrides = _load_local_overrides()
    configured = local_overrides.get("seat_sparse_pattern_files")
    if configured is None:
        return None
    if not isinstance(configured, dict):
        print(
            "goalflight seat sparse: seat_sparse_pattern_files must be an object; "
            "creating a full seat",
            file=sys.stderr,
        )
        return None
    raw_path = configured.get(str(project_root))
    if raw_path is None:
        return None
    if not isinstance(raw_path, str) or not raw_path:
        print(
            f"goalflight seat sparse: invalid pattern path for {project_root}; "
            "creating a full seat",
            file=sys.stderr,
        )
        return None
    pattern_path = Path(raw_path).expanduser()
    if not pattern_path.is_absolute():
        print(
            f"goalflight seat sparse: pattern path {raw_path!r} for {project_root} "
            "is not absolute; creating a full seat",
            file=sys.stderr,
        )
        return None
    try:
        return pattern_path.read_text(encoding="utf-8")
    except (OSError, UnicodeError) as exc:
        print(
            f"goalflight seat sparse: cannot read pattern {pattern_path}: {exc}; "
            "creating a full seat",
            file=sys.stderr,
        )
        return None


def _sparse_pattern_has_root(pattern: str) -> bool:
    return any(line.strip() == "/*" for line in pattern.splitlines())


def _resolved_config_key(key: object) -> Path | None:
    if not isinstance(key, str) or not key:
        return None
    try:
        return Path(key).expanduser().resolve()
    except OSError:
        return None


def seat_cow_enabled(project_root: Path) -> bool:
    """Copy-on-write is on by default; explicit false or invalid values stay off."""
    _conf_path, overrides = _load_local_overrides()
    if "seat_cow_templates" not in overrides:
        return True
    configured = overrides["seat_cow_templates"]
    if not isinstance(configured, dict):
        print(
            "goalflight seat cow: seat_cow_templates must be an object; "
            "leaving copy-on-write off",
            file=sys.stderr,
        )
        return False
    resolved = project_root.resolve()
    matches = [
        value
        for key, value in configured.items()
        if _resolved_config_key(key) == resolved
    ]
    if not matches:
        return True
    first = matches[0]
    if any(value != first or type(value) is not type(first) for value in matches[1:]):
        print(
            f"goalflight seat cow: seat_cow_templates has conflicting values for "
            f"{project_root}; leaving copy-on-write off",
            file=sys.stderr,
        )
        return False
    if isinstance(first, bool):
        return first
    print(
        f"goalflight seat cow: invalid seat_cow_templates value for "
        f"{project_root}; leaving copy-on-write off",
        file=sys.stderr,
    )
    return False


def _cow_profile_pattern(project_root: Path) -> str:
    pattern = _configured_seat_sparse_pattern(project_root)
    if pattern is None or not _sparse_pattern_has_root(pattern):
        return "/*\n"
    return pattern


def _cow_population_failure(worktree_path: Path, reason: object) -> WorktreeSeatUnavailable:
    return WorktreeSeatUnavailable(
        f"CoW-only population failed for {worktree_path} (cow_required): {reason}",
        seat_name=worktree_path.name,
        reason="cow_required",
        skipped_slots=((worktree_path.name, "cow_required"),),
    )


def _cow_clone_refused(reason: str | None) -> bool:
    return bool(reason and reason.startswith(("filesystem-not-apfs", "clonefile-unsupported:", "clonefile-failed:")))


def _remint_cow_flag_path() -> Path:
    return Path.home() / ".goal-flight" / "remint-cow.flag"


def _plain_checkout_forbidden(
    worktree_path: Path, operation: str, *, cow_proven: bool = False,
    forbidden: bool = True,
) -> None:
    if forbidden and _remint_cow_flag_path().is_file() and not cow_proven:
        raise WorktreeSeatUnavailable(
            f"retryable CoW-only mode refused plain {operation} for {worktree_path}",
            seat_name=worktree_path.name,
            reason="cow_required",
        )


_CowPlan = tuple[bool, str | None, str | None]


_NO_COW_TEMPLATE = "no-template: run refresh-seat-cow-templates"


def _cow_prepare_outside_locks(
    project_root: Path, base_commit: str, *, deadline: float | None = None,
    pass_fds: tuple[int, ...] = (), require_cow: bool = False,
) -> _CowPlan:
    """Check the published template before taking pool allocation locks."""
    if not require_cow and not seat_cow_enabled(project_root):
        return False, None, None
    deadline = _cap_seat_deadline(deadline)
    pattern = _cow_profile_pattern(project_root)
    import goalflight_seat_cow as cow
    if require_cow and _remint_cow_flag_path().is_file():
        deadline = _cap_seat_deadline(time.monotonic() + cow._TEMPLATE_BUILD_FLAGGED_TIMEOUT_S)

    try:
        deadline_kwargs = (
            {"deadline": deadline, "pass_fds": pass_fds}
            if deadline is not None else {}
        )
        generation = cow.open_usable_generation(
            project_root, base_commit=base_commit, pattern=pattern,
            **deadline_kwargs,
        )
        if generation is None:
            supported, reason, _ = cow.clonefile_support(project_root)
            if supported:
                reason = _NO_COW_TEMPLATE
                if not require_cow:
                    cow._checkout_config(project_root, **deadline_kwargs)
                    cow._checkout_attributes(project_root, base_commit, **deadline_kwargs)
            else:
                reason = reason or "filesystem-not-apfs"
        else:
            generation.release()
            reason = None
    except cow.CowFallback as exc:
        reason = exc.reason
    except goalflight_subprocess.ProcessGroupTerminationUncertain:
        raise
    except Exception as exc:
        print(
            f"goalflight seat cow: {project_root}: template preparation failed: {exc}",
            file=sys.stderr,
        )
        reason = f"template-build-failed: {exc}"

    if _cow_clone_refused(reason) or (require_cow and reason is not None):
        raise WorktreeSeatUnavailable(
            f"retryable CoW-only preparation failed for {project_root}: {reason}",
            reason="cow_required",
        )
    return True, reason, pattern


def sanitize_controller_ring_label(label: str | None) -> str:
    """Return a filesystem-safe, stable ring label.

    Empty or unsafe labels collapse to ``unlabeled``. The fallback is
    documented and must stay the same across dispatches.
    """
    raw = str(label or "").strip()
    if not raw:
        return UNLABELED_CONTROLLER_RING
    cleaned = re.sub(r"[^A-Za-z0-9._-]+", "-", raw).strip(".-")
    if not cleaned or cleaned in {".", ".."} or not _SAFE_RING_LABEL.fullmatch(cleaned):
        return UNLABELED_CONTROLLER_RING
    return cleaned[:64]


def default_controller_ring_label(
    explicit_label: str | None = None,
    *,
    project_root: Path | None = None,
) -> str:
    """Resolve the ring label: explicit, else repo-name fallback, else unlabeled."""
    if explicit_label is not None and str(explicit_label).strip():
        return sanitize_controller_ring_label(explicit_label)
    if project_root is not None:
        name = Path(project_root).name.strip()
        if name:
            return sanitize_controller_ring_label(name)
    return UNLABELED_CONTROLLER_RING


def default_seat_base(
    project_root: Path, *, timeout: float | None = None
) -> str:
    """Project default ref: ``origin/main`` when it exists, else ``HEAD``."""
    proc = _git_proc(
        project_root,
        "rev-parse",
        "--verify",
        "origin/main^{commit}",
        timeout=timeout,
    )
    if proc is not None and proc.returncode == 0:
        return "origin/main"
    return "HEAD"


def _slot_from_seat_name(name: str, prefix: str) -> int | None:
    if not name.startswith(prefix):
        return None
    rest = name[len(prefix) :]
    if rest.isdigit() and int(rest) >= 1:
        return int(rest)
    return None


def pool_seat_name(path: str | Path) -> str | None:
    """Return ``s-N`` or legacy ``wt-N`` when the basename matches a worktree pattern.

    A matching name is necessary but not sufficient for a maintained worktree.
    Ad-hoc worktrees can be named ``s-5`` or ``wt-5``; ask
    ``registered_pool_seat_verdict``.
    """
    name = Path(path).name
    if _slot_from_seat_name(name, CAPTIVE_SEAT_PREFIX) is not None:
        return name
    if _slot_from_seat_name(name, WORKTREE_SEAT_PREFIX) is not None:
        return name
    return None


def is_pool_seat_path(path: str | Path) -> bool:
    """True when the basename looks like ``s-N`` or ``wt-N``. Not a registration check."""
    return pool_seat_name(path) is not None


def controller_ring_root(project_root: Path, controller_label: str | None) -> Path:
    """Return ``{repo}/worktrees/{label}`` for a controller's captive ring."""
    label = default_controller_ring_label(controller_label, project_root=project_root)
    return Path(project_root).resolve() / "worktrees" / label


def repository_worktree_root(project_root: Path) -> Path:
    """Return the single repository-wide managed worktree directory."""
    return Path(project_root).resolve() / "worktrees"


def _exclude_managed_worktrees(
    project_root: Path,
    *,
    timeout: float | None = None,
    deadline: float | None = None,
) -> None:
    project_root = Path(project_root).resolve()
    managed_root = repository_worktree_root(project_root)
    pattern = "/" + managed_root.relative_to(project_root).as_posix().rstrip("/") + "/"

    def git_timeout() -> float | None:
        if deadline is None or deadline == float("inf"):
            return timeout
        remaining = _deadline_timeout(deadline)
        return remaining if timeout is None else min(timeout, remaining)

    exclude_value = _git(
        project_root,
        "rev-parse",
        "--git-path",
        "info/exclude",
        timeout=git_timeout(),
        deadline=deadline,
    )
    exclude_path = Path(exclude_value)
    if not exclude_path.is_absolute():
        exclude_path = project_root / exclude_path
    git_dir = Path(_git(
        project_root,
        "rev-parse",
        "--absolute-git-dir",
        timeout=git_timeout(),
        deadline=deadline,
    )).resolve()

    def checked_parent() -> tuple[Path | None, str | None]:
        if exclude_path.is_symlink():
            return None, "exclude file is a symlink"
        if exclude_path.parent.is_symlink():
            return None, "exclude directory is a symlink"
        try:
            resolved_parent = exclude_path.parent.resolve(strict=False)
            resolved_exclude = exclude_path.resolve(strict=False)
        except OSError as exc:
            return None, f"cannot resolve exclude path: {exc}"
        if not resolved_parent.is_relative_to(git_dir):
            return None, "exclude directory resolves outside the Git directory"
        if not resolved_exclude.is_relative_to(git_dir):
            return None, "exclude file resolves outside the Git directory"
        return resolved_parent, None

    def warn_and_skip(reason: str) -> None:
        print(
            f"goalflight worktree pool: skipping unsafe Git exclude {exclude_path}: {reason}",
            file=sys.stderr,
        )

    resolved_parent, unsafe_reason = checked_parent()
    if unsafe_reason:
        warn_and_skip(unsafe_reason)
        return
    pattern_bytes = pattern.encode("utf-8")
    try:
        exclude_path.parent.mkdir(parents=True, exist_ok=True)
        resolved_parent, unsafe_reason = checked_parent()
        if unsafe_reason or resolved_parent is None:
            warn_and_skip(unsafe_reason or "cannot resolve exclude directory")
            return
        parent_fd = os.open(
            resolved_parent,
            os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW,
        )
        try:
            exclude_fd = os.open(
                exclude_path.name,
                os.O_RDWR | os.O_CREAT | os.O_APPEND | os.O_NOFOLLOW
                | getattr(os, "O_NONBLOCK", 0),
                0o666,
                dir_fd=parent_fd,
            )
            try:
                exclude_stat = os.fstat(exclude_fd)
                if not stat.S_ISREG(exclude_stat.st_mode):
                    warn_and_skip("exclude path is not a regular file")
                    return
                if exclude_stat.st_nlink > 1:
                    warn_and_skip("exclude file has multiple hard links")
                    return
                handle = os.fdopen(exclude_fd, "a+b")
                exclude_fd = -1
                with handle:
                    _flock_exclusive_until(
                        handle.fileno(),
                        deadline=deadline,
                        description=f"Git exclude file lock {exclude_path}",
                    )
                    handle.seek(0)
                    contents = handle.read()
                    if pattern_bytes in contents.splitlines():
                        return
                    separator = b"" if not contents or contents.endswith(b"\n") else b"\n"
                    handle.seek(0, os.SEEK_END)
                    handle.write(separator + pattern_bytes + b"\n")
                    handle.flush()
            finally:
                if exclude_fd >= 0:
                    os.close(exclude_fd)
        finally:
            os.close(parent_fd)
    except OSError as exc:
        if exc.errno in {errno.ELOOP, errno.ENOTDIR, errno.EISDIR}:
            warn_and_skip(f"exclude path became unsafe before it could be opened: {exc}")
            return
        raise WorktreeSeatError(
            f"cannot update local Git exclude file {exclude_path}: {exc}"
        ) from exc


def read_only_worktree_root(project_root: Path) -> Path:
    """Return the shared detached-checkout directory."""
    return repository_worktree_root(project_root) / READ_ONLY_WORKTREE_DIR


def read_only_allocation_lock_path(
    project_root: Path, *, timeout: float | None = None
) -> Path:
    """Return the lock shared by detached-checkout allocation and GC."""
    return _seat_lock_root(project_root, timeout=timeout) / "readonly-allocation.lock"


def read_only_worktree_path_verdict(
    path: str | Path, *, project_root: Path
) -> tuple[str, str]:
    """Classify a read-only path without following a symlink into the pool."""
    root = read_only_worktree_root(project_root)
    candidate = Path(path).expanduser()
    if not candidate.is_absolute():
        candidate = Path(project_root).resolve() / candidate
    try:
        if root.is_symlink():
            return UNKNOWN, f"read-only root is a symlink: {root}"
        root_real = root.resolve(strict=False)
        if root_real != root:
            return UNKNOWN, f"read-only root resolves through a symlink: {root}"
        relative = candidate.relative_to(root)
    except ValueError:
        return NO, f"{candidate} is not under {root}"
    except OSError as exc:
        return UNKNOWN, f"{candidate} could not be classified ({exc})"
    if len(relative.parts) != 1:
        return NO, f"{candidate} is not a direct read-only checkout"
    managed_verdict, managed_reason = managed_worktree_path_verdict(
        candidate, project_root=project_root
    )
    if managed_verdict == UNKNOWN:
        return UNKNOWN, managed_reason
    if is_pool_seat_path(candidate) or managed_verdict == YES:
        return UNKNOWN, f"{candidate} is also a pooled worktree path"
    if candidate.is_symlink():
        return UNKNOWN, f"read-only checkout is a symlink: {candidate}"
    try:
        resolved = candidate.resolve(strict=False)
    except OSError as exc:
        return UNKNOWN, f"read-only checkout could not be resolved ({exc})"
    if resolved.parent != root_real:
        return UNKNOWN, f"read-only checkout resolves outside {root}"
    return YES, f"direct child of {root}"


def is_read_only_worktree_path(path: str | Path, *, project_root: Path) -> bool:
    """True for a safe direct child of the shared detached-checkout directory."""
    verdict, _reason = read_only_worktree_path_verdict(path, project_root=project_root)
    return verdict == YES


def is_managed_worktree_path(path: str | Path, *, project_root: Path) -> bool:
    """Recognize a path; callers needing safety reasons must use the tri-state helper."""
    verdict, _reason = managed_worktree_path_verdict(path, project_root=project_root)
    return verdict == YES


def managed_worktree_path_verdict(
    path: str | Path, *, project_root: Path
) -> tuple[str, str]:
    """Classify a managed-looking path without turning inspection errors into NO."""
    try:
        resolved = Path(path).resolve()
        root = repository_worktree_root(project_root).resolve()
        rel = resolved.relative_to(root)
    except ValueError:
        return NO, f"{path} is not under the managed worktree root"
    except OSError as exc:
        return UNKNOWN, f"{path} could not be classified ({exc})"
    parts = rel.parts
    if len(parts) == 1:
        if is_captive_seat_name(parts[0]):
            return YES, f"{path} is a managed pooled worktree"
        return NO, f"{path} is not a managed pooled worktree"
    if len(parts) == 2 and is_captive_seat_name(parts[1]):
        return YES, f"{path} is a managed pooled worktree"
    return NO, f"{path} is not a managed pooled worktree"


def is_controller_ring_seat(
    path: str | Path,
    *,
    project_root: Path,
    controller_label: str | None,
) -> bool:
    """True when ``path`` is ``worktrees/{this-controller}/s-N``."""
    try:
        resolved = Path(path).resolve()
        ring = controller_ring_root(project_root, controller_label).resolve()
    except OSError:
        return False
    if resolved.parent != ring:
        return False
    return _slot_from_seat_name(resolved.name, CAPTIVE_SEAT_PREFIX) is not None


def is_reserved_seat_notes_path(relpath: str) -> bool:
    """True when a porcelain path is inside the reserved seat-notes namespace."""
    text = relpath.replace("\\", "/").strip()
    if text.startswith("./"):
        text = text[2:]
    return text == SEAT_NOTES_NAMESPACE or text.startswith(SEAT_NOTES_NAMESPACE + "/")


def _registered_pool_seat_lock_info(
    path: str | Path,
    *,
    project_root: Path,
    deadline: float | None = None,
    git_args_prefix: tuple[str, ...] = (),
    registry_root: Path | None = None,
    allow_registry_migration: bool = True,
) -> tuple[
    str,
    str,
    Path | None,
    _RegisteredLockIdentity | os.stat_result | None,
]:
    """Return registration plus the lock identity used for that verdict."""
    try:
        root = project_root.resolve()
    except OSError as exc:
        return "unknown", f"project root unresolvable ({exc})", None, None
    try:
        resolved = Path(path).resolve()
    except OSError as exc:
        return "unknown", f"worktree path unresolvable ({exc})", None, None

    managed_root = root / "worktrees"
    try:
        managed_root = managed_root.resolve()
    except OSError as exc:
        return "unknown", f"managed worktree root unresolvable ({exc})", None, None

    try:
        rel = resolved.relative_to(managed_root)
    except ValueError:
        return (
            "no",
            f"{resolved} is not under the managed worktree root {managed_root}",
            None,
            None,
        )
    except OSError as exc:
        return (
            "unknown",
            f"managed worktree path could not be compared ({exc})",
            None,
            None,
        )

    parts = rel.parts
    lock_subdir: str | None = None
    if len(parts) == 1:
        seat_name = pool_seat_name(parts[0])
        prefix = (
            CAPTIVE_SEAT_PREFIX
            if seat_name and is_captive_seat_name(seat_name)
            else WORKTREE_SEAT_PREFIX
        )
        if seat_name is None or _slot_from_seat_name(seat_name, prefix) is None:
            return "no", f"{resolved.name} is not a pool worktree name", None, None
    elif len(parts) == 2:
        seat_name = pool_seat_name(parts[1])
        prefix = CAPTIVE_SEAT_PREFIX
        if seat_name is None or _slot_from_seat_name(seat_name, prefix) is None:
            return "no", f"{resolved.name} is not a pool worktree name", None, None
        lock_subdir = parts[0]
    else:
        return (
            "no",
            f"{resolved} is not a managed worktree path under {managed_root}",
            None,
            None,
        )

    try:
        seat_limit = configured_worktree_seats()
    except WorktreeSeatError as exc:
        return "unknown", f"worktree configuration unreadable ({exc})", None, None

    slot = _slot_from_seat_name(seat_name, prefix)
    if slot is None:
        return (
            "no",
            f"{seat_name} is not a valid managed worktree id",
            None,
            None,
        )

    try:
        registry_root = (
            Path(registry_root).resolve()
            if registry_root is not None
            else _git_common_dir(
                root,
                git_args_prefix=git_args_prefix,
                timeout=(
                    None
                    if deadline is None
                    else _deadline_timeout(deadline)
                ),
                deadline=deadline,
            )
        )
        lock_root = registry_root / "goalflight-worktree-seat-locks"
    except WorktreeSeatError as exc:
        if deadline is not None and (
            "timed out" in str(exc).lower() or time.monotonic() >= deadline
        ):
            return (
                "unknown",
                "worktree lock directory deadline expired; retaining checkout",
                None,
                None,
            )
        return "unknown", f"worktree lock directory unreadable ({exc})", None, None
    if lock_subdir:
        lock_root = lock_root / lock_subdir

    lock_path = lock_root / f"{seat_name}.lock"
    try:
        if lock_root.is_symlink():
            return (
                "unknown",
                f"worktree lock root is a symlink ({lock_root})",
                None,
                None,
            )
    except FileNotFoundError:
        return (
            "no",
            f"no worktree lock for {seat_name}; path is not a registered pool worktree",
            None,
            None,
        )
    except OSError as exc:
        return (
            "unknown",
            f"worktree lock unreadable for {seat_name} ({exc})",
            None,
            None,
        )

    try:
        current = os.lstat(lock_path)
    except FileNotFoundError:
        try:
            registered = _registered_lock_identity(
                lock_path, registry_root=registry_root, deadline=deadline,
                allow_migration=allow_registry_migration,
            )
        except OSError as exc:
            return "unknown", str(exc), None, None
        if registered is not None:
            return "unknown", f"registered worktree lock disappeared ({lock_path})", None, None
        return (
            "no",
            f"no worktree lock for {seat_name}; path is not a registered pool worktree",
            None,
            None,
        )
    except OSError as exc:
        return "unknown", f"worktree lock unreadable for {seat_name} ({exc})", None, None
    if stat.S_ISLNK(current.st_mode) or not stat.S_ISREG(current.st_mode):
        return "unknown", f"worktree lock is not a regular file ({lock_path})", None, None
    try:
        registered = _registered_lock_identity(
            lock_path, registry_root=registry_root, deadline=deadline,
            allow_migration=allow_registry_migration,
        )
    except OSError as exc:
        return "unknown", str(exc), None, None
    if registered is None:
        return (
            "unknown",
            f"worktree lock identity is not registered ({lock_path})",
            lock_path,
            current,
        )
    if not _lock_path_matches_identity(lock_path, registered):
        return "unknown", f"worktree lock identity changed ({lock_path})", None, None
    return "yes", f"registered pool worktree {seat_name}", lock_path, registered


def registered_pool_seat_verdict(
    path: str | Path,
    *,
    project_root: Path,
    deadline: float | None = None,
) -> tuple[str, str]:
    """Ask the pool whether ``path`` is a registered worktree.

    Returns ``("yes"|"no"|"unknown", reason)``. Name is irrelevant unless the
    path is a managed seat — either the captive
    ``<project>/worktrees/<label>/s-N`` ring or the legacy
    ``<project>/worktrees/wt-N`` layout — *and* the matching lock file exists.
    A missing lock is "not registered" (de-registered and ad-hoc trees are
    litter). If registration cannot be determined, the verdict is unknown so
    a deleter retains.
    """
    verdict, reason, _lock_path, _lock_stat = _registered_pool_seat_lock_info(
        path, project_root=project_root, deadline=deadline
    )
    return verdict, reason


def _git(
    cwd: Path,
    *args: str,
    input_text: str | None = None,
    env: dict[str, str] | None = None,
    timeout: float | None = None,
    deadline: float | None = None,
    pass_fds: tuple[int, ...] = (),
    population: bool = False,
    identity_probe_budget: _SeatPreparationProbeBudget | None = None,
) -> str:
    kwargs = {"input_text": input_text, "env": env, "timeout": timeout}
    if pass_fds:
        kwargs["pass_fds"] = pass_fds
    if population:
        kwargs["population"] = True
    if identity_probe_budget is not None:
        kwargs["identity_probe_budget"] = identity_probe_budget
    if deadline is not None:
        kwargs["deadline"] = deadline
    result = _git_proc(cwd, *args, **kwargs)
    if result is None:
        raise WorktreeSeatError(f"git {' '.join(args)} could not run in {cwd}")
    if result.returncode != 0:
        detail = (result.stderr or result.stdout or "").strip()
        raise WorktreeSeatError(f"git {' '.join(args)} failed in {cwd}: {detail}")
    return result.stdout.strip()


def _git_nul(
    cwd: Path,
    *args: str,
    input_text: str | None = None,
    env: dict[str, str] | None = None,
    timeout: float | None = None,
    deadline: float | None = None,
    pass_fds: tuple[int, ...] = (),
) -> str:
    """Run a Git command whose NUL-delimited output must keep path bytes."""
    kwargs = {"input_text": input_text, "env": env, "timeout": timeout}
    if deadline is not None:
        kwargs["deadline"] = deadline
    if pass_fds:
        kwargs["pass_fds"] = pass_fds
    kwargs["path_bytes"] = True
    result = _git_proc(cwd, *args, **kwargs)
    if result is None:
        raise WorktreeSeatError(f"git {' '.join(args)} could not run in {cwd}")
    if result.returncode != 0:
        detail = (result.stderr or result.stdout or "").strip()
        raise WorktreeSeatError(f"git {' '.join(args)} failed in {cwd}: {detail}")
    return result.stdout


def _git_identity(
    cwd: Path, *, timeout: float | None = None, deadline: float | None = None
) -> tuple[str, str, str] | None:
    """Return realpath git-dir, common-dir, and worktree top-level."""
    try:
        result = goalflight_subprocess.run_with_deadline(
            [
                "git",
                *_POPULATION_GIT_CONFIG,
                "-C",
                str(cwd),
                "rev-parse",
                "--path-format=absolute",
                "--git-dir",
                "--git-common-dir",
                "--show-toplevel",
            ],
            text=True,
            encoding="utf-8",
            errors="replace",
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            env=_seat_git_env(cwd, None),
            check=False,
            timeout=timeout,
            deadline=deadline,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    if result.returncode != 0:
        return None
    values = [line.strip() for line in result.stdout.splitlines() if line.strip()]
    if len(values) != 3:
        return None
    def resolved(value: str) -> str:
        path = Path(value)
        if not path.is_absolute():
            path = cwd / path
        return os.path.realpath(str(path))

    return resolved(values[0]), resolved(values[1]), resolved(values[2])


def _git_worktree_target_args(args: tuple[str, ...]) -> tuple[str, ...] | None:
    """Return worktree paths, or None when a mutating target is ambiguous."""
    if len(args) < 2 or args[0] != "worktree":
        return ()
    subcommand = args[1]
    if subcommand not in _GIT_WORKTREE_TARGET_COMMANDS:
        return ()
    values: list[str] = []
    index = 2
    while index < len(args):
        value = args[index]
        if value == "--":
            values.extend(args[index + 1 :])
            break
        if value in {"-b", "-B", "--branch", "--orphan", "--reason"}:
            index += 2
            continue
        if (
            value.startswith("--branch=")
            or value.startswith("--orphan=")
            or value.startswith("--reason=")
        ):
            index += 1
            continue
        if value.startswith("-"):
            index += 1
            continue
        values.append(value)
        index += 1
    required = 2 if subcommand == "move" else 1
    if len(values) < required:
        return None
    return tuple(values[:required])


def guard_worktree_mutation(
    cwd: Path, *args: str, timeout: float | None = None,
    deadline: float | None = None,
) -> str | None:
    """Refuse worktree mutations whose target is the repository main checkout."""
    if not args:
        return None
    command = args[0]
    if command == "worktree":
        targets = _git_worktree_target_args(args)
        if targets is None:
            return f"refusing git {' '.join(args)}: cannot determine target worktree"
        if not targets:
            return None
    elif command == "stash":
        if len(args) > 1 and args[1] in {"list", "show"}:
            return None
        targets = (str(cwd),)
    elif command in _GIT_MUTATING_COMMANDS:
        targets = (str(cwd),)
    else:
        return None

    if deadline == float("inf"):
        deadline = None
    if deadline is not None:
        remaining = _deadline_timeout(deadline)
        timeout = remaining if timeout is None else min(timeout, remaining)
    started = time.monotonic() if timeout is not None else None

    def remaining_timeout() -> float | None:
        if started is None:
            return None
        return max(0.0, timeout - (time.monotonic() - started))

    source_timeout = remaining_timeout()
    if source_timeout is not None and source_timeout <= 0.0:
        return (
            f"refusing git {' '.join(args)}: repository identity probe budget "
            "expired before source identity; caller-supplied Git operation work "
            "consumed the available budget"
        )
    identity_kwargs = {"deadline": deadline} if deadline is not None else {}
    source = _git_identity(
        cwd, timeout=source_timeout, **identity_kwargs,
    )
    if source is None:
        return f"refusing git {' '.join(args)}: cannot verify repository identity"
    if command == "worktree" and source[2] != os.path.realpath(str(cwd)):
        return f"refusing git {' '.join(args)}: {cwd} is not the Git worktree root"
    if command != "worktree":
        if source[0] == source[1]:
            # update-ref intentionally writes refs in the repository from its
            # root (for keep refs and pinning). A hollow linked-worktree path
            # can resolve to that same repository, so allow this command only
            # when the caller's path is the resolved worktree root.
            if command == "update-ref" and os.path.realpath(str(cwd)) == source[2]:
                return None
            return (
                f"refusing git {' '.join(args)}: target {source[2]} is the "
                "repository main worktree"
            )
        if source[2] != os.path.realpath(str(cwd)):
            return f"refusing git {' '.join(args)}: {cwd} is not the Git worktree root"
        return None
    source_main = source[1]
    source_main = os.path.realpath(str(Path(source_main).parent))
    for raw_target in targets:
        target = Path(raw_target).expanduser()
        if not target.is_absolute():
            target = cwd / target
        target_real = os.path.realpath(str(target))
        if target_real == source_main:
            return (
                f"refusing git {' '.join(args)}: target {target_real} is the "
                "repository main worktree"
            )
        target_identity = None
        if Path(target_real).is_dir():
            target_timeout = remaining_timeout()
            if target_timeout is not None and target_timeout <= 0.0:
                return (
                    f"refusing git {' '.join(args)}: repository identity probe "
                    "budget expired before target identity; the source identity "
                    "probe consumed the shared Git-command budget"
                )
            target_identity = _git_identity(
                Path(target_real), timeout=target_timeout, **identity_kwargs,
            )
        if target_identity is None:
            if not (is_pool_seat_path(target_real) and _path_presence(target) != "absent"):
                continue
            return (
                f"refusing git {' '.join(args)}: cannot verify target worktree "
                f"{target_real}"
            )
        target_git, target_common, target_top = target_identity
        if target_git == target_common or target_top == source_main:
            # An empty directory directly under the read-only allocator root
            # is a valid worktree-add target. Git's identity probe walks up
            # from it and reports the containing main checkout until add runs.
            readonly_root = read_only_worktree_root(cwd).resolve()
            try:
                empty_readonly_target = (
                    Path(target_real).parent == readonly_root
                    and not target.is_symlink()
                    and not any(Path(target_real).iterdir())
                )
            except OSError:
                empty_readonly_target = False
            if empty_readonly_target:
                continue
            return (
                f"refusing git {' '.join(args)}: target {target_real} is the "
                "repository main worktree"
            )
        if target_top != target_real:
            return f"refusing git {' '.join(args)}: {target_real} is not the Git worktree root"
    return None


def _seat_git_env(cwd: Path, env: dict[str, str] | None) -> dict[str, str] | None:
    if not (is_pool_seat_path(cwd) or cwd.parent.name == READ_ONLY_WORKTREE_DIR):
        return env
    # Keep Git from walking into the enclosing repo if .git disappears
    # between checking the toplevel and starting the operation.
    return {
        **(os.environ if env is None else env),
        "GIT_CEILING_DIRECTORIES": str(cwd.resolve().parent),
    }


def _git_proc(
    cwd: Path,
    *args: str,
    input_text: str | None = None,
    env: dict[str, str] | None = None,
    timeout: float | None = None,
    deadline: float | None = None,
    pass_fds: tuple[int, ...] = (),
    population: bool = False,
    identity_probe_budget: _SeatPreparationProbeBudget | None = None,
    path_bytes: bool = False,
) -> subprocess.CompletedProcess[str] | None:
    deadline = _cap_seat_deadline(deadline)
    # The cleanup watchdog owns explicitly unbounded Git operations.
    if deadline == float("inf"):
        deadline = None
    guarded_args = args
    while len(guarded_args) >= 2 and guarded_args[0] == "-c":
        guarded_args = guarded_args[2:]
    read_only_population = population or (
        guarded_args[:2] == ("worktree", "add") and bool(pass_fds)
    )
    args = (*_POPULATION_GIT_CONFIG, *args)
    if deadline is not None:
        if read_only_population:
            timeout_cap = READ_ONLY_POPULATION_TIMEOUT_S
        elif guarded_args[:1] == ("status",) and timeout is not None:
            # Status callers reserve their full scan and retry budgets explicitly.
            timeout_cap = max(READ_ONLY_GIT_TIMEOUT_S, timeout)
        else:
            timeout_cap = READ_ONLY_GIT_TIMEOUT_S
        remaining = _deadline_timeout(deadline, cap=timeout_cap)
        timeout = remaining if timeout is None else min(timeout, remaining)
    started = time.monotonic() if timeout is not None else None
    if timeout is not None and timeout <= 0.0 and identity_probe_budget is None:
        if deadline is None:
            reason = (
                f"git {' '.join(args)} not started: its caller-supplied timeout "
                "was exhausted before the repository identity check"
            )
        else:
            consumed_by = (
                "copy-on-write population work"
                if read_only_population
                else "caller-supplied operation work"
            )
            reason = (
                f"git {' '.join(args)} not started: its shared deadline expired "
                f"before the repository identity check; {consumed_by} exhausted "
                "the remaining budget"
            )
        if read_only_population:
            raise subprocess.TimeoutExpired(
                ["git", *args], timeout, stderr=reason
            )
        return subprocess.CompletedProcess(["git", *args], 124, "", reason)

    if identity_probe_budget is not None:
        try:
            guard_timeout = identity_probe_budget.reserve(
                f"repository identity for git {' '.join(guarded_args)}",
                SEAT_PREPARATION_PROBE_TIMEOUT_S,
            )
        except WorktreeSeatError as exc:
            return subprocess.CompletedProcess(
                ["git", *args], 124, "", str(exc)
            )
        guard_kwargs = {"timeout": guard_timeout}
        if _seat_operation_deadline.get() is not None:
            guard_kwargs["deadline"] = deadline
    else:
        # Identity verification normally stays inside the operation deadline.
        # The expired case above prevents a 0.0 s identity subprocess.
        guard_kwargs = {
            "timeout": READ_ONLY_GIT_TIMEOUT_S if read_only_population else timeout
        }
        if deadline is not None:
            guard_kwargs["deadline"] = deadline
    guard_error = guard_worktree_mutation(cwd, *guarded_args, **guard_kwargs)
    if guard_error is not None:
        if (
            _seat_operation_deadline.get() is not None
            and deadline is not None
            and time.monotonic() >= deadline
        ):
            raise subprocess.TimeoutExpired(["git", *args], timeout)
        return subprocess.CompletedProcess(
            ["git", *args], 128, "", guard_error
        )
    env = _seat_git_env(cwd, env)
    command_timeout = timeout
    if started is not None:
        command_timeout = max(0.0, timeout - (time.monotonic() - started))
        if command_timeout <= 0.0:
            if deadline is None:
                reason = (
                    f"git {' '.join(args)} not started: its caller-supplied timeout "
                    "was consumed by the repository identity check"
                )
            else:
                reason = (
                    f"git {' '.join(args)} not started: the shared "
                    f"{'population' if read_only_population else 'operation'} deadline expired "
                    "because the repository identity check consumed the remaining time"
                )
            if read_only_population:
                raise subprocess.TimeoutExpired(
                    ["git", *args], timeout, stderr=reason
                )
            return subprocess.CompletedProcess(
                ["git", *args], 124, "", reason
            )
    child_started_ns: int | None = None

    def mark_git_child_start() -> int | None:
        if (
            deadline is not None
            and deadline - time.monotonic()
            <= goalflight_subprocess._PROCESS_CLEANUP_GRACE_SECONDS
        ):
            # run_with_deadline will refuse to start a child when no cleanup
            # window remains, so a timeout here cannot own a new index lock.
            return None
        return time.time_ns()

    try:
        run_kwargs = {
            "cwd": str(cwd),
            "text": True,
            "encoding": "utf-8",
            "errors": "surrogateescape" if path_bytes else "replace",
            "stdout": subprocess.PIPE,
            "stderr": subprocess.PIPE,
            "env": env,
            "check": False,
            "timeout": command_timeout,
        }
        if pass_fds:
            run_kwargs["pass_fds"] = pass_fds
        if read_only_population:
            run_kwargs["kill_process_group_on_failure"] = True
        if deadline is not None:
            run_kwargs["deadline"] = deadline
        if input_text is None:
            child_started_ns = mark_git_child_start()
            return goalflight_subprocess.run_with_deadline(["git", *args], **run_kwargs)
        # Do not make communicate() write a potentially unbounded input string
        # to a pipe while Git's captured output pipes can fill.
        with tempfile.TemporaryFile(mode="w+b") as input_file:
            input_file.write(
                input_text.encode(
                    "utf-8", errors="surrogateescape" if path_bytes else "replace"
                )
            )
            input_file.flush()
            input_file.seek(0)
            child_started_ns = mark_git_child_start()
            return goalflight_subprocess.run_with_deadline(
                ["git", *args], stdin=input_file, **run_kwargs
            )
    except goalflight_subprocess.ProcessGroupTerminationUncertain as exc:
        cleanup_error = (
            _clean_timed_out_git_index_lock(
                cwd, args, child_started_ns, process_group_terminated=False
            )
            if child_started_ns is not None
            else None
        )
        if cleanup_error:
            if read_only_population:
                raise WorktreeSeatError(cleanup_error) from exc
            return subprocess.CompletedProcess(["git", *args], 124, "", cleanup_error)
        if read_only_population:
            raise
        return subprocess.CompletedProcess(
            ["git", *args], 124, "", "git command timed out; process group termination uncertain"
        )
    except subprocess.TimeoutExpired as exc:
        cleanup_error = (
            _clean_timed_out_git_index_lock(cwd, args, child_started_ns)
            if child_started_ns is not None
            else None
        )
        if cleanup_error:
            if read_only_population:
                raise WorktreeSeatError(cleanup_error) from exc
            return subprocess.CompletedProcess(["git", *args], 124, "", cleanup_error)
        if read_only_population:
            raise
        return subprocess.CompletedProcess(
            ["git", *args], 124, "", "git command timed out"
        )
    except (OSError, subprocess.SubprocessError):
        return None


def _condition(verdict: str, reason: str) -> dict[str, str]:
    return {"verdict": verdict, "reason": reason}


def seat_branch_name(dispatch_id: str) -> str:
    """Return the current branch name for a managed worktree."""
    return worktree_branch_name(dispatch_id)


def worktree_branch_name(dispatch_id: str) -> str:
    """Return the new branch prefix; readers continue to accept ``seat/*``."""
    raw = str(dispatch_id).strip()
    if not raw:
        raise WorktreeSeatError("dispatch id is empty; cannot name a worktree branch")
    return f"{WORKTREE_BRANCH_PREFIX}/{raw}"


def is_worktree_branch(branch: str | None) -> bool:
    """Accept both the new and legacy managed branch prefixes."""
    value = str(branch or "")
    return value.startswith(WORKTREE_BRANCH_PREFIX + "/") or value.startswith(
        SEAT_BRANCH_PREFIX + "/"
    )


def _git_common_dir(
    cwd: Path,
    *,
    timeout: float | None = None,
    deadline: float | None = None,
    pass_fds: tuple[int, ...] = (),
    git_args_prefix: tuple[str, ...] = (),
) -> Path:
    if timeout is None and deadline is None:
        raw = Path(_git(cwd, *git_args_prefix, "rev-parse", "--git-common-dir"))
    else:
        git_kwargs = {
            "timeout": _deadline_timeout(deadline) if timeout is None else timeout,
        }
        if deadline is not None:
            git_kwargs["deadline"] = deadline
        if pass_fds:
            git_kwargs["pass_fds"] = pass_fds
        raw = Path(_git(
            cwd, *git_args_prefix, "rev-parse", "--git-common-dir", **git_kwargs,
        ))
    return (raw if raw.is_absolute() else cwd / raw).resolve()


def _git_dir(
    cwd: Path,
    *,
    timeout: float | None = None,
    deadline: float | None = None,
    pass_fds: tuple[int, ...] = (),
) -> Path:
    raw = Path(_git(
        cwd, "rev-parse", "--git-dir",
        timeout=timeout, deadline=deadline, pass_fds=pass_fds,
    ))
    return (raw if raw.is_absolute() else cwd / raw).resolve()


def _clean_timed_out_git_index_lock(
    cwd: Path,
    args: tuple[str, ...],
    child_started_ns: int,
    *,
    process_group_terminated: bool = True,
) -> str | None:
    """Remove only an index lock attributable to a timed-out index writer.

    Claimed-seat reset callers retain both the per-seat lock-file claim and
    the seat's WorktreePathLock occupancy flock. External Git writers do not
    honor those locks, so the lock identity is checked again after the census.
    """
    command_args = args
    while len(command_args) >= 2 and command_args[0] == "-c":
        command_args = command_args[2:]
    command = command_args[0] if command_args else ""
    if command not in _GIT_MUTATING_COMMANDS or command == "clean":
        return None

    try:
        git_dir = _git_dir(cwd, timeout=SEAT_PREPARATION_PROBE_TIMEOUT_S)
    except (OSError, WorktreeSeatError) as exc:
        possible_lock_path = cwd / ".git" / "index.lock"
        marker = cwd / ".git"
        try:
            if marker.is_file():
                marker_text = marker.read_text(encoding="utf-8").strip()
                if marker_text.lower().startswith("gitdir:"):
                    raw_git_dir = Path(marker_text.split(":", 1)[1].strip())
                    git_dir = raw_git_dir if raw_git_dir.is_absolute() else cwd / raw_git_dir
                    possible_lock_path = git_dir / "index.lock"
        except (OSError, UnicodeError, ValueError):
            pass
        return (
            f"cannot resolve Git index lock {possible_lock_path} for timed-out "
            f"git {command} in {cwd}; refusing cleanup: {exc}"
        )
    lock_path = git_dir / "index.lock"
    try:
        lock_stat = lock_path.lstat()
    except FileNotFoundError:
        return None
    except OSError as exc:
        return f"cannot inspect Git index lock {lock_path}; refusing cleanup: {exc}"
    if not stat.S_ISREG(lock_stat.st_mode):
        return f"Git index lock {lock_path} is not a regular file; refusing cleanup"
    if lock_stat.st_mtime_ns < child_started_ns:
        return (
            f"Git index lock {lock_path} predates timed-out git {command}; "
            "refusing cleanup"
        )
    if not process_group_terminated:
        return (
            f"Git process-group termination is uncertain for index lock {lock_path}; "
            "refusing cleanup"
        )

    try:
        import goalflight_seat_dedupe

        has_open_files = goalflight_seat_dedupe._seat_has_open_handles(
            git_dir,
            SEAT_RESET_GIT_TIMEOUT_S,
            all_users=True,
        )
    except (OSError, RuntimeError, subprocess.SubprocessError, ValueError) as exc:
        return f"open-file census failed for Git index lock {lock_path}; refusing cleanup: {exc}"
    if has_open_files is not False:
        return f"Git index lock {lock_path} may still be open; refusing cleanup"
    try:
        current_lock_stat = lock_path.lstat()
    except FileNotFoundError:
        return None
    except OSError as exc:
        return f"cannot re-inspect Git index lock {lock_path}; refusing cleanup: {exc}"
    if (
        current_lock_stat.st_dev != lock_stat.st_dev
        or current_lock_stat.st_ino != lock_stat.st_ino
        or current_lock_stat.st_mtime_ns != lock_stat.st_mtime_ns
    ):
        return (
            f"Git index lock {lock_path} changed during the open-file census; "
            "refusing cleanup"
        )
    try:
        lock_path.unlink()
    except FileNotFoundError:
        return None
    except OSError as exc:
        return f"cannot remove timed-out Git index lock {lock_path}; refusing cleanup: {exc}"
    return None


def is_captive_seat_name(name: str) -> bool:
    """True when ``name`` is a captive ``s-N`` seat."""
    return _slot_from_seat_name(name, CAPTIVE_SEAT_PREFIX) is not None


def _seat_lock_root(
    project_root: Path,
    *,
    controller_label: str | None = None,
    timeout: float | None = None,
) -> Path:
    root = (
        _git_common_dir(project_root.resolve(), timeout=timeout)
        / "goalflight-worktree-seat-locks"
    )
    if controller_label is None:
        return root
    return root / sanitize_controller_ring_label(controller_label)


def worktree_seat_lock_path(
    project_root: Path,
    seat_name: str,
    *,
    controller_label: str | None = None,
) -> Path:
    """Return the per-repository lock path for an already-named worktree.

    Captive ``s-N`` worktrees store locks under ``{lock_root}/{label}/s-N.lock``.
    Legacy ``wt-N`` worktrees keep ``{lock_root}/wt-N.lock`` so in-flight
    workers are not evicted during the overlap window.
    """
    if controller_label is not None and is_captive_seat_name(seat_name):
        # New allocations are repository-scoped even when an older caller
        # still supplies its controller label.  Keep resolving an existing
        # label-ring lock for mixed-version workers during migration.
        direct = repository_worktree_root(project_root) / seat_name
        legacy = (
            repository_worktree_root(project_root)
            / sanitize_controller_ring_label(controller_label)
            / seat_name
        )
        direct_state = _path_presence(direct)
        legacy_state = _path_presence(legacy)
        if "unknown" in {direct_state, legacy_state}:
            raise WorktreeSeatError(
                f"cannot determine pooled seat path while resolving {worktree_path}"
            )
        if direct_state == "present" or legacy_state == "absent":
            return _seat_lock_root(project_root) / f"{seat_name}.lock"
        return _seat_lock_root(project_root, controller_label=controller_label) / f"{seat_name}.lock"
    return _seat_lock_root(project_root) / f"{seat_name}.lock"


def _worktree_seat_unusable_path(worktree_path: Path) -> Path:
    """Keep failed-retirement state beside the checkout, outside its Git dir."""
    path = Path(worktree_path)
    return path.with_name(f".{path.name}.goalflight-unusable")


def _clear_worktree_seat_unusable_marker(worktree_path: Path) -> None:
    marker = _worktree_seat_unusable_path(worktree_path)
    try:
        marker_info = marker.lstat()
    except FileNotFoundError:
        return
    if not stat.S_ISREG(marker_info.st_mode):
        raise WorktreeSeatResetRefused(
            f"unusable-seat marker is not a regular file: {marker}"
        )
    marker.unlink()
    _fsync_directory(marker.parent)


def _worktree_git_metadata_state(
    worktree_path: Path,
    *,
    timeout: float | None = None,
    deadline: float | None = None,
) -> tuple[str, str | None]:
    """Return whether Git accepts this path as the root of its worktree."""
    try:
        if worktree_path.is_symlink() or not worktree_path.is_dir():
            return "unusable", "worktree path is not a real directory"
        result = _git_proc(
            worktree_path,
            "rev-parse",
            "--show-toplevel",
            timeout=timeout,
            deadline=deadline,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        return "unknown", f"worktree Git metadata could not be checked ({exc})"
    if result is None:
        return "unknown", "worktree Git metadata check could not run"
    if result.returncode == 124:
        return "unknown", "worktree Git metadata check timed out"
    if result.returncode != 0:
        return "unusable", "Git does not accept the path as a worktree"
    try:
        top = Path(result.stdout.strip()).resolve()
        expected = worktree_path.resolve()
    except OSError as exc:
        return "unknown", f"worktree Git root could not be resolved ({exc})"
    if top != expected:
        return "unusable", "Git resolves the path to a different worktree root"
    return "usable", None


def _unusable_seat_skip_reason(
    worktree_path: Path,
    *,
    path_state: str,
    deadline: float | None = None,
) -> str | None:
    marker_state = _path_presence(_worktree_seat_unusable_path(worktree_path))
    if marker_state == "present" and path_state != "absent":
        return "seat is marked unusable after failed retirement"
    if marker_state == "unknown":
        return "unusable-seat marker could not be inspected"
    if path_state != "present":
        return None
    git_state, reason = _worktree_git_metadata_state(
        worktree_path,
        timeout=READ_ONLY_GIT_TIMEOUT_S,
        deadline=deadline,
    )
    if git_state == "unusable":
        return (
            "managed worktree path has no usable Git metadata "
            f"({reason or worktree_path})"
        )
    if git_state == "unknown":
        return reason or "managed worktree Git metadata is unusable"
    return None


def _ring_state_path(lock_root: Path) -> Path:
    return lock_root / "ring.json"


def _lock_registry_path(registry_root: Path) -> Path:
    return Path(registry_root) / _LOCK_REGISTRY_NAME


def _lock_registry_key(lock_path: Path) -> str:
    return os.path.normpath(os.path.abspath(os.fspath(lock_path)))


def _read_lock_registry(registry_root: Path) -> dict:
    path = _lock_registry_path(registry_root)
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return {"locks": {}}
    except (OSError, UnicodeError, ValueError, TypeError) as exc:
        raise OSError(errno.EIO, f"lock registration is unreadable: {path}") from exc
    if not isinstance(payload, dict) or not isinstance(payload.get("locks", {}), dict):
        raise OSError(errno.EIO, f"lock registration is invalid: {path}")
    return payload


# Derivation: a replacement file gets a fresh random xattr token, so it fails
# either the inode check or the token check even if its inode number is reused.
# Requiring both detects a swapped lock without persisting reboot-unstable
# st_dev and leaves lock-file contents available for occupancy metadata. A
# tokenless legacy record can migrate only at its exact path with the same
# inode and a changed st_dev. Its residual risk is inode reuse at that same path
# during this one-time migration; the legacy record has no stronger identity
# to compare, and refusing all changed-device matches would strand every lock
# after reboot. Cross-path and same-device matches do not migrate.
@dataclass(frozen=True)
class _RegisteredLockIdentity:
    st_dev: int
    st_ino: int
    identity_token: str | None = None
    registry_key: str | None = None


def _lock_identity_matches(
    expected: _RegisteredLockIdentity | os.stat_result,
    live_stat: os.stat_result,
    *,
    live_token: str | None = None,
    live_registry_key: str | None = None,
) -> bool:
    """Compare one registered identity with a live regular lock file."""
    if (
        not stat.S_ISREG(live_stat.st_mode)
        or expected.st_ino != live_stat.st_ino
    ):
        return False
    expected_token = getattr(expected, "identity_token", None)
    if expected_token is not None:
        return live_token == expected_token
    if expected.st_dev == live_stat.st_dev:
        return True
    expected_key = getattr(expected, "registry_key", None)
    return expected_key is not None and expected_key == live_registry_key


def _registered_lock_identity(
    lock_path: Path, *, registry_root: Path, deadline: float | None = None,
    allow_migration: bool = True,
) -> _RegisteredLockIdentity | None:
    payload = _read_lock_registry(registry_root)
    key = _lock_registry_key(lock_path)
    record = payload["locks"].get(key)
    if record is not None:
        registered = _registered_stat_from_record(lock_path, record)
        try:
            current = os.lstat(lock_path)
        except FileNotFoundError:
            return registered
        if not _lock_path_matches_identity(lock_path, registered):
            return registered
        if (
            allow_migration
            and registered.identity_token is None
            and registered.st_dev != current.st_dev
        ):
            try:
                return _migrate_registered_lock_identity(
                    lock_path,
                    registry_root=registry_root,
                    expected=registered,
                    deadline=deadline,
                )
            except OSError as exc:
                if exc.errno == errno.ETIMEDOUT:
                    raise
                # A migration is a lazy registry refresh. The legacy identity
                # comparison above remains sufficient for this read.
                pass
        return registered
    try:
        current = os.lstat(lock_path)
    except FileNotFoundError:
        return None
    if not stat.S_ISREG(current.st_mode):
        return None
    for registered_key, candidate in payload["locks"].items():
        registered = _registered_stat_from_record(Path(registered_key), candidate)
        if _lock_path_matches_identity(lock_path, registered):
            return registered
    return None


def _registered_stat_from_record(
    lock_path: Path, record: object
) -> _RegisteredLockIdentity:
    if not isinstance(record, dict):
        raise OSError(errno.EIO, f"lock registration entry is invalid: {lock_path}")
    try:
        device = int(record["st_dev"])
        inode = int(record["st_ino"])
    except (KeyError, TypeError, ValueError) as exc:
        raise OSError(errno.EIO, f"lock registration entry is invalid: {lock_path}") from exc
    if device < 0 or inode <= 0:
        raise OSError(errno.EIO, f"lock registration entry is invalid: {lock_path}")
    token = record.get("identity_token")
    if token is not None and (
        not isinstance(token, str)
        or len(token) != 64
        or any(char not in "0123456789abcdef" for char in token)
    ):
        raise OSError(errno.EIO, f"lock registration entry is invalid: {lock_path}")
    return _RegisteredLockIdentity(device, inode, token, _lock_registry_key(lock_path))


def _read_lock_identity_token(fd: int) -> str | None:
    missing_errors = {
        getattr(errno, "ENODATA", -1),
        getattr(errno, "ENOATTR", -1),
    }
    if sys.platform == "darwin":
        libc = ctypes.CDLL(None, use_errno=True)
        getxattr = libc.fgetxattr
        getxattr.argtypes = [
            ctypes.c_int,
            ctypes.c_char_p,
            ctypes.c_void_p,
            ctypes.c_size_t,
            ctypes.c_uint32,
            ctypes.c_int,
        ]
        getxattr.restype = ctypes.c_ssize_t
        size = getxattr(fd, _LOCK_IDENTITY_XATTR.encode("ascii"), None, 0, 0, 0)
        if size < 0:
            error = ctypes.get_errno()
            if error in missing_errors:
                return None
            raise OSError(error, os.strerror(error))
        if size != 64:
            raise OSError(errno.EIO, "lock identity token is invalid")
        value = ctypes.create_string_buffer(size)
        read_size = getxattr(
            fd,
            _LOCK_IDENTITY_XATTR.encode("ascii"),
            value,
            size,
            0,
            0,
        )
        if read_size != size:
            error = ctypes.get_errno() or errno.EIO
            raise OSError(error, os.strerror(error))
        raw = value.raw
    else:
        try:
            raw = os.getxattr(fd, _LOCK_IDENTITY_XATTR)
        except OSError as exc:
            if exc.errno in missing_errors:
                return None
            raise OSError(
                errno.EIO,
                f"lock identity token is unreadable: {exc}",
            ) from exc
    try:
        token = raw.decode("ascii")
    except UnicodeDecodeError as exc:
        raise OSError(errno.EIO, "lock identity token is invalid") from exc
    if len(token) != 64 or any(char not in "0123456789abcdef" for char in token):
        raise OSError(errno.EIO, "lock identity token is invalid")
    return token


def _ensure_lock_identity_token(fd: int, expected: str | None = None) -> str:
    existing = _read_lock_identity_token(fd)
    if expected is not None:
        if existing != expected:
            raise OSError(errno.EAGAIN, "registered lock identity token changed")
        return expected
    if existing is not None:
        return existing
    token = os.urandom(32).hex()
    try:
        if sys.platform == "darwin":
            libc = ctypes.CDLL(None, use_errno=True)
            setxattr = libc.fsetxattr
            setxattr.argtypes = [
                ctypes.c_int,
                ctypes.c_char_p,
                ctypes.c_void_p,
                ctypes.c_size_t,
                ctypes.c_uint32,
                ctypes.c_int,
            ]
            setxattr.restype = ctypes.c_int
            token_value = ctypes.create_string_buffer(token.encode("ascii"))
            result = setxattr(
                fd,
                _LOCK_IDENTITY_XATTR.encode("ascii"),
                token_value,
                len(token),
                0,
                0x0002,  # XATTR_CREATE
            )
            if result != 0:
                error = ctypes.get_errno()
                raise OSError(error, os.strerror(error))
        else:
            os.setxattr(
                fd,
                _LOCK_IDENTITY_XATTR,
                token.encode("ascii"),
                flags=getattr(os, "XATTR_CREATE", 1),
            )
    except OSError as exc:
        if exc.errno != errno.EEXIST:
            # Fail closed: inode-only fallback cannot protect a registration
            # from a same-inode replacement when this filesystem lacks xattrs.
            raise OSError(errno.EIO, f"cannot store lock identity token: {exc}") from exc
        existing = _read_lock_identity_token(fd)
        if existing is None:
            raise OSError(errno.EIO, "lock identity token was not created") from exc
        return existing
    return token


def _write_lock_registry(registry_path: Path, payload: dict) -> None:
    temporary = registry_path.with_name(
        f"{registry_path.name}.tmp.{os.getpid()}.{time.monotonic_ns()}"
    )
    try:
        temporary.write_text(
            json.dumps(payload, sort_keys=True) + "\n", encoding="utf-8"
        )
        temporary.replace(registry_path)
    finally:
        with contextlib.suppress(FileNotFoundError):
            temporary.unlink()


def _migrate_registered_lock_identity(
    lock_path: Path,
    *,
    registry_root: Path,
    expected: _RegisteredLockIdentity,
    deadline: float | None = None,
) -> _RegisteredLockIdentity:
    registry_path = _lock_registry_path(registry_root)
    record_key = _lock_registry_key(lock_path)
    mutex_path = registry_path.with_name(_LOCK_REGISTRY_MUTEX_NAME)
    with mutex_path.open("a+", encoding="utf-8") as mutex:
        _flock_exclusive_until(
            mutex.fileno(), deadline=deadline, description="lock registry mutex"
        )
        payload = _read_lock_registry(registry_root)
        record = payload["locks"].get(record_key)
        if record is None:
            return expected
        registered = _registered_stat_from_record(Path(record_key), record)
        try:
            fd = _open_lock_path_safely(lock_path, _lock_open_flags() & ~os.O_CREAT)
        except FileNotFoundError:
            return registered
        try:
            opened = os.fstat(fd)
            try:
                named = os.lstat(lock_path)
            except FileNotFoundError:
                return registered
            if (
                not stat.S_ISREG(named.st_mode)
                or named.st_dev != opened.st_dev
                or named.st_ino != opened.st_ino
            ):
                return registered
            live_token = (
                _read_lock_identity_token(fd)
                if registered.identity_token is not None
                else None
            )
            if not _lock_identity_matches(
                registered,
                opened,
                live_token=live_token,
                live_registry_key=record_key,
            ):
                return registered
            if registered.identity_token is not None:
                # A token identifies this inode across device renumbering. Its
                # stored device is advisory, so do not rewrite the registry.
                return registered
            if registered.identity_token is None:
                # Legacy identity is usable without migration only while its
                # original device number still matches. On a changed device,
                # the exact key and inode above are the one-time reboot case.
                if registered.st_dev == opened.st_dev:
                    return registered
                token = _ensure_lock_identity_token(fd)
            record["st_dev"] = int(opened.st_dev)
            record["identity_token"] = token
            _write_lock_registry(registry_path, payload)
            return _RegisteredLockIdentity(
                int(opened.st_dev), int(opened.st_ino), token, record_key
            )
        finally:
            os.close(fd)


def _flock_exclusive_until(
    fd: int, *, deadline: float | None, description: str
) -> None:
    """Take an exclusive flock, bounded when a transaction supplies a deadline."""
    if deadline is None:
        fcntl.flock(fd, fcntl.LOCK_EX)
        return
    while True:
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            return
        except BlockingIOError:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise OSError(
                    errno.ETIMEDOUT,
                    f"{description} wait expired",
                )
            time.sleep(min(0.05, remaining))


def _record_lock_identity(
    lock_path: Path,
    fd: int,
    *,
    registry_root: Path,
    deadline: float | None = None,
    replace_registered: _RegisteredLockIdentity | None = None,
) -> _RegisteredLockIdentity:
    opened = os.fstat(fd)
    if not stat.S_ISREG(opened.st_mode):
        raise OSError(errno.ELOOP, f"lock path is not a regular file: {lock_path}")
    registry_path = _lock_registry_path(registry_root)
    registry_path.parent.mkdir(parents=True, exist_ok=True)
    mutex_path = registry_path.with_name(_LOCK_REGISTRY_MUTEX_NAME)
    key = _lock_registry_key(lock_path)
    with mutex_path.open("a+", encoding="utf-8") as mutex:
        _flock_exclusive_until(
            mutex.fileno(),
            deadline=deadline,
            description="lock registry mutex",
        )
        payload = _read_lock_registry(registry_root)
        existing = payload["locks"].get(key)
        if existing is not None:
            registered = _registered_stat_from_record(lock_path, existing)
            if replace_registered is not None:
                if registered != replace_registered:
                    raise OSError(
                        errno.EAGAIN,
                        f"lock identity changed while registering: {lock_path}",
                    )
                # O_EXCL recovery created a new file. It may reuse the deleted
                # inode number, so never require the old file's token here.
            else:
                live_token = (
                    _read_lock_identity_token(fd)
                    if registered.identity_token is not None
                    else None
                )
                if not _lock_identity_matches(
                    registered,
                    opened,
                    live_token=live_token,
                    live_registry_key=key,
                ):
                    raise OSError(
                        errno.EAGAIN,
                        f"lock identity changed while registering: {lock_path}",
                    )
                try:
                    token = _ensure_lock_identity_token(
                        fd, expected=registered.identity_token
                    )
                except OSError as exc:
                    raise OSError(
                        errno.EAGAIN,
                        f"lock identity changed while registering: {lock_path}",
                    ) from exc
                if registered.identity_token is None:
                    existing["st_dev"] = int(opened.st_dev)
                    existing["identity_token"] = token
                    _write_lock_registry(registry_path, payload)
                if registered.identity_token is not None:
                    return registered
                return _RegisteredLockIdentity(
                    int(opened.st_dev), int(opened.st_ino), token, key
                )
        elif replace_registered is not None:
            raise OSError(
                errno.EAGAIN,
                f"lock registration changed while recreating: {lock_path}",
            )
        token = _ensure_lock_identity_token(fd)
        payload["locks"][key] = {
            "st_dev": int(opened.st_dev),
            "st_ino": int(opened.st_ino),
            "identity_token": token,
        }
        _write_lock_registry(registry_path, payload)
    return _RegisteredLockIdentity(
        int(opened.st_dev), int(opened.st_ino), token, key
    )


def _occupancy_registry_keys(payload: dict, lock_path: Path) -> list[str]:
    """Registry keys that name this lock, including realpath aliases."""
    locks = payload.get("locks")
    if not isinstance(locks, dict):
        return []
    key = _lock_registry_key(lock_path)
    wanted = os.path.normpath(os.path.realpath(str(lock_path)))
    found: list[str] = []
    for registered in locks:
        if registered == key:
            found.append(registered)
            continue
        try:
            same = os.path.normpath(os.path.realpath(registered)) == wanted
        except OSError:
            same = False
        if same:
            found.append(registered)
    return found


def _drop_occupancy_registration(
    lock_path: Path,
    *,
    registry_root: Path,
    deadline: float | None = None,
    require_absent: bool = True,
) -> None:
    """Drop occupancy-lock registry keys for ``lock_path`` under the mutex.

    ``require_absent`` refuses to forget a key whose file is still on disk.
    Callers that are about to remove that file pass ``require_absent=False``
    and only match a key whose inode is still the file's inode.
    """
    if lock_path.name != OCCUPANCY_LOCK_NAME:
        raise OSError(
            errno.EPERM,
            f"refusing to drop a non-occupancy lock registration: {lock_path}",
        )
    _drop_lock_registration(
        lock_path,
        registry_root=registry_root,
        deadline=deadline,
        require_absent=require_absent,
    )


def _drop_lock_registration(
    lock_path: Path,
    *,
    registry_root: Path,
    deadline: float | None = None,
    require_absent: bool = True,
) -> None:
    """Drop registered lock identities after their lock path is removed."""
    registry_path = _lock_registry_path(registry_root)
    try:
        registry_exists = registry_path.lstat()
    except FileNotFoundError:
        return
    if not stat.S_ISREG(registry_exists.st_mode):
        raise OSError(errno.EPERM, f"lock registration is not a regular file: {registry_path}")
    mutex_path = registry_path.with_name(_LOCK_REGISTRY_MUTEX_NAME)
    with mutex_path.open("a+", encoding="utf-8") as mutex:
        _flock_exclusive_until(
            mutex.fileno(),
            deadline=deadline,
            description="lock registry mutex",
        )
        try:
            current = os.lstat(lock_path)
        except FileNotFoundError:
            current = None
        if current is not None and require_absent:
            return
        if current is not None and not stat.S_ISREG(current.st_mode):
            raise OSError(errno.EPERM, f"lock path is not a regular file: {lock_path}")
        payload = _read_lock_registry(registry_root)
        keys = _occupancy_registry_keys(payload, lock_path)
        if not keys:
            return
        if current is not None:
            for key in keys:
                registered = _registered_stat_from_record(lock_path, payload["locks"][key])
                if not _lock_path_matches_identity(lock_path, registered):
                    raise OSError(
                        errno.EAGAIN,
                        f"lock identity changed while dropping registration: {lock_path}",
                    )
        for key in keys:
            payload["locks"].pop(key, None)
        _write_lock_registry(registry_path, payload)


def _adopt_exclusive_lock(
    lock_path: Path,
    fd: int,
    *,
    registry_root: Path,
    deadline: float | None = None,
) -> _RegisteredLockIdentity:
    """Register a legacy inode after its caller has acquired LOCK_EX."""
    opened = os.fstat(fd)
    try:
        named = os.lstat(lock_path)
    except OSError as exc:
        raise OSError(errno.EAGAIN, f"lock path disappeared while adopting: {lock_path}") from exc
    if (
        not stat.S_ISREG(named.st_mode)
        or named.st_dev != opened.st_dev
        or named.st_ino != opened.st_ino
    ):
        raise OSError(errno.EAGAIN, f"lock path changed while adopting: {lock_path}")
    registered = _registered_lock_identity(
        lock_path, registry_root=registry_root, deadline=deadline
    )
    if registered is not None:
        if not _lock_fd_matches_identity(
            fd,
            registered,
            live_registry_key=_lock_registry_key(lock_path),
        ):
            raise OSError(errno.EAGAIN, f"lock identity changed while adopting: {lock_path}")
        return registered
    return _record_lock_identity(
        lock_path,
        fd,
        registry_root=registry_root,
        deadline=deadline,
    )


def _read_ring_hwm(lock_root: Path) -> int:
    path = _ring_state_path(lock_root)
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError, TypeError):
        return 0
    if not isinstance(payload, dict):
        return 0
    try:
        hwm = int(payload.get("hwm") or 0)
    except (TypeError, ValueError):
        return 0
    return max(0, hwm)


def _write_ring_hwm(lock_root: Path, hwm: int) -> None:
    path = _ring_state_path(lock_root)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f"{path.name}.tmp.{os.getpid()}")
    tmp.write_text(json.dumps({"hwm": int(hwm)}, sort_keys=True) + "\n", encoding="utf-8")
    tmp.replace(path)


def _parse_porcelain_z(output: str) -> list[tuple[str, tuple[str, ...]]]:
    fields = output.split("\0")
    records: list[tuple[str, tuple[str, ...]]] = []
    index = 0
    while index < len(fields):
        record = fields[index]
        index += 1
        if not record:
            continue
        if len(record) < 4 or record[2] != " ":
            raise WorktreeSeatResetRefused(
                "malformed NUL-delimited Git status; refusing reset"
            )
        status = record[:2]
        paths = [record[3:]]
        if any(code in {"R", "C"} for code in status):
            if index >= len(fields) or not fields[index]:
                raise WorktreeSeatResetRefused(
                    "malformed NUL-delimited rename status; refusing reset"
                )
            paths.append(fields[index])
            index += 1
        records.append((status, tuple(paths)))
    return records


def _status_records(
    worktree_path: Path,
    *,
    untracked: str = "all",
    timeout: float | None = None,
    deadline: float | None = None,
    env: dict[str, str] | None = None,
) -> list[tuple[str, tuple[str, ...]]]:
    output = _git_nul(
        worktree_path,
        "status",
        "--porcelain=v1",
        "-z",
        f"--untracked-files={untracked}",
        "--ignore-submodules=none",
        env=env,
        timeout=timeout,
        deadline=deadline,
    )
    return _parse_porcelain_z(output)


def _seat_preparation_status_records(
    worktree_path: Path,
    *,
    untracked: str,
    step: str,
    probe_budget: _SeatPreparationProbeBudget,
    env: dict[str, str] | None = None,
) -> list[tuple[str, tuple[str, ...]]]:
    """Retry one timed-out status inside the shared seat-preparation probe cap."""
    first_timeout = probe_budget.reserve(
        step, SEAT_PREPARATION_STATUS_PROBE_TIMEOUT_S
    )
    try:
        return _status_records(
            worktree_path,
            untracked=untracked,
            timeout=first_timeout,
            deadline=time.monotonic() + first_timeout,
            env=env,
        )
    except WorktreeSeatError as exc:
        if "timed out" not in str(exc).lower():
            raise
        timed_out_error = exc

    retry_step = f"{step} retry after timeout"
    try:
        retry_timeout = probe_budget.reserve(
            retry_step, first_timeout * READ_ONLY_GIT_STATUS_RETRY_RATIO
        )
    except WorktreeSeatError as budget_error:
        raise WorktreeSeatError(
            f"{step} attempt 1 timed out after {first_timeout:.1f}s; "
            f"attempt 2 was not run: {budget_error}"
        ) from timed_out_error

    try:
        return _status_records(
            worktree_path,
            untracked=untracked,
            timeout=retry_timeout,
            deadline=time.monotonic() + retry_timeout,
            env=env,
        )
    except WorktreeSeatError as retry_error:
        raise WorktreeSeatError(
            f"{step} attempt 1 timed out after {first_timeout:.1f}s; "
            f"attempt 2 failed after {retry_timeout:.1f}s: {retry_error}"
        ) from retry_error


def _status_tree_paths(record: tuple[str, tuple[str, ...]]) -> tuple[str, ...]:
    status, paths = record
    if "D" in status:
        return ()
    if "R" in status:
        return paths[:1]
    return paths


def _status_is_product(record: tuple[str, tuple[str, ...]]) -> bool:
    status, paths = record
    if not paths:
        return bool(status.strip())
    if status != "??":
        return True
    return any(not is_reserved_seat_notes_path(path) for path in paths)


def _nul_paths(output: str) -> tuple[str, ...]:
    return tuple(path for path in output.split("\0") if path)


def classify_dispatch_cwd(
    cwd: Path,
    *,
    project_root: Path,
    controller_label: str | None,
    managed_root: Path | None = None,
) -> str:
    """Classify ``--cwd`` as ``in-place``, ``ring-seat``, or ``refuse``.

    In-place is the project root of *this* dispatch:

    - ``cwd`` is that path's git toplevel and equals ``project_root``, or
    - ``cwd`` is not inside any git checkout and equals ``project_root``
      (a non-git project identity, the same fallback
      ``resolve_project_root`` uses).

    A nested path under another git checkout — ``.cache/worktrees/foo``,
    an ad-hoc linked worktree of the same repo, ``/tmp`` clones — is not
    in-place. Those are the sprawl paths: refuse unless they are a managed
    worktree in this repository's pool.
    """
    try:
        resolved = Path(cwd).expanduser().resolve()
        root = Path(project_root).resolve()
    except OSError:
        return "refuse"
    proc = _git_proc(resolved, "rev-parse", "--show-toplevel")
    git_top: Path | None = None
    if proc is not None and proc.returncode == 0 and proc.stdout.strip():
        try:
            git_top = Path(proc.stdout.strip()).resolve()
        except OSError:
            git_top = None
    if git_top is not None:
        if git_top == resolved and git_top == root:
            return "in-place"
    elif resolved == root:
        return "in-place"
    if managed_root is not None:
        try:
            ring_root = Path(managed_root).expanduser().resolve(strict=False)
            if resolved.parent == ring_root and is_captive_seat_name(resolved.name):
                return "ring-seat"
        except OSError:
            pass
    elif is_managed_worktree_path(resolved, project_root=root):
        return "ring-seat"
    return "refuse"


def _verify_project_root(
    project_root: Path, *, timeout: float | None = None
) -> None:
    if timeout is None:
        raw_top = _git(project_root, "rev-parse", "--show-toplevel")
    else:
        raw_top = _git(
            project_root, "rev-parse", "--show-toplevel", timeout=timeout
        )
    top = Path(raw_top).resolve()
    if top != project_root:
        raise WorktreeSeatError(f"--cwd must be the git repository root: {project_root}")


def _verify_existing_seat(
    project_root: Path,
    worktree_path: Path,
    *,
    timeout: float | None = None,
    deadline: float | None = None,
    probe_budget: _SeatPreparationProbeBudget | None = None,
) -> None:
    if worktree_path.is_symlink():
        raise WorktreeSeatError(f"managed worktree path must not be a symlink: {worktree_path}")
    if not worktree_path.is_dir():
        raise WorktreeSeatError(f"managed worktree path is not a directory: {worktree_path}")
    unusable = _worktree_seat_unusable_path(worktree_path)
    if unusable.exists():
        raise WorktreeSeatError(
            f"managed worktree path is marked unusable after failed retirement: {worktree_path}"
        )
    git_state, git_reason = _worktree_git_metadata_state(
        worktree_path,
        timeout=(
            probe_budget.reserve(
                "worktree toplevel verification",
                SEAT_PREPARATION_PROBE_TIMEOUT_S,
            )
            if probe_budget is not None
            else None
            if deadline is None and timeout is None
            else _deadline_timeout(
                deadline, cap=timeout or READ_ONLY_GIT_TIMEOUT_S
            )
        ),
        deadline=deadline,
    )
    if git_state != "usable":
        raise WorktreeSeatError(
            f"managed worktree Git metadata is {git_state}: "
            f"{git_reason or worktree_path}"
        )
    if probe_budget is not None:
        worktree_common = _git_common_dir(
            worktree_path,
            timeout=probe_budget.reserve(
                "worktree common-directory verification",
                SEAT_PREPARATION_PROBE_TIMEOUT_S,
            ),
        )
        project_common = _git_common_dir(
            project_root,
            timeout=probe_budget.reserve(
                "project common-directory verification",
                SEAT_PREPARATION_PROBE_TIMEOUT_S,
            ),
        )
    elif deadline is None and timeout is None:
        worktree_common = _git_common_dir(worktree_path)
        project_common = _git_common_dir(project_root)
    else:
        worktree_common = _git_common_dir(
            worktree_path,
            timeout=_deadline_timeout(
                deadline, cap=timeout or READ_ONLY_GIT_TIMEOUT_S
            ),
            deadline=deadline,
        )
        project_common = _git_common_dir(
            project_root,
            timeout=_deadline_timeout(
                deadline, cap=timeout or READ_ONLY_GIT_TIMEOUT_S
            ),
            deadline=deadline,
        )
    if worktree_common != project_common:
        raise WorktreeSeatError(f"managed worktree belongs to another repository: {worktree_path}")


def read_only_worktree_usage(
    path: str | Path,
    *,
    ledger_dir: Path | None = None,
    project_root: Path | None = None,
    ledger_index=None,
    identity_deadline: float | None = None,
    process_cwd_census: Callable[[], list[tuple[int, str]] | None] | None = None,
    check_open_files: bool = True,
    allocation_lock_held: bool = False,
    exclude_dispatch_id: str | None = None,
    resume_conflicts_only: bool = False,
) -> dict[str, str]:
    """Return the shared fail-closed in-use verdict for a detached checkout.

    The GC owns the ledger predicate for both normal and read-only worktrees;
    keep this import lazy because the GC imports this module for Git helpers.
    """
    import goalflight_worktree_gc

    return goalflight_worktree_gc.check_unowned(
        str(path),
        ledger_dir or goalflight_ledger.runs_dir(create=False),
        project_root=project_root,
        ledger_index=ledger_index,
        identity_deadline=identity_deadline,
        exclude_dispatch_id=exclude_dispatch_id,
        resume_conflicts_only=resume_conflicts_only,
        check_open_files=check_open_files,
        read_only_allocation_lock_held=allocation_lock_held,
        **(
            {"process_cwd_census": process_cwd_census}
            if process_cwd_census is not None else {}
        ),
    )


def _read_only_reap_dispatch_status(
    record: dict, *, project_root: Path, ledger_index,
) -> dict | None:
    import goalflight_worktree_gc

    dispatch_id = record.get("dispatch_id")
    if not isinstance(dispatch_id, str) or not dispatch_id:
        return None
    status_path = goalflight_dispatch_paths.dispatch_base_dir() / (
        f"{goalflight_dispatch_paths.safe_dispatch_filename(dispatch_id)}.status.json"
    )
    try:
        status = json.loads(status_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError):
        return None
    if not isinstance(status, dict) or status.get("dispatch_id") != dispatch_id:
        return None
    record_attempt_id = str(record.get("attempt_id") or "").strip()
    status_attempt_id = str(status.get("attempt_id") or "").strip()
    if (
        not record_attempt_id
        or not status_attempt_id
        or record_attempt_id != status_attempt_id
    ):
        return None
    status_root = status.get("project_root")
    if isinstance(status_root, str) and status_root.strip():
        if goalflight_worktree_gc._record_project_root_matches(
            {"project_root": status_root},
            project_root,
            identity_cache=ledger_index.repository_identities,
            ledger_index=ledger_index,
        ) is False:
            return None
    return status


def _read_only_reap_checkout_from_path(
    raw_path: object, *, project_root: Path,
) -> str | None:
    if not isinstance(raw_path, str) or not raw_path.strip():
        return None
    candidate = Path(raw_path.strip()).expanduser()
    if not candidate.is_absolute():
        candidate = project_root / candidate
    try:
        root = read_only_worktree_root(project_root)
        root_real = root.resolve(strict=False)
        candidate_real = candidate.resolve(strict=False)
        relative = candidate_real.relative_to(root_real)
        if not relative.parts:
            return None
        checkout = root / relative.parts[0]
        checkout_real = checkout.resolve(strict=False)
        candidate_real.relative_to(checkout_real)
        verdict, _reason = read_only_worktree_path_verdict(
            checkout, project_root=project_root
        )
        if verdict == YES and checkout.is_dir():
            return str(checkout_real)
    except (OSError, RuntimeError, ValueError):
        pass
    return None


def _read_only_reap_status_worktree(
    status: dict, *, project_root: Path,
) -> str | None:
    for field in ("worktree_path", "worker_cwd"):
        checkout = _read_only_reap_checkout_from_path(
            status.get(field), project_root=project_root
        )
        if checkout is not None:
            return checkout
    return None


def _read_only_reap_worker_worktree(
    record: dict, *, project_root: Path,
    process_cwd_snapshot: list[tuple[int, str]] | None,
) -> str | None:
    import goalflight_worktree_gc

    pid = record.get("worker_pid")
    if isinstance(pid, bool) or not isinstance(pid, int) or pid <= 0:
        return None
    if goalflight_worktree_gc._identity_live(record) is not True:
        return None
    for snapshot_pid, raw_cwd in process_cwd_snapshot or ():
        if snapshot_pid == pid:
            return _read_only_reap_checkout_from_path(
                raw_cwd, project_root=project_root
            )
    return None


def _read_only_reap_ledger_index(
    ledger_index, *, project_root: Path, deadline: float,
    process_cwd_census: Callable[[], list[tuple[int, str]] | None] | None = None,
):
    """Recover read-only checkout ownership evidence missing from the ledger."""
    import goalflight_worktree_gc

    records: list[dict] = []
    changed = False
    cwd_snapshot_read = False
    cwd_snapshot: list[tuple[int, str]] | None = None
    unresolved: list[str] = []
    for index, source in enumerate(ledger_index.records):
        if time.monotonic() >= deadline:
            records.extend(ledger_index.records[index:])
            break
        if (
            not goalflight_worktree_gc._record_is_nonterminal(source)
            or goalflight_worktree_gc._record_has_usable_path(
                source, ledger_index=ledger_index
            )
        ):
            records.append(source)
            continue
        record = dict(source)
        project_match = goalflight_worktree_gc._record_project_root_matches(
            record,
            project_root,
            identity_cache=ledger_index.repository_identities,
            ledger_index=ledger_index,
            deadline=deadline,
        )
        if project_match is False:
            records.append(source)
            continue
        status = _read_only_reap_dispatch_status(
            record, project_root=project_root, ledger_index=ledger_index
        )
        status_path = (
            _read_only_reap_status_worktree(status, project_root=project_root)
            if status is not None else None
        )
        if status_path is not None:
            record["worker_cwd"] = status_path
            record["worktree_path"] = status_path
            changed = True
        else:
            if (
                project_match is True
                and goalflight_worktree_gc._record_is_claimless_waiting_capacity(
                    record
                )
            ):
                record["_read_only_reap_pathless"] = True
                record["_read_only_reap_fallback"] = False
                changed = True
                records.append(record)
                continue
            if not cwd_snapshot_read:
                cwd_snapshot_read = True
                timeout_s = min(
                    PROCESS_CWD_SNAPSHOT_TIMEOUT_S,
                    max(0.0, deadline - time.monotonic()),
                )
                if timeout_s > 0:
                    try:
                        cwd_snapshot = (
                            process_cwd_census()
                            if process_cwd_census is not None
                            else _process_cwd_snapshot(
                                timeout_s=timeout_s, deadline=deadline
                            )
                        )
                    except (
                        OSError, RuntimeError, ValueError,
                        subprocess.SubprocessError,
                    ):
                        cwd_snapshot = None
            worker_path = _read_only_reap_worker_worktree(
                record,
                project_root=project_root,
                process_cwd_snapshot=cwd_snapshot,
            )
            if worker_path is not None:
                record["worker_cwd"] = worker_path
                record["worktree_path"] = worker_path
                changed = True
            else:
                record["_read_only_reap_pathless"] = True
                record["_read_only_reap_fallback"] = True
                dispatch_id = str(record.get("dispatch_id") or "<unknown>")
                unresolved.append(dispatch_id)
                changed = True
        records.append(record)

    if unresolved:
        unresolved_ids = sorted(set(unresolved))
        detail = ", ".join(unresolved_ids[:5])
        if len(unresolved_ids) > 5:
            detail += ", and more"
        print(
            "goalflight read-only reaper: retaining every read-only checkout "
            "for this pass; live pathless ownership could not be resolved "
            f"from status or worker cwd ({detail})",
            file=sys.stderr,
        )

    if not changed:
        return ledger_index
    return goalflight_worktree_gc.LedgerIndex(
        records, list(ledger_index.unreadable), deadline=deadline
    )


def _read_only_reap_ledger_index_for_path(
    ledger_index, *, path: Path, project_root: Path, deadline: float,
):
    """Apply unresolved live rows only to checkouts they could be using."""
    import goalflight_worktree_gc

    pathless = [
        record for record in ledger_index.records
        if record.get("_read_only_reap_pathless") is True
    ]
    if not pathless:
        return ledger_index

    records: list[dict] = []
    for record in ledger_index.records:
        if record.get("_read_only_reap_pathless") is not True:
            records.append(record)
            continue
        if record.get("_read_only_reap_fallback") is True:
            records.append(record)
            continue
        if goalflight_worktree_gc._record_cwd_matches(
            record, str(path), ledger_index=ledger_index
        ):
            records.append(record)
            continue
        if goalflight_worktree_gc._record_is_claimless_waiting_capacity(record):
            continue
        if goalflight_worktree_gc._pathless_orphan_safe(record, ledger_index):
            continue
        project_match = goalflight_worktree_gc._record_project_root_matches(
            record,
            project_root,
            identity_cache=ledger_index.repository_identities,
            ledger_index=ledger_index,
            deadline=deadline,
        )
        if project_match is False:
            continue
        records.append(record)

    if len(records) == len(ledger_index.records):
        return ledger_index
    return goalflight_worktree_gc.LedgerIndex(
        records, list(ledger_index.unreadable), deadline=deadline
    )


def _registered_worktree_paths(
    project_root: Path,
    *,
    timeout: float | None = None,
    deadline: float | None = None,
    git_args_prefix: tuple[str, ...] = (),
) -> list[Path]:
    git_timeout = (
        READ_ONLY_GIT_TIMEOUT_S
        if timeout is None
        else max(0.0, timeout)
    )
    git_kwargs = {"timeout": git_timeout}
    if deadline is not None:
        git_kwargs["deadline"] = deadline
    output = _git(
        project_root, *git_args_prefix, "worktree", "list", "--porcelain",
        **git_kwargs,
    )
    paths: list[Path] = []
    for line in output.splitlines():
        if not line.startswith("worktree "):
            continue
        raw = line[len("worktree ") :].strip()
        candidate = Path(raw).expanduser()
        if not candidate.is_absolute():
            candidate = project_root / candidate
        paths.append(candidate)
    return paths


def _read_only_registered_worktrees(
    project_root: Path, *, deadline: float | None = None
) -> list[Path]:
    if deadline is not None and time.monotonic() >= deadline:
        raise WorktreeSeatError("read-only registration scan deadline expired")
    timeout = _deadline_timeout(deadline)
    paths: list[Path] = []
    for candidate in _registered_worktree_paths(
        project_root, timeout=timeout, deadline=deadline,
    ):
        if deadline is not None and time.monotonic() >= deadline:
            raise WorktreeSeatError("read-only registration scan deadline expired")
        verdict, _reason = read_only_worktree_path_verdict(
            candidate, project_root=project_root
        )
        if deadline is not None and time.monotonic() >= deadline:
            raise WorktreeSeatError("read-only registration scan deadline expired")
        if verdict == YES:
            paths.append(candidate)
    return paths


def _read_only_reap_candidates(
    registered: list[Path],
    *,
    requested: Path | None,
    project_root: Path,
    ledger_index,
    deadline: float,
    process_cwd_census: Callable[[], list[tuple[int, str]] | None] | None = None,
    open_file_census: Callable[[Path], bool | None] | None = None,
) -> tuple[list[tuple[int, Path]], list[str], bool]:
    """Return fully checked, grace-expired candidates without dropping partial work."""
    import goalflight_worktree_gc

    now_ns = time.time_ns()
    candidates: list[tuple[int, Path]] = []
    blocked_reasons: list[str] = []
    for path in registered:
        if time.monotonic() >= deadline:
            blocked_reasons.append(
                "read-only candidate scan deadline expired; retaining checkout"
            )
            return [], blocked_reasons, True
        if requested is not None and path.resolve(strict=False) == requested:
            continue
        try:
            mtime = path.stat().st_mtime_ns
        except OSError:
            continue
        if now_ns - mtime < READ_ONLY_WORKTREE_GRACE_S * 1_000_000_000:
            continue
        usage = read_only_worktree_usage(
            path,
            project_root=project_root,
            ledger_index=ledger_index,
            identity_deadline=deadline,
            **(
                {"process_cwd_census": process_cwd_census}
                if process_cwd_census is not None else {}
            ),
        )
        if usage["verdict"] != YES:
            reason = usage.get("reason")
            if reason and reason not in blocked_reasons:
                blocked_reasons.append(reason)
            continue
        cleanliness = goalflight_worktree_gc.check_clean(
            str(path), directory_state="present", read_only=True, deadline=deadline
        )
        if cleanliness["verdict"] != YES:
            reason = cleanliness.get("reason")
            if reason and reason not in blocked_reasons:
                blocked_reasons.append(reason)
            continue
        has_open_files = _read_only_open_file_census(
            path, deadline=deadline, open_file_census=open_file_census
        )
        if has_open_files is not False:
            reason = (
                "open files remain under checkout"
                if has_open_files
                else "open-file census is unknown"
            )
            if reason not in blocked_reasons:
                blocked_reasons.append(reason)
            continue
        candidates.append((mtime, path))
        if time.monotonic() >= deadline:
            blocked_reasons.append(
                "read-only candidate scan deadline expired; retaining checkout"
            )
            candidates.sort(key=lambda item: item[0], reverse=True)
            return candidates, blocked_reasons, True
    candidates.sort(key=lambda item: item[0], reverse=True)
    return candidates, blocked_reasons, False


def _read_only_open_file_census(
    path: Path,
    *,
    deadline: float,
    open_file_census: Callable[[Path], bool | None] | None,
) -> bool | None:
    """Return whether any process has an open handle under this checkout."""
    if time.monotonic() >= deadline:
        return None
    if open_file_census is not None:
        try:
            return open_file_census(path)
        except (OSError, RuntimeError, ValueError, subprocess.SubprocessError):
            return None
    import goalflight_seat_dedupe

    try:
        timeout = _deadline_timeout(
            deadline, cap=PROCESS_CWD_SNAPSHOT_TIMEOUT_S
        )
        return goalflight_seat_dedupe._seat_has_open_handles(
            path,
            timeout if timeout is not None else PROCESS_CWD_SNAPSHOT_TIMEOUT_S,
            deadline=deadline,
            all_users=True,
        )
    except (OSError, RuntimeError, ValueError, subprocess.SubprocessError):
        return None


def _ledger_directory_stamp(ledger_dir: Path) -> tuple[int, int, int] | None:
    """Cheap change detector for the atomic ledger directory writers."""
    try:
        stat_result = ledger_dir.stat()
    except OSError:
        return None
    return (
        int(stat_result.st_dev),
        int(stat_result.st_ino),
        int(stat_result.st_mtime_ns),
    )


def _read_only_worktree_git_lock_state(
    project_root: Path, path: Path, *, deadline: float
) -> tuple[bool | None, str | None]:
    """Fail closed when a registered read-only checkout is Git-locked."""
    git_file = path / ".git"
    try:
        if not stat.S_ISREG(os.lstat(git_file).st_mode):
            return None, f"checkout Git pointer could not be verified: {git_file}"
        pointer = git_file.read_text(encoding="utf-8").strip()
        if not pointer.startswith("gitdir:"):
            return None, f"checkout Git pointer is invalid: {git_file}"
        admin = Path(pointer.partition(":")[2].strip()).expanduser()
        if not admin.is_absolute():
            admin = path / admin
        common = _git_common_dir(
            project_root,
            timeout=_deadline_timeout(deadline),
            deadline=deadline,
        )
        admin_root = common / "worktrees"
        if (
            admin.is_symlink()
            or not admin.is_dir()
            or admin.resolve(strict=False).parent != admin_root.resolve(strict=False)
        ):
            return None, f"checkout Git admin entry could not be verified: {admin}"
        backlink = admin / "gitdir"
        if backlink.is_symlink() or not backlink.is_file():
            return None, f"checkout Git admin backlink could not be verified: {backlink}"
        backlink_target = Path(backlink.read_text(encoding="utf-8").strip())
        if not backlink_target.is_absolute():
            backlink_target = admin / backlink_target
        if backlink_target.resolve(strict=False) != git_file.resolve(strict=False):
            return None, f"checkout Git admin backlink changed: {backlink}"
        locked = admin / "locked"
        try:
            lock_mode = os.lstat(locked).st_mode
        except FileNotFoundError:
            return False, None
        if not stat.S_ISREG(lock_mode):
            return None, f"checkout Git lock could not be verified: {locked}"
        return True, f"checkout has a Git lock: {locked}"
    except (OSError, UnicodeError, ValueError, WorktreeSeatError) as exc:
        return None, f"checkout Git lock state could not be inspected ({exc})"


def _remove_read_only_reap_candidate(
    project_root: Path,
    path: Path,
    *,
    deadline: float,
    ledger_index,
    ledger_stamp: tuple[int, int, int] | None,
    process_cwd_census: Callable[[], list[tuple[int, str]] | None] | None,
    fresh_process_cwd_census: Callable[[], list[tuple[int, str]] | None] | None,
    open_file_census: Callable[[Path], bool | None] | None,
    allocation_lock_held: bool = False,
    allocation_lock_git_common_dir: Path | None = None,
) -> tuple[bool, list[str], bool]:
    """Take the allocator lock for one removal, unless the caller owns it."""
    if allocation_lock_held:
        return _remove_read_only_reap_candidate_locked(
            project_root,
            path,
            deadline=deadline,
            ledger_index=ledger_index,
            ledger_stamp=ledger_stamp,
            process_cwd_census=process_cwd_census,
            fresh_process_cwd_census=fresh_process_cwd_census,
            open_file_census=open_file_census,
        )
    try:
        with _read_only_allocation_lock(
            project_root,
            deadline=deadline,
            git_common_dir=allocation_lock_git_common_dir,
        ):
            return _remove_read_only_reap_candidate_locked(
                project_root,
                path,
                deadline=deadline,
                ledger_index=ledger_index,
                ledger_stamp=ledger_stamp,
                process_cwd_census=process_cwd_census,
                fresh_process_cwd_census=fresh_process_cwd_census,
                open_file_census=open_file_census,
            )
    except WorktreeReadOnlyLockTimeout as exc:
        return (
            False,
            [f"read-only allocation lock wait expired; retaining checkout ({exc})"],
            time.monotonic() >= deadline,
        )


def _remove_read_only_reap_candidate_locked(
    project_root: Path,
    path: Path,
    *,
    deadline: float,
    ledger_index,
    ledger_stamp: tuple[int, int, int] | None,
    process_cwd_census: Callable[[], list[tuple[int, str]] | None] | None,
    fresh_process_cwd_census: Callable[[], list[tuple[int, str]] | None] | None,
    open_file_census: Callable[[Path], bool | None] | None,
) -> tuple[bool, list[str], bool]:
    """Revalidate and remove one candidate before scanning the next checkout."""
    import goalflight_worktree_gc

    blockers: list[str] = []
    lock_state, lock_reason = _read_only_worktree_git_lock_state(
        project_root, path, deadline=deadline
    )
    if lock_state is not False:
        blockers.append(lock_reason or "checkout Git lock state is unknown; retaining checkout")
        return False, blockers, time.monotonic() >= deadline

    if time.monotonic() >= deadline:
        return False, ["read-only removal deadline expired; retaining checkout"], True
    _keep_ref, pin_error = pin_worktree_head_before_remove(
        project_root,
        path,
        timeout=_deadline_timeout(deadline),
        deadline=deadline,
    )
    if pin_error is not None:
        if "timed out" in pin_error.lower() or "deadline" in pin_error.lower():
            blockers.append(f"read-only pin deadline expired; retaining checkout ({pin_error})")
        else:
            blockers.append(
                f"read-only pin failed; retaining checkout ({pin_error})"
            )
        return False, blockers, time.monotonic() >= deadline

    # Never hold up all allocators for a standalone sweep's long deadline.
    ledger_deadline = min(deadline, time.monotonic() + READ_ONLY_REAP_LEDGER_WAIT_S)
    ledger_lock = goalflight_ledger.StateLock.try_acquire(ledger_deadline)
    if ledger_lock is None:
        return (
            False,
            ["read-only final ledger lock wait expired; retaining checkout"],
            time.monotonic() >= deadline,
        )
    with ledger_lock:
        ledger_dir = goalflight_ledger.runs_dir(create=False)
        try:
            fresh_index = (
                ledger_index
                if ledger_stamp == _ledger_directory_stamp(ledger_dir)
                else goalflight_worktree_gc.ledger_index_for_dir(
                    ledger_dir, deadline=deadline
                )
            )
        except (OSError, WorktreeSeatError, subprocess.SubprocessError) as exc:
            return False, [f"read-only final ledger re-check failed; retaining checkout ({exc})"], True
        fresh_census = (
            fresh_process_cwd_census
            if fresh_process_cwd_census is not None
            else process_cwd_census
        )
        fresh_usage = read_only_worktree_usage(
            path,
            project_root=project_root,
            ledger_index=fresh_index,
            identity_deadline=deadline,
            process_cwd_census=fresh_census,
            allocation_lock_held=True,
        )
        if fresh_usage["verdict"] != YES:
            reason = fresh_usage.get("reason") or "ownership re-check unknown"
            blockers.append(f"read-only final ownership re-check retained checkout: {reason}")
            return False, blockers, time.monotonic() >= deadline
        cleanliness = goalflight_worktree_gc.check_clean(
            str(path),
            directory_state="present",
            read_only=True,
            deadline=deadline,
        )
        if cleanliness["verdict"] != YES:
            blockers.append(
                "read-only final cleanliness re-check retained checkout: "
                + cleanliness["reason"]
            )
            return False, blockers, time.monotonic() >= deadline
        try:
            age_ns = time.time_ns() - path.stat().st_mtime_ns
        except OSError as exc:
            blockers.append(f"read-only final grace re-check retained checkout: {exc}")
            return False, blockers, time.monotonic() >= deadline
        if age_ns < READ_ONLY_WORKTREE_GRACE_S * 1_000_000_000:
            blockers.append("read-only final grace re-check retained checkout")
            return False, blockers, time.monotonic() >= deadline

        partial_read_only = (cleanliness.get("reason") or "").startswith(
            "partially populated read-only checkout"
        )
        if partial_read_only:
            grace = goalflight_worktree_gc.check_read_only_grace(
                str(path), directory_state="present"
            )
            if grace["verdict"] != YES:
                blockers.append(
                    f"read-only partial checkout grace re-check retained checkout: {grace['reason']}"
                )
                return False, blockers, time.monotonic() >= deadline
        _archive_path, archive_error = goalflight_worktree_gc._archive_ignored_payload(
            path, deadline=deadline
        )
        if archive_error is not None:
            blockers.append(
                "read-only ignored payload could not be preserved; "
                f"retaining checkout ({archive_error})"
            )
            return False, blockers, time.monotonic() >= deadline
        if time.monotonic() >= deadline:
            cwd_snapshot = None
        elif fresh_census is not None:
            cwd_snapshot = fresh_census()
        else:
            cwd_snapshot = _process_cwd_snapshot(
                timeout_s=min(
                    PROCESS_CWD_SNAPSHOT_TIMEOUT_S,
                    deadline - time.monotonic(),
                ),
                deadline=deadline,
            )
        cwd_use = _process_cwd_under_seat(cwd_snapshot, path)
        if cwd_use is not False:
            blockers.append(
                "read-only pre-removal process cwd census is "
                + ("occupied" if cwd_use else "unknown")
                + "; retaining checkout"
            )
            return False, blockers, time.monotonic() >= deadline
        has_open_files = _read_only_open_file_census(
            path, deadline=deadline, open_file_census=open_file_census
        )
        if has_open_files is not False:
            blockers.append(
                "read-only pre-removal open-file census is "
                + ("occupied" if has_open_files else "unknown")
                + "; retaining checkout"
            )
            return False, blockers, time.monotonic() >= deadline
        lock_state, lock_reason = _read_only_worktree_git_lock_state(
            project_root, path, deadline=deadline
        )
        if lock_state is not False:
            blockers.append(
                lock_reason or "checkout Git lock state is unknown; retaining checkout"
            )
            return False, blockers, time.monotonic() >= deadline
        remove_args = ["worktree", "remove"]
        if partial_read_only:
            remove_args.append("--force")
        try:
            _git(
                project_root,
                *remove_args,
                str(path),
                timeout=_deadline_timeout(deadline),
                deadline=deadline,
            )
            return True, blockers, False
        except WorktreeSeatError as exc:
            if "timed out" in str(exc).lower() or "deadline" in str(exc).lower():
                blockers.append(f"read-only removal deadline expired; retaining checkout ({exc})")
                return False, blockers, True
        except (OSError, subprocess.SubprocessError):
            pass
    return False, blockers, time.monotonic() >= deadline


def _registered_pool_worktrees(
    project_root: Path,
    *,
    deadline: float | None = None,
    git_args_prefix: tuple[str, ...] = (),
) -> list[Path]:
    """Return pooled seats whose lock identity can be opened or adopted."""
    paths: list[Path] = []
    for candidate in _registered_worktree_paths(
        project_root,
        timeout=_deadline_timeout(deadline),
        deadline=deadline,
        git_args_prefix=git_args_prefix,
    ):
        if deadline is not None and time.monotonic() >= deadline:
            raise WorktreeSeatError("read-only candidate scan deadline expired")
        managed_verdict, _managed_reason = managed_worktree_path_verdict(
            candidate, project_root=project_root
        )
        if managed_verdict != YES:
            continue
        verdict, _reason, lock_path, lock_stat = _registered_pool_seat_lock_info(
            candidate,
            project_root=project_root,
            deadline=deadline,
            git_args_prefix=git_args_prefix,
        )
        if verdict == YES or (verdict == UNKNOWN and lock_path is not None and lock_stat is not None):
            paths.append(candidate)
    return paths


def _read_only_seat_matches(
    path: Path, base_commit: str, *, deadline: float | None = None
) -> bool:
    """Require the exact review base and an entirely clean checkout."""
    if deadline is not None and time.monotonic() >= deadline:
        return False
    try:
        if _git(
            path,
            "rev-parse",
            "--verify",
            "HEAD^{commit}",
            timeout=_deadline_timeout(deadline),
            deadline=deadline,
        ) != base_commit:
            return False
    except WorktreeSeatError:
        return False
    if deadline is not None and time.monotonic() >= deadline:
        return False
    return check_seat_cleanliness(
        path, timeout=_deadline_timeout(deadline), deadline=deadline,
    )["verdict"] == YES


def _try_acquire_shared_read_only_seat(
    project_root: Path,
    path: Path,
    base_commit: str,
    dispatch_id: str,
    *,
    deadline: float | None = None,
) -> WorktreeReadOnlySeatLease | None:
    """Take a non-blocking shared hold, then close the HEAD/status race."""
    try:
        if deadline is None:
            lock_info = _registered_pool_seat_lock_info(
                path, project_root=project_root
            )
        else:
            lock_info = _registered_pool_seat_lock_info(
                path, project_root=project_root, deadline=deadline
            )
        verdict, _reason, lock_path, expected_stat = lock_info
        if (
            verdict == NO
            or lock_path is None
            or expected_stat is None
        ):
            return None
        flags = _lock_open_flags() & ~os.O_CREAT
        registry_root = _git_common_dir(
            project_root, timeout=_deadline_timeout(deadline), deadline=deadline,
        )
        if deadline is not None and time.monotonic() >= deadline:
            return None
        lock_fd = _open_registered_lock(
            lock_path,
            flags,
            registry_root=registry_root,
            allow_unregistered=verdict == UNKNOWN,
            registration_deadline=deadline,
        )
    except (OSError, WorktreeSeatError):
        return None
    lock_file = os.fdopen(lock_fd, "r+", encoding="utf-8")
    path_lock: WorktreePathLock | None = None
    try:
        if verdict == UNKNOWN:
            try:
                fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                _adopt_exclusive_lock(
                    lock_path,
                    lock_file.fileno(),
                    registry_root=registry_root,
                    deadline=deadline,
                )
                fcntl.flock(lock_file.fileno(), fcntl.LOCK_SH)
            except (BlockingIOError, OSError):
                lock_file.close()
                return None
        else:
            try:
                fcntl.flock(lock_file.fileno(), fcntl.LOCK_SH | fcntl.LOCK_NB)
            except BlockingIOError:
                lock_file.close()
                return None
        try:
            path_lock = _try_acquire_worktree_path_lock(
                path, dispatch_id, shared=True, deadline=deadline
            )
        except (WorktreePathLockBusy, WorktreePathLockUnknown):
            lock_file.close()
            return None
        lease = WorktreeReadOnlySeatLease(
            path=path,
            seat_name=path.name,
            dispatch_id=dispatch_id,
            lock_file=lock_file,
            path_lock=path_lock,
        )
        if deadline is not None and time.monotonic() >= deadline:
            lease.release()
            return None
        if not _read_only_seat_matches(path, base_commit, deadline=deadline):
            lease.release()
            return None
        return lease
    except BaseException:
        lock_file.close()
        raise


def try_acquire_read_only_pool_seat(
    project_root: Path,
    path: Path,
    dispatch_id: str,
    *,
    base_commit: str | None = None,
    deadline: float | None = None,
) -> WorktreeReadOnlySeatLease | None:
    """Hold a specific pooled seat when it still matches a read-only review."""
    if deadline is None:
        deadline = time.monotonic() + READ_ONLY_REAP_TIMEOUT_S
    project_root = project_root.resolve()
    path = path.expanduser().resolve(strict=False)
    managed_verdict, _managed_reason = managed_worktree_path_verdict(
        path, project_root=project_root
    )
    if managed_verdict != YES:
        return None
    if base_commit is None:
        return None
    if not _read_only_seat_matches(path, base_commit, deadline=deadline):
        return None
    return _try_acquire_shared_read_only_seat(
        project_root, path, base_commit, dispatch_id, deadline=deadline
    )


def bind_read_only_worktree(
    project_root: Path,
    dispatch_id: str,
    *,
    base: str | None = None,
    reap: bool = True,
    _record_claim: Callable[[Path, str], None] | None = None,
) -> tuple[Path, str, WorktreeReadOnlySeatLease | None]:
    """Bind to the detached shared checkout without taking a writer-seat lock."""
    try:
        path, base_commit = shared_read_only_worktree(
            project_root,
            base=base,
            reap=reap,
            _dispatch_id=dispatch_id,
            _record_claim=_record_claim,
        )
    except WorktreeSeatUnavailable:
        raise
    except (OSError, subprocess.SubprocessError, WorktreeSeatError) as exc:
        raise WorktreeCwdRefused(
            f"read-only review checkout unavailable: {exc}"
        ) from exc
    return path, base_commit, None


def _reap_read_only_worktrees(
    project_root: Path,
    *,
    root: Path,
    requested_path: Path | None,
    deadline: float | None = None,
    ledger_index=None,
    ledger_stamp: tuple[int, int, int] | None = None,
    process_cwd_census: Callable[[], list[tuple[int, str]] | None] | None = None,
    fresh_process_cwd_census: Callable[[], list[tuple[int, str]] | None] | None = None,
    open_file_census: Callable[[Path], bool | None] | None = None,
    max_checks: int | None = READ_ONLY_REAP_MAX_CHECKS,
    allocation_lock_held: bool = False,
    _raise_errors: bool = False,
) -> int:
    """Remove old, clean, unowned checkouts under one removal lock at a time."""
    if deadline is None:
        deadline = time.monotonic() + READ_ONLY_REAP_TIMEOUT_S
    import goalflight_worktree_gc

    if ledger_index is None:
        # Snapshot the ledger under StateLock, then release it before any
        # candidate scan or allocator-lock wait.
        ledger_lock = goalflight_ledger.StateLock.try_acquire(deadline)
        if ledger_lock is None:
            return 0
        try:
            snapshot = goalflight_worktree_gc.ledger_index_for_dir(
                goalflight_ledger.runs_dir(create=False), deadline=deadline
            )
            ledger_stamp = _ledger_directory_stamp(
                goalflight_ledger.runs_dir(create=False)
            )
        finally:
            ledger_lock.release()
        return _reap_read_only_worktrees(
            project_root,
            root=root,
            requested_path=requested_path,
            deadline=deadline,
            ledger_index=snapshot,
            ledger_stamp=ledger_stamp,
            process_cwd_census=process_cwd_census,
            fresh_process_cwd_census=fresh_process_cwd_census,
            open_file_census=open_file_census,
            max_checks=max_checks,
            allocation_lock_held=allocation_lock_held,
            _raise_errors=_raise_errors,
        )

    remaining = deadline - time.monotonic()
    if remaining <= 0:
        print(
            "goalflight read-only reaper: retained checkout(s); "
            "read-only candidate scan deadline expired; retaining checkout",
            file=sys.stderr,
        )
        return 0
    try:
        registered = _read_only_registered_worktrees(
            project_root, deadline=deadline
        )
    except (OSError, subprocess.SubprocessError, WorktreeSeatError) as exc:
        if _raise_errors:
            raise
        if (
            "deadline" in str(exc).lower()
            or "timed out" in str(exc).lower()
            or time.monotonic() >= deadline
        ):
            print(
                "goalflight read-only reaper: retained checkout(s); "
                "read-only candidate scan deadline expired; retaining checkout",
                file=sys.stderr,
            )
        return 0
    requested = (
        requested_path.resolve(strict=False) if requested_path is not None else None
    )
    requested_real = requested
    ordered: list[tuple[int, Path]] = []
    for path in registered:
        if requested_real is not None and path.resolve(strict=False) == requested_real:
            continue
        try:
            ordered.append((path.stat().st_mtime_ns, path))
        except OSError:
            continue
    ordered.sort(key=lambda item: item[0], reverse=True)
    ledger_index = _read_only_reap_ledger_index(
        ledger_index,
        project_root=project_root,
        deadline=deadline,
        process_cwd_census=process_cwd_census,
    )

    allocation_lock_git_common_dir = None
    if not allocation_lock_held:
        try:
            allocation_lock_git_common_dir = _git_common_dir(
                project_root,
                timeout=_deadline_timeout(deadline),
                deadline=deadline,
            )
        except (OSError, WorktreeSeatError, subprocess.SubprocessError) as exc:
            if _raise_errors:
                raise
            print(
                "goalflight read-only reaper: retained checkout(s); "
                f"allocator lock location could not be verified ({exc})",
                file=sys.stderr,
            )
            return 0

    # Persist only deferrals, never deletion authorization. Fresh processes can
    # advance past a rejected newest batch regardless of allocation spacing.
    # Reset at the end of the scan so every checkout is retried next sweep.
    # KEEP candidates are always checked newest-first; full sweeps skip nothing.
    retry_path = root / ".reap-retry.json"
    deferred: set[str] = set()
    if max_checks is not None:
        try:
            payload = json.loads(retry_path.read_text(encoding="utf-8"))
            if isinstance(payload, list):
                registered_names = {str(path) for _mtime, path in ordered}
                deferred = {name for name in payload if isinstance(name, str)} & registered_names
        except (OSError, ValueError):
            pass

    checked = 0
    eligible = 0
    removed = 0
    blocked_reasons: list[str] = []
    now_ns = time.time_ns()
    for mtime, path in ordered:
        if time.monotonic() >= deadline:
            blocked_reasons.append(
                "read-only candidate scan deadline expired; retaining checkout"
            )
            break
        if now_ns - mtime < READ_ONLY_WORKTREE_GRACE_S * 1_000_000_000:
            continue
        if str(path) in deferred:
            continue
        if max_checks is not None and checked >= max_checks:
            break
        checked += 1
        candidate_ledger_index = _read_only_reap_ledger_index_for_path(
            ledger_index,
            path=path,
            project_root=project_root,
            deadline=deadline,
        )
        candidates, candidate_blockers, candidate_expired = _read_only_reap_candidates(
            [path],
            requested=requested_real,
            project_root=project_root,
            ledger_index=candidate_ledger_index,
            deadline=deadline,
            process_cwd_census=process_cwd_census,
            open_file_census=open_file_census,
        )
        for reason in candidate_blockers:
            if reason not in blocked_reasons:
                blocked_reasons.append(reason)
        if not candidates and max_checks is not None:
            deferred.add(str(path))
        if candidates:
            eligible += 1
            if eligible > READ_ONLY_WORKTREE_KEEP:
                remove_deadline = deadline
                if candidate_expired and time.monotonic() >= deadline:
                    # Finish the already verified candidate under one bounded
                    # removal budget, then stop scanning this pass.
                    remove_deadline = time.monotonic() + READ_ONLY_REAP_TIMEOUT_S
                did_remove, removal_blockers, removal_expired = (
                    _remove_read_only_reap_candidate(
                        project_root,
                        path,
                        deadline=remove_deadline,
                        ledger_index=candidate_ledger_index,
                        ledger_stamp=ledger_stamp,
                        process_cwd_census=process_cwd_census,
                        fresh_process_cwd_census=fresh_process_cwd_census,
                        open_file_census=open_file_census,
                        allocation_lock_held=allocation_lock_held,
                        allocation_lock_git_common_dir=allocation_lock_git_common_dir,
                    )
                )
                removed += int(did_remove)
                for reason in removal_blockers:
                    if reason not in blocked_reasons:
                        blocked_reasons.append(reason)
                if removal_expired:
                    break
        if candidate_expired:
            break
    else:
        deferred.clear()
    if max_checks is not None:
        # Concurrent sweeps may lose a deferral; that only causes a fresh check.
        temporary = None
        try:
            with tempfile.NamedTemporaryFile(
                mode="w", dir=root, prefix=".reap-retry-", delete=False
            ) as stream:
                temporary = Path(stream.name)
                json.dump(sorted(deferred), stream)
            temporary.replace(retry_path)
        except OSError:
            pass
        finally:
            if temporary is not None:
                with contextlib.suppress(OSError):
                    temporary.unlink(missing_ok=True)
    if blocked_reasons:
        detail = "; ".join(blocked_reasons[:3])
        if len(blocked_reasons) > 3:
            detail += f"; and {len(blocked_reasons) - 3} more blockers"
        print(
            "goalflight read-only reaper: retained checkout(s); " + detail,
            file=sys.stderr,
        )
    return removed


def _write_occupant(
    lock_file: TextIO,
    *,
    seat_name: str,
    dispatch_id: str,
    controller_label: str | None = None,
    reconciliation_required: str | None = None,
) -> None:
    identity = goalflight_compat.process_start_identity(os.getpid())
    payload = {
        "seat": seat_name,
        "worktree_id": seat_name,
        "dispatch_id": dispatch_id,
        "pid": os.getpid(),
        "start_token": identity.get("start_token") if identity else None,
        "controller_label": controller_label,
        "acquired_at": dt.datetime.now(dt.timezone.utc).isoformat(),
    }
    if reconciliation_required is not None:
        payload["reconciliation_required"] = True
        payload["reconciliation_reason"] = reconciliation_required
    lock_file.seek(0)
    previous = lock_file.read()
    try:
        lock_file.seek(0)
        lock_file.truncate()
        json.dump(payload, lock_file, sort_keys=True)
        lock_file.write("\n")
        lock_file.flush()
        os.fsync(lock_file.fileno())
    except BaseException:
        # A failed replacement must not erase the previous diagnostic owner.
        try:
            lock_file.seek(0)
            lock_file.truncate()
            lock_file.write(previous)
            lock_file.flush()
            os.fsync(lock_file.fileno())
        except OSError:
            pass
        raise


def _lock_metadata(lock_file: TextIO) -> dict:
    try:
        lock_file.seek(0)
        payload = json.load(lock_file)
    except (OSError, ValueError, TypeError):
        return {}
    return payload if isinstance(payload, dict) else {}


def _unregistered_lock_metadata(lock_path: Path) -> dict:
    """Read diagnostic metadata while treating an unregistered lock as busy."""
    try:
        fd = _open_lock_path_safely(
            lock_path,
            _lock_open_flags() & ~os.O_CREAT,
            expected_stat=_lock_path_identity(lock_path),
        )
    except OSError:
        return {}
    try:
        with os.fdopen(fd, "r+", encoding="utf-8") as lock_file:
            return _lock_metadata(lock_file)
    except OSError:
        return {}


def _known_lock_dispatch_id(lock_file: TextIO) -> str | None:
    value = _lock_metadata(lock_file).get("dispatch_id")
    text = str(value or "").strip()
    return text or None


def _bounded_journal_attempt_state(
    project_root: Path, dispatch_id: str, *, deadline: float | None = None
) -> str:
    """Read one attempt without the journal reader's startup validation path."""
    connection = None
    probe_deadline = time.monotonic() + 0.2
    query_deadline = min(deadline, probe_deadline) if deadline is not None else probe_deadline
    try:
        journal_path = goalflight_journal.resolve_journal_path(project_root)
        if not journal_path.is_file():
            return "unreadable"
        journal_stat = journal_path.stat()
        with journal_path.open("rb") as journal_file:
            header = journal_file.read(20)
        wal_mode = len(header) >= 20 and header[18:20] == b"\x02\x02"
        wal_path = Path(f"{journal_path}-wal")
        shm_path = Path(f"{journal_path}-shm")
        wal_exists = wal_path.exists()
        shm_exists = shm_path.exists()
        if wal_mode and wal_exists != shm_exists:
            return "unreadable"
        if wal_mode and not wal_exists:
            # No WAL means the main database is a safe point-in-time source:
            # attempt lifecycle states never move back from TERMINAL.
            query = "?mode=ro&immutable=1"
        else:
            # Rollback-journal mode honors writer locks. In WAL mode, both
            # sidecars must already exist so this read-only open cannot create
            # them as a side effect.
            query = "?mode=ro"
        remaining = max(0.0, query_deadline - time.monotonic())
        connection = sqlite3.connect(
            journal_path.resolve().as_uri() + query,
            uri=True,
            timeout=min(0.025, remaining),
        )
        connection.set_progress_handler(
            lambda: int(time.monotonic() >= query_deadline), 100
        )
        connection.execute(
            f"PRAGMA busy_timeout = {min(25, int(remaining * 1000))}"
        )
        rows = connection.execute(
            "SELECT lifecycle_state, terminal_state FROM dispatch_attempts "
            "WHERE dispatch_id = ? LIMIT 2",
            (dispatch_id,),
        ).fetchall()
        if time.monotonic() >= query_deadline:
            return "unreadable"
        if wal_mode and not wal_exists:
            current_stat = journal_path.stat()
            with journal_path.open("rb") as journal_file:
                current_header = journal_file.read(20)
            if (
                wal_path.exists()
                or current_header[18:20] != b"\x02\x02"
                or (current_stat.st_size, current_stat.st_mtime_ns)
                != (journal_stat.st_size, journal_stat.st_mtime_ns)
            ):
                return "unreadable"
        if not rows:
            return "missing"
        if len(rows) != 1:
            return "unreadable"
        state, terminal_state = rows[0]
        if state == goalflight_journal.ATTEMPT_TERMINAL and terminal_state == "boot_orphaned":
            return "boot_orphaned"
        if state not in {
            goalflight_journal.ATTEMPT_PREPARED,
            goalflight_journal.ATTEMPT_STARTING,
            goalflight_journal.ATTEMPT_RUNNING,
            goalflight_journal.ATTEMPT_TERMINAL,
            goalflight_journal.ATTEMPT_ABANDONED,
        }:
            return "unreadable"
        return str(state)
    except Exception:
        return "unreadable"
    finally:
        if connection is not None:
            try:
                connection.close()
            except sqlite3.Error:
                pass


def _bounded_journal_attempt_evidence(
    project_root: Path, dispatch_id: str, *, deadline: float | None = None,
    include_prepared_at: bool = False,
    include_resume_metadata: bool = False,
    include_worker_identity: bool = False,
) -> (
    tuple[object, ...]
):
    """Return bounded attempt evidence and optional journal metadata."""
    def result(
        state: str, owner: str | None = None,
        worker_live: bool | None | str = None,
        prepared_at: str | None = None,
        resume_metadata: dict | None = None,
        worker_identity: dict | None = None,
    ):
        values = [state, owner, worker_live]
        if include_prepared_at:
            values.append(prepared_at)
        if include_resume_metadata:
            values.append(resume_metadata)
        if include_worker_identity:
            values.append(worker_identity)
        return tuple(values)

    state = _bounded_journal_attempt_state(
        project_root, dispatch_id, deadline=deadline
    )
    if state in {"unreadable", "missing"}:
        return result(state)
    connection = None
    probe_deadline = time.monotonic() + 0.2
    query_deadline = min(deadline, probe_deadline) if deadline is not None else probe_deadline
    try:
        resolved_root = goalflight_task.resolve_project_root_for_read(
            str(project_root)
        )
        if resolved_root is None:
            return result("unreadable")
        journal_path = goalflight_journal.resolve_journal_path(project_root)
        journal_stat = journal_path.stat()
        with journal_path.open("rb") as journal_file:
            header = journal_file.read(20)
        wal_mode = len(header) >= 20 and header[18:20] == b"\x02\x02"
        wal_path = Path(f"{journal_path}-wal")
        shm_path = Path(f"{journal_path}-shm")
        wal_exists = wal_path.exists()
        shm_exists = shm_path.exists()
        if wal_mode and wal_exists != shm_exists:
            return result("unreadable")
        query = "?mode=ro&immutable=1" if wal_mode and not wal_exists else "?mode=ro"
        remaining = max(0.0, query_deadline - time.monotonic())
        connection = sqlite3.connect(
            journal_path.resolve().as_uri() + query, uri=True,
            timeout=min(0.025, remaining),
        )
        connection.set_progress_handler(
            lambda: int(time.monotonic() >= query_deadline), 100
        )
        connection.execute(
            f"PRAGMA busy_timeout = {min(25, int(remaining * 1000))}"
        )
        rows = connection.execute(
            "SELECT owner_controller_label, worker_instance_json, prepared_at "
            "FROM dispatch_attempts "
            "WHERE dispatch_id = ? AND project_root = ? LIMIT 2",
            (dispatch_id, str(resolved_root)),
        ).fetchall()
        if time.monotonic() >= query_deadline or len(rows) != 1:
            return result("unreadable")
        owner = rows[0][0]
        if owner is not None and (not isinstance(owner, str) or not owner.strip()):
            return result("unreadable")
        prepared_at = rows[0][2] if isinstance(rows[0][2], str) else None
        worker_live = False if state == "boot_orphaned" else None
        worker_json = rows[0][1]
        resume_metadata = None
        worker_identity = None
        if worker_json is None:
            if state == "boot_orphaned":
                worker_live = "probe_unknown"
        elif isinstance(worker_json, str):
            try:
                worker = json.loads(worker_json)
            except (TypeError, ValueError):
                return result("unreadable")
            if isinstance(worker, dict):
                candidate_metadata = worker.get("resume_metadata")
                if isinstance(candidate_metadata, dict):
                    resume_metadata = candidate_metadata
                pid = worker.get("pid")
                token = worker.get("start_token")
                identity_fields = {
                    key: value
                    for key, value in worker.items()
                    if key not in {"machine_id", "resume_metadata"}
                }
                if identity_fields:
                    worker_identity = identity_fields
                if (
                    isinstance(pid, int)
                    and not isinstance(pid, bool)
                    and pid > 0
                    and isinstance(token, str)
                    and token
                ):
                    worker_live = goalflight_compat.process_identity_matches(
                        pid, token
                    )
                    if worker_live is None:
                        worker_live = "probe_unknown"
                elif state == "boot_orphaned" and isinstance(pid, int) and not isinstance(pid, bool) and pid > 0:
                    worker_live = (
                        False
                        if goalflight_journal.Journal._boot_orphan_identity_is_dead(
                            worker
                        )
                        else "probe_unknown"
                    )
                elif identity_fields:
                    worker_live = "probe_unknown"
                elif state == "boot_orphaned":
                    worker_live = "probe_unknown"
            elif state == "boot_orphaned":
                worker_live = "probe_unknown"
        elif state == "boot_orphaned":
            worker_live = "probe_unknown"
        if wal_mode and not wal_exists:
            current_stat = journal_path.stat()
            with journal_path.open("rb") as journal_file:
                current_header = journal_file.read(20)
            if (
                wal_path.exists()
                or current_header[18:20] != b"\x02\x02"
                or (current_stat.st_size, current_stat.st_mtime_ns)
                != (journal_stat.st_size, journal_stat.st_mtime_ns)
            ):
                return result("unreadable")
        return result(
            state,
            owner,
            worker_live,
            prepared_at,
            resume_metadata,
            worker_identity,
        )
    except Exception:
        return result("unreadable")
    finally:
        if connection is not None:
            try:
                connection.close()
            except sqlite3.Error:
                pass


def _occupant_description(
    lock_file: TextIO,
    seat_name: str,
    *,
    project_root: Path | None = None,
    journal_state_cache: dict[str, str] | None = None,
) -> str:
    payload = _lock_metadata(lock_file)
    return _holder_description(
        seat_name,
        payload,
        project_root=project_root,
        journal_state_cache=journal_state_cache,
    )


def _lock_identity_liveness(lock_metadata: dict | None) -> bool | None:
    if not isinstance(lock_metadata, dict):
        return None
    pid = lock_metadata.get("pid")
    token = lock_metadata.get("start_token")
    if (
        not isinstance(pid, int)
        or isinstance(pid, bool)
        or pid <= 0
        or not isinstance(token, str)
        or not token
    ):
        return None
    return goalflight_compat.process_identity_matches(pid, token)


def _identity_predates_current_boot(
    identity: dict | None,
    *,
    boot_time: float | None,
    acquired_at: object = None,
) -> bool | None:
    """Compare a recorded process start, or lock acquisition fallback, to boot."""
    if boot_time is None or not math.isfinite(boot_time):
        return None
    token = identity.get("start_token") if isinstance(identity, dict) else None
    start_time = None
    if isinstance(token, str):
        try:
            match = re.fullmatch(r"darwin:([1-9][0-9]*):([0-9]+)", token)
            if match and int(match.group(2)) < 1_000_000:
                start_time = int(match.group(1)) + int(match.group(2)) / 1_000_000
            else:
                match = re.fullmatch(r"windows:([1-9][0-9]*)", token)
                if match:
                    start_time = (
                        int(match.group(1)) / 10_000_000 - 11_644_473_600
                    )
                else:
                    match = re.fullmatch(
                        r"linux:([0-9a-fA-F]{8}-[0-9a-fA-F]{4}-"
                        r"[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}):"
                        r"([1-9][0-9]*)",
                        token,
                    )
                    if match:
                        current_boot_id = Path(
                            "/proc/sys/kernel/random/boot_id"
                        ).read_text(encoding="ascii").strip()
                        if (
                            current_boot_id
                            and match.group(1).lower() != current_boot_id.lower()
                        ):
                            return True
                        ticks_per_second = int(os.sysconf("SC_CLK_TCK"))
                        if current_boot_id and ticks_per_second > 0:
                            start_time = boot_time + (
                                int(match.group(2)) / ticks_per_second
                            )
        except (OSError, ValueError, OverflowError):
            start_time = None
    if start_time is None:
        parsed = goalflight_ledger.parse_utc(acquired_at)
        if parsed is not None:
            start_time = parsed.timestamp()
    if start_time is None or not math.isfinite(start_time):
        return None
    return goalflight_compat.timestamp_predates_current_boot(start_time)


def boot_orphaned_lock_identities(project_root: Path) -> dict[str, list[dict]]:
    """Read the pool's current worker lock identities by dispatch id."""
    root = _seat_lock_root(project_root)
    if not root.exists():
        return {}
    result: dict[str, list[dict]] = {}
    for folder in (root, *(p for p in root.iterdir() if p.is_dir() and not p.is_symlink())):
        for path in folder.iterdir():
            if path.name.endswith(".lock"):
                metadata = _unregistered_lock_metadata(path)
                dispatch = metadata.get("dispatch_id")
                if isinstance(dispatch, str) and dispatch and (
                    metadata.get("pid") is not None or metadata.get("start_token") is not None
                ):
                    result.setdefault(dispatch, []).append(metadata)
    return result


def terminalize_boot_orphaned_holder(
    project_root: Path, dispatch_id: str, *, dry_run: bool = False
) -> list[str]:
    """Classify a boot-orphaned holder only from an explicit reclaim path."""
    if (
        not goalflight_journal.resolve_journal_path(project_root).is_file()
        or _bounded_journal_attempt_state(project_root, dispatch_id)
        != goalflight_journal.ATTEMPT_RUNNING
    ):
        return []
    try:
        lock_identities = boot_orphaned_lock_identities(project_root)
    except WorktreeSeatError as exc:
        if "not a git repository" not in str(exc).lower():
            raise
        # A non-Git project has no managed worktree lock root to census.
        lock_identities = {}
    return goalflight_journal.Journal(project_root).terminalize_boot_orphaned_attempts(
        dispatch_id,
        lock_identities=lock_identities,
        dry_run=dry_run,
    )


def proven_dead_owner(
    *,
    dispatch_id: str,
    lock_dispatch_id: str | None,
    journal_dispatch_id: str | None,
    lock_identity_live: bool | None,
    journal_state: str,
    worker_identity_live: bool | None | str,
    lock_label: str | None,
    journal_label: str | None,
    journal_absent_with_clear_census: bool = False,
    allow_missing_worker_identity: bool = False,
    lock_start_token: object = None,
    lock_acquired_at: object = None,
    worker_identity: dict | None = None,
) -> bool:
    """Require a dead lock identity and any required worker identity proof."""
    terminal_journal = journal_state in {
        goalflight_journal.ATTEMPT_TERMINAL,
        goalflight_journal.ATTEMPT_ABANDONED,
        "boot_orphaned",
    }
    identity_match = (
        bool(dispatch_id)
        and lock_dispatch_id == dispatch_id
        and journal_dispatch_id == dispatch_id
    )
    label_match = (
        lock_label is None
        or lock_label == journal_label
        or (journal_state == "boot_orphaned" and journal_label is None)
    )
    worker_dead = worker_identity_live is False or (
        worker_identity_live is None
        and allow_missing_worker_identity
        and terminal_journal
    )
    ordinary_proof = (
        lock_identity_live is False and worker_dead and label_match
    )

    # No process survives a reboot. A matching terminal journal plus the lock
    # identity, and the journal worker identity when present, started before
    # kern.boottime proves that holder is dead. Compare start_token first, then
    # the lock's acquired_at fallback. If the boot time or any recorded
    # identity's timestamp is unavailable or unparseable, keep identity_unknown.
    boot_proof = False
    if identity_match and terminal_journal and lock_identity_live is not True:
        boot_time = goalflight_compat._current_boot_time()
        lock_preboot = _identity_predates_current_boot(
            {"start_token": lock_start_token},
            boot_time=boot_time,
            acquired_at=lock_acquired_at,
        )
        if worker_identity:
            worker_preboot = _identity_predates_current_boot(
                worker_identity,
                boot_time=boot_time,
            )
            worker_preboot_proof = (
                worker_preboot is True and worker_identity_live is not True
            )
        else:
            worker_preboot_proof = worker_identity_live is not True
        boot_proof = (
            lock_preboot is True
            and worker_preboot_proof
            and (journal_label is None or lock_label is None or lock_label == journal_label)
        )

    return (
        identity_match
        and (
            terminal_journal
            or (journal_state == "missing" and journal_absent_with_clear_census)
        )
        and (ordinary_proof or boot_proof)
    )


def _holder_record(
    dispatch_id: str,
    *,
    project_root: Path | None = None,
    lock_metadata: dict | None = None,
    journal_state_cache: dict[str, str] | None = None,
    probe_journal: bool = True,
    allow_missing_worker_identity: bool = False,
) -> tuple[dict, bool | None]:
    """Read worker evidence, using journal holders only with lock identity."""
    record = goalflight_ledger.read_record(dispatch_id)
    journal_boot_orphaned = False
    journal_resume_fields: dict = {}
    journal_state = "missing"
    journal_owner = None
    journal_worker_live = None
    journal_worker_identity = None
    if record is None and project_root is not None:
        if probe_journal:
            (
                journal_state,
                journal_owner,
                journal_worker_live,
                metadata,
                journal_worker_identity,
            ) = _bounded_journal_attempt_evidence(
                project_root,
                dispatch_id,
                include_resume_metadata=True,
                include_worker_identity=True,
            )
            journal_boot_orphaned = journal_state == "boot_orphaned"
            if journal_state_cache is not None:
                journal_state_cache[dispatch_id] = journal_state
            if isinstance(metadata, dict):
                journal_resume_fields = {
                    key: metadata[key]
                    for key in goalflight_ledger._ATTEMPT_RESUME_METADATA_KEYS
                    if metadata.get(key) not in (None, "")
                }
        else:
            journal_state = "unreadable"
    status = None
    ledger_state = None
    ledger_terminal_state = None
    if record is None:
        status_path = goalflight_dispatch_paths.dispatch_base_dir() / (
            f"{goalflight_dispatch_paths.safe_dispatch_filename(dispatch_id)}.status.json"
        )
        try:
            status = json.loads(status_path.read_text(encoding="utf-8"))
        except FileNotFoundError:
            if project_root is None:
                return {}, None
            holder_metadata = (
                lock_metadata
                if isinstance(lock_metadata, dict)
                and lock_metadata.get("dispatch_id") == dispatch_id
                else None
            )
            lock_identity_live = None
            lock_pid_status = "unknown"
            if holder_metadata is not None:
                lock_identity_live = _lock_identity_liveness(holder_metadata)
                lock_pid_status = (
                    "live"
                    if lock_identity_live is True
                    else "absent_or_reused"
                    if lock_identity_live is False
                    else "unknown"
                )
            elif lock_metadata is not None:
                lock_pid_status = "not_applicable"
            journal_owner = None
            if not probe_journal:
                journal_state = "unreadable"
                worker_live = None
            else:
                worker_live = journal_worker_live
            lock_owner = (
                holder_metadata.get("controller_label")
                if holder_metadata is not None
                else None
            )
            resolved_owner = journal_owner or lock_owner
            durable_dead_identity = proven_dead_owner(
                dispatch_id=dispatch_id,
                lock_dispatch_id=(
                    holder_metadata.get("dispatch_id")
                    if holder_metadata is not None
                    else None
                ),
                journal_dispatch_id=(
                    dispatch_id if journal_state not in {"unreadable", "missing"} else None
                ),
                lock_identity_live=lock_identity_live,
                journal_state=journal_state,
                worker_identity_live=worker_live,
                lock_label=lock_owner,
                journal_label=journal_owner,
                allow_missing_worker_identity=allow_missing_worker_identity,
                lock_start_token=(
                    holder_metadata.get("start_token")
                    if holder_metadata is not None
                    else None
                ),
                lock_acquired_at=(
                    holder_metadata.get("acquired_at")
                    if holder_metadata is not None
                    else None
                ),
                worker_identity=journal_worker_identity,
            )
            state = (
                journal_state
                if journal_state not in {"unreadable", "missing"}
                else None
            )
            return {
                **journal_resume_fields,
                "dispatch_id": dispatch_id,
                "_holder_source": "journal",
                "_lock_dispatch_id": (
                    holder_metadata.get("dispatch_id")
                    if holder_metadata is not None
                    else None
                ),
                "_journal_dispatch_id": (
                    dispatch_id if journal_state not in {"unreadable", "missing"} else None
                ),
                "_lock_identity_live": lock_identity_live,
                "_journal_worker_identity_live": worker_live,
                "_journal_worker_identity": journal_worker_identity,
                "_lock_start_token": (
                    holder_metadata.get("start_token")
                    if holder_metadata is not None
                    else None
                ),
                "_lock_acquired_at": (
                    holder_metadata.get("acquired_at")
                    if holder_metadata is not None
                    else None
                ),
                "_lock_owner_label": lock_owner,
                "_journal_owner_label": journal_owner,
                "_lock_pid_status": lock_pid_status,
                "controller_label": resolved_owner,
                "journal_state": journal_state,
                "_proven_dead_owner": durable_dead_identity,
                "state": state,
            }, (
                True if lock_identity_live is True or worker_live is True
                else False if durable_dead_identity
                else None
            )
        except (OSError, ValueError):
            return {}, None
        if not isinstance(status, dict) or status.get("dispatch_id") != dispatch_id:
            return {}, None
        for key, value in journal_resume_fields.items():
            status.setdefault(key, value)
        if journal_boot_orphaned:
            status = dict(status, state="boot_orphaned", worker_still_alive=False)
        identity = status.get("expected_worker_identity") or status.get("worker_identity")
        if not isinstance(identity, dict):
            if journal_boot_orphaned:
                return status, False
            return {}, None
        pid = identity.get("pid")
        token = identity.get("start_token")
        if (
            isinstance(pid, bool)
            or not isinstance(pid, int)
            or pid <= 0
            or not isinstance(token, str)
        ):
            return {}, None
        status_pid = status.get("worker_pid")
        if status_pid is not None and status_pid != pid:
            return {}, None
        if goalflight_compat.is_linux():
            valid_token = bool(
                re.fullmatch(
                    r"linux:[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}:[1-9][0-9]*",
                    token,
                )
            )
        elif goalflight_compat.is_macos():
            match = re.fullmatch(r"darwin:([1-9][0-9]*):([0-9]+)", token)
            valid_token = bool(match and int(match.group(2)) < 1_000_000)
        elif goalflight_compat.is_windows():
            valid_token = bool(re.fullmatch(r"windows:[1-9][0-9]*", token))
        else:
            valid_token = False
        if not valid_token:
            return {}, None
        record = {"worker_pid": pid, "worker_identity": identity}
    elif goalflight_ledger.record_is_unreadable(record):
        return {}, None
    else:
        record = dict(record)
        ledger_state = record.get("state")
        ledger_terminal_state = record.get("terminal_state")
        status_path = record.get("status_path")
        if status_path:
            try:
                status = json.loads(Path(status_path).read_text(encoding="utf-8"))
            except FileNotFoundError:
                pass
            except (OSError, ValueError):
                return record, None
            else:
                if not isinstance(status, dict) or status.get("dispatch_id") != dispatch_id:
                    return record, None
    if status:
        for key in ("state", "worker_pid", "wrapper_pid", "lock_holder"):
            if status.get(key) is not None:
                if key == "state" and status[key] != "cancelled" and goalflight_ledger.terminal_state_for(status[key]) == "unknown":
                    continue
                record[key] = status[key]
        if status.get("worker_pgid") is not None and record.get("worker_pgid") is None:
            record["worker_pgid"] = status["worker_pgid"]
        # Watchers publish the current process snapshot (empty after exit, or
        # a reused PID). Only the launch generation can prove this worker dead.
        expected = status.get("expected_worker_identity") or record.get("worker_identity")
        if expected:
            record["worker_identity"] = expected
        elif status.get("worker_identity"):
            record["worker_identity"] = status["worker_identity"]
    identity = record.get("worker_identity") or {}
    if not isinstance(identity, dict):
        return record, _holder_effective_liveness(record, None)
    pid = record.get("worker_pid")
    token = identity.get("start_token")
    if not isinstance(pid, int) or isinstance(pid, bool) or pid <= 0 or not token:
        return record, _holder_effective_liveness(record, None)
    if identity.get("pid", pid) != pid:
        return record, _holder_effective_liveness(record, None)
    live = goalflight_compat.process_identity_matches(pid, token)
    if live is False:
        _preserve_terminal_ledger_when_exited(
            record, ledger_state, ledger_terminal_state
        )
    return record, _holder_effective_liveness(record, live)


def _process_cwd_snapshot(
    *, timeout_s: float, deadline: float | None = None,
) -> list[tuple[int, str]] | None:
    """Return one complete host-wide lsof cwd snapshot, or None if unknown."""
    return _read_process_cwds(
        ["lsof", "-nP", "-d", "cwd", "-Fpfn"],
        timeout_s=timeout_s, deadline=deadline,
    )


def _native_process_cwd_snapshot(
    *,
    timeout_s: float,
    deadline: float | None = None,
    tolerate_unreadable: bool = False,
    all_pids: bool = False,
) -> list[tuple[int, str]] | None:
    """Read process cwd paths through Darwin libproc; None means unknown.

    ``tolerate_unreadable`` is reserved for owner-directed seat expiry, whose
    census intentionally ignores processes libproc will not disclose.
    ``all_pids`` uses the host-wide process list for the same retirement check.
    """
    if sys.platform != "darwin":
        return None
    census_deadline = min(
        deadline if deadline is not None else time.monotonic() + timeout_s,
        time.monotonic() + timeout_s,
    )
    try:
        class VInfoStat(ctypes.Structure):
            _fields_ = [
                ("dev", ctypes.c_uint32), ("mode", ctypes.c_uint16),
                ("nlink", ctypes.c_uint16), ("ino", ctypes.c_uint64),
                ("uid", ctypes.c_uint32), ("gid", ctypes.c_uint32),
                ("atime", ctypes.c_int64), ("atimensec", ctypes.c_int64),
                ("mtime", ctypes.c_int64), ("mtimensec", ctypes.c_int64),
                ("ctime", ctypes.c_int64), ("ctimensec", ctypes.c_int64),
                ("birthtime", ctypes.c_int64), ("birthtimensec", ctypes.c_int64),
                ("size", ctypes.c_int64), ("blocks", ctypes.c_int64),
                ("blksize", ctypes.c_int32), ("flags", ctypes.c_uint32),
                ("generation", ctypes.c_uint32), ("rdev", ctypes.c_uint32),
                ("qspare1", ctypes.c_int64), ("qspare2", ctypes.c_int64),
            ]

        class VnodeInfo(ctypes.Structure):
            _fields_ = [
                ("stat", VInfoStat), ("vnode_type", ctypes.c_int),
                ("padding", ctypes.c_int), ("fsid", ctypes.c_int32 * 2),
            ]

        class VnodeInfoPath(ctypes.Structure):
            _fields_ = [("info", VnodeInfo), ("path", ctypes.c_char * 1024)]

        class ProcVnodePathInfo(ctypes.Structure):
            _fields_ = [("cwd", VnodeInfoPath), ("root", VnodeInfoPath)]

        libproc = ctypes.CDLL("/usr/lib/libproc.dylib", use_errno=True)
        libproc.proc_listpids.argtypes = [
            ctypes.c_uint32, ctypes.c_uint32, ctypes.c_void_p, ctypes.c_int,
        ]
        libproc.proc_listpids.restype = ctypes.c_int
        if all_pids:
            libproc.proc_listallpids.argtypes = [ctypes.c_void_p, ctypes.c_int]
            libproc.proc_listallpids.restype = ctypes.c_int
        libproc.proc_pidinfo.argtypes = [
            ctypes.c_int, ctypes.c_int, ctypes.c_uint64,
            ctypes.c_void_p, ctypes.c_int,
        ]
        libproc.proc_pidinfo.restype = ctypes.c_int

        if all_pids:
            capacity = max(1024, libproc.proc_listallpids(None, 0) * 2)
            while True:
                if time.monotonic() >= census_deadline:
                    return None
                pids = (ctypes.c_int * capacity)()
                pid_count = libproc.proc_listallpids(pids, ctypes.sizeof(pids))
                if pid_count <= 0:
                    return None
                if pid_count < capacity:
                    break
                capacity *= 2
                if capacity > 131072:
                    return None
        else:
            capacity = 1024
            while True:
                if time.monotonic() >= census_deadline:
                    return None
                pids = (ctypes.c_int * capacity)()
                pid_bytes = libproc.proc_listpids(
                    4, os.getuid(), pids, ctypes.sizeof(pids)
                )
                if pid_bytes <= 0:
                    return None
                if pid_bytes < ctypes.sizeof(pids):
                    break
                capacity *= 2
                if capacity > 131072:
                    return None
            if pid_bytes % ctypes.sizeof(ctypes.c_int):
                return None
            pid_count = pid_bytes // ctypes.sizeof(ctypes.c_int)

        expected_bytes = ctypes.sizeof(ProcVnodePathInfo)
        rows: list[tuple[int, str]] = []
        for index in range(pid_count):
            if time.monotonic() >= census_deadline:
                return None
            pid = int(pids[index])
            if pid <= 0:
                continue
            path_info = ProcVnodePathInfo()
            ctypes.set_errno(0)
            read_bytes = libproc.proc_pidinfo(
                pid, 9, 0, ctypes.byref(path_info), expected_bytes
            )
            if read_bytes != expected_bytes:
                # A process that exited after enumeration cannot still be in a
                # checkout; all other incomplete rows make the census unknown.
                if tolerate_unreadable or ctypes.get_errno() == errno.ESRCH:
                    continue
                return None
            raw_cwd = bytes(path_info.cwd.path).split(b"\0", 1)[0]
            if not raw_cwd:
                if tolerate_unreadable:
                    continue
                return None
            rows.append((pid, os.fsdecode(raw_cwd)))
        return rows
    except (AttributeError, OSError, OverflowError, TypeError, ValueError):
        return None


def _read_only_repair_cwd_snapshot(
    *, timeout_s: float, deadline: float, worktree_path: Path | None = None,
) -> list[tuple[int, str]] | None:
    """Use lsof for a general census and libproc for a single-seat check."""
    if worktree_path is None:
        snapshot = _process_cwd_snapshot(timeout_s=timeout_s, deadline=deadline)
    else:
        snapshot = _seat_cwd_snapshot(
            worktree_path, timeout_s=timeout_s, deadline=deadline
        )
    if snapshot is not None or (
        worktree_path is not None and sys.platform == "darwin"
    ):
        return snapshot
    return _native_process_cwd_snapshot(timeout_s=timeout_s, deadline=deadline)


def _seat_cwd_snapshot(
    worktree_path: Path,
    *,
    timeout_s: float = PROCESS_CWD_SNAPSHOT_TIMEOUT_S,
    deadline: float | None = None,
) -> list[tuple[int, str]] | None:
    """One host-wide libproc cwd snapshot; callers match seat path prefixes."""
    if sys.platform == "darwin":
        # The baseline unprivileged `lsof -d cwd +D` census on the configured
        # Studio exposed only the caller UID, so keep the equivalent UID scope.
        return _native_process_cwd_snapshot(
            timeout_s=timeout_s, deadline=deadline,
        )
    return _process_cwd_snapshot(timeout_s=timeout_s, deadline=deadline)


def _validate_seat_cwd_at_claim(
    worktree_path: Path,
    *,
    holder_dispatch_id: str | None = None,
    end_orphaned_ssh_muxes: bool = False,
) -> None:
    snapshot = _seat_cwd_snapshot(worktree_path)
    occupied = _process_cwd_under_seat(snapshot, worktree_path)
    if (
        occupied is True
        and end_orphaned_ssh_muxes
        and holder_dispatch_id
    ):
        occupants = _seat_cwd_occupant_pids(snapshot, worktree_path)
        if occupants and _reclaim_dead_holder_ssh_muxes(
            worktree_path, holder_dispatch_id, occupants
        ):
            return
    if occupied is not False:
        reason = "worker_cwd_live" if occupied else "worker_cwd_unknown"
        detail = (
            _cwd_live_process_detail(snapshot, worktree_path)
            if occupied is True else ""
        )
        raise WorktreeSeatUnavailable(
            f"worktree {worktree_path.name} retained ({reason}{detail}) at claim",
            seat_name=worktree_path.name, reason=reason,
        )


def _read_process_cwds(
    command: list[str], *, timeout_s: float,
    deadline: float | None = None,
) -> list[tuple[int, str]] | None:
    _PROCESS_CWD_SNAPSHOT_DIAGNOSTIC.failure_reason = None

    def unknown(reason: str) -> None:
        _PROCESS_CWD_SNAPSHOT_DIAGNOSTIC.failure_reason = reason
        return None

    try:
        result = goalflight_subprocess.run_with_deadline(
            command,
            capture_output=True,
            text=True,
            timeout=timeout_s,
            deadline=deadline,
            check=False,
        )
    except subprocess.TimeoutExpired:
        return unknown("census_timeout")
    except (OSError, UnicodeError):
        return unknown("census_execution")

    stdout = result.stdout or ""
    if result.returncode != 0:
        return unknown("census_rc")
    if not goalflight_subprocess.lsof_stderr_is_mount_stat_warnings_only(result.stderr or ""):
        return unknown("census_stderr")
    if not stdout or not stdout.endswith("\n"):
        return unknown("census_parse")

    rows: list[tuple[int, str]] = []
    pending_pid: int | None = None
    pending_cwd_fd = False
    for line in stdout.splitlines():
        if line.startswith("p") and line[1:].isdigit():
            if pending_pid is not None:
                return unknown("census_parse")
            pending_pid = int(line[1:])
            if pending_pid <= 0:
                return unknown("census_parse")
        elif line == "fcwd" and pending_pid is not None and not pending_cwd_fd:
            pending_cwd_fd = True
        elif line.startswith("n") and pending_pid is not None and pending_cwd_fd:
            path = line[1:]
            if not path:
                return unknown("census_parse")
            if path.endswith(" (deleted)"):
                path = path[: -len(" (deleted)")]
            rows.append((pending_pid, path))
            pending_pid = None
            pending_cwd_fd = False
        else:
            return unknown("census_parse")
    if pending_pid is not None or pending_cwd_fd:
        return unknown("census_parse")
    if not rows:
        return unknown("census_parse")
    return rows


def _cwd_pid_liveness(pid: int) -> bool | None:
    """Whether ``pid`` is a live non-zombie process. None means unknown."""
    if isinstance(pid, bool) or not isinstance(pid, int) or pid <= 0:
        return False
    if goalflight_compat.pid_is_zombie(pid) is True:
        return False
    try:
        os.getpgid(pid)
    except ProcessLookupError:
        return False
    except OSError:
        return None
    return True


def _seat_cwd_occupant_pids(
    snapshot: list[tuple[int, str]] | None,
    worktree_path: Path,
) -> list[int] | None:
    """Live pids whose cwd is inside the seat. None means the census is unknown."""
    if snapshot is None:
        return None
    try:
        seat_path = os.path.realpath(worktree_path)
        pids: list[int] = []
        for pid, raw_cwd in snapshot:
            if not raw_cwd:
                return None
            process_cwd = os.path.realpath(raw_cwd)
            try:
                if os.path.commonpath((seat_path, process_cwd)) != seat_path:
                    continue
            except ValueError:
                continue
            liveness = _cwd_pid_liveness(pid)
            if liveness is None:
                return None
            if liveness and pid not in pids:
                pids.append(pid)
        return pids
    except (OSError, RuntimeError, ValueError):
        return None


def _process_cwd_under_seat(
    snapshot: list[tuple[int, str]] | None,
    worktree_path: Path,
) -> bool | None:
    """Return whether a live process cwd is in this seat; None means unknown."""
    occupants = _seat_cwd_occupant_pids(snapshot, worktree_path)
    if occupants is None:
        return None
    return bool(occupants)


def _seat_retirement_git(
    cwd: Path,
    *args: str,
    env: dict[str, str] | None = None,
    input_text: str | None = None,
    timeout: float = 600.0,
    deadline: float | None = None,
) -> subprocess.CompletedProcess[str]:
    if deadline is not None:
        timeout = min(timeout, deadline - time.monotonic())
    if timeout <= 0:
        raise subprocess.TimeoutExpired(["git", *args], timeout)
    command_env = os.environ.copy() if env is None else env
    if env is None:
        command_env.pop("GIT_INDEX_FILE", None)
    return subprocess.run(
        ["git", "-C", str(cwd), "-c", "core.fsmonitor=false", *args],
        capture_output=True,
        text=True,
        errors="surrogateescape",
        input=input_text,
        env=command_env,
        timeout=timeout,
        check=False,
    )


def _pin_seat_for_expiry(
    repo: Path,
    seat: Path,
    stamp: str,
    *,
    deadline: float | None = None,
) -> tuple[dict[str, object] | None, str | None]:
    def run(
        cwd: Path, *args: str, env: dict[str, str] | None = None,
        input_text: str | None = None,
    ):
        return _seat_retirement_git(
            cwd, *args, env=env, input_text=input_text, deadline=deadline,
        )

    def checked(result: subprocess.CompletedProcess[str], label: str):
        if result.returncode != 0:
            raise RuntimeError(f"{label}: {result.stderr.strip()[:200]}")
        return result

    try:
        head = checked(
            run(seat, "rev-parse", "--verify", "HEAD"), "no HEAD"
        ).stdout.strip()
        index_path = Path(checked(
            run(
                seat,
                "rev-parse",
                "--path-format=absolute",
                "--git-path",
                "index",
            ),
            "index path failed",
        ).stdout.strip())
        with tempfile.TemporaryDirectory(prefix="goalflight-expiry-index-") as temp_dir:
            index_copy = Path(temp_dir) / "index"
            shutil.copyfile(index_path, index_copy)
            index_env = os.environ.copy()
            index_env["GIT_INDEX_FILE"] = str(index_copy)

            def temp_index_git(*args: str, input_text: str | None = None):
                return run(
                    seat, "-c", "core.splitIndex=false", *args,
                    env=index_env, input_text=input_text,
                )

            index_tree = checked(
                temp_index_git("write-tree"),
                "index write-tree failed",
            ).stdout.strip()
            # The copy retains force-added files and index flags. Clear
            # assume-unchanged so add records edits to those files as well.
            entries = checked(
                temp_index_git("ls-files", "-v", "-z"), "index listing failed",
            ).stdout.split("\0")
            assumed = "".join(entry[2:] + "\0" for entry in entries if entry[:1].islower())
            if assumed:
                checked(
                    temp_index_git(
                        "update-index", "--no-assume-unchanged", "-z", "--stdin",
                        input_text=assumed,
                    ),
                    "clearing assume-unchanged failed",
                )
            checked(temp_index_git("add", "-A", "."), "snapshot add failed")
            tree = checked(temp_index_git("write-tree"), "write-tree failed").stdout.strip()
        env = os.environ.copy()
        env.update(
            GIT_AUTHOR_NAME="goal-flight",
            GIT_AUTHOR_EMAIL="goal-flight@localhost",
            GIT_COMMITTER_NAME="goal-flight",
            GIT_COMMITTER_EMAIL="goal-flight@localhost",
        )
        index_commit = checked(
            run(
                seat,
                "commit-tree",
                index_tree,
                "-p",
                head,
                "-m",
                f"retired seat {seat.name} index",
                env=env,
            ),
            "index commit failed",
        ).stdout.strip()
        head_tree = checked(
            run(seat, "rev-parse", "HEAD^{tree}"), "HEAD tree failed"
        ).stdout.strip()
        dirty = tree != head_tree or index_tree != head_tree
        commit_result = run(
            seat,
            "commit-tree",
            tree,
            "-p",
            head,
            "-p",
            index_commit,
            "-m",
            f"retired seat {seat.name} snapshot (tracked changes + untracked; parent 2 = index)",
            env=env,
        )
        commit = checked(commit_result, "commit-tree failed").stdout.strip()

        ref = f"refs/keep/seat-retired/{seat.name}-{stamp}"
        checked(run(repo, "update-ref", ref, commit), "update-ref failed")
        return {
            "ref": ref,
            "commit": commit,
            "dirty": dirty,
        }, None
    except (OSError, RuntimeError, subprocess.SubprocessError) as exc:
        return None, f"snapshot failed: {exc}"


def _ignored_content_bytes(
    seat: Path, *, deadline: float | None = None
) -> int:
    result = _seat_retirement_git(
        seat,
        "ls-files",
        "--others",
        "--ignored",
        "--exclude-standard",
        "-z",
        deadline=deadline,
    )
    if result.returncode != 0:
        raise RuntimeError(result.stderr.strip()[:200] or "ignored-file listing failed")
    total = 0
    seen: set[str] = set()
    pending = [seat / relative for relative in result.stdout.split("\0") if relative]
    while pending:
        path = pending.pop()
        relative = os.fspath(path.relative_to(seat))
        if relative in seen:
            continue
        seen.add(relative)
        info = path.lstat()
        if stat.S_ISDIR(info.st_mode):
            with os.scandir(path) as entries:
                pending.extend(Path(entry.path) for entry in entries)
        elif stat.S_ISREG(info.st_mode) or stat.S_ISLNK(info.st_mode):
            total += info.st_size
    return total


def _expired_seat_live_cwd_pids(
    seat: Path, *, deadline: float | None = None
) -> list[int] | None:
    timeout_s = 30.0
    if deadline is not None:
        timeout_s = min(timeout_s, deadline - time.monotonic())
    if timeout_s <= 0:
        return None
    snapshot = _native_process_cwd_snapshot(
        timeout_s=timeout_s,
        deadline=deadline,
        tolerate_unreadable=True,
        all_pids=True,
    )
    if snapshot is None:
        return None
    seat_path = str(seat.resolve())
    return [
        pid for pid, cwd in snapshot
        if cwd == seat_path or cwd.startswith(seat_path + os.sep)
    ]


def retire_expired_pool_seats(
    project_roots: Sequence[str | Path],
    *,
    apply: bool = False,
    now: float | None = None,
    idle_hours: float | None = None,
    deadline: float | None = None,
) -> dict[str, object]:
    """Report or retire pool seats older than the configured hard-expiry age."""
    if idle_hours is not None and idle_hours < 0:
        raise ValueError("idle hours must be non-negative")
    age_limit_seconds = POOL_SEAT_RETIREMENT_AGE_SECONDS
    if idle_hours is not None:
        age_limit_seconds = min(age_limit_seconds, idle_hours * 60 * 60)
    current_time = time.time() if now is None else now
    stamp = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime(current_time))
    repositories: list[dict[str, object]] = []
    errors: list[str] = []
    report: dict[str, object] = {
        "apply": apply,
        "hours": age_limit_seconds / 3600,
        "repositories": repositories,
        "errors": errors,
    }
    for raw_repo in sorted({Path(path).resolve() for path in project_roots}, key=os.fspath):
        worktrees_root = raw_repo / "worktrees"
        summary = {
            "expired": 0,
            "retired": 0,
            "young": 0,
            "not_git": 0,
            "dirty_pinned": 0,
        }
        skips: list[dict[str, object]] = []
        retired_seats: list[dict[str, object]] = []
        repository: dict[str, object] = {
            "repo": str(raw_repo),
            "summary": summary,
            "skips": skips,
            "retired_seats": retired_seats,
        }
        repositories.append(repository)

        try:
            if worktrees_root.is_symlink() or not worktrees_root.is_dir():
                continue
            seats = sorted(worktrees_root.iterdir(), key=lambda path: path.name)
        except OSError as exc:
            errors.append(f"{raw_repo}: cannot inspect worktree pool: {exc}")
            continue

        for seat in seats:
            if not is_captive_seat_name(seat.name) or seat.is_symlink() or not seat.is_dir():
                continue
            gitfile = seat / ".git"
            if not gitfile.is_file():
                summary["not_git"] += 1
                skips.append({"seat": seat.name, "reason": "no .git file"})
                continue

            try:
                gitdir_line = next(
                    line for line in gitfile.read_text(encoding="utf-8").splitlines()
                    if line.lower().startswith("gitdir:")
                )
                gitdir_value = gitdir_line.split(":", 1)[1].strip()
                if not gitdir_value:
                    raise ValueError("empty gitdir pointer")
                admin = Path(gitdir_value)
                if not admin.is_absolute():
                    admin = seat / admin
                admin = admin.resolve(strict=False)
            except (OSError, UnicodeError, StopIteration, ValueError) as exc:
                errors.append(f"{seat}: cannot resolve .git admin directory: {exc}")
                continue
            mtimes = []
            for path in (seat, admin, admin / "index", admin / "HEAD", admin / "logs" / "HEAD"):
                try:
                    mtimes.append(path.stat().st_mtime)
                except OSError:
                    pass
            if not mtimes:
                errors.append(f"{seat}: cannot determine seat activity age")
                continue
            age_seconds = current_time - max(mtimes)
            age_hours = age_seconds / 3600
            if age_seconds <= age_limit_seconds:
                summary["young"] += 1
                continue
            summary["expired"] += 1

            if not apply:
                live_pids = _expired_seat_live_cwd_pids(seat, deadline=deadline)
                if live_pids is None:
                    skips.append({"seat": seat.name, "reason": "libproc cwd census unavailable"})
                    continue
                if live_pids:
                    skips.append({"seat": seat.name, "reason": "live cwd", "pids": live_pids[:5]})
                    continue
                retired_seats.append({
                    "seat": seat.name,
                    "age_hours": round(age_hours, 1),
                    "action": "would-retire",
                })
                continue

            pinned, pin_error = _pin_seat_for_expiry(
                raw_repo, seat, stamp, deadline=deadline,
            )
            if pin_error is not None or pinned is None:
                skips.append({
                    "seat": seat.name,
                    "reason": pin_error or "snapshot failed",
                })
                continue

            try:
                ignored_bytes = _ignored_content_bytes(seat, deadline=deadline)
                ignored_bytes_error = None
            except (OSError, RuntimeError, subprocess.SubprocessError) as exc:
                ignored_bytes = None
                ignored_bytes_error = str(exc)

            try:
                occupancy_lock_path = worktree_path_lock_path(seat)
                common_dir = _git_common_dir(raw_repo, deadline=deadline)
            except (OSError, WorktreeSeatError, subprocess.SubprocessError) as exc:
                errors.append(f"{seat}: cannot locate occupancy registration: {exc}")
                occupancy_lock_path = common_dir = None

            live_pids = _expired_seat_live_cwd_pids(seat, deadline=deadline)
            if live_pids is None:
                skips.append({"seat": seat.name, "reason": "libproc cwd census unavailable"})
                continue
            if live_pids:
                skips.append({
                    "seat": seat.name,
                    "reason": "live cwd",
                    "pids": live_pids[:5],
                })
                continue

            removed = None
            remove_error = ""
            try:
                removed = _seat_retirement_git(
                    raw_repo,
                    "worktree",
                    "remove",
                    "--force",
                    "--force",
                    str(seat),
                    deadline=deadline,
                )
            except (OSError, WorktreeSeatError, subprocess.SubprocessError) as exc:
                remove_error = str(exc)
            else:
                remove_error = removed.stderr.strip()[:200]
            if removed is None or removed.returncode != 0:
                reason = remove_error or "git worktree remove failed"
                errors.append(f"{seat}: worktree removal failed: {reason}")
                continue

            summary["retired"] += 1
            summary["dirty_pinned"] += int(bool(pinned["dirty"]))
            retired_seats.append({
                "seat": seat.name,
                "age_hours": round(age_hours, 1),
                "action": "retired",
                "pin": pinned,
                "ignored_bytes": ignored_bytes,
                **({"ignored_bytes_error": ignored_bytes_error} if ignored_bytes_error else {}),
            })
            if occupancy_lock_path is not None:
                try:
                    _drop_occupancy_registration(
                        occupancy_lock_path, registry_root=common_dir, deadline=deadline,
                    )
                except (OSError, WorktreeSeatError) as exc:
                    errors.append(f"{seat}: occupancy lock cleanup failed: {exc}")
            try:
                lock_path = worktree_seat_lock_path(raw_repo, seat.name)
                lock_path.unlink(missing_ok=True)
                _drop_lock_registration(
                    lock_path,
                    registry_root=common_dir,
                    deadline=deadline,
                )
            except (OSError, WorktreeSeatError) as exc:
                reason = f"pool lock cleanup failed for {seat.name}: {exc}"
                errors.append(f"{raw_repo}: {reason}")

    return report


def _process_command_text(pid: int) -> str:
    """Display text for a refusal. Not used to choose a signal target."""
    argv = goalflight_compat.process_argv(pid)
    if not argv:
        return "unknown"
    text = shlex.join(argv).replace("\n", " ").replace("\r", " ")
    if len(text) > 300:
        text = text[:297] + "..."
    return text


def _cwd_live_process_detail(
    snapshot: list[tuple[int, str]] | None,
    worktree_path: Path,
) -> str:
    occupants = _seat_cwd_occupant_pids(snapshot, worktree_path)
    if not occupants:
        return ""
    parts = [
        f"pid={pid} command={_process_command_text(pid)}"
        for pid in occupants
    ]
    return ": " + "; ".join(parts)


def _validation_cwd_snapshot(
    worktree_path: Path,
    *,
    process_cwd_census: Callable[[], list[tuple[int, str]] | None] | None,
    deadline: float | None,
) -> list[tuple[int, str]] | None:
    try:
        if process_cwd_census is not None:
            return process_cwd_census()
        timeout_s = (
            READ_ONLY_GIT_TIMEOUT_S
            if deadline is None
            else _deadline_timeout(deadline)
        )
        return _process_cwd_snapshot(
            timeout_s=timeout_s if timeout_s is not None else 0.0,
            **({"deadline": deadline} if deadline is not None else {}),
        )
    except Exception:
        return None


def _validation_cwd_occupants(
    worktree_path: Path,
    *,
    process_cwd_census: Callable[[], list[tuple[int, str]] | None] | None,
    deadline: float | None,
) -> list[int] | None:
    return _seat_cwd_occupant_pids(
        _validation_cwd_snapshot(
            worktree_path,
            process_cwd_census=process_cwd_census,
            deadline=deadline,
        ),
        worktree_path,
    )


def _worker_cwd_live_detail(
    worktree_path: Path,
    *,
    process_cwd_census: Callable[[], list[tuple[int, str]] | None] | None,
    deadline: float | None,
) -> str:
    return _cwd_live_process_detail(
        _validation_cwd_snapshot(
            worktree_path,
            process_cwd_census=process_cwd_census,
            deadline=deadline,
        ),
        worktree_path,
    )


def _process_executable_path(pid: int) -> str | None:
    """Binary path from the kernel, not from the process command line."""
    if isinstance(pid, bool) or not isinstance(pid, int) or pid <= 0:
        return None
    if sys.platform.startswith("linux"):
        try:
            path = os.readlink(f"/proc/{pid}/exe")
        except OSError:
            return None
        suffix = " (deleted)"
        if path.endswith(suffix):
            path = path[: -len(suffix)]
        return path or None
    if sys.platform != "darwin":
        return None
    try:
        libproc = ctypes.CDLL("/usr/lib/libproc.dylib", use_errno=True)
        libproc.proc_pidpath.argtypes = [
            ctypes.c_int, ctypes.c_void_p, ctypes.c_uint32,
        ]
        libproc.proc_pidpath.restype = ctypes.c_int
        buffer = ctypes.create_string_buffer(4096)
        if libproc.proc_pidpath(pid, buffer, ctypes.sizeof(buffer)) <= 0:
            return None
        return os.fsdecode(buffer.value) or None
    except (AttributeError, OSError, TypeError, ValueError):
        return None


def _unix_socket_path_tokens(name: str) -> list[str]:
    if name.endswith(" (deleted)"):
        name = name[: -len(" (deleted)")]
    tokens: list[str] = []
    for part in name.split("->"):
        part = part.strip()
        if part.startswith("/") and all(char not in part for char in "\n\r\0"):
            tokens.append(part)
    return tokens


def _process_unix_socket_paths(pid: int) -> list[str] | None:
    """Filesystem paths of unix sockets held by ``pid``. None means unknown."""
    if isinstance(pid, bool) or not isinstance(pid, int) or pid <= 0:
        return None
    try:
        result = goalflight_subprocess.run_with_deadline(
            ["lsof", "-nP", "-a", "-p", str(pid), "-U", "-Fn"],
            capture_output=True,
            text=True,
            timeout=PROCESS_CWD_SNAPSHOT_TIMEOUT_S,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired):
        return None
    if result.returncode not in (0, 1):
        return None
    if not goalflight_subprocess.lsof_stderr_is_mount_stat_warnings_only(
        result.stderr or ""
    ):
        return None
    stdout = result.stdout or ""
    if result.returncode == 1 and not stdout.strip():
        return []
    paths: list[str] = []
    for line in stdout.splitlines():
        if not line:
            continue
        if line[0] in {"p", "f", "t", "c"}:
            continue
        if line[0] != "n":
            return None
        paths.extend(_unix_socket_path_tokens(line[1:]))
    return paths


def _path_strictly_under(root: Path, candidate: str) -> str | None:
    """Real path of ``candidate`` when it is strictly inside ``root``."""
    if not candidate.startswith("/") or any(char in candidate for char in "\n\r\0"):
        return None
    try:
        root_real = os.path.realpath(root)
        cand_real = os.path.realpath(candidate)
        if cand_real == root_real:
            return None
        if os.path.commonpath((root_real, cand_real)) != root_real:
            return None
    except (OSError, ValueError):
        return None
    return cand_real


def _select_ssh_mux_control_path(
    executable: str | None,
    socket_paths: list[str] | None,
    scratch_dir: Path,
) -> Path | None:
    """The one control socket under ``scratch_dir`` held by an ssh binary.

    ``socket_paths`` is none when the socket census failed. Zero or several
    sockets under the scratch directory are not a single identified mux.
    """
    if not executable or socket_paths is None:
        return None
    if Path(executable).name != "ssh":
        return None
    found: list[str] = []
    for raw in socket_paths:
        for token in _unix_socket_path_tokens(raw):
            resolved = _path_strictly_under(scratch_dir, token)
            if resolved is not None and resolved not in found:
                found.append(resolved)
    if len(found) != 1:
        return None
    return Path(found[0])


def _ssh_mux_control_path(pid: int, scratch_dir: Path) -> Path | None:
    executable = _process_executable_path(pid)
    if not executable or Path(executable).name != "ssh":
        return None
    return _select_ssh_mux_control_path(
        executable,
        _process_unix_socket_paths(pid),
        scratch_dir,
    )


def _ssh_control_exit(control_path: Path) -> None:
    """Ask the mux on ``control_path`` to exit. This does not signal a pid."""
    path = os.fspath(control_path)
    if not path.startswith("/") or any(char in path for char in "\n\r\0"):
        return
    option = "-oControlPath=" + path.replace("%", "%%")
    try:
        goalflight_subprocess.run_with_deadline(
            [
                "ssh",
                "-oBatchMode=yes",
                "-oControlMaster=no",
                "-oControlPersist=no",
                "-oConnectTimeout=5",
                "-O",
                "exit",
                option,
                "goalflight-mux-exit",
            ],
            capture_output=True,
            text=True,
            timeout=10,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired):
        return


def _term_verified_pid(pid: int, start_token: str) -> bool:
    """SIGTERM one pid after its start token still matches. Never a process group."""
    if isinstance(pid, bool) or not isinstance(pid, int) or pid <= 1:
        return False
    if goalflight_compat.process_identity_matches(pid, start_token) is not True:
        return False
    try:
        os.kill(pid, signal.SIGTERM)
    except OSError:
        return False
    return True


def _fresh_seat_cwd_is_clear(
    worktree_path: Path,
    *,
    deadline: float | None = None,
) -> bool:
    confirm_deadline = time.monotonic() + SSH_MUX_EXIT_CONFIRM_S
    if deadline is not None:
        confirm_deadline = min(confirm_deadline, deadline)
    while True:
        if _process_cwd_under_seat(
            _seat_cwd_snapshot(worktree_path, deadline=deadline), worktree_path
        ) is False:
            return True
        remaining = confirm_deadline - time.monotonic()
        if remaining <= 0:
            return False
        time.sleep(min(0.05, remaining))


def _reclaim_dead_holder_ssh_muxes(
    worktree_path: Path,
    holder_dispatch_id: str,
    occupants: list[int],
    *,
    deadline: float | None = None,
) -> bool:
    """End ssh muxes pinning a dead holder's seat.

    Occupants already have their cwd inside the seat. A mux is identified by
    that cwd plus the control socket the process holds under the holder's
    scratch directory. A command-line search never selects a signal target.
    ``ssh -O exit`` runs before any signal, and the signal goes only to a pid
    whose start token still matches. Returns true only when a fresh cwd census
    shows the seat clear.
    """
    holder = str(holder_dispatch_id or "").strip()
    if not holder or not occupants:
        return False
    if deadline is not None and time.monotonic() >= deadline:
        return False
    scratch = goalflight_dispatch_paths.worker_scratch_dir(holder)
    targets: list[tuple[int, str, Path]] = []
    for pid in occupants:
        if isinstance(pid, bool) or not isinstance(pid, int) or pid <= 1:
            return False
        control = _ssh_mux_control_path(pid, scratch)
        if control is None:
            return False
        identity = goalflight_compat.process_start_identity(pid)
        token = identity.get("start_token") if isinstance(identity, dict) else None
        if (
            not isinstance(identity, dict)
            or identity.get("pid") != pid
            or not isinstance(token, str)
            or not token
        ):
            return False
        targets.append((pid, token, control))
    for pid, token, control in targets:
        if deadline is not None and time.monotonic() >= deadline:
            break
        if goalflight_compat.process_identity_matches(pid, token) is not True:
            break
        current = _ssh_mux_control_path(pid, scratch)
        if current is None or os.path.realpath(current) != os.path.realpath(control):
            break
        _ssh_control_exit(current)
        if goalflight_compat.process_identity_matches(pid, token) is True:
            _term_verified_pid(pid, token)
    return _fresh_seat_cwd_is_clear(worktree_path, deadline=deadline)


def _holder_state_is_real_terminal(state: object) -> bool:
    """True for ledger terminals. ``watcher_stopped`` stays non-terminal."""
    if state in (None, ""):
        return False
    if state == "cancelled":
        return True
    terminal = goalflight_ledger.terminal_state_for(state)
    return terminal not in {"", "unknown", "watcher_stopped"}


def _preserve_terminal_ledger_when_exited(
    record: dict,
    ledger_state: object,
    ledger_terminal_state: object,
) -> None:
    """Keep a terminal ledger row when a stale sidecar says otherwise.

    Status heartbeats overlay ``state``. ``watcher_stopped`` is not terminal
    for seat admission, so that overlay hides a row finish or reconciliation
    already closed. Callers use this only after identity is proven exited.
    """
    if _holder_state_is_real_terminal(record.get("state")):
        return
    if _holder_state_is_real_terminal(ledger_state):
        record["state"] = ledger_state
    elif _holder_state_is_real_terminal(ledger_terminal_state):
        record["state"] = ledger_terminal_state
    else:
        return
    if ledger_terminal_state not in (None, ""):
        record["terminal_state"] = ledger_terminal_state


def _holder_record_is_terminal(record: dict) -> bool:
    if record.get("_holder_source") == "journal":
        return record.get("journal_state") in {
            goalflight_journal.ATTEMPT_TERMINAL,
            goalflight_journal.ATTEMPT_ABANDONED,
            "boot_orphaned",
        }
    state = str(record.get("state") or "")
    terminal = goalflight_ledger.terminal_state_for(
        state, record.get("reason") or record.get("error")
    )
    return state == "cancelled" or terminal not in {"", "unknown", "watcher_stopped"}


def _holder_effective_liveness(record: dict, live: bool | None) -> bool | None:
    """Treat explicit terminal proof of an absent worker as proven death."""
    if (
        live is None
        and _holder_record_is_terminal(record)
        and (
            record.get("worker_still_alive") is False
            or goalflight_ledger.prelaunch_without_worker_evidence(record)
        )
    ):
        return False
    return live


def _holder_is_terminal(
    dispatch_id: str,
    *,
    project_root: Path | None = None,
    lock_metadata: dict | None = None,
    journal_state_cache: dict[str, str] | None = None,
) -> bool:
    """Return true when the terminal holder is safe to classify as reclaimed."""
    record, live = _holder_record(
        dispatch_id,
        project_root=project_root,
        lock_metadata=lock_metadata,
        journal_state_cache=journal_state_cache,
    )
    if not record or not _holder_record_is_terminal(record):
        return False
    if isinstance(lock_metadata, dict) and lock_metadata.get("dispatch_id") == dispatch_id:
        lock_live = _lock_identity_liveness(lock_metadata)
        if live is True or lock_live is True:
            return False
        if live is None or lock_live is None:
            return False
        live = False
    return live is False


def _holder_description(
    name: str,
    metadata: dict,
    *,
    project_root: Path | None = None,
    journal_state_cache: dict[str, str] | None = None,
    probe_journal: bool = True,
    deadline: float | None = None,
) -> str:
    dispatch_id = str(metadata.get("dispatch_id") or "unknown-dispatch")
    if Path(name).is_absolute() and Path(name).is_dir():
        branch = _git_proc(
            Path(name),
            "rev-parse",
            "--abbrev-ref",
            "HEAD",
            timeout=_deadline_timeout(deadline),
            deadline=deadline,
        )
        if branch is not None and branch.returncode == 0:
            for prefix in (WORKTREE_BRANCH_PREFIX, SEAT_BRANCH_PREFIX):
                if branch.stdout.strip().startswith(prefix + "/"):
                    branch_id = branch.stdout.strip()[len(prefix) + 1:]
                    if branch_id != dispatch_id:
                        return (
                            _holder_description(
                                Path(name).name,
                                {"dispatch_id": branch_id},
                                project_root=project_root,
                                journal_state_cache=journal_state_cache,
                                probe_journal=probe_journal,
                                deadline=deadline,
                            )
                            + " / lock holder: "
                            + _holder_description(
                                Path(name).name,
                                metadata,
                                project_root=project_root,
                                journal_state_cache=journal_state_cache,
                                probe_journal=probe_journal,
                                deadline=deadline,
                            )
                        )
                    break
    record, live = _holder_record(
        dispatch_id,
        project_root=project_root,
        lock_metadata=metadata,
        journal_state_cache=journal_state_cache,
        probe_journal=probe_journal,
    )
    if record.get("_holder_source") == "journal":
        journal_state = str(record.get("journal_state") or "unreadable")
        lock_pid_status = record.get("_lock_pid_status") or "unknown"
        return (
            f"{Path(name).name}={dispatch_id} "
            f"controller={record.get('controller_label') or 'unknown'} "
            f"state={record.get('state') or 'unknown'} "
            f"journal={journal_state} lock_pid={lock_pid_status}"
        )
    detail = (
        f"{Path(name).name}={dispatch_id} "
        f"controller={record.get('controller_label') or 'unknown'} "
        f"state={record.get('state') or 'unknown'}"
    )
    if live is True:
        detail += f" worker_pid={record['worker_pid']}"
    elif live is False:
        detail += " worker exited"
    elif record.get("prelaunch_failure") is True:
        detail += " worker never launched"
    else:
        detail += " worker identity unknown"
    if record.get("wrapper_pid"):
        detail += f" wrapper_pid={record['wrapper_pid']}"
    return detail


def _free_seat_holder_evidence(
    record: dict, live: bool | None, lock_metadata: dict | None
) -> str | None:
    """Under the acquired seat flock, return the evidence still needed."""
    if _lock_identity_liveness(lock_metadata) is True:
        return "recorded lock PID/start token still matches"
    if record.get("_journal_worker_identity_live", live) is True:
        return "recorded worker PID/start token still matches"
    identity = record.get("_journal_worker_identity") or record.get("worker_identity")
    if not isinstance(identity, dict) or not identity.get("start_token"):
        return "missing proof of worker PID/start-token exit"
    # Journal and older records can store the launch PID only in the identity.
    worker_record = {
        "worker_identity": identity,
        "worker_pid": (
            record["worker_pid"] if record.get("worker_pid") is not None
            else identity.get("pid")
        ),
        "worker_pgid": record.get("worker_pgid"),
    }
    pgid = goalflight_ledger._recorded_worker_pgid(worker_record)
    if pgid is None:
        return "missing recorded worker PGID"
    if goalflight_ledger.proven_worker_exited(worker_record):
        return None
    return f"worker PID/start-token exit or empty worker PGID {pgid} could not be verified"


def _holder_validation_reason(
    worktree_path: Path,
    record: dict,
    live: bool | None,
    *,
    process_cwd_census: Callable[[], list[tuple[int, str]] | None] | None = None,
    require_census_for_prelaunch: bool = False,
    allow_proven_dead_nonterminal: bool = False,
    allow_missing_worker_identity: bool = False,
    worker_exit_proven: bool = False,
    deadline: float | None = None,
) -> str | None:
    """Apply the shared terminal, identity, and cwd-retention rule."""
    if live is True:
        return "identity_live"
    if (
        live is None
        and str(record.get("_journal_state") or record.get("journal_state") or "")
        == "boot_orphaned"
    ):
        return "boot_orphaned_identity_probe_unknown"
    terminal = _holder_record_is_terminal(record)
    proven_dead = proven_dead_owner(
        dispatch_id=str(record.get("dispatch_id") or ""),
        lock_dispatch_id=record.get("_lock_dispatch_id"),
        journal_dispatch_id=record.get("_journal_dispatch_id"),
        lock_identity_live=record.get("_lock_identity_live"),
        journal_state=str(record.get("_journal_state") or record.get("journal_state") or ""),
        worker_identity_live=record.get("_journal_worker_identity_live"),
        lock_label=record.get("_lock_owner_label"),
        journal_label=record.get("_journal_owner_label"),
        allow_missing_worker_identity=allow_missing_worker_identity,
        lock_start_token=record.get("_lock_start_token"),
        lock_acquired_at=record.get("_lock_acquired_at"),
        worker_identity=record.get("_journal_worker_identity"),
    )
    if not terminal and not (allow_proven_dead_nonterminal and live is False and proven_dead):
        return "state_not_terminal"
    if (
        live is False
        and not (proven_dead or worker_exit_proven)
        and record.get("_holder_source") == "journal"
    ):
        return "identity_unknown"
    prelaunch_proof = goalflight_ledger.prelaunch_without_worker_evidence(record)
    if live is None and not prelaunch_proof:
        return "identity_unknown"
    if prelaunch_proof and not require_census_for_prelaunch:
        return None
    # A complete lsof census can fail transiently under host load. Retry once;
    # each probe already has the 30 second subprocess cap, so recovery stays
    # bounded at two probes and never treats unknown as clear.
    census_failures: list[str] = []
    snapshot: list[tuple[int, str]] | None = None
    for attempt in range(2):
        if deadline is not None and time.monotonic() >= deadline:
            census_failures.append("census_timeout")
            break
        _PROCESS_CWD_SNAPSHOT_DIAGNOSTIC.failure_reason = None
        try:
            if process_cwd_census is not None:
                snapshot = process_cwd_census()
            else:
                timeout_s = (
                    READ_ONLY_GIT_TIMEOUT_S
                    if deadline is None
                    else _deadline_timeout(deadline)
                )
                snapshot = _process_cwd_snapshot(
                    timeout_s=timeout_s,
                    **({"deadline": deadline} if deadline is not None else {}),
                )
        except Exception:
            snapshot = None
            _PROCESS_CWD_SNAPSHOT_DIAGNOSTIC.failure_reason = "census_execution"
        if snapshot is not None:
            break
        census_failures.append(
            getattr(_PROCESS_CWD_SNAPSHOT_DIAGNOSTIC, "failure_reason", None)
            or "census_unknown"
        )
        if attempt == 0 and (deadline is None or time.monotonic() < deadline):
            retry_delay = 0.05
            if deadline is not None:
                retry_delay = min(retry_delay, max(0.0, deadline - time.monotonic()))
            if retry_delay:
                time.sleep(retry_delay)
    has_live_cwd = _process_cwd_under_seat(snapshot, worktree_path)
    if has_live_cwd is True:
        return "worker_cwd_live"
    if has_live_cwd is None:
        details = ",".join(dict.fromkeys(census_failures)) or "cwd_check"
        return f"worker_cwd_unknown({details})"
    return None


def _validate_holder(
    worktree_path: Path,
    prior_dispatch_id: str,
    *,
    registered_branch: str | None = None,
    project_root: Path | None = None,
    lock_metadata: dict | None = None,
    journal_state_cache: dict[str, str] | None = None,
    probe_journal: bool = True,
    process_cwd_census: Callable[[], list[tuple[int, str]] | None] | None = None,
    require_census_for_prelaunch: bool = False,
    allow_proven_dead_nonterminal: bool = False,
    allow_missing_worker_identity: bool = False,
    deadline: float | None = None,
    end_orphaned_ssh_muxes: bool = False,
    dead_holder_takeovers: set[str] | None = None,
) -> str:
    """Existing branch names identify holders; directory labels never do."""
    metadata_dispatch_id = prior_dispatch_id
    presence = _path_presence(worktree_path)
    if presence == "unknown":
        raise WorktreeSeatUnavailable(
            f"worktree {worktree_path} could not be inspected; holder is unknown "
            "(identity_unknown)",
            seat_name=worktree_path.name,
            reason="identity_unknown",
        )
    if presence == "present":
        branch = registered_branch
        if branch is None:
            try:
                branch = _git(
                    worktree_path,
                    "rev-parse",
                    "--abbrev-ref",
                    "HEAD",
                    timeout=_deadline_timeout(deadline),
                    deadline=deadline,
                )
            except WorktreeSeatError as exc:
                if "git command timed out" not in str(exc):
                    raise
                raise WorktreeSeatUnavailable(
                    f"worktree {worktree_path} branch probe timed out "
                    "(branch_probe_timeout)",
                    seat_name=worktree_path.name,
                    reason="branch_probe_timeout",
                ) from exc
        if not branch:
            raise WorktreeSeatUnavailable(
                f"worktree {worktree_path} branch is unknown (identity_unknown)",
                seat_name=worktree_path.name,
                reason="identity_unknown",
            )
        for prefix in (WORKTREE_BRANCH_PREFIX, SEAT_BRANCH_PREFIX):
            if branch.startswith(prefix + "/"):
                prior_dispatch_id = branch[len(prefix) + 1:]
                break
    lock_dispatch_id = None
    if isinstance(lock_metadata, dict) and isinstance(
        lock_metadata.get("dispatch_id"), str
    ):
        lock_dispatch_id = lock_metadata["dispatch_id"].strip()
    holders = tuple(
        dict.fromkeys(
            holder
            for holder in (lock_dispatch_id, metadata_dispatch_id, prior_dispatch_id)
            if holder and holder != "unknown-dispatch"
        )
    )
    if not holders:
        raise WorktreeSeatUnavailable(
            f"worktree {worktree_path} has unknown ownership (identity_unknown)",
            seat_name=worktree_path.name,
            reason="identity_unknown",
        )
    for holder in holders:
        holder_metadata = (
            lock_metadata
            if isinstance(lock_metadata, dict)
            and lock_metadata.get("dispatch_id") == holder
            else None
        )
        if project_root is not None:
            terminalize_boot_orphaned_holder(project_root, holder)
            if journal_state_cache is not None:
                journal_state_cache.pop(holder, None)
        record, live = _holder_record(
            holder,
            project_root=project_root,
            lock_metadata=holder_metadata,
            journal_state_cache=journal_state_cache,
            probe_journal=probe_journal,
            allow_missing_worker_identity=allow_missing_worker_identity,
        )
        # Before worker attribution, the lock owner is the only liveness
        # evidence. Once a worker identity is recorded, use that identity so a
        # still-running controller cannot pin a seat after its worker exits.
        if (
            holder_metadata is not None
            and goalflight_ledger.prelaunch_without_worker_evidence(record)
            and any(
                record.get(key)
                for key in ("parent_dispatch_id", "worktree_reclaimed_dispatch_id")
            )
            and record.get("_holder_source") != "journal"
        ):
            lock_live = _lock_identity_liveness(holder_metadata)
            if lock_live is None:
                description = _holder_description(
                    worktree_path.name,
                    holder_metadata,
                    project_root=project_root,
                    journal_state_cache=journal_state_cache,
                    probe_journal=probe_journal,
                    deadline=deadline,
                )
                raise WorktreeSeatUnavailable(
                    f"{description}; retained (identity_unknown)",
                    seat_name=worktree_path.name,
                    current_holder=holder,
                    reason="identity_unknown",
                )
            if live is True or lock_live is True:
                live = True
            elif live is None:
                live = None
            else:
                live = False
        reason = _holder_validation_reason(
            worktree_path,
            record,
            live,
            process_cwd_census=process_cwd_census,
            require_census_for_prelaunch=require_census_for_prelaunch,
            allow_proven_dead_nonterminal=allow_proven_dead_nonterminal,
            allow_missing_worker_identity=allow_missing_worker_identity,
            deadline=deadline,
        )
        if reason == "identity_unknown" and dead_holder_takeovers is not None:
            missing = _free_seat_holder_evidence(record, live, holder_metadata)
            if missing is None:
                live = False
                reason = _holder_validation_reason(
                    worktree_path,
                    record,
                    live,
                    process_cwd_census=process_cwd_census,
                    require_census_for_prelaunch=require_census_for_prelaunch,
                    allow_missing_worker_identity=allow_missing_worker_identity,
                    worker_exit_proven=True,
                    deadline=deadline,
                )
                dead_holder_takeovers.add(holder)
            else:
                reason = f"identity_unknown[flock=free; {missing}]"
        if (
            reason == "worker_cwd_live"
            and end_orphaned_ssh_muxes
            and live is False
        ):
            occupants = _validation_cwd_occupants(
                worktree_path,
                process_cwd_census=process_cwd_census,
                deadline=deadline,
            )
            cleared = False
            if occupants:
                cleared = _reclaim_dead_holder_ssh_muxes(
                    worktree_path,
                    holder,
                    occupants,
                    deadline=deadline,
                )
            elif occupants == []:
                cleared = _fresh_seat_cwd_is_clear(
                    worktree_path, deadline=deadline,
                )
            if cleared:
                reason = None
        if reason is not None:
            description_metadata = (
                holder_metadata
                if holder_metadata is not None
                else {"dispatch_id": holder}
            )
            description = _holder_description(
                worktree_path.name,
                description_metadata,
                project_root=project_root,
                journal_state_cache=journal_state_cache,
                probe_journal=probe_journal,
                deadline=deadline,
            )
            detail = ""
            if reason == "worker_cwd_live":
                detail = _worker_cwd_live_detail(
                    worktree_path,
                    process_cwd_census=process_cwd_census,
                    deadline=deadline,
                )
            raise WorktreeSeatUnavailable(
                f"{description}; retained ({reason}{detail})",
                seat_name=worktree_path.name,
                current_holder=holder,
                reason=reason,
            )
    # The branch owner is the durable code line. The lock record identifies
    # the dispatch that actually occupied this seat for the reclaim attempt.
    return metadata_dispatch_id


def _attribute_prelaunch_seat_holder(
    worktree_path: Path,
    dispatch_id: str | None,
    *,
    project_root: Path | None = None,
    lock_metadata: dict | None = None,
    journal_state_cache: dict[str, str] | None = None,
) -> str | None:
    """Replace a never-launched child with the durable occupant it inherited."""
    if not dispatch_id:
        return None
    holder = dispatch_id
    seen: set[str] = set()
    while holder and holder not in seen:
        seen.add(holder)
        record, _live = _holder_record(
            holder,
            project_root=project_root,
            lock_metadata=lock_metadata,
            journal_state_cache=journal_state_cache,
            probe_journal=False,
        )
        if (
            not _holder_record_is_terminal(record)
            or not goalflight_ledger.prelaunch_without_worker_evidence(record)
        ):
            return holder
        recorded_path = record.get("worktree_path") or record.get("worker_cwd")
        if isinstance(recorded_path, str) and Path(recorded_path).resolve(
            strict=False
        ) != worktree_path.resolve(strict=False):
            return holder
        parent = next(
            (
                str(record.get(key) or "").strip()
                for key in ("parent_dispatch_id", "worktree_reclaimed_dispatch_id")
                if str(record.get(key) or "").strip() not in {"", holder}
            ),
            None,
        )
        if parent is None:
            break
        holder = parent
    return None


def _refnames(
    cwd: Path, *, timeout: float | None = None
) -> tuple[list[str] | None, str]:
    proc = _git_proc(
        cwd, "for-each-ref", "--format=%(refname)", timeout=timeout
    )
    if proc is None:
        return None, "git for-each-ref could not run"
    if proc.returncode != 0:
        detail = (proc.stderr or proc.stdout or "").strip() or f"exit {proc.returncode}"
        return None, detail
    return [line.strip() for line in proc.stdout.splitlines() if line.strip()], ""


def _rev_list_unique_commits(
    cwd: Path,
    *,
    start: str,
    base_commit: str,
    refs: list[str],
    moving_ref: str | None,
    oneline: bool = False,
    timeout: float | None = None,
) -> subprocess.CompletedProcess[str] | None:
    """Enumerate ``start`` minus the exact reset keep-set through stdin.

    The keep-set is every ref under ``refs/`` except ``moving_ref``, plus the
    reset base. ``--stdin`` keeps the unbounded ref list out of argv; unlike
    ``--all``, it does not add HEAD or another worktree's detached HEAD.
    """
    revisions = [start, "--not", base_commit]
    revisions.extend(ref for ref in refs if not moving_ref or ref != moving_ref)
    args = ["rev-list"]
    if oneline:
        args.append("--oneline")
    args.append("--stdin")
    return _git_proc(
        cwd,
        *args,
        input_text="\n".join(revisions) + "\n",
        timeout=timeout,
    )


def check_reset_preserves_commits(
    cwd: Path,
    *,
    start: str,
    base_commit: str,
    moving_ref: str | None,
    timeout: float | None = None,
) -> dict[str, str]:
    """YES if moving ``start`` to ``base_commit`` would not lose unique commits.

    ``moving_ref`` is the full refname that ``checkout -B`` / ``worktree add -B``
    will force-move. That ref is excluded from the keep-set. Detached HEAD
    passes ``moving_ref=None``: nothing currently names those commits.
    UNKNOWN retains — losing a commit is irreversible.
    """
    refs, err = _refnames(cwd, timeout=timeout)
    if refs is None:
        return _condition(
            UNKNOWN,
            f"cannot list refs ({err}); unique commits are unknown",
        )
    proc = _rev_list_unique_commits(
        cwd,
        start=start,
        base_commit=base_commit,
        refs=refs,
        moving_ref=moving_ref,
        oneline=True,
        timeout=timeout,
    )
    if proc is None:
        return _condition(
            UNKNOWN, "git rev-list could not run; unique commits are unknown"
        )
    if proc.returncode != 0:
        detail = (proc.stderr or proc.stdout or "").strip() or f"exit {proc.returncode}"
        return _condition(UNKNOWN, f"cannot enumerate unique commits ({detail})")
    lines = [line.strip() for line in proc.stdout.splitlines() if line.strip()]
    if not lines:
        return _condition(YES, "no unique commits would become unreachable")
    shown = ", ".join(lines[:8])
    extra = f" (+{len(lines) - 8} more)" if len(lines) > 8 else ""
    target = moving_ref or "detached HEAD"
    return _condition(
        NO,
        f"{target} has commits not reachable from the new base or any other ref; "
        f"reset would lose: {shown}{extra}",
    )


def check_seat_cleanliness(
    worktree_path: Path, *, timeout: float | None = None,
    deadline: float | None = None,
) -> dict[str, str]:
    """YES clean / NO dirty / UNKNOWN. Same three-state as worktree GC check_clean."""
    proc = _git_proc(
        worktree_path,
        "status",
        "--porcelain=v1",
        "-z",
        "--untracked-files=all",
        "--ignore-submodules=none",
        timeout=timeout,
        deadline=deadline,
    )
    if proc is None:
        return _condition(
            UNKNOWN, "git status could not run, so cleanliness is unknown"
        )
    if proc.returncode != 0:
        detail = (proc.stderr or proc.stdout or "").strip() or f"exit {proc.returncode}"
        return _condition(
            UNKNOWN, f"git status failed ({detail}), so cleanliness is unknown"
        )
    try:
        dirty = [record for record in _parse_porcelain_z(proc.stdout) if _status_is_product(record)]
    except WorktreeSeatResetRefused as exc:
        return _condition(UNKNOWN, str(exc))
    if dirty:
        return _condition(
            NO,
            f"worktree has uncommitted or untracked files ({len(dirty)} entries)",
        )
    return _condition(YES, "worktree is clean")


def pin_unique_commits(
    worktree_path: Path,
    *,
    base_commit: str,
    moving_ref: str | None,
    worktree_id: str,
    timeout: float | None = None,
) -> dict[str, str | None]:
    """Durably pin commits that a reset would otherwise make unreachable."""
    refs, err = _refnames(worktree_path, timeout=timeout)
    if refs is None:
        return {"verdict": UNKNOWN, "reason": f"cannot list refs ({err})", "keep_ref": None}
    head_proc = _git_proc(
        worktree_path, "rev-parse", "HEAD^{commit}", timeout=timeout
    )
    if head_proc is None or head_proc.returncode != 0:
        return {"verdict": UNKNOWN, "reason": "cannot resolve worktree HEAD", "keep_ref": None}
    head = head_proc.stdout.strip()
    unique = _rev_list_unique_commits(
        worktree_path,
        start=head,
        base_commit=base_commit,
        refs=refs,
        moving_ref=moving_ref,
        timeout=timeout,
    )
    if unique is None or unique.returncode != 0:
        return {
            "verdict": UNKNOWN,
            "reason": "cannot enumerate unique commits",
            "keep_ref": None,
        }
    if not [line for line in unique.stdout.splitlines() if line.strip()]:
        return {"verdict": YES, "reason": "no unique commits need pinning", "keep_ref": None}

    safe_id = re.sub(r"[^A-Za-z0-9._-]+", "-", str(worktree_id)).strip(".-") or "worktree"
    stamp = str(time.time_ns())
    keep_ref = f"refs/{KEEP_REF_PREFIX}/{stamp}-{safe_id}-{head[:12]}"
    updated = _git_proc(
        worktree_path,
        "update-ref",
        "--create-reflog",
        keep_ref,
        head,
        "",
        timeout=timeout,
    )
    if updated is None or updated.returncode != 0:
        return {
            "verdict": UNKNOWN,
            "reason": "cannot durably create keep ref",
            "keep_ref": None,
        }
    verified = _git_proc(
        worktree_path,
        "rev-parse",
        "--verify",
        f"{keep_ref}^{{commit}}",
        timeout=timeout,
    )
    if verified is None or verified.returncode != 0 or verified.stdout.strip() != head:
        return {
            "verdict": UNKNOWN,
            "reason": "keep ref did not verify after creation",
            "keep_ref": None,
        }
    return {
        "verdict": YES,
        "reason": f"unique commits pinned at {keep_ref}",
        "keep_ref": keep_ref,
    }


def _find_keep_ref_containing_commit(
    project_root: Path,
    commit: str,
    *,
    prefixes: tuple[str, ...],
    timeout: float | None = None,
    deadline: float | None = None,
) -> dict[str, str | None]:
    """Check named keep-ref candidates without a whole-namespace contains scan."""
    git_timeout = (
        _deadline_timeout(
            deadline,
            cap=timeout or READ_ONLY_GIT_TIMEOUT_S,
        )
        if timeout is not None or deadline is not None
        else None
    )
    proc = _git_proc(
        project_root,
        "for-each-ref",
        "--format=%(refname)",
        *prefixes,
        timeout=git_timeout,
        deadline=deadline,
    )
    if proc is None or proc.returncode != 0:
        detail = (
            (proc.stderr or proc.stdout).strip()
            if proc is not None
            else "git for-each-ref could not run"
        )
        return {
            "verdict": UNKNOWN,
            "reason": f"keep-ref reachability could not be checked ({detail})",
            "keep_ref": None,
        }
    keep_refs = [
        line.strip()
        for line in proc.stdout.splitlines()
        if line.strip().startswith(prefixes)
    ]
    for keep_ref in keep_refs:
        ancestor = _git_proc(
            project_root,
            "merge-base",
            "--is-ancestor",
            commit,
            keep_ref,
            timeout=git_timeout,
            deadline=deadline,
        )
        if ancestor is None or ancestor.returncode not in (0, 1):
            detail = (
                (ancestor.stderr or ancestor.stdout).strip()
                if ancestor is not None
                else "git merge-base could not run"
            )
            return {
                "verdict": UNKNOWN,
                "reason": f"keep-ref reachability could not be checked ({detail})",
                "keep_ref": None,
            }
        if ancestor.returncode == 0:
            return {
                "verdict": YES,
                "reason": f"commit is preserved by {keep_ref}",
                "keep_ref": keep_ref,
            }
    return {
        "verdict": NO,
        "reason": "commit is not reachable from a goal-flight keep ref",
        "keep_ref": None,
    }


def keep_ref_containing_commit(
    project_root: Path,
    commit: str,
    *,
    timeout: float | None = None,
    deadline: float | None = None,
) -> dict[str, str | None]:
    """Find a goal-flight keep ref that already preserves ``commit``."""
    return _find_keep_ref_containing_commit(
        project_root,
        commit,
        prefixes=("refs/goalflight/keep/", "refs/keep/", "refs/heads/keep/"),
        timeout=timeout or READ_ONLY_GIT_TIMEOUT_S,
        deadline=deadline,
    )


def _registered_worktree_head(
    project_root: Path,
    worktree_path: Path,
    *,
    timeout: float | None = None,
    deadline: float | None = None,
) -> str:
    """Resolve a worktree HEAD through Git's registration, not its checkout path."""
    registered = _git(
        project_root,
        "worktree",
        "list",
        "--porcelain",
        timeout=_deadline_timeout(deadline, cap=timeout or READ_ONLY_GIT_TIMEOUT_S),
        deadline=deadline,
    )
    selected_path = False
    registered_head: str | None = None
    for line in registered.splitlines():
        if line.startswith("worktree "):
            raw_path = Path(line[len("worktree ") :].strip())
            if not raw_path.is_absolute():
                raw_path = Path(project_root) / raw_path
            selected_path = _normalized_path(raw_path) == _normalized_path(worktree_path)
        elif selected_path and line.startswith("HEAD "):
            registered_head = line[len("HEAD ") :].strip()
            break
    if registered_head is None or not re.fullmatch(r"[0-9a-fA-F]{40,64}", registered_head):
        raise WorktreeSeatError(
            f"could not resolve worktree HEAD from registration for {worktree_path}"
        )
    return _git(
        project_root,
        "rev-parse",
        "--verify",
        f"{registered_head}^{{commit}}",
        timeout=_deadline_timeout(deadline, cap=timeout or READ_ONLY_GIT_TIMEOUT_S),
        deadline=deadline,
    )


def pin_worktree_head_before_remove(
    project_root: Path,
    worktree_path: str | Path,
    *,
    dispatch_id: str | None = None,
    timeout: float | None = None,
    deadline: float | None = None,
    hollow_seat: bool = False,
) -> tuple[str | None, str | None]:
    """Pin a detached worktree HEAD before its administrative entry is removed."""
    path = Path(worktree_path)
    try:
        if deadline is not None and time.monotonic() >= deadline:
            return None, "pin deadline expired before resolving checkout HEAD"
        marker = _worktree_seat_unusable_path(path)
        try:
            marker_info = marker.lstat()
        except FileNotFoundError:
            marker_info = None
        except OSError as exc:
            raise WorktreeSeatError(
                f"could not inspect unusable-seat marker {marker}: {exc}"
            ) from exc
        marked_unusable = marker_info is not None
        if marked_unusable:
            if not stat.S_ISREG(marker_info.st_mode):
                raise WorktreeSeatError(
                    f"unusable-seat marker is not a regular file: {marker}"
                )
        if hollow_seat:
            metadata_state, metadata_reason = "unusable", None
        else:
            metadata_state, metadata_reason = _worktree_git_metadata_state(
                path,
                timeout=_deadline_timeout(
                    deadline, cap=timeout or READ_ONLY_GIT_TIMEOUT_S
                ),
                deadline=deadline,
            )
        if metadata_state == "unknown":
            raise WorktreeSeatError(
                f"could not determine worktree Git state before pinning: "
                f"{metadata_reason or path}"
            )
        if marked_unusable or metadata_state == "unusable":
            head = _registered_worktree_head(
                project_root,
                path,
                timeout=timeout,
                deadline=deadline,
            )
        else:
            head = _git(
                path,
                "rev-parse",
                "HEAD^{commit}",
                timeout=_deadline_timeout(deadline, cap=timeout or READ_ONLY_GIT_TIMEOUT_S),
                deadline=deadline,
            )
        # The pin path needs three short Git calls after reachability: inspect
        # the unique ref, update-ref, and verify the result. Metadata probes
        # took 15-20 ms at load 35 on sample-kb s-24, so 10 s gives over 150x
        # combined margin for these calls on a loaded laptop. Reachability gets
        # the remaining caller budget minus that reserve; skip it when the
        # reserve won't fit.
        reachability_deadline = (
            deadline - PIN_RESERVE_S if deadline is not None else None
        )
        if (
            reachability_deadline is None
            or time.monotonic() < reachability_deadline
        ):
            existing = keep_ref_containing_commit(
                project_root,
                head,
                timeout=_deadline_timeout(
                    reachability_deadline,
                    cap=timeout or READ_ONLY_GIT_TIMEOUT_S,
                ),
                deadline=reachability_deadline,
            )
            if existing["verdict"] == YES:
                return str(existing["keep_ref"]), None

        safe_id = re.sub(
            r"[^A-Za-z0-9._-]+", "-", str(dispatch_id or "")
        ).strip(".-")
        stamp = str(time.time_ns())
        if safe_id:
            keep_ref = _keep_head_ref(project_root, safe_id, stamp, head)
        else:
            safe_path = re.sub(r"[^A-Za-z0-9._-]+", "-", path.name).strip(".-") or "worktree"
            keep_ref = f"refs/{KEEP_REF_PREFIX}/gc-{stamp}-{safe_path}-{head[:12]}"
        previous = _git_proc(
            project_root,
            "rev-parse",
            "--verify",
            "--quiet",
            f"{keep_ref}^{{commit}}",
            timeout=_deadline_timeout(deadline, cap=timeout or READ_ONLY_GIT_TIMEOUT_S),
            deadline=deadline,
        )
        if previous is None or previous.returncode not in (0, 1):
            return None, "cannot inspect dispatch keep ref before pinning"
        if previous.returncode == 0:
            if previous.stdout.strip() == head:
                return keep_ref, None
            return None, "cannot create unique dispatch keep ref"
        if deadline is not None and time.monotonic() >= deadline:
            return None, "pin deadline expired before creating keep ref"
        created = _git_proc(
            project_root,
            "update-ref",
            "--create-reflog",
            keep_ref,
            head,
            "",
            timeout=_deadline_timeout(deadline, cap=timeout or READ_ONLY_GIT_TIMEOUT_S),
            deadline=deadline,
        )
        if created is None or created.returncode != 0:
            # Another safe pin may have won the race after the reachability
            # check. Reuse it when possible; otherwise fail closed.
            existing = keep_ref_containing_commit(
                project_root,
                head,
                timeout=_deadline_timeout(deadline, cap=timeout or READ_ONLY_GIT_TIMEOUT_S),
                deadline=deadline,
            )
            if existing["verdict"] == YES:
                return str(existing["keep_ref"]), None
            return None, "cannot durably create keep ref"
        if deadline is not None and time.monotonic() >= deadline:
            return None, "pin deadline expired before verifying keep ref"
        if _git(
            project_root,
            "rev-parse",
            "--verify",
            f"{keep_ref}^{{commit}}",
            timeout=_deadline_timeout(deadline, cap=timeout or READ_ONLY_GIT_TIMEOUT_S),
            deadline=deadline,
        ) != head:
            return None, "keep ref did not verify after creation"
        return keep_ref, None
    except WorktreeSeatError as exc:
        return None, str(exc)


def _pin_existing_target_branch(
    cwd: Path,
    *,
    branch: str,
    base_commit: str,
    keep_id: str,
    deadline: float | None = None,
) -> str | None:
    """Pin an existing target branch before a forced checkout can move it."""
    target_ref = f"refs/heads/{branch}"
    deadline_kwargs = {"deadline": deadline} if deadline is not None else {}
    target = _git_proc(
        cwd,
        "rev-parse",
        "--verify",
        "--quiet",
        f"{target_ref}^{{commit}}",
        **deadline_kwargs,
    )
    if target is None or target.returncode not in (0, 1):
        raise WorktreeSeatResetRefused(
            f"cannot inspect target branch {branch}; refusing reset"
        )
    if target.returncode == 1:
        return None
    target_tip = target.stdout.strip()
    if not target_tip:
        raise WorktreeSeatResetRefused(
            f"target branch {branch} has no readable tip; refusing reset"
        )

    from_base = _git_proc(
        cwd,
        "merge-base",
        "--is-ancestor",
        target_tip,
        base_commit,
        **deadline_kwargs,
    )
    if from_base is None or from_base.returncode not in (0, 1):
        raise WorktreeSeatResetRefused(
            f"cannot compare target branch {branch} with reset base; refusing reset"
        )
    if from_base.returncode == 0:
        return None

    kept = _find_keep_ref_containing_commit(
        cwd,
        target_tip,
        prefixes=(f"refs/{KEEP_REF_PREFIX}/",),
        deadline=deadline,
    )
    if kept["verdict"] == UNKNOWN:
        raise WorktreeSeatResetRefused(
            f"cannot inspect keep refs for target branch {branch}; refusing reset"
        )
    if kept["verdict"] == YES:
        return None

    safe_id = re.sub(r"[^A-Za-z0-9._-]+", "-", str(keep_id)).strip(".-") or "worktree"
    stamp = str(time.time_ns())
    keep_ref = _keep_ref_under(cwd, safe_id, f"prior-target-{stamp}-{target_tip[:12]}")
    existing = _git_proc(
        cwd,
        "rev-parse",
        "--verify",
        "--quiet",
        f"{keep_ref}^{{commit}}",
        **deadline_kwargs,
    )
    if existing is None or existing.returncode not in (0, 1):
        raise WorktreeSeatResetRefused(
            f"cannot inspect saved target branch {branch}; refusing reset"
        )
    if existing.returncode == 0:
        if existing.stdout.strip() != target_tip:
            raise WorktreeSeatResetRefused(
                f"saved target branch {branch} pin points elsewhere; refusing reset"
            )
        return keep_ref
    updated = _git_proc(
        cwd,
        "update-ref",
        "--create-reflog",
        keep_ref,
        target_tip,
        "",
        **deadline_kwargs,
    )
    if updated is None or updated.returncode != 0:
        raise WorktreeSeatResetRefused(
            f"cannot pin target branch {branch}; refusing reset"
        )
    verification_kwargs = (
        {"deadline": time.monotonic() + SEAT_RESET_GIT_TIMEOUT_S}
        if deadline is not None
        else {}
    )
    verified = _git_proc(
        cwd,
        "rev-parse",
        "--verify",
        f"{keep_ref}^{{commit}}",
        **verification_kwargs,
    )
    if verified is None or verified.returncode != 0 or verified.stdout.strip() != target_tip:
        raise WorktreeSeatResetRefused(
            f"target branch {branch} pin did not verify; refusing reset"
        )
    return keep_ref


def evaluate_seat_reset_safety(
    worktree_path: Path,
    *,
    base_commit: str,
    new_branch: str,
) -> dict:
    """Decide whether an existing worktree may be reset onto ``new_branch`` at base.

    Conjunction, same shape as ``goalflight_worktree_gc.classify``: every
    conjunct that we cannot prove must retain. Unique commits (detached and
    ahead, or a branch we would force-move) are a hard retain. Cleanliness
    UNKNOWN is a hard retain. Dirty (NO) is not: acquire still quarantines
    uncommitted files onto ``goalflight/quarantine/...`` before checkout, which
    is the pool guarantee this helper must not replace.

    Could share ``check_clean`` with GC: GC already imports this module, so
    extracting cleanliness into a third module would be the cycle-free share.
    Unique-commits-vs-other-refs is a different question than GC's
    merged-into-integration, so that conjunct stays here.
    """
    timeout = SEAT_RESET_GIT_TIMEOUT_S
    abbrev_proc = _git_proc(
        worktree_path,
        "rev-parse",
        "--abbrev-ref",
        "HEAD",
        timeout=timeout,
    )
    if abbrev_proc is None or abbrev_proc.returncode != 0:
        detail = "git rev-parse --abbrev-ref HEAD could not run"
        if abbrev_proc is not None:
            detail = (abbrev_proc.stderr or abbrev_proc.stdout or "").strip() or detail
        return {
            "decision": "retain",
            "reason": f"current branch unknown ({detail}); refusing reset",
            "conditions": {},
        }
    abbrev = abbrev_proc.stdout.strip() or "HEAD"
    detached = abbrev == "HEAD"

    head_proc = _git_proc(worktree_path, "rev-parse", "HEAD", timeout=timeout)
    if head_proc is None or head_proc.returncode != 0:
        detail = "cannot resolve HEAD"
        if head_proc is not None:
            detail = (head_proc.stderr or head_proc.stdout or "").strip() or detail
        return {
            "decision": "retain",
            "reason": f"{detail}; refusing reset",
            "conditions": {},
        }
    head = head_proc.stdout.strip()

    if detached:
        commits = check_reset_preserves_commits(
            worktree_path,
            start=head,
            base_commit=base_commit,
            moving_ref=None,
            timeout=timeout,
        )
    elif abbrev == new_branch:
        commits = check_reset_preserves_commits(
            worktree_path,
            start=head,
            base_commit=base_commit,
            moving_ref=f"refs/heads/{new_branch}",
            timeout=timeout,
        )
    else:
        commits = _condition(
            YES,
            f"branch {abbrev!r} remains after checkout of {new_branch!r}",
        )

    clean = check_seat_cleanliness(worktree_path, timeout=timeout)
    conditions = {"commits_preserved": commits, "cleanliness": clean}
    blockers: list[str] = []
    if commits["verdict"] != YES:
        blockers.append(commits["reason"])
    if clean["verdict"] == UNKNOWN:
        blockers.append(clean["reason"])
    if any(condition["verdict"] == UNKNOWN for condition in conditions.values()):
        return {
            "decision": "retain",
            "reason": "; ".join(blockers),
            "conditions": conditions,
            "head": head,
            "moving_ref": f"refs/heads/{abbrev}" if not detached else None,
        }
    return {
        "decision": "reset",
        "reason": "unique commits are known and will be pinned; cleanliness is known",
        "conditions": conditions,
        "head": head,
        "moving_ref": f"refs/heads/{abbrev}" if not detached else None,
    }


def _worktree_checking_out_branch(
    project_root: Path, branch: str, *, deadline: float | None = None
) -> Path | None:
    """Return the repository worktree already holding this branch, if any."""
    deadline_kwargs = {"deadline": deadline} if deadline is not None else {}
    output = _git(project_root, "worktree", "list", "--porcelain", **deadline_kwargs)
    current_path: Path | None = None
    target_ref = f"refs/heads/{branch}"
    for line in output.splitlines():
        if line.startswith("worktree "):
            current_path = Path(line[len("worktree ") :]).resolve(strict=False)
        elif line.startswith("branch ") and line[len("branch ") :] == target_ref:
            return current_path
    return None


def _dispatch_branch_in_use(
    branch_owner: Path | None,
    *,
    project_root: Path,
    branch: str,
    deadline: float | None = None,
) -> WorktreeSeatError:
    seat = branch_owner.name if branch_owner is not None else "unknown"
    if branch_owner is not None and _path_presence(branch_owner) == "absent":
        admin = _missing_checkout_admin_text(
            project_root, branch_owner, deadline=deadline
        )
        if admin == "unresolved":
            return WorktreeSeatError(
                f"dispatch_branch_in_use:{seat}; checkout {branch_owner} is "
                f"absent and its admin dir is unresolved; operator must inspect "
                f"{branch_owner}. Branch {branch} may still be in use"
            )
        command = drop_stale_command(project_root, admin)
        return WorktreeSeatError(
            f"dispatch_branch_in_use:{seat}; admin dir {admin} holds branch "
            f"{branch} as possibly in use; verify no process from that seat is "
            f"running (for example after a reboot), then {command}"
        )
    return WorktreeSeatError(
        f"dispatch_branch_in_use:{seat}; dispatch again under a new id"
    )


def _stuck_present_checkout_reason(worktree_path: Path, detail: str) -> str:
    """Operator text for a present tree that must not be reset or dropped."""
    return (
        f"{detail}; operator must inspect {worktree_path}; "
        "the checkout is present and its occupant is unknown, "
        "so no removal command is available"
    )


def _rematerialize_seat_checkout(
    worktree_path: Path,
    *,
    checkout_env: dict[str, str] | None = None,
    previous_head: str | None = None,
    project_root: Path | None = None,
    base_commit: str | None = None,
    pattern: str | None = None,
    sparse_checkout: bool | None = None,
    cow_enabled: bool = False,
    force_clone: bool = False,
    **git_kwargs,
) -> dict | None:
    # Trust Git's clean-side judgement, as git status does: it compares ctime,
    # which userland cannot forge. Refresh rehashes CoW files without writes;
    # read-tree rewrites only stale entries. Bytes clean after text/eol
    # normalization may differ from a fresh checkout and are accepted.
    index = worktree_path / _git(worktree_path, "rev-parse", "--git-path", "index", **git_kwargs)
    index_lock = index.with_name(index.name + ".lock")
    fd = os.open(index_lock, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o666)
    os.close(fd)
    try:
        source_env = dict(checkout_env if checkout_env is not None else os.environ)
        source_env.pop("GIT_INDEX_FILE", None)
        with tempfile.TemporaryDirectory(
            prefix="goalflight-checkout-", dir=index.parent
        ) as temporary:
            def clone_and_move() -> dict:
                import goalflight_seat_cow as cow

                root = project_root or _git_common_dir(
                    worktree_path, deadline=git_kwargs.get("deadline")
                ).parent
                target = base_commit or _git(
                    worktree_path, "rev-parse", "HEAD", **git_kwargs
                )
                sparse = bool(sparse_checkout)
                if sparse_checkout is None:
                    configured = _git_proc(
                        worktree_path,
                        "config", "--bool", "--get", "core.sparseCheckout",
                        env=source_env, **git_kwargs,
                    )
                    if configured is None or configured.returncode not in (0, 1):
                        raise _cow_population_failure(
                            worktree_path, "cannot inspect sparse checkout"
                        )
                    sparse = (
                        configured.returncode == 0
                        and configured.stdout.strip().lower() == "true"
                    )
                selected_pattern = pattern or cow._cow_profile_pattern(root)
                # Full rewrites privatize the checkout. Clone a fresh template
                # and move its index to the target so only changed files write.
                index_lock.unlink(missing_ok=True)
                try:
                    return cow.prime_sparse_worktree(
                        root,
                        worktree_path,
                        base_commit=target,
                        pattern=selected_pattern,
                        sparse=sparse,
                        overlay=True,
                        operation="rematerialize",
                        require_exact_payload=_remint_cow_flag_path().is_file(),
                        deadline=git_kwargs.get("deadline"),
                        pass_fds=git_kwargs.get("pass_fds", ()),
                    )
                except cow.CowFallback as exc:
                    raise _cow_population_failure(worktree_path, exc.reason) from exc

            def full_rewrite() -> dict | None:
                if cow_enabled:
                    return clone_and_move()
                fresh_index = Path(temporary) / "fresh-index"
                fresh_env = {
                    **source_env,
                    "GIT_INDEX_FILE": str(fresh_index),
                }
                recovery_timeout = git_kwargs.get("timeout")
                if recovery_timeout is None:
                    recovery_timeout = (
                        READ_ONLY_POPULATION_TIMEOUT_S
                        if git_kwargs.get("population")
                        else SEAT_RESET_GIT_TIMEOUT_S
                    )
                recovery_git_kwargs = {
                    **git_kwargs,
                    "timeout": recovery_timeout,
                    "deadline": time.monotonic() + recovery_timeout,
                }
                _plain_checkout_forbidden(
                    worktree_path, "read-tree --reset -u"
                )
                _git(
                    worktree_path, "-c", "submodule.recurse=false",
                    "read-tree", "--reset", "-u", "HEAD",
                    env=fresh_env, **recovery_git_kwargs,
                )
                os.replace(fresh_index, index)
                return None

            full_rewrite_required = previous_head is None or force_clone
            if not full_rewrite_required:
                try:
                    changed_attributes = _git_proc(
                        worktree_path, "-c", "submodule.recurse=false",
                        "diff", "--quiet", "--no-ext-diff", "--no-textconv",
                        previous_head, "HEAD", "--",
                        ".gitattributes", ":(glob)**/.gitattributes",
                        env=source_env, **git_kwargs,
                    )
                    if changed_attributes is None or changed_attributes.returncode not in (0, 1):
                        full_rewrite_required = True
                    elif changed_attributes.returncode == 1:
                        full_rewrite_required = True

                    info_attributes = Path(
                        _git(
                            worktree_path, "rev-parse", "--git-path",
                            "info/attributes", env=source_env, **git_kwargs,
                        )
                    )
                    if not info_attributes.is_absolute():
                        info_attributes = worktree_path / info_attributes
                    # This file is outside both commits; its previous contents
                    # are unknown, so any local rules require a full rewrite.
                    if info_attributes.exists():
                        full_rewrite_required = True

                    sparse = _git_proc(
                        worktree_path, "-c", "submodule.recurse=false",
                        "config", "--bool", "--get", "core.sparseCheckout",
                        env=source_env, **git_kwargs,
                    )
                    if sparse is None or sparse.returncode not in (0, 1):
                        full_rewrite_required = True
                    elif (
                        sparse.returncode == 0
                        and sparse.stdout.strip().lower() == "true"
                    ):
                        full_rewrite_required = True
                except Exception:
                    full_rewrite_required = True

            if full_rewrite_required:
                return full_rewrite()
            else:
                default_index = Path(temporary) / "existing-index"
                default_env = {
                    **source_env,
                    "GIT_INDEX_FILE": str(default_index),
                }
                try:
                    shutil.copy2(index, default_index)
                    refreshed = _git_proc(
                        worktree_path, "-c", "submodule.recurse=false",
                        "update-index", "-q", "--refresh",
                        env=default_env, **git_kwargs,
                    )
                    if (
                        refreshed is None
                        or refreshed.returncode not in (0, 1)
                        or (
                            refreshed.returncode == 1
                            and (refreshed.stderr or refreshed.stdout)
                        )
                    ):
                        detail = (
                            (refreshed.stderr or refreshed.stdout).strip()
                            if refreshed is not None
                            else "git could not run"
                        )
                        raise WorktreeSeatError(
                            f"git update-index --refresh failed in {worktree_path}: {detail}"
                        )
                    if cow_enabled:
                        if previous_head is None:
                            raise WorktreeSeatError(
                                "CoW in-place move requires a populated source index"
                            )
                        _git(
                            worktree_path, "-c", "submodule.recurse=false",
                            "read-tree", "-m", "-u", previous_head, "HEAD",
                            env=default_env, **git_kwargs,
                        )
                    else:
                        _plain_checkout_forbidden(
                            worktree_path, "read-tree --reset -u"
                        )
                        _git(
                            worktree_path, "-c", "submodule.recurse=false",
                            "read-tree", "--reset", "-u", "HEAD",
                            env=default_env, **git_kwargs,
                        )
                    os.replace(default_index, index)
                    return None
                except Exception:
                    return full_rewrite()
    finally:
        index_lock.unlink(missing_ok=True)


def _finish_cow_checkout(
    worktree_path: Path,
    primed: dict,
    *,
    project_root: Path,
    base_commit: str,
    pattern: str,
    sparse: bool,
    **git_kwargs,
) -> dict:
    import goalflight_seat_cow as cow

    expected = primed.pop("_checkout_config")
    try:
        cow._verify_checkout_config(
            worktree_path, expected,
            deadline=git_kwargs.get("deadline"),
            pass_fds=git_kwargs.get("pass_fds", ()),
        )
    except cow.CowFallback as first:
        try:
            retry = _rematerialize_seat_checkout(
                worktree_path,
                previous_head=None,
                project_root=project_root,
                base_commit=base_commit,
                pattern=pattern,
                sparse_checkout=sparse,
                cow_enabled=True,
                **git_kwargs,
            )
            if retry is None:
                raise _cow_population_failure(worktree_path, first.reason)
            expected = retry.pop("_checkout_config")
            cow._verify_checkout_config(
                worktree_path,
                expected,
                deadline=git_kwargs.get("deadline"),
                pass_fds=git_kwargs.get("pass_fds", ()),
            )
            retry["operation"] = primed.get("operation", retry["operation"])
            return retry
        except (cow.CowFallback, OSError, WorktreeSeatError) as second:
            if isinstance(second, WorktreeSeatUnavailable):
                raise
            raise _cow_population_failure(
                worktree_path,
                f"verification failed twice ({first.reason}; {second})",
            ) from second
    return primed


def _report_cow_population(
    worktree_path: Path,
    *,
    enabled: bool,
    pattern: str,
    operation: str,
    cow_result: dict | None,
    reason: str | None,
) -> None:
    if not enabled and operation != "read-only":
        return
    import goalflight_seat_cow as cow

    if cow_result is None:
        detail = reason or "cow-not-used"
        cow_skipped = detail in {"base-changed", "tracked-changes"}
        retryable = cow.retryable_failure(detail)
        print(
            f"goalflight seat cow: {worktree_path}: population=plain"
            f"{' cow_skipped=true' if cow_skipped else ''} reason={detail}",
            file=sys.stderr,
        )
        try:
            cow.write_plain_report(
                worktree_path,
                reason=detail,
                pattern=pattern,
                operation=operation,
                cow_skipped=cow_skipped,
                retryable=retryable,
            )
        except OSError as exc:
            print(
                f"goalflight seat cow: {worktree_path}: evidence write failed: {exc}",
                file=sys.stderr,
            )
        return
    print(
        f"goalflight seat cow: {worktree_path}: population=cow "
        f"clone={cow_result.get('clone')} generation={cow_result.get('generation')}",
        file=sys.stderr,
    )
    try:
        cow.write_seat_cow_report(worktree_path, cow_result)
    except OSError as exc:
        print(
            f"goalflight seat cow: {worktree_path}: evidence write failed: {exc}",
            file=sys.stderr,
        )


def _populate_cow_worktree(
    project_root: Path,
    worktree_path: Path,
    *,
    base_commit: str,
    pattern: str,
    operation: str,
    fallback_reason: str | None,
    before_checkout: Callable[[], None] | None = None,
    deadline: float | None = None,
    pass_fds: tuple[int, ...] = (),
) -> dict | None:
    """Populate a newly registered full checkout from a prepared template."""
    import goalflight_seat_cow as cow

    deadline = cow._population_deadline(deadline)
    population_kwargs = {"deadline": deadline, "pass_fds": pass_fds}
    primed = None
    if fallback_reason == _NO_COW_TEMPLATE:
        if before_checkout is not None:
            before_checkout()
        _plain_checkout_forbidden(worktree_path, "checkout --force")
        _git(
            worktree_path,
            "-c", "submodule.recurse=false",
            "checkout", "--no-overwrite-ignore", "-f", "--detach", base_commit,
            **population_kwargs,
            population=True,
        )
    else:
        try:
            primed = cow.prime_sparse_worktree(
                project_root,
                worktree_path,
                base_commit=base_commit,
                pattern=pattern,
                sparse=False,
                operation=operation,
                **population_kwargs,
            )
        except cow.CowFallback as exc:
            raise _cow_population_failure(worktree_path, exc.reason) from exc
        if before_checkout is not None:
            before_checkout()
        primed = _finish_cow_checkout(
            worktree_path,
            primed,
            project_root=project_root,
            base_commit=base_commit,
            pattern=pattern,
            sparse=False,
            **population_kwargs,
        )
    _report_cow_population(
        worktree_path,
        enabled=True,
        pattern=pattern,
        operation=operation,
        cow_result=primed,
        reason=fallback_reason,
    )
    return primed


def _cow_repair_refused(worktree_path: Path, detail: str) -> WorktreeSeatUnavailable:
    reason = _stuck_present_checkout_reason(worktree_path, detail)
    return WorktreeSeatUnavailable(reason, seat_name=worktree_path.name, reason=reason)


def _create_seat_worktree(
    project_root: Path,
    worktree_path: Path,
    *,
    branch: str,
    base_commit: str,
    keep_id: str,
    after_add: Callable[[], None] | None = None,
    cow_plan: _CowPlan | None = None,
    cow_operation: str = "new",
    population_deadline: float | None = None,
    mutation_deadline: float | None = None,
    probe_budget: _SeatPreparationProbeBudget | None = None,
    fail_before_checkout_on_registration_error: bool = False,
    require_cow: bool = False,
) -> tuple[bool, dict | None]:
    creation_deadline = mutation_deadline or population_deadline
    creation_deadline_kwargs = (
        {"deadline": creation_deadline}
        if creation_deadline is not None
        else {}
    )
    branch_owner = _worktree_checking_out_branch(
        project_root, branch, deadline=creation_deadline
    )
    if branch_owner is not None and branch_owner.resolve(strict=False) != worktree_path.resolve(
        strict=False
    ):
        raise _dispatch_branch_in_use(
            branch_owner,
            project_root=project_root,
            branch=branch,
            deadline=creation_deadline,
        )
    # A deleted checkout can remain registered. Do not prune here: prune
    # deletes other slots' admin dirs, and those dirs are the evidence that
    # a holder may still have the registered inode open. GC removes admin
    # dirs under its lock and registration checks.
    presence = _path_presence(worktree_path)
    if presence == "unknown":
        raise WorktreeSeatError(
            f"cannot inspect worktree path {worktree_path}; refusing add"
        )
    if presence != "absent":
        raise WorktreeSeatError(
            f"seat_add_refused:{worktree_path.name}; path appeared before creation"
        )
    _exclude_managed_worktrees(project_root, deadline=creation_deadline)
    ref = f"refs/heads/{branch}"
    exists = _git_proc(
        project_root,
        "show-ref",
        "--verify",
        "--quiet",
        ref,
        **creation_deadline_kwargs,
    )
    if exists is None:
        raise WorktreeSeatError(
            f"cannot determine whether worktree branch {branch} already exists; refusing add"
        )
    if exists.returncode not in (0, 1):
        detail = (exists.stderr or exists.stdout or "").strip() or f"exit {exists.returncode}"
        raise WorktreeSeatError(
            f"cannot determine whether worktree branch {branch} exists ({detail})"
        )

    def add_seat_worktree(*args: str) -> None:
        add_deadline = (
            time.monotonic() + SEAT_RESET_GIT_TIMEOUT_S
            if mutation_deadline is not None
            else creation_deadline
        )
        add_deadline_kwargs = (
            {"deadline": add_deadline}
            if add_deadline is not None
            else {}
        )
        if mutation_deadline is None:
            add_deadline_kwargs = population_git_kwargs
        try:
            _plain_checkout_forbidden(
                worktree_path,
                "worktree add",
                forbidden="--no-checkout" not in args,
            )
            _git(
                project_root,
                "worktree",
                "add",
                *args,
                **add_deadline_kwargs,
                identity_probe_budget=probe_budget,
            )
        except WorktreeSeatError as exc:
            # Any add refusal skips this slot. Do not match git's text: the
            # locked-worktree wording and the already-registered wording are
            # the same outcome. A branch held by a different checkout is still
            # the named in-use refusal, because that check reads the owner.
            try:
                owner = _worktree_checking_out_branch(
                    project_root,
                    branch,
                    deadline=time.monotonic() + SEAT_RESET_GIT_TIMEOUT_S,
                )
            except WorktreeSeatError as inspect_error:
                raise WorktreeSeatUnavailable(
                    f"worktree {worktree_path.name} skipped ({exc}); "
                    "git refused worktree add; "
                    f"owner inspection failed: {inspect_error}",
                    seat_name=worktree_path.name,
                    reason=str(exc),
                ) from exc
            if (
                owner is not None
                and owner.resolve(strict=False)
                != worktree_path.resolve(strict=False)
            ):
                # An add refusal skips this slot, including when another
                # checkout holds the branch. Raising the plain in-use error
                # aborts the whole allocation.
                in_use = _dispatch_branch_in_use(
                    owner,
                    project_root=project_root,
                    branch=branch,
                    deadline=time.monotonic() + SEAT_RESET_GIT_TIMEOUT_S,
                )
                raise WorktreeSeatUnavailable(
                    str(in_use),
                    seat_name=worktree_path.name,
                    reason=str(in_use),
                ) from exc
            raise WorktreeSeatUnavailable(
                f"worktree {worktree_path.name} skipped ({exc}); "
                "git refused worktree add",
                seat_name=worktree_path.name,
                reason=str(exc),
            ) from exc

    def register_created_seat() -> Exception | None:
        # The callback releases the mutation lock even when registration
        # fails. The caller refuses to checkout without occupancy protection.
        if after_add is None:
            return None
        try:
            after_add()
        except Exception as exc:
            return exc
        return None

    sparse_pattern = _configured_seat_sparse_pattern(project_root)
    sparse_reason: str | None = None
    sparse_core_worktree = False
    if sparse_pattern is not None and not any(
        line.strip() == "/*" for line in sparse_pattern.splitlines()
    ):
        print(
            f"goalflight seat sparse: {project_root}: pattern must include '/*'; "
            "creating a full seat",
            file=sys.stderr,
        )
        sparse_pattern = None
    if sparse_pattern is not None:
        try:
            common_config = _git_common_dir(
                project_root, deadline=creation_deadline
            ) / "config"
            extension = _git_proc(
                project_root,
                "config",
                "--file",
                str(common_config),
                "--get",
                "extensions.worktreeConfig",
                **creation_deadline_kwargs,
            )
            if extension is None or extension.returncode not in (0, 1):
                detail = "git config extensions.worktreeConfig could not run"
                if extension is not None:
                    detail = (extension.stderr or extension.stdout or "").strip() or detail
                sparse_reason = detail
            elif extension.returncode != 0 or extension.stdout.strip().lower() != "true":
                sparse_reason = "common Git config does not enable extensions.worktreeConfig"
            else:
                for setting in ("core.worktree", "core.bare"):
                    config_args = ("--bool", "--get") if setting == "core.bare" else ("--get",)
                    configured = _git_proc(
                        project_root,
                        "config",
                        "--file",
                        str(common_config),
                        *config_args,
                        setting,
                        **creation_deadline_kwargs,
                    )
                    if configured is None or configured.returncode not in (0, 1):
                        detail = f"git config {setting} could not run"
                        if configured is not None:
                            detail = (
                                configured.stderr or configured.stdout or ""
                            ).strip() or detail
                        sparse_reason = detail
                        break
                    if configured.returncode != 0:
                        continue
                    if setting == "core.worktree":
                        sparse_reason = f"common Git config sets {setting}"
                        sparse_core_worktree = True
                        break
                    if configured.stdout.strip().lower() == "true":
                        sparse_reason = f"common Git config sets {setting}=true"
                        break
        except (OSError, WorktreeSeatError) as exc:
            sparse_reason = f"cannot inspect common Git config: {exc}"
        if sparse_reason is not None:
            print(
                f"goalflight seat sparse: {project_root}: {sparse_reason}; "
                "creating a full seat",
                file=sys.stderr,
            )
            sparse_pattern = None

    cow_on, fallback_reason, cow_pattern = cow_plan or (False, None, None)
    cow_pattern = cow_pattern or sparse_pattern or "/*\n"

    def required_cow_failure(reason: object) -> WorktreeSeatUnavailable:
        return WorktreeSeatUnavailable(
            f"retryable CoW seat preparation failed for {worktree_path}: {reason}",
            seat_name=worktree_path.name,
            reason="cow_required" if _cow_clone_refused(str(reason)) else "cow_remint_failed",
        )

    cow = None
    if cow_on:
        import goalflight_seat_cow as cow

        if mutation_deadline is None:
            population_deadline = cow._population_deadline(population_deadline)
    deadline_kwargs = (
        {"deadline": population_deadline}
        if population_deadline is not None
        else {}
    )
    population_git_kwargs = (
        {**deadline_kwargs, "population": True}
        if population_deadline is not None
        else {}
    )

    def refresh_population_budget_after_handoff() -> None:
        nonlocal population_deadline, deadline_kwargs, population_git_kwargs
        if not cow_on or mutation_deadline is None:
            return
        # Remint may spend time in Git while holding the mutation lock. Start
        # CoW population only after registration has released that lock.
        population_deadline = cow._population_deadline()
        deadline_kwargs = {"deadline": population_deadline}
        population_git_kwargs = {**deadline_kwargs, "population": True}

    def seat_checkout_kwargs() -> dict:
        if mutation_deadline is None:
            return population_git_kwargs
        return _reset_checkout_kwargs(
            population_deadline,
            consumed_step="copy-on-write population work",
            population=population_deadline is not None,
        )

    if sparse_pattern is None and sparse_reason is not None and cow_on:
        fallback_reason = fallback_reason or f"sparse-profile-unavailable: {sparse_reason}"
        cow_pattern = "/*\n"
    if require_cow and not cow_on:
        raise required_cow_failure(fallback_reason or "CoW is not enabled")

    if sparse_pattern is None:
        if exists.returncode == 0:
            _pin_existing_target_branch(
                project_root,
                branch=branch,
                base_commit=base_commit,
                keep_id=keep_id,
                deadline=creation_deadline,
            )
            add_seat_worktree(
                "--no-checkout",
                "-B",
                branch,
                str(worktree_path),
                base_commit,
            )
        else:
            add_seat_worktree(
                "--no-checkout",
                "-b",
                branch,
                str(worktree_path),
                base_commit,
            )
        # Registration releases the mutation lock. Remint must refuse before
        # priming or checkout if it could not hand occupancy to the caller.
        registration_error = register_created_seat()
        if fail_before_checkout_on_registration_error and registration_error is not None:
            raise registration_error
        refresh_population_budget_after_handoff()
        primed: dict | None = None
        checkout_done = False
        if cow_on and fallback_reason != _NO_COW_TEMPLATE:
            try:
                primed = cow.prime_sparse_worktree(
                    project_root,
                    worktree_path,
                    base_commit=base_commit,
                    pattern=cow_pattern,
                    sparse=False,
                    operation=cow_operation,
                    require_exact_payload=require_cow,
                    **deadline_kwargs,
                )
            except cow.CowFallback as exc:
                if require_cow or exc.reason != "conversion:template-attributes":
                    raise _cow_population_failure(
                        worktree_path, f"{fallback_reason or 'template unavailable'}; {exc.reason}"
                    ) from exc
                # Template context is checked before clone writes any payload.
                fallback_reason = exc.reason
        try:
            if sparse_core_worktree:
                _git(
                    worktree_path,
                    "config",
                    "--worktree",
                    "core.worktree",
                    str(worktree_path),
                    **population_git_kwargs,
                )
            if primed is not None:
                checkout_done = True
                primed = _finish_cow_checkout(
                    worktree_path,
                    primed,
                    project_root=project_root,
                    base_commit=base_commit,
                    pattern=cow_pattern,
                    sparse=False,
                    **population_git_kwargs,
                )
            else:
                checkout_done = True
                _plain_checkout_forbidden(worktree_path, "checkout --force")
                _git(
                    worktree_path,
                    "-c",
                    "submodule.recurse=false",
                    "checkout",
                    "--no-overwrite-ignore",
                    "-f",
                    branch,
                    **seat_checkout_kwargs(),
                    identity_probe_budget=probe_budget,
                )
        except Exception as exc:
            if cow_on:
                if isinstance(exc, WorktreeSeatUnavailable):
                    raise
                raise _cow_population_failure(
                    worktree_path, f"checkout verification failed: {exc}"
                ) from exc
            if require_cow:
                if isinstance(exc, WorktreeSeatUnavailable):
                    raise
                raise required_cow_failure(
                    f"copy-on-write checkout failed: {exc}"
                ) from exc
            if primed is not None and checkout_done:
                raise _cow_repair_refused(
                    worktree_path, f"copy-on-write checkout failed: {exc}"
                ) from exc
            if registration_error is not None:
                raise registration_error
            raise
        _report_cow_population(
            worktree_path,
            enabled=cow_on,
            pattern=cow_pattern,
            operation=cow_operation,
            cow_result=primed,
            reason=None if primed is not None else fallback_reason,
        )
        if registration_error is not None:
            raise registration_error
        return False, primed

    add_args = ["worktree", "add", "--no-checkout"]
    if exists.returncode == 0:
        _pin_existing_target_branch(
            project_root,
            branch=branch,
            base_commit=base_commit,
            keep_id=keep_id,
            deadline=creation_deadline,
        )
        add_args.extend(["-B", branch, str(worktree_path), base_commit])
    else:
        add_args.extend(["-b", branch, str(worktree_path), base_commit])
    add_seat_worktree(*add_args[2:])
    registration_error = register_created_seat()
    if fail_before_checkout_on_registration_error and registration_error is not None:
        raise registration_error
    refresh_population_budget_after_handoff()
    primed: dict | None = None
    checkout_done = False

    def configure_sparse_pattern() -> None:
        if primed is not None:
            return
        _git(
            worktree_path,
            "config",
            "--worktree",
            "core.sparseCheckout",
            "true",
            **population_git_kwargs,
        )
        _git(
            worktree_path,
            "sparse-checkout",
            "set",
            "--no-cone",
            "--stdin",
            input_text=sparse_pattern,
            **population_git_kwargs,
        )

    sparse_verification_started = False

    def run_sparse_checkout() -> None:
        nonlocal sparse_verification_started
        nonlocal checkout_done
        nonlocal primed, fallback_reason
        configure_sparse_pattern()
        if not checkout_done:
            checkout_done = True
            if primed is not None:
                primed = _finish_cow_checkout(
                    worktree_path,
                    primed,
                    project_root=project_root,
                    base_commit=base_commit,
                    pattern=cow_pattern,
                    sparse=True,
                    **population_git_kwargs,
                )
            else:
                _plain_checkout_forbidden(worktree_path, "checkout --force")
                _git(
                    worktree_path,
                    "-c",
                    "submodule.recurse=false",
                    "checkout",
                    "--no-overwrite-ignore",
                    "-f",
                    branch,
                    **seat_checkout_kwargs(),
                    identity_probe_budget=probe_budget,
                )
        sparse_verification_started = True
        head_kwargs = (
            {
                "timeout": probe_budget.reserve(
                    "sparse-seat HEAD verification",
                    SEAT_PREPARATION_PROBE_TIMEOUT_S,
                )
            }
            if probe_budget is not None
            else population_git_kwargs
        )
        if _git(worktree_path, "rev-parse", "HEAD", **head_kwargs) != base_commit:
            raise WorktreeSeatError(f"sparse seat HEAD is not pinned to {base_commit}")
        status_kwargs = (
            {
                "timeout": probe_budget.reserve(
                    "sparse-seat cleanliness status",
                    SEAT_PREPARATION_STATUS_PROBE_TIMEOUT_S,
                )
            }
            if probe_budget is not None
            else population_git_kwargs
        )
        status = _git(
            worktree_path,
            *(cow._CLONE_STAT_CONFIG if primed is not None else ()),
            "status", "--porcelain",
            *(("--untracked-files=no",) if primed is not None else ()),
            **status_kwargs,
        )
        if status:
            raise WorktreeSeatError(
                f"sparse seat is dirty after checkout: {status.splitlines()[0]}"
            )
        tagged_entries_timeout = (
            probe_budget.reserve(
                "sparse-seat index verification",
                SEAT_PREPARATION_PROBE_TIMEOUT_S,
            )
            if probe_budget is not None
            else None
        )
        tagged_entries = [
            entry
            for entry in _git_nul(
                worktree_path,
                "ls-files",
                "-t",
                "-z",
                **(
                    {"timeout": tagged_entries_timeout}
                    if tagged_entries_timeout is not None
                    else deadline_kwargs
                ),
            ).split("\0")
            if entry
        ]
        if any(len(entry) < 3 or entry[1] != " " for entry in tagged_entries):
            raise WorktreeSeatError("sparse seat has malformed tracked path tags")
        skipped = [entry[2:] for entry in tagged_entries if entry.startswith("S ")]
        populated = [entry[2:] for entry in tagged_entries if not entry.startswith("S ")]
        if len(populated) != len(tagged_entries) - len(skipped):
            raise WorktreeSeatError("sparse seat tracked path count did not verify")
        if not skipped:
            raise WorktreeSeatError("sparse pattern excluded no tracked path")
        if not populated:
            raise WorktreeSeatError("sparse pattern excluded every tracked path")
        for path in skipped[:1]:
            try:
                (worktree_path / path).lstat()
            except FileNotFoundError:
                continue
            except OSError as exc:
                raise WorktreeSeatError(f"cannot inspect sparse path {path!r}: {exc}") from exc
            raise WorktreeSeatError(f"sparse path {path!r} is still present on disk")
        for path in populated:
            try:
                (worktree_path / path).lstat()
                break
            except FileNotFoundError:
                continue
            except OSError as exc:
                raise WorktreeSeatError(
                    f"included sparse path {path!r} is missing: {exc}"
                ) from exc
        else:
            raise WorktreeSeatError("sparse pattern populated no tracked path on disk")

    if cow_on and fallback_reason != _NO_COW_TEMPLATE:
        try:
            primed = cow.prime_sparse_worktree(
                project_root,
                worktree_path,
                base_commit=base_commit,
                pattern=cow_pattern,
                operation=cow_operation,
                require_exact_payload=require_cow,
                **deadline_kwargs,
            )
        except cow.CowFallback as exc:
            if require_cow or exc.reason != "conversion:template-attributes":
                raise _cow_population_failure(
                    worktree_path, f"{fallback_reason or 'template unavailable'}; {exc.reason}"
                ) from exc
            # Template context is checked before clone writes any payload.
            fallback_reason = exc.reason

    try:
        run_sparse_checkout()
    except (OSError, UnicodeError, WorktreeSeatError) as exc:
        if isinstance(exc, WorktreeSeatUnavailable) and not require_cow:
            raise
        if cow_on:
            try:
                retry = _rematerialize_seat_checkout(
                    worktree_path,
                    previous_head=None,
                    project_root=project_root,
                    base_commit=base_commit,
                    pattern=cow_pattern,
                    sparse_checkout=True,
                    cow_enabled=True,
                    **population_git_kwargs,
                )
                if retry is None:
                    raise WorktreeSeatError("template retry returned no CoW payload")
                primed = _finish_cow_checkout(
                    worktree_path,
                    retry,
                    project_root=project_root,
                    base_commit=base_commit,
                    pattern=cow_pattern,
                    sparse=True,
                    **population_git_kwargs,
                )
                checkout_done = True
                sparse_verification_started = False
                run_sparse_checkout()
                _report_cow_population(
                    worktree_path,
                    enabled=True,
                    pattern=cow_pattern,
                    operation=cow_operation,
                    cow_result=primed,
                    reason=None,
                )
                if registration_error is not None:
                    raise registration_error
                return True, primed
            except Exception as retry_error:
                raise _cow_population_failure(
                    worktree_path,
                    f"sparse verification failed twice ({exc}; {retry_error})",
                ) from retry_error
        if require_cow:
            raise required_cow_failure(f"sparse checkout failed: {exc}") from exc
        if cow_on and primed is not None and checkout_done and not sparse_verification_started:
            raise _cow_repair_refused(
                worktree_path, f"copy-on-write checkout failed: {exc}"
            ) from exc
        rollback_error: str | None = None
        disabled = _git_proc(
            worktree_path,
            "sparse-checkout",
            "disable",
            **population_git_kwargs,
        )
        if disabled is None or disabled.returncode != 0:
            unset = _git_proc(
                worktree_path,
                "config",
                "--worktree",
                "--unset",
                "core.sparseCheckout",
                **population_git_kwargs,
            )
            if unset is None or unset.returncode not in (0, 5):
                detail = "could not disable sparse checkout"
                if unset is not None:
                    detail = (unset.stderr or unset.stdout or "").strip() or detail
                rollback_error = detail
        try:
            _plain_checkout_forbidden(
                worktree_path,
                "checkout --force",
            )
            _git(
                worktree_path,
                "-c",
                "submodule.recurse=false",
                "checkout",
                "--no-overwrite-ignore",
                "-f",
                "-B",
                branch,
                base_commit,
                **population_git_kwargs,
                identity_probe_budget=probe_budget,
            )
            rollback_head_kwargs = (
                {
                    "timeout": probe_budget.reserve(
                        "full-seat rollback HEAD verification",
                        SEAT_PREPARATION_PROBE_TIMEOUT_S,
                    )
                }
                if probe_budget is not None
                else population_git_kwargs
            )
            if _git(
                worktree_path,
                "rev-parse",
                "HEAD",
                **rollback_head_kwargs,
            ) != base_commit:
                raise WorktreeSeatError(
                    f"full-seat rollback HEAD is not pinned to {base_commit}"
                )
            rollback_status_kwargs = (
                {
                    "timeout": probe_budget.reserve(
                        "full-seat rollback cleanliness status",
                        SEAT_PREPARATION_STATUS_PROBE_TIMEOUT_S,
                    )
                }
                if probe_budget is not None
                else population_git_kwargs
            )
            if _git(
                worktree_path,
                "status",
                "--porcelain",
                **rollback_status_kwargs,
            ):
                raise WorktreeSeatError("full-seat rollback left a dirty worktree")
            rollback_index_kwargs = (
                {
                    "timeout": probe_budget.reserve(
                        "full-seat rollback index verification",
                        SEAT_PREPARATION_PROBE_TIMEOUT_S,
                    )
                }
                if probe_budget is not None
                else deadline_kwargs
            )
            if any(
                entry.startswith("S ")
                for entry in _git_nul(
                    worktree_path, "ls-files", "-t", "-z", **rollback_index_kwargs
                ).split("\0")
            ):
                raise WorktreeSeatError("full-seat rollback left sparse paths enabled")
            if probe_budget is not None:
                probe_budget.full_seat_rollback_verified = True
        except (OSError, UnicodeError, WorktreeSeatError) as rollback_exc:
            rollback_error = str(rollback_exc)
        else:
            rollback_error = None
        if rollback_error is not None:
            print(
                f"goalflight seat sparse: setup failed for {worktree_path}: {exc}; "
                f"full-seat rollback failed: {rollback_error}",
                file=sys.stderr,
            )
            raise WorktreeSeatError(
                f"sparse setup failed and full-seat rollback failed: {rollback_error}"
            ) from exc
        print(
            f"goalflight seat sparse: setup failed for {worktree_path}: {exc}; "
            "restored full seat",
            file=sys.stderr,
        )
        if registration_error is not None:
            raise registration_error
        if not cow_on:
            return False, None
        primed = None

    _report_cow_population(
        worktree_path,
        enabled=cow_on,
        pattern=cow_pattern,
        operation=cow_operation,
        cow_result=primed,
        reason=None if primed is not None else fallback_reason,
    )
    if registration_error is not None:
        raise registration_error
    return True, primed


def _seat_head_from_metadata(worktree_path: Path) -> str | None:
    """Read a worktree HEAD without starting Git or inspecting its files."""
    if not worktree_path.is_dir():
        return None
    try:
        git_marker = worktree_path / ".git"
        if git_marker.is_file():
            marker = git_marker.read_text(encoding="utf-8").strip()
            if not marker.startswith("gitdir:"):
                return None
            git_dir = Path(marker.split(":", 1)[1].strip())
            if not git_dir.is_absolute():
                git_dir = (worktree_path / git_dir).resolve()
        elif git_marker.is_dir():
            git_dir = git_marker.resolve()
        else:
            return None
        head_text = (git_dir / "HEAD").read_text(encoding="utf-8").strip()
        if head_text.startswith("ref: "):
            ref = head_text[5:].strip()
            common_dir = git_dir
            commondir = git_dir / "commondir"
            if commondir.is_file():
                common_dir = (git_dir / commondir.read_text(encoding="utf-8").strip()).resolve()
            ref_path = common_dir / ref
            if ref_path.is_file():
                head_text = ref_path.read_text(encoding="utf-8").strip()
            else:
                packed = common_dir / "packed-refs"
                head_text = next(
                    (
                        line.split(" ", 1)[1].strip()
                        for line in packed.read_text(encoding="utf-8").splitlines()
                        if line and not line.startswith(("#", "^")) and " " in line
                        and line.split(" ", 1)[1] == ref
                    ),
                    "",
                )
        return head_text.strip() or None
    except (OSError, UnicodeError, ValueError):
        return None


def _seat_head_is_ancestor(
    project_root: Path, head: str | None, base_commit: str
) -> bool | None:
    """Return whether ``head`` is an ancestor, or None when unverifiable."""
    if not head:
        return None
    proc = _git_proc(
        project_root, "merge-base", "--is-ancestor", str(head), str(base_commit)
    )
    if proc is None:
        return None
    if proc.returncode == 0:
        return True
    if proc.returncode == 1:
        return False
    return None


def _seat_base_distance(worktree_path: Path, base_commit: str) -> int | None:
    """Return zero for an exact metadata HEAD, otherwise one when known."""
    head = _seat_head_from_metadata(worktree_path)
    if head is None:
        return None
    return 0 if head == str(base_commit).strip() else 1


def _tree_paths(
    cwd: Path,
    treeish: str,
    *,
    timeout: float | None = None,
    deadline: float | None = None,
    pass_fds: tuple[int, ...] = (),
) -> set[str]:
    return set(
        _nul_paths(
            _git_nul(
                cwd,
                "ls-tree",
                "-r",
                "-z",
                "--name-only",
                treeish,
                timeout=timeout,
                deadline=deadline,
                pass_fds=pass_fds,
            )
        )
    )


def _tree_blob_ids(
    cwd: Path, treeish: str, *, timeout: float | None = None
) -> dict[str, str]:
    blobs: dict[str, str] = {}
    for entry in _git_nul(
        cwd, "ls-tree", "-r", "-z", treeish, timeout=timeout
    ).split("\0"):
        if not entry:
            continue
        metadata, separator, path = entry.partition("\t")
        fields = metadata.split()
        if not separator or len(fields) != 3:
            raise WorktreeSeatResetRefused(
                f"malformed tree entry for {treeish}; refusing reset"
            )
        mode, entry_type, blob_id = fields
        if entry_type == "commit":
            if mode != "160000":
                raise WorktreeSeatResetRefused(
                    f"malformed gitlink entry for {treeish}; refusing reset"
                )
            continue
        if entry_type != "blob" or mode == "160000":
            raise WorktreeSeatResetRefused(
                f"malformed tree entry for {treeish}; refusing reset"
            )
        blobs[path] = blob_id
    return blobs


def _prove_lfs_objects(
    worktree_path: Path,
    paths: list[str],
    *,
    timeout: float | None = None,
) -> None:
    tree_blobs = _tree_blob_ids(worktree_path, "HEAD", timeout=timeout)
    blob_ids: list[str] = []
    for path in paths:
        blob_id = tree_blobs.get(path)
        if blob_id is None:
            raise WorktreeSeatResetRefused(
                f"LFS path {path!r} is not present in HEAD; refusing reset"
            )
        blob_ids.append(blob_id)
    requested = tuple(dict.fromkeys(blob_ids))
    batch = _git_proc(
        worktree_path,
        "cat-file",
        "--batch",
        input_text="\n".join(requested) + "\n",
        timeout=timeout,
    )
    if batch is None or batch.returncode != 0:
        raise WorktreeSeatResetRefused(
            "cannot read LFS pointer blobs; refusing reset"
        )
    contents: dict[str, str] = {}
    offset = 0
    for blob_id in requested:
        header_end = batch.stdout.find("\n", offset)
        if header_end < 0:
            raise WorktreeSeatResetRefused(
                "malformed LFS pointer batch; refusing reset"
            )
        header = batch.stdout[offset:header_end].split()
        if len(header) != 3 or header[0] != blob_id or header[1] != "blob":
            raise WorktreeSeatResetRefused(
                "missing or invalid LFS pointer blob; refusing reset"
            )
        try:
            size = int(header[2])
        except ValueError as exc:
            raise WorktreeSeatResetRefused(
                "invalid LFS pointer blob size; refusing reset"
            ) from exc
        content_start = header_end + 1
        content_end = content_start + size
        content = batch.stdout[content_start:content_end]
        if len(content) != size or batch.stdout[content_end : content_end + 1] != "\n":
            raise WorktreeSeatResetRefused(
                "truncated LFS pointer blob; refusing reset"
            )
        contents[blob_id] = content
        offset = content_end + 1

    common_lfs = (
        _git_common_dir(worktree_path, timeout=timeout) / "lfs" / "objects"
    )
    for path, blob_id in zip(paths, blob_ids):
        pointer = contents.get(blob_id, "")
        oid_match = re.search(r"(?m)^oid sha256:([0-9a-f]{64})$", pointer)
        size_match = re.search(r"(?m)^size ([0-9]+)$", pointer)
        if oid_match is None or size_match is None:
            raise WorktreeSeatResetRefused(
                f"LFS pointer for {path!r} is unparseable; refusing reset"
            )
        digest = oid_match.group(1)
        expected_size = int(size_match.group(1))
        object_path = common_lfs / digest[:2] / digest[2:4] / digest
        try:
            if not object_path.is_file():
                raise OSError("object is missing")
            if object_path.stat().st_size != expected_size:
                raise OSError("object size does not match pointer")
            actual = hashlib.sha256()
            actual_size = 0
            with object_path.open("rb") as object_file:
                for chunk in iter(lambda: object_file.read(1024 * 1024), b""):
                    actual.update(chunk)
                    actual_size += len(chunk)
            if actual_size != expected_size or actual.hexdigest() != digest:
                raise OSError("object hash does not match pointer")
            worktree_actual = hashlib.sha256()
            worktree_size = 0
            with (worktree_path / path).open("rb") as worktree_file:
                for chunk in iter(lambda: worktree_file.read(1024 * 1024), b""):
                    worktree_actual.update(chunk)
                    worktree_size += len(chunk)
            if (
                worktree_size != expected_size
                or worktree_actual.hexdigest() != digest
            ):
                raise OSError("worktree bytes do not match pointer")
        except OSError as exc:
            raise WorktreeSeatResetRefused(
                f"LFS object for {path!r} is missing or unreadable; refusing reset"
            ) from exc


def _is_cache_payload_path(path: str) -> bool:
    parts = Path(path.rstrip("/")).parts
    return path.endswith(".pyc") or any(
        part in {"__pycache__", ".pytest_cache"} for part in parts
    )


def _refuse_ignored_tree_collisions(
    worktree_path: Path,
    *,
    head: str,
    target: str,
    timeout: float | None = None,
    deadline: float | None = None,
    pass_fds: tuple[int, ...] = (),
    additional_paths: Iterable[str] = (),
    include_untracked: bool = False,
) -> None:
    # Keep paths granular so tracked siblings do not look like collisions.
    payload_paths: list[str] = []
    if include_untracked:
        payload_paths.extend(
            _nul_paths(
                _git_nul(
                    worktree_path,
                    "ls-files",
                    "-z",
                    "--others",
                    "--exclude-standard",
                    timeout=timeout,
                    deadline=deadline,
                    pass_fds=pass_fds,
                )
            )
        )
    payload_paths.extend(
        _nul_paths(
            _git_nul(
                worktree_path,
                "ls-files",
                "-z",
                "--others",
                "--ignored",
                "--exclude-standard",
                timeout=timeout,
                deadline=deadline,
                pass_fds=pass_fds,
            )
        )
    )
    payload_paths.extend(additional_paths)
    payload_paths = list(dict.fromkeys(payload_paths))
    if not payload_paths:
        return
    tree_paths = _tree_paths(
        worktree_path, target, timeout=timeout,
        deadline=deadline, pass_fds=pass_fds,
    )
    ignorecase = _git_proc(
        worktree_path, "config", "--bool", "core.ignorecase",
        timeout=timeout, deadline=deadline, pass_fds=pass_fds,
    )
    if ignorecase is None or ignorecase.returncode not in (0, 1):
        detail = "git config core.ignorecase could not run"
        if ignorecase is not None:
            detail = (ignorecase.stderr or ignorecase.stdout or "").strip() or detail
        raise WorktreeSeatResetRefused(
            f"cannot determine filesystem case-sensitivity ({detail}); refusing reset"
        )
    case_insensitive = bool(
        ignorecase.returncode == 0
        and ignorecase.stdout.strip().lower() == "true"
    )
    if case_insensitive:
        tree_paths = {tree_path.casefold() for tree_path in tree_paths}

    excludes_config = _git_proc(
        worktree_path,
        "config",
        "--path",
        "--get",
        "core.excludesFile",
        timeout=timeout,
        deadline=deadline,
        pass_fds=pass_fds,
    )
    if excludes_config is None or excludes_config.returncode not in (0, 1):
        detail = "git config core.excludesFile could not run"
        if excludes_config is not None:
            detail = (
                excludes_config.stderr or excludes_config.stdout or ""
            ).strip() or detail
        raise WorktreeSeatResetRefused(
            f"cannot determine core.excludesFile ({detail}); refusing reset"
        )
    changed_excludes_paths: set[str] = set()
    if excludes_config.returncode == 0:
        configured_excludes = excludes_config.stdout.rstrip("\r\n")
        if not configured_excludes:
            raise WorktreeSeatResetRefused(
                "cannot resolve core.excludesFile; refusing reset"
            )
        try:
            excludes_path = Path(configured_excludes).expanduser()
            worktree_root = worktree_path.resolve(strict=True)
            if not excludes_path.is_absolute():
                excludes_path = worktree_root / excludes_path
            lexical_excludes_path = Path(os.path.abspath(excludes_path))
            resolved_excludes_path = excludes_path.resolve(strict=True)
            if not resolved_excludes_path.is_file():
                raise OSError("configured path is not a file")
        except (OSError, RuntimeError, ValueError) as exc:
            raise WorktreeSeatResetRefused(
                f"cannot resolve core.excludesFile {configured_excludes!r}; "
                "refusing reset"
            ) from exc
        for excludes_candidate in (lexical_excludes_path, resolved_excludes_path):
            try:
                relative_excludes_path = excludes_candidate.relative_to(worktree_root)
            except ValueError:
                continue
            if relative_excludes_path.parts:
                changed_excludes_paths.add(relative_excludes_path.as_posix())

    ignore_rule_pathspecs = [".gitignore", ":(glob)**/.gitignore"]
    ignore_rule_pathspecs.extend(
        f":(literal){path}" for path in changed_excludes_paths
    )
    changed_ignore_paths = _nul_paths(
        _git_nul(
            worktree_path,
            "diff-tree",
            "--no-commit-id",
            "--name-only",
            "--no-renames",
            "-r",
            "-z",
            head,
            target,
            "--",
            *ignore_rule_pathspecs,
            timeout=timeout,
            deadline=deadline,
            pass_fds=pass_fds,
        )
    )
    changed_ignore_path_set = set(changed_ignore_paths)
    changed_ignore_dirs = set()
    for ignore_path in changed_ignore_paths:
        if ignore_path == ".gitignore":
            changed_ignore_dirs.add("")
        elif ignore_path.endswith("/.gitignore"):
            changed_ignore_dirs.add(ignore_path[: -len("/.gitignore")])
    if case_insensitive:
        changed_ignore_dirs = {
            path.casefold() for path in changed_ignore_dirs
        }
        changed_ignore_path_set = {
            path.casefold() for path in changed_ignore_path_set
        }
        changed_excludes_paths = {
            path.casefold() for path in changed_excludes_paths
        }
    changed_excludes_rules = bool(
        changed_excludes_paths & changed_ignore_path_set
    )

    for raw_path in payload_paths:
        path = raw_path.rstrip("/")
        if not path:
            continue
        compare_path = path.casefold() if case_insensitive else path
        components = compare_path.split("/")
        tree_collision = (
            compare_path in tree_paths
            or any(
                tree_path.startswith(compare_path + "/")
                for tree_path in tree_paths
            )
            or any(
                "/".join(components[:end]) in tree_paths
                for end in range(1, len(components))
            )
        )
        ignore_rules_changed = any(
            not ignore_dir
            or compare_path == ignore_dir
            or compare_path.startswith(ignore_dir + "/")
            for ignore_dir in changed_ignore_dirs
        ) or changed_excludes_rules
        if _is_cache_payload_path(raw_path) and not tree_collision:
            continue
        if tree_collision or ignore_rules_changed:
            reason = (
                "is affected by changed target ignore rules"
                if ignore_rules_changed
                else "collides with the target tree"
            )
            raise WorktreeSeatResetRefused(
                f"untracked or ignored path {raw_path!r} {reason}; refusing reset"
            )


def _refuse_forced_checkout_overwrites(
    worktree_path: Path,
    *,
    head: str,
    target: str,
    timeout: float | None = None,
    deadline: float | None = None,
    pass_fds: tuple[int, ...] = (),
) -> None:
    try:
        _refuse_ignored_tree_collisions(
            worktree_path,
            head=head,
            target=target,
            timeout=timeout,
            deadline=deadline,
            pass_fds=pass_fds,
            include_untracked=True,
        )
    except (WorktreeSeatError, OSError) as exc:
        raise WorktreeSeatPayloadMoveRefused(
            f"untracked or ignored checkout paths could not be proven safe for "
            f"{worktree_path.name}; refusing checkout: {exc}"
        ) from exc


def _remint_archive_paths(worktree_path: Path, *, deadline: float) -> list[str]:
    paths = set(_nul_paths(_git_nul(
        worktree_path, "ls-files", "--others", "--exclude-standard", "-z",
        deadline=deadline,
    )))
    paths.update(_nul_paths(_git_nul(
        worktree_path, "ls-files", "--others", "--ignored", "--exclude-standard",
        "-z", "--", SEAT_NOTES_NAMESPACE, deadline=deadline,
    )))
    return sorted(path.rstrip("/") for path in paths)


def _checkout_payload_paths(
    worktree_path: Path, *, deadline: float | None = None
) -> list[str]:
    paths: set[str] = set()
    for args in (
        ("ls-files", "--others", "--exclude-standard", "-z"),
        (
            "ls-files",
            "--others",
            "--ignored",
            "--exclude-standard",
            "-z",
        ),
    ):
        git_kwargs = {"deadline": deadline} if deadline is not None else {}
        paths.update(
            path
            for path in _nul_paths(_git_nul(worktree_path, *args, **git_kwargs))
        )
    return _checkout_payload_path_roots(paths)


def _seat_payload_stash_parent(worktree_path: Path) -> Path:
    return worktree_path.parent / ".goalflight-seat-stash"


def _seat_reset_payload_paths(
    worktree_path: Path, *, preserve_cow_payload: bool,
) -> list[str]:
    deadline = time.monotonic() + SEAT_RESET_GIT_TIMEOUT_S
    directory_args = () if preserve_cow_payload else ("--directory",)
    all_paths = _nul_paths(
        _git_nul(
            worktree_path,
            "ls-files",
            "--others",
            *directory_args,
            "-z",
            deadline=deadline,
        )
    )
    ordinary_paths = _nul_paths(
        _git_nul(
            worktree_path,
            "ls-files",
            "--others",
            *directory_args,
            "--exclude-standard",
            "-z",
            deadline=deadline,
        )
    )
    if preserve_cow_payload:
        untracked = set(ordinary_paths)
        all_paths = [path for path in all_paths if not (
            is_reserved_seat_notes_path(path)
            or (_is_cache_payload_path(path) and path not in untracked)
        )]
        ordinary_paths = []
    roots = _checkout_payload_path_roots([*all_paths, *ordinary_paths])
    tracked_paths = set(
        _nul_paths(_git_nul(worktree_path, "ls-files", "-z", deadline=deadline))
    )

    empty_dirs: list[str] = []
    worktree_root = worktree_path.resolve(strict=True)

    def record_empty_directories(directory: Path, relative: str = "") -> None:
        if time.monotonic() >= deadline:
            raise WorktreeSeatResetRefused(
                f"empty-directory scan deadline expired for {worktree_path.name}"
            )
        try:
            with os.scandir(directory) as iterator:
                entries = list(iterator)
        except OSError as exc:
            raise WorktreeSeatResetRefused(
                f"cannot inspect empty directories in {worktree_path.name}: {exc}"
            ) from exc
        for entry in entries:
            if not relative and entry.name == ".git":
                continue
            child_relative = f"{relative}/{entry.name}" if relative else entry.name
            if any(
                child_relative == root or child_relative.startswith(root + "/")
                for root in roots
            ):
                continue
            try:
                if entry.is_dir(follow_symlinks=False):
                    child_path = worktree_root / child_relative
                    with os.scandir(child_path) as child_entries:
                        is_empty = next(child_entries, None) is None
                    if is_empty and child_relative not in tracked_paths:
                        empty_dirs.append(child_relative)
                    elif not is_empty:
                        record_empty_directories(child_path, child_relative)
            except OSError as exc:
                raise WorktreeSeatResetRefused(
                    f"cannot inspect empty directory {child_relative!r}; refusing reset"
                ) from exc

    record_empty_directories(worktree_root)
    roots.extend(empty_dirs)
    return _checkout_payload_path_roots(roots)


def _checkout_payload_path_roots(paths: Sequence[str]) -> list[str]:
    roots: list[str] = []
    for raw in sorted(
        {path.rstrip("/") for path in paths},
        key=lambda path: (path.count("/"), path),
    ):
        if (
            not raw
            or raw == "."
            or raw.startswith("/")
            or ".." in Path(raw).parts
            or raw.split("/", 1)[0] == ".git"
        ):
            raise WorktreeSeatResetRefused(
                f"unsafe untracked path {raw!r}; refusing seat preparation"
            )
        if any(raw == parent or raw.startswith(parent + "/") for parent in roots):
            continue
        roots.append(raw)
    return roots


def _stash_seat_reset_payload(
    worktree_path: Path,
    *,
    prior_dispatch_id: str | None,
    lock_file: TextIO,
    dispatch_id: str,
    controller_label: str | None,
    preserve_cow_payload: bool = False,
) -> tuple[Path | None, list[str]]:
    paths = _seat_reset_payload_paths(
        worktree_path, preserve_cow_payload=preserve_cow_payload,
    )
    if not paths:
        return None, []
    stash_parent = _seat_payload_stash_parent(worktree_path)
    stamp = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%S.%fZ")
    owner = prior_dispatch_id or "unknown-dispatch"
    occupant = goalflight_compat.safe_dispatch_filename(
        owner
    )
    stash_root = stash_parent / f"{worktree_path.name}-{occupant}-{stamp}"
    lock_metadata = _lock_metadata(lock_file)
    move_dispatch_id = str(
        lock_metadata.get("dispatch_id") or prior_dispatch_id or dispatch_id
    )
    move_controller_label = (
        lock_metadata.get("controller_label") or controller_label
    )
    move_attempted = False
    stash_created = False
    try:
        if stash_parent.is_symlink():
            raise OSError(f"seat payload stash parent is a symlink: {stash_parent}")
        _mkdir_and_fsync_parents(stash_parent)
        stash_root.mkdir()
        stash_created = True
        payload_root = stash_root / "payload"
        payload_root.mkdir()
        manifest = {"owner": owner, "paths": paths}
        manifest_path = stash_root / "manifest.json"
        with manifest_path.open("x", encoding="utf-8") as stream:
            stream.write(json.dumps(manifest, sort_keys=True) + "\n")
            stream.flush()
            os.fsync(stream.fileno())
        _fsync_directory(stash_root)
        _fsync_directory(stash_parent)
        move_attempted = True
        try:
            _write_occupant(
                lock_file,
                seat_name=worktree_path.name,
                dispatch_id=move_dispatch_id,
                controller_label=move_controller_label,
                reconciliation_required="seat payload stash move in progress",
            )
        except Exception as exc:
            raise WorktreeSeatPayloadMoveRefused(
                f"cannot mark seat {worktree_path.name} before its payload move"
            ) from exc
        _move_checkout_payload(worktree_path, payload_root, paths)
        _fsync_directory(worktree_path)
        try:
            _write_occupant(
                lock_file,
                seat_name=worktree_path.name,
                dispatch_id=move_dispatch_id,
                controller_label=move_controller_label,
            )
        except Exception as exc:
            raise WorktreeSeatResetRefused(
                f"cannot clear seat payload move marker for {worktree_path.name}"
            ) from exc
    except (OSError, WorktreeSeatResetRefused) as exc:
        rollback_errors = getattr(exc, "rollback_errors", ())
        move_rolled_back = isinstance(exc, WorktreeSeatPayloadMoveRefused)
        if (
            stash_created
            and (not move_attempted or move_rolled_back and not rollback_errors)
            and _path_presence(stash_root) == "present"
        ):
            with contextlib.suppress(OSError):
                shutil.rmtree(stash_root)
        raise WorktreeSeatPayloadMoveRefused(
            f"seat payload could not be stashed at {stash_root}; refusing reset: {exc}"
            + (
                "; rollback failed: " + "; ".join(rollback_errors)
                if rollback_errors else ""
            ),
            rollback_errors=rollback_errors,
        ) from exc
    return stash_root, paths


def _restore_seat_reset_payload(
    worktree_path: Path,
    stash_root: Path,
    paths: Sequence[str],
    *,
    lock_file: TextIO,
    dispatch_id: str,
    controller_label: str | None,
) -> None:
    try:
        info = stash_root.lstat()
    except OSError as exc:
        raise WorktreeSeatPayloadMoveRefused(
            f"cannot inspect seat payload stash {stash_root}; refusing resume"
        ) from exc
    if not stat.S_ISDIR(info.st_mode) or stat.S_ISLNK(info.st_mode):
        raise WorktreeSeatPayloadMoveRefused(
            f"seat payload stash {stash_root} is not a directory; refusing resume"
        )
    payload_root = stash_root / "payload"
    try:
        _write_occupant(
            lock_file,
            seat_name=worktree_path.name,
            dispatch_id=dispatch_id,
            controller_label=controller_label,
            reconciliation_required="seat payload restore move in progress",
        )
    except Exception as exc:
        raise WorktreeSeatPayloadMoveRefused(
            f"cannot mark seat {worktree_path.name} before payload restore"
        ) from exc
    try:
        _move_checkout_payload(payload_root, worktree_path, list(paths))
        shutil.rmtree(stash_root)
        _fsync_directory(stash_root.parent)
        _write_occupant(
            lock_file,
            seat_name=worktree_path.name,
            dispatch_id=dispatch_id,
            controller_label=controller_label,
        )
    except WorktreeSeatPayloadMoveRefused:
        raise
    except Exception as exc:
        raise WorktreeSeatPayloadMoveRefused(
            f"seat payload restore for {worktree_path.name} did not commit; "
            "refusing resume"
        ) from exc


def _restore_seat_payload_for_owner(
    project_root: Path,
    worktree_path: Path,
    *,
    owners: Sequence[str],
    lock_file: TextIO,
    dispatch_id: str,
    controller_label: str | None,
) -> Path | None:
    """Restore only this dispatch's saved payload after resume recovery."""
    deadline = time.monotonic() + SEAT_RESET_GIT_TIMEOUT_S
    stash_parent = _seat_payload_stash_parent(worktree_path)
    owner_ids = {str(owner) for owner in owners if str(owner)}
    owner_names = sorted(
        {goalflight_compat.safe_dispatch_filename(owner) for owner in owner_ids}
    )
    if not owner_names:
        return None
    owner_pattern = "|".join(re.escape(owner) for owner in owner_names)
    owner_suffix = re.compile(
        rf"-(?:{owner_pattern})-"
        r"\d{8}T\d{6}\.\d{6}Z$"
    )
    with _hold_worktree_mutation_lock(project_root, deadline=deadline):
        state = _path_presence(stash_parent)
        if state == "absent":
            return None
        if state != "present" or stash_parent.is_symlink():
            raise WorktreeSeatPayloadMoveRefused(
                f"seat payload stash root {stash_parent} cannot be inspected"
            )
        matches: list[tuple[Path, list[str]]] = []
        try:
            with os.scandir(stash_parent) as entries:
                for entry in entries:
                    if not owner_suffix.search(entry.name):
                        continue
                    if entry.is_symlink() or not entry.is_dir(follow_symlinks=False):
                        raise WorktreeSeatPayloadMoveRefused(
                            f"seat payload stash {entry.path} is not a real directory"
                        )
                    manifest_path = Path(entry.path) / "manifest.json"
                    try:
                        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
                    except (OSError, ValueError, TypeError) as exc:
                        raise WorktreeSeatPayloadMoveRefused(
                            f"seat payload stash {entry.path} has no valid manifest"
                        ) from exc
                    if not isinstance(manifest, dict):
                        raise WorktreeSeatPayloadMoveRefused(
                            f"seat payload stash {entry.path} has an invalid manifest"
                        )
                    if manifest.get("owner") not in owner_ids:
                        continue
                    paths = manifest.get("paths")
                    if (
                        not isinstance(paths, list)
                        or any(not isinstance(path, str) for path in paths)
                    ):
                        raise WorktreeSeatPayloadMoveRefused(
                            f"seat payload stash {entry.path} has invalid paths"
                        )
                    matches.append((Path(entry.path), paths))
        except OSError as exc:
            raise WorktreeSeatPayloadMoveRefused(
                f"cannot inspect seat payload stashes in {stash_parent}: {exc}"
            ) from exc
        if not matches:
            return None
        if len(matches) != 1:
            raise WorktreeSeatPayloadMoveRefused(
                f"multiple seat payload stashes match resume lineage in {stash_parent}"
            )
        stash_root, paths = matches[0]
        _restore_seat_reset_payload(
            worktree_path,
            stash_root,
            paths,
            lock_file=lock_file,
            dispatch_id=dispatch_id,
            controller_label=controller_label,
        )
        return stash_root


def _move_checkout_payload(
    source_root: Path, target_root: Path, paths: list[str]
) -> None:
    try:
        source_info = source_root.lstat()
        if not stat.S_ISDIR(source_info.st_mode) or stat.S_ISLNK(source_info.st_mode):
            raise OSError(f"source root is not a real directory: {source_root}")
        _mkdir_and_fsync_parents(target_root)
        target_info = target_root.lstat()
        if not stat.S_ISDIR(target_info.st_mode) or stat.S_ISLNK(target_info.st_mode):
            raise OSError(f"target root is not a real directory: {target_root}")
        if source_info.st_dev != target_info.st_dev:
            raise OSError("source and target roots are on different filesystems")
        planned: list[tuple[str, Path, Path]] = []
        for relative in _checkout_payload_path_roots(paths):
            source = source_root / relative
            target = target_root / relative
            _verify_checkout_payload_parent(source_root, source.parent)
            _verify_checkout_payload_parent(target_root, target.parent)
            source_info = source.lstat()
            if source_info.st_dev != target_info.st_dev:
                raise OSError(f"payload path is on another filesystem: {relative!r}")
            if _path_presence(target) != "absent":
                raise FileExistsError(f"payload destination already exists: {target}")
            planned.append((relative, source, target))
    except (OSError, WorktreeSeatResetRefused) as exc:
        raise WorktreeSeatPayloadMoveRefused(
            f"cannot plan same-volume payload move from {source_root} to {target_root}: {exc}"
        ) from exc

    moved: list[tuple[str, Path, Path]] = []
    try:
        for relative, source, target in planned:
            if _path_presence(target) != "absent":
                raise FileExistsError(f"payload destination appeared during move: {target}")
            _mkdir_and_fsync_parents(target.parent)
            os.rename(source, target)
            moved.append((relative, source, target))
            _fsync_directory(source.parent)
            _fsync_directory(target.parent)
    except (OSError, WorktreeSeatResetRefused) as exc:
        rollback_errors: list[str] = []
        for relative, source, target in reversed(moved):
            try:
                if _path_presence(source) != "absent":
                    raise FileExistsError(f"payload source reappeared during rollback: {source}")
                _mkdir_and_fsync_parents(source.parent)
                os.rename(target, source)
                _fsync_directory(source.parent)
                _fsync_directory(target.parent)
            except (OSError, WorktreeSeatResetRefused) as rollback_error:
                rollback_errors.append(f"{relative}: {rollback_error}")
        raise WorktreeSeatPayloadMoveRefused(
            f"same-volume payload move from {source_root} to {target_root} failed: {exc}"
            + (
                "; rollback failed: " + "; ".join(rollback_errors)
                if rollback_errors else "; moved paths were returned to their sources"
            ),
            rollback_errors=rollback_errors,
        ) from exc


def _remint_stash_root(worktree_path: Path) -> Path:
    """Return the durable, same-volume payload stash for one seat."""
    return worktree_path.parent / ".goalflight-seat-remint" / worktree_path.name


def _parked_seat_root(worktree_path: Path) -> Path:
    stash = _remint_stash_root(worktree_path)
    return stash.with_name(f"{stash.name}.parked")


def _park_seat(worktree_path: Path, admin: Path | None, park: Path) -> None:
    """Unregister first so there is never a registered, missing checkout."""
    if admin is not None:
        admin_backup = park / "admin"
        _mkdir_and_fsync_parents(admin_backup)
        os.rename(admin, admin_backup / admin.name)
        _fsync_directory(admin_backup)
        _fsync_directory(admin.parent)
    if _path_presence(worktree_path) != "absent":
        os.rename(worktree_path, park / "checkout")
        _fsync_directory(park)
        _fsync_directory(worktree_path.parent)


def _fsync_directory(path: Path) -> None:
    flags = os.O_RDONLY
    if hasattr(os, "O_DIRECTORY"):
        flags |= os.O_DIRECTORY
    fd = os.open(path, flags)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _mkdir_and_fsync_parents(path: Path) -> None:
    missing: list[Path] = []
    current = path
    while not current.exists():
        missing.append(current)
        parent = current.parent
        if parent == current:
            raise OSError(errno.ENOENT, f"no existing parent for directory {path}")
        current = parent
    if not current.is_dir():
        raise OSError(errno.ENOTDIR, f"directory parent is not a directory: {current}")
    for directory in reversed(missing):
        directory.mkdir()
        _fsync_directory(directory)
        _fsync_directory(directory.parent)


def _write_remint_manifest(
    project_root: Path, worktree_path: Path, paths: list[str]
) -> Path:
    common_dir = _git_common_dir(
        project_root,
        deadline=time.monotonic() + SEAT_RESET_GIT_TIMEOUT_S,
    )
    stash_root = _remint_stash_root(worktree_path)
    if _path_presence(stash_root) != "absent":
        raise WorktreeSeatResetRefused(
            f"remint payload recovery is already pending for {worktree_path.name}; "
            "refusing to replace its stash"
        )
    stash_parent = stash_root.parent
    _mkdir_and_fsync_parents(stash_parent)
    stash_root.mkdir()
    _fsync_directory(stash_parent)
    manifest = {
        "version": 1,
        "slot": worktree_path.name,
        "repo": str(project_root.resolve()),
        "common_dir": str(common_dir),
        "checkout": str(worktree_path.resolve(strict=False)),
        "files": paths,
    }
    _store_remint_manifest(stash_root, manifest)
    return stash_root


def _store_remint_manifest(stash_root: Path, manifest: dict) -> None:
    manifest_path = stash_root / "manifest.json"
    temporary = stash_root / "manifest.json.tmp"
    try:
        temporary.unlink(missing_ok=True)
        with temporary.open("x", encoding="utf-8") as stream:
            stream.write(json.dumps(manifest, sort_keys=True) + "\n")
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, manifest_path)
        _fsync_directory(stash_root)
    except OSError as exc:
        raise WorktreeSeatResetRefused(
            f"cannot record remint payload recovery for {stash_root.name}; "
            "refusing seat retirement"
        ) from exc


def _read_remint_manifest(
    project_root: Path, worktree_path: Path
) -> tuple[Path, list[str]] | None:
    stash_root = _remint_stash_root(worktree_path)
    state = _path_presence(stash_root)
    if state == "absent":
        return None
    if state != "present" or stash_root.is_symlink() or not stash_root.is_dir():
        raise WorktreeSeatResetRefused(
            f"remint payload stash for {worktree_path.name} is not a readable directory; "
            "refusing slot"
        )
    if any(
        _path_presence(stash_root / name) != "absent" for name in ("checkout", "admin")
    ):
        raise WorktreeSeatResetRefused(
            f"interrupted remint for {worktree_path.name}; prior checkout or "
            f"Git metadata preserved at {stash_root}; refusing slot"
        )
    manifest_path = stash_root / "manifest.json"
    if _path_presence(manifest_path) == "absent":
        children = list(stash_root.iterdir())
        unexpected = [child.name for child in children if child.name != "manifest.json.tmp"]
        detail = f" and contains {unexpected!r}" if unexpected else ""
        raise WorktreeSeatResetRefused(
            f"remint payload stash for {worktree_path.name} has no recovery manifest"
            f"{detail}; refusing slot and preserving the stash"
        )
    if manifest_path.is_symlink() or not manifest_path.is_file():
        raise WorktreeSeatResetRefused(
            f"remint payload recovery manifest for {worktree_path.name} is invalid; "
            "refusing slot"
        )
    try:
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise WorktreeSeatResetRefused(
            f"remint payload recovery manifest for {worktree_path.name} cannot be read; "
            "refusing slot"
        ) from exc
    files = manifest.get("files") if isinstance(manifest, dict) else None
    if (
        not isinstance(manifest, dict)
        or manifest.get("version") != 1
        or manifest.get("slot") != worktree_path.name
        or manifest.get("repo") != str(project_root.resolve())
        or manifest.get("common_dir")
        != str(
            _git_common_dir(
                project_root,
                deadline=time.monotonic() + SEAT_RESET_GIT_TIMEOUT_S,
            )
        )
        or manifest.get("checkout") != str(worktree_path.resolve(strict=False))
        or not isinstance(files, list)
        or not all(isinstance(path, str) for path in files)
    ):
        raise WorktreeSeatResetRefused(
            f"remint payload recovery manifest for {worktree_path.name} does not match "
            "this repository and slot; refusing slot"
        )
    for relative in files:
        parsed = Path(relative)
        if (
            not relative
            or parsed.is_absolute()
            or ".." in parsed.parts
            or relative in {".", ".."}
        ):
            raise WorktreeSeatResetRefused(
                f"remint payload recovery manifest for {worktree_path.name} contains "
                f"unsafe path {relative!r}; refusing slot"
            )
    return stash_root, files


def _remint_archive_slot_root(project_root: Path, worktree_path: Path) -> Path:
    resolved_repo = project_root.resolve()
    repo_key = (
        f"{resolved_repo.name or 'repo'}-"
        f"{hashlib.sha256(os.fsencode(str(resolved_repo))).hexdigest()[:12]}"
    )
    try:
        seat_identity = worktree_path.resolve(strict=False).relative_to(
            repository_worktree_root(resolved_repo).resolve(strict=False)
        )
    except (OSError, ValueError) as exc:
        raise WorktreeSeatError(
            f"cannot establish managed slot identity for archive {worktree_path}: {exc}"
        ) from exc
    if not (
        len(seat_identity.parts) in {1, 2}
        and is_pool_seat_path(seat_identity.name)
    ):
        raise WorktreeSeatError(
            f"cannot establish managed slot identity for archive {worktree_path}"
        )
    return (
        Path.home()
        / ".goal-flight"
        / "remint-archive"
        / repo_key
        / seat_identity
    )


def _explicit_remint_archive_keep(name: str) -> bool:
    return re.search(r"\.keep(?:-.+)?$", name) is not None


def _remint_archive_checkout_identity(
    archive_path: Path,
    project_root: Path,
    *,
    seat_name: str,
    ring_label: str | None,
) -> str | None:
    try:
        if archive_path.is_symlink() or not archive_path.is_dir():
            return None
        manifest_path = archive_path / "manifest.json"
        if (
            _path_presence(manifest_path) != "present"
            or manifest_path.is_symlink()
            or not manifest_path.is_file()
        ):
            return None
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        if (
            not isinstance(manifest, dict)
            or manifest.get("version") != 1
            or manifest.get("repo") != str(project_root.resolve())
            or manifest.get("slot") != seat_name
            or not isinstance(manifest.get("checkout"), str)
        ):
            return None
        checkout = Path(manifest["checkout"])
        if not checkout.is_absolute():
            return None
        resolved_checkout = checkout.resolve(strict=False)
        if manifest["checkout"] != str(resolved_checkout):
            return None
        checkout = resolved_checkout
        managed_root = repository_worktree_root(project_root).resolve(strict=False)
        relative = checkout.relative_to(managed_root)
    except (OSError, UnicodeError, ValueError, json.JSONDecodeError):
        return None
    if (
        len(relative.parts) not in {1, 2}
        or relative.name != seat_name
        or not is_pool_seat_path(relative.name)
        or (ring_label is not None and relative.parts != (ring_label, seat_name))
    ):
        return None
    return str(checkout)


REMINT_ARCHIVE_MAX_BYTES = 20 * 1024**3
_REMINT_ARCHIVE_TIMESTAMP = "%Y%m%dT%H%M%S.%fZ"


def _remint_archive_sizes(root: Path, deadline: float | None) -> dict[Path, int]:
    """Count all snapshots, including those the fleet sweep cannot evict."""
    sizes: dict[Path, int] = {}
    for directory, dirs, files in os.walk(root):
        if deadline is not None and time.monotonic() >= deadline:
            return {}
        current = Path(directory)
        parts = current.relative_to(root).parts
        if len(parts) < 3:
            continue
        depth = 3 if is_pool_seat_path(parts[1]) else 4
        if len(parts) < depth:
            continue
        snapshot = root.joinpath(*parts[:depth])
        if len(parts) == depth:
            try:
                dt.datetime.strptime(snapshot.name, _REMINT_ARCHIVE_TIMESTAMP)
            except ValueError:
                dirs.clear()
                continue
            sizes[snapshot] = 0
        for name in files:
            if deadline is not None and time.monotonic() >= deadline:
                return {}
            try:
                sizes[snapshot] += (current / name).lstat().st_size
            except FileNotFoundError:
                continue
    return sizes


def _prune_remint_archives(
    archive_slot_root: Path,
    *,
    project_root: Path,
    ring_label: str | None = None,
    keep_archive: Path | None = None,
    pending_stash_root: Path | None = None,
    deadline: float | None = None,
    dry_run: bool = False,
    ambiguous_archives: list[Path] | None = None,
    prune_candidates: list[Path] | None = None,
    eviction_candidates: list[Path] | None = None,
    evict: Path | None = None,
) -> int:
    if _path_presence(archive_slot_root) != "present" or archive_slot_root.is_symlink():
        return 0
    if keep_archive is not None and (
        _path_presence(keep_archive) != "present"
        or keep_archive.is_symlink()
        or not keep_archive.is_dir()
    ):
        return 0
    seat_name = archive_slot_root.name
    archives: dict[str, list[tuple[dt.datetime, os.DirEntry[str]]]] = {}
    with os.scandir(archive_slot_root) as entries:
        for entry in entries:
            if deadline is not None and time.monotonic() >= deadline:
                return 0
            if _explicit_remint_archive_keep(entry.name):
                continue
            if not re.fullmatch(r"\d{8}T\d{6}\.\d{6}Z", entry.name):
                continue
            if entry.is_symlink() or not entry.is_dir(follow_symlinks=False):
                continue
            try:
                archived_at = dt.datetime.strptime(
                    entry.name, _REMINT_ARCHIVE_TIMESTAMP
                ).replace(tzinfo=dt.timezone.utc)
            except ValueError:
                # Unparseable archive names are retained; their age is unknown.
                continue
            archive_path = Path(entry.path)
            identity = _remint_archive_checkout_identity(
                archive_path,
                project_root,
                seat_name=seat_name,
                ring_label=ring_label,
            )
            if deadline is not None and time.monotonic() >= deadline:
                return 0
            if identity is None:
                if ambiguous_archives is not None:
                    ambiguous_archives.append(archive_path)
                continue
            archives.setdefault(identity, []).append((archived_at, entry))
    if deadline is not None and time.monotonic() >= deadline:
        return 0

    keep_identity: str | None = None
    if keep_archive is not None:
        keep_identity = _remint_archive_checkout_identity(
            keep_archive,
            project_root,
            seat_name=seat_name,
            ring_label=ring_label,
        )
        if keep_identity is None or not any(
            entry.path == os.fspath(keep_archive)
            for identity_archives in archives.values()
            for _archived_at, entry in identity_archives
        ):
            return 0

    cutoff = dt.datetime.now(dt.timezone.utc) - dt.timedelta(hours=1)
    removed_count = 0
    for identity, identity_archives in archives.items():
        if keep_identity is not None and identity != keep_identity:
            continue
        newest = max(archived_at for archived_at, _entry in identity_archives)
        for archived_at, entry in sorted(identity_archives):
            if deadline is not None and time.monotonic() >= deadline:
                break
            if pending_stash_root is not None and _path_presence(pending_stash_root) != "absent":
                break
            archive_path = Path(entry.path)
            if archived_at > cutoff or archive_path == keep_archive:
                continue
            if evict is not None:
                if archive_path != evict:
                    continue
            elif archived_at == newest:
                if eviction_candidates is not None:
                    eviction_candidates.append(archive_path)
                continue
            if not dry_run:
                try:
                    shutil.rmtree(entry.path)
                    removed_count += 1
                except FileNotFoundError:
                    continue
            if prune_candidates is not None:
                prune_candidates.append(archive_path)
    if removed_count:
        _fsync_directory(archive_slot_root)
    return removed_count


def _archive_remint_stash(
    project_root: Path, worktree_path: Path, stash_root: Path
) -> Path:
    if _path_presence(stash_root) != "present" or stash_root.is_symlink():
        raise WorktreeSeatResetRefused(
            f"remint payload stash for {worktree_path.name} disappeared before archive"
        )
    archive_slot_root = _remint_archive_slot_root(project_root, worktree_path)
    _mkdir_and_fsync_parents(archive_slot_root)
    timestamp = dt.datetime.now(dt.timezone.utc).strftime(_REMINT_ARCHIVE_TIMESTAMP)
    archive_path = archive_slot_root / timestamp
    try:
        os.rename(stash_root, archive_path)
        _fsync_directory(stash_root.parent)
        _fsync_directory(archive_slot_root)
    except OSError as exc:
        raise WorktreeSeatResetRefused(
            f"cannot move remint payload stash for {worktree_path.name} to "
            f"{archive_path}; preserving it at {stash_root}"
        ) from exc
    try:
        relative = worktree_path.resolve(strict=False).relative_to(
            repository_worktree_root(project_root).resolve(strict=False)
        )
        _prune_remint_archives(
            archive_slot_root,
            project_root=project_root,
            ring_label=relative.parts[0] if len(relative.parts) == 2 else None,
            keep_archive=archive_path,
            pending_stash_root=stash_root,
        )
    except OSError:
        # Archive cleanup is best effort; the newly completed archive remains durable.
        pass
    return archive_path


def _reconcile_remint_payload(
    project_root: Path, worktree_path: Path
) -> bool:
    pending = _read_remint_manifest(project_root, worktree_path)
    if pending is None:
        return False
    stash_root, paths = pending
    state = _path_presence(worktree_path)
    if state == "unknown":
        raise WorktreeSeatResetRefused(
            f"cannot inspect checkout {worktree_path} while recovering remint payload; "
            "refusing slot"
        )
    if state == "absent":
        return True
    try:
        payload = stash_root / "payload"
        if payload.is_symlink():
            raise WorktreeSeatResetRefused(f"unsafe remint payload directory: {payload}")
        _restore_checkout_payload(worktree_path, payload, paths)
        # Older stashes include ignored checkout data. Once restored, narrow
        # the recovery record durably before discarding any disposable bytes.
        eligible = set(_remint_archive_paths(
            worktree_path, deadline=time.monotonic() + SEAT_RESET_GIT_TIMEOUT_S,
        ))
        retained = [path for path in paths if path in eligible]
        if retained != paths:
            manifest = json.loads((stash_root / "manifest.json").read_text(encoding="utf-8"))
            _store_remint_manifest(stash_root, {**manifest, "files": retained})

        # Repeat cleanup even after a crash following the manifest update.
        # Git can list a nested repository as one opaque directory.
        def filter_payload(directory: Path) -> None:
            for item in directory.iterdir():
                if str(item.relative_to(payload)) in eligible:
                    continue
                if item.is_symlink() or not item.is_dir():
                    item.unlink()
                else:
                    filter_payload(item)
                    if not any(item.iterdir()):
                        item.rmdir()

        if payload.exists():
            filter_payload(payload)
        _archive_remint_stash(project_root, worktree_path, stash_root)
    except (OSError, WorktreeSeatError) as exc:
        raise WorktreeSeatResetRefused(
            f"cannot complete remint payload recovery for {worktree_path.name}; "
            f"payload remains preserved in its stash or archive; refusing slot ({exc})"
        ) from exc
    return False


def _restore_clean_missing_index(worktree_path: Path, index: Path) -> None:
    """Prove the checkout matches HEAD before supplying an index for remint."""
    deadline = time.monotonic() + SEAT_RESET_GIT_TIMEOUT_S
    if _path_presence(index.with_name("index.lock")) != "absent":
        raise WorktreeSeatResetRefused(f"cannot rebuild missing index while locked: {index}")
    with tempfile.TemporaryDirectory(prefix="goalflight-index-", dir=index.parent) as temp:
        rebuilt = Path(temp) / "index"
        git_env = {**os.environ, "GIT_INDEX_FILE": str(rebuilt)}
        _git(worktree_path, "read-tree", "HEAD", env=git_env, deadline=deadline)
        status = _status_records(worktree_path, env=git_env, deadline=deadline)
        deleted = [paths[0] for change, paths in status if change == " D"]
        sparse = _git_proc(
            worktree_path, "config", "--get", "--bool", "core.sparseCheckout",
            deadline=deadline,
        )
        if deleted and sparse is not None and sparse.returncode == 0 and sparse.stdout.strip() == "true":
            included = set(_nul_paths(_git_nul(
                worktree_path, "sparse-checkout", "check-rules", "-z",
                input_text="\0".join(deleted) + "\0", env=git_env, deadline=deadline,
            )))
            excluded = [path for path in deleted if path not in included]
            if excluded:
                _git(
                    worktree_path, "update-index", "--skip-worktree", "-z", "--stdin",
                    input_text="\0".join(excluded) + "\0", env=git_env, deadline=deadline,
                )
                status = _status_records(worktree_path, env=git_env, deadline=deadline)
        if any(_status_is_product(record) for record in status):
            raise WorktreeSeatResetRefused(
                f"worktree {worktree_path.name} differs from HEAD with its index missing"
            )
        # Never overwrite an index that appeared during verification.
        os.link(rebuilt, index)
        _fsync_directory(index.parent)


def _refuse_remint_payload_collisions(
    worktree_path: Path, *, target: str, paths: list[str]
) -> None:
    head = _git(worktree_path, "rev-parse", "HEAD").strip()
    _refuse_ignored_tree_collisions(
        worktree_path,
        head=head,
        target=target,
        additional_paths=paths,
    )


def _restore_checkout_payload(
    worktree_path: Path, stash_payload: Path, paths: list[str]
) -> None:
    import goalflight_seat_cow as cow

    for relative in paths:
        saved = stash_payload / relative
        target = worktree_path / relative
        _verify_checkout_payload_parent(worktree_path, target.parent)
        saved_state = _path_presence(saved)
        target_state = _path_presence(target)
        if saved_state == "absent":
            if target_state == "present":
                raise WorktreeSeatResetRefused(
                    f"cannot verify restored remint payload path {relative!r}; "
                    "payload recovery record remains preserved"
                )
            raise WorktreeSeatResetRefused(
                f"remint payload path {relative!r} is missing from both stash and "
                "checkout; refusing slot"
            )
        if saved_state != "present":
            raise WorktreeSeatResetRefused(
                f"cannot inspect remint payload path {relative!r}; refusing slot"
            )
        if target_state == "unknown":
            raise WorktreeSeatResetRefused(
                f"cannot inspect checkout path {relative!r} while restoring payload"
            )
        if target_state == "present":
            if _remint_payload_identity(target) == _remint_payload_identity(saved):
                continue
            raise WorktreeSeatResetRefused(
                f"untracked path {relative!r} collides after seat creation; "
                "payload remains preserved"
            )
        _mkdir_and_fsync_parents(target.parent)
        _verify_checkout_payload_parent(worktree_path, target.parent)
        try:
            cow._clone_entry(saved, target)
            _fsync_directory(target.parent)
        except (OSError, cow.CowFallback) as exc:
            raise WorktreeSeatResetRefused(
                f"cannot clone remint payload path {relative!r}; refusing slot ({exc})"
            ) from exc


def _remint_payload_identity(path: Path) -> tuple:
    info = path.lstat()
    kind = stat.S_IFMT(info.st_mode)
    mode = stat.S_IMODE(info.st_mode)
    if stat.S_ISLNK(info.st_mode):
        return (kind, mode, os.readlink(path))
    if stat.S_ISREG(info.st_mode):
        digest = hashlib.sha256()
        with path.open("rb") as stream:
            for chunk in iter(lambda: stream.read(1024 * 1024), b""):
                digest.update(chunk)
        return (kind, mode, digest.digest())
    if stat.S_ISDIR(info.st_mode):
        with os.scandir(path) as entries:
            children = tuple(
                (entry.name, _remint_payload_identity(Path(entry.path)))
                for entry in sorted(entries, key=lambda item: item.name)
            )
        return (kind, mode, children)
    return (kind, mode, info.st_rdev)


def _verify_checkout_payload_parent(worktree_path: Path, parent: Path) -> None:
    """Refuse payload restoration through a symlink or non-directory ancestor."""
    try:
        root = worktree_path.resolve(strict=True)
        root_mode = worktree_path.lstat().st_mode
    except OSError as exc:
        raise WorktreeSeatResetRefused(
            f"cannot inspect checkout root {worktree_path} while restoring payload"
        ) from exc
    if not stat.S_ISDIR(root_mode) or worktree_path.is_symlink():
        raise WorktreeSeatResetRefused(
            f"checkout root {worktree_path} is not a real directory; refusing payload restore"
        )
    try:
        relative = parent.relative_to(worktree_path)
    except ValueError as exc:
        raise WorktreeSeatResetRefused(
            f"payload destination {parent} is outside checkout {worktree_path}"
        ) from exc
    current = worktree_path
    for component in relative.parts:
        current = current / component
        try:
            mode = current.lstat().st_mode
        except FileNotFoundError:
            continue
        except OSError as exc:
            raise WorktreeSeatResetRefused(
                f"cannot inspect payload directory {current}; refusing payload restore"
            ) from exc
        if not stat.S_ISDIR(mode) or stat.S_ISLNK(mode):
            raise WorktreeSeatResetRefused(
                f"payload parent {current} is not a real directory; refusing payload restore"
            )
        try:
            current.resolve(strict=True).relative_to(root)
        except (OSError, ValueError) as exc:
            raise WorktreeSeatResetRefused(
                f"payload parent {current} resolves outside checkout; refusing payload restore"
            ) from exc


def _retire_seat_worktree(
    project_root: Path,
    worktree_path: Path,
    *,
    occupancy_lock: WorktreePathLock,
    deadline: float | None = None,
    registry_root: Path | None = None,
    backup: Path | None = None,
) -> None:
    lock_path = worktree_path_lock_path(worktree_path)
    operation_deadline = deadline or time.monotonic() + SEAT_RESET_GIT_TIMEOUT_S
    registry_root = registry_root or _git_common_dir(
        project_root, deadline=operation_deadline
    )
    if backup is not None and (
        not _admin_dir_is_direct_child(registry_root, lock_path.parent)
        or _path_presence(lock_path.parent / "locked") != "absent"
    ):
        raise WorktreeSeatResetRefused(
            f"cannot set aside unverified or locked registration for {worktree_path}"
        )
    _release_registered_occupancy_for_removal(
        lock_path,
        registry_root=registry_root,
        deadline=operation_deadline,
        held_fd=occupancy_lock.fileno(),
    )
    if backup is not None:
        _park_seat(worktree_path, lock_path.parent, backup)
        return
    try:
        try:
            _git(
                project_root,
                "worktree",
                "remove",
                "--force",
                str(worktree_path),
                deadline=operation_deadline,
            )
        except (OSError, subprocess.SubprocessError, WorktreeSeatError) as exc:
            if _path_presence(worktree_path) != "absent":
                raise WorktreeSeatResetRefused(
                    f"could not retire worktree {worktree_path}: {exc}"
                ) from exc
            try:
                removed = _remove_admin_dirs_naming_checkout(
                    project_root,
                    worktree_path,
                    timeout=max(0.0, operation_deadline - time.monotonic()),
                )
            except (OSError, WorktreeSeatError) as cleanup_exc:
                raise WorktreeSeatResetRefused(
                    f"could not retire worktree registration for {worktree_path}: "
                    f"{cleanup_exc}"
                ) from exc
            if not removed:
                raise WorktreeSeatResetRefused(
                    f"worktree {worktree_path} disappeared without a removable registration"
                ) from exc
        if _path_presence(worktree_path) != "absent":
            raise WorktreeSeatResetRefused(
                f"worktree {worktree_path} remained after retirement"
            )
        verification_deadline = operation_deadline
        if worktree_path.resolve(strict=False) in {
            path.resolve(strict=False)
            for path in _registered_worktree_paths(
                project_root, deadline=verification_deadline
            )
        }:
            raise WorktreeSeatResetRefused(
                f"worktree registration for {worktree_path} remained after retirement"
            )
        _clear_worktree_seat_unusable_marker(worktree_path)
    except (OSError, subprocess.SubprocessError, WorktreeSeatError) as exc:
        marker = _worktree_seat_unusable_path(worktree_path)
        try:
            marker_fd = os.open(
                marker,
                os.O_WRONLY
                | os.O_CREAT
                | os.O_TRUNC
                | getattr(os, "O_NOFOLLOW", 0),
                0o600,
            )
            try:
                os.write(marker_fd, b"retirement failed\n")
                os.fsync(marker_fd)
            finally:
                os.close(marker_fd)
            _fsync_directory(marker.parent)
        except OSError as marker_exc:
            raise WorktreeSeatResetRefused(
                f"{exc}; failed to mark worktree unusable at {marker}: {marker_exc}"
            ) from exc
        raise


def _discard_failed_cow_worktree(
    project_root: Path,
    worktree_path: Path,
    dispatch_id: str,
    *,
    occupancy_lock: WorktreePathLock | None = None,
) -> None:
    deadline = _cap_seat_deadline(time.monotonic() + SEAT_RESET_GIT_TIMEOUT_S)
    common_dir = _git_common_dir(project_root, deadline=deadline)
    immutable_flags = getattr(stat, "UF_IMMUTABLE", 0) | getattr(
        stat, "SF_IMMUTABLE", 0
    )
    if immutable_flags:
        lock_path = worktree_path_lock_path(worktree_path)
        try:
            candidates = [worktree_path, *lock_path.parent.iterdir()]
        except OSError as exc:
            raise WorktreeSeatResetRefused(
                f"cannot inspect failed CoW checkout registration before cleanup: {exc}"
            ) from exc
        for candidate in candidates:
            try:
                flags = getattr(candidate.lstat(), "st_flags", 0)
            except FileNotFoundError:
                continue
            except OSError as exc:
                raise WorktreeSeatResetRefused(
                    f"cannot inspect failed CoW cleanup path {candidate}: {exc}"
                ) from exc
            if flags & immutable_flags:
                raise WorktreeSeatResetRefused(
                    f"immutable path prevents failed CoW cleanup: {candidate}"
                )
    with _hold_worktree_mutation_lock(project_root, deadline=deadline):
        with _acquire_worktree_path_transition_fence(
            worktree_path,
            shared=False,
            nonblocking=False,
            deadline=deadline,
            common_dir=common_dir,
        ):
            owns_lock = occupancy_lock is None
            lock = occupancy_lock or _try_acquire_worktree_path_lock(
                worktree_path,
                dispatch_id,
                shared=False,
                deadline=deadline,
                transition_fence_held=True,
                transition_common_dir=common_dir,
            )
            try:
                _retire_seat_worktree(
                    project_root,
                    worktree_path,
                    occupancy_lock=lock,
                    deadline=deadline,
                    registry_root=common_dir,
                )
            finally:
                if owns_lock:
                    lock.release()


def _restore_parked_seat(
    project_root: Path,
    worktree_path: Path,
    *,
    common: Path,
    deadline: float,
    old_fd: int | None = None,
    replacement_fd: int | None = None,
) -> None:
    """Roll back an incomplete move with the seat, mutation and transition locks held."""
    park = _parked_seat_root(worktree_path)
    if park.is_symlink() or not park.is_dir():
        raise WorktreeSeatResetRefused(f"cannot verify parked checkout: {park}")
    admin_backup = park / "admin"
    admins = list(admin_backup.iterdir()) if admin_backup.is_dir() else []
    if not admins:
        if _path_presence(park / "checkout") != "absent":
            raise WorktreeSeatResetRefused(f"parked checkout has no registration: {park}")
        shutil.rmtree(park)
        return
    if len(admins) != 1 or admins[0].is_symlink():
        raise WorktreeSeatResetRefused(f"cannot identify parked registration at {park}")
    admin, = admins
    admin_root = common / "worktrees"
    old_checkout = park / "checkout"
    with contextlib.ExitStack() as locks:
        if old_fd is None:
            try:
                old_fd = _open_lock_path_safely(admin / OCCUPANCY_LOCK_NAME, os.O_RDWR)
            except FileNotFoundError:
                pass
            else:
                locks.callback(os.close, old_fd)
                fcntl.flock(old_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if old_checkout.is_dir():
            # A failed replacement can have a registration even if Git never
            # finished writing its .git pointer. Match the admin backlink.
            replacements = [
                candidate for candidate in admin_root.iterdir()
                if not candidate.is_symlink()
                and _admin_dir_checkout(candidate)[1] == worktree_path
            ] if admin_root.is_dir() else []
            if len(replacements) > 1:
                raise WorktreeSeatResetRefused(f"ambiguous replacement for {worktree_path}")
            replacement_admin = replacements[0] if replacements else None
            if replacement_admin is not None:
                fd = _release_registered_occupancy_for_removal(
                    replacement_admin / OCCUPANCY_LOCK_NAME, registry_root=common,
                    deadline=deadline, held_fd=replacement_fd,
                )
                if fd is not None:
                    locks.callback(os.close, fd)
            failed = park / "failed"
            failed.mkdir(exist_ok=True)
            _park_seat(worktree_path, replacement_admin, failed)
            stash = _remint_stash_root(worktree_path)
            pending = (
                _read_remint_manifest(project_root, worktree_path)
                if _path_presence(stash / "manifest.json") != "absent"
                or _path_presence(stash / "payload") != "absent"
                else None
            )
            if pending is not None:
                stash, paths = pending
                for relative in paths:
                    saved = stash / "payload" / relative
                    if _path_presence(saved) == "present":
                        target = old_checkout / relative
                        os.rename(saved, target)
                        _fsync_directory(saved.parent)
                        _fsync_directory(target.parent)
            if stash.is_dir():
                os.rename(stash, park / "restored-payload")
                _fsync_directory(park)
                _fsync_directory(stash.parent)

        saved_tip = park / "branch-tip"
        if saved_tip.is_file():
            original, replacement = saved_tip.read_text(encoding="ascii").split()
            ref = (admin / "HEAD").read_text(encoding="utf-8").strip().removeprefix("ref: ")
            if _git(project_root, "rev-parse", ref, deadline=deadline) != original:
                _git(project_root, "update-ref", ref, original, replacement, deadline=deadline)
        if old_checkout.is_dir():
            os.rename(old_checkout, worktree_path)
            _fsync_directory(park)
            _fsync_directory(worktree_path.parent)
        admin_root.mkdir(exist_ok=True)
        os.rename(admin, admin_root / admin.name)
        _fsync_directory(admin_backup)
        _fsync_directory(admin_root)
        if old_fd is not None:
            _adopt_exclusive_lock(
                admin_root / admin.name / OCCUPANCY_LOCK_NAME, old_fd,
                registry_root=common, deadline=deadline,
            )
        shutil.rmtree(park)


def _recover_interrupted_seat(project_root: Path, worktree_path: Path, common: Path) -> None:
    deadline = time.monotonic() + SEAT_RESET_GIT_TIMEOUT_S
    try:
        with _acquire_worktree_path_transition_fence(
            worktree_path, shared=False, deadline=deadline, common_dir=common,
        ):
            _restore_parked_seat(
                project_root, worktree_path, common=common, deadline=deadline,
            )
    except (OSError, WorktreeSeatError) as exc:
        raise WorktreeSeatUnavailable(
            f"parked seat recovery deferred for {worktree_path}: {exc}",
            seat_name=worktree_path.name, reason=str(exc),
        ) from exc


def _remint_reused_seat(
    project_root: Path,
    worktree_path: Path,
    *,
    branch: str,
    base_commit: str,
    keep_id: str,
    cow_plan: _CowPlan,
    occupancy_lock: WorktreePathLock | None,
    probe_budget: _SeatPreparationProbeBudget | None = None,
    require_cow: bool = False,
    private_bytes_before: int | None = None,
    population_deadline: float | None = None,
) -> bool:
    remint_started = time.perf_counter()
    if occupancy_lock is None:
        raise WorktreeSeatResetRefused(
            f"worktree {worktree_path.name} has no held occupancy lock; "
            "refusing seat retirement"
        )
    if _path_presence(_remint_stash_root(worktree_path)) != "absent":
        raise WorktreeSeatResetRefused(
            f"worktree {worktree_path.name} has pending remint payload recovery; "
            "refusing another remint"
        )
    _keep_ref, pin_error = pin_worktree_head_before_remove(
        project_root,
        worktree_path,
        dispatch_id=keep_id,
        deadline=time.monotonic() + SEAT_RESET_GIT_TIMEOUT_S,
    )
    if pin_error is not None:
        raise WorktreeSeatResetRefused(
            f"cannot pin HEAD before reminting worktree {worktree_path.name}: "
            f"{pin_error}"
        )
    payload_paths = _remint_archive_paths(
        worktree_path, deadline=time.monotonic() + SEAT_RESET_GIT_TIMEOUT_S,
    )
    restore_paths = [path for path in payload_paths if is_reserved_seat_notes_path(path)]
    if require_cow or private_bytes_before is not None:
        restore_paths.extend(
            path for path in _checkout_payload_paths(
                worktree_path, deadline=time.monotonic() + SEAT_RESET_GIT_TIMEOUT_S,
            )
            if _is_cache_payload_path(path) and not is_reserved_seat_notes_path(path)
        )
    dirty_diff = _git_proc(
        worktree_path,
        "diff", "--binary", "--no-ext-diff", "--no-textconv", "HEAD", "--",
        timeout=SEAT_RESET_GIT_TIMEOUT_S,
        deadline=time.monotonic() + SEAT_RESET_GIT_TIMEOUT_S,
        path_bytes=True,
    )
    if dirty_diff is None or dirty_diff.returncode != 0 or dirty_diff.stderr:
        detail = (
            (dirty_diff.stderr or dirty_diff.stdout).strip()
            if dirty_diff is not None
            else "git could not run"
        )
        raise WorktreeSeatResetRefused(
            f"cannot archive tracked dirty delta for {worktree_path.name}: "
            f"{detail or 'git diff failed'}"
        )
    tracked_patch = dirty_diff.stdout.encode("utf-8", "surrogateescape")
    archive_delta = bool(payload_paths or tracked_patch)
    common = _git_common_dir(project_root)
    old_lock_path = worktree_path_lock_path(worktree_path)
    old_fd = occupancy_lock.fileno()
    target_ref = f"refs/heads/{branch}"
    original_tip = None
    old_head = (old_lock_path.parent / "HEAD").read_text(encoding="utf-8").strip()
    if old_head == f"ref: {target_ref}":
        original_tip = _git(worktree_path, "rev-parse", "HEAD")
    park = _parked_seat_root(worktree_path)
    retired = park.with_suffix(".retired")
    if _path_presence(park) != "absent":
        raise WorktreeSeatResetRefused(f"parked checkout needs recovery: {park}")
    if retired.exists():
        shutil.rmtree(retired)
    old_checkout = park / "checkout"
    stash_root = _remint_stash_root(worktree_path)
    stash_payload = stash_root / "payload"
    replacement = None
    try:
        with _hold_worktree_mutation_lock(
            project_root,
            deadline=time.monotonic() + SEAT_RESET_GIT_TIMEOUT_S,
        ) as release_mutation:
            with _acquire_worktree_path_transition_fence(
                worktree_path,
                shared=False,
                nonblocking=False,
                deadline=time.monotonic() + SEAT_RESET_GIT_TIMEOUT_S,
                common_dir=common,
            ):
                _mkdir_and_fsync_parents(park)
                if tracked_patch:
                    patch_path = park / "tracked.patch"
                    with patch_path.open("xb") as stream:
                        stream.write(tracked_patch)
                        stream.flush()
                        os.fsync(stream.fileno())
                    _fsync_directory(park)
                if original_tip is not None:
                    with (park / "branch-tip").open("x", encoding="ascii") as stream:
                        stream.write(f"{original_tip} {base_commit}\n")
                        stream.flush()
                        os.fsync(stream.fileno())
                    _fsync_directory(park)
                _retire_seat_worktree(
                    project_root,
                    worktree_path,
                    occupancy_lock=occupancy_lock,
                    registry_root=common,
                    backup=park,
                )

                def after_add() -> None:
                    nonlocal replacement
                    try:
                        replacement = _install_created_occupancy_lock(
                            worktree_path,
                            keep_id,
                            transition_fence_held=True,
                            deadline=time.monotonic() + SEAT_RESET_GIT_TIMEOUT_S,
                        )
                    finally:
                        release_mutation()

                sparse_applied, report = _create_seat_worktree(
                    project_root,
                    worktree_path,
                    branch=branch,
                    base_commit=base_commit,
                    keep_id=keep_id,
                    after_add=after_add,
                    cow_plan=cow_plan,
                    cow_operation="remint-on-reuse",
                    population_deadline=population_deadline,
                    mutation_deadline=time.monotonic() + SEAT_RESET_GIT_TIMEOUT_S,
                    probe_budget=probe_budget,
                    fail_before_checkout_on_registration_error=True,
                    require_cow=require_cow,
                )
                if private_bytes_before is not None and report is None:
                    raise WorktreeSeatResetRefused(
                        f"cannot replace retired seat {worktree_path.name} without a CoW clone"
                    )
                _verify_existing_seat(
                    project_root,
                    worktree_path,
                    deadline=time.monotonic() + SEAT_RESET_GIT_TIMEOUT_S,
                    probe_budget=probe_budget,
                )
                if restore_paths:
                    _restore_checkout_payload(worktree_path, old_checkout, restore_paths)
                    if probe_budget is not None:
                        probe_budget.full_seat_rollback_verified = False
                if archive_delta:
                    _write_remint_manifest(project_root, worktree_path, payload_paths)
                    _move_checkout_payload(old_checkout, stash_payload, payload_paths)
                    if tracked_patch:
                        os.rename(park / "tracked.patch", stash_root / "tracked.patch")
                        _fsync_directory(park)
                        _fsync_directory(stash_root)
                assert replacement is not None
                os.rename(park, retired)
                try:
                    os.dup2(replacement.fileno(), old_fd, inheritable=True)
                except OSError:
                    os.rename(retired, park)
                    raise
                _fsync_directory(retired.parent)
    except BaseException as exc:
        with _seat_cleanup_budget():
            deadline = _cap_seat_deadline(time.monotonic() + SEAT_RESET_GIT_TIMEOUT_S)
            if park.is_dir():
                try:
                    with _hold_worktree_mutation_lock(project_root, deadline=deadline):
                        with _acquire_worktree_path_transition_fence(
                            worktree_path, shared=False, nonblocking=False,
                            deadline=deadline, common_dir=common,
                        ):
                            _restore_parked_seat(
                                project_root, worktree_path, common=common, deadline=deadline,
                                old_fd=old_fd,
                                replacement_fd=replacement.fileno() if replacement else None,
                            )
                            # Parking can fail before its first rename, after the
                            # occupancy registration has already been released.
                            _adopt_exclusive_lock(
                                old_lock_path, old_fd, registry_root=common, deadline=deadline,
                            )
                except Exception as rollback_error:
                    raise WorktreeSeatError(
                        f"remint failed for {worktree_path.name}: {exc}; rollback failed: "
                        f"{rollback_error}; recovery files at {park}"
                    ) from exc
        if isinstance(exc, WorktreeSeatPayloadMoveRefused):
            raise
        if isinstance(exc, WorktreeSeatUnavailable):
            if (require_cow or cow_plan[0]) and exc.reason == "cow_required":
                raise WorktreeSeatUnavailable(
                    f"retryable CoW remint failed for {worktree_path.name}: {exc}",
                    seat_name=worktree_path.name,
                    reason="cow_remint_failed",
                ) from exc
            raise
        if require_cow and isinstance(exc, Exception):
            raise WorktreeSeatUnavailable(
                f"retryable CoW remint failed for {worktree_path.name}: {exc}",
                seat_name=worktree_path.name, reason="cow_remint_failed",
            ) from exc
        if isinstance(exc, Exception):
            raise WorktreeSeatResetRefused(
                f"cannot remint worktree {worktree_path.name}: {exc}"
            ) from exc
        raise
    finally:
        if replacement is not None:
            replacement.release()

    shutil.rmtree(retired)
    if archive_delta:
        _archive_remint_stash(project_root, worktree_path, stash_root)
    if private_bytes_before is not None:
        import goalflight_seat_cow as cow

        assert population_deadline is not None and report is not None
        report["private_bytes_before_remint"] = private_bytes_before
        try:
            report["private_bytes_after_remint"] = cow.seat_private_bytes(
                worktree_path, report["template_commit"],
                deadline=min(
                    population_deadline,
                    time.monotonic() + SEAT_PREPARATION_PROBE_TIMEOUT_S,
                ),
            )
        except (OSError, subprocess.SubprocessError, WorktreeSeatError) as exc:
            report["private_bytes_after_remint"] = None
            logging.getLogger(__name__).warning("cannot measure reminted seat %s: %s", worktree_path, exc)
        try:
            cow.write_seat_cow_report(worktree_path, report)
        except OSError as exc:
            logging.getLogger(__name__).warning(
                "cannot write reminted seat report for %s: %s", worktree_path, exc,
            )
    if require_cow:
        print(
            f"goalflight seat remint: path={worktree_path} "
            f"generation={(report or {}).get('generation', 'unknown')} "
            f"elapsed_s={time.perf_counter() - remint_started:.3f}",
            file=sys.stderr,
            flush=True,
        )
    return sparse_applied



def _checkout_context_changed_since_report(worktree_path: Path) -> bool:
    """True when checkout configuration may have changed since the CoW report.

    The same-base reuse fast path trusts the seat's existing CoW population. That
    is only valid while the checkout context (eol/autocrlf, attributes, sparse
    profile, shared-repository mode) is unchanged. Any of those can only change
    through these config/attribute files, so if one is newer than the report (or
    cannot be compared) the fast path is skipped and the normal reconcile runs.
    """
    try:
        import goalflight_seat_cow as cow
    except ImportError:
        return True
    git_dir = cow.linked_git_dir(worktree_path)
    if git_dir is None:
        return True
    try:
        report_mtime = (git_dir / cow.REPORT_NAME).stat().st_mtime
    except OSError:
        return True
    common = git_dir
    try:
        commondir = (git_dir / "commondir").read_text(encoding="utf-8").strip()
        if commondir:
            common = (git_dir / commondir).resolve()
    except OSError:
        pass
    candidates = [
        common / "config",
        git_dir / "config.worktree",
        common / "info" / "attributes",
        git_dir / "info" / "sparse-checkout",
        common / "info" / "sparse-checkout",
        Path.home() / ".gitconfig",
        Path(os.environ.get("XDG_CONFIG_HOME") or (Path.home() / ".config")) / "git" / "config",
        Path(os.environ.get("XDG_CONFIG_HOME") or (Path.home() / ".config")) / "git" / "attributes",
    ]
    for candidate in candidates:
        try:
            if candidate.stat().st_mtime >= report_mtime:
                return True
        except FileNotFoundError:
            continue
        except OSError:
            return True
    return False

def _prepare_seat_checkout(
    worktree_path: Path,
    *,
    branch: str,
    base_commit: str,
    keep_id: str,
    project_root: Path | None = None,
    cow_plan: _CowPlan | None = None,
    population_deadline: float | None = None,
    probe_budget: _SeatPreparationProbeBudget | None = None,
) -> None:
    if cow_plan is None and _remint_cow_flag_path().is_file():
        return
    cow_on, cow_reason, cow_pattern = cow_plan or (False, None, None)
    plan_fallback_reason = cow_reason if cow_on else None
    if cow_on:
        import goalflight_seat_cow as cow

        population_deadline = cow._population_deadline(population_deadline)
    deadline_kwargs = (
        {"deadline": population_deadline}
        if population_deadline is not None
        else {}
    )
    population_git_kwargs = (
        {**deadline_kwargs, "population": True}
        if population_deadline is not None
        else {}
    )
    reset_budget_consumer = "seat preparation metadata probes"

    def note_reset_budget_consumer(step: str, started_at: float) -> None:
        nonlocal reset_budget_consumer
        if population_deadline is not None and time.monotonic() > started_at:
            reset_budget_consumer = step

    current_branch_kwargs = (
        {
            "timeout": probe_budget.reserve(
                "pre-reset current branch verification",
                SEAT_PREPARATION_PROBE_TIMEOUT_S,
            )
        }
        if probe_budget is not None
        else population_git_kwargs
    )
    step_started_at = time.monotonic()
    current_branch = _git(
        worktree_path,
        "rev-parse",
        "--abbrev-ref",
        "HEAD",
        **current_branch_kwargs,
    )
    note_reset_budget_consumer("pre-reset current branch verification", step_started_at)
    current_head_kwargs = (
        {
            "timeout": probe_budget.reserve(
                "pre-reset HEAD verification",
                SEAT_PREPARATION_PROBE_TIMEOUT_S,
            )
        }
        if probe_budget is not None
        else population_git_kwargs
    )
    step_started_at = time.monotonic()
    current_head = _git(
        worktree_path, "rev-parse", "HEAD", **current_head_kwargs
    )
    note_reset_budget_consumer("pre-reset HEAD verification", step_started_at)
    step_started_at = time.monotonic()
    tracked_status = (
        _seat_preparation_status_records(
            worktree_path,
            untracked="no",
            step="pre-reset tracked status",
            probe_budget=probe_budget,
        )
        if probe_budget is not None
        else _status_records(
            worktree_path, untracked="no", **deadline_kwargs
        )
    )
    note_reset_budget_consumer("tracked seat status probe", step_started_at)
    needs_checkout = (
        current_branch != branch or current_head != base_commit or tracked_status
    )
    # Payload was renamed out of the checkout at the reset boundary. Check
    # branch occupancy before checkout, which can still refuse a branch held
    # by another worktree. Never clean after that inventory: late paths stay.
    if needs_checkout:
        step_started_at = time.monotonic()
        _ensure_branch_available(
            worktree_path, branch, deadline=population_deadline
        )
        note_reset_budget_consumer("target branch availability check", step_started_at)
        step_started_at = time.monotonic()
        _pin_existing_target_branch(
            worktree_path,
            branch=branch,
            base_commit=base_commit,
            keep_id=keep_id,
            deadline=population_deadline,
        )
        note_reset_budget_consumer("target branch preservation checks", step_started_at)
    if needs_checkout:
        if plan_fallback_reason not in (None, _NO_COW_TEMPLATE):
            raise _cow_population_failure(worktree_path, plan_fallback_reason)
        checkout_env = None
        if current_head != base_commit and "GIT_ATTR_SOURCE" not in os.environ:
            checkout_env = os.environ.copy()
            checkout_env["GIT_ATTR_SOURCE"] = base_commit
        import goalflight_seat_cow as cow

        attributes_changed = False
        if current_head != base_commit:
            attribute_probe_kwargs = (
                {
                    "deadline": time.monotonic()
                    + probe_budget.reserve(
                        "changed-base attribute check",
                        SEAT_PREPARATION_PROBE_TIMEOUT_S,
                    )
                }
                if probe_budget is not None
                else deadline_kwargs
            )
            step_started_at = time.monotonic()
            try:
                attributes_changed = cow._attributes_changed(
                    worktree_path,
                    current_head,
                    base_commit,
                    **attribute_probe_kwargs,
                )
                if attributes_changed and not (
                    cow_on and plan_fallback_reason is None
                ):
                    cow_reason = "conversion:template-attributes"
            except cow.CowFallback as exc:
                attributes_changed = True
                cow_reason = exc.reason
            finally:
                note_reset_budget_consumer(
                    "changed-base attribute check", step_started_at
                )
        existing_cow_report = (
            cow.read_seat_cow_report(worktree_path)
            if cow_on and current_head == base_commit and not tracked_status
            else None
        )
        same_base_clean_cow = bool(
            existing_cow_report is not None
            and existing_cow_report.get("population") == "cow"
            and not _checkout_context_changed_since_report(worktree_path)
        )
        if same_base_clean_cow and plan_fallback_reason == _NO_COW_TEMPLATE:
            # A clean seat with unchanged checkout inputs needs no new clone.
            plan_fallback_reason = None
        if (
            not same_base_clean_cow and cow_reason is None and project_root is not None
            and existing_cow_report and existing_cow_report.get("population") == "cow"
        ):
            generation = cow.open_usable_generation(
                project_root, base_commit=base_commit, pattern=cow_pattern or "/*\n",
                **deadline_kwargs,
            )
            if generation is not None:
                try:
                    if generation.commit == base_commit and generation.gen_id == existing_cow_report.get("generation"):
                        cow._verify_template_context(
                            worktree_path, generation.meta, base_commit, **deadline_kwargs,
                        )
                        same_base_clean_cow = True
                except cow.CowFallback as exc:
                    cow_reason = exc.reason
                finally:
                    generation.release()
        if current_head != base_commit and project_root is not None:
            worktree_config = _git_proc(
                worktree_path,
                "config",
                "--bool",
                "--get",
                "extensions.worktreeConfig",
                **population_git_kwargs,
            )
            if worktree_config is None or worktree_config.returncode not in (0, 1):
                raise WorktreeSeatResetRefused(
                    f"cannot inspect sparse checkout for {worktree_path.name}; "
                    "refusing changed-base reset"
                )
            sparse_config_args = ["config"]
            if (
                worktree_config.returncode == 0
                and worktree_config.stdout.strip().lower() == "true"
            ):
                sparse_config_args.append("--worktree")
            sparse_config = _git_proc(
                worktree_path,
                *sparse_config_args,
                "--bool",
                "--get",
                "core.sparseCheckout",
                **population_git_kwargs,
            )
            if sparse_config is None or sparse_config.returncode not in (0, 1):
                raise WorktreeSeatResetRefused(
                    f"cannot inspect sparse checkout for {worktree_path.name}; "
                    "refusing changed-base reset"
                )
            if (
                sparse_config.returncode == 0
                and sparse_config.stdout.strip().lower() == "true"
            ):
                sparse_pattern = _configured_seat_sparse_pattern(project_root)
                if sparse_pattern is not None and not _sparse_pattern_has_root(
                    sparse_pattern
                ):
                    sparse_pattern = None
                if sparse_pattern is None:
                    _git(
                        worktree_path,
                        "sparse-checkout",
                        "disable",
                        **population_git_kwargs,
                    )
                else:
                    _git(
                        worktree_path,
                        "sparse-checkout",
                        "set",
                        "--no-cone",
                        "--stdin",
                        input_text=sparse_pattern,
                        **population_git_kwargs,
                    )
        cow_pattern = cow_pattern or "/*\n"
        cow_result: dict | None = None
        checkout_kwargs = _reset_checkout_kwargs(
            population_deadline,
            consumed_step=reset_budget_consumer,
            population=population_deadline is not None,
        )
        use_cow = cow_on and plan_fallback_reason != _NO_COW_TEMPLATE
        cow_report = None
        if use_cow:
            if project_root is None:
                project_root = _git_common_dir(
                    worktree_path, deadline=population_deadline
                ).parent
            cow_report = cow.read_seat_cow_report(worktree_path)
            legacy_payload = (
                cow_report is None or cow_report.get("population") != "cow"
            )
            stale_cow_context = (
                current_head == base_commit
                and cow_report is not None
                and cow_report.get("population") == "cow"
                and not same_base_clean_cow
            )
            sparse_state = _git_proc(
                worktree_path,
                "config", "--bool", "--get", "core.sparseCheckout",
                **population_git_kwargs,
            )
            if sparse_state is None or sparse_state.returncode not in (0, 1):
                raise WorktreeSeatResetRefused(
                    f"cannot inspect sparse checkout for {worktree_path.name}; refusing reset"
                )
            sparse = (
                sparse_state.returncode == 0
                and sparse_state.stdout.strip().lower() == "true"
            )
            configured_pattern = _configured_seat_sparse_pattern(project_root)
            if sparse and (
                configured_pattern is None
                or not _sparse_pattern_has_root(configured_pattern)
            ):
                raise _cow_population_failure(
                    worktree_path, "sparse seat has no usable CoW profile"
                )
            cow_pattern = configured_pattern if sparse else "/*\n"
            # A branch-only handoff reuses the already clean payload. Changed
            # bases keep b-1643's index-refresh path unless Git requires a
            # fresh clone to handle checkout attributes or sparse state. A
            # legacy plain payload gets a fresh clone so its private extents
            # are replaced without rewriting every file.
            _set_seat_branch_head(
                worktree_path, branch, base_commit, deadline=population_deadline,
            )
            if (
                current_head != base_commit
                or tracked_status
                or plan_fallback_reason
                or legacy_payload
                or stale_cow_context
            ):
                step_started_at = time.monotonic()
                cow_result = _rematerialize_seat_checkout(
                    worktree_path,
                    checkout_env=checkout_env,
                    previous_head=(
                        None
                        if current_head == base_commit
                        and (
                            plan_fallback_reason
                            or legacy_payload
                            or stale_cow_context
                        )
                        else current_head
                    ),
                    project_root=project_root,
                    base_commit=base_commit,
                    pattern=cow_pattern,
                    sparse_checkout=sparse,
                    cow_enabled=True,
                    force_clone=bool(tracked_status or (
                        current_head == base_commit
                        and (
                            plan_fallback_reason
                            or legacy_payload
                            or stale_cow_context
                        )
                    )),
                    **(population_git_kwargs or checkout_kwargs),
                )
                note_reset_budget_consumer(
                    "CoW seat rematerialization", step_started_at
                )
                if cow_result is not None:
                    cow_result = _finish_cow_checkout(
                        worktree_path,
                        cow_result,
                        project_root=project_root,
                        base_commit=base_commit,
                        pattern=cow_pattern,
                        sparse=sparse,
                        **population_git_kwargs,
                    )
            cow_reason = (
                None
                if cow_result is not None
                else "tracked-changes"
                if tracked_status
                else "base-changed"
                if current_head != base_commit
                else plan_fallback_reason
            )
        else:
            _refuse_forced_checkout_overwrites(
                worktree_path,
                head=current_head,
                target=base_commit,
                deadline=population_deadline,
            )
            _plain_checkout_forbidden(worktree_path, "checkout --force")
            _git(
                worktree_path,
                "-c",
                "submodule.recurse=false",
                "checkout",
                "--no-overwrite-ignore",
                "-f",
                "-B",
                branch,
                base_commit,
                env=checkout_env,
                **checkout_kwargs,
                identity_probe_budget=probe_budget,
            )
        if not use_cow and attributes_changed:
            _rematerialize_seat_checkout(
                worktree_path,
                checkout_env=checkout_env,
                previous_head=current_head,
                cow_enabled=False,
                **(population_git_kwargs or checkout_kwargs),
            )
        reset_status = (
            _seat_preparation_status_records(
                worktree_path,
                untracked="no",
                step="post-checkout tracked status",
                probe_budget=probe_budget,
            )
            if probe_budget is not None
            else _status_records(
                worktree_path, untracked="no", **deadline_kwargs
            )
        )
        tracked_leftovers = sorted(
            {
                path
                for status, paths in reset_status
                if status != "??"
                for path in paths
            }
        )
        if tracked_leftovers:
            # A branch switch can leave same-blob files stale when attributes
            # changed. Remove only tracked leaves through no-follow directory
            # descriptors so checkout-index recreates them from the target index.
            if (
                not hasattr(os, "O_DIRECTORY")
                or not hasattr(os, "O_NOFOLLOW")
                or os.open not in getattr(os, "supports_dir_fd", set())
                or os.unlink not in getattr(os, "supports_dir_fd", set())
            ):
                raise WorktreeSeatResetRefused(
                    "cannot safely refresh tracked paths after checkout"
                )
            directory_flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
            root_fd = os.open(worktree_path, directory_flags)
            try:
                for relative_path in tracked_leftovers:
                    components = relative_path.split("/")
                    if any(component in {"", ".", ".."} for component in components):
                        raise WorktreeSeatResetRefused(
                            f"unsafe tracked path after checkout: {relative_path!r}"
                        )
                    parent_fd = os.dup(root_fd)
                    try:
                        for component in components[:-1]:
                            next_fd = os.open(
                                component,
                                directory_flags,
                                dir_fd=parent_fd,
                            )
                            os.close(parent_fd)
                            parent_fd = next_fd
                        os.unlink(components[-1], dir_fd=parent_fd)
                    finally:
                        os.close(parent_fd)
            finally:
                os.close(root_fd)
            _refuse_forced_checkout_overwrites(
                worktree_path,
                head=base_commit,
                target=base_commit,
                deadline=population_deadline,
            )
            _plain_checkout_forbidden(worktree_path, "checkout-index --force")
            _git(
                worktree_path,
                "checkout-index",
                "--force",
                "--ignore-skip-worktree-bits",
                "--",
                *tracked_leftovers,
                env=checkout_env,
                **checkout_kwargs,
                identity_probe_budget=probe_budget,
            )
        if cow_result is None and (
            not same_base_clean_cow
            or stat.S_IMODE(worktree_path.stat().st_mode) != cow._checkout_directory_mode()
        ):
            cow.normalize_checkout_modes(
                worktree_path,
                preserve_root_mode=(cow_reason == "shared-repository-mode-unsupported"),
                **deadline_kwargs,
            )
        if cow_result is not None:
            cow_result["operation"] = "reuse"
        if (
            cow_on
            and cow_result is None
            and cow_report is not None
            and cow_report.get("population") == "cow"
        ):
            # Index-refresh reuse keeps the existing shared payload; preserve
            # its CoW evidence instead of labeling it a plain population.
            cow_report = {
                **cow_report,
                "base_commit": base_commit,
                "operation": "reuse",
            }
            _report_cow_population(
                worktree_path,
                enabled=True,
                pattern=cow_pattern,
                operation="reuse",
                cow_result=cow_report,
                reason=None,
            )
        else:
            _report_cow_population(
                worktree_path,
                enabled=cow_on,
                pattern=cow_pattern,
                operation="reuse",
                cow_result=cow_result,
                reason=(
                    cow_reason
                    if attributes_changed
                    else plan_fallback_reason
                    if plan_fallback_reason is not None
                    else "base-changed"
                    if cow_on and current_head != base_commit
                    else cow_reason
                ),
            )


def _ensure_branch_available(
    worktree_path: Path, branch: str, *, deadline: float | None = None
) -> None:
    branch_owner = _worktree_checking_out_branch(
        worktree_path, branch, deadline=deadline
    )
    if (
        branch_owner is not None
        and branch_owner.resolve(strict=False)
        != worktree_path.resolve(strict=False)
    ):
        raise _dispatch_branch_in_use(
            branch_owner, project_root=worktree_path, branch=branch
        )


def _set_seat_branch_head(
    worktree_path: Path,
    branch: str,
    commit: str,
    *,
    deadline: float | None = None,
) -> None:
    """Move a seat branch without asking checkout to write the worktree."""
    ref = f"refs/heads/{branch}"
    kwargs = {"deadline": deadline} if deadline is not None else {}
    current = _git_proc(
        worktree_path,
        "rev-parse", "--verify", "--quiet", f"{ref}^{{commit}}",
        **kwargs,
    )
    if current is None or current.returncode not in (0, 1):
        raise WorktreeSeatResetRefused(
            f"cannot inspect target branch {branch}; refusing reset"
        )
    old = current.stdout.strip() if current.returncode == 0 else ""
    if old != commit:
        updated = _git_proc(
            worktree_path, "update-ref", ref, commit, old, **kwargs,
        )
        if updated is None or updated.returncode != 0:
            detail = (
                (updated.stderr or updated.stdout).strip()
                if updated is not None
                else "git could not run"
            )
            raise WorktreeSeatResetRefused(
                f"cannot move target branch {branch}: {detail or 'ref changed'}"
            )
    _git(worktree_path, "symbolic-ref", "HEAD", ref, **kwargs)
    if _git(worktree_path, "rev-parse", "HEAD", **kwargs) != commit:
        raise WorktreeSeatResetRefused(
            f"target branch {branch} did not move to {commit}"
        )


def _assert_seat_on_named_branch(
    worktree_path: Path,
    *,
    seat_name: str,
    branch: str,
    deadline: float | None = None,
    timeout: float | None = None,
) -> str:
    kwargs = (
        {"deadline": deadline}
        if deadline is not None
        else {"timeout": timeout}
        if timeout is not None
        else {}
    )
    actual = _git(worktree_path, "rev-parse", "--abbrev-ref", "HEAD", **kwargs)
    if actual == "HEAD":
        raise WorktreeSeatError(
            f"worktree {seat_name} is detached after prepare; "
            "refusing to hand a detached HEAD to a worker"
        )
    if actual != branch:
        raise WorktreeSeatError(
            f"worktree {seat_name} checked out {actual!r}, expected {branch!r}"
        )
    return actual


def _update_ref_and_verify(
    cwd: Path,
    ref: str,
    commit: str,
    *,
    old: str = "",
) -> None:
    """Create one keep/quarantine ref and verify it before any reset."""
    _git(cwd, "update-ref", "--create-reflog", ref, commit, old)
    verified = _git_proc(cwd, "rev-parse", "--verify", f"{ref}^{{commit}}")
    if verified is None or verified.returncode != 0 or verified.stdout.strip() != commit:
        raise WorktreeSeatResetRefused(
            f"ref {ref} did not verify after creation; refusing reset"
        )


def _precheck_quarantine_worktree(
    worktree_path: Path,
    *,
    seat_name: str,
    timeout: float | None = None,
    probe_budget: _SeatPreparationProbeBudget | None = None,
) -> tuple[list[str], list[tuple[str, tuple[str, ...]]], list[str], bool]:
    hidden_entries = _nul_paths(
        _git_nul(worktree_path, "ls-files", "-v", "-z", timeout=timeout)
    )
    sparse_config = _git_proc(
        worktree_path,
        "config",
        "--worktree",
        "--bool",
        "--get",
        "core.sparseCheckout",
        timeout=timeout,
    )
    sparse_config_error = sparse_config is None or sparse_config.returncode not in (0, 1)
    sparse_checkout_enabled = bool(
        not sparse_config_error
        and sparse_config is not None
        and sparse_config.returncode == 0
        and sparse_config.stdout.strip().lower() == "true"
    )
    for entry in hidden_entries:
        if len(entry) < 3 or entry[1] != " ":
            raise WorktreeSeatResetRefused(
                f"malformed hidden index entry in dirty worktree {seat_name}; "
                "refusing reset"
            )
        tag, path = entry[0], entry[2:]
        if tag.islower():
            raise WorktreeSeatResetRefused(
                f"dirty worktree {seat_name} has hidden index entry {path!r}; "
                "refusing reset"
            )
        if tag != "S":
            continue
        if not sparse_checkout_enabled:
            raise WorktreeSeatResetRefused(
                f"dirty worktree {seat_name} has hidden index entry {path!r}; "
                "refusing reset"
            )
        try:
            (worktree_path / path).lstat()
        except FileNotFoundError:
            continue
        except OSError as exc:
            raise WorktreeSeatResetRefused(
                f"cannot inspect sparse path {path!r} in dirty worktree "
                f"{seat_name}; refusing reset"
            ) from exc
        raise WorktreeSeatResetRefused(
            f"dirty worktree {seat_name} has hidden index entry {path!r}; "
            "refusing reset"
        )

    status_env = {**os.environ, "GIT_OPTIONAL_LOCKS": "0"}
    records = (
        _seat_preparation_status_records(
            worktree_path,
            untracked="all",
            step="pre-reset quarantine status",
            probe_budget=probe_budget,
            env=status_env,
        )
        if probe_budget is not None
        else _status_records(
            worktree_path,
            timeout=timeout,
            env=status_env,
        )
    )
    submodule_paths = set()
    for entry in _nul_paths(
        _git_nul(worktree_path, "ls-files", "--stage", "-z", timeout=timeout)
    ):
        metadata, separator, path = entry.partition("\t")
        fields = metadata.split()
        if not separator or len(fields) != 3:
            raise WorktreeSeatResetRefused(
                f"malformed index entry in dirty worktree {seat_name}; refusing reset"
            )
        if fields[0] == "160000":
            submodule_paths.add(path)
    for record in records:
        _status, paths = record
        if any(
            path == submodule or path.startswith(submodule + "/")
            for path in paths
            for submodule in submodule_paths
        ):
            raise WorktreeSeatResetRefused(
                f"dirty worktree {seat_name} has dirty submodule; refusing reset"
            )

    reserved_untracked = list(
        dict.fromkeys(
            path
            for status, paths in records
            if status == "??"
            for path in paths
            if is_reserved_seat_notes_path(path)
        )
    )
    product = [record for record in records if _status_is_product(record)]
    staged_and_worktree = [
        record
        for record in product
        if record[0][0] not in {" ", "?"}
        and record[0][1] not in {" ", "?"}
    ]
    if staged_and_worktree:
        raise WorktreeSeatResetRefused(
            f"dirty worktree {seat_name} has separate staged and working versions "
            "that cannot be represented by one quarantine commit; refusing reset"
        )

    dirty_paths = list(
        dict.fromkeys(path for record in product for path in _status_tree_paths(record))
    )
    tracked_paths = _nul_paths(
        _git_nul(worktree_path, "ls-files", "-z", timeout=timeout)
    )
    attribute_paths = tuple(dict.fromkeys((*tracked_paths, *dirty_paths)))
    if attribute_paths:
        # A clean lfs-filtered file is safe: status confirms that its worktree
        # bytes are the smudge of the pinned pointer, and the LFS object lives
        # in the common .git/lfs/objects shared by all worktrees. Other clean
        # filters may be lossy, so they retain the seat.
        attributes = _git_nul(
            worktree_path,
            "check-attr",
            "-z",
            "--stdin",
            "filter",
            "working-tree-encoding",
            "eol",
            "text",
            input_text="\0".join(attribute_paths) + "\0",
            timeout=timeout,
        )
        fields = attributes.split("\0")
        if fields and fields[-1] == "":
            fields.pop()
        if len(fields) % 3:
            raise WorktreeSeatResetRefused(
                f"malformed Git attributes in dirty worktree {seat_name}; refusing reset"
            )
        dirty_set = set(dirty_paths)
        lfs_paths: list[str] = []
        for index in range(0, len(fields), 3):
            path, attribute, value = fields[index : index + 3]
            active_filter = attribute == "filter" and value not in {
                "",
                "unspecified",
                "unset",
            }
            if active_filter and (value != "lfs" or path in dirty_set):
                raise WorktreeSeatResetRefused(
                    f"dirty worktree {seat_name} path {path!r} uses active "
                    f"filter {value!r}; refusing reset"
                )
            if active_filter and value == "lfs":
                lfs_paths.append(path)
            if path not in dirty_set:
                continue
            reencodes = False
            if attribute == "working-tree-encoding":
                reencodes = value not in {"", "unspecified", "unset"}
            elif (
                attribute == "eol" and value in {"lf", "crlf"}
            ) or (attribute == "text" and value in {"set", "auto"}):
                try:
                    data = (worktree_path / path).read_bytes()
                except OSError:
                    reencodes = True
                else:
                    if attribute == "eol":
                        reencodes = (
                            b"\r\n" in data
                            if value == "lf"
                            else b"\n" in data.replace(b"\r\n", b"")
                        )
                    else:
                        reencodes = b"\r\n" in data and (
                            value == "set" or b"\x00" not in data
                        )
            if not reencodes:
                continue
            raise WorktreeSeatResetRefused(
                f"dirty worktree {seat_name} path {path!r} uses active "
                f"{attribute} {value!r}; refusing reset"
            )
        if lfs_paths:
            _prove_lfs_objects(worktree_path, lfs_paths, timeout=timeout)
    return reserved_untracked, product, dirty_paths, sparse_checkout_enabled


def _verify_quarantine_paths(
    worktree_path: Path,
    paths: Sequence[str],
    *,
    env: dict[str, str],
) -> None:
    """Check the quarantine index against the deployed diff pathspecs."""
    deadline = time.monotonic() + SEAT_RESET_GIT_TIMEOUT_S
    verification_paths = tuple(dict.fromkeys(paths))
    if not verification_paths:
        return

    first_path = verification_paths[0]
    if time.monotonic() >= deadline:
        raise WorktreeSeatResetRefused(
            f"cannot verify quarantined path {first_path!r} "
            "(quarantine diff deadline expired); refusing reset"
        )
    pathspec_environment = (
        "GIT_ICASE_PATHSPECS",
        "GIT_GLOB_PATHSPECS",
        "GIT_NOGLOB_PATHSPECS",
        "GIT_LITERAL_PATHSPECS",
    )
    if any(name in env for name in pathspec_environment):
        pathspec_paths = verification_paths
    else:
        pathspec_paths = tuple(
            path
            for path in verification_paths
            if any(char in path for char in "*?[\\") or path.startswith(":")
        )
    pathspec_path_set = set(pathspec_paths)
    raw_paths = tuple(
        path for path in verification_paths if path not in pathspec_path_set
    )
    if raw_paths:
        try:
            # `git diff` here does not accept --pathspec-from-file. One raw NUL
            # diff avoids per-path Git processes and lets Python compare literal
            # path bytes, including newlines and non-UTF-8.
            raw_result = _git_proc(
                worktree_path,
                "diff",
                "--raw",
                "-z",
                "--no-ext-diff",
                "--no-renames",
                env=env,
                timeout=SEAT_RESET_GIT_TIMEOUT_S,
                deadline=deadline,
                path_bytes=True,
            )
        except Exception as exc:
            detail = str(exc).strip() or type(exc).__name__
            raise WorktreeSeatResetRefused(
                f"cannot verify quarantined path {first_path!r} ({detail}); "
                "refusing reset"
            ) from exc

        if raw_result is None:
            raise WorktreeSeatResetRefused(
                f"cannot verify quarantined path {first_path!r} "
                "(git diff could not run); refusing reset"
            )
        if raw_result.returncode != 0:
            detail = (
                (raw_result.stderr or raw_result.stdout or "").strip()
                or "git diff failed"
            )
            raise WorktreeSeatResetRefused(
                f"cannot verify quarantined path {first_path!r} ({detail}); "
                "refusing reset"
            )
        if raw_result.stderr:
            raise WorktreeSeatResetRefused(
                f"cannot verify quarantined path {first_path!r} "
                f"(git diff wrote to stderr: {raw_result.stderr.strip()!r}); "
                "refusing reset"
            )
        raw_diff = raw_result.stdout
        if time.monotonic() >= deadline:
            raise WorktreeSeatResetRefused(
                f"cannot verify quarantined path {first_path!r} "
                "(quarantine diff deadline expired); refusing reset"
            )
        if raw_diff:
            fields = raw_diff.split("\0")
            if fields[-1] != "" or (len(fields) - 1) % 2:
                raise WorktreeSeatResetRefused(
                    f"cannot verify quarantined path {first_path!r} "
                    "(malformed raw diff output); refusing reset"
                )
            changed_paths: set[bytes] = set()
            for index in range(0, len(fields) - 1, 2):
                header, path = fields[index : index + 2]
                if not header.startswith(":"):
                    raise WorktreeSeatResetRefused(
                        f"cannot verify quarantined path {first_path!r} "
                        "(malformed raw diff record); refusing reset"
                    )
                changed_paths.add(os.fsencode(path))

            verification_by_bytes = {
                os.fsencode(path.rstrip("/")): path for path in raw_paths
            }
            for changed_path in sorted(changed_paths):
                candidate = changed_path
                while True:
                    path = verification_by_bytes.get(candidate)
                    if path is not None:
                        raise WorktreeSeatResetRefused(
                            f"temporary quarantine index does not match worktree path "
                            f"{path!r}; refusing reset"
                        )
                    separator = candidate.rfind(b"/")
                    if separator < 0:
                        break
                    candidate = candidate[:separator]

    # Check pathspecs last: Git's deployed pathspec behavior can match siblings
    # beyond the literal paths represented in the raw diff.
    for path in pathspec_paths:
        if time.monotonic() >= deadline:
            raise WorktreeSeatResetRefused(
                f"cannot verify quarantined path {path!r} "
                "(quarantine diff deadline expired); refusing reset"
            )
        try:
            verified = _git_proc(
                worktree_path,
                "diff",
                "--quiet",
                "--no-ext-diff",
                "--",
                path,
                env=env,
                timeout=SEAT_RESET_GIT_TIMEOUT_S,
                deadline=deadline,
            )
        except Exception as exc:
            detail = str(exc).strip() or type(exc).__name__
            raise WorktreeSeatResetRefused(
                f"cannot verify quarantined path {path!r} ({detail}); "
                "refusing reset"
            ) from exc
        if verified is None or verified.returncode != 0 or verified.stderr:
            detail = "git diff found differences"
            if verified is not None:
                if verified.returncode == 0 and verified.stderr:
                    detail = f"git diff wrote to stderr: {verified.stderr.strip()!r}"
                else:
                    detail = (verified.stderr or verified.stdout or "").strip() or detail
            raise WorktreeSeatResetRefused(
                f"temporary quarantine index does not match worktree path "
                f"{path!r} ({detail}); refusing reset"
            )
    if time.monotonic() >= deadline:
        raise WorktreeSeatResetRefused(
            f"cannot verify quarantined path {first_path!r} "
            "(quarantine diff deadline expired); refusing reset"
        )


def _quarantine_dirty_worktree(
    worktree_path: Path,
    *,
    seat_name: str,
    abandoned_dispatch_id: str,
    precheck: tuple[
        list[str], list[tuple[str, tuple[str, ...]]], list[str], bool
    ]
    | None = None,
    stashed_untracked_paths: Sequence[str] = (),
) -> str | None:
    if precheck is None:
        precheck = _precheck_quarantine_worktree(
            worktree_path,
            seat_name=seat_name,
        )
    reserved_untracked, product, dirty_paths, sparse_checkout_enabled = precheck
    stashed_roots = _checkout_payload_path_roots(stashed_untracked_paths)
    if stashed_roots:
        stashed_status_paths = {
            path
            for status, paths in product
            if status == "??"
            for path in paths
            if any(
                path == root or path.startswith(root + "/")
                for root in stashed_roots
            )
        }
        reserved_untracked = [
            path
            for path in reserved_untracked
            if not any(
                path == root or path.startswith(root + "/")
                for root in stashed_roots
            )
        ]
        product = [
            (status, remaining)
            for status, paths in product
            if (
                remaining := tuple(
                    path
                    for path in paths
                    if status != "??"
                    or not any(
                        path == root or path.startswith(root + "/")
                        for root in stashed_roots
                    )
                )
            )
        ]
        dirty_paths = [path for path in dirty_paths if path not in stashed_status_paths]
    if not product:
        return None

    # Seed the temporary index from the real index so staged content, including
    # force-added ignored files, is preserved. Sparse seats need --sparse so
    # edits and untracked files under excluded paths are included.
    with tempfile.TemporaryDirectory(prefix="goalflight-quarantine-") as temporary:
        temporary_index = Path(temporary) / "index"
        real_index = Path(_git(worktree_path, "rev-parse", "--git-path", "index"))
        if not real_index.is_absolute():
            real_index = (worktree_path / real_index).resolve()
        try:
            shutil.copyfile(real_index, temporary_index)
        except OSError as exc:
            raise WorktreeSeatResetRefused(
                f"cannot copy real index for quarantine: {exc}; refusing reset"
            ) from exc
        index_env = {**os.environ, "GIT_INDEX_FILE": str(temporary_index)}
        _stage_worktree_snapshot(
            worktree_path, index_env=index_env,
            sparse_checkout_enabled=sparse_checkout_enabled,
        )
        staged_status = _parse_porcelain_z(
            _git_nul(
                worktree_path,
                "status",
                "--porcelain=v1",
                "-z",
                "--no-renames",
                "--untracked-files=all",
                "--ignore-submodules=none",
                env=index_env,
            )
        )
        worktree_changes = [
            record
            for record in staged_status
            if _status_is_product(record)
            and (record[0] == "??" or record[0][1] not in {" ", "?"})
        ]
        if worktree_changes:
            changed_paths = list(
                dict.fromkeys(
                    path for _status, paths in worktree_changes for path in paths
                )
            )
            raise WorktreeSeatResetRefused(
                f"temporary quarantine index does not match worktree path(s) "
                f"{changed_paths!r}; refusing reset"
            )
        verification_paths = tuple(
            dict.fromkeys(path for _status, paths in product for path in paths)
        )
        _verify_quarantine_paths(
            worktree_path, verification_paths, env=index_env
        )
        if reserved_untracked:
            _git(
                worktree_path,
                "reset",
                "-q",
                "--pathspec-from-file=-",
                "--pathspec-file-nul",
                input_text="\0".join(reserved_untracked) + "\0",
                env=index_env,
            )
        tree = _git(worktree_path, "write-tree", env=index_env)
    parent = _git(worktree_path, "rev-parse", "HEAD")
    parent_tree = _git(worktree_path, "rev-parse", "HEAD^{tree}")
    if tree == parent_tree:
        raise WorktreeSeatError(
            f"dirty worktree {seat_name} cannot be represented by a branch commit; refusing reset"
        )

    stamp = str(time.time_ns())
    safe_dispatch_id = (
        re.sub(r"[^A-Za-z0-9._-]+", "-", str(abandoned_dispatch_id))
        .strip(".-")
        or "unknown-dispatch"
    )
    message = (
        f"quarantine abandoned {seat_name}\n\n"
        f"Previous dispatch: {abandoned_dispatch_id}\n"
    )
    commit_env = os.environ.copy()
    commit_env.update(
        {
            "GIT_AUTHOR_NAME": "Goal Flight Quarantine",
            "GIT_AUTHOR_EMAIL": "goal-flight-quarantine@invalid",
            "GIT_COMMITTER_NAME": "Goal Flight Quarantine",
            "GIT_COMMITTER_EMAIL": "goal-flight-quarantine@invalid",
        }
    )
    commit = _git(
        worktree_path,
        "commit-tree",
        tree,
        "-p",
        parent,
        input_text=message,
        env=commit_env,
    )
    changed = _git(
        worktree_path,
        "diff-tree",
        "--no-commit-id",
        "--name-only",
        "-r",
        parent,
        commit,
    )
    if not changed:
        raise WorktreeSeatError(
            f"quarantine commit for dirty worktree {seat_name} is empty; refusing reset"
        )
    branch = (
        f"{QUARANTINE_REF_PREFIX}/{seat_name}-{safe_dispatch_id}-"
        f"{stamp}-{commit[:12]}"
    )
    _update_ref_and_verify(worktree_path, f"refs/heads/{branch}", commit, old="")
    dirty_ref = _keep_ref_under(worktree_path, safe_dispatch_id, f"dirty-{stamp}-{commit[:12]}")
    _update_ref_and_verify(worktree_path, dirty_ref, commit, old="")
    tree_paths = _tree_paths(worktree_path, dirty_ref)
    missing_paths = sorted(set(dirty_paths) - tree_paths)
    if missing_paths:
        raise WorktreeSeatResetRefused(
            f"dirty ref {dirty_ref} is missing status paths {missing_paths!r}; "
            "refusing reset"
        )
    return branch


def _stage_worktree_snapshot(
    worktree_path: Path,
    *,
    index_env: dict[str, str],
    sparse_checkout_enabled: bool,
) -> str:
    """Stage the full worktree into a private index using quarantine flags."""
    add_args = ["add"]
    if sparse_checkout_enabled:
        add_args.append("--sparse")
    add_args.extend(["-A", "--", "."])
    _git(worktree_path, *add_args, env=index_env)
    return _git(worktree_path, "write-tree", env=index_env).strip()


def _restore_quarantined_worktree(
    worktree_path: Path,
    *,
    quarantine_ref: str,
    expected_head: str,
) -> None:
    """Restore a preserved tree without moving HEAD or changing its refs."""
    commit = _git(
        worktree_path, "rev-parse", "--verify", f"{quarantine_ref}^{{commit}}"
    )
    parent = _git(worktree_path, "rev-parse", "--verify", f"{commit}^")
    if parent != expected_head:
        raise WorktreeSeatResetRefused(
            f"quarantine ref {quarantine_ref} does not descend from saved head "
            f"{expected_head}; refusing resume restore"
        )
    head_before = _git(worktree_path, "rev-parse", "HEAD")
    if head_before != expected_head:
        raise WorktreeSeatResetRefused(
            f"worktree {worktree_path.name} is at {head_before}, expected saved head "
            f"{expected_head}; refusing resume restore"
        )
    target_tree = _git(worktree_path, "rev-parse", "--verify", f"{commit}^{{tree}}")

    # No-overlay checkout removes tracked paths absent from the snapshot.
    # Reset only the index afterward so edits remain unstaged and additions
    # remain untracked, matching the pre-quarantine working tree.
    _git(worktree_path, "checkout", "--no-overlay", commit, "--", ".")
    _git(worktree_path, "reset", "-q", "HEAD", "--", ".")
    if _git(worktree_path, "rev-parse", "HEAD") != head_before:
        raise WorktreeSeatResetRefused(
            f"restoring {quarantine_ref} moved HEAD in {worktree_path.name}; refusing resume"
        )

    sparse_config = _git_proc(
        worktree_path,
        "config",
        "--bool",
        "--get",
        "core.sparseCheckout",
    )
    if sparse_config is None or sparse_config.returncode not in (0, 1):
        detail = (
            (sparse_config.stderr or sparse_config.stdout).strip()
            if sparse_config is not None
            else "git config could not run"
        ) or (
            f"exit {sparse_config.returncode}"
            if sparse_config is not None
            else "unknown error"
        )
        raise WorktreeSeatResetRefused(
            f"cannot inspect sparse checkout state for {worktree_path.name}: {detail}"
        )
    sparse_checkout_enabled = (
        sparse_config.returncode == 0
        and sparse_config.stdout.strip().lower() == "true"
    )

    with tempfile.TemporaryDirectory(prefix="goalflight-restore-") as temporary:
        temporary_index = Path(temporary) / "index"
        if sparse_checkout_enabled:
            real_index = Path(_git(worktree_path, "rev-parse", "--git-path", "index"))
            if not real_index.is_absolute():
                real_index = (worktree_path / real_index).resolve()
            try:
                shutil.copyfile(real_index, temporary_index)
            except OSError as exc:
                raise WorktreeSeatResetRefused(
                    f"cannot copy sparse index for restore validation: {exc}"
                ) from exc
        index_env = {**os.environ, "GIT_INDEX_FILE": str(temporary_index)}
        if not sparse_checkout_enabled:
            _git(worktree_path, "read-tree", "--empty", env=index_env)
        add_args = ["add", "-A", "-f"]
        if sparse_checkout_enabled:
            add_args.append("--sparse")
        add_args.extend(
            ["--", ".", ":(exclude).goal-flight", ":(exclude).goal-flight/**"]
        )
        _git(worktree_path, *add_args, env=index_env)
        restored_tree = _git(worktree_path, "write-tree", env=index_env)
        if restored_tree != target_tree:
            raise WorktreeSeatResetRefused(
                f"restored worktree {worktree_path.name} does not match quarantine "
                f"tree {target_tree} from {quarantine_ref}; got {restored_tree}"
            )


class _RepoCleanReport:
    """Repository-level stale-registration snapshot taken under the allocation lock."""

    def __init__(self, items: list[str], *, repo: Path) -> None:
        self.items = tuple(items)
        self.repo = repo

    @property
    def clean(self) -> bool:
        return not self.items

    @property
    def reason(self) -> str:
        return _not_clean_reason(self.repo, self.items)


def _normalized_path(path: Path | str) -> str:
    text = os.fspath(path)
    try:
        return os.path.normpath(os.path.realpath(text))
    except OSError:
        return os.path.normpath(os.path.abspath(text))


def _checkout_path_from_gitdir(gitdir_file: Path, recorded: str) -> Path | None:
    text = recorded.strip()
    if not text or "\n" in text or "\x00" in recorded:
        return None
    recorded_path = Path(text)
    if not recorded_path.is_absolute():
        recorded_path = gitdir_file.parent / recorded_path
    return recorded_path.parent


def _admin_dir_checkout(admin: Path) -> tuple[str, Path | None]:
    """Return ``(state, checkout)`` for one git admin directory.

    ``checkout_missing`` is used only when a readable gitdir names a checkout
    path and that path is absent. A missing, empty, unreadable, or unparsable
    gitdir leaves the checkout location unknown.
    """
    gitdir = Path(admin) / "gitdir"
    try:
        recorded = gitdir.read_text(encoding="utf-8")
    except FileNotFoundError:
        return "gitdir_missing", None
    except (OSError, UnicodeError):
        return "gitdir_unreadable", None
    if "\x00" in recorded or "\n" in recorded.strip():
        return "gitdir_unparsable", None
    if not recorded.strip():
        return "gitdir_empty", None
    checkout = _checkout_path_from_gitdir(gitdir, recorded)
    if checkout is None:
        return "gitdir_unparsable", None
    presence = _path_presence(checkout)
    if presence == "present":
        return "present", checkout
    if presence == "absent":
        return "checkout_missing", checkout
    return "occupancy_unknown", checkout


def _present_seat_realpaths(project_root: Path) -> set[str] | None:
    """Realpaths of present managed seats. None when the seat root cannot be listed."""
    root = repository_worktree_root(project_root)
    presence = _path_presence(root)
    if presence == "absent":
        return set()
    if presence != "present":
        return None
    found: set[str] = set()

    def consider(path: Path) -> None:
        if path.name.startswith(".") or not is_captive_seat_name(path.name):
            return
        try:
            info = os.lstat(path)
        except OSError:
            return
        if stat.S_ISLNK(info.st_mode) or not stat.S_ISDIR(info.st_mode):
            return
        if _path_presence(path) != "present":
            return
        verdict, _reason = managed_worktree_path_verdict(path, project_root=project_root)
        if verdict == YES:
            found.add(_normalized_path(path))

    try:
        children = list(root.iterdir())
    except OSError:
        return None
    for child in children:
        if child.name.startswith("."):
            continue
        try:
            info = os.lstat(child)
        except OSError:
            continue
        if stat.S_ISLNK(info.st_mode) or not stat.S_ISDIR(info.st_mode):
            continue
        if is_captive_seat_name(child.name):
            consider(child)
            continue
        try:
            nested = list(child.iterdir())
        except OSError:
            continue
        for seat in nested:
            consider(seat)
    return found


def _known_worktree_realpaths(project_root: Path) -> set[str] | None:
    """Existing checkouts git lists. None when the list itself fails."""
    try:
        output = _git(project_root, "worktree", "list", "--porcelain")
    except (WorktreeSeatError, OSError):
        return None
    found: set[str] = set()
    for line in output.splitlines():
        if not line.startswith("worktree "):
            continue
        path = Path(line[len("worktree ") :])
        if _path_presence(path) == "present":
            found.add(_normalized_path(path))
    return found


def _canonical_lock_dispatch_is_terminal(record: dict) -> bool:
    """Require a final raw dispatch state and explicit proof the worker stopped."""
    liveness = [record[key] for key in ("worker_alive", "worker_still_alive") if key in record]
    final_states = goalflight_dispatch_states.TERMINAL_STATES - (
        goalflight_dispatch_states.SALVAGE_NEEDED_STATES
        | goalflight_dispatch_states.WEDGED_TERMINAL_RECORD_STATES
        | goalflight_dispatch_states.LIVENESS_RECHECK_STATES
        | {"stalled", "controller_dead"}
    )
    return (
        record.get("state") in final_states
        and bool(liveness)
        and all(value is False for value in liveness)
    )


def _lock_holder_is_gone(holder: dict) -> bool:
    """Require the recorded holder's exact process generation to be gone."""
    pid = holder.get("pid")
    token = holder.get("start_token")
    if isinstance(pid, bool) or not isinstance(pid, int) or pid <= 0:
        return False
    if not isinstance(token, str) or not token:
        return False
    return goalflight_compat.process_identity_matches(pid, token) is False


def _canonical_missing_record_is_proven(holder: dict, lock_mtime: float) -> bool:
    """Accept a missing ledger row only with direct death or old tokenless lock."""
    if _lock_holder_is_gone(holder):
        return True
    # A pid/start-token identity is always judged by its direct probe. Boot
    # time is usable only when the lock has no start token to compare.
    if holder.get("start_token") not in (None, ""):
        return False
    return goalflight_compat.timestamp_predates_current_boot(lock_mtime) is True


def _repo_clean_report(project_root: Path) -> _RepoCleanReport:
    """Classify every admin dir and occupancy registration.

    Clean means every admin dir has a readable gitdir whose checkout exists
    and is a present seat or another known worktree, and every occupancy
    registration names a lock inside such an admin dir with the same inode.
    Seat locks and the allocation lock are not occupancy registrations.
    A failure to inspect becomes one stale item; it does not raise.
    """
    items: list[str] = []
    try:
        common = _git_common_dir(project_root)
    except (WorktreeSeatError, OSError) as exc:
        return _RepoCleanReport(
            [f"occupancy_unknown {project_root}: {exc}"], repo=project_root
        )
    clean_admins: set[str] = set()
    worktrees = Path(common) / "worktrees"
    presence = _path_presence(worktrees)
    children: list[Path] = []
    if presence == "unknown":
        items.append(f"occupancy_unknown {worktrees}")
    elif presence == "present":
        try:
            children = list(worktrees.iterdir())
        except OSError as exc:
            items.append(f"occupancy_unknown {worktrees}: {exc}")
            children = []
    pending: list[tuple[Path, Path]] = []
    for child in children:
        try:
            info = os.lstat(child)
        except OSError as exc:
            items.append(f"occupancy_unknown {child}: {exc}")
            continue
        if child.name in {".", ".."}:
            continue
        if stat.S_ISLNK(info.st_mode):
            # A symlink is not a clean admin dir and is never droppable.
            # Following it would treat an unknown target as a checkout.
            items.append(f"admin_dir symlink {child}")
            continue
        if not stat.S_ISDIR(info.st_mode):
            continue
        state, checkout = _admin_dir_checkout(child)
        if state == "gitdir_missing":
            items.append(f"admin_dir gitdir_missing {child}")
        elif state == "gitdir_empty":
            items.append(f"admin_dir gitdir_empty {child}")
        elif state == "gitdir_unparsable":
            items.append(f"admin_dir gitdir_unparsable {child}")
        elif state == "gitdir_unreadable":
            items.append(f"admin_dir gitdir_unreadable {child}")
        elif state == "checkout_missing":
            items.append(f"admin_dir checkout_missing {child}")
        elif state != "present" or checkout is None:
            items.append(f"occupancy_unknown {checkout or child}")
        else:
            pending.append((child, checkout))
    if pending:
        seats = _present_seat_realpaths(project_root)
        if seats is None:
            seats = set()
        unresolved = []
        for child, checkout in pending:
            if _normalized_path(checkout) in seats:
                clean_admins.add(_normalized_path(child))
            else:
                unresolved.append((child, checkout))
        if unresolved:
            known = _known_worktree_realpaths(project_root)
            for child, checkout in unresolved:
                if known is not None and _normalized_path(checkout) in known:
                    clean_admins.add(_normalized_path(child))
                elif known is None:
                    items.append(f"occupancy_unknown {checkout}")
                else:
                    items.append(f"admin_dir checkout_unrecognized {child}")
    try:
        payload = _read_lock_registry(common)
    except OSError as exc:
        items.append(f"occupancy_unknown {_lock_registry_path(common)}: {exc}")
        payload = None
    locks = payload.get("locks") if isinstance(payload, dict) else None
    stale_seat_registrations = _missing_seat_occupancy_registrations(
        Path(common), locks if isinstance(locks, dict) else None
    )
    if isinstance(locks, dict):
        for key, record in locks.items():
            if not isinstance(key, str) or Path(key).name != OCCUPANCY_LOCK_NAME:
                continue
            lock_path = Path(key)
            try:
                current = os.lstat(lock_path)
            except FileNotFoundError:
                # A missing pool-seat lock quarantines only that seat. The
                # capacity scan reports the exact --drop-stale repair.
                admin_root = Path(common) / "worktrees"
                if (
                    _normalized_path(lock_path.parent.parent)
                    == _normalized_path(admin_root)
                    and lock_path.parent.name not in {"", ".", ".."}
                ):
                    seat_name = pool_seat_name(lock_path.parent.name)
                    if (
                        seat_name is not None
                        and stale_seat_registrations.get(seat_name) == lock_path
                    ):
                        continue
                    try:
                        lock_path.parent.lstat()
                    except FileNotFoundError:
                        if seat_name is not None:
                            items.append(f"registry file_missing {key}")
                            continue
                        try:
                            _drop_occupancy_registration(
                                lock_path,
                                registry_root=Path(common),
                                require_absent=True,
                            )
                        except OSError as exc:
                            items.append(f"occupancy_unknown {key}: {exc}")
                        continue
                    except OSError as exc:
                        items.append(f"occupancy_unknown {key}: {exc}")
                        continue
                items.append(f"registry file_missing {key}")
                continue
            except OSError as exc:
                items.append(f"occupancy_unknown {key}: {exc}")
                continue
            if not stat.S_ISREG(current.st_mode):
                items.append(f"registry identity_differs {key}")
                continue
            try:
                registered = _registered_stat_from_record(lock_path, record)
            except OSError as exc:
                items.append(f"occupancy_unknown {key}: {exc}")
                continue
            if not _lock_path_matches_identity(lock_path, registered):
                items.append(f"registry identity_differs {key}")
                continue
            canonical_lock = (
                _normalized_path(lock_path)
                == _normalized_path(Path(common) / OCCUPANCY_LOCK_NAME)
            )
            # The canonical checkout lock lives directly under the common
            # .git directory. It protects that checkout, not a seat in
            # worktrees/, so its registration does not make seat admin dirs
            # unclean.
            if (
                _normalized_path(lock_path.parent) not in clean_admins
                and not canonical_lock
            ):
                items.append(f"registry admin_not_clean {key}")
    items = sorted(set(items))
    return _RepoCleanReport(items, repo=project_root)


def _stale_item_path(item: str) -> str:
    parts = item.split(" ", 2)
    if len(parts) == 3 and parts[0] in {"admin_dir", "registry"}:
        return parts[2]
    if item.startswith("occupancy_unknown "):
        rest = item[len("occupancy_unknown ") :]
        return rest.split(": ", 1)[0]
    return item


def _droppable_stale_target(item: str) -> str | None:
    """Path ``--drop-stale`` can remove, or None when the operator must inspect.

    An admin dir is droppable only when its gitdir is readable, names a
    checkout path, and that path is absent. A registry entry is droppable
    only when its lock file is absent. Unknown checkout location is not stale.
    """
    if item.startswith(("admin_dir checkout_missing ", "registry file_missing ")):
        return _stale_item_path(item)
    return None


def drop_stale_command(repo: Path, item: str) -> str:
    """Operator command that drops one named stale item."""
    return (
        "python3 "
        + shlex.quote("scripts/goalflight_worktree_gc.py")
        + " "
        + shlex.quote(str(repo))
        + " --drop-stale "
        + shlex.quote(item)
    )


def _not_clean_reason(repo: Path, items: tuple[str, ...] | list[str]) -> str:
    if not items:
        return ""
    drop_targets: list[str] = []
    inspect_items: list[str] = []
    for item in items:
        target = _droppable_stale_target(item)
        if target:
            if target not in drop_targets:
                drop_targets.append(target)
        else:
            inspect_items.append(item)
    listed = "; ".join(items)
    parts = [f"repo_not_clean: {listed}"]
    if drop_targets:
        commands = "; ".join(
            drop_stale_command(repo, target) for target in drop_targets
        )
        parts.append(
            "verify no process from that seat is running "
            f"(for example after a reboot), then {commands}"
        )
    if inspect_items:
        named = "; ".join(inspect_items)
        parts.append(
            f"operator must inspect {named}; checkout location or identity "
            "is not proven, so no removal command is available"
        )
    return "; ".join(parts)


def _not_clean_skip_seat(items: tuple[str, ...] | list[str]) -> str:
    """Seat name to attach a repository-level not-clean skip to."""
    for item in items:
        path = Path(_stale_item_path(item))
        if path.name == OCCUPANCY_LOCK_NAME:
            path = path.parent
        if is_captive_seat_name(path.name):
            return path.name
    return "repo"


def _missing_seat_occupancy_registrations(
    registry_root: Path, locks: dict | None = None
) -> dict[str, Path]:
    """Find missing occupancy locks registered under pool seat admin dirs."""
    if locks is None:
        try:
            payload = _read_lock_registry(registry_root)
        except OSError:
            return {}
        locks = payload.get("locks")
    if not isinstance(locks, dict):
        return {}

    admin_root = Path(registry_root) / "worktrees"
    stale: dict[str, Path] = {}
    for key in locks:
        if not isinstance(key, str):
            continue
        lock_path = Path(key)
        if (
            lock_path.name != OCCUPANCY_LOCK_NAME
            or _normalized_path(lock_path.parent.parent)
            != _normalized_path(admin_root)
        ):
            continue
        seat_name = pool_seat_name(lock_path.parent.name)
        if seat_name is None:
            continue
        try:
            os.lstat(lock_path)
        except FileNotFoundError:
            stale[seat_name] = lock_path
        except OSError:
            continue
        else:
            continue
    return stale


def _missing_checkout_admin_text(
    project_root: Path,
    worktree_path: Path,
    *,
    deadline: float | None = None,
) -> str:
    """Admin directories whose readable gitdir names this checkout."""
    try:
        common = _git_common_dir(project_root, deadline=deadline)
    except WorktreeSeatError:
        return "unresolved"
    worktrees = Path(common) / "worktrees"
    if _path_presence(worktrees) != "present":
        return "unresolved"
    try:
        children = list(worktrees.iterdir())
    except OSError:
        return "unresolved"
    wanted = _normalized_path(worktree_path)
    found: list[str] = []
    for child in children:
        try:
            info = os.lstat(child)
        except OSError:
            continue
        if stat.S_ISLNK(info.st_mode) or not stat.S_ISDIR(info.st_mode):
            continue
        _state, checkout = _admin_dir_checkout(child)
        if checkout is not None and _normalized_path(checkout) == wanted:
            found.append(str(child))
    if not found:
        return "unresolved"
    return ", ".join(sorted(found))


def _admin_dir_is_direct_child(common: Path, path: Path) -> bool:
    worktrees = Path(common) / "worktrees"
    if path.name in {".", ".."} or not path.name or path.name == OCCUPANCY_LOCK_NAME:
        return False
    try:
        parent = os.lstat(path.parent)
        root = os.lstat(worktrees)
    except OSError:
        return False
    return parent.st_dev == root.st_dev and parent.st_ino == root.st_ino


def _occupancy_keys_for_admin(payload: dict, admin: Path) -> list[str]:
    locks = payload.get("locks")
    if not isinstance(locks, dict):
        return []
    admin_real = _normalized_path(admin)
    found: list[str] = []
    for key in locks:
        if not isinstance(key, str) or Path(key).name != OCCUPANCY_LOCK_NAME:
            continue
        parent = os.path.normpath(os.path.dirname(os.path.abspath(key)))
        try:
            parent_real = os.path.normpath(os.path.realpath(os.path.dirname(key)))
        except OSError:
            parent_real = parent
        if parent_real == admin_real or parent == admin_real:
            found.append(key)
    return found


def _directory_identity_walk(path: Path) -> list[tuple[int, int]] | None:
    """Return directory identities from ``path`` to its filesystem root."""
    try:
        current = Path(os.path.realpath(path))
        identities: list[tuple[int, int]] = []
        while True:
            info = os.stat(current)
            identities.append((info.st_dev, info.st_ino))
            parent = current.parent
            if parent == current:
                return identities
            current = parent
    except (OSError, RuntimeError, ValueError):
        return None


def _canonical_registered_seat_identities(
    repo: Path, common: Path, root_identity: tuple[int, int]
) -> set[tuple[int, int]]:
    """Return only verified, non-prunable linked seats below a real worktrees dir."""
    worktrees = repo / "worktrees"
    try:
        worktrees_info = os.lstat(worktrees)
        if stat.S_ISLNK(worktrees_info.st_mode) or not stat.S_ISDIR(worktrees_info.st_mode):
            return set()
        worktrees_identity = (worktrees_info.st_dev, worktrees_info.st_ino)
        if worktrees_identity == root_identity:
            return set()
        output = _git(repo, "worktree", "list", "--porcelain")
        common_real = common.resolve(strict=True)
    except (OSError, WorktreeSeatError):
        return set()

    seats: set[tuple[int, int]] = set()
    entry: list[str] = []

    def consider(lines: list[str]) -> None:
        worktree_line = next((line for line in lines if line.startswith("worktree ")), None)
        if worktree_line is None or any(line.startswith("prunable") for line in lines):
            return
        candidate = Path(worktree_line[len("worktree "):].strip())
        if not candidate.is_absolute():
            candidate = repo / candidate
        try:
            candidate_info = os.lstat(candidate)
            if stat.S_ISLNK(candidate_info.st_mode) or not stat.S_ISDIR(candidate_info.st_mode):
                return
            candidate_identity = (candidate_info.st_dev, candidate_info.st_ino)
            if candidate_identity == root_identity:
                return
            candidate_walk = _directory_identity_walk(candidate)
            if candidate_walk is None or worktrees_identity not in candidate_walk:
                return
            if candidate_walk.index(worktrees_identity) >= candidate_walk.index(root_identity):
                return
            git_file = candidate / ".git"
            git_info = os.lstat(git_file)
            if stat.S_ISLNK(git_info.st_mode) or not stat.S_ISREG(git_info.st_mode):
                return
            gitdir_line = next(
                (line for line in git_file.read_text(encoding="utf-8").splitlines()
                 if line.lower().startswith("gitdir:")),
                None,
            )
            if gitdir_line is None:
                return
            admin = Path(gitdir_line.split(":", 1)[1].strip())
            if not admin.is_absolute():
                admin = candidate / admin
            admin_info = os.lstat(admin)
            admin_real = admin.resolve(strict=True)
            admin_real.relative_to(common_real)
            if stat.S_ISLNK(admin_info.st_mode) or not stat.S_ISDIR(admin_info.st_mode):
                return
            seats.add(candidate_identity)
        except (OSError, RuntimeError, ValueError):
            return

    for line in output.splitlines() + [""]:
        if not line:
            consider(entry)
            entry = []
        else:
            entry.append(line)
    return seats


def _canonical_checkout_ledger_blockers(
    repo: Path,
    common: Path,
    *,
    exclude_dispatch_id: str | None = None,
    exclude_claimant_identity: dict | None = None,
) -> list[dict]:
    """Describe ledger rows that prevent a canonical stale-lock drop."""
    blockers: list[dict] = []

    def block(record: dict | None, *, verdict: str, reason: str, matched_by: str) -> None:
        blockers.append({
            "dispatch_id": (record or {}).get("dispatch_id"),
            "state": (record or {}).get("state", "unknown"),
            "liveness": verdict,
            "reason": reason,
            "matched_by": matched_by,
        })

    try:
        root = repo.resolve(strict=True)
        root_info = os.stat(root)
        root_identity = (root_info.st_dev, root_info.st_ino)
    except OSError as exc:
        block(None, verdict="unknown", reason=f"canonical root identity failed: {exc}", matched_by="unknown")
        return blockers
    seat_identities = _canonical_registered_seat_identities(
        root, common, root_identity
    )
    try:
        records = goalflight_ledger.read_records()
    except OSError as exc:
        block(None, verdict="unknown", reason=f"ledger read failed: {exc}", matched_by="unknown")
        return blockers

    # Import at call time to reuse the in-place admission path and liveness rules.
    import goalflight_dispatch

    root_real = os.path.realpath(root)

    def project_root_matches(record: dict) -> bool:
        raw = record.get("project_root")
        if not isinstance(raw, str) or not raw.strip():
            return False
        try:
            return os.path.realpath(os.path.expanduser(raw.strip())) == root_real
        except (OSError, ValueError):
            return False

    def row_liveness(record: dict) -> tuple[str, str, bool]:
        worker_pid = record.get("worker_pid")
        has_worker_pid = (
            isinstance(worker_pid, int)
            and not isinstance(worker_pid, bool)
            and worker_pid > 0
        )
        if has_worker_pid:
            try:
                pid_alive = goalflight_compat.pid_liveness(worker_pid)
            except (OSError, ValueError):
                pid_alive = None
            if pid_alive is False:
                return "dead", "pid_absent", True
            if pid_alive is None:
                # Dispatch workers inherit the controller's UID and do not
                # setuid. A proven different owner therefore means this PID
                # was reused; a missing or matching UID remains unknown.
                try:
                    owner_uid = goalflight_compat.process_owner_uid(worker_pid)
                    controller_uid = os.getuid()
                except (AttributeError, OSError, ValueError):
                    owner_uid = controller_uid = None
                if owner_uid is not None and controller_uid is not None and owner_uid != controller_uid:
                    return "dead", "pid_owned_by_different_uid", True
                # kill(pid, 0) can be denied even when the native start-token
                # probe is available. A different worker start token proves
                # PID reuse; a missing token or same-generation process stays
                # unknown.
                verdict, reason = goalflight_ledger.worker_identity_liveness({
                    "worker_pid": worker_pid,
                    "worker_identity": record.get("worker_identity"),
                })
                if verdict == "dead" and reason == "pid_reused_start_token":
                    return verdict, reason, True
                return "unknown", "pid_probe_unknown", False
            # Compare only the worker PID to the worker's own generation.
            worker_identity = record.get("worker_identity")
            if not (
                isinstance(worker_identity, dict)
                and isinstance(worker_identity.get("start_token"), str)
                and worker_identity["start_token"]
            ):
                return "unknown", "worker_identity_missing", False
            verdict, reason = goalflight_ledger.worker_identity_liveness({
                "worker_pid": worker_pid,
                "worker_identity": worker_identity,
            })
            if verdict == "dead" and reason != "pid_reused_start_token":
                return "unknown", reason, False
            return verdict, reason, False
        # Controller/claimant PIDs do not prove that the worker is gone.
        return "unknown", "no_worker_pid", False

    for record in records:
        if not isinstance(record, dict):
            block(None, verdict="unknown", reason="ledger JSON value is not an object", matched_by="unknown")
            continue
        if goalflight_ledger.record_is_unreadable(record):
            block(record, verdict="unknown", reason="ledger record is unreadable", matched_by="unknown")
            continue
        if (
            exclude_dispatch_id
            and record.get("dispatch_id") == exclude_dispatch_id
            and record.get("state") == "waiting_capacity"
            and isinstance(exclude_claimant_identity, dict)
            and record.get("claimant_identity") == exclude_claimant_identity
        ):
            continue
        if record.get("transport") == "fleet-ssh":
            continue
        record_host = record.get("hostname")
        if record_host and record_host != goalflight_dispatch.socket.gethostname():
            continue

        has_worker_identity = bool(
            record.get("worker_pid") or record.get("worker_identity")
        )
        if not has_worker_identity:
            try:
                never_launched = goalflight_dispatch._record_proves_never_launched(record, [])
                if never_launched is True:
                    continue
            except Exception:
                never_launched = False
            if never_launched is not True:
                has_worker_identity = True

        paths = goalflight_dispatch._occupancy_paths_from_record(record)
        if not paths:
            root_matches = project_root_matches(record)
            no_project_root = not record.get("project_root")
            if not root_matches and not no_project_root:
                continue
            liveness, reason, pid_absent = row_liveness(record)
            if pid_absent:
                continue
            terminal = goalflight_ledger.terminal_state_for(
                record.get("state"), record.get("reason") or record.get("error")
            )
            terminal_row = terminal != "unknown" or record.get("state") in {
                "prelaunch_failed", "complete", "cancelled", "withdrawn"
            }
            if record.get("worker_alive") is True or record.get("worker_still_alive") is True:
                block(record, verdict=liveness,
                      reason="worker_alive flag is true" if record.get("worker_alive") is True else "worker_still_alive is true",
                      matched_by="project_root" if root_matches else "nameless")
                continue
            if terminal_row and record.get("worker_still_alive") is not False:
                block(record, verdict=liveness, reason="worker_still_alive is not false",
                      matched_by="project_root" if root_matches else "nameless")
                continue
            if terminal_row and has_worker_identity and liveness != "dead":
                block(record, verdict=liveness, reason=reason,
                      matched_by="project_root" if root_matches else "nameless")
                continue
            if liveness == "live" and (root_matches or no_project_root):
                if not goalflight_dispatch._record_declared_read_only(record):
                    block(record, verdict=liveness, reason=reason, matched_by="project_root" if root_matches else "nameless")
            elif (
                liveness == "unknown"
                and (root_matches or no_project_root)
                and (
                    not terminal_row
                    or record.get("worker_still_alive") is not False
                    or has_worker_identity
                )
            ):
                block(record, verdict=liveness, reason=reason, matched_by="project_root" if root_matches else "nameless")
            continue

        canonical_claim = False
        for path in paths:
            identities = _directory_identity_walk(path)
            if identities is None:
                if project_root_matches(record):
                    liveness, reason, pid_absent = row_liveness(record)
                    if pid_absent:
                        continue
                    terminal_row = goalflight_ledger.terminal_state_for(
                        record.get("state"), record.get("reason") or record.get("error")
                    ) != "unknown" or record.get("state") in {
                        "prelaunch_failed", "complete", "cancelled", "withdrawn"
                    }
                    if (
                        record.get("worker_alive") is True
                        or record.get("worker_still_alive") is True
                        or (terminal_row and record.get("worker_still_alive") is not False)
                        or liveness != "dead"
                    ):
                        detail = (
                            "worker_alive flag is true" if record.get("worker_alive") is True
                            else "worker_still_alive is true despite pid_absent"
                            if record.get("worker_still_alive") is True and liveness == "dead"
                            else "worker_still_alive is not false"
                            if terminal_row and record.get("worker_still_alive") is not False
                            else reason
                        )
                        block(record, verdict=liveness, reason=detail,
                              matched_by="project_root")
                continue
            first_match = next(
                (identity for identity in identities
                 if identity == root_identity or identity in seat_identities),
                None,
            )
            if first_match == root_identity:
                canonical_claim = True
                break
        if not canonical_claim:
            continue

        terminal = goalflight_ledger.terminal_state_for(
            record.get("state"), record.get("reason") or record.get("error")
        )
        terminal_row = terminal != "unknown" or record.get("state") in {
            "prelaunch_failed", "complete", "cancelled", "withdrawn"
        }
        liveness, reason, pid_absent = row_liveness(record)
        if pid_absent:
            continue
        if record.get("worker_alive") is True or record.get("worker_still_alive") is True:
            block(record, verdict="live" if liveness == "dead" else liveness,
                  reason="worker_alive flag is true" if liveness == "dead" else reason,
                  matched_by="worker_cwd")
            continue
        if terminal_row:
            if record.get("worker_still_alive") is not False:
                block(record, verdict=liveness, reason="worker_still_alive is not false", matched_by="worker_cwd")
                continue
            if has_worker_identity and liveness != "dead":
                block(record, verdict=liveness, reason=reason, matched_by="worker_cwd")
        elif liveness != "dead" and not goalflight_dispatch._record_declared_read_only(record):
            block(record, verdict=liveness, reason=reason, matched_by="worker_cwd")
    return blockers


def _format_canonical_ledger_blockers(blockers: list[dict]) -> str:
    shown = blockers[:10]
    rows = "; ".join(
        "dispatch_id={dispatch_id} state={state} liveness={liveness} "
        "reason={reason} matched_by={matched_by}".format(**row)
        for row in shown
    )
    more = f"; {len(blockers) - len(shown)} additional blocker(s)" if len(blockers) > len(shown) else ""
    return f"canonical checkout has {len(blockers)} live or unknown ledger worker blocker(s): {rows}{more}"


def drop_one_stale_worktree_item(
    repo: Path,
    item: str,
    *,
    exclude_dispatch_id: str | None = None,
    exclude_claimant_identity: dict | None = None,
) -> str:
    """Drop one proven-stale admin directory or one missing occupancy registration.

    Holds the mutation lock, then the registry mutex, across the recheck and
    edit. An admin directory is removed only when its gitdir is readable,
    names a checkout path, and that path is absent. A missing, empty,
    unreadable, or unparsable gitdir is unknown and is refused. A symlinked
    admin entry is refused. A registry entry is removed only when its lock
    file is absent.
    """
    repo = Path(repo)
    try:
        common = _git_common_dir(repo)
    except WorktreeSeatError as exc:
        raise OSError(errno.EINVAL, str(exc)) from exc
    raw = Path(str(item).strip())
    if not raw.is_absolute():
        raw = repo / raw
    try:
        canonical_lock = Path(common) / OCCUPANCY_LOCK_NAME
        canonical_identity = _registered_lock_identity(
            canonical_lock, registry_root=Path(common)
        )
        canonical_mode = (
            _path_presence(raw) == "present"
            and (
                _normalized_path(raw) == _normalized_path(canonical_lock)
                or (
                    canonical_identity is not None
                    and _lock_path_matches_identity(raw, canonical_identity)
                )
            )
        )
    except OSError:
        canonical_mode = False
    registry_mode = raw.name == OCCUPANCY_LOCK_NAME
    admin_mode = _admin_dir_is_direct_child(common, raw)
    if registry_mode:
        admin_mode = False
    if not registry_mode and not admin_mode:
        raise OSError(
            errno.EINVAL,
            f"stale item is neither one admin dir nor an occupancy lock: {raw}",
        )
    registry_path = _lock_registry_path(common)
    registry_path.parent.mkdir(parents=True, exist_ok=True)
    mutex_path = registry_path.with_name(_LOCK_REGISTRY_MUTEX_NAME)

    canonical_file = None
    if canonical_mode:
        try:
            canonical_identity = _registered_lock_identity(
                raw, registry_root=Path(common)
            ) or _lock_path_identity(raw)
            canonical_fd = os.open(raw, os.O_RDWR | getattr(os, "O_NOFOLLOW", 0))
            if not _lock_fd_matches_identity(
                canonical_fd,
                canonical_identity,
                live_registry_key=_lock_registry_key(raw),
            ):
                os.close(canonical_fd)
                raise OSError(errno.EAGAIN, f"canonical lock identity changed: {raw}")
            canonical_file = os.fdopen(canonical_fd, "r+", encoding="utf-8")
            fcntl.flock(canonical_file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            if canonical_file is not None:
                canonical_file.close()
            raise OSError(errno.EBUSY, f"canonical occupancy lock is live or unknown: {raw}") from exc
        try:
            canonical_file.seek(0)
            holder = json.load(canonical_file)
        except (ValueError, OSError) as exc:
            canonical_file.close()
            raise OSError(errno.EPERM, f"canonical lock holder is unknown: {raw}") from exc
        dispatch_id = holder.get("dispatch_id") if isinstance(holder, dict) else None
        if not isinstance(dispatch_id, str) or not dispatch_id:
            canonical_file.close()
            raise OSError(errno.EPERM, f"canonical lock dispatch is unknown: {raw}")
        ledger = goalflight_ledger.read_record(dispatch_id)
        missing_preboot_record = (
            ledger is None
            and isinstance(holder, dict)
            and _canonical_missing_record_is_proven(
                holder, os.fstat(canonical_file.fileno()).st_mtime
            )
        )
        if (
            goalflight_ledger.record_is_unreadable(ledger)
            or (not isinstance(ledger, dict) and not missing_preboot_record)
        ):
            canonical_file.close()
            raise OSError(errno.EPERM, f"canonical lock dispatch record is unreadable or absent: {dispatch_id}")
        if isinstance(ledger, dict) and not _canonical_lock_dispatch_is_terminal(ledger):
            canonical_file.close()
            raise OSError(errno.EBUSY, f"canonical lock dispatch is not proven final and stopped: {dispatch_id}")
    try:
      with _hold_worktree_mutation_lock(repo):
        with mutex_path.open("a+", encoding="utf-8") as mutex:
            _flock_exclusive_until(
                mutex.fileno(), deadline=None, description="lock registry mutex"
            )
            if admin_mode:
                try:
                    info = os.lstat(raw)
                except FileNotFoundError as exc:
                    raise OSError(errno.ENOENT, f"admin dir is absent: {raw}") from exc
                except OSError as exc:
                    raise OSError(
                        exc.errno or errno.EPERM,
                        f"admin dir could not be inspected: {raw}",
                    ) from exc
                if stat.S_ISLNK(info.st_mode) or not stat.S_ISDIR(info.st_mode):
                    raise OSError(
                        errno.EINVAL, f"admin dir is not a real directory: {raw}"
                    )
                payload = _read_lock_registry(common)
                keys = _occupancy_keys_for_admin(payload, raw)
                state, checkout = _admin_dir_checkout(raw)
                proven_absent = (
                    state == "checkout_missing"
                    and checkout is not None
                    and _path_presence(checkout) == "absent"
                )
                if state == "present" or (
                    checkout is not None and _path_presence(checkout) == "present"
                ):
                    raise OSError(
                        errno.EBUSY, f"admin dir checkout still exists: {raw}"
                    )
                if not proven_absent:
                    raise OSError(
                        errno.EPERM,
                        f"admin dir checkout could not be proven missing: {raw}",
                    )
                shutil.rmtree(raw)
                if keys:
                    locks = payload.get("locks")
                    if isinstance(locks, dict):
                        for key in keys:
                            locks.pop(key, None)
                        _write_lock_registry(registry_path, payload)
                return f"dropped admin dir {raw}"
            if canonical_mode:
                final_record = goalflight_ledger.read_record(dispatch_id)
                canonical_file.seek(0)
                try:
                    final_holder = json.load(canonical_file)
                except (OSError, ValueError) as exc:
                    raise OSError(errno.EPERM, "canonical lock holder identity is unreadable") from exc
                missing_preboot_record = (
                    final_record is None
                    and isinstance(final_holder, dict)
                    and _canonical_missing_record_is_proven(
                        final_holder, os.fstat(canonical_file.fileno()).st_mtime
                    )
                )
                if (
                    goalflight_ledger.record_is_unreadable(final_record)
                    or (not isinstance(final_record, dict) and not missing_preboot_record)
                ):
                    raise OSError(errno.EPERM, f"canonical lock dispatch record is no longer readable: {dispatch_id}")
                if isinstance(final_record, dict) and not _canonical_lock_dispatch_is_terminal(final_record):
                    raise OSError(errno.EBUSY, f"canonical lock dispatch is not proven final and stopped: {dispatch_id}")
                if not isinstance(final_holder, dict) or not _lock_holder_is_gone(final_holder):
                    raise OSError(errno.EBUSY, "canonical lock holder is live or unknown")
                if not _lock_path_matches_identity(raw, canonical_identity):
                    raise OSError(errno.EAGAIN, f"canonical lock changed during stale drop: {raw}")
                payload = _read_lock_registry(common)
                locks = payload.get("locks")
                if not isinstance(locks, dict):
                    raise OSError(errno.EPERM, "occupancy registry locks are unreadable")
                keys = _occupancy_registry_keys(payload, raw)
                exact = _lock_registry_key(raw)
                if exact in locks and exact not in keys:
                    keys.append(exact)
                # The 1.8 merge must also refuse live or unknown Store claims here.
                blockers = _canonical_checkout_ledger_blockers(
                    repo,
                    common,
                    exclude_dispatch_id=exclude_dispatch_id,
                    exclude_claimant_identity=exclude_claimant_identity,
                )
                if blockers:
                    exc = OSError(errno.EBUSY, _format_canonical_ledger_blockers(blockers))
                    exc.blockers = blockers
                    raise exc
                if not _lock_path_matches_identity(raw, canonical_identity):
                    raise OSError(errno.EAGAIN, f"canonical lock changed immediately before unlink: {raw}")
                raw.unlink()
                for key in keys:
                    locks.pop(key, None)
                _write_lock_registry(registry_path, payload)
                return f"dropped stale canonical lock {raw}"
            try:
                os.lstat(raw)
            except FileNotFoundError:
                current = None
            except OSError as exc:
                raise OSError(
                    exc.errno or errno.EPERM,
                    f"occupancy lock could not be inspected: {raw}",
                ) from exc
            else:
                current = True
            if current is not None:
                raise OSError(errno.EBUSY, f"occupancy lock file still exists: {raw}")
            payload = _read_lock_registry(common)
            locks = payload.get("locks")
            if not isinstance(locks, dict):
                locks = {}
                payload["locks"] = locks
            keys = _occupancy_registry_keys(payload, raw)
            exact = _lock_registry_key(raw)
            if exact in locks and exact not in keys:
                keys.append(exact)
            if not keys:
                raise OSError(errno.ENOENT, f"occupancy lock is not registered: {raw}")
            for key in keys:
                locks.pop(key, None)
            _write_lock_registry(registry_path, payload)
            return f"dropped registry entry {exact}"
    finally:
        if canonical_file is not None and not canonical_file.closed:
            canonical_file.close()


def _registry_has_occupancy_lock(payload: dict, admin_dir: Path) -> bool:
    """True when a registry key names the occupancy lock inside ``admin_dir``."""
    lock_path = Path(admin_dir) / OCCUPANCY_LOCK_NAME
    if _occupancy_registry_keys(payload, lock_path):
        return True
    locks = payload.get("locks")
    if not isinstance(locks, dict):
        return False
    suffix = f"{os.sep}worktrees{os.sep}{Path(admin_dir).name}{os.sep}{OCCUPANCY_LOCK_NAME}"
    return any(isinstance(key, str) and key.endswith(suffix) for key in locks)


def _present_occupancy_skip_reason(
    worktree_path: Path, *, deadline: float | None = None
) -> str:
    """Classify a present seat whose occupancy lock could not be opened.

    ``stale_registration`` is a registered path whose file is missing or whose
    inode is not the registered one. The allocator does not replace it.
    ``""`` means no registration was found; the caller treats that as unknown.
    """
    try:
        lock_path = worktree_path_lock_path(worktree_path)
        common = _git_common_dir(worktree_path, deadline=deadline)
        payload = _read_lock_registry(common)
    except (OSError, WorktreeSeatError, WorktreePathLockUnknown):
        return "occupancy_unknown"
    if not _registry_has_occupancy_lock(payload, lock_path.parent):
        return ""
    try:
        current = os.lstat(lock_path)
    except FileNotFoundError:
        return "stale_registration"
    except OSError:
        return "occupancy_unknown"
    if not stat.S_ISREG(current.st_mode):
        return "stale_registration"
    locks = payload.get("locks")
    if not isinstance(locks, dict):
        return "occupancy_unknown"
    keys = set(_occupancy_registry_keys(payload, lock_path))
    suffix = (
        f"{os.sep}worktrees{os.sep}{lock_path.parent.name}{os.sep}{OCCUPANCY_LOCK_NAME}"
    )
    compared = False
    for key, record in locks.items():
        if key not in keys and not (isinstance(key, str) and key.endswith(suffix)):
            continue
        compared = True
        try:
            registered = _registered_stat_from_record(Path(key), record)
        except OSError:
            return "occupancy_unknown"
        if not _lock_path_matches_identity(Path(key), registered):
            return "stale_registration"
    if not compared:
        return "occupancy_unknown"
    return "occupancy_unknown"


def _release_registered_occupancy_for_removal(
    lock_path: Path,
    *,
    registry_root: Path,
    deadline: float | None = None,
    held_fd: int | None = None,
) -> int | None:
    """Drop the occupancy registration before the worktree is removed.

    Returns a fd holding the still-present lock file. The caller closes it
    after removal. A missing lock file whose registration remains is not
    dropped: that slot stays stale for the allocator. A missing lock file
    with no registration is a no-op. A held flock or an identity mismatch
    fails the removal.
    """
    if lock_path.name != OCCUPANCY_LOCK_NAME:
        raise OSError(
            errno.EPERM,
            f"refusing to drop a non-occupancy lock registration: {lock_path}",
        )
    owns_fd = held_fd is None
    if held_fd is None:
        flags = os.O_RDWR
        if hasattr(os, "O_NOFOLLOW"):
            flags |= os.O_NOFOLLOW
        if hasattr(os, "O_CLOEXEC"):
            flags |= os.O_CLOEXEC
        try:
            fd = os.open(lock_path, flags)
        except FileNotFoundError:
            fd = None
        except OSError as exc:
            raise OSError(
                exc.errno, f"occupancy lock could not be inspected: {lock_path}"
            ) from exc
    else:
        fd = held_fd
    try:
        payload = _read_lock_registry(registry_root)
        if fd is not None:
            if held_fd is None:
                try:
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError as exc:
                    raise OSError(
                        errno.EAGAIN, f"occupancy lock is held: {lock_path}"
                    ) from exc
            current = os.fstat(fd)
            named = os.lstat(lock_path)
            if (
                not stat.S_ISREG(named.st_mode)
                or named.st_dev != current.st_dev
                or named.st_ino != current.st_ino
            ):
                raise OSError(
                    errno.EAGAIN,
                    f"occupancy lock identity changed before removal: {lock_path}",
                )
            for key in _occupancy_registry_keys(payload, lock_path):
                registered = _registered_stat_from_record(
                    lock_path, payload["locks"][key]
                )
                if not _lock_fd_matches_identity(
                    fd,
                    registered,
                    live_registry_key=_lock_registry_key(lock_path),
                ):
                    raise OSError(
                        errno.EAGAIN,
                        f"occupancy lock inode does not match its registration: {lock_path}",
                    )
        elif _registry_has_occupancy_lock(payload, lock_path.parent):
            raise OSError(
                errno.EBUSY,
                f"occupancy lock file is missing and its registration is stale: {lock_path}",
            )
        _drop_occupancy_registration(
            lock_path,
            registry_root=registry_root,
            deadline=deadline,
            require_absent=fd is None,
        )
    except BaseException:
        if fd is not None and owns_fd:
            os.close(fd)
        raise
    return fd if owns_fd else None


def _install_created_occupancy_lock(
    worktree_path: Path,
    dispatch_id: str,
    *,
    transition_fence_held: bool = False,
    deadline: float | None = None,
) -> WorktreePathLock:
    """Create the occupancy lock in the admin dir git actually created.

    The admin dir is read back from the new worktree's ``.git`` file. A
    registration already naming that dir is left untouched.
    """
    try:
        lock_path = worktree_path_lock_path(worktree_path)
        common = _git_common_dir(worktree_path, deadline=deadline)
        payload = _read_lock_registry(common)
    except (OSError, WorktreeSeatError, WorktreePathLockUnknown) as exc:
        raise WorktreeSeatUnavailable(
            f"worktree {worktree_path.name} occupancy lock could not be placed: {exc}",
            seat_name=worktree_path.name,
            reason="occupancy_unknown",
        ) from exc
    if _registry_has_occupancy_lock(payload, lock_path.parent):
        raise WorktreeSeatUnavailable(
            f"worktree {worktree_path.name} occupancy registration is stale; refusing recreate",
            seat_name=worktree_path.name,
            reason="stale_registration",
        )
    try:
        lock = _try_acquire_worktree_path_lock(
            worktree_path,
            dispatch_id,
            shared=False,
            deadline=deadline,
            transition_fence_held=transition_fence_held,
            transition_common_dir=common,
        )
    except WorktreePathLockBusy as exc:
        raise WorktreeSeatUnavailable(
            str(exc),
            seat_name=worktree_path.name,
            current_holder=getattr(exc, "occupant_id", None),
            flock_held=True,
        ) from exc
    except WorktreePathLockUnknown as exc:
        reason = _present_occupancy_skip_reason(
            worktree_path,
            deadline=time.monotonic() + SEAT_RESET_GIT_TIMEOUT_S,
        ) or "occupancy_unknown"
        raise WorktreeSeatUnavailable(
            str(exc),
            seat_name=worktree_path.name,
            reason=reason,
        ) from exc
    return lock


def _prepare_claimed_seat(**kwargs) -> WorktreeSeatLease:
    """Exclude writers using the path lock before any checkout or reset."""
    expected = kwargs.pop("expected_prior_dispatch_id", None)
    preclaimed_occupancy_lock = kwargs.pop("_preclaimed_occupancy_lock", None)
    kwargs.pop("clean_report", None)
    release_allocation_lock = kwargs.pop("release_allocation_lock", None)
    kwargs.setdefault(
        "process_cwd_census",
        lambda: _process_cwd_snapshot(timeout_s=PROCESS_CWD_SNAPSHOT_TIMEOUT_S),
    )
    path = kwargs["worktree_path"]
    presence = _path_presence(path)
    if presence == "unknown":
        raise WorktreeSeatUnavailable(
            f"worktree {path} could not be inspected; refusing reset or recreate",
            seat_name=path.name,
            reason="identity_unknown",
        )
    dispatch_id = str(kwargs["dispatch_id"])
    preclaimed_matches_path = (
        isinstance(preclaimed_occupancy_lock, WorktreePathLock)
        and preclaimed_occupancy_lock.dispatch_id == dispatch_id
        and preclaimed_occupancy_lock.path == path
    )
    if preclaimed_matches_path and presence != "present":
        raise WorktreeSeatUnavailable(
            f"preclaimed worktree occupancy lock for {path} cannot be used because "
            "the worktree is not present",
            seat_name=path.name,
            reason="identity_unknown",
        )
    if presence == "present":
        try:
            if not preclaimed_matches_path:
                occupancy = try_acquire_worktree_path_lock(path, kwargs["dispatch_id"])
            else:
                try:
                    preclaimed_occupancy_lock.fileno()
                except WorktreeSeatError as exc:
                    raise WorktreePathLockUnknown(
                        f"preclaimed worktree occupancy lock for {path} was released"
                    ) from exc
                occupancy = preclaimed_occupancy_lock
        except WorktreePathLockBusy as exc:
            occupant = getattr(exc, "occupant_id", None)
            if expected is not None and occupant is not None and occupant != expected:
                raise WorktreeSeatReclaimed(
                    f"resume refused: worktree {path.name} was reclaimed by "
                    f"{occupant}; expected recorded holder {expected}; "
                    "refusing to reset or recreate it",
                    seat_name=path.name,
                    current_holder=occupant,
                    expected_holder=expected,
                    flock_held=True,
                ) from exc
            raise WorktreeSeatUnavailable(
                str(exc),
                seat_name=path.name,
                current_holder=occupant,
                flock_held=True,
            ) from exc
        except WorktreePathLockUnknown as exc:
            reason = _present_occupancy_skip_reason(path) or "occupancy_unknown"
            raise WorktreeSeatUnavailable(
                str(exc),
                seat_name=path.name,
                reason=reason,
            ) from exc
        occupancy_context = (
            contextlib.nullcontext(occupancy)
            if preclaimed_matches_path
            else occupancy
        )
        with occupancy_context:
            return _prepare_claimed_seat_locked(
                **kwargs,
                expected_prior_dispatch_id=expected,
                release_allocation_lock=release_allocation_lock,
                occupancy_lock=occupancy,
            )
    return _prepare_claimed_seat_locked(
        **kwargs,
        expected_prior_dispatch_id=expected,
        release_allocation_lock=release_allocation_lock,
    )


def _prepare_claimed_seat_locked(**kwargs) -> WorktreeSeatLease:
    def prepare(**overrides) -> WorktreeSeatLease:
        with contextlib.ExitStack() as recovery_locks:
            return _prepare_claimed_seat_locked_impl(
                **{**kwargs, **overrides}, recovery_locks=recovery_locks
            )

    path = kwargs["worktree_path"]
    if _path_presence(path) != "absent":
        return prepare()

    # A failed add can leave an incomplete checkout. Retire it before
    # preparing the same slot again, while still holding the seat flock.
    project = kwargs["project_root"]

    def prepare_new(attempt: int) -> WorktreeSeatLease:
        if attempt == 0:
            return prepare()
        with _hold_worktree_mutation_lock(project) as release:
            return prepare(release_mutation_lock=release)

    def release_failed_checkout() -> None:
        release = kwargs.get("release_mutation_lock")
        if release is not None:
            release()
        if _path_presence(path) == "present":
            _discard_failed_cow_worktree(project, path, kwargs["dispatch_id"])

    return _retry_seat_preparation(prepare_new, cleanup=release_failed_checkout)


def _prepare_claimed_seat_locked_impl(
    *,
    project_root: Path,
    worktree_path: Path,
    seat_name: str,
    lock_file: TextIO,
    dispatch_id: str,
    prior_dispatch_id: str | None,
    branch: str,
    base_commit: str,
    reset: bool,
    expected_prior_dispatch_id: str | None = None,
    controller_label: str | None = None,
    before_reset: Callable[[Path, str | None], bool | None] | None = None,
    before_occupant: Callable[[Path, TextIO], None] | None = None,
    after_occupant: Callable[[Path], None] | None = None,
    release_allocation_lock: Callable[[], None] | None = None,
    release_mutation_lock: Callable[[], None] | None = None,
    occupancy_lock: WorktreePathLock | None = None,
    journal_state_cache: dict[str, str] | None = None,
    process_cwd_census: Callable[[], list[tuple[int, str]] | None] | None = None,
    cow_plan: _CowPlan | None = None,
    require_cow_remint: bool = False,
    recovery_locks: contextlib.ExitStack,
) -> WorktreeSeatLease:
    lock_file.seek(0)
    original_lock_contents = lock_file.read()
    original_lock_holder = _known_lock_dispatch_id(lock_file)
    original_lock_metadata = _lock_metadata(lock_file)
    dead_holder_takeovers: set[str] = set()
    lock_file.seek(0, os.SEEK_END)
    if original_lock_metadata.get("reconciliation_required") is True:
        reason = str(
            original_lock_metadata.get("reconciliation_reason")
            or "prior seat preparation changed checkout state"
        )
        raise WorktreeSeatUnavailable(
            f"worktree {seat_name} requires reconciliation after failed seat "
            f"preparation ({reason}); operator must inspect {worktree_path}",
            seat_name=seat_name,
            reason="reconciliation_required",
        )
    if release_allocation_lock is None:

        def release_allocation_lock() -> None:
            return None

    def complete_preparation(
        actual_branch: str,
        *,
        quarantine_branch: str | None = None,
        keep_ref: str | None = None,
        reclaimed_dispatch_id: str | None = None,
        previous_lock_contents: str | None = None,
        reminted: bool = False,
    ) -> WorktreeSeatLease:
        try:
            if before_occupant is not None:
                before_occupant(worktree_path, lock_file)
            _write_occupant(
                lock_file,
                seat_name=seat_name,
                dispatch_id=dispatch_id,
                controller_label=controller_label,
            )
            if after_occupant is not None:
                after_occupant(worktree_path)
            for holder in sorted(dead_holder_takeovers):
                logging.getLogger(__name__).warning(
                    "worktree seat %s takeover: %s replaced dead holder %s",
                    seat_name, dispatch_id, holder,
                )
        except Exception as exc:
            if isinstance(exc, WorktreeSeatPayloadMoveRefused):
                reason = str(exc)
                try:
                    _write_occupant(
                        lock_file,
                        seat_name=seat_name,
                        dispatch_id=dispatch_id,
                        controller_label=controller_label,
                        reconciliation_required=reason,
                    )
                except Exception as marker_error:
                    reason += f"; reconciliation marker failed: {marker_error}"
                    raise WorktreeSeatPayloadMoveRefused(
                        f"seat_preparation_failed:{seat_name}; {reason}"
                    ) from exc
                raise
            if not reset and not existing and sparse_applied:
                occupancy_fd = None
                try:
                    occupancy_path = worktree_path_lock_path(worktree_path)
                    occupancy_fd = _release_registered_occupancy_for_removal(
                        occupancy_path,
                        registry_root=_git_common_dir(project_root),
                        held_fd=(
                            occupancy_lock.fileno()
                            if occupancy_lock is not None
                            else None
                        ),
                    )
                    _git(
                        project_root,
                        "worktree",
                        "remove",
                        "--force",
                        str(worktree_path),
                    )
                except Exception as rollback_error:
                    reason = (
                        f"sparse recovery restore failed: {exc}; rollback "
                        f"failed: {rollback_error}"
                    )
                    try:
                        _write_occupant(
                            lock_file,
                            seat_name=seat_name,
                            dispatch_id=dispatch_id,
                            controller_label=controller_label,
                            reconciliation_required=reason,
                        )
                    except Exception as marker_error:
                        reason += f"; failure record failed: {marker_error}"
                    raise WorktreeSeatError(
                        f"seat_preparation_failed:{seat_name}; {reason}"
                    ) from exc
                finally:
                    if occupancy_fd is not None:
                        os.close(occupancy_fd)
                reason = (
                    f"sparse recovery restore failed: {exc}; "
                    "new worktree was rolled back"
                )
                try:
                    _write_occupant(
                        lock_file,
                        seat_name=seat_name,
                        dispatch_id=dispatch_id,
                        controller_label=controller_label,
                        reconciliation_required=reason,
                    )
                except Exception as marker_error:
                    reason += f"; failure record failed: {marker_error}"
                    raise WorktreeSeatError(
                        f"seat_preparation_failed:{seat_name}; {reason}"
                    ) from exc
                raise WorktreeSeatResetRefused(
                    f"cannot restore recovery state into sparse worktree "
                    f"{seat_name}: {reason}"
                ) from exc
            if not reset:
                raise

            rollback_errors: list[str] = []
            checkout_rollback_failed = False
            rollback_deadline = time.monotonic() + SEAT_RESET_GIT_TIMEOUT_S
            try:
                if original_head is not None and not reminted:
                    if original_branch and original_branch != "HEAD":
                        branch_owner = _worktree_checking_out_branch(
                            worktree_path,
                            original_branch,
                            deadline=rollback_deadline,
                        )
                    else:
                        branch_owner = None
                    if (
                        original_branch
                        and original_branch != "HEAD"
                        and (
                            branch_owner is None
                            or branch_owner.resolve(strict=False)
                            == worktree_path.resolve(strict=False)
                        )
                    ):
                        _refuse_forced_checkout_overwrites(
                            worktree_path,
                            head=original_head,
                            target=original_head,
                            deadline=rollback_deadline,
                        )
                        _plain_checkout_forbidden(
                            worktree_path, "checkout --force"
                        )
                        _git(
                            worktree_path,
                            "checkout",
                            "--no-overwrite-ignore",
                            "--force",
                            "-B",
                            original_branch,
                            original_head,
                            deadline=rollback_deadline,
                        )
                    else:
                        _refuse_forced_checkout_overwrites(
                            worktree_path,
                            head=original_head,
                            target=original_head,
                            deadline=rollback_deadline,
                        )
                        _plain_checkout_forbidden(
                            worktree_path, "checkout --force"
                        )
                        _git(
                            worktree_path,
                            "checkout",
                            "--no-overwrite-ignore",
                            "--force",
                            "--detach",
                            original_head,
                            deadline=rollback_deadline,
                        )
                    if (
                        _git(
                            worktree_path,
                            "rev-parse",
                            "HEAD",
                            deadline=rollback_deadline,
                        ).strip()
                        != original_head
                    ):
                        raise WorktreeSeatError(
                            f"rollback HEAD did not return to saved occupant head "
                            f"{original_head}"
                        )
            except Exception as rollback_error:
                checkout_rollback_failed = True
                rollback_errors.append(
                    f"checkout rollback failed: {rollback_error}"
                )
            if checkout_rollback_failed or not existing or reminted:
                try:
                    lock_file.seek(0)
                    lock_file.truncate()
                    json.dump(
                        {
                            "seat": seat_name,
                            "dispatch_id": dispatch_id,
                            "reconciliation_required": True,
                        },
                        lock_file,
                        sort_keys=True,
                    )
                    lock_file.write("\n")
                    lock_file.flush()
                    os.fsync(lock_file.fileno())
                except Exception as rollback_error:
                    rollback_errors.append(
                        f"reconciliation marker failed: {rollback_error}"
                    )
            else:
                try:
                    lock_file.seek(0)
                    lock_file.write(original_lock_contents)
                    lock_file.truncate()
                    lock_file.flush()
                    os.fsync(lock_file.fileno())
                except Exception as rollback_error:
                    rollback_errors.append(
                        f"occupant rollback failed: {rollback_error}"
                    )
            message = (
                f"seat_preparation_failed:{seat_name}; original preparation "
                f"refusal: {exc}"
            )
            if rollback_errors:
                message += f"; {'; '.join(rollback_errors)}"
            if isinstance(exc, WorktreeSeatResetRefused) and not rollback_errors:
                raise
            raise WorktreeSeatError(message) from exc
        return WorktreeSeatLease(
            path=worktree_path,
            seat_name=seat_name,
            dispatch_id=dispatch_id,
            lock_file=lock_file,
            quarantine_branch=quarantine_branch,
            branch=actual_branch,
            keep_ref=keep_ref,
            reclaimed_dispatch_id=reclaimed_dispatch_id,
            controller_label=controller_label,
            created=not existing,
            previous_lock_contents=previous_lock_contents,
        )

    presence = _path_presence(worktree_path)
    if presence == "unknown":
        raise WorktreeSeatResetRefused(
            f"cannot inspect worktree {worktree_path}; refusing reset"
        )
    existing = presence == "present"
    pending_remint_payload = False
    pending_manifest: tuple[Path, list[str]] | None = None
    reminted = False
    sparse_applied = False
    population_deadline: float | None = None
    probe_budget = (
        _SeatPreparationProbeBudget()
        if cow_plan is not None and cow_plan[0]
        else None
    )
    safety: dict | None = None
    original_branch: str | None = None
    original_head: str | None = None
    missing_index = False
    if existing:
        # Present seats keep the short admission hold. Reset and checkout
        # run after this release and do not take the mutation lock.
        release_allocation_lock()
        _verify_existing_seat(project_root, worktree_path)
        pending_manifest = _read_remint_manifest(project_root, worktree_path)
        if pending_manifest is not None:
            _refuse_remint_payload_collisions(
                worktree_path,
                target=base_commit,
                paths=pending_manifest[1],
            )
        pending_remint_payload = pending_manifest is not None
        if reset:
            try:
                original_branch = _git(
                    worktree_path, "rev-parse", "--abbrev-ref", "HEAD"
                ).strip()
                original_head = _git(worktree_path, "rev-parse", "HEAD").strip()
            except (WorktreeSeatError, OSError) as exc:
                raise WorktreeSeatError(
                    f"cannot inspect branch and HEAD for worktree {seat_name} "
                    f"before reset: {exc}"
                ) from exc
        if reset:
            _ensure_branch_available(worktree_path, branch)
            prior_dispatch_id = _validate_holder(
                worktree_path,
                prior_dispatch_id,
                project_root=project_root,
                lock_metadata=original_lock_metadata,
                journal_state_cache=journal_state_cache,
                process_cwd_census=process_cwd_census,
                end_orphaned_ssh_muxes=True,
                dead_holder_takeovers=dead_holder_takeovers,
            )
            try:
                index = _git_dir(worktree_path, timeout=READ_ONLY_GIT_TIMEOUT_S) / "index"
            except (OSError, WorktreeSeatError) as exc:
                raise WorktreeSeatResetRefused(
                    f"cannot inspect index.lock before checkout mutation for "
                    f"{seat_name}: {exc}; refusing reset"
                ) from exc
            missing_index = _path_presence(index) == "absent"
            if missing_index:
                _validate_seat_cwd_at_claim(
                    worktree_path, holder_dispatch_id=prior_dispatch_id,
                    end_orphaned_ssh_muxes=True,
                )
                _restore_clean_missing_index(worktree_path, index)
        if before_reset is not None:
            before_reset(worktree_path, prior_dispatch_id)
        if reset:
            # The shared census filters candidates; it cannot authorize a
            # later claim. Both seat and path locks are held here. Recheck
            # only this checkout after the admission callback and before any
            # checkout/quarantine mutation, including orphan descendants.
            _validate_seat_cwd_at_claim(
                worktree_path,
                holder_dispatch_id=prior_dispatch_id,
                end_orphaned_ssh_muxes=True,
            )
            safety = evaluate_seat_reset_safety(
                worktree_path,
                base_commit=base_commit,
                new_branch=branch,
            )
            if safety["decision"] != "reset":
                raise WorktreeSeatResetRefused(safety["reason"])
            index_lock_presence = _path_presence(index.with_name("index.lock"))
            if index_lock_presence != "absent":
                raise WorktreeSeatResetRefused(
                    f"index.lock is present or unreadable for {seat_name}; refusing reset"
                )
            # A clean CoW fallback can delete the partial checkout before its
            # final checkout command. Verify the exact seat identity first so
            # timeout/refusal leaves the prior tracked tree and index intact.
            identity_timeout = (
                probe_budget.reserve(
                    "preparation mutation identity preflight",
                    SEAT_PREPARATION_PROBE_TIMEOUT_S,
                )
                if probe_budget is not None
                else SEAT_PREPARATION_PROBE_TIMEOUT_S
            )
            identity_deadline = time.monotonic() + identity_timeout
            identity_refusal = guard_worktree_mutation(
                worktree_path,
                "checkout",
                "--force",
                "--detach",
                original_head or "HEAD",
                timeout=identity_timeout,
                deadline=identity_deadline,
            )
            if identity_refusal is not None:
                raise WorktreeSeatResetRefused(
                    f"cannot verify seat identity before preparation mutation "
                    f"for {seat_name}: {identity_refusal}; refusing reset"
                )
    elif not reset and expected_prior_dispatch_id is None:
        raise WorktreeCwdRefused(
            f"refusing to create missing --cwd {worktree_path}; "
            "resume and occupy only attach an existing tree"
        )
    # Refusals before checkout leave the previous holder visible; later
    # preparation failures record this dispatch before releasing the seat lock.
    # The caller holds the mutation lock across this re-check and the add.
    # after_add registers occupancy and drops that lock before checkout.
    # allocation.lock is already released: a zero wait budget must still fail
    # fast when that admission lock is busy, so it cannot stay held for the
    # git subprocess. GC and --drop-stale take the mutation lock before
    # they edit admin dirs or registrations.
    else:
        if original_lock_holder is not None:
            prior_dispatch_id = _validate_holder(
                worktree_path,
                prior_dispatch_id or original_lock_holder,
                project_root=project_root,
                lock_metadata=original_lock_metadata,
                journal_state_cache=journal_state_cache,
                process_cwd_census=process_cwd_census,
                allow_missing_worker_identity=not existing,
                end_orphaned_ssh_muxes=True,
                dead_holder_takeovers=dead_holder_takeovers,
            )
        pending_manifest = _read_remint_manifest(project_root, worktree_path)
        pending_remint_payload = pending_manifest is not None
        fresh = _repo_clean_report(project_root)
        if not fresh.clean:
            reason = fresh.reason or "occupancy_unknown"
            raise WorktreeSeatUnavailable(
                f"worktree {seat_name} skipped ({reason}); refusing recreate",
                seat_name=seat_name,
                reason=reason,
            )

        try:
            _clear_worktree_seat_unusable_marker(worktree_path)
            if pending_remint_payload:
                recovery_locks.enter_context(
                    _acquire_worktree_path_transition_fence(
                        worktree_path,
                        shared=False,
                        nonblocking=False,
                        common_dir=_git_common_dir(project_root),
                    )
                )

            def after_add() -> None:
                # Same step for a new slot and for a slot GC removed inside
                # the high-water mark: occupancy exists before checkout.
                nonlocal created_occupancy_lock
                created_occupancy = None
                try:
                    created_occupancy = _install_created_occupancy_lock(
                        worktree_path,
                        dispatch_id,
                        transition_fence_held=pending_remint_payload,
                    )
                    created_occupancy_lock = created_occupancy
                    if pending_remint_payload:
                        recovery_locks.enter_context(created_occupancy)
                    else:
                        created_occupancy.release()
                finally:
                    if release_mutation_lock is not None:
                        release_mutation_lock()

            if cow_plan is not None and cow_plan[0]:
                import goalflight_seat_cow as cow

                population_deadline = cow._population_deadline()
            created_occupancy_lock: WorktreePathLock | None = None
            try:
                sparse_applied, _ = _create_seat_worktree(
                    project_root,
                    worktree_path,
                    branch=branch,
                    base_commit=base_commit,
                    keep_id=dispatch_id,
                    after_add=after_add,
                    cow_plan=cow_plan,
                    population_deadline=population_deadline,
                    probe_budget=probe_budget,
                    fail_before_checkout_on_registration_error=(
                        pending_remint_payload or require_cow_remint
                    ),
                    require_cow=require_cow_remint,
                )
            except Exception as exc:
                cow_population_failed = (
                    isinstance(exc, WorktreeSeatUnavailable)
                    and exc.reason in {"cow_required", "cow_remint_failed"}
                    and (
                        require_cow_remint
                        or (cow_plan is not None and cow_plan[0])
                    )
                )
                if (
                    cow_population_failed
                    and not _is_seat_preparation_timeout(exc)
                    and _path_presence(worktree_path) == "present"
                ):
                    try:
                        _discard_failed_cow_worktree(
                            project_root,
                            worktree_path,
                            dispatch_id,
                            occupancy_lock=(
                                created_occupancy_lock
                                if pending_remint_payload
                                else None
                            ),
                        )
                    except Exception as cleanup_exc:
                        detail = _stuck_present_checkout_reason(
                            worktree_path,
                            f"retryable CoW seat preparation failed for "
                            f"{worktree_path.name}: {exc}; checkout cleanup also "
                            f"failed: {cleanup_exc}"
                        )
                        raise WorktreeSeatUnavailable(
                            detail,
                            seat_name=worktree_path.name,
                            reason="cow_required",
                            skipped_slots=((worktree_path.name, "cow_required"),),
                        ) from exc
                raise
            _verify_existing_seat(
                project_root,
                worktree_path,
                deadline=population_deadline,
                probe_budget=probe_budget,
            )
            if pending_remint_payload:
                pending_manifest = _read_remint_manifest(
                    project_root, worktree_path
                )
                if pending_manifest is None:
                    raise WorktreeSeatResetRefused(
                        f"remint payload recovery record disappeared for "
                        f"{seat_name}; refusing slot"
                    )
                _refuse_remint_payload_collisions(
                    worktree_path,
                    target=base_commit,
                    paths=pending_manifest[1],
                )
        finally:
            release_allocation_lock()
        # Sparse seats need no second reset. A sparse fallback that completed
        # and verified its full-seat rollback also already has the target tree.
        if sparse_applied or (
            probe_budget is not None and probe_budget.full_seat_rollback_verified
        ):
            reset = False
    if not reset:
        branch_kwargs = (
            {
                "timeout": probe_budget.reserve(
                    "prepared seat branch verification",
                    SEAT_PREPARATION_PROBE_TIMEOUT_S,
                )
            }
            if probe_budget is not None
            else {"deadline": population_deadline}
        )
        actual = _git(
            worktree_path,
            "rev-parse",
            "--abbrev-ref",
            "HEAD",
            **branch_kwargs,
        ).strip()
        if expected_prior_dispatch_id is not None:
            expected_record, _expected_live = _holder_record(
                expected_prior_dispatch_id,
                project_root=project_root,
                lock_metadata=original_lock_metadata,
                journal_state_cache=journal_state_cache,
            )
            expected_branch = str(
                expected_record.get("worktree_branch") or ""
            ).strip()
            if not is_worktree_branch(expected_branch):
                raise WorktreeSeatUnavailable(
                    f"resume refused: worktree {seat_name} has no valid recorded "
                    f"branch for {expected_prior_dispatch_id}"
                )
            if actual != expected_branch:
                raise WorktreeSeatUnavailable(
                    f"resume refused: worktree {seat_name} is on branch {actual}; "
                    f"expected recorded branch {expected_branch} for "
                    f"{expected_prior_dispatch_id}",
                    seat_name=seat_name,
                    reason="branch_mismatch",
                )
            if original_lock_holder is None or prior_dispatch_id is None:
                raise WorktreeSeatUnavailable(
                    f"resume refused: worktree {seat_name} has unknown lock holder",
                    seat_name=seat_name,
                    reason="identity_unknown",
                )
            _validate_holder(
                worktree_path,
                original_lock_holder,
                project_root=project_root,
                lock_metadata=original_lock_metadata,
                journal_state_cache=journal_state_cache,
                process_cwd_census=process_cwd_census,
                end_orphaned_ssh_muxes=True,
                dead_holder_takeovers=dead_holder_takeovers,
            )
            if original_lock_holder != prior_dispatch_id:
                _validate_holder(
                    worktree_path,
                    prior_dispatch_id,
                    project_root=project_root,
                    lock_metadata=original_lock_metadata,
                    journal_state_cache=journal_state_cache,
                    process_cwd_census=process_cwd_census,
                    end_orphaned_ssh_muxes=True,
                    dead_holder_takeovers=dead_holder_takeovers,
                )
        elif existing:
            _validate_holder(
                worktree_path,
                prior_dispatch_id or original_lock_holder or "unknown-dispatch",
                project_root=project_root,
                lock_metadata=original_lock_metadata,
                journal_state_cache=journal_state_cache,
                process_cwd_census=process_cwd_census,
                end_orphaned_ssh_muxes=True,
                dead_holder_takeovers=dead_holder_takeovers,
            )
        if existing:
            _validate_seat_cwd_at_claim(
                worktree_path,
                holder_dispatch_id=prior_dispatch_id or original_lock_holder,
                end_orphaned_ssh_muxes=True,
            )
        if pending_remint_payload:
            assert pending_manifest is not None
            _reconcile_remint_payload(project_root, worktree_path)
        return complete_preparation(
            actual,
            previous_lock_contents=(
                None if sparse_applied else original_lock_contents
            ),
        )
    remint_for_population = False
    private_bytes_before = None
    preserve_cow_payload = bool(
        existing
        and reset
        and expected_prior_dispatch_id is None
        and dispatch_id != prior_dispatch_id
        and cow_plan
        and cow_plan[0]
        and cow_plan[1] is None
    )
    if preserve_cow_payload:
        import goalflight_seat_cow as cow

        report = cow.read_seat_cow_report(worktree_path)
        if not isinstance(report, dict) or report.get("population") != "cow":
            remint_for_population = True
        elif report.get("profile_digest") not in (
            None,
            cow.profile_digest(cow_plan[2] or "/*\n"),
        ):
            remint_for_population = True
        elif (
            report.get("filesystem") == "apfs"
            and isinstance(report.get("template_commit"), str)
        ):
            population_deadline = cow._population_deadline(population_deadline)
            # Limit optional measurement to one ordinary preparation probe.
            measure_deadline = min(
                population_deadline, time.monotonic() + SEAT_PREPARATION_PROBE_TIMEOUT_S,
            )
            try:
                limit = cow.seat_remint_private_bytes_limit()
                measured = cow.seat_private_bytes(
                    worktree_path, report["template_commit"], deadline=measure_deadline,
                )
            except (OSError, subprocess.SubprocessError, WorktreeSeatError) as exc:
                logging.getLogger(__name__).debug(
                    "skipping divergence check for %s: %s", worktree_path, exc,
                )
            else:
                if measured > limit and time.monotonic() < measure_deadline:
                    remint_for_population = True
                    private_bytes_before = measured

    precheck = None
    head = original_head
    if existing and reset:
        try:
            assert head is not None
            precheck = _precheck_quarantine_worktree(
                worktree_path,
                seat_name=seat_name,
                timeout=SEAT_RESET_GIT_TIMEOUT_S,
                probe_budget=probe_budget,
            )
            if (
                cow_plan is not None
                and cow_plan[0]
                and cow_plan[1] not in (None, _NO_COW_TEMPLATE)
                and precheck[1]
            ):
                # A failed CoW plan must leave the occupied checkout and its
                # payload untouched; do not stash it before refusing reset.
                raise _cow_population_failure(worktree_path, cow_plan[1])
            seat_payload_stash, seat_payload_paths = _stash_seat_reset_payload(
                worktree_path,
                preserve_cow_payload=preserve_cow_payload,
                prior_dispatch_id=prior_dispatch_id,
                lock_file=lock_file,
                dispatch_id=dispatch_id,
                controller_label=controller_label,
            )
            if seat_payload_stash is not None:
                logging.getLogger(__name__).warning(
                    "worktree seat %s payload from previous occupant %s stashed at %s",
                    seat_name,
                    prior_dispatch_id or "unknown",
                    seat_payload_stash,
                )
        except WorktreeSeatPayloadMoveRefused as exc:
            reason = str(exc)
            try:
                _write_occupant(
                    lock_file,
                    seat_name=seat_name,
                    dispatch_id=dispatch_id,
                    controller_label=controller_label,
                    reconciliation_required=reason,
                )
            except Exception as marker_error:
                raise WorktreeSeatPayloadMoveRefused(
                    f"seat_preparation_failed:{seat_name}; {reason}; "
                    f"reconciliation marker failed: {marker_error}"
                ) from exc
            raise
        except WorktreeSeatUnavailable:
            raise
        except WorktreeSeatResetRefused:
            raise
        except (WorktreeSeatError, OSError) as exc:
            raise WorktreeSeatResetRefused(
                f"cannot inspect dirty worktree {seat_name}: {exc}; refusing reset"
            ) from exc

    if remint_for_population:
        assert head is not None
        pinned = keep_ref_containing_commit(
            project_root, head, deadline=time.monotonic() + SEAT_PREPARATION_PROBE_TIMEOUT_S,
        )
        if pinned["verdict"] != YES:
            _update_ref_and_verify(project_root, f"refs/keep/seat-retired/{head}", head)

    keep_ref = None
    if safety is not None and safety["conditions"]["commits_preserved"]["verdict"] == NO:
        pinned = pin_unique_commits(
            worktree_path,
            base_commit=base_commit,
            moving_ref=safety.get("moving_ref"),
            worktree_id=f"{seat_name}-{prior_dispatch_id or 'unknown-dispatch'}",
            timeout=SEAT_RESET_GIT_TIMEOUT_S,
        )
        if pinned["verdict"] != YES:
            raise WorktreeSeatResetRefused(
                f"refusing to reset worktree {seat_name}: {pinned['reason']}"
            )
        keep_ref = str(pinned.get("keep_ref") or "") or None
    if existing and reset:
        assert head is not None
        stamp = str(time.time_ns())
        keep_ref = _keep_head_ref(worktree_path, prior_dispatch_id, stamp, head)
        _update_ref_and_verify(worktree_path, keep_ref, head, old="")
    try:
        quarantine_branch = _quarantine_dirty_worktree(
            worktree_path,
            seat_name=seat_name,
            abandoned_dispatch_id=prior_dispatch_id,
            precheck=precheck,
            stashed_untracked_paths=seat_payload_paths if existing and reset else (),
        )
    except WorktreeSeatResetRefused:
        raise
    except (WorktreeSeatError, OSError) as exc:
        raise WorktreeSeatResetRefused(
            f"cannot quarantine dirty worktree {seat_name}: {exc}"
        ) from exc
    if (
        prior_dispatch_id
        and (keep_ref or quarantine_branch)
        and goalflight_journal.resolve_journal_path(project_root).is_file()
    ):
        prior_attempt = goalflight_journal.Journal.open_reader(
            project_root
        ).attempt_for_dispatch(prior_dispatch_id)
        if prior_attempt is not None:
            metadata = {
                key: value
                for key, value in (
                    ("worktree_keep_ref", keep_ref),
                    ("worktree_quarantine_ref", quarantine_branch),
                )
                if value
            }
            recorded = goalflight_journal.Journal(
                project_root
            ).update_attempt_resume_metadata(prior_dispatch_id, metadata)
            if not recorded.committed or recorded.value is not True:
                raise WorktreeSeatResetRefused(
                    f"could not record recovery refs for reclaimed dispatch "
                    f"{prior_dispatch_id}; refusing to reset {seat_name}"
                )

    remint_completed = False

    def prepare_checkout(attempt: int) -> str:
        nonlocal population_deadline, probe_budget, reminted, remint_completed
        nonlocal pending_remint_payload, pending_manifest
        if attempt and probe_budget is not None:
            probe_budget = _SeatPreparationProbeBudget()
        cow_remint = bool(
            existing
            and (
                require_cow_remint or missing_index or remint_for_population
                or (
                    original_head is not None
                    and original_head != base_commit
                    and cow_plan is not None
                    and cow_plan[0]
                    and cow_plan[1] is None
                )
            )
        )
        if cow_remint and not (require_cow_remint or missing_index or remint_for_population):
            import goalflight_seat_cow as cow

            attribute_probe_kwargs = (
                {
                    "deadline": time.monotonic()
                    + probe_budget.reserve(
                        "changed-base remint attribute check",
                        SEAT_PREPARATION_PROBE_TIMEOUT_S,
                    )
                }
                if probe_budget is not None
                else {}
            )
            try:
                cow_remint = not cow._attributes_changed(
                    worktree_path,
                    original_head,
                    base_commit,
                    **attribute_probe_kwargs,
                )
            except cow.CowFallback:
                cow_remint = False
        if cow_remint and not remint_completed:
            if pending_remint_payload:
                _reconcile_remint_payload(project_root, worktree_path)
                pending_remint_payload = False
                pending_manifest = None
            reminted = True
            _remint_reused_seat(
                project_root,
                worktree_path,
                branch=branch,
                base_commit=base_commit,
                keep_id=dispatch_id,
                cow_plan=cow_plan or (False, None, None),
                occupancy_lock=occupancy_lock,
                probe_budget=probe_budget,
                require_cow=require_cow_remint,
                private_bytes_before=private_bytes_before,
                population_deadline=population_deadline,
            )
            remint_completed = True
        elif not remint_completed:
            if cow_plan and cow_plan[0]:
                import goalflight_seat_cow as cow

                population_deadline = cow._population_deadline(
                    None if attempt else population_deadline
                )
            # A whole-tree removal under a 30 s launch limit half-deleted 11 seats
            # on 2026-11-30. Dedupe regains CoW sharing.
            _prepare_seat_checkout(
                worktree_path,
                project_root=project_root,
                branch=branch,
                base_commit=base_commit,
                keep_id=dispatch_id,
                cow_plan=cow_plan,
                population_deadline=population_deadline,
                probe_budget=probe_budget,
            )

        restoring_pending_payload = pending_remint_payload
        if restoring_pending_payload:
            pending_manifest = _read_remint_manifest(
                project_root, worktree_path
            )
            if pending_manifest is None:
                raise WorktreeSeatResetRefused(
                    f"remint payload recovery record disappeared for "
                    f"{seat_name}; refusing slot"
                )
            _refuse_remint_payload_collisions(
                worktree_path,
                target=base_commit,
                paths=pending_manifest[1],
            )
            _reconcile_remint_payload(project_root, worktree_path)
            pending_remint_payload = False
        if probe_budget is not None:
            # A successful full-seat rollback already checked cleanliness and
            # index state. Skip the redundant post-reset status in that case.
            check_post_reset_status = (
                restoring_pending_payload or not probe_budget.full_seat_rollback_verified
            )
            branch_kwargs = {
                "timeout": probe_budget.reserve(
                    "post-reset named-branch verification",
                    SEAT_PREPARATION_PROBE_TIMEOUT_S,
                )
            }
        else:
            verification_deadline = population_deadline
            check_post_reset_status = True
            status_kwargs = {"deadline": verification_deadline}
            branch_kwargs = {"deadline": verification_deadline}
        leftover = []
        if check_post_reset_status and probe_budget is not None:
            leftover = [
                record
                for record in _seat_preparation_status_records(
                    worktree_path,
                    untracked="all",
                    step="post-reset cleanliness status",
                    probe_budget=probe_budget,
                )
                if _status_is_product(record)
            ]
        elif check_post_reset_status:
            leftover = [
                record
                for record in _status_records(
                    worktree_path, **status_kwargs
                )
                if _status_is_product(record)
            ]
        if leftover:
            leftover_paths = sorted(
                {path for _status, paths in leftover for path in paths}
            )
            refusal = (
                WorktreeSeatPayloadMoveRefused if restoring_pending_payload
                else WorktreeSeatError
            )
            raise refusal(
                f"worktree {seat_name} is not clean after acquire-time reset; "
                f"leftover paths: {leftover_paths!r}"
            )
        return _assert_seat_on_named_branch(
            worktree_path,
            seat_name=seat_name,
            branch=branch,
            **branch_kwargs,
        )

    try:
        actual_branch = (
            _retry_seat_preparation(prepare_checkout) if existing else prepare_checkout(0)
        )
    except Exception as exc:
        if isinstance(exc, WorktreeSeatPayloadMoveRefused):
            reason = str(exc)
            try:
                _write_occupant(
                    lock_file,
                    seat_name=seat_name,
                    dispatch_id=dispatch_id,
                    controller_label=controller_label,
                    reconciliation_required=reason,
                )
            except Exception as marker_error:
                reason += f"; reconciliation marker failed: {marker_error}"
                raise WorktreeSeatPayloadMoveRefused(
                    f"seat_preparation_failed:{seat_name}; {reason}"
                ) from exc
            raise
        if not existing and _is_seat_preparation_timeout(exc):
            raise
        rollback_remint = remint_completed and isinstance(
            exc, SeatPreparationDeadlineExceeded
        )
        if reminted and not rollback_remint and isinstance(
            exc, (WorktreeSeatUnavailable, WorktreeSeatResetRefused,
                  SeatPreparationDeadlineExceeded)
        ):
            # Remint rolled back before the occupant record was changed.
            if seat_payload_stash is not None:
                try:
                    _restore_seat_reset_payload(
                        worktree_path,
                        seat_payload_stash,
                        seat_payload_paths,
                        lock_file=lock_file,
                        dispatch_id=prior_dispatch_id or dispatch_id,
                        controller_label=(
                            original_lock_metadata.get("controller_label")
                            or controller_label
                        ),
                    )
                except WorktreeSeatPayloadMoveRefused as restore_error:
                    reason = f"{exc}; prior payload restore failed: {restore_error}"
                    try:
                        _write_occupant(
                            lock_file,
                            seat_name=seat_name,
                            dispatch_id=dispatch_id,
                            controller_label=controller_label,
                            reconciliation_required=reason,
                        )
                    except Exception as marker_error:
                        reason += f"; reconciliation marker failed: {marker_error}"
                    raise WorktreeSeatPayloadMoveRefused(
                        f"seat_preparation_failed:{seat_name}; {reason}"
                    ) from exc
            raise
        if existing and (not reminted or rollback_remint):
            with _seat_cleanup_budget():
                rollback_deadline = time.monotonic() + SEAT_RESET_GIT_TIMEOUT_S
                try:
                    assert original_head is not None
                    cow_rollback = cow_plan is not None and cow_plan[0]
                    if original_branch and original_branch != "HEAD":
                        branch_owner = _worktree_checking_out_branch(
                            worktree_path,
                            original_branch,
                            deadline=rollback_deadline,
                        )
                        if (
                            branch_owner is not None
                            and branch_owner.resolve(strict=False)
                            != worktree_path.resolve(strict=False)
                        ):
                            raise WorktreeSeatError(
                                f"original branch {original_branch} is checked out at "
                                f"{branch_owner}"
                            )
                        if cow_rollback:
                            _set_seat_branch_head(
                                worktree_path,
                                original_branch,
                                original_head,
                                deadline=rollback_deadline,
                            )
                        else:
                            _refuse_forced_checkout_overwrites(
                                worktree_path,
                                head=original_head,
                                target=original_head,
                                deadline=rollback_deadline,
                            )
                            _plain_checkout_forbidden(
                                worktree_path, "checkout --force", forbidden=not rollback_remint,
                            )
                            _git(
                                worktree_path,
                                "checkout",
                                "--no-overwrite-ignore",
                                "--force",
                                "-B",
                                original_branch,
                                original_head,
                                deadline=rollback_deadline,
                            )
                    elif cow_rollback:
                        current_head = _git(
                            worktree_path,
                            "rev-parse",
                            "HEAD",
                            deadline=rollback_deadline,
                        ).strip()
                        _git(
                            worktree_path,
                            "update-ref",
                            "--no-deref",
                            "HEAD",
                            original_head,
                            current_head,
                            deadline=rollback_deadline,
                        )
                    else:
                        _refuse_forced_checkout_overwrites(
                            worktree_path,
                            head=original_head,
                            target=original_head,
                            deadline=rollback_deadline,
                        )
                        _plain_checkout_forbidden(
                            worktree_path, "checkout --force", forbidden=not rollback_remint,
                        )
                        _git(
                            worktree_path,
                            "checkout",
                            "--no-overwrite-ignore",
                            "--force",
                            "--detach",
                            original_head,
                            deadline=rollback_deadline,
                        )
                    restored_branch = _git(
                        worktree_path,
                        "rev-parse",
                        "--abbrev-ref",
                        "HEAD",
                        deadline=rollback_deadline,
                    ).strip()
                    restored_head = _git(
                        worktree_path,
                        "rev-parse",
                        "HEAD",
                        deadline=rollback_deadline,
                    ).strip()
                    if (restored_branch, restored_head) != (
                        original_branch,
                        original_head,
                    ):
                        raise WorktreeSeatError(
                            "rollback did not restore the saved seat branch and HEAD"
                        )
                    if cow_rollback:
                        tracked_changes = _status_records(
                            worktree_path,
                            untracked="no",
                            deadline=rollback_deadline,
                        )
                        if tracked_changes:
                            import goalflight_seat_cow as cow

                            pattern = cow_plan[2] or _cow_profile_pattern(project_root)
                            restored = _rematerialize_seat_checkout(
                                worktree_path,
                                previous_head=None,
                                project_root=project_root,
                                base_commit=original_head,
                                pattern=pattern,
                                cow_enabled=True,
                                deadline=rollback_deadline,
                            )
                            if restored is None:
                                raise WorktreeSeatError(
                                    "CoW rollback returned no populated payload"
                                )
                            restored = _finish_cow_checkout(
                                worktree_path,
                                restored,
                                project_root=project_root,
                                base_commit=original_head,
                                pattern=pattern,
                                sparse=bool(restored.get("sparse")),
                                deadline=rollback_deadline,
                            )
                            _report_cow_population(
                                worktree_path,
                                enabled=True,
                                pattern=pattern,
                                operation="reuse",
                                cow_result=restored,
                                reason=None,
                            )
                except Exception as rollback_error:
                    if (
                        cow_plan is not None
                        and cow_plan[0]
                        and isinstance(exc, WorktreeSeatUnavailable)
                        and exc.reason in {"cow_required", "cow_remint_failed"}
                    ):
                        raise _cow_population_failure(
                            worktree_path,
                            f"{exc}; CoW rollback failed: {rollback_error}",
                        ) from exc
                    exc = WorktreeSeatError(
                        f"{exc}; checkout rollback failed: {rollback_error}"
                    )
                else:
                    if (
                        not pending_remint_payload
                        and not isinstance(exc, SeatPreparationDeadlineExceeded)
                    ):
                        if (
                            isinstance(exc, WorktreeSeatUnavailable)
                            and exc.reason in {"cow_required", "cow_remint_failed"}
                        ):
                            raise exc
                        raise WorktreeSeatResetRefused(
                            f"cannot reset worktree {seat_name}: {exc}"
                        ) from exc
        if isinstance(exc, SeatPreparationDeadlineExceeded):
            raise
        # A failed pending-payload recovery can leave bytes outside the seat.
        # Keep it unavailable until inspected.
        reconciliation_reason = str(exc) if existing else None
        try:
            _write_occupant(
                lock_file,
                seat_name=seat_name,
                dispatch_id=dispatch_id,
                controller_label=controller_label,
                reconciliation_required=reconciliation_reason,
            )
        except Exception as holder_error:
            raise WorktreeSeatError(
                f"seat_preparation_failed:{seat_name}; original preparation refusal: "
                f"{exc}; holder record update also failed: {holder_error}"
            ) from exc
        raise WorktreeSeatError(
            f"seat_preparation_failed:{seat_name}; original preparation refusal: {exc}"
        ) from exc
    return complete_preparation(
        actual_branch,
        quarantine_branch=quarantine_branch,
        keep_ref=keep_ref,
        reclaimed_dispatch_id=prior_dispatch_id,
        reminted=reminted,
    )


def _legacy_ring_candidates(project_root: Path) -> list[tuple[Path, Path]]:
    """Return existing label-ring trees and their legacy lock files."""
    root = repository_worktree_root(project_root)
    found: list[tuple[Path, Path]] = []
    if not root.is_dir():
        return found
    for label_root in sorted(root.iterdir(), key=lambda item: item.name):
        if not label_root.is_dir() or label_root.name.startswith("."):
            continue
        for path in sorted(label_root.iterdir(), key=lambda item: item.name):
            if not is_captive_seat_name(path.name):
                continue
            if path.is_symlink():
                raise WorktreeSeatError(
                    f"managed worktree path must not be a symlink: {path}"
                )
            if not path.is_dir():
                continue
            lock_path = _seat_lock_root(project_root, controller_label=label_root.name) / (
                f"{path.name}.lock"
            )
            found.append((path, lock_path))
    return found


def _candidate_lock_path(
    project_root: Path,
    worktree_path: Path,
    *,
    managed_root: Path,
    registry_root: Path | None = None,
) -> Path:
    """Resolve global new-pool locks and label-local migration locks."""

    def lock_root(controller_label: str | None = None) -> Path:
        if registry_root is None:
            return _seat_lock_root(
                project_root, controller_label=controller_label,
            )
        root = registry_root / "goalflight-worktree-seat-locks"
        if controller_label is not None:
            root /= sanitize_controller_ring_label(controller_label)
        return root

    try:
        if worktree_path.parent.resolve() == managed_root.resolve():
            return lock_root() / f"{worktree_path.name}.lock"
    except OSError:
        pass
    rel = worktree_path.resolve().relative_to(repository_worktree_root(project_root).resolve())
    if len(rel.parts) == 2 and is_captive_seat_name(rel.parts[1]):
        return lock_root(controller_label=rel.parts[0]) / (
            f"{rel.parts[1]}.lock"
        )
    return lock_root() / f"{worktree_path.name}.lock"


def worktree_lock_path_for_path(project_root: Path, worktree_path: Path) -> Path:
    """Return the lock path for a new-pool or migrated label-ring path."""
    return _candidate_lock_path(
        project_root.resolve(),
        worktree_path.resolve(strict=False),
        managed_root=repository_worktree_root(project_root),
    )


def _probe_worktree_seat_flock(
    project_root: Path,
    worktree_path: Path,
    *,
    managed_root: Path | None = None,
    deadline: float | None = None,
) -> tuple[bool | None, str | None]:
    """Probe a seat lock without creating it; unreadable identity means unknown."""
    lock_file = None
    lock_fd = None
    try:
        root = project_root.resolve()
        path = worktree_path.expanduser().resolve(strict=False)
        lock_path = _candidate_lock_path(
            root,
            path,
            managed_root=managed_root or repository_worktree_root(root),
        )
        lock_fd = _open_registered_lock(
            lock_path,
            _lock_open_flags() & ~os.O_CREAT,
            registry_root=_git_common_dir(root),
            allow_create=False,
            allow_unregistered=True,
            registration_deadline=deadline,
        )
        lock_file = os.fdopen(lock_fd, "r+", encoding="utf-8")
        lock_fd = None
    except (OSError, ValueError):
        if lock_fd is not None:
            os.close(lock_fd)
        return None, None

    try:
        try:
            fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            held = True
        except OSError:
            return None, None
        else:
            held = False
        try:
            holder = _known_lock_dispatch_id(lock_file)
        except (OSError, ValueError, UnicodeError):
            holder = None
        return held, holder
    finally:
        lock_file.close()


def _busy_worktree_message(
    project_root: Path,
    limit: int,
    occupants: list[tuple[str, dict]],
    *,
    journal_state_cache: dict[str, str] | None = None,
) -> str:
    ordered = sorted(
        occupants,
        key=lambda item: str(item[1].get("acquired_at") or "9999"),
    )
    oldest = ", ".join(
        _holder_description(
            name,
            payload,
            project_root=project_root,
            journal_state_cache=journal_state_cache,
        )
        for name, payload in ordered
    ) or "none recorded"
    return (
        f"{len(occupants)}/{limit} worktrees busy in {project_root.name}; "
        f"oldest holders: {oldest}"
    )


def _skipped_seat_clause(skipped: list[tuple[str, str]]) -> str:
    shown = skipped[:12]
    body = ", ".join(f"{name}={reason}" for name, reason in shown)
    remainder = len(skipped) - len(shown)
    if remainder:
        body += f", ... {remainder} more"
    return f"; skipped seats: {body}"


@contextmanager
def _hold_worktree_allocation_lock(
    project_root: Path, *, deadline: float | None = None
):
    """Hold the short admission lock.

    A zero wait budget fails immediately when this lock is busy. It is not
    held across ``git worktree add``.
    """
    with _hold_named_worktree_lock(
        project_root,
        "allocation.lock",
        description="worktree allocation lock",
        deadline=deadline,
    ):
        yield


@contextmanager
def _hold_worktree_mutation_lock(
    project_root: Path, *, deadline: float | None = None
):
    """Hold the lock that covers admin-dir and registration mutations.

    Absent-slot creation re-checks CLEAN and holds this lock across
    ``git worktree add`` and the new occupancy registration. The yielded
    callable releases it before checkout, so a file checkout or a later
    template build does not block GC or ``--drop-stale``. The admission
    lock stays free so a zero wait budget does not fail while another
    seat is being added.
    """
    with _hold_named_worktree_lock(
        project_root,
        "worktree-mutation.lock",
        description="worktree mutation lock",
        deadline=deadline,
    ) as release:
        yield release


@contextmanager
def _hold_named_worktree_lock(
    project_root: Path,
    lock_name: str,
    *,
    description: str,
    deadline: float | None = None,
):
    """Open, flock, and register one pool lock.

    The yielded callable drops the flock early. Closing the file in
    ``finally`` releases it if the caller did not.
    """
    deadline = _cap_seat_deadline(deadline)
    project_root = Path(project_root)
    registry_root = _git_common_dir(project_root, deadline=deadline)
    lock_root = registry_root / "goalflight-worktree-seat-locks"
    lock_root.mkdir(parents=True, exist_ok=True)
    lock_path = lock_root / lock_name
    try:
        lock_fd = _open_registered_lock(
            lock_path,
            _lock_open_flags(),
            registry_root=registry_root,
            allow_create=True,
            allow_unregistered=True,
            registration_deadline=deadline,
        )
    except OSError as exc:
        raise WorktreeSeatError(
            f"cannot open {description} {lock_path}: {exc}"
        ) from exc
    lock_file = os.fdopen(lock_fd, "r+", encoding="utf-8")
    try:
        _acquire_allocation_lock(
            lock_file,
            lock_path,
            deadline=deadline,
            description=description,
        )
        try:
            _adopt_exclusive_lock(
                lock_path,
                lock_file.fileno(),
                registry_root=registry_root,
                deadline=deadline,
            )
        except OSError as exc:
            raise WorktreeSeatError(
                f"cannot register {description} {lock_path}: {exc}"
            ) from exc
        released = False

        def release() -> None:
            nonlocal released
            if released:
                return
            fcntl.flock(lock_file.fileno(), fcntl.LOCK_UN)
            released = True

        yield release
    finally:
        lock_file.close()


def _remove_admin_dirs_naming_checkout(
    repo: Path,
    checkout: Path,
    *,
    clean_occupancy: bool = False,
    timeout: float | None = None,
) -> list[Path]:
    """Remove real admin dirs whose readable gitdir names ``checkout``.

    Symlinks and admins whose checkout location is unknown are left in place.
    The caller holds the mutation lock. When requested, occupancy registrations
    are checked and dropped before the matching admin dir is removed.
    """
    cleanup_deadline = (
        None if timeout is None else time.monotonic() + timeout
    )
    wanted = _normalized_path(checkout)
    removed: list[Path] = []
    try:
        common = _git_common_dir(
            repo,
            deadline=cleanup_deadline,
        )
    except WorktreeSeatError as exc:
        raise OSError(errno.EINVAL, str(exc)) from exc
    worktrees = Path(common) / "worktrees"
    if _path_presence(worktrees) != "present":
        return removed
    try:
        children = list(worktrees.iterdir())
    except OSError as exc:
        raise OSError(
            exc.errno or errno.EIO, f"cannot list admin dirs {worktrees}: {exc}"
        ) from exc
    for child in children:
        try:
            info = os.lstat(child)
        except OSError:
            continue
        if stat.S_ISLNK(info.st_mode) or not stat.S_ISDIR(info.st_mode):
            continue
        state, found = _admin_dir_checkout(child)
        if (
            state == "checkout_missing"
            and found is not None
            and _normalized_path(found) == wanted
            and _path_presence(found) == "absent"
        ):
            lock_fd = None
            if clean_occupancy:
                lock_fd = _release_registered_occupancy_for_removal(
                    child / OCCUPANCY_LOCK_NAME,
                    registry_root=common,
                    deadline=cleanup_deadline,
                )
            try:
                if timeout is None:
                    shutil.rmtree(child)
                else:
                    result = goalflight_subprocess.run_with_deadline(
                        [
                            sys.executable,
                            "-c",
                            "import shutil, sys; shutil.rmtree(sys.argv[1])",
                            str(child),
                        ],
                        deadline=cleanup_deadline,
                        timeout=timeout,
                        stdout=subprocess.PIPE,
                        stderr=subprocess.PIPE,
                        check=False,
                        kill_process_group_on_failure=True,
                    )
                    if result.returncode != 0:
                        detail = (result.stderr or result.stdout or "").strip()
                        raise OSError(
                            detail or f"admin-dir removal exited {result.returncode}"
                        )
            except subprocess.SubprocessError as exc:
                raise OSError(
                    errno.ETIMEDOUT,
                    f"timed out removing worktree admin directory {child}",
                ) from exc
            finally:
                if lock_fd is not None:
                    os.close(lock_fd)
            removed.append(child)
    return removed


def _salvage_hollow_seat(
    project_root: Path,
    worktree_path: Path,
    *,
    common: Path,
    holder: str,
    lock_metadata: dict,
    journal_state_cache: dict[str, str],
) -> None:
    """Move a stranded checkout intact while the seat and mutation locks are held."""
    deadline = time.monotonic() + SEAT_RESET_GIT_TIMEOUT_S
    with _acquire_worktree_path_transition_fence(
        worktree_path, shared=False, nonblocking=False, common_dir=common,
        deadline=deadline,
    ):
        if (
            worktree_path.is_symlink()
            or not worktree_path.is_dir()
            or _path_presence(worktree_path / ".git") != "absent"
            or _path_presence(_worktree_seat_unusable_path(worktree_path)) != "absent"
        ):
            raise WorktreeSeatResetRefused(f"cannot verify hollow seat {worktree_path}")
        _read_remint_manifest(project_root, worktree_path)
        admins = [
            admin for admin in (common / "worktrees").iterdir()
            if not admin.is_symlink()
            and _admin_dir_checkout(admin) == ("present", worktree_path)
        ]
        if len(admins) != 1 or _path_presence(admins[0] / "locked") != "absent":
            raise WorktreeSeatResetRefused(
                f"cannot verify a single unlocked registration for {worktree_path}"
            )
        admin = admins[0]
        head = (admin / "HEAD").read_text(encoding="utf-8").strip()
        branch = (
            head.removeprefix("ref: refs/heads/")
            if head.startswith("ref: refs/heads/")
            else "HEAD"
        )
        _validate_holder(
            worktree_path, holder, registered_branch=branch,
            project_root=project_root, lock_metadata=lock_metadata,
            journal_state_cache=journal_state_cache, require_census_for_prelaunch=True,
            allow_proven_dead_nonterminal=True, allow_missing_worker_identity=True,
            deadline=deadline,
        )
        _validate_seat_cwd_at_claim(worktree_path, holder_dispatch_id=holder)
        _, error = pin_worktree_head_before_remove(
            project_root, worktree_path, dispatch_id=holder,
            hollow_seat=True, deadline=deadline,
        )
        if error is not None:
            raise WorktreeSeatResetRefused(f"cannot pin hollow seat {worktree_path}: {error}")

        salvage_root = worktree_path.parent / ".goalflight-seat-salvage"
        _mkdir_and_fsync_parents(salvage_root)
        if salvage_root.is_symlink():
            raise WorktreeSeatResetRefused(f"salvage root is a symlink: {salvage_root}")
        # Check the registered inode even though the missing .git file can no
        # longer point the normal occupancy-lock opener to it.
        lock_path = admin / OCCUPANCY_LOCK_NAME
        lock_fd = _release_registered_occupancy_for_removal(
            lock_path, registry_root=common, deadline=deadline,
        )
        park = _parked_seat_root(worktree_path)
        try:
            _mkdir_and_fsync_parents(park)
            try:
                _park_seat(worktree_path, admin, park)
                salvage = salvage_root / f"{worktree_path.name}-{time.time_ns()}"
                os.rename(park, salvage)
            except OSError:
                _restore_parked_seat(
                    project_root, worktree_path, common=common, deadline=deadline,
                    old_fd=lock_fd,
                )
                if lock_fd is not None:
                    _adopt_exclusive_lock(
                        lock_path, lock_fd, registry_root=common, deadline=deadline,
                    )
                raise
            print(f"goalflight seat salvage: {worktree_path} moved to {salvage}", file=sys.stderr)
            _fsync_directory(salvage_root)
            _fsync_directory(park.parent)
        finally:
            if lock_fd is not None:
                os.close(lock_fd)


def _acquire_allocation_lock(
    allocation_file: TextIO,
    allocation_lock_path: Path,
    *,
    deadline: float | None,
    description: str = "worktree allocation lock",
) -> None:
    """Acquire one pool lock without overrunning a wait budget."""
    if deadline is None:
        fcntl.flock(allocation_file.fileno(), fcntl.LOCK_EX)
        return
    while True:
        try:
            fcntl.flock(allocation_file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            break
        except BlockingIOError as exc:
            if deadline <= 0 or time.monotonic() >= deadline:
                raise WorktreeSeatUnavailable(
                    f"seat wait expired while waiting for {description} "
                    f"{allocation_lock_path}"
                ) from exc
            time.sleep(min(0.05, max(0.0, deadline - time.monotonic())))
    # Do not begin seat inspection or launch preparation after a positive
    # capacity deadline. Once this check passes, worktree setup may finish
    # after the deadline; the caller already owns the admitted seat.
    if deadline > 0 and time.monotonic() >= deadline:
        raise WorktreeSeatUnavailable(
            f"seat wait expired before worktree admission after acquiring "
            f"{allocation_lock_path}"
        )


@_seat_preparation_guard("capacity_deadline")
def acquire_worktree_seat(
    project_root: Path,
    dispatch_id: str,
    *,
    _preclaimed_occupancy_lock: WorktreePathLock | None = None,
    base: str | None = None,
    branch: str | None = None,
    managed_root: Path | None = None,
    controller_label: str | None = None,
    reset: bool = True,
    occupy_path: Path | None = None,
    expected_prior_dispatch_id: str | None = None,
    allowed_prior_dispatch_ids: frozenset[str] | set[str] | None = None,
    capacity_deadline: float | None = None,
    before_reset: Callable[[Path, str | None], bool | None] | None = None,
    before_occupant: Callable[[Path, TextIO], None] | None = None,
    after_occupant: Callable[[Path], None] | None = None,
) -> WorktreeSeatLease:
    """Acquire one repository-wide managed ``s-N`` worktree.

    Existing label-ring paths remain valid during migration and count against
    the same repository cap. New paths and locks live directly under the
    repository's common Git directory, so controller labels remain metadata
    instead of allocating independent rings.
    """
    project_root = project_root.resolve()
    _verify_project_root(project_root)
    seat_limit = configured_worktree_seats()
    label = default_controller_ring_label(controller_label, project_root=project_root)
    resolved_base = base if base is not None else default_seat_base(project_root)
    base_commit = _git(project_root, "rev-parse", "--verify", f"{resolved_base}^{{commit}}")
    branch = str(branch or seat_branch_name(dispatch_id)).strip()
    branch_suffix = branch.split("/", 1)[1] if "/" in branch else ""
    if (
        not is_worktree_branch(branch)
        or not branch_suffix
        or not _SAFE_RING_LABEL.fullmatch(branch_suffix)
    ):
        raise WorktreeSeatError(
            f"invalid managed worktree branch {branch!r}; expected worktree/<id> or seat/<id>"
        )
    require_cow_remint = bool(reset and _remint_cow_flag_path().is_file())
    cow_plan = (
        _cow_prepare_outside_locks(
            project_root, base_commit, require_cow=require_cow_remint,
        )
        if reset
        else (False, None, None)
    )

    if not _seat_attempt_fits():
        raise SeatPreparationDeadlineExceeded(
            SeatPreparationDeadlineExceeded.prefix + "too little time after template preparation"
        )

    worktrees_root = project_root / "worktrees"
    if worktrees_root.is_symlink():
        raise WorktreeSeatError(
            f"managed worktree root must not be a symlink: {worktrees_root}"
        )
    if managed_root is not None:
        managed_root = managed_root.expanduser()
        if managed_root.is_symlink():
            raise WorktreeSeatError(
                f"managed worktree root must not be a symlink: {managed_root}"
            )
        managed_root = managed_root.resolve(strict=False)
    else:
        managed_root = repository_worktree_root(project_root)
    if managed_root.is_symlink():
        raise WorktreeSeatError(f"managed worktree root must not be a symlink: {managed_root}")
    managed_root_state = _path_presence(managed_root)
    if managed_root_state == "unknown":
        raise WorktreeSeatError(
            f"managed worktree root could not be inspected: {managed_root}"
        )
    if managed_root_state == "present" and not managed_root.is_dir():
        raise WorktreeSeatError(f"managed worktree root is not a directory: {managed_root}")

    lock_root = _seat_lock_root(project_root)
    if lock_root.is_symlink():
        raise WorktreeSeatError(f"worktree lock root must not be a symlink: {lock_root}")
    lock_root_state = _path_presence(lock_root)
    if lock_root_state == "unknown":
        raise WorktreeSeatError(f"worktree lock root could not be inspected: {lock_root}")
    if lock_root_state == "present" and not lock_root.is_dir():
        raise WorktreeSeatError(f"worktree lock root is not a directory: {lock_root}")
    lock_root.mkdir(parents=True, exist_ok=True)
    registry_root = _git_common_dir(project_root)

    flags = _lock_open_flags()
    allocation_lock_path = lock_root / "allocation.lock"
    try:
        allocation_fd = _open_registered_lock(
            allocation_lock_path,
            flags,
            registry_root=registry_root,
            allow_create=True,
            allow_unregistered=True,
            registration_deadline=capacity_deadline,
        )
    except OSError as exc:
        raise WorktreeSeatError(
            f"cannot open worktree allocation lock {allocation_lock_path}: {exc}"
        ) from exc
    allocation_file = os.fdopen(allocation_fd, "r+", encoding="utf-8")
    missing_mutation_context = None
    missing_mutation_release = None
    try:
        # The admission lock only serializes a nonblocking candidate pick.
        _acquire_allocation_lock(
            allocation_file,
            allocation_lock_path,
            deadline=capacity_deadline,
        )
        allocation_locked = True

        def release_allocation_lock() -> None:
            nonlocal allocation_locked
            if allocation_locked:
                fcntl.flock(allocation_file.fileno(), fcntl.LOCK_UN)
                allocation_locked = False

        while True:
            try:
                _adopt_exclusive_lock(
                    allocation_lock_path,
                    allocation_file.fileno(),
                    registry_root=registry_root,
                    deadline=time.monotonic(),
                )
            except OSError as exc:
                release_allocation_lock()
                if exc.errno != errno.ETIMEDOUT:
                    raise WorktreeSeatError(
                        f"cannot register worktree allocation lock "
                        f"{allocation_lock_path}: {exc}"
                    ) from exc
                if (
                    capacity_deadline is not None
                    and time.monotonic() >= capacity_deadline
                ):
                    raise WorktreeSeatUnavailable(
                        "seat wait expired while registering worktree allocation lock"
                    ) from exc
                time.sleep(0.01)
                _acquire_allocation_lock(
                    allocation_file,
                    allocation_lock_path,
                    deadline=capacity_deadline,
                )
                allocation_locked = True
            else:
                break
        # Candidate seat flocks serialize claims. Do not hold the global lock
        # while checking repository state or inspecting candidate holders.
        release_allocation_lock()
        canonical_lock_path = registry_root / OCCUPANCY_LOCK_NAME
        try:
            canonical_registry = _read_lock_registry(registry_root)
            has_canonical_registration = bool(
                _occupancy_registry_keys(canonical_registry, canonical_lock_path)
            )
        except OSError:
            has_canonical_registration = False
        if has_canonical_registration:
            # Use the stale-drop path's direct PID/start-token, terminal
            # record, and free-flock proofs. A live or unknown canonical
            # holder remains registered, but does not block absent seats.
            with contextlib.suppress(OSError, WorktreeSeatError):
                drop_one_stale_worktree_item(
                    project_root,
                    str(canonical_lock_path),
                    exclude_dispatch_id=dispatch_id,
                    exclude_claimant_identity=goalflight_ledger.process_identity(
                        os.getpid()
                    ),
                )
        clean_report = _repo_clean_report(project_root)
        journal_state_cache: dict[str, str] = {}
        cwd_snapshot: list[tuple[int, str]] | None = None

        def process_cwd_census() -> list[tuple[int, str]] | None:
            nonlocal cwd_snapshot
            # Called lazily under the existing candidate lock discipline.
            # Reuse a complete census across this acquisition, but preserve
            # the existing retry on UNKNOWN. Holder identity and both locks
            # are still checked afresh for every chosen candidate.
            if cwd_snapshot is None:
                cwd_snapshot = _process_cwd_snapshot(
                    timeout_s=PROCESS_CWD_SNAPSHOT_TIMEOUT_S
                )
            return cwd_snapshot

        def reacquire_allocation_lock() -> None:
            nonlocal allocation_locked
            if not allocation_locked:
                _acquire_allocation_lock(
                    allocation_file,
                    allocation_lock_path,
                    deadline=capacity_deadline,
                )
                allocation_locked = True

        capacity_global_candidates = [
            (
                managed_root / f"{CAPTIVE_SEAT_PREFIX}{slot}",
                lock_root / f"{CAPTIVE_SEAT_PREFIX}{slot}.lock",
            )
            for slot in range(1, seat_limit + 1)
        ]
        legacy_candidates = _legacy_ring_candidates(project_root)
        probe_flags = flags & ~os.O_CREAT

        if branch == seat_branch_name(dispatch_id):
            branch_owner = _worktree_checking_out_branch(project_root, branch)
            if branch_owner is not None and _path_presence(branch_owner) != "absent":
                if is_managed_worktree_path(
                    branch_owner, project_root=project_root
                ):
                    held, _holder = _probe_worktree_seat_flock(
                        project_root,
                        branch_owner,
                        managed_root=managed_root,
                        deadline=capacity_deadline,
                    )
                    if held is True:
                        raise WorktreeSeatUnavailable(
                            f"worktree {branch_owner.name} already holds "
                            f"{branch}; refusing to launch a second holder",
                            seat_name=branch_owner.name,
                            flock_held=True,
                        )
                    if held is None:
                        raise WorktreeSeatUnavailable(
                            f"dispatch_branch_owner_unknown:{branch_owner.name}; "
                            "refusing to touch the existing checkout",
                            seat_name=branch_owner.name,
                            reason="identity_unknown",
                        )
                raise _dispatch_branch_in_use(
                    branch_owner, project_root=project_root, branch=branch
                )

        def checkout_dispatch_id(candidate_path: Path) -> str | None:
            try:
                current_branch = _git(
                    candidate_path, "rev-parse", "--abbrev-ref", "HEAD"
                ).strip()
            except (OSError, WorktreeSeatError):
                return None
            prefix = WORKTREE_BRANCH_PREFIX + "/"
            if current_branch.startswith(prefix) and current_branch[len(prefix) :]:
                return current_branch[len(prefix) :]
            return None

        def holder_priority(candidate_path: Path, candidate_lock: Path) -> tuple[int, float]:
            """Rank free seats by whether reusing them strands resumable work."""
            lock_state = _path_presence(candidate_lock)
            path_state = _path_presence(candidate_path)
            if lock_state == "absent" and path_state == "absent":
                return (0, 0.0)

            holder_id = None
            holder_metadata = None
            if lock_state == "present":
                try:
                    fd = _open_registered_lock(
                        candidate_lock,
                        probe_flags,
                        registry_root=registry_root,
                        allow_unregistered=True,
                        registration_deadline=capacity_deadline,
                    )
                    with os.fdopen(fd, "r+", encoding="utf-8") as lock_file:
                        holder_metadata = _lock_metadata(lock_file)
                        holder_id = _known_lock_dispatch_id(lock_file)
                except OSError:
                    return (3, float("inf"))
            if holder_id is None and path_state == "present":
                holder_id = checkout_dispatch_id(candidate_path)
            if holder_id is None:
                return (0, 0.0) if path_state == "absent" else (3, float("inf"))

            record, _live = _holder_record(
                holder_id,
                project_root=project_root,
                lock_metadata=holder_metadata,
                journal_state_cache=journal_state_cache,
                allow_missing_worker_identity=True,
            )
            if record.get("_holder_source") == "journal":
                # Journal-only holders rank last because they lack a ledger
                # terminal timestamp; validation can still prove them dead.
                return (3, float("inf"))
            state = str(record.get("state") or "")
            terminal = goalflight_ledger.terminal_state_for(
                state, record.get("reason") or record.get("error")
            )
            if terminal == "complete" or state == "complete":
                terminal_at = goalflight_ledger.parse_utc(
                    record.get("ended_at") or record.get("updated_at")
                )
                if terminal_at is not None:
                    terminal_time = terminal_at.timestamp()
                    if (
                        time.time() - terminal_time
                        <= _worktree_complete_retention_grace_s()
                    ):
                        return (2, terminal_time)
                return (1, 0.0)
            if state == "cancelled" or terminal in {
                "error",
                "failed",
                "superseded",
                "withdrawn",
            }:
                return (1, 0.0)
            if terminal in {"", "unknown", "watcher_stopped"}:
                return (3, float("inf"))

            terminal_at = goalflight_ledger.parse_utc(
                record.get("ended_at") or record.get("updated_at")
            )
            try:
                terminal_time = terminal_at.timestamp() if terminal_at else float("inf")
            except (OverflowError, OSError, ValueError):
                terminal_time = float("inf")
            return (2, terminal_time)

        occupied_target = (
            Path(occupy_path).expanduser().resolve(strict=False)
            if occupy_path is not None
            else None
        )

        def scan_capacity_occupancy() -> tuple[
            list[tuple[str, dict]], set[Path], set[Path], list[tuple[str, str]]
        ]:
            occupants: list[tuple[str, dict]] = []
            occupied_paths: set[Path] = set()
            candidate_paths: set[Path] = set()
            skipped: list[tuple[str, str]] = []
            stale_seat_registrations = _missing_seat_occupancy_registrations(
                registry_root
            )

            def note_occupant(candidate_path: Path, metadata: dict) -> None:
                resolved_candidate = candidate_path.resolve(strict=False)
                if resolved_candidate not in occupied_paths:
                    occupied_paths.add(resolved_candidate)
                    occupants.append((str(candidate_path), metadata))

            for candidate_path, candidate_lock in [
                *capacity_global_candidates,
                *legacy_candidates,
            ]:
                if (
                    occupied_target is not None
                    and candidate_path.resolve(strict=False) == occupied_target
                ):
                    continue
                stale_registration = (
                    stale_seat_registrations.get(candidate_path.name)
                    if _normalized_path(candidate_path.parent)
                    == _normalized_path(managed_root)
                    else None
                )
                if stale_registration is not None:
                    note_occupant(candidate_path, {})
                    candidate_paths.add(candidate_path.resolve(strict=False))
                    reason = _not_clean_reason(
                        project_root,
                        [f"registry file_missing {stale_registration}"],
                    )
                    row = (candidate_path.name, reason)
                    if row not in skipped:
                        skipped.append(row)
                    continue
                lock_state = _path_presence(candidate_lock)
                candidate_state = _path_presence(candidate_path)
                if lock_state == "unknown" or candidate_state == "unknown":
                    note_occupant(candidate_path, {})
                    reason = _unknown_presence_reason(
                        candidate_path,
                        candidate_lock,
                        lock_state=lock_state,
                        path_state=candidate_state,
                    )
                    row = (candidate_path.name, reason)
                    if row not in skipped:
                        skipped.append(row)
                    continue
                if lock_state == "absent":
                    if candidate_state == "present":
                        note_occupant(candidate_path, {})
                        reason = _stuck_present_checkout_reason(
                            candidate_path, "no occupant record"
                        )
                        row = (candidate_path.name, reason)
                        if row not in skipped:
                            skipped.append(row)
                    continue
                # A known seat lock can proceed to candidate handling;
                # try_candidate rechecks the flock and the shared validator
                # decides whether an existing checkout can actually be reused.
                candidate_paths.add(candidate_path.resolve(strict=False))
                try:
                    probe_fd = _open_registered_lock(
                        candidate_lock,
                        probe_flags,
                        registry_root=registry_root,
                        allow_unregistered=True,
                        registration_deadline=capacity_deadline,
                    )
                except OSError:
                    # If the compatibility open cannot establish the lock
                    # identity, retain the candidate as an unknown occupant.
                    note_occupant(
                        candidate_path,
                        _unregistered_lock_metadata(candidate_lock),
                    )
                    continue
                probe_file = os.fdopen(probe_fd, "r+", encoding="utf-8")
                seat_lock_held = False
                try:
                    fcntl.flock(probe_file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError:
                    note_occupant(candidate_path, _lock_metadata(probe_file))
                else:
                    seat_lock_held = True
                    note_occupant(candidate_path, _lock_metadata(probe_file))
                finally:
                    if seat_lock_held:
                        fcntl.flock(probe_file.fileno(), fcntl.LOCK_UN)
                    probe_file.close()

            return occupants, occupied_paths, candidate_paths, skipped

        (
            capacity_occupants,
            capacity_occupied_paths,
            capacity_candidate_paths,
            capacity_skipped,
        ) = scan_capacity_occupancy()

        try:
            listed_owner = _worktree_checking_out_branch(project_root, branch)
        except WorktreeSeatError:
            listed_owner = None
        if (
            listed_owner is not None
            and _path_presence(listed_owner) == "absent"
            and _path_presence(_parked_seat_root(listed_owner)) == "absent"
        ):
            reason = clean_report.reason
            if "admin_dir" not in reason:
                admin = _missing_checkout_admin_text(project_root, listed_owner)
                admin_path = admin if admin != "unresolved" else str(listed_owner)
                extra = f"admin_dir checkout_missing {admin_path}"
                reason = f"repo_not_clean: {extra}; {reason}" if reason else extra
            skips = list(capacity_skipped)
            if not any(name == listed_owner.name for name, _skip_reason in skips):
                skips.append((listed_owner.name, reason))
            in_use = _dispatch_branch_in_use(
                listed_owner, project_root=project_root, branch=branch
            )
            in_use.skipped_slots = tuple(skips)
            raise in_use

        if (
            len(capacity_occupants) >= seat_limit
            and occupy_path is None
            and not capacity_candidate_paths
        ):
            release_allocation_lock()
            detail = _busy_worktree_message(
                project_root,
                seat_limit,
                capacity_occupants,
                journal_state_cache=journal_state_cache,
            )
            clause = ""
            if capacity_skipped:
                clause = _skipped_seat_clause(capacity_skipped)
            raise WorktreeSeatUnavailable(
                f"{detail}; refusing to create a new unmanaged worktree{clause}",
                skipped_slots=tuple(capacity_skipped),
            )
        if occupy_path is None:
            managed_root.mkdir(parents=True, exist_ok=True)

        def pin_capacity_skips(exc: WorktreeSeatError) -> WorktreeSeatError:
            if not getattr(exc, "skipped_slots", ()):
                exc.skipped_slots = tuple(capacity_skipped)
            return exc

        if occupy_path is not None:
            worktree_path = Path(occupy_path).expanduser().resolve(strict=False)
            worktree_state = _path_presence(worktree_path)
            parked = (
                is_managed_worktree_path(worktree_path, project_root=project_root)
                and _path_presence(_parked_seat_root(worktree_path)) != "absent"
            )
            if worktree_state == "unknown":
                raise pin_capacity_skips(WorktreeCwdRefused(
                    f"refusing to inspect --cwd {worktree_path}"
                ))
            if parked:
                release_allocation_lock()
                missing_mutation_context = _hold_worktree_mutation_lock(project_root)
                missing_mutation_release = missing_mutation_context.__enter__()
            elif worktree_state == "absent":
                if reset or expected_prior_dispatch_id is None:
                    raise pin_capacity_skips(WorktreeCwdRefused(
                        f"refusing to create missing --cwd {worktree_path}"
                    ))
                # A resume may recreate only its exact recorded seat, and only
                # after taking the same mutation lock used by ordinary absent
                # seat creation. The later seat-lock check validates the owner.
                release_allocation_lock()
                missing_mutation_context = _hold_worktree_mutation_lock(project_root)
                missing_mutation_release = missing_mutation_context.__enter__()
                fresh = _repo_clean_report(project_root)
                if not fresh.clean:
                    raise pin_capacity_skips(WorktreeSeatUnavailable(
                        f"worktree {worktree_path.name} skipped ({fresh.reason}); "
                        "refusing recreate",
                        seat_name=worktree_path.name,
                        reason=fresh.reason or "repo_not_clean",
                    ))
                if _path_presence(worktree_path) != "absent":
                    raise pin_capacity_skips(WorktreeCwdRefused(
                        f"resume refused: missing seat path changed during admission: "
                        f"{worktree_path}"
                    ))
                _remove_admin_dirs_naming_checkout(
                    project_root, worktree_path, clean_occupancy=True
                )
            seat_name = worktree_path.name
            if not is_captive_seat_name(seat_name) and _slot_from_seat_name(
                seat_name, WORKTREE_SEAT_PREFIX
            ) is None:
                raise pin_capacity_skips(WorktreeCwdRefused(
                    f"--cwd {worktree_path} is not a managed repository worktree in "
                    f"{managed_root}; pass --in-place for the project root"
                ))
            if not is_managed_worktree_path(worktree_path, project_root=project_root):
                raise pin_capacity_skips(WorktreeCwdRefused(
                    f"--cwd {worktree_path} is not in the repository worktree pool"
                ))
            lock_path = _candidate_lock_path(
                project_root, worktree_path, managed_root=managed_root
            )
            try:
                lock_fd = _open_registered_lock(
                    lock_path,
                    flags,
                    registry_root=registry_root,
                    allow_create=True,
                    allow_unregistered=True,
                    registration_deadline=capacity_deadline,
                )
            except OSError as exc:
                raise pin_capacity_skips(WorktreeSeatError(
                    f"cannot open worktree lock {lock_path}: {exc}"
                )) from exc
            lock_file = os.fdopen(lock_fd, "r+", encoding="utf-8")
            try:
                fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                lock_metadata = _lock_metadata(lock_file)
                release_allocation_lock()
                occupant = _occupant_description(
                    lock_file,
                    seat_name,
                    project_root=project_root,
                    journal_state_cache=journal_state_cache,
                )
                current_holder = _attribute_prelaunch_seat_holder(
                    worktree_path,
                    _known_lock_dispatch_id(lock_file),
                    project_root=project_root,
                    lock_metadata=lock_metadata,
                    journal_state_cache=journal_state_cache,
                )
                lock_file.close()
                if (
                    expected_prior_dispatch_id is not None
                    and current_holder is not None
                    and current_holder != expected_prior_dispatch_id
                ):
                    raise pin_capacity_skips(WorktreeSeatReclaimed(
                        f"resume refused: worktree {seat_name} was reclaimed by "
                        f"{current_holder}; expected recorded holder "
                        f"{expected_prior_dispatch_id}; refusing to reset or recreate it",
                        seat_name=seat_name,
                        current_holder=current_holder,
                        expected_holder=expected_prior_dispatch_id,
                        flock_held=True,
                    ))
                raise pin_capacity_skips(WorktreeSeatUnavailable(
                    f"worktree {seat_name} is held: {occupant}; "
                    "refusing to git worktree add a new unmanaged path",
                    seat_name=seat_name,
                    current_holder=current_holder,
                    flock_held=True,
                ))
            try:
                try:
                    _adopt_exclusive_lock(
                        lock_path,
                        lock_file.fileno(),
                        registry_root=registry_root,
                        deadline=time.monotonic(),
                    )
                except OSError as exc:
                    raise WorktreeSeatError(
                        f"cannot register worktree lock {lock_path}: {exc}"
                    ) from exc
                if parked:
                    if _path_presence(_parked_seat_root(worktree_path)) != "absent":
                        _recover_interrupted_seat(project_root, worktree_path, registry_root)
                    missing_mutation_release()
                    missing_mutation_release = None
                    worktree_state = _path_presence(worktree_path)
                    if worktree_state != "present":
                        raise WorktreeCwdRefused(f"refusing to occupy missing --cwd {worktree_path}")
                lock_metadata = _lock_metadata(lock_file)
                prior_dispatch_id = _attribute_prelaunch_seat_holder(
                    worktree_path,
                    _known_lock_dispatch_id(lock_file),
                    project_root=project_root,
                    lock_metadata=lock_metadata,
                    journal_state_cache=journal_state_cache,
                )
                if (
                    expected_prior_dispatch_id is not None
                    and prior_dispatch_id is None
                ):
                    raise WorktreeSeatUnavailable(
                        f"resume refused: worktree {seat_name} has unknown ownership; "
                        "its lock metadata is empty or unreadable, so it is not reclaimable",
                        seat_name=seat_name,
                        reason="identity_unknown",
                    )
                if (
                    expected_prior_dispatch_id is not None
                    and prior_dispatch_id != expected_prior_dispatch_id
                ):
                    allowed = allowed_prior_dispatch_ids or set()
                    if prior_dispatch_id not in allowed:
                        release_allocation_lock()
                        terminal_reclaimed = (
                            prior_dispatch_id is not None
                            and _holder_is_terminal(
                                prior_dispatch_id,
                                project_root=project_root,
                                lock_metadata=lock_metadata,
                                journal_state_cache=journal_state_cache,
                            )
                        )
                        raise WorktreeSeatReclaimed(
                            f"resume refused: worktree {seat_name} was reclaimed by "
                            f"{prior_dispatch_id}; expected recorded holder "
                            f"{expected_prior_dispatch_id}; refusing to reset or recreate it",
                            current_holder=prior_dispatch_id,
                            expected_holder=expected_prior_dispatch_id,
                            terminal_reclaimed=terminal_reclaimed,
                        )
                lease = _prepare_claimed_seat(
                    project_root=project_root,
                    worktree_path=worktree_path,
                    seat_name=seat_name,
                    lock_file=lock_file,
                    dispatch_id=dispatch_id,
                    prior_dispatch_id=prior_dispatch_id,
                    branch=branch,
                    base_commit=base_commit,
                    reset=reset,
                    expected_prior_dispatch_id=expected_prior_dispatch_id,
                    controller_label=label,
                    before_reset=before_reset,
                    before_occupant=before_occupant,
                    after_occupant=after_occupant,
                    release_allocation_lock=release_allocation_lock,
                    release_mutation_lock=missing_mutation_release,
                    journal_state_cache=journal_state_cache,
                    process_cwd_census=process_cwd_census,
                    cow_plan=cow_plan,
                    require_cow_remint=require_cow_remint,
                    _preclaimed_occupancy_lock=_preclaimed_occupancy_lock,
                )
                pinned_slots = list(lease.skipped_slots or capacity_skipped)
                if not clean_report.clean and not any(
                    "repo_not_clean" in reason for _name, reason in pinned_slots
                ):
                    pinned_slots.append(
                        (
                            _not_clean_skip_seat(clean_report.items),
                            clean_report.reason,
                        )
                    )
                lease.skipped_slots = tuple(pinned_slots)
                return lease
            except BaseException as exc:
                lock_file.close()
                if isinstance(exc, WorktreeSeatError) and not getattr(exc, "skipped_slots", ()):
                    exc.skipped_slots = tuple(capacity_skipped)
                raise

        hwm = min(_read_ring_hwm(lock_root), seat_limit)
        global_candidates = [
            (
                managed_root / f"{CAPTIVE_SEAT_PREFIX}{slot}",
                lock_root / f"{CAPTIVE_SEAT_PREFIX}{slot}.lock",
            )
            for slot in range(1, hwm + 1)
        ]
        legacy_candidates = _legacy_ring_candidates(project_root)
        occupants = list(capacity_occupants)
        occupied_paths = set(capacity_occupied_paths)
        refused: list[str] = []
        skipped: list[tuple[str, str]] = []

        def take(lease: WorktreeSeatLease | None) -> WorktreeSeatLease | None:
            if lease is not None:
                if (
                    not clean_report.clean
                    and not created_under_clean_recheck
                    and not any(
                        "repo_not_clean" in reason for _name, reason in skipped
                    )
                ):
                    note_skip(
                        _not_clean_skip_seat(clean_report.items),
                        clean_report.reason,
                    )
                lease.skipped_slots = tuple(skipped)
            return lease

        def skip_clause() -> str:
            if not skipped:
                return ""
            return _skipped_seat_clause(skipped)

        def note_skip(name: str, reason: str) -> None:
            row = (name, reason)
            if row not in skipped:
                skipped.append(row)

        def other_occupant_count(candidate_path: Path) -> int:
            count = len(occupants)
            if candidate_path.resolve(strict=False) in occupied_paths:
                count -= 1
            return count

        def refresh_capacity_occupancy() -> None:
            nonlocal capacity_occupants, capacity_occupied_paths
            nonlocal capacity_candidate_paths, capacity_skipped
            nonlocal occupants, occupied_paths
            (
                capacity_occupants,
                capacity_occupied_paths,
                capacity_candidate_paths,
                capacity_skipped,
            ) = scan_capacity_occupancy()
            occupants = list(capacity_occupants)
            occupied_paths = set(capacity_occupied_paths)
            for name, reason in capacity_skipped:
                note_skip(name, reason)

        def remember_skips(exc: BaseException) -> None:
            if isinstance(exc, WorktreeSeatError) and not getattr(exc, "skipped_slots", ()):
                exc.skipped_slots = tuple(skipped)

        created_under_clean_recheck = False

        def stale_seat_registration(path: Path) -> Path | None:
            if _normalized_path(path.parent) != _normalized_path(managed_root):
                return None
            return _missing_seat_occupancy_registrations(registry_root).get(
                path.name
            )

        def skip_stale_seat_registration(path: Path, registration: Path) -> None:
            note_skip(
                path.name,
                _not_clean_reason(
                    project_root,
                    [f"registry file_missing {registration}"],
                ),
            )
            resolved_path = path.resolve(strict=False)
            if resolved_path not in occupied_paths:
                occupied_paths.add(resolved_path)
                occupants.append((str(path), {}))

        def try_candidate(
            worktree_path: Path,
            lock_path: Path,
            *,
            require_ancestor: bool = False,
            mutation_held: bool = False,
            release_mutation: Callable[[], None] | None = None,
        ):
            nonlocal cwd_snapshot
            preparation_started = False
            parked = _path_presence(_parked_seat_root(worktree_path)) != "absent"
            if parked and not mutation_held:
                release_allocation_lock()
                with _hold_worktree_mutation_lock(project_root) as release_mutation:
                    return try_candidate(
                        worktree_path, lock_path, require_ancestor=require_ancestor,
                        mutation_held=True, release_mutation=release_mutation,
                    )
            stale_registration = stale_seat_registration(worktree_path)
            if stale_registration is not None and not parked:
                skip_stale_seat_registration(worktree_path, stale_registration)
                return None
            lock_state = _path_presence(lock_path)
            path_state = _path_presence(worktree_path)
            if lock_state == "unknown" or path_state == "unknown":
                note_skip(
                    worktree_path.name,
                    _unknown_presence_reason(
                        worktree_path,
                        lock_path,
                        lock_state=lock_state,
                        path_state=path_state,
                    ),
                )
                resolved_path = worktree_path.resolve(strict=False)
                if resolved_path not in occupied_paths:
                    occupied_paths.add(resolved_path)
                    occupants.append((str(worktree_path), {}))
                return None
            hollow = (
                reset and path_state == "present" and lock_state == "present"
                and _path_presence(worktree_path / ".git") == "absent"
                and _path_presence(_worktree_seat_unusable_path(worktree_path)) == "absent"
            )
            unusable_reason = None if hollow or parked else _unusable_seat_skip_reason(
                worktree_path, path_state=path_state
            )
            if hollow and not mutation_held:
                if require_ancestor:
                    return None
                release_allocation_lock()
                with _hold_worktree_mutation_lock(project_root) as release_mutation:
                    return try_candidate(
                        worktree_path, lock_path, mutation_held=True,
                        release_mutation=release_mutation,
                    )
            if mutation_held and path_state == "present" and not (hollow or parked):
                # A replacement appeared while this candidate waited for the
                # mutation lock. Reuse must be free to take that lock itself.
                assert release_mutation is not None
                release_mutation()
                mutation_held = False
            if unusable_reason is not None:
                note_skip(worktree_path.name, unusable_reason)
                resolved_path = worktree_path.resolve(strict=False)
                if resolved_path not in occupied_paths:
                    occupied_paths.add(resolved_path)
                    occupants.append((str(worktree_path), {}))
                return None
            if path_state != "present" and not mutation_held:
                if not clean_report.clean and before_reset is not None:
                    reason = clean_report.reason or "repository cleanliness is unknown"
                    note_skip(
                        worktree_path.name,
                        f"worktree {worktree_path.name} skipped ({reason}); refusing recreate",
                    )
                    resolved_path = worktree_path.resolve(strict=False)
                    if resolved_path not in occupied_paths:
                        occupied_paths.add(resolved_path)
                        occupants.append((str(worktree_path), {}))
                    return None
                # Wait for the tree-mutation lock before taking this seat's
                # lock. Prune an orphan admin dir first, then make the final
                # cleanliness decision under the lock. Remint recovery depends
                # on this ordering to find and restore its preserved payload.
                release_allocation_lock()
                lease = None
                appeared = False
                with _hold_worktree_mutation_lock(project_root) as release_mutation:
                    if _path_presence(worktree_path) == "present":
                        appeared = True
                    else:
                        stale_registration = stale_seat_registration(worktree_path)
                        if stale_registration is not None:
                            skip_stale_seat_registration(
                                worktree_path, stale_registration
                            )
                            return None
                        try:
                            _read_remint_manifest(project_root, worktree_path)
                            _remove_admin_dirs_naming_checkout(
                                project_root,
                                worktree_path,
                                clean_occupancy=True,
                            )
                        except (OSError, WorktreeSeatError) as exc:
                            note_skip(
                                worktree_path.name,
                                f"worktree {worktree_path.name} skipped "
                                f"(orphan admin recovery failed: {exc}); refusing recreate",
                            )
                            resolved_path = worktree_path.resolve(strict=False)
                            if resolved_path not in occupied_paths:
                                occupied_paths.add(resolved_path)
                                occupants.append((str(worktree_path), {}))
                        else:
                            fresh = _repo_clean_report(project_root)
                            if fresh.clean:
                                lease = try_candidate(
                                    worktree_path,
                                    lock_path,
                                    require_ancestor=require_ancestor,
                                    mutation_held=True,
                                    release_mutation=release_mutation,
                                )
                            else:
                                reason = fresh.reason or "occupancy_unknown"
                                note_skip(
                                    worktree_path.name,
                                    f"worktree {worktree_path.name} skipped ({reason}); "
                                    "refusing recreate",
                                )
                                resolved_path = worktree_path.resolve(strict=False)
                                if resolved_path not in occupied_paths:
                                    occupied_paths.add(resolved_path)
                                    occupants.append((str(worktree_path), {}))
                if appeared:
                    return try_candidate(
                        worktree_path,
                        lock_path,
                        require_ancestor=require_ancestor,
                    )
                return lease
            if path_state != "present" and mutation_held and not parked:
                refresh_capacity_occupancy()
                if other_occupant_count(worktree_path) >= seat_limit:
                    note_skip(
                        worktree_path.name,
                        "capacity reached under mutation lock",
                    )
                    return None
            lock_existed = lock_state == "present"
            path_existed = path_state == "present"

            def checkout_is_for_this_dispatch() -> bool:
                if _path_presence(worktree_path) != "present":
                    return False
                try:
                    return (
                        _git(worktree_path, "rev-parse", "--abbrev-ref", "HEAD").strip()
                        == branch
                    )
                except (OSError, WorktreeSeatError):
                    return False

            def failed_preparation(original: BaseException) -> WorktreeSeatError:
                try:
                    _write_occupant(
                        lock_file,
                        seat_name=worktree_path.name,
                        dispatch_id=dispatch_id,
                        controller_label=label,
                    )
                except Exception as holder_error:
                    return WorktreeSeatError(
                        f"seat_preparation_failed:{worktree_path.name}; "
                        f"original preparation refusal: {original}; holder record "
                        f"update also failed: {holder_error}"
                    )
                return WorktreeSeatError(
                    f"seat_preparation_failed:{worktree_path.name}; "
                    f"original preparation refusal: {original}"
                )
            try:
                registered_before_open = (
                    _registered_lock_identity(
                        lock_path,
                        registry_root=registry_root,
                        deadline=capacity_deadline,
                    )
                    is not None
                )
            except OSError:
                registered_before_open = False
            try:
                lock_fd = _open_registered_lock(
                    lock_path,
                    flags,
                    registry_root=registry_root,
                    allow_create=True,
                    allow_unregistered=True,
                    registration_deadline=capacity_deadline,
                )
            except OSError as exc:
                raise WorktreeSeatError(
                    f"cannot open worktree lock {lock_path}: {exc}"
                ) from exc
            lock_file = os.fdopen(lock_fd, "r+", encoding="utf-8")
            try:
                # Serialize only the nonblocking seat pick. The allocation
                # lock wait happens before any candidate flock is held.
                if not mutation_held:
                    reacquire_allocation_lock()
                fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                release_allocation_lock()
                resolved_path = worktree_path.resolve(strict=False)
                if resolved_path not in occupied_paths:
                    occupied_paths.add(resolved_path)
                    occupants.append((str(worktree_path), _lock_metadata(lock_file)))
                lock_file.close()
                return None
            except BaseException:
                release_allocation_lock()
                lock_file.close()
                raise
            else:
                release_allocation_lock()

            seat_lock_held = True

            def release_candidate_lock() -> None:
                nonlocal seat_lock_held
                if not seat_lock_held:
                    return
                seat_lock_held = False
                try:
                    fcntl.flock(lock_file.fileno(), fcntl.LOCK_UN)
                finally:
                    lock_file.close()

            try:
                lock_dispatch_id: str | None = None
                seat_name = worktree_path.name
                if parked:
                    _recover_interrupted_seat(project_root, worktree_path, registry_root)
                    release_candidate_lock()
                    assert release_mutation is not None
                    release_mutation()
                    return try_candidate(
                        worktree_path, lock_path, require_ancestor=require_ancestor,
                    )
                if require_ancestor and _seat_head_is_ancestor(
                    project_root,
                    _seat_head_from_metadata(worktree_path),
                    base_commit,
                ) is not True:
                    release_candidate_lock()
                    return None
                try:
                    _adopt_exclusive_lock(
                        lock_path,
                        lock_file.fileno(),
                        registry_root=registry_root,
                        deadline=time.monotonic(),
                    )
                except OSError as exc:
                    raise WorktreeSeatUnavailable(
                        f"worktree lock identity could not be adopted: {exc}"
                    ) from exc
                lock_metadata = _lock_metadata(lock_file)
                if lock_metadata.get("reconciliation_required") is True:
                    reason = str(
                        lock_metadata.get("reconciliation_reason")
                        or "prior seat preparation changed checkout state"
                    )
                    note_skip(
                        worktree_path.name,
                        f"seat requires reconciliation ({reason}); operator must "
                        f"inspect {worktree_path}",
                    )
                    resolved_path = worktree_path.resolve(strict=False)
                    if resolved_path not in occupied_paths:
                        occupied_paths.add(resolved_path)
                        occupants.append((str(worktree_path), lock_metadata))
                    release_candidate_lock()
                    return None
                prior_dispatch_id = _attribute_prelaunch_seat_holder(
                    worktree_path,
                    _known_lock_dispatch_id(lock_file),
                    project_root=project_root,
                    lock_metadata=lock_metadata,
                    journal_state_cache=journal_state_cache,
                )
                lock_dispatch_id = prior_dispatch_id
                if not path_existed and lock_existed:
                    if prior_dispatch_id is None:
                        if not registered_before_open:
                            resolved_path = worktree_path.resolve(strict=False)
                            if resolved_path not in occupied_paths:
                                occupied_paths.add(resolved_path)
                                occupants.append(
                                    (str(worktree_path), _lock_metadata(lock_file))
                                )
                            release_candidate_lock()
                            return None
                    elif not registered_before_open and not reset:
                        _validate_holder(
                            worktree_path,
                            prior_dispatch_id,
                            project_root=project_root,
                            lock_metadata=lock_metadata,
                            journal_state_cache=journal_state_cache,
                            probe_journal=False,
                            process_cwd_census=process_cwd_census,
                            end_orphaned_ssh_muxes=True,
                            dead_holder_takeovers=set(),
                        )
                    # A prior holder is validated during preparation, after
                    # releasing the allocation lock and acquiring the path lock.
                # A present checkout without a lock record is reclaimable only
                # when its branch names the dispatch that must pass ordinary
                # holder validation. Unknown branch ownership stays untouched.
                current_path_state = _path_presence(worktree_path)
                if current_path_state == "unknown":
                    raise WorktreeSeatUnavailable(
                        f"worktree {worktree_path} could not be inspected; holder is unknown",
                        seat_name=worktree_path.name,
                        reason="identity_unknown",
                )
                if current_path_state != "present" and not mutation_held:
                    release_candidate_lock()
                    return try_candidate(
                        worktree_path,
                        lock_path,
                        require_ancestor=require_ancestor,
                    )
                if prior_dispatch_id is None and current_path_state == "present":
                    branch_holder = checkout_dispatch_id(worktree_path)
                    if branch_holder is not None:
                        prior_dispatch_id = branch_holder
                    else:
                        note_skip(
                            worktree_path.name,
                            _stuck_present_checkout_reason(
                                worktree_path, "no occupant record"
                            ),
                        )
                        release_candidate_lock()
                        return None

                if (
                    current_path_state != "present"
                    and other_occupant_count(worktree_path) >= seat_limit
                ):
                    reason = "capacity reached; refusing to create an absent seat"
                    if not clean_report.clean:
                        reason = f"{clean_report.reason}; {reason}"
                    note_skip(worktree_path.name, reason)
                    release_candidate_lock()
                    return None

                # Reject known ineligible holders before acquiring the path
                # lock and entering checkout preparation. The complete holder
                # validation (including branch ownership and cwd census) still
                # runs under both locks for the chosen seat.
                if prior_dispatch_id is not None:
                    terminalize_boot_orphaned_holder(
                        project_root, prior_dispatch_id
                    )
                    if journal_state_cache is not None:
                        journal_state_cache.pop(prior_dispatch_id, None)
                    record, live = _holder_record(
                        prior_dispatch_id,
                        project_root=project_root,
                        lock_metadata=lock_metadata,
                        journal_state_cache=journal_state_cache,
                        allow_missing_worker_identity=True,
                    )
                    reason = (
                        "state_not_terminal" if not _holder_record_is_terminal(record)
                        else "boot_orphaned_identity_probe_unknown"
                        if live is None
                        and str(
                            record.get("_journal_state")
                            or record.get("journal_state")
                            or ""
                        ) == "boot_orphaned"
                        else "identity_unknown" if live is None
                        else "identity_live" if live is True
                        else None
                    )
                    missing = None
                    if reason == "identity_unknown":
                        missing = _free_seat_holder_evidence(record, live, lock_metadata)
                        if missing is None:
                            reason = None
                    if reason is not None:
                        if reason == "identity_unknown":
                            holder_source = record.get("_holder_source", "record")
                            lock_live = record.get("_lock_identity_live")
                            if "_lock_identity_live" not in record:
                                lock_live = _lock_identity_liveness(lock_metadata)
                            journal_state = (
                                record.get("_journal_state")
                                or record.get("journal_state")
                                or journal_state_cache.get(prior_dispatch_id, "unknown")
                            )
                            worker_live = record.get(
                                "_journal_worker_identity_live",
                                live if record.get("worker_identity") else None,
                            )
                            proven_dead = bool(record.get("_proven_dead_owner"))
                            if not proven_dead:
                                proven_dead = proven_dead_owner(
                                    dispatch_id=str(record.get("dispatch_id") or prior_dispatch_id),
                                    lock_dispatch_id=record.get("_lock_dispatch_id") or prior_dispatch_id,
                                    journal_dispatch_id=record.get("_journal_dispatch_id") or prior_dispatch_id,
                                    lock_identity_live=lock_live,
                                    journal_state=str(journal_state),
                                    worker_identity_live=worker_live,
                                    lock_label=record.get("_lock_owner_label"),
                                    journal_label=record.get("_journal_owner_label"),
                                    allow_missing_worker_identity=True,
                                    lock_start_token=record.get("_lock_start_token"),
                                    lock_acquired_at=record.get("_lock_acquired_at"),
                                    worker_identity=record.get("_journal_worker_identity"),
                                )
                            worker_text = (
                                "probe_unknown" if worker_live is None else str(worker_live)
                            )
                            evidence = (
                                f"src={holder_source} lock={lock_live} "
                                f"journal={journal_state} "
                                f"worker={worker_text} dead={proven_dead} "
                    f"rec={bool(record) and holder_source != 'journal'} flock=free"
                            )
                            reason = f"{reason}[{evidence}; {missing}]"
                        description = _holder_description(
                            seat_name,
                            lock_metadata,
                            project_root=project_root,
                            journal_state_cache=journal_state_cache,
                        )
                        raise WorktreeSeatUnavailable(
                            f"{description}; retained ({reason})",
                            seat_name=seat_name,
                            current_holder=prior_dispatch_id,
                            reason=reason,
                        )

                if hollow:
                    if prior_dispatch_id is None:
                        raise WorktreeSeatUnavailable(
                            f"hollow seat {worktree_path} has unknown ownership",
                            seat_name=seat_name, reason="identity_unknown",
                        )
                    try:
                        _salvage_hollow_seat(
                            project_root, worktree_path, common=registry_root,
                            holder=prior_dispatch_id, lock_metadata=lock_metadata,
                            journal_state_cache=journal_state_cache,
                        )
                    except (OSError, WorktreePathLockUnknown) as exc:
                        raise WorktreeSeatUnavailable(
                            f"cannot salvage hollow seat {worktree_path}: {exc}",
                            seat_name=seat_name, reason=str(exc),
                        ) from exc
                    path_existed = False
                if path_existed and reset:
                    # Filter using the same holder rules, including the branch
                    # owner and shared cwd census. Chosen-seat validation below
                    # remains under both locks with a fresh targeted cwd query.
                    _validate_holder(
                        worktree_path, prior_dispatch_id or "unknown-dispatch",
                        project_root=project_root, lock_metadata=lock_metadata,
                        journal_state_cache=journal_state_cache,
                        process_cwd_census=process_cwd_census,
                        end_orphaned_ssh_muxes=True,
                        dead_holder_takeovers=set(),
                    )
                    head = _seat_head_from_metadata(worktree_path)

                def claim_seat(
                    release: Callable[[], None] | None,
                ) -> WorktreeSeatLease:
                    nonlocal preparation_started
                    preparation_started = True
                    return _prepare_claimed_seat(
                        project_root=project_root,
                        worktree_path=worktree_path,
                        seat_name=seat_name,
                        lock_file=lock_file,
                        dispatch_id=dispatch_id,
                        prior_dispatch_id=prior_dispatch_id,
                        branch=branch,
                        base_commit=base_commit,
                        reset=reset,
                        controller_label=label,
                        before_reset=before_reset,
                        before_occupant=before_occupant,
                        after_occupant=after_occupant,
                        release_allocation_lock=release_allocation_lock,
                        release_mutation_lock=release,
                        journal_state_cache=journal_state_cache,
                        process_cwd_census=process_cwd_census,
                        cow_plan=cow_plan,
                        require_cow_remint=require_cow_remint,
                        _preclaimed_occupancy_lock=_preclaimed_occupancy_lock,
                    )

                # Absent-seat creation already took the mutation lock before
                # acquiring this candidate lock.
                return claim_seat(release_mutation)
            except SeatPreparationDeadlineExceeded as exc:
                remember_skips(exc)
                release_candidate_lock()
                raise
            except WorktreeSeatResetRefused as exc:
                # Preparation/callbacks ran after the census and can change
                # process state. A newly chosen seat must get fresh evidence
                # after such a refusal; pure eligibility skips share the census.
                if preparation_started:
                    cwd_snapshot = None
                if not path_existed and checkout_is_for_this_dispatch():
                    error = failed_preparation(exc)
                    remember_skips(error)
                    release_candidate_lock()
                    raise error from exc
                refused.append(f"{seat_name}: {exc}")
                resolved_path = worktree_path.resolve(strict=False)
                if resolved_path not in occupied_paths:
                    occupied_paths.add(resolved_path)
                    occupants.append((str(worktree_path), _lock_metadata(lock_file)))
                release_candidate_lock()
                # A failure during git worktree add is still inside the caller's
                # mutation lock. Let that lock unwind before another candidate
                # is examined.
                return None
            except WorktreeSeatUnavailable as exc:
                reason = exc.reason or ("unavailable" if not exc.flock_held else "")
                if reason in {"cow_remint_failed", "cow_required"}:
                    if not exc.skipped_slots:
                        exc.skipped_slots = ((worktree_path.name, reason),)
                    release_candidate_lock()
                    raise
                if (
                    reason
                    and path_existed
                    and lock_dispatch_id is None
                    and "operator must inspect" not in reason
                ):
                    reason = _stuck_present_checkout_reason(worktree_path, reason)
                if reason:
                    note_skip(worktree_path.name, reason)
                if not path_existed and checkout_is_for_this_dispatch():
                    exc.skipped_slots = tuple(skipped)
                    release_candidate_lock()
                    raise
                resolved_path = worktree_path.resolve(strict=False)
                if resolved_path not in occupied_paths:
                    occupied_paths.add(resolved_path)
                    occupants.append((str(worktree_path), _lock_metadata(lock_file)))
                release_candidate_lock()
                return None
            except BaseException as exc:
                unusable_reason = (
                    _unusable_seat_skip_reason(
                        worktree_path,
                        path_state=_path_presence(worktree_path),
                        deadline=capacity_deadline,
                    )
                    if path_existed and isinstance(exc, WorktreeSeatError)
                    else None
                )
                if unusable_reason is not None:
                    note_skip(worktree_path.name, unusable_reason)
                    resolved_path = worktree_path.resolve(strict=False)
                    if resolved_path not in occupied_paths:
                        occupied_paths.add(resolved_path)
                        occupants.append(
                            (str(worktree_path), _lock_metadata(lock_file))
                        )
                    release_candidate_lock()
                    return None
                error = None
                if (
                    isinstance(exc, Exception)
                    and not str(exc).startswith("seat_preparation_failed:")
                    and checkout_is_for_this_dispatch()
                ):
                    error = failed_preparation(exc)
                release_candidate_lock()
                if error is not None:
                    remember_skips(error)
                    raise error from exc
                remember_skips(exc)
                raise

        def create_next_slot() -> WorktreeSeatLease | None:
            nonlocal hwm, created_under_clean_recheck
            # Re-read the high-water mark under the mutation lock. Another
            # allocator may have created a seat after this scan released the
            # admission lock. The clean re-check and the add share this lock
            # with GC and --drop-stale.
            release_allocation_lock()
            with _hold_worktree_mutation_lock(project_root) as release_mutation:
                hwm = min(_read_ring_hwm(lock_root), seat_limit)
                if hwm >= seat_limit:
                    return None
                fresh = _repo_clean_report(project_root)
                if not fresh.clean:
                    if not any(
                        "repo_not_clean" in reason for _name, reason in skipped
                    ):
                        note_skip(
                            f"{CAPTIVE_SEAT_PREFIX}{hwm + 1}",
                            fresh.reason,
                        )
                    return None
                next_path = managed_root / f"{CAPTIVE_SEAT_PREFIX}{hwm + 1}"
                refresh_capacity_occupancy()
                if other_occupant_count(next_path) >= seat_limit:
                    note_skip(
                        next_path.name,
                        "capacity reached under mutation lock",
                    )
                    return None
                hwm += 1
                _write_ring_hwm(lock_root, hwm)
                lease = try_candidate(
                    managed_root / f"{CAPTIVE_SEAT_PREFIX}{hwm}",
                    lock_root / f"{CAPTIVE_SEAT_PREFIX}{hwm}.lock",
                    mutation_held=True,
                    release_mutation=release_mutation,
                )
                if lease is not None:
                    created_under_clean_recheck = True
                return lease

        # Never recycle a terminal seat while an unused configured seat can
        # still be admitted. The mutation lock and fresh clean check inside
        # create_next_slot keep this same path safe under concurrent allocators.
        while hwm < seat_limit and len(occupants) + 1 <= seat_limit:
            lease = create_next_slot()
            if lease is not None:
                return take(lease)
            if any("repo_not_clean" in reason for _name, reason in skipped):
                break

        slots = list(range(1, hwm + 1))
        heads = {
            slot: _seat_head_from_metadata(
                managed_root / f"{CAPTIVE_SEAT_PREFIX}{slot}"
            )
            for slot in slots
        }
        slot_candidates = {
            slot: (
                managed_root / f"{CAPTIVE_SEAT_PREFIX}{slot}",
                lock_root / f"{CAPTIVE_SEAT_PREFIX}{slot}.lock",
            )
            for slot in slots
        }
        release_allocation_lock()
        try:
            slot_priorities = {
                slot: holder_priority(*candidate)
                for slot, candidate in slot_candidates.items()
            }
            legacy_priorities = {
                candidate: holder_priority(*candidate)
                for candidate in legacy_candidates
            }
        finally:
            release_allocation_lock()
        priority_groups = sorted(
            set(slot_priorities.values()) | set(legacy_priorities.values())
        )

        grouped_slots = {
            priority: [
                slot for slot in slots if slot_priorities[slot] == priority
            ]
            for priority in priority_groups
        }
        exact_slots = {
            priority: [
                slot for slot in grouped_slots[priority]
                if heads[slot] == base_commit
            ]
            for priority in priority_groups
        }
        other_slots = {
            priority: [
                slot for slot in grouped_slots[priority]
                if slot not in exact_slots[priority]
            ]
            for priority in priority_groups
        }

        for priority in priority_groups:
            for slot in exact_slots[priority]:
                lease = try_candidate(*slot_candidates[slot])
                if lease is not None:
                    return take(lease)

        ancestor_checks = 0
        for priority in priority_groups:
            for slot in other_slots[priority]:
                if ancestor_checks >= 8:
                    break
                ancestor_checks += 1
                lease = try_candidate(*slot_candidates[slot], require_ancestor=True)
                if lease is not None:
                    return take(lease)

        for priority in priority_groups:
            for slot in other_slots[priority]:
                lease = try_candidate(*slot_candidates[slot])
                if lease is not None:
                    return take(lease)

            for candidate in legacy_candidates:
                if legacy_priorities[candidate] != priority:
                    continue
                lease = try_candidate(*candidate)
                if lease is not None:
                    return take(lease)

        busy = len(occupants)
        if busy >= seat_limit and not refused:
            release_allocation_lock()
            detail = _busy_worktree_message(
                project_root,
                seat_limit,
                occupants,
                journal_state_cache=journal_state_cache,
            )
            raise WorktreeSeatUnavailable(
                f"{detail}; refusing to create a new unmanaged worktree{skip_clause()}",
                skipped_slots=tuple(skipped),
            )

        while hwm < seat_limit and len(occupants) + 1 <= seat_limit:
            lease = create_next_slot()
            if lease is not None:
                return take(lease)
            if any("repo_not_clean" in reason for _name, reason in skipped):
                break

        lost = "; ".join(refused)
        if lost:
            raise WorktreeSeatResetRefused(
                f"all available worktrees would lose work on reset: {lost}{skip_clause()}",
                skipped_slots=tuple(skipped),
            )
        release_allocation_lock()
        detail = _busy_worktree_message(
            project_root,
            seat_limit,
            occupants,
            journal_state_cache=journal_state_cache,
        )
        raise WorktreeSeatUnavailable(
            f"{detail}; refusing to create a new unmanaged worktree{skip_clause()}",
            skipped_slots=tuple(skipped),
        )
    finally:
        if missing_mutation_context is not None:
            missing_mutation_context.__exit__(None, None, None)
        allocation_file.close()


def _lock_open_flags() -> int:
    flags = os.O_RDWR | os.O_CREAT
    if hasattr(os, "O_CLOEXEC"):
        flags |= os.O_CLOEXEC
    if hasattr(os, "O_NOFOLLOW"):
        flags |= os.O_NOFOLLOW
    return flags


def _path_presence(path: Path) -> str:
    """Distinguish a missing path from one that cannot be inspected."""
    try:
        os.lstat(path)
    except FileNotFoundError:
        return "absent"
    except OSError as exc:
        if exc.errno == errno.ENOTDIR:
            return "absent"
        return "unknown"
    return "present"


def _unknown_presence_reason(
    worktree_path: Path,
    lock_path: Path,
    *,
    lock_state: str,
    path_state: str,
) -> str:
    """Name the path whose inspection failed, so one seat does not hide the pool."""
    parts: list[str] = []
    if path_state == "unknown":
        parts.append(str(worktree_path))
    if lock_state == "unknown":
        parts.append(str(lock_path))
    return "occupancy_unknown:" + ",".join(parts)


def _lock_path_identity(lock_path: Path) -> os.stat_result | None:
    """Read an unregistered in-place occupancy lock's current leaf identity."""
    try:
        identity = os.lstat(lock_path)
    except FileNotFoundError:
        return None
    if not stat.S_ISREG(identity.st_mode):
        raise OSError(
            errno.ELOOP,
            f"lock path is not a regular file: {lock_path}",
        )
    return identity


def _lock_fd_matches_identity(
    fd: int,
    expected_stat: _RegisteredLockIdentity | os.stat_result | None,
    *,
    live_registry_key: str | None = None,
) -> bool:
    """Require a regular fd to match the registered inode and optional token."""
    if expected_stat is None:
        return False
    opened_stat = os.fstat(fd)
    expected_token = getattr(expected_stat, "identity_token", None)
    try:
        live_token = (
            _read_lock_identity_token(fd) if expected_token is not None else None
        )
    except OSError:
        return False
    if live_registry_key is None:
        live_registry_key = getattr(expected_stat, "registry_key", None)
    return _lock_identity_matches(
        expected_stat,
        opened_stat,
        live_token=live_token,
        live_registry_key=live_registry_key,
    )


def _lock_path_matches_identity(
    lock_path: Path,
    expected_stat: _RegisteredLockIdentity | os.stat_result,
) -> bool:
    try:
        fd = _open_lock_path_safely(
            lock_path,
            _lock_open_flags() & ~os.O_CREAT,
            expected_stat=expected_stat,
        )
    except OSError:
        return False
    os.close(fd)
    return True


def _open_registered_lock(
    lock_path: Path,
    flags: int,
    *,
    registry_root: Path,
    mode: int = 0o600,
    allow_create: bool = False,
    allow_unregistered: bool = False,
    registration_deadline: float | None = None,
) -> int:
    """Open a registered inode, with explicit legacy-lock compatibility."""
    expected_stat = _registered_lock_identity(
        lock_path,
        registry_root=registry_root,
        deadline=registration_deadline,
    )
    if expected_stat is not None:
        try:
            return _open_lock_path_safely(
                lock_path,
                flags & ~os.O_CREAT,
                mode,
                expected_stat=expected_stat,
            )
        except FileNotFoundError as exc:
            if exc.errno == errno.ENOENT and exc.filename == lock_path.name:
                raise OSError(
                    errno.EBUSY,
                    f"stale_registration: registered lock is missing: {lock_path}",
                ) from exc
            raise
    elif allow_unregistered:
        # Tolerate locks created before the registry existed. Callers that have
        # taken an exclusive lock may adopt the opened inode; probes and shared
        # readers leave this compatibility path unregistered.
        legacy_stat = _lock_path_identity(lock_path)
        if legacy_stat is not None:
            return _open_lock_path_safely(
                lock_path,
                flags & ~os.O_CREAT,
                mode,
                expected_stat=legacy_stat,
            )
    if not allow_create:
        raise OSError(
            errno.EPERM,
            f"lock identity is not registered: {lock_path}",
        )
    try:
        os.lstat(lock_path)
    except FileNotFoundError:
        pass
    except OSError:
        raise
    else:
        raise OSError(
            errno.EPERM,
            f"lock identity is not registered: {lock_path}",
        )
    try:
        fd = _open_lock_path_safely(
            lock_path,
            flags | os.O_CREAT,
            mode,
            create_only=True,
        )
    except FileExistsError:
        # Another allocator may have completed registration between the lstat
        # and create. Re-read the durable record; never adopt the existing path.
        expected_stat = _registered_lock_identity(
            lock_path,
            registry_root=registry_root,
            deadline=registration_deadline,
        )
        if expected_stat is None:
            raise OSError(
                errno.EPERM,
                f"lock identity is not registered: {lock_path}",
            )
        return _open_lock_path_safely(
            lock_path,
            flags & ~os.O_CREAT,
            mode,
            expected_stat=expected_stat,
        )
    try:
        _record_lock_identity(
            lock_path,
            fd,
            registry_root=registry_root,
            deadline=registration_deadline,
        )
    except BaseException:
        os.close(fd)
        raise
    return fd


def _native_process_holds_lock_inode(
    identity: _RegisteredLockIdentity | os.stat_result,
    *,
    lock_path: Path,
) -> bool | None:
    """Return whether a same-uid process holds this live lock volume and inode."""
    if sys.platform != "darwin":
        return None
    try:
        try:
            live_path = os.lstat(lock_path)
        except FileNotFoundError:
            # Recovery only calls this scan after the lock leaf is absent. Its
            # parent supplies the current volume device for the deleted leaf.
            live_path = os.lstat(lock_path.parent)
            if not stat.S_ISDIR(live_path.st_mode):
                return None
        else:
            if not stat.S_ISREG(live_path.st_mode):
                return None
        live_device = int(live_path.st_dev)

        class ProcFdInfo(ctypes.Structure):
            _fields_ = [("fd", ctypes.c_int32), ("fd_type", ctypes.c_uint32)]

        class ProcBsdInfo(ctypes.Structure):
            _fields_ = [
                ("flags", ctypes.c_uint32), ("status", ctypes.c_uint32),
                ("xstatus", ctypes.c_uint32), ("pid", ctypes.c_uint32),
                ("ppid", ctypes.c_uint32), ("uid", ctypes.c_uint32),
                ("gid", ctypes.c_uint32), ("ruid", ctypes.c_uint32),
                ("rgid", ctypes.c_uint32), ("svuid", ctypes.c_uint32),
                ("svgid", ctypes.c_uint32), ("reserved", ctypes.c_uint32),
                ("comm", ctypes.c_char * 16), ("name", ctypes.c_char * 32),
                ("nfiles", ctypes.c_uint32), ("pgid", ctypes.c_uint32),
                ("pjobc", ctypes.c_uint32), ("tty_dev", ctypes.c_uint32),
                ("tty_pgid", ctypes.c_uint32), ("nice", ctypes.c_int32),
                ("start_sec", ctypes.c_uint64), ("start_usec", ctypes.c_uint64),
            ]

        class ProcFileInfo(ctypes.Structure):
            _fields_ = [
                ("open_flags", ctypes.c_uint32),
                ("status", ctypes.c_uint32),
                ("offset", ctypes.c_int64),
                ("file_type", ctypes.c_int32),
                ("guard_flags", ctypes.c_uint32),
            ]

        class VInfoStat(ctypes.Structure):
            _fields_ = [
                ("dev", ctypes.c_uint32), ("mode", ctypes.c_uint16),
                ("nlink", ctypes.c_uint16), ("ino", ctypes.c_uint64),
                ("uid", ctypes.c_uint32), ("gid", ctypes.c_uint32),
                ("atime", ctypes.c_int64), ("atimensec", ctypes.c_int64),
                ("mtime", ctypes.c_int64), ("mtimensec", ctypes.c_int64),
                ("ctime", ctypes.c_int64), ("ctimensec", ctypes.c_int64),
                ("birthtime", ctypes.c_int64), ("birthtimensec", ctypes.c_int64),
                ("size", ctypes.c_int64), ("blocks", ctypes.c_int64),
                ("blksize", ctypes.c_int32), ("flags", ctypes.c_uint32),
                ("generation", ctypes.c_uint32), ("rdev", ctypes.c_uint32),
                ("qspare1", ctypes.c_int64), ("qspare2", ctypes.c_int64),
            ]

        class VnodeInfo(ctypes.Structure):
            _fields_ = [
                ("stat", VInfoStat), ("vnode_type", ctypes.c_int),
                ("padding", ctypes.c_int), ("fsid", ctypes.c_int32 * 2),
            ]

        class VnodeInfoPath(ctypes.Structure):
            _fields_ = [("info", VnodeInfo), ("path", ctypes.c_char * 1024)]

        class VnodeFdInfoWithPath(ctypes.Structure):
            _fields_ = [("file", ProcFileInfo), ("vnode", VnodeInfoPath)]

        libproc = ctypes.CDLL("/usr/lib/libproc.dylib", use_errno=True)
        libproc.proc_listpids.argtypes = [
            ctypes.c_uint32, ctypes.c_uint32, ctypes.c_void_p, ctypes.c_int,
        ]
        libproc.proc_listpids.restype = ctypes.c_int
        libproc.proc_pidinfo.argtypes = [
            ctypes.c_int, ctypes.c_int, ctypes.c_uint64,
            ctypes.c_void_p, ctypes.c_int,
        ]
        libproc.proc_pidinfo.restype = ctypes.c_int
        libproc.proc_pidfdinfo.argtypes = [
            ctypes.c_int, ctypes.c_int, ctypes.c_int,
            ctypes.c_void_p, ctypes.c_int,
        ]
        libproc.proc_pidfdinfo.restype = ctypes.c_int
        libproc.proc_pidpath.argtypes = [ctypes.c_int, ctypes.c_void_p, ctypes.c_uint32]
        libproc.proc_pidpath.restype = ctypes.c_int

        def exempt_sip_process(pid: int) -> bool:
            path_buffer = ctypes.create_string_buffer(4096)
            ctypes.set_errno(0)
            path_bytes = libproc.proc_pidpath(
                pid, path_buffer, ctypes.sizeof(path_buffer)
            )
            if path_bytes <= 0:
                return False
            path = os.fsdecode(path_buffer.value)
            if not any(
                path.startswith(root + "/")
                for root in ("/System", "/usr/libexec", "/usr/sbin")
            ):
                return False
            executable = os.path.basename(path).lower()
            if executable.startswith("python") or executable in {
                "perl", "ruby", "node", "osascript", "sh", "bash", "zsh",
                "dash", "ksh", "tcsh", "csh", "fish", "env",
            }:
                return False
            logging.getLogger(__name__).warning(
                "occupancy inode scan exempted SIP process pid=%d path=%s",
                pid,
                path,
            )
            return True

        def process_exited(pid: int) -> bool:
            return goalflight_compat.pid_is_zombie(pid) is True

        pid_capacity = 1024
        while True:
            pids = (ctypes.c_int * pid_capacity)()
            pid_bytes = libproc.proc_listpids(
                4, os.getuid(), pids, ctypes.sizeof(pids)
            )
            if pid_bytes <= 0:
                return None
            if pid_bytes < ctypes.sizeof(pids):
                break
            pid_capacity *= 2
            if pid_capacity > 131072:
                return None
        if pid_bytes % ctypes.sizeof(ctypes.c_int):
            return None

        for index in range(pid_bytes // ctypes.sizeof(ctypes.c_int)):
            pid = int(pids[index])
            if pid <= 0:
                continue
            process_info = ProcBsdInfo()
            ctypes.set_errno(0)
            bsd_bytes = libproc.proc_pidinfo(
                pid, 3, 0, ctypes.byref(process_info), ctypes.sizeof(process_info)
            )
            if bsd_bytes != ctypes.sizeof(process_info):
                if process_exited(pid):
                    continue
                return None
            if int(process_info.pid) != pid:
                return None
            if int(process_info.uid) != os.getuid() or int(process_info.status) == 5:
                continue

            fd_capacity = 4096
            while True:
                fd_buffer = (ctypes.c_ubyte * fd_capacity)()
                ctypes.set_errno(0)
                fd_bytes = libproc.proc_pidinfo(
                    pid, 1, 0, ctypes.byref(fd_buffer), fd_capacity
                )
                if fd_bytes <= 0:
                    error = ctypes.get_errno()
                    if error == errno.ESRCH and process_exited(pid):
                        break
                    if fd_bytes == 0 and error == 0 and int(process_info.nfiles) == 0:
                        break
                    if error == errno.EPERM and exempt_sip_process(pid):
                        break
                    if error == errno.EPERM:
                        return None
                    return None
                if fd_bytes < fd_capacity:
                    break
                fd_capacity *= 2
                if fd_capacity > 131072:
                    return None
            if fd_bytes <= 0:
                continue
            fd_size = ctypes.sizeof(ProcFdInfo)
            if fd_bytes % fd_size:
                return None
            process_gone = False
            process_exempted = False
            for offset in range(0, fd_bytes, fd_size):
                descriptor = ProcFdInfo.from_buffer_copy(fd_buffer, offset)
                if descriptor.fd_type != 1:  # PROX_FDTYPE_VNODE
                    continue
                vnode = VnodeFdInfoWithPath()
                ctypes.set_errno(0)
                vnode_bytes = libproc.proc_pidfdinfo(
                    pid,
                    int(descriptor.fd),
                    2,  # PROC_PIDFDVNODEINFO
                    ctypes.byref(vnode),
                    ctypes.sizeof(vnode),
                )
                if vnode_bytes != ctypes.sizeof(vnode):
                    error = ctypes.get_errno()
                    if vnode_bytes == 0 and error == errno.EBADF:
                        continue
                    if error == errno.ESRCH and process_exited(pid):
                        process_gone = True
                        break
                    if error == errno.EPERM and exempt_sip_process(pid):
                        process_exempted = True
                        break
                    return None
                stat_info = vnode.vnode.info.stat
                # proc_pidfdinfo exposes vnode stat but not the lock xattr. This
                # is only an open-holder probe, so compare the recorded inode on
                # the live parent volume through the shared matcher.
                holder_identity = _RegisteredLockIdentity(
                    live_device, int(identity.st_ino)
                )
                holder_stat = os.stat_result(
                    (
                        int(stat_info.mode),
                        int(stat_info.ino),
                        int(stat_info.dev),
                        1,
                        0,
                        0,
                        0,
                        0,
                        0,
                        0,
                    )
                )
                if _lock_identity_matches(holder_identity, holder_stat):
                    return True
            if process_gone or process_exempted:
                continue
        return False
    except (AttributeError, OSError, TypeError, ValueError):
        return None


def _recover_missing_registered_lock(
    lock_path: Path,
    *,
    registry_root: Path,
    deadline: float | None = None,
) -> int:
    """Recreate one missing registered lock after proving its old inode unused."""
    registry_path = _lock_registry_path(registry_root)
    registry_path.parent.mkdir(parents=True, exist_ok=True)
    mutex_path = registry_path.with_name(_LOCK_REGISTRY_MUTEX_NAME)
    key = _lock_registry_key(lock_path)
    expected: _RegisteredLockIdentity | None = None
    lock_fd: int | None = None
    with mutex_path.open("a+", encoding="utf-8") as mutex:
        _flock_exclusive_until(
            mutex.fileno(), deadline=deadline, description="lock registry mutex"
        )
        payload = _read_lock_registry(registry_root)
        record = payload["locks"].get(key)
        if record is None:
            raise OSError(
                errno.EBUSY,
                f"stale_registration: missing lock is not registered: {lock_path}",
            )
        expected = _registered_stat_from_record(lock_path, record)
        try:
            os.lstat(lock_path)
        except FileNotFoundError as exc:
            if exc.errno != errno.ENOENT:
                raise
        else:
            raise OSError(errno.EEXIST, f"lock leaf reappeared: {lock_path}")

        held = _native_process_holds_lock_inode(expected, lock_path=lock_path)
        if held is not False:
            reason = "held" if held else "unknown"
            raise OSError(
                errno.EBUSY,
                f"stale_registration: old lock inode holder scan is {reason}: {lock_path}",
            )

        # Keep the registry mutex through this recheck and O_EXCL create. Normal
        # openers fail closed on the stale record, so no one can race onto the
        # new inode before it is registered.
        current_payload = _read_lock_registry(registry_root)
        current_record = current_payload["locks"].get(key)
        if current_record is None:
            raise OSError(
                errno.EAGAIN,
                f"lock registration disappeared during recovery: {lock_path}",
            )
        current = _registered_stat_from_record(lock_path, current_record)
        if current != expected:
            raise OSError(
                errno.EAGAIN,
                f"lock registration changed during recovery: {lock_path}",
            )
        try:
            os.lstat(lock_path)
        except FileNotFoundError as exc:
            if exc.errno != errno.ENOENT:
                raise
        else:
            raise OSError(errno.EEXIST, f"lock leaf reappeared: {lock_path}")

        lock_fd = _open_lock_path_safely(
            lock_path,
            _lock_open_flags() | os.O_CREAT,
            create_only=True,
        )
        try:
            fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BaseException:
            os.close(lock_fd)
            raise

    assert expected is not None and lock_fd is not None
    try:
        _record_lock_identity(
            lock_path,
            lock_fd,
            registry_root=registry_root,
            deadline=deadline,
            replace_registered=expected,
        )
    except BaseException:
        os.close(lock_fd)
        raise
    return lock_fd


def _open_lock_path_safely(
    lock_path: Path,
    flags: int,
    mode: int = 0o600,
    *,
    expected_stat: _RegisteredLockIdentity | os.stat_result | None = None,
    create_only: bool = False,
) -> int:
    """Open a lock only after safely walking every parent directory.

    ``O_NOFOLLOW`` protects the final component, not a parent replaced between
    registration and open. Walking from the filesystem root with directory
    descriptors makes each parent an opened, non-symlink directory and keeps
    the final open relative to that verified chain.
    """
    path = Path(lock_path)
    if not path.is_absolute():
        raise OSError(errno.EINVAL, f"lock path must be absolute: {path}")
    if not hasattr(os, "O_DIRECTORY") or not hasattr(os, "O_NOFOLLOW"):
        raise OSError(errno.ENOTSUP, "safe lock directory open is unavailable")
    if os.open not in getattr(os, "supports_dir_fd", set()):
        raise OSError(errno.ENOTSUP, "openat-style lock open is unavailable")
    directory_flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
    if hasattr(os, "O_CLOEXEC"):
        directory_flags |= os.O_CLOEXEC
    parts = path.parts
    if len(parts) < 2:
        raise OSError(errno.EINVAL, f"lock path has no parent: {path}")
    parent_fd = os.open(path.anchor, directory_flags)
    try:
        for component in parts[1:-1]:
            next_fd = os.open(component, directory_flags, dir_fd=parent_fd)
            os.close(parent_fd)
            parent_fd = next_fd
        leaf = parts[-1]
        if expected_stat is None and create_only:
            fd = os.open(
                leaf,
                flags | os.O_CREAT | os.O_EXCL,
                mode,
                dir_fd=parent_fd,
            )
            try:
                created_stat = os.fstat(fd)
            except OSError:
                os.close(fd)
                raise
            if stat.S_ISREG(created_stat.st_mode):
                return fd
            os.close(fd)
            raise OSError(
                errno.ELOOP,
                f"created lock is not a regular file: {path}",
            )
        if expected_stat is None:
            try:
                expected_stat = os.stat(
                    leaf,
                    dir_fd=parent_fd,
                    follow_symlinks=False,
                )
            except FileNotFoundError:
                if not flags & os.O_CREAT:
                    raise
                try:
                    fd = os.open(
                        leaf,
                        flags | os.O_EXCL,
                        mode,
                        dir_fd=parent_fd,
                    )
                except FileExistsError:
                    expected_stat = os.stat(
                        leaf,
                        dir_fd=parent_fd,
                        follow_symlinks=False,
                    )
                else:
                    try:
                        created_stat = os.fstat(fd)
                    except OSError:
                        os.close(fd)
                        raise
                    if stat.S_ISREG(created_stat.st_mode):
                        return fd
                    os.close(fd)
                    raise OSError(
                        errno.ELOOP,
                        f"created lock is not a regular file: {path}",
                    )
        fd = os.open(leaf, flags, mode, dir_fd=parent_fd)
        if not _lock_fd_matches_identity(
            fd,
            expected_stat,
            live_registry_key=_lock_registry_key(lock_path),
        ):
            os.close(fd)
            raise OSError(
                errno.EAGAIN,
                f"registered lock identity changed while opening: {path}",
            )
        return fd
    finally:
        os.close(parent_fd)


def _verify_read_only_root(root: Path) -> None:
    if root.is_symlink():
        raise WorktreeSeatError(f"read-only worktree root must not be a symlink: {root}")
    try:
        if root.resolve(strict=False) != root:
            raise WorktreeSeatError(
                f"read-only worktree root resolves through a symlink: {root}"
            )
    except OSError as exc:
        raise WorktreeSeatError(
            f"read-only worktree root could not be resolved: {root}: {exc}"
        ) from exc


@contextmanager
def _read_only_allocation_lock(
    project_root: Path,
    *,
    timeout_s: float | None = None,
    deadline: float | None = None,
    git_common_dir: Path | None = None,
):
    started = time.monotonic()
    shared_deadline = deadline
    if deadline is None:
        budget = READ_ONLY_ALLOCATION_WAIT_S if timeout_s is None else max(0.0, timeout_s)
        deadline = time.monotonic() + budget
    else:
        budget = max(0.0, deadline - started)
    registry_root = git_common_dir
    if registry_root is None:
        try:
            registry_root = _git_common_dir(
                project_root,
                # The git probe is a quick metadata read; it must not inherit the long lock wait.
                timeout=min(READ_ONLY_GIT_TIMEOUT_S, max(0.0, deadline - time.monotonic())),
                deadline=shared_deadline,
            )
        except WorktreeSeatError as exc:
            if "timed out" in str(exc).lower() or time.monotonic() >= deadline:
                raise WorktreeReadOnlyLockTimeout(
                    "read-only allocation deadline expired while resolving Git common dir"
                ) from exc
            raise
    lock_root = registry_root / "goalflight-worktree-seat-locks"
    lock_root.mkdir(parents=True, exist_ok=True)
    lock_path = lock_root / "readonly-allocation.lock"
    try:
        fd = _open_registered_lock(
            lock_path,
            _lock_open_flags(),
            registry_root=registry_root,
            allow_create=True,
            allow_unregistered=True,
            registration_deadline=deadline,
        )
    except OSError as exc:
        if exc.errno == errno.ETIMEDOUT:
            raise WorktreeReadOnlyLockTimeout(
                f"read-only allocation lock wait expired after "
                f"{budget:g}s: {lock_path}; retry after it is released"
            ) from exc
        raise
    try:
        lock_file = os.fdopen(fd, "r+", encoding="utf-8")
    except BaseException:
        os.close(fd)
        raise
    try:
        try:
            _flock_exclusive_until(
                lock_file.fileno(),
                deadline=deadline,
                description=f"read-only allocation lock {lock_path}",
            )
            _adopt_exclusive_lock(
                lock_path,
                lock_file.fileno(),
                registry_root=registry_root,
                deadline=deadline,
            )
        except OSError as exc:
            if exc.errno == errno.ETIMEDOUT:
                raise WorktreeReadOnlyLockTimeout(
                    f"read-only allocation lock wait expired after "
                    f"{budget:g}s: "
                    f"{lock_path}; retry after it is released"
                ) from exc
            raise
        yield lock_file
    finally:
        lock_file.close()


def _run_read_only_reap(
    project_root: Path,
    *,
    requested_path: Path | None = None,
    deadline: float | None = None,
    process_cwd_census: Callable[[], list[tuple[int, str]] | None] | None = None,
    fresh_process_cwd_census: Callable[[], list[tuple[int, str]] | None] | None = None,
    open_file_census: Callable[[Path], bool | None] | None = None,
    max_checks: int | None = READ_ONLY_REAP_MAX_CHECKS,
    _raise_errors: bool = False,
) -> int:
    """Run a sweep with injected census controls for callers and hermetic tests."""
    project_root = project_root.resolve()
    root = read_only_worktree_root(project_root)
    try:
        _verify_read_only_root(root)
        root_state = _path_presence(root)
        if root_state == "unknown":
            raise WorktreeSeatError(
                f"read-only worktree root could not be inspected: {root}"
            )
        if root_state == "absent":
            return 0
        root.mkdir(parents=True, exist_ok=True)
        _verify_read_only_root(root)
        reap_deadline = deadline or (time.monotonic() + READ_ONLY_REAP_TIMEOUT_S)
        return _reap_read_only_worktrees(
            project_root,
            root=root,
            requested_path=requested_path,
            deadline=reap_deadline,
            process_cwd_census=process_cwd_census,
            fresh_process_cwd_census=fresh_process_cwd_census,
            open_file_census=open_file_census,
            max_checks=max_checks,
            allocation_lock_held=False,
            _raise_errors=_raise_errors,
        )
    except WorktreeReadOnlyLockTimeout:
        raise
    except (OSError, subprocess.SubprocessError, WorktreeSeatError):
        if _raise_errors:
            raise
        return 0


def reap_read_only_worktrees(
    project_root: Path,
    *,
    requested_path: Path | None = None,
    deadline: float | None = None,
    process_cwd_census: Callable[[], list[tuple[int, str]] | None] | None = None,
    fresh_process_cwd_census: Callable[[], list[tuple[int, str]] | None] | None = None,
) -> None:
    """Reap old detached checkouts, locking the allocator only per removal."""
    _run_read_only_reap(
        project_root,
        requested_path=requested_path,
        deadline=deadline,
        process_cwd_census=process_cwd_census,
        fresh_process_cwd_census=fresh_process_cwd_census,
        open_file_census=None,
        max_checks=READ_ONLY_REAP_MAX_CHECKS,
        _raise_errors=False,
    )


def main(argv: list[str] | None = None) -> int:
    """Run focused worktree-pool maintenance commands."""
    import argparse

    parser = argparse.ArgumentParser(description=__doc__)
    subparsers = parser.add_subparsers(dest="command", required=True)
    reap_parser = subparsers.add_parser(
        "reap-read-only", help="remove old, clean, unowned read-only checkouts"
    )
    reap_parser.add_argument("--project-root", type=Path, required=True)
    reap_parser.add_argument(
        "--timeout",
        type=float,
        default=3600.0,
        help="maximum seconds for a complete sweep (default: 3600)",
    )
    refresh_parser = subparsers.add_parser(
        "refresh-seat-cow-templates",
        help="publish the current default-branch head as the seat CoW template",
    )
    refresh_parser.add_argument("--project-root", type=Path, required=True)
    refresh_parser.add_argument(
        "--timeout",
        type=float,
        default=3600.0,
        help="maximum seconds for the refresh (default: 3600)",
    )
    args = parser.parse_args(argv)
    if not math.isfinite(args.timeout) or args.timeout <= 0:
        parser.error("--timeout must be a finite positive number")
    deadline = time.monotonic() + args.timeout
    if args.command == "refresh-seat-cow-templates":
        import goalflight_seat_cow as cow

        try:
            project_root = args.project_root.expanduser().resolve()
            _verify_project_root(
                project_root, timeout=_deadline_timeout(deadline)
            )
            base_commit = cow.refresh_templates_to_head(
                project_root, deadline=deadline
            )
        except (OSError, subprocess.SubprocessError, WorktreeSeatError) as exc:
            print(f"goalflight seat template refresh: failed: {exc}", file=sys.stderr)
            return 1
        except cow.CowFallback as exc:
            print(f"goalflight seat template refresh: failed: {exc.reason}", file=sys.stderr)
            return 1
        if time.monotonic() >= deadline:
            print(
                "goalflight seat template refresh: timeout after resolving "
                f"{base_commit}",
                file=sys.stderr,
            )
            return 1
        print(
            f"goalflight seat template refresh: {project_root} at {base_commit}"
        )
        return 0
    try:
        removed = _run_read_only_reap(
            args.project_root,
            deadline=deadline,
            max_checks=None,
            _raise_errors=True,
        )
    except (OSError, subprocess.SubprocessError, WorktreeSeatError) as exc:
        print(f"goalflight read-only reaper: failed: {exc}", file=sys.stderr)
        return 1
    if time.monotonic() >= deadline:
        print(
            f"goalflight read-only reaper: timeout after removing {removed} checkout(s)",
            file=sys.stderr,
        )
        return 1
    print(f"goalflight read-only reaper: removed {removed} checkout(s)")
    return 0


def _read_only_worktree_registration_state(
    project_root: Path, path: Path, *, deadline: float,
    pass_fds: tuple[int, ...] = (),
) -> tuple[bool, bool, bool] | None:
    """Return whether a managed path is registered, initializing, or prunable."""
    try:
        listing = _git(
            project_root,
            "worktree",
            "list",
            "--porcelain",
            timeout=_deadline_timeout(deadline),
            deadline=deadline,
            pass_fds=pass_fds,
            population=bool(pass_fds),
        )
    except goalflight_subprocess.ProcessGroupTerminationUncertain:
        raise
    except (OSError, subprocess.SubprocessError, WorktreeSeatError):
        return None
    target = path.resolve(strict=False)
    registered = False
    initializing = False
    prunable = False
    matches = False
    for line in listing.splitlines():
        if line.startswith("worktree "):
            try:
                matches = Path(line[len("worktree "):]).resolve(strict=False) == target
            except OSError:
                matches = False
            if matches:
                registered = True
                initializing = False
                prunable = False
        elif matches:
            if line == "locked initializing":
                initializing = True
            elif line.startswith("prunable"):
                prunable = True
    return registered, initializing, prunable


def _read_only_worktree_initializing_lock(
    project_root: Path, path: Path, *, deadline: float,
    pass_fds: tuple[int, ...] = (),
) -> bool | None:
    state = _read_only_worktree_registration_state(
        project_root, path, deadline=deadline, pass_fds=pass_fds
    )
    return None if state is None else state[1]


def _read_only_staged_deletion_signature(
    path: Path, *, deadline: float
) -> bool:
    try:
        records = _status_records(
            path,
            untracked="all",
            timeout=_deadline_timeout(deadline),
        )
        tracked = _nul_paths(
            _git_nul(
                path,
                "ls-tree",
                "-r",
                "--name-only",
                "HEAD",
                "-z",
                timeout=_deadline_timeout(deadline),
            )
        )
    except (OSError, subprocess.SubprocessError, WorktreeSeatError):
        return False
    staged_deletions = sum(status == "D " for status, _paths in records)
    untracked = sum(status == "??" for status, _paths in records)
    minimum = max(2, (len(tracked) + 1) // 2)
    return bool(
        tracked
        and staged_deletions >= minimum
        and staged_deletions > untracked
        and all(status in {"D ", "??"} for status, _paths in records)
    )


def _read_only_worktree_is_unheld(
    project_root: Path,
    path: Path,
    *,
    ledger_index,
    deadline: float,
    dispatch_id: str | None = None,
    cwd_snapshot: list[tuple[int, str]] | None = None,
) -> bool:
    occupancy_deadline = time.monotonic() + READ_ONLY_REAP_TIMEOUT_S
    if cwd_snapshot is None:
        cwd_snapshot = _process_cwd_snapshot(
            timeout_s=PROCESS_CWD_SNAPSHOT_TIMEOUT_S,
            deadline=occupancy_deadline,
        )
    if cwd_snapshot is None:
        return False
    if dispatch_id is not None:
        cwd_snapshot = [row for row in cwd_snapshot if row[0] != os.getpid()]
    if _process_cwd_under_seat(cwd_snapshot, path) is not False:
        return False
    resume_record = None
    if dispatch_id is not None and ledger_index is not None:
        resume_record = next(
            (record for record in ledger_index.records if record.get("dispatch_id") == dispatch_id),
            None,
        )
    resume_conflicts_only = bool(
        isinstance(resume_record, dict)
        and (
            resume_record.get("parent_dispatch_id")
            or resume_record.get("resume_mode")
            or resume_record.get("resume_lineage_exempt_ids")
        )
    )
    usage = read_only_worktree_usage(
        path,
        project_root=project_root,
        ledger_index=ledger_index,
        identity_deadline=occupancy_deadline,
        process_cwd_census=lambda: cwd_snapshot,
        exclude_dispatch_id=dispatch_id,
        resume_conflicts_only=resume_conflicts_only,
    )
    return usage["verdict"] == YES


def _acquire_read_only_repair_lock(
    project_root: Path,
    path: Path,
    *,
    deadline: float,
    lock_path: Path | None = None,
) -> TextIO:
    """Exclude new read-only users while an initializing checkout is repaired."""
    create_lock = lock_path is not None
    if lock_path is None:
        # Seed/validate the normal per-worktree occupancy lock, then upgrade it
        # without writing dispatch-owner metadata for this short repair.
        probe = _try_acquire_worktree_path_lock(
            path, "read-only-repair", shared=True, deadline=deadline
        )
        lock_path = worktree_path_lock_path(path)
        probe.release()
    if time.monotonic() >= deadline:
        raise WorktreeReadOnlyLockTimeout(
            f"read-only checkout lock wait expired while repairing {path}"
        )
    registry_root = _git_common_dir(
        project_root, timeout=_deadline_timeout(deadline), deadline=deadline
    )
    lock_fd = _open_registered_lock(
        lock_path,
        _lock_open_flags() if create_lock else _lock_open_flags() & ~os.O_CREAT,
        registry_root=registry_root,
        allow_create=create_lock,
        allow_unregistered=True,
        registration_deadline=deadline,
    )
    lock_file = os.fdopen(lock_fd, "r+", encoding="utf-8")
    try:
        fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError as exc:
        lock_file.close()
        raise WorktreeSeatError(
            f"refusing to repair occupied initializing read-only worktree {path}"
        ) from exc
    except OSError:
        lock_file.close()
        raise
    return lock_file


def _discard_read_only_worktree(
    project_root: Path, path: Path, *, deadline: float | None = None,
    pass_fds: tuple[int, ...] = (),
) -> None:
    verdict, reason = read_only_worktree_path_verdict(
        path, project_root=project_root
    )
    if verdict != YES:
        raise WorktreeSeatError(
            f"refusing to discard unsafe read-only worktree {path}: {reason}"
        )
    failures: list[str] = []
    remove_deadline = time.monotonic() + READ_ONLY_REAP_TIMEOUT_S
    for args in (("worktree", "remove", "--force", "--force", str(path)),):
        try:
            _git(
                project_root, *args,
                timeout=(
                    min(READ_ONLY_GIT_TIMEOUT_S, _deadline_timeout(remove_deadline))
                ),
                deadline=remove_deadline,
                pass_fds=pass_fds,
                population=bool(pass_fds),
            )
        except (OSError, subprocess.SubprocessError, WorktreeSeatError) as exc:
            failures.append(str(exc))
    try:
        verify_deadline = time.monotonic() + READ_ONLY_REAP_TIMEOUT_S
        verify_timeout = _deadline_timeout(verify_deadline)
        registered = _registered_worktree_paths(
            project_root, timeout=verify_timeout, deadline=verify_deadline
        )
    except (OSError, subprocess.SubprocessError, WorktreeSeatError) as exc:
        raise WorktreeSeatError(
            f"could not verify cleanup of partial read-only worktree {path}: {exc}"
        ) from exc
    if _path_presence(path) != "absent" or path.resolve(strict=False) in registered:
        detail = "; ".join(failures[:3])
        raise WorktreeSeatError(
            f"could not remove partial read-only worktree {path}"
            + (f": {detail}" if detail else "")
        )


def _rollback_created_read_only_worktree(
    project_root: Path, path: Path, *, pass_fds: tuple[int, ...]
) -> None:
    """Remove a new checkout, quarantining it if ordinary rollback fails."""
    try:
        inspect_deadline = time.monotonic() + READ_ONLY_REAP_TIMEOUT_S
        initializing = _read_only_worktree_initializing_lock(
            project_root, path, deadline=inspect_deadline, pass_fds=pass_fds
        )
        if initializing is None:
            raise WorktreeSeatError(
                f"could not verify initializing lock before rolling back {path}"
            )
        if initializing:
            unlock_deadline = time.monotonic() + READ_ONLY_REAP_TIMEOUT_S
            _git(
                project_root,
                "worktree",
                "unlock",
                str(path),
                timeout=_deadline_timeout(unlock_deadline),
                deadline=unlock_deadline,
                pass_fds=pass_fds,
                population=True,
            )
        _discard_read_only_worktree(project_root, path, pass_fds=pass_fds)
        return
    except (OSError, subprocess.SubprocessError, WorktreeSeatError) as exc:
        try:
            _quarantine_partial_read_only_worktree(
                project_root,
                read_only_worktree_root(project_root),
                path,
                pass_fds=pass_fds,
            )
            return
        except (OSError, subprocess.SubprocessError, WorktreeSeatError) as quarantine_exc:
            quarantine_error = quarantine_exc
        restore_lock_error: BaseException | None = None
        try:
            registration_deadline = time.monotonic() + READ_ONLY_REAP_TIMEOUT_S
            registered = _registered_worktree_paths(
                project_root,
                timeout=_deadline_timeout(registration_deadline),
                deadline=registration_deadline,
            )
            if path.resolve(strict=False) in {
                registered_path.resolve(strict=False) for registered_path in registered
            }:
                restore_probe_deadline = time.monotonic() + READ_ONLY_REAP_TIMEOUT_S
                initializing = _read_only_worktree_initializing_lock(
                    project_root, path, deadline=restore_probe_deadline, pass_fds=pass_fds
                )
                if initializing is None:
                    raise WorktreeSeatError(
                        f"could not verify initializing lock while retaining {path}"
                    )
                if not initializing:
                    restore_deadline = time.monotonic() + READ_ONLY_REAP_TIMEOUT_S
                    _git(
                        project_root,
                        "worktree",
                        "lock",
                        "--reason",
                        "initializing",
                        str(path),
                        timeout=_deadline_timeout(restore_deadline),
                        deadline=restore_deadline,
                        pass_fds=pass_fds,
                        population=True,
                    )
        except (OSError, subprocess.SubprocessError, WorktreeSeatError) as lock_exc:
            restore_lock_error = lock_exc
        detail = f"{type(exc).__name__}: {exc}"
        detail += (
            "; could not quarantine partial checkout: "
            f"{type(quarantine_error).__name__}: {quarantine_error}"
        )
        if restore_lock_error is not None:
            detail += (
                "; could not restore initializing lock: "
                f"{type(restore_lock_error).__name__}: {restore_lock_error}"
            )
        raise WorktreeSeatError(detail) from exc


def _quarantine_partial_read_only_worktree(
    project_root: Path,
    root: Path,
    path: Path,
    *,
    pass_fds: tuple[int, ...] = (),
) -> Path | None:
    """Move a stale checkout aside, then remove only its matching registration."""
    manual = (
        f"manually move {path} and its matching Git admin entry aside, then retry"
    )

    def refuse(reason: str) -> None:
        raise WorktreeSeatError(
            f"cannot safely repair read-only checkout {path}: {reason}; {manual}"
        )

    verdict, reason = read_only_worktree_path_verdict(
        path, project_root=project_root
    )
    if verdict != YES:
        refuse(reason)
    if root.resolve(strict=False) != read_only_worktree_root(project_root).resolve(strict=False):
        refuse("read-only checkout root changed during recovery")
    path_state = _path_presence(path)
    if path_state == "unknown":
        refuse("checkout presence could not be inspected")
    if path_state == "present" and (path.is_symlink() or not path.is_dir()):
        refuse("checkout is not a real directory")
    git_state = _path_presence(path / ".git") if path_state == "present" else "absent"
    if git_state == "unknown" or (
        git_state == "present" and (path / ".git").is_symlink()
    ):
        refuse("checkout Git metadata could not be inspected")

    try:
        common_deadline = time.monotonic() + READ_ONLY_REAP_TIMEOUT_S
        common = _git_common_dir(
            project_root,
            timeout=_deadline_timeout(common_deadline),
            deadline=common_deadline,
        )
    except (OSError, WorktreeSeatError) as exc:
        refuse(f"repository Git directory is unknown ({exc})")

    admin_root = common / "worktrees"
    admin = admin_root / path.name
    admin_root_state = _path_presence(admin_root)
    if admin_root_state == "unknown" or (
        admin_root_state == "present"
        and (admin_root.is_symlink() or not admin_root.is_dir())
    ):
        refuse(f"Git admin root could not be inspected: {admin_root}")
    admin_state = _path_presence(admin) if admin_root_state == "present" else "absent"
    if admin_state == "unknown" or (
        admin_state == "present" and (admin.is_symlink() or not admin.is_dir())
    ):
        refuse(f"matching Git admin entry could not be inspected: {admin}")

    expected_admin = admin.resolve(strict=False)
    if git_state == "present":
        try:
            if not stat.S_ISREG(os.lstat(path / ".git").st_mode):
                refuse(f"checkout Git metadata is not a worktree pointer: {path / '.git'}")
            gitfile = (path / ".git").read_text(encoding="utf-8").strip()
            if not gitfile.startswith("gitdir:"):
                refuse(f"checkout Git pointer is invalid: {path / '.git'}")
            gitdir_target = Path(gitfile.partition(":")[2].strip()).expanduser()
            if not gitdir_target.is_absolute():
                gitdir_target = path / gitdir_target
            if gitdir_target.resolve(strict=False) != expected_admin:
                refuse(f"checkout Git pointer does not name its expected admin entry: {path / '.git'}")
        except (OSError, UnicodeError, ValueError) as exc:
            refuse(f"checkout Git pointer could not be verified ({exc})")

    if admin_state == "present":
        gitdir_file = admin / "gitdir"
        if gitdir_file.is_symlink() or not gitdir_file.is_file():
            refuse(f"matching Git admin pointer is unavailable: {gitdir_file}")
        try:
            gitdir_target = Path(gitdir_file.read_text(encoding="utf-8").strip())
            if not gitdir_target.is_absolute():
                gitdir_target = admin / gitdir_target
            if gitdir_target.resolve(strict=False) != (path / ".git").resolve(strict=False):
                refuse(f"Git admin pointer does not name this checkout: {gitdir_file}")
        except (OSError, ValueError) as exc:
            refuse(f"Git admin pointer could not be verified ({exc})")

        locked_file = admin / "locked"
        lock_state = _path_presence(locked_file)
        if lock_state == "unknown":
            refuse(f"Git admin lock state could not be inspected: {locked_file}")
        if lock_state == "present":
            try:
                if not stat.S_ISREG(os.lstat(locked_file).st_mode):
                    refuse(f"Git admin lock is not a regular file: {locked_file}")
                lock_reason = locked_file.read_text(encoding="utf-8").strip()
            except (OSError, UnicodeError, ValueError) as exc:
                refuse(f"Git admin lock reason could not be read ({exc})")
            if lock_reason != "initializing":
                refuse(f"Git admin entry has a non-initializing lock: {locked_file}")

    quarantined_path: Path | None = None
    try:
        if path_state == "present":
            handles_deadline = time.monotonic() + READ_ONLY_REAP_TIMEOUT_S
            import goalflight_seat_dedupe

            if goalflight_seat_dedupe._seat_has_open_handles(
                path,
                _deadline_timeout(handles_deadline) or READ_ONLY_GIT_TIMEOUT_S,
                deadline=handles_deadline,
                all_users=True,
            ):
                refuse("open handles remain under the checkout")

            worktree_quarantine = root.parent / READ_ONLY_WORKTREE_QUARANTINE_DIR
            directory = worktree_quarantine
            if directory.is_symlink():
                refuse(f"quarantine directory is a symlink: {directory}")
            directory.mkdir(mode=0o700, parents=True, exist_ok=True)
            if directory.is_symlink() or not directory.is_dir():
                refuse(f"quarantine directory is unavailable: {directory}")
            stamp = f"{path.name}-{time.time_ns()}"
            quarantined_path = directory / stamp
            if _path_presence(quarantined_path) != "absent":
                refuse("quarantine destination already exists or cannot be inspected")
            os.rename(path, quarantined_path)
    except WorktreeSeatError:
        raise
    except Exception as exc:
        refuse(f"checkout could not be quarantined ({exc})")

    if admin_state == "present":
        removal_error: BaseException | None = None
        try:
            removal_deadline = time.monotonic() + READ_ONLY_REAP_TIMEOUT_S
            _git(
                project_root,
                "worktree",
                "remove",
                "--force",
                "--force",
                str(path),
                timeout=_deadline_timeout(removal_deadline),
                deadline=removal_deadline,
                pass_fds=pass_fds,
                population=bool(pass_fds),
            )
        except goalflight_subprocess.ProcessGroupTerminationUncertain:
            raise
        except (OSError, subprocess.SubprocessError, WorktreeSeatError) as exc:
            removal_error = exc

        verify_deadline = time.monotonic() + READ_ONLY_REAP_TIMEOUT_S
        try:
            registered = _registered_worktree_paths(
                project_root,
                timeout=_deadline_timeout(verify_deadline),
                deadline=verify_deadline,
            )
        except (OSError, subprocess.SubprocessError, WorktreeSeatError) as exc:
            refuse(f"could not verify Git registration removal ({exc})")
        if path.resolve(strict=False) in {
            candidate.resolve(strict=False) for candidate in registered
        } or _path_presence(admin) == "present":
            try:
                current_gitdir = admin / "gitdir"
                if (
                    admin.is_symlink()
                    or not admin.is_dir()
                    or current_gitdir.is_symlink()
                    or not current_gitdir.is_file()
                ):
                    refuse(f"matching Git admin entry changed during cleanup: {admin}")
                current_target = Path(current_gitdir.read_text(encoding="utf-8").strip())
                if not current_target.is_absolute():
                    current_target = admin / current_target
                if current_target.resolve(strict=False) != (path / ".git").resolve(strict=False):
                    refuse(f"Git admin pointer changed during cleanup: {current_gitdir}")
                shutil.rmtree(admin)
            except WorktreeSeatError:
                raise
            except (OSError, UnicodeError, ValueError) as exc:
                refuse(f"matching Git registration could not be removed ({exc})")

            verify_deadline = time.monotonic() + READ_ONLY_REAP_TIMEOUT_S
            try:
                registered = _registered_worktree_paths(
                    project_root,
                    timeout=_deadline_timeout(verify_deadline),
                    deadline=verify_deadline,
                )
            except (OSError, subprocess.SubprocessError, WorktreeSeatError) as exc:
                refuse(f"could not verify Git registration removal ({exc})")
        if path.resolve(strict=False) in {
            candidate.resolve(strict=False) for candidate in registered
        } or _path_presence(admin) != "absent":
            detail = f": {removal_error}" if removal_error is not None else ""
            refuse(f"matching Git registration remains after cleanup{detail}")

    return quarantined_path


@_seat_preparation_guard("_deadline")
def shared_read_only_worktree(
    project_root: Path,
    *,
    base: str | None = None,
    reap: bool = True,
    _deadline: float | None = None,
    _dispatch_id: str | None = None,
    _record_claim: Callable[[Path, str], None] | None = None,
) -> tuple[Path, str]:
    """Return a shared checkout, recording any dispatch claim under its lock."""
    deadline = _deadline or (time.monotonic() + READ_ONLY_REAP_TIMEOUT_S)
    project_root = project_root.resolve()
    _verify_project_root(project_root, timeout=_deadline_timeout(deadline))
    resolved_base = (
        base
        if base is not None
        else default_seat_base(project_root, timeout=_deadline_timeout(deadline))
    )
    if time.monotonic() >= deadline:
        raise WorktreeReadOnlyLockTimeout(
            "read-only allocation deadline expired before resolving base"
        )
    base_commit = _git(
        project_root,
        "rev-parse",
        "--verify",
        f"{resolved_base}^{{commit}}",
        timeout=_deadline_timeout(deadline),
    )
    require_cow = _remint_cow_flag_path().is_file()
    cow_on, fallback_reason, cow_pattern = _cow_prepare_outside_locks(
        project_root, base_commit, deadline=deadline, require_cow=require_cow
    )
    if (require_cow and not cow_on) or (
        cow_on and fallback_reason not in (None, _NO_COW_TEMPLATE)
    ):
        raise _cow_population_failure(
            read_only_worktree_root(project_root) / base_commit[:16],
            fallback_reason or "CoW template unavailable",
        )
    cow_pattern = cow_pattern or "/*\n"
    root = read_only_worktree_root(project_root)
    _verify_read_only_root(root)
    ledger_index = None
    with contextlib.ExitStack() as locks:
        allocation_lock = locks.enter_context(
            _read_only_allocation_lock(project_root)
        )
        # The queue wait above has its own budget; allocation work gets a
        # fresh deadline once the lock is held so a long queue cannot starve it.
        deadline = time.monotonic() + READ_ONLY_REAP_TIMEOUT_S
        for attempt in range(2):
            remaining = _deadline_timeout(deadline)
            if remaining <= 0:
                raise WorktreeSeatError(
                    "read-only exclude preflight failed: git command timed out"
                )
            try:
                _exclude_managed_worktrees(
                    project_root,
                    timeout=5.0,
                    deadline=deadline,
                )
                break
            except WorktreeSeatError as exc:
                if "git command timed out" not in str(exc) or attempt == 1:
                    raise
                backoff = min(0.05, _deadline_timeout(deadline))
                if backoff <= 0:
                    raise
                time.sleep(backoff)
        root.mkdir(parents=True, exist_ok=True)
        _verify_read_only_root(root)
        import goalflight_worktree_gc

        # Ownership checks are required for initializer recovery even when
        # optional stale-seat reaping is disabled.
        ledger_lock = goalflight_ledger.StateLock.try_acquire(deadline)
        if ledger_lock is None:
            raise WorktreeReadOnlyLockTimeout(
                "read-only ledger lock wait expired; refusing recovery"
            )
        try:
            ledger_index = goalflight_worktree_gc.ledger_index_for_dir(
                goalflight_ledger.runs_dir(create=False), deadline=deadline
            )
            ledger_stamp = _ledger_directory_stamp(
                goalflight_ledger.runs_dir(create=False)
            )
        finally:
            ledger_lock.release()
        path = root / base_commit[:16]
        if reap and ledger_index is not None:
            _reap_read_only_worktrees(
                project_root,
                root=root,
                requested_path=path,
                deadline=deadline,
                ledger_index=ledger_index,
                ledger_stamp=ledger_stamp,
                allocation_lock_held=True,
            )
        # Reaping gets its own phase budget. A slow reaper must not leave a
        # partial seat permanently unrepaired on the next allocation.
        deadline = time.monotonic() + READ_ONLY_REAP_TIMEOUT_S
        path_state = _path_presence(path)
        if path_state == "unknown":
            raise WorktreeSeatError(
                f"shared read-only worktree could not be inspected: {path}"
            )
        git_state = "absent"
        if path_state == "present":
            git_state = _path_presence(path / ".git")
            if git_state == "unknown" or (
                git_state == "present" and (path / ".git").is_symlink()
            ):
                raise WorktreeSeatError(
                    f"read-only checkout Git metadata could not be inspected: {path}; "
                    f"manually move it and its matching Git admin entry aside, then retry"
                )
        registration_deadline = time.monotonic() + READ_ONLY_REAP_TIMEOUT_S
        registration_state = _read_only_worktree_registration_state(
            project_root, path, deadline=registration_deadline,
            pass_fds=(allocation_lock.fileno(),),
        )
        if registration_state is None:
            raise WorktreeReadOnlyLockTimeout(
                f"could not determine Git registration state for shared read-only worktree {path}; "
                "retaining it for retry allocation"
            )
        registered, initializing, prunable = registration_state
        stale_checkout = (
            initializing
            or (path_state == "present" and (git_state == "absent" or not registered or prunable))
            or (path_state == "absent" and registered and prunable)
        )
        profile_conflict = False
        if cow_on and fallback_reason is None and path_state == "present" and registered and not prunable:
            import goalflight_seat_cow as cow

            report = cow.read_seat_cow_report(path)
            profile_conflict = not stale_checkout and not (
                report is not None
                and report.get("population") == "cow"
                and report.get("base_commit", report.get("template_commit"))
                == base_commit
                and report.get("profile_digest") == cow.profile_digest(cow_pattern)
            )
            stale_checkout = stale_checkout or profile_conflict
        retry = 0
        while True:
            created = False
            if path_state == "absent" and initializing is False:
                try:
                    os.mkdir(path)
                    # This inode was created atomically while holding the allocator
                    # lock, so no pre-existing reader can already be inside it.
                    created = True
                except FileExistsError:
                    path_state = "present"
                    git_state = _path_presence(path / ".git")
                    if git_state == "unknown" or (
                        git_state == "present" and (path / ".git").is_symlink()
                    ):
                        raise WorktreeSeatError(
                            f"read-only checkout Git metadata could not be inspected: {path}; "
                            f"manually move it and its matching Git admin entry aside, then retry"
                        )
                    registration_deadline = time.monotonic() + READ_ONLY_REAP_TIMEOUT_S
                    registration_state = _read_only_worktree_registration_state(
                        project_root, path, deadline=registration_deadline,
                        pass_fds=(allocation_lock.fileno(),),
                    )
                    if registration_state is None:
                        raise WorktreeReadOnlyLockTimeout(
                            f"could not determine Git registration state for shared read-only worktree {path}; "
                            "retaining it for retry allocation"
                        )
                    registered, initializing, prunable = registration_state
                    stale_checkout = (
                        initializing
                        or git_state == "absent"
                        or not registered
                        or prunable
                    )
            if created:
                add_command_succeeded = False
                population_deadline = (
                    time.monotonic() + READ_ONLY_POPULATION_TIMEOUT_S
                )
                try:
                    if cow_on:
                        allocation_fd = allocation_lock.fileno()
                        read_only_pass_fds = (allocation_fd,)
                        _git(
                            project_root,
                            "-c",
                            "submodule.recurse=false",
                            "worktree",
                            "add",
                            "--no-checkout",
                            "--detach",
                            "--lock",
                            "--reason",
                            "initializing",
                            str(path),
                            base_commit,
                            timeout=_deadline_timeout(
                                population_deadline,
                                cap=READ_ONLY_POPULATION_TIMEOUT_S,
                            ),
                            deadline=population_deadline,
                            pass_fds=read_only_pass_fds,
                            population=True,
                        )
                        add_command_succeeded = True
                        if _read_only_worktree_initializing_lock(
                            project_root,
                            path,
                            deadline=time.monotonic() + READ_ONLY_REAP_TIMEOUT_S,
                            pass_fds=(allocation_lock.fileno(),),
                        ) is not True:
                            raise WorktreeSeatError(
                                "git worktree add did not preserve locked initializing state"
                            )
                        _populate_cow_worktree(
                            project_root,
                            path,
                            base_commit=base_commit,
                            pattern=cow_pattern,
                            operation="read-only",
                            fallback_reason=fallback_reason,
                            deadline=population_deadline,
                            pass_fds=read_only_pass_fds,
                        )
                    else:
                        _plain_checkout_forbidden(path, "worktree add")
                        _git(
                            project_root,
                            "worktree",
                            "add",
                            "--detach",
                            str(path),
                            base_commit,
                            timeout=_deadline_timeout(
                                population_deadline,
                                cap=READ_ONLY_POPULATION_TIMEOUT_S,
                            ),
                            deadline=population_deadline,
                            pass_fds=(allocation_lock.fileno(),),
                            population=True,
                        )
                        add_command_succeeded = True
                        _report_cow_population(
                            path,
                            enabled=False,
                            pattern=cow_pattern,
                            operation="read-only",
                            cow_result=None,
                            reason="cow-disabled",
                        )
                    path_state = "present"
                except goalflight_subprocess.ProcessGroupTerminationUncertain as exc:
                    raise WorktreeReadOnlyLockTimeout(
                        f"git worktree add failed; retaining shared read-only worktree "
                        f"{path} because population process termination is uncertain: "
                        f"{type(exc).__name__}: {exc}"
                    ) from exc
                except (OSError, subprocess.SubprocessError, WorktreeSeatError) as exc:
                    detail = str(exc).lower()
                    if not add_command_succeeded and any(
                        phrase in detail
                        for phrase in (
                            "already exists",
                            "already registered",
                        )
                    ):
                        raise WorktreeSeatError(
                            f"git worktree add failed deterministically for shared "
                            f"read-only worktree {path}: {type(exc).__name__}: {exc}"
                        ) from exc
                    cause = f"{type(exc).__name__}: {exc}"
                    rollback_error: BaseException | None = None
                    timed_out = isinstance(exc, subprocess.TimeoutExpired)
                    rollback_required = add_command_succeeded
                    if timed_out and not add_command_succeeded:
                        try:
                            initializing = _read_only_worktree_initializing_lock(
                                project_root,
                                path,
                                deadline=time.monotonic() + READ_ONLY_REAP_TIMEOUT_S,
                                pass_fds=(allocation_lock.fileno(),),
                            )
                        except goalflight_subprocess.ProcessGroupTerminationUncertain:
                            initializing = None
                        rollback_required = initializing is False
                    if rollback_required:
                        try:
                            _rollback_created_read_only_worktree(
                                project_root,
                                path,
                                pass_fds=(allocation_lock.fileno(),),
                            )
                        except (OSError, subprocess.SubprocessError, WorktreeSeatError) as cleanup_exc:
                            rollback_error = cleanup_exc
                    if rollback_error is not None:
                        raise WorktreeReadOnlyLockTimeout(
                            f"git worktree add failed; retaining shared read-only worktree "
                            f"{path} for repair because rollback failed "
                            f"({type(rollback_error).__name__}: {rollback_error}); "
                            f"original error: {cause}"
                        ) from exc
                    if add_command_succeeded:
                        if (
                            isinstance(exc, WorktreeSeatUnavailable)
                            and exc.reason == "cow_required"
                        ):
                            raise
                        raise WorktreeReadOnlyLockTimeout(
                            f"git worktree add failed; rolled back partial shared read-only "
                            f"worktree {path}; original error: {cause}"
                        ) from exc
                    if timed_out:
                        if rollback_required:
                            raise WorktreeReadOnlyLockTimeout(
                                f"git worktree add timed out; rolled back partial shared "
                                f"read-only worktree {path}; original error: {cause}"
                            ) from exc
                        raise WorktreeReadOnlyLockTimeout(
                            f"git worktree add timed out; retaining shared read-only "
                            f"worktree {path} for retry allocation; original error: {cause}"
                        ) from exc
                    raise WorktreeReadOnlyLockTimeout(
                        f"git worktree add failed; retaining shared read-only worktree {path} "
                        f"for retry allocation; original error: {cause}"
                    ) from exc
                deadline = time.monotonic() + READ_ONLY_REAP_TIMEOUT_S
            else:
                if stale_checkout:
                    state_label = (
                        "initializing read-only worktree"
                        if initializing else "stale read-only worktree"
                    )
                    def occupancy_refusal(detail: str) -> WorktreeSeatError:
                        if profile_conflict:
                            return WorktreeSeatUnavailable(detail, reason="cow_required")
                        return WorktreeSeatError(detail)

                    census_deadline = time.monotonic() + READ_ONLY_REAP_TIMEOUT_S
                    cwd_snapshot = _read_only_repair_cwd_snapshot(
                        timeout_s=PROCESS_CWD_SNAPSHOT_TIMEOUT_S,
                        deadline=census_deadline,
                    )
                    if cwd_snapshot is not None and _dispatch_id is not None:
                        cwd_snapshot = [
                            row for row in cwd_snapshot if row[0] != os.getpid()
                        ]
                    if cwd_snapshot is None:
                        raise occupancy_refusal(
                            f"refusing to repair {state_label} {path}: "
                            "process census unavailable in this environment; repair needs "
                            "an unsandboxed caller or an operator"
                        )
                    checkout_lock = None
                    lock_path = None
                    registry_root = None
                    try:
                        ownership_deadline = time.monotonic() + READ_ONLY_REAP_TIMEOUT_S
                        ledger_check_lock = goalflight_ledger.StateLock.try_acquire(
                            ownership_deadline
                        )
                        if ledger_check_lock is None:
                            raise WorktreeReadOnlyLockTimeout(
                                f"read-only ledger lock wait expired while repairing {path}"
                            )
                        try:
                            index_deadline = time.monotonic() + READ_ONLY_REAP_TIMEOUT_S
                            fresh_ledger_index = goalflight_worktree_gc.ledger_index_for_dir(
                                goalflight_ledger.runs_dir(create=False),
                                deadline=index_deadline,
                            )
                            unheld = _read_only_worktree_is_unheld(
                                project_root,
                                path,
                                ledger_index=fresh_ledger_index,
                                deadline=index_deadline,
                                dispatch_id=_dispatch_id,
                                cwd_snapshot=cwd_snapshot,
                            )
                        finally:
                            ledger_check_lock.release()
                        if not unheld:
                            raise occupancy_refusal(
                                f"refusing to repair {state_label} {path}: "
                                "claim/owner/dispatch occupancy check (including process cwd) "
                                "is unknown or occupied"
                            )
                        targeted_census = (
                            _read_only_repair_cwd_snapshot(
                                timeout_s=PROCESS_CWD_SNAPSHOT_TIMEOUT_S,
                                deadline=time.monotonic() + READ_ONLY_REAP_TIMEOUT_S,
                                worktree_path=path,
                            )
                            if path_state == "present" else []
                        )
                        if _dispatch_id is not None and targeted_census is not None:
                            targeted_census = [
                                row for row in targeted_census if row[0] != os.getpid()
                            ]
                        if targeted_census is None:
                            raise occupancy_refusal(
                                f"refusing to repair {state_label} {path}: "
                                "process census unavailable in this environment; repair needs "
                                "an unsandboxed caller or an operator"
                            )
                        if _process_cwd_under_seat(targeted_census, path) is not False:
                            raise occupancy_refusal(
                                f"refusing to repair {state_label} {path}: "
                                "checkout cwd occupancy is unknown or occupied"
                            )

                        registry_deadline = time.monotonic() + READ_ONLY_REAP_TIMEOUT_S
                        registry_root = _git_common_dir(
                            project_root,
                            timeout=_deadline_timeout(registry_deadline),
                            deadline=registry_deadline,
                        )
                        admin_root = registry_root / "worktrees"
                        admin_root_state = _path_presence(admin_root)
                        if admin_root_state == "unknown" or (
                            admin_root_state == "present"
                            and (admin_root.is_symlink() or not admin_root.is_dir())
                        ):
                            raise WorktreeSeatError(
                                f"cannot inspect Git admin root while repairing {path}: {admin_root}"
                            )
                        admin_entry = admin_root / path.name
                        admin_state = (
                            _path_presence(admin_entry)
                            if admin_root_state == "present" else "absent"
                        )
                        if admin_state == "unknown" or (
                            admin_state == "present"
                            and (admin_entry.is_symlink() or not admin_entry.is_dir())
                        ):
                            raise WorktreeSeatError(
                                f"cannot inspect matching Git admin entry while repairing {path}: "
                                f"{admin_entry}"
                            )
                        if registered and admin_state != "present":
                            raise WorktreeSeatError(
                                f"refusing to repair {state_label} {path}: "
                                f"matching Git admin entry is unavailable: {admin_entry}"
                            )
                        if admin_state == "present":
                            lock_path = admin_entry / OCCUPANCY_LOCK_NAME
                            checkout_lock_deadline = (
                                time.monotonic() + READ_ONLY_REAP_TIMEOUT_S
                            )
                            lock_state = _path_presence(lock_path)
                            if lock_state == "unknown":
                                raise WorktreeSeatError(
                                    f"cannot inspect occupancy lock while repairing {path}"
                                )
                            if lock_state == "absent":
                                try:
                                    if _registered_lock_identity(
                                        lock_path,
                                        registry_root=registry_root,
                                        deadline=checkout_lock_deadline,
                                    ) is None:
                                        lock_fd = _open_registered_lock(
                                            lock_path,
                                            _lock_open_flags(),
                                            registry_root=registry_root,
                                            allow_create=True,
                                            allow_unregistered=True,
                                            registration_deadline=checkout_lock_deadline,
                                        )
                                        try:
                                            fcntl.flock(
                                                lock_fd,
                                                fcntl.LOCK_EX | fcntl.LOCK_NB,
                                            )
                                        except BaseException:
                                            os.close(lock_fd)
                                            raise
                                    else:
                                        lock_fd = _recover_missing_registered_lock(
                                            lock_path,
                                            registry_root=registry_root,
                                            deadline=checkout_lock_deadline,
                                        )
                                except OSError as exc:
                                    raise WorktreeSeatError(
                                        f"refusing to repair {state_label} {path}: "
                                        f"occupancy lock recovery failed ({exc})"
                                    ) from exc
                                checkout_lock = os.fdopen(
                                    lock_fd, "r+", encoding="utf-8"
                                )
                            else:
                                checkout_lock = _acquire_read_only_repair_lock(
                                    project_root,
                                    path,
                                    deadline=checkout_lock_deadline,
                                    lock_path=lock_path,
                                )
                            release_deadline = (
                                time.monotonic() + READ_ONLY_REAP_TIMEOUT_S
                            )
                            _release_registered_occupancy_for_removal(
                                lock_path,
                                registry_root=registry_root,
                                deadline=release_deadline,
                                held_fd=checkout_lock.fileno(),
                            )
                        try:
                            _quarantine_partial_read_only_worktree(
                                project_root,
                                root,
                                path,
                                pass_fds=(allocation_lock.fileno(),),
                            )
                        except BaseException:
                            if (
                                checkout_lock is not None
                                and lock_path is not None
                                and _path_presence(lock_path) == "present"
                            ):
                                _record_lock_identity(
                                    lock_path,
                                    checkout_lock.fileno(),
                                    registry_root=registry_root,
                                    deadline=time.monotonic() + READ_ONLY_REAP_TIMEOUT_S,
                                )
                            raise
                    except WorktreeSeatError as exc:
                        if profile_conflict and isinstance(exc.__cause__, BlockingIOError):
                            raise occupancy_refusal(str(exc)) from exc
                        raise
                    finally:
                        if checkout_lock is not None:
                            checkout_lock.close()
                    if retry == 0:
                        retry += 1
                        path_state = "absent"
                        stale_checkout = False
                        initializing = False
                        registered = False
                        prunable = False
                        deadline = time.monotonic() + READ_ONLY_REAP_TIMEOUT_S
                        continue
                    raise WorktreeSeatError(
                        f"shared read-only worktree {path} was removed for recovery; retry allocation"
                    )
            rollback_handled = False
            try:
                if time.monotonic() >= deadline:
                    raise WorktreeReadOnlyLockTimeout(
                        "read-only allocation deadline expired before checkout validation"
                    )
                _verify_existing_seat(
                    project_root,
                    path,
                    timeout=_deadline_timeout(deadline),
                    deadline=deadline,
                )
                actual = _git(
                    path,
                    "rev-parse",
                    "HEAD^{commit}",
                    timeout=_deadline_timeout(deadline),
                    deadline=deadline,
                )
                if actual != base_commit:
                    raise WorktreeSeatError(
                        f"shared read-only worktree {path} is at {actual}, expected {base_commit}"
                    )
                if time.monotonic() >= deadline:
                    raise WorktreeReadOnlyLockTimeout(
                        "read-only allocation deadline expired before cleanliness validation"
                    )
                cleanliness_started = time.monotonic()
                timeout_retry_unknown = False
                clean = check_seat_cleanliness(
                    path, timeout=_deadline_timeout(deadline), deadline=deadline
                )
                if (
                    clean["verdict"] == UNKNOWN
                    and "git command timed out" in clean["reason"].lower()
                ):
                    # The first status timed out. Bound one fresh attempt by the
                    # measured slowdown ratio, then fail closed. status_bound is
                    # only that attempt, so signature, ledger lock, discard, and
                    # re-allocation keep the seat deadline.
                    status_bound = (
                        READ_ONLY_GIT_TIMEOUT_S * READ_ONLY_GIT_STATUS_RETRY_RATIO
                    )
                    clean = check_seat_cleanliness(path, timeout=status_bound)
                    if (
                        clean["verdict"] == UNKNOWN
                        and "git command timed out" in clean["reason"].lower()
                    ):
                        timeout_retry_unknown = True
                        elapsed = time.monotonic() - cleanliness_started
                        clean = _condition(
                            UNKNOWN,
                            f"cleanliness unknown under load after {elapsed:.1f}s: "
                            f"{clean['reason']}",
                        )
                if clean["verdict"] != YES:
                    dirty_error = WorktreeSeatError(
                        f"shared read-only worktree {path} is not clean: {clean['reason']}"
                    )
                    if not timeout_retry_unknown and not created and _read_only_staged_deletion_signature(
                        path, deadline=deadline
                    ):
                        ledger_check_lock = goalflight_ledger.StateLock.try_acquire(deadline)
                        if ledger_check_lock is None:
                            raise WorktreeReadOnlyLockTimeout(
                                f"read-only ledger lock wait expired while recovering {path}"
                            ) from dirty_error
                        try:
                            fresh_ledger_index = goalflight_worktree_gc.ledger_index_for_dir(
                                goalflight_ledger.runs_dir(create=False), deadline=deadline
                            )
                            if _read_only_worktree_is_unheld(
                                project_root,
                                path,
                                ledger_index=fresh_ledger_index,
                                deadline=deadline,
                            ):
                                _discard_read_only_worktree(
                                    project_root, path, deadline=deadline,
                                    pass_fds=(allocation_lock.fileno(),),
                                )
                                if retry == 0 and time.monotonic() < deadline:
                                    retry += 1
                                    path_state = "absent"
                                    continue
                                raise WorktreeSeatError(
                                    f"shared read-only worktree {path} was removed for recovery; retry allocation"
                                ) from dirty_error
                        finally:
                            ledger_check_lock.release()
                    raise dirty_error
                if created and cow_on:
                    try:
                        unlock_deadline = time.monotonic() + READ_ONLY_REAP_TIMEOUT_S
                        _git(
                            project_root,
                            "-c", "submodule.recurse=false",
                            "worktree", "unlock", str(path),
                            timeout=_deadline_timeout(unlock_deadline),
                            deadline=unlock_deadline,
                            pass_fds=(allocation_lock.fileno(),),
                            population=True,
                        )
                    except (OSError, subprocess.SubprocessError, WorktreeSeatError) as exc:
                        cause = f"{type(exc).__name__}: {exc}"
                        try:
                            _rollback_created_read_only_worktree(
                                project_root,
                                path,
                                pass_fds=(allocation_lock.fileno(),),
                            )
                        except (OSError, subprocess.SubprocessError, WorktreeSeatError) as cleanup_exc:
                            rollback_handled = True
                            raise WorktreeReadOnlyLockTimeout(
                                f"shared read-only worktree population failed; retaining {path} "
                                f"for repair because rollback failed "
                                f"({type(cleanup_exc).__name__}: {cleanup_exc}); "
                                f"original error: {cause}"
                            ) from exc
                        rollback_handled = True
                        raise WorktreeReadOnlyLockTimeout(
                            f"shared read-only worktree population failed; rolled back {path}; "
                            f"original error: {cause}"
                        ) from exc
                break
            except (OSError, subprocess.SubprocessError, WorktreeSeatError) as exc:
                if not created or rollback_handled:
                    raise
                raise WorktreeReadOnlyLockTimeout(
                    f"shared read-only worktree validation failed; retaining {path} "
                    f"for retry allocation ({exc})"
                ) from exc
        try:
            os.utime(path, None)
        except OSError:
            pass
        if _record_claim is not None:
            _record_claim(path, base_commit)
        return path, base_commit


def release_worktree_for_dispatch(
    project_root: Path,
    worktree_path: str | Path | None,
    dispatch_id: str,
    *,
    before_release: Callable[[Path, TextIO], None] | None = None,
) -> tuple[bool, str]:
    """Clear stale occupant metadata after a terminal withdrawal.

    A live worker still holding the kernel descriptor is never interrupted.
    This only clears metadata from a lock that is already free and whose
    complete process cwd census shows no process in the seat.
    """
    if worktree_path is None or not str(worktree_path).strip():
        return False, "refusing release: no worktree seat path was recorded"
    raw_path = Path(str(worktree_path)).expanduser()
    if not raw_path.is_absolute():
        return False, f"refusing release: worktree seat path is not absolute: {worktree_path}"
    path = Path(os.path.realpath(str(raw_path)))
    root = Path(os.path.realpath(str(project_root)))
    if path == root:
        return False, f"refusing release: worktree seat path resolves to project root: {path}"
    if not path.is_dir():
        return False, f"refusing release: worktree seat path is unresolved: {path}"
    if not is_managed_worktree_path(path, project_root=project_root):
        return False, "path is not a managed repository worktree"
    verdict, reason, registered_lock_path, expected_stat = (
        _registered_pool_seat_lock_info(path, project_root=project_root)
    )
    if verdict != YES or registered_lock_path is None or expected_stat is None:
        return False, f"worktree lock unavailable: {reason}"
    try:
        handle = os.fdopen(
            _open_lock_path_safely(
                registered_lock_path,
                _lock_open_flags(),
                expected_stat=expected_stat,
            ),
            "r+",
            encoding="utf-8",
        )
    except OSError as exc:
        return False, f"worktree lock unavailable: {exc}"
    try:
        try:
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return False, "worker still holds the kernel worktree lease"
        payload = _lock_metadata(handle)
        if str(payload.get("dispatch_id") or "") not in {"", str(dispatch_id)}:
            return False, "worktree lock belongs to another dispatch"
        lock_live = _lock_identity_liveness(payload)
        if lock_live is True:
            return False, "refusing release: holder identity is live (identity_live)"

        census_taken = False
        cwd_snapshot: list[tuple[int, str]] | None = None

        def process_cwd_census() -> list[tuple[int, str]] | None:
            nonlocal census_taken, cwd_snapshot
            if not census_taken:
                census_taken = True
                try:
                    cwd_snapshot = _process_cwd_snapshot(
                        timeout_s=PROCESS_CWD_SNAPSHOT_TIMEOUT_S
                    )
                except Exception:
                    cwd_snapshot = None
            return cwd_snapshot

        try:
            _validate_holder(
                path,
                str(dispatch_id),
                project_root=project_root,
                lock_metadata=payload,
                process_cwd_census=process_cwd_census,
                require_census_for_prelaunch=True,
            )
        except WorktreeSeatUnavailable as exc:
            return False, f"refusing release: {exc}"
        # Terminal prelaunch proof can skip the allocator census, but release
        # also protects the cleanup callback, so it always checks the cwd.
        if not census_taken:
            process_cwd_census()
        if _process_cwd_under_seat(cwd_snapshot, path) is not False:
            return False, "refusing release: process cwd census is occupied or unknown (worker_cwd_unknown)"
        if str(payload.get("dispatch_id") or "") == str(dispatch_id):
            child = goalflight_ledger.read_record(dispatch_id)
            if goalflight_ledger.prelaunch_without_worker_evidence(child):
                parent_id = str((child or {}).get("parent_dispatch_id") or "").strip()
                parent = goalflight_ledger.read_record(parent_id) if parent_id else None
                parent_path = (
                    (parent or {}).get("worker_cwd")
                    or (parent or {}).get("worktree_path")
                )
                parent_branch = str((parent or {}).get("worktree_branch") or "").strip()
                try:
                    actual_branch = _git(
                        path, "rev-parse", "--abbrev-ref", "HEAD"
                    ).strip()
                except WorktreeSeatError:
                    actual_branch = ""
                if (
                    parent_path
                    and Path(str(parent_path)).resolve(strict=False)
                    == path.resolve(strict=False)
                    and is_worktree_branch(parent_branch)
                    and actual_branch == parent_branch
                ):
                    _write_occupant(
                        handle,
                        seat_name=path.name,
                        dispatch_id=parent_id,
                        controller_label=(parent or {}).get("controller_label"),
                    )
                    return True, f"preserved parent worktree occupant {parent_id}"
                return False, (
                    "refusing release: never-launched child parent does not match "
                    "the checked-out worktree"
                )
        if before_release is not None:
            try:
                before_release(path, handle)
            except WorktreeSeatPayloadMoveRefused as exc:
                reason = str(exc)
                try:
                    _write_occupant(
                        handle,
                        seat_name=path.name,
                        dispatch_id=str(dispatch_id),
                        controller_label=payload.get("controller_label"),
                        reconciliation_required=reason,
                    )
                except Exception as marker_error:
                    reason += f"; reconciliation marker failed: {marker_error}"
                return False, f"seat requires reconciliation: {reason}"
        handle.seek(0)
        handle.truncate()
        handle.flush()
        os.fsync(handle.fileno())
        return True, "released stale worktree occupant"
    finally:
        handle.close()


def worktree_path_lock_path(target: Path) -> Path:
    """Return the per-worktree occupancy lock path.

    Git checkouts keep the lock inside the worktree's git dir so it is unique
    per tree and not an untracked file in the project. Non-git directories
    (test trees) fall back to a hidden file in the tree itself.
    """
    try:
        target = Path(os.path.realpath(str(target)))
    except OSError as exc:
        raise WorktreePathLockUnknown(
            f"worktree path {target} could not be resolved ({type(exc).__name__}: {exc})"
        ) from exc
    git_meta = target / ".git"
    try:
        if git_meta.is_file():
            text = git_meta.read_text(encoding="utf-8")
            for line in text.splitlines():
                if line.lower().startswith("gitdir:"):
                    git_dir = Path(line.split(":", 1)[1].strip())
                    if not git_dir.is_absolute():
                        git_dir = target / git_dir
                    return git_dir.resolve(strict=False) / OCCUPANCY_LOCK_NAME
        if git_meta.is_dir():
            return git_meta / OCCUPANCY_LOCK_NAME
    except OSError as exc:
        raise WorktreePathLockUnknown(
            f"worktree occupancy lock path for {target} could not be evaluated "
            f"({type(exc).__name__}: {exc})"
        ) from exc
    return target / f".{OCCUPANCY_LOCK_NAME}"


def _acquire_worktree_path_transition_fence(
    target: Path,
    *,
    shared: bool,
    deadline: float | None = None,
    nonblocking: bool = True,
    common_dir: Path | None = None,
) -> TextIO:
    """Fence occupancy lock opens while one worktree registration is replaced."""
    deadline = _cap_seat_deadline(deadline)
    try:
        resolved = Path(os.path.realpath(str(target)))
        common = common_dir or _git_common_dir(resolved, deadline=deadline)
        lock_dir = common / "goalflight-worktree-path-transitions"
        lock_dir.mkdir(mode=0o700, exist_ok=True)
        if not stat.S_ISDIR(os.lstat(lock_dir).st_mode):
            raise OSError(errno.ENOTDIR, f"transition lock path is not a directory: {lock_dir}")
        digest = hashlib.sha256(os.fsencode(str(resolved))).hexdigest()
        lock_path = lock_dir / f"{digest}.lock"
        fd = _open_lock_path_safely(lock_path, _lock_open_flags())
    except (OSError, WorktreeSeatError) as exc:
        raise WorktreePathLockUnknown(
            f"worktree transition fence for {target} could not be opened "
            f"({type(exc).__name__}: {exc})"
        ) from exc
    lock_file = os.fdopen(fd, "r+", encoding="utf-8")
    lock_mode = fcntl.LOCK_SH if shared else fcntl.LOCK_EX
    if nonblocking:
        lock_mode |= fcntl.LOCK_NB
    try:
        if nonblocking or deadline is None:
            fcntl.flock(lock_file.fileno(), lock_mode)
        else:
            while True:
                if time.monotonic() >= deadline:
                    raise BlockingIOError(
                        errno.EWOULDBLOCK,
                        "worktree transition fence deadline expired",
                    )
                try:
                    fcntl.flock(
                        lock_file.fileno(), lock_mode | fcntl.LOCK_NB
                    )
                    break
                except BlockingIOError:
                    time.sleep(
                        min(0.05, max(0.0, deadline - time.monotonic()))
                    )
    except BlockingIOError as exc:
        lock_file.close()
        raise WorktreePathLockBusy(
            f"worktree {resolved} occupancy is being replaced",
            occupant_id="seat-remint",
        ) from exc
    except OSError as exc:
        lock_file.close()
        raise WorktreePathLockUnknown(
            f"worktree transition fence for {resolved} could not be evaluated "
            f"({type(exc).__name__}: {exc})"
        ) from exc
    return lock_file


def _transition_common_dir(
    target: Path, *, deadline: float | None = None
) -> Path | None:
    current = target
    while True:
        git_metadata = current / ".git"
        state = _path_presence(git_metadata)
        if state == "unknown":
            raise WorktreePathLockUnknown(
                f"cannot inspect Git metadata while locking worktree path {target}"
            )
        if state == "present" and (git_metadata.is_file() or git_metadata.is_dir()):
            try:
                return _git_common_dir(current, deadline=deadline)
            except WorktreeSeatError as exc:
                raise WorktreePathLockUnknown(
                    f"cannot resolve Git metadata for worktree path {target}: {exc}"
                ) from exc
        parent = current.parent
        if parent == current:
            return None
        current = parent


def _try_acquire_worktree_path_lock(
    target: Path,
    dispatch_id: str,
    *,
    shared: bool,
    deadline: float | None = None,
    transition_fence_held: bool = False,
    transition_common_dir: Path | None = None,
) -> WorktreePathLock:
    """Acquire an occupancy lock while excluded from worktree replacement."""
    if transition_fence_held:
        return _try_acquire_worktree_path_lock_unfenced(
            target,
            dispatch_id,
            shared=shared,
            deadline=deadline,
            common_dir=transition_common_dir,
        )
    try:
        resolved = Path(os.path.realpath(str(target)))
    except OSError as exc:
        raise WorktreePathLockUnknown(
            f"worktree path {target} could not be resolved ({type(exc).__name__}: {exc})"
        ) from exc
    common_dir = _transition_common_dir(resolved, deadline=deadline)
    if common_dir is None:
        return _try_acquire_worktree_path_lock_unfenced(
            resolved,
            dispatch_id,
            shared=shared,
            deadline=deadline,
        )
    transition = _acquire_worktree_path_transition_fence(
        resolved,
        shared=shared,
        deadline=deadline,
        common_dir=common_dir,
    )
    try:
        return _try_acquire_worktree_path_lock_unfenced(
            resolved,
            dispatch_id,
            shared=shared,
            deadline=deadline,
            common_dir=common_dir,
        )
    finally:
        transition.close()


def _try_acquire_worktree_path_lock_unfenced(
    target: Path,
    dispatch_id: str,
    *,
    shared: bool,
    deadline: float | None = None,
    common_dir: Path | None = None,
) -> WorktreePathLock:
    """Acquire a non-blocking shared or exclusive kernel lock on ``target``.

    Failure to acquire is occupancy: ``WorktreePathLockBusy``. Failure to
    evaluate the lock at all (unreadable path, fd exhaustion) is
    ``WorktreePathLockUnknown``. Exclusive callers must inherit the returned
    lock in the worker; read-only callers retain their shared handle in the
    controller lease.
    """
    try:
        resolved = Path(os.path.realpath(str(target)))
    except OSError as exc:
        raise WorktreePathLockUnknown(
            f"worktree path {target} could not be resolved ({type(exc).__name__}: {exc})"
        ) from exc
    if not resolved.is_dir():
        raise WorktreePathLockUnknown(
            f"worktree path {resolved} is not a readable directory"
        )
    lock_path = worktree_path_lock_path(resolved)
    try:
        lock_path.parent.mkdir(parents=True, exist_ok=True)
    except OSError as exc:
        raise WorktreePathLockUnknown(
            f"cannot create occupancy lock directory {lock_path.parent} ({exc})"
        ) from exc
    try:
        registry_root = common_dir
        git_metadata = resolved / ".git"
        git_backed = git_metadata.is_file() or git_metadata.is_dir()
        if registry_root is None:
            try:
                registry_root = _git_common_dir(
                    resolved,
                    timeout=(
                        None
                        if deadline is None
                        else _deadline_timeout(deadline)
                    ),
                )
            except WorktreeSeatError as exc:
                if git_backed:
                    raise WorktreePathLockUnknown(
                        f"cannot resolve lock registration for Git worktree {resolved}: {exc}"
                    ) from exc
        # Git-backed trees use the durable lock identity discipline. Existing
        # pre-registry locks are tolerated on open and adopted after an
        # exclusive writer lock; non-Git trees have no independent registration
        # root and retain the old fail-closed safe walk.
        if registry_root is None:
            lock_fd = _open_lock_path_safely(
                lock_path,
                _lock_open_flags(),
                expected_stat=_lock_path_identity(lock_path),
            )
        else:
            lock_fd = _open_registered_lock(
                lock_path,
                _lock_open_flags(),
                registry_root=registry_root,
                allow_create=True,
                allow_unregistered=True,
                registration_deadline=deadline,
            )
    except OSError as exc:
        raise WorktreePathLockUnknown(
            f"cannot open worktree occupancy lock {lock_path}: {exc}"
        ) from exc
    lock_file = os.fdopen(lock_fd, "r+", encoding="utf-8")
    try:
        lock_mode = fcntl.LOCK_SH if shared else fcntl.LOCK_EX
        fcntl.flock(lock_file.fileno(), lock_mode | fcntl.LOCK_NB)
    except BlockingIOError as exc:
        payload = _lock_metadata(lock_file)
        occupant_id = str(payload.get("dispatch_id") or "unknown-dispatch")
        pid = payload.get("pid")
        lock_file.close()
        held = f" (kernel lock held pid={pid})" if isinstance(pid, int) else " (kernel lock held)"
        raise WorktreePathLockBusy(
            f"worktree {resolved} is already owned by non-terminal dispatch "
            f"{occupant_id}{held}; a second writer would share one filesystem "
            "tree with no merge discipline",
            occupant_id=occupant_id,
        ) from exc
    except OSError as exc:
        lock_file.close()
        raise WorktreePathLockUnknown(
            f"worktree occupancy lock of {resolved} could not be evaluated "
            f"({type(exc).__name__}: {exc})"
        ) from exc
    try:
        if registry_root is not None and not shared:
            try:
                _adopt_exclusive_lock(
                    lock_path,
                    lock_file.fileno(),
                    registry_root=registry_root,
                    deadline=deadline,
                )
            except OSError as exc:
                raise WorktreePathLockUnknown(
                    f"worktree occupancy lock identity of {resolved} could not be adopted "
                    f"({type(exc).__name__}: {exc})"
                ) from exc
        if not shared:
            os.set_inheritable(lock_file.fileno(), True)
            _write_occupant(
                lock_file, seat_name=resolved.name, dispatch_id=dispatch_id
            )
        return WorktreePathLock(
            path=resolved,
            lock_file=lock_file,
            dispatch_id=dispatch_id,
        )
    except BaseException:
        lock_file.close()
        raise


def try_acquire_worktree_path_lock(target: Path, dispatch_id: str) -> WorktreePathLock:
    """Acquire an exclusive, non-blocking kernel lock on ``target``."""
    return _try_acquire_worktree_path_lock(target, dispatch_id, shared=False)


if __name__ == "__main__":
    raise SystemExit(main())
