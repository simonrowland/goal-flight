#!/usr/bin/env python3
"""Report or run Goal Flight's single bounded-retention sweep."""
from __future__ import annotations
import argparse
from bisect import bisect_left
import contextlib
import ctypes
import datetime as dt
import errno
import gzip
import hashlib
import heapq
import io
import json
import math
import os
import re
from pathlib import Path
try:
    import resource
except ImportError:  # pragma: no cover - unavailable on native Windows
    resource = None
import shutil
import socket
import signal
import stat as stat_module
import sys
import subprocess
import tempfile
import threading
import time
from typing import Any, Callable
try:
    import fcntl
except ImportError:  # pragma: no cover - Windows cannot run the scheduled sweep
    fcntl = None
import goalflight_compat
import goalflight_cleanup_progress as cleanup_progress
import goalflight_dispatch_states
import goalflight_dispatch_paths
import goalflight_ledger
import goalflight_fs
import goalflight_subprocess
import goalflight_awake

SCHEMA = "goalflight.retention-sweep.v1"
DISPATCH_ARTIFACT_BUDGET_BYTES = 40_000_000_000
# Standalone retention callers still divide their own deadline across these
# stages; scheduled sweeps pass explicit rotating phase windows below.
_RETENTION_INVENTORY_BUDGET_FRACTION = 0.25
_RETENTION_CODEX_HOME_BUDGET_FRACTION = 0.40
_RETENTION_CANDIDATE_BUDGET_FRACTION = 0.10
_RETENTION_ARTIFACT_DELETE_BUDGET_FRACTION = 0.15
_RETENTION_HOME_INVENTORY_BUDGET_FRACTION = 0.05
_RETENTION_GROK_ARCHIVE_BUDGET_FRACTION = 0.05
# Fixed scheduled-sweep reservations total 885 s, leaving a nominal 15 s under
# the 900 s sweep budget. The homes pass may run past its reservation.
# The manual dedupe pass measured 77 s wall; a 13 s (17%) margin gives it 90 s.
# Of the last 50 sweeps, 10 had positive GC timings from 113.2 to 286.0 s;
# 0.0 s means no GC work that sweep, not zero demand. The 120 s GC/remint
# slice gives 6.8 s beyond the shortest positive run while keeping GC bounded.
# Codex homes reserve 300 s first and continue past that reservation until the
# pass completes; they hold the measured 17.2 GiB reclaim. Scratch census gets
# 15 s. A complete artifact scan of the real roots (including the 74k-entry
# dispatch directory)
# measured 34.3 s wall / 15.8 s CPU; 50 s leaves 15.7 s above that run. The
# earlier loaded scan measured 35.8 s, leaving 14.2 s at the same slice.
# Scratch eligibility gets 70 s (measured pass: 61.6 s); candidate selection
# gets 55 s (44.6 s), then a separate 50 s deletion window. The latest four
# deletion runs took 31.0-43.1 s, leaving 6.9-19.0 s at that slice. Ledger
# setup gets 15 s. Home sizing
# and Grok archiving get 20 s and 10 s because they do not gate already verified
# deletions. Read-only cleanup gets 90 s, then dedupe gets 90 s before the final
# 120 s GC/remint phase.
# budgets are soft at these points: scripts/goalflight_reap_dispatch_homes.py:1886
# (_lock_users), :2507 (copyfileobj), :4886 and :4888 (rmtree), and
# scripts/goalflight_dispatch.py:17429 (fixed 2 s process snapshot).
_SWEEP_RETENTION_PHASE_BUDGET_SECONDS = {
    "ledger_setup": 15.0,
    "home": 300.0,
    "scratch_scan": 15.0,
    "scratch_retention": 70.0,
    "artifact_scan": 50.0,
    "candidate_selection": 55.0,
    "deletion": 50.0,
    "home_inventory": 20.0,
    "grok_archive": 10.0,
}
_SWEEP_READ_ONLY_SLICE_SECONDS = 90.0
_SWEEP_DEDUPE_SLICE_SECONDS = 90.0
_SWEEP_GC_REMINT_SLICE_SECONDS = 120.0
DISPATCH_ARTIFACT_MINIMUM_AGE = dt.timedelta(hours=24)
# Scratch is temp output; a resume after 6 h keeps its session but must recreate any scratch clone.
DISPATCH_SCRATCH_MINIMUM_AGE = dt.timedelta(hours=6)
# The default scratch age is governed by the idle floor below; low-space cleanup
# keeps its existing shorter floor.
DISPATCH_GC_SCRATCH_DAYS = 0
DISPATCH_GC_TAIL_DAYS = 1
DISPATCH_GC_PIN_FILE = ".dispatch-gc-pins"
DISPATCH_SCRATCH_LOW_SPACE_MINIMUM_AGE = dt.timedelta(hours=1)
# Owner decision (2026-11-14): retention starts reclaiming below 50 GB; the
# dispatcher's separate pause floor is 10 GB (goalflight_dispatch_limits.py).
DISPATCH_RETENTION_FREE_SPACE_FLOOR_BYTES = 50_000_000_000
DISPATCH_SCRATCH_FREE_SPACE_FLOOR_BYTES = DISPATCH_RETENTION_FREE_SPACE_FLOOR_BYTES
DISPATCH_HOME_RECLAIM_RECOVERY_MARGIN_BYTES = 2_000_000_000
DISPATCH_SCRATCH_SIZE_WARNING_BYTES = 5_000_000_000
DISPATCH_SCRATCH_WALK_MAX_ENTRIES = 100_000
DISPATCH_SCRATCH_WALK_TIMEOUT_SECONDS = 30.0
_DISPATCH_SCRATCH_IDENTITY_PROBE_TIMEOUT_SECONDS = 30.0
_PROJECT_ROOT_GIT_TIMEOUT_SECONDS = 30.0
_SWEEP_IDENTITY_TIMEOUT_SECONDS = 30.0
_LEGACY_SCRATCH_LSOF_TIMEOUT_SECONDS = 60.0
_LSOF_NON_FILE_TYPES = {
    "IPv4", "IPv6", "unix", "systm", "sock", "rte", "ndrv", "key",
    "ppp", "vsock", "vsockp", "PIPE", "KQUEUE", "NPOLICY", "FSEVENTS",
    "PSXSHM", "PSXSEM", "ATALK", "CHAN", "NEXUS",
}
_DISPATCH_SCRATCH_DELETE_BATCH_SIZE = 32
_CODEX_HOME_CENSUS_BATCH_SIZE = 8
_CODEX_HOME_CHECK_TIMEOUT_SECONDS = 30.0
_HOME_RETENTION_SLOW_SECONDS = 60.0
_HOME_RETENTION_STALL_SECONDS = 120.0
_CODEX_HOME_EPERM_REPROBE_ATTEMPTS = 3
_CODEX_HOME_EPERM_REPROBE_DELAY_SECONDS = 0.25
_DISPATCH_SCRATCH_LSOF_MAX_AGE_SECONDS = 20.0
TRACE_RETENTION_DAYS = 30
SWEEP_INTERVAL_S = 60 * 60
_SWEEP_TIMEOUT_SECONDS = 15 * 60
_SWEEP_CWD_SNAPSHOT_MAX_AGE_SECONDS = 30.0
# Owner 2026-12-11: six awake hours. Ages are awake time (goalflight_awake), so sleep does not count.
CODEX_HOME_RETENTION_WINDOW = dt.timedelta(hours=6)
# Premise: a forward wall-clock step after boot moves the reported boot epoch
# later; the margin (seconds) must exceed a plausible step's size. Choose 3600
# seconds, keeping near-boot activity while Dec 1 orphans many hours older pass.
# Dec 1 homes touched in the preceding hour use the seven-day rule, which fails safe.
CODEX_HOME_BOOT_CLOCK_STEP_MARGIN = dt.timedelta(hours=1)
# Scratch keeps resumable failure output; home retention uses terminal vocabulary.
_SCRATCH_FINISHED_STATES = frozenset({
    "complete", "failed", "failed_worktree", "superseded",
    "prelaunch_failed", "error", "withdrawn", "inconclusive_no_final",
})
GROK_SESSION_MINIMUM_IDLE = dt.timedelta(days=7)
IdentityProbe = Callable[[dict[str, Any]], tuple[bool, str]]
_DEAD_REASONS = {"dead", "pid_reused", "pid_reused_start_token"}
_KNOWN_NONTERMINAL_STATES = (
    goalflight_dispatch_states.RUNNING_STATES
    | goalflight_dispatch_states.ATTENTION_STATES
    | goalflight_dispatch_states.SALVAGE_NEEDED_STATES
    | set(goalflight_dispatch_states.DISPATCH_STATE_ALIASES)
    | set(goalflight_dispatch_states.DISPATCH_STATE_ALIASES.values())
    | {"claimed", "launched", goalflight_dispatch_states.WORKER_STALLED_CANDIDATE_STATE}
)


class _TreeWalkLimitExceeded(Exception):
    def __init__(self, reason: str) -> None:
        self.reason = reason


def _deadline_reached(deadline: float | None) -> bool:
    return deadline is not None and time.monotonic() >= deadline
_DISPATCH_FILES = (
    (".watcher.log", "log"),
    (".caffeinate.log", "log"), (".prompt.md", "prompt"),
    (".prompt", "prompt"), (".tail", "tail"), (".log", "log"),
)
_RECORDED_PATH_FIELDS = (
    ("stdout_path", "tail"), ("stderr_path", "log"), ("tail_path", "tail"),
    ("prompt_path", "prompt"),
    ("watcher_log", "log"), ("log_path", "log"),
)
_darwin_priority_warning_logged = False

def default_homes_dir() -> Path:
    return Path(os.environ.get("GOALFLIGHT_CODEX_STATE_DIR", "~/.goal-flight")).expanduser().resolve(strict=False) / "dispatch-homes"


def _private_owned_directory(path: Path) -> bool:
    try:
        info = path.lstat()
    except OSError:
        return False
    return (
        stat_module.S_ISDIR(info.st_mode)
        and info.st_uid == os.getuid()
        and stat_module.S_IMODE(info.st_mode) == 0o700
    )


def _private_codex_homes_root(homes_dir: Path) -> bool:
    return _private_owned_directory(homes_dir.parent) and _private_owned_directory(homes_dir)


def _private_codex_home(homes_dir: Path, home: Path) -> bool:
    if not _private_codex_homes_root(homes_dir):
        return False
    try:
        info = home.lstat()
        if stat_module.S_ISLNK(info.st_mode):
            target = _codex_home_target(home)
            if target is None:
                return False
            info = target.stat()
    except OSError:
        return False
    return (
        stat_module.S_ISDIR(info.st_mode)
        and info.st_uid == os.getuid()
        and stat_module.S_IMODE(info.st_mode) == 0o700
    )


def periodic_dispatch_gc_enabled() -> bool:
    import goalflight_agent_limits

    return goalflight_agent_limits.load_local_overrides().get("dispatch_gc_enabled") is True


def _allocated_inode_bytes(
    stat_result: os.stat_result, seen_inodes: set[tuple[int, int]],
) -> int:
    inode = (stat_result.st_dev, stat_result.st_ino)
    if inode in seen_inodes:
        return 0
    seen_inodes.add(inode)
    # st_blocks is measured in 512-byte units on macOS and Linux. It reports
    # allocated space; st_size is logical length and overstates sparse files.
    return (
        stat_result.st_blocks * 512
        if hasattr(stat_result, "st_blocks")
        else stat_result.st_size
    )


def _legacy_claude_scratch_dir() -> Path:
    return Path("/private/tmp") / f"claude-{os.getuid()}"


def allocated_tree_bytes(
    root: Path, *, walked_files: list[int] | None = None,
    newest_mtime: list[float] | None = None,
    max_entries: int | None = None, timeout_seconds: float | None = None,
    deadline: float | None = None,
) -> int:
    """Count filesystem allocation without following symlinks.

    An entry below ``root`` that disappears during the walk holds no allocation,
    so it is skipped; live workers churn temp files in their scratch dirs. A
    missing ``root`` and every other error still raise; the caller then keeps
    that one artifact and leaves it out of the budget total. When supplied,
    ``newest_mtime`` is updated with the newest lstat mtime seen in the same walk.
    """
    total, stack = 0, [root]
    seen_inodes: set[tuple[int, int]] = set()
    scheduled_entries = 1
    timeout_deadline = None if timeout_seconds is None else time.monotonic() + timeout_seconds
    if timeout_deadline is not None:
        deadline = min(deadline, timeout_deadline) if deadline is not None else timeout_deadline
    while stack:
        if deadline is not None and time.monotonic() >= deadline:
            raise _TreeWalkLimitExceeded("walk_timeout")
        path = stack.pop()
        try:
            stat_result = path.lstat()
        except (FileNotFoundError, NotADirectoryError):
            if path is root:
                raise
            continue
        if deadline is not None and time.monotonic() >= deadline:
            raise _TreeWalkLimitExceeded("walk_timeout")
        if newest_mtime is not None:
            if newest_mtime:
                newest_mtime[0] = max(newest_mtime[0], stat_result.st_mtime)
            else:
                newest_mtime.append(stat_result.st_mtime)
        if walked_files is not None:
            if not stat_module.S_ISDIR(stat_result.st_mode):
                walked_files[0] += 1
        total += _allocated_inode_bytes(stat_result, seen_inodes)
        if stat_module.S_ISDIR(stat_result.st_mode) and not stat_module.S_ISLNK(stat_result.st_mode):
            try:
                with os.scandir(path) as entries:
                    for entry in entries:
                        if deadline is not None and time.monotonic() >= deadline:
                            raise _TreeWalkLimitExceeded("walk_timeout")
                        if max_entries is not None and scheduled_entries >= max_entries:
                            raise _TreeWalkLimitExceeded("walk_entry_limit")
                        stack.append(Path(entry.path))
                        scheduled_entries += 1
            except (FileNotFoundError, NotADirectoryError):
                if path is root:
                    raise
    return total

def _parse_ended_at(record: dict[str, Any]) -> dt.datetime | None:
    try:
        value = goalflight_ledger.parse_utc(record.get("ended_at"))
        return None if value is None else value.replace(tzinfo=dt.timezone.utc) if value.tzinfo is None else value.astimezone(dt.timezone.utc)
    except (OverflowError, TypeError, ValueError):
        return None

def _records_from_directory(
    ledger_dir: Path, *, dispatch_ids: set[str] | None = None,
    record_names: set[str] | None = None,
    unreadable_record_times: dict[str, float | None] | None = None,
    deadline: float | None = None,
) -> list[dict[str, Any]]:
    records = []
    try:
        if dispatch_ids is None and record_names is None:
            paths = ledger_dir.glob("*.json")
        else:
            names = set(record_names or ())
            if dispatch_ids is not None:
                names.update(f"{goalflight_compat.safe_dispatch_filename(item)}.json" for item in dispatch_ids)
            paths = (ledger_dir / name for name in names)
        for path in paths:
            cleanup_progress.advance()
            if deadline is not None and time.monotonic() >= deadline:
                break
            try:
                record = json.loads(path.read_text(encoding="utf-8"))
            except (OSError, UnicodeDecodeError, json.JSONDecodeError):
                if unreadable_record_times is not None:
                    try:
                        info = path.lstat()
                        unreadable_record_times[path.name] = getattr(
                            info, "st_birthtime", info.st_ctime,
                        )
                    except OSError:
                        unreadable_record_times[path.name] = None
                continue
            if (
                isinstance(record, dict)
                and isinstance(record.get("dispatch_id"), str)
                and record.get("dispatch_id")
                and path.name == f"{goalflight_compat.safe_dispatch_filename(record['dispatch_id'])}.json"
            ):
                records.append(record)
            else:
                if unreadable_record_times is not None:
                    try:
                        info = path.lstat()
                        unreadable_record_times[path.name] = getattr(
                            info, "st_birthtime", info.st_ctime,
                        )
                    except OSError:
                        unreadable_record_times[path.name] = None
    except OSError:
        pass
    return records


def _diagnose_unloaded_live_rows(
    ledger_dir: Path, names: set[str], records: list[dict[str, Any]],
    *, deadline: float | None = None,
) -> dict[str, list[str]]:
    loaded_names = {
        f"{goalflight_compat.safe_dispatch_filename(str(row.get('dispatch_id') or ''))}.json"
        for row in records
    }
    known_ids = {str(row.get("dispatch_id") or "") for row in records}
    diagnostics: dict[str, list[str]] = {}
    for name in names - loaded_names:
        if _deadline_reached(deadline):
            break
        path = ledger_dir / name
        try:
            row = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, UnicodeError, json.JSONDecodeError):
            category = "unreadable_rows"
        else:
            dispatch_id = row.get("dispatch_id") if isinstance(row, dict) else None
            if not isinstance(row, dict):
                category = "non_object_rows"
            elif not isinstance(dispatch_id, str) or not dispatch_id:
                category = "blank_dispatch_id_rows"
            elif dispatch_id in known_ids:
                category = "duplicate_id_rows"
                diagnostics.setdefault(category, []).append(str(
                    ledger_dir / f"{goalflight_compat.safe_dispatch_filename(dispatch_id)}.json"
                ))
            else:
                category = "dispatch_id_filename_mismatch_rows"
        diagnostics.setdefault(category, []).append(str(path))
    for category, paths in diagnostics.items():
        diagnostics[category] = sorted(set(paths))
    return diagnostics

def _legacy_owner_matches(
    name: str, by_id: dict[str, dict[str, Any]], unknown_record_names: set[str],
) -> tuple[list[str], bool]:
    matches = [
        dispatch_id for dispatch_id in by_id
        if name == dispatch_id or name.endswith("-" + dispatch_id)
    ]
    transformed_names = {record_name[:-5] for record_name in unknown_record_names}
    name_suffixes = {name, *(name[index + 1:] for index, char in enumerate(name) if char == "-")}
    unknown = any(
        goalflight_compat.safe_dispatch_filename(suffix) in transformed_names
        for suffix in name_suffixes
    )
    return matches, unknown

def _unknown_record_names(record_names: set[str], records: list[dict[str, Any]]) -> set[str]:
    readable_names = {
        f"{goalflight_compat.safe_dispatch_filename(record['dispatch_id'])}.json"
        for record in records
    }
    return {name for name in record_names if name.endswith(".json")} - readable_names

def _identity_inactive(record: dict[str, Any], probe: IdentityProbe) -> tuple[bool, str]:
    worker_record = dict(record)
    # A live controller or claimant does not prove that this dispatch's worker
    # is alive. identity_matches has generic fallbacks for those identities;
    # retention must compare only the recorded worker PID and start token.
    worker_record.update(
        claimant_pid=None,
        claimant_identity=None,
        controller_pid=None,
        controller_identity=None,
    )
    try:
        live, reason = probe(worker_record)
    except Exception:
        return False, "liveness_check_error"
    reason = str(reason).strip().lower()
    if reason in {"no_pid", "identity_indeterminate"}:
        return False, "liveness_indeterminate"
    if not live and (reason in _DEAD_REASONS or reason.startswith("pid_reused_")):
        return True, reason
    return False, "live_worker" if live else "liveness_indeterminate"


def _missing_record_age_elapsed(
    activity: float, age: float, fallback_age: float, *,
    newest_mtime: float | None,
    clock_sample: Callable[[], tuple[float | None, float | None]],
    defer_without_mtime: bool = False,
) -> tuple[bool, float | None, bool]:
    if age >= fallback_age:
        return True, None, False
    if newest_mtime is None and not defer_without_mtime:
        return False, None, False
    boot_time, awake_uptime = clock_sample()
    if boot_time is None or awake_uptime is None:
        return False, None, False
    boot_bound_activity = (
        max(activity, newest_mtime) if newest_mtime is not None else activity
    )
    if (
        boot_bound_activity >= boot_time - CODEX_HOME_BOOT_CLOCK_STEP_MARGIN.total_seconds()
        or awake_uptime < CODEX_HOME_RETENTION_WINDOW.total_seconds()
    ):
        return False, None, False
    if newest_mtime is None:
        return False, awake_uptime, True
    return True, awake_uptime, False


def _codex_home_newest_mtime(snapshot: dict[str, Any] | None) -> float | None:
    value = snapshot.get("newest_mtime") if isinstance(snapshot, dict) else None
    if (
        isinstance(value, bool) or not isinstance(value, (int, float))
        or not math.isfinite(value)
    ):
        return None
    return float(value)


def _codex_home_awake_identity(home: Path, snapshot: dict[str, Any]) -> dict[str, int] | None:
    try:
        home_info = home.lstat()
        target_identity: tuple[int, int] | None = None
        if stat_module.S_ISLNK(home_info.st_mode):
            target = home.resolve(strict=True)
            snapshot_root = Path(snapshot["root"]).resolve(strict=True)
            fingerprint = snapshot.get("fingerprints", {}).get(
                Path(snapshot["root"]).name,
            )
            target_info = target.stat()
            if (
                target != snapshot_root
                or not isinstance(fingerprint, (tuple, list))
                or len(fingerprint) < 2
                or (target_info.st_dev, target_info.st_ino)
                != (fingerprint[0], fingerprint[1])
            ):
                return None
            target_identity = (fingerprint[0], fingerprint[1])
        newest_mtime_ns = snapshot.get("newest_mtime_ns")
        if not isinstance(newest_mtime_ns, int) or isinstance(newest_mtime_ns, bool):
            fingerprints = snapshot.get("fingerprints")
            if not isinstance(fingerprints, dict) or not fingerprints:
                return None
            newest_mtime_ns = max(
                signature[5]
                for signature in fingerprints.values()
                if isinstance(signature, (tuple, list))
                and len(signature) > 5
                and isinstance(signature[5], int)
                and not isinstance(signature[5], bool)
            )
    except (OSError, RuntimeError, TypeError, ValueError):
        return None
    if (
        isinstance(home_info.st_dev, bool) or not isinstance(home_info.st_dev, int)
        or home_info.st_dev < 0
        or isinstance(home_info.st_ino, bool) or not isinstance(home_info.st_ino, int)
        or home_info.st_ino < 0
    ):
        return None
    identity = {
        "st_dev": home_info.st_dev,
        "st_ino": home_info.st_ino,
        "newest_mtime_ns": newest_mtime_ns,
    }
    if target_identity is not None:
        identity.update({
            "target_st_dev": target_identity[0],
            "target_st_ino": target_identity[1],
        })
    return identity


def _update_codex_home_awake_age(
    home: Path, dispatch_id: str, snapshot: dict[str, Any],
    finished_home_key: str | None,
    awake_age_by_home: dict[str, float | None],
    awake_age_identity_by_home: dict[str, dict[str, int]],
) -> str | None:
    identity = _codex_home_awake_identity(home, snapshot)
    if identity is None:
        return "unreadable"
    if (
        awake_age_identity_by_home.get(dispatch_id) != identity
        or dispatch_id not in awake_age_by_home
    ):
        ages = goalflight_awake.sweep_home_awake_ages(
            {dispatch_id: finished_home_key}
            if finished_home_key is not None else {},
            {dispatch_id}, namespace="dispatch-homes",
            home_identities={dispatch_id: identity},
            preserve_unlisted=True,
        )
        awake_age = ages.get(dispatch_id)
        awake_age_by_home[dispatch_id] = awake_age
        awake_age_identity_by_home[dispatch_id] = identity
        if dispatch_id in ages and awake_age is None:
            return "awake_age_unknown"
    return None


def _codex_home_finished_key(
    dispatch_id: str, by_id: dict[str, dict[str, Any]],
    children: dict[str, set[str]], blocked_ids: set[str] | None = None,
) -> str | None:
    chain_ids = _resume_chain_ids(dispatch_id, by_id, children)
    if (
        not chain_ids or (blocked_ids and chain_ids & blocked_ids)
        or any(
            member not in by_id
            or not _codex_home_state_is_finished(by_id[member].get("state"))
            for member in chain_ids
        )
    ):
        return None
    leaves = sorted(
        member for member in chain_ids
        if not (children.get(member, set()) & chain_ids)
    )
    terminal_ends = {member: _parse_ended_at(by_id[member]) for member in leaves}
    if not leaves or any(ended_at is None for ended_at in terminal_ends.values()):
        return None
    return json.dumps(
        [
            [member, terminal_ends[member].isoformat(timespec="microseconds")]
            for member in leaves
        ],
        separators=(",", ":"),
    )


def _identity_snapshot_probe(
    records: list[dict[str, Any]],
    probe: IdentityProbe,
    *,
    deadline: float | None = None,
) -> IdentityProbe:
    if probe is not goalflight_ledger.identity_matches:
        return probe
    pids = {
        int(pid)
        for record in records
        if (pid := (
            record.get("worker_pid")
            or record.get("claimant_pid")
            or record.get("controller_pid")
        ))
        and str(pid).isdigit()
    }
    identities = goalflight_ledger._process_identity_snapshot(
        sorted(pids), deadline=deadline,
    )

    def probe_snapshot(record: dict[str, Any]) -> tuple[bool, str]:
        pid = (
            record.get("worker_pid")
            or record.get("claimant_pid")
            or record.get("controller_pid")
        )
        if not pid:
            return probe(record)
        try:
            current = identities[int(pid)]
        except (KeyError, TypeError, ValueError):
            if deadline is not None and record.get("_sidecar_identity_direct_probe"):
                return goalflight_ledger._identity_matches_before_deadline(
                    record, deadline,
                )
            if deadline is not None:
                return False, "identity_indeterminate"
            return probe(record)
        return goalflight_ledger.identity_matches(
            record, current_identity=current,
        )

    return probe_snapshot


def _sweep_identity_snapshot_probe(
    records: list[dict[str, Any]], probe: IdentityProbe,
    *, deadline: float | None = None,
) -> IdentityProbe:
    return _identity_snapshot_probe(
        records, probe,
        deadline=(
            deadline if deadline is not None
            else time.monotonic() + _SWEEP_IDENTITY_TIMEOUT_SECONDS
        ),
    )

def _evaluate_record(
    record: dict[str, Any], *, now: dt.datetime, probe: IdentityProbe,
    active_resume_child: bool = False, probe_nonterminal: bool = True,
) -> dict[str, Any]:
    dispatch_id, state = str(record.get("dispatch_id") or ""), record.get("state")
    result: dict[str, Any] = {"dispatch_id": dispatch_id, "state": state}
    if (
        not goalflight_dispatch_states.is_terminal_state(state)
        and not probe_nonterminal
    ):
        return {
            **result, "liveness": "liveness_not_checked",
            "eligible": False, "reason": "non_terminal",
        }
    if record.get("hostname") != socket.gethostname():
        inactive, reason = False, "hostname_unknown"
    else:
        inactive, reason = _identity_inactive(record, probe)
    result["liveness"] = reason
    if not goalflight_dispatch_states.is_terminal_state(state):
        return {**result, "eligible": False, "reason": "non_terminal"}
    if active_resume_child:
        return {**result, "eligible": False, "reason": "active_resume_child"}
    if not inactive:
        return {**result, "eligible": False, "reason": reason}
    ended_at = _parse_ended_at(record)
    if ended_at is None:
        return {**result, "eligible": False, "reason": "missing_or_invalid_ended_at"}
    age = now - ended_at
    if age < DISPATCH_ARTIFACT_MINIMUM_AGE:
        return {**result, "eligible": False, "reason": "inside_minimum_age", "age_seconds": age.total_seconds(), "ended_at": ended_at}
    return {**result, "eligible": True, "reason": "terminal_past_minimum_age", "age_seconds": age.total_seconds(), "ended_at": ended_at}

def _canonical_home_id(value: str | bytes) -> str:
    """Use filesystem-decoded text for both ledger ids and home names."""
    return os.fsdecode(value if isinstance(value, bytes) else os.fsencode(value))


def _codex_home_quarantine_original_id(name: str) -> str | None:
    if not name.startswith(".reaping-"):
        return None
    parts = name[len(".reaping-"):].rsplit("-", 2)
    if len(parts) != 3 or not parts[0]:
        return None
    return _canonical_home_id(parts[0])


def _relationships(records: list[dict[str, Any]]) -> tuple[dict[str, dict[str, Any]], dict[str, set[str]]]:
    by_id = {
        _canonical_home_id(row["dispatch_id"]): row
        for row in records if isinstance(row.get("dispatch_id"), (str, bytes))
    }
    children: dict[str, set[str]] = {}
    for child_id, record in by_id.items():
        for parent in (record.get("parent_dispatch_id"), record.get("codex_home_owner_dispatch_id")):
            if isinstance(parent, (str, bytes)) and parent:
                parent_id = _canonical_home_id(parent)
                if parent_id != child_id:
                    children.setdefault(parent_id, set()).add(child_id)
    return by_id, children

def _complete_record_inventory(
    ledger_dir: Path, *, deadline: float | None = None,
    include_archived: bool = False,
) -> tuple[list[dict[str, Any]], dict[str, dict[str, Any]], dict[str, set[str]], int] | None:
    if deadline is not None and time.monotonic() >= deadline:
        return None
    try:
        before = ledger_dir.stat().st_mtime_ns
        record_names = {name for name in os.listdir(ledger_dir) if name.endswith(".json")}
    except OSError:
        return None
    live_records = _records_from_directory(
        ledger_dir, record_names=record_names, deadline=deadline,
    )
    try:
        if ledger_dir.stat().st_mtime_ns != before:
            return None
    except OSError:
        return None
    if not _records_complete_for_names(live_records, record_names):
        return None
    records = live_records
    if include_archived:
        try:
            archived_records = goalflight_ledger._read_archived_records()
        except OSError:
            return None
        if any(goalflight_ledger.record_is_unreadable(row) for row in archived_records):
            return None
        records = [*archived_records, *live_records]
    by_id, children = _relationships(records)
    if len(by_id) != len(records):
        return None
    return records, by_id, children, before


def _archived_home_record_state(
    live_records: list[dict[str, Any]], *, live_ledger_dir: Path | None = None,
) -> tuple[list[dict[str, Any]], set[str], dict[str, int], list[str], bool]:
    """Load archive rows while localizing malformed rows to their home id."""
    try:
        archived = goalflight_ledger._read_archived_records(include_source_path=True)
    except OSError as exc:
        return [], set(), {"archive_scan_errors": 1}, [str(exc)], True
    counts: dict[str, int] = {}
    blocked: set[str] = set()
    readable: list[dict[str, Any]] = []
    diagnostics: dict[str, int] = {}
    problem_paths: set[str] = set()
    for row in archived:
        dispatch_id = str(row.get("dispatch_id") or "")
        if goalflight_ledger.record_is_unreadable(row) or not dispatch_id:
            reason = (
                f"unreadable_{row.get('archive_error', 'files')}"
                if goalflight_ledger.record_is_unreadable(row)
                else "blank_dispatch_id_rows"
            )
            diagnostics[reason] = diagnostics.get(reason, 0) + 1
            path = row.get("path") or row.get("_archive_path")
            if dispatch_id:
                blocked.add(dispatch_id)
                blocked.add(goalflight_compat.safe_dispatch_filename(dispatch_id))
            if isinstance(path, str):
                blocked.add(Path(path).stem)
            if isinstance(path, str):
                problem_paths.add(path)
            continue
        counts[dispatch_id] = counts.get(dispatch_id, 0) + 1
        readable.append(row)
    for dispatch_id, count in counts.items():
        if count > 1 or any(
            str(row.get("dispatch_id") or "") == dispatch_id
            for row in live_records
        ):
            blocked.add(dispatch_id)
            diagnostics["duplicate_id_rows"] = diagnostics.get("duplicate_id_rows", 0) + count
            problem_paths.update(
                str(row.get("_archive_path") or row.get("path") or dispatch_id)
                for row in archived if str(row.get("dispatch_id") or "") == dispatch_id
            )
            if live_ledger_dir is not None and any(
                str(row.get("dispatch_id") or "") == dispatch_id for row in live_records
            ):
                problem_paths.add(str(
                    live_ledger_dir
                    / f"{goalflight_compat.safe_dispatch_filename(dispatch_id)}.json"
                ))
    return readable, blocked, diagnostics, sorted(problem_paths), False

def _records_complete_for_names(
    records: list[dict[str, Any]], names: set[str],
) -> bool:
    if any(goalflight_ledger.record_is_unreadable(record) for record in records):
        return False
    loaded = {
        f"{goalflight_compat.safe_dispatch_filename(str(record.get('dispatch_id') or ''))}.json"
        for record in records
    }
    return loaded == names


def _reconcile_codex_home_records(
    *, ledger_dir: Path, records: list[dict[str, Any]],
    records_complete: bool, now: dt.datetime, delete: bool,
) -> tuple[list[dict[str, Any]], bool, dict[str, Any]]:
    """Use dispatch's normal abandonment proof before home classification."""
    import goalflight_dispatch

    summary: dict[str, Any] = {
        "mode": "automatic" if delete else "dry-run",
        "closed": 0, "would_close": 0, "kept": 0,
    }
    if not records_complete:
        summary["skipped_reason"] = "ledger_inventory_incomplete"
        return records, records_complete, summary
    if not any(
        not goalflight_dispatch._dispatch_record_is_terminal(record)
        for record in records
    ):
        return records, records_complete, summary
    try:
        configured_ledger = goalflight_ledger.runs_dir(create=False).resolve()
        if ledger_dir.resolve() != configured_ledger:
            summary["skipped_reason"] = "ledger_path_mismatch"
            return records, records_complete, summary
        result = goalflight_dispatch.reconcile_abandoned_dispatches(
            dry_run=not delete, now=now,
        )
    except Exception as exc:
        summary["error"] = f"{type(exc).__name__}: {exc}"
        return records, records_complete, summary

    for key in ("closed", "would_close", "kept"):
        value = result.get(key)
        if isinstance(value, int) and not isinstance(value, bool):
            summary[key] = value
    if result.get("error"):
        summary["error"] = str(result["error"])
    if delete and summary["closed"]:
        try:
            names = {name for name in os.listdir(ledger_dir) if name.endswith(".json")}
            refreshed = _records_from_directory(ledger_dir, record_names=names)
            complete = _records_complete_for_names(refreshed, names)
            if not complete:
                summary["error"] = "ledger_inventory_changed_after_reconciliation"
                return refreshed, False, summary
            return refreshed, True, summary
        except OSError as exc:
            summary["error"] = f"{type(exc).__name__}: {exc}"
            return records, False, summary

    if not delete and summary["would_close"]:
        by_id, _children = _relationships(records)
        projected = {
            str(entry.get("dispatch_id") or ""): entry
            for entry in result.get("entries", [])
            if isinstance(entry, dict)
            and entry.get("action") == "would_close"
            and isinstance(entry.get("closed_state"), str)
            and goalflight_dispatch_states.is_terminal_state(entry["closed_state"])
        }
        projected_terminal_at = now
        if projected_terminal_at.tzinfo is None:
            projected_terminal_at = projected_terminal_at.replace(
                tzinfo=dt.timezone.utc,
            )
        projected_terminal_at = projected_terminal_at.astimezone(dt.timezone.utc)
        for dispatch_id, entry in projected.items():
            record = by_id.get(_canonical_home_id(dispatch_id))
            if record is None:
                continue
            ended_at = goalflight_ledger.preserve_first_terminal_time(
                record,
                projected_terminal_at.isoformat().replace("+00:00", "Z"),
            )
            record.update(
                state=entry["closed_state"],
                terminal_state=entry["closed_state"],
                ended_at=ended_at,
                worker_still_alive=False,
            )
        summary["projected_would_close"] = len(projected)
    return records, records_complete, summary

def _merge_records(
    base: list[dict[str, Any]], updates: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    merged = {_canonical_home_id(record["dispatch_id"]): record for record in base}
    merged.update({_canonical_home_id(record["dispatch_id"]): record for record in updates})
    return list(merged.values())

def _nonterminal_codex_home_ids(records: list[dict[str, Any]]) -> set[str]:
    by_id, _children = _relationships(records)
    used: set[str] = set()
    for record in records:
        if _codex_home_state_is_finished(record.get("state")):
            continue
        references = [
            record.get("codex_home_owner_dispatch_id"),
            record.get("parent_dispatch_id"),
            record.get("requeued_from"),
        ]
        raw_home = record.get("codex_home")
        if isinstance(raw_home, str) and raw_home:
            references.append(Path(raw_home).expanduser().name)
        seen: set[str] = set()
        while references:
            reference = references.pop()
            if not isinstance(reference, (str, bytes)) or not reference:
                continue
            reference_id = _canonical_home_id(reference)
            if reference_id in seen:
                continue
            seen.add(reference_id)
            used.add(reference_id)
            ancestor = by_id.get(reference_id)
            if ancestor is None:
                continue
            references.extend((
                ancestor.get("codex_home_owner_dispatch_id"),
                ancestor.get("parent_dispatch_id"),
                ancestor.get("requeued_from"),
            ))
            ancestor_home = ancestor.get("codex_home")
            if isinstance(ancestor_home, str) and ancestor_home:
                references.append(Path(ancestor_home).expanduser().name)
    return used


def _pending_codex_home_resume_ids() -> set[str] | None:
    """Read the launcher's queue, including claims not yet mirrored to the ledger."""
    import goalflight_dispatch

    references: set[str] = set()
    try:
        paths = goalflight_dispatch._queue_dir_listing(
            goalflight_dispatch_paths.dispatch_queue_dir(),
        )
        for path in paths:
            if not (
                path.name.endswith(".json")
                or (".json.claimed-" in path.name and not path.name.endswith(".failed"))
            ):
                continue
            entry = json.loads(path.read_text(encoding="utf-8"))
            if not isinstance(entry, dict):
                return None
            request = entry.get("request", {})
            argv = entry.get("dispatch_argv", [])
            if not isinstance(request, dict) or not isinstance(argv, list) or any(
                not isinstance(arg, str) for arg in argv
            ):
                return None
            for row in (entry, request):
                if "dispatch_id" in row and not isinstance(row["dispatch_id"], str):
                    return None
                for field in (
                    "dispatch_id", "parent_dispatch_id", "codex_home_owner_dispatch_id", "requeued_from",
                ):
                    value = row.get(field)
                    if value is not None and not isinstance(value, str):
                        return None
                    if value:
                        references.add(_canonical_home_id(value))
            for option in ("--parent-dispatch-id", "--codex-home-owner-dispatch-id"):
                value = goalflight_dispatch._option_value_before_worker_remainder(
                    argv, option, last=True,
                )
                if value:
                    references.add(_canonical_home_id(value))
    except (OSError, UnicodeError, ValueError):
        return None
    return references


def _codex_home_state_is_finished(state: object) -> bool:
    return goalflight_dispatch_states.is_terminal_state(state) or (
        isinstance(state, str) and state.startswith("stale_")
    )


_HARVEST_DECISIONS_LIMIT = 8 * 1024 * 1024


def _read_codex_home_harvest_decisions() -> dict[str, Any]:
    try:
        flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)
        with os.fdopen(os.open(Path.home() / ".goal-flight/harvest-decisions.jsonl", flags), "rb") as source:
            before = os.fstat(source.fileno())
            if not stat_module.S_ISREG(before.st_mode) or before.st_uid != os.getuid() or before.st_size > _HARVEST_DECISIONS_LIMIT: return {"ok": False, "rows": {}}
            data = source.read(_HARVEST_DECISIONS_LIMIT + 1)
        if len(data) != before.st_size: return {"ok": False, "rows": {}}
    except OSError:
        return {"ok": False, "rows": {}}
    rows: dict[str, list[tuple[bytes, dict[str, Any]]]] = {}
    # A torn or malformed line could be anyone's newer answer, so it keeps every flagged home.
    if data and not data.endswith(b"\n"): return {"ok": False, "rows": {}}
    for raw in data.splitlines(keepends=True):
        try: value = json.loads(raw)
        except (UnicodeError, ValueError): value = None
        if not isinstance(value, dict) or not isinstance(value.get("dispatch_id"), str): return {"ok": False, "rows": {}}
        rows.setdefault(value["dispatch_id"], []).append((raw, value))
    return {"ok": True, "rows": rows}


def _codex_home_harvest_decision(chain_ids, by_id, decisions, now):
    if any(member not in by_id for member in chain_ids): return None
    flagged = sorted(member for member in chain_ids if _scratch_chain_unharvested({member}, by_id))
    if not flagged: return {"lifted": False, "signature": (), "decisions": []}
    if not decisions or not decisions.get("ok"): return None
    now = now.replace(tzinfo=dt.timezone.utc) if now.tzinfo is None else now.astimezone(dt.timezone.utc)
    # Sibling resumes share the home too, so an answer must be newer than every row of the chain.
    ended = [_parse_ended_at(by_id[member]) for member in chain_ids]
    if any(end is None for end in ended): return None
    evidence, resolved = [], []
    for member in flagged:
        entries = decisions["rows"].get(member, [])
        if not entries: return None
        value = entries[-1][1]
        label = by_id[member].get("controller_label")
        try: at = goalflight_ledger.parse_utc(value.get("at"))
        except (OverflowError, TypeError, ValueError): at = None
        if at is None or value.get("decision") not in ("harvested", "delete") or not isinstance(label, str) or value.get("label") != label: return None
        at = at.replace(tzinfo=dt.timezone.utc) if at.tzinfo is None else at.astimezone(dt.timezone.utc)
        if at > now or at <= max(ended): return None
        evidence.append((member, tuple(line for line, _value in entries)))
        resolved.append({"dispatch_id": member, "label": label, "decision": value["decision"], "at": at})
    return {"lifted": True, "signature": tuple(evidence), "decisions": resolved}


def _codex_home_harvest_final_reason(chain_ids, by_id, initial, now):
    current = _codex_home_harvest_decision(chain_ids, by_id, _read_codex_home_harvest_decisions(), now)
    return "unharvested_work" if current is None or (initial is None and chain_ids) or initial and current["signature"] != initial["signature"] else ""


def _report_harvest_decided(report, dispatch_id, decision):
    if not decision or not decision.get("lifted"): return
    report["harvest_decided"] += 1
    facts = ",".join(f"{row['dispatch_id']}:{row['label']}:{row['decision']}:{row['at'].date().isoformat()}" for row in decision["decisions"])
    print(f"harvest_decided id={dispatch_id} decisions={facts}", file=sys.stderr, flush=True)


def _write_codex_home_tombstone(
    homes_dir: Path, dispatch_id: str, *, ended_at: dt.datetime | None,
) -> tuple[Path, bool]:
    tombstone_dir = homes_dir / ".tombstones"
    try:
        tombstone_dir.mkdir(mode=0o700)
    except FileExistsError:
        pass
    if not _private_owned_directory(tombstone_dir):
        raise OSError("Codex home tombstone directory is not private")
    path = tombstone_dir / (
        f"{goalflight_compat.safe_dispatch_filename(dispatch_id)}.jsonl"
    )
    payload = json.dumps(
        {
            "dispatch_id": dispatch_id,
            "ended_at": ended_at.isoformat().replace("+00:00", "Z") if ended_at else None,
            "reason": "expired_codex_home_resume_window",
        },
        sort_keys=True, separators=(",", ":"),
    ) + "\n"
    encoded = payload.encode("utf-8")
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL
    flags |= getattr(os, "O_NOFOLLOW", 0)
    try:
        fd = os.open(path, flags, 0o600)
    except FileExistsError:
        info = path.lstat()
        if (
            not stat_module.S_ISREG(info.st_mode)
            or info.st_uid != os.getuid()
            or stat_module.S_IMODE(info.st_mode) != 0o600
            or path.read_bytes() != encoded
        ):
            raise OSError("conflicting Codex home tombstone")
        return path, False
    try:
        view = memoryview(encoded)
        while view:
            written = os.write(fd, view)
            if written <= 0:
                raise OSError("short Codex home tombstone write")
            view = view[written:]
        os.fsync(fd)
    except BaseException:
        with contextlib.suppress(OSError):
            path.unlink()
        raise
    finally:
        os.close(fd)
    return path, True


def _discard_codex_home_tombstone(
    path: Path | None, *, created: bool,
) -> None:
    if path is not None and created:
        with contextlib.suppress(OSError):
            path.unlink()


def _archive_home_is_blocked(home_name: str, blocked_ids: set[str]) -> bool:
    return (
        home_name in blocked_ids
        or goalflight_compat.safe_dispatch_filename(home_name) in blocked_ids
    )


def _codex_home_reference_index(
    records: list[dict[str, Any]],
) -> tuple[
    dict[str, list[dict[str, Any]]], dict[str, list[dict[str, Any]]],
    dict[str, list[dict[str, Any]]],
]:
    by_realpath: dict[str, list[dict[str, Any]]] = {}
    unresolved_by_path: dict[str, list[dict[str, Any]]] = {}
    records_by_owner: dict[str, list[dict[str, Any]]] = {}
    prefix = ""
    fast_entries: set[str] | None = None
    try:
        prefix = os.fspath(default_homes_dir())
        root = Path(prefix)
        if prefix != os.sep and root.is_absolute() and os.path.realpath(prefix) == prefix and all(
            stat_module.S_ISDIR(os.lstat(part).st_mode) for part in reversed((root, *root.parents))
        ):
            with os.scandir(prefix) as entries:
                fast_entries = {entry.name for entry in entries}
    except (OSError, RuntimeError, ValueError):
        pass
    for record in records:
        owner = record.get("codex_home_owner_dispatch_id")
        if isinstance(owner, (str, bytes)) and owner:
            records_by_owner.setdefault(_canonical_home_id(owner), []).append(record)
        raw_home = record.get("codex_home")
        if not isinstance(raw_home, str) or not raw_home:
            continue
        fast = False
        marker = prefix + "/"
        if fast_entries is not None and raw_home.startswith(marker):
            component = raw_home[len(marker):]
            if (
                component and component not in {".", ".."}
                and all(c not in component for c in ("/", "\0", "~"))
            ):
                try:
                    info = os.lstat(raw_home)
                except FileNotFoundError:
                    unresolved_by_path.setdefault(raw_home, []).append(record)
                    by_realpath.setdefault(raw_home, []).append(record)
                    fast = True
                except (OSError, ValueError):
                    pass
                else:
                    # H is realpath-canonical and each component is an lstat real directory at
                    # build start: only the leaf can vary, and its lstat classifies it. Later
                    # swaps are the old per-record race at a slightly different instant. Only an exact
                    # scandir name keeps the raw key here; any other spelling falls through to the old
                    # resolver, and ENOENT keeps the lexical path as that resolver does.
                    if stat_module.S_ISDIR(info.st_mode) and component in fast_entries:
                        by_realpath.setdefault(raw_home, []).append(record)
                        fast = True
        if fast:
            continue
        try:
            path = Path(raw_home).expanduser()
            lexical = os.path.abspath(path)
            try:
                resolved = path.resolve(strict=True)
            except (OSError, RuntimeError):
                unresolved_by_path.setdefault(lexical, []).append(record)
                resolved = path.resolve(strict=False)
            by_realpath.setdefault(os.path.realpath(resolved), []).append(record)
        except (OSError, RuntimeError, ValueError):
            unresolved_by_path.setdefault(os.path.abspath(raw_home), []).append(record)
    return by_realpath, unresolved_by_path, records_by_owner

def _has_nonterminal_dispatch_reference(
    records: list[dict[str, Any]], dispatch_id: str,
) -> bool:
    fields = ("dispatch_id", "parent_dispatch_id", "codex_home_owner_dispatch_id")
    return any(
        record.get("state") not in _SCRATCH_FINISHED_STATES
        and not str(record.get("state") or "").startswith("stale_")
        and any(
            isinstance(record.get(field), (str, bytes))
            and _canonical_home_id(record[field]) == dispatch_id
            for field in fields
        )
        for record in records
    )

def _lineage_ids(
    seeds: set[str], by_id: dict[str, dict[str, Any]], children: dict[str, set[str]],
) -> set[str] | None:
    lineage: set[str] = set()
    pending = list(seeds)
    while pending:
        dispatch_id = pending.pop()
        if dispatch_id in lineage:
            continue
        record = by_id.get(dispatch_id)
        if record is None:
            return None
        lineage.add(dispatch_id)
        pending.extend(children.get(dispatch_id, ()))
        pending.extend(
            _canonical_home_id(parent)
            for parent in (record.get("parent_dispatch_id"), record.get("codex_home_owner_dispatch_id"))
            if isinstance(parent, (str, bytes)) and parent
            and _canonical_home_id(parent) != dispatch_id
        )
    return lineage

def _resume_chain_ids(
    dispatch_id: str, by_id: dict[str, dict[str, Any]],
    children: dict[str, set[str]] | None = None,
) -> set[str] | None:
    """Return the root and every resume descendant, using parent links only."""
    if dispatch_id not in by_id:
        return None
    root = dispatch_id
    ancestry: set[str] = set()
    while True:
        if root in ancestry:
            return None
        ancestry.add(root)
        parent = by_id[root].get("parent_dispatch_id")
        if parent in (None, ""):
            break
        if not isinstance(parent, str) or parent not in by_id:
            return None
        root = parent
    if children is None:
        children = {}
        for child_id, record in by_id.items():
            parent = record.get("parent_dispatch_id")
            if isinstance(parent, str) and parent and parent != child_id:
                children.setdefault(parent, set()).add(child_id)
    chain: set[str] = set()
    pending = [root]
    while pending:
        current = pending.pop()
        if current in chain:
            continue
        chain.add(current)
        pending.extend(children.get(current, ()))
    return chain

def _launch_identity(record: dict[str, Any]) -> tuple[Any, ...]:
    return tuple(
        record.get(field)
        for field in (
            "hostname", "worker_pid", "worker_identity", "worker_pgid",
            "worker_group_leader_identity", "producer_descendants",
            "producer_group_contract", "producer_group_contract_enforced",
            "queue_launch_token",
        )
    )

def _resume_chain_inactive(
    ids: set[str], by_id: dict[str, dict[str, Any]], *, probe: IdentityProbe,
    process_snapshot: list[dict[str, Any]] | None = None,
    check_group: bool = True,
) -> tuple[bool, str]:
    for dispatch_id in ids:
        record = by_id.get(dispatch_id)
        if record is None:
            return False, "missing_lineage"
        if goalflight_ledger.terminal_state_for(
            record.get("state"), record.get("reason"),
        ) == "unknown":
            return False, "non_terminal"
        if record.get("hostname") != socket.gethostname():
            return False, "hostname_unknown"
        inactive, reason = _identity_inactive(record, probe)
        if (
            not inactive and reason == "liveness_indeterminate"
            and goalflight_ledger.prelaunch_without_worker_evidence(record)
        ):
            inactive, reason = True, "dead"
        if not inactive:
            return False, reason
        if check_group:
            group_state = _scratch_process_group_alive(
                record, identity_probe=probe, process_snapshot=process_snapshot,
            )
            if group_state is True:
                return False, "worker_process_group_alive"
            if group_state is None:
                return False, "process_group_liveness_indeterminate"
    return True, "inactive"

def _scratch_chain_unharvested(ids: set[str], by_id: dict[str, dict[str, Any]]) -> bool:
    def flagged(value: object) -> bool:
        if isinstance(value, dict):
            return bool(value.get("unharvested_work")) or any(
                ("unharvested_work" in str(item)
                 if key in {"death_cause", "reason", "error"} else flagged(item))
                for key, item in value.items()
            )
        if isinstance(value, (list, tuple)):
            return any(flagged(item) for item in value)
        return False

    return any(
        by_id.get(dispatch_id) is None or flagged(by_id[dispatch_id])
        for dispatch_id in ids
    )

def _capture_record_signatures(
    ledger_dir: Path, *, deadline: float | None,
) -> tuple[set[str], dict[str, tuple[int, int, int, int, int]], int] | None:
    try:
        ledger_mtime_ns = ledger_dir.stat().st_mtime_ns
        names = {name for name in os.listdir(ledger_dir) if name.endswith(".json")}
        signatures = {}
        for name in names:
            if deadline is not None and time.monotonic() >= deadline:
                return None
            info = (ledger_dir / name).lstat()
            signatures[name] = (
                info.st_dev, info.st_ino, info.st_size,
                info.st_mtime_ns, info.st_ctime_ns,
            )
        if ledger_dir.stat().st_mtime_ns != ledger_mtime_ns:
            return None
    except OSError:
        return None
    return names, signatures, ledger_mtime_ns

def _complete_record_inventory_with_signatures(
    ledger_dir: Path, *, deadline: float | None,
    include_archived: bool = False,
) -> tuple[
    list[dict[str, Any]], dict[str, dict[str, Any]], dict[str, set[str]], int,
    set[str], dict[str, tuple[int, int, int, int, int]],
] | None:
    snapshot = _capture_record_signatures(ledger_dir, deadline=deadline)
    if snapshot is None:
        return None
    names, signatures, ledger_mtime_ns = snapshot
    inventory = _complete_record_inventory(
        ledger_dir, deadline=deadline, include_archived=include_archived,
    )
    if inventory is None:
        return None
    records, by_id, children, inventory_mtime_ns = inventory
    if inventory_mtime_ns != ledger_mtime_ns or set(signatures) != names:
        return None
    try:
        if ledger_dir.stat().st_mtime_ns != ledger_mtime_ns:
            return None
        for name, expected in signatures.items():
            if deadline is not None and time.monotonic() >= deadline:
                return None
            info = (ledger_dir / name).lstat()
            current = (
                info.st_dev, info.st_ino, info.st_size,
                info.st_mtime_ns, info.st_ctime_ns,
            )
            if current != expected:
                return None
    except OSError:
        return None
    return records, by_id, children, ledger_mtime_ns, names, signatures

def _record_signatures_unchanged(
    ledger_dir: Path, *, record_names: set[str] | None,
    record_signatures: dict[str, tuple[int, int, int, int, int]] | None,
    ledger_mtime_ns: int | None, deadline: float | None,
) -> str | None:
    if record_names is None or record_signatures is None or ledger_mtime_ns is None:
        return "ledger_unreadable"
    if set(record_signatures) != record_names:
        return "ledger_unreadable"
    try:
        for name, expected in record_signatures.items():
            if deadline is not None and time.monotonic() >= deadline:
                return "deadline"
            info = (ledger_dir / name).lstat()
            current = (
                info.st_dev, info.st_ino, info.st_size,
                info.st_mtime_ns, info.st_ctime_ns,
            )
            if current != expected:
                return "eligibility_changed"
        if ledger_dir.stat().st_mtime_ns != ledger_mtime_ns:
            return "eligibility_changed"
    except FileNotFoundError:
        return "eligibility_changed"
    except OSError:
        return "ledger_unreadable"
    if deadline is not None and time.monotonic() >= deadline:
        return "deadline"
    return None

def _capture_record_signature_map(
    ledger_dir: Path, record_names: set[str], *, deadline: float | None,
) -> dict[str, tuple[int, int, int, int, int]] | None:
    signatures = {}
    for name in record_names:
        if deadline is not None and time.monotonic() >= deadline:
            return None
        try:
            info = (ledger_dir / name).lstat()
            signatures[name] = (
                info.st_dev, info.st_ino, info.st_size,
                info.st_mtime_ns, info.st_ctime_ns,
            )
        except OSError:
            continue
    return signatures

def _relevant_record_signatures_unchanged(
    ledger_dir: Path,
    signatures: dict[str, tuple[int, int, int, int, int]],
    *, deadline: float | None,
) -> str | None:
    try:
        for name, expected in signatures.items():
            if deadline is not None and time.monotonic() >= deadline:
                return "deadline"
            info = (ledger_dir / name).lstat()
            current = (
                info.st_dev, info.st_ino, info.st_size,
                info.st_mtime_ns, info.st_ctime_ns,
            )
            if current != expected:
                return "eligibility_changed"
    except FileNotFoundError:
        return "eligibility_changed"
    except OSError:
        return "ledger_unreadable"
    return None

def _measure_scratch_step(
    timings: dict[str, dict[str, float | int]], name: str,
    operation: Callable[[], Any], *, count: int = 1,
) -> Any:
    started = time.monotonic()
    try:
        return operation()
    finally:
        step = timings.setdefault(name, {"count": 0, "seconds": 0.0})
        step["count"] = int(step["count"]) + count
        step["seconds"] = float(step["seconds"]) + time.monotonic() - started

def _capture_scratch_batch_evidence(
    ledger_dir: Path, *, expected_names: set[str], baseline_names: set[str],
    identity_records: list[dict[str, Any]],
    identity_probe: IdentityProbe, deadline: float | None,
    scratch_step_timings: dict[str, dict[str, float | int]],
) -> tuple[dict[str, Any] | None, str]:
    captured_at = time.monotonic()
    try:
        probe = _measure_scratch_step(
            scratch_step_timings, "identity_snapshot",
            lambda: _sweep_identity_snapshot_probe(
                identity_records, identity_probe, deadline=deadline,
            ),
        )
    except subprocess.TimeoutExpired:
        return None, "identity_probe_timeout"
    try:
        directory_mtime_before = ledger_dir.stat().st_mtime_ns
        current_names = {name for name in os.listdir(ledger_dir) if name.endswith(".json")}
    except OSError:
        return None, "ledger_unreadable"
    new_names = current_names - baseline_names
    needed_names = expected_names | new_names
    if not needed_names.issubset(current_names):
        return None, "ledger_unreadable"
    signatures = _capture_record_signature_map(
        ledger_dir, needed_names, deadline=deadline,
    )
    if signatures is None or set(signatures) != needed_names:
        return None, "ledger_unreadable"
    records = _records_from_directory(
        ledger_dir, record_names=needed_names, deadline=deadline,
    )
    if not _records_complete_for_names(records, needed_names):
        return None, "ledger_unreadable"
    if _relevant_record_signatures_unchanged(
        ledger_dir, signatures, deadline=deadline,
    ) is not None:
        return None, "eligibility_changed"
    try:
        directory_mtime_ns = ledger_dir.stat().st_mtime_ns
    except OSError:
        return None, "ledger_unreadable"
    if directory_mtime_ns != directory_mtime_before:
        return None, "eligibility_changed"
    records_by_name = {
        f"{goalflight_compat.safe_dispatch_filename(str(record['dispatch_id']))}.json": record
        for record in records
    }
    return {
        "captured_at": captured_at,
        "names": current_names,
        "new_names": new_names,
        "new_records": [records_by_name[name] for name in new_names],
        "new_signatures": {name: signatures[name] for name in new_names},
        "records_by_name": records_by_name,
        "ledger_mtime_ns": directory_mtime_ns,
        "identity_probe": probe,
    }, ""

def _dispatch_delete_liveness(
    ids: set[str], dispatch_ids: set[str],
    baseline_by_id: dict[str, dict[str, Any]], *,
    ledger_dir: Path, record_names: set[str] | None,
    record_signatures: dict[str, tuple[int, int, int, int, int]] | None = None,
    ledger_mtime_ns: int | None, identity_probe: IdentityProbe,
    deadline: float | None, check_group: bool = True,
    signature_scope: bool = False,
    baseline_children: dict[str, set[str]] | None = None,
    scratch_step_timings: dict[str, dict[str, float | int]] | None = None,
    batch_evidence: dict[str, Any] | None = None,
    snapshot_evidence: dict[str, Any] | None = None,
    include_archived: bool = False,
    archive_scope_ids: set[str] | None = None,
    archived_records_snapshot: list[dict[str, Any]] | None = None,
    archive_blocked_ids_snapshot: set[str] | None = None,
) -> tuple[bool, str, dict[str, dict[str, Any]]]:
    """Re-read dispatch members against the caller's delete-point evidence.

    Callers own the freshness checks for shared identity, process, pin, and
    lock-path snapshots; this function validates the ledger and liveness inputs
    it is given.
    """
    if deadline is not None and time.monotonic() >= deadline:
        return False, "deadline", {}

    def check_signatures(signatures: dict[str, tuple[int, int, int, int, int]]) -> str | None:
        operation = lambda: _relevant_record_signatures_unchanged(
            ledger_dir, signatures, deadline=deadline,
        )
        return (
            _measure_scratch_step(
                scratch_step_timings, "ledger_signature_reads", operation,
                count=len(signatures),
            )
            if scratch_step_timings is not None else operation()
        )

    def complete_inventory(*, with_signatures: bool) -> tuple[Any, ...] | None:
        scoped_archive = include_archived and archive_scope_ids is not None
        if with_signatures:
            inventory = _complete_record_inventory_with_signatures(
                ledger_dir, deadline=deadline,
                include_archived=include_archived and not scoped_archive,
            )
        else:
            inventory = _complete_record_inventory(
                ledger_dir, deadline=deadline,
                include_archived=include_archived and not scoped_archive,
            )
        if inventory is None or not scoped_archive:
            return inventory
        live_records = inventory[0]
        if archived_records_snapshot is None:
            archived, blocked_ids, _diagnostics, _paths, archive_unreadable = (
                _archived_home_record_state(live_records, live_ledger_dir=ledger_dir)
            )
        else:
            archived = archived_records_snapshot
            blocked_ids = archive_blocked_ids_snapshot or set()
            archive_unreadable = False
        if archive_unreadable or (archive_scope_ids or set()) & blocked_ids:
            return None
        records = [*archived, *live_records]
        by_id, children = _relationships(records)
        return (records, by_id, children, *inventory[3:])

    if signature_scope:
        if record_signatures is None or record_names is None:
            return False, "ledger_unreadable", {}
        expected_names = {
            f"{goalflight_compat.safe_dispatch_filename(member)}.json"
            for member in ids
        }
        if batch_evidence is None:
            try:
                current_names = {
                    name for name in os.listdir(ledger_dir) if name.endswith(".json")
                }
            except OSError:
                return False, "ledger_unreadable", {}
            if not expected_names.issubset(record_names):
                return False, "ledger_unreadable", {}
            chain_records = _records_from_directory(
                ledger_dir, record_names=expected_names, deadline=deadline,
            )
            new_names = current_names - record_names
            capture_signatures = lambda: _capture_record_signature_map(
                ledger_dir, new_names, deadline=deadline,
            )
            new_signatures = (
                _measure_scratch_step(
                    scratch_step_timings, "ledger_signature_reads",
                    capture_signatures, count=len(new_names),
                )
                if scratch_step_timings is not None else capture_signatures()
            )
            if new_signatures is None or set(new_signatures) != new_names:
                return False, "ledger_unreadable", {}
            new_records = _records_from_directory(
                ledger_dir, record_names=new_names, deadline=deadline,
            )
            if not _records_complete_for_names(new_records, new_names):
                return False, "ledger_unreadable", {}
        else:
            current_names = batch_evidence["names"]
            if not expected_names.issubset(current_names):
                return False, "ledger_unreadable", {}
            records_by_name = batch_evidence["records_by_name"]
            chain_records = [records_by_name[name] for name in expected_names if name in records_by_name]
            new_names = batch_evidence["new_names"]
            new_signatures = batch_evidence["new_signatures"]
            new_records = batch_evidence["new_records"]
        if not _records_complete_for_names(chain_records, expected_names):
            return False, "ledger_unreadable", {}
        changed_chain = _relationships(chain_records)[0]
        fresh_by_id = {**baseline_by_id, **changed_chain}
        # Resume publishers hold the chain's resume lock while updating an existing
        # ledger row. Once we hold that lock, unrelated in-place rewrites are stable;
        # new filenames are checked below without rereading the whole ledger.
        if batch_evidence is None and check_signatures(new_signatures) is not None:
            return False, "eligibility_changed", fresh_by_id
        new_by_id, new_children = _relationships(new_records)
        fresh_by_id.update(new_by_id)
        children = {parent: set(child_ids) for parent, child_ids in (baseline_children or {}).items()}
        for parent, child_ids in new_children.items():
            children.setdefault(parent, set()).update(child_ids)
        fresh_records = [*chain_records, *new_records]
        fresh_records_by_id = {
            _canonical_home_id(row["dispatch_id"]): row
            for row in fresh_records if isinstance(row.get("dispatch_id"), (str, bytes))
        }
        current_chain: set[str] = set()
        for dispatch_id in dispatch_ids:
            chain = _resume_chain_ids(dispatch_id, fresh_by_id, children=children)
            if not chain:
                return False, "missing_lineage", fresh_by_id
            current_chain.update(chain)
        if current_chain != ids:
            return False, "eligibility_changed", fresh_by_id
        if any(
            _has_nonterminal_dispatch_reference(fresh_records, dispatch_id)
            for dispatch_id in dispatch_ids
        ):
            return False, "used_by_non_terminal_record", fresh_by_id
        for member in ids:
            if member not in fresh_records_by_id:
                return False, "ledger_unreadable", fresh_by_id
            if goalflight_ledger.terminal_state_for(
                fresh_records_by_id[member].get("state"),
                fresh_records_by_id[member].get("reason"),
            ) == "unknown":
                return False, "used_by_non_terminal_record", fresh_by_id
            if _launch_identity(fresh_records_by_id[member]) != _launch_identity(baseline_by_id[member]):
                return False, "eligibility_changed", fresh_by_id
        if any(
            member not in baseline_by_id
            or _launch_identity(fresh_by_id[member]) != _launch_identity(baseline_by_id[member])
            for member in ids
        ):
            return False, "eligibility_changed", fresh_by_id
        ordered_records = [fresh_by_id[member] for member in sorted(ids)]
        try:
            def check_identity() -> tuple[bool, str]:
                fresh_probe = (
                    snapshot_evidence["identity_probe"]
                    if snapshot_evidence is not None
                    else _sweep_identity_snapshot_probe(
                        ordered_records, identity_probe, deadline=deadline,
                    )
                )
                process_snapshot = None
                if check_group:
                    process_snapshot = (
                        snapshot_evidence["process_snapshot"]
                        if snapshot_evidence is not None
                        else _dispatch_process_snapshot(ordered_records)
                    )
                return _resume_chain_inactive(
                    ids, fresh_by_id, probe=fresh_probe,
                    process_snapshot=process_snapshot,
                    check_group=check_group,
                )

            inactive, reason = (
                _measure_scratch_step(
                    scratch_step_timings, "identity_checks", check_identity,
                    count=len(ordered_records),
                )
                if scratch_step_timings is not None else check_identity()
            )
        except subprocess.TimeoutExpired:
            return False, "identity_probe_timeout", fresh_by_id
        if not inactive:
            return False, reason, fresh_by_id
        signature_reason = check_signatures(record_signatures)
        if signature_reason is not None:
            if signature_reason == "eligibility_changed":
                changed_records = _records_from_directory(
                    ledger_dir, dispatch_ids=ids, deadline=deadline,
                )
                changed_by_id, _children = _relationships(changed_records)
                if any(
                    member in changed_by_id
                    and goalflight_ledger.terminal_state_for(
                        changed_by_id[member].get("state"),
                        changed_by_id[member].get("reason"),
                    ) == "unknown"
                    for member in ids
                ):
                    return False, "used_by_non_terminal_record", changed_by_id
            return False, signature_reason, fresh_by_id
        return True, "inactive", fresh_by_id
    complete_census = record_names is None or ledger_mtime_ns is None
    fresh_inventory = None
    if record_signatures is None:
        fresh_inventory = complete_inventory(with_signatures=True)
        if fresh_inventory is None:
            return False, "ledger_unreadable", {}
        _records, _by_id, _children, ledger_mtime_ns, record_names, record_signatures = fresh_inventory
        complete_census = True
    if complete_census:
        inventory = fresh_inventory[:4] if fresh_inventory is not None else complete_inventory(
            with_signatures=False,
        )
        if inventory is None:
            return False, "ledger_unreadable", {}
        inventory_records, inventory_by_id, _children, current_mtime_ns = inventory
        if current_mtime_ns != ledger_mtime_ns:
            return False, "eligibility_changed", inventory_by_id
        current_chain: set[str] = set()
        for dispatch_id in dispatch_ids:
            chain = _resume_chain_ids(dispatch_id, inventory_by_id)
            if not chain:
                return False, "missing_lineage", inventory_by_id
            current_chain.update(chain)
        if any(
            _has_nonterminal_dispatch_reference(inventory_records, dispatch_id)
            for dispatch_id in dispatch_ids
        ):
            return False, "used_by_non_terminal_record", inventory_by_id
        if dispatch_ids & _nonterminal_codex_home_ids(inventory_records):
            return False, "used_by_non_terminal_record", inventory_by_id
        if current_chain != ids:
            return False, "eligibility_changed", inventory_by_id
        fresh_records = [inventory_by_id[member] for member in sorted(ids)]
        fresh_by_id = inventory_by_id
    else:
        try:
            current_mtime_ns = ledger_dir.stat().st_mtime_ns
            signatures_changed = False
            if record_signatures is not None:
                for name, expected in record_signatures.items():
                    info = (ledger_dir / name).lstat()
                    current = (
                        info.st_dev, info.st_ino, info.st_size,
                        info.st_mtime_ns, info.st_ctime_ns,
                    )
                    if current != expected:
                        signatures_changed = True
                        break
        except OSError:
            return False, "ledger_unreadable", {}
        if current_mtime_ns != ledger_mtime_ns or signatures_changed:
            inventory = _complete_record_inventory(ledger_dir, deadline=deadline)
            if inventory is None:
                return False, "ledger_unreadable", {}
            inventory_records, inventory_by_id, _children, current_mtime_ns = inventory
            if any(
                _has_nonterminal_dispatch_reference(inventory_records, dispatch_id)
                for dispatch_id in dispatch_ids
            ):
                return False, "used_by_non_terminal_record", inventory_by_id
            if dispatch_ids & _nonterminal_codex_home_ids(inventory_records):
                return False, "used_by_non_terminal_record", inventory_by_id
            current_chain: set[str] = set()
            for dispatch_id in dispatch_ids:
                chain = _resume_chain_ids(dispatch_id, inventory_by_id)
                if not chain:
                    return False, "missing_lineage", inventory_by_id
                current_chain.update(chain)
            if current_chain != ids:
                return False, "eligibility_changed", inventory_by_id
            fresh_by_id = inventory_by_id
        else:
            fresh_records = _records_from_directory(
                ledger_dir, dispatch_ids=ids, deadline=deadline,
            )
            expected_names = {
                f"{goalflight_compat.safe_dispatch_filename(member)}.json"
                for member in ids
            }
            if not _records_complete_for_names(fresh_records, expected_names):
                return False, "ledger_unreadable", {}
            fresh_by_id, _children = _relationships(fresh_records)
        current_chain: set[str] = set()
        for dispatch_id in dispatch_ids:
            chain = _resume_chain_ids(dispatch_id, fresh_by_id)
            if not chain:
                return False, "missing_lineage", fresh_by_id
            current_chain.update(chain)
        if current_chain != ids:
            return False, "eligibility_changed", fresh_by_id
    if any(
        member not in baseline_by_id
        or _launch_identity(fresh_by_id[member]) != _launch_identity(baseline_by_id[member])
        for member in ids
    ):
        return False, "eligibility_changed", fresh_by_id
    if dispatch_ids & _nonterminal_codex_home_ids(list(baseline_by_id.values())):
        return False, "used_by_non_terminal_record", fresh_by_id
    ordered_records = [fresh_by_id[member] for member in sorted(ids)]
    try:
        fresh_probe = (
            snapshot_evidence["identity_probe"]
            if snapshot_evidence is not None
            else _sweep_identity_snapshot_probe(
                ordered_records, identity_probe, deadline=deadline,
            )
        )
        process_snapshot = None
        if check_group:
            process_snapshot = (
                snapshot_evidence["process_snapshot"]
                if snapshot_evidence is not None
                else _dispatch_process_snapshot(ordered_records)
            )
    except subprocess.TimeoutExpired:
        return False, "identity_probe_timeout", fresh_by_id
    # Home eligibility uses recorded worker PID identities; PGID metadata is optional.
    inactive, reason = _resume_chain_inactive(
        ids, fresh_by_id, probe=fresh_probe,
        process_snapshot=process_snapshot,
        check_group=check_group,
    )
    if not inactive:
        return False, reason, fresh_by_id
    signature_reason = _record_signatures_unchanged(
        ledger_dir, record_names=record_names,
        record_signatures=record_signatures,
        ledger_mtime_ns=ledger_mtime_ns, deadline=deadline,
    )
    if signature_reason is not None:
        return False, signature_reason, fresh_by_id
    return True, "inactive", fresh_by_id

def _dispatch_process_snapshot(records: list[dict[str, Any]]) -> list[dict[str, Any]] | None:
    import goalflight_dispatch

    if not any(
        record.get("worker_pgid") not in (None, "")
        and goalflight_dispatch._producer_set_contract_enumerable(record)
        for record in records
    ):
        return []
    return goalflight_dispatch._process_snapshot()


def _scratch_gc_age_ready(
    ids: set[str], by_id: dict[str, dict[str, Any]], *,
    now: dt.datetime, minimum_age: dt.timedelta,
    fallback_mtime: float | None = None,
    strictly_older_than: bool = False,
) -> bool:
    if fallback_mtime is None:
        return False
    fallback = dt.datetime.fromtimestamp(fallback_mtime, tz=dt.timezone.utc)
    for dispatch_id in ids:
        record = by_id.get(dispatch_id)
        if record is None:
            return False
        raw_ended_at = record.get("ended_at")
        if raw_ended_at in (None, ""):
            ended_at = fallback
        else:
            ended_at = _parse_ended_at(record)
            if ended_at is None:
                return False
        age = now - ended_at
        if age < minimum_age or (strictly_older_than and age == minimum_age):
            return False
    return True

def _cheap_scratch_candidate(
    item: dict[str, Any], *, by_id: dict[str, dict[str, Any]],
    nonterminal_refs: set[str],
    now: dt.datetime, scratch_days: int,
    children: dict[str, set[str]] | None = None,
    strictly_older_than: bool = False,
) -> tuple[set[str] | None, dt.datetime | None, str | None]:
    """Reject scratch using ledger metadata and root stat only."""
    path = item["path"]
    refs = item["refs"]
    if not item.get("deletable"):
        return None, None, "size_scan_error"
    if len(refs) != 1:
        return None, None, "missing_record" if not refs else "multiple_owners"
    dispatch_id = next(iter(refs))
    record = by_id.get(dispatch_id)
    if record is None:
        return None, None, "missing_record"
    if goalflight_ledger.terminal_state_for(record.get("state"), record.get("reason")) == "unknown":
        return None, None, "non_terminal"
    if dispatch_id in nonterminal_refs:
        return None, None, "used_by_non_terminal_record"
    lineage = _resume_chain_ids(dispatch_id, by_id, children=children)
    if not lineage:
        return None, None, "missing_lineage"
    if _scratch_chain_unharvested(lineage, by_id):
        return None, None, "unharvested_work"
    if any(by_id[member].get("hostname") != socket.gethostname() for member in lineage):
        return None, None, "hostname_unknown"
    if any(
        goalflight_ledger.terminal_state_for(
            by_id[member].get("state"), by_id[member].get("reason"),
        ) == "unknown"
        for member in lineage
    ):
        return None, None, "non_terminal"
    try:
        root_mtime = path.lstat().st_mtime
    except OSError:
        return None, None, "unreadable"
    if any(by_id[member].get("ended_at") in (None, "") for member in lineage):
        item["dispatch_gc_mtime_fallback"] = True
        item["dispatch_gc_fallback_mtime"] = root_mtime
    if not _scratch_gc_age_ready(
        lineage, by_id, now=now,
        minimum_age=dt.timedelta(days=scratch_days), fallback_mtime=root_mtime,
        strictly_older_than=strictly_older_than,
    ):
        return None, None, "inside_minimum_age"
    ended_at = max(
        (
            _parse_ended_at(by_id[member])
            or dt.datetime.fromtimestamp(root_mtime, tz=dt.timezone.utc)
            for member in lineage
        ),
    )
    return lineage, ended_at, None

def _nonterminal_scratch_references(records: list[dict[str, Any]]) -> set[str]:
    references: set[str] = set()
    for record in records:
        if goalflight_ledger.terminal_state_for(
            record.get("state"), record.get("reason"),
        ) != "unknown":
            continue
        references.update(
            value for field in ("dispatch_id", "parent_dispatch_id", "codex_home_owner_dispatch_id")
            if isinstance((value := record.get(field)), str)
        )
    return references

def _session_artifact(
    record: dict[str, Any], by_id: dict[str, dict[str, Any]], *,
    homes_dir: Path, dispatch_dir: Path, rollout_indexes: dict[Path, dict[str, Path]],
) -> tuple[Path | None, Path | None, bool]:
    import goalflight_codex_sessions, goalflight_engine_sessions, goalflight_dispatch
    dispatch_id = str(record.get("dispatch_id") or "")
    engine = goalflight_engine_sessions.resume_engine(record.get("engine") or record.get("agent"))
    lock, lock_required = goalflight_dispatch._resume_lock_path_info(record, dispatch_id)
    if engine == "codex":
        owner = str(record.get("codex_home_owner_dispatch_id") or dispatch_id)
        owner_record = by_id.get(owner, {})
        account = record.get("effective_account") or record.get("account") or owner_record.get("effective_account") or owner_record.get("account")
        account_home = goalflight_codex_sessions.canonical_account_home(account) if isinstance(account, str) and account else None
        try:
            session = goalflight_dispatch._recorded_codex_session_id(record, dispatch_id)
        except Exception:
            return None, None, True
        rollout_index = rollout_indexes.get(account_home, {}) if account_home is not None else {}
        if session is None and account_home is not None:
            tail = _dispatch_path(record.get("stdout_path") or record.get("tail_path"), dispatch_dir)
            session = goalflight_codex_sessions.session_id_from_tail(account_home, tail or dispatch_dir / f"{dispatch_id}.tail", rollout_index=rollout_index)
        if session is None or account_home is None:
            return None, lock, lock_required
        path = rollout_index.get(session)
        if path is None or path.is_symlink() or not path.is_file():
            return None, lock, lock_required
        try:
            if not path.resolve(strict=True).is_relative_to((account_home / "sessions").resolve(strict=True)):
                return None, lock, lock_required
        except OSError:
            return None, lock, lock_required
        if lock is None and not lock_required:
            home = record.get("codex_home") or owner_record.get("codex_home") or homes_dir / owner
            lock = goalflight_dispatch_paths.codex_resume_lock_path(Path(home).expanduser(), session)
            lock_required = True
        return path, lock, lock_required
    if engine == "grok":
        account = record.get("effective_account") or record.get("account")
        cwd = record.get("worker_cwd")
        try:
            session = goalflight_dispatch._recorded_engine_session_id(record, dispatch_id)
        except Exception:
            return None, None, True
        if not all(isinstance(value, str) and value for value in (account, cwd, session)) or Path(account).parts != (account,):
            return None, lock, lock_required
        path = goalflight_dispatch._seat_session_dir(account, engine, cwd, session)
        root = Path.home() / ".goal-flight" / "accounts" / account / engine / ".grok" / "sessions"
        if path is None or path.is_symlink():
            return None, lock, lock_required
        try:
            if not path.resolve(strict=True).is_relative_to(root.resolve(strict=True)):
                return None, lock, lock_required
        except OSError:
            return None, lock, lock_required
        if not path.is_dir() or any((path / name).is_symlink() or not (path / name).is_file() for name in ("summary.json", "chat_history.jsonl")):
            return None, lock, lock_required
        return path, lock, lock_required
    return None, lock, lock_required

def _add_artifact(
    artifacts: dict[str, dict[str, Any]], path: Path, kind: str, refs: set[str],
    *, walked_files: list[int] | None = None, deadline: float | None = None,
) -> None:
    key = os.path.abspath(path)
    item = artifacts.get(key)
    if item is None:
        newest_mtime = [float("-inf")] if kind == "scratch" else None
        walk_error = None
        try:
            if kind == "scratch":
                # Scratch eligibility is classified from the signed inventory
                # before any tree walk. The full tree walk happens only for
                # candidates that pass that cheap classification.
                info = path.lstat()
                size = None
                deletable = (
                    not stat_module.S_ISLNK(info.st_mode)
                    and stat_module.S_ISDIR(info.st_mode)
                )
                newest_mtime[0] = info.st_mtime
            elif newest_mtime is None:
                size = allocated_tree_bytes(
                    path, walked_files=walked_files,
                    timeout_seconds=(
                        None if deadline is None
                        else max(0.0, deadline - time.monotonic())
                    ),
                )
                deletable = not path.is_symlink() and (path.is_file() or path.is_dir())
        except _TreeWalkLimitExceeded as exc:
            size, deletable, walk_error = None, False, exc.reason
        except OSError:
            size, deletable = None, False
        item = artifacts[key] = {
            "path": path, "kind": kind, "refs": set(), "bytes": size,
            "deletable": deletable,
            "budgeted": kind not in {"legacy_scratch", "scratch", "record_scratch"},
        }
        if newest_mtime is not None and newest_mtime[0] != float("-inf"):
            item["newest_mtime"] = newest_mtime[0]
        if walk_error is not None:
            item["walk_error"] = walk_error
    item["refs"].update(refs)

def _known_dispatch_names(
    ledger_dir: Path, ledger_snapshot_names: set[str] | None,
) -> set[str]:
    names = {
        goalflight_compat.safe_dispatch_filename(name[:-5])
        for name in ledger_snapshot_names or ()
        if name.endswith(".json")
    }
    archive_dir = ledger_dir.parent / "runs.d.archive"
    try:
        months = list(archive_dir.iterdir())
    except FileNotFoundError:
        months = []
    for month in months:
        if month.is_symlink() or not month.is_dir():
            continue
        for path in month.iterdir():
            if path.name.endswith(".json"):
                names.add(path.name[:-5])

    import goalflight_journal

    for journal_path in goalflight_journal.iter_journal_files():
        connection = goalflight_journal._open_readonly_connection(journal_path)
        try:
            rows = connection.execute(
                "SELECT dispatch_id FROM dispatch_attempts"
            ).fetchall()
        finally:
            connection.close()
        names.update(
            goalflight_compat.safe_dispatch_filename(str(row[0]))
            for row in rows
            if row[0]
        )
    return names

def _is_real_dispatch_scratch(path: Path, dispatch_dir: Path) -> bool:
    if path.parent != dispatch_dir:
        return False
    try:
        root_info = dispatch_dir.lstat()
        info = path.lstat()
    except OSError:
        return False
    return (
        stat_module.S_ISDIR(root_info.st_mode)
        and not stat_module.S_ISLNK(root_info.st_mode)
        and stat_module.S_ISDIR(info.st_mode)
        and not stat_module.S_ISLNK(info.st_mode)
    )

def _dispatch_path(raw: object, dispatch_dir: Path) -> Path | None:
    if not isinstance(raw, str) or not raw:
        return None
    path = Path(raw).expanduser()
    try:
        if path.is_symlink() or not path.is_file() or not path.resolve(strict=True).is_relative_to(dispatch_dir.resolve(strict=False)):
            return None
    except OSError:
        return None
    return path

def _canonical_dispatch_dir(dispatch_dir: Path) -> Path:
    try:
        before = dispatch_dir.lstat()
        if not stat_module.S_ISLNK(before.st_mode):
            resolved = dispatch_dir.resolve(strict=True)
            after = dispatch_dir.lstat()
            resolved_stat = resolved.stat()
            if (before.st_dev, before.st_ino) == (after.st_dev, after.st_ino) == (
                resolved_stat.st_dev, resolved_stat.st_ino,
            ):
                return resolved
    except OSError:
        pass
    return dispatch_dir


def _dispatch_scratch_tombstone_created_at(created_ns: int) -> dt.datetime:
    timestamp_seconds, nanoseconds = divmod(created_ns, 1_000_000_000)
    if not -62_135_596_800 <= timestamp_seconds <= 253_402_300_799:
        raise ValueError("scratch tombstone timestamp is outside datetime range")
    timestamp = dt.datetime.fromtimestamp(timestamp_seconds, tz=dt.timezone.utc)
    return timestamp + dt.timedelta(microseconds=nanoseconds // 1_000)


def _scan_dispatch_scratch_artifacts(
    by_id: dict[str, dict[str, Any]], *, dispatch_dir: Path,
    walked_files: list[int] | None = None, deadline: float | None = None,
) -> tuple[dict[str, dict[str, Any]], bool]:
    artifacts: dict[str, dict[str, Any]] = {}
    try:
        if dispatch_dir.is_symlink() or not dispatch_dir.is_dir():
            return artifacts, False
    except OSError:
        return artifacts, False
    complete = True
    owners_by_name: dict[str, set[str]] = {}
    for dispatch_id in by_id:
        owners_by_name.setdefault(
            goalflight_compat.safe_dispatch_filename(dispatch_id), set(),
        ).add(dispatch_id)

    def record_unparseable(
        path: Path, kind: str, exc: Exception, refs: set[str] | None = None,
    ) -> None:
        key = os.path.abspath(path)
        artifact: dict[str, Any] = {
            "path": path, "kind": kind, "refs": refs or set(),
            "bytes": 0, "deletable": False, "budgeted": False,
        }
        if kind == "scratch_tombstone":
            try:
                root_info = path.lstat()
            except Exception:
                root_info = None
            artifact.update(
                tombstone_original_path=path,
                tombstone_staging_path=None,
                tombstone_legacy_format=False,
                tombstone_provenance_unverifiable=True,
                tombstone_unparseable_exception=type(exc).__name__,
                tombstone_root=root_info,
                tombstone_expected_inode=None,
                tombstone_created_ns=None,
            )
        else:
            artifact.update(
                candidate_unparseable_exception=type(exc).__name__,
                dispatch_gc_class="skipped_unknown",
            )
        artifacts[key] = artifact

    try:
        if deadline is not None and time.monotonic() >= deadline:
            return artifacts, False
        # Path.iterdir() buffers all entries before yielding. The 50k-entry
        # directory can consume the full measured 500s request before this
        # 300s-slice check runs; stream entries so the scan stops at its slice.
        with os.scandir(dispatch_dir) as entries:
            for entry in entries:
                if deadline is not None and time.monotonic() >= deadline:
                    complete = False
                    break
                path = Path(entry.path)
                try:
                    if path.name.startswith(".") and ".scratch.reaping-" in path.name:
                        original, _marker, token = path.name.rpartition(".scratch.reaping-")
                        token_parts = token.split("-")
                        if len(token_parts) == 4 and any(
                            part.isdigit() and not part.isascii()
                            for part in token_parts
                        ):
                            raise ValueError("non-ASCII tombstone token")
                        valid_token = len(token_parts) == 4 and all(
                            part.isascii() and part.isdigit() for part in token_parts
                        )
                        expected_inode = int(token_parts[0]) if valid_token else None
                        created_ns = int(token_parts[1]) if valid_token else None
                        if len(original) > 1:
                            staging_path = None
                            staging_format = original.startswith("..scratch-staging-")
                            provenance_unverifiable = not valid_token
                            if staging_format:
                                staging_name_from_prefix = f"{original[1:]}.scratch"
                                staging_prefix, separator, owner_suffix = (
                                    staging_name_from_prefix.partition("--")
                                )
                                staging_token = staging_prefix.removeprefix(
                                    ".scratch-staging-",
                                ).split("-")
                                if len(staging_token) == 4 and any(
                                    part.isdigit() and not part.isascii()
                                    for part in staging_token
                                ):
                                    raise ValueError("non-ASCII staging token")
                                if (
                                    separator
                                    and staging_name_from_prefix.startswith(
                                        ".scratch-staging-",
                                    )
                                    and len(staging_token) == 4
                                    and all(
                                        part.isascii() and part.isdigit()
                                        for part in staging_token
                                    )
                                    and expected_inode == int(staging_token[0])
                                    and owner_suffix.endswith(".scratch")
                                    and owner_suffix != ".scratch"
                                ):
                                    staging_path = dispatch_dir / staging_name_from_prefix
                                    original_scratch_name = owner_suffix
                                else:
                                    provenance_unverifiable = True
                                    original_scratch_name = (
                                        owner_suffix if separator
                                        and owner_suffix.endswith(".scratch")
                                        and owner_suffix != ".scratch"
                                        else ".unverifiable.scratch"
                                    )
                            else:
                                original_scratch_name = (
                                    f"{original[1:]}.scratch" if original.startswith(".")
                                    else f"{original}.scratch"
                                )
                            if not original_scratch_name:
                                continue
                            info = path.lstat()
                            if stat_module.S_ISDIR(info.st_mode) and not stat_module.S_ISLNK(info.st_mode):
                                original_owner_name = original_scratch_name[:-len(".scratch")]
                                artifacts[os.path.abspath(path)] = {
                                    "path": path, "kind": "scratch_tombstone",
                                    "refs": set(owners_by_name.get(original_owner_name, set())),
                                    "bytes": 0, "deletable": True,
                                    "tombstone_original_path": (
                                        dispatch_dir / original_scratch_name
                                    ),
                                    "tombstone_staging_path": staging_path,
                                    "tombstone_legacy_format": not staging_format,
                                    "tombstone_provenance_unverifiable": provenance_unverifiable,
                                    "tombstone_root": info,
                                    "tombstone_expected_inode": expected_inode,
                                    "tombstone_created_ns": created_ns,
                                }
                        continue
                    if not path.name.endswith(".scratch"):
                        continue
                    scratch_name = path.name[:-len(".scratch")]
                    owners = owners_by_name.get(scratch_name, set())
                    _add_artifact(
                        artifacts, path, "scratch", owners, walked_files=walked_files,
                        deadline=deadline,
                    )
                    if deadline is not None and time.monotonic() >= deadline:
                        artifacts.pop(os.path.abspath(path), None)
                        complete = False
                        break
                except Exception as exc:
                    if ".scratch.reaping-" in path.name:
                        record_unparseable(path, "scratch_tombstone", exc)
                    elif path.name.endswith(".scratch"):
                        scratch_name = path.name[:-len(".scratch")]
                        record_unparseable(
                            path, "scratch", exc,
                            set(owners_by_name.get(scratch_name, set())),
                        )
    except OSError:
        complete = False
    if deadline is not None and time.monotonic() >= deadline:
        complete = False
    return artifacts, complete


def _recover_dispatch_scratch_staging(
    dispatch_dir: Path, by_id: dict[str, dict[str, Any]], *,
    deadline: float | None, apply: bool,
) -> tuple[set[str], list[str], list[str]]:
    """Restore staging, or report eligible restores without moving them."""
    restored_paths: set[str] = set()
    conflicts: list[str] = []
    would_restore_paths: list[str] = []
    owners_by_name: dict[str, set[str]] = {}
    for dispatch_id in by_id:
        owners_by_name.setdefault(
            goalflight_compat.safe_dispatch_filename(dispatch_id), set(),
        ).add(dispatch_id)
    import goalflight_dispatch

    try:
        entries = list(dispatch_dir.iterdir())
    except OSError:
        return restored_paths, conflicts, would_restore_paths
    for staged in entries:
        if not staged.name.startswith(".scratch-staging-"):
            continue
        if _deadline_reached(deadline):
            break
        prefix, separator, original_name = staged.name.partition("--")
        token = prefix.removeprefix(".scratch-staging-").split("-")
        if (
            not separator or len(token) != 4
            or not all(part.isdigit() for part in token)
            or not original_name.endswith(".scratch")
        ):
            conflicts.append(os.fspath(staged))
            continue
        original = dispatch_dir / original_name
        try:
            root = staged.lstat()
        except OSError:
            continue
        if (
            not stat_module.S_ISDIR(root.st_mode)
            or stat_module.S_ISLNK(root.st_mode)
            or root.st_ino != int(token[0])
            or root.st_uid != os.getuid()
            or root.st_mode & 0o077
        ):
            conflicts.append(os.fspath(staged))
            continue
        if os.path.lexists(original):
            conflicts.append(os.fspath(staged))
            continue
        if not apply:
            would_restore_paths.append(os.fspath(original))
            continue
        owner_name = original_name[:-len(".scratch")]
        owners = owners_by_name.get(owner_name, set())
        lock_index = {}
        for dispatch_id in owners:
            try:
                lock_index[dispatch_id] = goalflight_dispatch._resume_lock_path_info(
                    by_id[dispatch_id], dispatch_id,
                )
            except Exception:
                lock_index[dispatch_id] = (None, True)
        acquired = _lock_users(owners, lock_index, set())
        if acquired is None:
            conflicts.append(os.fspath(staged))
            continue
        fds, _held_paths = acquired
        try:
            if _deadline_reached(deadline) or os.path.lexists(original):
                conflicts.append(os.fspath(staged))
                continue
            current = staged.lstat()
            if (current.st_dev, current.st_ino) != (root.st_dev, root.st_ino):
                conflicts.append(os.fspath(staged))
                continue
            # Exclusive rename is Darwin-only; keep and report elsewhere.
            import goalflight_worktree_gc

            goalflight_worktree_gc._rename_exclusive(staged, original)
            restored_paths.add(os.path.abspath(original))
        except (ImportError, OSError):
            conflicts.append(os.fspath(staged))
        finally:
            _release_locks(fds)
    return restored_paths, conflicts, would_restore_paths

_PROCESS_SNAPSHOT_UNSET = object()

def _scratch_process_group_probe(
    record: dict[str, Any], *, identity_probe: IdentityProbe | None = None,
    process_snapshot: list[dict[str, Any]] | None | object = _PROCESS_SNAPSHOT_UNSET,
    require_producer_tokens: bool = False,
) -> tuple[bool | None, bool]:
    """Return group liveness and whether every recorded producer identity is dead.

    A bare PGID can be reused after its recorded worker exits. Match every
    recorded producer by the dispatcher's PID/start-token rule, and enumerate
    a group only when the record has the dispatcher's complete group contract.
    The second value is false if a recorded producer identity is missing,
    malformed, live, or indeterminate; only true permits the legacy census
    fallback when the group contract itself is incomplete.
    """
    import goalflight_dispatch

    if process_snapshot is _PROCESS_SNAPSHOT_UNSET:
        process_snapshot = goalflight_dispatch._process_snapshot()
    identity_probe = identity_probe or goalflight_ledger.identity_matches
    raw_pgid = record.get("worker_pgid")
    if raw_pgid in (None, ""):
        return None, False
    try:
        pgid = int(raw_pgid)
    except (TypeError, ValueError):
        return None, False
    if pgid <= 0:
        return None, False

    probes = [(record.get("worker_pid"), record.get("worker_identity"))]
    descendants = record.get("producer_descendants")
    if descendants is not None:
        if not isinstance(descendants, list):
            return None, False
        for descendant in descendants:
            if not isinstance(descendant, dict):
                return None, False
            probes.append((descendant.get("pid"), descendant.get("identity")))

    def status_for(pid: object, identity: object) -> str:
        if pid in (None, ""):
            return "indeterminate"
        try:
            live, reason = identity_probe({
                "worker_pid": pid,
                "worker_identity": identity if isinstance(identity, dict) else {},
                "claimant_pid": None, "claimant_identity": None,
                "controller_pid": None, "controller_identity": None,
            })
        except Exception:
            return "indeterminate"
        reason = str(reason).strip().lower()
        if live:
            return "live"
        if reason in _DEAD_REASONS or reason.startswith("pid_reused_"):
            return "dead"
        return "indeterminate"

    for pid, identity in probes:
        if pid in (None, ""):
            return None, False
        if require_producer_tokens and (
            not isinstance(identity, dict) or not identity.get("start_token")
        ):
            return None, False
        if identity_probe is goalflight_ledger.identity_matches:
            status, _reason = goalflight_dispatch._queue_claim_identity_status(
                pid, identity,
            )
        else:
            status = status_for(pid, identity)
        if status == "live":
            return True, False
        if status == "indeterminate":
            return None, False

    group_leader_identity = record.get("worker_group_leader_identity")
    if group_leader_identity is not None:
        if not isinstance(group_leader_identity, dict):
            return None, False
        if str(group_leader_identity.get("pid")) != str(pgid):
            return None, False
        if identity_probe is goalflight_ledger.identity_matches:
            leader_status, _leader_reason = goalflight_dispatch._queue_claim_identity_status(
                pgid, group_leader_identity,
            )
        else:
            leader_status = status_for(pgid, group_leader_identity)
        if leader_status == "live":
            return True, False
        if leader_status == "indeterminate":
            return None, False
    else:
        worker_identity = record.get("worker_identity")
        if isinstance(worker_identity, dict) and str(worker_identity.get("pid")) == str(pgid):
            group_leader_identity = worker_identity
    if (
        not isinstance(group_leader_identity, dict)
        or not group_leader_identity.get("start_token")
        or str(group_leader_identity.get("pid")) != str(pgid)
    ):
        return None, True

    if not goalflight_dispatch._producer_set_contract_enumerable(record):
        return None, True
    if process_snapshot is None:
        return None, False
    producer_set = goalflight_dispatch.enumerate_token_producers(
        goalflight_dispatch._entry_with_record_identity(
            {}, record, prefer_record=True,
        ),
        process_snapshot=process_snapshot,
    )
    if producer_set.state is goalflight_dispatch.ProducerSetState.LIVE:
        return None, False
    if producer_set.state is goalflight_dispatch.ProducerSetState.INDETERMINATE:
        return None, False
    return False, True


def _scratch_process_group_alive(
    record: dict[str, Any], *, identity_probe: IdentityProbe | None = None,
    process_snapshot: list[dict[str, Any]] | None | object = _PROCESS_SNAPSHOT_UNSET,
) -> bool | None:
    """Return true for a proven producer, false for an inactive set, else unknown."""
    return _scratch_process_group_probe(
        record, identity_probe=identity_probe, process_snapshot=process_snapshot,
    )[0]

def _scan_dispatch_artifacts(
    by_id: dict[str, dict[str, Any]], *, homes_dir: Path, dispatch_dir: Path,
    pidfile_dir: Path, walked_files: list[int] | None = None,
    skip_scratch: bool = False,
    premeasured_homes: dict[str, dict[str, Any]] | None = None,
    deadline: float | None = None,
    scan_status: dict[str, bool] | None = None,
) -> tuple[dict[str, dict[str, Any]], dict[str, tuple[Path | None, bool]]]:
    import goalflight_codex_sessions, goalflight_engine_sessions
    artifacts: dict[str, dict[str, Any]] = dict(premeasured_homes or {})
    locks: dict[str, tuple[Path | None, bool]] = {}
    rollout_indexes: dict[Path, dict[str, Path]] = {}

    def expired() -> bool:
        if deadline is None or time.monotonic() < deadline:
            return False
        if scan_status is not None:
            scan_status["complete"] = False
        return True

    if scan_status is not None:
        scan_status["complete"] = True
    # Size all homes before optional account rollout indexes. The complete home
    # total is required for the retention budget even if the later artifact
    # census reaches its deadline.
    if premeasured_homes is None and homes_dir.is_dir() and not homes_dir.is_symlink():
        with os.scandir(homes_dir) as entries:
            for entry in entries:
                if expired():
                    return artifacts, locks
                path = Path(entry.path)
                _add_artifact(
                    artifacts, path, "home", {path.name},
                    walked_files=walked_files, deadline=deadline,
                )
                if expired():
                    return artifacts, locks
    for record in by_id.values():
        if expired():
            return artifacts, locks
        engine = goalflight_engine_sessions.resume_engine(record.get("engine") or record.get("agent"))
        if engine != "codex":
            continue
        owner_record = by_id.get(str(record.get("codex_home_owner_dispatch_id") or record.get("dispatch_id")), {})
        account = record.get("effective_account") or record.get("account") or owner_record.get("effective_account") or owner_record.get("account")
        account_home = goalflight_codex_sessions.canonical_account_home(account)
        if account_home is None or account_home in rollout_indexes:
            continue
        try:
            rollout_indexes[account_home] = goalflight_codex_sessions.rollout_index(
                account_home, deadline=deadline,
            )
        except TimeoutError:
            if scan_status is not None:
                scan_status["complete"] = False
            return artifacts, locks
    if dispatch_dir.is_dir() and not dispatch_dir.is_symlink():
        with os.scandir(dispatch_dir) as entries:
            for entry in entries:
                if expired():
                    return artifacts, locks
                path = Path(entry.path)
                if path.name.endswith(".scratch"):
                    if skip_scratch:
                        continue
                    scratch_name = path.name[:-len(".scratch")]
                    owners = {
                        dispatch_id for dispatch_id in by_id
                        if goalflight_compat.safe_dispatch_filename(dispatch_id) == scratch_name
                    }
                    _add_artifact(
                        artifacts, path, "scratch", owners, walked_files=walked_files,
                        deadline=deadline,
                    )
                    if expired():
                        return artifacts, locks
                    continue
                matched = next(((suffix, kind) for suffix, kind in _DISPATCH_FILES if path.name.endswith(suffix)), None)
                if matched:
                    suffix, kind = matched
                    _add_artifact(
                        artifacts, path, kind, {path.name[:-len(suffix)]},
                        walked_files=walked_files, deadline=deadline,
                    )
                    if expired():
                        return artifacts, locks
    for dispatch_id, record in by_id.items():
        if expired():
            return artifacts, locks
        for field, kind in _RECORDED_PATH_FIELDS:
            if expired():
                return artifacts, locks
            path = _dispatch_path(record.get(field), dispatch_dir)
            if path is not None:
                _add_artifact(
                    artifacts, path, kind, {dispatch_id},
                    walked_files=walked_files, deadline=deadline,
                )
                if expired():
                    return artifacts, locks
        session_path, lock, lock_required = _session_artifact(
            record, by_id, homes_dir=homes_dir, dispatch_dir=dispatch_dir,
            rollout_indexes=rollout_indexes,
        )
        locks[dispatch_id] = (lock, lock_required)
        if session_path is not None:
            _add_artifact(
                artifacts, session_path,
                "grok_session" if session_path.is_dir() else "rollout",
                {dispatch_id}, walked_files=walked_files, deadline=deadline,
            )
            if expired():
                return artifacts, locks
    if pidfile_dir.is_dir() and not pidfile_dir.is_symlink():
        for path in pidfile_dir.glob("*.bashtail.*.jsonl"):
            if expired():
                return artifacts, locks
            try:
                payload = json.loads(path.read_text(encoding="utf-8"))
            except (OSError, UnicodeDecodeError, json.JSONDecodeError):
                payload = None
            owner = payload.get("dispatch_id") or payload.get("session_id") if isinstance(payload, dict) else None
            _add_artifact(
                artifacts, path, "pidfile",
                {owner} if isinstance(owner, str) and owner else set(),
                walked_files=walked_files, deadline=deadline,
            )
            if expired():
                return artifacts, locks
    return artifacts, locks

def _lock_users(ids: set[str], lock_index: dict[str, tuple[Path | None, bool]], held: set[str] | None = None) -> tuple[list[int], set[str]] | None:
    if fcntl is None:
        return None
    held_paths = set(held or ())
    fds: list[int] = []
    try:
        paths = set()
        for dispatch_id in ids:
            path, required = lock_index.get(dispatch_id, (None, False))
            if required and path is None:
                raise OSError("resume lock path is unknown")
            if path is not None and str(path) not in held_paths:
                paths.add(path)
        for path in sorted(paths, key=str):
            path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
            fd = os.open(path, os.O_CREAT | os.O_RDWR, 0o600)
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except OSError:
                os.close(fd)
                raise
            fds.append(fd)
            held_paths.add(str(path))
        return fds, held_paths
    except OSError:
        for fd in fds:
            with contextlib.suppress(OSError):
                fcntl.flock(fd, fcntl.LOCK_UN)
                os.close(fd)
        return None


def _resume_lock_path_snapshot(
    records_by_id: dict[str, dict[str, Any]], ids: set[str], *,
    deadline: float | None,
) -> tuple[dict[str, tuple[Path | None, bool]] | None, float | None]:
    """Capture current resume-lock paths with a 20 s age measured from start."""
    import goalflight_dispatch

    def capture() -> tuple[dict[str, tuple[Path | None, bool]] | None, float]:
        started = time.monotonic()
        snapshot: dict[str, tuple[Path | None, bool]] = {}
        for dispatch_id in ids:
            if _deadline_reached(deadline):
                return None, started
            record = records_by_id.get(dispatch_id)
            if record is None:
                snapshot[dispatch_id] = (None, True)
                continue
            try:
                snapshot[dispatch_id] = goalflight_dispatch._resume_lock_path_info(
                    record, dispatch_id,
                )
            except Exception:
                snapshot[dispatch_id] = (None, True)
        return snapshot, started

    snapshot, started = capture()
    if snapshot is None:
        return None, None
    if time.monotonic() - started > _DISPATCH_SCRATCH_LSOF_MAX_AGE_SECONDS:
        snapshot, started = capture()
        if snapshot is None or time.monotonic() - started > _DISPATCH_SCRATCH_LSOF_MAX_AGE_SECONDS:
            return None, None
    return snapshot, started

def _release_locks(fds: list[int]) -> None:
    for fd in fds:
        with contextlib.suppress(OSError):
            fcntl.flock(fd, fcntl.LOCK_UN)
            os.close(fd)

def _evaluate_records(
    records: list[dict[str, Any]], *, now: dt.datetime, probe: IdentityProbe,
) -> tuple[dict[str, dict[str, Any]], dict[str, dict[str, Any]], dict[str, set[str]]]:
    by_id, children = _relationships(records)
    evaluations = {
        key: _evaluate_record(
            row, now=now, probe=probe,
            probe_nonterminal=any(
                isinstance(parent, str) and parent and parent != key
                for parent in (
                    row.get("parent_dispatch_id"),
                    row.get("codex_home_owner_dispatch_id"),
                )
            ),
        )
        for key, row in by_id.items()
    }
    active_live = set()
    active_unknown = set()
    for row in records:
        child_id = str(row.get("dispatch_id") or "")
        evaluation = evaluations.get(child_id, {})
        liveness = evaluation.get("liveness")
        parents = {
            parent for parent in (row.get("parent_dispatch_id"), row.get("codex_home_owner_dispatch_id"))
            if isinstance(parent, str) and parent and parent != child_id
        }
        terminal_without_worker = (
            goalflight_dispatch_states.is_terminal_state(row.get("state"))
            and goalflight_ledger.prelaunch_without_worker_evidence(row)
        )
        if liveness == "live_worker":
            active_live.update(parents)
        elif (
            liveness not in _DEAD_REASONS
            and not str(liveness or "").startswith("pid_reused_")
            and not terminal_without_worker
        ):
            active_unknown.update(parents)
    for parent in active_unknown - active_live:
        if parent in evaluations:
            evaluations[parent] = {
                **evaluations[parent], "eligible": False,
                "reason": "resume_child_liveness_indeterminate",
            }
    for parent in active_live:
        if parent in evaluations:
            evaluations[parent] = {**evaluations[parent], "eligible": False, "reason": "active_resume_child"}
    return by_id, evaluations, children

def _minimum_age_for_artifact(kind: str) -> dt.timedelta:
    return DISPATCH_SCRATCH_MINIMUM_AGE if kind == "scratch" else DISPATCH_ARTIFACT_MINIMUM_AGE

def _candidate_record_is_eligible(
    evaluation: dict[str, Any], minimum_age: dt.timedelta,
) -> bool:
    if evaluation.get("eligible"):
        return True
    return (
        evaluation.get("reason") == "inside_minimum_age"
        and evaluation.get("age_seconds", -1) >= minimum_age.total_seconds()
    )

def _candidate(
    refs: set[str], by_id: dict[str, dict[str, Any]], evaluations: dict[str, dict[str, Any]],
    children: dict[str, set[str]], *, minimum_age: dt.timedelta = DISPATCH_ARTIFACT_MINIMUM_AGE,
) -> tuple[set[str], dt.datetime] | None:
    ids = _lineage_ids(refs, by_id, children)
    if not ids or any(
        not _candidate_record_is_eligible(evaluations.get(item, {}), minimum_age)
        for item in ids
    ):
        return None
    return ids, max(evaluations[item]["ended_at"] for item in ids)


def _record_keep_refs(record: dict[str, Any]) -> set[str]:
    refs: set[str] = set()
    pending: list[Any] = [record]
    while pending:
        value = pending.pop()
        if isinstance(value, dict):
            for key, child in value.items():
                if "keep_ref" in str(key).lower():
                    if isinstance(child, str) and child.strip():
                        refs.add(child.strip())
                    elif isinstance(child, (dict, list, tuple)):
                        pending.append(child)
                elif isinstance(child, (dict, list, tuple)):
                    pending.append(child)
        elif isinstance(value, (list, tuple)):
            pending.extend(value)
    return refs


def _dispatch_gc_pins(
    dispatch_dir: Path, records: list[dict[str, Any]],
    *, deadline: float | None = None,
) -> tuple[set[str] | None, list[str], set[str]]:
    path = dispatch_dir / DISPATCH_GC_PIN_FILE
    errors: list[str] = []
    try:
        mode = path.lstat().st_mode
    except FileNotFoundError:
        pins: set[str] = set()
    except OSError:
        return None, [f"pin file unreadable: {path}"], set()
    else:
        if not stat_module.S_ISREG(mode):
            return None, [f"pin file is not regular: {path}"], set()
        try:
            pins = {
                value
                for line in path.read_text(encoding="utf-8").splitlines()
                if (value := line.split("#", 1)[0].strip())
            }
        except (OSError, UnicodeDecodeError):
            return None, [f"pin file unreadable: {path}"], set()

    by_id, children = _relationships(records)
    records_by_root: dict[Path, set[str]] = {}
    root_error_dispatch_ids: set[str] = set()
    roots = _project_roots(
        records, errors, records_by_root=records_by_root,
        root_error_dispatch_ids=root_error_dispatch_ids,
        deadline=deadline,
    )
    unknown_dispatch_ids = set(root_error_dispatch_ids)
    root_by_dispatch: dict[str, set[Path]] = {}
    for root, dispatch_ids in records_by_root.items():
        for dispatch_id in dispatch_ids:
            root_by_dispatch.setdefault(dispatch_id, set()).add(root)
    for record in records:
        dispatch_id = record.get("dispatch_id")
        raw_root = record.get("project_root")
        if isinstance(dispatch_id, str) and (
            not isinstance(raw_root, str) or not raw_root.strip()
        ):
            unknown_dispatch_ids.add(dispatch_id)
            errors.append(f"{dispatch_id}: project root is missing from record")
    refs_by_root: dict[Path, dict[str, set[str]]] = {}
    pinned_heads_by_root: dict[Path, set[str]] = {}
    git_env = os.environ.copy()
    git_env["GIT_OPTIONAL_LOCKS"] = "0"
    roots_sorted = sorted(roots, key=os.fspath)
    for root_index, root in enumerate(roots_sorted):
        if deadline is not None and time.monotonic() >= deadline:
            errors.append("keep refs unreadable: snapshot deadline reached")
            for remaining_root in roots_sorted[root_index:]:
                unknown_dispatch_ids.update(records_by_root.get(remaining_root, set()))
            break
        try:
            proc = goalflight_subprocess.run_with_deadline(
                [
                    "git", "-C", str(root), "-c", "core.fsmonitor=false",
                    "for-each-ref", "--format=%(refname)%09%(objectname)",
                    "refs/keep/", "refs/goalflight/keep/",
                ],
                capture_output=True, text=True, encoding="utf-8", errors="replace",
                env=git_env, check=False, timeout=_PROJECT_ROOT_GIT_TIMEOUT_SECONDS,
                deadline=deadline,
            )
        except (OSError, subprocess.SubprocessError) as exc:
            errors.append(f"{root}: keep refs unreadable: {type(exc).__name__}: {exc}")
            unknown_dispatch_ids.update(records_by_root.get(root, set()))
            continue
        if proc.returncode != 0:
            detail = (proc.stderr or proc.stdout).strip() or f"git exited {proc.returncode}"
            errors.append(f"{root}: keep refs unreadable: {detail}")
            unknown_dispatch_ids.update(records_by_root.get(root, set()))
            continue
        refs_by_name: dict[str, set[str]] = {}
        pinned_heads: set[str] = set()
        for line in proc.stdout.splitlines():
            ref, separator, head = line.partition("\t")
            if not separator or not ref.startswith(("refs/keep/", "refs/goalflight/keep/")):
                errors.append(f"{root}: malformed keep ref listing")
                unknown_dispatch_ids.update(records_by_root.get(root, set()))
                break
            refs_by_name.setdefault(ref, set()).add(head.strip())
            pinned_heads.add(head.strip())
        refs_by_root[root] = refs_by_name
        pinned_heads_by_root[root] = pinned_heads

    directly_pinned = set(pins)
    for dispatch_id, record in by_id.items():
        record_roots = root_by_dispatch.get(dispatch_id, set())
        if len(record_roots) != 1:
            unknown_dispatch_ids.add(dispatch_id)
            continue
        root = next(iter(record_roots))
        refs_by_name = refs_by_root.get(root)
        pinned_heads = pinned_heads_by_root.get(root)
        if refs_by_name is None or pinned_heads is None:
            unknown_dispatch_ids.add(dispatch_id)
            continue
        # Keep refs are repository-local: a different project's refs cannot
        # preserve this record's worktree head or recorded ref in its own repo.
        # Therefore an unreadable root only makes records rooted there unknown.
        if _record_keep_refs(record) & refs_by_name.keys():
            directly_pinned.add(dispatch_id)
            continue
        heads = {
            str(record.get(field)).strip()
            for field in ("worktree_head", "worktree_base")
            if isinstance(record.get(field), str) and record.get(field)
        }
        if heads & pinned_heads:
            directly_pinned.add(dispatch_id)

    for dispatch_id in tuple(directly_pinned):
        if dispatch_id not in by_id:
            continue
        lineage = _lineage_ids({dispatch_id}, by_id, children)
        if lineage is None:
            # The pinned row cannot be safely expanded through a missing
            # ledger record, but that uncertainty is confined to its lineage.
            pins.add(dispatch_id)
            unknown_dispatch_ids.add(dispatch_id)
            errors.append(f"pinned dispatch lineage is incomplete: {dispatch_id}")
            continue
        pins.update(lineage)
    return pins, errors, unknown_dispatch_ids


def _dispatch_gc_path_safe(path: Path, dispatch_dir: Path) -> tuple[bool, str]:
    parent_fd = None
    try:
        parent_fd, name = _open_dispatch_parent(path, dispatch_dir)
        root_stat = os.stat(name, dir_fd=parent_fd, follow_symlinks=False)
        if stat_module.S_ISLNK(root_stat.st_mode):
            return False, "symlink_refused"
        if stat_module.S_ISDIR(root_stat.st_mode):
            child_fd = os.open(name, _directory_open_flags(), dir_fd=parent_fd)
            try:
                opened = os.fstat(child_fd)
                if (opened.st_dev, opened.st_ino) != (root_stat.st_dev, root_stat.st_ino):
                    return False, "path_changed"
                return _directory_tree_safe(child_fd)
            finally:
                os.close(child_fd)
        return True, ""
    except (OSError, RuntimeError, ValueError) as exc:
        return False, f"path_unreadable:{type(exc).__name__}"
    finally:
        if parent_fd is not None:
            os.close(parent_fd)


def _directory_open_flags() -> int:
    nofollow = getattr(os, "O_NOFOLLOW", None)
    if nofollow is None:
        raise OSError("O_NOFOLLOW is unavailable")
    return os.O_RDONLY | getattr(os, "O_DIRECTORY", 0) | nofollow


def _open_directory_nofollow(path: Path) -> int:
    absolute = Path(os.path.abspath(path))
    flags = _directory_open_flags()
    parts = absolute.parts
    fd = os.open(parts[0], flags)
    try:
        for part in parts[1:]:
            child_fd = os.open(part, flags, dir_fd=fd)
            os.close(fd)
            fd = child_fd
        return fd
    except BaseException:
        os.close(fd)
        raise


def _open_dispatch_parent(path: Path, dispatch_dir: Path) -> tuple[int, str]:
    root = Path(os.path.abspath(dispatch_dir))
    absolute = Path(os.path.abspath(path))
    relative = absolute.relative_to(root)
    if not relative.parts or any(part in {"", ".", ".."} for part in relative.parts):
        raise ValueError("artifact path is not below dispatch root")
    if stat_module.S_ISLNK(root.lstat().st_mode):
        raise OSError("dispatch root is a symlink")
    fd = _open_directory_nofollow(root)
    try:
        for part in relative.parts[:-1]:
            child_fd = os.open(part, _directory_open_flags(), dir_fd=fd)
            os.close(fd)
            fd = child_fd
        return fd, relative.parts[-1]
    except BaseException:
        os.close(fd)
        raise


def _directory_tree_safe(
    directory_fd: int, *, newest_mtime: list[float] | None = None,
    allocated_bytes: list[int] | None = None,
    deadline: float | None = None, max_entries: int | None = None,
) -> tuple[bool, str]:
    bounded = newest_mtime is not None or deadline is not None or max_entries is not None
    walk_deadline = time.monotonic() + DISPATCH_SCRATCH_WALK_TIMEOUT_SECONDS if bounded else None
    if deadline is not None:
        walk_deadline = min(deadline, walk_deadline) if walk_deadline is not None else deadline
    entries = [1]

    def note_mtime(info: os.stat_result) -> None:
        if newest_mtime is None:
            return
        if newest_mtime:
            newest_mtime[0] = max(newest_mtime[0], info.st_mtime)
        else:
            newest_mtime.append(info.st_mtime)

    def note_size(info: os.stat_result) -> None:
        if allocated_bytes is not None:
            size = info.st_blocks * 512 if hasattr(info, "st_blocks") else info.st_size
            if allocated_bytes:
                allocated_bytes[0] += size
            else:
                allocated_bytes.append(size)

    def walk(fd: int, *, is_root: bool = False) -> tuple[bool, str]:
        if walk_deadline is not None and time.monotonic() >= walk_deadline:
            return False, "walk_timeout"
        try:
            root_info = os.fstat(fd)
            note_mtime(root_info)
            if is_root:
                note_size(root_info)
            names = os.listdir(fd)
        except OSError as exc:
            return False, f"path_unreadable:{type(exc).__name__}"
        for name in names:
            if walk_deadline is not None and time.monotonic() >= walk_deadline:
                return False, "walk_timeout"
            if max_entries is not None and entries[0] >= max_entries:
                return False, "walk_entry_limit"
            entries[0] += 1
            try:
                before = os.stat(name, dir_fd=fd, follow_symlinks=False)
                note_mtime(before)
                note_size(before)
                if stat_module.S_ISLNK(before.st_mode):
                    continue
                if not stat_module.S_ISDIR(before.st_mode):
                    continue
                child_fd = os.open(name, _directory_open_flags(), dir_fd=fd)
                try:
                    opened = os.fstat(child_fd)
                    if (opened.st_dev, opened.st_ino) != (before.st_dev, before.st_ino):
                        return False, "path_changed"
                    safe, reason = walk(child_fd)
                    if not safe:
                        return safe, reason
                finally:
                    os.close(child_fd)
            except OSError as exc:
                return False, f"path_unreadable:{type(exc).__name__}"
        return True, ""

    return walk(directory_fd, is_root=True)


def _dispatch_gc_decision(
    path: Path,
    refs: set[str],
    *,
    by_id: dict[str, dict[str, Any]],
    evaluations: dict[str, dict[str, Any]],
    children: dict[str, set[str]],
    pins: set[str] | None,
    unknown_dispatch_ids: set[str],
    dispatch_dir: Path,
    now: dt.datetime,
    minimum_age: dt.timedelta,
    resumability_cache: dict[str, bool | None],
    identity_probe: IdentityProbe,
    allow_published_archive: bool = False,
    resume_context: dict | None = None,
    process_snapshot: list[dict[str, Any]] | None | object = _PROCESS_SNAPSHOT_UNSET,
) -> tuple[str, str, tuple[set[str], dt.datetime] | None, str | None]:
    if pins is None:
        return "skipped_unknown", "pin_file_unreadable", None, None
    ids = _lineage_ids(refs, by_id, children)
    if not ids:
        return "skipped_unknown", "missing_lineage", None, None
    if ids & unknown_dispatch_ids:
        return "skipped_unknown", "project_root_unreadable", None, None
    lineage_records: dict[str, dict[str, Any]] = {}
    for dispatch_id in ids:
        record = by_id.get(dispatch_id)
        if record is None:
            return "skipped_unknown", "missing_record", None, None
        state = record.get("state")
        evaluation = evaluations.get(dispatch_id, {})
        if evaluation.get("reason") == "active_resume_child":
            return "skipped_live", "active_resume_child", None, None
        if evaluation.get("reason") == "resume_child_liveness_indeterminate":
            return "skipped_unknown", "resume_child_liveness_indeterminate", None, None
        liveness = str(evaluation.get("liveness") or "")
        if not goalflight_dispatch_states.is_terminal_state(state):
            if isinstance(state, str) and state in _KNOWN_NONTERMINAL_STATES:
                if not record.get("worker_pid"):
                    return "skipped_unknown", "orphaned_non_terminal", None, None
                if liveness == "liveness_not_checked":
                    _inactive, liveness = _identity_inactive(record, identity_probe)
                if liveness == "live_worker":
                    return "skipped_live", "live_worker", None, None
                if liveness in _DEAD_REASONS or liveness.startswith("pid_reused_"):
                    return "skipped_unknown", "orphaned_non_terminal", None, None
                return "skipped_unknown", liveness or "liveness_indeterminate", None, None
            return "skipped_unknown", "missing_or_unknown_state", None, None
        if (
            liveness == "liveness_indeterminate"
            and goalflight_ledger.prelaunch_without_worker_evidence(record)
        ):
            # Reuse the dispatcher's proof that no spawn was attempted. A
            # terminal row without that proof may have an unpublished worker.
            liveness = "dead"
        if liveness == "live_worker":
            return "skipped_live", liveness, None, None
        if liveness not in _DEAD_REASONS and not liveness.startswith("pid_reused_"):
            return "skipped_unknown", liveness or "liveness_indeterminate", None, None
        lineage_records[dispatch_id] = record

    resumability = {
        dispatch_id: _dispatch_gc_is_resumable(
            record, resumability_cache,
            resume_context=resume_context,
        )
        for dispatch_id, record in lineage_records.items()
    }
    if any(value is None for value in resumability.values()):
        return "skipped_unknown", "resumability_indeterminate", None, None
    terminal_times: list[dt.datetime] = []
    age_source = "ended_at"
    for dispatch_id in ids:
        record = lineage_records[dispatch_id]
        is_resumable = resumability.get(dispatch_id)
        if is_resumable is None:
            return "skipped_unknown", "resumability_indeterminate", None, None
        if is_resumable:
            return "skipped_resumable", "resumable", None, None
        raw_ended_at = record.get("ended_at")
        if raw_ended_at in (None, ""):
            try:
                terminal_at = dt.datetime.fromtimestamp(
                    path.lstat().st_mtime, tz=dt.timezone.utc,
                )
            except OSError as exc:
                return "skipped_unknown", f"mtime_unreadable:{type(exc).__name__}", None, None
            age_source = "mtime"
        else:
            terminal_at = _parse_ended_at(record)
            if terminal_at is None:
                return "skipped_unknown", "invalid_ended_at", None, None
        terminal_times.append(terminal_at)
        if now - terminal_at < minimum_age:
            return "skipped_recent", "inside_retention_window", None, age_source
        process_group_live = _scratch_process_group_alive(
            record, identity_probe=identity_probe,
            process_snapshot=process_snapshot,
        )
        if process_group_live is True:
            return "skipped_live", "worker_process_group_alive", None, age_source
        if process_group_live is None:
            return "skipped_unknown", "process_group_liveness_indeterminate", None, age_source
    if ids & pins:
        return "skipped_pinned", "keep_ref_or_pin_file", None, age_source
    if (
        not allow_published_archive
        and os.path.lexists(Path(str(path) + ".gz"))
    ):
        return "skipped_unknown", "compressed_destination_exists", None, age_source
    safe, reason = _dispatch_gc_path_safe(path, dispatch_dir)
    if not safe:
        return "skipped_unsafe", reason, None, age_source
    expected_type = stat_module.S_ISREG
    try:
        mode = path.lstat().st_mode
    except OSError as exc:
        return "skipped_unknown", f"path_unreadable:{type(exc).__name__}", None, age_source
    if not expected_type(mode):
        return "skipped_unsafe", "unexpected_artifact_type", None, age_source
    return (
        "would_compress",
        f"terminal_past_{minimum_age.days}_days",
        (ids, max(terminal_times)),
        age_source,
    )


def _dispatch_gc_is_resumable(
    record: dict[str, Any], cache: dict[str, bool | None], *,
    resume_context: dict | None = None,
) -> bool | None:
    dispatch_id = str(record.get("dispatch_id") or "")
    if dispatch_id in cache:
        return cache[dispatch_id]
    if any(
        state in goalflight_dispatch_states.SALVAGE_NEEDED_STATES
        for state in (record.get("state"), record.get("terminal_state"))
        if isinstance(state, str)
    ):
        cache[dispatch_id] = True
        return True

    try:
        import goalflight_dispatch
    except Exception:
        cache[dispatch_id] = True
        return True

    # This is the validator called by the resume command itself. Treat
    # unexpected failures as resumable because the sweep cannot prove the
    # recorded session is disposable.
    try:
        if resume_context is None:
            goalflight_dispatch._validate_resume_source(dispatch_id)
        else:
            goalflight_dispatch._validate_resume_source(
                dispatch_id, _resume_context=resume_context,
            )
    except goalflight_dispatch.DispatchUsageError as exc:
        message = str(exc).lower()
        cache[dispatch_id] = (
            None
            if "liveness is indeterminate" in message
            or "record is unreadable" in message
            or "resume refused:" in message
            else False
        )
    except Exception:
        cache[dispatch_id] = True
    else:
        cache[dispatch_id] = True
    return cache[dispatch_id]


def _tail_compression_pair_pending(path: Path) -> bool:
    name = path.name
    if name.endswith(".tail.gz"):
        tail = path.with_name(name[:-3])
        archive = path
    elif name.endswith(".tail"):
        tail = path
        archive = path.with_name(name + ".gz")
    else:
        return False
    return os.path.lexists(tail) and os.path.lexists(archive)


def _compress_dispatch_tail(
    path: Path, dispatch_dir: Path,
    *, before_compress: Callable[[], None] | None = None,
    before_unlink: Callable[[], None] | None = None,
    before_delete: Callable[[], None] | None = None,
) -> int:
    parent_fd, name = _open_dispatch_parent(path, dispatch_dir)
    source_fd = -1
    temp_fd = -1
    temp_name = name + ".gz.tmp"
    destination_name = name + ".gz"
    temp_created = False
    producer_lock_held = False
    source_unlinked = False
    destination_identity: tuple[int, int] | None = None

    def source_unchanged(expected: os.stat_result) -> bool:
        try:
            current_fd = os.fstat(source_fd)
            current_path = os.stat(name, dir_fd=parent_fd, follow_symlinks=False)
        except OSError:
            return False
        identity = (expected.st_dev, expected.st_ino, expected.st_size, expected.st_mtime_ns)
        return all(
            (candidate.st_dev, candidate.st_ino, candidate.st_size, candidate.st_mtime_ns)
            == identity
            for candidate in (current_fd, current_path)
        )

    def fsync_archive_and_directory(archive_fd: int) -> None:
        os.fsync(archive_fd)
        os.fsync(parent_fd)

    try:
        source_fd = os.open(
            name, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0), dir_fd=parent_fd,
        )
        source_stat = os.fstat(source_fd)
        if not stat_module.S_ISREG(source_stat.st_mode):
            raise OSError("tail is not a regular file")
        if fcntl is None:
            raise OSError("tail_locked: flock is unavailable")
        try:
            fcntl.flock(source_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            raise OSError("tail_locked") from exc
        producer_lock_held = True

        if before_compress is not None:
            before_compress()

        try:
            archive_lstat = os.stat(
                destination_name, dir_fd=parent_fd, follow_symlinks=False,
            )
        except FileNotFoundError:
            recovery_fd = -1
        else:
            if not stat_module.S_ISREG(archive_lstat.st_mode):
                raise OSError("published tail archive is not a regular file")
            try:
                recovery_fd = os.open(
                    destination_name,
                    os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
                    | getattr(os, "O_NONBLOCK", 0),
                    dir_fd=parent_fd,
                )
            except FileNotFoundError:
                recovery_fd = -1
        if recovery_fd >= 0:
            try:
                archive_stat = os.fstat(recovery_fd)
                if not stat_module.S_ISREG(archive_stat.st_mode):
                    raise OSError("published tail archive is not a regular file")
                archive_identity = (
                    archive_stat.st_dev, archive_stat.st_ino,
                    archive_stat.st_size, archive_stat.st_mtime_ns,
                )
                if archive_stat.st_size == 0:
                    raise OSError("published tail archive has no gzip member")

                def archive_unchanged() -> bool:
                    try:
                        current_fd = os.fstat(recovery_fd)
                        current_path = os.stat(
                            destination_name, dir_fd=parent_fd,
                            follow_symlinks=False,
                        )
                    except OSError:
                        return False
                    return all(
                        (
                            current.st_dev, current.st_ino,
                            current.st_size, current.st_mtime_ns,
                        ) == archive_identity
                        for current in (current_fd, current_path)
                    )

                if not source_unchanged(source_stat) or not archive_unchanged():
                    raise OSError("published tail archive identity changed")
                try:
                    archive_file = os.fdopen(recovery_fd, "rb", closefd=False)
                    with archive_file:
                        with gzip.GzipFile(fileobj=archive_file, mode="rb") as archived:
                            while archived.read(1024 * 1024):
                                pass
                    os.lseek(source_fd, 0, os.SEEK_SET)
                    os.lseek(recovery_fd, 0, os.SEEK_SET)
                    source_file = os.fdopen(source_fd, "rb", closefd=False)
                    archive_file = os.fdopen(recovery_fd, "rb", closefd=False)
                    with source_file, archive_file:
                        with gzip.GzipFile(fileobj=archive_file, mode="rb") as archived:
                            while True:
                                source_chunk = source_file.read(1024 * 1024)
                                archive_chunk = archived.read(len(source_chunk) or 1)
                                # A byte-identical replacement preserves all source bytes.
                                if archive_chunk != source_chunk:
                                    raise OSError(
                                        "published tail archive does not match source"
                                    )
                                if not source_chunk:
                                    break
                except Exception as exc:
                    raise OSError(
                        "published tail archive does not match source"
                    ) from exc
                if not source_unchanged(source_stat) or not archive_unchanged():
                    raise OSError("tail changed while validating published archive")
                if before_unlink is not None:
                    before_unlink()
                if not source_unchanged(source_stat) or not archive_unchanged():
                    raise OSError("tail changed before source unlink")
                if before_delete is not None:
                    before_delete()
                if not source_unchanged(source_stat) or not archive_unchanged():
                    raise OSError("tail changed before source unlink")
                fsync_archive_and_directory(recovery_fd)
                if not source_unchanged(source_stat) or not archive_unchanged():
                    raise OSError("tail changed before source unlink")
                os.unlink(name, dir_fd=parent_fd)
                source_unlinked = True
                os.fsync(parent_fd)
                return (
                    archive_stat.st_blocks * 512
                    if hasattr(archive_stat, "st_blocks") else archive_stat.st_size
                )
            finally:
                os.close(recovery_fd)

        temp_fd = os.open(
            temp_name,
            os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0),
            0o600,
            dir_fd=parent_fd,
        )
        temp_created = True
        source_file = os.fdopen(source_fd, "rb", closefd=False)
        raw_file = os.fdopen(temp_fd, "wb")
        temp_fd = -1
        with source_file as source, raw_file as raw:
            with gzip.GzipFile(fileobj=raw, mode="wb", mtime=0) as compressed:
                shutil.copyfileobj(source, compressed, length=1024 * 1024)
            raw.flush()
            os.fsync(raw.fileno())
        if not source_unchanged(source_stat):
            raise OSError("tail changed during compression")
        try:
            os.stat(destination_name, dir_fd=parent_fd, follow_symlinks=False)
        except FileNotFoundError:
            pass
        else:
            raise FileExistsError(destination_name)
        os.replace(
            temp_name, destination_name,
            src_dir_fd=parent_fd, dst_dir_fd=parent_fd,
        )
        temp_created = False
        published = os.stat(destination_name, dir_fd=parent_fd, follow_symlinks=False)
        destination_identity = (published.st_dev, published.st_ino)
        published_fd = os.open(
            destination_name,
            os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
            | getattr(os, "O_NONBLOCK", 0),
            dir_fd=parent_fd,
        )
        try:
            opened = os.fstat(published_fd)
            if not stat_module.S_ISREG(opened.st_mode) or (
                opened.st_dev, opened.st_ino
            ) != destination_identity:
                raise OSError("published tail archive changed before sync")
            fsync_archive_and_directory(published_fd)
        finally:
            os.close(published_fd)
        # Check again after publishing: a writer can append between the first
        # post-copy check and the archive rename. Keep the source on any change.
        if not source_unchanged(source_stat):
            raise OSError("tail changed before source unlink")
        if before_unlink is not None:
            before_unlink()
        if not source_unchanged(source_stat):
            raise OSError("tail changed before source unlink")
        if before_delete is not None:
            before_delete()
        os.unlink(name, dir_fd=parent_fd)
        source_unlinked = True
        os.fsync(parent_fd)
        return published.st_blocks * 512 if hasattr(published, "st_blocks") else published.st_size
    except BaseException:
        if temp_created:
            with contextlib.suppress(OSError):
                os.unlink(temp_name, dir_fd=parent_fd)
        if destination_identity is not None and not source_unlinked:
            with contextlib.suppress(OSError):
                current = os.stat(destination_name, dir_fd=parent_fd, follow_symlinks=False)
                if (current.st_dev, current.st_ino) == destination_identity:
                    os.unlink(destination_name, dir_fd=parent_fd)
        raise
    finally:
        if temp_fd >= 0:
            os.close(temp_fd)
        if producer_lock_held:
            with contextlib.suppress(OSError):
                fcntl.flock(source_fd, fcntl.LOCK_UN)
        if source_fd >= 0:
            os.close(source_fd)
        os.close(parent_fd)


def _remove_dispatch_scratch(
    path: Path, dispatch_dir: Path, expected_root: os.stat_result, *,
    already_tombstoned: bool = False, deadline: float | None = None,
    tombstone_for: Path | None = None,
    on_identity_verified: Callable[[Path], None] | None = None,
    on_remove_error: Callable[[OSError], None] | None = None,
    before_tombstone: Callable[[], bool] | None = None,
    before_delete: Callable[[], bool] | None = None,
    on_restore_failed: Callable[[Path, Path], None] | None = None,
) -> bool:
    parent_fd = None
    child_fd = None
    tombstone = None
    renamed_to_tombstone = False
    identity_verified = already_tombstoned

    def restore_unverified_tombstone() -> None:
        if (
            parent_fd is None or tombstone is None or not renamed_to_tombstone
            or identity_verified
        ):
            return
        source_path = dispatch_dir / tombstone
        destination_path = dispatch_dir / name
        try:
            current = os.stat(tombstone, dir_fd=parent_fd, follow_symlinks=False)
            if (current.st_dev, current.st_ino) != (
                expected_root.st_dev, expected_root.st_ino,
            ):
                if on_restore_failed is not None:
                    on_restore_failed(source_path, destination_path)
                return
            try:
                os.stat(name, dir_fd=parent_fd, follow_symlinks=False)
            except FileNotFoundError:
                pass
            else:
                if on_restore_failed is not None:
                    on_restore_failed(source_path, destination_path)
                return
            try:
                # _rename_exclusive fails closed off Darwin; report instead of emulating.
                import goalflight_worktree_gc

                goalflight_worktree_gc._rename_exclusive(source_path, destination_path)
            except (ImportError, OSError):
                if on_restore_failed is not None:
                    on_restore_failed(source_path, destination_path)
        except OSError:
            if on_restore_failed is not None:
                on_restore_failed(source_path, destination_path)

    try:
        parent_fd, name = _open_dispatch_parent(path, dispatch_dir)
        before = os.stat(name, dir_fd=parent_fd, follow_symlinks=False)
        if (
            stat_module.S_ISLNK(before.st_mode)
            or not stat_module.S_ISDIR(before.st_mode)
            or (before.st_dev, before.st_ino)
            != (expected_root.st_dev, expected_root.st_ino)
            or before.st_uid != os.getuid()
            or before.st_mode & 0o077
        ):
            return False
        child_fd = os.open(name, _directory_open_flags(), dir_fd=parent_fd)
        opened = os.fstat(child_fd)
        if (opened.st_dev, opened.st_ino) != (before.st_dev, before.st_ino):
            return False
        source_is_staged = name.startswith(".scratch-staging-") and name.endswith(
            ".scratch",
        )
        tombstone_name = (
            name if source_is_staged
            else tombstone_for.name if tombstone_for is not None
            else name
        )
        tombstone = name if already_tombstoned else (
            f".{tombstone_name}.reaping-{opened.st_ino}-{time.time_ns()}-"
            f"{os.getpid()}-{time.monotonic_ns()}"
        )
        if not already_tombstoned:
            if _deadline_reached(deadline):
                return False
            try:
                os.stat(tombstone, dir_fd=parent_fd, follow_symlinks=False)
            except FileNotFoundError:
                pass
            else:
                return False
            if before_tombstone is not None and not before_tombstone():
                return False
            os.rename(name, tombstone, src_dir_fd=parent_fd, dst_dir_fd=parent_fd)
            renamed_to_tombstone = True
            renamed = os.stat(tombstone, dir_fd=parent_fd, follow_symlinks=False)
            if (renamed.st_dev, renamed.st_ino) != (opened.st_dev, opened.st_ino):
                restore_unverified_tombstone()
                return False
        if before_delete is not None and not before_delete():
            restore_unverified_tombstone()
            return False
        identity_verified = True
        if on_identity_verified is not None:
            on_identity_verified(dispatch_dir / tombstone)
        if not _remove_directory_contents(
            child_fd, deadline=deadline, on_remove_error=on_remove_error,
        ):
            return False
        current = os.stat(tombstone, dir_fd=parent_fd, follow_symlinks=False)
        if stat_module.S_ISLNK(current.st_mode) or (current.st_dev, current.st_ino) != (
            opened.st_dev, opened.st_ino,
        ):
            return False
        os.rmdir(tombstone, dir_fd=parent_fd)
        os.fsync(parent_fd)
        return True
    except OSError as exc:
        if on_remove_error is not None:
            on_remove_error(exc)
        restore_unverified_tombstone()
        return False
    finally:
        if child_fd is not None:
            os.close(child_fd)
        if parent_fd is not None:
            os.close(parent_fd)


def _remove_directory_contents(
    directory_fd: int, *, deadline: float | None = None,
    on_remove_error: Callable[[OSError], None] | None = None,
) -> bool:
    if _deadline_reached(deadline):
        return False
    try:
        names = os.listdir(directory_fd)
    except OSError as exc:
        if on_remove_error is not None:
            on_remove_error(exc)
        return False
    for name in names:
        if _deadline_reached(deadline):
            return False
        try:
            before = os.stat(name, dir_fd=directory_fd, follow_symlinks=False)
            if stat_module.S_ISDIR(before.st_mode):
                child_fd = os.open(name, _directory_open_flags(), dir_fd=directory_fd)
                try:
                    opened = os.fstat(child_fd)
                    if (opened.st_dev, opened.st_ino) != (before.st_dev, before.st_ino):
                        return False
                    if not _remove_directory_contents(
                        child_fd, deadline=deadline,
                        on_remove_error=on_remove_error,
                    ):
                        return False
                    current = os.stat(name, dir_fd=directory_fd, follow_symlinks=False)
                    if stat_module.S_ISLNK(current.st_mode) or (current.st_dev, current.st_ino) != (
                        opened.st_dev, opened.st_ino,
                    ):
                        return False
                    os.rmdir(name, dir_fd=directory_fd)
                finally:
                    os.close(child_fd)
            else:
                os.unlink(name, dir_fd=directory_fd)
        except OSError as exc:
            if on_remove_error is not None:
                on_remove_error(exc)
            return False
    return True


def _dispatch_gc_reclassify(
    report: dict[str, Any], old: str, new: str, size: int,
) -> None:
    classes = report["dispatch_gc"]["classes"]
    if old == new:
        return
    classes[old]["count"] -= 1
    classes[old]["bytes"] -= size
    classes[new]["count"] += 1
    classes[new]["bytes"] += size


def _dispatch_gc_reclassify_artifact(
    report: dict[str, Any], item: dict[str, Any], new: str, size: int,
) -> None:
    old = item.get(
        "dispatch_gc_class",
        "would_compress" if item["kind"] == "tail" else "would_remove",
    )
    _dispatch_gc_reclassify(report, old, new, size)
    item["dispatch_gc_class"] = new


def _count_reason(reasons: dict[str, int], reason: str) -> None:
    reasons[reason] = reasons.get(reason, 0) + 1


def _scan_legacy_scratch(
    root: Path, by_id: dict[str, dict[str, Any]],
    evaluations: dict[str, dict[str, Any]], children: dict[str, set[str]],
    unknown_record_names: set[str], *, walked_files: list[int] | None = None,
    deadline: float | None = None,
) -> tuple[dict[str, dict[str, Any]], dict[str, int]]:
    artifacts: dict[str, dict[str, Any]] = {}
    reasons: dict[str, int] = {}
    if root.is_symlink() or not root.is_dir():
        return artifacts, reasons
    try:
        for path in root.iterdir():
            if _deadline_reached(deadline):
                _count_reason(reasons, "sweep_deadline")
                break
            if path.name.startswith("-") and not path.is_symlink() and path.is_dir():
                _count_reason(reasons, "project_path_bucket")
                continue
            matches, unknown_owner = _legacy_owner_matches(path.name, by_id, unknown_record_names)
            if unknown_owner:
                _count_reason(reasons, "unknown_owner")
                continue
            if not matches:
                _count_reason(reasons, "unmapped")
                continue
            if len(matches) != 1:
                _count_reason(reasons, "multiple_owners")
                continue
            if path.is_symlink():
                _count_reason(reasons, "symlink")
                continue
            if not path.is_dir():
                _count_reason(reasons, "not_directory")
                continue
            dispatch_id = matches[0]
            related = _lineage_ids({dispatch_id}, by_id, children)
            if related is None:
                _count_reason(reasons, "missing_lineage")
                continue
            hold_reason = _cleanup_hold_reason(path, related)
            if hold_reason:
                _count_reason(reasons, hold_reason)
                continue
            if _candidate({dispatch_id}, by_id, evaluations, children) is None:
                ordered = [dispatch_id, *sorted(related - {dispatch_id})]
                reason = next(
                    (
                        evaluations[item].get("reason", "ineligible_owner")
                        for item in ordered
                        if not evaluations.get(item, {}).get("eligible")
                    ),
                    "ineligible_owner",
                )
                _count_reason(reasons, str(reason))
                continue
            _add_artifact(
                artifacts, path, "legacy_scratch", {dispatch_id},
                walked_files=walked_files, deadline=deadline,
            )
            key = os.path.abspath(path)
            if artifacts[key]["bytes"] is None:
                del artifacts[key]
                _count_reason(reasons, "size_scan_error")
    except OSError:
        return artifacts, {"scan_error": 1}
    return artifacts, reasons


def _process_ps_identity(pid: int, *, deadline: float | None = None) -> dict[str, Any] | None:
    """Read process identity and ancestry fields, never argv or environment."""
    remaining = None if deadline is None else deadline - time.monotonic()
    full_fields = "pid=,uid=,ppid=,pgid=,sess=,etime=,comm=,lstart="
    fallback_fields = "pid=,uid=,ppid=,pgid=,sess=,etime=,comm="

    def parse(output: str, *, has_start_time: bool) -> dict[str, Any] | None:
        fields = output.strip().split()
        if len(fields) < 7 or any(not field.isdigit() for field in fields[:5]):
            return None
        has_lstart = has_start_time and len(fields) >= 12
        metadata = {
            "uid": int(fields[1]), "ppid": int(fields[2]),
            "pgid": int(fields[3]), "sid": int(fields[4]),
            "elapsed_time": fields[5],
            "process_name": " ".join(fields[6:-5]) if has_lstart else " ".join(fields[6:]),
        }
        if has_lstart:
            metadata["start_time"] = " ".join(fields[-5:])
        return metadata

    def run(fields: str, *, timeout: float, call_deadline: float | None):
        return goalflight_subprocess.run_with_deadline(
            ["ps", "-p", str(pid), "-o", fields],
            capture_output=True, text=True, check=False,
            timeout=timeout, deadline=call_deadline,
        )

    timed_out = remaining is not None and remaining <= 0
    if not timed_out:
        timeout = min(5.0, remaining) if remaining is not None else 5.0
        try:
            result = run(full_fields, timeout=timeout, call_deadline=deadline)
        except subprocess.TimeoutExpired:
            timed_out = True
        except (OSError, subprocess.SubprocessError):
            return None
        else:
            if result.returncode != 0:
                return None
            parsed = parse(result.stdout or "", has_start_time=True)
            if parsed is not None:
                return parsed
            return None

    # A nearly exhausted census deadline must not turn a readable PPID into
    # unknown ancestry. Retry the small identity query once on its own budget.
    try:
        result = run(fallback_fields, timeout=1.0, call_deadline=None)
    except subprocess.TimeoutExpired:
        return {"_ps_timeout": True}
    except (OSError, subprocess.SubprocessError):
        return None
    if result.returncode != 0:
        return None
    return parse(result.stdout or "", has_start_time=False)


def _lsof_process_paths(pid: int, *, deadline: float | None = None) -> list[str] | None:
    """Return a complete, argument-free lsof path listing for one PID."""
    try:
        result = goalflight_subprocess.run_with_deadline(
            ["lsof", "-a", "-p", str(pid), "-Fpcfnt0"],
            capture_output=True, text=True, check=False,
            timeout=_LEGACY_SCRATCH_LSOF_TIMEOUT_SECONDS, deadline=deadline,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    if (
        result.returncode != 0
        or not goalflight_subprocess.lsof_stderr_is_mount_stat_warnings_only(
            result.stderr or "",
        )
        or not result.stdout.endswith("\n")
    ):
        return None
    paths: list[str] = []
    process_seen = False
    current_pid = ""
    for record in result.stdout[:-1].split("\n"):
        if not record.endswith("\0"):
            return None
        fields: dict[str, str] = {}
        order: list[str] = []
        for raw_field in record[:-1].split("\0"):
            if not raw_field or raw_field[0] not in {"p", "c", "f", "t", "n"}:
                return None
            code, value = raw_field[0], raw_field[1:]
            if code in fields:
                return None
            fields[code] = value
            order.append(code)
        if record.startswith("p"):
            if order != ["p", "c"] or not fields["p"].isdigit() or not fields["c"]:
                return None
            if int(fields["p"]) != pid or process_seen:
                return None
            process_seen = True
            current_pid = fields["p"]
            continue
        if (
            not record.startswith("f") or not process_seen or not current_pid
            or order not in (["f", "n"], ["f", "t", "n"])
            or not fields["f"]
        ):
            return None
        name = fields["n"]
        if name.endswith((": FD unavailable", ": process unavailable")):
            return None
        if os.path.isabs(name):
            paths.append(name.removesuffix(" (deleted)"))
        elif fields.get("t") not in _LSOF_NON_FILE_TYPES:
            return None
    return paths if process_seen else None


def _dispatch_worker_home_index(
    records: list[dict[str, Any]],
) -> dict[int, list[dict[str, str]]]:
    """Index recorded worker generations by PID and their recorded home/seat."""
    workers: dict[int, list[dict[str, str]]] = {}
    for record in records:
        if goalflight_ledger.terminal_state_for(
            record.get("state"), record.get("reason"),
        ) != "unknown":
            continue
        identity = record.get("expected_worker_identity") or record.get("worker_identity")
        raw_pid = record.get("worker_pid") or (
            identity.get("pid") if isinstance(identity, dict) else None
        )
        if not isinstance(identity, dict):
            identity = {}
        raw_dispatch_id = record.get("dispatch_id")
        if (
            isinstance(raw_pid, bool) or not str(raw_pid or "").isdigit()
            or not isinstance(raw_dispatch_id, (str, bytes))
        ):
            continue
        start_token = identity.get("start_token")
        if not isinstance(start_token, str):
            start_token = ""
        dispatch_id = _canonical_home_id(raw_dispatch_id)
        owner_id = _canonical_home_id(
            record.get("codex_home_owner_dispatch_id") or dispatch_id,
        )
        raw_home = record.get("codex_home")
        if isinstance(raw_home, str) and raw_home:
            home_id = _canonical_home_id(Path(raw_home).expanduser().name)
        else:
            home_id = owner_id
        worker_pgid = record.get("worker_pgid") or identity.get("pgid") or raw_pid
        if isinstance(worker_pgid, bool) or not str(worker_pgid).isdigit():
            worker_pgid = raw_pid
        workers.setdefault(int(raw_pid), []).append({
            "dispatch_id": dispatch_id, "home_id": home_id,
            "start_token": start_token,
            "worker_cwd": str(record.get("worker_cwd") or ""),
            "worker_pid": str(raw_pid),
            "worker_pgid": str(worker_pgid),
        })
    return workers


def _native_open_file_snapshot(
    keyed_paths: dict[str, Path],
    diagnostics: dict[str, Any],
    *, deadline: float | None = None,
    eligible_for_platform_eperm: bool | dict[str, bool] | None = False,
    previously_seen_processes: set[tuple[int, int, int]] | None = None,
    previously_unidentified_pids: set[int] | None = None,
    dispatch_workers: dict[int, list[dict[str, str]]] | None = None,
    candidate_home_ids: dict[str, str] | None = None,
    foreign_uid_paths_must_be_checked: bool = False,
    process_pids: set[int] | None = None,
    process_exemption_cache: dict[tuple[int, int, int, str, int, int], str] | None = None,
    allow_eperm_reprobe: bool = True,
    persistent_eperm_global: bool = False,
    allow_system_eperm_exemption: bool = True,
) -> dict[str, tuple[bool, str]] | None:
    """Read vnode descriptors through Darwin libproc; None means unavailable."""
    exemptions = (
        process_exemption_cache
        if process_exemption_cache is not None else {}
    )

    def exemption_cache_key(
        pid: int, bsd_info: Any, executable_path: str | None,
    ) -> tuple[int, int, int, str, int, int] | None:
        if bsd_info is None or not executable_path:
            return None
        try:
            executable_stat = os.stat(executable_path)
        except OSError:
            return None
        return (
            pid, int(bsd_info.start_sec), int(bsd_info.start_usec),
            executable_path, int(executable_stat.st_dev), int(executable_stat.st_ino),
        )

    def timed_out() -> dict[str, tuple[bool, str]]:
        diagnostics.update(backend="native", unavailable_reason="deadline")
        return {key: (False, "lsof_timeout") for key in keyed_paths}

    if _deadline_reached(deadline):
        return timed_out()
    if sys.platform != "darwin":
        diagnostics.update(backend="unavailable", unavailable_reason="not_darwin")
        return None
    try:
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
                ("open_flags", ctypes.c_uint32), ("status", ctypes.c_uint32),
                ("offset", ctypes.c_int64), ("file_type", ctypes.c_int32),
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
                ("gen", ctypes.c_uint32), ("rdev", ctypes.c_uint32),
                ("qspare", ctypes.c_int64 * 2),
            ]

        class Fsid(ctypes.Structure):
            _fields_ = [("val", ctypes.c_int32 * 2)]

        class VnodeInfo(ctypes.Structure):
            _fields_ = [
                ("stat", VInfoStat), ("vnode_type", ctypes.c_int),
                ("pad", ctypes.c_int), ("fsid", Fsid),
            ]

        class VnodeInfoPath(ctypes.Structure):
            _fields_ = [("info", VnodeInfo), ("path", ctypes.c_char * 1024)]

        class VnodeFdInfoWithPath(ctypes.Structure):
            _fields_ = [("file", ProcFileInfo), ("vnode", VnodeInfoPath)]

        class ProcVnodePathInfo(ctypes.Structure):
            _fields_ = [("cwd", VnodeInfoPath), ("root", VnodeInfoPath)]

        libproc = ctypes.CDLL("/usr/lib/libproc.dylib", use_errno=True)
        libproc.proc_listpids.argtypes = [
            ctypes.c_uint32, ctypes.c_uint32, ctypes.c_void_p, ctypes.c_int,
        ]
        libproc.proc_listpids.restype = ctypes.c_int
        libproc.proc_pidinfo.argtypes = [
            ctypes.c_int, ctypes.c_int, ctypes.c_uint64, ctypes.c_void_p, ctypes.c_int,
        ]
        libproc.proc_pidinfo.restype = ctypes.c_int
        libproc.proc_pidfdinfo.argtypes = [
            ctypes.c_int, ctypes.c_int, ctypes.c_int, ctypes.c_void_p, ctypes.c_int,
        ]
        libproc.proc_pidfdinfo.restype = ctypes.c_int
        libproc.proc_pidpath.argtypes = [ctypes.c_int, ctypes.c_void_p, ctypes.c_uint32]
        libproc.proc_pidpath.restype = ctypes.c_int
        libc = ctypes.CDLL("/usr/lib/libSystem.B.dylib", use_errno=True)
        libc.sysctl.argtypes = [
            ctypes.POINTER(ctypes.c_int), ctypes.c_uint, ctypes.c_void_p,
            ctypes.POINTER(ctypes.c_size_t), ctypes.c_void_p, ctypes.c_size_t,
        ]
        libc.sysctl.restype = ctypes.c_int
        process_listing_started = time.monotonic()
        process_listing_cpu_started = time.process_time()
        process_listing_calls = 0
        capacity = 1024
        while True:
            if _deadline_reached(deadline):
                return timed_out()
            pids = (ctypes.c_int * capacity)()
            # Only Codex-home censuses need to classify all UIDs. Other callers
            # keep the prior same-UID census because their paths are not all
            # protected by the private-home mode and owner checks.
            process_type, type_info = (
                (1, 0) if candidate_home_ids is not None else (4, os.getuid())
            )
            byte_count = libproc.proc_listpids(
                process_type, type_info, pids, ctypes.sizeof(pids),
            )
            process_listing_calls += 1
            if _deadline_reached(deadline):
                return timed_out()
            if byte_count <= 0:
                diagnostics.update(backend="unavailable", unavailable_reason="proc_listpids")
                return None
            if byte_count < ctypes.sizeof(pids):
                break
            capacity *= 2
            if capacity > 131072:
                diagnostics.update(backend="unavailable", unavailable_reason="pid_limit")
                return None
        process_listing_wall_seconds = time.monotonic() - process_listing_started
        process_listing_cpu_seconds = time.process_time() - process_listing_cpu_started

        process_failures: dict[str, int] = {}
        errno_histogram: dict[str, int] = {}
        failure_details: list[dict[str, Any]] = []
        descriptor_counts = {"non_vnode": 0, "empty_vnode_path": 0, "gone_vnode_fd": 0}
        failed_processes: set[int] = set()
        resolved_without_identity: set[int] = set()
        exited_during_read: set[int] = set()
        exited_before_read: set[int] = set()
        ps_timeout_pids: set[int] = set()
        ps_timeout_subjects: set[int] = set()
        reused_worker_pids: set[int] = set()
        bsd_info_errors: dict[int, int] = {}
        process_path_errors: dict[int, int] = {}
        pending_eperm: dict[int, dict[str, Any]] = {}
        open_keys: set[str] = set()
        unknown_keys: set[str] = set()
        process_count = 0
        process_identity_read_count = 0
        process_identities: list[tuple[int, int, int]] = []
        listed_pids: list[int] = []
        vnode_count = 0
        fd_enumeration_count = 0
        descriptor_info_read_count = 0
        ancestry_walk_count = 0
        eperm_reprobe_count = 0
        unidentified_process_skip_count = 0
        foreign_uid_exemption_count = 0
        apple_platform_exemption_count = 0
        root_keys_by_path: dict[bytes, set[str]] = {}
        for key, path in keyed_paths.items():
            lexical = os.fsencode(os.path.normpath(os.path.abspath(path)))
            real = os.fsencode(os.path.normpath(os.path.realpath(path)))
            root_keys_by_path.setdefault(lexical, set()).add(key)
            root_keys_by_path.setdefault(real, set()).add(key)
        environment_cache: dict[int, dict[bytes, bytes] | None] = {}
        home_ids_by_key = {
            key: (candidate_home_ids or {}).get(key, Path(path).name)
            for key, path in keyed_paths.items()
        }

        def process_ps_identity(pid: int) -> dict[str, Any] | None:
            metadata = _process_ps_identity(pid, deadline=deadline)
            if metadata is not None and metadata.get("_ps_timeout"):
                ps_timeout_pids.add(pid)
                return None
            return metadata

        def append_failure_detail(detail: dict[str, Any]) -> dict[str, Any]:
            if len(failure_details) < 20:
                failure_details.append(detail)
            return detail

        def note_failure(
            label: str, pid: int, *, executable_path: str | None = None,
            error: int | None = None, returned_bytes: int | None = None,
            expected_bytes: int | None = None, fd: int | None = None,
            parent_pid: int | None = None, uid: int | None = None,
            process_name: str | None = None, affected_keys: set[str] | None = None,
            attribution: str = "unknown",
        ) -> dict[str, Any]:
            process_failures[label] = process_failures.get(label, 0) + 1
            failed_processes.add(pid)
            blocked = set(keyed_paths) if affected_keys is None else affected_keys
            unknown_keys.update(blocked)
            detail: dict[str, Any] = {
                "pid": pid, "uid": uid, "process_name": process_name,
                "proc_pidpath": executable_path, "reason": label,
                "attribution": attribution,
                "blocked_home_names": sorted(keyed_paths[key].name for key in blocked),
            }
            if parent_pid is not None:
                detail["ppid"] = parent_pid
            if fd is not None:
                detail["fd"] = fd
            if error is not None:
                errno_name = errno.errorcode.get(error, str(error))
                errno_histogram[errno_name] = errno_histogram.get(errno_name, 0) + 1
                detail["errno"] = errno_name
            if returned_bytes is not None:
                detail["returned_bytes"] = returned_bytes
            if expected_bytes is not None:
                detail["expected_bytes"] = expected_bytes
            append_failure_detail(detail)
            return detail

        def matched_keys(raw_path: bytes | str) -> set[str]:
            path_bytes = (
                raw_path.split(b"\0", 1)[0]
                if isinstance(raw_path, bytes) else os.fsencode(raw_path)
            )
            if not path_bytes:
                return set()
            spellings = {
                os.path.normpath(path_bytes),
                os.path.normpath(os.path.realpath(path_bytes)),
            }
            matches: set[str] = set()
            for spelling in spellings:
                current = spelling
                while current:
                    matches.update(root_keys_by_path.get(current, ()))
                    parent = os.path.dirname(current)
                    if parent == current:
                        break
                    current = parent
            return matches

        def process_executable_path(pid: int) -> str | None:
            executable = ctypes.create_string_buffer(4096)
            ctypes.set_errno(0)
            executable_bytes = libproc.proc_pidpath(pid, executable, len(executable))
            if executable_bytes <= 0 or executable_bytes >= len(executable):
                return None
            return os.fsdecode(bytes(executable.value).split(b"\0", 1)[0])

        def process_start_token(
            pid: int, bsd_info: ProcBsdInfo | None,
            ps_metadata: dict[str, Any] | None = None,
        ) -> str | None:
            if bsd_info is not None:
                return f"darwin:{int(bsd_info.start_sec)}:{int(bsd_info.start_usec)}"
            identity = goalflight_compat.process_start_identity(pid)
            token = identity.get("start_token") if isinstance(identity, dict) else None
            if isinstance(token, str) and token:
                return token
            start_time = (ps_metadata or {}).get("start_time")
            if isinstance(start_time, str) and start_time:
                return f"ps:{start_time}"
            return None

        def process_paths(pid: int) -> tuple[set[str], bool, str | None]:
            path_info = ProcVnodePathInfo()
            ctypes.set_errno(0)
            cwd_bytes = libproc.proc_pidinfo(
                pid, 9, 0, ctypes.byref(path_info), ctypes.sizeof(path_info),
            )
            if cwd_bytes != ctypes.sizeof(path_info):
                error = ctypes.get_errno()
                process_path_errors[pid] = error
                if error == errno.ESRCH:
                    exited_during_read.add(pid)
                return set(), False, process_executable_path(pid)
            process_path_errors.pop(pid, None)
            cwd_keys = matched_keys(bytes(path_info.cwd.path))
            executable_path = process_executable_path(pid)
            return cwd_keys | (matched_keys(executable_path) if executable_path else set()), True, executable_path

        def foreign_path_status(
            pid: int,
        ) -> tuple[set[str], bool, str | None, bool]:
            path_keys, paths_readable, executable_path = process_paths(pid)
            open_keys.update(path_keys)
            paths_ruled_out = (
                paths_readable and bool(executable_path) and not path_keys
            )
            return path_keys, paths_readable, executable_path, paths_ruled_out

        def process_bsd_info(pid: int) -> ProcBsdInfo | None:
            nonlocal process_identity_read_count
            process_identity_read_count += 1
            info = ProcBsdInfo()
            ctypes.set_errno(0)
            read = libproc.proc_pidinfo(
                pid, 3, 0, ctypes.byref(info), ctypes.sizeof(info),
            )
            if read != ctypes.sizeof(info):
                bsd_info_errors[pid] = ctypes.get_errno()
            if read != ctypes.sizeof(info) and ctypes.get_errno() == errno.ESRCH:
                exited_during_read.add(pid)
            return info if read == ctypes.sizeof(info) else None

        def process_owner_and_name(
            pid: int, bsd_info: ProcBsdInfo | None,
        ) -> dict[str, Any]:
            metadata: dict[str, Any] = {}
            if bsd_info is not None:
                metadata["uid"] = int(bsd_info.uid)
                raw_name = bytes(bsd_info.comm).split(b"\0", 1)[0]
                if not raw_name:
                    raw_name = bytes(bsd_info.name).split(b"\0", 1)[0]
                if raw_name:
                    metadata["process_name"] = os.fsdecode(raw_name)
                metadata["ppid"] = int(bsd_info.ppid)
            if metadata.get("uid") is None or not metadata.get("process_name"):
                ps_metadata = process_ps_identity(pid)
                if ps_metadata is not None:
                    metadata.update({
                        key: value for key, value in ps_metadata.items()
                        if key not in metadata or metadata[key] in (None, "")
                    })
            return metadata

        def matched_dispatch_worker(
            pid: int, bsd_info: ProcBsdInfo | None,
            ps_metadata: dict[str, Any] | None = None,
        ) -> dict[str, str] | None:
            for worker in (dispatch_workers or {}).get(pid, []):
                if bsd_info is not None:
                    token = f"darwin:{int(bsd_info.start_sec)}:{int(bsd_info.start_usec)}"
                else:
                    token = process_start_token(pid, None, ps_metadata)
                if token and token == worker.get("start_token"):
                    return worker
            return None

        def unique_worker_match(
            matches: list[dict[str, str]],
        ) -> tuple[dict[str, str] | None, bool]:
            homes = {worker.get("home_id") for worker in matches}
            if len(homes) > 1:
                return None, True
            return (matches[0] if matches else None), False

        def worker_for_pid(
            pid: int, bsd_info: ProcBsdInfo | None,
            ps_metadata: dict[str, Any] | None = None,
        ) -> tuple[dict[str, str] | None, bool]:
            records = (dispatch_workers or {}).get(pid, [])
            if not records:
                return None, False
            if any(not item.get("start_token") for item in records):
                # A live PID-only record cannot distinguish a reused PID.
                return None, True
            worker = matched_dispatch_worker(pid, bsd_info, ps_metadata)
            if worker is not None:
                return unique_worker_match([
                    item for item in records
                    if item.get("start_token") == worker.get("start_token")
                ])
            if process_start_token(pid, bsd_info, ps_metadata):
                # This is a different generation from the live ledger row.
                # Do not let its reused PID/group claim that recorded worker.
                reused_worker_pids.add(pid)
                return None, False
            return None, True

        def worker_for_group(
            pgid: object,
        ) -> tuple[dict[str, str] | None, bool]:
            try:
                process_group = int(pgid) if pgid not in (None, "") else None
            except (TypeError, ValueError):
                return None, True
            matches = [
                worker
                for records in (dispatch_workers or {}).values()
                for worker in records
                if int(worker["worker_pid"]) not in reused_worker_pids
                if process_group is not None
                and process_group == int(worker["worker_pgid"])
            ]
            return unique_worker_match(matches)

        def dispatch_worker_ancestry(
            pid: int, bsd_info: ProcBsdInfo | None, *, parent_pid: int | None = None,
            ps_metadata: dict[str, Any] | None = None,
        ) -> tuple[dict[str, str] | None, bool]:
            """Return (ledger worker, ancestry resolved to a known process root)."""
            nonlocal ancestry_walk_count
            ancestry_walk_count += 1
            if pid in ps_timeout_pids:
                ps_timeout_subjects.add(pid)
            worker, ambiguous = worker_for_pid(pid, bsd_info, ps_metadata)
            if worker is not None or ambiguous:
                return worker, not ambiguous

            pgid = int(bsd_info.pgid) if bsd_info is not None else None
            if pgid is None and ps_metadata is not None:
                pgid = ps_metadata.get("pgid")
            # Darwin reports sess=0 for every process; session IDs therefore
            # cannot safely identify worker descendants. Use PID, PGID and PPID.
            worker, ambiguous = worker_for_group(pgid)
            if worker is not None or ambiguous:
                return worker, not ambiguous

            if parent_pid is None:
                if bsd_info is not None:
                    parent_pid = int(bsd_info.ppid)
                elif ps_metadata is not None and ps_metadata.get("ppid") is not None:
                    parent_pid = int(ps_metadata["ppid"])
                else:
                    if pid in ps_timeout_pids:
                        ps_timeout_subjects.add(pid)
                    return None, False

            # PPID 1 is the known launchd root. Do not require reading launchd
            # itself; it can be unreadable just like other system processes.
            if parent_pid == 1:
                return None, True

            current = parent_pid
            visited = {pid}
            while current not in (0, 1):
                if current < 0 or current in visited:
                    return None, False
                visited.add(current)
                parent = process_bsd_info(current)
                parent_ps = None
                if parent is None:
                    parent_ps = process_ps_identity(current)
                    if parent_ps is None:
                        if current in ps_timeout_pids:
                            ps_timeout_subjects.add(pid)
                        return None, False
                worker, ambiguous = worker_for_pid(
                    current, parent, parent_ps,
                )
                if worker is not None or ambiguous:
                    return worker, not ambiguous
                parent_pgid = int(parent.pgid) if parent is not None else parent_ps.get("pgid")
                worker, ambiguous = worker_for_group(parent_pgid)
                if worker is not None or ambiguous:
                    return worker, not ambiguous
                next_pid = (
                    int(parent.ppid) if parent is not None
                    else parent_ps.get("ppid")
                )
                if next_pid is None:
                    return None, False
                current = int(next_pid)
            return None, True

        def worker_home_keys(worker: dict[str, str]) -> set[str] | None:
            home_id = worker.get("home_id")
            if not home_id:
                return None
            return {
                key for key, candidate_id in home_ids_by_key.items()
                if candidate_id == home_id
            }

        def note_worker_ancestry(
            pid: int, *, worker: dict[str, str] | None,
            executable_path: str | None, error: int | None,
            parent_pid: int | None, uid: int | None,
            process_name: str | None,
        ) -> dict[str, Any]:
            affected = worker_home_keys(worker) if worker is not None else None
            ps_timed_out = pid in ps_timeout_subjects
            detail = note_failure(
                (
                    "dispatch_worker_descendant" if worker is not None
                    else "ps_timeout" if ps_timed_out else "ancestry_unknown"
                ),
                pid, executable_path=executable_path, error=error,
                parent_pid=parent_pid, uid=uid, process_name=process_name,
                affected_keys=affected,
                attribution=(
                    "dispatch_worker_ancestry" if worker is not None
                    else "process_ps_timeout" if ps_timed_out
                    else "unresolved_process_ancestry"
                ),
            )
            if worker is not None:
                detail.update({
                    "dispatch_id": worker.get("dispatch_id"),
                    "worker_home_id": worker.get("home_id"),
                    "worker_cwd": worker.get("worker_cwd"),
                })
            return detail

        def platform_eligible_keys() -> set[str]:
            if isinstance(eligible_for_platform_eperm, bool):
                return set(keyed_paths) if eligible_for_platform_eperm else set()
            if isinstance(eligible_for_platform_eperm, dict):
                return {
                    key for key in keyed_paths
                    if eligible_for_platform_eperm.get(key, False)
                }
            return set()

        def record_unreadable_process(
            pid: int, label: str, *, bsd_info: ProcBsdInfo | None,
            executable_path: str | None, error: int | None,
            returned_bytes: int | None = None, expected_bytes: int | None = None,
            fd: int | None = None, parent_pid: int | None = None,
            allow_sip_exemption: bool = False,
        ) -> None:
            nonlocal apple_platform_exemption_count
            metadata = process_owner_and_name(pid, bsd_info)
            uid = metadata.get("uid")
            if label == "short_read":
                process_parent_pid = (
                    parent_pid if parent_pid is not None else metadata.get("ppid")
                )
                worker, ancestry_resolved = dispatch_worker_ancestry(
                    pid, bsd_info, parent_pid=process_parent_pid,
                    ps_metadata=metadata,
                )
                if worker is not None or not ancestry_resolved:
                    note_worker_ancestry(
                        pid, worker=worker, executable_path=executable_path,
                        error=error, parent_pid=process_parent_pid,
                        uid=uid, process_name=metadata.get("process_name"),
                    )
                    return
                ancestry_keys = (
                    worker_ancestry_home_keys(pid, process_parent_pid)
                    if candidate_home_ids is not None and process_parent_pid is not None
                    else None
                )
                affected = ancestry_keys if ancestry_keys else set(keyed_paths)
                note_failure(
                    label, pid, executable_path=executable_path, error=error,
                    returned_bytes=returned_bytes, expected_bytes=expected_bytes,
                    fd=fd, parent_pid=process_parent_pid, uid=uid,
                    process_name=metadata.get("process_name"),
                    affected_keys=affected, attribution="incomplete_fd_read",
                )
                return
            if (
                candidate_home_ids is not None
                and label == "EPERM"
                and uid is not None
                and uid != os.getuid()
            ):
                resolved_without_identity.add(pid)
                ps_metadata = process_ps_identity(pid)
                if ps_metadata is not None:
                    metadata.update(ps_metadata)
                process_parent_pid = (
                    parent_pid if parent_pid is not None else metadata.get("ppid")
                )
                worker, ancestry_resolved = dispatch_worker_ancestry(
                    pid, bsd_info, parent_pid=process_parent_pid,
                    ps_metadata=ps_metadata or metadata,
                )
                if worker is not None or not ancestry_resolved:
                    note_worker_ancestry(
                        pid, worker=worker, executable_path=executable_path,
                        error=error, parent_pid=process_parent_pid,
                        uid=uid, process_name=metadata.get("process_name"),
                    )
                    return
                if foreign_uid_paths_must_be_checked:
                    path_keys, _paths_readable, checked_executable, paths_ruled_out = (
                        foreign_path_status(pid)
                    )
                    if pid in exited_during_read:
                        record_exited(pid)
                        return
                    detail = note_failure(
                        label, pid, executable_path=checked_executable or executable_path,
                        error=error, returned_bytes=returned_bytes,
                        expected_bytes=expected_bytes, fd=fd,
                        parent_pid=process_parent_pid, uid=uid,
                        process_name=metadata.get("process_name"),
                        affected_keys=(
                            set() if paths_ruled_out or path_keys else set(keyed_paths)
                        ),
                        attribution=(
                            "foreign_process_paths_ruled_out"
                            if paths_ruled_out else
                            "foreign_process_paths_match" if path_keys else
                            "foreign_process_paths_unreadable"
                        ),
                    )
                    token = process_start_token(pid, bsd_info, metadata)
                    detail["start_token"] = token or "unavailable"
                    detail["start_time"] = (
                        metadata.get("start_time") or token or "unavailable"
                    )
                    return
                # Foreign-UID processes outside a worker tree cannot represent
                # dispatch work. Removing a home while a system process reads
                # it is harmless.
                detail = note_failure(
                    label, pid, executable_path=executable_path, error=error,
                    returned_bytes=returned_bytes, expected_bytes=expected_bytes,
                    fd=fd, parent_pid=parent_pid or metadata.get("ppid"),
                    uid=uid, process_name=metadata.get("process_name"),
                    affected_keys=set(), attribution="other_uid_not_dispatch_worker",
                )
                token = process_start_token(pid, bsd_info, metadata)
                detail["start_token"] = token or "unavailable"
                detail["start_time"] = (
                    metadata.get("start_time") or token or "unavailable"
                )
                return
            if candidate_home_ids is not None and label == "EPERM" and allow_eperm_reprobe:
                start_token = process_start_token(pid, bsd_info)
                ps_metadata = None
                if start_token is None:
                    ps_metadata = process_ps_identity(pid)
                    start_token = process_start_token(pid, None, ps_metadata)
                pending_eperm[pid] = {
                    "initial_start_token": start_token,
                    "executable_path": executable_path,
                    "error": error,
                    "returned_bytes": returned_bytes,
                    "expected_bytes": expected_bytes,
                    "fd": fd,
                    "parent_pid": parent_pid,
                }
                return
            if candidate_home_ids is not None and label == "EPERM" and persistent_eperm_global:
                ps_metadata = process_ps_identity(pid)
                if ps_metadata is not None:
                    metadata.update({
                        key: value for key, value in ps_metadata.items()
                        if key in {"uid", "ppid", "process_name", "start_time"}
                    })
                uid = metadata.get("uid")
                process_name = metadata.get("process_name")
                token = process_start_token(pid, bsd_info, ps_metadata)
                process_parent_pid = (
                    parent_pid if parent_pid is not None else metadata.get("ppid")
                )
                worker, ancestry_resolved = dispatch_worker_ancestry(
                    pid, bsd_info, parent_pid=process_parent_pid,
                    ps_metadata=ps_metadata or metadata,
                )
                if worker is not None or not ancestry_resolved:
                    detail = note_worker_ancestry(
                        pid, worker=worker, executable_path=executable_path,
                        error=error, parent_pid=process_parent_pid,
                        uid=uid, process_name=process_name,
                    )
                    detail["start_token"] = token or "unavailable"
                    detail["start_time"] = (
                        metadata.get("start_time") or token or "unavailable"
                    )
                    return
                apple_prefix = is_apple_platform_binary(executable_path)
                cache_key = exemption_cache_key(pid, bsd_info, executable_path)
                cached_apple_eperm = (
                    apple_prefix and allow_sip_exemption and cache_key is not None
                    and exemptions.get(cache_key) == "apple_platform_eperm"
                )
                safe_binary = (
                    cached_apple_eperm
                    or (
                        allow_system_eperm_exemption
                        and is_safe_system_eperm_binary(executable_path, deadline=deadline)
                    )
                )
                if (
                    error in (errno.EPERM, errno.EACCES)
                    and uid == os.getuid()
                    and ancestry_resolved
                    and allow_system_eperm_exemption
                    and safe_binary
                    and (not apple_prefix or (error == errno.EPERM and allow_sip_exemption))
                ):
                    apple_platform_exemption_count += 1
                    if apple_prefix and cache_key is not None:
                        exemptions[cache_key] = "apple_platform_eperm"
                    detail = note_failure(
                        "apple_platform_eperm", pid,
                        executable_path=executable_path, error=error,
                        returned_bytes=returned_bytes, expected_bytes=expected_bytes,
                        fd=fd, parent_pid=process_parent_pid,
                        uid=uid, process_name=process_name, affected_keys=set(),
                        attribution="sip_platform_binary",
                    )
                    detail["start_token"] = token or "unavailable"
                    detail["start_time"] = (
                        metadata.get("start_time") or token or "unavailable"
                    )
                    return
                detail = note_failure(
                    label, pid, executable_path=executable_path, error=error,
                    returned_bytes=returned_bytes, expected_bytes=expected_bytes,
                    fd=fd, parent_pid=parent_pid or metadata.get("ppid"),
                    uid=uid, process_name=process_name,
                    affected_keys=(
                        set() if uid is not None and uid != os.getuid() else None
                    ),
                    attribution=(
                        "other_uid_not_dispatch_worker"
                        if uid is not None and uid != os.getuid()
                        else "persistent_eperm"
                    ),
                )
                detail["start_token"] = token or "unavailable"
                detail["start_time"] = (
                    metadata.get("start_time") or token or "unavailable"
                )
                return
            uid = metadata.get("uid")
            process_name = metadata.get("process_name")
            parent_pid = parent_pid if parent_pid is not None else metadata.get("ppid")
            if uid is not None:
                resolved_without_identity.add(pid)
            if candidate_home_ids is None:
                note_failure(
                    label, pid, executable_path=executable_path, error=error,
                    returned_bytes=returned_bytes, expected_bytes=expected_bytes,
                    fd=fd, parent_pid=parent_pid, uid=uid,
                    process_name=process_name,
                )
                return
            if uid is not None and uid != os.getuid():
                worker, ancestry_resolved = dispatch_worker_ancestry(
                    pid, bsd_info, parent_pid=parent_pid,
                    ps_metadata=metadata,
                )
                if worker is not None or not ancestry_resolved:
                    note_worker_ancestry(
                        pid, worker=worker, executable_path=executable_path,
                        error=error, parent_pid=parent_pid,
                        uid=uid, process_name=process_name,
                    )
                    return
                note_failure(
                    label, pid, executable_path=executable_path, error=error,
                    returned_bytes=returned_bytes, expected_bytes=expected_bytes,
                    fd=fd, parent_pid=parent_pid, uid=uid,
                    process_name=process_name, affected_keys=set(),
                    attribution="other_uid_not_dispatch_worker",
                )
                return

            worker, ancestry_resolved = dispatch_worker_ancestry(
                pid, bsd_info, parent_pid=parent_pid,
                ps_metadata=metadata,
            )
            if worker is not None or not ancestry_resolved:
                note_worker_ancestry(
                    pid, worker=worker, executable_path=executable_path,
                    error=error, parent_pid=parent_pid,
                    uid=uid, process_name=process_name,
                )
                return

            executable_keys = matched_keys(executable_path) if executable_path else set()
            if executable_keys:
                open_keys.update(executable_keys)
                detail = note_failure(
                    label, pid, executable_path=executable_path, error=error,
                    returned_bytes=returned_bytes, expected_bytes=expected_bytes,
                    fd=fd, parent_pid=parent_pid, uid=uid,
                    process_name=process_name, affected_keys=set(),
                    attribution="executable_path",
                )
                detail["matched_home_names"] = sorted(
                    keyed_paths[key].name for key in executable_keys
                )
                return

            lsof_paths = _lsof_process_paths(pid, deadline=deadline)
            if lsof_paths is not None:
                hits = set().union(*(matched_keys(path) for path in lsof_paths))
                open_keys.update(hits)
                detail = note_failure(
                    label, pid, executable_path=executable_path, error=error,
                    returned_bytes=returned_bytes, expected_bytes=expected_bytes,
                    fd=fd, parent_pid=parent_pid, uid=uid,
                    process_name=process_name, affected_keys=set(),
                    attribution="lsof_complete",
                )
                detail["matched_home_names"] = sorted(
                    keyed_paths[key].name for key in hits
                )
                return
            if bsd_info is None and process_exited(pid):
                record_exited(pid)
                return

            if (
                allow_sip_exemption
                and error in (errno.EPERM, errno.EACCES)
                and is_apple_platform_binary(executable_path)
            ):
                apple_platform_exemption_count += 1
                blocked = set(keyed_paths) - platform_eligible_keys()
                note_failure(
                    label if blocked else "apple_platform_eperm", pid,
                    executable_path=executable_path, error=error,
                    returned_bytes=returned_bytes, expected_bytes=expected_bytes,
                    fd=fd, parent_pid=parent_pid, uid=uid,
                    process_name=process_name, affected_keys=blocked,
                    attribution="sip_platform_binary",
                )
                return

            note_failure(
                label, pid, executable_path=executable_path, error=error,
                returned_bytes=returned_bytes, expected_bytes=expected_bytes,
                fd=fd, parent_pid=parent_pid, uid=uid,
                process_name=process_name,
            )

        def record_exited(pid: int) -> None:
            if pid not in failed_processes:
                process_failures["exited"] = process_failures.get("exited", 0) + 1
                failed_processes.add(pid)

        def process_environment(pid: int) -> dict[bytes, bytes] | None:
            if pid in environment_cache:
                return environment_cache[pid]
            # KERN_PROCARGS2 is the same-uid native source used by `ps -E`.
            mib = (ctypes.c_int * 3)(1, 49, pid)  # CTL_KERN, KERN_PROCARGS2
            length = ctypes.c_size_t(0)
            if libc.sysctl(mib, 3, None, ctypes.byref(length), None, 0) != 0:
                environment_cache[pid] = None
                return None
            if length.value < ctypes.sizeof(ctypes.c_int) or length.value > 4 * 1024 * 1024:
                environment_cache[pid] = None
                return None
            buffer = ctypes.create_string_buffer(length.value)
            if libc.sysctl(
                mib, 3, buffer, ctypes.byref(length), None, 0,
            ) != 0 or length.value < ctypes.sizeof(ctypes.c_int):
                environment_cache[pid] = None
                return None
            raw = bytes(buffer.raw[:length.value])
            argc = int.from_bytes(raw[:ctypes.sizeof(ctypes.c_int)], byteorder=sys.byteorder, signed=True)
            if argc < 0:
                environment_cache[pid] = None
                return None
            entries = raw[ctypes.sizeof(ctypes.c_int):].split(b"\0")
            # KERN_PROCARGS2 contains exec_path, argc argv entries, then env.
            env_entries = entries[1 + argc:]
            result: dict[bytes, bytes] = {}
            for entry in env_entries:
                if not entry:
                    continue
                name, separator, value = entry.partition(b"=")
                if separator and name:
                    result[name] = value
            environment_cache[pid] = result
            return result

        def environment_home_keys(environment: dict[bytes, bytes]) -> tuple[set[str], dict[str, set[str]]]:
            names: set[str] = set()
            pointers: dict[str, set[str]] = {}
            for raw_name, raw_value in environment.items():
                name = os.fsdecode(raw_name)
                keys = matched_keys(raw_value)
                if raw_name == b"CODEX_HOME" or keys:
                    names.add(name)
                if keys:
                    for key in keys:
                        pointers.setdefault(key, set()).add(name)
            return names, pointers

        ancestry_home_cache: dict[int, set[str] | None] = {}

        def worker_ancestry_home_keys(pid: int, parent_pid: int) -> set[str] | None:
            nonlocal ancestry_walk_count
            ancestry_walk_count += 1
            current = parent_pid
            chain: list[int] = []
            visited = {pid}
            result: set[str] | None
            while current > 1 and current not in visited:
                visited.add(current)
                if current in ancestry_home_cache:
                    result = ancestry_home_cache[current]
                    break
                chain.append(current)
                parent_environment = process_environment(current)
                if parent_environment is None:
                    result = None
                    break
                _names, pointers = environment_home_keys(parent_environment)
                if pointers:
                    result = set(pointers)
                    break
                parent_info = process_bsd_info(current)
                if parent_info is None:
                    result = None
                    break
                current = int(parent_info.ppid)
            else:
                result = set() if current == 1 else None
            for ancestor in chain:
                ancestry_home_cache[ancestor] = result
            return result

        def process_exited(pid: int) -> bool:
            try:
                os.kill(pid, 0)
            except ProcessLookupError:
                exited_during_read.add(pid)
                return True
            except PermissionError:
                return False
            except OSError:
                return False
            return False

        def reprobe_eperm(pid: int, initial: dict[str, Any]) -> str | None:
            nonlocal apple_platform_exemption_count, eperm_reprobe_count
            expected_token = initial.get("initial_start_token")
            latest_result: dict[str, tuple[bool, str]] | None = None
            latest_diagnostics: dict[str, Any] = {}
            latest_detail: dict[str, Any] | None = None
            for attempt in range(_CODEX_HOME_EPERM_REPROBE_ATTEMPTS):
                eperm_reprobe_count += 1
                if _deadline_reached(deadline):
                    return "timeout"
                retry_diagnostics: dict[str, Any] = {}
                retry_result = _native_open_file_snapshot(
                    keyed_paths, retry_diagnostics, deadline=deadline,
                    eligible_for_platform_eperm=eligible_for_platform_eperm,
                    dispatch_workers=dispatch_workers,
                    candidate_home_ids=candidate_home_ids,
                    foreign_uid_paths_must_be_checked=foreign_uid_paths_must_be_checked,
                    process_pids={pid}, allow_eperm_reprobe=False,
                    process_exemption_cache=exemptions,
                    persistent_eperm_global=True,
                    allow_system_eperm_exemption=(
                        attempt + 1 == _CODEX_HOME_EPERM_REPROBE_ATTEMPTS
                    ),
                )
                if retry_diagnostics.get("unavailable_reason") == "deadline":
                    return "timeout"
                if retry_result is None:
                    ps_metadata = process_ps_identity(pid)
                    metadata = process_owner_and_name(pid, None)
                    if ps_metadata is not None:
                        metadata.update(ps_metadata)
                    uid = metadata.get("uid")
                    detail = note_failure(
                        "EPERM", pid, executable_path=initial.get("executable_path"),
                        error=initial.get("error"), parent_pid=metadata.get("ppid"),
                        uid=uid, process_name=metadata.get("process_name"),
                        affected_keys=(
                            set() if uid is not None and uid != os.getuid() else None
                        ),
                        attribution=(
                            "other_uid_not_dispatch_worker"
                            if uid is not None and uid != os.getuid()
                            else "persistent_eperm"
                        ),
                    )
                    detail["start_token"] = expected_token or "unavailable"
                    detail["start_time"] = (
                        metadata.get("start_time") or expected_token or "unavailable"
                    )
                    return None

                details = retry_diagnostics.get("process_failure_details", [])
                eperm_detail = next((
                    detail for detail in details
                    if detail.get("pid") == pid and detail.get("reason") == "EPERM"
                ), None)
                if (
                    eperm_detail is None
                    or eperm_detail.get("attribution") == "other_uid_not_dispatch_worker"
                ):
                    latest_result = retry_result
                    latest_diagnostics = retry_diagnostics
                    break

                current_token = next((
                    f"darwin:{identity[1]}:{identity[2]}"
                    for identity in retry_diagnostics.get("process_identities", [])
                    if len(identity) == 3 and identity[0] == pid
                ), None)
                if current_token is None:
                    identity = goalflight_compat.process_start_identity(pid)
                    current_token = identity.get("start_token") if isinstance(identity, dict) else None
                if current_token:
                    expected_token = current_token
                latest_result = retry_result
                latest_diagnostics = retry_diagnostics
                latest_detail = eperm_detail
                if process_exited(pid):
                    latest_result = {key: (True, "") for key in keyed_paths}
                    latest_diagnostics = {"process_failures": {"exited": 1},
                                          "exited_before_read_pids": [pid]}
                    latest_detail = None
                    break
                if attempt + 1 < _CODEX_HOME_EPERM_REPROBE_ATTEMPTS:
                    delay = _CODEX_HOME_EPERM_REPROBE_DELAY_SECONDS
                    if deadline is not None:
                        delay = min(delay, max(0.0, deadline - time.monotonic()))
                    if delay > 0:
                        time.sleep(delay)

            if latest_result is None:
                return None
            if _deadline_reached(deadline):
                return "timeout"

            for key, (clear, reason) in latest_result.items():
                if clear:
                    continue
                if reason == "lsof_hit":
                    open_keys.add(key)
                else:
                    unknown_keys.add(key)
            for reason, count in latest_diagnostics.get("process_failures", {}).items():
                process_failures[reason] = process_failures.get(reason, 0) + count
            apple_platform_exemption_count += latest_diagnostics.get(
                "apple_platform_exemption_count", 0,
            )
            for reason, count in latest_diagnostics.get("errno_histogram", {}).items():
                errno_histogram[reason] = errno_histogram.get(reason, 0) + count
            for kind, count in latest_diagnostics.get("descriptor_counts", {}).items():
                descriptor_counts[kind] = descriptor_counts.get(kind, 0) + count
            for identity in latest_diagnostics.get("process_identities", []):
                identity = tuple(identity)
                if identity not in process_identities:
                    process_identities.append(identity)
            for detail in latest_diagnostics.get("process_failure_details", []):
                append_failure_detail(detail)
                if isinstance(detail.get("pid"), int):
                    failed_processes.add(detail["pid"])
            for key in ("exited_during_read_pids", "exited_before_read_pids"):
                target = exited_during_read if key == "exited_during_read_pids" else exited_before_read
                target.update(latest_diagnostics.get(key, []))
            resolved_without_identity.update(
                latest_diagnostics.get("resolved_without_identity_pids", [])
            )
            if latest_detail is not None:
                detail = next((
                    item for item in reversed(failure_details)
                    if item.get("pid") == pid and item.get("reason") == "EPERM"
                ), latest_detail)
                ps_metadata = process_ps_identity(pid)
                if ps_metadata is not None:
                    if ps_metadata.get("process_name"):
                        detail["process_name"] = ps_metadata["process_name"]
                    if ps_metadata.get("uid") is not None:
                        detail["uid"] = ps_metadata["uid"]
                    if ps_metadata.get("ppid") is not None:
                        detail["ppid"] = ps_metadata["ppid"]
                    if ps_metadata.get("start_time"):
                        detail["start_time"] = ps_metadata["start_time"]
                detail["start_token"] = expected_token or "unavailable"
                detail.setdefault("start_time", expected_token or "unavailable")
            return None

        def is_apple_platform_binary(path: str | None) -> bool:
            # proc_pidpath supplies the kernel-resolved executable path. These
            # roots are SIP-protected on supported macOS releases: /System,
            # /usr (including /usr/libexec, /usr/bin, /usr/sbin), /bin, and
            # /sbin cannot be replaced by ordinary user code.
            return bool(path) and path.startswith((
                "/System/", "/usr/libexec/", "/usr/bin/", "/bin/",
                "/usr/sbin/", "/sbin/",
            ))

        def is_apple_signed_platform_binary(
            path: str | None, *, deadline: float | None,
        ) -> bool:
            if not path:
                return False
            try:
                verified = goalflight_subprocess.run_with_deadline(
                    ["/usr/bin/codesign", "--verify", "--strict", path],
                    capture_output=True, text=True, check=False,
                    timeout=5, deadline=deadline,
                )
                if verified.returncode != 0:
                    return False
                displayed = goalflight_subprocess.run_with_deadline(
                    ["/usr/bin/codesign", "-dv", "--verbose=4", path],
                    capture_output=True, text=True, check=False,
                    timeout=5, deadline=deadline,
                )
            except (OSError, subprocess.SubprocessError):
                return False
            if displayed.returncode != 0:
                return False
            details = f"{displayed.stdout or ''}\n{displayed.stderr or ''}"
            team_match = re.search(r"(?m)^TeamIdentifier=(.*?)\s*$", details)
            team = team_match.group(1).strip() if team_match else ""
            if team not in ("", "not set", "Apple"):
                return False
            authorities = re.findall(r"(?m)^Authority=(.*?)\s*$", details)
            return any(
                authority == "Software Signing"
                or authority == "Apple"
                or authority.startswith("Apple ")
                for authority in authorities
            )

        def is_safe_system_eperm_binary(
            path: str | None, *, deadline: float | None,
        ) -> bool:
            # XProtect and similar system scanners may briefly read a candidate;
            # removing an open file is harmless and does not make its old private
            # dispatch home live again.
            return is_apple_platform_binary(path) or is_apple_signed_platform_binary(
                path, deadline=deadline,
            )

        count = byte_count // ctypes.sizeof(ctypes.c_int)
        for index in range(count):
            if _deadline_reached(deadline):
                return timed_out()
            pid = int(pids[index])
            if pid <= 0:
                continue
            if process_pids is not None and pid not in process_pids:
                continue
            listed_pids.append(pid)
            process_count += 1
            bsd_info = process_bsd_info(pid)
            if pid in exited_during_read:
                exited_before_read.add(pid)
                record_exited(pid)
                continue
            if bsd_info is not None:
                identity = (pid, int(bsd_info.start_sec), int(bsd_info.start_usec))
                process_identities.append(identity)
            if bsd_info is not None and bsd_info.status == 5:  # SZOMB
                # A zombie has no live cwd or descriptors. Its start token is
                # still recorded so it does not keep incremental census passes
                # open forever.
                process_failures["exited"] = process_failures.get("exited", 0) + 1
                failed_processes.add(pid)
                continue
            foreign_uid_cache_key = None
            foreign_uid_executable_path = None
            if candidate_home_ids is not None and bsd_info is not None:
                if int(bsd_info.uid) != os.getuid():
                    foreign_uid_executable_path = process_executable_path(pid)
                    foreign_uid_cache_key = exemption_cache_key(
                        pid, bsd_info, foreign_uid_executable_path,
                    )
                    if (
                        not foreign_uid_paths_must_be_checked
                        and exemptions.get(foreign_uid_cache_key)
                        == f"foreign_uid:{int(bsd_info.uid)}"
                    ):
                        foreign_uid_exemption_count += 1
                        continue
            if bsd_info is None:
                if process_exited(pid):
                    exited_before_read.add(pid)
                    process_failures["exited"] = process_failures.get("exited", 0) + 1
                    failed_processes.add(pid)
                    continue
                if (
                    candidate_home_ids is not None
                    and previously_unidentified_pids is not None
                    and pid in previously_unidentified_pids
                ):
                    unidentified_process_skip_count += 1
                    continue
                error = bsd_info_errors.get(pid)
                label = "EPERM" if error in (errno.EPERM, errno.EACCES) else "short_read"
                executable_path = process_executable_path(pid)
                record_unreadable_process(
                    pid, label, bsd_info=None,
                    executable_path=executable_path, error=error,
                )
                continue
            # Dispatch workers start as the caller UID, but a child can change
            # UID. Check other-UID ancestry before treating it as unrelated.
            if candidate_home_ids is not None:
                if int(bsd_info.uid) != os.getuid():
                    metadata = process_owner_and_name(pid, bsd_info)
                    ps_metadata = process_ps_identity(pid)
                    if ps_metadata is not None:
                        metadata.update({
                            key: value for key, value in ps_metadata.items()
                            if key not in metadata or metadata[key] in (None, "")
                        })
                    worker, ancestry_resolved = dispatch_worker_ancestry(
                        pid, bsd_info, parent_pid=int(bsd_info.ppid),
                        ps_metadata=ps_metadata,
                    )
                    if worker is not None or not ancestry_resolved:
                        note_worker_ancestry(
                            pid, worker=worker,
                            executable_path=process_executable_path(pid),
                            error=None, parent_pid=int(bsd_info.ppid),
                            uid=int(bsd_info.uid),
                            process_name=metadata.get("process_name"),
                        )
                        continue
                    if not foreign_uid_paths_must_be_checked:
                        cache_key = foreign_uid_cache_key or exemption_cache_key(
                            pid, bsd_info,
                            foreign_uid_executable_path or process_executable_path(pid),
                        )
                        if cache_key is not None:
                            exemptions[cache_key] = f"foreign_uid:{int(bsd_info.uid)}"
                        foreign_uid_exemption_count += 1
                        continue
                    (
                        foreign_path_keys, _foreign_paths_readable,
                        checked_executable, paths_ruled_out,
                    ) = foreign_path_status(pid)
                    if pid in exited_during_read:
                        exited_before_read.add(pid)
                        record_exited(pid)
                        continue
                    if foreign_path_keys:
                        continue
                    if not paths_ruled_out:
                        path_error = process_path_errors.get(pid)
                        label = (
                            "EPERM" if path_error in (errno.EPERM, errno.EACCES)
                            else "short_read"
                        )
                        note_failure(
                            label, pid, executable_path=checked_executable,
                            error=path_error, parent_pid=int(bsd_info.ppid),
                            uid=int(bsd_info.uid),
                            process_name=metadata.get("process_name"),
                            affected_keys=set(keyed_paths),
                            attribution="foreign_process_paths_unreadable",
                        )
                        continue
            elif int(bsd_info.uid) not in (os.getuid(), 0):
                continue
            if previously_seen_processes is not None and identity in previously_seen_processes:
                continue
            relevant_keys, paths_readable, executable_path = process_paths(pid)
            open_keys.update(relevant_keys)
            if pid in exited_during_read:
                exited_before_read.add(pid)
                record_exited(pid)
                continue
            process_open_keys = set(relevant_keys)
            paths_failed = not paths_readable
            fd_capacity = 64
            fd_buffer = None
            fd_bytes = 0
            fd_failure = None
            fd_failure_errno = None
            fd_failure_bytes = None
            fd_failure_fd = None
            fd_read_eperm = False
            fd_enumeration_count += 1
            while fd_capacity <= 65536:
                if _deadline_reached(deadline):
                    return timed_out()
                fd_buffer = (ProcFdInfo * fd_capacity)()
                ctypes.set_errno(0)
                fd_bytes = libproc.proc_pidinfo(
                    pid, 1, 0, fd_buffer, ctypes.sizeof(fd_buffer),
                )
                if fd_bytes < 0 or fd_bytes == 0:
                    error = ctypes.get_errno()
                    if error == errno.ESRCH:
                        exited_during_read.add(pid)
                        break
                    label = "EPERM" if error in (errno.EPERM, errno.EACCES) else "short_read"
                    fd_failure = label
                    fd_read_eperm = error == errno.EPERM
                    fd_failure_errno = error
                    fd_failure_bytes = fd_bytes
                    break
                if fd_bytes < ctypes.sizeof(fd_buffer):
                    break
                fd_capacity *= 2
            else:
                fd_failure = "short_read"
            if fd_bytes <= 0 or fd_buffer is None:
                fd_failure = fd_failure or "short_read"
            elif fd_bytes % ctypes.sizeof(ProcFdInfo):
                fd_failure = "short_read"
            elif fd_failure is None:
                fd_count = fd_bytes // ctypes.sizeof(ProcFdInfo)
                for fd_index in range(fd_count):
                    if _deadline_reached(deadline):
                        return timed_out()
                    fd_info = fd_buffer[fd_index]
                    if int(fd_info.fd_type) != 1:  # PROX_FDTYPE_VNODE
                        descriptor_counts["non_vnode"] += 1
                        continue
                    vnode_count += 1
                    vnode = VnodeFdInfoWithPath()
                    descriptor_info_read_count += 1
                    ctypes.set_errno(0)
                    read = libproc.proc_pidfdinfo(
                        pid, int(fd_info.fd), 2, ctypes.byref(vnode), ctypes.sizeof(vnode),
                    )
                    if read != ctypes.sizeof(vnode):
                        error = ctypes.get_errno()
                        if error == errno.ESRCH:
                            exited_during_read.add(pid)
                            break
                        if read == 0 and error == errno.EBADF:
                            descriptor_counts["gone_vnode_fd"] += 1
                            continue
                        fd_failure = (
                            "EPERM" if error in (errno.EPERM, errno.EACCES)
                            else "short_read"
                        )
                        fd_read_eperm = error == errno.EPERM
                        fd_failure_errno = error
                        fd_failure_bytes = read
                        fd_failure_fd = int(fd_info.fd)
                        break
                    raw_path = bytes(vnode.vnode.path).split(b"\0", 1)[0]
                    if not raw_path:
                        descriptor_counts["empty_vnode_path"] += 1
                        continue
                    process_open_keys.update(matched_keys(raw_path))
            if paths_failed:
                path_error = process_path_errors.get(pid)
                if candidate_home_ids is not None and path_error in (errno.EPERM, errno.EACCES):
                    fd_failure = fd_failure or "EPERM"
                    fd_failure_errno = fd_failure_errno or path_error
                else:
                    fd_failure = fd_failure or "short_read"
            # Keep paths found before a later identity/read failure. Recovery
            # must still see known cwd or vnode use even when this PID exits.
            open_keys.update(process_open_keys)
            if pid in exited_during_read:
                exited_before_read.add(pid)
                record_exited(pid)
                continue
            if fd_failure:
                if candidate_home_ids is not None and fd_failure == "EPERM":
                    ancestry_keys = worker_ancestry_home_keys(pid, int(bsd_info.ppid))
                    record_unreadable_process(
                        pid, fd_failure, bsd_info=bsd_info,
                        executable_path=executable_path, error=fd_failure_errno,
                        returned_bytes=fd_failure_bytes,
                        expected_bytes=(
                            ctypes.sizeof(ProcVnodePathInfo)
                            if fd_failure_fd is None and paths_failed
                            else ctypes.sizeof(vnode) if fd_failure_fd is not None else None
                        ),
                        fd=fd_failure_fd, parent_pid=int(bsd_info.ppid),
                        allow_sip_exemption=(
                            fd_read_eperm
                            and is_apple_platform_binary(executable_path)
                            and ancestry_keys == set()
                        ),
                    )
                    continue
                environment = process_environment(pid)
                environment_names: set[str] = set()
                environment_pointers: dict[str, set[str]] = {}
                if environment is not None:
                    environment_names, environment_pointers = environment_home_keys(environment)
                ancestry_keys = (
                    worker_ancestry_home_keys(pid, int(bsd_info.ppid))
                    if bsd_info is not None else None
                )
                is_descendant = bool(ancestry_keys)
                if environment is not None and (environment_pointers or is_descendant):
                    affected = set(environment_pointers) | (ancestry_keys or set())
                    if ancestry_keys is None and not environment_pointers:
                        affected = set(keyed_paths)
                    unknown_keys.update(affected)
                    process_failures[fd_failure] = process_failures.get(fd_failure, 0) + 1
                    failed_processes.add(pid)
                    process_metadata = process_owner_and_name(pid, bsd_info)
                    detail: dict[str, Any] = {
                        "pid": pid, "uid": process_metadata.get("uid"),
                        "process_name": process_metadata.get("process_name"),
                        "proc_pidpath": executable_path,
                        "reason": fd_failure,
                        "attribution": "dispatch_environment_or_ancestry",
                        "environment_variable_names": sorted(environment_names),
                        "environment_home_names": sorted(keyed_paths[key].name for key in affected),
                    }
                    if bsd_info is not None:
                        detail["ppid"] = int(bsd_info.ppid)
                    if fd_failure_errno is not None:
                        errno_name = errno.errorcode.get(fd_failure_errno, str(fd_failure_errno))
                        detail["errno"] = errno_name
                        errno_histogram[errno_name] = errno_histogram.get(errno_name, 0) + 1
                    if fd_failure_fd is not None:
                        detail["fd"] = fd_failure_fd
                    if fd_failure_bytes is not None:
                        detail["returned_bytes"] = fd_failure_bytes
                    append_failure_detail(detail)
                    continue
                if fd_failure == "EPERM":
                    if (
                        fd_read_eperm and is_apple_platform_binary(executable_path)
                        and ancestry_keys == set()
                    ):
                        assert eligible_for_platform_eperm is not None, (
                            "Apple EPERM exemption eligibility was not supplied"
                        )
                        # This home's dispatch passed fresh terminal and
                        # worker-identity-dead eligibility. A SIP-protected
                        # process is therefore a system reader (for example
                        # Spotlight/QuickLook) or a dead worker's leftover
                        # child; neither has live dispatch work. This also
                        # covers scrubbed, reparented descendants. Dispatch
                        # homes are created private at the
                        # goalflight_dispatch.py _call_resolve_codex_seat()
                        # boundary, so another non-root UID never had access
                        # to retain a descriptor.
                        exempt = (
                            eligible_for_platform_eperm
                            if isinstance(eligible_for_platform_eperm, bool)
                            else all(eligible_for_platform_eperm.get(key, False) for key in keyed_paths)
                        )
                        if exempt:
                            apple_platform_exemption_count += 1
                            process_failures["apple_platform_eperm"] = (
                                process_failures.get("apple_platform_eperm", 0) + 1
                            )
                            failed_processes.add(pid)
                            process_metadata = process_owner_and_name(pid, bsd_info)
                            append_failure_detail({
                                "pid": pid, "uid": process_metadata.get("uid"),
                                "process_name": process_metadata.get("process_name"),
                                "proc_pidpath": executable_path,
                                "reason": "apple_platform_eperm",
                                "attribution": "sip_platform_binary",
                                "errno": errno.errorcode.get(fd_failure_errno, str(fd_failure_errno)),
                                "ppid": int(bsd_info.ppid),
                            })
                            if fd_failure_errno is not None:
                                errno_name = errno.errorcode.get(fd_failure_errno, str(fd_failure_errno))
                                errno_histogram[errno_name] = errno_histogram.get(errno_name, 0) + 1
                            continue
                        if isinstance(eligible_for_platform_eperm, dict):
                            unknown_keys.update(
                                key for key in keyed_paths
                                if not eligible_for_platform_eperm.get(key, False)
                            )
                            process_failures[fd_failure] = process_failures.get(fd_failure, 0) + 1
                            failed_processes.add(pid)
                            process_metadata = process_owner_and_name(pid, bsd_info)
                            append_failure_detail({
                                "pid": pid, "uid": process_metadata.get("uid"),
                                "process_name": process_metadata.get("process_name"),
                                "proc_pidpath": executable_path,
                                "reason": fd_failure,
                                "attribution": "sip_platform_binary",
                                "errno": errno.errorcode.get(fd_failure_errno, str(fd_failure_errno)),
                                "ppid": int(bsd_info.ppid),
                                "environment_home_names": sorted(
                                    keyed_paths[key].name for key in keyed_paths
                                    if not eligible_for_platform_eperm.get(key, False)
                                ),
                            })
                            continue
                    record_unreadable_process(
                        pid, fd_failure, bsd_info=bsd_info,
                        executable_path=executable_path, error=fd_failure_errno,
                        returned_bytes=fd_failure_bytes,
                        expected_bytes=ctypes.sizeof(vnode) if fd_failure_fd is not None else None,
                        fd=fd_failure_fd, parent_pid=int(bsd_info.ppid),
                        allow_sip_exemption=(
                            fd_read_eperm
                            and is_apple_platform_binary(executable_path)
                            and ancestry_keys == set()
                        ),
                    )
                    continue
                if environment is not None:
                    # A readable environment with no dispatch-home pointer is
                    # accepted as clear for EPERM; an incomplete non-EPERM fd
                    # read below stays unknown even when ancestry is empty.
                    if ancestry_keys == set() and fd_failure != "short_read":
                        continue
                    affected = ancestry_keys if ancestry_keys else set(keyed_paths)
                    unknown_keys.update(affected)
                    process_failures[fd_failure] = process_failures.get(fd_failure, 0) + 1
                    failed_processes.add(pid)
                    process_metadata = process_owner_and_name(pid, bsd_info)
                    append_failure_detail({
                        "pid": pid, "uid": process_metadata.get("uid"),
                        "process_name": process_metadata.get("process_name"),
                        "proc_pidpath": executable_path,
                        "reason": fd_failure,
                        "attribution": "dispatch_environment_or_ancestry",
                        "environment_variable_names": sorted(environment_names),
                        "environment_home_names": sorted(path.name for path in keyed_paths.values()),
                        **({"ppid": int(bsd_info.ppid)} if bsd_info is not None else {}),
                    })
                    continue
                record_unreadable_process(
                    pid, fd_failure, bsd_info=bsd_info,
                    executable_path=executable_path, error=fd_failure_errno,
                    returned_bytes=fd_failure_bytes,
                    expected_bytes=ctypes.sizeof(vnode) if fd_failure_fd is not None else None,
                    fd=fd_failure_fd,
                    parent_pid=bsd_info.ppid if bsd_info is not None else None,
                )
                continue
            if paths_failed:
                environment = process_environment(pid)
                environment_names: set[str] = set()
                environment_pointers: dict[str, set[str]] = {}
                if environment is not None:
                    environment_names, environment_pointers = environment_home_keys(environment)
                ancestry_keys = (
                    worker_ancestry_home_keys(pid, int(bsd_info.ppid))
                    if bsd_info is not None else None
                )
                if environment is not None:
                    affected = set(environment_pointers) | (ancestry_keys or set())
                    if ancestry_keys is None and not environment_pointers:
                        affected = set(keyed_paths)
                    if not affected:
                        # Keep the accepted clear rule used for fd failures:
                        # children inherit CODEX_HOME, and readable processes
                        # with no home pointer cannot be workers for a retained
                        # dispatch home.
                        continue
                    unknown_keys.update(affected)
                    process_failures["short_read"] = process_failures.get("short_read", 0) + 1
                    failed_processes.add(pid)
                    process_metadata = process_owner_and_name(pid, bsd_info)
                    append_failure_detail({
                        "pid": pid, "uid": process_metadata.get("uid"),
                        "process_name": process_metadata.get("process_name"),
                        "proc_pidpath": executable_path,
                        "reason": "short_read",
                        "attribution": "dispatch_environment_or_ancestry",
                        "environment_variable_names": sorted(environment_names),
                        "environment_home_names": sorted(keyed_paths[key].name for key in affected),
                    })
                    continue
                record_unreadable_process(
                    pid, "short_read", bsd_info=bsd_info,
                    executable_path=executable_path, error=None,
                    parent_pid=bsd_info.ppid if bsd_info is not None else None,
                )
                continue
        for pid, initial in pending_eperm.items():
            if reprobe_eperm(pid, initial) == "timeout":
                return timed_out()
            if _deadline_reached(deadline):
                return timed_out()
        if _deadline_reached(deadline):
            return timed_out()
        diagnostics.update(
            backend="native", process_count=process_count,
            vnode_count=vnode_count, process_failures=process_failures,
            process_failure_count=len(failed_processes),
            process_failure_reasons=process_failures,
            descriptor_counts=descriptor_counts,
            errno_histogram=errno_histogram,
            process_failure_details=failure_details,
            process_listing_calls=process_listing_calls,
            process_listing_wall_seconds=process_listing_wall_seconds,
            process_listing_cpu_seconds=process_listing_cpu_seconds,
            process_identity_read_count=process_identity_read_count,
            fd_enumeration_count=fd_enumeration_count,
            descriptor_info_read_count=descriptor_info_read_count,
            eperm_reprobe_count=eperm_reprobe_count,
            unidentified_process_skip_count=unidentified_process_skip_count,
            ancestry_walk_count=ancestry_walk_count,
            foreign_uid_exemption_count=foreign_uid_exemption_count,
            apple_platform_exemption_count=apple_platform_exemption_count,
            exited_during_read_pids=sorted(exited_during_read),
            exited_before_read_pids=sorted(exited_before_read),
            process_identities=[list(identity) for identity in process_identities],
            listed_pids=listed_pids,
            resolved_without_identity_pids=sorted(resolved_without_identity),
            unidentified_pids=sorted(
                set(listed_pids)
                - {identity[0] for identity in process_identities}
                - resolved_without_identity
            ),
        )
        return {
            key: (False, "lsof_hit") if key in open_keys
            else (False, "lsof_unknown") if key in unknown_keys
            else (True, "")
            for key in keyed_paths
        }
    except (AttributeError, OSError, TypeError, ValueError) as exc:
        diagnostics.update(
            backend="unavailable", unavailable_reason=type(exc).__name__,
        )
        return None


def _legacy_scratch_process_snapshot(
    paths: list[Path], *, deadline: float | None = None,
    unavailable_processes: list[dict[str, str]] | None = None,
    census_diagnostics: dict[str, Any] | None = None,
    eligible_for_platform_eperm: bool | dict[str, bool] | None = False,
    previously_seen_processes: set[tuple[int, int, int]] | None = None,
    previously_unidentified_pids: set[int] | None = None,
    dispatch_workers: dict[int, list[dict[str, str]]] | None = None,
    candidate_home_ids: dict[str, str] | None = None,
    process_exemption_cache: dict[tuple[int, int, int, str, int, int], str] | None = None,
) -> dict[str, tuple[bool, str]]:
    keyed_paths = {os.path.abspath(path): path for path in paths}
    if not keyed_paths:
        return {}

    census_started = time.monotonic()
    census_cpu_started = time.process_time()
    native_diagnostics: dict[str, Any] = {}
    native = _native_open_file_snapshot(
        keyed_paths, native_diagnostics, deadline=deadline,
        eligible_for_platform_eperm=eligible_for_platform_eperm,
        previously_seen_processes=previously_seen_processes,
        previously_unidentified_pids=previously_unidentified_pids,
        dispatch_workers=dispatch_workers,
        candidate_home_ids=candidate_home_ids,
        process_exemption_cache=process_exemption_cache,
    )
    native_elapsed = time.monotonic() - census_started
    if census_diagnostics is not None:
        exited_pids = native_diagnostics.get("exited_during_read_pids", [])
        exited_before_read = native_diagnostics.get("exited_before_read_pids", [])
        census_diagnostics["last_exited_during_read_pids"] = exited_pids
        census_diagnostics["last_exited_before_read_pids"] = exited_before_read
        census_diagnostics["last_process_identities"] = native_diagnostics.get(
            "process_identities", [],
        )
        census_diagnostics["last_listed_pids"] = native_diagnostics.get("listed_pids", [])
        census_diagnostics["last_unidentified_pids"] = native_diagnostics.get(
            "unidentified_pids", [],
        )
        census_diagnostics["exited_before_read_pids"] = exited_before_read
        census_diagnostics["calls"] = census_diagnostics.get("calls", 0) + 1
        census_diagnostics["censuses_with_exited_pids"] = census_diagnostics.get(
            "censuses_with_exited_pids", 0,
        ) + bool(exited_pids)
        census_diagnostics["elapsed_seconds"] = census_diagnostics.get("elapsed_seconds", 0.0) + (
            native_elapsed
        )
        census_diagnostics["process_cpu_seconds"] = census_diagnostics.get(
            "process_cpu_seconds", 0.0,
        ) + (time.process_time() - census_cpu_started)
        census_diagnostics["backend"] = native_diagnostics.get("backend")
        census_diagnostics["unavailable_reason"] = native_diagnostics.get("unavailable_reason")
        census_diagnostics["processes_scanned_total"] = census_diagnostics.get(
            "processes_scanned_total", 0,
        ) + native_diagnostics.get("process_count", 0)
        for metric in (
            "process_listing_calls", "process_listing_wall_seconds",
            "process_listing_cpu_seconds", "process_identity_read_count",
            "fd_enumeration_count", "descriptor_info_read_count",
            "eperm_reprobe_count", "unidentified_process_skip_count",
            "ancestry_walk_count",
            "foreign_uid_exemption_count", "apple_platform_exemption_count",
        ):
            census_diagnostics[metric] = census_diagnostics.get(metric, 0) + (
                native_diagnostics.get(metric, 0)
            )
        if "process_count" in native_diagnostics:
            census_diagnostics["process_count"] = native_diagnostics["process_count"]
            census_diagnostics["vnode_count"] = native_diagnostics.get("vnode_count", 0)
        census_diagnostics["process_failure_count"] = census_diagnostics.get(
            "process_failure_count", 0,
        ) + native_diagnostics.get("process_failure_count", 0)
        errno_totals = census_diagnostics.setdefault("errno_histogram", {})
        for name, count in native_diagnostics.get("errno_histogram", {}).items():
            errno_totals[name] = errno_totals.get(name, 0) + count
        failure_details = census_diagnostics.setdefault("process_failure_details", [])
        for detail in native_diagnostics.get("process_failure_details", []):
            if len(failure_details) >= 20:
                break
            failure_details.append(detail)
        failure_totals = census_diagnostics.setdefault("process_failures", {})
        for reason, count in native_diagnostics.get("process_failures", {}).items():
            failure_totals[reason] = failure_totals.get(reason, 0) + count
        descriptor_totals = census_diagnostics.setdefault("descriptor_counts", {})
        for kind, count in native_diagnostics.get("descriptor_counts", {}).items():
            descriptor_totals[kind] = descriptor_totals.get(kind, 0) + count
    if native is not None:
        if census_diagnostics is not None:
            census_diagnostics["unknown_path_count"] = census_diagnostics.get(
                "unknown_path_count", 0,
            ) + sum(1 for clear, reason in native.values() if not clear and reason == "lsof_unknown")
        return native

    if census_diagnostics is not None:
        census_diagnostics["fallback"] = "lsof"

    def keep_all(reason: str) -> dict[str, tuple[bool, str]]:
        return {key: (False, reason) for key in keyed_paths}

    def finish_lsof(result: dict[str, tuple[bool, str]]) -> dict[str, tuple[bool, str]]:
        if census_diagnostics is not None:
            census_diagnostics["backend"] = "lsof"
            census_diagnostics["elapsed_seconds"] += max(
                0.0, time.monotonic() - census_started - native_elapsed,
            )
        return result

    uid = os.getuid()
    try:
        result = goalflight_subprocess.run_with_deadline(
            ["lsof", "-a", "-u", str(uid), "-Fpcfnt0"],
            capture_output=True, text=True, check=False,
            timeout=_LEGACY_SCRATCH_LSOF_TIMEOUT_SECONDS,
            deadline=deadline,
        )
    except subprocess.TimeoutExpired:
        return finish_lsof(keep_all("lsof_timeout"))
    except (OSError, subprocess.SubprocessError):
        return finish_lsof(keep_all("lsof_error"))
    if (
        result.returncode != 0
        or not goalflight_subprocess.lsof_stderr_is_mount_stat_warnings_only(result.stderr or "")
        or not result.stdout.endswith("\n")
    ):
        return finish_lsof(keep_all("lsof_error"))

    open_names: list[str] = []
    unavailable: dict[str, str] = {}
    process_count = 0
    in_process = False
    current_pid = ""
    current_command = ""
    # These Darwin file-descriptor handlers emit non-path names by design.
    # XNU classifies DTYPE_CHANNEL and DTYPE_NEXUS as Skywalk kernel
    # descriptors; PROC_PIDFDCHANNELINFO resolves DTYPE_CHANNEL to
    # struct kern_channel. See file_type_t in
    # https://www.newosxbook.com/src.php?file=%2Fbsd%2Fsys%2Ffile_internal.h&tree=xnu
    # and pid_channelinfo in
    # https://www.newosxbook.com/src.php?file=%2Fbsd%2Fkern%2Fproc_info.c&tree=xnu.
    # The public Apple lsof source has no handlers for these newer types.
    for record in result.stdout[:-1].split("\n"):
        if not record.endswith("\0"):
            return finish_lsof(keep_all("lsof_error"))
        fields: dict[str, str] = {}
        field_order: list[str] = []
        for raw_field in record[:-1].split("\0"):
            if not raw_field or raw_field[0] not in {"p", "c", "f", "t", "n"}:
                return finish_lsof(keep_all("lsof_error"))
            code, value = raw_field[0], raw_field[1:]
            if code in fields:
                return finish_lsof(keep_all("lsof_error"))
            fields[code] = value
            field_order.append(code)

        if record.startswith("p"):
            if field_order != ["p", "c"] or not fields["c"]:
                return finish_lsof(keep_all("lsof_error"))
            if not fields["p"].isdigit() or int(fields["p"]) <= 0:
                return finish_lsof(keep_all("lsof_error"))
            process_count += 1
            in_process = True
            current_pid = fields["p"]
            current_command = fields["c"]
            continue

        if not record.startswith("f") or not in_process or "f" not in fields or "n" not in fields:
            return finish_lsof(keep_all("lsof_error"))
        if field_order not in (["f", "n"], ["f", "t", "n"]):
            return finish_lsof(keep_all("lsof_error"))
        descriptor, name = fields["f"], fields["n"]
        file_type = fields.get("t")
        if not descriptor:
            return finish_lsof(keep_all("lsof_error"))
        if name.startswith("/proc/") and name.endswith("/fd: Permission denied"):
            pid = name[len("/proc/"):-len("/fd: Permission denied")]
            if pid.isdigit():
                return finish_lsof(keep_all("lsof_error"))
        if name.endswith((": FD unavailable", ": process unavailable")):
            unavailable[current_pid] = current_command
            continue
        if os.path.isabs(name):
            open_names.append(name)
        elif file_type in _LSOF_NON_FILE_TYPES:
            continue
        else:
            return finish_lsof(keep_all("lsof_error"))

    if process_count == 0:
        return finish_lsof(keep_all("lsof_error"))

    still_unavailable: list[dict[str, str]] = []
    for pid, command in unavailable.items():
        try:
            retry = goalflight_subprocess.run_with_deadline(
                ["lsof", "-a", "-p", pid, "-Fpcfnt0"],
                capture_output=True, text=True, check=False,
                timeout=_LEGACY_SCRATCH_LSOF_TIMEOUT_SECONDS,
                deadline=deadline,
            )
        except (OSError, subprocess.SubprocessError):
            retry = None
        retry_unavailable = False
        lsof_reports_exit = (
            retry is not None and retry.returncode == 1 and not retry.stdout
            and any(
                marker in (retry.stderr or "").lower()
                for marker in ("no such process", "no such file or directory")
            )
        )
        process_exited = False
        if lsof_reports_exit:
            try:
                os.kill(int(pid), 0)
            except ProcessLookupError:
                process_exited = True
            except OSError:
                pass
            if process_exited:
                continue
            retry_unavailable = True
        if (
            retry is not None and retry.returncode == 0
            and goalflight_subprocess.lsof_stderr_is_mount_stat_warnings_only(
                retry.stderr or "",
            ) and retry.stdout.endswith("\n")
        ):
            for record in retry.stdout[:-1].split("\n"):
                if not record.endswith("\0"):
                    retry_unavailable = True
                    break
                fields = record[:-1].split("\0")
                if fields and fields[0].startswith("p"):
                    continue
                names = [field[1:] for field in fields if field.startswith("n")]
                if len(names) != 1:
                    retry_unavailable = True
                    break
                name = names[0]
                if name.endswith((": FD unavailable", ": process unavailable")):
                    retry_unavailable = True
                    break
                if os.path.isabs(name):
                    open_names.append(name)
                elif not any(field.startswith("t") and field[1:] in _LSOF_NON_FILE_TYPES for field in fields):
                    retry_unavailable = True
                    break
        else:
            retry_unavailable = True
        if retry_unavailable:
            still_unavailable.append({"pid": pid, "command": command})
    if unavailable_processes is not None:
        known = {
            (row.get("pid"), row.get("command")) for row in unavailable_processes
        }
        unavailable_processes.extend(
            row for row in still_unavailable
            if (row["pid"], row["command"]) not in known
        )
    if still_unavailable:
        return finish_lsof(keep_all("lsof_unknown"))

    candidate_names: dict[str, dict[str, str]] = {}
    for key, path in keyed_paths.items():
        parent = os.path.abspath(path.parent)
        canonical_parent = os.path.realpath(parent)
        candidate_names.setdefault(parent, {})[path.name] = key
        candidate_names.setdefault(canonical_parent, {})[path.name] = key

    open_candidates: set[str] = set()
    for name in open_names:
        # lsof annotates unlinked open files; the path portion still identifies
        # the candidate tree. Keep both spellings to avoid stripping a literal
        # filename suffix unnecessarily.
        spellings = (name, name.removesuffix(" (deleted)"))
        for spelling in spellings:
            normalized = os.path.realpath(os.path.normpath(spelling))
            if not os.path.isabs(normalized):
                continue
            for root, names in candidate_names.items():
                prefix = root.rstrip(os.sep) + os.sep
                if not normalized.startswith(prefix):
                    continue
                relative = normalized[len(prefix):]
                candidate_name = relative.split(os.sep, 1)[0]
                key = names.get(candidate_name)
                if key is not None:
                    open_candidates.add(key)
                break

    return finish_lsof({
        key: (False, "lsof_hit") if key in open_candidates else (True, "")
        for key in keyed_paths
    })


def _home_process_snapshot(
    paths: list[Path], *, deadline: float | None,
    census_diagnostics: dict[str, Any],
    process_path_cache: dict[str, Any],
    max_age_seconds: float = 180.0,
) -> dict[str, tuple[bool, str]]:
    """Match homes against a shared, age-bounded cwd/open-file snapshot.

    Failed snapshots remain failed for the pass. In particular, never retry an
    incomplete process census once per home: that starves the entire sweep.
    The former census_pass_bound keep meant 20 identity-resolution passes
    never converged; path snapshots need no process-identity convergence.
    """
    started = time.monotonic()
    failure_reason = process_path_cache.get("failure_reason", "lsof_error")
    if (not process_path_cache or (
        process_path_cache.get("paths") is not None
        and started - process_path_cache["at"] >= max_age_seconds
    )):
        failure_reason = "lsof_error"
        process_path_cache.update(
            at=started, paths=None, failure_reason=failure_reason,
        )
        try:
            result = goalflight_subprocess.run_with_deadline(
                ["lsof", "-nP", "-F", "n"],
                capture_output=True, text=True,
                timeout=30.0, deadline=deadline, check=False,
            )
            if (result.returncode == 0 and result.stdout.endswith("\n")
                    and any(line.startswith("n/") for line in result.stdout.splitlines())
                    and goalflight_subprocess.lsof_stderr_is_mount_stat_warnings_only(
                        result.stderr or "",
                    )):
                process_path_cache["paths"] = sorted({
                    line[1:].removesuffix(" (deleted)")
                    for line in result.stdout.splitlines() if line.startswith("n/")
                })
        except subprocess.TimeoutExpired:
            failure_reason = "lsof_timeout"
        except (OSError, subprocess.SubprocessError, TimeoutError):
            failure_reason = (
                "sweep_deadline" if _deadline_reached(deadline) else "lsof_error"
            )
        process_path_cache["failure_reason"] = failure_reason
        census_diagnostics["calls"] = census_diagnostics.get("calls", 0) + 1
        census_diagnostics["backend"] = "system_lsof"
        census_diagnostics["elapsed_seconds"] = census_diagnostics.get(
            "elapsed_seconds", 0.0,
        ) + time.monotonic() - started
    reason = (
        "sweep_deadline" if _deadline_reached(deadline) else failure_reason
    )
    open_paths = process_path_cache.get("paths")
    if open_paths is None or _deadline_reached(deadline):
        return {os.path.abspath(path): (False, reason) for path in paths}
    matched = {}
    for path in paths:
        key = os.path.abspath(path)
        exact = bisect_left(open_paths, key)
        prefix = key + os.sep
        descendant = bisect_left(open_paths, prefix)
        occupied = (
            exact < len(open_paths) and open_paths[exact] == key
        ) or (
            descendant < len(open_paths) and open_paths[descendant].startswith(prefix)
        )
        matched[key] = (False, "lsof_hit") if occupied else (True, "")
    if time.monotonic() - process_path_cache["at"] > max_age_seconds:
        # A slow snapshot cannot certify a fresh final verdict. Keep the
        # remainder of this pass closed, just as for an incomplete snapshot.
        process_path_cache.update(paths=None, failure_reason="lsof_error")
        return {key: (False, "lsof_timeout") for key in matched}
    return matched


def _final_home_process_snapshot(
    paths: list[Path], *, deadline: float | None,
    census_diagnostics: dict[str, Any],
    process_path_cache: dict[str, Any] | None = None,
    max_age_seconds: float = 180.0,
) -> tuple[dict[str, tuple[bool, str]], str]:
    return _home_process_snapshot(
        paths, deadline=deadline, census_diagnostics=census_diagnostics,
        process_path_cache=process_path_cache if process_path_cache is not None else {},
        max_age_seconds=max_age_seconds,
    ), ""


def _home_process_removal_reason(
    paths: list[Path], *, deadline: float | None,
    census_diagnostics: dict[str, Any], process_path_cache: dict[str, Any],
) -> str:
    """Refresh stale evidence after the tree/ledger guards, right at removal."""
    opened, reason = _final_home_process_snapshot(
        paths, deadline=deadline, census_diagnostics=census_diagnostics,
        process_path_cache=process_path_cache, max_age_seconds=10.0,
    )
    if reason:
        return reason
    for path in paths:
        clear, reason = opened.get(os.path.abspath(path), (False, "lsof_error"))
        if not clear:
            return "open_file" if reason == "lsof_hit" else reason
    return ""


def _cleanup_hold_reason(
    path: Path, dispatch_ids: Iterable[str], *, scratch_only: bool = False,
    match_path_name: bool = False,
) -> str:
    """Return why an operator hold keeps this artifact, or "".

    cleanup-holds.txt has one dispatch id or absolute path per line, with ``#`` comments.
    Only an entry's last path component is compared, so a path in any spelling of its
    parent holds the matching artifact and nothing is resolved. A ``.scratch`` name
    only matches a scratch directory. A missing file means no holds; one that cannot
    be read keeps every artifact. Reread each time, so a new hold takes effect during
    a pass.
    """
    try:
        text = (default_homes_dir().parent / "cleanup-holds.txt").read_text(encoding="utf-8")
    except FileNotFoundError:
        return ""
    except (OSError, ValueError):
        return "holds_unreadable"
    names = {
        line.split("#", 1)[0].strip().rstrip("/").rpartition("/")[2]
        for line in text.splitlines()
    } - {""}
    matched = set(dispatch_ids)
    if scratch_only and path.name.endswith(".scratch"):
        matched.add(path.name)
    elif match_path_name and not path.name.endswith(".scratch"):
        matched.add(path.name)
    return "held" if not names.isdisjoint(matched) else ""


def _codex_home_final_removal_reason(
    item: dict[str, Any], *, deadline: float | None,
) -> str:
    ledger_dir = item.get("ledger_dir")
    signatures = item.get("ledger_signatures")
    if ledger_dir is None or not isinstance(signatures, dict):
        return "ledger_unreadable"
    if deadline is not None and time.monotonic() >= deadline:
        return "sweep_deadline"
    try:
        current_names = {
            name for name in os.listdir(ledger_dir) if name.endswith(".json")
        }
    except OSError:
        return "ledger_unreadable"
    if current_names - set(item.get("ledger_names") or ()):
        return "eligibility_changed"
    record_names = set(signatures)
    fresh_records = _records_from_directory(
        ledger_dir, record_names=record_names, deadline=deadline,
    )
    if not _records_complete_for_names(fresh_records, record_names):
        return "ledger_unreadable"
    records = _merge_records(item.get("records", []), fresh_records)
    by_id, _children = _relationships(records)
    dispatch_id = item["dispatch_id"]
    chain_ids = set(item.get("chain_ids") or ())
    pending_resume_ids = _pending_codex_home_resume_ids()
    if pending_resume_ids is None:
        return "resume_queue_unreadable"
    if pending_resume_ids & (chain_ids | {dispatch_id}):
        return "pending_resume"
    if chain_ids:
        fresh_chain_ids = _resume_chain_ids(dispatch_id, by_id)
        if fresh_chain_ids != chain_ids:
            return "eligibility_changed"
    if "harvest_decision" in item and _codex_home_harvest_final_reason(chain_ids, by_id, item["harvest_decision"], item.get("now") or dt.datetime.now(dt.timezone.utc)):
        return "unharvested_work"
    signature_reason = _relevant_record_signatures_unchanged(
        ledger_dir, signatures, deadline=deadline,
    )
    if signature_reason == "deadline":
        return "sweep_deadline"
    return signature_reason or ""


def _delete_artifact(
    path: Path, kind: str, *, before_delete: Callable[[], bool] | None = None,
    owned_roots: Iterable[Path] = (), deadline: float | None = None,
) -> bool:
    try:
        if _deadline_reached(deadline):
            return False
        info = path.lstat()
        if stat_module.S_ISLNK(info.st_mode):
            if kind != "home":
                return False
            if before_delete is not None and not before_delete():
                return False
            if _deadline_reached(deadline):
                return False
            current = path.lstat()
            if not stat_module.S_ISLNK(current.st_mode):
                return False
            path.unlink()
            return True
        if kind == "scratch":
            return False
        if kind in {"home", "grok_session", "legacy_scratch"}:
            if not stat_module.S_ISDIR(info.st_mode):
                return False
            resolved = path.resolve(strict=True)
            if kind == "home" and any(
                resolved == root.resolve(strict=False) for root in owned_roots
            ):
                return False
            if before_delete is not None and not before_delete():
                return False
            if kind == "legacy_scratch" and _deadline_reached(deadline):
                # Legacy roots have no quarantine protocol to roll back.
                return False
            elif kind == "home":
                marker_data = _codex_home_removal_marker(path)
                if marker_data is None:
                    return False
                current = path.lstat()
                if (
                    not stat_module.S_ISDIR(current.st_mode)
                    or stat_module.S_ISLNK(current.st_mode)
                    or (current.st_dev, current.st_ino)
                    != (marker_data["device"], marker_data["inode"])
                ):
                    return False
                cleanup_progress.rmtree(path)
            else:
                shutil.rmtree(path)
        else:
            if not path.is_file():
                return False
            if before_delete is not None and not before_delete():
                return False
            path.unlink()
        return True
    except OSError:
        return False


@contextlib.contextmanager
def _retention_alarm(timeout: float, interrupt: Callable[..., None]):
    """Bound a synchronous operation, preserving any earlier outer alarm."""
    if timeout <= 0:
        interrupt(None, None)
    if threading.current_thread() is not threading.main_thread() or not hasattr(signal, "setitimer"):
        yield
        return
    previous_handler = signal.getsignal(signal.SIGALRM)
    previous_timer = signal.getitimer(signal.ITIMER_REAL)
    if 0 < previous_timer[0] <= timeout:
        yield
        return
    started = time.monotonic()
    signal.signal(signal.SIGALRM, interrupt)
    signal.setitimer(signal.ITIMER_REAL, timeout)
    try:
        yield
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, previous_handler)
        if previous_timer[0] > 0:
            signal.setitimer(
                signal.ITIMER_REAL,
                max(0.001, previous_timer[0] - (time.monotonic() - started)),
                previous_timer[1],
            )


def _tree_snapshot(
    root: Path, *, deadline: float | None = None,
    max_entries: int | None = DISPATCH_SCRATCH_WALK_MAX_ENTRIES,
) -> dict[str, Any]:
    """Inventory a real directory without following links."""
    timeout = DISPATCH_SCRATCH_WALK_TIMEOUT_SECONDS
    if deadline is not None:
        timeout = min(timeout, deadline - time.monotonic())
    if timeout <= 0:
        raise TimeoutError("tree snapshot deadline reached")

    def interrupt_walk(_signum: int, _frame: Any) -> None:
        raise _TreeWalkLimitExceeded("walk_timeout")

    with _retention_alarm(timeout, interrupt_walk):
        return _tree_snapshot_impl(root, deadline=deadline, max_entries=max_entries)


def _tree_snapshot_impl(
    root: Path, *, deadline: float | None = None,
    max_entries: int | None = DISPATCH_SCRATCH_WALK_MAX_ENTRIES,
) -> dict[str, Any]:
    if deadline is not None and time.monotonic() >= deadline:
        raise TimeoutError("tree snapshot deadline reached")
    root_info = root.lstat()
    if not stat_module.S_ISDIR(root_info.st_mode) or stat_module.S_ISLNK(root_info.st_mode):
        raise OSError(f"not a real directory: {root}")
    root_device = root_info.st_dev

    def signature(path: Path, info: os.stat_result) -> tuple[Any, ...]:
        link_target = os.readlink(path) if stat_module.S_ISLNK(info.st_mode) else None
        return (
            info.st_dev, info.st_ino, info.st_mode, info.st_nlink, info.st_size,
            info.st_mtime_ns, info.st_ctime_ns, link_target,
        )

    entries = {root.name}
    fingerprints = {root.name: signature(root, root_info)}
    newest_mtime = root_info.st_mtime
    newest_mtime_ns = root_info.st_mtime_ns
    seen_inodes: set[tuple[int, int]] = set()
    allocated_bytes = _allocated_inode_bytes(root_info, seen_inodes)
    has_symlink = False
    walked_entries = 0

    def onerror(error: OSError) -> None:
        raise error

    for directory, directories, files in os.walk(root, topdown=True, followlinks=False, onerror=onerror):
        parent = Path(directory)
        for name in [*directories, *files]:
            if deadline is not None and time.monotonic() >= deadline:
                raise TimeoutError("tree snapshot deadline reached")
            if max_entries is not None and walked_entries >= max_entries:
                raise _TreeWalkLimitExceeded("walk_entry_limit")
            path = parent / name
            info = path.lstat()
            if info.st_dev != root_device:
                raise _TreeWalkLimitExceeded("cross_device_entry")
            relative = path.relative_to(root.parent).as_posix()
            entries.add(relative)
            fingerprints[relative] = signature(path, info)
            newest_mtime = max(newest_mtime, info.st_mtime)
            newest_mtime_ns = max(newest_mtime_ns, info.st_mtime_ns)
            allocated_bytes += _allocated_inode_bytes(info, seen_inodes)
            if stat_module.S_ISLNK(info.st_mode):
                has_symlink = True
                if name in directories:
                    directories.remove(name)
            walked_entries += 1
            cleanup_progress.advance()

    return {
        "root": str(root),
        "entries": entries,
        "fingerprints": fingerprints,
        "newest_mtime": newest_mtime,
        "newest_mtime_ns": newest_mtime_ns,
        "allocated_bytes": allocated_bytes,
        "has_symlink": has_symlink,
    }


def _tree_snapshot_unchanged(
    snapshot: dict[str, Any], *, deadline: float | None = None,
) -> bool:
    root = Path(snapshot["root"])
    for relative, expected in snapshot["fingerprints"].items():
        if deadline is not None and time.monotonic() >= deadline:
            raise TimeoutError("tree verification deadline reached")
        path = root.parent / relative
        info = path.lstat()
        link_target = os.readlink(path) if stat_module.S_ISLNK(info.st_mode) else None
        current = (
            info.st_dev, info.st_ino, info.st_mode, info.st_nlink, info.st_size,
            info.st_mtime_ns, info.st_ctime_ns, link_target,
        )
        if current != expected:
            return False
    return True


def _codex_home_target(home: Path) -> Path | None:
    """Resolve an owned home link for inspection; deletion only unlinks it."""
    try:
        info = home.lstat()
        if stat_module.S_ISDIR(info.st_mode) and not stat_module.S_ISLNK(info.st_mode):
            return home
        if not stat_module.S_ISLNK(info.st_mode):
            return None
        target = home.resolve(strict=True)
        owned_root = home.parent.parent.resolve(strict=True)
        target_info = target.stat()
        if (
            target in {owned_root, home.parent.resolve(strict=True)}
            or not target.is_relative_to(owned_root)
            or not stat_module.S_ISDIR(target_info.st_mode)
        ):
            return None
        return target
    except (OSError, RuntimeError):
        return None


def _codex_home_age_timestamp(
    home: Path, target_info: os.stat_result,
) -> float | None:
    """Return reliable birth metadata for a missing-ledger home."""
    target_created = getattr(target_info, "st_birthtime", None)
    if (
        isinstance(target_created, bool)
        or not isinstance(target_created, (int, float))
        or target_created <= 0
    ):
        target_created = None
    if not home.is_symlink():
        return float(target_created) if target_created is not None else None
    try:
        link_info = home.lstat()
    except OSError:
        return None
    link_created = getattr(link_info, "st_birthtime", None)
    if (
        isinstance(link_created, bool)
        or not isinstance(link_created, (int, float))
        or link_created <= 0
        or target_created is None
    ):
        return None
    return float(max(target_created, link_created))


def _codex_home_referenced(
    records: list[dict[str, Any]], dispatch_id: str, home: Path,
) -> bool:
    home_real = home.resolve(strict=False)
    for row in records:
        row_id = row.get("dispatch_id")
        owner_id = row.get("codex_home_owner_dispatch_id")
        if (
            isinstance(row_id, (str, bytes))
            and _canonical_home_id(row_id) == dispatch_id
        ) or (
            isinstance(owner_id, (str, bytes))
            and _canonical_home_id(owner_id) == dispatch_id
        ):
            return True
        raw_home = row.get("codex_home")
        if isinstance(raw_home, str) and raw_home:
            try:
                if Path(raw_home).expanduser().resolve(strict=False) == home_real:
                    return True
            except (OSError, RuntimeError, ValueError):
                return True
    return False


def _quarantine_and_remove_home(
    home: Path, *, dispatch_id: str, homes_dir: Path,
    dispatch_dir: Path, snapshot: dict[str, Any], now: dt.datetime,
    deadline: float | None, recorded_chain_ids: set[str] | None = None,
    census_diagnostics: dict[str, Any] | None = None,
    eligible_for_platform_eperm: bool | None = False,
    dispatch_workers: dict[int, list[dict[str, str]]] | None = None,
    quarantine_paths: list[str] | None = None,
    dry: bool = False,
) -> tuple[bool, str]:
    """Run the shared removal batch for one home."""
    diagnostics = census_diagnostics if census_diagnostics is not None else {}
    result, = _quarantine_and_remove_home_batch(
        [{
            "home": home, "dispatch_id": dispatch_id,
            "dispatch_dir": dispatch_dir, "snapshot": snapshot, "now": now,
            "minimum_age": CODEX_HOME_RETENTION_WINDOW.total_seconds(),
            "eligible_for_platform_eperm": eligible_for_platform_eperm,
        }],
        homes_dir=homes_dir, deadline=deadline,
        census_diagnostics=diagnostics,
        quarantine_paths=quarantine_paths if quarantine_paths is not None else [],
        dispatch_workers=dispatch_workers, dry=dry,
    )
    return result


def _quarantine_and_remove_home_batch(
    homes: list[dict[str, Any]], *, homes_dir: Path, deadline: float | None,
    census_diagnostics: dict[str, Any], quarantine_paths: list[str],
    dispatch_workers: dict[int, list[dict[str, str]]] | None = None,
    extra_final_paths: list[Path] | None = None,
    extra_final_home_count: int = 0,
    final_census_result: dict[str, Any] | None = None,
    process_path_cache: dict[str, Any] | None = None,
    stop_at_free_space_bytes: int | None = None,
    dry: bool = False,
) -> list[tuple[bool, str]]:
    """Check or remove all candidates after quarantining them as one batch."""
    if process_path_cache is None:
        process_path_cache = {}
    staged = [
        {**candidate, "renamed": False, "rename_attempted": False, "quarantine": None,
         "deletion_marker": None, "stage_marker_write_failed": False,
         "outcome": "deletable", "reason": ""}
        for candidate in homes
    ]

    def keep(item: dict[str, Any], outcome: str, reason: str) -> None:
        # Outcomes only move toward a stronger keep decision.
        rank = {"deletable": 0, "deadline": 1, "occupant": 2, "restore_failure": 3, "privacy": 4}
        if rank[outcome] > rank[item["outcome"]]:
            item["outcome"] = outcome
            item["reason"] = reason

    cleanup_fatal: BaseException | None = None

    def finalize() -> list[tuple[bool, str]]:
        nonlocal cleanup_fatal
        results = []
        for item in staged:
            renamed = item["renamed"] or (
                item["rename_attempted"] and item["quarantine"] is not None
                and os.path.lexists(item["quarantine"])
            )
            if renamed:
                item["renamed"] = True
            if item["outcome"] == "deleted":
                results.append((True, ""))
                continue
            if dry and item["outcome"] == "deletable":
                results.append((True, ""))
                continue
            if item["outcome"] == "privacy" and renamed:
                quarantine_paths.append(os.fspath(item["quarantine"]))
                results.append((False, item["reason"] or "homes_root_not_private"))
                continue
            marker = item.get("deletion_marker")
            marker_data = (
                _read_codex_home_deletion_marker(marker)
                if marker is not None and os.path.lexists(marker) else None
            )
            removal_committed = (
                marker_data is not None and marker_data.get("phase") == "removing"
            )
            if renamed and (
                item["stage_marker_write_failed"] or removal_committed
            ):
                quarantine_paths.append(os.fspath(item["quarantine"]))
                results.append((False, item["reason"] or "deletion_incomplete"))
                continue
            if item["outcome"] == "deletable" and not renamed:
                results.append((True, ""))
                continue
            if renamed:
                quarantine, home = item["quarantine"], item["home"]
                marker = item.get("deletion_marker")
                try:
                    if os.path.lexists(home):
                        raise FileExistsError(os.fspath(home))
                    os.rename(quarantine, home)
                    item["renamed"] = False
                    item["rename_attempted"] = False
                except BaseException as exc:
                    quarantine_remains = os.path.lexists(quarantine)
                    original_exists = os.path.lexists(home)
                    reason = (
                        "deletion_rollback_conflict"
                        if quarantine_remains and original_exists
                        else f"quarantine_restore_failed:{type(exc).__name__}"
                    )
                    if not quarantine_remains and original_exists:
                        item["renamed"] = False
                    keep(item, "restore_failure", reason)
                    quarantine_paths.append(
                        os.fspath(quarantine if quarantine_remains else marker)
                    )
                    census_diagnostics.setdefault("batch_cleanup_errors", []).append(
                        f"{quarantine}: restore failed: {type(exc).__name__}: {exc}"
                    )
                    if not isinstance(exc, Exception) and cleanup_fatal is None:
                        cleanup_fatal = exc
                    results.append((False, reason))
                    continue
                if marker is not None and os.path.lexists(marker):
                    try:
                        marker.unlink()
                        _fsync_codex_home_directory(homes_dir)
                    except BaseException as exc:
                        reason = "deletion_rollback_marker_cleanup_failed"
                        keep(item, "restore_failure", reason)
                        if os.path.lexists(marker):
                            quarantine_paths.append(os.fspath(marker))
                        census_diagnostics.setdefault("batch_cleanup_errors", []).append(
                            f"{marker}: rollback marker cleanup failed: {type(exc).__name__}: {exc}"
                        )
                        if not isinstance(exc, Exception) and cleanup_fatal is None:
                            cleanup_fatal = exc
                        results.append((False, reason))
                        continue
                results.append((False, item["reason"] or "unreadable"))
            else:
                results.append((False, item["reason"] or "changed_before_delete"))
        return results

    fatal: BaseException | None = None
    try:
        for index, item in enumerate(staged):
            if deadline is not None and time.monotonic() >= deadline:
                for pending in staged[index:]:
                    keep(pending, "deadline", "sweep_deadline")
                break
            home = item["home"]
            try:
                before = home.lstat()
                if not stat_module.S_ISDIR(before.st_mode) or stat_module.S_ISLNK(before.st_mode):
                    item["reason"] = "changed_before_delete"
                    item["outcome"] = "occupant"
                    continue
                quarantine = home.with_name(
                    f".reaping-{home.name}-{before.st_ino}-{time.time_ns()}"
                )
                item["quarantine"] = quarantine
                item["deletion_marker"] = _codex_home_deletion_marker_path(
                    homes_dir, quarantine,
                )
                if not _private_codex_home(homes_dir, home):
                    item["outcome"], item["reason"] = "privacy", "homes_root_not_private"
                    continue
                if dry:
                    item["fresh"] = _tree_snapshot(home, deadline=deadline)
                    if (_normalized_home_fingerprints(item["snapshot"], home.name)
                            != _normalized_home_fingerprints(item["fresh"], home.name)):
                        item["outcome"], item["reason"] = "occupant", "changed_before_delete"
                    continue
                item["rename_attempted"] = True
                os.rename(home, quarantine)
                item["renamed"] = True
                moved = quarantine.lstat()
                if (moved.st_dev, moved.st_ino) != (before.st_dev, before.st_ino):
                    item["outcome"], item["reason"] = "occupant", "changed_before_delete"
                    continue
                item["staged_identity"] = (moved.st_dev, moved.st_ino)
                if not _private_codex_home(homes_dir, quarantine):
                    item["outcome"], item["reason"] = "privacy", "homes_root_not_private"
                    continue
                try:
                    item["deletion_marker"] = _write_codex_home_deletion_marker(
                        homes_dir, home, quarantine,
                        expected_identity=item["staged_identity"], phase="staged",
                    )
                except BaseException:
                    item["stage_marker_write_failed"] = True
                    raise
                item["fresh"] = _tree_snapshot(quarantine, deadline=deadline)
                if (_normalized_home_fingerprints(item["snapshot"], home.name)
                        != _normalized_home_fingerprints(item["fresh"], quarantine.name)):
                    item["outcome"], item["reason"] = "occupant", "changed_before_delete"
            except TimeoutError:
                keep(item, "deadline", "sweep_deadline")
            except Exception:
                keep(item, "occupant", "unreadable")

        if deadline is not None and time.monotonic() >= deadline:
            for item in staged:
                if item["outcome"] == "deletable":
                    keep(item, "deadline", "sweep_deadline")

        selected = [
            item for item in staged
            if (dry or item["renamed"]) and item["outcome"] == "deletable"
        ]
        if selected or extra_final_paths:
            # Match both names: a reused snapshot saw the original home; a
            # refreshed snapshot after rename sees the quarantined name. Cwd
            # entries and open files are both included by system-wide lsof.
            selected_paths = [
                path for item in selected
                for path in ((item["home"],) if dry else (item["quarantine"], item["home"]))
            ]
            selected_paths.extend(extra_final_paths or [])
            selected_paths = list(dict.fromkeys(selected_paths))
            opened: dict[str, tuple[bool, str]] = {}
            reason = ""
            final_census_started = 0.0

            def refresh_final_census() -> None:
                nonlocal opened, reason, final_census_started
                final_census_started = time.monotonic()
                try:
                    opened, reason = _final_home_process_snapshot(
                        selected_paths, deadline=deadline,
                        census_diagnostics=census_diagnostics,
                        process_path_cache=(process_path_cache if dry else {}),
                        max_age_seconds=10.0,
                    )
                except Exception:
                    opened, reason = {}, "sweep_deadline" if (
                        deadline is not None and time.monotonic() >= deadline
                    ) else "unreadable"
                captured_at = time.monotonic()
                if final_census_result is not None:
                    final_census_result.update(
                        opened=opened, reason=reason,
                        started_at=final_census_started,
                        captured_at=captured_at,
                    )
                census_diagnostics["final_census_calls"] = census_diagnostics.get(
                    "final_census_calls", 0,
                ) + 1
                census_diagnostics["final_census_homes"] = census_diagnostics.get(
                    "final_census_homes", 0,
                ) + len(selected) + extra_final_home_count

            refresh_final_census()
            if deadline is not None and time.monotonic() >= deadline:
                for item in staged:
                    if (dry or item["renamed"]) and item["outcome"] == "deletable":
                        keep(item, "deadline", "sweep_deadline")
            elif reason:
                for item in selected:
                    check_paths = (item["home"],) if dry else (item["quarantine"], item["home"])
                    hit = next((opened.get(os.path.abspath(path), (True, ""))
                                for path in check_paths
                                if not opened.get(os.path.abspath(path), (True, ""))[0]), None)
                    keep(
                        item, "occupant",
                        "open_file" if hit and hit[1] == "lsof_hit"
                        else hit[1] if hit else reason,
                    )
            else:
                for item in selected:
                    check_paths = (item["home"],) if dry else (item["quarantine"], item["home"])
                    hit = next((opened.get(os.path.abspath(path), (False, "lsof_error"))
                                for path in check_paths
                                if not opened.get(os.path.abspath(path), (False, "lsof_error"))[0]), None)
                    if hit:
                        keep(item, "occupant", "open_file" if hit[1] == "lsof_hit" else hit[1])

        for item in staged:
            if (not dry and not item["renamed"]) or item["outcome"] != "deletable":
                continue
            tombstone_path: Path | None = None
            tombstone_created = False
            if stop_at_free_space_bytes is not None:
                try:
                    free_bytes = shutil.disk_usage(homes_dir).free
                except OSError:
                    keep(item, "occupant", "disk_space_unknown")
                    continue
                if free_bytes >= stop_at_free_space_bytes:
                    keep(item, "occupant", "free_space_floor_recovered")
                    continue
            try:
                target = item["home"] if dry else item["quarantine"]
                last = _tree_snapshot(target, deadline=deadline)
                if last["fingerprints"] != item["fresh"]["fingerprints"]:
                    keep(item, "occupant", "changed_before_delete")
                else:
                    age_seconds = item.get("awake_age_seconds")
                    if age_seconds is None:
                        keep(item, "occupant", "awake_age_unknown")
                    elif age_seconds < item["minimum_age"]:
                        keep(item, "occupant", "recently_modified")
                if item["outcome"] != "deletable":
                    continue
                if deadline is not None and time.monotonic() >= deadline:
                    keep(item, "deadline", "sweep_deadline")
                elif not _private_codex_home(homes_dir, target):
                    keep(item, "privacy", "homes_root_not_private")
                elif dry:
                    reason = _home_process_removal_reason(
                        [target], deadline=deadline,
                        census_diagnostics=census_diagnostics,
                        process_path_cache=process_path_cache,
                    )
                    if reason:
                        keep(item, "occupant", reason)
                    continue
                else:
                    last_guard_reason = ""

                    def before_home_removal(
                        q=item["quarantine"], candidate=item,
                    ) -> bool:
                        nonlocal last_guard_reason, tombstone_path, tombstone_created
                        if not _private_codex_home(homes_dir, q):
                            last_guard_reason = "homes_root_not_private"
                            return False
                        last_guard_reason = (
                            _codex_home_final_removal_reason(
                                candidate, deadline=deadline,
                            )
                            if "ledger_dir" in candidate else ""
                        )
                        if not last_guard_reason and candidate.get("chain_ids"):
                            terminal_record = candidate.get("by_id", {}).get(
                                candidate.get("dispatch_id"),
                            )
                            try:
                                tombstone_path, tombstone_created = (
                                    _write_codex_home_tombstone(
                                        homes_dir, candidate["dispatch_id"],
                                        ended_at=(
                                            _parse_ended_at(terminal_record)
                                            if isinstance(terminal_record, dict)
                                            else None
                                        ),
                                    )
                                )
                            except OSError:
                                last_guard_reason = "tombstone_unwritable"
                                return False
                        if not last_guard_reason:
                            if time.monotonic() - final_census_started > 10.0:
                                refresh_final_census()
                            last_guard_reason = reason
                            if not last_guard_reason:
                                for check_path in (q, candidate["home"]):
                                    clear, open_reason = opened.get(
                                        os.path.abspath(check_path),
                                        (False, "lsof_error"),
                                    )
                                    if not clear:
                                        last_guard_reason = (
                                            "open_file" if open_reason == "lsof_hit"
                                            else open_reason
                                        )
                                        break
                        # Last, after the census, so a hold added while it ran still counts.
                        if not last_guard_reason:
                            last_guard_reason = _cleanup_hold_reason(
                                candidate["home"], candidate.get("chain_ids") or (),
                                match_path_name=True,
                            )
                        if not last_guard_reason:
                            if _deadline_reached(deadline):
                                last_guard_reason = "sweep_deadline"
                                return False
                            try:
                                current = q.lstat()
                            except OSError:
                                last_guard_reason = "changed_before_delete"
                                return False
                            if (
                                not stat_module.S_ISDIR(current.st_mode)
                                or stat_module.S_ISLNK(current.st_mode)
                                or (current.st_dev, current.st_ino)
                                != candidate["staged_identity"]
                            ):
                                last_guard_reason = "changed_before_delete"
                                return False
                            try:
                                _set_codex_home_deletion_phase(
                                    candidate["deletion_marker"],
                                    expected="staged", phase="removing",
                                )
                            except OSError:
                                # A failed directory sync can follow a successful
                                # marker replace. The deletion path verifies the
                                # published phase and inode before removing the tree.
                                pass
                        return not last_guard_reason

                    if not _delete_artifact(
                        item["quarantine"], "home",
                        owned_roots=(homes_dir, homes_dir.parent),
                        before_delete=before_home_removal, deadline=deadline,
                    ):
                        _discard_codex_home_tombstone(
                            tombstone_path, created=tombstone_created,
                        )
                        if last_guard_reason:
                            outcome = (
                                "privacy"
                                if last_guard_reason == "homes_root_not_private"
                                else "deadline"
                                if last_guard_reason == "sweep_deadline"
                                else "occupant"
                            )
                            keep(item, outcome, last_guard_reason)
                        elif not _private_codex_home(homes_dir, item["quarantine"]):
                            keep(item, "privacy", "homes_root_not_private")
                        else:
                            keep(item, "occupant", "changed_before_delete")
                    else:
                        # A new reader could race the census through a quarantined
                        # path; workers cannot reach the old home path after rename,
                        # and cwd/open-file readers are caught by the census. This
                        # leaves the same census-to-delete window as the former
                        # per-home gate, with no live worker able to discover the
                        # generated quarantine name.
                        if os.path.lexists(item["quarantine"]):
                            keep(item, "occupant", "deletion_unverified")
                        else:
                            item["renamed"] = False
                            item["outcome"], item["reason"] = "deleted", ""
                            try:
                                _complete_codex_home_deletion(
                                    homes_dir, item["home"], item["quarantine"],
                                )
                            except OSError:
                                # The tree is already verified absent. A retained
                                # marker lets restart recovery finish bookkeeping.
                                pass
            except TimeoutError:
                _discard_codex_home_tombstone(
                    tombstone_path, created=tombstone_created,
                )
                keep(item, "deadline", "sweep_deadline")
            except Exception:
                _discard_codex_home_tombstone(
                    tombstone_path, created=tombstone_created,
                )
                keep(item, "occupant", "unreadable")
    except BaseException as exc:
        fatal = exc
        for item in staged:
            if item["outcome"] == "deletable":
                keep(item, "occupant", "unreadable")
    finally:
        outcomes = finalize()
    if fatal is not None or cleanup_fatal is not None:
        for path in quarantine_paths:
            print(f"codex home quarantine retained after interruption: {path}", file=sys.stderr)
        for error in census_diagnostics.get("batch_cleanup_errors", []):
            print(f"codex home quarantine cleanup error: {error}", file=sys.stderr)
        raise fatal if fatal is not None else cleanup_fatal
    return outcomes


_CODEX_HOME_DELETION_MARKER_PREFIX = ".delete-started-"
_CODEX_HOME_DELETION_TEMP_PREFIX = ".delete-marker-tmp-"
_CODEX_HOME_DELETION_MARKER_SCHEMA = "goalflight.codex-home-deletion.v1"


def _codex_home_deletion_marker_path(homes_dir: Path, staged: Path) -> Path:
    digest = hashlib.sha256(staged.name.encode("utf-8")).hexdigest()
    return homes_dir / f"{_CODEX_HOME_DELETION_MARKER_PREFIX}{digest}.json"


def _fsync_codex_home_directory(homes_dir: Path) -> None:
    flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0) | getattr(os, "O_NOFOLLOW", 0)
    fd = os.open(homes_dir, flags)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _replace_codex_home_deletion_record(marker: Path, payload: bytes) -> None:
    temporary: Path | None = None
    try:
        with tempfile.NamedTemporaryFile(
            "wb", dir=marker.parent, prefix=_CODEX_HOME_DELETION_TEMP_PREFIX,
            delete=False,
        ) as stream:
            temporary = Path(stream.name)
            if stream.write(payload) != len(payload):
                raise OSError("short Codex home deletion record write")
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, marker)
        temporary = None
        _fsync_codex_home_directory(marker.parent)
    except OSError:
        if temporary is not None:
            try:
                temporary.unlink(missing_ok=True)
            except OSError:
                pass
        raise


def _codex_home_deletion_marker_data(
    original: Path, staged: Path, info: os.stat_result, *, phase: str,
) -> dict[str, Any]:
    return {
        "schema": _CODEX_HOME_DELETION_MARKER_SCHEMA,
        "original": original.name,
        "staged": staged.name,
        "device": info.st_dev,
        "inode": info.st_ino,
        "phase": phase,
    }


def _write_codex_home_deletion_marker(
    homes_dir: Path, original: Path, staged: Path, *,
    expected_identity: tuple[int, int], phase: str,
) -> Path:
    if not _private_codex_home(homes_dir, staged):
        raise OSError("quarantined Codex home is not private")
    info = staged.lstat()
    if (
        not stat_module.S_ISDIR(info.st_mode)
        or stat_module.S_ISLNK(info.st_mode)
        or (info.st_dev, info.st_ino) != expected_identity
    ):
        raise OSError("quarantined Codex home changed before deletion")
    marker = _codex_home_deletion_marker_path(homes_dir, staged)
    payload = json.dumps(
        _codex_home_deletion_marker_data(original, staged, info, phase=phase),
        sort_keys=True, separators=(",", ":"),
    ).encode("utf-8") + b"\n"
    _replace_codex_home_deletion_record(marker, payload)
    return marker


def _set_codex_home_deletion_phase(
    marker: Path, *, expected: str, phase: str,
) -> None:
    value = _read_codex_home_deletion_marker(marker)
    if value is None or value.get("phase") != expected:
        raise OSError("Codex home deletion phase changed")
    value["phase"] = phase
    payload = json.dumps(value, sort_keys=True, separators=(",", ":")).encode("utf-8") + b"\n"
    _replace_codex_home_deletion_record(marker, payload)


def _read_codex_home_deletion_marker(marker: Path) -> dict[str, Any] | None:
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
    try:
        fd = os.open(marker, flags)
    except OSError:
        return None
    try:
        info = os.fstat(fd)
        if (
            not stat_module.S_ISREG(info.st_mode)
            or info.st_uid != os.getuid()
            or stat_module.S_IMODE(info.st_mode) != 0o600
        ):
            return None
        raw = os.read(fd, 4096)
        if len(raw) == 4096:
            return None
    finally:
        os.close(fd)
    try:
        value = json.loads(raw)
    except (UnicodeError, ValueError):
        return None
    if (
        not isinstance(value, dict)
        or value.get("schema") != _CODEX_HOME_DELETION_MARKER_SCHEMA
        or ("phase" in value and value.get("phase") not in {
            "staged", "removing", "deleting", "complete",
        })
        or not isinstance(value.get("original"), str)
        or not isinstance(value.get("staged"), str)
        or isinstance(value.get("device"), bool)
        or not isinstance(value.get("device"), int)
        or isinstance(value.get("inode"), bool)
        or not isinstance(value.get("inode"), int)
    ):
        return None
    return value


def _codex_home_removal_marker(path: Path) -> dict[str, Any] | None:
    original_id = _codex_home_quarantine_original_id(path.name)
    if original_id is None:
        return None
    marker = _codex_home_deletion_marker_path(path.parent, path)
    value = _read_codex_home_deletion_marker(marker)
    if (
        value is None
        or value.get("original") != original_id
        or value.get("staged") != path.name
        or value.get("phase") != "removing"
    ):
        return None
    return value


def _complete_codex_home_deletion(
    homes_dir: Path, original: Path, staged: Path,
) -> None:
    if os.path.lexists(staged):
        raise OSError("quarantined Codex home remains after deletion")
    marker = _codex_home_deletion_marker_path(homes_dir, staged)
    value = _read_codex_home_deletion_marker(marker)
    if (
        value is None
        or value.get("original") != original.name
        or value.get("staged") != staged.name
        or value.get("phase") not in {"removing", "complete"}
    ):
        raise OSError("Codex home deletion marker is unreadable")
    value["phase"] = "complete"
    payload = json.dumps(value, sort_keys=True, separators=(",", ":")).encode("utf-8") + b"\n"
    _replace_codex_home_deletion_record(marker, payload)
    marker.unlink()
    _fsync_codex_home_directory(marker.parent)


def _normalized_home_fingerprints(source: dict[str, Any], root_name: str) -> dict[str, tuple[Any, ...]]:
    result = {}
    for relative, fingerprint in source["fingerprints"].items():
        if relative == root_name:
            result[""] = (*fingerprint[:6], *fingerprint[7:])
        else:
            result[relative[len(root_name) + 1:]] = fingerprint
    return result


def _recover_codex_home_quarantines(
    homes_dir: Path, *, deadline: float | None,
    restored_paths: set[str], quarantine_paths: list[str],
    kept_reasons: dict[str, int] | None = None,
    quarantine_home_reasons: dict[str, str] | None = None,
) -> int:
    """Restore prior-tick quarantines; recheck them before a later deletion.

    A crash after rename and before census leaves `.reaping-*` entries behind.
    Their census state is unknown, so the next tick restores them and leaves
    eligibility and deletion for its regular per-home checks.
    """
    conflicts = 0

    def retain_quarantine(path: Path, reason: str | None = None) -> None:
        quarantine_paths.append(os.fspath(path))
        if reason is None or quarantine_home_reasons is None:
            return
        dispatch_id = _codex_home_quarantine_original_id(path.name)
        if (
            dispatch_id is None
            or os.path.lexists(homes_dir / dispatch_id)
            or not _is_real_directory(path)
        ):
            return
        quarantine_home_reasons.setdefault(_canonical_home_id(dispatch_id), reason)

    for temporary in homes_dir.iterdir():
        if not temporary.name.startswith(_CODEX_HOME_DELETION_TEMP_PREFIX):
            continue
        try:
            info = temporary.lstat()
            if (
                not stat_module.S_ISREG(info.st_mode)
                or info.st_uid != os.getuid()
                or stat_module.S_IMODE(info.st_mode) != 0o600
            ):
                raise OSError("Codex home deletion temporary file is not private")
            temporary.unlink()
        except FileNotFoundError:
            continue
        except OSError:
            quarantine_paths.append(os.fspath(temporary))
            if kept_reasons is not None:
                _count_reason(kept_reasons, "deletion_temp_cleanup_failed")

    for quarantine in homes_dir.iterdir():
        if not quarantine.name.startswith(".reaping-"):
            continue
        deletion_marker = _codex_home_deletion_marker_path(homes_dir, quarantine)
        marked_for_deletion = os.path.lexists(deletion_marker)
        if deadline is not None and time.monotonic() >= deadline:
            retain_quarantine(
                quarantine,
                "deletion_recovery_deadline" if marked_for_deletion
                else "quarantine_recovery_deadline",
            )
            continue
        if not _private_codex_home(homes_dir, quarantine):
            reason = (
                "deletion_recovery_privacy" if marked_for_deletion
                else "homes_root_not_private"
            )
            retain_quarantine(quarantine, reason)
            if kept_reasons is not None:
                _count_reason(kept_reasons, reason)
            continue
        dispatch_id = _codex_home_quarantine_original_id(quarantine.name)
        if dispatch_id is None:
            retain_quarantine(quarantine)
            continue
        original = homes_dir / dispatch_id
        marker_data = (
            _read_codex_home_deletion_marker(deletion_marker)
            if marked_for_deletion else None
        )
        # Unknown markers are preserved. Only the removing phase authorizes
        # recursive deletion; staged and legacy no-phase markers are restored.
        if marked_for_deletion and (
            marker_data is None
            or marker_data.get("original") != original.name
            or marker_data.get("staged") != quarantine.name
            or marker_data.get("phase") not in {
                None, "staged", "deleting", "removing", "complete",
            }
        ):
            retain_quarantine(quarantine, "deletion_marker_unreadable")
            if kept_reasons is not None:
                _count_reason(kept_reasons, "deletion_marker_unreadable")
            continue
        if os.path.lexists(original):
            conflicts += 1
            retain_quarantine(quarantine)
            if marked_for_deletion and kept_reasons is not None:
                _count_reason(kept_reasons, "deletion_recovery_conflict")
            continue
        marker_phase = marker_data.get("phase") if marker_data is not None else None
        if marked_for_deletion and marker_phase in {None, "staged", "deleting"}:
            try:
                info = quarantine.lstat()
                if (
                    not stat_module.S_ISDIR(info.st_mode)
                    or stat_module.S_ISLNK(info.st_mode)
                    or (info.st_dev, info.st_ino)
                    != (marker_data["device"], marker_data["inode"])
                ):
                    raise OSError("staged Codex home identity changed")
                os.rename(quarantine, original)
                restored_paths.add(os.path.abspath(original))
                try:
                    deletion_marker.unlink()
                    _fsync_codex_home_directory(homes_dir)
                except OSError:
                    quarantine_paths.append(os.fspath(deletion_marker))
                    if kept_reasons is not None:
                        _count_reason(kept_reasons, "deletion_marker_cleanup_failed")
            except OSError:
                if os.path.lexists(quarantine):
                    retain_quarantine(quarantine, "quarantine_restore_failed")
                else:
                    quarantine_paths.append(os.fspath(deletion_marker))
                if kept_reasons is not None:
                    _count_reason(kept_reasons, "quarantine_restore_failed")
            continue
        if marked_for_deletion and marker_phase == "complete":
            retain_quarantine(quarantine, "deletion_marker_unreadable")
            if kept_reasons is not None:
                _count_reason(kept_reasons, "deletion_marker_unreadable")
            continue
        lock_index = {
            dispatch_id: (
                homes_dir / ".resume-locks" / f"{dispatch_id}.retention.lock", True,
            ),
        }
        try:
            import goalflight_codex_sessions
            import goalflight_dispatch_paths
            for session_id in goalflight_codex_sessions.rollout_index(quarantine):
                lock_index[session_id] = (
                    goalflight_dispatch_paths.codex_resume_lock_path(original, session_id),
                    True,
                )
        except Exception:
            # Without the session index, keep the home available for recovery
            # and leave it ineligible for deletion during this tick.
            if marked_for_deletion:
                retain_quarantine(quarantine, "deletion_recovery_unreadable")
                if kept_reasons is not None:
                    _count_reason(kept_reasons, "deletion_recovery_unreadable")
                continue
            if os.path.lexists(original):
                conflicts += 1
                retain_quarantine(quarantine)
                continue
            if not _private_codex_home(homes_dir, quarantine):
                retain_quarantine(quarantine, "homes_root_not_private")
                if kept_reasons is not None:
                    _count_reason(kept_reasons, "homes_root_not_private")
                continue
            try:
                os.rename(quarantine, original)
                restored_paths.add(os.path.abspath(original))
            except OSError:
                retain_quarantine(quarantine, "quarantine_restore_failed")
                if kept_reasons is not None:
                    _count_reason(kept_reasons, "quarantine_restore_failed")
            continue
        acquired = _lock_users(set(lock_index), lock_index, set())
        if acquired is None:
            retain_quarantine(
                quarantine,
                "deletion_recovery_lock_busy" if marked_for_deletion
                else "quarantine_restore_deferred",
            )
            if marked_for_deletion:
                if kept_reasons is not None:
                    _count_reason(kept_reasons, "deletion_recovery_lock_busy")
            continue
        fds, _held_paths = acquired
        try:
            if deadline is not None and time.monotonic() >= deadline:
                retain_quarantine(
                    quarantine,
                    "deletion_recovery_deadline" if marked_for_deletion
                    else "quarantine_recovery_deadline",
                )
                if marked_for_deletion:
                    if kept_reasons is not None:
                        _count_reason(kept_reasons, "deletion_recovery_deadline")
                continue
            if os.path.lexists(original):
                conflicts += 1
                retain_quarantine(quarantine)
                continue
            if not _private_codex_home(homes_dir, quarantine):
                retain_quarantine(
                    quarantine,
                    "deletion_recovery_privacy" if marked_for_deletion
                    else "homes_root_not_private",
                )
                if kept_reasons is not None:
                    _count_reason(
                        kept_reasons,
                        "deletion_recovery_privacy" if marked_for_deletion
                        else "homes_root_not_private",
                    )
                continue
            if marked_for_deletion:
                try:
                    info = quarantine.lstat()
                    if (
                        not stat_module.S_ISDIR(info.st_mode)
                        or stat_module.S_ISLNK(info.st_mode)
                        or info.st_dev != marker_data["device"]
                        or info.st_ino != marker_data["inode"]
                    ):
                        raise OSError("quarantined Codex home identity changed")

                    def deletion_still_owned() -> bool:
                        current = quarantine.lstat()
                        marker_now = _read_codex_home_deletion_marker(deletion_marker)
                        return (
                            stat_module.S_ISDIR(current.st_mode)
                            and not stat_module.S_ISLNK(current.st_mode)
                            and (current.st_dev, current.st_ino)
                            == (marker_data["device"], marker_data["inode"])
                            and marker_now == marker_data
                            and not os.path.lexists(original)
                            and _private_codex_home(homes_dir, quarantine)
                            and not _deadline_reached(deadline)
                        )

                    removed = _delete_artifact(
                        quarantine, "home",
                        owned_roots=(homes_dir, homes_dir.parent),
                        before_delete=deletion_still_owned, deadline=deadline,
                    )
                    if not removed or os.path.lexists(quarantine):
                        raise OSError("interrupted Codex home deletion remains")
                    _complete_codex_home_deletion(
                        homes_dir, original, quarantine,
                    )
                except OSError:
                    retain_quarantine(quarantine, "deletion_recovery_incomplete")
                    if kept_reasons is not None:
                        _count_reason(kept_reasons, "deletion_recovery_incomplete")
                continue
            os.rename(quarantine, original)
            restored_paths.add(os.path.abspath(original))
        except OSError:
            retain_quarantine(quarantine, "quarantine_restore_failed")
            if kept_reasons is not None:
                _count_reason(kept_reasons, "quarantine_restore_failed")
        finally:
            _release_locks(fds)

    # A rollback can finish the rename but fail to unlink its staged marker.
    # An authorized removal can instead leave its marker after rmtree finishes.
    for marker in homes_dir.iterdir():
        if not marker.name.startswith(_CODEX_HOME_DELETION_MARKER_PREFIX):
            continue
        if deadline is not None and time.monotonic() >= deadline:
            break
        value = _read_codex_home_deletion_marker(marker)
        staged_name = value.get("staged") if value is not None else None
        if (
            not isinstance(staged_name, str)
            or Path(staged_name).name != staged_name
            or not staged_name.startswith(".reaping-")
            or marker != _codex_home_deletion_marker_path(homes_dir, homes_dir / staged_name)
        ):
            quarantine_paths.append(os.fspath(marker))
            if kept_reasons is not None:
                _count_reason(kept_reasons, "deletion_marker_unreadable")
            continue
        staged = homes_dir / staged_name
        if os.path.lexists(staged):
            continue
        phase = value.get("phase")
        original = homes_dir / value["original"]
        if phase in {None, "staged", "deleting"}:
            try:
                info = original.lstat()
                if (
                    not stat_module.S_ISDIR(info.st_mode)
                    or stat_module.S_ISLNK(info.st_mode)
                    or (info.st_dev, info.st_ino)
                    != (value["device"], value["inode"])
                ):
                    raise OSError("rolled-back Codex home identity changed")
                restored_paths.add(os.path.abspath(original))
                marker.unlink()
                _fsync_codex_home_directory(homes_dir)
            except OSError:
                quarantine_paths.append(os.fspath(marker))
                if kept_reasons is not None:
                    _count_reason(kept_reasons, "deletion_marker_cleanup_failed")
            continue
        if phase not in {"removing", "complete"}:
            quarantine_paths.append(os.fspath(marker))
            if kept_reasons is not None:
                _count_reason(kept_reasons, "deletion_marker_unreadable")
            continue
        try:
            _complete_codex_home_deletion(
                homes_dir, original, staged,
            )
        except OSError:
            quarantine_paths.append(os.fspath(marker))
            if kept_reasons is not None:
                _count_reason(kept_reasons, "deletion_completion_incomplete")
    return conflicts


def _read_project_registry_strict() -> list[dict[str, Any]]:
    """Read registered projects without hiding corrupt or unreadable state."""
    import goalflight_task

    path = goalflight_task.project_registry_index_path()
    payload = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(payload, dict) or not isinstance(payload.get("projects"), list):
        raise ValueError("project registry has an invalid shape")
    projects = []
    for row in payload["projects"]:
        if (
            not isinstance(row, dict)
            or not isinstance(row.get("project_root"), str)
            or not row["project_root"].strip()
        ):
            raise ValueError("project registry contains an invalid project row")
        projects.append(dict(row))
    return projects


def _journal_probe_timeout(_signum: int, _frame: Any) -> None:
    raise TimeoutError("home retention journal probe timed out")


def _read_home_journal_attempt(root: Path, dispatch_id: str, *, deadline: float | None):
    import goalflight_worktree_pool

    with _retention_alarm(2.0, _journal_probe_timeout):
        return goalflight_worktree_pool._bounded_journal_attempt_evidence(
            root, dispatch_id, deadline=deadline, include_prepared_at=True,
        )


def _journal_root_for_read(project_root: str) -> tuple[str, Path | None, Path | None]:
    """Resolve an existing project's journal, preserving missing versus unknown."""
    import goalflight_journal
    import goalflight_task

    try:
        with _retention_alarm(2.0, _journal_probe_timeout):
            root = Path(project_root).expanduser()
            if not stat_module.S_ISDIR(root.stat().st_mode):
                return "unreadable", None, None
            resolved_root = goalflight_task.resolve_project_root_for_read(str(root))
            if resolved_root is None:
                return "unreadable", None, None
            journal_path = goalflight_journal.resolve_journal_path(resolved_root)
            if not stat_module.S_ISREG(journal_path.stat().st_mode):
                return "unreadable", None, None
    except (FileNotFoundError, NotADirectoryError):
        return "missing", None, None
    except Exception:
        return "unreadable", None, None
    return "ready", resolved_root, journal_path


def _journal_attempt_evidence_from_row(row: Any) -> tuple[object, ...]:
    """Convert a row from one read-only journal scan to the usual evidence tuple."""
    import goalflight_journal

    state = row[2]
    terminal_state = row[3]
    if state == goalflight_journal.ATTEMPT_TERMINAL and terminal_state == "boot_orphaned":
        state = "boot_orphaned"
    if state not in {
        goalflight_journal.ATTEMPT_PREPARED,
        goalflight_journal.ATTEMPT_STARTING,
        goalflight_journal.ATTEMPT_RUNNING,
        goalflight_journal.ATTEMPT_TERMINAL,
        goalflight_journal.ATTEMPT_ABANDONED,
        "boot_orphaned",
    }:
        return "unreadable", None, None, None
    owner = row[4]
    if owner is not None and (not isinstance(owner, str) or not owner.strip()):
        return "unreadable", None, None, None
    prepared_at = row[6] if isinstance(row[6], str) else None
    worker_live: bool | None | str = False if state == "boot_orphaned" else None
    worker_json = row[5]
    if isinstance(worker_json, str):
        try:
            worker = json.loads(worker_json)
        except (TypeError, ValueError, json.JSONDecodeError):
            return "unreadable", None, None, None
        if isinstance(worker, dict):
            identity_fields = {
                key: value
                for key, value in worker.items()
                if key not in {"machine_id", "resume_metadata"}
            }
            pid = worker.get("pid")
            token = worker.get("start_token")
            if (
                isinstance(pid, int) and not isinstance(pid, bool) and pid > 0
                and isinstance(token, str) and token
            ):
                worker_live = goalflight_compat.process_identity_matches(pid, token)
                if worker_live is None:
                    worker_live = "probe_unknown"
            elif (
                state == "boot_orphaned"
                and isinstance(pid, int) and not isinstance(pid, bool) and pid > 0
            ):
                worker_live = (
                    False
                    if goalflight_journal.Journal._boot_orphan_identity_is_dead(worker)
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
    return state, owner, worker_live, prepared_at


def _registered_journal_attempt_evidence(
    dispatch_ids: set[str], *, deadline: float | None = None,
    progress: Callable[[], None] | None = None,
) -> dict[str, tuple[object, ...]]:
    """Read each fallback journal once. Keep positive evidence from readable roots."""
    import goalflight_journal

    if not dispatch_ids:
        return {}
    try:
        roots = _read_project_registry_strict()
    except Exception:
        return {}

    evidence: dict[str, tuple[object, ...]] = {}
    scanned_roots: set[str] = set()
    query = (
        "SELECT dispatch_id, project_root, lifecycle_state, terminal_state, "
        "owner_controller_label, worker_instance_json, prepared_at "
        "FROM dispatch_attempts"
    )
    for root_row in roots:
        if _deadline_reached(deadline):
            break
        if progress is not None:
            progress()
        presence, resolved_root, _journal_path = _journal_root_for_read(
            root_row["project_root"],
        )
        if presence != "ready" or resolved_root is None:
            continue
        root_key = str(resolved_root)
        if root_key in scanned_roots:
            continue
        scanned_roots.add(root_key)
        remaining = 0.2 if deadline is None else min(0.2, deadline - time.monotonic())
        if remaining <= 0:
            break
        try:
            with _retention_alarm(2.0, _journal_probe_timeout):
                reader = goalflight_journal.Journal.open_reader(
                    resolved_root, retry_budget_s=remaining,
                    open_retry_budget_s=remaining, transaction_budget_s=remaining,
                )
                rows = reader.read_all(query)
                for row in rows:
                    dispatch_id = row[0]
                    # The single-attempt reader offers no usable evidence
                    # for a row whose stored project root does not match.
                    if dispatch_id not in dispatch_ids or row[1] != root_key:
                        continue
                    try:
                        attempt = _journal_attempt_evidence_from_row(row)
                    except (TypeError, ValueError, IndexError, OSError):
                        continue
                    previous = evidence.get(dispatch_id)
                    if previous is None or (previous[2] is not True and attempt[2] is True):
                        evidence[dispatch_id] = attempt
        except Exception:
            continue
    return evidence


def _codex_home_registry_fallback_ids(
    home_paths: list[Path], by_id: dict[str, dict[str, Any]],
    dispatch_dir: Path,
) -> set[str]:
    """Identify missing-record homes whose status does not identify an owner project."""
    fallback_ids: set[str] = set()
    for home in home_paths:
        dispatch_id = _canonical_home_id(home.name)
        if dispatch_id in by_id:
            continue
        status_path = dispatch_dir / (
            f"{goalflight_compat.safe_dispatch_filename(dispatch_id)}.status.json"
        )
        try:
            sidecar = json.loads(status_path.read_text(encoding="utf-8"))
        except (OSError, UnicodeError, json.JSONDecodeError):
            sidecar = None
        if not (
            isinstance(sidecar, dict)
            and sidecar.get("dispatch_id") == dispatch_id
            and isinstance(sidecar.get("project_root"), str)
            and sidecar["project_root"].strip()
        ):
            fallback_ids.add(dispatch_id)
    return fallback_ids


def _codex_home_eligibility(
    home: Path, *, records: list[dict[str, Any]], by_id: dict[str, dict[str, Any]],
    records_complete: bool, now: dt.datetime, identity_probe: IdentityProbe,
    process_snapshot: list[dict[str, Any]] | None = None,
    live_home_ids: set[str] | None = None,
    open_snapshot: dict[str, tuple[bool, str]] | None = None,
    held_paths: set[str] | None = None, check_open: bool = True,
    lock_fds_out: list[int] | None = None,
    scan_tree: bool = True,
    provisional_gate: dict[str, Any] | None = None,
    dispatch_dir: Path | None = None,
    cwd_snapshot: list[tuple[int, str]] | None = None,
    deadline: float | None = None,
    tree_snapshot: dict[str, Any] | None = None,
    home_reference_index: tuple[
        dict[str, list[dict[str, Any]]], dict[str, list[dict[str, Any]]],
        dict[str, list[dict[str, Any]]],
    ] | None = None,
    record_signatures: dict[str, tuple[int, int, int, int, int]] | None = None,
    record_names: set[str] | None = None,
    ledger_dir: Path | None = None,
    harvest_decisions: dict[str, Any] | None = None,
    awake_age_by_home: dict[str, float | None] | None = None,
    awake_age_identity_by_home: dict[str, dict[str, int]] | None = None,
    finished_home_key: str | None = None,
    dispatch_id_override: str | None = None,
    lock_home: Path | None = None,
    pending_resume_ids: set[str] | None = None,
    journal_fallback_evidence: dict[str, tuple[object, ...]] | None = None,
) -> dict[str, Any]:
    import goalflight_dispatch
    import goalflight_engine_sessions

    def blocked(reason: str, *, applicable: bool = True, **details: Any) -> dict[str, Any]:
        return {"eligible": False, "applicable": applicable, "reason": reason, **details}

    fallback_age = dt.timedelta(days=7).total_seconds()
    clock_sampled = False
    boot_time: float | None = None
    awake_uptime: float | None = None

    def sample_missing_record_clocks() -> tuple[float | None, float | None]:
        nonlocal clock_sampled, boot_time, awake_uptime
        if not clock_sampled:
            boot_time = goalflight_compat._current_boot_time()
            sample = goalflight_awake._clock_sample() if boot_time is not None else None
            awake_uptime = sample[1] if sample is not None else None
            clock_sampled = True

        return boot_time, awake_uptime

    def missing_record_age_elapsed(
        activity: float, age: float, newest_mtime: float | None, *,
        defer_without_mtime: bool = False,
    ) -> tuple[bool, float | None, bool]:
        return _missing_record_age_elapsed(
            activity, age, fallback_age, newest_mtime=newest_mtime,
            clock_sample=sample_missing_record_clocks,
            defer_without_mtime=defer_without_mtime,
        )

    dispatch_id = _canonical_home_id(dispatch_id_override or home.name)
    chain_ids = _resume_chain_ids(dispatch_id, by_id) or {dispatch_id}
    if pending_resume_ids is None:
        pending_resume_ids = _pending_codex_home_resume_ids()
    pending_resume_unreadable = pending_resume_ids is None

    home_target = _codex_home_target(home)
    home_info = None
    if home_target is not None:
        try:
            home_info = home_target.stat()
        except OSError:
            pass
    awake_age_error = None
    if (
        home_info is not None
        and awake_age_identity_by_home is not None
        and (dispatch_id not in by_id or finished_home_key is not None)
    ):
        if deadline is not None and time.monotonic() >= deadline:
            awake_age_error = "sweep_deadline"
        else:
            try:
                age_snapshot = _tree_snapshot(
                    home_target, deadline=deadline,
                    max_entries=DISPATCH_SCRATCH_WALK_MAX_ENTRIES,
                )
            except TimeoutError:
                awake_age_error = "sweep_deadline"
            except _TreeWalkLimitExceeded as exc:
                awake_age_error = exc.reason
            except OSError:
                awake_age_error = "unreadable"
            else:
                if awake_age_by_home is None:
                    awake_age_by_home = {}
                awake_age_error = _update_codex_home_awake_age(
                    home, dispatch_id, age_snapshot, finished_home_key,
                    awake_age_by_home, awake_age_identity_by_home,
                )
    def age_identity_changed(snapshot: dict[str, Any]) -> str | None:
        if awake_age_identity_by_home is None:
            return None
        identity = _codex_home_awake_identity(home, snapshot)
        if identity is None:
            return "unreadable"
        if awake_age_identity_by_home.get(dispatch_id) == identity:
            return None
        if awake_age_by_home is None:
            current_ages: dict[str, float | None] = {}
        else:
            current_ages = awake_age_by_home
        error = _update_codex_home_awake_age(
            home, dispatch_id, snapshot, finished_home_key,
            current_ages, awake_age_identity_by_home,
        )
        return error or "recently_modified"
    if pending_resume_unreadable:
        return blocked("resume_queue_unreadable")
    if pending_resume_ids & chain_ids:
        return blocked("pending_resume")
    hold_reason = _cleanup_hold_reason(
        home, chain_ids | {dispatch_id}, match_path_name=True,
    )
    if hold_reason:
        return blocked(hold_reason)

    if home_reference_index is None:
        home_reference_index = _codex_home_reference_index(records)
    refs_by_realpath, unresolved_by_path, records_by_owner = home_reference_index
    unresolved_refs = unresolved_by_path.get(os.path.abspath(home), [])
    if unresolved_refs:
        return blocked("home_path_unresolved", record=unresolved_refs[0])
    if home_target is None:
        return blocked("not_a_real_directory")
    if home_info is None:
        return blocked("unreadable")
    if awake_age_error is not None:
        return blocked(awake_age_error)

    if provisional_gate is not None:
        if home_info.st_mtime_ns != provisional_gate["home_mtime_ns"]:
            return blocked("changed_before_delete")
        if not scan_tree:
            return provisional_gate

    if provisional_gate is not None:
        snapshot = tree_snapshot
        if snapshot is None:
            try:
                snapshot = _tree_snapshot(
                    home_target, deadline=deadline,
                    max_entries=DISPATCH_SCRATCH_WALK_MAX_ENTRIES,
                )
            except TimeoutError:
                return blocked("sweep_deadline")
            except _TreeWalkLimitExceeded as exc:
                return blocked(exc.reason)
            except OSError:
                return blocked("unreadable")
        identity_reason = age_identity_changed(snapshot)
        if identity_reason is not None:
            return blocked(identity_reason, snapshot=snapshot)
        missing_record_fallback = bool(
            provisional_gate.get("missing_record_fallback")
        )
        newest_mtime = _codex_home_newest_mtime(snapshot) if missing_record_fallback else None
        terminal_activity = provisional_gate["terminal_activity"]
        newest_activity = terminal_activity
        if newest_mtime is not None:
            newest_activity = max(newest_activity, newest_mtime)
        awake_age_floor = provisional_gate.get("missing_record_awake_age_floor")
        persisted_awake_day = (
            (awake_age_by_home or {}).get(dispatch_id) is not None
            and (awake_age_by_home or {}).get(dispatch_id, 0.0)
            >= CODEX_HOME_RETENTION_WINDOW.total_seconds()
        )
        if missing_record_fallback and awake_age_floor is not None and not persisted_awake_day:
            age_elapsed, refreshed_floor, _defer_for_tree = missing_record_age_elapsed(
                terminal_activity, now.timestamp() - terminal_activity, newest_mtime,
            )
            if not age_elapsed:
                return blocked(
                    "missing_record_tree_too_recent", snapshot=snapshot,
                    age_seconds=now.timestamp() - terminal_activity,
                )
            if refreshed_floor is not None:
                awake_age_floor = refreshed_floor
        if (
            awake_age_by_home is not None
            and dispatch_id in awake_age_by_home
            and awake_age_by_home[dispatch_id] is None
        ):
            return blocked("awake_age_unknown", snapshot=snapshot)
        age_seconds = (awake_age_by_home or {}).get(dispatch_id)
        if awake_age_floor is not None:
            age_seconds = max(age_seconds or 0.0, awake_age_floor)
        if age_seconds is None:
            return blocked("awake_age_unknown", snapshot=snapshot)
        retention = CODEX_HOME_RETENTION_WINDOW.total_seconds()
        if age_seconds < retention:
            return blocked(
                "recently_modified", snapshot=snapshot,
                age_seconds=age_seconds,
            )
        if missing_record_fallback:
            snapshot = {**snapshot, "retention_timestamp": newest_activity}
        provisional_update = (
            {
                "terminal_activity": terminal_activity,
                "missing_record_awake_age_floor": awake_age_floor,
            }
            if missing_record_fallback else {}
        )
        return {
            **provisional_gate, "provisional": False,
            "reason": "eligible", "snapshot": snapshot,
            "newest_activity": newest_activity, "age_seconds": age_seconds,
            **provisional_update,
            "home_mtime_ns": home_info.st_mtime_ns,
        }
    if not records_complete:
        return blocked("ledger_unreadable")
    dispatch_id = _canonical_home_id(dispatch_id_override or home.name)
    record = by_id.get(dispatch_id)
    if record is None:
        own_name = f"{goalflight_compat.safe_dispatch_filename(dispatch_id)}.json"
        if record_names is not None and own_name in record_names:
            reason = "ledger_unreadable" if record_signatures and own_name in record_signatures else "eligibility_changed"
            return blocked(reason)
        # Codex can update files without changing birth time or the parent mtime;
        # use the newest file mtime with directory and birth dates. Existing
        # process, journal, lock, pin, cwd and open-file proofs still follow.
        snapshot = tree_snapshot
        if snapshot is None and scan_tree:
            try:
                snapshot = _tree_snapshot(
                    home_target, deadline=deadline,
                    max_entries=DISPATCH_SCRATCH_WALK_MAX_ENTRIES,
                )
            except TimeoutError:
                return blocked("sweep_deadline")
            except _TreeWalkLimitExceeded as exc:
                return blocked(exc.reason)
            except OSError:
                return blocked("unreadable")
        if snapshot is not None:
            identity_reason = age_identity_changed(snapshot)
            if identity_reason is not None:
                return blocked(identity_reason, snapshot=snapshot)
        newest_mtime = _codex_home_newest_mtime(snapshot)
        birth_activity = _codex_home_age_timestamp(home, home_info)
        if birth_activity is not None:
            prefilter_activity = birth_activity
            prefilter_age = now.timestamp() - prefilter_activity
            age_elapsed, _awake_age_floor, defer_for_tree = missing_record_age_elapsed(
                prefilter_activity, prefilter_age, newest_mtime,
                defer_without_mtime=not scan_tree,
            )
            persisted_awake_day = (
                (awake_age_by_home or {}).get(dispatch_id) is not None
                and (awake_age_by_home or {}).get(dispatch_id, 0.0)
                >= CODEX_HOME_RETENTION_WINDOW.total_seconds()
            )
            if not age_elapsed and not defer_for_tree and not persisted_awake_day:
                return blocked(
                    "missing_record_home_too_recent",
                    age_seconds=prefilter_age,
                )
        status_path = dispatch_dir / f"{goalflight_compat.safe_dispatch_filename(dispatch_id)}.status.json"
        try:
            status_mtime = status_path.stat().st_mtime
        except OSError:
            status_mtime = None
        if (
            status_mtime is not None
            and now.timestamp() - status_mtime < CODEX_HOME_RETENTION_WINDOW.total_seconds()
        ):
            return blocked("recent_status")
        try:
            sidecar = json.loads(status_path.read_text(encoding="utf-8"))
        except (OSError, UnicodeError, json.JSONDecodeError):
            sidecar = None
        if not isinstance(sidecar, dict) or sidecar.get("dispatch_id") != dispatch_id:
            sidecar = None
        worker_identity = (
            sidecar.get("expected_worker_identity") or sidecar.get("worker_identity")
            if sidecar else None
        )
        worker_pid = (
            sidecar.get("worker_pid") or (
                worker_identity.get("pid") if isinstance(worker_identity, dict) else None
            )
            if sidecar else None
        )
        if not isinstance(worker_pid, bool) and str(worker_pid).isdigit() and int(worker_pid) > 0:
            if isinstance(worker_identity, dict) and worker_identity.get("start_token"):
                _inactive, identity_reason = _identity_inactive(
                    {
                        "dispatch_id": dispatch_id,
                        "worker_pid": int(worker_pid),
                        "worker_identity": worker_identity,
                        "_sidecar_identity_direct_probe": True,
                    },
                    identity_probe,
                )
                if identity_reason == "live_worker":
                    return blocked("live_worker", identity_reason=identity_reason)
            elif goalflight_compat.pid_liveness(int(worker_pid)) is True:
                return blocked("live_worker")
        owner_project_root = sidecar.get("project_root") if sidecar else None
        journal_evidence = None
        if isinstance(owner_project_root, str) and owner_project_root.strip():
            presence, resolved_root, _journal_path = _journal_root_for_read(owner_project_root)
            if presence == "ready" and resolved_root is not None:
                try:
                    journal_evidence = _read_home_journal_attempt(
                        resolved_root, dispatch_id, deadline=deadline,
                    )
                except Exception:
                    pass
        else:
            if journal_fallback_evidence is None:
                journal_fallback_evidence = _registered_journal_attempt_evidence(
                    {dispatch_id}, deadline=deadline,
                )
            journal_evidence = journal_fallback_evidence.get(dispatch_id)
        if _deadline_reached(deadline):
            return blocked("sweep_deadline")
        if (
            isinstance(journal_evidence, (tuple, list))
            and len(journal_evidence) >= 3
            and journal_evidence[2] is True
        ):
            return blocked("journal_worker_live")
        activity = max(home_info.st_mtime, birth_activity or home_info.st_mtime)
        newest_activity = max(activity, newest_mtime) if newest_mtime is not None else activity
        age = now.timestamp() - activity
        age_elapsed, awake_age_floor, defer_for_tree = missing_record_age_elapsed(
            activity, age, newest_mtime, defer_without_mtime=not scan_tree,
        )
        persisted_awake_day = (
            (awake_age_by_home or {}).get(dispatch_id) is not None
            and (awake_age_by_home or {}).get(dispatch_id, 0.0)
            >= CODEX_HOME_RETENTION_WINDOW.total_seconds()
        )
        if not age_elapsed and not defer_for_tree and not persisted_awake_day:
            return blocked("missing_record_home_too_recent", age_seconds=age)
        if live_home_ids is None:
            live_home_ids = _nonterminal_codex_home_ids(records)
        if dispatch_id in live_home_ids:
            return blocked("used_by_non_terminal_record")
        if dispatch_id in records_by_owner:
            return blocked("home_owner_mismatch")
        target_key = os.path.realpath(home_target)
        if any(
            other.get("dispatch_id") != dispatch_id
            for other in refs_by_realpath.get(target_key, ())
        ):
            return blocked("home_owner_mismatch")
        if cwd_snapshot is None:
            return blocked("cwd_census_unknown")
        try:
            import goalflight_worktree_pool
            cwd_in_home = goalflight_worktree_pool._process_cwd_under_seat(cwd_snapshot, home)
            if cwd_in_home is None:
                return blocked("cwd_census_unknown")
            if cwd_in_home:
                return blocked("working_directory")
        except Exception:
            return blocked("cwd_census_unknown")
        lock_dir = home.parent / ".resume-locks"
        lock_path = lock_dir / f"{dispatch_id}.retention.lock"
        try:
            if lock_dir.is_symlink():
                return blocked("resume_lock_unresolved")
            if lock_path.is_symlink():
                return blocked("resume_lock_unresolved")
        except OSError:
            return blocked("resume_lock_unresolved")
        lock_index = {dispatch_id: (lock_path, True)}
        try:
            import goalflight_dispatch_paths
            import goalflight_codex_sessions
            for session_id in goalflight_codex_sessions.rollout_index(home_target):
                session_lock = goalflight_dispatch_paths.codex_resume_lock_path(
                    lock_home or home_target, session_id,
                )
                if session_lock.is_symlink():
                    return blocked("resume_lock_unresolved")
                lock_index[session_id] = (session_lock, True)
        except OSError:
            return blocked("resume_lock_unresolved")
        acquired = _lock_users(set(lock_index), lock_index, held_paths)
        if acquired is None:
            return blocked("resume_lock_busy")
        fds, _held = acquired
        if lock_fds_out is None:
            _release_locks(fds)
        else:
            lock_fds_out.extend(fds)
        if check_open:
            if open_snapshot is None:
                open_snapshot = _legacy_scratch_process_snapshot(
                    [home, home_target], deadline=deadline,
                    dispatch_workers=_dispatch_worker_home_index(records),
                    candidate_home_ids={
                        os.path.abspath(path): dispatch_id
                        for path in (home, home_target)
                    },
                )
            for candidate in (home, home_target):
                clear, reason = open_snapshot.get(os.path.abspath(candidate), (False, "lsof_error"))
                if not clear:
                    return blocked("open_file" if reason == "lsof_hit" else reason)
        if not scan_tree:
            return {
                "eligible": True, "applicable": True, "reason": "candidate",
                "provisional": True, "record": None, "chain_ids": set(),
                "snapshot": snapshot,
                "newest_activity": newest_activity, "age_seconds": age,
                "priority_activity": newest_activity,
                "terminal_activity": activity,
                "records": records, "by_id": by_id,
                "home_mtime_ns": home_info.st_mtime_ns,
                "lock_path": None, "lock_required": False,
                "identity_probe": identity_probe, "missing_record_fallback": True,
                "missing_record_awake_age_floor": awake_age_floor,
                "fallback_lock_index": lock_index,
            }
        if (
            awake_age_by_home is not None
            and dispatch_id in awake_age_by_home
            and awake_age_by_home[dispatch_id] is None
        ):
            return blocked("awake_age_unknown", snapshot=snapshot)
        awake_age = (awake_age_by_home or {}).get(dispatch_id)
        if awake_age_floor is not None:
            awake_age = max(awake_age or 0.0, awake_age_floor)
        if awake_age is None:
            return blocked("awake_age_unknown", snapshot=snapshot)
        if awake_age < CODEX_HOME_RETENTION_WINDOW.total_seconds():
            return blocked(
                "recently_modified", snapshot=snapshot, age_seconds=awake_age,
            )
        snapshot = {**snapshot, "retention_timestamp": newest_activity}
        return {
            "eligible": True, "applicable": True, "reason": "eligible",
            "record": None, "snapshot": snapshot, "chain_ids": set(),
            "newest_activity": newest_activity, "age_seconds": awake_age,
            "records": records, "by_id": by_id,
            "home_mtime_ns": home_info.st_mtime_ns,
            "lock_path": None, "lock_required": False,
            "identity_probe": identity_probe, "missing_record_fallback": True,
            "fallback_lock_index": lock_index,
        }
    engine = goalflight_engine_sessions.resume_engine(record.get("engine") or record.get("agent"))
    owner_value = record.get("codex_home_owner_dispatch_id")
    owner = (
        _canonical_home_id(owner_value)
        if isinstance(owner_value, (str, bytes)) and owner_value else dispatch_id
    )
    if engine != "codex" and not record.get("codex_home"):
        return blocked("not_codex", applicable=False)
    if owner != dispatch_id:
        return blocked("home_owner_mismatch", record=record)
    recorded_home = record.get("codex_home")
    if recorded_home:
        try:
            if Path(recorded_home).expanduser().resolve(strict=False) != home_target.resolve(strict=False):
                return blocked("home_path_mismatch", record=record)
        except (OSError, RuntimeError):
            return blocked("home_path_unresolved", record=record)
    chain_ids = _resume_chain_ids(dispatch_id, by_id)
    if not chain_ids:
        return blocked("missing_lineage", record=record)
    harvest_decision = _codex_home_harvest_decision(chain_ids, by_id, harvest_decisions, now)
    if harvest_decision is None: return blocked("unharvested_work", record=record)
    if live_home_ids is None:
        live_home_ids = _nonterminal_codex_home_ids(records)
    terminal_times = []
    for member in chain_ids:
        if not _codex_home_state_is_finished(by_id[member].get("state")):
            return blocked("non_terminal", record=record)
        ended_at = _parse_ended_at(by_id[member])
        if ended_at is None:
            return blocked("missing_or_invalid_ended_at", record=record)
        terminal_times.append(ended_at.timestamp())
    terminal_activity = max(terminal_times)
    age_floor_seconds = (awake_age_by_home or {}).get(dispatch_id)
    if age_floor_seconds is None:
        return blocked("awake_age_unknown", record=record)
    if age_floor_seconds < CODEX_HOME_RETENTION_WINDOW.total_seconds():
        return blocked(
            "recently_modified", record=record,
            age_seconds=age_floor_seconds,
        )
    if dispatch_id in live_home_ids:
        return blocked("used_by_non_terminal_record", record=record)
    if any(
        (
            not isinstance(row.get("dispatch_id"), (str, bytes))
            or _canonical_home_id(row["dispatch_id"]) not in chain_ids
        )
        for row in records_by_owner.get(dispatch_id, ())
    ):
        return blocked("home_owner_mismatch", record=record)
    target_key = os.path.realpath(home_target)
    for other in refs_by_realpath.get(target_key, ()):
        other_id = other.get("dispatch_id")
        if (
            not isinstance(other_id, (str, bytes))
            or _canonical_home_id(other_id) != dispatch_id
        ):
            return blocked("home_owner_mismatch", record=record)
    if unresolved_refs:
        return blocked("home_path_unresolved", record=unresolved_refs[0])
    chain_records = [by_id[member] for member in sorted(chain_ids)]
    if record_signatures is not None:
        relevant_records = [
            *chain_records,
            *refs_by_realpath.get(os.path.realpath(home_target), ()),
            *records_by_owner.get(dispatch_id, ()),
        ]
        relevant_names = {
            f"{goalflight_compat.safe_dispatch_filename(
                _canonical_home_id(row['dispatch_id'])
            )}.json"
            for row in relevant_records
            if isinstance(row.get("dispatch_id"), (str, bytes))
            and not row.get("_archived_record")
        }
        if not relevant_names.issubset(record_signatures):
            return blocked("eligibility_changed", record=record)
        if ledger_dir is None:
            return blocked("eligibility_changed", record=record)
        signature_reason = _relevant_record_signatures_unchanged(
            ledger_dir,
            {name: record_signatures[name] for name in relevant_names},
            deadline=deadline,
        )
        if signature_reason is not None:
            return blocked(signature_reason, record=record)
    try:
        final_probe = _sweep_identity_snapshot_probe(
            chain_records, identity_probe, deadline=deadline,
        )
    except subprocess.TimeoutExpired:
        return blocked("identity_probe_timeout", record=record)
    inactive, reason = _resume_chain_inactive(
        chain_ids, by_id, probe=final_probe, check_group=False,
    )
    if not inactive:
        return blocked(reason, record=record)
    group_states = []
    for member in chain_ids:
        member_record = by_id[member]
        if member_record.get("worker_pgid") in (None, ""):
            continue
        group_state, recorded_producers_inactive = _scratch_process_group_probe(
            member_record, identity_probe=final_probe,
            process_snapshot=process_snapshot,
        )
        if group_state is None:
            enforced = member_record.get("producer_group_contract_enforced")
            try:
                worker_pid = int(member_record.get("worker_pid") or 0)
            except (TypeError, ValueError):
                worker_pid = 0
            worker_identity = member_record.get("worker_identity")
            legacy_identity_proven = (
                worker_pid > 0
                and isinstance(worker_identity, dict)
                and bool(worker_identity.get("start_token"))
                and enforced in (None, False)
                and not goalflight_dispatch._producer_set_contract_enumerable(
                    member_record
                )
            )
            if not recorded_producers_inactive:
                # A recorded producer with an unresolved identity is still a
                # possible user of the home; a bare PGID probe cannot clear it.
                pass
            elif legacy_identity_proven:
                # Legacy rows cannot enumerate an enforceable producer set.
                # The resume-chain check proved workers dead, and every other
                # recorded producer identity is absent or proved dead. Terminal
                # state and minimum age also passed. The post-quarantine census
                # can prove no process holds the home now, but resolves nothing
                # about recorded producers and cannot rule out an unrecorded
                # process opening the path later. Census doubt restores it.
                group_state = False
            else:
                try:
                    pgid = int(member_record["worker_pgid"])
                    if pgid > 0:
                        os.killpg(pgid, 0)
                        # The group exists, but its members cannot be enumerated
                        # safely from this record, so keep the home.
                    else:
                        group_state = None
                except ProcessLookupError:
                    group_state = False
                except (OSError, TypeError, ValueError):
                    pass
        group_states.append(group_state)
    if any(state is True for state in group_states):
        return blocked("worker_process_group_alive", record=record)
    if any(state is None for state in group_states):
        return blocked("process_group_liveness_indeterminate", record=record)
    try:
        lock_path, lock_required = goalflight_dispatch._resume_lock_path_info(record, dispatch_id)
    except Exception:
        lock_path, lock_required = None, True
    if lock_required and lock_path is None:
        return blocked("resume_lock_unresolved", record=record)
    if held_paths is not None and lock_path is not None and str(lock_path) not in held_paths:
        return blocked("resume_lock_not_held", record=record)
    if check_open:
        if open_snapshot is None:
            open_snapshot = _legacy_scratch_process_snapshot(
                [home, home_target], deadline=deadline,
                dispatch_workers=_dispatch_worker_home_index(records),
                candidate_home_ids={
                    os.path.abspath(path): dispatch_id
                    for path in (home, home_target)
                },
            )
        for candidate in dict.fromkeys((home, home_target)):
            clear, open_reason = open_snapshot.get(os.path.abspath(candidate), (False, "lsof_error"))
            if not clear:
                reason = "open_file" if open_reason == "lsof_hit" else open_reason
                return blocked(reason, record=record)
    if not scan_tree:
        return {
            "eligible": True, "applicable": True, "reason": "candidate",
            "provisional": True, "record": record, "snapshot": tree_snapshot,
            "chain_ids": chain_ids, "newest_activity": terminal_activity,
            "age_seconds": age_floor_seconds,
            "priority_activity": terminal_activity,
            "terminal_activity": terminal_activity,
            "records": records, "by_id": by_id,
            "home_mtime_ns": home_info.st_mtime_ns,
            "lock_path": lock_path, "lock_required": lock_required,
            "identity_probe": identity_probe,
            "apple_platform_eperm_eligible": True,
            "harvest_decision": harvest_decision,
        }
    snapshot = tree_snapshot
    if snapshot is None:
        try:
            snapshot = _tree_snapshot(
                home_target, deadline=deadline,
                max_entries=DISPATCH_SCRATCH_WALK_MAX_ENTRIES,
            )
        except TimeoutError:
            return blocked("sweep_deadline", record=record)
        except _TreeWalkLimitExceeded as exc:
            return blocked(exc.reason, record=record)
        except OSError:
            return blocked("unreadable", record=record)
    identity_reason = age_identity_changed(snapshot)
    if identity_reason is not None:
        return blocked(identity_reason, record=record, snapshot=snapshot)
    age_seconds = (awake_age_by_home or {}).get(dispatch_id)
    if age_seconds is None:
        return blocked("awake_age_unknown", record=record, snapshot=snapshot)
    if age_seconds < CODEX_HOME_RETENTION_WINDOW.total_seconds():
        return blocked(
            "recently_modified", record=record, snapshot=snapshot,
            age_seconds=age_seconds,
        )
    return {
        "eligible": True, "applicable": True, "reason": "eligible",
        "record": record, "snapshot": snapshot,
        "chain_ids": chain_ids,
        "apple_platform_eperm_eligible": True,
        "newest_activity": terminal_activity,
        "age_seconds": age_seconds,
        "records": records, "by_id": by_id,
        "home_mtime_ns": home_info.st_mtime_ns,
        "lock_path": lock_path, "lock_required": lock_required,
        "identity_probe": identity_probe,
        "harvest_decision": harvest_decision,
    }

def _refresh_codex_home_eligibility(
    home: Path, *, dispatch_id: str, records: list[dict[str, Any]],
    by_id: dict[str, dict[str, Any]], initial_gate: dict[str, Any],
    ledger_dir: Path, now: dt.datetime, identity_probe: IdentityProbe,
    process_snapshot: list[dict[str, Any]] | None,
    held_paths: set[str],
    dispatch_dir: Path | None = None,
    cwd_snapshot: list[tuple[int, str]] | None = None,
    open_snapshot: dict[str, tuple[bool, str]] | None = None,
    tree_snapshot: dict[str, Any] | None = None,
    archived_records_snapshot: list[dict[str, Any]] | None = None,
    archive_blocked_ids_snapshot: set[str] | None = None,
    live_snapshot_cache: dict[str, Any] | None = None,
    harvest_decisions: dict[str, Any] | None = None,
    awake_age_by_home: dict[str, float | None] | None = None,
    awake_age_identity_by_home: dict[str, dict[str, int]] | None = None,
    finished_home_key: str | None = None,
    deadline: float | None = None,
    journal_fallback_evidence: dict[str, tuple[object, ...]] | None = None,
) -> tuple[dict[str, Any], list[dict[str, Any]], dict[str, dict[str, Any]]]:

    if open_snapshot is None:
        home_target = _codex_home_target(home)
        open_snapshot = _legacy_scratch_process_snapshot(
            [home], deadline=deadline,
            dispatch_workers=_dispatch_worker_home_index(records),
            candidate_home_ids={
                os.path.abspath(path): dispatch_id
                for path in (home, home_target) if path is not None
            },
        )
    try:
        directory_mtime_ns = ledger_dir.stat().st_mtime_ns
        cached_signatures = (
            live_snapshot_cache.get("signatures")
            if live_snapshot_cache is not None else None
        )
        signatures_unchanged = bool(cached_signatures)
        if signatures_unchanged:
            for name, expected in cached_signatures.items():
                info = (ledger_dir / name).lstat()
                current = (
                    info.st_dev, info.st_ino, info.st_size,
                    info.st_mtime_ns, info.st_ctime_ns,
                )
                if current != expected:
                    signatures_unchanged = False
                    break
        if (
            live_snapshot_cache is not None
            and live_snapshot_cache.get("directory_mtime_ns") == directory_mtime_ns
            and signatures_unchanged
        ):
            live_names = live_snapshot_cache["names"]
            live_records = live_snapshot_cache["records"]
        else:
            live_names = {
                name for name in os.listdir(ledger_dir) if name.endswith(".json")
            }
            # Parse the shared ledger only when its directory entries change;
            # each candidate still verifies the signatures of its own records.
            live_records = _records_from_directory(
                ledger_dir, record_names=live_names, deadline=deadline,
            )
            if live_snapshot_cache is not None:
                signatures: dict[str, tuple[int, int, int, int, int]] = {}
                for name in live_names:
                    info = (ledger_dir / name).lstat()
                    signatures[name] = (
                        info.st_dev, info.st_ino, info.st_size,
                        info.st_mtime_ns, info.st_ctime_ns,
                    )
                live_snapshot_cache.update(
                    directory_mtime_ns=directory_mtime_ns,
                    names=live_names, records=live_records,
                    signatures=signatures,
                )
    except (OSError, TimeoutError):
        return ({"eligible": False, "reason": "ledger_unreadable"}, [], {})
    if archived_records_snapshot is None:
        archived, archive_blocked_ids, _archive_diagnostics, _archive_paths, archive_unreadable = (
            _archived_home_record_state(live_records, live_ledger_dir=ledger_dir)
        )
    else:
        archived = archived_records_snapshot
        archive_blocked_ids = archive_blocked_ids_snapshot or set()
        archive_unreadable = False
    old_ids = initial_gate.get("chain_ids")
    if archive_unreadable or (old_ids and set(old_ids) & archive_blocked_ids):
        return ({"eligible": False, "reason": "ledger_unreadable"}, live_records, {})
    batch_records = [*archived, *live_records]
    batch_by_id, _batch_children = _relationships(batch_records)
    fresh_ids = _resume_chain_ids(dispatch_id, batch_by_id)
    if not old_ids and not fresh_ids:
        own_name = f"{goalflight_compat.safe_dispatch_filename(dispatch_id)}.json"
        if own_name in live_names:
            return ({"eligible": False, "reason": "ledger_unreadable"}, batch_records, batch_by_id)
        home_reference_index = _codex_home_reference_index(batch_records)
        refs_by_realpath, _unresolved, records_by_owner = home_reference_index
        relevant_records = [
            *refs_by_realpath.get(os.path.realpath(home), ()),
            *records_by_owner.get(dispatch_id, ()),
        ]
        relevant_names = {
            f"{goalflight_compat.safe_dispatch_filename(
                _canonical_home_id(row['dispatch_id'])
            )}.json"
            for row in relevant_records
            if isinstance(row.get("dispatch_id"), (str, bytes))
            and not row.get("_archived_record")
        }
        signatures = _capture_record_signature_map(
            ledger_dir, relevant_names, deadline=deadline,
        )
        if signatures is None or set(signatures) != relevant_names:
            return ({"eligible": False, "reason": "eligibility_changed"}, batch_records, batch_by_id)
        gate = _codex_home_eligibility(
            home, records=batch_records, by_id=batch_by_id,
            records_complete=True, now=now, identity_probe=identity_probe,
            process_snapshot=process_snapshot,
            live_home_ids=_nonterminal_codex_home_ids(batch_records),
            open_snapshot=open_snapshot, held_paths=held_paths,
            dispatch_dir=dispatch_dir, cwd_snapshot=cwd_snapshot,
            lock_fds_out=None, deadline=deadline, tree_snapshot=tree_snapshot,
            home_reference_index=home_reference_index,
            record_names=live_names, record_signatures=signatures,
            ledger_dir=ledger_dir, harvest_decisions=harvest_decisions,
            awake_age_by_home=awake_age_by_home,
            awake_age_identity_by_home=awake_age_identity_by_home,
            finished_home_key=finished_home_key,
            journal_fallback_evidence=journal_fallback_evidence,
        )
        if gate["eligible"]:
            signature_reason = _relevant_record_signatures_unchanged(
                ledger_dir, signatures, deadline=deadline,
            )
            if signature_reason is not None:
                return ({"eligible": False, "reason": signature_reason}, batch_records, batch_by_id)
            gate["ledger_signatures"] = signatures
            gate["ledger_names"] = set(live_names)
        return gate, batch_records, batch_by_id
    if not fresh_ids or fresh_ids != old_ids:
        return ({"eligible": False, "reason": "eligibility_changed"}, batch_records, batch_by_id)
    expected_names = {
        f"{goalflight_compat.safe_dispatch_filename(member)}.json"
        for member in fresh_ids
    }
    fresh_chain = [goalflight_ledger.read_record(member) for member in sorted(fresh_ids)]
    if any(row is None for row in fresh_chain):
        if any(
            f"{goalflight_compat.safe_dispatch_filename(member)}.json" not in live_names
            for member, row in zip(sorted(fresh_ids), fresh_chain)
            if row is None
        ):
            return ({"eligible": False, "reason": "eligibility_changed"}, batch_records, batch_by_id)
        return ({"eligible": False, "reason": "ledger_unreadable"}, batch_records, batch_by_id)
    if any(goalflight_ledger.record_is_unreadable(row) for row in fresh_chain):
        return ({"eligible": False, "reason": "ledger_unreadable"}, batch_records, batch_by_id)
    if not _records_complete_for_names(fresh_chain, expected_names):
        return ({"eligible": False, "reason": "ledger_unreadable"}, batch_records, batch_by_id)
    archived_by_id = {
        _canonical_home_id(row["dispatch_id"]): row
        for row in archived if isinstance(row.get("dispatch_id"), str)
    }
    for member, row in zip(sorted(fresh_ids), fresh_chain):
        if f"{goalflight_compat.safe_dispatch_filename(member)}.json" not in live_names:
            archived_row = archived_by_id.get(member)
            if archived_row is not None:
                row["_archived_record"] = True
                row["_archive_path"] = archived_row.get("_archive_path")
    home_reference_index = _codex_home_reference_index(batch_records)
    refs_by_realpath, _unresolved, records_by_owner = home_reference_index
    relevant_records = [
        *fresh_chain,
        *refs_by_realpath.get(os.path.realpath(home), ()),
        *records_by_owner.get(dispatch_id, ()),
    ]
    relevant_names = {
        f"{goalflight_compat.safe_dispatch_filename(
            _canonical_home_id(row['dispatch_id'])
        )}.json"
        for row in relevant_records
        if isinstance(row.get("dispatch_id"), (str, bytes))
        and not row.get("_archived_record")
    }
    signatures = _capture_record_signature_map(
        ledger_dir, relevant_names, deadline=deadline,
    )
    if signatures is None or set(signatures) != relevant_names:
        return ({"eligible": False, "reason": "eligibility_changed"}, batch_records, batch_by_id)
    fresh_by_id = dict(batch_by_id)
    fresh_by_id.update({
        _canonical_home_id(record["dispatch_id"]): record for record in fresh_chain
    })
    fresh_records = _merge_records(batch_records, fresh_chain)
    fresh_home_reference_index = _codex_home_reference_index(fresh_records)
    fresh_ids = _resume_chain_ids(dispatch_id, fresh_by_id)
    if not fresh_ids or fresh_ids != old_ids:
        return ({"eligible": False, "reason": "eligibility_changed"}, fresh_records, fresh_by_id)
    if any(
        _launch_identity(fresh_by_id[member]) != _launch_identity(by_id[member])
        for member in fresh_ids if member in by_id
    ):
        return ({"eligible": False, "reason": "eligibility_changed"}, fresh_records, fresh_by_id)
    initial_activity = initial_gate.get("newest_activity")
    fresh_chain_finished = all(
        _codex_home_state_is_finished(record.get("state")) for record in fresh_chain
    )
    fresh_terminal_times = [
        ended_at.timestamp()
        for record in fresh_chain
        if _codex_home_state_is_finished(record.get("state"))
        and (ended_at := _parse_ended_at(record)) is not None
    ]
    if (
        not fresh_chain_finished
        or not fresh_terminal_times
        or len(fresh_terminal_times) != len(fresh_chain)
        or not isinstance(initial_activity, (int, float))
        or max(fresh_terminal_times) != initial_activity
    ):
        reset = goalflight_awake.forget_home_awake_age(
            dispatch_id, namespace="dispatch-homes",
        )
        if awake_age_by_home is None:
            awake_age_by_home = {}
        awake_age_by_home[dispatch_id] = 0.0 if reset else None
    if deadline is not None and time.monotonic() >= deadline:
        return ({"eligible": False, "reason": "sweep_deadline"}, fresh_records, fresh_by_id)
    gate = _codex_home_eligibility(
        home, records=fresh_records, by_id=fresh_by_id,
        records_complete=True, now=now, identity_probe=identity_probe,
        process_snapshot=process_snapshot,
        live_home_ids=_nonterminal_codex_home_ids(fresh_records),
        open_snapshot=open_snapshot,
        held_paths=held_paths, deadline=deadline,
        tree_snapshot=tree_snapshot,
        home_reference_index=fresh_home_reference_index,
        harvest_decisions=harvest_decisions,
        awake_age_by_home=awake_age_by_home,
        awake_age_identity_by_home=awake_age_identity_by_home,
        finished_home_key=finished_home_key,
        journal_fallback_evidence=journal_fallback_evidence,
    )
    if gate["eligible"]:
        signature_reason = _relevant_record_signatures_unchanged(
            ledger_dir, signatures, deadline=deadline,
        )
        if signature_reason is not None:
            return ({"eligible": False, "reason": signature_reason}, fresh_records, fresh_by_id)
        gate["ledger_signatures"] = signatures
        gate["ledger_names"] = set(live_names)
    if gate["eligible"]:
        fresh_records = gate["records"]
        fresh_by_id = gate["by_id"]
    return gate, fresh_records, fresh_by_id


def _run_codex_home_maintenance(
    *, homes_dir: Path, ledger_dir: Path, records: list[dict[str, Any]],
    by_id: dict[str, dict[str, Any]], records_complete: bool,
    now: dt.datetime,
    identity_probe: IdentityProbe, delete: bool,
    process_snapshot: list[dict[str, Any]] | None = None,
    dispatch_dir: Path | None = None,
    cwd_snapshot: list[tuple[int, str]] | None = None,
    home_sizes: dict[str, int | None] | None = None,
    home_snapshot_errors: dict[str, str] | None = None,
    record_signatures: dict[str, tuple[int, int, int, int, int]] | None = None,
    record_names: set[str] | None = None,
    live_row_diagnostics: dict[str, list[str]] | None = None,
    reason_by_path_out: dict[str, str] | None = None,
    tree_sizes_by_path_out: dict[str, int] | None = None,
    awake_age_by_home: dict[str, float | None] | None = None,
    awake_age_identity_by_home: dict[str, dict[str, int]] | None = None,
    final_checks: bool = False,
    deadline: float | None = None,
    cursor_path: Path | None = None,
    progress: Callable[[], None] | None = None,
) -> dict[str, Any]:

    import goalflight_dispatch

    dispatch_workers = _dispatch_worker_home_index(records)

    report: dict[str, Any] = {
        "deleted_count": 0, "deleted_bytes": 0,
        "would_delete_count": 0, "would_delete_bytes": 0,
        "not_reached_count": None,
        "harvest_decided": 0,
        "kept_reasons": {}, "quarantine_paths": [],
        "phase_timings": {},
        "open_file_census": {
            "calls": 0, "elapsed_seconds": 0.0,
            "process_failure_count": 0, "process_failures": {},
            "errno_histogram": {}, "process_failure_details": [],
            "final_census_calls": 0, "final_census_homes": 0,
        },
    }
    if deadline is not None and time.monotonic() >= deadline:
        report["skipped_reason"] = "home maintenance budget exhausted"
        report["deadline_skipped"] = [report["skipped_reason"]]
        return report
    if homes_dir.is_symlink() or not homes_dir.is_dir():
        _count_reason(report["kept_reasons"], "homes_root_not_private")
        return report
    if not _private_codex_homes_root(homes_dir):
        try:
            untrusted_home_paths = [
                path for path in homes_dir.iterdir() if not path.name.startswith(".")
            ]
        except OSError:
            untrusted_home_paths = []
        report["kept_reasons"]["homes_root_not_private"] = max(
            1, len(untrusted_home_paths),
        )
        report["home_count"] = len(untrusted_home_paths)
        report["reason_histogram"] = {
            "homes_root_not_private": {"count": len(untrusted_home_paths)},
        } if untrusted_home_paths else {}
        if reason_by_path_out is not None:
            reason_by_path_out.update({
                os.path.abspath(path): "homes_root_not_private"
                for path in untrusted_home_paths
            })
        return report
    harvest_decisions = _read_codex_home_harvest_decisions()
    if dispatch_dir is None:
        import goalflight_dispatch_paths
        dispatch_dir = goalflight_dispatch_paths.dispatch_base_dir()

    live_counts: dict[str, int] = {}
    live_diagnostics: dict[str, int] = {}
    live_problem_paths: set[str] = set()
    for row in records:
        dispatch_id = str(row.get("dispatch_id") or "")
        path = row.get("path")
        if goalflight_ledger.record_is_unreadable(row):
            live_diagnostics["unreadable_rows"] = live_diagnostics.get("unreadable_rows", 0) + 1
            if isinstance(path, str):
                live_problem_paths.add(path)
        elif not dispatch_id:
            live_diagnostics["blank_dispatch_id_rows"] = live_diagnostics.get("blank_dispatch_id_rows", 0) + 1
            if isinstance(path, str):
                live_problem_paths.add(path)
        else:
            live_counts[dispatch_id] = live_counts.get(dispatch_id, 0) + 1
    for dispatch_id, count in live_counts.items():
        if count > 1:
            live_diagnostics["duplicate_id_rows"] = live_diagnostics.get("duplicate_id_rows", 0) + count
            live_problem_paths.update(
                str(row.get("path") or ledger_dir / f"{goalflight_compat.safe_dispatch_filename(dispatch_id)}.json")
                for row in records if str(row.get("dispatch_id") or "") == dispatch_id
            )
    report["live_ledger_complete"] = records_complete
    for category, paths in (live_row_diagnostics or {}).items():
        live_diagnostics[category] = live_diagnostics.get(category, 0) + len(paths)
        live_problem_paths.update(paths)
    report["live_ledger_rows_by_reason"] = live_diagnostics
    report["live_ledger_problem_paths"] = sorted(live_problem_paths)
    if records_complete:
        archived, archive_blocked_ids, archive_diagnostics, archive_problem_paths, archive_unreadable = (
            _archived_home_record_state(records, live_ledger_dir=ledger_dir)
        )
    else:
        archived, archive_blocked_ids, archive_diagnostics = [], set(), {}
        archive_problem_paths, archive_unreadable = [], False
    report["unreadable_archived_rows"] = sum(archive_diagnostics.values())
    report["unreadable_archived_rows_by_reason"] = archive_diagnostics
    report["unreadable_archived_row_paths"] = archive_problem_paths
    if archive_unreadable:
        report["archive_unreadable"] = True
    records = [*archived, *records]
    by_id, _children = _relationships(records)
    if records_complete:
        records_complete = not archive_unreadable
    restored_quarantine_paths: set[str] = set()
    quarantine_home_reasons: dict[str, str] = {}
    try:
        conflicts = _recover_codex_home_quarantines(
            homes_dir, deadline=deadline,
            restored_paths=restored_quarantine_paths,
            quarantine_paths=report["quarantine_paths"],
            quarantine_home_reasons=quarantine_home_reasons,
        )
        report["quarantine_conflicts"] = conflicts
    except OSError:
        pass

    home_paths = sorted(
        (path for path in homes_dir.iterdir() if not path.name.startswith(".")),
        key=lambda path: (
            path.lstat().st_mtime if _is_real_directory(path) else float("inf"),
            os.fspath(path),
        ),
    )
    visible_home_ids = {_canonical_home_id(home.name) for home in home_paths}
    pending = set()
    if cursor_path is not None:
        try:
            saved = json.loads(cursor_path.read_text(encoding="utf-8"))
        except (FileNotFoundError, ValueError):
            saved = []
        saved_names = saved.get("remaining") if isinstance(saved, dict) else None
        root = os.path.realpath(homes_dir)
        if (isinstance(saved_names, list) and saved_names and saved.get("root") == root
                and all(isinstance(name, str) for name in saved_names)):
            remaining = set(saved_names)
            home_paths = [home for home in home_paths if home.name in remaining]
        pending = {home.name for home in home_paths}
        _replace_codex_home_deletion_record(
            cursor_path, json.dumps({"root": root, "remaining": sorted(pending)}).encode(),
        )
    quarantine_home_reasons = {
        dispatch_id: reason
        for dispatch_id, reason in quarantine_home_reasons.items()
        if dispatch_id not in visible_home_ids
    }
    for reason in quarantine_home_reasons.values():
        _count_reason(report["kept_reasons"], reason)
    quarantined_home_ids = {
        _canonical_home_id(dispatch_id)
        for path in report["quarantine_paths"]
        if Path(path).name.startswith(".reaping-")
        and (dispatch_id := _codex_home_quarantine_original_id(Path(path).name))
        is not None
        and os.path.lexists(homes_dir / dispatch_id)
    }
    finished_home_keys = {
        _canonical_home_id(home.name): finished_key
        for home in home_paths
        if (finished_key := _codex_home_finished_key(
            _canonical_home_id(home.name), by_id, _children, archive_blocked_ids,
        )) is not None
    }
    home_sizes_complete = bool(home_paths) and all(
        isinstance((size := (home_sizes or {}).get(os.path.abspath(home))), int)
        and not isinstance(size, bool)
        and size >= 0
        for home in home_paths
    )
    reclaim_recovery_target_bytes: int | None = None
    if delete and home_paths and not home_sizes_complete:
        try:
            free_bytes = shutil.disk_usage(homes_dir).free
        except OSError:
            free_bytes = None
        if (
            isinstance(free_bytes, int)
            and free_bytes < DISPATCH_RETENTION_FREE_SPACE_FLOOR_BYTES
        ):
            # Recover two GB above the retention floor to absorb delayed/noisy
            # disk accounting and prevent repeated sweeps from hovering at the edge.
            reclaim_recovery_target_bytes = (
                DISPATCH_RETENTION_FREE_SPACE_FLOOR_BYTES
                + DISPATCH_HOME_RECLAIM_RECOVERY_MARGIN_BYTES
            )
    home_reasons: dict[str, str] = {}
    tree_sizes_by_path: dict[str, int] = {}

    def set_home_reason(home: Path, reason: str) -> None:
        if reason == "sweep_deadline" and _deadline_reached(deadline):
            # Keep the existing report label, but retry this home first.
            home_reasons[os.path.abspath(home)] = "overall_deadline"
            return
        home_reasons[os.path.abspath(home)] = reason
        cleanup_progress.advance()
        if cursor_path is not None and reason not in {
            "sweep_deadline", "not_reached", "overall_deadline",
            "home_timeout", "walk_timeout",
        }:
            pending.discard(home.name)
            _replace_codex_home_deletion_record(
                cursor_path,
                json.dumps({"root": root, "remaining": sorted(pending)}).encode(),
            )

    def candidate_deadline() -> float | None:
        if not delete:
            return deadline
        per_home_deadline = time.monotonic() + _CODEX_HOME_CHECK_TIMEOUT_SECONDS
        return min(deadline, per_home_deadline) if deadline is not None else per_home_deadline

    def finish_report() -> dict[str, Any]:
        not_reached = [
            home for home in home_paths
            if os.path.abspath(home) not in home_reasons
        ]
        timed_out = any(
            reason in {"sweep_deadline", "walk_timeout", "overall_deadline", "home_timeout"}
            for reason in home_reasons.values()
        )
        report["not_reached_count"] = len(pending) if cursor_path is not None else len(not_reached)
        if cursor_path is not None:
            unfinished = [home for home in home_paths if home.name in pending]
        else:
            unfinished = [
                home for home in home_paths
                if os.path.abspath(home) not in home_reasons
                or home_reasons.get(os.path.abspath(home)) in {
                    "sweep_deadline", "not_reached", "overall_deadline",
                    "home_timeout", "walk_timeout",
                }
            ]
        report["incomplete"] = bool(unfinished) or timed_out
        if report["incomplete"]:
            deadline_incomplete = any(
                reason in {"sweep_deadline", "overall_deadline"}
                for reason in home_reasons.values()
            )
            report["incomplete_reason"] = "sweep_deadline" if deadline_incomplete else "home_timeout"
            if unfinished:
                report["resume_from"] = unfinished[0].name
        if cursor_path is not None:
            _replace_codex_home_deletion_record(
                cursor_path,
                json.dumps({"root": root, "remaining": sorted(pending)}).encode(),
            )
        for path, reason in home_reasons.items():
            if reason == "overall_deadline":
                home_reasons[path] = "sweep_deadline"
        for home in not_reached:
            home_reasons[os.path.abspath(home)] = "not_reached"
        census = report["open_file_census"]
        if final_checks:
            classification_wall = report["phase_timings"].get(
                "classification_census_wall_seconds", 0.0,
            )
            classification_cpu = report.get("phase_process_cpu_seconds", {}).get(
                "classification_census", 0.0,
            )
            report["phase_timings"]["final_census_wall_seconds"] = max(
                0.0, census.get("elapsed_seconds", 0.0) - classification_wall,
            )
            report.setdefault("phase_process_cpu_seconds", {})["final_census"] = max(
                0.0, census.get("process_cpu_seconds", 0.0) - classification_cpu,
            )
            final_calls = census.get("final_check_calls", 0)
            if final_calls:
                report["final_census_process_cpu_seconds_per_check"] = round(
                    report["phase_process_cpu_seconds"]["final_census"] / final_calls,
                    4,
                )
            final_censuses = census.get("final_census_calls", 0)
            if final_censuses:
                report["final_census_process_cpu_seconds_per_census"] = round(
                    report["phase_process_cpu_seconds"]["final_census"] / final_censuses,
                    4,
                )
                report["final_census_wall_seconds_per_census"] = round(
                    report["phase_timings"]["final_census_wall_seconds"] / final_censuses,
                    4,
                )
                report["final_census_work_per_census"] = {
                    metric: round(
                        float(census.get(f"final_census_{metric}", 0))
                        / final_censuses,
                        4,
                    )
                    for metric in (
                        "process_listing_calls", "process_listing_wall_seconds",
                        "process_listing_cpu_seconds", "process_identity_read_count",
                        "fd_enumeration_count", "descriptor_info_read_count",
                        "eperm_reprobe_count", "unidentified_process_skip_count",
                        "ancestry_walk_count",
                        "foreign_uid_exemption_count", "apple_platform_exemption_count",
                    )
                }
                report["final_census_wall_seconds_per_check"] = round(
                    report["phase_timings"]["final_census_wall_seconds"] / final_calls,
                    4,
                )
        report["final_census_calls"] = census.get("final_census_calls", 0)
        report["final_census_homes"] = census.get("final_census_homes", 0)
        histogram: dict[str, dict[str, int | float]] = {}
        for home in home_paths:
            path = os.path.abspath(home)
            reason = home_reasons.setdefault(path, "sweep_deadline")
            entry = histogram.setdefault(
                reason,
                {"count": 0, "allocated_bytes": 0, "allocated_gib": 0.0, "size_unknown_count": 0},
            )
            entry["count"] += 1
            size = (home_sizes or {}).get(path)
            if isinstance(size, int) and size >= 0:
                entry["allocated_bytes"] += size
            else:
                entry["size_unknown_count"] += 1
        for reason in quarantine_home_reasons.values():
            entry = histogram.setdefault(
                reason,
                {"count": 0, "allocated_bytes": 0, "allocated_gib": 0.0, "size_unknown_count": 0},
            )
            entry["count"] += 1
            entry["size_unknown_count"] += 1
        for entry in histogram.values():
            entry["allocated_gib"] = round(
                int(entry["allocated_bytes"]) / (1024 ** 3), 3,
            )
        report["home_count"] = len(home_paths) + len(quarantine_home_reasons)
        report["reason_histogram"] = histogram
        if reason_by_path_out is not None:
            reason_by_path_out.update(home_reasons)
            reason_by_path_out.update({
                os.path.abspath(homes_dir / dispatch_id): reason
                for dispatch_id, reason in quarantine_home_reasons.items()
            })
        if tree_sizes_by_path_out is not None:
            tree_sizes_by_path_out.update(tree_sizes_by_path)
        return report

    if not home_paths:
        return finish_report()

    if process_snapshot is None:
        process_snapshot = _dispatch_process_snapshot(records)
    if cwd_snapshot is None:
        import goalflight_worktree_pool
        cwd_snapshot = goalflight_worktree_pool._process_cwd_snapshot(
            timeout_s=10.0, deadline=deadline,
        )

    try:
        home_identity_probe = _sweep_identity_snapshot_probe(
            records, identity_probe, deadline=deadline,
        )
    except subprocess.TimeoutExpired:
        for home in home_paths:
            _count_reason(report["kept_reasons"], "identity_probe_timeout")
            set_home_reason(home, "identity_probe_timeout")
        return finish_report()

    pending_resume_ids = _pending_codex_home_resume_ids()
    if pending_resume_ids is None:
        for home in home_paths:
            _count_reason(report["kept_reasons"], "resume_queue_unreadable")
            set_home_reason(home, "resume_queue_unreadable")
        return finish_report()
    fallback_ids = _codex_home_registry_fallback_ids(
        home_paths, by_id, dispatch_dir,
    )
    journal_fallback_evidence = _registered_journal_attempt_evidence(
        fallback_ids, deadline=deadline, progress=progress,
    )
    live_home_ids = _nonterminal_codex_home_ids(records)
    home_reference_index = _codex_home_reference_index(records)
    def provisional_candidates():
        for home in home_paths:
            cleanup_progress.advance()
            if _canonical_home_id(home.name) in quarantined_home_ids:
                _count_reason(report["kept_reasons"], "quarantine_conflict")
                set_home_reason(home, "quarantine_conflict")
                continue
            if os.path.abspath(home) in restored_quarantine_paths:
                dispatch_id = _canonical_home_id(home.name)
                finished_home_key = finished_home_keys.get(dispatch_id)
                if (
                    awake_age_by_home is not None
                    and awake_age_identity_by_home is not None
                    and (dispatch_id not in by_id or finished_home_key is not None)
                ):
                    try:
                        snapshot = _tree_snapshot(
                            home, deadline=candidate_deadline(),
                            max_entries=DISPATCH_SCRATCH_WALK_MAX_ENTRIES,
                        )
                    except (OSError, TimeoutError, _TreeWalkLimitExceeded):
                        snapshot = None
                    if snapshot is not None:
                        _update_codex_home_awake_age(
                            home, dispatch_id, snapshot, finished_home_key,
                            awake_age_by_home, awake_age_identity_by_home,
                        )
                _count_reason(report["kept_reasons"], "quarantine_restored")
                set_home_reason(home, "quarantine_restored")
                continue
            if (
                deadline is not None
                and time.monotonic() >= deadline
            ):
                break
            snapshot_error = (home_snapshot_errors or {}).get(os.path.abspath(home))
            if snapshot_error is not None:
                _count_reason(report["kept_reasons"], snapshot_error)
                set_home_reason(home, snapshot_error)
                continue
            if _archive_home_is_blocked(home.name, archive_blocked_ids):
                _count_reason(report["kept_reasons"], "ledger_unreadable")
                set_home_reason(home, "ledger_unreadable")
                continue
            home_check_deadline = candidate_deadline()
            gate = _codex_home_eligibility(
                home, records=records, by_id=by_id, records_complete=records_complete,
                now=now, identity_probe=home_identity_probe,
                process_snapshot=process_snapshot,
                live_home_ids=live_home_ids,
                dispatch_dir=dispatch_dir, cwd_snapshot=cwd_snapshot,
                check_open=False, scan_tree=False, deadline=home_check_deadline,
                pending_resume_ids=pending_resume_ids,
                home_reference_index=home_reference_index,
                record_signatures=record_signatures, record_names=record_names,
                ledger_dir=ledger_dir, harvest_decisions=harvest_decisions,
                awake_age_by_home=awake_age_by_home,
                awake_age_identity_by_home=awake_age_identity_by_home,
                finished_home_key=finished_home_keys.get(_canonical_home_id(home.name)),
                journal_fallback_evidence=journal_fallback_evidence,
            )
            if not gate["eligible"]:
                _count_reason(report["kept_reasons"], gate["reason"])
                set_home_reason(home, gate["reason"])
                if gate["reason"] == "sweep_deadline" and _deadline_reached(deadline):
                    break
                continue
            gate["maintenance_deadline"] = home_check_deadline
            yield home, home.name, gate

    provisional = provisional_candidates()
    if not delete and reclaim_recovery_target_bytes is None:
        provisional = sorted(
            provisional, key=lambda candidate: (
                candidate[2]["priority_activity"], os.fspath(candidate[0]),
            ),
        )

    def measured_candidates():
        for home, dispatch_id, provisional_gate in provisional:
            if (
                deadline is not None
                and time.monotonic() >= deadline
            ):
                break
            home_check_deadline = provisional_gate.get("maintenance_deadline")
            if _deadline_reached(home_check_deadline):
                _count_reason(report["kept_reasons"], "sweep_deadline")
                set_home_reason(home, "sweep_deadline")
                if _deadline_reached(deadline):
                    break
                continue
            gate = _codex_home_eligibility(
                home, records=records, by_id=by_id,
                records_complete=records_complete, now=now,
                identity_probe=home_identity_probe,
                process_snapshot=process_snapshot,
                live_home_ids=live_home_ids,
                dispatch_dir=dispatch_dir, cwd_snapshot=cwd_snapshot,
                check_open=False, provisional_gate=provisional_gate,
                pending_resume_ids=pending_resume_ids,
                deadline=home_check_deadline,
                home_reference_index=home_reference_index,
                record_signatures=record_signatures, record_names=record_names,
                ledger_dir=ledger_dir, harvest_decisions=harvest_decisions,
                awake_age_by_home=awake_age_by_home,
                awake_age_identity_by_home=awake_age_identity_by_home,
                finished_home_key=finished_home_keys.get(dispatch_id),
            )
            if not gate["eligible"]:
                _count_reason(report["kept_reasons"], gate["reason"])
                set_home_reason(home, gate["reason"])
                if gate["reason"] == "sweep_deadline" and _deadline_reached(deadline):
                    break
                continue
            gate["maintenance_deadline"] = home_check_deadline
            snapshot = gate["snapshot"]
            size = 0 if home.is_symlink() else int(snapshot["allocated_bytes"])
            tree_sizes_by_path[os.path.abspath(home)] = size
            yield (
                float(gate["newest_activity"]), -size,
                os.fspath(home), 0, home, dispatch_id, gate,
            )

    process_path_cache: dict[str, Any] = {}

    def classification_census(
        candidates, *, check_deadline: float | None = None,
        fresh: bool = False,
    ):
        census_wall_before = report["open_file_census"].get("elapsed_seconds", 0.0)
        census_cpu_before = report["open_file_census"].get("process_cpu_seconds", 0.0)
        paths = []
        for row in candidates:
            home = row[4]
            paths.append(home)
            target = _codex_home_target(home)
            if target is not None and target != home:
                paths.append(target)
        classification_open_snapshot = _home_process_snapshot(
            list(dict.fromkeys(paths)),
            deadline=deadline if check_deadline is None else check_deadline,
            census_diagnostics=report["open_file_census"],
            process_path_cache={} if fresh else process_path_cache,
        ) if paths else {}
        timings = report["phase_timings"]
        timings["classification_census_wall_seconds"] = (
            timings.get("classification_census_wall_seconds", 0.0)
            + report["open_file_census"].get("elapsed_seconds", 0.0) - census_wall_before
        )
        cpu = report.setdefault("phase_process_cpu_seconds", {})
        cpu["classification_census"] = (
            cpu.get("classification_census", 0.0)
            + report["open_file_census"].get("process_cpu_seconds", 0.0) - census_cpu_before
        )
        return classification_open_snapshot

    ready = measured_candidates()
    if not delete:
        ready = sorted(ready)
        classification_open_snapshot = classification_census(ready)
    else:
        classification_open_snapshot = {}
    ready = iter(ready)
    pending_removals: list[dict[str, Any]] = []
    pending_symlink_removals: list[dict[str, Any]] = []
    live_snapshot_cache: dict[str, Any] = {}

    def next_candidate() -> tuple[
        Path, str, dict[str, Any], tuple[Any, ...],
    ] | None:
        nonlocal classification_open_snapshot
        row = next(ready, None)
        if row is None:
            return None
        _activity, _negative_size, _path, _sequence, home, dispatch_id, gate = row
        return home, dispatch_id, gate, row

    def finish_candidate(
        home: Path, dispatch_id: str, initial_gate: dict[str, Any],
        held_paths: set[str], open_snapshot: dict[str, tuple[bool, str]],
        lock_fds: list[int],
    ) -> bool:
        item_deadline = initial_gate.get("maintenance_deadline", deadline)

        def keep_private_root_failure() -> bool:
            if _private_codex_home(homes_dir, home):
                return False
            _count_reason(report["kept_reasons"], "homes_root_not_private")
            set_home_reason(home, "homes_root_not_private")
            return True

        if not delete and not final_checks:
            snapshot = initial_gate.get("snapshot") or {}
            size = 0 if home.is_symlink() else int(snapshot.get("allocated_bytes", 0))
            report["would_delete_count"] += 1
            report["would_delete_bytes"] += size
            set_home_reason(home, "would_delete")
            return True
        fallback = bool(initial_gate.get("missing_record_fallback"))
        gate, fresh_records, fresh_by_id = _refresh_codex_home_eligibility(
            home, dispatch_id=dispatch_id, records=records, by_id=by_id,
            initial_gate=initial_gate, ledger_dir=ledger_dir, now=now,
            identity_probe=home_identity_probe, held_paths=held_paths,
            process_snapshot=process_snapshot,
            open_snapshot=open_snapshot, deadline=item_deadline,
            dispatch_dir=dispatch_dir, cwd_snapshot=cwd_snapshot,
            archived_records_snapshot=archived,
            archive_blocked_ids_snapshot=archive_blocked_ids,
            live_snapshot_cache=live_snapshot_cache,
            harvest_decisions=harvest_decisions,
            awake_age_by_home=awake_age_by_home,
            awake_age_identity_by_home=awake_age_identity_by_home,
            finished_home_key=finished_home_keys.get(dispatch_id),
            journal_fallback_evidence=journal_fallback_evidence,
        )
        if not gate["eligible"]:
            _count_reason(report["kept_reasons"], gate["reason"])
            set_home_reason(home, gate["reason"])
            return False
        if (delete or final_checks) and keep_private_root_failure():
            return False
        snapshot = gate["snapshot"]
        size = 0 if home.is_symlink() else snapshot["allocated_bytes"]
        tree_sizes_by_path[os.path.abspath(home)] = int(size)
        # The per-home ledger refresh above, the census, tree freshness, and
        # lock checks are the final gate for both dry-run and apply. Held
        # resume locks fence publication until removal completes.
        if _deadline_reached(item_deadline):
            _count_reason(report["kept_reasons"], "sweep_deadline")
            set_home_reason(home, "sweep_deadline")
            return False

        try:
            if not _tree_snapshot_unchanged(snapshot, deadline=item_deadline):
                _count_reason(report["kept_reasons"], "changed_before_delete")
                set_home_reason(home, "changed_before_delete")
                return False
        except (OSError, TimeoutError):
            _count_reason(report["kept_reasons"], "sweep_deadline")
            set_home_reason(home, "sweep_deadline")
            return False
        if _deadline_reached(item_deadline):
            _count_reason(report["kept_reasons"], "sweep_deadline")
            set_home_reason(home, "sweep_deadline")
            return False
        if home.is_symlink():
            target = _codex_home_target(home)
            if target is not None and not _private_codex_home(homes_dir, home):
                _count_reason(report["kept_reasons"], "homes_root_not_private")
                set_home_reason(home, "homes_root_not_private")
                return False
            chain_ids = set(gate.get("chain_ids") or ())
            if _deadline_reached(item_deadline):
                _count_reason(report["kept_reasons"], "sweep_deadline")
                set_home_reason(home, "sweep_deadline")
                return False
            try:
                if not _tree_snapshot_unchanged(snapshot, deadline=item_deadline):
                    _count_reason(report["kept_reasons"], "changed_before_delete")
                    set_home_reason(home, "changed_before_delete")
                    return False
            except (OSError, TimeoutError, _TreeWalkLimitExceeded):
                _count_reason(report["kept_reasons"], "sweep_deadline")
                set_home_reason(home, "sweep_deadline")
                return False
            if _deadline_reached(item_deadline):
                _count_reason(report["kept_reasons"], "sweep_deadline")
                set_home_reason(home, "sweep_deadline")
                return False
            if not _private_codex_home(homes_dir, home):
                _count_reason(report["kept_reasons"], "homes_root_not_private")
                set_home_reason(home, "homes_root_not_private")
                return False
            link_info = home.lstat()
            if not stat_module.S_ISLNK(link_info.st_mode):
                _count_reason(report["kept_reasons"], "changed_before_delete")
                set_home_reason(home, "changed_before_delete")
                return False
            quarantine = home
            if delete:
                quarantine = home.with_name(
                    f".reaping-{home.name}-{link_info.st_ino}-{time.time_ns()}"
                )
                try:
                    os.rename(home, quarantine)
                    moved = quarantine.lstat()
                    if (moved.st_dev, moved.st_ino) != (
                        link_info.st_dev, link_info.st_ino,
                    ):
                        raise OSError("home link changed during quarantine")
                except OSError:
                    if os.path.lexists(quarantine) and not os.path.lexists(home):
                        try:
                            os.rename(quarantine, home)
                        except OSError:
                            report["quarantine_paths"].append(os.fspath(quarantine))
                    _count_reason(report["kept_reasons"], "changed_before_delete")
                    set_home_reason(home, "changed_before_delete")
                    return False
            pending_symlink_removals.append({
                "home": home, "quarantine": quarantine, "target": target,
                "dispatch_id": dispatch_id, "dispatch_dir": dispatch_dir,
                "ledger_dir": ledger_dir,
                "ledger_signatures": gate.get("ledger_signatures"),
                "ledger_names": gate.get("ledger_names"),
                "records": fresh_records, "by_id": fresh_by_id,
                "chain_ids": chain_ids, "identity_probe": home_identity_probe,
                "harvest_decision": gate.get("harvest_decision"),
                "snapshot": snapshot, "now": now,
                "maintenance_deadline": item_deadline,
                "link_identity": (link_info.st_dev, link_info.st_ino),
                "target_identity": (
                    tuple(snapshot["fingerprints"][Path(snapshot["root"]).name][:2])
                    if Path(snapshot["root"]).name in snapshot["fingerprints"]
                    else None
                ),
                "eligible_for_platform_eperm": bool(
                    gate.get("apple_platform_eperm_eligible", False)
                ),
            })
            return True
        else:
            if delete or final_checks:
                chain_ids = set(gate.get("chain_ids") or ())
                pending_removals.append({
                    "home": home, "dispatch_id": dispatch_id,
                    "dispatch_dir": dispatch_dir, "ledger_dir": ledger_dir,
                    "ledger_signatures": gate.get("ledger_signatures"),
                    "ledger_names": gate.get("ledger_names"),
                    "identity_probe": home_identity_probe, "snapshot": snapshot,
                    "records": fresh_records, "by_id": fresh_by_id,
                    "chain_ids": chain_ids,
                    "harvest_decision": gate.get("harvest_decision"),
                    "awake_age_seconds": gate.get("age_seconds"),
                    "now": now,
                    "maintenance_deadline": item_deadline,
                    "minimum_age": CODEX_HOME_RETENTION_WINDOW.total_seconds(),
                    "eligible_for_platform_eperm": gate.get(
                        "apple_platform_eperm_eligible", False,
                    ),
                })
                return True
            return False

    def flush_removals() -> None:
        if not pending_removals and not pending_symlink_removals:
            return
        item_deadlines = [
            candidate["maintenance_deadline"]
            for candidate in (*pending_removals, *pending_symlink_removals)
            if candidate.get("maintenance_deadline") is not None
        ]
        flush_deadline = min(item_deadlines) if item_deadlines else deadline
        census = report["open_file_census"]
        census["final_check_calls"] = census.get("final_check_calls", 0) + 1
        extra_final_paths: list[Path] = []
        for candidate in pending_symlink_removals:
            home = candidate["home"]
            paths = (
                [candidate["quarantine"], home] if delete else [home]
            )
            if candidate["target"] is not None:
                paths.append(candidate["target"])
            extra_final_paths.extend(paths)
        final_census_result: dict[str, Any] = {}
        try:
            outcomes = _quarantine_and_remove_home_batch(
                pending_removals, homes_dir=homes_dir, deadline=flush_deadline,
                census_diagnostics=census,
                quarantine_paths=report["quarantine_paths"],
                dispatch_workers=dispatch_workers,
                process_path_cache=process_path_cache,
                extra_final_paths=extra_final_paths,
                extra_final_home_count=len(pending_symlink_removals),
                final_census_result=final_census_result,
                stop_at_free_space_bytes=reclaim_recovery_target_bytes,
                dry=not delete,
            )
            for candidate, (removed, reason) in zip(pending_removals, outcomes):
                home = candidate["home"]
                if not removed:
                    _count_reason(report["kept_reasons"], reason)
                    set_home_reason(home, reason)
                    continue
                snapshot = candidate["snapshot"]
                size = 0 if home.is_symlink() else int(snapshot["allocated_bytes"])
                report["would_delete_count"] += 1
                report["would_delete_bytes"] += size
                if delete:
                    report["deleted_count"] += 1
                    report["deleted_bytes"] += size
                    _report_harvest_decided(report, candidate["dispatch_id"], candidate.get("harvest_decision"))
                    set_home_reason(home, "deleted")
                else:
                    set_home_reason(home, "would_delete")

            if pending_symlink_removals:
                opened = final_census_result.get("opened", {})
                census_reason = str(final_census_result.get("reason") or "")
                symlink_census_paths = list(dict.fromkeys(
                    path
                    for candidate in pending_symlink_removals
                    for path in (
                        candidate["quarantine"], candidate["home"],
                        *([candidate["target"]] if candidate["target"] is not None else []),
                    )
                ))

                def refresh_symlink_census() -> None:
                    nonlocal opened, census_reason
                    started_at = time.monotonic()
                    try:
                        opened, census_reason = _final_home_process_snapshot(
                            symlink_census_paths, deadline=flush_deadline,
                            census_diagnostics=census,
                            process_path_cache={}, max_age_seconds=10.0,
                        )
                    except Exception:
                        opened, census_reason = {}, "sweep_deadline" if (
                            _deadline_reached(flush_deadline)
                        ) else "unreadable"
                    captured_at = time.monotonic()
                    final_census_result.update(
                        opened=opened, reason=census_reason,
                        started_at=started_at, captured_at=captured_at,
                    )
                    census["final_census_calls"] = census.get(
                        "final_census_calls", 0,
                    ) + 1
                    census["final_census_homes"] = census.get(
                        "final_census_homes", 0,
                    ) + len(pending_symlink_removals)

                for candidate in pending_symlink_removals:
                    home = candidate["home"]
                    quarantine = candidate["quarantine"]
                    reason = census_reason
                    check_paths = (
                        [quarantine, home] if delete else [home]
                    )
                    if candidate["target"] is not None:
                        check_paths.append(candidate["target"])
                    if not reason:
                        for path in check_paths:
                            clear, open_reason = opened.get(
                                os.path.abspath(path), (False, "lsof_error"),
                            )
                            if not clear:
                                reason = (
                                    "open_file" if open_reason == "lsof_hit"
                                    else open_reason
                                )
                                break
                    if not reason and _deadline_reached(flush_deadline):
                        reason = "sweep_deadline"
                    if not reason:
                        try:
                            snapshot = candidate["snapshot"]
                            expected_target = Path(snapshot["root"]).resolve(strict=True)
                            actual_link = quarantine.lstat()
                            actual_target = quarantine.resolve(strict=True)
                            target_identity = candidate["target_identity"]
                            target_info = actual_target.stat()
                            if (
                                candidate["target"] is None
                                or target_identity is None
                                or (actual_link.st_dev, actual_link.st_ino)
                                != candidate["link_identity"]
                                or actual_target != expected_target
                                or (target_info.st_dev, target_info.st_ino)
                                != target_identity
                                or not _tree_snapshot_unchanged(
                                    snapshot, deadline=flush_deadline,
                                )
                            ):
                                reason = "changed_before_delete"
                        except (OSError, RuntimeError, TimeoutError, _TreeWalkLimitExceeded):
                            reason = "sweep_deadline"
                    if not reason and not _private_codex_home(homes_dir, quarantine if delete else home):
                        reason = "homes_root_not_private"
                    if not reason and reclaim_recovery_target_bytes is not None:
                        try:
                            free_bytes = shutil.disk_usage(homes_dir).free
                        except OSError:
                            reason = "disk_space_unknown"
                        else:
                            if free_bytes >= reclaim_recovery_target_bytes:
                                reason = "free_space_floor_recovered"
                    if not reason and not delete:
                        reason = _home_process_removal_reason(
                            check_paths, deadline=flush_deadline,
                            census_diagnostics=census,
                            process_path_cache=process_path_cache,
                        )
                    if not reason and delete:
                        last_guard_reason = ""
                        tombstone_path: Path | None = None
                        tombstone_created = False

                        if candidate.get("chain_ids"):
                            terminal_record = candidate.get("by_id", {}).get(
                                candidate.get("dispatch_id"),
                            )
                            try:
                                tombstone_path, tombstone_created = (
                                    _write_codex_home_tombstone(
                                        homes_dir, candidate["dispatch_id"],
                                        ended_at=(
                                            _parse_ended_at(terminal_record)
                                            if isinstance(terminal_record, dict)
                                            else None
                                        ),
                                    )
                                )
                            except OSError:
                                reason = "tombstone_unwritable"

                        def before_symlink_removal(
                            q=quarantine, item=candidate,
                        ) -> bool:
                            nonlocal last_guard_reason
                            if not _private_codex_home(homes_dir, q):
                                last_guard_reason = "homes_root_not_private"
                                return False
                            last_guard_reason = (
                                _codex_home_final_removal_reason(
                                    item, deadline=flush_deadline,
                                )
                                if "ledger_dir" in item else ""
                            )
                            if not last_guard_reason:
                                started_at = float(
                                    final_census_result.get("started_at", 0.0),
                                )
                                if time.monotonic() - started_at > 10.0:
                                    refresh_symlink_census()
                                last_guard_reason = census_reason
                                if not last_guard_reason:
                                    for check_path in check_paths:
                                        clear, open_reason = opened.get(
                                            os.path.abspath(check_path),
                                            (False, "lsof_error"),
                                        )
                                        if not clear:
                                            last_guard_reason = (
                                                "open_file" if open_reason == "lsof_hit"
                                                else open_reason
                                            )
                                            break
                            if not last_guard_reason:
                                last_guard_reason = _cleanup_hold_reason(
                                    item["home"], item.get("chain_ids") or (),
                                    match_path_name=True,
                                )
                            return not last_guard_reason

                        if not reason:
                            removed = _delete_artifact(
                                quarantine, "home",
                                owned_roots=(homes_dir, homes_dir.parent),
                                before_delete=before_symlink_removal,
                                deadline=flush_deadline,
                            )
                            if not removed:
                                reason = last_guard_reason or (
                                    "sweep_deadline" if _deadline_reached(flush_deadline)
                                    else "changed_before_delete"
                                    if _private_codex_home(homes_dir, quarantine)
                                    else "homes_root_not_private"
                                )
                        if reason:
                            _discard_codex_home_tombstone(
                                tombstone_path, created=tombstone_created,
                            )
                    if reason:
                        if delete and os.path.lexists(quarantine):
                            try:
                                if os.path.lexists(home):
                                    raise FileExistsError(os.fspath(home))
                                os.rename(quarantine, home)
                            except OSError:
                                report["quarantine_paths"].append(os.fspath(quarantine))
                                reason = "quarantine_restore_failed"
                        _count_reason(report["kept_reasons"], reason)
                        set_home_reason(home, reason)
                        continue
                    report["would_delete_count"] += 1
                    if delete:
                        report["deleted_count"] += 1
                        _report_harvest_decided(report, candidate["dispatch_id"], candidate.get("harvest_decision"))
                        set_home_reason(home, "deleted")
                    else:
                        set_home_reason(home, "would_delete")
        finally:
            pending_removals.clear()
            pending_symlink_removals.clear()

    while deadline is None or time.monotonic() < deadline:
        batch: list[
            tuple[Path, str, dict[str, Any], list[int], set[str], tuple[Any, ...]]
        ] = []
        batch_rows = []
        batch_limit = 1 if delete else _CODEX_HOME_CENSUS_BATCH_SIZE
        held_paths: set[str] = set()
        while len(batch) < batch_limit:
            candidate = next_candidate()
            if candidate is None:
                break
            home, dispatch_id, gate, row = candidate
            lock_index = {}
            if gate.get("missing_record_fallback"):
                lock_index = gate["fallback_lock_index"]
                lock_index["__home__"] = (
                    homes_dir / ".resume-locks" / f"{dispatch_id}.retention.lock",
                    True,
                )
            for member in gate["chain_ids"]:
                try:
                    lock_index[member] = goalflight_dispatch._resume_lock_path_info(
                        by_id[member], member,
                    )
                except Exception:
                    lock_index[member] = (None, True)
            acquired = _lock_users(
                set(lock_index) if gate.get("missing_record_fallback") else gate["chain_ids"],
                lock_index, held_paths,
            )
            if acquired is None:
                _count_reason(report["kept_reasons"], "resume_lock_busy")
                set_home_reason(home, "resume_lock_busy")
                continue
            fds, held_paths = acquired
            batch.append((home, dispatch_id, gate, fds, held_paths, row))
            batch_rows.append(row)
        if not batch:
            break
        if delete:
            classification_open_snapshot = classification_census(
                batch_rows,
                check_deadline=batch[0][2].get("maintenance_deadline"),
                fresh=True,
            )
        try:
            for home, dispatch_id, gate, fds, held_paths, _row in batch:
                if deadline is not None and time.monotonic() >= deadline:
                    _count_reason(report["kept_reasons"], "sweep_deadline")
                    set_home_reason(home, "sweep_deadline")
                    break
                candidates = [home]
                target = _codex_home_target(home)
                if target is not None and target != home:
                    candidates.append(target)
                open_result = next((
                    classification_open_snapshot.get(
                        os.path.abspath(candidate), (False, "lsof_error"),
                    )
                    for candidate in candidates
                    if not classification_open_snapshot.get(
                        os.path.abspath(candidate), (False, "lsof_error"),
                    )[0]
                ), (True, ""))
                clear, open_reason = open_result
                if not clear:
                    reason = "open_file" if open_reason == "lsof_hit" else open_reason
                    _count_reason(report["kept_reasons"], reason)
                    set_home_reason(home, reason)
                    continue
                finish_candidate(
                    home, dispatch_id, gate, held_paths,
                    classification_open_snapshot, fds,
                )
        finally:
            batch_fds = [
                fd for _home, _id, _gate, fds, _held, _row in batch for fd in fds
            ]
            try:
                flush_removals()
            finally:
                _release_locks(batch_fds)

    return finish_report()


def _is_real_directory(path: Path) -> bool:
    try:
        info = path.lstat()
    except OSError:
        return False
    return stat_module.S_ISDIR(info.st_mode) and not stat_module.S_ISLNK(info.st_mode)


def _run_grok_orphan_archive(
    *, ledger_dir: Path, now: dt.datetime, delete: bool,
    accounts_dir: Path, archive_root: Path,
    deadline: float | None = None,
) -> dict[str, Any]:
    import goalflight_dispatch

    report: dict[str, Any] = {
        "archived_count": 0, "archived_bytes": 0, "archive_file_bytes": 0,
        "reclaimed_bytes": 0, "would_archive_count": 0, "would_archive_bytes": 0,
        "refused": False, "kept_reasons": {},
    }
    inventory = _complete_record_inventory(ledger_dir, deadline=deadline)
    if inventory is None:
        report["refused"] = True
        report["refusal_reason"] = "ledger unreadable or incomplete"
        return report
    records, _by_id, _children, _inventory_mtime_ns = inventory
    known_session_ids = set()
    for record in records:
        if deadline is not None and time.monotonic() >= deadline:
            break
        dispatch_id = str(record.get("dispatch_id") or "")
        try:
            session_id = goalflight_dispatch._recorded_engine_session_id(record, dispatch_id)
        except Exception:
            report["refused"] = True
            report["refusal_reason"] = "session identity indeterminate"
            return report
        if isinstance(session_id, str) and session_id:
            known_session_ids.add(session_id)
    if deadline is not None and time.monotonic() >= deadline:
        report["refused"] = True
        report["refusal_reason"] = "sweep deadline reached while scanning ledger sessions"
        return report
    if not known_session_ids:
        report["refused"] = True
        report["refusal_reason"] = "ledger returned no session ids"
        return report
    if not _is_real_directory(accounts_dir):
        return report

    for account_home in sorted(accounts_dir.iterdir(), key=os.fspath):
        if deadline is not None and time.monotonic() >= deadline:
            break
        if not _is_real_directory(account_home):
            continue
        grok_home = account_home / "grok"
        hidden_home = grok_home / ".grok"
        sessions_root = hidden_home / "sessions"
        if not all(_is_real_directory(path) for path in (grok_home, hidden_home, sessions_root)):
            continue
        candidates = []
        for cwd_dir in sorted(sessions_root.iterdir(), key=os.fspath):
            if deadline is not None and time.monotonic() >= deadline:
                break
            if not _is_real_directory(cwd_dir):
                continue
            for session in sorted(cwd_dir.iterdir(), key=os.fspath):
                if deadline is not None and time.monotonic() >= deadline:
                    break
                if not _is_real_directory(session):
                    if session.is_symlink():
                        _count_reason(report["kept_reasons"], "symlink_session")
                    continue
                if session.name in known_session_ids:
                    _count_reason(report["kept_reasons"], "session_in_ledger")
                    continue
                try:
                    snapshot = _tree_snapshot(session)
                except OSError:
                    _count_reason(report["kept_reasons"], "session_unreadable")
                    continue
                if now.timestamp() - snapshot["newest_mtime"] < GROK_SESSION_MINIMUM_IDLE.total_seconds():
                    _count_reason(report["kept_reasons"], "session_recent")
                    continue
                candidates.append((session, cwd_dir, account_home, snapshot))
        if deadline is not None and time.monotonic() >= deadline:
            return report
        if not candidates:
            continue

        open_before = _legacy_scratch_process_snapshot(
            [session for session, _cwd, _account, _snapshot in candidates],
            deadline=deadline,
        )
        for session, _cwd_dir, _account_home, snapshot in candidates:
            if deadline is not None and time.monotonic() >= deadline:
                break
            clear, reason = open_before.get(os.path.abspath(session), (False, "lsof_error"))
            if not clear:
                _count_reason(report["kept_reasons"], "session_open" if reason == "lsof_hit" else reason)
                continue
            report["would_archive_count"] += 1
            report["would_archive_bytes"] += snapshot["allocated_bytes"]
            if delete:
                _count_reason(report["kept_reasons"], "archive_report_only")
    return report

def _run_dispatch_scratch_retention(
    artifacts: dict[str, dict[str, Any]],
    locks: dict[str, tuple[Path | None, bool]],
    records: list[dict[str, Any]],
    *, records_complete: bool, ledger_dir: Path, dispatch_dir: Path,
    record_names: set[str] | None = None,
    record_signatures: dict[str, tuple[int, int, int, int, int]] | None = None,
    unreadable_record_times: dict[str, float | None] | None = None,
    now: dt.datetime, identity_probe: IdentityProbe,
    delete: bool,
    perform_delete: bool = False,
    artifact_deletion_allowed: bool = False,
    preserve_order: bool = False,
    ledger_mtime_ns: int | None = None,
    scratch_days: int = DISPATCH_GC_SCRATCH_DAYS,
    deadline: float | None = None,
) -> dict[str, Any]:
    started = time.monotonic()
    try:
        free_bytes: int | None = shutil.disk_usage(dispatch_dir).free
    except OSError:
        free_bytes = None
    low_space = (
        None if free_bytes is None
        else free_bytes < DISPATCH_SCRATCH_FREE_SPACE_FLOOR_BYTES
    )
    minimum_idle = (
        DISPATCH_SCRATCH_LOW_SPACE_MINIMUM_AGE
        if low_space else DISPATCH_SCRATCH_MINIMUM_AGE
    )
    report: dict[str, Any] = {
        "scratch_free_bytes": free_bytes,
        "scratch_free_floor_bytes": DISPATCH_SCRATCH_FREE_SPACE_FLOOR_BYTES,
        "scratch_low_space": low_space,
        "scratch_minimum_idle_seconds": minimum_idle.total_seconds(),
        "scratch_size_warning_bytes": DISPATCH_SCRATCH_SIZE_WARNING_BYTES,
        "scratch_size_warnings": {},
        "scratch_eligible_count": 0,
        "scratch_eligible_bytes": 0,
        "scratch_would_delete_count": 0,
        "scratch_would_delete_bytes": 0,
        "scratch_deleted_count": 0,
        "scratch_deleted_bytes": 0,
        "scratch_decided_count": 0,
        "scratch_elapsed_seconds": 0.0,
        "scratch_step_timings": {
            name: {"count": 0, "seconds": 0.0}
            for name in (
                "census_refresh", "batch_evidence_refresh", "identity_snapshot",
                "identity_checks", "ledger_signature_reads", "locks", "tree_walk",
                "removal",
            )
        },
        "scratch_tombstones_found_count": 0,
        "scratch_tombstones_inode_mismatch_count": 0,
        "scratch_tombstones_unverifiable_count": 0,
        "scratch_tombstones_would_remove_count": 0,
        "scratch_tombstones_removed_count": 0,
        "lsof_unavailable_processes": [],
        "scratch_kept_reasons": {},
        "deleted_count": 0,
        "deleted_allocated_bytes": 0,
    }
    by_id, children = _relationships(records)
    nonterminal_refs = _nonterminal_scratch_references(records)
    candidates: list[
        tuple[dict[str, Any], str, set[str], os.stat_result, int,
              dict[str, tuple[int, int, int, int, int]], int]
    ] = []
    now_timestamp = now.timestamp()
    now_ns = int(now.timestamp()) * 1_000_000_000 + now.microsecond * 1_000

    def keep(reason: str, *, item: dict[str, Any] | None = None) -> None:
        _count_reason(report["scratch_kept_reasons"], reason)
        if reason == "open_file" and item is not None:
            item["_scratch_open_file_reported"] = True

    def note_size(dispatch_id: str, size: int) -> None:
        if size > DISPATCH_SCRATCH_SIZE_WARNING_BYTES:
            report["scratch_size_warnings"][dispatch_id] = size

    def tombstone_owner_lineage(item: dict[str, Any]) -> tuple[set[str], bool]:
        owner_ids: set[str] = set()
        lineage_complete = True
        for owner_id in item.get("refs", set()):
            chain_ids = _resume_chain_ids(owner_id, by_id, children=children)
            if chain_ids is None:
                lineage_complete = False
            else:
                owner_ids.update(chain_ids)
        original_path = item.get("tombstone_original_path")
        if isinstance(original_path, Path) and original_path.name.endswith(".scratch"):
            owner_ids.add(original_path.name[:-len(".scratch")])
        item["tombstone_lineage_checked"] = True
        item["tombstone_lineage_incomplete"] = not lineage_complete
        return owner_ids, lineage_complete

    def scratch_census_eligibility(
        prepared_rows: list[tuple[Any, ...]],
        tombstone_items: list[dict[str, Any]] | None = None,
    ) -> dict[str, bool]:
        result: dict[str, bool] = {}

        def members_are_terminal(ids: set[str], member_records: dict[str, Any]) -> bool:
            return all(
                member in member_records
                and goalflight_ledger.terminal_state_for(
                    member_records[member].get("state"),
                    member_records[member].get("reason"),
                ) != "unknown"
                for member in ids
            )

        for row in prepared_rows:
            eligible = members_are_terminal(set(row[2]), row[8])
            result[os.path.abspath(row[3])] = eligible
            if len(row) > 11:
                result[os.path.abspath(row[11])] = eligible
        for item in tombstone_items or []:
            try:
                owner_ids, lineage_complete = tombstone_owner_lineage(item)
                eligible = (
                    bool(owner_ids) and lineage_complete
                    and members_are_terminal(owner_ids, by_id)
                )
                candidate_paths = (
                    item["path"], item["tombstone_original_path"],
                    item.get("tombstone_staging_path"),
                )
            except Exception as exc:
                exception_class = type(exc).__name__
                item["tombstone_unparseable_exception"] = exception_class
                item["tombstone_unparseable_reported"] = True
                keep(f"tombstone_unparseable:{exception_class}")
                eligible = False
                candidate_paths = (
                    item.get("path"), item.get("tombstone_original_path"),
                    item.get("tombstone_staging_path"),
                )
            for candidate_path in candidate_paths:
                if candidate_path is not None:
                    result[os.path.abspath(candidate_path)] = eligible
        return result

    tombstone_census: dict[str, tuple[bool, str]] = {}
    tombstone_census_started: float | None = None
    tombstone_census_failed = False
    aged_tombstones: list[dict[str, Any]] = []
    if delete and perform_delete and artifact_deletion_allowed:
        tombstone_paths: list[Path] = []
        for item in artifacts.values():
            if item.get("kind") != "scratch_tombstone":
                continue
            root_info = item.get("tombstone_root")
            expected_inode = item.get("tombstone_expected_inode")
            created_ns = item.get("tombstone_created_ns")
            if item.get("tombstone_provenance_unverifiable"):
                continue
            owner_ids, lineage_complete = tombstone_owner_lineage(item)
            if not lineage_complete:
                continue
            hold_reason = _cleanup_hold_reason(
                item["tombstone_original_path"], owner_ids, scratch_only=True,
            )
            if hold_reason:
                keep(hold_reason)
                continue
            if (
                isinstance(root_info, os.stat_result)
                and isinstance(expected_inode, int)
                and root_info.st_ino == expected_inode
                and isinstance(created_ns, int)
                and now_ns - created_ns > 10 * 60 * 1_000_000_000
            ):
                aged_tombstones.append(item)
                staging_path = item.get("tombstone_staging_path")
                if staging_path is None and not item.get("tombstone_legacy_format"):
                    continue
                tombstone_paths.extend((
                    item["path"], item["tombstone_original_path"],
                ))
                if staging_path is not None:
                    tombstone_paths.append(staging_path)
        if tombstone_paths:
            # A reaping name does not prove its restore succeeded; census it before
            # the age-based sweep so a failed restore cannot be deleted as cleared.
            tombstone_census_started = time.monotonic()
            tombstone_census = _measure_scratch_step(
                report["scratch_step_timings"], "census_refresh",
                lambda: _legacy_scratch_process_snapshot(
                    tombstone_paths, deadline=deadline,
                    unavailable_processes=report["lsof_unavailable_processes"],
                    eligible_for_platform_eperm=scratch_census_eligibility(
                        [], tombstone_items=aged_tombstones,
                    ),
                ),
            )
            tombstone_census_failed = (
                time.monotonic() - tombstone_census_started
                > _DISPATCH_SCRATCH_LSOF_MAX_AGE_SECONDS
            )

    for key, item in artifacts.items():
        if deadline is not None and time.monotonic() >= deadline:
            break
        if item.get("scratch_staging_restored"):
            keep("staging_recovered")
            continue
        if item.get("kind") == "scratch_tombstone":
            report["scratch_tombstones_found_count"] += 1
            should_remove_tombstone = False
            root_info = item.get("tombstone_root")
            try:
                unparseable_exception = item.get("tombstone_unparseable_exception")
                if unparseable_exception:
                    report["scratch_tombstones_unverifiable_count"] += 1
                    if not item.get("tombstone_unparseable_reported"):
                        keep(f"tombstone_unparseable:{unparseable_exception}")
                    item["tombstone_unparseable_reported"] = True
                    continue
                if not isinstance(root_info, os.stat_result):
                    report["scratch_tombstones_unverifiable_count"] += 1
                    keep("tombstone_provenance_unverifiable")
                    continue
                expected_inode = item.get("tombstone_expected_inode")
                created_ns = item.get("tombstone_created_ns")
                if (
                    item.get("tombstone_provenance_unverifiable")
                    or not isinstance(expected_inode, int)
                    or not isinstance(created_ns, int)
                ):
                    report["scratch_tombstones_unverifiable_count"] += 1
                    keep("tombstone_provenance_unverifiable")
                    continue
                if root_info.st_ino != expected_inode:
                    report["scratch_tombstones_inode_mismatch_count"] += 1
                    keep("tombstone_inode_mismatch")
                    continue
                _dispatch_scratch_tombstone_created_at(created_ns)
                if now_ns - created_ns <= 10 * 60 * 1_000_000_000:
                    continue
                if not item.get("tombstone_lineage_checked"):
                    tombstone_owner_lineage(item)
                if item.get("tombstone_lineage_incomplete"):
                    keep("tombstone_lineage_incomplete")
                    continue
                owner_ids, _lineage_complete = tombstone_owner_lineage(item)
                hold_reason = _cleanup_hold_reason(
                    item["tombstone_original_path"], owner_ids,
                    scratch_only=True,
                )
                if hold_reason:
                    keep(hold_reason)
                    continue
                report["scratch_tombstones_would_remove_count"] += 1
                if not (delete and perform_delete and artifact_deletion_allowed):
                    continue
                staging_path = item.get("tombstone_staging_path")
                if staging_path is None and not item.get("tombstone_legacy_format"):
                    keep("tombstone_staging_name_unknown")
                    continue
                if (
                    tombstone_census_started is None or tombstone_census_failed
                    or time.monotonic() - tombstone_census_started
                    > _DISPATCH_SCRATCH_LSOF_MAX_AGE_SECONDS
                ):
                    keep("lsof_timeout")
                    continue
                census_paths = [item["path"], item["tombstone_original_path"]]
                if staging_path is not None:
                    census_paths.append(staging_path)
                for census_path in census_paths:
                    clear, reason = tombstone_census.get(
                        os.path.abspath(census_path), (False, "lsof_error"),
                    )
                    if not clear:
                        keep(
                            "open_file" if reason == "lsof_hit" else reason,
                            item=item,
                        )
                        break
                else:
                    should_remove_tombstone = True
            except Exception as exc:
                report["scratch_tombstones_unverifiable_count"] += 1
                if not item.get("tombstone_unparseable_reported"):
                    keep(f"tombstone_unparseable:{type(exc).__name__}")
                item["tombstone_unparseable_reported"] = True
                continue
            if should_remove_tombstone:
                tombstone_hold_reason = ""

                def before_tombstone_recovery() -> bool:
                    nonlocal tombstone_hold_reason
                    owner_ids, _lineage_complete = tombstone_owner_lineage(item)
                    tombstone_hold_reason = _cleanup_hold_reason(
                        item["tombstone_original_path"], owner_ids,
                        scratch_only=True,
                    )
                    return not tombstone_hold_reason

                removed = _measure_scratch_step(
                    report["scratch_step_timings"], "removal",
                    lambda: _remove_dispatch_scratch(
                        item["path"], dispatch_dir, root_info, already_tombstoned=True,
                        deadline=deadline, before_delete=before_tombstone_recovery,
                    ),
                )
                if removed:
                    report["scratch_tombstones_removed_count"] += 1
                elif tombstone_hold_reason:
                    keep(tombstone_hold_reason)
                elif _deadline_reached(deadline):
                    keep("sweep_deadline")
            continue
        if item.get("kind") not in {"scratch", "record_scratch"}:
            continue
        record_scratch = item.get("kind") == "record_scratch"
        if item.get("candidate_unparseable_exception"):
            if not item.get("candidate_unparseable_reported"):
                keep(
                    "candidate_unparseable:"
                    f"{item['candidate_unparseable_exception']}"
                )
            item["candidate_unparseable_reported"] = True
            continue
        item["dispatch_gc_class"] = "skipped_unknown"
        path = item["path"]
        refs = item["refs"]
        dispatch_id = next(iter(refs)) if len(refs) == 1 else path.name[:-len(".scratch")]
        if item.get("dispatch_gc_reason") in {
            "known_dispatch_id_collision", "dispatch_id_roster_unavailable",
        }:
            keep(str(item["dispatch_gc_reason"]))
            continue
        if not records_complete:
            keep("ledger_unreadable")
            continue
        if len(refs) == 1 and dispatch_id not in by_id:
            expected_name = f"{goalflight_compat.safe_dispatch_filename(dispatch_id)}.json"
            try:
                (ledger_dir / expected_name).lstat()
            except FileNotFoundError:
                keep("missing_record")
            except OSError:
                keep("ledger_unreadable")
            else:
                keep("ledger_unreadable")
            continue
        try:
            root_info = path.lstat()
        except OSError:
            keep("unreadable")
            continue
        if stat_module.S_ISLNK(root_info.st_mode) or not stat_module.S_ISDIR(root_info.st_mode):
            item["dispatch_gc_class"] = "skipped_unsafe"
            keep("not_a_real_directory")
            continue
        lineage, ended_at, reason = _cheap_scratch_candidate(
            item, by_id=by_id, nonterminal_refs=nonterminal_refs,
            now=now,
            scratch_days=1 if record_scratch else scratch_days,
            children=children,
            strictly_older_than=record_scratch,
        )
        if reason is not None:
            if reason == "inside_minimum_age":
                item["dispatch_gc_class"] = "skipped_recent"
            keep(reason)
            continue
        assert lineage is not None and ended_at is not None
        hold_reason = _cleanup_hold_reason(path, lineage, scratch_only=True)
        if hold_reason:
            keep(hold_reason)
            continue
        chain_ends = [
            ended for member in lineage
            if (ended := _parse_ended_at(by_id[member])) is not None
        ]
        earliest_end = min(chain_ends) if chain_ends else None
        possible_unreadable_child = False
        for created_at in (unreadable_record_times or {}).values():
            # Resume children are written after their parent ends, so a malformed
            # row old enough to predate this chain cannot be its child. Unknown
            # creation time remains unsafe because it cannot be ordered here.
            if (
                created_at is None
                or earliest_end is None
                or created_at >= earliest_end.timestamp()
            ):
                possible_unreadable_child = True
                break
        if possible_unreadable_child:
            keep("possible_unreadable_child")
            continue
        names = {
            f"{goalflight_compat.safe_dispatch_filename(member)}.json"
            for member in lineage
        }
        signatures = {
            name: record_signatures[name]
            for name in names
            if record_signatures is not None and name in record_signatures
        }
        if len(signatures) != len(names):
            keep("ledger_unreadable")
            continue
        signature_reason = _measure_scratch_step(
            report["scratch_step_timings"], "ledger_signature_reads",
            lambda: _relevant_record_signatures_unchanged(
                ledger_dir, signatures, deadline=deadline,
            ),
            count=len(signatures),
        )
        if signature_reason is not None:
            keep(signature_reason)
            continue
        if ledger_mtime_ns is None:
            keep("ledger_unreadable")
            continue
        candidates.append((
            item, dispatch_id, lineage, root_info, ended_at,
            signatures, ledger_mtime_ns,
        ))

    state_dir = goalflight_ledger.state_dir()
    cursor_path = state_dir / "dispatch-scratch-retention.cursor"
    size_cache_path = state_dir / "dispatch-scratch-retention.sizes.json"
    try:
        cursor = cursor_path.read_text(encoding="utf-8").strip()
    except (OSError, UnicodeError, ValueError):
        cursor = ""
    candidates_by_name = {row[0]["path"].name: row for row in candidates}
    size_cache: dict[str, dict[str, int | float]] = {}
    try:
        cached_data = json.loads(size_cache_path.read_text(encoding="utf-8"))
        cached_sizes = cached_data.get("sizes", {}) if cached_data.get("version") == 1 else {}
        if isinstance(cached_sizes, dict):
            for name, entry in cached_sizes.items():
                row = candidates_by_name.get(name)
                if not isinstance(entry, dict) or row is None:
                    continue
                root = row[3]
                try:
                    size = entry["allocated_bytes"]
                    measured_at = entry["measured_at"]
                    root_dev = entry["root_dev"]
                    root_inode = entry["root_inode"]
                    root_mtime_ns = entry["root_mtime_ns"]
                    if (
                        isinstance(size, bool) or not isinstance(size, int) or size < 0
                        or isinstance(measured_at, bool) or not isinstance(measured_at, (int, float))
                        or (root_dev, root_inode, root_mtime_ns)
                        != (root.st_dev, root.st_ino, root.st_mtime_ns)
                    ):
                        continue
                except (KeyError, TypeError, ValueError):
                    continue
                size_cache[name] = {
                    "allocated_bytes": size, "measured_at": measured_at,
                    "root_dev": root_dev, "root_inode": root_inode,
                    "root_mtime_ns": root_mtime_ns,
                }
    except (OSError, UnicodeError, ValueError, AttributeError):
        pass

    def persist_size_cache() -> None:
        current_sizes = {}
        for name, row in candidates_by_name.items():
            entry = size_cache.get(name)
            if entry is None:
                continue
            try:
                root = row[0]["path"].lstat()
            except OSError:
                continue
            if (root.st_dev, root.st_ino, root.st_mtime_ns) != (
                entry["root_dev"], entry["root_inode"], entry["root_mtime_ns"],
            ):
                continue
            current_sizes[name] = entry
        try:
            temporary_cache = size_cache_path.with_name(size_cache_path.name + ".tmp")
            temporary_cache.write_text(
                json.dumps({"version": 1, "sizes": current_sizes}, sort_keys=True) + "\n",
                encoding="utf-8",
            )
            os.replace(temporary_cache, size_cache_path)
        except OSError:
            pass

    report["scratch_eligible_count"] = len(candidates)
    if not candidates:
        persist_size_cache()
        report["scratch_elapsed_seconds"] = time.monotonic() - started
        return report

    if not preserve_order:
        candidates.sort(key=lambda row: (
            size_cache.get(row[0]["path"].name) is None,
            -int(size_cache[row[0]["path"].name]["allocated_bytes"])
            if row[0]["path"].name in size_cache else 0,
            row[4], os.fspath(row[0]["path"]),
        ))
    if not preserve_order and cursor and cursor in candidates_by_name:
        cursor_index = next(
            index for index, row in enumerate(candidates)
            if row[0]["path"].name == cursor
        )
        # Rotate the full size-ranked list so progress reaches every size group.
        candidates = candidates[cursor_index + 1:] + candidates[:cursor_index + 1]
    stopped = False
    last_decided: str | None = None

    evidence_generation = 0
    lock_snapshot_started_by_path: dict[str, float] = {}
    held_paths_by_path: dict[str, set[str]] = {}

    def refresh_batch_evidence(
        signature_maps: list[dict[str, tuple[int, int, int, int, int]]],
    ) -> tuple[dict[str, Any] | None, str]:
        nonlocal evidence_generation
        expected_names = set().union(*(set(signatures) for signatures in signature_maps))
        identity_records_by_name = {
            f"{goalflight_compat.safe_dispatch_filename(str(record['dispatch_id']))}.json": record
            for record in records
        }
        identity_records = [
            identity_records_by_name[name]
            for name in expected_names if name in identity_records_by_name
        ]
        if len(identity_records) != len(expected_names):
            return None, "ledger_unreadable"

        def capture() -> tuple[dict[str, Any] | None, str]:
            return _capture_scratch_batch_evidence(
                ledger_dir, expected_names=expected_names,
                baseline_names=record_names or set(), identity_records=identity_records,
                identity_probe=identity_probe,
                deadline=deadline, scratch_step_timings=report["scratch_step_timings"],
            )

        evidence, reason = _measure_scratch_step(
            report["scratch_step_timings"], "batch_evidence_refresh", capture,
        )
        if evidence is not None and time.monotonic() - evidence["captured_at"] > _DISPATCH_SCRATCH_LSOF_MAX_AGE_SECONDS:
            evidence, reason = _measure_scratch_step(
                report["scratch_step_timings"], "batch_evidence_refresh", capture,
            )
            if evidence is not None and time.monotonic() - evidence["captured_at"] > _DISPATCH_SCRATCH_LSOF_MAX_AGE_SECONDS:
                return None, "identity_probe_timeout"
        if evidence is not None:
            evidence_generation += 1
            evidence["generation"] = evidence_generation
        return evidence, reason

    for batch_start in range(0, len(candidates), _DISPATCH_SCRATCH_DELETE_BATCH_SIZE):
        batch = candidates[batch_start:batch_start + _DISPATCH_SCRATCH_DELETE_BATCH_SIZE]
        record_scratch_batch = bool(batch) and all(
            row[0].get("kind") == "record_scratch" for row in batch
        )
        prepared = []
        outstanding_locks = []
        batch_evidence: dict[str, Any] | None = None

        removal_attempts: set[str] = set()

        def report_staging_restore_failure(
            item: dict[str, Any], staged: Path, _destination: Path,
        ) -> None:
            if item.get("scratch_staging_restore_reported"):
                return
            item["scratch_staging_restore_conflict"] = os.fspath(staged)
            item["scratch_staging_restore_reported"] = True
            report.setdefault("_scratch_staging_restore_conflicts", []).append(
                os.fspath(staged)
            )

        def restore_staged(row: tuple[Any, ...]) -> None:
            if len(row) <= 11:
                return
            item, original, staged = row[0], row[3], row[11]
            if (
                os.path.abspath(staged) in removal_attempts
                or not os.path.lexists(staged)
                or item.get("scratch_staging_restore_reported")
            ):
                return
            try:
                if os.path.lexists(original):
                    raise FileExistsError(os.fspath(original))
                # The Darwin-only helper fails closed elsewhere; keep and report.
                import goalflight_worktree_gc

                goalflight_worktree_gc._rename_exclusive(staged, original)
            except (ImportError, OSError):
                report_staging_restore_failure(item, staged, original)

        try:
            for candidate_index, (
                item, dispatch_id, ids, initial_root, _ended_at,
                relevant_signatures, snapshot_mtime_ns,
            ) in enumerate(batch):
                if deadline is not None and time.monotonic() >= deadline:
                    keep("sweep_deadline")
                    stopped = True
                    break
                report["scratch_decided_count"] += 1
                last_decided = item["path"].name
                acquired = _measure_scratch_step(
                    report["scratch_step_timings"], "locks",
                    lambda: _lock_users(ids, locks, set()),
                )
                if acquired is None:
                    keep("resume_lock_busy")
                    continue
                lock_fds, _held_paths = acquired
                try:
                    path = item["path"]
                    parent_fd = child_fd = None
                    try:
                        parent_fd, name = _open_dispatch_parent(path, dispatch_dir)
                        root_info = os.stat(name, dir_fd=parent_fd, follow_symlinks=False)
                        if stat_module.S_ISLNK(root_info.st_mode) or not stat_module.S_ISDIR(root_info.st_mode):
                            keep("not_a_real_directory")
                            continue
                        if (root_info.st_dev, root_info.st_ino) != (initial_root.st_dev, initial_root.st_ino):
                            keep("changed_before_delete")
                            continue
                        child_fd = os.open(name, _directory_open_flags(), dir_fd=parent_fd)
                        opened = os.fstat(child_fd)
                        if (opened.st_dev, opened.st_ino) != (root_info.st_dev, root_info.st_ino):
                            keep("changed_before_delete")
                            continue
                        newest_mtime: list[float] = []
                        allocated_bytes: list[int] = []
                        safe, reason = _measure_scratch_step(
                            report["scratch_step_timings"], "tree_walk",
                            lambda: _directory_tree_safe(
                                child_fd, newest_mtime=newest_mtime,
                                allocated_bytes=allocated_bytes, deadline=deadline,
                                max_entries=DISPATCH_SCRATCH_WALK_MAX_ENTRIES,
                            ),
                        )
                        if not safe:
                            item["dispatch_gc_class"] = "skipped_unsafe"
                            keep(reason)
                            continue
                        inside_minimum_age = (
                            not newest_mtime
                            or now_timestamp - newest_mtime[0]
                            < minimum_idle.total_seconds()
                        )
                        if inside_minimum_age:
                            item["dispatch_gc_class"] = "skipped_recent"
                            if not record_scratch:
                                keep("inside_minimum_age")
                                continue
                        size = allocated_bytes[0] if allocated_bytes else 0
                        size_cache[path.name] = {
                            "allocated_bytes": size,
                            "measured_at": time.time(),
                            "root_dev": opened.st_dev,
                            "root_inode": opened.st_ino,
                            "root_mtime_ns": opened.st_mtime_ns,
                        }
                        item["bytes"] = size
                        item["budgeted"] = True
                        report["scratch_eligible_bytes"] += size
                        note_size(dispatch_id, size)
                        if size > DISPATCH_SCRATCH_SIZE_WARNING_BYTES:
                            report["scratch_size_warnings"][dispatch_id] = size
                        final_root = opened
                    except (OSError, RuntimeError, ValueError) as exc:
                        item["dispatch_gc_class"] = "skipped_unsafe"
                        keep(f"path_unreadable:{type(exc).__name__}")
                        continue
                    finally:
                        if child_fd is not None:
                            os.close(child_fd)
                        if parent_fd is not None:
                            os.close(parent_fd)

                    if (
                        batch_evidence is None
                        or time.monotonic() - batch_evidence["captured_at"]
                        > _DISPATCH_SCRATCH_LSOF_MAX_AGE_SECONDS
                    ):
                        batch_evidence, reason = refresh_batch_evidence([
                            row[5] for row in batch[candidate_index:]
                        ])
                        if batch_evidence is None:
                            keep(reason)
                            continue

                    verified, reason, final_by_id = _dispatch_delete_liveness(
                        ids, {dispatch_id}, by_id, ledger_dir=ledger_dir,
                        record_names=record_names, record_signatures=relevant_signatures,
                        ledger_mtime_ns=snapshot_mtime_ns, signature_scope=True,
                        baseline_children=children,
                        identity_probe=batch_evidence["identity_probe"],
                        batch_evidence=batch_evidence, deadline=deadline,
                        check_group=False,
                        scratch_step_timings=report["scratch_step_timings"],
                    )
                    if not verified:
                        item["dispatch_gc_reason"] = reason
                        if reason in {"worker_process_group_alive", "live_worker"}:
                            item["dispatch_gc_class"] = "skipped_live"
                        keep(reason)
                        continue
                    if _resume_chain_ids(dispatch_id, final_by_id, children=children) != ids:
                        keep("eligibility_changed")
                        continue
                    if _scratch_chain_unharvested(ids, final_by_id):
                        keep("unharvested_work")
                        continue
                    final_gc_age_ready = _scratch_gc_age_ready(
                        ids, final_by_id, now=now,
                        minimum_age=dt.timedelta(
                            days=1 if record_scratch else scratch_days,
                        ),
                        fallback_mtime=(
                            newest_mtime[0] if newest_mtime else None
                        ),
                        strictly_older_than=record_scratch,
                    )
                    item["dispatch_gc_class"] = (
                        "would_remove" if final_gc_age_ready else "skipped_recent"
                    )
                    if final_gc_age_ready and not record_scratch:
                        report["scratch_would_delete_count"] += 1
                        report["scratch_would_delete_bytes"] += size
                    if not (
                        delete and artifact_deletion_allowed
                        and (perform_delete or record_scratch)
                        and final_gc_age_ready
                    ):
                        continue
                    if final_root.st_uid != os.getuid() or final_root.st_mode & 0o077:
                        keep("scratch_permissions_unverifiable")
                        continue
                    if record_scratch and not final_root.st_mode & stat_module.S_IWUSR:
                        keep("scratch_delete_failed")
                        continue
                    lock_snapshot, lock_snapshot_started = _resume_lock_path_snapshot(
                        final_by_id, ids, deadline=deadline,
                    )
                    if lock_snapshot is None or lock_snapshot_started is None:
                        keep("resume_lock_snapshot_timeout")
                        continue
                    fresh_locks = _lock_users(ids, lock_snapshot, _held_paths)
                    if fresh_locks is None:
                        keep("resume_lock_busy")
                        continue
                    more_lock_fds, _held_paths = fresh_locks
                    lock_fds.extend(more_lock_fds)
                    path_key = os.path.abspath(path)
                    lock_snapshot_started_by_path[path_key] = lock_snapshot_started
                    held_paths_by_path[path_key] = _held_paths
                    prepared.append((
                        item, dispatch_id, ids, path, final_root, size,
                        relevant_signatures, snapshot_mtime_ns, final_by_id,
                        batch_evidence["generation"], lock_fds,
                    ))
                    outstanding_locks.append(lock_fds)
                    lock_fds = None
                finally:
                    if lock_fds is not None:
                        _release_locks(lock_fds)

            batch_census_failed = False
            if (
                prepared and delete and artifact_deletion_allowed
                and (perform_delete or record_scratch_batch)
            ):
                staged_prepared = []
                for row in prepared:
                    item, ids, path, final_root = row[0], row[2], row[3], row[4]
                    parent_fd = None
                    staged_name = None
                    try:
                        if _deadline_reached(deadline):
                            keep("sweep_deadline")
                            stopped = True
                            break
                        parent_fd, name = _open_dispatch_parent(path, dispatch_dir)
                        current = os.stat(
                            name, dir_fd=parent_fd, follow_symlinks=False,
                        )
                        if (
                            stat_module.S_ISLNK(current.st_mode)
                            or not stat_module.S_ISDIR(current.st_mode)
                            or (current.st_dev, current.st_ino)
                            != (final_root.st_dev, final_root.st_ino)
                            or current.st_uid != os.getuid()
                            or current.st_mode & 0o077
                        ):
                            item["dispatch_gc_class"] = "skipped_unsafe"
                            keep("changed_before_delete")
                            continue
                        staged_name = (
                            f".scratch-staging-{current.st_ino}-{time.time_ns()}-"
                            f"{os.getpid()}-{time.monotonic_ns()}"
                            f"--{name}"
                        )
                        try:
                            os.stat(
                                staged_name, dir_fd=parent_fd,
                                follow_symlinks=False,
                            )
                        except FileNotFoundError:
                            pass
                        else:
                            item["dispatch_gc_class"] = "skipped_unsafe"
                            keep("changed_before_delete")
                            continue
                        hold_reason = _cleanup_hold_reason(
                            path, ids, scratch_only=True,
                        )
                        if hold_reason:
                            item["dispatch_gc_class"] = "skipped_unknown"
                            keep(hold_reason)
                            continue
                        os.rename(
                            name, staged_name,
                            src_dir_fd=parent_fd, dst_dir_fd=parent_fd,
                        )
                        renamed = os.stat(
                            staged_name, dir_fd=parent_fd,
                            follow_symlinks=False,
                        )
                        if (renamed.st_dev, renamed.st_ino) != (
                            current.st_dev, current.st_ino,
                        ):
                            restore_staged((*row, dispatch_dir / staged_name))
                            item["dispatch_gc_class"] = "skipped_unsafe"
                            keep("changed_before_delete")
                            continue
                        staged_prepared.append((*row, dispatch_dir / staged_name))
                    except (OSError, RuntimeError, ValueError):
                        if parent_fd is not None and staged_name is not None:
                            try:
                                os.stat(
                                    staged_name, dir_fd=parent_fd,
                                    follow_symlinks=False,
                                )
                            except OSError:
                                pass
                            else:
                                restore_staged((*row, dispatch_dir / staged_name))
                        item["dispatch_gc_class"] = "skipped_unsafe"
                        keep("changed_before_delete")
                    finally:
                        if parent_fd is not None:
                            os.close(parent_fd)
                prepared = staged_prepared

            if (
                prepared and delete and artifact_deletion_allowed
                and (perform_delete or record_scratch_batch)
            ):
                # One uid-wide census follows the batch's eligibility checks.
                # Match both spellings because open-file providers can retain
                # the original path after the stage rename.
                # Age starts before collection, with a 20 s bound.
                # Residual risk is a process opening a scratch dir idle 6+ h
                # within 20 s, already made improbable by terminal, resume-lock,
                # and idle guards.
                census_started = time.monotonic()
                batch_snapshot = _measure_scratch_step(
                    report["scratch_step_timings"], "census_refresh",
                    lambda: _legacy_scratch_process_snapshot(
                        [path for row in prepared for path in (row[3], row[11])],
                        deadline=deadline,
                        unavailable_processes=report["lsof_unavailable_processes"],
                        eligible_for_platform_eperm=scratch_census_eligibility(prepared),
                    ),
                )
                batch_census_failed = (
                    time.monotonic() - census_started
                    > _DISPATCH_SCRATCH_LSOF_MAX_AGE_SECONDS
                )

            def census_clear_for(original: Path, staged: Path) -> tuple[bool, str]:
                for census_path in (original, staged):
                    clear, reason = batch_snapshot.get(
                        os.path.abspath(census_path), (False, "lsof_error"),
                    )
                    if not clear:
                        return False, reason
                return True, ""

            for prepared_index, (
                item, dispatch_id, ids, path, final_root, size,
                relevant_signatures, snapshot_mtime_ns, final_by_id,
                validated_generation, lock_fds, quarantine,
            ) in enumerate(prepared):
                record_scratch = item.get("kind") == "record_scratch"
                try:
                    if deadline is not None and time.monotonic() >= deadline:
                        keep("sweep_deadline")
                        stopped = True
                        break
                    if delete and (perform_delete or record_scratch) and artifact_deletion_allowed:
                        if (
                            not batch_census_failed
                            and time.monotonic() - census_started
                            > _DISPATCH_SCRATCH_LSOF_MAX_AGE_SECONDS
                        ):
                            remaining_rows = prepared[prepared_index:]
                            census_started = time.monotonic()
                            refreshed_snapshot = _measure_scratch_step(
                                report["scratch_step_timings"], "census_refresh",
                                lambda: _legacy_scratch_process_snapshot(
                                    [
                                        candidate_path
                                        for row in remaining_rows
                                        for candidate_path in (row[3], row[11])
                                    ],
                                    deadline=deadline,
                                    unavailable_processes=report[
                                        "lsof_unavailable_processes"
                                    ],
                                    eligible_for_platform_eperm=(
                                        scratch_census_eligibility(remaining_rows)
                                    ),
                                ),
                            )
                            if _deadline_reached(deadline):
                                keep("sweep_deadline")
                                stopped = True
                                break
                            if (
                                time.monotonic() - census_started
                                > _DISPATCH_SCRATCH_LSOF_MAX_AGE_SECONDS
                            ):
                                batch_census_failed = True
                            else:
                                for row in remaining_rows:
                                    for refreshed_path in (row[3], row[11]):
                                        refreshed_key = os.path.abspath(refreshed_path)
                                        batch_snapshot[refreshed_key] = refreshed_snapshot.get(
                                            refreshed_key, (False, "lsof_error"),
                                        )
                        if batch_census_failed:
                            keep("lsof_timeout")
                            continue
                        clear, reason = census_clear_for(path, quarantine)
                        if not clear:
                            keep(
                                "open_file" if reason == "lsof_hit" else reason,
                                item=item,
                            )
                            continue
                    try:
                        current_ledger_mtime_ns = ledger_dir.stat().st_mtime_ns
                    except OSError:
                        keep("ledger_unreadable")
                        continue
                    ledger_changed = (
                        batch_evidence is None
                        or current_ledger_mtime_ns != batch_evidence["ledger_mtime_ns"]
                    )
                    evidence_stale = (
                        batch_evidence is None
                        or time.monotonic() - batch_evidence["captured_at"]
                        > _DISPATCH_SCRATCH_LSOF_MAX_AGE_SECONDS
                    )
                    if ledger_changed:
                        signature_reason = _measure_scratch_step(
                            report["scratch_step_timings"], "ledger_signature_reads",
                            lambda: _relevant_record_signatures_unchanged(
                                ledger_dir, relevant_signatures, deadline=deadline,
                            ),
                            count=len(relevant_signatures),
                        )
                        if signature_reason is not None:
                            keep(signature_reason)
                            continue
                    if ledger_changed or evidence_stale:
                        batch_evidence, evidence_reason = refresh_batch_evidence([
                            row[6] for row in prepared[prepared_index:]
                        ])
                        if batch_evidence is None:
                            keep(evidence_reason)
                            continue
                    if validated_generation != batch_evidence["generation"]:
                        verified, reason, final_by_id = _dispatch_delete_liveness(
                            ids, {dispatch_id}, by_id, ledger_dir=ledger_dir,
                            record_names=record_names, record_signatures=relevant_signatures,
                            ledger_mtime_ns=snapshot_mtime_ns, signature_scope=True,
                            baseline_children=children,
                            identity_probe=batch_evidence["identity_probe"],
                            batch_evidence=batch_evidence, deadline=deadline,
                            check_group=False,
                            scratch_step_timings=report["scratch_step_timings"],
                        )
                        if not verified:
                            keep(reason)
                            continue
                        if _resume_chain_ids(dispatch_id, final_by_id, children=children) != ids:
                            keep("eligibility_changed")
                            continue
                        validated_generation = batch_evidence["generation"]
                    if _scratch_chain_unharvested(ids, final_by_id):
                        keep("unharvested_work")
                        continue
                    evidence_signature_reason = _measure_scratch_step(
                        report["scratch_step_timings"], "ledger_signature_reads",
                        lambda: _relevant_record_signatures_unchanged(
                            ledger_dir, batch_evidence["new_signatures"], deadline=deadline,
                        ),
                        count=len(batch_evidence["new_signatures"]),
                    )
                    if evidence_signature_reason is not None:
                        keep(evidence_signature_reason)
                        continue
                    if (
                        time.monotonic() - census_started
                        > _DISPATCH_SCRATCH_LSOF_MAX_AGE_SECONDS
                    ):
                        keep("lsof_timeout")
                        continue
                    signature_reason = _measure_scratch_step(
                        report["scratch_step_timings"], "ledger_signature_reads",
                        lambda: _relevant_record_signatures_unchanged(
                            ledger_dir, relevant_signatures, deadline=deadline,
                        ),
                        count=len(relevant_signatures),
                    )
                    if signature_reason is not None:
                        keep(signature_reason)
                        continue
                    try:
                        if ledger_dir.stat().st_mtime_ns != batch_evidence["ledger_mtime_ns"]:
                            keep("eligibility_changed")
                            continue
                    except OSError:
                        keep("ledger_unreadable")
                        continue
                    if deadline is not None and time.monotonic() >= deadline:
                        keep("sweep_deadline")
                        stopped = True
                        break
                    if os.path.lexists(path):
                        keep("changed_before_delete")
                        continue
                    path_key = os.path.abspath(path)
                    if time.monotonic() - lock_snapshot_started_by_path.get(
                        path_key, 0.0,
                    ) > _DISPATCH_SCRATCH_LSOF_MAX_AGE_SECONDS:
                        lock_snapshot, lock_snapshot_started = _resume_lock_path_snapshot(
                            final_by_id, ids, deadline=deadline,
                        )
                        if lock_snapshot is None or lock_snapshot_started is None:
                            keep("resume_lock_snapshot_timeout")
                            continue
                        fresh_locks = _lock_users(
                            ids, lock_snapshot, held_paths_by_path[path_key],
                        )
                        if fresh_locks is None:
                            keep("resume_lock_busy")
                            continue
                        more_lock_fds, held_paths_by_path[path_key] = fresh_locks
                        lock_fds.extend(more_lock_fds)
                        lock_snapshot_started_by_path[path_key] = lock_snapshot_started
                        signature_reason = _measure_scratch_step(
                            report["scratch_step_timings"], "ledger_signature_reads",
                            lambda: _relevant_record_signatures_unchanged(
                                ledger_dir, relevant_signatures, deadline=deadline,
                            ),
                            count=len(relevant_signatures),
                        )
                        if signature_reason is not None:
                            keep(signature_reason)
                            continue
                    if (
                        batch_evidence is None
                        or time.monotonic() - batch_evidence["captured_at"]
                        > _DISPATCH_SCRATCH_LSOF_MAX_AGE_SECONDS
                    ):
                        keep("identity_probe_timeout")
                        continue
                    lock_snapshot_started = lock_snapshot_started_by_path.get(
                        path_key,
                    )
                    if (
                        lock_snapshot_started is None
                        or time.monotonic() - lock_snapshot_started
                        > _DISPATCH_SCRATCH_LSOF_MAX_AGE_SECONDS
                    ):
                        keep("resume_lock_snapshot_timeout")
                        continue
                    def mark_identity_verified(tombstone: Path) -> None:
                        removal_attempts.add(os.path.abspath(quarantine))
                        item["interrupted_tombstone_path"] = tombstone

                    census_gate_reason: str | None = None
                    remove_error: OSError | None = None

                    def capture_record_scratch_remove_error(exc: OSError) -> None:
                        nonlocal remove_error
                        remove_error = exc

                    def census_fresh_at_promote() -> bool:
                        nonlocal census_gate_reason
                        if (
                            time.monotonic() - census_started
                            > _DISPATCH_SCRATCH_LSOF_MAX_AGE_SECONDS
                        ):
                            census_gate_reason = "census_stale_at_promote"
                            return False
                        return True

                    def scratch_hold_clear() -> bool:
                        nonlocal census_gate_reason
                        hold_reason = _cleanup_hold_reason(
                            path, ids, scratch_only=True,
                        )
                        if hold_reason:
                            census_gate_reason = hold_reason
                            return False
                        return True

                    def before_scratch_tombstone() -> bool:
                        return census_fresh_at_promote() and scratch_hold_clear()

                    def remove_staged() -> bool:
                        nonlocal census_gate_reason
                        return _remove_dispatch_scratch(
                            quarantine, dispatch_dir, final_root,
                            deadline=deadline, tombstone_for=path,
                            on_identity_verified=(
                                None if record_scratch else mark_identity_verified
                            ),
                            on_remove_error=(
                                capture_record_scratch_remove_error
                                if record_scratch else None
                            ),
                            before_tombstone=before_scratch_tombstone,
                            before_delete=scratch_hold_clear,
                            on_restore_failed=lambda source, destination: (
                                report_staging_restore_failure(
                                    item, source, destination,
                                )
                            ),
                        )

                    if _measure_scratch_step(
                        report["scratch_step_timings"], "removal",
                        remove_staged,
                    ):
                        if not record_scratch:
                            report["scratch_deleted_count"] += 1
                            report["scratch_deleted_bytes"] += size
                        report["deleted_count"] += 1
                        report["deleted_allocated_bytes"] += size
                    else:
                        if record_scratch and remove_error is not None:
                            keep("scratch_delete_failed")
                            continue
                        if census_gate_reason is not None:
                            keep(census_gate_reason)
                            if census_gate_reason == "sweep_deadline":
                                stopped = True
                            continue
                        if _deadline_reached(deadline):
                            keep("sweep_deadline")
                            stopped = True
                            continue
                        item["dispatch_gc_class"] = "skipped_unsafe"
                        keep("changed_before_delete")
                finally:
                    restore_staged((
                        item, dispatch_id, ids, path, final_root, size,
                        relevant_signatures, snapshot_mtime_ns, final_by_id,
                        validated_generation, lock_fds, quarantine,
                    ))
                    _release_locks(lock_fds)
                    outstanding_locks.remove(lock_fds)
        finally:
            for row in prepared:
                restore_staged(row)
            for lock_fds in outstanding_locks:
                _release_locks(lock_fds)
        if stopped:
            break
    if last_decided is not None:
        try:
            temporary_cursor = cursor_path.with_name(cursor_path.name + ".tmp")
            temporary_cursor.write_text(last_decided + "\n", encoding="utf-8")
            os.replace(temporary_cursor, cursor_path)
        except OSError:
            pass
    persist_size_cache()
    report["scratch_elapsed_seconds"] = time.monotonic() - started
    return report

def _run_dispatch_scratch_phase(
    *, dispatch_dir: Path, ledger_dir: Path, now: dt.datetime,
    identity_probe: IdentityProbe, delete: bool,
    apply_staging_recovery: bool = False,
    records: list[dict[str, Any]] | None = None,
    records_complete: bool | None = None,
    record_names: set[str] | None = None,
    record_signatures: dict[str, tuple[int, int, int, int, int]] | None = None,
    unreadable_record_times: dict[str, float | None] | None = None,
    ledger_mtime_ns: int | None = None,
    scratch_days: int = DISPATCH_GC_SCRATCH_DAYS,
    deadline: float | None = None,
) -> tuple[dict[str, dict[str, Any]], dict[str, Any]]:
    dispatch_dir = _canonical_dispatch_dir(dispatch_dir)
    if records is None or not records_complete:
        try:
            ledger_mtime_ns = ledger_dir.stat().st_mtime_ns
            record_names = {
                name for name in os.listdir(ledger_dir) if name.endswith(".json")
            }
            record_signatures = _capture_record_signature_map(
                ledger_dir, record_names, deadline=deadline,
            )
            if record_signatures is None:
                raise OSError("ledger signature scan deadline")
            unreadable_record_times = {}
            records = _records_from_directory(
                ledger_dir, record_names=record_names,
                unreadable_record_times=unreadable_record_times,
                deadline=deadline,
            )
            if deadline is not None and time.monotonic() >= deadline:
                raise OSError("ledger inventory deadline")
            records_complete = _records_complete_for_names(records, record_names)
        except OSError:
            records = []
            record_names = None
            records_complete = False
    else:
        records_complete = bool(records_complete)
    if records_complete:
        records_complete = (
            record_names is not None
            and _records_complete_for_names(records, record_names)
        )
    by_id, _children = _relationships(records)
    (
        restored_staging_paths, staging_restore_conflicts,
        staging_would_restore_paths,
    ) = (
        _recover_dispatch_scratch_staging(
            dispatch_dir, by_id, deadline=deadline,
            apply=apply_staging_recovery,
        )
    )
    walked_files = [0]
    scan_deadline = deadline
    if deadline is not None:
        remaining = max(0.0, deadline - time.monotonic())
        scan_deadline = deadline - min(
            _DISPATCH_SCRATCH_IDENTITY_PROBE_TIMEOUT_SECONDS, remaining / 2,
        )
    artifacts, census_complete = _scan_dispatch_scratch_artifacts(
        by_id, dispatch_dir=dispatch_dir, walked_files=walked_files,
        deadline=scan_deadline,
    )
    for item in artifacts.values():
        if os.path.abspath(item["path"]) in restored_staging_paths:
            item["scratch_staging_restored"] = True
    import goalflight_dispatch

    locks = {}
    for dispatch_id, record in by_id.items():
        if _deadline_reached(deadline):
            break
        try:
            locks[dispatch_id] = goalflight_dispatch._resume_lock_path_info(
                record, dispatch_id,
            )
        except Exception:
            locks[dispatch_id] = (None, True)
    if delete:
        report = _run_dispatch_scratch_retention(
            artifacts, locks, records,
            records_complete=bool(records_complete), ledger_dir=ledger_dir,
            dispatch_dir=dispatch_dir, now=now, identity_probe=identity_probe,
            delete=False, artifact_deletion_allowed=False,
            ledger_mtime_ns=ledger_mtime_ns,
            record_names=record_names if records_complete else None,
            record_signatures=record_signatures if records_complete else None,
            unreadable_record_times=unreadable_record_times,
            scratch_days=scratch_days, deadline=deadline,
        )
    else:
        report = {
            "scratch_free_bytes": None,
            "scratch_free_floor_bytes": DISPATCH_SCRATCH_FREE_SPACE_FLOOR_BYTES,
            "scratch_low_space": None,
            "scratch_minimum_idle_seconds": DISPATCH_SCRATCH_MINIMUM_AGE.total_seconds(),
            "scratch_size_warning_bytes": DISPATCH_SCRATCH_SIZE_WARNING_BYTES,
            "scratch_size_warnings": {},
            "scratch_eligible_count": 0, "scratch_eligible_bytes": 0,
            "scratch_would_delete_count": 0, "scratch_would_delete_bytes": 0,
            "scratch_deleted_count": 0, "scratch_deleted_bytes": 0,
            "scratch_decided_count": 0, "scratch_elapsed_seconds": 0.0,
            "scratch_step_timings": {
                name: {"count": 0, "seconds": 0.0}
                for name in (
                    "census_refresh", "batch_evidence_refresh", "identity_snapshot",
                    "identity_checks", "ledger_signature_reads", "locks", "tree_walk",
                    "removal",
                )
            },
            "scratch_tombstones_found_count": 0,
            "scratch_tombstones_inode_mismatch_count": 0,
            "scratch_tombstones_unverifiable_count": 0,
            "scratch_tombstones_would_remove_count": 0,
            "scratch_tombstones_removed_count": 0,
            "lsof_unavailable_processes": [], "scratch_kept_reasons": {},
            "deleted_count": 0, "deleted_allocated_bytes": 0,
        }
    report["scratch_scan_bytes"] = sum(
        int(item.get("bytes") or 0) for item in artifacts.values()
    )
    report["scratch_staging_would_restore_paths"] = staging_would_restore_paths
    report["_scratch_staging_restore_conflicts"] = staging_restore_conflicts
    for _conflict in staging_restore_conflicts:
        _count_reason(report["scratch_kept_reasons"], "staging_restore_conflict")
    report["scratch_files_walked"] = walked_files[0]
    if not census_complete:
        _count_reason(report["scratch_kept_reasons"], "scratch_census_incomplete")
    elif not records_complete:
        _count_reason(report["scratch_kept_reasons"], "ledger_unreadable")
    report["scratch_census_complete"] = census_complete
    report["scratch_ledger_complete"] = bool(records_complete)
    artifacts = {
        key: item for key, item in artifacts.items()
        if item.get("kind") in {"scratch", "scratch_tombstone"}
        and os.path.lexists(item["path"])
    }
    return artifacts, report

def _run_dispatch_retention(
    *, homes_dir: Path, ledger_dir: Path, dispatch_dir: Path | None = None,
    pidfile_dir: Path | None = None, legacy_scratch_dir: Path | None = None,
    now: dt.datetime, identity_probe: IdentityProbe, delete: bool = True,
    timings: dict[str, Any] | None = None,
    dispatch_gc_apply: bool | None = None,
    scratch_days: int = DISPATCH_GC_SCRATCH_DAYS,
    tail_days: int = DISPATCH_GC_TAIL_DAYS,
    include_housekeeping: bool = False,
    final_checks: bool = False,
    homes_only: bool = False,
    scratch_phase: tuple[dict[str, dict[str, Any]], dict[str, Any]] | None = None,
    phase_slices: dict[str, float] | None = None,
    deadline: float | None = None,
    sweep_deadline: float | None = None,
    home_progress: Callable[[], None] | None = None,
) -> dict[str, Any]:
    if scratch_days < 0 or tail_days < 0:
        raise ValueError("retention days must be nonnegative")
    dispatch_gc_apply = delete if dispatch_gc_apply is None else dispatch_gc_apply
    started = time.monotonic()
    retention_deadline = deadline
    phase_timings: dict[str, float] = {}
    cpu_started = time.process_time()
    sweep_budget = max(0.0, deadline - started) if deadline is not None else None
    if phase_slices is not None and deadline is not None:
        inventory_deadline = deadline
        candidate_deadline = deadline
        artifact_delete_deadline = deadline
        home_deadline = deadline
    else:
        inventory_deadline = (
            started + sweep_budget * _RETENTION_INVENTORY_BUDGET_FRACTION
            if sweep_budget is not None else None
        )
        candidate_deadline = (
            started + sweep_budget * (
                _RETENTION_INVENTORY_BUDGET_FRACTION
                + _RETENTION_CODEX_HOME_BUDGET_FRACTION
                + _RETENTION_CANDIDATE_BUDGET_FRACTION
            ) if sweep_budget is not None else None
        )
        artifact_delete_deadline = (
            started + sweep_budget * (
                _RETENTION_INVENTORY_BUDGET_FRACTION
                + _RETENTION_CODEX_HOME_BUDGET_FRACTION
                + _RETENTION_CANDIDATE_BUDGET_FRACTION
                + _RETENTION_ARTIFACT_DELETE_BUDGET_FRACTION
            ) if sweep_budget is not None else None
        )
        home_deadline = (
            started + sweep_budget * (
                _RETENTION_INVENTORY_BUDGET_FRACTION
                + _RETENTION_CODEX_HOME_BUDGET_FRACTION
                + _RETENTION_CANDIDATE_BUDGET_FRACTION
                + _RETENTION_ARTIFACT_DELETE_BUDGET_FRACTION
                + _RETENTION_HOME_INVENTORY_BUDGET_FRACTION
                + _RETENTION_GROK_ARCHIVE_BUDGET_FRACTION
            ) if sweep_budget is not None else None
        )

    def phase_deadline_for(name: str, phase_started: float) -> float | None:
        if phase_slices is None or deadline is None:
            return None
        bounds = [bound for bound in (retention_deadline, sweep_deadline) if bound is not None]
        if name in phase_slices:
            bounds.append(phase_started + max(0.0, phase_slices[name]))
        return min(bounds) if bounds else None

    scheduled_slices = phase_slices is not None and deadline is not None
    maintenance_prep_deadline = (
        phase_deadline_for("ledger_setup", started)
        if scheduled_slices else inventory_deadline
    )
    walked_files = [0]
    dispatch_dir = dispatch_dir or goalflight_dispatch_paths.dispatch_base_dir()
    # Resolve the configured alias (for example /tmp on macOS) once, before
    # scanning. Later operations open this physical root component-by-component
    # with O_NOFOLLOW, so an ancestor swap cannot redirect deletion elsewhere.
    dispatch_dir = _canonical_dispatch_dir(dispatch_dir)
    pidfile_dir = pidfile_dir or goalflight_dispatch_paths.pidfile_dir()
    legacy_scratch_dir = legacy_scratch_dir or _legacy_claude_scratch_dir()
    try:
        ledger_mtime_before = ledger_dir.stat().st_mtime_ns
    except OSError:
        ledger_mtime_before = None
    try:
        ledger_snapshot_names: set[str] | None = set(os.listdir(ledger_dir))
    except OSError:
        ledger_snapshot_names = None
    if maintenance_prep_deadline is not None and time.monotonic() >= maintenance_prep_deadline:
        ledger_snapshot_names = None
    initial_record_names = {name for name in ledger_snapshot_names or () if name.endswith(".json")}
    initial_record_signatures: dict[str, tuple[int, int, int, int, int]] = {}
    for name in initial_record_names:
        cleanup_progress.advance()
        try:
            if (
                maintenance_prep_deadline is not None
                and time.monotonic() >= maintenance_prep_deadline
            ):
                raise TimeoutError("ledger signature scan deadline")
            info = (ledger_dir / name).lstat()
            initial_record_signatures[name] = (
                info.st_dev, info.st_ino, info.st_size,
                info.st_mtime_ns, info.st_ctime_ns,
            )
        except (OSError, TimeoutError):
            # A concurrent unrelated ledger update must not invalidate every
            # home's baseline. Missing relevant names are rejected per home.
            continue
    unreadable_record_times: dict[str, float | None] = {}
    records = _records_from_directory(
        ledger_dir,
        record_names=initial_record_names,
        unreadable_record_times=unreadable_record_times,
        deadline=maintenance_prep_deadline,
    )
    live_row_diagnostics = _diagnose_unloaded_live_rows(
        ledger_dir, initial_record_names, records, deadline=maintenance_prep_deadline,
    )
    # A complete snapshot means every name listed at the start was parsed (or
    # the inventory is incomplete). Directory mtime and signature changes are
    # normal under dispatch churn and do not invalidate those parsed rows.
    # New names are re-read under each item's deletion-time lock below; that
    # catches resume children of old terminal rows and extends their lineage.
    records_complete = (
        ledger_snapshot_names is not None
        and _records_complete_for_names(records, initial_record_names)
    )
    try:
        initial_ledger_mtime_ns = ledger_dir.stat().st_mtime_ns
    except OSError:
        initial_ledger_mtime_ns = None
    home_records_available = ledger_snapshot_names is not None and ledger_mtime_before is not None
    home_artifacts: dict[str, dict[str, Any]] = {}
    home_snapshot_errors: dict[str, str] = {}
    home_phase_deadline: float | None = None
    home_inventory_started = started
    by_id, home_children = _relationships(records)
    home_awake_age_by_home: dict[str, float | None] = {}
    home_awake_identity_by_home: dict[str, dict[str, int]] = {}
    home_inventory_elapsed = 0.0
    home_inventory_complete = True
    home_sizes: dict[str, int | None] = {}
    codex_home_reason_by_path: dict[str, str] = {}
    codex_home_tree_sizes: dict[str, int] = {}
    codex_home_maintenance = None
    dispatch_reconciliation: dict[str, Any] | None = None

    def run_codex_home_maintenance() -> None:
        nonlocal codex_home_maintenance, dispatch_reconciliation
        nonlocal records, records_complete, by_id, home_records_available
        nonlocal initial_record_signatures, ledger_mtime_before
        if not include_housekeeping or codex_home_maintenance is not None:
            return
        records, records_complete, dispatch_reconciliation = (
            _reconcile_codex_home_records(
                ledger_dir=ledger_dir, records=records,
                records_complete=records_complete, now=now, delete=delete,
            )
        )
        by_id, _children = _relationships(records)
        if delete and dispatch_reconciliation.get("closed"):
            for name in initial_record_names:
                try:
                    info = (ledger_dir / name).lstat()
                    initial_record_signatures[name] = (
                        info.st_dev, info.st_ino, info.st_size,
                        info.st_mtime_ns, info.st_ctime_ns,
                    )
                except OSError:
                    initial_record_signatures.pop(name, None)
            with contextlib.suppress(OSError):
                ledger_mtime_before = ledger_dir.stat().st_mtime_ns
            home_records_available = bool(
                records_complete and ledger_snapshot_names is not None
                and ledger_mtime_before is not None
            )
        if home_progress is not None:
            home_progress()
        maintenance_started = time.monotonic()
        maintenance_cpu_started = time.process_time()
        # The homes pass must finish its inventory and cleanup even when the
        # surrounding retention sweep has exhausted its time budget.
        maintenance_deadline = None
        codex_home_maintenance = _run_codex_home_maintenance(
            homes_dir=homes_dir, ledger_dir=ledger_dir, dispatch_dir=dispatch_dir,
            records=records, by_id=by_id, records_complete=home_records_available,
            now=now, identity_probe=identity_probe, delete=delete,
            final_checks=final_checks,
            home_sizes={key: item.get("bytes") for key, item in home_artifacts.items()},
            home_snapshot_errors=home_snapshot_errors,
            record_signatures=initial_record_signatures,
            record_names=initial_record_names,
            live_row_diagnostics=live_row_diagnostics,
            reason_by_path_out=codex_home_reason_by_path,
            tree_sizes_by_path_out=codex_home_tree_sizes,
            awake_age_by_home=home_awake_age_by_home,
            awake_age_identity_by_home=home_awake_identity_by_home,
            deadline=maintenance_deadline,
            cursor_path=(
                goalflight_ledger.state_dir() / "homes-retention-cursor.json"
                if homes_only and delete else None
            ),
            progress=home_progress,
        )
        codex_home_maintenance["dispatch_reconciliation"] = dispatch_reconciliation
        codex_home_maintenance["phase_timings"] = {
            **codex_home_maintenance.get("phase_timings", {}),
            "classification_and_census": time.monotonic() - maintenance_started,
        }
        codex_home_maintenance["phase_process_cpu_seconds"] = {
            **codex_home_maintenance.get("phase_process_cpu_seconds", {}),
            "classification_and_census": time.process_time() - maintenance_cpu_started,
        }
    if homes_only:
        run_codex_home_maintenance()
        return {
            "schema": SCHEMA, "mode": "delete" if delete else "dry-run",
            "codex_home_maintenance": codex_home_maintenance,
        }

    scratch_started = time.monotonic()
    if (
        scratch_phase is None and not scheduled_slices
        and (maintenance_prep_deadline is None or time.monotonic() < maintenance_prep_deadline)
    ):
        scratch_inventory_complete = records_complete
        scratch_phase = _run_dispatch_scratch_phase(
            dispatch_dir=dispatch_dir, ledger_dir=ledger_dir, now=now,
            identity_probe=identity_probe, delete=False,
            apply_staging_recovery=delete and dispatch_gc_apply,
            records=records, records_complete=(records_complete and scratch_inventory_complete),
            record_names=initial_record_names if scratch_inventory_complete else None,
            record_signatures=initial_record_signatures if scratch_inventory_complete else None,
            unreadable_record_times=unreadable_record_times,
            ledger_mtime_ns=ledger_mtime_before,
            scratch_days=scratch_days,
            deadline=maintenance_prep_deadline,
        )
    phase_timings["scratch_scan"] = time.monotonic() - scratch_started
    classification_started = time.monotonic()
    try:
        checkpoint_probe = _sweep_identity_snapshot_probe(
            records, identity_probe, deadline=maintenance_prep_deadline,
        )
    except subprocess.TimeoutExpired:
        def checkpoint_probe(_record: dict[str, Any]) -> tuple[bool, str]:
            return False, "identity_indeterminate"

        if scratch_phase is not None:
            scratch_reasons = scratch_phase[1]["scratch_kept_reasons"]
            scratch_reasons.setdefault("identity_probe_timeout", 1)
    import goalflight_dispatch

    resume_context = goalflight_dispatch._resume_validation_context(
        records, identity_probe=checkpoint_probe,
    )
    by_id, evaluations, children = _evaluate_records(
        records, now=now, probe=checkpoint_probe,
    )
    phase_timings["record_classification"] = time.monotonic() - classification_started
    phase_timings["ledger_and_setup"] = time.monotonic() - started
    housekeeping: dict[str, Any] = {}
    # Complete home reclamation before the broader artifact census can consume
    # its budget. Apply streams removals within this existing first home phase.
    if delete:
        run_codex_home_maintenance()
    if scheduled_slices and scratch_phase is None:
        scratch_started = time.monotonic()
        scratch_phase = _run_dispatch_scratch_phase(
            dispatch_dir=dispatch_dir, ledger_dir=ledger_dir, now=now,
            identity_probe=identity_probe, delete=False,
            apply_staging_recovery=delete and dispatch_gc_apply,
            records=records, records_complete=records_complete,
            record_names=initial_record_names if records_complete else None,
            record_signatures=initial_record_signatures if records_complete else None,
            unreadable_record_times=unreadable_record_times,
            ledger_mtime_ns=ledger_mtime_before,
            scratch_days=scratch_days,
            deadline=phase_deadline_for("scratch_scan", scratch_started),
        )
        phase_timings["scratch_scan"] = time.monotonic() - scratch_started
    if scheduled_slices:
        records_complete = bool(
            records_complete
            and scratch_phase is not None
            and scratch_phase[1].get("scratch_ledger_complete")
        )
    scratch_census_complete = bool(
        scratch_phase is not None and scratch_phase[1].get("scratch_census_complete")
    )
    # A partial scratch inventory only means the sweep may have missed some
    # candidates. Each discovered scratch is revalidated under its own lock,
    # identity, tree, and open-file gates before removal.
    scratch_deletion_allowed = records_complete
    scratch_retention = scratch_phase[1] if scratch_phase is not None else {
        "scratch_eligible_count": 0, "scratch_eligible_bytes": 0,
        "scratch_would_delete_count": 0, "scratch_would_delete_bytes": 0,
        "scratch_deleted_count": 0, "scratch_deleted_bytes": 0,
        "scratch_census_complete": False, "scratch_kept_reasons": {},
        "_scratch_staging_restore_conflicts": [],
    }

    def run_scratch_retention(retention_deadline: float | None) -> None:
        nonlocal scratch_retention
        scratch_retention_started = time.monotonic()
        if scratch_phase is not None and scratch_deletion_allowed:
            prior_staging_conflicts = list(
                scratch_retention.get("_scratch_staging_restore_conflicts", []),
            )
            prior_staging_would_restore = list(
                scratch_retention.get("scratch_staging_would_restore_paths", []),
            )
            import goalflight_dispatch
            scratch_locks = {}
            for dispatch_id, record in by_id.items():
                if _deadline_reached(retention_deadline):
                    break
                try:
                    scratch_locks[dispatch_id] = goalflight_dispatch._resume_lock_path_info(
                        record, dispatch_id,
                    )
                except Exception:
                    scratch_locks[dispatch_id] = (None, True)
            for item in scratch_phase[0].values():
                item.pop("_scratch_open_file_reported", None)
            scratch_retention = _run_dispatch_scratch_retention(
                scratch_phase[0], scratch_locks, records,
                records_complete=records_complete, ledger_dir=ledger_dir,
                dispatch_dir=dispatch_dir, now=now, identity_probe=identity_probe,
                delete=dispatch_gc_apply, perform_delete=False,
                artifact_deletion_allowed=scratch_deletion_allowed,
                ledger_mtime_ns=initial_ledger_mtime_ns,
                record_names=initial_record_names,
                record_signatures=initial_record_signatures,
                unreadable_record_times=unreadable_record_times,
                scratch_days=scratch_days, deadline=retention_deadline,
            )
            if prior_staging_conflicts:
                scratch_retention["_scratch_staging_restore_conflicts"] = (
                    prior_staging_conflicts
                )
                for _conflict in prior_staging_conflicts:
                    _count_reason(
                        scratch_retention["scratch_kept_reasons"],
                        "staging_restore_conflict",
                    )
            if prior_staging_would_restore:
                scratch_retention["scratch_staging_would_restore_paths"] = (
                    prior_staging_would_restore
                )
        phase_timings["scratch_retention"] = (
            time.monotonic() - scratch_retention_started
        )

    record_scratch_candidates: dict[str, tuple[Path, set[str]]] = {}
    record_scratch_paths: dict[str, tuple[Path, set[str]]] = {}
    scratch_roster_unavailable = 0
    known_dispatch_names: set[str] = set()
    if records_complete:
        for dispatch_id, evaluation in evaluations.items():
            if not evaluation.get("eligible") or _candidate(
                {dispatch_id}, by_id, evaluations, children,
            ) is None:
                continue
            path = dispatch_dir / (
                f"{goalflight_dispatch_paths.safe_dispatch_filename(dispatch_id)}.scratch"
            )
            if not _is_real_dispatch_scratch(path, dispatch_dir):
                continue
            key = os.path.abspath(path)
            if (
                scratch_phase is not None
                and (
                    scratch_phase[0].get(key, {}).get("scratch_staging_restored")
                    or any(
                        Path(conflict).name.endswith(f"--{path.name}")
                        for conflict in scratch_phase[1].get(
                            "_scratch_staging_restore_conflicts", [],
                        )
                    )
                )
            ):
                continue
            record_scratch_candidates.setdefault(key, (path, set()))[1].add(
                dispatch_id,
            )
    if record_scratch_candidates:
        try:
            known_dispatch_names = _known_dispatch_names(
                ledger_dir, ledger_snapshot_names,
            )
        except Exception:
            scratch_roster_unavailable = len(record_scratch_candidates)
        else:
            record_scratch_paths = {
                key: (path, dispatch_ids)
                for key, (path, dispatch_ids) in record_scratch_candidates.items()
                if path.name not in known_dispatch_names
            }
    if scratch_phase is not None:
        for item in scratch_phase[0].values():
            if item["path"].name in known_dispatch_names:
                item["dispatch_gc_class"] = "skipped_unsafe"
                item["dispatch_gc_reason"] = "known_dispatch_id_collision"
                item["deletable"] = False
        if scratch_roster_unavailable:
            for key in record_scratch_candidates:
                item = scratch_phase[0].get(key)
                if item is not None:
                    item["dispatch_gc_class"] = "skipped_unknown"
                    item["dispatch_gc_reason"] = "dispatch_id_roster_unavailable"
                    item["deletable"] = False
        if delete:
            for key in record_scratch_paths:
                scratch_phase[0].pop(key, None)

    if scheduled_slices:
        scratch_retention_started = time.monotonic()
        run_scratch_retention(
            phase_deadline_for("scratch_retention", scratch_retention_started),
        )
    artifact_scan_status: dict[str, bool] = {}
    artifact_scan_started = time.monotonic()
    deadline = (
        phase_deadline_for("artifact_scan", artifact_scan_started)
        if scheduled_slices else inventory_deadline
    )
    artifacts, locks = _scan_dispatch_artifacts(
        by_id, homes_dir=homes_dir, dispatch_dir=dispatch_dir, pidfile_dir=pidfile_dir,
        walked_files=walked_files, skip_scratch=scratch_phase is not None,
        premeasured_homes={},
        deadline=deadline, scan_status=artifact_scan_status,
    )
    phase_timings["artifact_scan"] = time.monotonic() - artifact_scan_started
    def prepare_home_phase() -> float:
        nonlocal home_inventory_elapsed, home_phase_deadline, housekeeping
        nonlocal home_inventory_started, home_deadline
        nonlocal home_inventory_complete
        home_phase_started = time.monotonic()
        home_inventory_started = time.monotonic()
        # Home inventory feeds the cleanup pass; truncating it at a sweep
        # deadline would leave homes unexamined and prevent a complete pass.
        home_phase_deadline = None
        phase_deadline = home_phase_deadline
        home_inventory_elapsed = 0.0
        if phase_deadline is None or home_inventory_started < phase_deadline:
            if homes_dir.is_dir() and not homes_dir.is_symlink():
                homes = []
                try:
                    for path in homes_dir.iterdir():
                        if _deadline_reached(phase_deadline):
                            home_inventory_complete = False
                            break
                        if not path.name.startswith(".") or path.name.startswith(".reaping-"):
                            homes.append(path)
                except OSError:
                    homes = []
                    home_inventory_complete = False
                home_age_entries: list[tuple[float, str, Path]] = []
                for path in homes:
                    if _deadline_reached(phase_deadline):
                        home_inventory_complete = False
                        break
                    try:
                        mtime = path.lstat().st_mtime
                    except OSError:
                        mtime = float("inf")
                    home_age_entries.append((mtime, os.fspath(path), path))

                home_age_entries.sort(key=lambda entry: entry[:2])
                homes = [entry[2] for entry in home_age_entries]
                for home in homes:
                    if _deadline_reached(phase_deadline):
                        home_inventory_complete = False
                        break
                    key = os.path.abspath(home)
                    try:
                        info = home.lstat()
                        try:
                            os.fsencode(home.name).decode("utf-8", errors="strict")
                        except UnicodeDecodeError:
                            if stat_module.S_ISDIR(info.st_mode) and not stat_module.S_ISLNK(info.st_mode):
                                snapshot = _tree_snapshot(
                                    home, deadline=phase_deadline,
                                    max_entries=DISPATCH_SCRATCH_WALK_MAX_ENTRIES,
                                )
                                size = snapshot["allocated_bytes"]
                            else:
                                size = _allocated_inode_bytes(info, set())
                            home_artifacts[key] = {
                                "path": home, "kind": "home", "refs": {home.name},
                                "bytes": size, "deletable": False, "budgeted": True,
                            }
                            home_snapshot_errors[key] = "non_utf8_home_name"
                            continue
                        cheap_reason = None
                        own_record_name = (
                            f"{goalflight_compat.safe_dispatch_filename(home.name)}.json"
                        )
                        if not home_records_available:
                            cheap_reason = "ledger_unreadable"
                        elif own_record_name in initial_record_names and home.name not in by_id:
                            cheap_reason = (
                                "ledger_unreadable" if own_record_name in initial_record_signatures
                                else "eligibility_changed"
                            )
                        elif _canonical_home_id(home.name) in by_id and not _codex_home_state_is_finished(
                            by_id[_canonical_home_id(home.name)].get("state"),
                        ):
                            cheap_reason = "non_terminal"
                        elif _canonical_home_id(home.name) in by_id and (
                            (ended_at := _parse_ended_at(by_id[_canonical_home_id(home.name)])) is None
                        ):
                            cheap_reason = "inside_minimum_age"
                        elif (
                            _canonical_home_id(home.name) not in by_id
                            and not stat_module.S_ISLNK(info.st_mode)
                            and now.timestamp() - info.st_mtime < dt.timedelta(days=7).total_seconds()
                        ):
                            cheap_reason = "missing_record"
                        if cheap_reason is not None:
                            if stat_module.S_ISDIR(info.st_mode) and not stat_module.S_ISLNK(info.st_mode):
                                snapshot = _tree_snapshot(
                                    home, deadline=phase_deadline,
                                    max_entries=DISPATCH_SCRATCH_WALK_MAX_ENTRIES,
                                )
                                size = snapshot["allocated_bytes"]
                            else:
                                size = _allocated_inode_bytes(info, set())
                            home_artifacts[key] = {
                                "path": home, "kind": "home", "refs": {home.name},
                                "bytes": size,
                                "deletable": stat_module.S_ISDIR(info.st_mode),
                                "budgeted": True,
                            }
                            if cheap_reason != "missing_record":
                                home_snapshot_errors[key] = cheap_reason
                        elif stat_module.S_ISLNK(info.st_mode):
                            size = _allocated_inode_bytes(info, set())
                            target = _codex_home_target(home)
                            if target is None:
                                raise OSError("home symlink target is outside the owned roots")
                            home_artifacts[key] = {
                                "path": home, "kind": "home", "refs": {home.name},
                                "bytes": size, "deletable": True, "budgeted": True,
                            }
                        elif stat_module.S_ISDIR(info.st_mode):
                            snapshot = _tree_snapshot(
                                home, deadline=phase_deadline,
                                max_entries=DISPATCH_SCRATCH_WALK_MAX_ENTRIES,
                            )
                            home_artifacts[key] = {
                                "path": home, "kind": "home", "refs": {home.name},
                                "bytes": snapshot["allocated_bytes"],
                                "deletable": True, "budgeted": True,
                            }
                        else:
                            size = _allocated_inode_bytes(info, set())
                            home_artifacts[key] = {
                                "path": home, "kind": "home", "refs": {home.name},
                                "bytes": size, "deletable": False, "budgeted": True,
                            }
                            home_snapshot_errors[key] = "not_a_real_directory"
                    except TimeoutError:
                        home_artifacts[key] = {
                            "path": home, "kind": "home", "refs": {home.name},
                            "bytes": None, "deletable": False, "budgeted": True,
                        }
                        home_snapshot_errors[key] = "sweep_deadline"
                    except _TreeWalkLimitExceeded as exc:
                        home_artifacts[key] = {
                            "path": home, "kind": "home", "refs": {home.name},
                            "bytes": None, "deletable": False, "budgeted": True,
                            "walk_error": exc.reason,
                        }
                        home_snapshot_errors[key] = exc.reason
                    except OSError:
                        home_artifacts[key] = {
                            "path": home, "kind": "home", "refs": {home.name},
                            "bytes": None, "deletable": False, "budgeted": True,
                        }
                        home_snapshot_errors[key] = "unreadable"
            home_inventory_elapsed = time.monotonic() - home_inventory_started
        else:
            home_inventory_complete = False
        phase_timings["home_inventory"] = home_inventory_elapsed
        if include_housekeeping and (
            home_deadline is None or time.monotonic() < home_deadline
        ):
            housekeeping_started = time.monotonic()
            if scheduled_slices:
                home_deadline = phase_deadline_for("grok_archive", housekeeping_started)
            state_root = Path.home() / ".goal-flight"
            grok_orphan_archive = _run_grok_orphan_archive(
                ledger_dir=ledger_dir, now=now, delete=delete,
                accounts_dir=state_root / "accounts",
                archive_root=state_root / "archive" / "grok-sessions",
                deadline=home_deadline,
            )
            housekeeping = {"grok_orphan_archive": grok_orphan_archive}
            phase_timings["grok_archive"] = time.monotonic() - housekeeping_started
        return home_phase_started

    candidate_selection_started = time.monotonic()
    deadline = (
        phase_deadline_for("candidate_selection", candidate_selection_started)
        if scheduled_slices else candidate_deadline
    )
    if scratch_phase is not None:
        artifacts.update(scratch_phase[0])
    for key, (path, dispatch_ids) in record_scratch_candidates.items():
        existing = artifacts.get(key)
        if scratch_roster_unavailable:
            if existing is not None and existing.get("kind") == "scratch":
                existing["dispatch_gc_class"] = "skipped_unknown"
                existing["dispatch_gc_reason"] = "dispatch_id_roster_unavailable"
                existing["deletable"] = False
            continue
        if path.name in known_dispatch_names:
            if existing is not None and existing.get("kind") == "scratch":
                existing["dispatch_gc_class"] = "skipped_unsafe"
                existing["dispatch_gc_reason"] = "known_dispatch_id_collision"
                existing["deletable"] = False
            continue
        if key not in record_scratch_paths:
            continue
        if existing is not None and existing.get("kind") == "scratch":
            if not delete:
                continue
            existing["kind"] = "record_scratch"
            existing["budgeted"] = False
            existing["refs"] = set(existing["refs"]) | dispatch_ids
            continue
        scanned: dict[str, dict[str, Any]] = {}
        _add_artifact(
            scanned, path, "record_scratch", dispatch_ids,
            walked_files=walked_files, deadline=deadline,
        )
        item = scanned.get(key)
        if item is not None:
            item["budgeted"] = False
            artifacts[key] = item
    legacy_elapsed = 0.0
    legacy_cpu_elapsed = 0.0
    legacy_started = time.monotonic()
    legacy_cpu_started = time.process_time()
    if _deadline_reached(deadline):
        legacy_artifacts, legacy_kept_reasons = {}, {"sweep_deadline": 1}
    else:
        legacy_artifacts, legacy_kept_reasons = _scan_legacy_scratch(
            legacy_scratch_dir, by_id, evaluations, children,
            _unknown_record_names(initial_record_names, records), walked_files=walked_files,
            deadline=deadline,
        )
    legacy_elapsed += time.monotonic() - legacy_started
    legacy_cpu_elapsed += time.process_time() - legacy_cpu_started
    artifacts.update(legacy_artifacts)
    if not scheduled_slices:
        records_complete = bool(
            records_complete
            and scratch_phase is not None
            and scratch_phase[1].get("scratch_ledger_complete")
        )
        scratch_census_complete = bool(
            scratch_phase is not None and scratch_phase[1].get("scratch_census_complete")
        )
        scratch_deletion_allowed = records_complete
        run_scratch_retention(deadline)
    artifact_deletion_allowed = (
        records_complete
        and artifact_scan_status.get("complete", True)
        and scratch_census_complete
    )
    artifact_scan_incomplete = not artifact_deletion_allowed
    if not records_complete:
        artifact_deletion_skip_reason = "dispatch ledger inventory was incomplete"
    elif not artifact_scan_status.get("complete", True):
        artifact_deletion_skip_reason = "dispatch artifact census was incomplete"
    elif not scratch_census_complete:
        artifact_deletion_skip_reason = "dispatch scratch census was incomplete"
    else:
        artifact_deletion_skip_reason = None
    budget_artifacts = {
        key: item for key, item in artifacts.items() if item.get("budgeted", True)
    }
    measurable = (
        not artifact_scan_incomplete
        and all(item["bytes"] is not None for item in budget_artifacts.values())
    )
    total = sum(item["bytes"] or 0 for item in budget_artifacts.values())
    candidates = []
    legacy_candidates = []
    dispatch_gc_candidates = []
    dispatch_gc_classes = {
        name: {"count": 0, "bytes": 0}
        for name in (
            "would_remove", "would_remove_resumable", "would_compress",
            "skipped_live", "skipped_unknown",
            "skipped_pinned", "skipped_resumable", "skipped_recent", "skipped_unsafe",
        )
    }
    dispatch_gc_process_snapshot = _dispatch_process_snapshot(records)
    # Historical rows with no tail or scratch cannot affect this pin decision
    # unless they are part of an artifact's lineage.
    pin_ids: set[str] = set()
    for item in artifacts.values():
        if item["kind"] in {"tail", "scratch"}:
            refs = item["refs"]
            pin_ids.update(_lineage_ids(refs, by_id, children) or refs)
    dispatch_gc_pins, dispatch_gc_pin_errors, dispatch_gc_unknown = _dispatch_gc_pins(
        dispatch_dir, [by_id[did] for did in sorted(pin_ids & by_id.keys())],
        deadline=deadline,
    )
    resumability_cache: dict[str, bool | None] = {}
    dispatch_gc_kept_reasons: dict[str, int] = {}
    dispatch_gc_live_reasons: dict[str, dict[str, Any]] = {}
    dispatch_gc_live_reason_examples: dict[str, set[str]] = {}
    dispatch_gc_mtime_fallbacks = 0
    for key, item in artifacts.items():
        if deadline is not None and time.monotonic() >= deadline:
            break
        try:
            if item.get("candidate_unparseable_exception"):
                if not item.get("candidate_unparseable_reported"):
                    _count_reason(
                        dispatch_gc_kept_reasons,
                        "candidate_unparseable:"
                        f"{item['candidate_unparseable_exception']}",
                    )
                    item["candidate_unparseable_reported"] = True
                continue
            if item["kind"] == "scratch_tombstone":
                if item.get("tombstone_unparseable_reported") or item.get(
                    "tombstone_lineage_incomplete",
                ):
                    continue
                if item.get("tombstone_unparseable_exception"):
                    _count_reason(
                        dispatch_gc_kept_reasons,
                        "tombstone_unparseable:"
                        f"{item['tombstone_unparseable_exception']}",
                    )
                    item["tombstone_unparseable_reported"] = True
                    continue
                created_ns = item.get("tombstone_created_ns")
                if isinstance(created_ns, int):
                    ended_at = _dispatch_scratch_tombstone_created_at(created_ns)
                    dispatch_gc_candidates.append((ended_at, key, set()))
                continue
            if item["kind"] == "scratch":
                class_name = item.get("dispatch_gc_class", "skipped_unknown")
                summary = dispatch_gc_classes[class_name]
                summary["count"] += 1
                summary["bytes"] += int(item["bytes"] or 0)
                if item.get("dispatch_gc_mtime_fallback"):
                    dispatch_gc_mtime_fallbacks += 1
                if class_name == "skipped_live":
                    reason = item.get("dispatch_gc_reason", "worker_process_group_alive")
                    live_summary = dispatch_gc_live_reasons.setdefault(
                        reason, {"count": 0, "bytes": 0},
                    )
                    live_summary["count"] += 1
                    live_summary["bytes"] += int(item["bytes"] or 0)
                    dispatch_gc_live_reason_examples.setdefault(reason, set()).update(
                        item["refs"]
                    )
                if class_name == "would_remove":
                    ids = _lineage_ids(item["refs"], by_id, children)
                    if ids:
                        ended_values = [
                            _parse_ended_at(by_id[dispatch_id]) for dispatch_id in ids
                        ]
                        fallback = item.get("dispatch_gc_fallback_mtime")
                        if fallback is None and any(value is None for value in ended_values):
                            with contextlib.suppress(OSError):
                                fallback = item["path"].lstat().st_mtime
                        if fallback is not None or all(value is not None for value in ended_values):
                            ended_at = max(
                                value or dt.datetime.fromtimestamp(
                                    fallback, tz=dt.timezone.utc,
                                )
                                for value in ended_values
                            )
                            dispatch_gc_candidates.append((ended_at, key, ids))
                continue
            hold_ids = _lineage_ids(item["refs"], by_id, children)
            if hold_ids is None and item["kind"] != "home":
                dispatch_gc_pin_errors.append(f"{item['path']}: missing lineage")
            hold_reason = _cleanup_hold_reason(
                item["path"],
                hold_ids if hold_ids is not None else item["refs"],
                match_path_name=item["kind"] == "home",
            )
            if hold_reason:
                if item["kind"] == "legacy_scratch":
                    _count_reason(legacy_kept_reasons, hold_reason)
                else:
                    _count_reason(dispatch_gc_kept_reasons, hold_reason)
                    if item["kind"] == "record_scratch":
                        _count_reason(
                            scratch_retention["scratch_kept_reasons"], hold_reason,
                        )
                if item["kind"] == "tail":
                    summary = dispatch_gc_classes["skipped_unknown"]
                    summary["count"] += 1
                    summary["bytes"] += int(item["bytes"] or 0)
                continue
            if item["kind"] == "tail":
                threshold = dt.timedelta(days=tail_days)
                if item["bytes"] is not None:
                    class_name, reason, candidate, age_source = _dispatch_gc_decision(
                        item["path"], item["refs"],
                        by_id=by_id, evaluations=evaluations, children=children,
                        pins=dispatch_gc_pins,
                        unknown_dispatch_ids=dispatch_gc_unknown,
                        dispatch_dir=dispatch_dir,
                        now=now, minimum_age=threshold,
                        resumability_cache=resumability_cache,
                        identity_probe=checkpoint_probe,
                        allow_published_archive=dispatch_gc_apply,
                        resume_context=resume_context,
                        process_snapshot=dispatch_gc_process_snapshot,
                    )
                else:
                    class_name, candidate, age_source = "skipped_unknown", None, None
                if age_source == "mtime":
                    dispatch_gc_mtime_fallbacks += 1
                summary = dispatch_gc_classes[class_name]
                summary["count"] += 1
                summary["bytes"] += int(item["bytes"] or 0)
                if class_name == "skipped_live":
                    live_summary = dispatch_gc_live_reasons.setdefault(
                        reason, {"count": 0, "bytes": 0},
                    )
                    live_summary["count"] += 1
                    live_summary["bytes"] += int(item["bytes"] or 0)
                    dispatch_gc_live_reason_examples.setdefault(reason, set()).update(
                        _lineage_ids(item["refs"], by_id, children)
                    )
                item["dispatch_gc_class"] = class_name
                if candidate is not None:
                    ended_at, ids = candidate[1], candidate[0]
                    dispatch_gc_candidates.append((ended_at, key, ids))
            if item["kind"] == "tail":
                continue
            if _tail_compression_pair_pending(item["path"]):
                _count_reason(
                    dispatch_gc_kept_reasons,
                    "unreconciled_tail_compression_pair",
                )
                continue
            candidate = _candidate(
                item["refs"], by_id, evaluations, children,
                minimum_age=_minimum_age_for_artifact(item["kind"]),
            )
            if candidate is not None and item["kind"] == "home":
                group_states = [
                    _scratch_process_group_alive(
                        by_id[dispatch_id], process_snapshot=dispatch_gc_process_snapshot,
                    )
                    for dispatch_id in candidate[0]
                    if by_id[dispatch_id].get("worker_pgid") not in (None, "")
                ]
                if any(state is True for state in group_states):
                    _count_reason(dispatch_gc_kept_reasons, "worker_process_group_alive")
                    continue
                if any(state is None for state in group_states):
                    _count_reason(dispatch_gc_kept_reasons, "process_group_liveness_indeterminate")
                    continue
            elif candidate is not None and item["kind"] == "record_scratch":
                group_states = [
                    _scratch_process_group_probe(
                        by_id[dispatch_id],
                        process_snapshot=dispatch_gc_process_snapshot,
                        require_producer_tokens=True,
                    )
                    for dispatch_id in candidate[0]
                    if by_id[dispatch_id].get("worker_pgid") not in (None, "")
                ]
                if any(state is True for state, _inactive in group_states):
                    _count_reason(dispatch_gc_kept_reasons, "worker_process_group_alive")
                    continue
                if any(
                    state is None and not inactive
                    for state, inactive in group_states
                ):
                    _count_reason(dispatch_gc_kept_reasons, "process_group_liveness_indeterminate")
                    continue
            if item["deletable"] and item["bytes"] is not None and candidate:
                ids, ended_at = candidate
                row = (ended_at, key, ids)
                if item["kind"] == "legacy_scratch":
                    legacy_candidates.append(row)
                else:
                    candidates.append(row)
        except Exception as exc:
            exception_class = type(exc).__name__
            if item.get("kind") == "scratch_tombstone":
                if not item.get("tombstone_unparseable_reported"):
                    _count_reason(
                        dispatch_gc_kept_reasons,
                        f"tombstone_unparseable:{exception_class}",
                    )
                    item["tombstone_unparseable_reported"] = True
            else:
                _count_reason(
                    dispatch_gc_kept_reasons,
                    f"candidate_unparseable:{exception_class}",
                )
    candidates.sort()
    legacy_candidates.sort()
    dispatch_gc_candidates.sort()
    phase_timings["candidate_selection"] = time.monotonic() - candidate_selection_started
    legacy_started = time.monotonic()
    legacy_cpu_started = time.process_time()
    legacy_lsof = (
        _legacy_scratch_process_snapshot(
            [artifacts[key]["path"] for _ended_at, key, _ids in legacy_candidates],
            deadline=deadline,
        )
        if legacy_candidates and not delete else {}
    )
    legacy_elapsed += time.monotonic() - legacy_started
    legacy_cpu_elapsed += time.process_time() - legacy_cpu_started
    phase_timings["legacy_open_census"] = time.monotonic() - legacy_started
    tail_candidates = [
        row for row in dispatch_gc_candidates
        if artifacts[row[1]]["kind"] == "tail"
    ]
    eligible_bytes = sum(
        int(artifacts[key]["bytes"] or 0)
        for _end, key, _ids in candidates
    )
    legacy_eligible_bytes = sum(
        int(artifacts[key]["bytes"] or 0)
        for _end, key, _ids in legacy_candidates
    )
    reasons: dict[str, int] = {}
    for evaluation in evaluations.values():
        if not evaluation["eligible"]:
            reason = evaluation["reason"]
            reasons[reason] = reasons.get(reason, 0) + 1
    for reason, count in dispatch_gc_kept_reasons.items():
        reasons[reason] = reasons.get(reason, 0) + count
    report = {
        "schema": SCHEMA, "mode": "dry-run" if not delete else "delete",
        "budget_bytes": DISPATCH_ARTIFACT_BUDGET_BYTES,
        "minimum_age_seconds": DISPATCH_ARTIFACT_MINIMUM_AGE.total_seconds(),
        "total_allocated_bytes": total, "budget_measurable": measurable,
        "eligible_count": len(candidates) + scratch_retention["scratch_eligible_count"],
        "eligible_allocated_bytes": eligible_bytes + scratch_retention["scratch_eligible_bytes"],
        "deleted_count": 0, "deleted_allocated_bytes": 0, "kept_reasons": reasons,
        "legacy_eligible_count": len(legacy_candidates),
        "legacy_eligible_bytes": legacy_eligible_bytes,
        "legacy_deleted_count": 0, "legacy_deleted_bytes": 0,
        "legacy_would_delete_count": 0, "legacy_would_delete_bytes": 0,
        "legacy_kept_reasons": legacy_kept_reasons, "files_walked": 0,
        "dispatch_gc": {
            "mode": "apply" if dispatch_gc_apply else "dry-run",
            "scratch_days": scratch_days,
            "tail_days": tail_days,
            "pin_file": str(dispatch_dir / DISPATCH_GC_PIN_FILE),
            "pin_strategy": "explicit dispatch id list plus keep refs in artifact lineage repositories; Git errors keep affected artifacts",
            "classes": dispatch_gc_classes,
            "skipped_live_by_reason": {
                reason: {
                    **summary,
                    "example_dispatch_ids": sorted(
                        dispatch_gc_live_reason_examples.get(reason, set())
                    )[:20],
                }
                for reason, summary in sorted(dispatch_gc_live_reasons.items())
            },
            "mtime_fallback_count": dispatch_gc_mtime_fallbacks,
            "would_compress_count": len(tail_candidates),
            "would_compress_bytes": sum(
                int(artifacts[key]["bytes"] or 0) for _end, key, _ids in tail_candidates
            ),
            "removed_count": 0,
            "compressed_count": 0,
            "compressed_bytes": 0,
            "errors": list(dispatch_gc_pin_errors),
        },
    }
    if scratch_roster_unavailable:
        report["kept_reasons"]["dispatch_id_roster_unavailable"] = (
            report["kept_reasons"].get("dispatch_id_roster_unavailable", 0)
            + scratch_roster_unavailable
        )
    report["size_partial_homes"] = sorted(
        os.fspath(item["path"])
        for item in budget_artifacts.values()
        if item.get("size_partial")
    )
    if scratch_phase is not None:
        report["dispatch_gc"]["removed_count"] += scratch_retention["scratch_deleted_count"]
    staging_conflicts = scratch_retention.pop(
        "_scratch_staging_restore_conflicts", [],
    )
    report["dispatch_gc"]["errors"].extend(
        f"scratch staging kept at {path}; restore was blocked"
        for path in staging_conflicts
    )
    report.update(scratch_retention)

    def account_home_candidates() -> None:
        home_count = 0
        home_bytes = 0
        for item in home_artifacts.values():
            candidate = _candidate(
                item["refs"], by_id, evaluations, children,
                minimum_age=_minimum_age_for_artifact("home"),
            )
            if candidate is None or not item["deletable"] or item["bytes"] is None:
                continue
            group_states = [
                _scratch_process_group_alive(
                    by_id[dispatch_id], process_snapshot=dispatch_gc_process_snapshot,
                )
                for dispatch_id in candidate[0]
                if by_id[dispatch_id].get("worker_pgid") not in (None, "")
            ]
            if any(state is True for state in group_states):
                _count_reason(report["kept_reasons"], "worker_process_group_alive")
                continue
            if any(state is None for state in group_states):
                _count_reason(report["kept_reasons"], "process_group_liveness_indeterminate")
                continue
            home_count += 1
            home_bytes += int(item["bytes"])
            if not include_housekeeping:
                _count_reason(report["kept_reasons"], "home_report_only")
        report["eligible_count"] += home_count
        report["eligible_allocated_bytes"] += home_bytes

    if not delete:
        home_inventory_started = prepare_home_phase()
        artifacts.update(home_artifacts)
        report.update(housekeeping)
        home_sizes = {
            key: item.get("bytes") for key, item in home_artifacts.items()
        }
        home_known_bytes = sum(
            size for size in home_sizes.values() if isinstance(size, int) and size >= 0
        )
        total += home_known_bytes
        measurable = (
            measurable and home_inventory_complete
            and all(size is not None for size in home_sizes.values())
        )
        report.update(
            total_allocated_bytes=total, budget_measurable=measurable,
            budget_met=measurable and total <= DISPATCH_ARTIFACT_BUDGET_BYTES,
            size_partial_homes=sorted(
                os.fspath(item["path"]) for item in home_artifacts.values()
                if item.get("size_partial")
            ),
        )
        account_home_candidates()
        run_codex_home_maintenance()
        deadline = home_deadline
    if codex_home_maintenance is not None:
        # Inventory can stop at its deadline before every path has a
        # classification. Account for every remaining home explicitly so the
        # report's histogram stays a complete partition of the home root.
        try:
            for home in homes_dir.iterdir():
                if not home.name.startswith("."):
                    codex_home_reason_by_path.setdefault(
                        os.path.abspath(home), "sweep_deadline",
                    )
        except OSError:
            pass
        histogram: dict[str, dict[str, int | float]] = {}
        measured_sizes = {**codex_home_tree_sizes, **home_sizes}
        for path, reason in codex_home_reason_by_path.items():
            entry = histogram.setdefault(
                reason,
                {"count": 0, "allocated_bytes": 0, "allocated_gib": 0.0, "size_unknown_count": 0},
            )
            entry["count"] += 1
            size = measured_sizes.get(path)
            if isinstance(size, int) and size >= 0:
                entry["allocated_bytes"] += size
            else:
                entry["size_unknown_count"] += 1
        for entry in histogram.values():
            entry["allocated_gib"] = round(
                int(entry["allocated_bytes"]) / (1024 ** 3), 3,
            )
        codex_home_maintenance["home_count"] = len(codex_home_reason_by_path)
        codex_home_maintenance["reason_histogram"] = histogram
        report["codex_home_maintenance"] = codex_home_maintenance
        if deadline is not None and time.monotonic() >= deadline:
            report["deadline_skipped"] = [
                *report.get("deadline_skipped", []), "remaining Codex home candidates",
            ]

    if not measurable:
        report["budget_error"] = (
            "some artifact sizes could not be measured; all otherwise-eligible "
            "dispatch artifacts are kept to avoid exceeding the retention budget"
        )
    elapsed = time.monotonic() - started
    phase_timings["codex_home_maintenance"] = (
        codex_home_maintenance.get("phase_timings", {}).get(
            "classification_and_census", 0.0,
        ) if codex_home_maintenance else 0.0
    )
    accounted = sum(phase_timings.values())
    phase_timings["other_retention"] = max(0.0, elapsed - accounted)
    phase_timings["total"] = elapsed
    report["phase_timings"] = phase_timings
    if not delete:
        for _ended_at, key, _ids in legacy_candidates:
            clear, reason = legacy_lsof[key]
            if clear:
                report["legacy_would_delete_count"] += 1
                report["legacy_would_delete_bytes"] += int(artifacts[key]["bytes"] or 0)
            else:
                _count_reason(legacy_kept_reasons, reason)
        if timings is not None:
            elapsed = time.monotonic() - started
            cpu_elapsed = time.process_time() - cpu_started
            timings["legacy_scratch"] = legacy_elapsed
            timings["dispatch_artifacts_scan"] = max(0.0, elapsed - legacy_elapsed)
            timings["deletion"] = 0.0
            cpu = timings.setdefault("cpu", {})
            cpu["legacy_scratch"] = legacy_cpu_elapsed
            cpu["dispatch_artifacts_scan"] = max(0.0, cpu_elapsed - legacy_cpu_elapsed)
            cpu["deletion"] = 0.0
            timings["total"] = elapsed
            cpu["total"] = cpu_elapsed
        report["files_walked"] = walked_files[0]
        return report
    scratch_disallowed_rows: list[tuple[dt.datetime, str, set[str]]] = []
    pending_dispatch_gc = dispatch_gc_candidates if dispatch_gc_apply else []
    if delete and not dispatch_gc_apply:
        for row in dispatch_gc_candidates:
            if artifacts[row[1]]["kind"] in {"scratch", "scratch_tombstone"}:
                _count_reason(report["kept_reasons"], "scratch_deletion_disallowed")
                scratch_disallowed_rows.append(row)
    pending = [
        *[row for row in candidates if artifacts[row[1]]["kind"] != "home"],
        *legacy_candidates,
        *pending_dispatch_gc,
    ]

    def deletion_order(row: tuple[dt.datetime, str, set[str]]) -> tuple[int, int, dt.datetime, str]:
        _ended_at, key, _ids = row
        item = artifacts[key]
        return (
            -int(item.get("bytes") or 0),
            0 if item["kind"] in {
                "scratch", "scratch_tombstone", "record_scratch",
            } else 1,
            _ended_at,
            os.fspath(item["path"]),
        )

    pending_heap = [(deletion_order(row), row) for row in pending]
    heapq.heapify(pending_heap)
    deletion_started = time.monotonic()
    deletion_cpu_started = time.process_time()
    deletion_deadline = (
        phase_deadline_for("deletion", deletion_started)
        if scheduled_slices else artifact_delete_deadline
    )
    deadline = deletion_deadline
    deleted_count = report["deleted_count"]
    deleted_bytes = report["deleted_allocated_bytes"]
    scratch_deleted_count = report["scratch_deleted_count"]
    scratch_deleted_bytes = report["scratch_deleted_bytes"]
    legacy_deleted_count = legacy_deleted_bytes = 0
    deadline_skipped: list[str] = []
    deletion_stop_reason: str | None = None
    budget_skipped_count = 0
    budget_skipped_rows: list[tuple[dt.datetime, str, set[str]]] = []
    artifact_disallowed_rows: list[tuple[dt.datetime, str, set[str]]] = []
    deletion_evidence: dict[str, Any] = {}

    def deletion_snapshots(
        fresh_records: list[dict[str, Any]], *, pin_item: dict[str, Any] | None = None,
    ) -> tuple[dict[str, Any] | None, str]:
        age_limit = _DISPATCH_SCRATCH_LSOF_MAX_AGE_SECONDS
        now_mono = time.monotonic()
        cached_records = deletion_evidence.get("records_by_id", {})
        # Process-wide probes only need refreshing when their PID/group inputs
        # change or the shared 20-second evidence window expires.
        identity_changed = any(
            not isinstance(record.get("dispatch_id"), str)
            or str(record["dispatch_id"]) not in cached_records
            or (
                _launch_identity(cached_records[str(record["dispatch_id"])]),
                cached_records[str(record["dispatch_id"])].get("claimant_pid"),
                cached_records[str(record["dispatch_id"])].get("controller_pid"),
            ) != (
                _launch_identity(record), record.get("claimant_pid"),
                record.get("controller_pid"),
            )
            for record in fresh_records
        )
        identity_stale = any(
            now_mono - float(deletion_evidence.get(field, 0.0)) > age_limit
            for field in ("identity_at", "process_at")
        )
        snapshot_records = list(cached_records.values()) if cached_records else records
        if identity_changed or identity_stale:
            snapshot_records = _merge_records(snapshot_records, fresh_records)
            identity_started = time.monotonic()
            try:
                identity_probe_snapshot = _sweep_identity_snapshot_probe(
                    snapshot_records, identity_probe, deadline=deadline,
                )
            except subprocess.TimeoutExpired:
                return None, "identity_probe_timeout"
            if _deadline_reached(deadline):
                return None, "sweep_deadline"
            identity_at = identity_started
            if time.monotonic() - identity_started > age_limit:
                return None, "identity_probe_timeout"
            process_started = time.monotonic()
            process_snapshot = _dispatch_process_snapshot(snapshot_records)
            process_at = process_started
            if time.monotonic() - process_started > age_limit:
                return None, "identity_probe_timeout"
            deletion_evidence.update(
                records_by_id={
                    str(row["dispatch_id"]): row for row in snapshot_records
                    if isinstance(row.get("dispatch_id"), str)
                },
                identity_probe=identity_probe_snapshot,
                identity_at=identity_at,
                process_snapshot=process_snapshot,
                process_at=process_at,
            )
        else:
            deletion_evidence["records_by_id"] = {
                str(row["dispatch_id"]): row for row in snapshot_records
                if isinstance(row.get("dispatch_id"), str)
            }

        evidence = dict(deletion_evidence)
        if pin_item is not None:
            snapshot_records = _merge_records(snapshot_records, fresh_records)
            pin_by_id, pin_children = _relationships(snapshot_records)
            pin_lineage = _lineage_ids(pin_item["refs"], pin_by_id, pin_children)
            if not pin_lineage:
                report["dispatch_gc"]["errors"].append(f"{pin_item['path']}: missing lineage")
                return None, "skipped_unknown:missing_lineage"
            pin_started = time.monotonic()
            pins, pin_errors, unknown_dispatch_ids = _dispatch_gc_pins(
                dispatch_dir, [pin_by_id[did] for did in pin_lineage],
                deadline=deadline,
            )
            report["dispatch_gc"]["errors"].extend(pin_errors)
            if time.monotonic() - pin_started > age_limit:
                report["dispatch_gc"]["errors"].append(f"{pin_item['path']}: pin snapshot timeout")
                return None, "pin_snapshot_timeout"
            evidence.update(
                pins=pins, unknown_dispatch_ids=unknown_dispatch_ids,
                pins_at=pin_started, pin_lineage=pin_lineage,
            )
        return evidence, ""

    def deletion_snapshots_fresh(
        evidence: dict[str, Any], *, include_pins: bool,
    ) -> bool:
        now_mono = time.monotonic()
        fields = ["identity_at", "process_at"]
        if include_pins:
            fields.append("pins_at")
        return all(
            now_mono - float(evidence.get(field, 0.0))
            <= _DISPATCH_SCRATCH_LSOF_MAX_AGE_SECONDS
            for field in fields
        )

    def defer_for_deadline(row: tuple[dt.datetime, str, set[str]]) -> None:
        nonlocal deletion_stop_reason
        ended_at, key, ids = row
        deadline_skipped.append(str(artifacts[key]["path"]))
        heapq.heappush(pending_heap, (deletion_order(row), row))
        deletion_stop_reason = "deadline"

    while pending_heap:
        if deadline is not None and time.monotonic() >= deadline:
            deadline_skipped.extend(
                str(artifacts[row[1]]["path"]) for _priority, row in pending_heap
            )
            deletion_stop_reason = "deadline"
            break
        ended_at, key, ids = heapq.heappop(pending_heap)[1]
        item = artifacts[key]
        is_legacy = item["kind"] == "legacy_scratch"
        is_dispatch_gc = item["kind"] in {
            "tail", "scratch", "scratch_tombstone",
        }
        is_scratch = item["kind"] in {
            "scratch", "scratch_tombstone",
        }
        is_record_scratch = item["kind"] == "record_scratch"
        if (is_scratch or is_record_scratch) and not scratch_deletion_allowed:
            _count_reason(report["kept_reasons"], "scratch_deletion_disallowed")
            scratch_disallowed_rows.append((ended_at, key, ids))
            continue
        if not is_scratch and not is_record_scratch and not artifact_deletion_allowed:
            _count_reason(report["kept_reasons"], "artifact_deletion_disallowed")
            artifact_disallowed_rows.append((ended_at, key, ids))
            continue
        # If the total is unmeasurable, keep all candidates because deleting any
        # one could leave the retained artifacts over budget.
        if (
            not is_legacy and not is_dispatch_gc and not is_record_scratch
            and (not measurable or total <= DISPATCH_ARTIFACT_BUDGET_BYTES)
        ):
            keep_reason = "within_artifact_budget" if measurable else "budget_unmeasurable"
            _count_reason(report["kept_reasons"], keep_reason)
            budget_skipped_count += 1
            budget_skipped_rows.append((ended_at, key, ids))
            continue
        try:
            size = allocated_tree_bytes(
                item["path"], walked_files=walked_files, deadline=deadline,
            )
            if _deadline_reached(deadline):
                deadline_skipped.append(str(item["path"]))
                heapq.heappush(
                    pending_heap,
                    (deletion_order((ended_at, key, ids)), (ended_at, key, ids)),
                )
                deletion_stop_reason = "deadline"
                break
            if item.get("kind") in {"scratch", "record_scratch"}:
                item["bytes"] = size
        except _TreeWalkLimitExceeded:
            deadline_skipped.append(str(item["path"]))
            heapq.heappush(
                pending_heap, (deletion_order((ended_at, key, ids)), (ended_at, key, ids)),
            )
            deletion_stop_reason = "deadline"
            break
        except OSError:
            if is_legacy:
                _count_reason(legacy_kept_reasons, "size_scan_error")
            continue
        if item["kind"] in {"scratch", "scratch_tombstone", "record_scratch"}:
            record_scratch_batch = item["kind"] == "record_scratch"
            scratch_kinds = (
                {"record_scratch"} if record_scratch_batch
                else {"scratch", "scratch_tombstone"}
            )
            scratch_rows = [(ended_at, key, ids)]
            while (
                pending_heap
                and artifacts[pending_heap[0][1][1]]["kind"] in scratch_kinds
            ):
                scratch_rows.append(heapq.heappop(pending_heap)[1])
            import goalflight_dispatch
            scratch_locks = {}
            for dispatch_id, record in by_id.items():
                if _deadline_reached(deadline):
                    break
                try:
                    scratch_locks[dispatch_id] = goalflight_dispatch._resume_lock_path_info(
                        record, dispatch_id,
                    )
                except Exception:
                    scratch_locks[dispatch_id] = (None, True)
            scratch_result = _run_dispatch_scratch_retention(
                {scratch_key: artifacts[scratch_key] for _end, scratch_key, _ids in scratch_rows},
                scratch_locks, records,
                records_complete=records_complete, ledger_dir=ledger_dir,
                dispatch_dir=dispatch_dir, now=now, identity_probe=identity_probe,
                delete=delete, perform_delete=dispatch_gc_apply,
                artifact_deletion_allowed=scratch_deletion_allowed,
                preserve_order=True,
                ledger_mtime_ns=initial_ledger_mtime_ns,
                record_names=initial_record_names,
                record_signatures=initial_record_signatures,
                unreadable_record_times=unreadable_record_times,
                scratch_days=scratch_days, deadline=deadline,
            )
            for reason, count in scratch_result["scratch_kept_reasons"].items():
                if reason == "open_file" and record_scratch_batch:
                    previously_reported = sum(
                        1 for _scratch_end, scratch_key, _scratch_ids in scratch_rows
                        if (
                            scratch_phase is not None
                            and scratch_phase[0].get(scratch_key, {}).get(
                                "_scratch_open_file_reported",
                            )
                        )
                    )
                    count = max(0, count - previously_reported)
                if count == 0:
                    continue
                scratch_retention["scratch_kept_reasons"][reason] = (
                    scratch_retention["scratch_kept_reasons"].get(reason, 0) + count
                )
                if reason == "scratch_delete_failed":
                    report["kept_reasons"][reason] = (
                        report["kept_reasons"].get(reason, 0) + count
                    )
            report["dispatch_gc"]["errors"].extend(
                f"scratch staging kept at {path}; restore was blocked"
                for path in scratch_result.get(
                    "_scratch_staging_restore_conflicts", [],
                )
            )
            for field in (
                "scratch_deleted_count", "scratch_deleted_bytes",
                "scratch_tombstones_removed_count",
            ):
                scratch_retention[field] = scratch_retention.get(field, 0) + scratch_result.get(field, 0)
            for step, measured in scratch_result["scratch_step_timings"].items():
                target = scratch_retention["scratch_step_timings"].setdefault(
                    step, {"count": 0, "seconds": 0.0},
                )
                target["count"] += measured["count"]
                target["seconds"] += measured["seconds"]
            scratch_retention["lsof_unavailable_processes"].extend(
                scratch_result["lsof_unavailable_processes"]
            )
            if scratch_result["deleted_count"]:
                deleted_count += scratch_result["deleted_count"]
                deleted_bytes += scratch_result["deleted_allocated_bytes"]
                scratch_deleted_count += scratch_result["scratch_deleted_count"]
                scratch_deleted_bytes += scratch_result["scratch_deleted_bytes"]
                report["dispatch_gc"]["removed_count"] += scratch_result["scratch_deleted_count"]
                total = max(0, total - scratch_result["deleted_allocated_bytes"])
            if _deadline_reached(deadline):
                for scratch_end, scratch_key, scratch_ids in scratch_rows:
                    scratch_item = artifacts[scratch_key]
                    interrupted_tombstone = scratch_item.get(
                        "interrupted_tombstone_path",
                    )
                    if (
                        os.path.lexists(scratch_item["path"])
                        or (
                            isinstance(interrupted_tombstone, Path)
                            and os.path.lexists(interrupted_tombstone)
                        )
                    ):
                        heapq.heappush(
                            pending_heap,
                            (
                                deletion_order((scratch_end, scratch_key, scratch_ids)),
                                (scratch_end, scratch_key, scratch_ids),
                            ),
                        )
                deletion_stop_reason = "deadline"
                break
            continue
        import goalflight_dispatch
        for dispatch_id in ids - locks.keys():
            record = by_id.get(dispatch_id)
            if record is None:
                locks[dispatch_id] = (None, True)
                continue
            try:
                locks[dispatch_id] = goalflight_dispatch._resume_lock_path_info(
                    record, dispatch_id,
                )
            except Exception:
                locks[dispatch_id] = (None, True)
        acquired = _lock_users(ids, locks)
        if acquired is None:
            if is_legacy:
                _count_reason(legacy_kept_reasons, "resume_lock_busy")
            continue
        fds, held_paths = acquired
        try:
            if ledger_snapshot_names is None:
                if is_legacy:
                    _count_reason(legacy_kept_reasons, "ledger_unreadable")
                continue
            import goalflight_dispatch

            locked_ids = set(ids)
            observed_names = set(ledger_snapshot_names or ())
            fresh_ids: set[str] | None = None
            fresh_by_id: dict[str, dict[str, Any]] = {}
            fresh_children: dict[str, set[str]] = {}
            while True:
                try:
                    current_names = set(os.listdir(ledger_dir))
                except OSError:
                    fresh_ids = None
                    break
                new_record_names = {
                    name for name in current_names - observed_names if name.endswith(".json")
                }
                observed_names.update(current_names)
                fresh = _records_from_directory(
                    ledger_dir,
                    dispatch_ids=None if is_legacy else locked_ids,
                    record_names=(
                        {name for name in current_names if name.endswith(".json")}
                        if is_legacy else new_record_names
                    ),
                    deadline=deadline,
                )
                fresh_by_id, fresh_children = _relationships(fresh)
                if not locked_ids.issubset(fresh_by_id):
                    fresh_ids = None
                    break
                if is_legacy:
                    unknown_names = _unknown_record_names({name for name in current_names if name.endswith(".json")}, fresh)
                    owner_matches, unknown_owner = _legacy_owner_matches(item["path"].name, fresh_by_id, unknown_names)
                    if unknown_owner or not owner_matches or set(owner_matches) != set(item["refs"]):
                        reason = "unknown_owner" if unknown_owner else "unmapped" if not owner_matches else "multiple_owners"
                        _count_reason(legacy_kept_reasons, reason)
                        fresh_ids = None
                        break
                current_ids = _lineage_ids(item["refs"], fresh_by_id, fresh_children)
                if not current_ids:
                    fresh_ids = None
                    break
                extra_ids = current_ids - locked_ids
                if not extra_ids:
                    fresh_ids = current_ids
                    break
                extra_info = {
                    did: goalflight_dispatch._resume_lock_path_info(fresh_by_id[did], did)
                    for did in extra_ids - locks.keys()
                }
                acquired_more = _lock_users(extra_ids, {**locks, **extra_info}, held_paths)
                if acquired_more is None:
                    fresh_ids = None
                    break
                more_fds, held_paths = acquired_more
                fds.extend(more_fds)
                locks.update(extra_info)
                locked_ids.update(extra_ids)
            lock_snapshot_started: float | None = None
            if fresh_ids is not None:
                lock_snapshot, lock_snapshot_started = _resume_lock_path_snapshot(
                    fresh_by_id, locked_ids, deadline=deadline,
                )
                if lock_snapshot is None or lock_snapshot_started is None:
                    fresh_ids = None
                else:
                    current_locks = _lock_users(
                        locked_ids, lock_snapshot, held_paths,
                    )
                    if current_locks is None:
                        fresh_ids = None
                    else:
                        more_fds, held_paths = current_locks
                        fds.extend(more_fds)
            if fresh_ids is None:
                if _deadline_reached(deadline):
                    defer_for_deadline((ended_at, key, ids))
                    break
                if is_legacy:
                    _count_reason(legacy_kept_reasons, "eligibility_changed")
                if is_dispatch_gc:
                    _dispatch_gc_reclassify_artifact(
                        report, item, "skipped_unknown", size,
                    )
                continue

            def refresh_resume_locks() -> bool:
                nonlocal held_paths, lock_snapshot_started
                if (
                    lock_snapshot_started is not None
                    and time.monotonic() - lock_snapshot_started
                    <= _DISPATCH_SCRATCH_LSOF_MAX_AGE_SECONDS
                ):
                    return True
                current_locks, captured_at = _resume_lock_path_snapshot(
                    fresh_by_id, locked_ids, deadline=deadline,
                )
                if current_locks is None or captured_at is None:
                    return False
                acquired_locks = _lock_users(locked_ids, current_locks, held_paths)
                if acquired_locks is None:
                    return False
                more_fds, held_paths = acquired_locks
                fds.extend(more_fds)
                lock_snapshot_started = captured_at
                return True

            if is_legacy:
                lineage_records = [fresh_by_id[did] for did in fresh_ids]
                fresh_evidence, reason = deletion_snapshots(
                    lineage_records,
                )
                if fresh_evidence is None:
                    if _deadline_reached(deadline) or reason == "sweep_deadline":
                        defer_for_deadline((ended_at, key, ids))
                        break
                    _count_reason(legacy_kept_reasons, reason)
                    continue
                eligibility_probe = fresh_evidence["identity_probe"]
                eligibility_eval = {
                    did: _evaluate_record(fresh_by_id[did], now=now, probe=eligibility_probe)
                    for did in fresh_ids
                }
                if _candidate(
                    item["refs"], fresh_by_id, eligibility_eval, fresh_children,
                    minimum_age=_minimum_age_for_artifact(item["kind"]),
                ) is None:
                    reason = next(
                        (
                            str(eligibility_eval[did].get("reason", "ineligible_owner"))
                            for did in fresh_ids
                            if not eligibility_eval[did].get("eligible")
                        ),
                        "eligibility_changed",
                    )
                    _count_reason(report["kept_reasons"], reason)
                    _count_reason(legacy_kept_reasons, reason)
                    continue
            if is_dispatch_gc:
                fresh_records = list(fresh_by_id.values())
                if any(
                    member in by_id and member in fresh_by_id
                    and _launch_identity(fresh_by_id[member])
                    != _launch_identity(by_id[member])
                    for member in locked_ids
                ):
                    _dispatch_gc_reclassify_artifact(
                        report, item, "skipped_unknown", size,
                    )
                    _count_reason(report["kept_reasons"], "eligibility_changed")
                    continue
                fresh_evidence, reason = deletion_snapshots(
                    fresh_records,
                )
                if fresh_evidence is None:
                    if _deadline_reached(deadline) or reason == "sweep_deadline":
                        defer_for_deadline((ended_at, key, ids))
                        break
                    _dispatch_gc_reclassify_artifact(
                        report, item, "skipped_unknown", size,
                    )
                    _count_reason(report["kept_reasons"], reason)
                    continue
                fresh_probe = fresh_evidence["identity_probe"]
                fresh_resume_context = goalflight_dispatch._resume_validation_context(
                    fresh_records, identity_probe=fresh_probe,
                )
                fresh_by_id, fresh_eval, fresh_children = _evaluate_records(
                    fresh_records, now=now, probe=fresh_probe,
                )
                fresh_process_snapshot = fresh_evidence["process_snapshot"]
                class_name, reason, current, _age_source = _dispatch_gc_decision(
                    item["path"], item["refs"],
                    by_id=fresh_by_id, evaluations=fresh_eval, children=fresh_children,
                    pins=dispatch_gc_pins,
                    unknown_dispatch_ids=dispatch_gc_unknown,
                    dispatch_dir=dispatch_dir,
                    now=now,
                    minimum_age=dt.timedelta(days=tail_days),
                    resumability_cache={},
                    identity_probe=fresh_probe,
                    allow_published_archive=dispatch_gc_apply,
                    resume_context=fresh_resume_context,
                    process_snapshot=fresh_process_snapshot,
                )
                if current is None:
                    _dispatch_gc_reclassify_artifact(
                        report, item, class_name, size,
                    )
                    continue
                _dispatch_gc_reclassify_artifact(
                    report, item, class_name, size,
                )
            else:
                lineage_records = [fresh_by_id[did] for did in fresh_ids]
                fresh_evidence, reason = deletion_snapshots(
                    lineage_records,
                )
                if fresh_evidence is None:
                    if _deadline_reached(deadline) or reason == "sweep_deadline":
                        defer_for_deadline((ended_at, key, ids))
                        break
                    _count_reason(report["kept_reasons"], reason)
                    if is_legacy:
                        _count_reason(legacy_kept_reasons, reason)
                    continue
                fresh_process_snapshot = fresh_evidence["process_snapshot"]
                fresh_probe = fresh_evidence["identity_probe"]
                fresh_eval = {
                    did: _evaluate_record(fresh_by_id[did], now=now, probe=fresh_probe)
                    for did in fresh_ids
                }
                current = _candidate(
                    item["refs"], fresh_by_id, fresh_eval, fresh_children,
                    minimum_age=_minimum_age_for_artifact(item["kind"]),
                )
            if current is None:
                reason = next(
                    (
                        str(fresh_eval[did].get("reason", "ineligible_owner"))
                        for did in fresh_ids
                        if not fresh_eval[did].get("eligible")
                    ),
                    "eligibility_changed",
                )
                _count_reason(report["kept_reasons"], reason)
                if is_legacy:
                    _count_reason(legacy_kept_reasons, reason)
                continue
            fresh_ids, fresh_end = current
            if fresh_end != ended_at:
                next_row = (fresh_end, key, fresh_ids)
                heapq.heappush(pending_heap, (deletion_order(next_row), next_row))
                continue
            if item["kind"] in {"tail", "legacy_scratch"}:
                group_states = [
                    _scratch_process_group_alive(
                        fresh_by_id[dispatch_id], identity_probe=fresh_probe,
                        process_snapshot=fresh_process_snapshot,
                    )
                    for dispatch_id in fresh_ids
                    if dispatch_id in fresh_by_id
                ]
                if any(state is True for state in group_states):
                    # A background child may still be using retained artifacts.
                    if is_dispatch_gc:
                        _dispatch_gc_reclassify_artifact(
                            report, item, "skipped_live", size,
                        )
                    else:
                        _count_reason(report["kept_reasons"], "worker_process_group_alive")
                        if is_legacy:
                            _count_reason(legacy_kept_reasons, "worker_process_group_alive")
                    continue
                if any(state is None for state in group_states):
                    if is_dispatch_gc:
                        _dispatch_gc_reclassify_artifact(
                            report, item, "skipped_unknown", size,
                        )
                    else:
                        _count_reason(report["kept_reasons"], "process_group_liveness_indeterminate")
                        if is_legacy:
                            _count_reason(legacy_kept_reasons, "process_group_liveness_indeterminate")
                    continue
            if item["kind"] == "tail":
                if not artifact_deletion_allowed:
                    heapq.heappush(
                        pending_heap,
                        (deletion_order((ended_at, key, ids)), (ended_at, key, ids)),
                    )
                    deletion_stop_reason = "artifacts_disallowed"
                    break
                if deadline is not None and time.monotonic() >= deadline:
                    deadline_skipped.append(str(item["path"]))
                    heapq.heappush(
                        pending_heap,
                        (deletion_order((ended_at, key, ids)), (ended_at, key, ids)),
                    )
                    deletion_stop_reason = "deadline"
                    break
                final_evidence, gate_reason = deletion_snapshots(
                    [fresh_by_id[dispatch_id] for dispatch_id in fresh_ids],
                )
                if final_evidence is None:
                    if _deadline_reached(deadline) or gate_reason == "sweep_deadline":
                        defer_for_deadline((ended_at, key, ids))
                        break
                    _dispatch_gc_reclassify_artifact(
                        report, item, "skipped_unknown", size,
                    )
                    _count_reason(report["kept_reasons"], gate_reason)
                    continue
                try:
                    def final_tail_hold_gate() -> None:
                        hold_reason = _cleanup_hold_reason(item["path"], fresh_ids)
                        if hold_reason:
                            raise OSError(hold_reason)

                    def final_tail_gate() -> None:
                        if not refresh_resume_locks():
                            raise OSError("resume_lock_snapshot_timeout")
                        verified, gate_reason, _fresh_by_id = _dispatch_delete_liveness(
                            fresh_ids, set(item["refs"]), by_id, ledger_dir=ledger_dir,
                            record_names=initial_record_names if records_complete else None,
                            record_signatures=(
                                initial_record_signatures if records_complete else None
                            ),
                            ledger_mtime_ns=(
                                initial_ledger_mtime_ns if records_complete else None
                            ),
                            identity_probe=final_evidence["identity_probe"],
                            deadline=deadline,
                            snapshot_evidence=final_evidence,
                        )
                        if not verified:
                            raise OSError(gate_reason)
                        pin_evidence, pin_reason = deletion_snapshots(
                            list(_fresh_by_id.values()), pin_item=item,
                        )
                        if pin_evidence is None:
                            raise OSError(pin_reason)
                        pin_lineage = pin_evidence["pin_lineage"]
                        if pin_evidence["pins"] is None:
                            raise OSError("skipped_unknown:pin_file_unreadable")
                        if pin_lineage & pin_evidence["unknown_dispatch_ids"]:
                            raise OSError("skipped_unknown:project_root_unreadable")
                        if pin_lineage & pin_evidence["pins"]:
                            raise OSError("skipped_pinned:keep_ref_or_pin_file")
                        if not deletion_snapshots_fresh(pin_evidence, include_pins=True):
                            raise OSError("identity_probe_timeout")
                        if (
                            lock_snapshot_started is None
                            or time.monotonic() - lock_snapshot_started
                            > _DISPATCH_SCRATCH_LSOF_MAX_AGE_SECONDS
                        ):
                            raise OSError("resume_lock_snapshot_timeout")

                    compressed_size = _compress_dispatch_tail(
                        item["path"], dispatch_dir,
                        before_compress=final_tail_hold_gate,
                        before_unlink=final_tail_gate,
                        before_delete=final_tail_hold_gate,
                    )
                except OSError as exc:
                    if _deadline_reached(deadline):
                        defer_for_deadline((ended_at, key, ids))
                        break
                    locked = "tail_locked" in str(exc)
                    pinned = "skipped_pinned:" in str(exc)
                    hold_reason = (
                        str(exc) if str(exc) in {"held", "holds_unreadable"} else ""
                    )
                    if "identity_probe_timeout" in str(exc):
                        _count_reason(report["kept_reasons"], "identity_probe_timeout")
                    if "resume_lock_snapshot_timeout" in str(exc):
                        _count_reason(report["kept_reasons"], "resume_lock_snapshot_timeout")
                    _dispatch_gc_reclassify(
                        report, "would_compress",
                        "skipped_live" if locked else "skipped_pinned"
                        if pinned else "skipped_unknown", size,
                    )
                    if locked:
                        _count_reason(report["kept_reasons"], "tail_locked")
                    if pinned:
                        _count_reason(report["kept_reasons"], "keep_ref_or_pin_file")
                    if hold_reason:
                        _count_reason(report["kept_reasons"], hold_reason)
                    elif not (pinned or locked or str(exc).startswith("skipped_unknown:")):
                        report["dispatch_gc"]["errors"].append(
                            f"tail compression failed for {item['path']}: {type(exc).__name__}: {exc}"
                        )
                    continue
                report["dispatch_gc"]["compressed_count"] += 1
                report["dispatch_gc"]["compressed_bytes"] += size
                total = max(0, total - size) + compressed_size
                continue
            if deadline is not None and time.monotonic() >= deadline:
                deadline_skipped.append(str(item["path"]))
                heapq.heappush(
                    pending_heap, (deletion_order((ended_at, key, ids)), (ended_at, key, ids)),
                )
                deletion_stop_reason = "deadline"
                break
            if not artifact_deletion_allowed:
                heapq.heappush(
                    pending_heap, (deletion_order((ended_at, key, ids)), (ended_at, key, ids)),
                )
                deletion_stop_reason = "artifacts_disallowed"
                break
            if is_legacy:
                final_evidence, reason = deletion_snapshots(
                    [fresh_by_id[dispatch_id] for dispatch_id in fresh_ids],
                )
                if final_evidence is None:
                    if _deadline_reached(deadline) or reason == "sweep_deadline":
                        defer_for_deadline((ended_at, key, ids))
                        break
                    _count_reason(legacy_kept_reasons, reason)
                    continue
                verified, reason, _final_by_id = _dispatch_delete_liveness(
                    fresh_ids, set(item["refs"]), by_id, ledger_dir=ledger_dir,
                    record_names=initial_record_names if records_complete else None,
                    record_signatures=(
                        initial_record_signatures if records_complete else None
                    ),
                    ledger_mtime_ns=(
                        initial_ledger_mtime_ns if records_complete else None
                    ),
                    identity_probe=final_evidence["identity_probe"], deadline=deadline,
                    snapshot_evidence=final_evidence,
                )
                if not verified:
                    if reason == "deadline" or _deadline_reached(deadline):
                        defer_for_deadline((ended_at, key, ids))
                        break
                    _count_reason(legacy_kept_reasons, reason)
                    continue
                if _scratch_chain_unharvested(fresh_ids, _final_by_id):
                    _count_reason(legacy_kept_reasons, "unharvested_work")
                    continue
                report["legacy_would_delete_count"] += 1
                report["legacy_would_delete_bytes"] += size
                _count_reason(legacy_kept_reasons, "report_only")
                continue
            if item["kind"] == "home":
                _count_reason(report["kept_reasons"], "home_report_only")
                continue
            if item["kind"] in {
                "rollout", "grok_session", "pidfile", "prompt", "log",
            }:
                final_evidence, reason = deletion_snapshots(
                    [fresh_by_id[dispatch_id] for dispatch_id in fresh_ids],
                )
                if final_evidence is None:
                    if _deadline_reached(deadline) or reason == "sweep_deadline":
                        defer_for_deadline((ended_at, key, ids))
                        break
                    _count_reason(report["kept_reasons"], reason)
                    continue
                verified, reason, _final_by_id = _dispatch_delete_liveness(
                    fresh_ids, set(item["refs"]), by_id, ledger_dir=ledger_dir,
                    record_names=initial_record_names if records_complete else None,
                    record_signatures=(
                        initial_record_signatures if records_complete else None
                    ),
                    ledger_mtime_ns=(
                        initial_ledger_mtime_ns if records_complete else None
                    ),
                    identity_probe=final_evidence["identity_probe"], deadline=deadline,
                    snapshot_evidence=final_evidence,
                )
                if not verified:
                    if reason == "deadline" or _deadline_reached(deadline):
                        defer_for_deadline((ended_at, key, ids))
                        break
                    _count_reason(report["kept_reasons"], reason)
                    continue
                if not deletion_snapshots_fresh(final_evidence, include_pins=False):
                    _count_reason(report["kept_reasons"], "identity_probe_timeout")
                    continue
            if item["refs"]:
                if not refresh_resume_locks():
                    _count_reason(report["kept_reasons"], "resume_lock_snapshot_timeout")
                    continue
                pin_evidence, pin_reason = deletion_snapshots(
                    [fresh_by_id[dispatch_id] for dispatch_id in fresh_ids],
                    pin_item=item,
                )
                if pin_evidence is None:
                    if _deadline_reached(deadline) or pin_reason == "sweep_deadline":
                        defer_for_deadline((ended_at, key, ids))
                        break
                    _count_reason(report["kept_reasons"], pin_reason)
                    continue
                pin_lineage = pin_evidence["pin_lineage"]
                if pin_evidence["pins"] is None:
                    _count_reason(report["kept_reasons"], "pin_file_unreadable")
                    continue
                if pin_lineage & pin_evidence["unknown_dispatch_ids"]:
                    _count_reason(report["kept_reasons"], "project_root_unreadable")
                    continue
                if pin_lineage & pin_evidence["pins"]:
                    _count_reason(report["kept_reasons"], "keep_ref_or_pin_file")
                    continue
                if not deletion_snapshots_fresh(pin_evidence, include_pins=True):
                    _count_reason(report["kept_reasons"], "pin_snapshot_timeout")
                    continue
            elif not refresh_resume_locks():
                _count_reason(report["kept_reasons"], "resume_lock_snapshot_timeout")
                continue
            if (
                lock_snapshot_started is None
                or time.monotonic() - lock_snapshot_started
                > _DISPATCH_SCRATCH_LSOF_MAX_AGE_SECONDS
            ):
                _count_reason(report["kept_reasons"], "resume_lock_snapshot_timeout")
                continue
            final_hold_reason = ""

            def before_artifact_delete() -> bool:
                nonlocal final_hold_reason
                if _tail_compression_pair_pending(item["path"]):
                    final_hold_reason = "unreconciled_tail_compression_pair"
                    return False
                final_hold_reason = _cleanup_hold_reason(
                    item["path"], fresh_ids,
                    match_path_name=item["kind"] == "home",
                )
                return not final_hold_reason

            removed = _delete_artifact(
                item["path"], item["kind"], before_delete=before_artifact_delete,
                deadline=deadline,
            )
            if removed:
                if is_legacy:
                    legacy_deleted_count += 1
                    legacy_deleted_bytes += size
                else:
                    deleted_count += 1
                    deleted_bytes += size
                    total = max(0, total - int(item["bytes"] or 0))
            elif _deadline_reached(deadline):
                defer_for_deadline((ended_at, key, ids))
                break
            elif final_hold_reason:
                _count_reason(report["kept_reasons"], final_hold_reason)
                if is_legacy:
                    _count_reason(legacy_kept_reasons, final_hold_reason)
                if is_dispatch_gc:
                    _dispatch_gc_reclassify_artifact(
                        report, item, "skipped_unknown", size,
                    )
            elif is_legacy:
                _count_reason(legacy_kept_reasons, "changed_before_delete")
            elif is_dispatch_gc:
                _dispatch_gc_reclassify_artifact(
                    report,
                    item,
                    "skipped_unknown",
                    size,
                )
                report["dispatch_gc"]["errors"].append(
                    f"dispatch artifact changed before action: {item['path']}"
                )
        finally:
            _release_locks(fds)
    if deletion_stop_reason is None:
        deletion_stop_reason = (
            "artifacts_disallowed"
            if scratch_disallowed_rows or artifact_disallowed_rows else
            "budget_unmeasurable"
            if budget_skipped_count and not measurable else
            "budget_met"
            if budget_skipped_count and measurable
            and total <= DISPATCH_ARTIFACT_BUDGET_BYTES
            else "queue_empty"
        )
    deletion_remaining_rows = [
        row for _priority, row in pending_heap
    ] + budget_skipped_rows + scratch_disallowed_rows + artifact_disallowed_rows
    report["deletion_stop_reason"] = deletion_stop_reason
    report["deletion_remaining_count"] = len(deletion_remaining_rows)
    report["deletion_remaining_bytes"] = sum(
        int(artifacts[key].get("bytes") or 0)
        for _ended_at, key, _ids in deletion_remaining_rows
    )
    home_inventory_started = prepare_home_phase()
    artifacts.update(home_artifacts)
    report.update(housekeeping)
    home_sizes = {
        key: item.get("bytes") for key, item in home_artifacts.items()
    }
    total += sum(
        size for size in home_sizes.values() if isinstance(size, int) and size >= 0
    )
    measurable = (
        measurable and home_inventory_complete
        and all(size is not None for size in home_sizes.values())
    )
    report["size_partial_homes"] = sorted(
        os.fspath(item["path"]) for item in home_artifacts.values()
        if item.get("size_partial")
    )
    report["budget_measurable"] = measurable
    account_home_candidates()
    run_codex_home_maintenance()
    deadline = home_deadline
    phase_timings["codex_home_maintenance"] = (
        codex_home_maintenance.get("phase_timings", {}).get(
            "classification_and_census", 0.0,
        ) if codex_home_maintenance else 0.0
    )
    report["phase_timings"] = phase_timings
    report.update(
        total_allocated_bytes=total, deleted_count=deleted_count,
        deleted_allocated_bytes=deleted_bytes,
        scratch_deleted_count=scratch_deleted_count,
        scratch_deleted_bytes=scratch_deleted_bytes,
        legacy_deleted_count=legacy_deleted_count,
        legacy_deleted_bytes=legacy_deleted_bytes,
        files_walked=walked_files[0],
        budget_met=measurable and total <= DISPATCH_ARTIFACT_BUDGET_BYTES,
        dispatch_reconciliation=dispatch_reconciliation,
    )
    phase_timings["deletion"] = time.monotonic() - deletion_started
    phase_timings["total"] = time.monotonic() - started
    phase_timings["other_retention"] = max(
        0.0,
        phase_timings["total"] - sum(
            value for name, value in phase_timings.items()
            if name not in {"other_retention", "total"}
        ),
    )
    if codex_home_maintenance is not None:
        report["codex_home_maintenance"] = codex_home_maintenance
        try:
            for home in homes_dir.iterdir():
                if not home.name.startswith("."):
                    codex_home_reason_by_path.setdefault(
                        os.path.abspath(home), "sweep_deadline",
                    )
        except OSError:
            pass
        histogram: dict[str, dict[str, int | float]] = {}
        measured_sizes = {**codex_home_tree_sizes, **home_sizes}
        for path, reason in codex_home_reason_by_path.items():
            entry = histogram.setdefault(
                reason,
                {"count": 0, "allocated_bytes": 0, "allocated_gib": 0.0, "size_unknown_count": 0},
            )
            entry["count"] += 1
            size = measured_sizes.get(path)
            if isinstance(size, int) and size >= 0:
                entry["allocated_bytes"] += size
            else:
                entry["size_unknown_count"] += 1
        for entry in histogram.values():
            entry["allocated_gib"] = round(
                int(entry["allocated_bytes"]) / (1024 ** 3), 3,
            )
        codex_home_maintenance["home_count"] = len(codex_home_reason_by_path)
        codex_home_maintenance["reason_histogram"] = histogram
        codex_home_maintenance["phase_timings"] = {
            **codex_home_maintenance.get("phase_timings", {}),
        }
        report["deleted_count"] += codex_home_maintenance["deleted_count"]
        report["deleted_allocated_bytes"] += codex_home_maintenance["deleted_bytes"]
        report["budget_met"] = (
            report["budget_measurable"]
            and report["total_allocated_bytes"] <= DISPATCH_ARTIFACT_BUDGET_BYTES
        )
    report["scratch_tombstones_removed_count"] = scratch_retention[
        "scratch_tombstones_removed_count"
    ]
    total = report["total_allocated_bytes"]
    deleted_count = report["deleted_count"]
    deleted_bytes = report["deleted_allocated_bytes"]
    if not artifact_deletion_allowed:
        report["deadline_skipped"] = [artifact_deletion_skip_reason]
    elif deadline is not None and time.monotonic() >= deadline:
        report["deadline_skipped"] = deadline_skipped or [
            str(artifacts[key]["path"])
            for _ended_at, key, _ids in pending
        ] or ["remaining dispatch artifact candidates"]
    else:
        report["deadline_skipped"] = []
    if timings is not None:
        elapsed = time.monotonic() - started
        cpu_elapsed = time.process_time() - cpu_started
        deletion_elapsed = time.monotonic() - deletion_started
        deletion_cpu_elapsed = time.process_time() - deletion_cpu_started
        timings["legacy_scratch"] = legacy_elapsed
        timings["dispatch_artifacts_scan"] = max(
            0.0, elapsed - legacy_elapsed - deletion_elapsed,
        )
        timings["deletion"] = deletion_elapsed
        cpu = timings.setdefault("cpu", {})
        cpu["legacy_scratch"] = legacy_cpu_elapsed
        cpu["dispatch_artifacts_scan"] = max(
            0.0, cpu_elapsed - legacy_cpu_elapsed - deletion_cpu_elapsed,
        )
        cpu["deletion"] = deletion_cpu_elapsed
        timings["total"] = elapsed
        cpu["total"] = cpu_elapsed
    return report

def _project_roots(
    records: list[dict[str, Any]], errors: list[str], *,
    records_by_root: dict[Path, set[str]] | None = None,
    root_error_dispatch_ids: set[str] | None = None,
    deadline: float | None = None,
) -> set[Path]:
    import goalflight_task
    roots_by_input: dict[str, str] = {}
    record_ids_by_input: dict[str, set[str]] = {}
    for record in records:
        raw_root = record.get("project_root")
        dispatch_id = record.get("dispatch_id")
        if isinstance(raw_root, str) and raw_root.strip():
            key = os.path.normcase(os.path.realpath(os.path.expanduser(raw_root)))
            roots_by_input.setdefault(key, raw_root)
            if isinstance(dispatch_id, str):
                record_ids_by_input.setdefault(key, set()).add(dispatch_id)

    def mark_root_error(raw_root: str) -> None:
        if root_error_dispatch_ids is None:
            return
        key = os.path.normcase(os.path.realpath(os.path.expanduser(raw_root)))
        root_error_dispatch_ids.update(record_ids_by_input.get(key, set()))

    # Pin checks need only the repositories that own the supplied records.
    if records_by_root is None:
        try:
            for row in goalflight_task.read_project_registry():
                raw_root = row.get("project_root")
                if isinstance(raw_root, str) and raw_root.strip():
                    key = os.path.normcase(os.path.realpath(os.path.expanduser(raw_root)))
                    roots_by_input.setdefault(key, raw_root)
        except Exception as exc:
            errors.append(f"project registry unreadable: {type(exc).__name__}: {exc}")
    resolved: dict[tuple[int, int], Path] = {}
    non_git_root_count = 0
    for raw in roots_by_input.values():
        if deadline is not None and time.monotonic() >= deadline:
            if records_by_root is not None:
                errors.append("project root lookup deadline reached")
            break
        input_key = os.path.normcase(os.path.realpath(os.path.expanduser(raw)))
        record_ids = record_ids_by_input.get(input_key, set())
        try:
            candidate = Path(raw).expanduser()
            root_presence = goalflight_fs.path_presence(candidate)
            if root_presence == "absent":
                errors.append(f"{candidate}: project root is missing")
                mark_root_error(raw)
                continue
            if (
                root_presence == "present"
                and candidate.is_dir()
                and goalflight_fs.path_presence(candidate / ".git") == "absent"
            ):
                non_git_root_count += 1
                mark_root_error(raw)
                continue
            git_env = os.environ.copy()
            git_env["GIT_OPTIONAL_LOCKS"] = "0"
            proc = goalflight_subprocess.run_with_deadline(
                [
                    "git", "-C", str(candidate), "-c", "core.fsmonitor=false",
                    "rev-parse", "--path-format=absolute", "--show-toplevel",
                ],
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="replace",
                env=git_env,
                check=False,
                timeout=_PROJECT_ROOT_GIT_TIMEOUT_SECONDS,
                deadline=deadline,
            )
        except (OSError, subprocess.SubprocessError) as exc:
            errors.append(f"{raw}: project root canonicalization failed: {type(exc).__name__}: {exc}")
            mark_root_error(raw)
            continue
        if proc.returncode != 0 or not proc.stdout.strip():
            detail = (proc.stderr or proc.stdout).strip() or f"git exited {proc.returncode}"
            errors.append(f"{raw}: project root canonicalization failed: {detail}")
            mark_root_error(raw)
            continue
        try:
            path = Path(proc.stdout.strip())
            info = path.stat()
            if not stat_module.S_ISDIR(info.st_mode):
                errors.append(f"{path}: canonical project root is not a directory")
                mark_root_error(raw)
                continue
            canonical_root = resolved.setdefault((info.st_dev, info.st_ino), path)
            if records_by_root is not None:
                records_by_root.setdefault(canonical_root, set()).update(record_ids)
        except OSError as exc:
            errors.append(
                f"{path}: canonical project root stat failed: {type(exc).__name__}: {exc}"
            )
            mark_root_error(raw)
            continue
    if non_git_root_count:
        errors.append(f"non_git_project_roots:{non_git_root_count}")
    return set(resolved.values())


def _prune_seat_payload_stashes(
    project_roots: set[Path], *, now: dt.datetime, deadline: float | None,
    errors: list[str], worktree_paths_by_root: dict[Path, set[Path]] | None = None,
) -> int:
    import goalflight_worktree_pool

    cutoff = now.timestamp() - DISPATCH_ARTIFACT_MINIMUM_AGE.total_seconds()
    stash_name = ".goalflight-seat-stash"
    stash_pattern = re.compile(
        r"(?:s|wt)-\d+-(?:\d{8}T\d{6}\.\d{6}Z-.+|.+-\d{8}T\d{6}\.\d{6}Z)"
    )
    pruned = 0
    for project_root in sorted(project_roots, key=os.fspath):
        if deadline is not None and time.monotonic() >= deadline:
            errors.append(f"{project_root}: sweep deadline expired; skipping seat payload stashes")
            break
        try:
            with goalflight_worktree_pool._hold_worktree_mutation_lock(
                project_root, deadline=deadline
            ):
                worktrees_root = goalflight_worktree_pool.repository_worktree_root(
                    project_root
                )
                stash_parents: set[Path] = set()
                if worktrees_root.is_dir() and not worktrees_root.is_symlink():
                    stash_parents.add(worktrees_root / stash_name)
                    with os.scandir(worktrees_root) as entries:
                        for entry in entries:
                            if entry.name.startswith(".") or entry.is_symlink():
                                continue
                            if (
                                entry.is_dir(follow_symlinks=False)
                                and not goalflight_worktree_pool.is_pool_seat_path(entry.name)
                            ):
                                stash_parents.add(Path(entry.path) / stash_name)
                for seat_path in (worktree_paths_by_root or {}).get(project_root, set()):
                    if goalflight_worktree_pool.is_pool_seat_path(seat_path.name):
                        stash_parents.add(seat_path.parent / stash_name)

                for stash_parent in sorted(stash_parents, key=os.fspath):
                    if deadline is not None and time.monotonic() >= deadline:
                        errors.append(
                            f"{stash_parent}: sweep deadline expired; skipping seat payload stashes"
                        )
                        return pruned
                    state = goalflight_fs.path_presence(stash_parent)
                    if state == "absent":
                        continue
                    if state != "present" or stash_parent.is_symlink():
                        errors.append(f"{stash_parent}: cannot inspect seat payload stash root")
                        continue
                    removed_from_parent = False
                    try:
                        with os.scandir(stash_parent) as entries:
                            for entry in entries:
                                if deadline is not None and time.monotonic() >= deadline:
                                    errors.append(
                                        f"{stash_parent}: sweep deadline expired during seat payload prune"
                                    )
                                    break
                                if (
                                    not stash_pattern.fullmatch(entry.name)
                                    or entry.is_symlink()
                                    or not entry.is_dir(follow_symlinks=False)
                                ):
                                    continue
                                info = entry.stat(follow_symlinks=False)
                                if info.st_mtime > cutoff:
                                    continue
                                shutil.rmtree(entry.path)
                                removed_from_parent = True
                                pruned += 1
                    except OSError as exc:
                        errors.append(f"{stash_parent}: cannot prune seat payload stash: {exc}")
                        continue
                    if removed_from_parent:
                        try:
                            goalflight_worktree_pool._fsync_directory(stash_parent)
                        except OSError as exc:
                            errors.append(f"{stash_parent}: cannot sync seat payload stash root: {exc}")
        except FileNotFoundError:
            continue
        except (OSError, goalflight_worktree_pool.WorktreeSeatError) as exc:
            errors.append(f"{project_root}: cannot inspect seat payload stashes: {exc}")
            continue
    return pruned


def _prune_remint_archive_fleet(
    project_roots: set[Path],
    *,
    deadline: float | None,
    errors: list[str],
    dry_run: bool = False,
    ambiguous_archives: list[Path] | None = None,
    prune_candidates: list[Path] | None = None,
    skipped_archives: list[Path] | None = None,
) -> int:
    import goalflight_worktree_pool

    archive_root = Path.home() / ".goal-flight" / "remint-archive"
    archive_state = goalflight_fs.path_presence(archive_root)
    if archive_state == "absent":
        return 0
    if archive_state == "unknown" or archive_root.is_symlink():
        errors.append(f"{archive_root}: cannot inspect remint archives; skipping fleet prune")
        return 0

    def deadline_expired(path: str | Path, operation: str) -> bool:
        if deadline is None or time.monotonic() < deadline:
            return False
        errors.append(f"{path}: sweep deadline expired; skipping {operation}")
        return True

    roots_by_archive_key: dict[str, Path] = {}
    for project_root in project_roots:
        if deadline_expired(project_root, "remint project root inventory"):
            return 0
        archive_slot = goalflight_worktree_pool._remint_archive_slot_root(
            project_root, project_root / "worktrees" / "s-1",
        )
        roots_by_archive_key[archive_slot.relative_to(archive_root).parts[0]] = project_root

    sizes = goalflight_worktree_pool._remint_archive_sizes(archive_root, deadline)
    excess = sum(sizes.values()) - goalflight_worktree_pool.REMINT_ARCHIVE_MAX_BYTES
    eligible: dict[Path, tuple[Path, Path, Path, str | None]] = {}
    pruned = 0

    groups = []
    repository_entries = []
    try:
        with os.scandir(archive_root) as repositories:
            for repository in repositories:
                if deadline_expired(repository.path, "remint archive inventory"):
                    return 0
                repository_entries.append(repository)
    except OSError as exc:
        errors.append(f"{archive_root}: cannot scan remint archives: {exc}")
        return 0

    for repository in repository_entries:
        if deadline_expired(repository.path, "remint archive repository"):
            break
        try:
            if repository.is_symlink() or not repository.is_dir(follow_symlinks=False):
                continue
        except OSError as exc:
            errors.append(f"{repository.path}: cannot inspect remint archive repository: {exc}")
            continue
        project_root = roots_by_archive_key.get(repository.name)
        if project_root is None:
            errors.append(
                f"{repository.path}: project root could not be established; "
                "skipping remint archive repository"
            )
            incomplete = False
            try:
                with os.scandir(repository.path) as entries:
                    possible_slots = []
                    for entry in entries:
                        if deadline_expired(entry.path, "ambiguous remint archive inventory"):
                            incomplete = True
                            break
                        if entry.is_symlink() or not entry.is_dir(follow_symlinks=False):
                            continue
                        if goalflight_worktree_pool.is_pool_seat_path(entry.name):
                            possible_slots.append(Path(entry.path))
                            continue
                        with os.scandir(entry.path) as nested_entries:
                            for nested in nested_entries:
                                if deadline_expired(
                                    nested.path, "ambiguous remint archive inventory",
                                ):
                                    incomplete = True
                                    break
                                if (
                                    not nested.is_symlink()
                                    and nested.is_dir(follow_symlinks=False)
                                    and goalflight_worktree_pool.is_pool_seat_path(nested.name)
                                ):
                                    possible_slots.append(Path(nested.path))
                        if incomplete:
                            break
                if not incomplete and deadline_expired(
                    repository.path, "ambiguous remint archive inventory",
                ):
                    incomplete = True
                if incomplete:
                    continue
                for archive_slot in possible_slots:
                    if deadline_expired(archive_slot, "ambiguous remint archive inventory"):
                        break
                    with os.scandir(archive_slot) as archives:
                        for archive in archives:
                            if deadline_expired(
                                archive.path, "ambiguous remint archive inventory",
                            ):
                                incomplete = True
                                break
                            if (
                                archive.is_symlink()
                                or not archive.is_dir(follow_symlinks=False)
                                or not re.fullmatch(r"\d{8}T\d{6}\.\d{6}Z", archive.name)
                            ):
                                continue
                            try:
                                dt.datetime.strptime(
                                    archive.name, "%Y%m%dT%H%M%S.%fZ",
                                )
                            except ValueError:
                                continue
                            if ambiguous_archives is not None:
                                ambiguous_archives.append(Path(archive.path))
                            try:
                                size = allocated_tree_bytes(Path(archive.path), deadline=deadline)
                                errors.append(
                                    f"{archive.path}: ambiguous remint archive retained; "
                                    f"allocated_bytes={size} (repository unknown)"
                                )
                            except (OSError, TimeoutError, _TreeWalkLimitExceeded) as exc:
                                errors.append(
                                    f"{archive.path}: ambiguous remint archive retained; "
                                    f"allocated bytes unknown: {exc}"
                                )
                        if incomplete:
                            break
            except OSError as exc:
                errors.append(
                    f"{repository.path}: cannot enumerate ambiguous remint archives: {exc}"
                )
            continue
        slot_entries = []
        incomplete = False
        try:
            with os.scandir(repository.path) as slots:
                for entry in slots:
                    if deadline_expired(entry.path, "remint archive slot inventory"):
                        incomplete = True
                        break
                    slot_entries.append(entry)
        except OSError as exc:
            errors.append(f"{repository.path}: cannot scan remint archives: {exc}")
            continue
        if incomplete:
            continue
        archive_slots: list[tuple[Path, str, str | None]] = []
        for entry in slot_entries:
            if deadline_expired(entry.path, "remint archive slot inventory"):
                incomplete = True
                break
            try:
                if entry.is_symlink() or not entry.is_dir(follow_symlinks=False):
                    continue
                if goalflight_worktree_pool.is_pool_seat_path(entry.name):
                    archive_slots.append((Path(entry.path), entry.name, None))
                    continue
                with os.scandir(entry.path) as nested_entries:
                    for nested in nested_entries:
                        if deadline_expired(
                            nested.path, "remint archive slot inventory",
                        ):
                            incomplete = True
                            break
                        if (
                            nested.is_symlink()
                            or not nested.is_dir(follow_symlinks=False)
                            or not goalflight_worktree_pool.is_pool_seat_path(nested.name)
                        ):
                            continue
                        archive_slots.append(
                            (Path(nested.path), nested.name, entry.name)
                        )
                if incomplete:
                    break
            except OSError as exc:
                errors.append(f"{entry.path}: cannot inspect remint archive layout: {exc}")
                continue
        if incomplete:
            continue

        if deadline_expired(repository.path, "remint archive lock registry"):
            continue
        try:
            registry_root = goalflight_worktree_pool._git_common_dir(
                project_root,
                timeout=goalflight_worktree_pool._deadline_timeout(deadline),
                deadline=deadline,
            )
        except (OSError, TimeoutError, goalflight_worktree_pool.WorktreeSeatError) as exc:
            errors.append(
                f"{repository.path}: cannot establish worktree slot lock registry; "
                f"skipping remint archive prune: {exc}"
            )
            continue
        managed_root = goalflight_worktree_pool.repository_worktree_root(
            project_root,
        ).resolve(strict=False)

        groups.append((project_root, registry_root, managed_root, archive_slots))

    def prune_slots(
        project_root: Path, registry_root: Path, managed_root: Path,
        archive_slots: list[tuple[Path, str, str | None]], *, evict: Path | None = None,
    ) -> None:
        nonlocal pruned, excess
        for archive_slot, seat_name, ring_label in archive_slots:
            if deadline_expired(archive_slot, "remint archive slot"):
                break
            locks = contextlib.ExitStack()
            try:
                worktrees_root = project_root / "worktrees"
                worktrees_state = goalflight_fs.path_presence(worktrees_root)
                if worktrees_state == "unknown" or worktrees_root.is_symlink():
                    raise OSError(f"cannot inspect managed worktree root {worktrees_root}")

                labels: set[str] = set()
                if worktrees_state == "present":
                    try:
                        with os.scandir(worktrees_root) as entries:
                            for entry in entries:
                                if deadline is not None and time.monotonic() >= deadline:
                                    raise TimeoutError(
                                        "sweep deadline expired while scanning worktree roots"
                                    )
                                if entry.name.startswith("."):
                                    continue
                                if entry.is_symlink():
                                    errors.append(
                                        f"{entry.path}: skipping symlinked managed worktree entry"
                                    )
                                    continue
                                if entry.is_dir(follow_symlinks=False):
                                    labels.add(entry.name)
                    except OSError as exc:
                        raise OSError(
                            f"cannot inspect managed worktree layouts under {worktrees_root}: {exc}"
                        ) from exc

                lock_root = registry_root / "goalflight-worktree-seat-locks"
                lock_root_state = goalflight_fs.path_presence(lock_root)
                if lock_root_state == "unknown" or lock_root.is_symlink():
                    raise OSError(f"cannot inspect worktree slot lock root {lock_root}")
                if lock_root_state == "present":
                    try:
                        with os.scandir(lock_root) as entries:
                            for entry in entries:
                                if deadline is not None and time.monotonic() >= deadline:
                                    raise TimeoutError(
                                        "sweep deadline expired while scanning worktree locks"
                                    )
                                if entry.name.startswith("."):
                                    continue
                                if entry.is_symlink():
                                    raise OSError(
                                        f"worktree slot lock layout is a symlink: {entry.path}"
                                    )
                                if entry.is_dir(follow_symlinks=False):
                                    labels.add(entry.name)
                    except OSError as exc:
                        raise OSError(
                            f"cannot inspect worktree slot lock layouts under {lock_root}: {exc}"
                        ) from exc

                if ring_label is None:
                    # Old flat archive paths were shared by direct and legacy
                    # rings, so protect every supported stash location.
                    seats = [worktrees_root / seat_name]
                    seats.extend(
                        worktrees_root / label / seat_name
                        for label in sorted(labels)
                    )
                else:
                    seats = [worktrees_root / ring_label / seat_name]
                stash_roots = [
                    goalflight_worktree_pool._remint_stash_root(seat)
                    for seat in seats
                ]
                lock_paths = {
                    goalflight_worktree_pool._candidate_lock_path(
                        project_root.resolve(),
                        seat.resolve(strict=False),
                        managed_root=managed_root,
                        registry_root=registry_root,
                    )
                    for seat in seats
                }
                known_locks: list[Path] = []
                for lock_path in sorted(lock_paths, key=os.fspath):
                    lock_state = goalflight_fs.path_presence(lock_path)
                    if lock_state == "unknown":
                        raise OSError(f"cannot inspect worktree slot lock {lock_path}")
                    if lock_state == "present":
                        known_locks.append(lock_path)
                if not known_locks:
                    raise OSError("no existing worktree slot lock could be established")

                for lock_path in known_locks:
                    if deadline is not None and time.monotonic() >= deadline:
                        raise TimeoutError("sweep deadline expired while acquiring slot locks")
                    fd = goalflight_worktree_pool._open_registered_lock(
                        lock_path,
                        goalflight_worktree_pool._lock_open_flags() & ~os.O_CREAT,
                        registry_root=registry_root,
                        allow_create=False,
                        allow_unregistered=True,
                        registration_deadline=deadline,
                    )
                    lock_file = locks.enter_context(
                        os.fdopen(fd, "r+", encoding="utf-8")
                    )
                    try:
                        fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                    except BlockingIOError as exc:
                        raise BlockingIOError(
                            f"worktree slot lock is busy: {lock_path}"
                        ) from exc

                for stash_root in stash_roots:
                    stash_state = goalflight_fs.path_presence(stash_root)
                    if stash_state == "unknown":
                        raise OSError(
                            f"cannot inspect pending remint stash {stash_root}"
                        )
                    if stash_state == "present":
                        raise BlockingIOError(
                            f"pending remint stash exists at {stash_root}"
                        )
                if deadline is not None and time.monotonic() >= deadline:
                    raise TimeoutError("sweep deadline expired before archive pruning")
                slot_ambiguous: list[Path] = []
                slot_candidates: list[Path] = []
                slot_eligible: list[Path] = []
                try:
                    pruned += goalflight_worktree_pool._prune_remint_archives(
                        archive_slot,
                        project_root=project_root,
                        ring_label=ring_label,
                        deadline=deadline,
                        dry_run=dry_run,
                        ambiguous_archives=slot_ambiguous if evict is None else None,
                        prune_candidates=slot_candidates,
                        eviction_candidates=slot_eligible,
                        evict=evict,
                    )
                finally:
                    # Only credit actual removals (or simulated ones in dry runs).
                    excess -= sum(sizes.get(path, 0) for path in slot_candidates)
                    for path in slot_eligible:
                        eligible[path] = (project_root, registry_root, managed_root, ring_label)
                    if ambiguous_archives is not None:
                        ambiguous_archives.extend(slot_ambiguous)
                    if prune_candidates is not None:
                        prune_candidates.extend(slot_candidates)
                for path in slot_ambiguous:
                    try:
                        size = allocated_tree_bytes(path, deadline=deadline)
                        errors.append(
                            f"{path}: ambiguous remint archive retained; "
                            f"allocated_bytes={size}"
                        )
                    except (OSError, TimeoutError, _TreeWalkLimitExceeded) as exc:
                        errors.append(
                            f"{path}: ambiguous remint archive retained; "
                            f"allocated bytes unknown: {exc}"
                        )
            except (OSError, TimeoutError, goalflight_worktree_pool.WorktreeSeatError) as exc:
                errors.append(f"{archive_slot}: skipping remint archive prune: {exc}")
                if skipped_archives is not None:
                    try:
                        with os.scandir(archive_slot) as entries:
                            for entry in entries:
                                if deadline is not None and time.monotonic() >= deadline:
                                    break
                                if (
                                    not entry.is_symlink()
                                    and entry.is_dir(follow_symlinks=False)
                                    and re.fullmatch(
                                        r"\d{8}T\d{6}\.\d{6}Z", entry.name,
                                    )
                                ):
                                    skipped_archives.append(Path(entry.path))
                    except OSError as scan_exc:
                        errors.append(
                            f"{archive_slot}: cannot measure skipped archive group: {scan_exc}"
                        )
            finally:
                locks.close()

    for group in groups:
        prune_slots(*group)

    # Reacquire each slot before eviction. A newly busy slot or failed
    # removal leaves the excess unchanged, so the next candidate is tried.
    for path in sorted(eligible, key=lambda item: (item.name, item)):
        if excess <= 0 or deadline_expired(path, "remint archive eviction"):
            break
        project_root, registry_root, managed_root, ring_label = eligible[path]
        prune_slots(project_root, registry_root, managed_root,
                    [(path.parent, path.parent.name, ring_label)], evict=path)
    return pruned


def _remint_archive_path_bytes(
    paths: list[Path], *, deadline: float | None, errors: list[str], label: str,
) -> int:
    total = 0
    for path in paths:
        if deadline is not None and time.monotonic() >= deadline:
            errors.append(f"{path}: sweep deadline expired; skipping {label} byte measurement")
            break
        try:
            total += allocated_tree_bytes(path, deadline=deadline)
        except (OSError, TimeoutError, _TreeWalkLimitExceeded) as exc:
            errors.append(f"{path}: cannot measure {label} bytes: {exc}")
    return total


def _dry_run_remint_archive_fleet(
    ledger_dir: Path, *, deadline: float | None, errors: list[str],
) -> dict[str, int]:
    import goalflight_worktree_gc

    index = goalflight_worktree_gc.ledger_index_for_dir(ledger_dir, deadline=deadline)
    errors.extend(index.unreadable)
    roots = _project_roots(list(index.records), errors, deadline=deadline)
    ambiguous: list[Path] = []
    candidates: list[Path] = []
    skipped: list[Path] = []
    _prune_remint_archive_fleet(
        roots,
        deadline=deadline,
        errors=errors,
        dry_run=True,
        ambiguous_archives=ambiguous,
        prune_candidates=candidates,
        skipped_archives=skipped,
    )
    archive_root = Path.home() / ".goal-flight" / "remint-archive"
    import goalflight_worktree_pool

    repository_names = {
        goalflight_worktree_pool._remint_archive_slot_root(
            project_root, project_root / "worktrees" / "s-1",
        ).relative_to(archive_root).parts[0]: str(project_root)
        for project_root in roots
    }
    repository_paths: dict[str, dict[str, int]] = {}
    totals = {
        "eligible_bytes": 0,
        "ambiguous_bytes": 0,
        "skipped_bytes": 0,
    }
    for label, paths in (
        ("eligible_bytes", candidates),
        ("ambiguous_bytes", ambiguous),
        ("skipped_bytes", skipped),
    ):
        for path in paths:
            try:
                archive_key = path.relative_to(archive_root).parts[0]
                key = repository_names.get(archive_key, archive_key)
            except (ValueError, IndexError):
                key = "unknown"
            amounts = repository_paths.setdefault(key, {
                "eligible_bytes": 0,
                "ambiguous_bytes": 0,
                "skipped_bytes": 0,
            })
            try:
                size = allocated_tree_bytes(path, deadline=deadline)
                amounts[label] += size
                totals[label] += size
            except (OSError, TimeoutError, _TreeWalkLimitExceeded) as exc:
                errors.append(f"{path}: cannot measure {label}: {exc}")
    return {
        "would_prune_count": len(candidates),
        "would_free_bytes": totals["eligible_bytes"],
        "ambiguous_count": len(ambiguous),
        "ambiguous_bytes": totals["ambiguous_bytes"],
        "skipped_count": len(skipped),
        "skipped_bytes": totals["skipped_bytes"],
        "repositories": repository_paths,
    }

def _expire_trace_archives(project_root: Path, *, now: dt.datetime) -> int:
    root = project_root / "docs-private" / "traces"
    if root.is_symlink() or not root.is_dir():
        return 0
    removed = 0
    for bucket in root.iterdir():
        if bucket.is_symlink() or not bucket.is_dir():
            continue
        try:
            archived = dt.datetime.strptime(bucket.name, "%Y-%m-%d").replace(tzinfo=dt.timezone.utc)
        except ValueError:
            continue
        if now - archived <= dt.timedelta(days=TRACE_RETENTION_DAYS):
            continue
        try:
            shutil.rmtree(bucket)
        except OSError:
            continue
        removed += 1
    return removed

def _prune_task_store_snapshots() -> int:
    import goalflight_task
    stores = goalflight_task.resolve_state_base_dir() / "task-stores"
    if stores.is_symlink() or not stores.is_dir():
        return 0
    removed = 0
    for store in stores.iterdir():
        if store.is_symlink() or not store.is_dir():
            continue
        log_dir = store / "docs-private" / "log"
        if log_dir.is_dir() and not log_dir.is_symlink():
            removed += goalflight_task.prune_task_store_snapshots(log_dir)
    return removed


@contextlib.contextmanager
def _measure_external_commands():
    commands = {
        name: {"calls": 0, "wall_seconds": 0.0}
        for name in ("ps", "lsof", "git")
    }
    lock = threading.Lock()
    original_run = subprocess.run
    original_bounded_run = goalflight_subprocess.run_with_deadline

    def measure_run(original, args, positional, kwargs):
        if isinstance(args, (list, tuple)) and args:
            executable = os.fsdecode(args[0])
        elif isinstance(args, str):
            executable = args.split(None, 1)[0] if args.split(None, 1) else ""
        else:
            executable = ""
        name = Path(executable).name
        if name not in commands:
            return original(args, *positional, **kwargs)
        started = time.monotonic()
        try:
            return original(args, *positional, **kwargs)
        finally:
            elapsed = time.monotonic() - started
            with lock:
                commands[name]["calls"] += 1
                commands[name]["wall_seconds"] += elapsed

    def measured_run(args, *positional, **kwargs):
        return measure_run(original_run, args, positional, kwargs)

    def measured_bounded_run(args, *positional, **kwargs):
        if kwargs.get("deadline") is None:
            return original_bounded_run(args, *positional, **kwargs)
        return measure_run(original_bounded_run, args, positional, kwargs)

    subprocess.run = measured_run
    goalflight_subprocess.run_with_deadline = measured_bounded_run
    try:
        yield commands
    finally:
        subprocess.run = original_run
        goalflight_subprocess.run_with_deadline = original_bounded_run


def _children_cpu_seconds() -> float | None:
    if resource is None:
        return None
    try:
        usage = resource.getrusage(resource.RUSAGE_CHILDREN)
    except (AttributeError, OSError, ValueError):
        return None
    return float(usage.ru_utime + usage.ru_stime)


def _run_sweep_body_impl(
    *,
    homes_dir: Path,
    ledger_dir: Path,
    now: dt.datetime,
    identity_probe: IdentityProbe,
    on_retention_finished: Callable[[], None] | None = None,
    measurements: dict[str, Any],
    dispatch_gc_apply: bool = False,
    scratch_days: int = DISPATCH_GC_SCRATCH_DAYS,
    tail_days: int = DISPATCH_GC_TAIL_DAYS,
    deadline: float | None = None,
) -> dict[str, Any]:
    sweep_started = time.monotonic()
    sweep_cpu_started = time.process_time()
    import goalflight_worktree_gc
    import goalflight_worktree_pool
    import goalflight_seat_dedupe
    timings: dict[str, Any] = {"cpu": {}}
    for name in ("traces", "read_only", "gc", "snapshots", "dedupe"):
        timings[name] = 0.0
        timings["cpu"][name] = 0.0
    phase_order = ("home", "artifact_scan", "read_only", "dedupe", "gc_remint")
    retention_slices = dict(_SWEEP_RETENTION_PHASE_BUDGET_SECONDS)
    phase_slices = {
        **retention_slices,
        "read_only": _SWEEP_READ_ONLY_SLICE_SECONDS,
        "dedupe": _SWEEP_DEDUPE_SLICE_SECONDS,
        "gc_remint": _SWEEP_GC_REMINT_SLICE_SECONDS,
    }

    def phase_deadline(seconds: float) -> float | None:
        if deadline is None:
            return None
        return min(deadline, time.monotonic() + seconds)

    deadline_skipped: list[str] = []
    errors: list[str] = []
    artifacts: dict[str, Any] | None = None
    home_phase_deadline: float | None = None
    read_only_started = sweep_started
    read_only_deadline: float | None = None
    gc_deadline: float | None = None
    cwd_snapshot_count = 0
    fresh_cwd_snapshot_count = 0
    cwd_census_deadline = deadline if deadline is not None else float("inf")
    cwd_snapshot: list[tuple[int, str]] | None = None
    cwd_snapshot_at: float | None = None

    def process_cwd_census() -> list[tuple[int, str]] | None:
        nonlocal cwd_snapshot, cwd_snapshot_at, cwd_snapshot_count
        current = time.monotonic()
        if current >= cwd_census_deadline:
            return None
        if (
            cwd_snapshot_at is None
            or current - cwd_snapshot_at > _SWEEP_CWD_SNAPSHOT_MAX_AGE_SECONDS
        ):
            timeout_s = min(30.0, cwd_census_deadline - current)
            cwd_snapshot = goalflight_worktree_pool._process_cwd_snapshot(
                timeout_s=timeout_s,
                deadline=cwd_census_deadline,
            )
            cwd_snapshot_at = time.monotonic()
            cwd_snapshot_count += 1
        return cwd_snapshot

    def fresh_process_cwd_census() -> list[tuple[int, str]] | None:
        nonlocal fresh_cwd_snapshot_count
        current = time.monotonic()
        if current >= cwd_census_deadline:
            fresh_cwd_snapshot_count += 1
            return None
        fresh_cwd_snapshot_count += 1
        return goalflight_worktree_pool._process_cwd_snapshot(
            timeout_s=min(30.0, cwd_census_deadline - current),
            deadline=cwd_census_deadline,
        )

    scratch_phase = None
    gc_ledger_index = goalflight_worktree_gc.LedgerIndex([], [])
    records: list[dict[str, Any]] = []
    roots: list[Path] = []
    context_loaded = False

    def load_project_context(context_deadline: float | None) -> None:
        nonlocal gc_ledger_index, records, roots, context_loaded
        if context_loaded:
            return
        ledger_started = time.monotonic()
        if _deadline_reached(context_deadline):
            gc_ledger_index = goalflight_worktree_gc.LedgerIndex(
                [], ["phase budget reached before worktree GC ledger scan"],
            )
            records = []
            deadline_skipped.append("worktree GC ledger scan")
        else:
            gc_ledger_index = goalflight_worktree_gc.ledger_index_for_dir(
                ledger_dir, deadline=context_deadline,
            )
            records = list(gc_ledger_index.records)
        measurements["second_ledger_read"] = {
            "calls": 1,
            "wall_seconds": time.monotonic() - ledger_started,
            "records": len(records),
            "unreadable": len(gc_ledger_index.unreadable),
        }
        roots_started = time.monotonic()
        if _deadline_reached(context_deadline):
            roots = []
            deadline_skipped.append("worktree roots")
        else:
            roots = sorted(
                _project_roots(records, errors, deadline=context_deadline),
                key=os.fspath,
            )
        measurements["project_root_discovery"] = {
            "calls": 1,
            "wall_seconds": time.monotonic() - roots_started,
            "roots": len(roots),
        }
        context_loaded = True

    remint_archives_pruned = 0
    ambiguous_archive_paths: list[Path] = []
    remint_archives_ambiguous_bytes = 0
    pools = 0
    traces = worktree_gc = snapshots = 0
    worktree_gc_removals: list[str] = []
    pool_seat_retirement: dict[str, Any] = {"repositories": [], "errors": []}
    copy_on_write: dict[str, Any] = {
        "seats_scanned": 0, "files_cloned": 0, "bytes_shared": 0,
        "errors": [], "skip_counts": goalflight_seat_dedupe._new_skip_counts(),
    }
    traces = worktree_gc = 0
    loop_max: dict[str, tuple[float, str]] = {
        name: (0.0, "") for name in ("traces", "read_only", "gc")
    }
    timings["snapshots"] = timings.get("snapshots", 0.0)

    def run_retention(group_deadline: float | None) -> None:
        nonlocal artifacts, home_phase_deadline
        home_phase_deadline = None
        artifacts = _run_dispatch_retention(
            homes_dir=homes_dir, ledger_dir=ledger_dir, now=now,
            identity_probe=identity_probe, timings=timings,
            dispatch_gc_apply=dispatch_gc_apply,
            scratch_days=scratch_days, tail_days=tail_days,
            include_housekeeping=True, scratch_phase=scratch_phase,
            phase_slices=retention_slices if group_deadline is not None else None,
            deadline=group_deadline,
            sweep_deadline=deadline,
        )
        for reason in ("scratch_delete_failed", "dispatch_id_roster_unavailable"):
            count = int((artifacts.get("kept_reasons") or {}).get(reason, 0))
            if count:
                errors.append(
                    f"{reason}: {count} dispatch scratch path(s) retained"
                )
        deadline_skipped.extend(artifacts.get("deadline_skipped", []))
        if on_retention_finished is not None and not _deadline_reached(deadline):
            on_retention_finished()

    def run_read_only(read_only_deadline: float | None) -> None:
        nonlocal pools, read_only_started, cwd_census_deadline
        read_only_started = time.monotonic()
        load_project_context(read_only_deadline)
        cwd_census_deadline = (
            read_only_deadline if read_only_deadline is not None else float("inf")
        )
        if _deadline_reached(read_only_deadline):
            deadline_skipped.append("read-only pool census")
            return
        for root_index, root in enumerate(roots):
            if _deadline_reached(read_only_deadline):
                deadline_skipped.extend(
                    f"read-only pool {path}" for path in roots[root_index:]
                )
                break
            if not (root / ".git").exists():
                continue
            stage_started = time.monotonic()
            stage_cpu_started = time.process_time()
            try:
                cwd_kwargs = {}
                if deadline is not None:
                    cwd_kwargs = {
                        "process_cwd_census": process_cwd_census,
                        "fresh_process_cwd_census": fresh_process_cwd_census,
                    }
                goalflight_worktree_pool.reap_read_only_worktrees(
                    root, deadline=read_only_deadline,
                    **cwd_kwargs,
                )
                pools += 1
            except Exception as exc:
                errors.append(f"{root}: read-only pool: {type(exc).__name__}: {exc}")
            stage_elapsed = time.monotonic() - stage_started
            stage_cpu_elapsed = time.process_time() - stage_cpu_started
            timings["read_only"] += stage_elapsed
            timings["cpu"]["read_only"] += stage_cpu_elapsed

    def run_dedupe(current_dedupe_deadline: float | None) -> None:
        nonlocal copy_on_write, cwd_census_deadline
        load_project_context(current_dedupe_deadline)
        cwd_census_deadline = (
            current_dedupe_deadline
            if current_dedupe_deadline is not None else float("inf")
        )

        def dedupe_identity_probe(
            record: dict[str, Any], dedupe_deadline: float,
        ) -> tuple[bool, str]:
            if identity_probe is goalflight_ledger.identity_matches:
                return goalflight_ledger._identity_matches_before_deadline(
                    record, dedupe_deadline,
                )
            return identity_probe(record)

        dedupe_identity_snapshot = None
        if identity_probe is goalflight_ledger.identity_matches:
            dedupe_identity_snapshot = lambda rows, dedupe_deadline: _identity_snapshot_probe(
                rows, identity_probe, deadline=dedupe_deadline,
            )
        dedupe_project_timings: dict[Path, float] = {}
        stage_started = time.monotonic()
        stage_cpu_started = time.process_time()
        if not _deadline_reached(current_dedupe_deadline):
            copy_on_write = goalflight_seat_dedupe._dedupe_pools(
                roots, records=records, identity_probe=dedupe_identity_probe,
                identity_inactive=_identity_inactive,
                project_timings=dedupe_project_timings,
                identity_snapshot_probe=dedupe_identity_snapshot,
                deadline=current_dedupe_deadline,
            )
        else:
            deadline_skipped.append("seat dedupe")
        timings["dedupe"] = time.monotonic() - stage_started
        timings["cpu"]["dedupe"] = time.process_time() - stage_cpu_started
        if dedupe_project_timings:
            dedupe_root, dedupe_duration = max(
                dedupe_project_timings.items(), key=lambda item: item[1],
            )
            loop_max["dedupe"] = (dedupe_duration, str(dedupe_root))

    def run_gc_remint(current_gc_deadline: float | None) -> None:
        nonlocal traces, worktree_gc, snapshots, remint_archives_pruned
        nonlocal remint_archives_ambiguous_bytes, cwd_census_deadline
        nonlocal pool_seat_retirement
        load_project_context(current_gc_deadline)
        cwd_census_deadline = (
            current_gc_deadline if current_gc_deadline is not None else float("inf")
        )
        if _deadline_reached(current_gc_deadline):
            deadline_skipped.append("remint archives")
        else:
            worktree_paths_by_root: dict[Path, set[Path]] = {}
            for record in records:
                raw_root = record.get("project_root")
                raw_path = record.get("worktree_path") or record.get("worker_cwd")
                if not isinstance(raw_root, str) or not isinstance(raw_path, str):
                    continue
                try:
                    record_root = Path(raw_root).expanduser().resolve(strict=False)
                    recorded_path = Path(raw_path).expanduser()
                    if recorded_path.is_symlink():
                        continue
                    worktree_path = recorded_path.resolve(strict=False)
                except (OSError, RuntimeError):
                    continue
                if not goalflight_worktree_pool.is_pool_seat_path(worktree_path.name):
                    continue
                matching_roots = [
                    root for root in roots
                    if record_root == root.resolve(strict=False)
                    or record_root.is_relative_to(root.resolve(strict=False))
                ]
                if matching_roots:
                    owner_root = max(matching_roots, key=lambda root: len(root.parts))
                    worktree_paths_by_root.setdefault(owner_root, set()).add(worktree_path)
            remint_archives_pruned = _prune_remint_archive_fleet(
                set(roots), deadline=current_gc_deadline, errors=errors,
                ambiguous_archives=ambiguous_archive_paths,
            )
            _prune_seat_payload_stashes(
                set(roots), now=now, deadline=current_gc_deadline, errors=errors,
                worktree_paths_by_root=worktree_paths_by_root,
            )
        remint_archives_ambiguous_bytes = _remint_archive_path_bytes(
            ambiguous_archive_paths, deadline=current_gc_deadline,
            errors=errors, label="ambiguous archive",
        )
        if _deadline_reached(current_gc_deadline):
            deadline_skipped.append("pool seat expiry")
        else:
            stage_started = time.monotonic()
            stage_cpu_started = time.process_time()
            try:
                pool_seat_retirement = goalflight_worktree_pool.retire_expired_pool_seats(
                    roots,
                    apply=True,
                    now=now.timestamp(),
                    deadline=current_gc_deadline,
                )
                errors.extend(pool_seat_retirement.get("errors", []))
            except Exception as exc:
                pool_seat_retirement = {
                    "repositories": [],
                    "errors": [f"pool seat expiry: {type(exc).__name__}: {exc}"],
                }
                errors.extend(pool_seat_retirement["errors"])
            timings["gc"] += time.monotonic() - stage_started
            timings["cpu"]["gc"] += time.process_time() - stage_cpu_started
        for root_index, root in enumerate(roots):
            if _deadline_reached(current_gc_deadline):
                deadline_skipped.extend(
                    f"project root {path} and its remaining sweep stages"
                    for path in roots[root_index:]
                )
                break
            stage_started = time.monotonic()
            stage_cpu_started = time.process_time()
            traces += _expire_trace_archives(root, now=now)
            stage_elapsed = time.monotonic() - stage_started
            stage_cpu_elapsed = time.process_time() - stage_cpu_started
            timings["traces"] += stage_elapsed
            timings["cpu"]["traces"] += stage_cpu_elapsed
            loop_max["traces"] = max(
                loop_max.get("traces", (0.0, "")), (stage_elapsed, str(root)),
            )
            if _deadline_reached(current_gc_deadline):
                deadline_skipped.append(f"worktree GC for {root}")
                continue
            if not (root / ".git").exists():
                continue
            stage_started = time.monotonic()
            stage_cpu_started = time.process_time()
            try:
                gc_stdout = io.StringIO()
                gc_stderr = io.StringIO()
                cwd_kwargs = {}
                if deadline is not None:
                    cwd_kwargs = {
                        "_process_cwd_census": process_cwd_census,
                        "_fresh_process_cwd_census": fresh_process_cwd_census,
                    }
                with contextlib.redirect_stdout(gc_stdout), contextlib.redirect_stderr(gc_stderr):
                    result = goalflight_worktree_gc.main(
                        [str(root), "--ledger-dir", str(ledger_dir), "--apply", "--json"],
                        goalflight_managed_only=True,
                        _exclude_pool_seats=True,
                        _initial_ledger_index=gc_ledger_index,
                        deadline=current_gc_deadline,
                        **cwd_kwargs,
                    )
                try:
                    report = json.loads(gc_stdout.getvalue())
                except json.JSONDecodeError:
                    report = {}
                worktree_gc_removals.extend(
                    entry["path"] for entry in report.get("entries", [])
                    if entry.get("outcome") in {"removed", "pruned"}
                    and isinstance(entry.get("path"), str)
                )
                if result == 0:
                    worktree_gc += 1
                else:
                    details = []
                    for entry in report.get("entries", []):
                        if entry.get("outcome") == "failed":
                            detail = entry.get("error") or entry.get("reason") or "failed without detail"
                            details.append(f"{entry.get('path', root)}: {detail}")
                    if not details and gc_stderr.getvalue().strip():
                        details.append(gc_stderr.getvalue().strip())
                    if not details:
                        details.append(f"exited {result}")
                    errors.extend(f"{root}: worktree GC: {detail}" for detail in details)
            except Exception as exc:
                errors.append(f"{root}: worktree GC: {type(exc).__name__}: {exc}")
            stage_elapsed = time.monotonic() - stage_started
            stage_cpu_elapsed = time.process_time() - stage_cpu_started
            timings["gc"] += stage_elapsed
            timings["cpu"]["gc"] += stage_cpu_elapsed
            loop_max["gc"] = max(
                loop_max.get("gc", (0.0, "")), (stage_elapsed, str(root)),
            )
            if _deadline_reached(current_gc_deadline):
                deadline_skipped.append(f"remaining worktree GC candidates for {root}")
        if not _deadline_reached(current_gc_deadline):
            stage_started = time.monotonic()
            stage_cpu_started = time.process_time()
            snapshots = _prune_task_store_snapshots()
            timings["snapshots"] = time.monotonic() - stage_started
            timings["cpu"]["snapshots"] = time.process_time() - stage_cpu_started
        else:
            timings["snapshots"] = 0.0
            timings["cpu"]["snapshots"] = 0.0
            deadline_skipped.append("task snapshots")

    retention_ran = False
    for phase in phase_order:
        if phase in {"home", "artifact_scan"}:
            if retention_ran:
                continue
            group_seconds = sum(retention_slices.values())
            group_deadline = phase_deadline(group_seconds)
            if not _deadline_reached(group_deadline):
                run_retention(group_deadline)
            else:
                # The expired helper returns a complete, explicitly unmeasured
                # report; a bare zero-count placeholder would look like success.
                run_retention(group_deadline)
            retention_ran = True
        elif phase == "read_only":
            read_only_deadline = phase_deadline(phase_slices[phase])
            if not _deadline_reached(read_only_deadline):
                run_read_only(read_only_deadline)
            else:
                deadline_skipped.append("read-only pool census")
        elif phase == "dedupe":
            dedupe_deadline = phase_deadline(phase_slices[phase])
            if not _deadline_reached(dedupe_deadline):
                run_dedupe(dedupe_deadline)
            else:
                deadline_skipped.append("seat dedupe")
        else:
            gc_deadline = phase_deadline(phase_slices[phase])
            if not _deadline_reached(gc_deadline):
                run_gc_remint(gc_deadline)
            else:
                deadline_skipped.append("worktree GC (no time remains at phase start)")

    measurements.setdefault("second_ledger_read", {
        "calls": 0, "wall_seconds": 0.0, "records": 0, "unreadable": 0,
    })
    measurements.setdefault("project_root_discovery", {
        "calls": 0, "wall_seconds": 0.0, "roots": 0,
    })
    if loop_max["traces"] == (0.0, "") and loop_max["gc"] == (0.0, ""):
        loop_max["dedupe"] = (0.0, "")
    loop_max["read_only"] = (timings["read_only"], "")
    timings.update({name: duration for name, (duration, _root) in loop_max.items()})
    timings.setdefault("dispatch_artifacts_scan", 0.0)
    timings.setdefault("legacy_scratch", 0.0)
    timings["read_only_started_at"] = read_only_started - sweep_started
    timings["codex_home_deadline_at"] = (
        home_phase_deadline - sweep_started if home_phase_deadline is not None else None
    )
    timings["total"] = time.monotonic() - sweep_started
    timings["cpu"]["total"] = time.process_time() - sweep_cpu_started
    measurements["cwd_snapshot_count"] = cwd_snapshot_count
    measurements["fresh_cwd_snapshot_count"] = fresh_cwd_snapshot_count
    timings["projects"] = {name: root for name, (_duration, root) in loop_max.items()}
    errors.extend(copy_on_write["errors"])
    deadline_reached = _deadline_reached(deadline)
    if deadline_reached and not deadline_skipped:
        deadline_skipped.append("remaining retention candidates")
    return {
        "artifacts": artifacts,
        "trace_buckets": traces,
        "read_only_pools": pools,
        "worktree_gc": worktree_gc,
        "worktree_gc_removals": worktree_gc_removals,
        "pool_seat_retirement": pool_seat_retirement,
        "copy_on_write": {
            key: copy_on_write[key]
            for key in ("seats_scanned", "files_cloned", "bytes_shared")
        },
        "copy_on_write_reasons": copy_on_write.get(
            "skip_counts", {"seats": {}, "files": {}},
        ),
        "snapshots": snapshots,
        "remint_archives_pruned": remint_archives_pruned,
        "remint_archives_ambiguous_count": len(ambiguous_archive_paths),
        "remint_archives_ambiguous_bytes": remint_archives_ambiguous_bytes,
        "cleanup_errors": errors,
        "timings": timings,
        "deadline_reached": deadline_reached,
        "deadline_skipped": deadline_skipped,
    }


def _run_sweep_body(
    *,
    homes_dir: Path,
    ledger_dir: Path,
    now: dt.datetime,
    identity_probe: IdentityProbe,
    on_retention_finished: Callable[[], None] | None = None,
    dispatch_gc_apply: bool = False,
    scratch_days: int = DISPATCH_GC_SCRATCH_DAYS,
    tail_days: int = DISPATCH_GC_TAIL_DAYS,
    deadline: float | None = None,
) -> dict[str, Any]:
    measurements: dict[str, Any] = {}
    children_cpu_before = _children_cpu_seconds()
    with _measure_external_commands() as commands:
        result = _run_sweep_body_impl(
            homes_dir=homes_dir,
            ledger_dir=ledger_dir,
            now=now,
            identity_probe=identity_probe,
            on_retention_finished=on_retention_finished,
            measurements=measurements,
            dispatch_gc_apply=dispatch_gc_apply,
            scratch_days=scratch_days,
            tail_days=tail_days,
            deadline=deadline,
        )
    children_cpu_after = _children_cpu_seconds()
    measurements["external_commands"] = commands
    measurements["children_cpu_seconds"] = (
        max(0.0, children_cpu_after - children_cpu_before)
        if children_cpu_before is not None and children_cpu_after is not None
        else None
    )
    result["_measurements"] = measurements
    return result

def run_retention_sweep(
    *, homes_dir: Path, ledger_dir: Path, now: dt.datetime | None = None,
    identity_probe: IdentityProbe | None = None, dispatch_gc_apply: bool = False,
    force: bool = False,
    scratch_days: int = DISPATCH_GC_SCRATCH_DAYS,
    tail_days: int = DISPATCH_GC_TAIL_DAYS,
) -> dict[str, Any]:
    """Run the full sweep under one nonblocking, hourly flock."""
    if fcntl is None:
        return {"ran": False, "skipped": "flock_unavailable"}
    lock = goalflight_ledger.state_dir() / "retention-sweep.lock"
    lock.parent.mkdir(parents=True, exist_ok=True)
    existed = lock.exists()
    current = now or dt.datetime.now(dt.timezone.utc)
    current = current.replace(tzinfo=dt.timezone.utc) if current.tzinfo is None else current.astimezone(dt.timezone.utc)
    with lock.open("a+") as stream:
        try:
            fcntl.flock(stream.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return {"ran": False, "skipped": "already_running"}
        if not force and existed and time.time() - lock.stat().st_mtime < SWEEP_INTERVAL_S:
            return {"ran": False, "skipped": "recent_sweep"}
        def retention_finished() -> None:
            os.utime(lock, None)

        deadline = time.monotonic() + _SWEEP_TIMEOUT_SECONDS
        try:
            disk_free_before = shutil.disk_usage(Path.home()).free
        except OSError:
            disk_free_before = None
        result = _run_sweep_body(
                homes_dir=homes_dir,
                ledger_dir=ledger_dir,
                now=current,
                identity_probe=identity_probe or goalflight_ledger.identity_matches,
                on_retention_finished=retention_finished,
                dispatch_gc_apply=dispatch_gc_apply,
                scratch_days=scratch_days,
                tail_days=tail_days,
                deadline=deadline,
            )
        configured_ledger_dir = goalflight_ledger.runs_dir(create=False)
        if ledger_dir.resolve(strict=False) != configured_ledger_dir.resolve(strict=False):
            result["ledger_archive"] = {
                "moved": 0,
                "skipped": 0,
                "reason": "custom_ledger_dir",
            }
        else:
            # This hourly sweep is the existing automatic retention schedule;
            # the archive CLI had no scheduled caller, leaving runs.d unbounded.
            try:
                result["ledger_archive"] = goalflight_ledger.archive_terminal_records(
                    now=current, deadline=deadline,
                )
            except Exception as exc:
                archive_error = (
                    f"dispatch ledger archive failed: {type(exc).__name__}: {exc}"
                )
                result["ledger_archive"] = {"error": archive_error}
                result.setdefault("cleanup_errors", []).append(archive_error)
        try:
            disk_free_after = shutil.disk_usage(Path.home()).free
        except OSError:
            disk_free_after = None
        result["df_delta_bytes"] = (
            disk_free_after - disk_free_before
            if isinstance(disk_free_before, int)
            and isinstance(disk_free_after, int)
            else None
        )
        if result.get("deadline_reached"):
            os.utime(lock, (0, 0))
        return {"ran": True, **result}

def _format_bytes(value: int) -> str:
    amount = float(value)
    for unit in ("B", "KiB", "MiB", "GiB", "TiB"):
        if amount < 1024 or unit == "TiB": return f"{amount:.1f} {unit}"
        amount /= 1024
    raise AssertionError("unreachable")


def _format_dispatch_gc_report(report: dict[str, Any]) -> str:
    lines = [
        f"dispatch artifact retention ({report.get('mode', 'dry-run')}): "
        f"scratch_days={report.get('scratch_days', DISPATCH_GC_SCRATCH_DAYS)} "
        f"tail_days={report.get('tail_days', DISPATCH_GC_TAIL_DAYS)}",
    ]
    for name, values in report.get("classes", {}).items():
        lines.append(
            f"  {name.replace('_', '-')}: count={values['count']} "
            f"bytes={_format_bytes(values['bytes'])}"
        )
    lines.append(f"  mtime-fallback: count={report.get('mtime_fallback_count', 0)}")
    if report.get("removed_count") or report.get("compressed_count"):
        lines.append(
            f"  applied: removed={report.get('removed_count', 0)} "
            f"compressed={report.get('compressed_count', 0)} "
            f"source-bytes={_format_bytes(report.get('compressed_bytes', 0))}"
        )
    lines.extend(f"  error: {error}" for error in report.get("errors", []))
    return "\n".join(lines)

def _report_sweep_errors(errors: list[str]) -> bool:
    counts: dict[str, int] = {}
    for error in set(errors):
        if error.startswith("non_git_project_roots:"):
            reason, _, count = error.partition(":")
            counts[reason] = max(counts.get(reason, 0), int(count))
            continue
        reason = next((label for phrase, label in (
            ("pinned dispatch lineage is incomplete", "pinned_lineage_incomplete"),
            ("missing lineage", "missing_lineage"),
            ("project root is missing", "project_root_missing"),
            ("project root", "project_root_unreadable"),
            ("keep refs unreadable", "keep_refs_unreadable"),
            ("malformed keep ref listing", "keep_refs_unreadable"),
            ("pin snapshot timeout", "pin_snapshot_timeout"),
            ("pin file", "pin_file_unreadable"),
            ("tail compression failed", "tail_compression_failed"),
        ) if phrase in error), "cleanup_error")
        _count_reason(counts, reason)
    if counts:
        print(f"retention errors by reason: {json.dumps(counts, sort_keys=True)}", file=sys.stderr)
    return bool(counts)

def _format_scratch_summary(payload: dict[str, Any]) -> str:
    low_space = payload.get("scratch_low_space")
    floor_state = "unknown" if low_space is None else "below" if low_space else "clear"
    free_bytes = payload.get("scratch_free_bytes")
    free_text = _format_bytes(free_bytes) if isinstance(free_bytes, int) else "unknown"
    idle_hours = payload.get("scratch_minimum_idle_seconds", 0) / 3600
    warnings = payload.get("scratch_size_warnings", {})
    large_text = ",".join(
        f"{dispatch_id}:{_format_bytes(size)}"
        for dispatch_id, size in sorted(warnings.items())
    ) or "none"
    kept = json.dumps(payload.get("scratch_kept_reasons", {}), sort_keys=True)
    decided = max(1, int(payload.get("scratch_decided_count", 0)))
    timings = payload.get("scratch_step_timings", {})
    step_names = (
        ("census_refresh", "census"),
        ("batch_evidence_refresh", "batch-evidence"),
        ("identity_snapshot", "identity-snapshot"),
        ("identity_checks", "identity"),
        ("ledger_signature_reads", "ledger-signature"),
        ("locks", "locks"),
        ("tree_walk", "tree-walk"),
        ("removal", "removal"),
    )
    steps = ",".join(
        f"{label}:{timings.get(name, {}).get('count', 0)}/"
        f"{timings.get(name, {}).get('seconds', 0.0):.1f}s("
        f"{timings.get(name, {}).get('seconds', 0.0) / decided:.3f}s/candidate)"
        for name, label in step_names
    )
    return (
        f"floor={floor_state} free={free_text}/"
        f"{_format_bytes(payload.get('scratch_free_floor_bytes', DISPATCH_SCRATCH_FREE_SPACE_FLOOR_BYTES))} "
        f"idle={idle_hours:.1f}h large={large_text} kept={kept} "
        f"throughput=decided:{payload.get('scratch_decided_count', 0)} "
        f"deleted:{payload.get('scratch_deleted_count', 0)} "
        f"time:{payload.get('scratch_elapsed_seconds', 0.0):.1f}s steps={steps}"
    )


def _report_incomplete_codex_home_retention(report: dict[str, Any], *, mode: str) -> bool:
    if not report.get("incomplete"):
        return False
    kept = sum(report.get("kept_reasons", {}).values())
    print(
        "INCOMPLETE: codex-home-retention "
        f"reason={report.get('incomplete_reason', 'sweep_deadline')} "
        f"mode={mode} homes={report.get('home_count', 0)} "
        f"deleted={report.get('deleted_count', 0)}:{report.get('deleted_bytes', 0)} "
        f"would_delete={report.get('would_delete_count', 0)}:"
        f"{report.get('would_delete_bytes', 0)} kept={kept} "
        f"not_reached={report.get('not_reached_count', 0)} "
        f"resume_from={report.get('resume_from', 'unknown')}",
        file=sys.stderr,
    )
    return True

def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Report or run Goal Flight's bounded retention sweep.")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--dry-run", action="store_true", help="report actions without deleting or compressing")
    mode.add_argument("--delete", action="store_true", help="run the scheduled bounded sweep")
    mode.add_argument("--apply", action="store_true", help="apply the full retention sweep, including dispatch scratch/tails")
    parser.add_argument(
        "--final-checks", action="store_true",
        help="in dry-run mode, perform shared process census and per-home freshness checks",
    )
    parser.add_argument("--homes-only", action="store_true", help="run only Codex-home retention")
    parser.add_argument("--homes-dir", type=Path)
    parser.add_argument("--ledger-dir", type=Path)
    parser.add_argument("--scratch-days", type=int, default=DISPATCH_GC_SCRATCH_DAYS)
    parser.add_argument("--tail-days", type=int, default=DISPATCH_GC_TAIL_DAYS)
    parser.add_argument("--json", action="store_true", help="machine-readable output")
    return parser

def _clear_darwin_background_role() -> None:
    global _darwin_priority_warning_logged
    try:
        if sys.platform != "darwin":
            raise OSError("darwin process priority is unavailable on this platform")
        libc = ctypes.CDLL("/usr/lib/libSystem.B.dylib", use_errno=True)
        setpriority = libc.setpriority
        setpriority.argtypes = (ctypes.c_int, ctypes.c_int, ctypes.c_int)
        setpriority.restype = ctypes.c_int
        result = setpriority(4, 0, 0)  # PRIO_DARWIN_PROCESS
        if result != 0:
            error = ctypes.get_errno()
            raise OSError(error, os.strerror(error))
    except Exception as exc:
        if not _darwin_priority_warning_logged:
            print(f"retention sweep could not clear darwin background role: {exc}", file=sys.stderr)
            _darwin_priority_warning_logged = True

def _run_homes_only_with_watchdog(**kwargs: Any) -> dict[str, Any]:
    started = time.monotonic()
    slow_warning_logged = False
    stall_warning_logged = False

    def warn_if_slow() -> None:
        nonlocal slow_warning_logged
        elapsed = time.monotonic() - started
        if not slow_warning_logged and elapsed >= _HOME_RETENTION_SLOW_SECONDS:
            slow_warning_logged = True
            print(f"WARNING: codex-home-retention has run for {elapsed:.0f}s", file=sys.stderr)

    def stalled(_signum: int, _frame: Any) -> None:
        nonlocal stall_warning_logged
        if not stall_warning_logged:
            stall_warning_logged = True
            print(
                "WARNING: codex-home-retention made no progress for "
                f"{_HOME_RETENTION_STALL_SECONDS:.0f}s; continuing",
                file=sys.stderr,
            )

    def progress() -> None:
        nonlocal stall_warning_logged
        if threading.current_thread() is threading.main_thread() and hasattr(signal, "setitimer"):
            signal.setitimer(signal.ITIMER_REAL, _HOME_RETENTION_STALL_SECONDS)
        stall_warning_logged = False
        warn_if_slow()

    with cleanup_progress.reporting(progress):
        with _retention_alarm(_HOME_RETENTION_STALL_SECONDS, stalled):
            return _run_dispatch_retention(**kwargs, deadline=None, home_progress=progress)


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    run_apply = args.delete or args.apply
    incomplete_home_retention = False
    incomplete_retention = False
    if args.final_checks and run_apply:
        print("--final-checks is only available with --dry-run", file=sys.stderr)
        return 2
    if args.scratch_days < 0 or args.tail_days < 0:
        print("retention days must be nonnegative", file=sys.stderr)
        return 2
    homes_dir = args.homes_dir or default_homes_dir()
    ledger_dir = args.ledger_dir or goalflight_ledger.runs_dir(create=False)
    pass_started = time.monotonic()
    _clear_darwin_background_role()
    if args.homes_only:
        if fcntl is None:
            print("SKIP: homes-only retention: flock_unavailable")
            return 0
        lock = goalflight_ledger.state_dir() / "retention-sweep.lock"
        lock.parent.mkdir(parents=True, exist_ok=True)
        with lock.open("a+") as stream:
            try:
                fcntl.flock(stream.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                print("SKIP: homes-only retention: already_running")
                return 0
            # Explicit operator runs skip the hourly interval check, but share
            # the full sweep's lock through reconciliation and home removal.
            payload = _run_homes_only_with_watchdog(
                homes_dir=homes_dir, ledger_dir=ledger_dir,
                now=dt.datetime.now(dt.timezone.utc),
                identity_probe=goalflight_ledger.identity_matches,
                delete=run_apply, include_housekeeping=True, homes_only=True,
                final_checks=args.final_checks,
            )
        codex_homes = payload.get("codex_home_maintenance", {})
        incomplete_home_retention = _report_incomplete_codex_home_retention(
            codex_homes, mode=payload.get("mode", "dry-run"),
        )
        if args.json:
            print(json.dumps(payload, indent=2, sort_keys=True, default=str))
        else:
            print(json.dumps(payload["codex_home_maintenance"], sort_keys=True, default=str))
        return 1 if incomplete_home_retention else 0
    if run_apply:
        try:
            sweep = run_retention_sweep(
                homes_dir=homes_dir,
                ledger_dir=ledger_dir,
                dispatch_gc_apply=args.apply or periodic_dispatch_gc_enabled(),
                force=args.apply,
                scratch_days=args.scratch_days,
                tail_days=args.tail_days,
            )
        except OSError as exc:
            print(f"goalflight retention sweep could not start: {exc}", file=sys.stderr)
            return 1
        if not sweep.get("ran"):
            payload = {"schema": SCHEMA, "mode": "skipped", "budget_bytes": DISPATCH_ARTIFACT_BUDGET_BYTES, "skipped": sweep["skipped"]}
            print(f"retention sweep skipped: {sweep['skipped']}", file=sys.stderr)
        else:
            incomplete_home_retention = _report_incomplete_codex_home_retention(
                sweep.get("artifacts", {}).get("codex_home_maintenance", {}),
                mode="apply",
            )
            if sweep.get("deadline_reached"):
                skipped = json.dumps(sweep.get("deadline_skipped", []), sort_keys=True)
                print(f"retention sweep deadline reached; skipped={skipped}", file=sys.stderr)
            payload = {
                **sweep["artifacts"],
                "remint_archives_pruned": sweep.get("remint_archives_pruned", 0),
                "df_delta_bytes": sweep.get("df_delta_bytes"),
                "timings": sweep.get("timings", {}),
            }
            incomplete_retention = _report_sweep_errors([
                *sweep.get("cleanup_errors", []),
                *payload.get("dispatch_gc", {}).get("errors", []),
            ])
            if incomplete_retention:
                print(
                    "INCOMPLETE: retention sweep completed with cleanup errors",
                    file=sys.stderr,
                )
            df_delta = payload["df_delta_bytes"]
            df_delta_text = (
                "unknown"
                if not isinstance(df_delta, int)
                else f"{'+' if df_delta > 0 else ''}{_format_bytes(df_delta)}"
            )
            cow = sweep["copy_on_write"]
            duration = sweep.get("timings", {}).get("total", time.monotonic() - pass_started)
            import goalflight_seat_dedupe
            timings = sweep.get("timings", {})
            cpu_timings = timings.get("cpu", {})
            phase_names = (
                "dispatch_artifacts_scan", "legacy_scratch", "deletion", "gc",
                "read_only", "dedupe", "traces", "snapshots",
            )
            phase_wall = ",".join(
                f"{name}:{timings.get(name, 0.0):.1f}s" for name in phase_names
            )
            phase_cpu = ",".join(
                f"{name}:{cpu_timings.get(name, 0.0):.1f}s" for name in phase_names
            )
            codex_maintenance = payload.get("codex_home_maintenance", {})
            grok_archive = payload.get("grok_orphan_archive", {})
            ambiguous_count = sweep.get("remint_archives_ambiguous_count", 0)
            ambiguous_bytes = sweep.get("remint_archives_ambiguous_bytes", 0)
            codex_keep_reasons = json.dumps(codex_maintenance.get("kept_reasons", {}), sort_keys=True)
            budget_keep_reasons = json.dumps(payload.get("kept_reasons", {}), sort_keys=True)
            total_measurable = payload.get("budget_measurable", False)
            total_text = (
                _format_bytes(payload["total_allocated_bytes"])
                if total_measurable
                else f">={_format_bytes(payload['total_allocated_bytes'])}"
            )
            print(f"retention sweep: duration={duration:.1f}s phase_wall={phase_wall} phase_cpu={phase_cpu} files_walked={payload.get('files_walked', 0)} deleted={payload['deleted_count']} reclaimed={_format_bytes(payload['deleted_allocated_bytes'])} df_delta={df_delta_text} remint_archives_pruned={payload['remint_archives_pruned']} remint_archives_ambiguous={ambiguous_count}:{_format_bytes(ambiguous_bytes)} total={total_text} budget_measurable={total_measurable} budget_met={payload.get('budget_met', False)} budget_keep_reasons={budget_keep_reasons} scratch_deleted={payload['scratch_deleted_count']}:{_format_bytes(payload['scratch_deleted_bytes'])} legacy_deleted={payload['legacy_deleted_count']}:{_format_bytes(payload['legacy_deleted_bytes'])} legacy_would_delete={payload.get('legacy_would_delete_count', 0)}:{_format_bytes(payload.get('legacy_would_delete_bytes', 0))} legacy_kept={json.dumps(payload['legacy_kept_reasons'], sort_keys=True)} codex_deleted={codex_maintenance.get('deleted_count', 0)}:{_format_bytes(codex_maintenance.get('deleted_bytes', 0))} codex_not_reached={codex_maintenance.get('not_reached_count', 0)} harvest_decided={codex_maintenance.get('harvest_decided', 0)} codex_keep_reasons={codex_keep_reasons} grok_would_archive={grok_archive.get('would_archive_count', 0)}:{_format_bytes(grok_archive.get('would_archive_bytes', 0))} grok_archived={grok_archive.get('archived_count', 0)}:{_format_bytes(grok_archive.get('archived_bytes', 0))} grok_archive_files={_format_bytes(grok_archive.get('archive_file_bytes', 0))} grok_archive_refused={grok_archive.get('refused', False)} traces={sweep['trace_buckets']} snapshots={sweep['snapshots']} worktree_gc={sweep['worktree_gc']} read_only_pool={sweep['read_only_pools']} cow_seats={cow['seats_scanned']} cow_files={cow['files_cloned']} cow_bytes={_format_bytes(cow['bytes_shared'])} errors={len(sweep['cleanup_errors'])}", file=sys.stderr)
            print(f"retention sweep scratch: {_format_scratch_summary(payload)}", file=sys.stderr)
            ledger_archive = sweep.get("ledger_archive")
            if isinstance(ledger_archive, dict) and "error" not in ledger_archive:
                print(
                    "retention sweep ledger archive: "
                    f"moved={ledger_archive.get('moved', 0)} "
                    f"skipped={ledger_archive.get('skipped', 0)} "
                    f"remaining={ledger_archive.get('remaining', 0)}",
                    file=sys.stderr,
                )
            if payload.get("lsof_unavailable_processes"):
                print(
                    "retention sweep lsof unavailable: "
                    + json.dumps(payload["lsof_unavailable_processes"], sort_keys=True),
                    file=sys.stderr,
                )
            if payload.get("dispatch_gc"):
                print(_format_dispatch_gc_report(payload["dispatch_gc"]), file=sys.stderr)
            measurements = sweep.get("_measurements", {})
            if measurements:
                ledger_read = measurements.get("second_ledger_read", {})
                root_discovery = measurements.get("project_root_discovery", {})
                commands = measurements.get("external_commands", {})
                command_summary = ",".join(
                    f"{name}:{commands.get(name, {}).get('calls', 0)}"
                    f"/{commands.get(name, {}).get('wall_seconds', 0.0):.1f}s"
                    for name in ("ps", "lsof", "git")
                )
                child_cpu = measurements.get("children_cpu_seconds")
                child_cpu_text = (
                    f"{child_cpu:.1f}s" if child_cpu is not None else "unavailable"
                )
                print(
                    "retention sweep measurements: "
                    f"second_ledger_read={ledger_read.get('calls', 0)}"
                    f"/{ledger_read.get('wall_seconds', 0.0):.1f}s"
                    f" records={ledger_read.get('records', 0)}"
                    f" unreadable={ledger_read.get('unreadable', 0)} "
                    f"project_root_discovery={root_discovery.get('calls', 0)}"
                    f"/{root_discovery.get('wall_seconds', 0.0):.1f}s"
                    f" roots={root_discovery.get('roots', 0)} "
                    f"commands={command_summary} children_cpu={child_cpu_text}",
                    file=sys.stderr,
                )
            reasons = sweep.get("copy_on_write_reasons", {})
            seat_reasons = " ".join(
                f"{name}={reasons.get('seats', {}).get(name, 0)}"
                for name in goalflight_seat_dedupe._SEAT_SKIP_REASONS
            )
            file_reasons = " ".join(
                f"{name}={reasons.get('files', {}).get(name, 0)}"
                for name in goalflight_seat_dedupe._FILE_SKIP_REASONS
            )
            print(
                f"seat dedupe reasons: seats{{{seat_reasons}}} files{{{file_reasons}}}",
                file=sys.stderr,
            )
            for path in sweep["worktree_gc_removals"]:
                print(f"retention sweep worktree GC removed: {path}", file=sys.stderr)
            for repo_report in sweep.get("pool_seat_retirement", {}).get(
                "repositories", []
            ):
                print(
                    "retention sweep pool seat expiry: "
                    + json.dumps(repo_report, sort_keys=True),
                    file=sys.stderr,
                )
            for error in sweep["cleanup_errors"]:
                print(f"retention sweep cleanup error: {error}", file=sys.stderr)
            timing_parts = []
            for name in phase_names:
                project = timings.get("projects", {}).get(name)
                suffix = f"@{project}" if project else ""
                timing_parts.append(
                    f"{name}={timings.get(name, 0.0):.1f}s/"
                    f"{cpu_timings.get(name, 0.0):.1f}s{suffix}"
                )
            timing_parts.append(f"total={timings.get('total', 0.0):.1f}s")
            print(f"retention sweep timing: {' '.join(timing_parts)}", file=sys.stderr)
    else:
        now = dt.datetime.now(dt.timezone.utc)
        timings: dict[str, Any] = {}
        payload = _run_dispatch_retention(
            homes_dir=homes_dir, ledger_dir=ledger_dir, now=now,
            identity_probe=goalflight_ledger.identity_matches, delete=False,
            timings=timings, dispatch_gc_apply=False,
            scratch_days=args.scratch_days, tail_days=args.tail_days,
            include_housekeeping=True,
            final_checks=args.final_checks,
            deadline=(
                None if args.final_checks
                else time.monotonic() + _SWEEP_TIMEOUT_SECONDS
            ),
        )
        archive_errors: list[str] = []
        archive_report = _dry_run_remint_archive_fleet(
            ledger_dir,
            deadline=(
                None if args.final_checks
                else pass_started + _SWEEP_TIMEOUT_SECONDS
            ),
            errors=archive_errors,
        )
        payload["timings"] = timings
        duration = time.monotonic() - pass_started
        print(
            f"retention report: duration={duration:.1f}s files_walked={payload.get('files_walked', 0)}",
            file=sys.stderr,
        )
        print(
            "retention report remint archives: "
            f"would_free={_format_bytes(archive_report['would_free_bytes'])} "
            f"would_prune={archive_report['would_prune_count']} "
            f"ambiguous={archive_report['ambiguous_count']}:{_format_bytes(archive_report['ambiguous_bytes'])} "
            f"skipped={archive_report['skipped_count']}:{_format_bytes(archive_report['skipped_bytes'])} "
            f"by_repo={json.dumps(archive_report['repositories'], sort_keys=True)}",
            file=sys.stderr,
        )
        for error in archive_errors:
            print(f"retention report remint archive: {error}", file=sys.stderr)
        incomplete_retention = _report_sweep_errors([
            *archive_errors, *payload.get("dispatch_gc", {}).get("errors", []),
        ])
        print(f"retention report scratch: {_format_scratch_summary(payload)}", file=sys.stderr)
        codex_homes = payload.get("codex_home_maintenance", {})
        incomplete_home_retention = _report_incomplete_codex_home_retention(
            codex_homes, mode="dry-run",
        )
        print(
            "retention report Codex homes: "
            f"count={codex_homes.get('home_count', 0)} "
            f"deleted={codex_homes.get('deleted_count', 0)} "
            f"kept_reasons={json.dumps(codex_homes.get('kept_reasons', {}), sort_keys=True)} "
            f"not_reached={codex_homes.get('not_reached_count', 0)} "
            f"unreadable_archived_rows={codex_homes.get('unreadable_archived_rows', 0)} "
            f"unreadable_archived_rows_by_reason={json.dumps(codex_homes.get('unreadable_archived_rows_by_reason', {}), sort_keys=True)} "
            f"unreadable_archived_row_paths={json.dumps(codex_homes.get('unreadable_archived_row_paths', []), sort_keys=True)} "
            f"live_ledger_rows_by_reason={json.dumps(codex_homes.get('live_ledger_rows_by_reason', {}), sort_keys=True)} "
            f"live_ledger_problem_paths={json.dumps(codex_homes.get('live_ledger_problem_paths', []), sort_keys=True)} "
            f"open_file_census={json.dumps(codex_homes.get('open_file_census', {}), sort_keys=True)} "
            f"size_partial_homes={json.dumps(payload.get('size_partial_homes', []), sort_keys=True)} "
            f"phase_timings={json.dumps(payload.get('phase_timings', {}), sort_keys=True)} "
            f"phase_process_cpu_seconds={json.dumps(codex_homes.get('phase_process_cpu_seconds', {}), sort_keys=True)} "
            f"reasons={json.dumps(codex_homes.get('reason_histogram', {}), sort_keys=True)}",
            file=sys.stderr,
        )
    if args.json:
        if not run_apply:
            print(
                f"retention dry-run: scratch_deleted=0:0 legacy_deleted=0:0 "
                f"scratch_would_delete={payload.get('scratch_would_delete_count', 0)}:"
                f"{_format_bytes(payload.get('scratch_would_delete_bytes', 0))} "
                f"legacy_would_delete={payload.get('legacy_would_delete_count', 0)}:"
                f"{_format_bytes(payload.get('legacy_would_delete_bytes', 0))} "
                f"legacy_kept={json.dumps(payload.get('legacy_kept_reasons', {}), sort_keys=True)} "
                f"codex_would_delete={payload.get('codex_home_maintenance', {}).get('would_delete_count', 0)}:"
                f"{_format_bytes(payload.get('codex_home_maintenance', {}).get('would_delete_bytes', 0))} "
                f"grok_would_archive={payload.get('grok_orphan_archive', {}).get('would_archive_count', 0)}:"
                f"{_format_bytes(payload.get('grok_orphan_archive', {}).get('would_archive_bytes', 0))} "
                f"grok_archive_refused={payload.get('grok_orphan_archive', {}).get('refused', False)}",
                file=sys.stderr,
            )
        json_payload = {
            key: value for key, value in payload.items()
            if not key.startswith("legacy_")
        }
        print(json.dumps(json_payload, indent=2, sort_keys=True, default=str))
    else:
        budget_measurable = payload.get("budget_measurable", False)
        eligible = payload.get("eligible_count", 0) if budget_measurable else "unmeasured"
        total = (
            _format_bytes(payload.get("total_allocated_bytes", 0))
            if budget_measurable
            else f">={_format_bytes(payload.get('total_allocated_bytes', 0))}"
        )
        would_delete = (
            payload.get("eligible_allocated_bytes", 0)
            if budget_measurable else "unmeasured"
        )
        print(f"mode={payload['mode']} total={total} budget={_format_bytes(payload['budget_bytes'])} budget_measurable={budget_measurable} eligible={eligible} would_delete={would_delete} scratch_deleted={payload.get('scratch_deleted_count', 0)}:{_format_bytes(payload.get('scratch_deleted_bytes', 0))} legacy_would_delete={payload.get('legacy_would_delete_count', 0)}:{_format_bytes(payload.get('legacy_would_delete_bytes', 0))} legacy_kept={json.dumps(payload.get('legacy_kept_reasons', {}), sort_keys=True)}")
        print(f"scratch { _format_scratch_summary(payload)}")
        if payload.get("dispatch_gc"):
            print(_format_dispatch_gc_report(payload["dispatch_gc"]), file=sys.stderr)
    return 1 if incomplete_home_retention or incomplete_retention else 0

if __name__ == "__main__":  # pragma: no cover - exercised by the CLI
    raise SystemExit(main())
